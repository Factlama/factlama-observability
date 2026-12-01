"""Plain, vendor-free dataclasses returned by `lifecycle.backend`'s
Protocol -- mirrors `storage/aggregates.py`'s role: a result shape with no
SQLAlchemy row, no ORM object, and no ambiguity about which fields are
actually populated in which state.
"""

import hashlib
import json
from dataclasses import dataclass
from datetime import datetime
from enum import Enum


@dataclass(frozen=True)
class DeploymentStateSnapshot:
    """A point-in-time read of `deployment_state` for one deployment."""

    deployment_id: str
    generation: int
    authority_revision: int
    database_incarnation_id: str
    state: str  # SERVING | FENCING | FENCED | RECONCILING


@dataclass(frozen=True)
class FencingReceipt:
    """The durable decision for one `(deployment, command_id)` -- returned
    identically on first issuance and on every idempotent replay."""

    deployment_id: str
    command_id: str
    operation: str  # FENCE_BEGIN | FENCE_CONFIRM | REOPEN
    state: str  # ACCEPTED | DECISION_DURABLE | BLOCKED
    generation: int
    authority_revision: int
    error_code: str | None = None


@dataclass(frozen=True)
class TenantRetirementReceipt:
    """The durable decision for one `(tenant, command_id)` admission-retire
    command -- distinct from Phase 3's full offboarding receipt."""

    tenant_id: str
    command_id: str
    state: str  # ACCEPTED | DECISION_DURABLE | BLOCKED
    retired: bool
    error_code: str | None = None


@dataclass(frozen=True)
class TenantOffboardingReceipt:
    """ADR-025 Phase 3 Slice C: the durable decision for one
    `(tenant, command_id)` FULL offboarding command -- distinct from
    `TenantRetirementReceipt`'s own lighter, admission-only flag above.
    `state` progresses `DECISION_DURABLE` (the permanent
    `tenant_retirement_event` is journaled; admission is denied from
    this point on, independent of whether a physical purge ever
    completes) -> `LIVE_PURGED` (the live telemetry footprint was
    verified empty and the authority durably recorded that fact) --
    never backwards, and `LIVE_PURGED` is never inferred from
    `DECISION_DURABLE` alone. `docs/log-lifecycle-control.md`: "Backups
    restored later are scrubbed by the terminal tenant decision before
    admission... Physical backup erasure must be reported separately
    and never inferred from LIVE_PURGED" -- this receipt deliberately
    carries no claim about backup media at all.

    Independent review (2026-11-26): the public wire shape
    (`contracts/schemas/log_lifecycle_receipt.schema.json`, shared with
    `DELETE`/`EXPIRE`/`RESTORE`) requires `reported_at`/
    `authority_revision`/`deployment_generation`/`evidence_ids` -- added
    here so a renderer never has to invent them. `deployment_generation`
    is the FENCED generation this decision was bound to at
    `begin_tenant_offboarding` time (independent review finding 1:
    "bind the offboarding decision to the deployment, database
    incarnation, and fenced generation"), re-verified fresh before any
    purge -- never merely the deployment's current generation.
    `database_incarnation_id` is the SAME binding's other half; it has
    no place in the public schema at all (purely an internal
    verification value `offboard_purge_tenant` checks before deleting
    anything) and must never be rendered on the wire."""

    tenant_id: str
    deployment_id: str
    command_id: str
    state: str  # ACCEPTED | DECISION_DURABLE | LIVE_PURGED | BLOCKED
    reported_at: datetime
    authority_revision: int
    deployment_generation: int
    evidence_ids: tuple[str, ...] = ()
    database_incarnation_id: str | None = None
    error_code: str | None = None


@dataclass(frozen=True)
class TenantEnrollmentReceipt:
    """The durable decision for one `(tenant, command_id)` enrollment
    command. Independent review finding 3: a tenant must be explicitly
    enrolled before admission -- enrollment is itself an authority
    operation, distinct from (and a precondition for) retirement."""

    tenant_id: str
    command_id: str
    state: str  # ACCEPTED | DECISION_DURABLE | BLOCKED
    enrolled: bool
    error_code: str | None = None


class EvidenceAssertionCode(str, Enum):
    """Independent review (2026-11-24, unresolved design note): the
    accepted design excludes free-text diagnostics from the authority's
    own content boundary -- a prior version's `description: str` was
    arbitrary prose. Replaced with a closed, bounded vocabulary of
    structured assertions, split by which `operation` each may support
    (mirrors every other closed-vocabulary rejection/reason enum already
    used throughout this project, e.g. `LogIngestionRejectionReason`)."""

    # FENCE_CONFIRM-side: what an operator confirms about QUIESCENCE.
    WORKERS_DRAINED = "WORKERS_DRAINED"
    ZERO_ACTIVE_SESSIONS = "ZERO_ACTIVE_SESSIONS"
    INGESTION_STOPPED = "INGESTION_STOPPED"
    # REOPEN-side: what an operator confirms about READINESS.
    READINESS_CONFIRMED = "READINESS_CONFIRMED"
    HEALTH_CHECKS_PASSING = "HEALTH_CHECKS_PASSING"
    # RESTORE_BEGIN-side (ADR-025 Phase 3 Slice B): what an operator
    # confirms about the CANDIDATE a restore session is about to target.
    # Deliberately a separate operation/vocabulary, not folded into
    # FENCE_CONFIRM's codes above -- isolation/provenance claims are
    # semantically distinct from ordinary fleet quiescence and must never
    # be satisfiable by evidence that was never meant to vouch for them.
    CANDIDATE_ISOLATED = "CANDIDATE_ISOLATED"
    BACKUP_PROVENANCE_VERIFIED = "BACKUP_PROVENANCE_VERIFIED"
    # RESTORE_PROMOTE-side (ADR-025 Phase 3 Slice B, increment 2): what
    # an operator confirms before the candidate is bound to a fresh
    # serving generation -- "operator attestation of old-role/session
    # revocation and routing readiness." Deliberately a separate
    # vocabulary from RESTORE_BEGIN's isolation/provenance claims above:
    # promotion asks about the OLD deployment being torn down and the
    # NEW one being routed to, not about the candidate's own isolation.
    OLD_ACCESS_REVOKED = "OLD_ACCESS_REVOKED"
    ROUTING_READY = "ROUTING_READY"


# Which assertion codes are valid evidence for each operation -- an
# operator cannot submit a READINESS-side code as FENCE_CONFIRM
# evidence, or vice versa, same discipline as `operation` itself already
# being fixed at creation.
EVIDENCE_ASSERTION_CODES_BY_OPERATION: dict[str, frozenset[EvidenceAssertionCode]] = {
    "FENCE_CONFIRM": frozenset(
        {
            EvidenceAssertionCode.WORKERS_DRAINED,
            EvidenceAssertionCode.ZERO_ACTIVE_SESSIONS,
            EvidenceAssertionCode.INGESTION_STOPPED,
        }
    ),
    "REOPEN": frozenset(
        {
            EvidenceAssertionCode.READINESS_CONFIRMED,
            EvidenceAssertionCode.HEALTH_CHECKS_PASSING,
        }
    ),
    "RESTORE_BEGIN": frozenset(
        {
            EvidenceAssertionCode.CANDIDATE_ISOLATED,
            EvidenceAssertionCode.BACKUP_PROVENANCE_VERIFIED,
        }
    ),
    "RESTORE_PROMOTE": frozenset(
        {
            EvidenceAssertionCode.OLD_ACCESS_REVOKED,
            EvidenceAssertionCode.ROUTING_READY,
        }
    ),
}


@dataclass(frozen=True)
class EvidenceAssertion:
    """One structured assertion backing an attestation --
    `evidence_reference` is a BOUNDED pointer to evidence that lives
    elsewhere (a ticket ID, runbook URL, command-output digest), never
    the evidence itself and never free prose: this repo has no
    orchestration layer to verify the underlying infrastructure claim,
    so the reference exists for human audit, not automated verification."""

    assertion_code: EvidenceAssertionCode
    evidence_reference: str


@dataclass(frozen=True)
class EvidenceAttestationReceipt:
    """ADR-025 Phase 3 Slice A: one operator-submitted attestation,
    returned with its server-assigned `evidence_id` -- the value an
    operator then passes into `confirm_fenced`/`reopen`'s own
    `evidence_ids`/`readiness_evidence_ids`."""

    evidence_id: str
    deployment_id: str
    operation: str  # FENCE_CONFIRM | REOPEN


@dataclass(frozen=True)
class LogRetirementTarget:
    """One `(log_id, key_id, hmac)` the retirement journal records --
    `log-lifecycle-control.md`: "Each authority event records one
    log-ID/key/HMAC target; multiple events may refer to the same log
    ID" (once per retained key an identity was ever computed under)."""

    project_id: str
    application_id: str
    log_id: str
    retirement_key_id: str
    retirement_hmac: str
    match_rule: str = "EXACT"
    """What this target authorizes: "EXACT" or "COMPATIBILITY"
    (independent review 2026-11-27, round 6, findings 1/2 -- mirrors
    `storage.logs.RetirementMatchRule`, kept as a plain string here for
    the same reason this whole dataclass is a deliberate duplicate
    rather than an import: the authority must not depend on the
    telemetry layer).

    Defaults to the NARROW rule. A journaled entry written before this
    field existed, or any caller that has not established pre-rollout
    provenance, must never gain compatibility matching by omission --
    `COMPATIBILITY` is only ever set from a verified `PRE_ROLLOUT`
    own-identity alias."""


@dataclass(frozen=True)
class LogRetirementReceipt:
    """The durable decision for one `(tenant, command_id)`
    `retire_log_records` command -- `revisions` is the contiguous range
    of `retirement_event.revision` values this command actually
    appended (empty on a `BLOCKED` outcome).

    Independent review (2026-11-24, findings 1/5): a telemetry-side
    `apply_log_retirements` call must be able to authenticate its own
    manifest against EXACTLY what this authority durably journaled,
    before mutating anything -- never trust a caller-supplied
    `deployment_id`/`reason`/target list on faith. `deployment_id` and
    `target_fingerprint` exist for exactly that cross-check:
    `deployment_id` names which deployment's fence authorized this
    command (so the applier can re-verify it is STILL currently
    `FENCED`, not merely was at journal time); `target_fingerprint` is
    `log_retirement_target_fingerprint`'s own deterministic digest over
    this command's exact target set, so a caller cannot silently apply a
    DIFFERENT reason or target list under a reused `command_id` and have
    it pass as "the same command.\""""

    tenant_id: str
    command_id: str
    state: str  # ACCEPTED | DECISION_DURABLE | BLOCKED
    reason: str  # DELETE | EXPIRE
    revisions: tuple[int, ...]
    deployment_id: str
    target_fingerprint: str
    journaled_match_rules: tuple[tuple[str, str, str, str, str, str], ...] = ()
    """The DURABLE per-target rules, as
    `(project_id, application_id, log_id, retirement_key_id,
    retirement_hmac, match_rule)`.

    Independent review (2026-11-28, round 10, finding 1): the effective
    rule is a property of the TRAVERSAL PATH the resolver took, which an
    applier cannot reconstruct from stored aliases -- it sees only the
    closure, not the selection. So the authoritative rule travels from
    resolution through this journal, and the applier VERIFIES rather than
    re-derives it: each journaled rule is upper-bounded by what the
    target's own stored alias could justify (`COMPATIBILITY` only for a
    `PRE_ROLLOUT` own identity), and must agree with any rule the caller
    asserted.

    Empty for a receipt whose command has no journal rows (a `BLOCKED`
    decision)."""

    match_rule_fingerprint: str = ""
    """A SEPARATE digest over each target's identity plus its match rule
    (round 8, finding 3). `target_fingerprint` stays byte-stable so every
    already-journaled command keeps fingerprinting identically and stays
    retryable; this one lets an applier verify the DURABLE rule, which
    nothing previously checked -- a command journaled COMPATIBILITY could
    apply with an EXACT guard.

    Empty string for a receipt read back from a journal written before
    this field existed; an applier treats that as "the authority cannot
    vouch for a rule here" and requires the narrow rule."""
    error_code: str | None = None


@dataclass(frozen=True)
class RestoreSessionReceipt:
    """ADR-025 Phase 3 Slice B, increment 1: the durable decision for one
    `(deployment, command_id)` `begin_restore` command. `candidate_incarnation_id`
    is server-minted here -- an operator uses it to tag the physical
    candidate database in a later, manual/CLI step (the candidate-
    reconciliation increment, not this one). `authority_checkpoint_epoch`
    is the point-in-time `authority_change_epoch` value this session is
    anchored to; by itself it is not proof of a complete, contiguous
    history -- that proof is the authority history-export increment's
    job."""

    session_id: str
    deployment_id: str
    candidate_incarnation_id: str
    source_generation: int
    state: str  # ACTIVE | FINALIZED | PROMOTED | ABORTED
    authority_checkpoint_epoch: int
    command_id: str
    error_code: str | None = None


@dataclass(frozen=True)
class RestoreFinalizationReceipt:
    """ADR-025 Phase 3 Slice B, increment 2: the durable decision for
    one `(deployment, command_id)` `finalize_restore` command.
    `finalized_epoch` is the authority epoch verified stable (every
    known tenant's `restore_tenant_progress.verified_through_epoch`
    matched it) at the moment this receipt was issued -- `promote_restore`
    re-checks it is STILL current under the same lock before promoting;
    a mismatch there un-finalizes this session back to `ACTIVE`,
    requiring a fresh reconcile+finalize cycle."""

    session_id: str
    deployment_id: str
    command_id: str
    state: str  # FINALIZED | BLOCKED
    finalized_epoch: int | None = None
    error_code: str | None = None


@dataclass(frozen=True)
class RestorePromotionReceipt:
    """ADR-025 Phase 3 Slice B, increment 2: the durable decision for
    one `(deployment, command_id)` `promote_restore` command --
    `generation`/`authority_revision`/`database_incarnation_id` are the
    deployment's OWN new values after promotion (mirrors
    `FencingReceipt`'s shape, widened with the incarnation `reopen`
    never needed to change)."""

    deployment_id: str
    session_id: str
    command_id: str
    state: str  # PROMOTED | BLOCKED
    generation: int
    authority_revision: int
    database_incarnation_id: str
    error_code: str | None = None


@dataclass(frozen=True)
class KeyEnrollmentReceipt:
    """ADR-025 Phase 3 Slice B, increment 1: the durable decision for one
    `(key_id, command_id)` `enroll_retirement_key` command -- the first
    real writer to the authority's independent `retirement_key_fingerprint`
    registry (`docs/ADR025_SLICE_B_PLAN.md`, section 3: "Restore cannot
    trust those fingerprints from the backup"). Insert-only: a replay
    with the identical `sha256_fingerprint` is idempotent; a replay with
    a DIFFERENT fingerprint for an already-enrolled `key_id` is a
    conflict, never silently re-blessed."""

    key_id: str
    command_id: str
    state: str  # ACCEPTED | DECISION_DURABLE | BLOCKED
    error_code: str | None = None


@dataclass(frozen=True)
class ReconciliationAttempt:
    """One registered reconciliation attempt.

    Independent review (2026-11-28, round 8, finding 1, High):
    `attempt_seq` is the authority-issued ORDERING, which `attempt_id`
    alone could not provide. The candidate-side claim refuses to move
    backwards in this sequence, so an attempt that registered earlier can
    never retake ownership by claiming later."""

    attempt_id: str
    attempt_seq: int


@dataclass(frozen=True)
class RestoreSessionStatus:
    """ADR-025 Phase 3, Slice B increment 2: a plain, point-in-time read
    of one `restore_session` row -- distinct from `RestoreSessionReceipt`
    (an idempotent-command DECISION), this is a pure status lookup, used
    by the candidate reconciliation runner to re-confirm its own session
    is still `ACTIVE` before trusting any export page it reads."""

    session_id: str
    deployment_id: str
    candidate_incarnation_id: str
    source_generation: int
    state: str  # ACTIVE | FINALIZED | ABORTED
    authority_checkpoint_epoch: int
    began_at: str  # ISO 8601, UTC


@dataclass(frozen=True)
class TenantStateExportRecord:
    """One exported `tenant_state` row -- the candidate reconciliation
    runner's only authoritative source for which tenants are `ENROLLED`
    (replay their retirements) vs. `RETIRED` (purge their candidate
    footprint instead). Never inferred from anything present in the
    restored backup itself."""

    tenant_id: str
    state: str  # ENROLLED | RETIRED


@dataclass(frozen=True)
class TenantStateExportPage:
    """One page of `export_tenant_states`. `current_authority_change_epoch`
    is read fresh on EVERY page (not just the first) -- the only way a
    caller paging through a large tenant list can detect that the
    authority changed state mid-export, per `docs/ADR025_SLICE_B_PLAN.md`
    section 2's "a maximum event ID alone is not completeness proof.\""""

    records: tuple[TenantStateExportRecord, ...]
    next_cursor: str | None
    current_authority_change_epoch: int


@dataclass(frozen=True)
class KeyFingerprintExportRecord:
    """One exported `retirement_key_fingerprint` row -- the candidate
    reconciliation runner's only trusted source of key provenance.
    Never derived from a fingerprint found in the restored backup."""

    key_id: str
    sha256_fingerprint: str


@dataclass(frozen=True)
class KeyFingerprintExportPage:
    records: tuple[KeyFingerprintExportRecord, ...]
    next_cursor: str | None
    current_authority_change_epoch: int


@dataclass(frozen=True)
class RetirementEventExportRecord:
    """One exported `retirement_event` row -- the exact target the
    candidate reconciliation runner must replay against the candidate
    database. Mirrors `LogRetirementTarget` plus the journal's own
    `revision`/`command_id`/`reason` -- the runner needs the full row,
    not just the target identity, to advance its own progress markers
    per-command and to distinguish `DELETE` from `EXPIRE`."""

    revision: int
    command_id: str
    project_id: str
    application_id: str
    log_id: str
    retirement_key_id: str
    retirement_hmac: str
    reason: str  # DELETE | EXPIRE
    command_start_revision: int = 0
    command_end_revision: int = 0
    """The FULL revision range of this record's command, independent of
    which page this record arrived on.

    Focused review (2026-11-28, finding 1): a replay may acknowledge a
    command only once every one of its revisions has committed, and it
    cannot know when that is without the command's own extent. The range
    is computed over the whole journal, not the page, precisely because a
    command's revisions can straddle a page boundary."""

    origin: str = "OPERATOR"
    """Who created this obligation: "OPERATOR" or "RESTORE_RUNNER"
    (model Definition C).

    Replayability follows ORIGIN, not discharge. A runner-origin
    decision was created by the fenced attempt itself, validated in the
    journaling transaction, so it is replayable immediately -- but it is
    only DISCHARGED once the candidate write commits (manifest-model
    review, finding 1). Conflating the two reported a command as applied
    while the ciphertext was still PRESENT."""

    match_rule: str = "EXACT"
    """What this journaled retirement authorizes: "EXACT" or
    "COMPATIBILITY" (round 6, finding 2). The runner passes this
    straight to `install_retirement_guard_for_candidate`, which uses it
    to decide whether a modern duplicate may be found through its
    compatibility alias -- the only way a pre-rollout deletion can be
    replayed when the original record is absent from the backup."""


@dataclass(frozen=True)
class RetirementJournalExportPage:
    """One page of one tenant's `export_retirement_journal`. `is_final`
    and `final_revision` are set once this page reaches
    `log_retirement_journal_counters.next_revision - 1` AT READ TIME --
    a caller must still re-check `current_authority_change_epoch` after
    finishing a tenant, since a concurrent `retire_log_records` could
    have advanced `final_revision` again after this page was read."""

    tenant_id: str
    records: tuple[RetirementEventExportRecord, ...]
    next_cursor: int | None
    is_final: bool
    final_revision: int
    current_authority_change_epoch: int
    applied_command_ids: frozenset[str] = frozenset()
    """Which of this tenant's retirement COMMANDS the live telemetry
    database confirmed applying (`log_retirement_applied_commands`).

    Independent review (2026-11-28, round 10, finding 2, High):
    `applied_through_revision` is the longest CONTIGUOUS applied prefix,
    which answers a different question. The live store applied and
    acknowledged revision 2 while revision 1 was still pending, and a
    replay using the prefix concluded revision 2 was unverified. The
    per-command acknowledgement already existed; the prefix was simply
    the wrong index into it."""

    applied_through_revision: int = 0
    """How far the LIVE telemetry database confirmed applying this
    tenant's journal (`log_retirement_reconciliation.applied_through_revision`,
    the longest contiguous applied prefix).

    Independent review (2026-11-28, round 9, finding 3, High): a replay
    cannot tell a legitimate pre-rollout retirement from one journaled
    with a `COMPATIBILITY` rule the live database REJECTED -- from
    candidate data the two are identical, since in both cases the named
    record is absent and only a compatibility alias matches. The
    distinguishing fact lives here: a real legacy deletion was applied on
    the live database, and a rejected one never was. A replay therefore
    only honours the WIDER rule for an event the live side confirmed."""


def log_retirement_match_rule_fingerprint(targets: list[dict[str, str]]) -> str:
    """The authority-side twin of
    `storage.logs.log_retirement_match_rule_fingerprint`: a digest over
    each journaled target's identity PLUS its match rule.

    A SEPARATE digest from `log_retirement_target_fingerprint`, which must
    stay byte-stable so every already-journaled command keeps
    fingerprinting identically and stays retryable (round 8, finding 3).
    An entry journaled before `match_rule` existed canonicalizes as
    `"EXACT"`, matching the column's own default and the narrow rule an
    applier must assume when the authority cannot vouch for anything
    wider."""
    canonical = sorted(
        (
            t["project_id"],
            t["application_id"],
            t["log_id"],
            t["retirement_key_id"],
            t["retirement_hmac"],
            t.get("match_rule", "EXACT"),
        )
        for t in targets
    )
    payload = json.dumps(canonical, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def log_retirement_target_fingerprint(targets: list[dict[str, str]]) -> str:
    """A deterministic digest over a `retire_log_records` target list's
    canonical `(project_id, application_id, log_id, retirement_key_id,
    retirement_hmac)` tuples -- order-independent (sorted before hashing,
    since neither side's own ordering is semantically meaningful), so two
    structurally-identical target lists always fingerprint identically
    regardless of which caller computed it. Operates on the plain-dict
    shape `retire_log_records`'s own `request_params_json["targets"]`
    already stores, so a stored journal entry can be fingerprinted
    without reconstructing `LogRetirementTarget` instances.

    `storage/logs.py` keeps a deliberate, byte-for-byte duplicate of this
    function operating on its OWN `LogRetirementTarget` dataclass --
    storage and lifecycle are import-linter-isolated for this logic the
    same way they already are for the `LogRetirementTarget` dataclass
    itself; the two independently-written implementations must produce
    IDENTICAL output for equivalent data, which is exactly what the
    canonical tuple/JSON encoding below guarantees."""
    canonical = sorted(
        (
            t["project_id"],
            t["application_id"],
            t["log_id"],
            t["retirement_key_id"],
            t["retirement_hmac"],
        )
        for t in targets
    )
    payload = json.dumps(canonical, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()
