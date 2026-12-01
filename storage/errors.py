"""Typed storage-layer errors (OBS-06), mirroring
`factlama-reliability/storage/errors.py`'s role: `storage/postgres/backend.py`
translates vendor-specific failures into one of these, so a caller in
`collector/ingress` never needs to know which concrete backend is running or
catch a driver exception directly.
"""

from typing import Any

MAX_REPORTED_CLAIM_CONFLICTS = 10
"""ADR-022's "bounded diagnostics" bound, for
`ClaimSummaryConflictError.details["conflicts"]`. One mismatched event can
disagree about every claim it carries; reporting all of them would make a
single rejection's error body and log line scale with the producer's own
payload size. Ten is enough to diagnose which claims disagree and how,
and the error also reports the limit so a reader knows the list was
truncated rather than complete."""


class StorageError(Exception):
    """Base exception for storage-layer failures."""

    def __init__(self, message: str, details: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.message = message
        self.details = details or {}


class StorageUnavailableError(StorageError):
    """The durable store could not accept a write or answer a readiness
    check (a connection failure, not a data problem). `docs/collector.md`:
    "503 for unavailable durable acceptance" -- the ingress route maps this
    to a retryable `DEPENDENCY_UNAVAILABLE` response, never a 500."""


class ClaimSummaryConflictError(StorageError):
    """ADR-022: "conflicting claim summaries for the same evaluation/claim
    identity must be rejected with bounded diagnostics."

    A *replayed* event is idempotent and never reaches this -- identical
    findings for the same `(tenant_id, evaluation_id, claim_id)` are
    accepted silently. This is raised only when a second event asserts a
    genuinely *different* status or rationale code for an identity already
    recorded, which means two producers (or two versions of one) disagree
    about the same claim. Overwriting would silently discard one side's
    finding and make the stored reliability picture depend on delivery
    order, so the write is rejected instead and the caller surfaces a
    typed conflict.

    "Bounded diagnostics" is load-bearing: `details` carries the
    conflicting claim identity and the two statuses/rationale codes --
    never claim text, which this projection does not carry at all -- and
    at most `MAX_REPORTED_CLAIM_CONFLICTS` entries, so one badly-behaved
    producer sending thousands of mismatched claims cannot turn a single
    rejection into an unbounded error body or log line."""


class LogRetirementKeyFingerprintConflictError(StorageError):
    """ADR-025 Phase 2, independent review (2026-11-23): two concurrent
    collector startups can both read an empty/absent fingerprint record
    for the same genuinely-unreferenced `key_id` and each decide to
    register their own (different) configured key material under it --
    `register_log_retirement_key_fingerprints`'s original
    `ON CONFLICT DO NOTHING` silently discarded the loser's conflicting
    value instead of detecting the disagreement, letting BOTH startups
    report success even though only one process's key material actually
    matches what got persisted.

    Raised for the LOSER of that race: its own fingerprint differs from
    whatever is now durably stored for this `key_id`. The caller
    (`collector.ingress.bootstrap._enforce_log_retirement_key_completeness`)
    must let this fail startup -- never retried silently, since retrying
    would just re-read the now-different, already-committed value and
    proceed with material that does not match what this process was
    actually configured with."""


class LogRetirementTargetSetTooLargeError(StorageError):
    """ADR-025 Phase 3 Slice A: `resolve_log_retirement_targets`'s own
    stated scope boundary -- this phase enforces a hard per-command cap
    on the cross-key-alias-resolved target set rather than building
    chunked/resumable multi-thousand-record deletions
    (`log-lifecycle-control.md`'s own bounded-chunk design, deferred).
    Raised instead of silently truncating the resolved set, which would
    retire some aliases of a logical identity while leaving others live
    -- exactly the partial-resurrection-prevention failure this whole
    mechanism exists to prevent."""


class LogRetirementIdentityMissingError(StorageError):
    """ADR-025 Phase 3 Slice A, independent code-inspection concern
    (2026-11-24): `resolve_log_retirement_targets` named a `log_id` as
    part of its resolved root/alias set but found literally ZERO
    `log_retirement_identity_aliases` rows for it -- every accepted
    ingestion candidate writes at least one alias row (Phase 2), so this
    means either data corruption or a pre-Phase-2 legacy row. Raised
    rather than silently omitting that `log_id` from the returned
    targets, which would make the caller believe it had resolved a
    complete set while quietly leaving an unretireable record live."""


class LogRetirementNotJournaledError(StorageError):
    """ADR-025 Phase 3 Slice A, independent review (2026-11-24, finding
    1): `apply_log_retirements` requires authenticated proof that
    `(tenant_id, command_id)` was already durably journaled by the
    LogLifecycleAuthority (`lifecycle.backend.LogLifecycleAuthorityStore
    .get_log_retirement_receipt`) as `DECISION_DURABLE` BEFORE mutating
    any local telemetry state -- raised for a `command_id` with no such
    journal entry, or whose journal entry is not (yet, or ever)
    `DECISION_DURABLE`. A local apply must never be the FIRST and only
    record of a destructive decision."""


class LogRetirementManifestConflictError(StorageError):
    """ADR-025 Phase 3 Slice A, independent review (2026-11-24, finding
    5): `apply_log_retirements`'s `reason`/`targets` must match EXACTLY
    (byte-for-byte, via `storage.logs.log_retirement_target_fingerprint`)
    what the authority actually journaled for this `command_id` --
    raised instead of silently proceeding (or silently no-op'ing as a
    "replay") when a caller submits a different reason or target
    manifest under a reused `command_id`."""


class LogRetirementNotFencedError(StorageError):
    """ADR-025 Phase 3 Slice A, independent review (2026-11-24, finding
    1): the deployment named by the authority's own journaled manifest
    (`LogRetirementReceipt.deployment_id`) must be CURRENTLY `FENCED` at
    apply time, re-checked fresh against the authority -- not merely
    assumed still true because it was `FENCED` when `retire_log_records`
    originally journaled the command. Destructive local mutation must
    never proceed outside the maintenance fence's own current window."""


class LogRetirementIdentityMismatchError(StorageError):
    """ADR-025 Phase 3 Slice A, independent review follow-up (2026-11-24,
    finding 2): a journaled manifest proves WHAT WAS AUTHORIZED, never
    that the submitted scope/identity/alias-closure actually matches
    reality -- the LogLifecycleAuthority has no access to this telemetry
    database to check that itself. `apply_log_retirements` independently
    re-derives the real alias closure from the ACTUAL stored data,
    rooted at the submitted targets' own `log_id`s, and raises this if
    it does not match the submitted manifest EXACTLY (same scope, same
    identities, same completeness) -- a manifest naming the right
    `log_id` under the WRONG `project_id`/`application_id`/`key_id`/
    `retirement_hmac` would otherwise install a retirement guard that
    can never match the record's real identity (never actually
    preventing resurrection) while still tombstoning the real row by
    `log_id` alone. Raised BEFORE any mutation; the entire transaction
    is rejected, never partially applied."""


class CandidateAliasInventoryIncompleteError(StorageError):
    """ADR-025 Phase 3 Slice B, independent review (2026-11-25): a
    candidate reconciliation runner's `install_retirement_guard_for_candidate`
    found a `normalized_logs` row matching the authority journal's own
    scoped `log_id` on this candidate, but NO `log_retirement_identity_aliases`
    row for that exact `log_id` under the journaled identity -- this is
    categorically different from the record being genuinely absent from
    the backup (every accepted ingestion candidate writes at least one
    alias row, the same invariant `LogRetirementIdentityMissingError`
    already enforces on the live telemetry side). Raised instead of
    silently treating an existing-but-incompletely-aliased record as
    absent, which would leave it live while replay advances past it as
    if it had been handled."""


class TenantOffboardingNotJournaledError(StorageError):
    """ADR-025 Phase 3 Slice C: `PostgresTelemetryStore.offboard_purge_tenant`
    requires authenticated proof that `(tenant_id, command_id)` was
    already durably journaled by the LogLifecycleAuthority
    (`lifecycle.backend.LogLifecycleAuthorityStore
    .get_tenant_offboarding_receipt`) as `DECISION_DURABLE` (or already
    `LIVE_PURGED`, an idempotent replay) BEFORE purging any live
    telemetry state -- mirrors `LogRetirementNotJournaledError`'s own
    rationale exactly: a local purge must never be the FIRST and only
    record of this permanent decision. Raised for a `command_id` with
    no such journal entry, or whose decision is `BLOCKED` or otherwise
    not durable."""


class TenantOffboardingPurgeIncompleteError(StorageError):
    """ADR-025 Phase 3 Slice C: `offboard_purge_tenant` found a live row
    for this tenant remaining in `storage.postgres.backend.
    ADR025_TENANT_SCOPED_TABLES` immediately AFTER its own purge --
    never trusts the `DELETE` statements alone to have succeeded.
    Raised instead of acknowledging `LIVE_PURGED` to the authority on
    an unverified claim; the caller may safely retry the whole purge,
    which is idempotent."""


class TenantOffboardingIdentityMismatchError(StorageError):
    """ADR-025 Phase 3 Slice C, independent review (2026-11-26, finding
    1): "an empty database from another deployment acknowledged the
    purge while the source still contained the tenant's log." A
    `DECISION_DURABLE`/`LIVE_PURGED` authority receipt proves a
    decision was made for SOME deployment -- it proves nothing about
    which PHYSICAL database `self._engine` is actually pointed at.
    `offboard_purge_tenant` now reads this store's own LOCAL
    `database_incarnation` marker (`storage.postgres.incarnation.
    PostgresDatabaseIncarnationReader`, read-only, never installed
    here) and requires it to match the decision's own bound
    `database_incarnation_id`/`deployment_id` BEFORE issuing a single
    `DELETE` -- raised, and nothing purged, on any mismatch or missing
    marker. Mirrors Slice B's own restore candidate-identity fix
    exactly: self-tagging/trusting an unverified physical identity was
    the exact class of bug that review round already found and closed
    for `begin_restore`."""


class TenantOffboardingNotFencedError(StorageError):
    """ADR-025 Phase 3 Slice C, independent review (2026-11-26, finding
    2): "the deployment can reopen before the purge... require the
    matching maintenance fence when executing it." `offboard_purge_tenant`
    re-reads the bound deployment's CURRENT fencing state, fresh, from
    the authority immediately before purging, and requires it to still
    be `FENCED` at the EXACT `deployment_generation` the offboarding
    decision was bound to -- raised otherwise, nothing purged. The
    authority's own `reopen` independently refuses to resume `SERVING`
    while any tenant has a pending (`DECISION_DURABLE`, not yet
    `LIVE_PURGED`) offboarding purge for that deployment; this check is
    the telemetry side's own, independent verification of the identical
    invariant, never trusting that the OTHER side's guard alone is
    sufficient."""


class CandidateAttemptSupersededError(StorageError):
    """This reconciliation runner no longer owns the candidate database.

    ADR-025 Phase 4 item 2, independent review (2026-11-28, round 7,
    finding 1, High). Raised when a candidate mutation's own transaction
    finds a different `attempt_id` claimed on
    `candidate_reconciliation_attempt` than the runner performing it --
    which means a newer attempt has begun, and may already have
    reconciled and promoted this database.

    Always fail the pass rather than skipping the write: a runner that
    has lost ownership cannot know what else it was about to get wrong,
    and the newer attempt is the one whose work counts. Never caught and
    retried in place."""


class CandidateIdentityUnverifiedError(StorageError):
    """This database is not the provisioned candidate for this restore
    session, checked in the SAME transaction that would have claimed it.

    ADR-025 Phase 4 item 2, independent review (2026-11-28, round 8,
    finding 4): the claim used to be written before candidate identity
    was verified, so pointing reconciliation at an unprovisioned database
    correctly raised an identity error only AFTER committing an attempt
    row to it. Verifying `candidate_identity` inside the claim's own
    transaction means a wrong database is never written to at all."""
