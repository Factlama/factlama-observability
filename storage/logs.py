"""Result/input types for ADR-025 Phase 2's log-ingestion storage port.
Mirrors `storage/spans.py`'s rationale: a storage-port type, not a
cross-repo wire type -- `collector/ingress/app.py` decides how each
outcome becomes an HTTP/OTLP response, not this module.
"""

import hashlib
import json
from collections.abc import Sequence
from dataclasses import dataclass, field
from enum import Enum

from schemas.log_content import LogContent
from schemas.log_enums import LogIngestionRejectionReason
from schemas.normalized_log import NormalizedLog


class RetirementIdentityRepresentation(str, Enum):
    """What an alias row IS: a record's own identity, or a lower-precision
    compatibility alias kept only so a rollout boundary can be matched
    across.

    Independent review (2026-11-27, round 4 finding 1 and round 5 finding
    2, both High). Round 4 established that the pre-rollout shape and a
    record's own identity are not interchangeable. Round 5 showed that
    labeling the row was not sufficient on its own, because the two can
    produce the SAME hmac: a modern record with no body at all has
    `body=None, structured_body=None`, which is byte-identical to a
    structured record's pre-item-2 shape. Deleting such a bodyless record
    therefore reached unrelated structured records through their
    compatibility aliases. What distinguishes them is not the hmac value
    but WHOSE identity it is, which is what these three values record.

    `CURRENT` -- this record's own identity under some retained key, as
    computed by a build that knows about structured capture. Precise: it
    includes the body/structured-body.

    `PRE_ROLLOUT` -- this record's own identity, written before the
    representation concept existed (migration 0014's backfill). It may
    be shaped like the imprecise form -- for a structured body it IS the
    imprecise form, because that is genuinely all the pre-rollout build
    could compute -- but it is still the record's OWN identity, so it is
    a legitimate target, guard and seed. The imprecision of a retirement
    rooted here is inherent to pre-rollout data, not introduced by us.

    `PRE_ITEM2` -- NOT an identity: a compatibility alias recording what
    THIS record's identity WOULD have been before structured capture
    existed. Deliberately imprecise -- it erases the body, so every
    structured record in a scope with the same timestamps and severity
    collapses onto one hmac. Its only purpose is to be MATCHED by a
    genuine pre-rollout record or a retirement journaled against one, so
    a rollout strands nothing on either side.

    The rules, enforced in `storage.postgres.backend._resolve_alias_closure`:

    - Only `OWN_IDENTITY_REPRESENTATIONS` rows are closure SEEDS, and
      only they are returned as retirement TARGETS (hence guards).
    - A `PRE_ROLLOUT` seed may match alias rows of ANY representation --
      that is the rollout bridge.
    - A `CURRENT` seed may match only own-identity rows. This is the
      round-5 fix: a modern record never reaches another record's
      compatibility alias, however its hmac happens to be shaped."""

    CURRENT = "CURRENT"
    PRE_ROLLOUT = "PRE_ROLLOUT"
    PRE_ITEM2 = "PRE_ITEM2"


class RetirementMatchRule(str, Enum):
    """What a retirement AUTHORIZES -- carried with the retirement itself,
    through target resolution, the authority journal, restore export and
    replay, and the permanent guard table.

    Independent review (2026-11-27, round 6, findings 1 and 2). The alias
    table knew why a match was allowed, but the journal and the permanent
    guards did not, so the rule was lost the moment a retirement left the
    resolver -- and both paths then failed in opposite directions:

    - Ingestion checked a new record's compatibility hmac against guards
      with no provenance. A modern bodyless record's own identity is
      shaped exactly like a structured record's compatibility alias, so
      its `EXACT` guard rejected unrelated structured records arriving
      afterwards as `CONTENT_RETIRED` (finding 1).
    - Restore replay, having tightened root selection to own-identity
      rows, could no longer find a modern duplicate through its
      compatibility alias -- so a genuine pre-rollout deletion whose
      original row was absent from the backup tombstoned nothing
      (finding 2).

    `EXACT` -- this retirement names one record's own precise identity.
    It may only ever match that identity. Discovering an older
    compatibility alias while traversing must never widen it.

    `COMPATIBILITY` -- this retirement names a verified PRE-ROLLOUT
    identity, which genuinely could not distinguish records. It may
    match compatibility aliases, which is what lets a restore find the
    duplicate a producer re-sent after the boundary.

    Derived from the alias row the target came from: a `PRE_ROLLOUT`
    own-identity row yields `COMPATIBILITY`; a `CURRENT` one yields
    `EXACT`. Never chosen by a caller."""

    EXACT = "EXACT"
    COMPATIBILITY = "COMPATIBILITY"


def narrower_match_rule(
    left: RetirementMatchRule, right: RetirementMatchRule
) -> RetirementMatchRule:
    """The narrower of two rules, ordering `EXACT < COMPATIBILITY`.

    `docs/ADR025_RETIREMENT_MANIFEST_MODEL.md` Definition A: a target's
    authorized rule is `min(authorization(record), ownership(row))`. Both
    terms are load-bearing -- using authorization alone made a modern
    duplicate inherit COMPATIBILITY through a legacy bridge, and using
    ownership alone let an exact selection write a COMPATIBILITY guard."""
    if RetirementMatchRule.EXACT in (left, right):
        return RetirementMatchRule.EXACT
    return RetirementMatchRule.COMPATIBILITY


MATCH_RULE_BY_REPRESENTATION: dict[str, RetirementMatchRule] = {
    RetirementIdentityRepresentation.CURRENT.value: RetirementMatchRule.EXACT,
    RetirementIdentityRepresentation.PRE_ROLLOUT.value: RetirementMatchRule.COMPATIBILITY,
}
"""The only place a match rule is derived. `PRE_ITEM2` is absent on
purpose: it is never an own identity, so it never originates a
retirement."""


OWN_IDENTITY_REPRESENTATIONS = frozenset(
    {
        RetirementIdentityRepresentation.CURRENT,
        RetirementIdentityRepresentation.PRE_ROLLOUT,
    }
)
"""The representations that are a record's OWN identity. Everything a
retirement may target, guard or expand from comes from this set;
`PRE_ITEM2` is match-only. Kept as a named set so every call site reads
the same rule instead of re-deriving "not PRE_ITEM2"."""

OWN_IDENTITY_REPRESENTATION_VALUES = tuple(
    sorted(representation.value for representation in OWN_IDENTITY_REPRESENTATIONS)
)
"""The same set as plain strings, for SQL `IN` clauses."""


@dataclass(frozen=True)
class LogIngestionCandidate:
    """One record that passed OTLP parsing and scope resolution
    (`collector.ingress.otlp_log.parse_log_record`) and is ready to be
    checked for retirement and, if not retired, persisted.

    `retirement_identity_aliases` is every `(key_id, hmac,
    representation)` triple for this record -- one per configured
    retirement key per identity SHAPE. The storage layer checks ALL of
    their hmacs against `log_retired_identities` (`docs/collector.md`:
    "checked on every future ingestion, against every RETAINED key, not
    just the active one"), and persists each with its own
    `representation` label, which governs what the alias may later be
    used for (see `RetirementIdentityRepresentation`). Distinct from
    `normalized_log.retirement_hmac`/`retirement_key_id`, which stores
    only the ACTIVE key's own `CURRENT` pair."""

    normalized_log: NormalizedLog
    content: LogContent
    retirement_identity_aliases: tuple[tuple[str, str, RetirementIdentityRepresentation], ...]
    unsupported_body: bool

    @property
    def retirement_check_hmacs(self) -> tuple[tuple[str, str], ...]:
        """Every `(key_id, hmac)` to test against `log_retired_identities`
        at ingestion -- BOTH representations, deliberately. A retirement
        journaled against a genuine pre-item-2 identity must still block
        a record replayed after rollout, which is the one thing the
        imprecise shape is for."""
        return tuple(
            (key_id, hmac_value) for key_id, hmac_value, _ in self.retirement_identity_aliases
        )


@dataclass(frozen=True)
class LogBatchResult:
    """Mirrors `contracts/v0.1/schemas/log_ingestion_diagnostics.schema.json`'s
    own shape exactly: `accepted_count`/`duplicate_count`/the sum of
    `rejected` values are mutually exclusive and exhaustive over the
    candidates this call was given; `unsupported_body_count` is an
    informational subset of `accepted_count`, never of `rejected`.

    `replayed=True` means every field below is that batch's ORIGINAL
    outcome, read back verbatim from `log_batch_ingestion_digests` --
    never recomputed for a digest match."""

    replayed: bool
    accepted_count: int
    duplicate_count: int
    unsupported_body_count: int
    rejected: dict[LogIngestionRejectionReason, int] = field(default_factory=dict)


@dataclass(frozen=True)
class LogRetirementKeyFingerprintState:
    """Telemetry-local inputs to
    `collector.processing.log_retirement_identity.check_key_completeness`,
    read once at collector startup (`collector.ingress.bootstrap`).
    `required_key_ids` is the union of every DISTINCT `key_id` already
    present in `log_retired_identities` and every DISTINCT
    `retirement_key_id` on any still-live `normalized_logs` row."""

    required_key_ids: frozenset[str]
    known_fingerprints: dict[str, str]


@dataclass(frozen=True)
class LogRetirementTarget:
    """One `(log_id, key_id, hmac)` resolved for retirement -- mirrors
    `lifecycle.records.LogRetirementTarget` field-for-field (a deliberate
    duplicate, not an import for THIS type: `storage.postgres.backend`
    now depends on `lifecycle.backend`'s Protocol/errors/records for one
    load-bearing verification path (see `log_retirement_target_fingerprint`
    below and `apply_log_retirements`'s own docstring) -- independent
    review (2026-11-24, findings 1/5) required that check to live in a
    method a caller can invoke directly, not only in a wrapping route.
    This dataclass itself stays an independent duplicate regardless,
    since it is a plain data shape with nothing to verify by importing
    it). The caller (`query/api/app.py`'s admin route) is what carries
    values between the two shapes."""

    project_id: str
    application_id: str
    log_id: str
    retirement_key_id: str
    retirement_hmac: str
    match_rule: RetirementMatchRule | None = None
    """What this target authorizes (round 6, findings 1/2).

    Defaults to `None` -- "not asserted". On a target produced by trusted
    RESOLUTION it is always set explicitly, and that is the authoritative
    value everything downstream uses; every consumer that needs a
    concrete rule reads `match_rule or EXACT`, so an unasserted target
    still behaves as the NARROW rule and can never widen anything. What
    `None` changes is only the COMPARISON: `apply_log_retirements` skips
    it rather than comparing
    (round 9, finding 4 -- an older client that predates the field was
    locked out of retrying a pending legacy retirement because an
    omission was read as `EXACT` and disagreed with the stored
    `COMPATIBILITY` alias).

    Deliberately NOT part of `log_retirement_target_fingerprint` -- see
    that function."""


def log_retirement_target_fingerprint(targets: Sequence[LogRetirementTarget]) -> str:
    """A deliberate, byte-for-byte duplicate of
    `lifecycle.records.log_retirement_target_fingerprint`, operating on
    THIS module's own `LogRetirementTarget` dataclass instead of the
    authority's dict-shaped `request_params_json["targets"]`. Both
    implementations canonicalize the identical
    `(project_id, application_id, log_id, retirement_key_id,
    retirement_hmac)` tuple set the same way (sorted, then compact JSON,
    then SHA-256), so a telemetry-side target list and the authority's
    own journaled manifest fingerprint identically whenever they
    describe the same underlying data -- the exact comparison
    `apply_log_retirements` makes before mutating anything.

    `match_rule` is deliberately EXCLUDED (round 6). The fingerprint
    identifies WHICH identities a command covers, and every
    already-journaled command's receipt was computed without it:
    including it would make every existing retry receipt mismatch its
    own command, which the review required be preserved. The rule is
    still verified at apply time -- `apply_log_retirements` re-derives it
    from the real stored aliases and compares it to the submitted
    manifest, so a wrong rule cannot slip through on a matching
    fingerprint; it simply is not what identifies the command."""
    canonical = sorted(
        (t.project_id, t.application_id, t.log_id, t.retirement_key_id, t.retirement_hmac)
        for t in targets
    )
    payload = json.dumps(canonical, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def log_retirement_match_rule_fingerprint(targets: Sequence[LogRetirementTarget]) -> str:
    """A digest over each target's identity PLUS its match rule.

    Independent review (2026-11-28, round 8, finding 3, High): apply
    compared the SUBMITTED rule against the stored alias, and compared
    the legacy fingerprint against the journal -- but nothing ever
    compared the DURABLE journaled rule against either. A command
    journaled `COMPATIBILITY` therefore applied successfully while
    installing an `EXACT` guard, leaving the authority's decision and the
    telemetry database's guard permanently disagreeing about the same
    command.

    Deliberately a SECOND, separate digest rather than an extension of
    `log_retirement_target_fingerprint`: that one must stay byte-stable
    so every already-journaled command keeps fingerprinting identically
    and stays retryable (the review asked for exactly this -- "Keep the
    legacy fingerprint stable and verify the durable rule separately").
    Two questions, two digests."""
    canonical = sorted(
        (
            t.project_id,
            t.application_id,
            t.log_id,
            t.retirement_key_id,
            t.retirement_hmac,
            (t.match_rule or RetirementMatchRule.EXACT).value,
        )
        for t in targets
    )
    payload = json.dumps(canonical, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class LogRetirementTargetSet:
    """`resolve_log_retirement_targets`'s result: the fully
    cross-key-alias-resolved set, fixed-point-closed (`log-lifecycle-
    control.md`: "resolve the transitive alias set to a fixed point").
    `root_log_ids` is the caller's own originally-named/matched set,
    before alias expansion -- useful for a caller to confirm expansion
    actually happened (or didn't) without re-deriving it."""

    targets: tuple[LogRetirementTarget, ...]
    root_log_ids: frozenset[str]
