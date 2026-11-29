"""`TelemetryStore`: OBS-06's tenant-scoped persistence port, mirroring
`factlama-reliability/storage/backend.py`'s `StorageBackend` Protocol
pattern -- everything above this layer (`collector/ingress`) depends on
this Protocol only, never the concrete `storage.postgres` adapter, so a
post-MVP operator-supplied backend (ADR-019) can substitute for Postgres
without touching ingress code (`pyproject.toml`'s import-linter contract
enforces this, with `collector.ingress.bootstrap` as the one exempted
composition-root module).

Started with the `ReliabilityEvent` operations alone; extended 2026-10-24
(ADR-021) with `record_normalized_span`/`get_trace` once the canonical
`AITrace`/span schema existed in `contracts/v0.1` to build against.

No method here takes or returns a SQLAlchemy `Connection`/`Engine` or a
driver-specific exception -- failures are one of `storage.errors`'s typed
exceptions.
"""

from collections.abc import Sequence
from datetime import datetime
from typing import Protocol

from lifecycle.records import TenantOffboardingReceipt
from schemas.aitrace import AITrace
from schemas.log_enums import LogIngestionRejectionReason
from schemas.normalized_span import NormalizedSpan
from schemas.reliability_event import ReliabilityEvent
from schemas.tenancy import TenantContext
from storage.aggregates import (
    UNSET_LOG_FILTER,
    CalibrationClassAggregate,
    ClaimFindingCounts,
    ClaimFindingPage,
    EvaluationClaims,
    EventPage,
    LogListPage,
    ModelAggregate,
    ObservedServiceKey,
    ObservedServicesPage,
    SpanOverviewAggregate,
    SpanPage,
    TraceEvaluationCoverageAggregate,
    UnsetLogFilterType,
)
from storage.log_content_read import LogContentReadResult, LogContentSearchResult
from storage.logs import (
    LogBatchResult,
    LogIngestionCandidate,
    LogRetirementKeyFingerprintState,
    LogRetirementTarget,
    LogRetirementTargetSet,
)
from storage.spans import SpanRecordOutcome

LOG_DIGEST_CLEANUP_BATCH_SIZE_MIN = 1
LOG_DIGEST_CLEANUP_BATCH_SIZE_MAX = 10_000
LOG_DIGEST_CLEANUP_BATCH_SIZE_DEFAULT = 1_000

LOG_RETIREMENT_TARGET_SET_MAX_LIMIT = 1_000
"""ADR-025 Phase 3 Slice A's own stated scope boundary: the hard ceiling
on `resolve_log_retirement_targets`'s `limit` both `query/api/app.py`'s
request model and `storage.postgres.backend`'s own implementation
enforce -- mirroring `log-lifecycle-control.md`'s "at most 1000 targets
per chunk" figure, applied here as a flat rejection rather than real
chunking."""
"""Independent review follow-up (2026-11-23): `delete_expired_log_batch_digests`'s
own `limit` bounds, part of the Protocol's contract (not vendor-specific,
so they live here rather than in the concrete `storage.postgres` adapter)
-- a single source of truth both `query/api/app.py`'s request-validation
boundary and the storage layer's own defense-in-depth check import,
closing "a caller can bypass the batch bound" (an unvalidated
`limit=-1`/`0`/`1_000_000_000` previously passed straight through both
layers)."""

LOG_ACCESS_AUDIT_CLEANUP_BATCH_SIZE_MIN = 1
LOG_ACCESS_AUDIT_CLEANUP_BATCH_SIZE_MAX = 10_000
LOG_ACCESS_AUDIT_CLEANUP_BATCH_SIZE_DEFAULT = 1_000
"""`delete_expired_log_content_access_audits`'s own `limit` bounds --
deliberately the same figures as the digest cleanup above, because it is
the same kind of operation (a bounded maintenance delete an operator
re-invokes until the backlog drains) and inventing different numbers for
it would imply a difference that does not exist. Defined here, in the
Protocol, so `query/api/app.py`'s request validation and the storage
layer's own defense-in-depth check read one source of truth."""

# ----------------------------------------------------------------------
# ADR-025 Section 6's accepted content-search bounds (docs/storage-query.md,
# "Resource limits (resolved, not merely proposed)"). These live in the
# Protocol, not in the route, for the reason the digest-cleanup bounds
# above already establish: a direct caller of this port must be bounded
# too, not only an HTTP request that happens to pass through
# `query/api/app.py`'s own validation.
#
# They are deliberately SEPARATE constants from the metadata routes'
# `DEFAULT_LIST_LIMIT`/`MAX_LIST_LIMIT`/`MAX_TIME_WINDOW`: a search
# decrypts and literal-scans every eligible row, which is a categorically
# different cost profile from an indexed-timestamp list, and
# docs/storage-query.md is explicit that neither set may be loosened or
# tightened to fit the other.
LOG_SEARCH_MAX_WINDOW_SECONDS = 24 * 60 * 60
LOG_SEARCH_MAX_TEXT_CHARACTERS = 256
"""Unicode CODEPOINTS, not UTF-8 bytes -- `len()` on a `str`, matching
`log_search_request.schema.json`'s own `maxLength`, which is also
codepoints."""
LOG_SEARCH_MAX_PAGE_LIMIT = 100
LOG_SEARCH_DEFAULT_PAGE_LIMIT = 50
"""No accepted figure exists for a DEFAULT page size (ADR-025 fixes only
the 100 maximum), so this reuses the metadata routes' own
`DEFAULT_LIST_LIMIT` value rather than inventing a second convention."""
LOG_SEARCH_MAX_SCANNED_RECORDS = 10_000
LOG_SEARCH_MAX_SCANNED_BYTES = 32 * 1024 * 1024
"""Bytes of DECRYPTED text, counted as UTF-8 -- the thing the budget
exists to bound is plaintext held and scanned in server memory, not
ciphertext read from disk."""


class TelemetryStore(Protocol):
    """One tenant-scoped, durable sink for ingested `ReliabilityEvent`s."""

    async def record_reliability_event(self, event: ReliabilityEvent) -> bool:
        """Persist `event`, deduped on `(tenant_id, event_id)` --
        contracts/v0.1: "Event identity is stable across retries, and
        consumers deduplicate on (tenant_id,event_id)." Delivery is
        at-least-once (`factlama-reliability/worker/outbox_delivery.py`), so
        a replay of an already-stored event is expected, not an error.

        Returns `True` if this call newly inserted the event, `False` if it
        was a replay of an event already stored -- the caller (the ingress
        route) responds 200 either way, per `docs/collector.md`: "returns
        success for replay of the same (tenant_id,event_id)."

        Raises `storage.errors.StorageUnavailableError` if the durable
        store cannot be reached.
        """
        ...

    async def get_reliability_event(
        self, tenant: TenantContext, evaluation_id: str
    ) -> ReliabilityEvent | None:
        """OBS-07's first read route, `GET /v0.1/ai/evaluations/{evaluation_id}`
        (`docs/storage-query.md`): tenant-scoped lookup of the most recently
        received event for `evaluation_id`. Mirrors
        `factlama-reliability/storage/backend.py::StorageBackend.get_result`'s
        contract exactly: returns `None` for a missing *or* cross-tenant
        evaluation id -- "Queries must not expose existence across tenants;
        inaccessible IDs return 404" (`docs/storage-query.md`) -- and `None`
        again if `tenant` is authorized for the whole tenant but narrowed to
        a different project/application than the one this evaluation
        belongs to.

        Raises `storage.errors.StorageUnavailableError` if the durable
        store cannot be reached -- the caller (the query route) maps this
        to a retryable 503, never an unhandled 500 (G6 failure acceptance:
        "bounded storage-outage failures")."""
        ...

    async def list_reliability_events(
        self,
        tenant: TenantContext,
        *,
        since: datetime,
        until: datetime,
        limit: int,
        after: tuple[datetime, str] | None = None,
    ) -> EventPage:
        """OBS-07 stage-3 (2026-10-23, corrected per ADR-021): a bounded,
        tenant/project/application-scoped page of events whose `occurred_at`
        -- the event's own time, not when this service happened to receive
        it -- falls in the half-open window `[since, until)`, newest
        `occurred_at` first. Half-open so two adjacent windows
        (`[a, b)` and `[b, c)`) never both match a row with `occurred_at ==
        b`. `limit` is the caller's already-validated, bounded page size
        (`query/api/app.py` enforces the max before calling this). `after`,
        when given, is the raw `(occurred_at, event_id)` keyset marker from
        a previous page's `EventPage.next_position` -- never a client-
        constructed offset, so concurrent inserts/deletes cannot skip or
        duplicate rows the way an offset-based page could. Binding this
        value to the caller's authenticated scope and originally-resolved
        window, and signing it, is `query/api/cursor.py`'s job, not this
        method's -- a raw position is all the storage layer needs to know.

        Raises `storage.errors.StorageUnavailableError` on a durable-store
        failure, same as `get_reliability_event`."""
        ...

    async def aggregate_reliability_events(
        self, tenant: TenantContext, *, since: datetime, until: datetime
    ) -> list[CalibrationClassAggregate]:
        """OBS-07/14 stage-3 (2026-10-23, corrected per ADR-021):
        calibration-class-grouped score and cost aggregates over the
        half-open event-time window `[since, until)` -- `occurred_at`, not
        `received_at`: "Evaluation aggregate windows use occurred_at, not
        received_at... Late arrivals update their occurrence window
        exactly once." Scoped the same way `list_reliability_events` is.
        Each event contributes to exactly one class's aggregate --
        `(tenant_id, event_id)` is this table's primary key, so a
        redelivered duplicate is already one row before this method ever
        runs, not something it must itself deduplicate. `MIXED` is one more
        class among the returned entries, never merged into the classes
        `calibration_classes` names.

        Raises `storage.errors.StorageUnavailableError` on a durable-store
        failure, same as `get_reliability_event`."""
        ...

    async def delete_reliability_events(
        self,
        tenant_id: str,
        *,
        before: datetime,
        project_id: str | None = None,
        application_id: str | None = None,
    ) -> int:
        """OBS-06 stage-3 (2026-10-23, per explicit project-owner direction):
        permanently deletes every event for `tenant_id` (optionally
        narrowed to `project_id`/`application_id`) with `received_at
        < before`. Returns the number of rows deleted.

        `reliability_events` is currently this table's only durable store
        for this data -- no separate spans/evaluation_links/aggregate
        table exists yet to also delete from (OBS-06's own docstring), so
        deleting here already covers "source and derived" for everything
        this repo persists today; a future spans/links table extends this
        method, not a second one.

        Deliberately takes a raw `tenant_id`, not a `TenantContext`: this
        is an administrative retention operation performed with full
        authority over one tenant's data, not an authenticated end user's
        scoped read -- `TenantContext.authorizes()` has no meaning here.

        Deliberately has no default retention period and no caller yet:
        `before` is always the caller's own explicit decision, never a
        hardcoded constant -- `docs/storage-query.md`'s "Retention is per
        tenant and data class" means the cutoff is a per-call choice, not
        a repo-wide default. Building the sweep/cadence that would call
        this on a schedule (a cron? an admin endpoint? a worker-loop
        tick?) now would mean guessing at an operational choice with
        nothing yet to validate it against -- the same deliberate-gap
        precedent `factlama-reliability/storage/retention.py` already
        established for its own tables.

        Raises `storage.errors.StorageUnavailableError` on a durable-store
        failure, same as every other method here."""
        ...

    async def record_normalized_span(self, span: NormalizedSpan) -> SpanRecordOutcome:
        """ADR-021: persists `span`, identity `(tenant_id, trace_id,
        span_id)`. An exact replay (`span.canonical_content_hash()`
        matches the stored row's) returns `DUPLICATE`, a no-op success,
        never an error. Conflicting content under the same identity
        returns `CONFLICT` without modifying the stored span.

        If `span.evaluation_id` is set, also touches the matching
        `evaluation_links` row (creating it on first touch) -- the
        span-first half of ADR-021's both-order correlation, applying the
        lazy reconciliation-expiry check in the same pass. A detected
        link-scope/reference conflict is logged and dropped; it never
        causes this method to reject the span itself.

        Raises `storage.errors.StorageUnavailableError` on a durable-store
        failure, same as every other method here."""
        ...

    async def get_span_mapping_profile(
        self, tenant_id: str, trace_id: str, span_id: str
    ) -> tuple[str, str] | None:
        """F2 (review-evidence/g6-coverage-fix-review-2026-10-25): the
        `(mapping_version, semconv_version)` an already-stored span of
        this exact identity was normalized under, or `None` if no span
        with this identity is stored yet. The ingress route calls this
        *before* normalizing an incoming span, so a replay of an
        existing identity re-normalizes under its own stored profile
        (ADR-021 paragraph 65) instead of whatever is currently active.

        Raises `storage.errors.StorageUnavailableError` on a durable-store
        failure, same as every other method here."""
        ...

    async def get_trace(self, tenant: TenantContext, trace_id: str) -> AITrace | None:
        """OBS-07's trace-detail read (ADR-021): the tenant/project/
        application-scoped `AITrace` projection for `trace_id` -- its
        spans plus every `evaluation_links` entry sharing that
        `trace_id`, with the lazy reconciliation-expiry check applied (and
        persisted) to each link before deriving the trace-level
        `evaluation_state` summary. Returns `None` when nothing
        authorized exists for this `trace_id` -- a missing trace and an
        inaccessible one are indistinguishable, same existence-privacy
        rule as `get_reliability_event`.

        Raises `storage.errors.StorageUnavailableError` on a durable-store
        failure, same as every other method here."""
        ...

    async def check_log_batch_digest(self, *, tenant_id: str, digest: str) -> LogBatchResult | None:
        """`contracts/v0.1/schemas/log_ingestion_diagnostics.schema.json`:
        "a recognized byte-identical retried export never reaches
        normalization at all." A fast, pre-normalization check: returns
        that batch's ORIGINAL outcome verbatim (`replayed=True`) if
        `digest` is already known for `tenant_id` AND has not yet
        expired, else `None` -- `None` does not guarantee freshness (a
        concurrent racer can still win the authoritative reservation
        before `commit_log_batch` runs); it only means the caller should
        proceed to normalize and call `commit_log_batch`, which
        re-checks authoritatively. Independent review (2026-11-23): an
        expired digest row must never be treated as a replay -- the
        24-hour dedup window is a convenience, not permanent state.

        Raises `storage.errors.StorageUnavailableError` on a durable-store
        failure, same as every other method here."""
        ...

    async def commit_log_batch(
        self,
        *,
        tenant_id: str,
        digest: str,
        candidates: Sequence[LogIngestionCandidate],
        pre_rejected: dict[LogIngestionRejectionReason, int],
    ) -> LogBatchResult:
        """ADR-025 Phase 2: atomically reserves `digest`
        (`INSERT ... ON CONFLICT DO UPDATE ... WHERE expires_at <=
        now()` -- the authoritative, race-safe check; a concurrent
        winner's own result is returned here too, `replayed=True`) and,
        only on a fresh reservation (a brand-new digest, OR one that
        reclaimed an EXPIRED row -- independent review, 2026-11-23: a
        plain `ON CONFLICT DO NOTHING` let an expired row block every
        future resubmission of that exact digest forever, so the 24-hour
        window never actually expired operationally), checks every
        candidate against `log_retired_identities` (using each one's own
        `retirement_check_hmacs` -- a plain read, since Phase 3 is the
        only future writer to that table, so there is no concurrent-
        delete race to resolve in this phase), assigns an `ingestion_seq`
        from `tenant_id`'s own commit-safe watermark to every candidate
        not retired, and persists it -- including, for each accepted
        candidate, its own retirement-identity ALIASES (every configured
        key's own hmac, not just the active one) in the same transaction,
        since a withheld body under the current REDACTED ceiling means
        those cannot be recomputed later. `pre_rejected` is the caller's
        own tally of records that never became a candidate at all (a
        scope/environment/validation failure during normalization,
        before this method is ever called) -- merged with any
        `CONTENT_RETIRED` found here into the FULL original rejected
        breakdown stored alongside the digest, so a later replay via
        `check_log_batch_digest` reports the complete original outcome,
        not just the retirement-check portion.

        Raises `storage.errors.StorageUnavailableError` on a durable-store
        failure, same as every other method here."""
        ...

    async def get_log_retirement_key_fingerprint_state(
        self,
    ) -> LogRetirementKeyFingerprintState:
        """Telemetry-local read for the collector's own startup key-
        fingerprint-completeness gate (`collector.ingress.bootstrap`,
        `docs/collector.md`'s "Key completeness and identity" section).

        Raises `storage.errors.StorageUnavailableError` on a durable-store
        failure, same as every other method here."""
        ...

    async def register_log_retirement_key_fingerprints(self, fingerprints: dict[str, str]) -> None:
        """Persists newly-established fingerprints -- only ever called
        with `collector.processing.log_retirement_identity.
        check_key_completeness`'s own `to_register` return value, and
        only when that call's `problems` was empty (the atomic
        all-or-nothing rule: nothing is registered on a rejected
        startup).

        Independent review (2026-11-23): two concurrent startups can
        both compute `to_register` for the same genuinely-unreferenced
        `key_id` with DIFFERENT configured key material (each reads an
        empty/absent fingerprint record before either has registered).
        This call detects that race atomically: if a concurrent
        registration already persisted a DIFFERENT fingerprint for a
        `key_id` this call is trying to register, raises
        `storage.errors.LogRetirementKeyFingerprintConflictError` for
        the loser -- it never silently keeps whichever value happened to
        land first while reporting success to both.

        Raises `storage.errors.StorageUnavailableError` on a durable-store
        failure, same as every other method here."""
        ...

    async def delete_expired_log_batch_digests(
        self, *, before: datetime, limit: int = LOG_DIGEST_CLEANUP_BATCH_SIZE_DEFAULT
    ) -> int:
        """Bounded cleanup for `log_batch_ingestion_digests` (independent
        review, 2026-11-23): `check_log_batch_digest`/`commit_log_batch`
        already ignore/reclaim an expired row logically, but nothing
        physically removed a row whose digest nobody ever resubmits --
        left unbounded, that table grows forever. Deletes AT MOST `limit`
        rows whose `expires_at < before` in one call, RECHECKING expiry
        against each row's CURRENT state at delete time (independent
        review follow-up, 2026-11-23: a row concurrently reclaimed by
        `commit_log_batch` between this call's own initial selection and
        its actual delete must never be removed just because it matched
        at selection time -- deleting a freshly-reclaimed row would let
        the next retry of that exact batch ingest duplicate records). A
        caller with a larger backlog re-invokes this repeatedly;
        `rowcount < limit` means the backlog for this call is exhausted.
        Returns the number of rows actually deleted. Deliberately takes
        an explicit `before`, no default retention period -- the
        identical "no default, always the caller's own explicit
        decision" discipline `delete_reliability_events` already
        established.

        Raises `ValueError` if `limit` is outside
        `[LOG_DIGEST_CLEANUP_BATCH_SIZE_MIN, LOG_DIGEST_CLEANUP_BATCH_SIZE_MAX]`
        (independent review follow-up, 2026-11-23: a caller passing
        `limit=-1`/`0`/an unbounded value must be rejected here too, not
        only at `query/api/app.py`'s own request-validation boundary --
        a direct caller of this Protocol method, now or in the future,
        gets the same enforcement a request from the HTTP route does).

        Wired into `query/api/app.py`'s own admin-authenticated
        maintenance surface (`POST /v0.1/admin/log-ingestion/cleanup-digests`),
        mirroring `delete_reliability_events`'s own
        `/v0.1/admin/retention/delete` route exactly -- this method is
        not a dangling, uncalled capability; an operator (or, later, a
        scheduled job hitting the same endpoint) is the actual caller,
        same as retention's own admin-triggered design.

        Raises `storage.errors.StorageUnavailableError` on a durable-store
        failure, same as every other method here."""
        ...

    async def resolve_log_retirement_targets(
        self,
        tenant_id: str,
        *,
        log_ids: list[str] | None = None,
        before: datetime | None = None,
        limit: int = 1_000,
        allowed_scopes: frozenset[tuple[str, str]] | None = None,
    ) -> LogRetirementTargetSet:
        """ADR-025 Phase 3 Slice A: resolves the root selection (exactly
        one of `log_ids` -- an explicit `DELETE` request -- or `before`
        -- an `EXPIRE` age cutoff, no default retention period, the
        same "always the caller's explicit decision" discipline
        `delete_reliability_events` already follows) into the FULL
        cross-key-alias-resolved set: starting from the root rows, join
        `log_retirement_identity_aliases` on shared `(tenant_id,
        project_id, application_id, key_id, retirement_hmac)` repeatedly
        until a pass adds no new `log_id` -- `log-lifecycle-control.md`:
        "resolve the transitive alias set to a fixed point." Read-only;
        writes nothing.

        Independent review (2026-11-24, finding 4): every alias lookup
        -- including the `log_ids` root selection itself -- is scoped by
        `tenant_id`. A caller-named `log_id` that does not actually
        belong to `tenant_id` is silently excluded from both
        `root_log_ids` and `targets`, never resolved using another
        tenant's own scoped identity -- `tenant_id` scopes every step of
        resolution, not merely the final read.

        `allowed_scopes` -- a set of `(project_id, application_id)`
        pairs the caller is authorized to resolve within `tenant_id`, or
        `None` for no restriction. Independent review follow-up
        (2026-11-24): the caller's own authorized scope must be applied
        BEFORE querying, not filtered/rejected from results afterward --
        an out-of-scope but EXISTING `log_id` must be indistinguishable
        from a genuinely nonexistent one (same empty result, no
        disclosure of its real stored scope). `allowed_scopes` restricts
        root selection, expiry selection, AND every alias-expansion step,
        not only the final read; an empty `allowed_scopes` short-circuits
        to an empty result without issuing any query at all.

        Raises `ValueError` if neither or both of `log_ids`/`before` are
        given. Raises `storage.errors.LogRetirementTargetSetTooLargeError`
        if the resolved set exceeds `limit` -- checked against the
        INITIAL root set as well as every expansion step, rather than
        silently truncating it (this phase's own stated scope boundary:
        no chunked/resumable deletion yet). Raises
        `storage.errors.LogRetirementIdentityMissingError` if any root
        `log_id` has zero `log_retirement_identity_aliases` rows at all
        (every accepted ingestion candidate writes at least one; a
        missing inventory is a real anomaly, never silently treated as
        "nothing to retire for this one") -- only ever raised for a
        root `log_id` that already passed the `allowed_scopes` filter,
        so this can never disclose an out-of-scope record either.

        Raises `storage.errors.StorageUnavailableError` on a durable-store
        failure, same as every other method here."""
        ...

    async def apply_log_retirements(
        self,
        tenant_id: str,
        command_id: str,
        *,
        targets: list[LogRetirementTarget],
        reason: str,
    ) -> int:
        """ADR-025 Phase 3 Slice A: the LOCAL half of deletion/expiry.

        Independent review (2026-11-24, findings 1/5): the original
        version trusted the caller completely -- no check that
        `lifecycle.backend.LogLifecycleAuthorityStore.retire_log_records`
        had ever actually journaled this command, and no check that a
        REUSED `command_id` still carried the SAME `reason`/`targets`
        manifest. Fixed: this call now requires authenticated proof,
        fetched from the authority itself (never caller-supplied,
        never skippable), BEFORE touching any local state:
        (1) `(tenant_id, command_id)` must resolve to a
        `DECISION_DURABLE` `LOG_RETIREMENT` journal entry -- raises
        `storage.errors.LogRetirementNotJournaledError` otherwise;
        (2) that entry's own `reason` and
        `storage.logs.log_retirement_target_fingerprint(targets)` must
        match EXACTLY what this call is submitting -- raises
        `storage.errors.LogRetirementManifestConflictError` on any
        mismatch, including a changed `reason` under a reused
        `command_id`; (3) the journaled `deployment_id`'s CURRENT
        fencing state (re-read fresh, never assumed from journal time)
        must be `FENCED` -- raises
        `storage.errors.LogRetirementNotFencedError` otherwise. This
        means a real `authority_client` (constructor-injected on the
        concrete adapter) is required; calling this without one fails
        closed, never silently skips verification.

        Only once verified: one transaction, idempotent on
        `(tenant_id, command_id)` via `log_retirement_command_ledger`
        (a replay is a pure no-op locally, returning `0`) --
        `INSERT ... ON CONFLICT DO NOTHING` into `log_retired_identities`
        for every target; every target whose `log_id` is still live has
        `normalized_logs.body_status` AND `log_content.body_status` set
        to `DELETED`/`EXPIRED` (`reason`-dependent; independent review
        finding 6 -- the original version left `log_content` untouched),
        `log_content`'s deferred-encryption columns cleared, and a
        durable `log_retirement_tombstones` row inserted (finding 6's
        "promised log-ID tombstone"). After the local transaction
        commits (fresh or replayed), reports back to the authority via
        `acknowledge_log_retirement_applied` -- attempted on EVERY call,
        not only a fresh one, so a prior acknowledgment failure after a
        successful local apply is retried on the next call rather than
        permanently lost. Returns the number of `normalized_logs` rows
        newly tombstoned by this call (`0` on a replay).

        Raises `storage.errors.StorageUnavailableError` on a durable-store
        failure, same as every other method here."""
        ...

    async def offboard_purge_tenant(
        self, tenant_id: str, command_id: str, *, operator_fingerprint: str
    ) -> TenantOffboardingReceipt:
        """ADR-025 Phase 3 Slice C: the LOCAL half of tenant offboarding
        -- the live-telemetry analog of `apply_log_retirements` above,
        mirroring its own "authenticate against the authority before
        mutating anything" discipline exactly.

        Requires `(tenant_id, command_id)` to already resolve to a
        `DECISION_DURABLE` (or already `LIVE_PURGED`) `TENANT_OFFBOARD`
        decision, fetched from the authority itself -- raises
        `storage.errors.TenantOffboardingNotJournaledError` otherwise.

        Independent review (2026-11-26, Slice C follow-up finding 2):
        if the decision is ALREADY `LIVE_PURGED`, returns the saved
        receipt immediately and never touches telemetry again -- a
        retry of an already-completed purge must not require its
        ORIGINAL fence still hold, since the deployment may have
        validly reopened (and advanced generation) once this purge was
        durably acknowledged. The fence/identity re-checks below apply
        only to a still-pending (`DECISION_DURABLE`) purge.

        Independent review (2026-11-26, finding 1): verifies THIS
        store's own LOCAL `database_incarnation` marker matches the
        decision's bound `deployment_id`/`database_incarnation_id`
        BEFORE purging anything -- raises
        `storage.errors.TenantOffboardingIdentityMismatchError`
        otherwise ("an empty database from another deployment
        acknowledged the purge while the source still contained the
        tenant's log"). Independent review (2026-11-26, finding 2):
        re-verifies, fresh, that the bound deployment is CURRENTLY
        `FENCED` at the bound generation -- raises
        `storage.errors.TenantOffboardingNotFencedError` otherwise
        ("require the matching maintenance fence when executing it").

        Only once both identity checks pass: purges this tenant's full
        live ADR-025 footprint (every table `storage.postgres.backend.
        ADR025_TENANT_SCOPED_TABLES` names), then verifies it is
        actually empty -- raises
        `storage.errors.TenantOffboardingPurgeIncompleteError` if
        anything remains, rather than trusting the deletes alone. Only
        once verified empty: acknowledges completion to the authority
        (passing the same verified binding, which the authority
        independently re-checks against its own stored decision),
        which durably records `LIVE_PURGED` and returns the resulting
        receipt.

        Idempotent and safely retryable end to end -- a retry after a
        crash at any point re-verifies, re-purges (a no-op once
        empty), and re-acknowledges (a no-op once already recorded).

        Raises `storage.errors.StorageUnavailableError` on a
        durable-store failure, same as every other method here."""
        ...

    async def count_pending_evaluation_links(self, *, now: datetime) -> int:
        """OBS-11: a global (never tenant-scoped -- this is an
        operational health signal for `/metrics`, not a tenant-facing
        read) count of `evaluation_links` genuinely still `PENDING` --
        the real "pending work" backlog ADR-021's lazy-expiry design
        produces, distinct from `obs_reconciliation_expired_total`'s
        count of transitions that already happened. Matches
        `storage.correlation.apply_lazy_expiry`'s own boundary exactly: a
        row whose stored `state` still reads `PENDING` but whose
        `expires_at` has already passed is stale, not pending, and must
        not be counted here even though no read has touched it yet to
        flip it.

        Raises `storage.errors.StorageUnavailableError` on a durable-store
        failure, same as every other method here."""
        ...

    async def aggregate_spans(
        self, tenant: TenantContext, *, since: datetime, until: datetime
    ) -> SpanOverviewAggregate:
        """OBS-05/06's span-derived aggregate (`docs/LOW_LEVEL_IMPLEMENTATION.md`'s
        `GET /v0.1/ai/overview` row): request count, error rate, latency
        p50/p95, token totals and cost over the half-open window
        `[since, until)` of `spans.started_at`. Scoped the same way
        `aggregate_reliability_events` is. See `storage.aggregates.
        SpanOverviewAggregate`'s own docstring for the exact formulas.

        Raises `storage.errors.StorageUnavailableError` on a durable-store
        failure, same as every other method here."""
        ...

    async def aggregate_models(
        self, tenant: TenantContext, *, since: datetime, until: datetime
    ) -> list[ModelAggregate]:
        """OBS-05/06's span-derived aggregate (`docs/LOW_LEVEL_IMPLEMENTATION.md`'s
        `GET /v0.1/ai/models` row): the same per-group statistics as
        `aggregate_spans`, grouped by `(provider_id, model_id,
        model_version)`, retaining an explicit unknown bucket (all three
        `None`) rather than dropping unattributed spans.

        Raises `storage.errors.StorageUnavailableError` on a durable-store
        failure, same as every other method here."""
        ...

    async def list_observed_services(
        self,
        tenant: TenantContext,
        *,
        since: datetime,
        until: datetime,
        limit: int,
        after: ObservedServiceKey | None = None,
    ) -> ObservedServicesPage:
        """Phase 4 (ADR-025 discovery): the distinct `(project_id,
        application_id, service_namespace, service_name, environment)`
        combinations observed across BOTH `normalized_logs` and spans,
        scope-intersected in SQL (`tenant`/`project_id`/`application_id`
        baked into the query itself, never filtered after) and windowed
        to `[since, until)`. Independent review (2026-11-25, finding 7):
        grouped by the FULL scoped tuple, not merely `(service_name,
        environment)` -- two different applications sharing a service
        name and environment are two distinct, independently discovered
        entries, never collapsed into one; `service_namespace`/
        `service_name`/`environment` preserve `None` exactly as stored,
        never converted to a literal sentinel string. Keyset-paginated
        (`SpanPage`'s own shape) -- `entries.maxItems` alone is never
        treated as a complete-result bound without a continuation.

        Raises `storage.errors.StorageUnavailableError` on a durable-store
        failure, same as every other method here."""
        ...

    async def read_log_content(
        self,
        tenant: TenantContext,
        *,
        log_id: str,
        actor_fingerprint: str,
        request_id: str,
        audit_retention_seconds: int,
    ) -> LogContentReadResult:
        """ADR-025 Phase 4 item 3 (read side): the authorized, audited
        single-record content read.

        Enforces ADR-025 Section 4's three independent conditions on THIS
        request -- the distinct read grant, currently content-capable
        capture policy, and exact stored scope -- and audits the outcome
        durably BEFORE releasing anything (Section 5: "If audit
        persistence fails, release neither content nor body-derived
        matches/counts"). Expiry is decided before decryption.

        Never raises for an unauthorized or absent record: those are
        bounded `LogContentReadOutcome` values on the result, so one
        uniform response shape covers them and no caller can distinguish
        an out-of-scope record from an absent one. Raises
        `storage.log_content_read.LogContentAuditUnavailableError` if the
        audit cannot be persisted, and `StorageUnavailableError` if the
        lookup itself fails."""
        ...

    async def read_log_ingestion_watermark(self, tenant_id: str) -> int:
        """This tenant's current `log_ingestion_counters.committed_through_seq`
        -- the commit-safe ingestion watermark a search fixes on its first
        page so later arrivals never reshuffle an in-progress query
        (ADR-025 Section 6; `contracts/ingestion_watermark_reference.py`
        is the accepted mechanism's own authoritative specification).

        A plain, unlocked read, which is safe BY CONSTRUCTION rather than
        by timing: nothing ever advances this counter except the single
        ingestion transaction that commits the records it covers, in that
        same commit, so the value read here can never be a boundary some
        still-pending lower sequence number will later violate. That is
        the whole point of round 7's rejection of a standalone sequence
        or a reservation ledger.

        Returns `0` for a tenant with no counter row -- no log has ever
        been ingested for it, and `normalized_logs.ingestion_seq` starts
        at 1, so a watermark of 0 correctly makes every record ineligible
        rather than making an un-ingested tenant's search unbounded.

        Raises `storage.errors.StorageUnavailableError` on a durable-store
        failure, same as every other method here."""
        ...

    async def search_log_content(
        self,
        tenant: TenantContext,
        *,
        since: datetime,
        until: datetime,
        search_text: str,
        limit: int,
        ingestion_high_water_mark: int,
        actor_fingerprint: str,
        request_id: str,
        audit_retention_seconds: int,
        service_namespace: str | UnsetLogFilterType | None = UNSET_LOG_FILTER,
        service_name: str | UnsetLogFilterType | None = UNSET_LOG_FILTER,
        environment: str | UnsetLogFilterType | None = UNSET_LOG_FILTER,
        after: tuple[datetime, str] | None = None,
    ) -> LogContentSearchResult:
        """ADR-025 Phase 4 item 3 slice 2: the bounded, audited literal
        search over retained, permitted log bodies.

        `read_log_content`'s own three independent ADR-025 Section 4
        conditions apply unchanged and are checked on THIS request -- the
        distinct read grant, currently content-bearing capture policy, and
        exact stored scope as query predicates, never a filter over a
        fetched result. A body reference is not authorization and neither
        is a cursor.

        **Search semantics** (ADR-025 Section 6, accepted as final):
        case-sensitive literal substring over the retained permitted
        message. No regex, wildcard, tokenization or Unicode
        normalization; `%`, `_`, quotes and backslashes are ordinary
        characters, which is a direct consequence of the match being
        evaluated in Python against decrypted plaintext rather than by any
        SQL pattern operator. An empty `search_text` applies no text
        restriction at all (every eligible record matches). Time, scope,
        service and environment predicates combine with AND.

        `service_namespace`/`service_name`/`environment` take the same
        three states `list_logs` documents (`UNSET_LOG_FILTER` / `None` /
        a `str`), for the same reason.

        **Bounds.** At most `limit` matches (capped at
        `LOG_SEARCH_MAX_PAGE_LIMIT`), and the scan stops at
        `LOG_SEARCH_MAX_SCANNED_RECORDS` eligible records or
        `LOG_SEARCH_MAX_SCANNED_BYTES` of decrypted text, whichever comes
        first. Stopping early is never reported as exhaustion: the result
        carries `exhausted=False` and a `last_scanned_position` to
        continue from.

        **Audit before release.** The audit row -- including the bounded
        set of released log ids -- commits BEFORE this returns anything.
        Decryption necessarily happens first (a search cannot know which
        ids it released until it has matched them), but decryption into
        server memory is not release; nothing reaches a caller unless the
        audit committed. Raises
        `storage.log_content_read.LogContentAuditUnavailableError` when it
        cannot, so there is no code path on which matches or scan counts
        escape an unaudited execution.

        Never raises for an unauthorized caller: denials are bounded
        `LogContentSearchOutcome` values on the result, audited like every
        other outcome. Raises `StorageUnavailableError` if the scan itself
        fails."""
        ...

    async def delete_expired_log_content_access_audits(
        self, *, now: datetime, limit: int = LOG_ACCESS_AUDIT_CLEANUP_BATCH_SIZE_DEFAULT
    ) -> int:
        """Delete up to `limit` access-audit rows whose own stored
        `retention_cutoff_at` has been reached, returning how many were
        deleted (`deleted_count < limit` means the backlog is drained).

        ADR-025 Section 5: "Define audit retention independently from body
        retention." Each row's cutoff was computed from the retention
        period configured when it was WRITTEN, so this sweep reads the
        row's own stored deadline and never recomputes one from current
        configuration -- a later configuration change can therefore never
        retroactively shorten an already-written row's obligation.

        `now` rather than an operator-chosen `before`: unlike tenant data
        retention (`delete_reliability_events`, which deliberately has no
        default cutoff), "this row's own recorded deadline has passed" is
        already absolute and leaves nothing for an operator to choose. A
        caller may still pass a different instant, which is what makes the
        boundary testable.

        Independent of body lifecycle in both directions: body expiry and
        body deletion never delete an audit row, and this never touches
        `log_content`. Tenant offboarding is the separate, explicitly
        accepted exception that purges a tenant's audit footprint ahead of
        these cutoffs.

        Raises `storage.errors.StorageUnavailableError` on a durable-store
        failure, and `ValueError` for a `limit` outside
        `[LOG_ACCESS_AUDIT_CLEANUP_BATCH_SIZE_MIN,
        LOG_ACCESS_AUDIT_CLEANUP_BATCH_SIZE_MAX]`."""
        ...

    async def list_logs(
        self,
        tenant: TenantContext,
        *,
        since: datetime,
        until: datetime,
        limit: int,
        service_namespace: str | UnsetLogFilterType | None = UNSET_LOG_FILTER,
        service_name: str | UnsetLogFilterType | None = UNSET_LOG_FILTER,
        environment: str | UnsetLogFilterType | None = UNSET_LOG_FILTER,
        after: tuple[datetime, str] | None = None,
    ) -> LogListPage:
        """Phase 4 item 1 (ADR-025 metadata log list): a bounded,
        tenant/project/application-scoped page of `normalized_logs` rows
        whose `effective_event_time` falls in the half-open window
        `[since, until)`, newest first -- `list_reliability_events`'s own
        equivalent, same keyset-pagination contract (`after` is the
        previous page's last `(effective_event_time, log_id)`).

        `service_namespace`/`service_name`/`environment` each take one of
        three states, matching `log_list_request.schema.json`'s own
        documented discipline exactly: `UNSET_LOG_FILTER` (the default --
        "All," no restriction on this dimension at all), `None` (filter to
        exactly the rows where this column `IS NULL`), or a `str` (filter
        to exactly this value). A caller MUST pass `UNSET_LOG_FILTER`
        explicitly to mean "no filter" -- there is no implicit default
        that collapses with `None`, since `None` is itself a real,
        distinct, meaningful filter value here.

        Only the columns `log_list_response.schema.json`'s own item shape
        actually renders are selected in SQL -- never a full-row select
        that would also read `retirement_hmac`/`retirement_key_id`/
        `tenant_id`/etc. into memory for a metadata-only read path.

        Raises `storage.errors.StorageUnavailableError` on a durable-store
        failure, same as every other method here."""
        ...

    async def list_spans(
        self,
        tenant: TenantContext,
        *,
        since: datetime,
        until: datetime,
        limit: int,
        after: tuple[datetime, str] | None = None,
    ) -> SpanPage:
        """`GET /v0.1/ai/requests`'s backing query: a bounded, tenant/
        project/application-scoped page of spans whose `started_at` falls
        in the half-open window `[since, until)`, newest first --
        `list_reliability_events`'s own span-level equivalent, same
        keyset-pagination contract (`after` is the previous page's last
        `(started_at, span_id)`; `limit` is the caller's already-validated
        page size). See `storage.aggregates.SpanPage`'s own docstring for
        why one span is "one request" here.

        Raises `storage.errors.StorageUnavailableError` on a durable-store
        failure, same as every other method here."""
        ...

    async def get_evaluation_claims(
        self, tenant: TenantContext, evaluation_id: str
    ) -> EvaluationClaims | None:
        """ADR-022: the claim findings recorded for one evaluation, scoped
        to the caller's tenant/project/application.

        `None` means no evaluation is visible in this scope -- a missing
        evaluation and an inaccessible one are indistinguishable, the same
        existence-privacy rule as `get_reliability_event`.

        A found evaluation reports `projection_available=False` when its
        producer sent no claim projection; that is a different result from
        a projection carrying zero claims, and callers must render the two
        differently (ADR-022: "distinguish zero findings from missing
        projection data").

        Raises `storage.errors.StorageUnavailableError` on a durable-store
        failure, same as every other method here."""
        ...

    async def aggregate_claim_findings(
        self, tenant: TenantContext, *, since: datetime, until: datetime
    ) -> ClaimFindingCounts:
        """ADR-022: claim findings summed over every in-scope evaluation
        whose `occurred_at` falls in the half-open window
        `[since, until)` -- the same event-time window
        `aggregate_reliability_events` uses, so claim counts and
        verdict/score counts describe the same evaluation set.

        See `storage.aggregates.ClaimFindingCounts` for the
        unavailable/zero/populated triple the result keeps distinct.

        Raises `storage.errors.StorageUnavailableError` on a durable-store
        failure, same as every other method here."""
        ...

    async def list_claim_findings(
        self,
        tenant: TenantContext,
        *,
        since: datetime,
        until: datetime,
        limit: int,
        after: tuple[datetime, str] | None = None,
    ) -> ClaimFindingPage:
        """`GET /v0.1/ai/claims`'s backing query: a bounded, tenant/
        project/application-scoped page of individual claim findings
        belonging to evaluations whose `occurred_at` falls in the
        half-open window `[since, until)` -- the exact same evaluation
        set `aggregate_claim_findings` sums over, so this drill-down list
        and its own aggregate panel always describe the same claims.
        Newest `received_at` first, `(received_at, claim_id)` keyset
        pagination (`list_spans`'s own shape).

        Still no claim text, evidence or free-form rationale (ADR-022) --
        only claim identity, status and bounded rationale code, plus the
        `evaluation_id` each row belongs to so a caller can navigate on.

        Raises `storage.errors.StorageUnavailableError` on a durable-store
        failure, same as every other method here."""
        ...

    async def aggregate_trace_evaluation_coverage(
        self, tenant: TenantContext, *, since: datetime, until: datetime
    ) -> TraceEvaluationCoverageAggregate:
        """OBS-05/06's span-derived aggregate (`docs/LOW_LEVEL_IMPLEMENTATION.md`'s
        `GET /v0.1/ai/overview` row's own "reliability coverage" cell):
        one count per `EvaluationState` across every distinct `trace_id`
        with at least one span in the half-open window `[since, until)`
        of `spans.started_at`. See `storage.aggregates.
        TraceEvaluationCoverageAggregate`'s own docstring for the
        deliberate read-only/no-lazy-expiry scope of this aggregate.

        Raises `storage.errors.StorageUnavailableError` on a durable-store
        failure, same as every other method here."""
        ...
