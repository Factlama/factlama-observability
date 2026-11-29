"""ADR-025 Phase 3, Slice B: the candidate reconciliation runner's core
logic -- CLI-independent so it is unit-testable without spawning a
process (`restore/reconciliation_runner.py` is the thin CLI wrapper).

Deliberately a NEW top-level package, not under any of `pyproject.toml`'s
`root_packages` (`schemas, sdk, collector, storage, query, operations,
lifecycle`) -- unconstrained by any import-linter contract, so it can
import both `lifecycle.postgres.backend`'s concrete adapter and
`storage.postgres.backend`'s concrete adapter directly, the same way
each service's own `bootstrap.py` is the exempted composition root
within its package.

A "candidate" is physically just another instance of the exact
telemetry schema (`storage/postgres/tables.py`) -- this module talks to
it via a plain `PostgresTelemetryStore` pointed at a different database
URL, never a dedicated "candidate engine" module.
"""

import logging
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncEngine

from collector.processing.log_retirement_identity import key_fingerprint
from lifecycle.backend import LogLifecycleAuthorityStore
from lifecycle.errors import LifecycleError
from lifecycle.records import (
    LogRetirementTarget,
    RestoreSessionStatus,
    RetirementEventExportRecord,
)
from storage.errors import (
    CandidateAliasInventoryIncompleteError,
    CandidateAttemptSupersededError,
    CandidateIdentityUnverifiedError,
)
from storage.logs import RetirementMatchRule
from storage.postgres.backend import PostgresTelemetryStore
from storage.postgres.incarnation import PostgresDatabaseIncarnationReader
from storage.postgres.schema_compatibility import (
    verify_candidate_fence_schema,
    verify_write_path_schema,
)
from storage.postgres.tables import (
    candidate_identity,
    candidate_restore_progress,
    log_retirement_key_fingerprints,
)

logger = logging.getLogger(__name__)

# Mirrors the per-command cap precedent (`LOG_RETIREMENT_TARGET_SET_MAX_LIMIT`)
# -- how many authority-exported records this runner reads per page. Not a
# SQL batch-write size: each target is replayed (and its own progress
# advanced) in its own bounded transaction, so a crash loses at most one
# target's worth of unrecorded progress, never a whole page.
RUNNER_PAGE_SIZE = 500

# Independent review (2026-11-25, finding 2): the authority can change
# mid-pass (a concurrent admin action retires a tenant the runner already
# classified ENROLLED). `reconcile()` re-runs its ENTIRE tenant pass
# whenever the authority's own change epoch moved between the start and
# the end of that pass, rather than trusting a classification read at the
# start of a long-running reconciliation. A fixed cap keeps a pathologically
# fast-changing authority from looping forever instead of failing closed.
MAX_RECONCILIATION_ATTEMPTS = 10

# ADR-025 Phase 3 Slice B §5: this runner's own `operator_fingerprint`
# when it journals an `EXPIRE` retirement on behalf of restored-content
# policy (never an operator-attested action -- machine-triggered,
# deterministic, no human judgment involved). `retire_log_records`
# always requires a non-empty fingerprint regardless of actor type.
_RESTORE_RUNNER_OPERATOR_FINGERPRINT = "restore-reconciliation-runner"


def _journaled_match_rule(record: RetirementEventExportRecord) -> RetirementMatchRule:
    """The rule the authority durably journaled for this event."""
    return RetirementMatchRule(record.match_rule)


async def provision_candidate_identity(
    engine: AsyncEngine,
    *,
    candidate_incarnation_id: str,
    restore_session_id: str,
    deployment_id: str,
) -> None:
    """The genuinely out-of-band provisioning step
    `CandidateReconciliationRunner.ensure_candidate_identity` now
    REQUIRES to have already run. An operator (or restore-runbook
    tooling) calls this directly against the restored candidate,
    immediately after `pg_restore`, before the reconciliation runner or
    the CLI wrapping it ever connects to it -- the same deliberate
    separation `storage.postgres.incarnation.install_initial_local_incarnation`
    already establishes for a brand-new deployment's first database.

    Idempotent for a repeated call with the SAME values (resuming
    provisioning after a crash); refuses outright (raises
    `ReconciliationBlockedError`) if this database is already tagged
    for a DIFFERENT session/incarnation -- never silently retagged."""
    async with engine.begin() as conn:
        existing = (await conn.execute(select(candidate_identity))).first()
        if existing is not None:
            if (
                existing.candidate_incarnation_id != candidate_incarnation_id
                or existing.restore_session_id != restore_session_id
                or existing.deployment_id != deployment_id
            ):
                raise ReconciliationBlockedError(
                    f"this candidate database is already tagged for a different restore "
                    f"(incarnation {existing.candidate_incarnation_id!r}, session "
                    f"{existing.restore_session_id!r}) -- refusing to retag it for session "
                    f"{restore_session_id!r}"
                )
            return
        await conn.execute(
            pg_insert(candidate_identity).values(
                candidate_incarnation_id=candidate_incarnation_id,
                restore_session_id=restore_session_id,
                deployment_id=deployment_id,
                created_at=_now(),
            )
        )


class ReconciliationBlockedError(Exception):
    """Raised for any fail-closed reason reconciliation cannot proceed:
    a candidate already claimed by a different restore, an unknown
    tenant, a missing or changed key fingerprint, or a restore session
    that is not `ACTIVE`. Never caught and silently skipped -- the CLI's
    own exit code must reflect this."""


def _now() -> datetime:
    return datetime.now(timezone.utc)


@dataclass(frozen=True)
class TenantReconciliationResult:
    tenant_id: str
    state: str  # PURGED | REPLAYED | BLOCKED
    completed: bool = True
    """Whether this tenant's journal is fully discharged.

    Consolidated finding 8: a tenant with a skipped, unverified command
    is NOT complete even though its verified entries replayed cleanly,
    and the SESSION-wide proof must not be published while any tenant is
    incomplete -- not merely while one is BLOCKED. Reporting a clean pass
    while a tenant was incomplete is what let the two states diverge
    (model section 5)."""
    through_revision: int = 0
    tombstoned: int = 0
    block_reason: str | None = None


@dataclass
class ReconciliationSummary:
    session_id: str
    candidate_incarnation_id: str
    tenant_results: list[TenantReconciliationResult] = field(default_factory=list)

    @property
    def incomplete(self) -> bool:
        """Any tenant whose journal is not fully discharged. The
        session-wide completion proof requires this to be false, which is
        strictly stronger than `not blocked` (consolidated finding 8)."""
        return any(not r.completed for r in self.tenant_results)

    @property
    def blocked(self) -> bool:
        """Promotion (a later increment) must never proceed if any
        tenant was blocked -- this is the single property it checks."""
        return any(r.state == "BLOCKED" for r in self.tenant_results)


class CandidateReconciliationRunner:
    """Reconciles one isolated restore candidate against the
    independent authority's own exported history for one restore
    session. Two explicit connections, never conflated: `authority`
    and `candidate_store`/`candidate_engine` (the isolated restore
    target this runner purges/replays into).

    ADR-025 Phase 3 Slice B §5: `authority` is read-mostly, with TWO
    deliberate exceptions -- `retire_log_records(..., reason="EXPIRE")`,
    issued on this runner's own behalf (never operator-attested, see
    `_RESTORE_RUNNER_OPERATOR_FINGERPRINT`) when restored-content policy
    discovers content past its own expiry deadline; and
    `acknowledge_candidate_reconciliation_complete`, published ONLY
    once an entire pass is genuinely clean (see `reconcile()`'s own
    docstring). Every OTHER authority call here stays a pure read;
    acknowledgements (`acknowledge_restore_tenant_progress`) record
    facts, never operator decisions.

    `configured_retirement_keys` is the ACTUAL runtime key material the
    promoted collector will use (e.g. parsed from the same
    `FACTLAMA_LOG_RETIREMENT_KEYS` env var) -- independent review
    follow-up (2026-11-25): comparing the candidate's own, possibly
    backup-inherited fingerprint table against the authority registry
    was never sufficient; it proves nothing about what is ABOUT to be
    promoted. `reconcile()` fingerprints this material directly
    (`collector.processing.log_retirement_identity.key_fingerprint`,
    the exact function the collector's own startup gate uses) and
    checks it against the authority on every attempt."""

    def __init__(
        self,
        authority: LogLifecycleAuthorityStore,
        candidate_store: PostgresTelemetryStore,
        candidate_engine: AsyncEngine,
        *,
        configured_retirement_keys: dict[str, bytes],
    ) -> None:
        self._authority = authority
        self._configured_retirement_keys = configured_retirement_keys
        self._incarnation_reader = PostgresDatabaseIncarnationReader(candidate_engine)
        self._candidate_store = candidate_store
        self._engine = candidate_engine

    async def _session_or_blocked(self, session_id: str) -> RestoreSessionStatus:
        try:
            status = await self._authority.get_restore_session(session_id)
        except LifecycleError as exc:
            raise ReconciliationBlockedError(
                f"could not read restore session {session_id!r}: {exc}"
            ) from exc
        if status is None:
            raise ReconciliationBlockedError(f"no such restore session {session_id!r}")
        return status

    async def _register_attempt(self, session_id: str, status: RestoreSessionStatus) -> str:
        """Register with the authority, then claim the candidate locally.

        Order matters. The authority's registration is what invalidates
        the previous completion proof; the local claim is what fences a
        superseded runner's WRITES (round 7, finding 1). A failure
        between the two leaves the proof invalidated and the candidate
        unclaimed, which is the safe direction: nothing can be
        finalized, and no runner believes it owns the database."""
        try:
            attempt = await self._authority.begin_candidate_reconciliation_attempt(
                session_id, candidate_incarnation_id=status.candidate_incarnation_id
            )
        except LifecycleError as exc:
            raise ReconciliationBlockedError(
                f"could not begin a reconciliation attempt for session {session_id!r}: {exc}"
            ) from exc
        # Round 8, finding 5: "Check 0017 before claiming the candidate."
        # The claim writes the fence table, and readiness used to pass
        # with that table absent entirely -- an unfenced candidate is
        # exactly how a superseded runner destroyed live ciphertext. Only
        # the claim's OWN capability is checked here; the rest of the gate
        # runs before any replay work. Deliberately AFTER authority
        # registration, so a candidate we are about to refuse still has
        # its stale completion proof invalidated (round 7, finding 2).
        fence_problems = await verify_candidate_fence_schema(self._engine)
        if fence_problems:
            raise ReconciliationBlockedError(
                "this candidate cannot be fenced for reconciliation: " + " ".join(fence_problems)
            )
        try:
            await self._candidate_store.claim_candidate_reconciliation_attempt(
                candidate_incarnation_id=status.candidate_incarnation_id,
                session_id=session_id,
                attempt_id=attempt.attempt_id,
                attempt_seq=attempt.attempt_seq,
            )
        except (CandidateIdentityUnverifiedError, CandidateAttemptSupersededError) as exc:
            # Round 8, findings 1 and 4: both are fail-closed refusals
            # decided inside the claim's own transaction -- a wrong
            # database was never written to, and a superseded attempt
            # never took ownership. Surfaced as a blocked session rather
            # than a crash, and the attempt is left not-COMPLETE so
            # nothing can be finalized on it.
            raise ReconciliationBlockedError(str(exc)) from exc
        return attempt.attempt_id

    async def begin_attempt(self, session_id: str) -> str:
        """Register a reconciliation attempt and invalidate any previous
        completion proof, returning the new `attempt_id`.

        Independent review (2026-11-28, round 7, finding 2, High): the
        CLI must call this BEFORE its candidate-identity and
        incarnation-marker preflight. Those steps can fail, and while
        registration happened only inside `reconcile()`, a failed CLI
        recheck left the previous proof usable -- the operator saw a
        failed run and finalization still accepted the old receipt.

        Separated from `reconcile()` rather than duplicated: a direct
        `reconcile()` call still registers its own attempt when none is
        supplied, so there is one registration path, not two."""
        status = await self._session_or_blocked(session_id)
        return await self._register_attempt(session_id, status)

    async def reconcile(
        self, session_id: str, attempt_id: str | None = None
    ) -> ReconciliationSummary:
        """Entry point.

        Independent review (2026-11-27, round 5, finding 4, High): ANY
        outcome that is not a genuinely clean pass -- a raised
        `ReconciliationBlockedError` or a summary with a blocked tenant
        -- revokes this session's durable completion proof before
        returning. Completion asserts a CURRENT fact about this
        candidate, and a pass that cannot re-establish it must take it
        away. Previously an earlier clean pass's receipt simply stayed
        behind: reconciling successfully, regressing the candidate's
        schema, and reconciling again correctly BLOCKED, yet
        finalization still succeeded on the stale proof.

        Revoking on the raising path matters as much as on the blocked
        summary: every session-wide precondition below (candidate
        identity, incarnation marker, schema compatibility) raises
        rather than returning a summary, and those are exactly the
        re-checks a promotion must not be able to skip.

        See `_reconcile_checked` for what the pass itself does."""
        status = await self._session_or_blocked(session_id)
        # Round 6, finding 4: the attempt -- which atomically invalidates
        # the previous completion -- is registered BEFORE anything about
        # the candidate is checked. Everything after this point can fail,
        # pause or be killed without leaving a usable stale proof behind.
        # Round 7, finding 2: the CLI registers it even earlier, before
        # its own preflight, and passes it in here.
        if attempt_id is None:
            attempt_id = await self._register_attempt(session_id, status)

        try:
            summary = await self._reconcile_checked(session_id, attempt_id)
        except ReconciliationBlockedError:
            await self.fail_attempt(session_id, attempt_id)
            raise
        if summary.blocked:
            await self.fail_attempt(session_id, attempt_id)
        return summary

    async def fail_attempt(self, session_id: str, attempt_id: str) -> None:
        """Record this attempt as FAILED. Best-effort by design: the
        previous completion was already invalidated when the attempt was
        registered, and finalization refuses on an `IN_PROGRESS` attempt
        too, so a failure to reach the authority here cannot resurrect a
        stale proof -- it only loses the distinction between "still
        running" and "ran and failed". Never masks the original block,
        which is what the caller is reporting."""
        try:
            await self._authority.fail_candidate_reconciliation_attempt(session_id, attempt_id)
        except LifecycleError:
            logger.exception(
                "could not record reconciliation attempt %s for session %s as failed; "
                "finalization still refuses while the attempt is not COMPLETE",
                attempt_id,
                session_id,
            )

    async def _reconcile_checked(self, session_id: str, attempt_id: str) -> ReconciliationSummary:
        """Raises `ReconciliationBlockedError` for a
        fail-closed precondition (unknown/non-ACTIVE session, candidate
        already claimed by a different restore, a missing/mismatched
        database incarnation marker, a configured retirement key the
        authority cannot vouch for, or the authority changing on every
        single attempt without ever settling); records a per-tenant
        `BLOCKED` result (never raises) for a tenant-scoped problem
        (missing/changed key, unknown tenant, incomplete alias
        inventory), so one tenant's block does not prevent OTHER tenants
        from being reconciled -- the summary's own `.blocked` property is
        what a later promotion step must check before proceeding.

        Independent review (2026-11-25, finding 2): re-runs its entire
        tenant pass whenever the authority's `current_authority_change_epoch`
        moved between the start and the end of that pass -- a tenant
        classified `ENROLLED` at the start of a long pass, then retired
        by a concurrent admin action before the pass finished, must be
        RECLASSIFIED (and purged) on the next attempt, never left
        replayed-but-stale while this method still reports success.

        Independent review follow-up (2026-11-25, High): "database
        identity must be established before reconciliation" -- the
        restore workflow (`restore/reconciliation_runner.py`) must
        have already replaced this candidate's own
        `database_incarnation` marker (`storage.postgres.incarnation.
        install_candidate_incarnation`) before calling this method;
        this method only ever VERIFIES that marker, read-only, never
        installs one itself. A clean pass, once every check below
        passes, publishes a durable, session-wide completion record
        (`acknowledge_candidate_reconciliation_complete`) -- "successful
        reconciliation must be recorded before finalization.\""""
        try:
            status = await self._authority.get_restore_session(session_id)
        except LifecycleError as exc:
            raise ReconciliationBlockedError(
                f"could not read restore session {session_id!r}: {exc}"
            ) from exc
        if status is None:
            raise ReconciliationBlockedError(f"no such restore session {session_id!r}")
        if status.state != "ACTIVE":
            raise ReconciliationBlockedError(
                f"restore session {session_id!r} is {status.state!r}, not ACTIVE"
            )

        await self.ensure_candidate_identity(
            session_id, status.candidate_incarnation_id, status.deployment_id
        )
        await self._verify_local_incarnation_marker(
            status.candidate_incarnation_id, status.deployment_id
        )
        await self._verify_candidate_schema_compatibility()

        for attempt in range(1, MAX_RECONCILIATION_ATTEMPTS + 1):
            epoch_at_start = await self._read_current_epoch()
            authority_fingerprints = await self._export_all_key_fingerprints()
            local_fingerprints = await self._read_local_key_fingerprints()
            self._check_configured_key_provenance(authority_fingerprints)

            summary = ReconciliationSummary(
                session_id=session_id, candidate_incarnation_id=status.candidate_incarnation_id
            )
            known_tenant_ids: set[str] = set()
            tenant_cursor: str | None = None
            while True:
                page = await self._authority.export_tenant_states(
                    cursor=tenant_cursor, limit=RUNNER_PAGE_SIZE
                )
                for tenant in page.records:
                    known_tenant_ids.add(tenant.tenant_id)
                    result = await self._reconcile_tenant(
                        session_id,
                        status.deployment_id,
                        status.candidate_incarnation_id,
                        tenant.tenant_id,
                        tenant.state,
                        authority_fingerprints,
                        local_fingerprints,
                        epoch_at_start,
                        attempt_id,
                    )
                    summary.tenant_results.append(result)
                    if result.state == "BLOCKED":
                        logger.warning(
                            "candidate reconciliation blocked for tenant %s: %s",
                            tenant.tenant_id,
                            result.block_reason,
                        )
                if page.next_cursor is None:
                    break
                tenant_cursor = page.next_cursor

            # A FRESH, independent read taken after the entire pass has
            # finished -- never the last page's own embedded epoch value,
            # which reflects the authority's state at the moment THAT
            # page was computed and can be stale if the authority
            # mutates again immediately afterward (e.g. a concurrent
            # admin action retiring a tenant right after this runner's
            # own last export call returned, but before this pass's own
            # processing finished).
            epoch_at_end = await self._read_current_epoch()
            if epoch_at_end != epoch_at_start:
                logger.warning(
                    "authority changed during reconciliation pass %d (epoch %d -> %d); "
                    "restarting the pass",
                    attempt,
                    epoch_at_start,
                    epoch_at_end,
                )
                continue

            # Independent review (2026-11-25, finding 1): a candidate
            # whose own data names a tenant the authority's export never
            # mentioned must never report success -- this check runs
            # only once the pass above is confirmed epoch-stable, since
            # it tests the CANDIDATE's static data against the
            # authority's now-settled tenant set.
            candidate_tenant_ids = await self._candidate_store.list_distinct_adr025_tenant_ids()
            for unknown_tenant_id in sorted(candidate_tenant_ids - known_tenant_ids):
                summary.tenant_results.append(
                    TenantReconciliationResult(
                        tenant_id=unknown_tenant_id,
                        state="BLOCKED",
                        block_reason=(
                            "tenant present in the candidate's own ADR-025 footprint but "
                            "absent from the authority's exported tenant states"
                        ),
                    )
                )

            # Independent review follow-up (2026-11-25, High): publish
            # the durable, session-wide completion proof ONLY once this
            # entire pass is genuinely clean -- candidate inventory
            # (just above), every tenant's own progress/policy/counters
            # (inside `_reconcile_tenant`), the configured-key check
            # (this attempt's own `authority_fingerprints`), and the
            # committed incarnation marker (verified before this loop
            # ever started) all passed. "Successful reconciliation must
            # be recorded before finalization" -- `finalize_restore`
            # requires exactly this record.
            if not summary.blocked and not summary.incomplete:
                # The blocked case is handled by `reconcile`, which
                # revokes any previous completion proof -- never merely
                # skips refreshing it.
                await self._authority.acknowledge_candidate_reconciliation_complete(
                    session_id,
                    attempt_id=attempt_id,
                    candidate_incarnation_id=status.candidate_incarnation_id,
                    verified_through_epoch=epoch_at_end,
                )
            return summary

        raise ReconciliationBlockedError(
            f"authority state kept changing across {MAX_RECONCILIATION_ATTEMPTS} "
            "reconciliation attempts without a single epoch-stable pass"
        )

    async def _read_current_epoch(self) -> int:
        """A cheap, single-row read purely to observe the authority's
        current `authority_change_epoch` -- used as this pass's own
        starting checkpoint for drift detection."""
        page = await self._authority.export_tenant_states(cursor=None, limit=1)
        return page.current_authority_change_epoch

    async def ensure_candidate_identity(
        self, session_id: str, candidate_incarnation_id: str, deployment_id: str
    ) -> None:
        """Verifies -- never installs -- this candidate's own
        `candidate_identity` marker.

        Independent review (2026-11-25, High): the original version of
        this method silently INSERTED a marker on first contact,
        tagging whatever database `--candidate-database-url` happened
        to name as the candidate. A live SOURCE database pointed at by
        mistake also has no pre-existing marker, so it got tagged (and
        then had its real `database_incarnation` row overwritten) just
        as readily as a genuine restore candidate -- there is nothing
        in this check alone that can tell the two apart. "Require an
        independently provisioned, session-bound candidate identity
        before any write."

        The marker must now already exist, installed by
        `provision_candidate_identity` below as a genuinely separate,
        out-of-band step -- run directly against the restored candidate
        immediately after `pg_restore`, strictly before this runner (or
        the CLI wrapping it) ever connects to it. A missing or
        mismatched marker blocks the ENTIRE session; this method never
        installs one itself, whether called from the restore CLI or
        from `reconcile()`."""
        async with self._engine.connect() as conn:
            existing = (await conn.execute(select(candidate_identity))).first()
        if existing is None:
            raise ReconciliationBlockedError(
                "this database has no independently provisioned candidate_identity marker "
                "-- run restore.replay.provision_candidate_identity out-of-band, immediately "
                "after restoring the physical backup and before this runner ever connects "
                "to it; this verification step never installs one itself"
            )
        if (
            existing.candidate_incarnation_id != candidate_incarnation_id
            or existing.restore_session_id != session_id
            or existing.deployment_id != deployment_id
        ):
            raise ReconciliationBlockedError(
                f"this candidate database is tagged for a different restore (incarnation "
                f"{existing.candidate_incarnation_id!r}, session "
                f"{existing.restore_session_id!r}) -- refusing to reuse it for session "
                f"{session_id!r}"
            )

    async def _verify_local_incarnation_marker(
        self, candidate_incarnation_id: str, deployment_id: str
    ) -> None:
        """Independent review follow-up (2026-11-25, High): "database
        identity must be established before reconciliation." This is a
        READ-ONLY verification, never an install -- the restore
        workflow (`restore/reconciliation_runner.py`) must already have
        called `storage.postgres.incarnation.install_candidate_incarnation`
        to replace whatever marker a backup carried in (if any) with
        this session's own authority-issued incarnation BEFORE this
        method, and therefore before `reconcile()` is ever allowed to
        proceed. A missing or mismatched marker blocks the ENTIRE
        session, not one tenant -- there is no such thing as a
        partially-identified candidate."""
        local = await self._incarnation_reader.read_local_incarnation()
        if (
            local is None
            or local.incarnation_id != candidate_incarnation_id
            or local.deployment_id != deployment_id
        ):
            raise ReconciliationBlockedError(
                "this candidate's own database_incarnation marker is missing or does not "
                f"match this restore session's candidate_incarnation_id {candidate_incarnation_id!r} "
                "-- the restore workflow must install/replace it "
                "(storage.postgres.incarnation.install_candidate_incarnation) before "
                "reconciliation may proceed"
            )

    async def _verify_candidate_schema_compatibility(self) -> None:
        """Independent review (2026-11-27, round 4, finding 2, High): a
        candidate restored from an older backup reconciled and was
        PROMOTED while still carrying the pre-0013 alias constraint. It
        then served no traffic at all -- the Collector's own insert needs
        a unique index that database does not have, so `/v1/logs`
        returned 503 for every request while `/health/ready` reported
        ready.

        Reconciliation is the right gate: a blocked pass never calls
        `acknowledge_candidate_reconciliation_complete`, so the session
        cannot be finalized and therefore cannot be promoted. A schema
        that cannot accept this build's writes blocks the ENTIRE session,
        not one tenant -- it is a property of the database, and no tenant
        is servable on it.

        Deliberately checked BEFORE any replay work: a candidate nobody
        can write to should be rejected before this runner mutates it,
        not after. Promoting it would be the real damage, but doing
        thousands of tombstone writes first is pointless either way.

        The fix for an operator is to run the storage migrations on the
        candidate and reconcile again -- reconciliation is idempotent and
        resumable, so a blocked attempt costs nothing."""
        problems = await verify_write_path_schema(self._engine)
        if problems:
            raise ReconciliationBlockedError(
                "this candidate's schema cannot accept the writes this build performs, so "
                "it must not be reconciled or promoted: " + " ".join(problems)
            )

    def _check_configured_key_provenance(self, authority_fingerprints: dict[str, str]) -> None:
        """Independent review follow-up (2026-11-25, High): comparing
        the candidate's own, possibly backup-inherited fingerprint
        table against the authority registry (`_check_key_provenance`
        below) proves nothing about the ACTUAL key material about to
        be promoted. Fingerprints `self._configured_retirement_keys`
        directly -- the same runtime bytes the promoted collector will
        load -- and requires every one of them to match an
        authoritative fingerprint. Blocks the ENTIRE session (never one
        tenant): an absent or mismatched configured key is a
        precondition failure, not a tenant-scoped fact."""
        for key_id, key_bytes in sorted(self._configured_retirement_keys.items()):
            authoritative = authority_fingerprints.get(key_id)
            if authoritative is None:
                raise ReconciliationBlockedError(
                    f"configured retirement key {key_id!r} has no authoritative fingerprint "
                    "registered with the authority -- it cannot be promoted"
                )
            if key_fingerprint(key_bytes) != authoritative:
                raise ReconciliationBlockedError(
                    f"configured retirement key {key_id!r} material does not match the "
                    "authority's registered fingerprint for it"
                )

    async def _export_all_key_fingerprints(self) -> dict[str, str]:
        fingerprints: dict[str, str] = {}
        cursor: str | None = None
        while True:
            page = await self._authority.export_key_fingerprints(
                cursor=cursor, limit=RUNNER_PAGE_SIZE
            )
            for record in page.records:
                fingerprints[record.key_id] = record.sha256_fingerprint
            if page.next_cursor is None:
                break
            cursor = page.next_cursor
        return fingerprints

    async def _read_local_key_fingerprints(self) -> dict[str, str]:
        """The candidate's OWN, telemetry-local key-fingerprint table --
        possibly inherited from the restored backup. Read only to detect
        CHANGED material (compared against the authority's own
        registry below) -- never written here, and never trusted as a
        source of truth on its own ("check provenance against the
        authority rather than registering keys based on restored
        fingerprints")."""
        async with self._engine.connect() as conn:
            rows = (
                await conn.execute(
                    select(
                        log_retirement_key_fingerprints.c.key_id,
                        log_retirement_key_fingerprints.c.fingerprint,
                    )
                )
            ).all()
        return {row.key_id: row.fingerprint for row in rows}

    async def _already_replayed_journal_key_ids(
        self, tenant_id: str, last_committed: int
    ) -> tuple[frozenset[str], str | None]:
        """Independent review follow-up (2026-11-25, High): "the
        already-replayed portion of the authoritative journal" --
        read-only, re-paginates from the START of this tenant's journal
        on EVERY call (never the checkpoint), collecting
        `retirement_key_id` for every revision up to and including
        `last_committed`. Deliberately consults the AUTHORITY's own
        journal directly rather than relying solely on this candidate's
        own `log_retired_identities` guard table -- the same
        "verify against the authority, never a local table alone"
        discipline every other key-provenance check in this class
        already follows. Installs nothing; the replay loop below still
        owns the checkpoint-based skip for actual WRITES.

        Independent review follow-up (2026-11-25, High): a saved local
        checkpoint (`candidate_restore_progress.last_committed_revision`)
        is itself just a candidate-local value -- it must never be
        trusted as proof that the authority's journal actually reaches
        that far. The original version of this scan stopped as soon as
        it ran out of pages OR saw a revision beyond `last_committed`,
        with no check that it had actually READ revision
        `last_committed` itself; a checkpoint set beyond what the
        journal contains (stale, corrupted, or copied in from an
        unrelated incarnation) then scanned as an empty/partial no-op
        and reported success, and the replay loop separately treated
        the empty page immediately after that checkpoint as "nothing
        left to replay" -- "the independent authority must substantiate
        candidate progress," never the reverse. Returns
        `(key_ids, block_reason)`: `block_reason` is non-`None` whenever
        the journal could not be read CONTIGUOUSLY, by revision, from 1
        through EXACTLY `last_committed` -- a gap, a cursor that fails
        to advance, or the journal ending early all block. `0` (a fresh
        restore, nothing yet applied) is always valid and short-circuits
        immediately -- there is nothing to substantiate yet.

        Independent review follow-up (2026-11-25, High): only `0` is
        the fresh-restore sentinel. A NEGATIVE saved checkpoint is not
        "nothing yet applied" -- it is an invalid value (corrupted, or
        copied in from an unrelated incarnation) that `last_committed
        <= 0` used to wave through identically to a fresh restore.
        Downstream, both this method's own cursor-starts-at-`None`
        convention and the replay loop's `cursor = last_committed or
        None` treat a negative-but-truthy int as a REAL cursor (`-1 or
        None` is `-1`, never `None`) -- against an authority whose
        journal never reaches that cursor, `export_retirement_journal`
        returns `next_cursor=None` with `is_final=False` (the page is
        empty, so `last_revision_in_page` falls back to the cursor
        itself, which is still below `final_revision`), and the replay
        loop's own "history moved, retry from `last_committed`" branch
        then resets the cursor right back to the same negative value --
        an unbounded loop of requesting the identical empty page
        forever. Blocking here, before the replay loop is ever reached,
        is sufficient to prevent it."""
        if last_committed < 0:
            return frozenset(), (
                f"this candidate's saved checkpoint for tenant {tenant_id!r} is invalid "
                f"(revision {last_committed} -- must be 0 or a positive revision number) "
                "-- refusing to trust it"
            )
        if last_committed == 0:
            return frozenset(), None
        key_ids: set[str] = set()
        next_expected_revision = 1
        cursor: int | None = None
        while True:
            page = await self._authority.export_retirement_journal(
                tenant_id, cursor=cursor, limit=RUNNER_PAGE_SIZE
            )
            for record in page.records:
                if record.revision != next_expected_revision:
                    return frozenset(), (
                        f"the authoritative journal for tenant {tenant_id!r} is not "
                        f"contiguous from revision 1 through the saved checkpoint "
                        f"(revision {last_committed}) -- expected revision "
                        f"{next_expected_revision}, found revision {record.revision}"
                    )
                key_ids.add(record.retirement_key_id)
                next_expected_revision += 1
                if next_expected_revision > last_committed:
                    return frozenset(key_ids), None
            if page.next_cursor is None or page.next_cursor == cursor:
                return frozenset(), (
                    f"the authoritative journal for tenant {tenant_id!r} ends at revision "
                    f"{next_expected_revision - 1}, before this candidate's saved "
                    f"checkpoint (revision {last_committed}) -- the independent authority "
                    "must substantiate candidate progress; refusing to trust the saved "
                    "checkpoint alone"
                )
            cursor = page.next_cursor

    def _check_key_provenance(
        self,
        key_id: str,
        authority_fingerprints: dict[str, str],
        local_fingerprints: dict[str, str],
    ) -> str | None:
        """Returns a block reason, or `None` if `key_id` is provenance-clean.
        Shared by the live-row scan below and the journal-replay loop --
        the identical check must apply to BOTH (independent review,
        2026-11-25, finding 3: a key referenced only by live, never-
        journaled rows must still be checked, not merely keys a
        retirement target happens to reference).

        Independent review follow-up (2026-11-25, High): agreement
        between the candidate's own local table and the authority is
        not sufficient either -- a key that is correctly registered
        and unchanged can still simply be ABSENT from the keyring about
        to be promoted, the reverse direction of
        `_check_configured_key_provenance`'s own forward check. "Require
        those IDs in the configured keyring and verify their bytes
        against the authority before publishing completion." Enforced
        only when `self._configured_retirement_keys` is non-empty --
        the restore CLI's own precondition already refuses to run at
        all with an empty keyring, so `{}` here only ever means a
        replay-mechanics test that is not exercising promotion
        readiness, never a real candidate about to be promoted."""
        authoritative = authority_fingerprints.get(key_id)
        if authoritative is None:
            return f"no authoritative fingerprint registered for key {key_id!r}"
        local = local_fingerprints.get(key_id)
        if local is not None and local != authoritative:
            return (
                f"key {key_id!r} material changed -- local fingerprint does not match "
                "the authority's registered one"
            )
        if self._configured_retirement_keys:
            configured = self._configured_retirement_keys.get(key_id)
            if configured is None:
                return (
                    f"key {key_id!r} is required by this candidate's own data but is not "
                    "present in the configured runtime key material -- it cannot be "
                    "promoted without it"
                )
            if key_fingerprint(configured) != authoritative:
                return (
                    f"configured retirement key {key_id!r} material does not match the "
                    "authority's registered fingerprint for it"
                )
        return None

    async def _reconcile_tenant(
        self,
        session_id: str,
        deployment_id: str,
        candidate_incarnation_id: str,
        tenant_id: str,
        tenant_state: str,
        authority_fingerprints: dict[str, str],
        local_fingerprints: dict[str, str],
        epoch_at_start: int,
        attempt_id: str,
    ) -> TenantReconciliationResult:
        if tenant_state == "RETIRED":
            await self._candidate_store.purge_candidate_tenant_footprint(
                tenant_id, attempt_id=attempt_id
            )
            # Independent review (2026-11-25, finding 5): "verify that
            # footprint is empty before acknowledging completion" --
            # never trust the purge's own delete statements to have
            # succeeded without checking.
            if not await self._candidate_store.verify_candidate_tenant_footprint_empty(tenant_id):
                # Independent review follow-up (2026-11-25): acknowledge
                # this BLOCK too -- `completed` is now plainly
                # overwritten, so a tenant whose EARLIER pass completed
                # must have that stale `true` cleared the moment a
                # LATER pass finds the footprint not actually empty.
                await self._authority.acknowledge_restore_tenant_progress(
                    session_id,
                    tenant_id,
                    candidate_incarnation_id=candidate_incarnation_id,
                    through_revision=0,
                    completed=False,
                    verified_through_epoch=epoch_at_start,
                    restore_attempt=(session_id, attempt_id),
                )
                return TenantReconciliationResult(
                    tenant_id=tenant_id,
                    state="BLOCKED",
                    block_reason="purge did not empty this tenant's full ADR-025 footprint",
                )
            await self._authority.acknowledge_restore_tenant_progress(
                session_id,
                tenant_id,
                candidate_incarnation_id=candidate_incarnation_id,
                through_revision=0,
                completed=True,
                verified_through_epoch=epoch_at_start,
                restore_attempt=(session_id, attempt_id),
            )
            return TenantReconciliationResult(tenant_id=tenant_id, state="PURGED")
        if tenant_state != "ENROLLED":
            await self._authority.acknowledge_restore_tenant_progress(
                session_id,
                tenant_id,
                candidate_incarnation_id=candidate_incarnation_id,
                through_revision=0,
                completed=False,
                verified_through_epoch=epoch_at_start,
                restore_attempt=(session_id, attempt_id),
            )
            return TenantReconciliationResult(
                tenant_id=tenant_id,
                state="BLOCKED",
                block_reason=f"unrecognized authority tenant state {tenant_state!r}",
            )

        # Independent review (2026-11-25, finding 3): check key
        # provenance for EVERY key this tenant's LIVE candidate rows
        # reference, not merely keys a retirement target happens to
        # name -- "an enrolled tenant with logs and no retirement
        # journal" must still fail closed on an unregistered key.
        #
        # Independent review follow-up (2026-11-25, High): live rows
        # and aliases are NOT the full required-key inventory on a
        # RESUMED run. The replay loop below deliberately starts
        # reading the journal AFTER `last_committed` (the checkpoint),
        # skipping re-application of already-applied entries -- but a
        # key referenced ONLY by an already-applied entry (the live row
        # it governed has since been tombstoned/cleared; its alias row
        # is gone) would then never be checked at all on a later run
        # with a narrower configured keyring. "Include retired-identity
        # guards and the already-replayed portion of the authoritative
        # journal in the required-key inventory... on every run before
        # publishing completion. The checkpoint should skip replay
        # writes while preserving key validation." `last_committed`
        # must therefore be read BEFORE this check, not after it.
        last_committed = await self._get_last_committed_revision(
            candidate_incarnation_id, tenant_id
        )
        live_keys = await self._candidate_store.list_distinct_retirement_keys_for_tenant(tenant_id)
        guard_keys = await self._candidate_store.list_distinct_retired_identity_key_ids_for_tenant(
            tenant_id
        )
        (
            already_replayed_journal_keys,
            checkpoint_block_reason,
        ) = await self._already_replayed_journal_key_ids(tenant_id, last_committed)
        if checkpoint_block_reason is not None:
            # Independent review follow-up (2026-11-25, High): "record
            # the failure before finalization can proceed... preserve
            # the saved checkpoint for diagnosis and keep the
            # deployment fenced." Never calls `_advance_progress` --
            # `candidate_restore_progress.last_committed_revision`
            # (this tenant's own saved checkpoint) is left exactly as
            # it was, for an operator to diagnose. `through_revision=0`
            # here, exactly like every other pre-replay block below,
            # is safe: the authority's own merge is `GREATEST`, so this
            # can never regress a prior genuinely-verified acknowledgment.
            await self._authority.acknowledge_restore_tenant_progress(
                session_id,
                tenant_id,
                candidate_incarnation_id=candidate_incarnation_id,
                through_revision=0,
                completed=False,
                verified_through_epoch=epoch_at_start,
                restore_attempt=(session_id, attempt_id),
            )
            return TenantReconciliationResult(
                tenant_id=tenant_id, state="BLOCKED", block_reason=checkpoint_block_reason
            )
        required_key_ids = live_keys | guard_keys | already_replayed_journal_keys
        for key_id in sorted(required_key_ids):
            block_reason = self._check_key_provenance(
                key_id, authority_fingerprints, local_fingerprints
            )
            if block_reason is not None:
                await self._authority.acknowledge_restore_tenant_progress(
                    session_id,
                    tenant_id,
                    candidate_incarnation_id=candidate_incarnation_id,
                    through_revision=0,
                    completed=False,
                    verified_through_epoch=epoch_at_start,
                    restore_attempt=(session_id, attempt_id),
                )
                return TenantReconciliationResult(
                    tenant_id=tenant_id, state="BLOCKED", block_reason=block_reason
                )

        total_tombstoned = 0
        unverified_pending = False
        previous_expired_log_ids: frozenset[str] | None = None
        while True:
            cursor: int | None = last_committed or None
            while True:
                page = await self._authority.export_retirement_journal(
                    tenant_id, cursor=cursor, limit=RUNNER_PAGE_SIZE
                )
                for record in page.records:
                    block_reason = self._check_key_provenance(
                        record.retirement_key_id, authority_fingerprints, local_fingerprints
                    )
                    if block_reason is not None:
                        # Independent review follow-up (2026-11-25): a
                        # BLOCKED record must still clear a stale
                        # `completed=true` left by an earlier, now-outdated
                        # pass -- `completed` is plainly overwritten, never
                        # OR-merged, so this is now safe to always call.
                        await self._authority.acknowledge_restore_tenant_progress(
                            session_id,
                            tenant_id,
                            candidate_incarnation_id=candidate_incarnation_id,
                            through_revision=last_committed,
                            completed=False,
                            verified_through_epoch=epoch_at_start,
                            restore_attempt=(session_id, attempt_id),
                        )
                        return TenantReconciliationResult(
                            tenant_id=tenant_id,
                            state="BLOCKED",
                            through_revision=last_committed,
                            tombstoned=total_tombstoned,
                            block_reason=block_reason,
                        )
                    # Independent review (2026-11-28, round 10, findings
                    # 2 and 3, High): a journaled decision is replayable
                    # only once the LIVE database has confirmed applying
                    # that exact COMMAND.
                    #
                    # Round 9 used `applied_through_revision`, the
                    # contiguous applied prefix, which answers a
                    # different question: the live store applied and
                    # acknowledged revision 2 while revision 1 was
                    # pending, and the prefix said revision 2 was
                    # unverified. The per-command acknowledgement already
                    # existed and is the right index.
                    #
                    # And narrowing an unverified rule to EXACT was not
                    # enough either (finding 3): an EXACT command whose
                    # hmac live apply REJECTED still matched a DIFFERENT
                    # row's own identity on the candidate and tombstoned
                    # it. An unverified decision must not mutate at all.
                    #
                    # It must not stall the restore either, though, so
                    # the block is conditional on whether it would
                    # actually reach anything here.
                    journaled_rule = _journaled_match_rule(record)
                    # No reason-based exemption. Model Definition C:
                    # WHO created an obligation decides what discharges
                    # it, and that is now journaled `origin` rather than
                    # inferred from `reason`.
                    #
                    # A runner-origin EXPIRE is discharged at journal
                    # time by the fenced attempt that created it, so it
                    # arrives here already in `applied_command_ids` and
                    # needs no special case. An OPERATOR expiry does
                    # not: exempting it by reason let one that live apply
                    # had REJECTED expire an unexpired candidate row
                    # (consolidated finding 3).
                    # Model Definition C, corrected by the
                    # manifest-model review (finding 1): replayability
                    # follows ORIGIN; discharge is a separate fact.
                    #
                    # A runner-origin decision was created by this
                    # fenced attempt, validated inside the journaling
                    # transaction, so its provenance is established and
                    # it is replayable at once. It is discharged only
                    # after the candidate write below commits -- which is
                    # why discharge cannot double as the replay gate.
                    runner_origin = record.origin == "RESTORE_RUNNER"
                    if not runner_origin and record.command_id not in page.applied_command_ids:
                        would_match = await self._candidate_store.candidate_identity_matches(
                            tenant_id,
                            project_id=record.project_id,
                            application_id=record.application_id,
                            retirement_key_id=record.retirement_key_id,
                            retirement_hmac=record.retirement_hmac,
                            match_rule=journaled_rule,
                        )
                        if would_match:
                            await self._authority.acknowledge_restore_tenant_progress(
                                session_id,
                                tenant_id,
                                candidate_incarnation_id=candidate_incarnation_id,
                                through_revision=last_committed,
                                completed=False,
                                verified_through_epoch=epoch_at_start,
                                restore_attempt=(session_id, attempt_id),
                            )
                            return TenantReconciliationResult(
                                tenant_id=tenant_id,
                                state="BLOCKED",
                                completed=False,
                                through_revision=last_committed,
                                tombstoned=total_tombstoned,
                                block_reason=(
                                    f"revision {record.revision} of this tenant's retirement "
                                    "journal matches rows on this candidate but the live "
                                    "database has not confirmed applying its command -- its "
                                    "manifest is unverified, so reconciliation refuses to "
                                    "mutate anything for it"
                                ),
                            )
                        # Matches nothing here. Skip it without
                        # mutating and WITHOUT advancing the checkpoint,
                        # so a later pass replays it once verified, and
                        # leave this tenant incomplete so nothing can be
                        # finalized on a partially-verified journal.
                        logger.info(
                            "skipping unverified revision %s for tenant %s: it matches no row "
                            "on this candidate; leaving the checkpoint behind it",
                            record.revision,
                            tenant_id,
                        )
                        unverified_pending = True
                        continue
                    try:
                        outcome = (
                            await self._candidate_store.install_retirement_guard_for_candidate(
                                tenant_id,
                                log_id=record.log_id,
                                project_id=record.project_id,
                                application_id=record.application_id,
                                retirement_key_id=record.retirement_key_id,
                                retirement_hmac=record.retirement_hmac,
                                reason=record.reason,
                                match_rule=journaled_rule,
                                attempt_id=attempt_id,
                                candidate_incarnation_id=candidate_incarnation_id,
                                revision=record.revision,
                                command_revisions=(
                                    record.command_start_revision,
                                    record.command_end_revision,
                                ),
                            )
                        )
                        tombstoned = outcome.tombstoned
                    except CandidateAliasInventoryIncompleteError as exc:
                        # Independent review (2026-11-25, finding 4): an
                        # existing record with an incomplete alias inventory
                        # is never treated as absent -- block before
                        # recording any progress for this revision.
                        await self._authority.acknowledge_restore_tenant_progress(
                            session_id,
                            tenant_id,
                            candidate_incarnation_id=candidate_incarnation_id,
                            through_revision=last_committed,
                            completed=False,
                            verified_through_epoch=epoch_at_start,
                            restore_attempt=(session_id, attempt_id),
                        )
                        return TenantReconciliationResult(
                            tenant_id=tenant_id,
                            state="BLOCKED",
                            through_revision=last_committed,
                            tombstoned=total_tombstoned,
                            block_reason=str(exc),
                        )
                    total_tombstoned += tombstoned
                    if (
                        runner_origin
                        and outcome.command_complete
                        and record.command_id not in page.applied_command_ids
                    ):
                        # Discharge AFTER the candidate write commits,
                        # never at journal time -- and only once EVERY
                        # target of the command has committed.
                        #
                        # Focused review (finding 1): acknowledging after
                        # the first of two targets marked the whole
                        # command applied and advanced the authority's
                        # watermark past work that had never happened.
                        # `command_complete` is computed from the durable
                        # `candidate_replayed_revision` record inside the
                        # guard's own transaction, so it holds across a
                        # page boundary and across a resume after a
                        # crash, neither of which the runner's position
                        # in this loop can tell us.
                        await self._authority.acknowledge_log_retirement_applied(
                            tenant_id, record.command_id
                        )
                    if not unverified_pending:
                        # Round 10, finding 2: the checkpoint may only
                        # advance across a CONTIGUOUS verified prefix. A
                        # fresh run that resumed past a skipped revision
                        # never replayed it, even after it was verified.
                        await self._advance_progress(
                            candidate_incarnation_id, tenant_id, record.revision, attempt_id
                        )
                        last_committed = record.revision
                    # Authority-side analogue of the candidate-local
                    # checkpoint just above -- session-scoped, never Slice
                    # A's tenant-global watermark. `completed=False` here;
                    # the final ack below sets it once this tenant's own
                    # loop actually finishes.
                    await self._authority.acknowledge_restore_tenant_progress(
                        session_id,
                        tenant_id,
                        candidate_incarnation_id=candidate_incarnation_id,
                        through_revision=last_committed,
                        completed=False,
                        verified_through_epoch=epoch_at_start,
                        restore_attempt=(session_id, attempt_id),
                    )
                if page.next_cursor is not None:
                    cursor = page.next_cursor
                    continue
                if not page.is_final:
                    # History moved mid-replay (a new retirement landed for
                    # this tenant after this page was read, per the
                    # authority's own `current_authority_change_epoch`) --
                    # loop again from where we left off instead of declaring
                    # this tenant complete on a stale view.
                    cursor = last_committed or None
                    continue
                break

            # ADR-025 Phase 3 Slice B §5: content past its own expiry
            # deadline must not be resurrected by this restore --
            # "newly required EXPIRE decisions must be journaled before
            # candidate deletion under the restore-session fence."
            # Journaling bumps the authority's own change epoch; rather
            # than waiting for `reconcile()`'s own outer epoch-drift
            # retry to notice on a LATER attempt, loop the replay above
            # immediately within this SAME attempt -- we are the ones
            # who just caused the drift and already know exactly what
            # was journaled. No new replay/tombstone logic: an EXPIRE
            # command journaled here is ordinary journal content the
            # loop above replays identically to an operator-issued one.
            expired = await self._candidate_store.list_candidate_expired_content(tenant_id)
            if not expired:
                break

            # Independent review follow-up (2026-11-25, High): a row
            # with expired content but NO alias inventory used to be
            # silently `continue`d, leaving it stale forever --
            # `list_candidate_expired_content` would return the exact
            # same row again next time through this loop, spinning
            # forever. Validate the WHOLE batch's alias inventory
            # before journaling ANY of it; a single incomplete row
            # blocks this tenant, exactly like
            # `CandidateAliasInventoryIncompleteError` already does for
            # ordinary replay -- an existing record with no alias
            # inventory is never treated as "nothing to do."
            current_expired_log_ids = frozenset(record.log_id for record in expired)
            for expired_record in expired:
                if not expired_record.aliases:
                    await self._authority.acknowledge_restore_tenant_progress(
                        session_id,
                        tenant_id,
                        candidate_incarnation_id=candidate_incarnation_id,
                        through_revision=last_committed,
                        completed=False,
                        verified_through_epoch=epoch_at_start,
                        restore_attempt=(session_id, attempt_id),
                    )
                    return TenantReconciliationResult(
                        tenant_id=tenant_id,
                        state="BLOCKED",
                        through_revision=last_committed,
                        tombstoned=total_tombstoned,
                        block_reason=(
                            f"log {expired_record.log_id!r} has expired content but no "
                            "alias inventory -- cannot journal its EXPIRE decision"
                        ),
                    )

            # A second, independent safety net: even with the check
            # above, a pass that neither advances the journal nor
            # clears any pending expiration must not spin forever --
            # fail closed with a clear error instead.
            if (
                previous_expired_log_ids is not None
                and current_expired_log_ids == previous_expired_log_ids
            ):
                await self._authority.acknowledge_restore_tenant_progress(
                    session_id,
                    tenant_id,
                    candidate_incarnation_id=candidate_incarnation_id,
                    through_revision=last_committed,
                    completed=False,
                    verified_through_epoch=epoch_at_start,
                    restore_attempt=(session_id, attempt_id),
                )
                return TenantReconciliationResult(
                    tenant_id=tenant_id,
                    state="BLOCKED",
                    through_revision=last_committed,
                    tombstoned=total_tombstoned,
                    block_reason=(
                        "expiry pass made no progress -- the same expired content "
                        "reappeared without the journal advancing or any expiration clearing"
                    ),
                )
            previous_expired_log_ids = current_expired_log_ids

            for expired_record in expired:
                targets = [
                    LogRetirementTarget(
                        project_id=expired_record.project_id,
                        application_id=expired_record.application_id,
                        log_id=expired_record.log_id,
                        retirement_key_id=key_id,
                        retirement_hmac=retirement_hmac,
                        match_rule=match_rule,
                    )
                    for key_id, retirement_hmac, match_rule in expired_record.aliases
                ]
                await self._authority.retire_log_records(
                    deployment_id,
                    tenant_id,
                    f"restore-expire-{uuid.uuid4()}",
                    operator_fingerprint=_RESTORE_RUNNER_OPERATOR_FINGERPRINT,
                    targets=targets,
                    reason="EXPIRE",
                    # Round 8, finding 2: bind this authority write to
                    # THIS attempt, validated inside the journaling
                    # transaction. The candidate-side fence cannot see
                    # an authority write, and a journaled EXPIRE is
                    # permanent.
                    restore_attempt=(session_id, attempt_id),
                )

        # ADR-025 Phase 3 Slice B §5: candidate-local policy correction
        # (never journaled -- not a deletion decision) and the untrusted
        # ingestion counter's rebuild, both run only once replay/expiry
        # has fully settled for this tenant, before the completion
        # acknowledgment below.
        await self._candidate_store.degrade_candidate_present_content(
            tenant_id, attempt_id=attempt_id
        )
        await self._candidate_store.rebuild_ingestion_counter_for_candidate_tenant(
            tenant_id, attempt_id=attempt_id
        )

        await self._authority.acknowledge_restore_tenant_progress(
            session_id,
            tenant_id,
            candidate_incarnation_id=candidate_incarnation_id,
            through_revision=last_committed,
            # Round 10, finding 2: a tenant with an unverified journal
            # entry still outstanding is NOT complete, even though its
            # verified entries replayed cleanly. Reporting it complete is
            # what let finalization proceed on a partially-verified
            # journal; the entry is replayed on a later pass once the
            # live database confirms its command.
            completed=not unverified_pending,
            verified_through_epoch=epoch_at_start,
            restore_attempt=(session_id, attempt_id),
        )
        return TenantReconciliationResult(
            tenant_id=tenant_id,
            state="REPLAYED",
            completed=not unverified_pending,
            through_revision=last_committed,
            tombstoned=total_tombstoned,
        )

    async def _get_last_committed_revision(
        self, candidate_incarnation_id: str, tenant_id: str
    ) -> int:
        async with self._engine.connect() as conn:
            row = (
                await conn.execute(
                    select(candidate_restore_progress.c.last_committed_revision).where(
                        candidate_restore_progress.c.candidate_incarnation_id
                        == candidate_incarnation_id,
                        candidate_restore_progress.c.tenant_id == tenant_id,
                    )
                )
            ).first()
        return row.last_committed_revision if row is not None else 0

    async def _advance_progress(
        self, candidate_incarnation_id: str, tenant_id: str, revision: int, attempt_id: str
    ) -> None:
        """Crash-resumable checkpoint: on restart, `_get_last_committed_revision`
        resumes from here, re-deriving replay rather than trusting
        anything copied in from the backup. A no-op semantically if
        called twice with the same `revision` (idempotent upsert).

        Independent review (2026-11-28, round 8, finding 2, High): this
        write is now fenced AND monotonic. An older runner rewound a
        promoted candidate's checkpoint from revision 2 back to 1 --
        unfenced because this was the one candidate write that did not go
        through the store, and un-monotonic because the upsert simply
        assigned whatever revision the caller held.

        Both guards matter and neither replaces the other: the fence
        stops a superseded runner writing at all, and the `WHERE
        last_committed_revision < revision` clause means even a
        legitimately-ordered retry cannot move a checkpoint backwards.
        "Bind checkpoint advancement to the fenced replay transaction."
        """
        await self._candidate_store.advance_candidate_restore_progress(
            candidate_incarnation_id=candidate_incarnation_id,
            tenant_id=tenant_id,
            revision=revision,
            attempt_id=attempt_id,
        )
