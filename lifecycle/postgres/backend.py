"""`PostgresLogLifecycleAuthorityStore` -- the concrete adapter
implementing `lifecycle.backend.LogLifecycleAuthorityStore` (ADR-025
Phase 1, OBS-17).

Concurrency discipline: only `SELECT ... FOR UPDATE` row locks and
`INSERT ... ON CONFLICT DO NOTHING ... RETURNING` idempotent inserts --
never `SERIALIZABLE` isolation (zero prior use of either anywhere in this
codebase; `storage/postgres/backend.py`'s own advisory-lock/`FOR UPDATE`/
`ON CONFLICT` precedent is what this module follows).

Every command follows the same two-step lock order: (1) insert into
`authority_operation` first (`ON CONFLICT DO NOTHING ... RETURNING`,
keyed on `(scope_type, scope_id, command_id)`) -- resolves the
idempotent-replay race; (2) `SELECT ... FOR UPDATE` that same operation
row. Only the transaction that won the insert proceeds to a second
`SELECT ... FOR UPDATE` on the shared `deployment_state`/`tenant_state`
row -- resolves the generation-bump / retirement race.

**Independent review (2026-11-23) found five real defects in this
module's first version, all fixed below:**

1. The admission gate's own TTL cache (now removed; see
   `operations/log_admission.py`) let a request be admitted for up to
   its TTL after `begin_fencing` had already committed `FENCING` --
   contradicting the accepted freshness requirement. Fixed outside this
   module, but the fencing commands here are what the fix depends on
   being promptly observable: no change needed here beyond removing the
   cache on the reader side.
2. `confirm_fenced`/`reopen` treated ANY non-empty `evidence_ids` list as
   sufficient, and `register_deployment` seeded new deployments directly
   into `SERVING` with no verification or authorization at all. Fixed:
   an `EvidenceVerifier` (below) gates both transitions, defaulting to
   `AlwaysDenyEvidenceVerifier` -- fail-closed until a real quiescence/
   readiness verification mechanism is plugged in (Phase 2/3+); operator
   permission is necessary but never sufficient on its own. New
   deployments now register `FENCED`, not `SERVING` -- reaching `SERVING`
   always requires a verified `reopen`, even the first time.
3. `is_tenant_retired`'s "absence = not retired" conflated "never
   enrolled" with "authorized." Fixed: a new, separate enrolled/retired
   model (`is_tenant_enrolled`/`enroll_tenant`) -- admission now requires
   an explicit enrollment, never inferred from the mere absence of a
   retirement record.
4. Idempotent replay compared only the stored `operation` name, so
   resubmitting a `command_id` with DIFFERENT parameters (different
   `evidence_ids`, a different `expected_fenced_generation`) silently
   returned the original decision instead of flagging the mismatch.
   Fixed: `authority_operation.request_params_json` stores the exact
   canonical parameters of the first submission; a replay whose
   parameters differ is rejected (`LifecycleConflictError`), never
   silently treated as the same command.
5. Every "we won the insert race but then found a reason to reject"
   branch wrote the `BLOCKED` decision and then raised the mapped
   exception INSIDE the same `async with engine.begin()` block --
   `engine.begin()` rolls back on any exception raised inside it, so the
   `BLOCKED` row was never actually committed; a rejected command had no
   durable receipt at all. Fixed: every command now computes its outcome
   (success receipt OR a pending exception) fully inside the
   transaction, lets the transaction commit normally with no exception
   raised inside it, and only raises the mapped exception AFTER that
   commit has already happened.
"""

import base64
import secrets
import uuid
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from typing import Any, Protocol

from asyncpg import PostgresError  # type: ignore[import-untyped]
from sqlalchemy import delete, exists, func, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from lifecycle.errors import (
    LifecycleConflictError,
    LifecycleError,
    LifecycleStateError,
    LifecycleUnavailableError,
    LifecycleValidationError,
)
from lifecycle.postgres.tables import (
    authority_change_epoch,
    authority_operation,
    deployment_state,
    fencing_evidence_attestation,
    log_retirement_applied_commands,
    log_retirement_journal_counters,
    log_retirement_reconciliation,
    restore_session,
    restore_session_attempt,
    restore_session_completion,
    restore_tenant_progress,
    retirement_event,
    retirement_key_fingerprint,
    tenant_retirement_event,
    tenant_state,
)
from lifecycle.records import (
    EVIDENCE_ASSERTION_CODES_BY_OPERATION,
    DeploymentStateSnapshot,
    EvidenceAssertion,
    EvidenceAttestationReceipt,
    FencingReceipt,
    KeyEnrollmentReceipt,
    KeyFingerprintExportPage,
    KeyFingerprintExportRecord,
    LogRetirementReceipt,
    LogRetirementTarget,
    ReconciliationAttempt,
    RestoreFinalizationReceipt,
    RestorePromotionReceipt,
    RestoreSessionReceipt,
    RestoreSessionStatus,
    RetirementEventExportRecord,
    RetirementJournalExportPage,
    TenantEnrollmentReceipt,
    TenantOffboardingReceipt,
    TenantRetirementReceipt,
    TenantStateExportPage,
    TenantStateExportRecord,
    log_retirement_match_rule_fingerprint,
    log_retirement_target_fingerprint,
)


class EvidenceVerifier(Protocol):
    """Decides whether a submitted evidence list actually proves what it
    claims (quiescence for `confirm_fenced`, readiness for `reopen`).
    `operation` is `"FENCE_CONFIRM"` or `"REOPEN"`."""

    async def verify(
        self, *, deployment_id: str, operation: str, evidence_ids: list[str]
    ) -> bool: ...


class AlwaysDenyEvidenceVerifier:
    """The Phase 1 default and the fail-closed answer to independent
    review's finding 2: no automated worker-draining or readiness
    verification infrastructure exists in this repo yet (see OBS-17's
    own scoping note), so no evidence submission can be confirmed real.
    Operator permission plus a non-empty evidence list is NEVER treated
    as sufficient on its own -- every `confirm_fenced`/`reopen` call is
    rejected until a real verifier (Phase 2/3+) is plugged in instead of
    this one."""

    async def verify(self, *, deployment_id: str, operation: str, evidence_ids: list[str]) -> bool:
        return False


class AttestedEvidenceVerifier:
    """ADR-025 Phase 3 Slice A: the real verifier wired in production
    (`lifecycle/authority/bootstrap.py`), replacing `AlwaysDenyEvidenceVerifier`.
    This repo still has no orchestration layer to verify a quiescence/
    readiness CLAIM against -- stated plainly, the same limit Phase 1's
    own scoping note already named. What this verifier DOES require,
    which a bare permission check never did (independent review finding
    2 rejected exactly that): every `evidence_id` must resolve to an
    actual, previously-submitted `fencing_evidence_attestation` row
    (`attest_evidence`), for this EXACT `deployment_id` and `operation`
    -- an audited record an operator created describing what they
    confirmed, not an arbitrary caller-chosen string. A quiescence
    attestation (`FENCE_CONFIRM`) can never satisfy a readiness check
    (`REOPEN`), or vice versa.

    Independent review (2026-11-24, finding 3): deployment_id+operation
    matching alone let a readiness attestation issued once authorize
    EVERY future fencing cycle for that deployment forever -- an
    operator's "I confirmed this" from a prior generation was still
    being accepted long after that generation (and the reality it
    described) had moved on. Fixed: every attestation also captures the
    deployment's `generation`/`database_incarnation_id` at the moment it
    was submitted (`attest_evidence`), and `verify()` below additionally
    requires BOTH to still match the deployment's CURRENT state --
    binding each attestation to the exact fencing cycle (and physical
    database) it was actually issued against, never any later one."""

    def __init__(self, engine: AsyncEngine) -> None:
        self._engine = engine

    async def verify(self, *, deployment_id: str, operation: str, evidence_ids: list[str]) -> bool:
        try:
            async with self._engine.connect() as conn:
                depl_row = (
                    await conn.execute(
                        select(deployment_state).where(
                            deployment_state.c.deployment_id == deployment_id
                        )
                    )
                ).first()
                if depl_row is None:
                    return False
                rows = (
                    await conn.execute(
                        select(
                            fencing_evidence_attestation.c.evidence_id,
                            fencing_evidence_attestation.c.generation,
                            fencing_evidence_attestation.c.database_incarnation_id,
                        ).where(
                            fencing_evidence_attestation.c.evidence_id.in_(evidence_ids),
                            fencing_evidence_attestation.c.deployment_id == deployment_id,
                            fencing_evidence_attestation.c.operation == operation,
                        )
                    )
                ).all()
        except (SQLAlchemyError, OSError, PostgresError):
            # A verifier that cannot even check is not verified -- fail
            # closed, the same discipline every other method in this
            # module uses for a durable-store outage.
            return False
        matched_ids = {row.evidence_id for row in rows}
        if matched_ids != set(evidence_ids):
            return False
        return all(
            row.generation == depl_row.generation
            and row.database_incarnation_id == depl_row.database_incarnation_id
            for row in rows
        )


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _encode_cursor(value: str) -> str:
    """ADR-025 Phase 3 Slice B, increment 2: a plain, authority-internal
    opaque cursor -- deliberately NOT `query.api.cursor`'s cross-service
    HMAC-signed cursor (that module lives in `query`, which `lifecycle`
    is import-linter-isolated from); these export routes are already
    operator-bearer-token-authenticated, so the extra signing/binding
    machinery built for public, unauthenticated-until-decode routes is
    unneeded overhead here."""
    return base64.urlsafe_b64encode(value.encode("utf-8")).decode("ascii")


def _decode_cursor(cursor: str | None) -> str | None:
    if cursor is None:
        return None
    try:
        return base64.urlsafe_b64decode(cursor.encode("ascii")).decode("utf-8")
    except (ValueError, UnicodeDecodeError) as exc:
        raise LifecycleValidationError(f"invalid cursor: {cursor!r}") from exc


def _to_fencing_receipt(op_row: Any) -> FencingReceipt:
    return FencingReceipt(
        deployment_id=op_row.scope_id,
        command_id=op_row.command_id,
        operation=op_row.operation,
        state=op_row.state,
        generation=op_row.generation,
        authority_revision=op_row.authority_revision,
        error_code=op_row.error_code,
    )


def _to_tenant_retirement_receipt(op_row: Any) -> TenantRetirementReceipt:
    return TenantRetirementReceipt(
        tenant_id=op_row.scope_id,
        command_id=op_row.command_id,
        state=op_row.state,
        retired=op_row.state == "DECISION_DURABLE",
        error_code=op_row.error_code,
    )


def _to_tenant_offboarding_receipt(
    op_row: Any, retirement_event_row: Any = None
) -> TenantOffboardingReceipt:
    """ADR-025 Phase 3 Slice C. `deployment_id` has no dedicated
    `authority_operation` column (TENANT scope) -- stored in
    `request_params_json` instead, the same precedent
    `_to_log_retirement_receipt` already set for this exact gap.

    Independent review (2026-11-26, findings 1/4): `generation`/
    `authority_revision`/`evidence_ids_json` are the SAME columns every
    other command already populates, now also written for
    `TENANT_OFFBOARD` -- rendered as the public receipt's own
    `deployment_generation`/`authority_revision`/`evidence_ids`.
    `retirement_event_row` (the permanent, separately-queried
    `tenant_retirement_event` row, present only once DECISION_DURABLE)
    supplies `database_incarnation_id` -- an INTERNAL verification
    value only, never part of the public wire schema, never rendered
    by any JSON renderer."""
    return TenantOffboardingReceipt(
        tenant_id=op_row.scope_id,
        deployment_id=op_row.request_params_json["deployment_id"],
        command_id=op_row.command_id,
        state=op_row.state,
        reported_at=op_row.decided_at or op_row.created_at,
        authority_revision=op_row.authority_revision or 0,
        deployment_generation=op_row.generation or 0,
        evidence_ids=tuple(op_row.evidence_ids_json or ()),
        database_incarnation_id=(
            retirement_event_row.database_incarnation_id
            if retirement_event_row is not None
            else None
        ),
        error_code=op_row.error_code,
    )


def _to_tenant_enrollment_receipt(op_row: Any) -> TenantEnrollmentReceipt:
    return TenantEnrollmentReceipt(
        tenant_id=op_row.scope_id,
        command_id=op_row.command_id,
        state=op_row.state,
        enrolled=op_row.state == "DECISION_DURABLE",
        error_code=op_row.error_code,
    )


def _to_restore_session_receipt(op_row: Any, session_row: Any) -> RestoreSessionReceipt:
    """ADR-025 Phase 3 Slice B, increment 1: shared by `begin_restore`'s
    own replay branch -- `authority_operation` alone does not carry
    `candidate_incarnation_id`/`source_generation`/`authority_checkpoint_epoch`,
    so a replay re-reads the durable `restore_session` row the winning
    call originally inserted (never regenerates these -- a second random
    `candidate_incarnation_id` would silently orphan the first one an
    operator may already be holding, same discipline as
    `attest_evidence`'s own `evidence_id` replay)."""
    return RestoreSessionReceipt(
        session_id=session_row.session_id,
        deployment_id=op_row.scope_id,
        candidate_incarnation_id=session_row.candidate_incarnation_id,
        source_generation=session_row.source_generation,
        state=session_row.state,
        authority_checkpoint_epoch=session_row.authority_checkpoint_epoch,
        command_id=op_row.command_id,
        error_code=op_row.error_code,
    )


def _to_key_enrollment_receipt(op_row: Any) -> KeyEnrollmentReceipt:
    return KeyEnrollmentReceipt(
        key_id=op_row.scope_id,
        command_id=op_row.command_id,
        state=op_row.state,
        error_code=op_row.error_code,
    )


def _request_params_match(stored: Any, incoming: Any) -> bool:
    """Compare a replay's parameters against the stored ones, tolerating
    a key the stored entry predates.

    Consolidated finding 9 added `match_rule` to a retirement command's
    journaled parameters, so reusing a command_id with an explicitly
    CHANGED rule now conflicts. A journal entry written before that key
    existed must still accept its own retry, though, so a key absent
    from the STORED target is not compared -- the same "an omission
    asserts nothing" rule round 9 finding 4 established for the apply
    wire, applied to stored history instead of to a client."""
    if stored == incoming:
        return True
    if not isinstance(stored, dict) or not isinstance(incoming, dict):
        return False
    if set(stored) != set(incoming):
        return False
    for key, stored_value in stored.items():
        incoming_value = incoming[key]
        if key == "targets" and isinstance(stored_value, list) and isinstance(incoming_value, list):
            if len(stored_value) != len(incoming_value):
                return False
            for stored_target, incoming_target in zip(stored_value, incoming_value, strict=True):
                if not isinstance(stored_target, dict) or not isinstance(incoming_target, dict):
                    return False
                comparable = {k: v for k, v in incoming_target.items() if k in stored_target}
                if stored_target != comparable:
                    return False
        elif stored_value != incoming_value:
            return False
    return True


def _to_log_retirement_receipt(op_row: Any) -> LogRetirementReceipt:
    """Shared by `retire_log_records`'s own replay branch and
    `get_log_retirement_receipt` -- the revision range is reconstructible
    from just the first revision (`authority_revision`) plus the target
    count already stored in `request_params_json` for replay comparison,
    with no separate list column needed. `deployment_id`/`target_fingerprint`
    (independent review, 2026-11-24, findings 1/5) let a telemetry-side
    caller authenticate its own apply manifest against exactly what was
    journaled here."""
    target_count = len(op_row.request_params_json["targets"])
    # A BLOCKED outcome (e.g. NOT_FENCED) never advanced
    # `authority_revision` -- it stays NULL, matching this dataclass's
    # own documented "revisions is empty on a BLOCKED outcome" contract.
    if op_row.authority_revision is None:
        revisions: tuple[int, ...] = ()
    else:
        start_revision = op_row.authority_revision
        revisions = tuple(range(start_revision, start_revision + target_count))
    return LogRetirementReceipt(
        tenant_id=op_row.scope_id,
        command_id=op_row.command_id,
        state=op_row.state,
        reason=op_row.request_params_json["reason"],
        revisions=revisions,
        deployment_id=op_row.request_params_json["deployment_id"],
        target_fingerprint=log_retirement_target_fingerprint(op_row.request_params_json["targets"]),
        error_code=op_row.error_code,
    )


# error_code -> the exception class a BLOCKED decision under that code
# must re-raise on every replay, not just the first time it was decided.
_ERROR_CODE_TO_EXCEPTION: dict[str, type[LifecycleError]] = {
    "NOT_SERVING": LifecycleStateError,
    "NOT_FENCING": LifecycleStateError,
    "NOT_FENCED": LifecycleStateError,
    "GENERATION_SUPERSEDED": LifecycleStateError,
    "EVIDENCE_REQUIRED": LifecycleValidationError,
    "EVIDENCE_NOT_VERIFIED": LifecycleValidationError,
    "ALREADY_RETIRED": LifecycleStateError,
    "ALREADY_OFFBOARDED": LifecycleConflictError,
    "NOT_REGISTERED": LifecycleStateError,
    "UNRECONCILED_RETIREMENT": LifecycleStateError,
    "PENDING_TENANT_OFFBOARD_PURGE": LifecycleStateError,
    "ACTIVE_RESTORE_SESSION_EXISTS": LifecycleStateError,
    "KEY_FINGERPRINT_MISMATCH": LifecycleConflictError,
    "EVIDENCE_IDS_INVALID": LifecycleValidationError,
}


def _blocked_error(op_row: Any) -> LifecycleError:
    """A replay of a command that was previously (durably) rejected must
    re-raise that same rejection -- never silently return a success-
    shaped receipt for a decision that was actually `BLOCKED`."""
    exc_cls = _ERROR_CODE_TO_EXCEPTION.get(op_row.error_code, LifecycleStateError)
    return exc_cls(
        f"command {op_row.command_id!r} was already rejected "
        f"({op_row.error_code}); it is not retried automatically"
    )


@dataclass
class _Outcome:
    """Computed entirely inside the transaction; `error` is raised only
    AFTER the transaction has already committed (independent review
    finding 5) -- `engine.begin()` rolls back on any exception raised
    inside its own `with` block, so a `BLOCKED` decision must never be
    accompanied by a raise while still inside it."""

    receipt: (
        FencingReceipt
        | TenantRetirementReceipt
        | TenantEnrollmentReceipt
        | TenantOffboardingReceipt
        | LogRetirementReceipt
        | RestoreSessionReceipt
        | RestoreFinalizationReceipt
        | RestorePromotionReceipt
        | KeyEnrollmentReceipt
        | None
    ) = None
    error: LifecycleError | None = None


class PostgresLogLifecycleAuthorityStore:
    """Implements `lifecycle.backend.LogLifecycleAuthorityStore` (and,
    transitively, `LogLifecycleAuthorityReader`) against the authority's
    own PostgreSQL database."""

    def __init__(
        self, engine: AsyncEngine, *, evidence_verifier: EvidenceVerifier | None = None
    ) -> None:
        self._engine = engine
        self._evidence_verifier = evidence_verifier or AlwaysDenyEvidenceVerifier()

    # -- Reader surface --------------------------------------------------

    async def current_deployment_state(self, deployment_id: str) -> DeploymentStateSnapshot:
        try:
            async with self._engine.connect() as conn:
                row = (
                    await conn.execute(
                        select(deployment_state).where(
                            deployment_state.c.deployment_id == deployment_id
                        )
                    )
                ).first()
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise LifecycleUnavailableError(
                f"could not read deployment state for {deployment_id!r}: {exc}"
            ) from exc
        if row is None:
            raise LifecycleStateError(f"deployment {deployment_id!r} is not registered")
        return DeploymentStateSnapshot(
            deployment_id=row.deployment_id,
            generation=row.generation,
            authority_revision=row.authority_revision,
            database_incarnation_id=row.database_incarnation_id,
            state=row.state,
        )

    async def is_tenant_retired(self, tenant_id: str) -> bool:
        try:
            async with self._engine.connect() as conn:
                row = (
                    await conn.execute(
                        select(tenant_state.c.state).where(tenant_state.c.tenant_id == tenant_id)
                    )
                ).first()
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise LifecycleUnavailableError(
                f"could not check retirement state for tenant {tenant_id!r}: {exc}"
            ) from exc
        return row is not None and row.state == "RETIRED"

    async def is_tenant_enrolled(self, tenant_id: str) -> bool:
        """Independent review finding 3: absence of a retirement row is
        not authorization. A tenant is admitted only if it has an
        explicit, current `ENROLLED` record -- never inferred from "not
        yet retired.\""""
        try:
            async with self._engine.connect() as conn:
                row = (
                    await conn.execute(
                        select(tenant_state.c.state).where(tenant_state.c.tenant_id == tenant_id)
                    )
                ).first()
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise LifecycleUnavailableError(
                f"could not check enrollment state for tenant {tenant_id!r}: {exc}"
            ) from exc
        return row is not None and row.state == "ENROLLED"

    async def get_operation_receipt(
        self, *, scope_type: str, scope_id: str, command_id: str
    ) -> (
        FencingReceipt
        | TenantRetirementReceipt
        | TenantEnrollmentReceipt
        | TenantOffboardingReceipt
        | RestoreSessionReceipt
        | KeyEnrollmentReceipt
        | None
    ):
        try:
            async with self._engine.connect() as conn:
                row = (
                    await conn.execute(
                        select(authority_operation).where(
                            authority_operation.c.scope_type == scope_type,
                            authority_operation.c.scope_id == scope_id,
                            authority_operation.c.command_id == command_id,
                        )
                    )
                ).first()
                session_row = None
                if (
                    row is not None
                    and scope_type == "DEPLOYMENT"
                    and row.operation == "RESTORE_BEGIN"
                    and row.state == "DECISION_DURABLE"
                ):
                    session_row = (
                        await conn.execute(
                            select(restore_session).where(
                                restore_session.c.deployment_id == scope_id,
                                restore_session.c.command_id == command_id,
                            )
                        )
                    ).first()
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise LifecycleUnavailableError(
                f"could not read operation receipt for {scope_type}/{scope_id}/{command_id}: {exc}"
            ) from exc
        if row is None:
            return None
        if scope_type == "KEY":
            return _to_key_enrollment_receipt(row)
        if scope_type == "DEPLOYMENT" and row.operation == "RESTORE_BEGIN":
            if row.state == "BLOCKED":
                return RestoreSessionReceipt(
                    session_id="",
                    deployment_id=row.scope_id,
                    candidate_incarnation_id="",
                    source_generation=0,
                    state="BLOCKED",
                    authority_checkpoint_epoch=0,
                    command_id=row.command_id,
                    error_code=row.error_code,
                )
            assert session_row is not None
            return _to_restore_session_receipt(row, session_row)
        if scope_type != "TENANT":
            return _to_fencing_receipt(row)
        if row.operation == "TENANT_ENROLL":
            return _to_tenant_enrollment_receipt(row)
        if row.operation == "TENANT_OFFBOARD":
            return _to_tenant_offboarding_receipt(row)
        return _to_tenant_retirement_receipt(row)

    async def get_log_retirement_receipt(
        self, *, tenant_id: str, command_id: str
    ) -> LogRetirementReceipt | None:
        try:
            async with self._engine.connect() as conn:
                row = (
                    await conn.execute(
                        select(authority_operation).where(
                            authority_operation.c.scope_type == "TENANT",
                            authority_operation.c.scope_id == tenant_id,
                            authority_operation.c.command_id == command_id,
                            authority_operation.c.operation == "LOG_RETIREMENT",
                        )
                    )
                ).first()
                # Round 8, finding 3: the DURABLE rule comes from the
                # journal ROWS, which are the decision itself -- not from
                # `request_params_json`, which does not carry it and must
                # not start to: `_claim_operation` compares those params
                # for idempotency, so adding a key would make every
                # already-journaled command's retry conflict with itself.
                journal_rows = (
                    await conn.execute(
                        select(
                            retirement_event.c.project_id,
                            retirement_event.c.application_id,
                            retirement_event.c.log_id,
                            retirement_event.c.retirement_key_id,
                            retirement_event.c.retirement_hmac,
                            retirement_event.c.match_rule,
                        ).where(
                            retirement_event.c.tenant_id == tenant_id,
                            retirement_event.c.command_id == command_id,
                        )
                    )
                ).all()
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise LifecycleUnavailableError(
                f"could not read log retirement receipt for tenant {tenant_id!r}, "
                f"command {command_id!r}: {exc}"
            ) from exc
        if row is None:
            return None
        receipt = _to_log_retirement_receipt(row)
        if not journal_rows:
            return receipt
        return replace(
            receipt,
            journaled_match_rules=tuple(
                (
                    j.project_id,
                    j.application_id,
                    j.log_id,
                    j.retirement_key_id,
                    j.retirement_hmac,
                    j.match_rule,
                )
                for j in journal_rows
            ),
            match_rule_fingerprint=log_retirement_match_rule_fingerprint(
                [
                    {
                        "project_id": j.project_id,
                        "application_id": j.application_id,
                        "log_id": j.log_id,
                        "retirement_key_id": j.retirement_key_id,
                        "retirement_hmac": j.retirement_hmac,
                        "match_rule": j.match_rule,
                    }
                    for j in journal_rows
                ]
            ),
        )

    # -- Shared idempotent-claim helper -----------------------------------

    async def _claim_operation(
        self,
        conn: AsyncConnection,
        *,
        scope_type: str,
        scope_id: str,
        command_id: str,
        operation: str,
        request_params: dict[str, Any],
    ) -> tuple[bool, Any]:
        """Inserts the `authority_operation` row for this command
        (recording its canonical `request_params`) if it does not
        already exist, then locks it (`FOR UPDATE`) regardless of
        whether this call won or lost the insert race. Returns
        `(won, op_row)` -- `won=True` means the caller alone is
        responsible for the state transition and must update this same
        row to its final state before the transaction commits.

        Independent review finding 4: a caller on the LOSING side (a
        replay) must still verify `op_row.operation`/`request_params_json`
        match what IT is submitting -- the caller does this immediately
        after calling this helper, not here, since only the caller knows
        which mismatch (operation vs. parameters) to report."""
        inserted = (
            await conn.execute(
                pg_insert(authority_operation)
                .values(
                    scope_type=scope_type,
                    scope_id=scope_id,
                    command_id=command_id,
                    operation=operation,
                    state="ACCEPTED",
                    operator_fingerprint="",  # overwritten below before commit on the winning path
                    request_params_json=request_params,
                    created_at=_now(),
                )
                .on_conflict_do_nothing(index_elements=["scope_type", "scope_id", "command_id"])
                .returning(authority_operation.c.command_id)
            )
        ).first()
        op_row = (
            await conn.execute(
                select(authority_operation)
                .where(
                    authority_operation.c.scope_type == scope_type,
                    authority_operation.c.scope_id == scope_id,
                    authority_operation.c.command_id == command_id,
                )
                .with_for_update()
            )
        ).one()
        return inserted is not None, op_row

    def _check_replay(self, op_row: Any, *, operation: str, request_params: dict[str, Any]) -> Any:
        """Common replay-side validation for every command: the stored
        operation name AND the stored canonical parameters must match
        this call's own, or it is a conflicting reuse of `command_id`
        -- never silently treated as "the same command" (finding 4).
        Returns `op_row` unchanged when the replay is valid, for the
        caller to convert into a receipt or re-raise via
        `_raise_for_blocked_replay`."""
        if op_row.operation != operation:
            raise LifecycleConflictError(
                f"command_id {op_row.command_id!r} was already used for "
                f"{op_row.operation!r}, not {operation!r}"
            )
        if not _request_params_match(op_row.request_params_json, request_params):
            raise LifecycleConflictError(
                f"command_id {op_row.command_id!r} was already used with different "
                f"parameters ({op_row.request_params_json!r} != {request_params!r})"
            )
        return op_row

    async def _lock_tenant_identity(self, conn: AsyncConnection, tenant_id: str) -> None:
        """Independent review (2026-11-23, follow-up to finding 3):
        `enroll_tenant`/`mark_tenant_retired` both check for an existing
        `tenant_state` row via `SELECT ... FOR UPDATE` before deciding
        whether to INSERT or UPDATE -- but `FOR UPDATE` locks nothing
        when there is no row yet. Two concurrent transactions racing to
        be the FIRST operation for the same, never-before-seen
        `tenant_id` both see `existing=None` and both attempt an INSERT;
        one wins, the other hits the primary-key uniqueness violation
        and surfaces as a generic `LifecycleUnavailableError` instead of
        a correct decision -- reproduced with deliberately overlapping
        transactions (enroll vs. retire, and two concurrent first-time
        retirements).

        Mirrors `storage/postgres/backend.py::_lock_evaluation_identity`'s
        own exact precedent for this exact class of gap: a transaction-
        scoped Postgres advisory lock serializes every path that can
        CREATE a row for one identity, closing the gap `FOR UPDATE`
        cannot -- it has something to grab regardless of whether the row
        exists yet. Released automatically on commit or rollback, never
        needing an explicit unlock a crash could skip. Keyed by a fixed
        namespace hash plus a hash of `tenant_id`, so this lock's key
        space can never collide with any unrelated advisory lock use
        elsewhere in this authority database. `hashtext()` is not
        collision-free, but a collision here only ever makes two
        unrelated tenant IDs serialize against each other -- it can
        never leave an identity unprotected.

        Acquired before the caller reads `tenant_state` or decides
        whether to INSERT or UPDATE, so that whichever transaction gets
        here first finishes its *entire* operation -- commit or
        rollback -- before the other proceeds and sees accurate state."""
        await conn.execute(
            select(
                func.pg_advisory_xact_lock(
                    func.hashtext("lifecycle_tenant_state"), func.hashtext(tenant_id)
                )
            )
        )

    async def _has_pending_tenant_offboard_purge(
        self, conn: AsyncConnection, deployment_id: str
    ) -> bool:
        """Independent review (2026-11-26, Slice C follow-up finding 1):
        `reopen()` already blocks while this deployment has a tenant
        offboarding decision `DECISION_DURABLE` but not yet acknowledged
        `LIVE_PURGED` -- but `begin_restore`/`promote_restore` did not,
        so a restore could promote a NEW database incarnation/generation
        for this deployment while a purge remained bound to the OLD one.
        That purge's own `acknowledge_tenant_offboarding_purge` re-checks
        the deployment is still `FENCED` at the exact bound generation,
        so it would then correctly refuse -- but the purge becomes
        permanently stuck rather than failing clearly, and the new
        database loses the one chance a bound, in-progress purge gets to
        complete cleanly before the generation it was authorized against
        stops existing.

        Shared by `begin_restore` (checked before entering RECONCILING)
        and `promote_restore` (rechecked before the deployment leaves
        RECONCILING for the new generation) -- the exact same join
        `reopen()` already uses, factored out rather than duplicated a
        third time. Always called with `deployment_state` already locked
        by the caller's own `SELECT ... FOR UPDATE`, so the two rows
        locked for RESTORE_BEGIN/RESTORE_PROMOTE and a concurrent
        BEGIN_TENANT_OFFBOARDING/PURGE for the same deployment serialize
        against each other correctly."""
        return (
            await conn.execute(
                select(tenant_retirement_event.c.tenant_id)
                .select_from(
                    tenant_retirement_event.join(
                        authority_operation,
                        (authority_operation.c.scope_type == "TENANT")
                        & (authority_operation.c.scope_id == tenant_retirement_event.c.tenant_id)
                        & (
                            authority_operation.c.command_id == tenant_retirement_event.c.command_id
                        ),
                    )
                )
                .where(
                    tenant_retirement_event.c.deployment_id == deployment_id,
                    authority_operation.c.state == "DECISION_DURABLE",
                )
                .limit(1)
            )
        ).first() is not None

    async def _lock_authority_change_epoch(self, conn: AsyncConnection) -> int:
        """ADR-025 Phase 3 Slice B, increment 1: locks and returns the
        current `authority_change_epoch.current_epoch` value. Callers
        that only need to CAPTURE a checkpoint (`begin_restore`) read
        this and stop; callers that represent a real retirement-command/
        tenant-state/key-inventory change additionally call
        `_bump_authority_change_epoch` in the same transaction.

        The migration seeds this row, but never assume that alone makes
        it safe to skip the "ensure the row exists" step -- a schema
        created via `metadata.create_all()` (every conformance test's
        own fixture setup, `tests/conformance/conftest.py`) never runs
        Alembic at all. Same "`ON CONFLICT DO NOTHING` before
        `FOR UPDATE`" pattern as every counter table in this module
        (`log_retirement_journal_counters`, `log_retirement_reconciliation`)
        -- `FOR UPDATE` alone locks nothing when there is no row yet."""
        await conn.execute(
            pg_insert(authority_change_epoch)
            .values(epoch_marker="GLOBAL", current_epoch=0)
            .on_conflict_do_nothing(index_elements=["epoch_marker"])
        )
        row = (
            await conn.execute(
                select(authority_change_epoch.c.current_epoch)
                .where(authority_change_epoch.c.epoch_marker == "GLOBAL")
                .with_for_update()
            )
        ).one()
        return row.current_epoch

    async def _read_authority_change_epoch(self, conn: AsyncConnection) -> int:
        """ADR-025 Phase 3 Slice B, increment 2: an unlocked read of the
        current epoch value for export pages -- a plain snapshot, not a
        write-intent lock (nothing here is about to mutate it). Treats a
        genuinely absent row the same as `_lock_authority_change_epoch`
        does (epoch 0) for the identical reason: a schema created via
        `metadata.create_all()` never runs the seeding migration."""
        row = (
            await conn.execute(
                select(authority_change_epoch.c.current_epoch).where(
                    authority_change_epoch.c.epoch_marker == "GLOBAL"
                )
            )
        ).first()
        return row.current_epoch if row is not None else 0

    async def _bump_authority_change_epoch(self, conn: AsyncConnection) -> None:
        """Advances the global checkpoint by exactly one -- called inside
        the same transaction as every command that mutates retirement
        commands, tenant state, or key inventory (`retire_log_records`,
        `enroll_tenant`'s/`enroll_retirement_key`'s actual-change
        branches, `mark_tenant_retired`). Deliberately NOT called for a
        no-op replay or an idempotent "already in that state" outcome --
        this counts real changes, not command attempts."""
        await self._lock_authority_change_epoch(conn)
        await conn.execute(
            update(authority_change_epoch)
            .where(authority_change_epoch.c.epoch_marker == "GLOBAL")
            .values(current_epoch=authority_change_epoch.c.current_epoch + 1)
        )

    # -- Store surface: deployment fencing --------------------------------

    async def register_deployment(
        self, deployment_id: str, *, database_incarnation_id: str
    ) -> DeploymentStateSnapshot:
        """Independent review finding 2: a freshly-registered deployment
        used to start `SERVING` with no verification or authorization at
        all. Now registers `FENCED` -- reaching `SERVING` always
        requires a verified `reopen`, even the first time, so there is
        no ungated path to a trusted-serving state."""
        try:
            async with self._engine.begin() as conn:
                await conn.execute(
                    pg_insert(deployment_state)
                    .values(
                        deployment_id=deployment_id,
                        database_incarnation_id=database_incarnation_id,
                        state="FENCED",
                        updated_at=_now(),
                    )
                    .on_conflict_do_nothing(index_elements=["deployment_id"])
                )
                row = (
                    await conn.execute(
                        select(deployment_state).where(
                            deployment_state.c.deployment_id == deployment_id
                        )
                    )
                ).one()
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise LifecycleUnavailableError(
                f"could not register deployment {deployment_id!r}: {exc}"
            ) from exc
        return DeploymentStateSnapshot(
            deployment_id=row.deployment_id,
            generation=row.generation,
            authority_revision=row.authority_revision,
            database_incarnation_id=row.database_incarnation_id,
            state=row.state,
        )

    async def begin_fencing(
        self, deployment_id: str, command_id: str, *, operator_fingerprint: str
    ) -> FencingReceipt:
        outcome = _Outcome()
        try:
            async with self._engine.begin() as conn:
                won, op_row = await self._claim_operation(
                    conn,
                    scope_type="DEPLOYMENT",
                    scope_id=deployment_id,
                    command_id=command_id,
                    operation="FENCE_BEGIN",
                    request_params={},
                )
                if not won:
                    op_row = self._check_replay(op_row, operation="FENCE_BEGIN", request_params={})
                    if op_row.state == "BLOCKED":
                        outcome.error = _blocked_error(op_row)
                    else:
                        outcome.receipt = _to_fencing_receipt(op_row)
                else:
                    depl_row = (
                        await conn.execute(
                            select(deployment_state)
                            .where(deployment_state.c.deployment_id == deployment_id)
                            .with_for_update()
                        )
                    ).one()

                    if depl_row.state != "SERVING":
                        await conn.execute(
                            update(authority_operation)
                            .where(
                                authority_operation.c.scope_type == "DEPLOYMENT",
                                authority_operation.c.scope_id == deployment_id,
                                authority_operation.c.command_id == command_id,
                            )
                            .values(
                                state="BLOCKED",
                                error_code="NOT_SERVING",
                                operator_fingerprint=operator_fingerprint,
                                generation=depl_row.generation,
                                authority_revision=depl_row.authority_revision,
                                decided_at=_now(),
                            )
                        )
                        outcome.error = LifecycleStateError(
                            f"cannot begin fencing for deployment {deployment_id!r} from state "
                            f"{depl_row.state!r} (must be SERVING)"
                        )
                    else:
                        new_revision = depl_row.authority_revision + 1
                        await conn.execute(
                            update(deployment_state)
                            .where(deployment_state.c.deployment_id == deployment_id)
                            .values(
                                state="FENCING", authority_revision=new_revision, updated_at=_now()
                            )
                        )
                        await conn.execute(
                            update(authority_operation)
                            .where(
                                authority_operation.c.scope_type == "DEPLOYMENT",
                                authority_operation.c.scope_id == deployment_id,
                                authority_operation.c.command_id == command_id,
                            )
                            .values(
                                state="DECISION_DURABLE",
                                operator_fingerprint=operator_fingerprint,
                                generation=depl_row.generation,
                                authority_revision=new_revision,
                                decided_at=_now(),
                            )
                        )
                        outcome.receipt = FencingReceipt(
                            deployment_id=deployment_id,
                            command_id=command_id,
                            operation="FENCE_BEGIN",
                            state="DECISION_DURABLE",
                            generation=depl_row.generation,
                            authority_revision=new_revision,
                        )
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise LifecycleUnavailableError(
                f"could not begin fencing for deployment {deployment_id!r}: {exc}"
            ) from exc
        if outcome.error is not None:
            raise outcome.error
        assert isinstance(outcome.receipt, FencingReceipt)
        return outcome.receipt

    async def confirm_fenced(
        self,
        deployment_id: str,
        command_id: str,
        *,
        operator_fingerprint: str,
        evidence_ids: list[str],
    ) -> FencingReceipt:
        request_params = {"evidence_ids": evidence_ids}
        outcome = _Outcome()
        try:
            async with self._engine.begin() as conn:
                won, op_row = await self._claim_operation(
                    conn,
                    scope_type="DEPLOYMENT",
                    scope_id=deployment_id,
                    command_id=command_id,
                    operation="FENCE_CONFIRM",
                    request_params=request_params,
                )
                if not won:
                    op_row = self._check_replay(
                        op_row, operation="FENCE_CONFIRM", request_params=request_params
                    )
                    if op_row.state == "BLOCKED":
                        outcome.error = _blocked_error(op_row)
                    else:
                        outcome.receipt = _to_fencing_receipt(op_row)
                elif not evidence_ids:
                    # Enforced regardless of permission -- "permission
                    # alone cannot bypass those checks."
                    await conn.execute(
                        update(authority_operation)
                        .where(
                            authority_operation.c.scope_type == "DEPLOYMENT",
                            authority_operation.c.scope_id == deployment_id,
                            authority_operation.c.command_id == command_id,
                        )
                        .values(
                            state="BLOCKED",
                            error_code="EVIDENCE_REQUIRED",
                            operator_fingerprint=operator_fingerprint,
                            decided_at=_now(),
                        )
                    )
                    outcome.error = LifecycleValidationError(
                        "confirm_fenced requires a non-empty evidence_ids list"
                    )
                else:
                    depl_row = (
                        await conn.execute(
                            select(deployment_state)
                            .where(deployment_state.c.deployment_id == deployment_id)
                            .with_for_update()
                        )
                    ).one()

                    if depl_row.state != "FENCING":
                        await conn.execute(
                            update(authority_operation)
                            .where(
                                authority_operation.c.scope_type == "DEPLOYMENT",
                                authority_operation.c.scope_id == deployment_id,
                                authority_operation.c.command_id == command_id,
                            )
                            .values(
                                state="BLOCKED",
                                error_code="NOT_FENCING",
                                operator_fingerprint=operator_fingerprint,
                                generation=depl_row.generation,
                                authority_revision=depl_row.authority_revision,
                                decided_at=_now(),
                            )
                        )
                        outcome.error = LifecycleStateError(
                            f"cannot confirm fenced for deployment {deployment_id!r} from state "
                            f"{depl_row.state!r} (must be FENCING)"
                        )
                    elif not await self._evidence_verifier.verify(
                        deployment_id=deployment_id,
                        operation="FENCE_CONFIRM",
                        evidence_ids=evidence_ids,
                    ):
                        # Finding 2: a non-empty list is necessary but
                        # never sufficient -- it must also be VERIFIED.
                        # No verifier exists in Phase 1, so this always
                        # fails closed via AlwaysDenyEvidenceVerifier.
                        await conn.execute(
                            update(authority_operation)
                            .where(
                                authority_operation.c.scope_type == "DEPLOYMENT",
                                authority_operation.c.scope_id == deployment_id,
                                authority_operation.c.command_id == command_id,
                            )
                            .values(
                                state="BLOCKED",
                                error_code="EVIDENCE_NOT_VERIFIED",
                                operator_fingerprint=operator_fingerprint,
                                generation=depl_row.generation,
                                authority_revision=depl_row.authority_revision,
                                decided_at=_now(),
                            )
                        )
                        outcome.error = LifecycleValidationError(
                            "confirm_fenced's evidence could not be verified -- no "
                            "quiescence-verification mechanism is configured in this phase"
                        )
                    else:
                        new_revision = depl_row.authority_revision + 1
                        await conn.execute(
                            update(deployment_state)
                            .where(deployment_state.c.deployment_id == deployment_id)
                            .values(
                                state="FENCED", authority_revision=new_revision, updated_at=_now()
                            )
                        )
                        await conn.execute(
                            update(authority_operation)
                            .where(
                                authority_operation.c.scope_type == "DEPLOYMENT",
                                authority_operation.c.scope_id == deployment_id,
                                authority_operation.c.command_id == command_id,
                            )
                            .values(
                                state="DECISION_DURABLE",
                                operator_fingerprint=operator_fingerprint,
                                evidence_ids_json=evidence_ids,
                                generation=depl_row.generation,
                                authority_revision=new_revision,
                                decided_at=_now(),
                            )
                        )
                        outcome.receipt = FencingReceipt(
                            deployment_id=deployment_id,
                            command_id=command_id,
                            operation="FENCE_CONFIRM",
                            state="DECISION_DURABLE",
                            generation=depl_row.generation,
                            authority_revision=new_revision,
                        )
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise LifecycleUnavailableError(
                f"could not confirm fenced for deployment {deployment_id!r}: {exc}"
            ) from exc
        if outcome.error is not None:
            raise outcome.error
        assert isinstance(outcome.receipt, FencingReceipt)
        return outcome.receipt

    async def reopen(
        self,
        deployment_id: str,
        command_id: str,
        *,
        operator_fingerprint: str,
        expected_fenced_generation: int,
        readiness_evidence_ids: list[str],
    ) -> FencingReceipt:
        request_params = {
            "expected_fenced_generation": expected_fenced_generation,
            "readiness_evidence_ids": readiness_evidence_ids,
        }
        outcome = _Outcome()
        try:
            async with self._engine.begin() as conn:
                won, op_row = await self._claim_operation(
                    conn,
                    scope_type="DEPLOYMENT",
                    scope_id=deployment_id,
                    command_id=command_id,
                    operation="REOPEN",
                    request_params=request_params,
                )
                if not won:
                    op_row = self._check_replay(
                        op_row, operation="REOPEN", request_params=request_params
                    )
                    if op_row.state == "BLOCKED":
                        outcome.error = _blocked_error(op_row)
                    else:
                        outcome.receipt = _to_fencing_receipt(op_row)
                elif not readiness_evidence_ids:
                    await conn.execute(
                        update(authority_operation)
                        .where(
                            authority_operation.c.scope_type == "DEPLOYMENT",
                            authority_operation.c.scope_id == deployment_id,
                            authority_operation.c.command_id == command_id,
                        )
                        .values(
                            state="BLOCKED",
                            error_code="EVIDENCE_REQUIRED",
                            operator_fingerprint=operator_fingerprint,
                            decided_at=_now(),
                        )
                    )
                    outcome.error = LifecycleValidationError(
                        "reopen requires a non-empty readiness_evidence_ids list"
                    )
                else:
                    depl_row = (
                        await conn.execute(
                            select(deployment_state)
                            .where(deployment_state.c.deployment_id == deployment_id)
                            .with_for_update()
                        )
                    ).one()

                    if (
                        depl_row.state != "FENCED"
                        or depl_row.generation != expected_fenced_generation
                    ):
                        await conn.execute(
                            update(authority_operation)
                            .where(
                                authority_operation.c.scope_type == "DEPLOYMENT",
                                authority_operation.c.scope_id == deployment_id,
                                authority_operation.c.command_id == command_id,
                            )
                            .values(
                                state="BLOCKED",
                                error_code=(
                                    "GENERATION_SUPERSEDED"
                                    if depl_row.state == "FENCED"
                                    else "NOT_FENCED"
                                ),
                                operator_fingerprint=operator_fingerprint,
                                generation=depl_row.generation,
                                authority_revision=depl_row.authority_revision,
                                decided_at=_now(),
                            )
                        )
                        outcome.error = LifecycleStateError(
                            f"cannot reopen deployment {deployment_id!r}: current state is "
                            f"{depl_row.state!r} at generation {depl_row.generation} "
                            f"(expected FENCED at generation {expected_fenced_generation})"
                        )
                    elif (
                        await conn.execute(
                            select(log_retirement_journal_counters.c.tenant_id)
                            .select_from(
                                log_retirement_journal_counters.outerjoin(
                                    log_retirement_reconciliation,
                                    log_retirement_journal_counters.c.tenant_id
                                    == log_retirement_reconciliation.c.tenant_id,
                                )
                            )
                            .where(
                                log_retirement_journal_counters.c.next_revision - 1
                                > func.coalesce(
                                    log_retirement_reconciliation.c.applied_through_revision, 0
                                )
                            )
                            .limit(1)
                        )
                    ).first() is not None:
                        # Independent review (2026-11-24, finding 2): a
                        # retirement journaled durably here but never
                        # confirmed applied to telemetry must block
                        # EVERY deployment's reopen -- global, not
                        # deployment-scoped (this authority has no
                        # tenant<->deployment mapping; see
                        # `log_retirement_reconciliation`'s own module
                        # comment). Checked unconditionally, independent
                        # of the evidence below -- evidence can never
                        # vouch for reconciliation state it never saw.
                        await conn.execute(
                            update(authority_operation)
                            .where(
                                authority_operation.c.scope_type == "DEPLOYMENT",
                                authority_operation.c.scope_id == deployment_id,
                                authority_operation.c.command_id == command_id,
                            )
                            .values(
                                state="BLOCKED",
                                error_code="UNRECONCILED_RETIREMENT",
                                operator_fingerprint=operator_fingerprint,
                                generation=depl_row.generation,
                                authority_revision=depl_row.authority_revision,
                                decided_at=_now(),
                            )
                        )
                        outcome.error = LifecycleStateError(
                            "cannot reopen: at least one tenant has a log-retirement "
                            "revision journaled but not yet acknowledged as applied -- "
                            "apply_log_retirements must durably reconcile every "
                            "outstanding retirement before any deployment may resume SERVING"
                        )
                    elif await self._has_pending_tenant_offboard_purge(conn, deployment_id):
                        # Independent review (2026-11-26, Slice C
                        # finding 2): "block reopening while that
                        # deployment has a pending purge." Unlike
                        # UNRECONCILED_RETIREMENT above, this IS
                        # deployment-scoped -- `tenant_retirement_event`
                        # now carries its own `deployment_id`, so other
                        # deployments' reopen is never blocked by a
                        # purge pending elsewhere.
                        await conn.execute(
                            update(authority_operation)
                            .where(
                                authority_operation.c.scope_type == "DEPLOYMENT",
                                authority_operation.c.scope_id == deployment_id,
                                authority_operation.c.command_id == command_id,
                            )
                            .values(
                                state="BLOCKED",
                                error_code="PENDING_TENANT_OFFBOARD_PURGE",
                                operator_fingerprint=operator_fingerprint,
                                generation=depl_row.generation,
                                authority_revision=depl_row.authority_revision,
                                decided_at=_now(),
                            )
                        )
                        outcome.error = LifecycleStateError(
                            f"cannot reopen deployment {deployment_id!r}: at least one "
                            "tenant's offboarding decision is durable but not yet "
                            "acknowledged LIVE_PURGED -- the purge must complete (or the "
                            "live footprint confirmed empty) before this deployment may "
                            "resume SERVING"
                        )
                    elif not await self._evidence_verifier.verify(
                        deployment_id=deployment_id,
                        operation="REOPEN",
                        evidence_ids=readiness_evidence_ids,
                    ):
                        await conn.execute(
                            update(authority_operation)
                            .where(
                                authority_operation.c.scope_type == "DEPLOYMENT",
                                authority_operation.c.scope_id == deployment_id,
                                authority_operation.c.command_id == command_id,
                            )
                            .values(
                                state="BLOCKED",
                                error_code="EVIDENCE_NOT_VERIFIED",
                                operator_fingerprint=operator_fingerprint,
                                generation=depl_row.generation,
                                authority_revision=depl_row.authority_revision,
                                decided_at=_now(),
                            )
                        )
                        outcome.error = LifecycleValidationError(
                            "reopen's readiness evidence could not be verified -- no "
                            "quiescence-verification mechanism is configured in this phase"
                        )
                    else:
                        new_generation = depl_row.generation + 1
                        new_revision = depl_row.authority_revision + 1
                        await conn.execute(
                            update(deployment_state)
                            .where(deployment_state.c.deployment_id == deployment_id)
                            .values(
                                state="SERVING",
                                generation=new_generation,
                                authority_revision=new_revision,
                                updated_at=_now(),
                            )
                        )
                        await conn.execute(
                            update(authority_operation)
                            .where(
                                authority_operation.c.scope_type == "DEPLOYMENT",
                                authority_operation.c.scope_id == deployment_id,
                                authority_operation.c.command_id == command_id,
                            )
                            .values(
                                state="DECISION_DURABLE",
                                operator_fingerprint=operator_fingerprint,
                                evidence_ids_json=readiness_evidence_ids,
                                generation=new_generation,
                                authority_revision=new_revision,
                                decided_at=_now(),
                            )
                        )
                        outcome.receipt = FencingReceipt(
                            deployment_id=deployment_id,
                            command_id=command_id,
                            operation="REOPEN",
                            state="DECISION_DURABLE",
                            generation=new_generation,
                            authority_revision=new_revision,
                        )
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise LifecycleUnavailableError(
                f"could not reopen deployment {deployment_id!r}: {exc}"
            ) from exc
        if outcome.error is not None:
            raise outcome.error
        assert isinstance(outcome.receipt, FencingReceipt)
        return outcome.receipt

    # -- Store surface: tenant enrollment/admission-retirement -----------

    async def enroll_tenant(
        self, tenant_id: str, command_id: str, *, operator_fingerprint: str
    ) -> TenantEnrollmentReceipt:
        """Independent review finding 3: a tenant must be explicitly
        enrolled before it is ever admitted -- enrollment is itself an
        authority operation, never inferred."""
        outcome = _Outcome()
        try:
            async with self._engine.begin() as conn:
                won, op_row = await self._claim_operation(
                    conn,
                    scope_type="TENANT",
                    scope_id=tenant_id,
                    command_id=command_id,
                    operation="TENANT_ENROLL",
                    request_params={},
                )
                if not won:
                    op_row = self._check_replay(
                        op_row, operation="TENANT_ENROLL", request_params={}
                    )
                    if op_row.state == "BLOCKED":
                        outcome.error = _blocked_error(op_row)
                    else:
                        outcome.receipt = _to_tenant_enrollment_receipt(op_row)
                else:
                    # Follow-up fix: serializes against any concurrent
                    # FIRST-TIME enroll/retire for this exact tenant_id
                    # before the row-presence check below, which `FOR
                    # UPDATE` alone cannot do when no row exists yet.
                    await self._lock_tenant_identity(conn, tenant_id)
                    existing = (
                        await conn.execute(
                            select(tenant_state)
                            .where(tenant_state.c.tenant_id == tenant_id)
                            .with_for_update()
                        )
                    ).first()
                    if existing is not None and existing.state == "RETIRED":
                        await conn.execute(
                            update(authority_operation)
                            .where(
                                authority_operation.c.scope_type == "TENANT",
                                authority_operation.c.scope_id == tenant_id,
                                authority_operation.c.command_id == command_id,
                            )
                            .values(
                                state="BLOCKED",
                                error_code="ALREADY_RETIRED",
                                operator_fingerprint=operator_fingerprint,
                                decided_at=_now(),
                            )
                        )
                        outcome.error = LifecycleStateError(
                            f"tenant {tenant_id!r} is retired and can never be re-enrolled"
                        )
                    else:
                        if existing is None:
                            await conn.execute(
                                pg_insert(tenant_state).values(
                                    tenant_id=tenant_id,
                                    state="ENROLLED",
                                    command_id=command_id,
                                    authority_revision=1,
                                    operator_fingerprint=operator_fingerprint,
                                    decided_at=_now(),
                                )
                            )
                            # ADR-025 Phase 3 Slice B: a genuinely new
                            # tenant-state row -- one of the three
                            # categories a restore checkpoint must cover.
                            # Not bumped for the "already ENROLLED"
                            # no-op branch below -- nothing actually
                            # changed.
                            await self._bump_authority_change_epoch(conn)
                        # else: already ENROLLED -- idempotent no-op,
                        # re-enrolling an active tenant is harmless.
                        await conn.execute(
                            update(authority_operation)
                            .where(
                                authority_operation.c.scope_type == "TENANT",
                                authority_operation.c.scope_id == tenant_id,
                                authority_operation.c.command_id == command_id,
                            )
                            .values(
                                state="DECISION_DURABLE",
                                operator_fingerprint=operator_fingerprint,
                                authority_revision=1,
                                decided_at=_now(),
                            )
                        )
                        outcome.receipt = TenantEnrollmentReceipt(
                            tenant_id=tenant_id,
                            command_id=command_id,
                            state="DECISION_DURABLE",
                            enrolled=True,
                        )
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise LifecycleUnavailableError(
                f"could not enroll tenant {tenant_id!r}: {exc}"
            ) from exc
        if outcome.error is not None:
            raise outcome.error
        assert isinstance(outcome.receipt, TenantEnrollmentReceipt)
        return outcome.receipt

    async def mark_tenant_retired(
        self, tenant_id: str, command_id: str, *, operator_fingerprint: str
    ) -> TenantRetirementReceipt:
        outcome = _Outcome()
        try:
            async with self._engine.begin() as conn:
                won, op_row = await self._claim_operation(
                    conn,
                    scope_type="TENANT",
                    scope_id=tenant_id,
                    command_id=command_id,
                    operation="TENANT_RETIRE_ADMISSION",
                    request_params={},
                )
                if not won:
                    op_row = self._check_replay(
                        op_row, operation="TENANT_RETIRE_ADMISSION", request_params={}
                    )
                    if op_row.state == "BLOCKED":
                        outcome.error = _blocked_error(op_row)
                    else:
                        outcome.receipt = _to_tenant_retirement_receipt(op_row)
                else:
                    # Follow-up fix: same serialization as
                    # `enroll_tenant` above, against the identical race
                    # (including two concurrent first-time retirements
                    # of the same, never-before-seen tenant_id).
                    await self._lock_tenant_identity(conn, tenant_id)
                    existing = (
                        await conn.execute(
                            select(tenant_state)
                            .where(tenant_state.c.tenant_id == tenant_id)
                            .with_for_update()
                        )
                    ).first()
                    if existing is not None and existing.state == "RETIRED":
                        # Already terminal under a different command_id
                        # -- reject, never silently "re-retire."
                        await conn.execute(
                            update(authority_operation)
                            .where(
                                authority_operation.c.scope_type == "TENANT",
                                authority_operation.c.scope_id == tenant_id,
                                authority_operation.c.command_id == command_id,
                            )
                            .values(
                                state="BLOCKED",
                                error_code="ALREADY_RETIRED",
                                operator_fingerprint=operator_fingerprint,
                                decided_at=_now(),
                            )
                        )
                        outcome.error = LifecycleStateError(
                            f"tenant {tenant_id!r} is already retired"
                        )
                    else:
                        new_revision = (existing.authority_revision + 1) if existing else 1
                        if existing is None:
                            await conn.execute(
                                pg_insert(tenant_state).values(
                                    tenant_id=tenant_id,
                                    state="RETIRED",
                                    command_id=command_id,
                                    authority_revision=new_revision,
                                    operator_fingerprint=operator_fingerprint,
                                    decided_at=_now(),
                                )
                            )
                        else:
                            # Previously ENROLLED -- transition in place,
                            # never a second row (tenant_id is the PK).
                            await conn.execute(
                                update(tenant_state)
                                .where(tenant_state.c.tenant_id == tenant_id)
                                .values(
                                    state="RETIRED",
                                    command_id=command_id,
                                    authority_revision=new_revision,
                                    operator_fingerprint=operator_fingerprint,
                                    decided_at=_now(),
                                )
                            )
                        # ADR-025 Phase 3 Slice B: retirement always
                        # changes tenant_state (fresh INSERT or
                        # ENROLLED -> RETIRED UPDATE) -- always a real
                        # change, unlike enroll_tenant's "already
                        # ENROLLED" no-op.
                        await self._bump_authority_change_epoch(conn)
                        await conn.execute(
                            update(authority_operation)
                            .where(
                                authority_operation.c.scope_type == "TENANT",
                                authority_operation.c.scope_id == tenant_id,
                                authority_operation.c.command_id == command_id,
                            )
                            .values(
                                state="DECISION_DURABLE",
                                operator_fingerprint=operator_fingerprint,
                                authority_revision=new_revision,
                                decided_at=_now(),
                            )
                        )
                        outcome.receipt = TenantRetirementReceipt(
                            tenant_id=tenant_id,
                            command_id=command_id,
                            state="DECISION_DURABLE",
                            retired=True,
                        )
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise LifecycleUnavailableError(
                f"could not mark tenant {tenant_id!r} retired: {exc}"
            ) from exc
        if outcome.error is not None:
            raise outcome.error
        assert isinstance(outcome.receipt, TenantRetirementReceipt)
        return outcome.receipt

    # -- Store surface: Phase 3 Slice C (tenant offboarding) --------------

    async def begin_tenant_offboarding(
        self,
        deployment_id: str,
        tenant_id: str,
        command_id: str,
        *,
        operator_fingerprint: str,
        evidence_ids: list[str],
    ) -> TenantOffboardingReceipt:
        """Deliberately does NOT share `mark_tenant_retired`'s tenant_state
        transition code: that method refuses a RETIRED tenant under a
        different command_id (admission-retirement is decided exactly
        once); this one treats a tenant ALREADY admission-retired
        (however that happened) as perfectly compatible with full
        offboarding -- the conflict check that matters here is
        `tenant_retirement_event`'s own presence, checked separately
        below, never `tenant_state` itself.

        Independent review (2026-11-26, finding 3): the existing-decision
        check now runs AFTER `_lock_tenant_identity`, not before -- a
        forced concurrent overlap previously let both sides pass the
        check, with the loser then hitting `tenant_retirement_event`'s
        own unique constraint and surfacing a raw
        `LifecycleUnavailableError` instead of a typed conflict.

        Independent review (2026-11-26, Slice C follow-up finding 3):
        `evidence_ids` is now also rejected `EVIDENCE_IDS_INVALID` when
        it contains a duplicate or exceeds 32 entries, BEFORE journaling
        -- matching the published receipt contract's own `uniqueItems`/
        `maxItems` bounds on the field this list is stored into and
        later emitted verbatim as."""
        request_params = {"deployment_id": deployment_id}
        outcome = _Outcome()
        try:
            async with self._engine.begin() as conn:
                won, op_row = await self._claim_operation(
                    conn,
                    scope_type="TENANT",
                    scope_id=tenant_id,
                    command_id=command_id,
                    operation="TENANT_OFFBOARD",
                    request_params=request_params,
                )
                if not won:
                    op_row = self._check_replay(
                        op_row, operation="TENANT_OFFBOARD", request_params=request_params
                    )
                    if op_row.state == "BLOCKED":
                        outcome.error = _blocked_error(op_row)
                    else:
                        # Independent review follow-up (2026-11-26): a
                        # replayed receipt must carry the SAME
                        # `database_incarnation_id` the original,
                        # winning call returned -- requires the SAME
                        # `tenant_retirement_event` join
                        # `get_tenant_offboarding_receipt` already uses.
                        tre_row = (
                            await conn.execute(
                                select(tenant_retirement_event).where(
                                    tenant_retirement_event.c.tenant_id == tenant_id,
                                    tenant_retirement_event.c.command_id == command_id,
                                )
                            )
                        ).first()
                        outcome.receipt = _to_tenant_offboarding_receipt(op_row, tre_row)
                elif not evidence_ids:
                    await conn.execute(
                        update(authority_operation)
                        .where(
                            authority_operation.c.scope_type == "TENANT",
                            authority_operation.c.scope_id == tenant_id,
                            authority_operation.c.command_id == command_id,
                        )
                        .values(
                            state="BLOCKED",
                            error_code="EVIDENCE_REQUIRED",
                            operator_fingerprint=operator_fingerprint,
                            decided_at=_now(),
                        )
                    )
                    outcome.error = LifecycleValidationError(
                        "begin_tenant_offboarding requires a non-empty evidence_ids list"
                    )
                elif len(evidence_ids) != len(set(evidence_ids)) or len(evidence_ids) > 32:
                    # Independent review (2026-11-26, Slice C follow-up
                    # finding 3): the published
                    # `log_lifecycle_receipt.schema.json` declares
                    # `evidence_ids` `uniqueItems: true, maxItems: 32` --
                    # but nothing here enforced either bound before this
                    # list was journaled into `authority_operation.
                    # evidence_ids_json` and later emitted verbatim in
                    # the receipt. `AttestedEvidenceVerifier.verify`
                    # checks each id resolves to a real attestation; it
                    # was never responsible for de-duplication or a
                    # count bound, and still isn't -- enforced here,
                    # before journaling, same as EVIDENCE_REQUIRED above.
                    await conn.execute(
                        update(authority_operation)
                        .where(
                            authority_operation.c.scope_type == "TENANT",
                            authority_operation.c.scope_id == tenant_id,
                            authority_operation.c.command_id == command_id,
                        )
                        .values(
                            state="BLOCKED",
                            error_code="EVIDENCE_IDS_INVALID",
                            operator_fingerprint=operator_fingerprint,
                            decided_at=_now(),
                        )
                    )
                    outcome.error = LifecycleValidationError(
                        "begin_tenant_offboarding's evidence_ids must be unique and "
                        "number at most 32, matching the published receipt contract"
                    )
                else:
                    # "Full tenant offboarding... is decided exactly
                    # once, ever." A `tenant_retirement_event` already
                    # present here MUST have been written by a
                    # DIFFERENT, earlier command_id -- a replay of THIS
                    # command_id would already have been caught above by
                    # `_claim_operation`'s own `won=False` path. Finding
                    # 3: locked FIRST, so a concurrent overlap for the
                    # same tenant_id serializes here instead of both
                    # sides racing to the same conclusion.
                    await self._lock_tenant_identity(conn, tenant_id)
                    existing_decision = (
                        await conn.execute(
                            select(tenant_retirement_event.c.command_id).where(
                                tenant_retirement_event.c.tenant_id == tenant_id
                            )
                        )
                    ).first()
                    if existing_decision is not None:
                        await conn.execute(
                            update(authority_operation)
                            .where(
                                authority_operation.c.scope_type == "TENANT",
                                authority_operation.c.scope_id == tenant_id,
                                authority_operation.c.command_id == command_id,
                            )
                            .values(
                                state="BLOCKED",
                                error_code="ALREADY_OFFBOARDED",
                                operator_fingerprint=operator_fingerprint,
                                decided_at=_now(),
                            )
                        )
                        outcome.error = LifecycleConflictError(
                            f"tenant {tenant_id!r} has already been offboarded"
                        )
                    else:
                        # "Fence the deployment and drain workers as
                        # above" -- the identical FENCED precondition
                        # `begin_restore` requires.
                        depl_row = (
                            await conn.execute(
                                select(deployment_state)
                                .where(deployment_state.c.deployment_id == deployment_id)
                                .with_for_update()
                            )
                        ).first()
                        if depl_row is None or depl_row.state != "FENCED":
                            await conn.execute(
                                update(authority_operation)
                                .where(
                                    authority_operation.c.scope_type == "TENANT",
                                    authority_operation.c.scope_id == tenant_id,
                                    authority_operation.c.command_id == command_id,
                                )
                                .values(
                                    state="BLOCKED",
                                    error_code="NOT_FENCED",
                                    operator_fingerprint=operator_fingerprint,
                                    generation=(depl_row.generation if depl_row else None),
                                    decided_at=_now(),
                                )
                            )
                            outcome.error = LifecycleStateError(
                                f"deployment {deployment_id!r} is not FENCED"
                            )
                        elif not await self._evidence_verifier.verify(
                            deployment_id=deployment_id,
                            operation="FENCE_CONFIRM",
                            evidence_ids=evidence_ids,
                        ):
                            # Reuses the SAME quiescence evidence already
                            # captured for this fencing cycle -- "fence
                            # the deployment and drain workers as above"
                            # -- rather than inventing a second,
                            # offboarding-specific evidence vocabulary.
                            await conn.execute(
                                update(authority_operation)
                                .where(
                                    authority_operation.c.scope_type == "TENANT",
                                    authority_operation.c.scope_id == tenant_id,
                                    authority_operation.c.command_id == command_id,
                                )
                                .values(
                                    state="BLOCKED",
                                    error_code="EVIDENCE_NOT_VERIFIED",
                                    operator_fingerprint=operator_fingerprint,
                                    generation=depl_row.generation,
                                    decided_at=_now(),
                                )
                            )
                            outcome.error = LifecycleValidationError(
                                "begin_tenant_offboarding's evidence_ids could not be "
                                "verified as this deployment's current FENCE_CONFIRM evidence"
                            )
                        else:
                            existing_tenant = (
                                await conn.execute(
                                    select(tenant_state)
                                    .where(tenant_state.c.tenant_id == tenant_id)
                                    .with_for_update()
                                )
                            ).first()
                            if existing_tenant is not None and existing_tenant.state == "RETIRED":
                                # Already admission-retired -- compatible,
                                # not a conflict (see docstring above).
                                new_revision = existing_tenant.authority_revision
                            else:
                                new_revision = (
                                    (existing_tenant.authority_revision + 1)
                                    if existing_tenant
                                    else 1
                                )
                                if existing_tenant is None:
                                    await conn.execute(
                                        pg_insert(tenant_state).values(
                                            tenant_id=tenant_id,
                                            state="RETIRED",
                                            command_id=command_id,
                                            authority_revision=new_revision,
                                            operator_fingerprint=operator_fingerprint,
                                            decided_at=_now(),
                                        )
                                    )
                                else:
                                    await conn.execute(
                                        update(tenant_state)
                                        .where(tenant_state.c.tenant_id == tenant_id)
                                        .values(
                                            state="RETIRED",
                                            command_id=command_id,
                                            authority_revision=new_revision,
                                            operator_fingerprint=operator_fingerprint,
                                            decided_at=_now(),
                                        )
                                    )
                            now = _now()
                            # The permanent, irreversible terminal
                            # decision -- "a crash cannot undo" this,
                            # since it commits in the SAME transaction as
                            # the authority_operation row below.
                            # Independent review finding 1: bound to the
                            # EXACT deployment/database/fencing-cycle
                            # this decision was made against -- verified
                            # again before any purge and before
                            # acknowledging completion.
                            await conn.execute(
                                pg_insert(tenant_retirement_event).values(
                                    tenant_id=tenant_id,
                                    command_id=command_id,
                                    revision=new_revision,
                                    decision="OFFBOARD_RETIRED",
                                    decided_at=now,
                                    deployment_id=deployment_id,
                                    database_incarnation_id=depl_row.database_incarnation_id,
                                    fenced_generation=depl_row.generation,
                                )
                            )
                            await self._bump_authority_change_epoch(conn)
                            await conn.execute(
                                update(authority_operation)
                                .where(
                                    authority_operation.c.scope_type == "TENANT",
                                    authority_operation.c.scope_id == tenant_id,
                                    authority_operation.c.command_id == command_id,
                                )
                                .values(
                                    state="DECISION_DURABLE",
                                    operator_fingerprint=operator_fingerprint,
                                    authority_revision=new_revision,
                                    generation=depl_row.generation,
                                    evidence_ids_json=evidence_ids,
                                    decided_at=now,
                                )
                            )
                            outcome.receipt = TenantOffboardingReceipt(
                                tenant_id=tenant_id,
                                deployment_id=deployment_id,
                                command_id=command_id,
                                state="DECISION_DURABLE",
                                reported_at=now,
                                authority_revision=new_revision,
                                deployment_generation=depl_row.generation,
                                evidence_ids=tuple(evidence_ids),
                                database_incarnation_id=depl_row.database_incarnation_id,
                            )
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise LifecycleUnavailableError(
                f"could not begin offboarding for tenant {tenant_id!r}: {exc}"
            ) from exc
        if outcome.error is not None:
            raise outcome.error
        assert isinstance(outcome.receipt, TenantOffboardingReceipt)
        return outcome.receipt

    async def acknowledge_tenant_offboarding_purge(
        self,
        tenant_id: str,
        command_id: str,
        *,
        operator_fingerprint: str,
        database_incarnation_id: str,
        fenced_generation: int,
    ) -> TenantOffboardingReceipt:
        """Published only by the side that can reach telemetry data
        (`storage.postgres.backend.PostgresTelemetryStore.
        offboard_purge_tenant`) -- this authority never purges anything
        itself. Requires the SAME `(tenant_id, command_id)`'s own
        `begin_tenant_offboarding` decision to already be
        `DECISION_DURABLE`; nothing is written (and nothing needs
        rolling back) when that precondition fails, so this raises
        directly rather than going through `_Outcome`'s deferred-raise
        convention.

        Independent review (2026-11-26, findings 1/2): never trusts the
        caller's claim that it purged the right database under the
        right fence on faith. `database_incarnation_id`/
        `fenced_generation` must match `tenant_retirement_event`'s own
        stored binding exactly -- raises `LifecycleConflictError`
        otherwise. Also re-reads `deployment_state` FRESH and requires
        it to be CURRENTLY `FENCED` at this exact `fenced_generation`
        -- "require the matching maintenance fence when executing it"
        -- raising `LifecycleStateError` (`error_code="NOT_FENCED"`)
        if the fence has since lifted or advanced. The permanent
        `tenant_retirement_event` decision itself is unaffected either
        way; only the NEW `LIVE_PURGED` claim is refused."""
        try:
            async with self._engine.begin() as conn:
                # Focused review (2026-11-28, finding 2): the SAME
                # tenant identity lock journal admission now takes,
                # acquired before this method's `deployment_state` read
                # so both paths order their locks identically (round 9
                # finding 1's lesson).
                #
                # The lock is what turns two independent checks into a
                # serialization: a retirement for this tenant either
                # commits before this purge -- and is discharged by it
                # below -- or waits here and is then rejected. Neither
                # order can leave an undischargeable obligation.
                await self._lock_tenant_identity(conn, tenant_id)
                op_row = (
                    await conn.execute(
                        select(authority_operation)
                        .where(
                            authority_operation.c.scope_type == "TENANT",
                            authority_operation.c.scope_id == tenant_id,
                            authority_operation.c.command_id == command_id,
                            authority_operation.c.operation == "TENANT_OFFBOARD",
                        )
                        .with_for_update()
                    )
                ).first()
                if op_row is None:
                    raise LifecycleStateError(
                        f"no TENANT_OFFBOARD command {command_id!r} for tenant {tenant_id!r}"
                    )
                tre_row = (
                    await conn.execute(
                        select(tenant_retirement_event).where(
                            tenant_retirement_event.c.tenant_id == tenant_id,
                            tenant_retirement_event.c.command_id == command_id,
                        )
                    )
                ).first()
                if op_row.state == "LIVE_PURGED":
                    # Idempotent replay -- already acknowledged.
                    return _to_tenant_offboarding_receipt(op_row, tre_row)
                if op_row.state != "DECISION_DURABLE":
                    raise LifecycleStateError(
                        f"cannot acknowledge purge for tenant {tenant_id!r}: offboarding "
                        f"decision is {op_row.state!r}, not DECISION_DURABLE"
                    )
                assert tre_row is not None  # DECISION_DURABLE always has one, same transaction
                if (
                    tre_row.database_incarnation_id != database_incarnation_id
                    or tre_row.fenced_generation != fenced_generation
                ):
                    raise LifecycleConflictError(
                        f"the purge for tenant {tenant_id!r} reported incarnation "
                        f"{database_incarnation_id!r} at generation {fenced_generation}, "
                        f"but this decision was bound to incarnation "
                        f"{tre_row.database_incarnation_id!r} at generation "
                        f"{tre_row.fenced_generation} -- refusing to record completion"
                    )
                depl_row = (
                    await conn.execute(
                        select(deployment_state).where(
                            deployment_state.c.deployment_id == tre_row.deployment_id
                        )
                    )
                ).first()
                if (
                    depl_row is None
                    or depl_row.state != "FENCED"
                    or depl_row.generation != fenced_generation
                ):
                    raise LifecycleStateError(
                        f"deployment {tre_row.deployment_id!r} is not currently FENCED at "
                        f"generation {fenced_generation} -- cannot acknowledge the purge "
                        "without the matching maintenance fence"
                    )
                now = _now()
                await conn.execute(
                    update(authority_operation)
                    .where(
                        authority_operation.c.scope_type == "TENANT",
                        authority_operation.c.scope_id == tenant_id,
                        authority_operation.c.command_id == command_id,
                    )
                    .values(
                        state="LIVE_PURGED",
                        operator_fingerprint=operator_fingerprint,
                        decided_at=now,
                    )
                )
                # Consolidated finding 5, and model Definition C: the
                # purge DISCHARGES this tenant's outstanding retirement
                # obligations.
                #
                # The purge removed the very rows a pending record
                # deletion would have acted on, so demanding the weaker
                # action afterwards is unsatisfiable -- the probe reached
                # LIVE_PURGED with every row gone and the deployment
                # still unable to reopen, permanently. A purge is
                # strictly stronger than any per-record retirement for
                # the same tenant, so the obligation is satisfied, not
                # waived.
                #
                # Recorded through the same per-command ledger an
                # operator apply and the runner's own expiry use, so
                # there is one notion of "discharged" rather than a
                # third.
                outstanding = (
                    await conn.execute(
                        select(
                            retirement_event.c.command_id,
                            func.min(retirement_event.c.revision).label("start_revision"),
                            func.max(retirement_event.c.revision).label("end_revision"),
                        )
                        .where(retirement_event.c.tenant_id == tenant_id)
                        .group_by(retirement_event.c.command_id)
                    )
                ).all()
                for command in outstanding:
                    await self._record_command_applied(
                        conn,
                        tenant_id=tenant_id,
                        command_id=command.command_id,
                        start_revision=command.start_revision,
                        end_revision=command.end_revision,
                    )
                return TenantOffboardingReceipt(
                    tenant_id=tenant_id,
                    deployment_id=tre_row.deployment_id,
                    command_id=command_id,
                    state="LIVE_PURGED",
                    reported_at=now,
                    authority_revision=op_row.authority_revision or 0,
                    deployment_generation=op_row.generation or 0,
                    evidence_ids=tuple(op_row.evidence_ids_json or ()),
                    database_incarnation_id=database_incarnation_id,
                )
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise LifecycleUnavailableError(
                f"could not acknowledge offboarding purge for tenant {tenant_id!r}: {exc}"
            ) from exc

    async def get_tenant_offboarding_receipt(
        self, *, tenant_id: str, command_id: str
    ) -> TenantOffboardingReceipt | None:
        try:
            async with self._engine.connect() as conn:
                row = (
                    await conn.execute(
                        select(authority_operation).where(
                            authority_operation.c.scope_type == "TENANT",
                            authority_operation.c.scope_id == tenant_id,
                            authority_operation.c.command_id == command_id,
                            authority_operation.c.operation == "TENANT_OFFBOARD",
                        )
                    )
                ).first()
                tre_row = None
                if row is not None and row.state in ("DECISION_DURABLE", "LIVE_PURGED"):
                    tre_row = (
                        await conn.execute(
                            select(tenant_retirement_event).where(
                                tenant_retirement_event.c.tenant_id == tenant_id,
                                tenant_retirement_event.c.command_id == command_id,
                            )
                        )
                    ).first()
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise LifecycleUnavailableError(
                f"could not read tenant offboarding receipt for tenant {tenant_id!r}, "
                f"command {command_id!r}: {exc}"
            ) from exc
        if row is None:
            return None
        return _to_tenant_offboarding_receipt(row, tre_row)

    # -- Store surface: Phase 3 Slice A (deletion/expiry + evidence) ------

    async def attest_evidence(
        self,
        deployment_id: str,
        command_id: str,
        *,
        operator_fingerprint: str,
        operation: str,
        assertions: list[EvidenceAssertion],
    ) -> EvidenceAttestationReceipt:
        if operation not in ("FENCE_CONFIRM", "REOPEN", "RESTORE_BEGIN", "RESTORE_PROMOTE"):
            raise LifecycleValidationError(
                "operation must be FENCE_CONFIRM, REOPEN, RESTORE_BEGIN, or RESTORE_PROMOTE, "
                f"got {operation!r}"
            )
        if not assertions:
            raise LifecycleValidationError("attest_evidence requires a non-empty assertions list")
        allowed_codes = EVIDENCE_ASSERTION_CODES_BY_OPERATION[operation]
        for assertion in assertions:
            if assertion.assertion_code not in allowed_codes:
                # Independent review (2026-11-24, unresolved design
                # note): a quiescence-side assertion code can never back
                # a REOPEN attestation, or vice versa -- the same
                # discipline `operation` itself already enforces,
                # extended to each individual assertion.
                raise LifecycleValidationError(
                    f"assertion code {assertion.assertion_code.value!r} is not valid "
                    f"evidence for operation {operation!r}"
                )
        assertions_json = [
            {"assertion_code": a.assertion_code.value, "evidence_reference": a.evidence_reference}
            for a in assertions
        ]
        request_params = {"operation": operation, "assertions": assertions_json}
        outcome_error: LifecycleError | None = None
        evidence_id: str | None = None
        try:
            async with self._engine.begin() as conn:
                won, op_row = await self._claim_operation(
                    conn,
                    scope_type="DEPLOYMENT",
                    scope_id=deployment_id,
                    command_id=command_id,
                    operation="FENCE_EVIDENCE_ATTEST",
                    request_params=request_params,
                )
                if not won:
                    op_row = self._check_replay(
                        op_row, operation="FENCE_EVIDENCE_ATTEST", request_params=request_params
                    )
                    if op_row.state == "BLOCKED":
                        outcome_error = _blocked_error(op_row)
                    else:
                        # Idempotent replay: the attestation row itself is
                        # the durable record -- its evidence_id was
                        # returned on first issuance and is looked up
                        # here, never regenerated (a second random value
                        # would silently orphan the first one an operator
                        # may already be holding).
                        attestation_row = (
                            await conn.execute(
                                select(fencing_evidence_attestation).where(
                                    fencing_evidence_attestation.c.deployment_id == deployment_id,
                                    fencing_evidence_attestation.c.operation == operation,
                                    fencing_evidence_attestation.c.operator_fingerprint
                                    == op_row.operator_fingerprint,
                                    fencing_evidence_attestation.c.assertions_json
                                    == assertions_json,
                                )
                            )
                        ).first()
                        assert attestation_row is not None
                        evidence_id = attestation_row.evidence_id
                else:
                    # Independent review (2026-11-24, finding 3): an
                    # attestation must be bound to the deployment's
                    # CURRENT generation/incarnation at the moment it is
                    # issued, so a stale attestation can never later
                    # satisfy a verification against a DIFFERENT fencing
                    # cycle -- requires the deployment to actually exist.
                    depl_row = (
                        await conn.execute(
                            select(deployment_state).where(
                                deployment_state.c.deployment_id == deployment_id
                            )
                        )
                    ).first()
                    if depl_row is None:
                        await conn.execute(
                            update(authority_operation)
                            .where(
                                authority_operation.c.scope_type == "DEPLOYMENT",
                                authority_operation.c.scope_id == deployment_id,
                                authority_operation.c.command_id == command_id,
                            )
                            .values(
                                state="BLOCKED",
                                error_code="NOT_REGISTERED",
                                operator_fingerprint=operator_fingerprint,
                                decided_at=_now(),
                            )
                        )
                        outcome_error = LifecycleStateError(
                            f"cannot attest evidence for deployment {deployment_id!r}: "
                            "it is not registered"
                        )
                    else:
                        evidence_id = f"evidence_{secrets.token_hex(16)}"
                        await conn.execute(
                            pg_insert(fencing_evidence_attestation).values(
                                evidence_id=evidence_id,
                                deployment_id=deployment_id,
                                operation=operation,
                                operator_fingerprint=operator_fingerprint,
                                assertions_json=assertions_json,
                                generation=depl_row.generation,
                                database_incarnation_id=depl_row.database_incarnation_id,
                                attested_at=_now(),
                            )
                        )
                        await conn.execute(
                            update(authority_operation)
                            .where(
                                authority_operation.c.scope_type == "DEPLOYMENT",
                                authority_operation.c.scope_id == deployment_id,
                                authority_operation.c.command_id == command_id,
                            )
                            .values(
                                state="DECISION_DURABLE",
                                operator_fingerprint=operator_fingerprint,
                                decided_at=_now(),
                            )
                        )
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise LifecycleUnavailableError(
                f"could not attest evidence for deployment {deployment_id!r}: {exc}"
            ) from exc
        if outcome_error is not None:
            raise outcome_error
        assert evidence_id is not None
        return EvidenceAttestationReceipt(
            evidence_id=evidence_id, deployment_id=deployment_id, operation=operation
        )

    async def _assert_tenant_not_offboarded(self, conn: AsyncConnection, tenant_id: str) -> None:
        """Take this tenant's identity lock, then refuse if its live
        footprint has already been purged.

        Focused review (2026-11-28, finding 2). The lock is the point:
        `acknowledge_tenant_offboarding_purge` takes the same one, so a
        retirement and a purge completion cannot interleave between this
        check and the journal write. Without it, a retirement paused
        after checking could resume past a completed purge and create an
        obligation whose rows no longer exist.

        Called BEFORE the caller's `deployment_state` lock, so every path
        that takes both acquires them in the same order."""
        await self._lock_tenant_identity(conn, tenant_id)
        offboarded = (
            await conn.execute(
                select(authority_operation.c.command_id)
                .where(
                    authority_operation.c.scope_type == "TENANT",
                    authority_operation.c.scope_id == tenant_id,
                    authority_operation.c.operation == "TENANT_OFFBOARD",
                    authority_operation.c.state == "LIVE_PURGED",
                )
                .limit(1)
            )
        ).first()
        if offboarded is not None:
            raise LifecycleStateError(
                f"tenant {tenant_id!r} has been offboarded and its live footprint purged -- "
                "no further retirement may be journaled for it, because the rows such a "
                "decision would act on no longer exist and the obligation could never be "
                "discharged"
            )

    async def _assert_submitted_rules_match_journal(
        self,
        conn: AsyncConnection,
        *,
        tenant_id: str,
        command_id: str,
        targets: list[LogRetirementTarget],
    ) -> None:
        """Reject a replay whose submitted rules disagree with the
        durably journaled events for the same command.

        Manifest-model review (2026-11-28, finding 5). The request-JSON
        comparison tolerates a `match_rule` key the stored row predates,
        which is right for an old entry retrying unchanged -- and wrong
        as the only check, because a retry could then change the rule
        freely. `retirement_event` is the decision itself and carries the
        rule unconditionally, so it is the correct comparand."""
        journaled = {
            (r.project_id, r.application_id, r.log_id, r.retirement_key_id, r.retirement_hmac): (
                r.match_rule
            )
            for r in (
                await conn.execute(
                    select(
                        retirement_event.c.project_id,
                        retirement_event.c.application_id,
                        retirement_event.c.log_id,
                        retirement_event.c.retirement_key_id,
                        retirement_event.c.retirement_hmac,
                        retirement_event.c.match_rule,
                    ).where(
                        retirement_event.c.tenant_id == tenant_id,
                        retirement_event.c.command_id == command_id,
                    )
                )
            ).all()
        }
        for target in targets:
            stored_rule = journaled.get(
                (
                    target.project_id,
                    target.application_id,
                    target.log_id,
                    target.retirement_key_id,
                    target.retirement_hmac,
                )
            )
            if stored_rule is not None and stored_rule != target.match_rule:
                raise LifecycleConflictError(
                    f"command_id {command_id!r} was already journaled with match rule "
                    f"{stored_rule!r} for one of its identities, not "
                    f"{target.match_rule!r} -- a retry may not change what a retirement "
                    "authorizes"
                )

    async def _record_command_applied(
        self,
        conn: AsyncConnection,
        *,
        tenant_id: str,
        command_id: str,
        start_revision: int,
        end_revision: int,
    ) -> None:
        """Record one command as applied and re-walk the contiguous
        prefix, inside the caller's transaction.

        Extracted so `acknowledge_log_retirement_applied` (an operator
        apply) and `retire_log_records`'s runner-origin auto-discharge
        share ONE notion of "discharged" -- model Definition C. A second
        implementation of this is exactly the kind of divergence that
        produced consolidated findings 3 and 4.

        Ensure-then-lock the per-tenant reconciliation row first, the
        same pattern every counter table here uses, so two commands
        discharged at nearly the same moment cannot both recompute the
        prefix from a stale snapshot."""
        await conn.execute(
            pg_insert(log_retirement_reconciliation)
            .values(tenant_id=tenant_id, applied_through_revision=0)
            .on_conflict_do_nothing(index_elements=["tenant_id"])
        )
        recon_row = (
            await conn.execute(
                select(log_retirement_reconciliation.c.applied_through_revision)
                .where(log_retirement_reconciliation.c.tenant_id == tenant_id)
                .with_for_update()
            )
        ).one()
        await conn.execute(
            pg_insert(log_retirement_applied_commands)
            .values(
                tenant_id=tenant_id,
                command_id=command_id,
                start_revision=start_revision,
                end_revision=end_revision,
                acknowledged_at=_now(),
            )
            .on_conflict_do_nothing(index_elements=["tenant_id", "command_id"])
        )
        # Walk the contiguous prefix forward from whatever is already
        # durably reconciled -- stops at the first gap, never jumps one.
        prefix = recon_row.applied_through_revision
        while True:
            next_range = (
                await conn.execute(
                    select(log_retirement_applied_commands.c.end_revision).where(
                        log_retirement_applied_commands.c.tenant_id == tenant_id,
                        log_retirement_applied_commands.c.start_revision == prefix + 1,
                    )
                )
            ).first()
            if next_range is None:
                break
            prefix = next_range.end_revision
        if prefix != recon_row.applied_through_revision:
            await conn.execute(
                update(log_retirement_reconciliation)
                .where(log_retirement_reconciliation.c.tenant_id == tenant_id)
                .values(applied_through_revision=prefix)
            )

    async def _assert_current_restore_attempt(
        self,
        conn: AsyncConnection,
        session_id: str,
        attempt_id: str,
        *,
        deployment_id: str | None = None,
    ) -> None:
        """Raise unless `attempt_id` is still the registered attempt for
        `session_id`, with the session ACTIVE -- evaluated under the
        session row lock, inside the caller's transaction.

        Round 8, finding 2: the one authority write a reconciliation
        runner performs on its own behalf (an `EXPIRE` decision) had no
        ownership check at all, so a superseded runner could make a
        permanent journal entry long after a newer attempt had taken
        over."""
        session_row = (
            await conn.execute(
                select(restore_session.c.state, restore_session.c.deployment_id)
                .where(restore_session.c.session_id == session_id)
                .with_for_update()
            )
        ).first()
        if session_row is None:
            raise LifecycleStateError(f"no such restore session {session_id!r}")
        if deployment_id is not None and session_row.deployment_id != deployment_id:
            # Manifest-model review (2026-11-28, finding 1, High): an
            # attempt is bound to ONE session and therefore to ONE
            # deployment. Validating only the attempt let a runner for
            # one restore session journal -- and auto-discharge -- an
            # expiry against a DIFFERENT deployment entirely.
            raise LifecycleStateError(
                f"reconciliation attempt {attempt_id!r} belongs to restore session "
                f"{session_id!r}, whose deployment is "
                f"{session_row.deployment_id!r}, not {deployment_id!r} -- an attempt may only "
                "journal decisions for its own session's deployment"
            )
        if session_row.state != "ACTIVE":
            raise LifecycleStateError(
                f"restore session {session_id!r} is {session_row.state!r}, not ACTIVE -- a "
                "reconciliation runner may not journal a decision for it"
            )
        attempt_row = (
            await conn.execute(
                select(restore_session_attempt.c.attempt_id, restore_session_attempt.c.state).where(
                    restore_session_attempt.c.session_id == session_id
                )
            )
        ).first()
        if attempt_row is None or attempt_row.attempt_id != attempt_id:
            raise LifecycleStateError(
                f"reconciliation attempt {attempt_id!r} is no longer the registered attempt "
                f"for session {session_id!r} -- refusing to journal a decision on its behalf"
            )

    async def retire_log_records(
        self,
        deployment_id: str,
        tenant_id: str,
        command_id: str,
        *,
        operator_fingerprint: str,
        targets: list[LogRetirementTarget],
        reason: str,
        restore_attempt: tuple[str, str] | None = None,
    ) -> LogRetirementReceipt:
        """`restore_attempt` is `(session_id, attempt_id)` and is supplied
        ONLY by the candidate reconciliation runner, for the `EXPIRE`
        decisions it journals on its own behalf.

        Independent review (2026-11-28, round 8, finding 2, High): a
        SUPERSEDED runner committed an EXPIRE event to this journal.
        Every candidate-side write was fenced by then, but this one is an
        AUTHORITY write, so the candidate fence could not see it -- and a
        journaled retirement is permanent. When supplied, the attempt is
        validated inside this method's own transaction, under the same
        session row lock attempt registration takes, so a runner that has
        been superseded cannot journal anything.

        Left optional because an operator-issued `DELETE` has no restore
        attempt to bind to; it is gated by the maintenance fence and the
        operator's own permissions instead."""
        if reason not in ("DELETE", "EXPIRE"):
            raise LifecycleValidationError(f"reason must be DELETE or EXPIRE, got {reason!r}")
        if not targets:
            raise LifecycleValidationError("retire_log_records requires a non-empty targets list")
        request_params: dict[str, Any] = {
            "deployment_id": deployment_id,
            "reason": reason,
            "targets": [
                {
                    "project_id": t.project_id,
                    "application_id": t.application_id,
                    "log_id": t.log_id,
                    "retirement_key_id": t.retirement_key_id,
                    "retirement_hmac": t.retirement_hmac,
                    # Consolidated finding 9: the rule is part of what
                    # identifies this command's PARAMETERS, so reusing a
                    # command_id with an explicitly changed rule
                    # conflicts instead of silently replaying as if it
                    # were the same decision.
                    #
                    # This is NOT the same as putting it in
                    # `log_retirement_target_fingerprint`, which must
                    # stay byte-stable so an existing receipt still
                    # matches its own command. `_replay_matches` tolerates
                    # a stored target that predates the key (below), so
                    # an older journal entry's retry is unaffected.
                    "match_rule": t.match_rule,
                }
                for t in targets
            ],
        }
        outcome = _Outcome()
        try:
            async with self._engine.begin() as conn:
                won, op_row = await self._claim_operation(
                    conn,
                    scope_type="TENANT",
                    scope_id=tenant_id,
                    command_id=command_id,
                    operation="LOG_RETIREMENT",
                    request_params=request_params,
                )
                if not won:
                    op_row = self._check_replay(
                        op_row, operation="LOG_RETIREMENT", request_params=request_params
                    )
                    # Manifest-model review (finding 5): when the stored
                    # request JSON predates `match_rule`,
                    # `_request_params_match` cannot compare it and
                    # correctly skips it -- but skipping it let a retry
                    # explicitly change COMPATIBILITY to EXACT while the
                    # DURABLE EVENT still carried COMPATIBILITY.
                    #
                    # The durable event is the decision. Compare against
                    # that, not against a request record whose shape
                    # depends on when it was written.
                    await self._assert_submitted_rules_match_journal(
                        conn, tenant_id=tenant_id, command_id=command_id, targets=targets
                    )
                    if op_row.state == "BLOCKED":
                        outcome.error = _blocked_error(op_row)
                    else:
                        outcome.receipt = _to_log_retirement_receipt(op_row)
                else:
                    # Focused review (2026-11-28, finding 2): journal
                    # ADMISSION and purge completion must SERIALIZE, not
                    # merely both check. Checking the terminal state
                    # without holding the tenant lock is a
                    # time-of-check/time-of-use window: the reviewer
                    # paused a retirement just after its check,
                    # completed LIVE_PURGED, resumed, and journaled a
                    # new undischarged obligation against an empty
                    # tenant footprint.
                    #
                    # Both operations now take this tenant's identity
                    # lock first, so one of two things is true and
                    # neither leaves an obligation stuck: the journal
                    # commits first and the purge discharges it, or the
                    # purge commits first and journaling rejects.
                    #
                    # Ordered tenant -> deployment_state, matching
                    # `begin_tenant_offboarding` (round 9 finding 1's
                    # lesson: one canonical order for every path that
                    # takes both).
                    await self._assert_tenant_not_offboarded(conn, tenant_id)
                    depl_row = (
                        await conn.execute(
                            select(deployment_state)
                            .where(deployment_state.c.deployment_id == deployment_id)
                            .with_for_update()
                        )
                    ).one()
                    if restore_attempt is not None:
                        # Round 8, finding 2: validate the runner's
                        # attempt INSIDE this journaling transaction,
                        # under the same session row lock attempt
                        # registration takes. A superseded runner's
                        # EXPIRE must never become a durable decision.
                        #
                        # Round 9, finding 1: ordered AFTER the
                        # `deployment_state` lock above, never before.
                        # `finalize_restore` and `promote_restore` both
                        # take deployment_state THEN restore_session, and
                        # round 8's version took the session lock first
                        # -- so a concurrent expiry and finalize
                        # deadlocked. One canonical order for every path
                        # that touches both rows:
                        # deployment_state -> restore_session.
                        await self._assert_current_restore_attempt(
                            conn, *restore_attempt, deployment_id=deployment_id
                        )
                    if depl_row.state not in ("FENCED", "RECONCILING"):
                        # ADR-025 Phase 3 Slice B: a restore session
                        # (deployment_state == RECONCILING) must not
                        # block ordinary, unrelated retirement/expiry
                        # decisions for the duration of the restore --
                        # the plan's own "if a new decision occurs
                        # during replay, require catch-up to a new
                        # checkpoint" explicitly anticipates new
                        # retirements landing WHILE a restore is in
                        # progress (that is exactly what the
                        # `current_authority_change_epoch` drift check
                        # on every export page exists to let a
                        # reconciliation runner detect and catch up on).
                        # Still requires the maintenance fence (FENCED)
                        # or an active restore (RECONCILING) -- never
                        # SERVING/FENCING.
                        await conn.execute(
                            update(authority_operation)
                            .where(
                                authority_operation.c.scope_type == "TENANT",
                                authority_operation.c.scope_id == tenant_id,
                                authority_operation.c.command_id == command_id,
                            )
                            .values(
                                state="BLOCKED",
                                error_code="NOT_FENCED",
                                operator_fingerprint=operator_fingerprint,
                                decided_at=_now(),
                            )
                        )
                        outcome.error = LifecycleStateError(
                            f"cannot retire log records while deployment {deployment_id!r} is "
                            f"{depl_row.state!r} (must be FENCED or RECONCILING) -- destructive "
                            "operations require the maintenance fence"
                        )
                    else:
                        # Per-tenant contiguous revision counter -- same
                        # "ensure the row exists via ON CONFLICT DO
                        # NOTHING before FOR UPDATE locks it" pattern as
                        # storage/postgres/backend.py::log_ingestion_counters,
                        # closing the "lock on an absent row locks
                        # nothing" gap proactively rather than waiting
                        # for a reviewer to find it again.
                        await conn.execute(
                            pg_insert(log_retirement_journal_counters)
                            .values(tenant_id=tenant_id, next_revision=1)
                            .on_conflict_do_nothing(index_elements=["tenant_id"])
                        )
                        counter_row = (
                            await conn.execute(
                                select(log_retirement_journal_counters.c.next_revision)
                                .where(log_retirement_journal_counters.c.tenant_id == tenant_id)
                                .with_for_update()
                            )
                        ).one()
                        start_revision = counter_row.next_revision
                        decided_at = _now()
                        revision_list = list(range(start_revision, start_revision + len(targets)))
                        await conn.execute(
                            retirement_event.insert(),
                            [
                                {
                                    "tenant_id": tenant_id,
                                    "revision": revision,
                                    "command_id": command_id,
                                    "project_id": target.project_id,
                                    "application_id": target.application_id,
                                    "log_id": target.log_id,
                                    "retirement_key_id": target.retirement_key_id,
                                    "retirement_hmac": target.retirement_hmac,
                                    "reason": reason,
                                    # Round 6, findings 1/2: the journal
                                    # records what each target
                                    # authorizes, so restore replay can
                                    # decide whether compatibility
                                    # matching is permitted for an entry
                                    # whose original record may be
                                    # absent from the backup.
                                    "match_rule": target.match_rule,
                                    # Model Definition C: journal WHO
                                    # created this obligation.
                                    "origin": (
                                        "RESTORE_RUNNER"
                                        if restore_attempt is not None
                                        else "OPERATOR"
                                    ),
                                    "decided_at": decided_at,
                                }
                                for revision, target in zip(revision_list, targets, strict=True)
                            ],
                        )
                        await conn.execute(
                            update(log_retirement_journal_counters)
                            .where(log_retirement_journal_counters.c.tenant_id == tenant_id)
                            .values(next_revision=start_revision + len(targets))
                        )
                        # ADR-025 Phase 3 Slice B: a new retirement
                        # command is one of the three categories a
                        # restore session's checkpoint must cover.
                        await self._bump_authority_change_epoch(conn)
                        await conn.execute(
                            update(authority_operation)
                            .where(
                                authority_operation.c.scope_type == "TENANT",
                                authority_operation.c.scope_id == tenant_id,
                                authority_operation.c.command_id == command_id,
                            )
                            .values(
                                state="DECISION_DURABLE",
                                operator_fingerprint=operator_fingerprint,
                                authority_revision=start_revision,
                                decided_at=decided_at,
                            )
                        )
                        # Manifest-model review (finding 1, High): a
                        # runner-origin obligation is NOT discharged
                        # here. Discharging at journal time reported the
                        # command as applied before the candidate write
                        # had committed -- a replay forced to fail after
                        # journaling left the ciphertext PRESENT while
                        # the authority exported the command as applied
                        # and advanced its watermark.
                        #
                        # Definition C says "discharged by the replay
                        # that created it, on the candidate it was
                        # computed from", and that means AFTER that
                        # replay commits. The runner calls
                        # `acknowledge_log_retirement_applied` itself
                        # once the candidate guard is durable.
                        #
                        # Replayability does not depend on discharge for
                        # runner-origin commands: `origin` already
                        # records that the fenced attempt created them
                        # (validated in this transaction above), which
                        # is their provenance. Discharge is only about
                        # releasing the reopen gate.
                        outcome.receipt = LogRetirementReceipt(
                            tenant_id=tenant_id,
                            command_id=command_id,
                            state="DECISION_DURABLE",
                            reason=reason,
                            revisions=tuple(revision_list),
                            deployment_id=deployment_id,
                            target_fingerprint=log_retirement_target_fingerprint(
                                request_params["targets"]
                            ),
                            match_rule_fingerprint=log_retirement_match_rule_fingerprint(
                                [
                                    {**t, "match_rule": t_obj.match_rule}
                                    for t, t_obj in zip(
                                        request_params["targets"], targets, strict=True
                                    )
                                ]
                            ),
                        )
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise LifecycleUnavailableError(
                f"could not retire log records for tenant {tenant_id!r}: {exc}"
            ) from exc
        if outcome.error is not None:
            raise outcome.error
        assert isinstance(outcome.receipt, LogRetirementReceipt)
        return outcome.receipt

    # -- Store surface: Phase 3 Slice B increment 1 (restore contracts) --

    async def begin_restore(
        self,
        deployment_id: str,
        command_id: str,
        *,
        operator_fingerprint: str,
        evidence_ids: list[str],
    ) -> RestoreSessionReceipt:
        request_params = {"evidence_ids": evidence_ids}
        outcome = _Outcome()
        try:
            async with self._engine.begin() as conn:
                won, op_row = await self._claim_operation(
                    conn,
                    scope_type="DEPLOYMENT",
                    scope_id=deployment_id,
                    command_id=command_id,
                    operation="RESTORE_BEGIN",
                    request_params=request_params,
                )
                if not won:
                    op_row = self._check_replay(
                        op_row, operation="RESTORE_BEGIN", request_params=request_params
                    )
                    if op_row.state == "BLOCKED":
                        outcome.error = _blocked_error(op_row)
                    else:
                        session_row = (
                            await conn.execute(
                                select(restore_session).where(
                                    restore_session.c.deployment_id == deployment_id,
                                    restore_session.c.command_id == command_id,
                                )
                            )
                        ).one()
                        outcome.receipt = _to_restore_session_receipt(op_row, session_row)
                elif not evidence_ids:
                    await conn.execute(
                        update(authority_operation)
                        .where(
                            authority_operation.c.scope_type == "DEPLOYMENT",
                            authority_operation.c.scope_id == deployment_id,
                            authority_operation.c.command_id == command_id,
                        )
                        .values(
                            state="BLOCKED",
                            error_code="EVIDENCE_REQUIRED",
                            operator_fingerprint=operator_fingerprint,
                            decided_at=_now(),
                        )
                    )
                    outcome.error = LifecycleValidationError(
                        "begin_restore requires a non-empty evidence_ids list"
                    )
                else:
                    depl_row = (
                        await conn.execute(
                            select(deployment_state)
                            .where(deployment_state.c.deployment_id == deployment_id)
                            .with_for_update()
                        )
                    ).one()
                    # Serialized by the deployment_state row lock just
                    # taken above -- two concurrent begin_restore calls
                    # for the same deployment cannot both see "no ACTIVE
                    # session" and both proceed.
                    active_session = (
                        await conn.execute(
                            select(restore_session.c.session_id).where(
                                restore_session.c.deployment_id == deployment_id,
                                restore_session.c.state == "ACTIVE",
                            )
                        )
                    ).first()
                    if depl_row.state != "FENCED":
                        await conn.execute(
                            update(authority_operation)
                            .where(
                                authority_operation.c.scope_type == "DEPLOYMENT",
                                authority_operation.c.scope_id == deployment_id,
                                authority_operation.c.command_id == command_id,
                            )
                            .values(
                                state="BLOCKED",
                                error_code="NOT_FENCED",
                                operator_fingerprint=operator_fingerprint,
                                generation=depl_row.generation,
                                authority_revision=depl_row.authority_revision,
                                decided_at=_now(),
                            )
                        )
                        outcome.error = LifecycleStateError(
                            f"cannot begin restore for deployment {deployment_id!r} from state "
                            f"{depl_row.state!r} (must be FENCED) -- restore requires the "
                            "confirmed maintenance fence"
                        )
                    elif active_session is not None:
                        await conn.execute(
                            update(authority_operation)
                            .where(
                                authority_operation.c.scope_type == "DEPLOYMENT",
                                authority_operation.c.scope_id == deployment_id,
                                authority_operation.c.command_id == command_id,
                            )
                            .values(
                                state="BLOCKED",
                                error_code="ACTIVE_RESTORE_SESSION_EXISTS",
                                operator_fingerprint=operator_fingerprint,
                                generation=depl_row.generation,
                                authority_revision=depl_row.authority_revision,
                                decided_at=_now(),
                            )
                        )
                        outcome.error = LifecycleStateError(
                            f"deployment {deployment_id!r} already has an ACTIVE restore "
                            "session -- only one restore session may be open at a time"
                        )
                    elif await self._has_pending_tenant_offboard_purge(conn, deployment_id):
                        # Independent review (2026-11-26, Slice C
                        # follow-up finding 1): a restore must not be
                        # able to supersede a fence/generation a pending
                        # tenant offboard purge is still bound to --
                        # checked under the SAME deployment_state lock
                        # just taken above, before this deployment ever
                        # enters RECONCILING.
                        await conn.execute(
                            update(authority_operation)
                            .where(
                                authority_operation.c.scope_type == "DEPLOYMENT",
                                authority_operation.c.scope_id == deployment_id,
                                authority_operation.c.command_id == command_id,
                            )
                            .values(
                                state="BLOCKED",
                                error_code="PENDING_TENANT_OFFBOARD_PURGE",
                                operator_fingerprint=operator_fingerprint,
                                generation=depl_row.generation,
                                authority_revision=depl_row.authority_revision,
                                decided_at=_now(),
                            )
                        )
                        outcome.error = LifecycleStateError(
                            f"cannot begin restore for deployment {deployment_id!r}: at "
                            "least one tenant's offboarding decision is durable but not "
                            "yet acknowledged LIVE_PURGED -- the purge must complete (or "
                            "the live footprint confirmed empty) before this deployment's "
                            "database incarnation may change"
                        )
                    elif not await self._evidence_verifier.verify(
                        deployment_id=deployment_id,
                        operation="RESTORE_BEGIN",
                        evidence_ids=evidence_ids,
                    ):
                        await conn.execute(
                            update(authority_operation)
                            .where(
                                authority_operation.c.scope_type == "DEPLOYMENT",
                                authority_operation.c.scope_id == deployment_id,
                                authority_operation.c.command_id == command_id,
                            )
                            .values(
                                state="BLOCKED",
                                error_code="EVIDENCE_NOT_VERIFIED",
                                operator_fingerprint=operator_fingerprint,
                                generation=depl_row.generation,
                                authority_revision=depl_row.authority_revision,
                                decided_at=_now(),
                            )
                        )
                        outcome.error = LifecycleValidationError(
                            "begin_restore's isolation evidence could not be verified"
                        )
                    else:
                        # Reads (never advances) the checkpoint this
                        # session is anchored to -- NOT proof of a
                        # complete, contiguous history by itself; that
                        # proof is the (not-yet-built) authority
                        # history-export increment's job.
                        checkpoint_epoch = await self._lock_authority_change_epoch(conn)
                        session_id = f"restore_{secrets.token_hex(16)}"
                        candidate_incarnation_id = f"candidate_{secrets.token_hex(16)}"
                        decided_at = _now()
                        await conn.execute(
                            pg_insert(restore_session).values(
                                session_id=session_id,
                                deployment_id=deployment_id,
                                candidate_incarnation_id=candidate_incarnation_id,
                                source_generation=depl_row.generation,
                                operator_id=operator_fingerprint,
                                command_id=command_id,
                                state="ACTIVE",
                                authority_checkpoint_epoch=checkpoint_epoch,
                                began_at=decided_at,
                            )
                        )
                        new_revision = depl_row.authority_revision + 1
                        await conn.execute(
                            update(deployment_state)
                            .where(deployment_state.c.deployment_id == deployment_id)
                            .values(
                                state="RECONCILING",
                                authority_revision=new_revision,
                                updated_at=decided_at,
                            )
                        )
                        await conn.execute(
                            update(authority_operation)
                            .where(
                                authority_operation.c.scope_type == "DEPLOYMENT",
                                authority_operation.c.scope_id == deployment_id,
                                authority_operation.c.command_id == command_id,
                            )
                            .values(
                                state="DECISION_DURABLE",
                                operator_fingerprint=operator_fingerprint,
                                evidence_ids_json=evidence_ids,
                                generation=depl_row.generation,
                                authority_revision=new_revision,
                                decided_at=decided_at,
                            )
                        )
                        outcome.receipt = RestoreSessionReceipt(
                            session_id=session_id,
                            deployment_id=deployment_id,
                            candidate_incarnation_id=candidate_incarnation_id,
                            source_generation=depl_row.generation,
                            state="ACTIVE",
                            authority_checkpoint_epoch=checkpoint_epoch,
                            command_id=command_id,
                        )
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise LifecycleUnavailableError(
                f"could not begin restore for deployment {deployment_id!r}: {exc}"
            ) from exc
        if outcome.error is not None:
            raise outcome.error
        assert isinstance(outcome.receipt, RestoreSessionReceipt)
        return outcome.receipt

    async def finalize_restore(
        self,
        deployment_id: str,
        session_id: str,
        command_id: str,
        *,
        operator_fingerprint: str,
        candidate_incarnation_id: str,
    ) -> RestoreFinalizationReceipt:
        request_params = {
            "session_id": session_id,
            "candidate_incarnation_id": candidate_incarnation_id,
        }
        outcome = _Outcome()
        try:
            async with self._engine.begin() as conn:
                won, op_row = await self._claim_operation(
                    conn,
                    scope_type="DEPLOYMENT",
                    scope_id=deployment_id,
                    command_id=command_id,
                    operation="RESTORE_FINALIZE",
                    request_params=request_params,
                )
                if not won:
                    op_row = self._check_replay(
                        op_row, operation="RESTORE_FINALIZE", request_params=request_params
                    )
                    if op_row.state == "BLOCKED":
                        outcome.error = _blocked_error(op_row)
                    else:
                        # The winning call already wrote
                        # `restore_session.finalized_epoch` -- read it
                        # back directly rather than overloading
                        # `authority_operation`'s own deployment-scoped
                        # `authority_revision` column, which means
                        # something unrelated for every OTHER command.
                        replayed_session = (
                            await conn.execute(
                                select(restore_session.c.finalized_epoch).where(
                                    restore_session.c.session_id == session_id
                                )
                            )
                        ).one()
                        outcome.receipt = RestoreFinalizationReceipt(
                            session_id=session_id,
                            deployment_id=deployment_id,
                            command_id=command_id,
                            state="FINALIZED",
                            finalized_epoch=replayed_session.finalized_epoch,
                        )
                else:
                    # Same deployment_state row lock every other fencing
                    # command uses -- serializes against a concurrent
                    # begin_fencing/reopen/promote_restore for this
                    # deployment, even though finalize does not itself
                    # mutate this row.
                    await conn.execute(
                        select(deployment_state)
                        .where(deployment_state.c.deployment_id == deployment_id)
                        .with_for_update()
                    )
                    session_row = (
                        await conn.execute(
                            select(restore_session)
                            .where(restore_session.c.session_id == session_id)
                            .with_for_update()
                        )
                    ).first()
                    error_code: str | None = None
                    if (
                        session_row is None
                        or session_row.deployment_id != deployment_id
                        or session_row.state != "ACTIVE"
                    ):
                        error_code = "RESTORE_SESSION_NOT_ACTIVE"
                    elif session_row.candidate_incarnation_id != candidate_incarnation_id:
                        error_code = "INCARNATION_MISMATCH"
                    current_epoch: int | None = None
                    if error_code is None:
                        assert session_row is not None
                        # Fresh epoch read under the SAME lock every
                        # other epoch-aware command uses -- "no newer
                        # relevant decision exists" as of right now.
                        current_epoch = await self._lock_authority_change_epoch(conn)
                        # Independent review follow-up (2026-11-25,
                        # High): per-tenant progress ALONE let
                        # finalization succeed after a pass the runner
                        # itself reported BLOCKED -- it is blind to
                        # candidate-side-only facts (unknown-tenant
                        # inventory, policy/counter work, the committed
                        # marker, configured-key provenance). Require
                        # the SEPARATE, durable, session-wide
                        # completion record the trusted runner alone
                        # publishes, matching this exact candidate
                        # incarnation and epoch -- "an operator calling
                        # the finalize endpoint with a matching ID
                        # alone cannot establish completion."
                        completion_row = (
                            await conn.execute(
                                select(restore_session_completion).where(
                                    restore_session_completion.c.session_id == session_id
                                )
                            )
                        ).first()
                        # Round 6, finding 4 (High): the proof must come
                        # from the attempt that is registered RIGHT NOW
                        # and that attempt must have finished cleanly.
                        # An IN_PROGRESS attempt means a runner is
                        # currently re-checking this candidate -- the
                        # reviewer paused one before its schema check and
                        # finalized on the previous receipt; a FAILED one
                        # means the last re-check did not pass. Neither
                        # may be finalized on, and an absent attempt row
                        # means reconciliation was never registered at
                        # all.
                        attempt_row = (
                            await conn.execute(
                                select(
                                    restore_session_attempt.c.attempt_id,
                                    restore_session_attempt.c.state,
                                    restore_session_attempt.c.candidate_incarnation_id,
                                ).where(restore_session_attempt.c.session_id == session_id)
                            )
                        ).first()
                        if (
                            completion_row is None
                            or completion_row.candidate_incarnation_id != candidate_incarnation_id
                            or completion_row.verified_through_epoch != current_epoch
                            or attempt_row is None
                            or attempt_row.state != "COMPLETE"
                            or attempt_row.attempt_id != completion_row.attempt_id
                            or attempt_row.candidate_incarnation_id != candidate_incarnation_id
                        ):
                            error_code = "RECONCILIATION_NOT_ACKNOWLEDGED"
                        else:
                            incomplete = (
                                await conn.execute(
                                    select(tenant_state.c.tenant_id)
                                    .where(
                                        ~exists(
                                            select(1).where(
                                                restore_tenant_progress.c.session_id == session_id,
                                                restore_tenant_progress.c.tenant_id
                                                == tenant_state.c.tenant_id,
                                                restore_tenant_progress.c.completed.is_(True),
                                                restore_tenant_progress.c.verified_through_epoch
                                                == current_epoch,
                                            )
                                        )
                                    )
                                    .limit(1)
                                )
                            ).first()
                            if incomplete is not None:
                                error_code = "RECONCILIATION_INCOMPLETE"
                    decided_at = _now()
                    if error_code is not None:
                        await conn.execute(
                            update(authority_operation)
                            .where(
                                authority_operation.c.scope_type == "DEPLOYMENT",
                                authority_operation.c.scope_id == deployment_id,
                                authority_operation.c.command_id == command_id,
                            )
                            .values(
                                state="BLOCKED",
                                error_code=error_code,
                                operator_fingerprint=operator_fingerprint,
                                decided_at=decided_at,
                            )
                        )
                        outcome.error = LifecycleStateError(
                            f"cannot finalize restore session {session_id!r} for deployment "
                            f"{deployment_id!r}: {error_code}"
                        )
                    else:
                        assert session_row is not None
                        assert current_epoch is not None
                        await conn.execute(
                            update(restore_session)
                            .where(restore_session.c.session_id == session_id)
                            .values(
                                state="FINALIZED",
                                finalized_at=decided_at,
                                finalized_epoch=current_epoch,
                            )
                        )
                        await conn.execute(
                            update(authority_operation)
                            .where(
                                authority_operation.c.scope_type == "DEPLOYMENT",
                                authority_operation.c.scope_id == deployment_id,
                                authority_operation.c.command_id == command_id,
                            )
                            .values(
                                state="DECISION_DURABLE",
                                operator_fingerprint=operator_fingerprint,
                                decided_at=decided_at,
                            )
                        )
                        outcome.receipt = RestoreFinalizationReceipt(
                            session_id=session_id,
                            deployment_id=deployment_id,
                            command_id=command_id,
                            state="FINALIZED",
                            finalized_epoch=current_epoch,
                        )
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise LifecycleUnavailableError(
                f"could not finalize restore session {session_id!r}: {exc}"
            ) from exc
        if outcome.error is not None:
            raise outcome.error
        assert isinstance(outcome.receipt, RestoreFinalizationReceipt)
        return outcome.receipt

    async def promote_restore(
        self,
        deployment_id: str,
        session_id: str,
        command_id: str,
        *,
        operator_fingerprint: str,
        evidence_ids: list[str],
    ) -> RestorePromotionReceipt:
        request_params = {"session_id": session_id, "evidence_ids": evidence_ids}
        outcome = _Outcome()
        try:
            async with self._engine.begin() as conn:
                won, op_row = await self._claim_operation(
                    conn,
                    scope_type="DEPLOYMENT",
                    scope_id=deployment_id,
                    command_id=command_id,
                    operation="RESTORE_PROMOTE",
                    request_params=request_params,
                )
                if not won:
                    op_row = self._check_replay(
                        op_row, operation="RESTORE_PROMOTE", request_params=request_params
                    )
                    if op_row.state == "BLOCKED":
                        outcome.error = _blocked_error(op_row)
                    else:
                        # "Retries return the existing decision, not the
                        # current one" -- `generation`/`authority_revision`
                        # come from the SNAPSHOT `authority_operation`
                        # stored at decision time (mirrors
                        # `_to_fencing_receipt`), never a fresh
                        # `deployment_state` read, which could have moved
                        # on since (a later fencing cycle). The
                        # incarnation itself never changes for this
                        # session once minted, so `restore_session` is
                        # still the correct, stable source for it.
                        replayed_session = (
                            await conn.execute(
                                select(restore_session.c.candidate_incarnation_id).where(
                                    restore_session.c.session_id == session_id
                                )
                            )
                        ).one()
                        outcome.receipt = RestorePromotionReceipt(
                            deployment_id=deployment_id,
                            session_id=session_id,
                            command_id=command_id,
                            state="PROMOTED",
                            generation=op_row.generation,
                            authority_revision=op_row.authority_revision,
                            database_incarnation_id=replayed_session.candidate_incarnation_id,
                        )
                else:
                    depl_row = (
                        await conn.execute(
                            select(deployment_state)
                            .where(deployment_state.c.deployment_id == deployment_id)
                            .with_for_update()
                        )
                    ).one()
                    session_row = (
                        await conn.execute(
                            select(restore_session)
                            .where(restore_session.c.session_id == session_id)
                            .with_for_update()
                        )
                    ).first()
                    error_code = None
                    if (
                        session_row is None
                        or session_row.deployment_id != deployment_id
                        or session_row.state != "FINALIZED"
                    ):
                        error_code = "RESTORE_SESSION_NOT_FINALIZED"
                    elif depl_row.state != "RECONCILING":
                        error_code = "NOT_RECONCILING"
                    elif not evidence_ids:
                        error_code = "EVIDENCE_REQUIRED"
                    elif await self._has_pending_tenant_offboard_purge(conn, deployment_id):
                        # Independent review (2026-11-26, Slice C
                        # follow-up finding 1): "recheck at promotion" --
                        # rechecked under the SAME deployment_state lock
                        # just taken above, immediately before this
                        # deployment would leave RECONCILING for a new
                        # generation/incarnation a pending purge is not
                        # bound to.
                        error_code = "PENDING_TENANT_OFFBOARD_PURGE"
                    decided_at = _now()
                    if error_code is None:
                        assert session_row is not None
                        # Recheck under the SAME lock: "a mismatch
                        # retains RECONCILING and requires catch-up" --
                        # something mutated between finalize and
                        # promote, so this session is no longer provably
                        # fresh. Un-finalize it rather than promoting on
                        # stale verification.
                        current_epoch = await self._lock_authority_change_epoch(conn)
                        # "Promotion must recheck the same binding" --
                        # not just `finalized_epoch`, but the SAME
                        # session-wide completion record finalize
                        # itself required, still matching this exact
                        # candidate incarnation and epoch.
                        completion_row = (
                            await conn.execute(
                                select(restore_session_completion).where(
                                    restore_session_completion.c.session_id == session_id
                                )
                            )
                        ).first()
                        # Round 6, finding 4: recheck the ATTEMPT
                        # binding too. A new reconciliation attempt
                        # starting between finalize and promote
                        # supersedes the proof finalize relied on, so
                        # promotion must not proceed on it either.
                        attempt_row = (
                            await conn.execute(
                                select(
                                    restore_session_attempt.c.attempt_id,
                                    restore_session_attempt.c.state,
                                ).where(restore_session_attempt.c.session_id == session_id)
                            )
                        ).first()
                        if current_epoch != session_row.finalized_epoch or (
                            completion_row is None
                            or completion_row.candidate_incarnation_id
                            != session_row.candidate_incarnation_id
                            or completion_row.verified_through_epoch != current_epoch
                            or attempt_row is None
                            or attempt_row.state != "COMPLETE"
                            or attempt_row.attempt_id != completion_row.attempt_id
                        ):
                            await conn.execute(
                                update(restore_session)
                                .where(restore_session.c.session_id == session_id)
                                .values(state="ACTIVE", finalized_at=None, finalized_epoch=None)
                            )
                            error_code = "AUTHORITY_CHANGED_SINCE_FINALIZE"
                        elif not await self._evidence_verifier.verify(
                            deployment_id=deployment_id,
                            operation="RESTORE_PROMOTE",
                            evidence_ids=evidence_ids,
                        ):
                            error_code = "EVIDENCE_NOT_VERIFIED"
                    if error_code is not None:
                        await conn.execute(
                            update(authority_operation)
                            .where(
                                authority_operation.c.scope_type == "DEPLOYMENT",
                                authority_operation.c.scope_id == deployment_id,
                                authority_operation.c.command_id == command_id,
                            )
                            .values(
                                state="BLOCKED",
                                error_code=error_code,
                                operator_fingerprint=operator_fingerprint,
                                generation=depl_row.generation,
                                authority_revision=depl_row.authority_revision,
                                decided_at=decided_at,
                            )
                        )
                        outcome.error = LifecycleStateError(
                            f"cannot promote restore session {session_id!r} for deployment "
                            f"{deployment_id!r}: {error_code}"
                        )
                    else:
                        assert session_row is not None
                        new_generation = depl_row.generation + 1
                        new_revision = depl_row.authority_revision + 1
                        new_incarnation = session_row.candidate_incarnation_id
                        await conn.execute(
                            update(deployment_state)
                            .where(deployment_state.c.deployment_id == deployment_id)
                            .values(
                                state="SERVING",
                                generation=new_generation,
                                authority_revision=new_revision,
                                database_incarnation_id=new_incarnation,
                                updated_at=decided_at,
                            )
                        )
                        await conn.execute(
                            update(restore_session)
                            .where(restore_session.c.session_id == session_id)
                            .values(state="PROMOTED")
                        )
                        await conn.execute(
                            update(authority_operation)
                            .where(
                                authority_operation.c.scope_type == "DEPLOYMENT",
                                authority_operation.c.scope_id == deployment_id,
                                authority_operation.c.command_id == command_id,
                            )
                            .values(
                                state="DECISION_DURABLE",
                                operator_fingerprint=operator_fingerprint,
                                evidence_ids_json=evidence_ids,
                                generation=new_generation,
                                authority_revision=new_revision,
                                decided_at=decided_at,
                            )
                        )
                        outcome.receipt = RestorePromotionReceipt(
                            deployment_id=deployment_id,
                            session_id=session_id,
                            command_id=command_id,
                            state="PROMOTED",
                            generation=new_generation,
                            authority_revision=new_revision,
                            database_incarnation_id=new_incarnation,
                        )
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise LifecycleUnavailableError(
                f"could not promote restore session {session_id!r}: {exc}"
            ) from exc
        if outcome.error is not None:
            raise outcome.error
        assert isinstance(outcome.receipt, RestorePromotionReceipt)
        return outcome.receipt

    async def enroll_retirement_key(
        self,
        key_id: str,
        command_id: str,
        *,
        operator_fingerprint: str,
        sha256_fingerprint: str,
    ) -> KeyEnrollmentReceipt:
        request_params = {"sha256_fingerprint": sha256_fingerprint}
        outcome = _Outcome()
        try:
            async with self._engine.begin() as conn:
                won, op_row = await self._claim_operation(
                    conn,
                    scope_type="KEY",
                    scope_id=key_id,
                    command_id=command_id,
                    operation="KEY_ENROLLMENT",
                    request_params=request_params,
                )
                if not won:
                    op_row = self._check_replay(
                        op_row, operation="KEY_ENROLLMENT", request_params=request_params
                    )
                    if op_row.state == "BLOCKED":
                        outcome.error = _blocked_error(op_row)
                    else:
                        outcome.receipt = _to_key_enrollment_receipt(op_row)
                else:
                    # Atomic winner-detection via ON CONFLICT DO NOTHING
                    # -- no advisory lock needed first, unlike
                    # `_lock_tenant_identity`'s own gap: here, whichever
                    # transaction's INSERT actually lands is unambiguous
                    # by construction.
                    inserted = (
                        await conn.execute(
                            pg_insert(retirement_key_fingerprint)
                            .values(
                                key_id=key_id,
                                sha256_fingerprint=sha256_fingerprint,
                                registered_by_operator_id=operator_fingerprint,
                                command_id=command_id,
                                registered_at=_now(),
                            )
                            .on_conflict_do_nothing(index_elements=["key_id"])
                            .returning(retirement_key_fingerprint.c.key_id)
                        )
                    ).first()
                    if inserted is not None:
                        # A genuinely new key -- one of the three
                        # categories a restore checkpoint must cover.
                        await self._bump_authority_change_epoch(conn)
                        await conn.execute(
                            update(authority_operation)
                            .where(
                                authority_operation.c.scope_type == "KEY",
                                authority_operation.c.scope_id == key_id,
                                authority_operation.c.command_id == command_id,
                            )
                            .values(
                                state="DECISION_DURABLE",
                                operator_fingerprint=operator_fingerprint,
                                decided_at=_now(),
                            )
                        )
                        outcome.receipt = KeyEnrollmentReceipt(
                            key_id=key_id, command_id=command_id, state="DECISION_DURABLE"
                        )
                    else:
                        existing = (
                            await conn.execute(
                                select(retirement_key_fingerprint.c.sha256_fingerprint)
                                .where(retirement_key_fingerprint.c.key_id == key_id)
                                .with_for_update()
                            )
                        ).one()
                        if existing.sha256_fingerprint == sha256_fingerprint:
                            # Idempotent: a different command_id
                            # re-asserting the SAME, already-enrolled
                            # fingerprint -- harmless, no epoch bump
                            # (nothing actually changed).
                            await conn.execute(
                                update(authority_operation)
                                .where(
                                    authority_operation.c.scope_type == "KEY",
                                    authority_operation.c.scope_id == key_id,
                                    authority_operation.c.command_id == command_id,
                                )
                                .values(
                                    state="DECISION_DURABLE",
                                    operator_fingerprint=operator_fingerprint,
                                    decided_at=_now(),
                                )
                            )
                            outcome.receipt = KeyEnrollmentReceipt(
                                key_id=key_id, command_id=command_id, state="DECISION_DURABLE"
                            )
                        else:
                            # "Do not automatically bless configured
                            # material for an already-referenced key" --
                            # never silently re-blessed.
                            await conn.execute(
                                update(authority_operation)
                                .where(
                                    authority_operation.c.scope_type == "KEY",
                                    authority_operation.c.scope_id == key_id,
                                    authority_operation.c.command_id == command_id,
                                )
                                .values(
                                    state="BLOCKED",
                                    error_code="KEY_FINGERPRINT_MISMATCH",
                                    operator_fingerprint=operator_fingerprint,
                                    decided_at=_now(),
                                )
                            )
                            outcome.error = LifecycleConflictError(
                                f"key {key_id!r} is already enrolled with a different "
                                "fingerprint -- cannot be re-blessed with new material"
                            )
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise LifecycleUnavailableError(
                f"could not enroll retirement key {key_id!r}: {exc}"
            ) from exc
        if outcome.error is not None:
            raise outcome.error
        assert isinstance(outcome.receipt, KeyEnrollmentReceipt)
        return outcome.receipt

    # -- Store surface: Phase 3 Slice B increment 2 (authority export) --

    async def get_restore_session(self, session_id: str) -> RestoreSessionStatus | None:
        try:
            async with self._engine.connect() as conn:
                row = (
                    await conn.execute(
                        select(restore_session).where(restore_session.c.session_id == session_id)
                    )
                ).first()
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise LifecycleUnavailableError(
                f"could not read restore session {session_id!r}: {exc}"
            ) from exc
        if row is None:
            return None
        return RestoreSessionStatus(
            session_id=row.session_id,
            deployment_id=row.deployment_id,
            candidate_incarnation_id=row.candidate_incarnation_id,
            source_generation=row.source_generation,
            state=row.state,
            authority_checkpoint_epoch=row.authority_checkpoint_epoch,
            began_at=row.began_at.isoformat(),
        )

    async def export_tenant_states(
        self, *, cursor: str | None, limit: int
    ) -> TenantStateExportPage:
        if limit <= 0:
            raise LifecycleValidationError("limit must be positive")
        after = _decode_cursor(cursor)
        try:
            async with self._engine.connect() as conn:
                query = (
                    select(tenant_state.c.tenant_id, tenant_state.c.state)
                    .order_by(tenant_state.c.tenant_id)
                    .limit(limit + 1)
                )
                if after is not None:
                    query = query.where(tenant_state.c.tenant_id > after)
                rows = (await conn.execute(query)).all()
                current_epoch = await self._read_authority_change_epoch(conn)
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise LifecycleUnavailableError(f"could not export tenant states: {exc}") from exc
        has_more = len(rows) > limit
        page_rows = rows[:limit]
        return TenantStateExportPage(
            records=tuple(
                TenantStateExportRecord(tenant_id=r.tenant_id, state=r.state) for r in page_rows
            ),
            next_cursor=_encode_cursor(page_rows[-1].tenant_id) if has_more else None,
            current_authority_change_epoch=current_epoch,
        )

    async def export_key_fingerprints(
        self, *, cursor: str | None, limit: int
    ) -> KeyFingerprintExportPage:
        if limit <= 0:
            raise LifecycleValidationError("limit must be positive")
        after = _decode_cursor(cursor)
        try:
            async with self._engine.connect() as conn:
                query = (
                    select(
                        retirement_key_fingerprint.c.key_id,
                        retirement_key_fingerprint.c.sha256_fingerprint,
                    )
                    .order_by(retirement_key_fingerprint.c.key_id)
                    .limit(limit + 1)
                )
                if after is not None:
                    query = query.where(retirement_key_fingerprint.c.key_id > after)
                rows = (await conn.execute(query)).all()
                current_epoch = await self._read_authority_change_epoch(conn)
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise LifecycleUnavailableError(f"could not export key fingerprints: {exc}") from exc
        has_more = len(rows) > limit
        page_rows = rows[:limit]
        return KeyFingerprintExportPage(
            records=tuple(
                KeyFingerprintExportRecord(key_id=r.key_id, sha256_fingerprint=r.sha256_fingerprint)
                for r in page_rows
            ),
            next_cursor=_encode_cursor(page_rows[-1].key_id) if has_more else None,
            current_authority_change_epoch=current_epoch,
        )

    async def export_retirement_journal(
        self, tenant_id: str, *, cursor: int | None, limit: int
    ) -> RetirementJournalExportPage:
        if limit <= 0:
            raise LifecycleValidationError("limit must be positive")
        start_revision = (cursor or 0) + 1
        try:
            async with self._engine.connect() as conn:
                # Finding 1: each record carries its COMMAND's full
                # revision range, computed over the whole journal rather
                # than this page, so a replay can tell when a command is
                # complete even if its revisions straddle a page.
                command_extent = (
                    select(
                        retirement_event.c.command_id,
                        func.min(retirement_event.c.revision).label("command_start_revision"),
                        func.max(retirement_event.c.revision).label("command_end_revision"),
                    )
                    .where(retirement_event.c.tenant_id == tenant_id)
                    .group_by(retirement_event.c.command_id)
                    .subquery()
                )
                rows = (
                    await conn.execute(
                        select(
                            retirement_event,
                            command_extent.c.command_start_revision,
                            command_extent.c.command_end_revision,
                        )
                        .join(
                            command_extent,
                            command_extent.c.command_id == retirement_event.c.command_id,
                        )
                        .where(
                            retirement_event.c.tenant_id == tenant_id,
                            retirement_event.c.revision >= start_revision,
                        )
                        .order_by(retirement_event.c.revision)
                        .limit(limit + 1)
                    )
                ).all()
                # A pure read -- no ensure-insert here (unlike every
                # writer of this counter): a tenant with no journal
                # entries yet simply has no counter row, which means no
                # retirement was ever journaled for it, i.e. final
                # revision 0. Mutating a counter table from a read-only
                # export method would be its own, separate defect.
                counter_row = (
                    await conn.execute(
                        select(log_retirement_journal_counters.c.next_revision).where(
                            log_retirement_journal_counters.c.tenant_id == tenant_id
                        )
                    )
                ).first()
                current_epoch = await self._read_authority_change_epoch(conn)
                # Round 9, finding 3: the live-applied watermark travels
                # with the export, so a replay can tell a retirement the
                # live database CONFIRMED applying from one it rejected.
                applied_through = (
                    await conn.execute(
                        select(log_retirement_reconciliation.c.applied_through_revision).where(
                            log_retirement_reconciliation.c.tenant_id == tenant_id
                        )
                    )
                ).scalar()
                # Round 10, finding 2: the PER-COMMAND acknowledgements,
                # not just the contiguous prefix. A command applied out
                # of order is still verified.
                #
                # Consolidated finding 10: restricted to the commands on
                # THIS page. The first version selected the tenant's
                # entire acknowledgement history on every page, so both
                # the response size and the query work grew with history
                # even though the page limit was fixed -- a consumer
                # paging a long-lived tenant's journal re-downloaded
                # every command id it had already seen, per page.
                #
                # A caller only ever needs the verification answer for
                # the records it is being handed, which is exactly this
                # page's command ids.
                # `rows[:limit]` is this page; `rows` may hold one extra
                # row used only to detect `has_more`, and that row's
                # command must not be answered for here.
                page_command_ids = {r.command_id for r in rows[:limit]}
                applied_commands = (
                    frozenset(
                        (
                            await conn.execute(
                                select(log_retirement_applied_commands.c.command_id).where(
                                    log_retirement_applied_commands.c.tenant_id == tenant_id,
                                    log_retirement_applied_commands.c.command_id.in_(
                                        page_command_ids
                                    ),
                                )
                            )
                        ).scalars()
                    )
                    if page_command_ids
                    else frozenset()
                )
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise LifecycleUnavailableError(
                f"could not export retirement journal for tenant {tenant_id!r}: {exc}"
            ) from exc
        final_revision = (counter_row.next_revision - 1) if counter_row is not None else 0
        has_more = len(rows) > limit
        page_rows = rows[:limit]
        # Defensive contiguity check -- should always hold given this
        # journal's own PK/counter discipline, but a gap here is an
        # authority-DB inconsistency bug, never something to paper over
        # with a successful-looking page.
        for i, row in enumerate(page_rows):
            expected = start_revision + i
            if row.revision != expected:
                raise LifecycleUnavailableError(
                    f"retirement journal for tenant {tenant_id!r} has a gap: expected "
                    f"revision {expected}, found {row.revision}"
                )
        last_revision_in_page = page_rows[-1].revision if page_rows else (cursor or 0)
        return RetirementJournalExportPage(
            tenant_id=tenant_id,
            records=tuple(
                RetirementEventExportRecord(
                    revision=r.revision,
                    command_id=r.command_id,
                    project_id=r.project_id,
                    application_id=r.application_id,
                    log_id=r.log_id,
                    retirement_key_id=r.retirement_key_id,
                    retirement_hmac=r.retirement_hmac,
                    reason=r.reason,
                    origin=r.origin,
                    match_rule=r.match_rule,
                    command_start_revision=r.command_start_revision,
                    command_end_revision=r.command_end_revision,
                )
                for r in page_rows
            ),
            next_cursor=last_revision_in_page if has_more else None,
            is_final=(not has_more) and last_revision_in_page >= final_revision,
            final_revision=final_revision,
            applied_through_revision=applied_through or 0,
            applied_command_ids=applied_commands,
            current_authority_change_epoch=current_epoch,
        )

    async def acknowledge_restore_tenant_progress(
        self,
        session_id: str,
        tenant_id: str,
        *,
        candidate_incarnation_id: str,
        through_revision: int,
        completed: bool,
        verified_through_epoch: int,
        restore_attempt: tuple[str, str] | None = None,
    ) -> None:
        """`restore_attempt` is `(session_id, attempt_id)`, supplied by the
        candidate reconciliation runner.

        Independent review (2026-11-28, round 9, finding 5): a SUPERSEDED
        runner overwrote a newer attempt's per-tenant progress. The
        older runner was paused just before its `completed=False` write;
        the newer one then reconciled the tenant cleanly and recorded
        `completed=True`; the older one resumed and clobbered it back to
        `False`, so finalization failed with RECONCILIATION_INCOMPLETE on
        a candidate that was in fact fully reconciled.

        Round 8 fenced the EXPIRE journal write for exactly this reason
        and I did not carry it to the OTHER authority write the runner
        makes -- the sibling-path failure again. Validated inside this
        method's own transaction."""
        try:
            async with self._engine.begin() as conn:
                if restore_attempt is not None:
                    await self._assert_current_restore_attempt(conn, *restore_attempt)
                session_row = (
                    await conn.execute(
                        select(restore_session.c.candidate_incarnation_id).where(
                            restore_session.c.session_id == session_id
                        )
                    )
                ).first()
                if session_row is None:
                    raise LifecycleStateError(f"no such restore session {session_id!r}")
                if session_row.candidate_incarnation_id != candidate_incarnation_id:
                    raise LifecycleStateError(
                        f"candidate incarnation {candidate_incarnation_id!r} does not match "
                        f"session {session_id!r}'s own recorded incarnation "
                        f"{session_row.candidate_incarnation_id!r}"
                    )
                await conn.execute(
                    pg_insert(restore_tenant_progress)
                    .values(
                        session_id=session_id,
                        tenant_id=tenant_id,
                        applied_through_revision=through_revision,
                        completed=completed,
                        candidate_incarnation_id=candidate_incarnation_id,
                        verified_through_epoch=verified_through_epoch,
                    )
                    .on_conflict_do_update(
                        index_elements=["session_id", "tenant_id"],
                        set_={
                            "applied_through_revision": func.greatest(
                                restore_tenant_progress.c.applied_through_revision,
                                through_revision,
                            ),
                            "completed": completed,
                            "candidate_incarnation_id": candidate_incarnation_id,
                            "verified_through_epoch": verified_through_epoch,
                        },
                    )
                )
        except LifecycleStateError:
            raise
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise LifecycleUnavailableError(
                f"could not acknowledge restore progress for session {session_id!r}, "
                f"tenant {tenant_id!r}: {exc}"
            ) from exc

    async def begin_candidate_reconciliation_attempt(
        self, session_id: str, *, candidate_incarnation_id: str
    ) -> ReconciliationAttempt:
        """Register a new reconciliation attempt and invalidate any
        previous completion, ATOMICALLY, before the runner checks
        anything. Returns the new `attempt_id`.

        Independent review (2026-11-27, round 6, finding 4, High): round
        5 revoked the stale proof when a pass FINISHED, which leaves the
        whole duration of the pass as a window in which the old receipt
        is still valid -- the reviewer paused a second pass before its
        schema check and finalized on the earlier receipt. Doing this
        first closes the window by construction, and it also covers a
        runner that is killed mid-pass: the attempt row stays
        `IN_PROGRESS`, so finalization keeps refusing without anything
        having to run cleanup.

        One attempt row per session, overwritten on each new attempt --
        the previous attempt is thereby superseded, and because
        `restore_session_completion.attempt_id` must equal the
        registered attempt, an older runner still mid-pass can no longer
        publish a completion at all."""
        attempt_id = f"attempt_{uuid.uuid4().hex}"
        now = _now()
        attempt_seq = 1
        try:
            async with self._engine.begin() as conn:
                # Independent review (2026-11-28, round 7, finding 2,
                # High): the SESSION ROW LOCK. Registration, completion
                # publication, finalization and promotion all take this
                # same lock, so none of them can read the completion
                # proof and then have another one change it underneath --
                # the reviewer paused each of finalize and promote just
                # after it read the completion, committed a new
                # IN_PROGRESS attempt, and watched both succeed on the
                # superseded proof.
                session_row = (
                    await conn.execute(
                        select(
                            restore_session.c.candidate_incarnation_id,
                            restore_session.c.state,
                        )
                        .where(restore_session.c.session_id == session_id)
                        .with_for_update()
                    )
                ).first()
                if session_row is None:
                    raise LifecycleStateError(f"no such restore session {session_id!r}")
                # Independent review (round 7, finding 2): the eligible
                # state is enforced BEFORE anything is invalidated. A
                # direct runner retry against an already-FINALIZED
                # session used to delete that session's completion proof
                # and only then reject the session -- rejecting the
                # caller while destroying the very proof the finalized
                # session depends on.
                if session_row.state != "ACTIVE":
                    raise LifecycleStateError(
                        f"restore session {session_id!r} is {session_row.state!r}, not ACTIVE "
                        "-- a new reconciliation attempt may only begin on an ACTIVE session, "
                        "and this one's existing completion proof is left untouched"
                    )
                if session_row.candidate_incarnation_id != candidate_incarnation_id:
                    raise LifecycleStateError(
                        f"candidate incarnation {candidate_incarnation_id!r} does not match "
                        f"session {session_id!r}'s own recorded incarnation "
                        f"{session_row.candidate_incarnation_id!r}"
                    )
                # Only now invalidate, in the SAME transaction that
                # registers the new attempt -- never two statements a
                # reader could observe between.
                await conn.execute(
                    delete(restore_session_completion).where(
                        restore_session_completion.c.session_id == session_id
                    )
                )
                # Round 8, finding 1: issue the ORDERING. Read the
                # current sequence under the session lock already held
                # above and increment it, so two attempts can always be
                # compared even if they claim the candidate out of order.
                previous_seq = (
                    await conn.execute(
                        select(restore_session_attempt.c.attempt_seq).where(
                            restore_session_attempt.c.session_id == session_id
                        )
                    )
                ).scalar()
                attempt_seq = (previous_seq or 0) + 1
                await conn.execute(
                    pg_insert(restore_session_attempt)
                    .values(
                        session_id=session_id,
                        attempt_id=attempt_id,
                        attempt_seq=attempt_seq,
                        candidate_incarnation_id=candidate_incarnation_id,
                        state="IN_PROGRESS",
                        started_at=now,
                        updated_at=now,
                    )
                    .on_conflict_do_update(
                        index_elements=["session_id"],
                        set_={
                            "attempt_id": attempt_id,
                            "attempt_seq": attempt_seq,
                            "candidate_incarnation_id": candidate_incarnation_id,
                            "state": "IN_PROGRESS",
                            "started_at": now,
                            "updated_at": now,
                        },
                    )
                )
        except LifecycleStateError:
            raise
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise LifecycleUnavailableError(
                f"could not begin a reconciliation attempt for session {session_id!r}: {exc}"
            ) from exc
        return ReconciliationAttempt(attempt_id=attempt_id, attempt_seq=attempt_seq)

    async def fail_candidate_reconciliation_attempt(self, session_id: str, attempt_id: str) -> None:
        """Mark the registered attempt FAILED, if it is still this one.

        Finalization already refuses on an `IN_PROGRESS` attempt, so this
        is not what withholds the proof -- it records the outcome so an
        operator can tell "still running" from "ran and failed". An
        attempt that has since been superseded is left alone: the newer
        attempt is the current fact."""
        try:
            async with self._engine.begin() as conn:
                await conn.execute(
                    update(restore_session_attempt)
                    .where(
                        restore_session_attempt.c.session_id == session_id,
                        restore_session_attempt.c.attempt_id == attempt_id,
                    )
                    .values(state="FAILED", updated_at=_now())
                )
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise LifecycleUnavailableError(
                f"could not record the failed reconciliation attempt for session "
                f"{session_id!r}: {exc}"
            ) from exc

    async def revoke_candidate_reconciliation_completion(self, session_id: str) -> None:
        """See `lifecycle.backend.LogLifecycleAuthorityStore` for the
        rationale (independent review 2026-11-27, round 5, finding 4).
        Deliberately does NOT verify a candidate incarnation: a pass that
        is blocked may be blocked precisely because it could not
        establish which candidate this is, and refusing to revoke in
        that case would preserve exactly the stale proof this exists to
        remove. Deleting a completion row is always the safe direction
        -- the worst outcome is that the runner must make one more clean
        pass before finalization."""
        try:
            async with self._engine.begin() as conn:
                await conn.execute(
                    delete(restore_session_completion).where(
                        restore_session_completion.c.session_id == session_id
                    )
                )
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise LifecycleUnavailableError(
                f"could not revoke candidate reconciliation completion for session "
                f"{session_id!r}: {exc}"
            ) from exc

    async def acknowledge_candidate_reconciliation_complete(
        self,
        session_id: str,
        *,
        attempt_id: str,
        candidate_incarnation_id: str,
        verified_through_epoch: int,
    ) -> None:
        try:
            async with self._engine.begin() as conn:
                # Round 6, finding 4: only the CURRENTLY REGISTERED
                # attempt may publish. An older runner that was still
                # mid-pass when a newer attempt started is refused by
                # identity, not by timing.
                # Round 7, finding 2: the same session lock every other
                # step takes, so a publication cannot interleave with a
                # new registration or with finalization.
                locked = (
                    await conn.execute(
                        select(restore_session.c.state)
                        .where(restore_session.c.session_id == session_id)
                        .with_for_update()
                    )
                ).first()
                if locked is None:
                    raise LifecycleStateError(f"no such restore session {session_id!r}")
                if locked.state != "ACTIVE":
                    raise LifecycleStateError(
                        f"restore session {session_id!r} is {locked.state!r}, not ACTIVE -- a "
                        "completion proof may only be published for an ACTIVE session"
                    )
                attempt_row = (
                    await conn.execute(
                        select(restore_session_attempt.c.attempt_id).where(
                            restore_session_attempt.c.session_id == session_id
                        )
                    )
                ).first()
                if attempt_row is None or attempt_row.attempt_id != attempt_id:
                    raise LifecycleStateError(
                        f"reconciliation attempt {attempt_id!r} for session {session_id!r} is "
                        "no longer the registered attempt -- a newer attempt has started, so "
                        "this pass may not publish a completion proof"
                    )
                session_row = (
                    await conn.execute(
                        select(restore_session.c.candidate_incarnation_id).where(
                            restore_session.c.session_id == session_id
                        )
                    )
                ).first()
                if session_row is None:
                    raise LifecycleStateError(f"no such restore session {session_id!r}")
                if session_row.candidate_incarnation_id != candidate_incarnation_id:
                    raise LifecycleStateError(
                        f"candidate incarnation {candidate_incarnation_id!r} does not match "
                        f"session {session_id!r}'s own recorded incarnation "
                        f"{session_row.candidate_incarnation_id!r}"
                    )
                now = _now()
                await conn.execute(
                    pg_insert(restore_session_completion)
                    .values(
                        session_id=session_id,
                        candidate_incarnation_id=candidate_incarnation_id,
                        verified_through_epoch=verified_through_epoch,
                        acknowledged_at=now,
                        attempt_id=attempt_id,
                    )
                    .on_conflict_do_update(
                        index_elements=["session_id"],
                        set_={
                            "candidate_incarnation_id": candidate_incarnation_id,
                            "verified_through_epoch": verified_through_epoch,
                            "acknowledged_at": now,
                            "attempt_id": attempt_id,
                        },
                    )
                )
                await conn.execute(
                    update(restore_session_attempt)
                    .where(
                        restore_session_attempt.c.session_id == session_id,
                        restore_session_attempt.c.attempt_id == attempt_id,
                    )
                    .values(state="COMPLETE", updated_at=now)
                )
        except LifecycleStateError:
            raise
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise LifecycleUnavailableError(
                f"could not acknowledge candidate reconciliation completion for session "
                f"{session_id!r}: {exc}"
            ) from exc

    async def acknowledge_log_retirement_applied(self, tenant_id: str, command_id: str) -> None:
        """Independent review (2026-11-24, finding 2 original; finding 1
        follow-up): called by `storage.postgres.backend.
        PostgresTelemetryStore.apply_log_retirements` immediately after
        its own local apply is confirmed durable (fresh or replayed) --
        records that THIS SPECIFIC command is applied, then recomputes
        `log_retirement_reconciliation.applied_through_revision` as the
        longest CONTIGUOUS prefix of consecutive completed command
        ranges starting at revision 1 -- never the mere maximum of any
        acknowledged range (follow-up finding 1: applying command 2
        before command 1 must leave `reopen` blocked; applying command
        1 afterward must then advance through both). A no-op if
        `command_id` has no matching `DECISION_DURABLE` `LOG_RETIREMENT`
        journal entry. Deliberately NOT an operator command -- no
        `operator_fingerprint`, no `authority_operation` ledger entry;
        this is an internal system fact, not an operator-directed
        decision. Idempotent: re-acknowledging an already-recorded
        command is a plain `ON CONFLICT DO NOTHING`, and recomputing the
        same prefix twice is a no-op update."""
        try:
            async with self._engine.begin() as conn:
                op_row = (
                    await conn.execute(
                        select(authority_operation).where(
                            authority_operation.c.scope_type == "TENANT",
                            authority_operation.c.scope_id == tenant_id,
                            authority_operation.c.command_id == command_id,
                            authority_operation.c.operation == "LOG_RETIREMENT",
                            authority_operation.c.state == "DECISION_DURABLE",
                        )
                    )
                ).first()
                if op_row is None:
                    return
                target_count = len(op_row.request_params_json["targets"])
                start_revision = op_row.authority_revision
                end_revision = start_revision + target_count - 1

                # One shared implementation with the runner-origin
                # auto-discharge in `retire_log_records` (model
                # Definition C): both mean the same thing by
                # "discharged", so neither can drift.
                await self._record_command_applied(
                    conn,
                    tenant_id=tenant_id,
                    command_id=command_id,
                    start_revision=start_revision,
                    end_revision=end_revision,
                )
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise LifecycleUnavailableError(
                f"could not acknowledge log retirement applied for tenant {tenant_id!r}, "
                f"command {command_id!r}: {exc}"
            ) from exc
