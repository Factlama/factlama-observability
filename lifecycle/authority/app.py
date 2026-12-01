"""The LogLifecycleAuthority's own small, operator-facing internal admin
API (ADR-025 Phase 1, OBS-17): fencing begin/confirm/reopen and the
tenant admission-retire flag. Deliberately separate from
`operations/log_admission.py` (the cheap, read-only, per-request
admission checks `collector`/`query` use) -- privileged command issuance
and routine admission checking are different trust boundaries with
different callers.

Deliberately does not use `operations.metrics`/`operations.concurrency`/
`operations.request_deadline` -- `lifecycle` is fully isolated from
`operations` by import-linter contract, and this is a low-traffic,
operator-only admin surface, not a public, high-volume route; skipping
that middleware here is a deliberate scope choice, not an oversight.
"""

import logging
from datetime import datetime, timezone
from typing import Annotated, Literal

from fastapi import Depends, FastAPI, Query, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from lifecycle.authority.auth import (
    authenticate_operator,
    require_global_permission,
    require_log_retirement_scope,
    require_permission,
)
from lifecycle.authority.bootstrap import check_authority_ready, lifespan
from lifecycle.authority.errors import AuthorityError, AuthorityErrorCode
from lifecycle.authority.operators import OperatorContext, OperatorPermission
from lifecycle.backend import LogLifecycleAuthorityStore
from lifecycle.errors import (
    LifecycleConflictError,
    LifecycleStateError,
    LifecycleUnavailableError,
    LifecycleValidationError,
)
from lifecycle.records import (
    EvidenceAssertion,
    EvidenceAssertionCode,
    EvidenceAttestationReceipt,
    FencingReceipt,
    KeyEnrollmentReceipt,
    KeyFingerprintExportPage,
    LogRetirementReceipt,
    LogRetirementTarget,
    RestoreFinalizationReceipt,
    RestorePromotionReceipt,
    RestoreSessionReceipt,
    RestoreSessionStatus,
    RetirementJournalExportPage,
    TenantEnrollmentReceipt,
    TenantOffboardingReceipt,
    TenantRetirementReceipt,
    TenantStateExportPage,
)

logger = logging.getLogger(__name__)

app = FastAPI(title="FactLama Log Lifecycle Authority", version="0.1", lifespan=lifespan)


def get_authority_store(request: Request) -> LogLifecycleAuthorityStore:
    """Populated by `lifecycle.authority.bootstrap.lifespan` at process
    startup. Tests override this dependency directly."""
    store: LogLifecycleAuthorityStore = request.app.state.authority_store
    return store


async def get_authority_readiness(request: Request) -> bool:
    """A live check, not just "did startup succeed once\""."""
    return await check_authority_ready(request.app)


@app.exception_handler(AuthorityError)
async def handle_authority_error(_: Request, exc: AuthorityError) -> JSONResponse:
    return JSONResponse(status_code=exc.status_code, content=exc.to_body())


def _map_lifecycle_error(exc: Exception) -> AuthorityError:
    """Every `lifecycle.errors` exception becomes a typed, client-visible
    `AuthorityError` -- a route never leaks a raw storage exception."""
    if isinstance(exc, LifecycleUnavailableError):
        return AuthorityError(AuthorityErrorCode.DEPENDENCY_UNAVAILABLE, exc.message)
    if isinstance(exc, LifecycleStateError):
        return AuthorityError(AuthorityErrorCode.CONFLICT, exc.message)
    if isinstance(exc, LifecycleConflictError):
        return AuthorityError(AuthorityErrorCode.CONFLICT, exc.message)
    if isinstance(exc, LifecycleValidationError):
        return AuthorityError(AuthorityErrorCode.INVALID_ARGUMENT, exc.message)
    raise exc


@app.get("/health/live")
async def health_live() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/health/ready")
async def health_ready(
    authority_ready: Annotated[bool, Depends(get_authority_readiness)],
) -> JSONResponse:
    if not authority_ready:
        return JSONResponse(status_code=503, content={"status": "unavailable"})
    return JSONResponse(status_code=200, content={"status": "ok"})


def _fencing_receipt_json(receipt: FencingReceipt) -> dict[str, object]:
    return {
        "schema_version": "0.1",
        "deployment_id": receipt.deployment_id,
        "command_id": receipt.command_id,
        "operation": receipt.operation,
        "state": receipt.state,
        "generation": receipt.generation,
        "authority_revision": receipt.authority_revision,
        "error_code": receipt.error_code,
    }


def _rfc3339_z(value: datetime) -> str:
    """Independent review (2026-11-26, Slice C follow-up finding 3):
    `common.schema.json#/$defs/Timestamp`'s pattern requires a literal
    `Z` suffix -- `datetime.isoformat()` alone produces `+00:00` for an
    aware UTC datetime (exactly what real PostgreSQL `TIMESTAMPTZ`
    columns round-trip as), which that pattern rejects. Mirrors
    `query.api.app._rfc3339_z` exactly; duplicated rather than shared
    across the two services' own import-linter-separated boundaries."""
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _tenant_retirement_receipt_json(receipt: TenantRetirementReceipt) -> dict[str, object]:
    return {
        "schema_version": "0.1",
        "tenant_id": receipt.tenant_id,
        "command_id": receipt.command_id,
        "state": receipt.state,
        "retired": receipt.retired,
        "error_code": receipt.error_code,
    }


def _tenant_enrollment_receipt_json(receipt: TenantEnrollmentReceipt) -> dict[str, object]:
    return {
        "schema_version": "0.1",
        "tenant_id": receipt.tenant_id,
        "command_id": receipt.command_id,
        "state": receipt.state,
        "enrolled": receipt.enrolled,
        "error_code": receipt.error_code,
    }


def _tenant_offboarding_receipt_json(receipt: TenantOffboardingReceipt) -> dict[str, object]:
    """Independent review (2026-11-26, finding 4): must conform to the
    PUBLISHED `contracts/schemas/log_lifecycle_receipt.schema.json`
    (shared with `DELETE`/`EXPIRE`/`RESTORE`), which this renderer
    previously ignored entirely -- it omitted `operation`,
    `deployment_generation`, `authority_revision`, `evidence_ids`, and
    `backup_cleanup_pending` (all required, unconditionally), and
    emitted an `error_code` key the schema does not define at all
    (`additionalProperties: false`).

    `begin_tenant_offboarding`/`acknowledge_tenant_offboarding_purge`
    never actually RETURN a `state="BLOCKED"` receipt to a caller of
    this function -- every blocked outcome raises instead (see each
    method's own docstring), so this renderer is only ever invoked for
    `DECISION_DURABLE`/`LIVE_PURGED`, matching the schema's own
    conditional `minimum`/`minItems` tightening for exactly those two
    states. `backup_cleanup_pending` is unconditionally `True`: this
    workflow never claims backup-media cleanup, "physical backup
    erasure must be reported separately and never inferred from
    LIVE_PURGED." `database_incarnation_id` is deliberately NOT
    rendered -- it has no place in the public schema at all."""
    return {
        "schema_version": "0.1",
        "tenant_id": receipt.tenant_id,
        "command_id": receipt.command_id,
        "deployment_id": receipt.deployment_id,
        "operation": "OFFBOARD",
        "state": receipt.state,
        "reported_at": _rfc3339_z(receipt.reported_at),
        "authority_revision": receipt.authority_revision,
        "deployment_generation": receipt.deployment_generation,
        "backup_cleanup_pending": True,
        "evidence_ids": list(receipt.evidence_ids),
    }


class BeginFencingRequest(BaseModel):
    """`command_id` is the caller-supplied idempotency/correlation key --
    distinct from `operator_fingerprint`, which is never accepted here at
    all: it is always derived server-side from the authenticated
    operator (`authenticate_operator`)."""

    command_id: str


@app.post("/admin/deployments/{deployment_id}/fence/begin")
async def begin_fencing_route(
    deployment_id: str,
    body: BeginFencingRequest,
    operator: Annotated[OperatorContext, Depends(authenticate_operator)],
    store: Annotated[LogLifecycleAuthorityStore, Depends(get_authority_store)],
) -> JSONResponse:
    require_permission(
        operator,
        OperatorPermission.DEPLOYMENT_LIFECYCLE,
        scope_kind="DEPLOYMENT",
        scope_id=deployment_id,
    )
    try:
        receipt = await store.begin_fencing(
            deployment_id, body.command_id, operator_fingerprint=operator.operator_id
        )
    except (LifecycleUnavailableError, LifecycleStateError, LifecycleConflictError) as exc:
        raise _map_lifecycle_error(exc) from exc
    return JSONResponse(status_code=200, content=_fencing_receipt_json(receipt))


class ConfirmFencedRequest(BaseModel):
    command_id: str
    evidence_ids: list[str]


@app.post("/admin/deployments/{deployment_id}/fence/confirm")
async def confirm_fenced_route(
    deployment_id: str,
    body: ConfirmFencedRequest,
    operator: Annotated[OperatorContext, Depends(authenticate_operator)],
    store: Annotated[LogLifecycleAuthorityStore, Depends(get_authority_store)],
) -> JSONResponse:
    require_permission(
        operator,
        OperatorPermission.DEPLOYMENT_LIFECYCLE,
        scope_kind="DEPLOYMENT",
        scope_id=deployment_id,
    )
    try:
        receipt = await store.confirm_fenced(
            deployment_id,
            body.command_id,
            operator_fingerprint=operator.operator_id,
            evidence_ids=body.evidence_ids,
        )
    except (
        LifecycleUnavailableError,
        LifecycleStateError,
        LifecycleConflictError,
        LifecycleValidationError,
    ) as exc:
        raise _map_lifecycle_error(exc) from exc
    return JSONResponse(status_code=200, content=_fencing_receipt_json(receipt))


class ReopenRequest(BaseModel):
    command_id: str
    expected_fenced_generation: int
    readiness_evidence_ids: list[str]


@app.post("/admin/deployments/{deployment_id}/reopen")
async def reopen_route(
    deployment_id: str,
    body: ReopenRequest,
    operator: Annotated[OperatorContext, Depends(authenticate_operator)],
    store: Annotated[LogLifecycleAuthorityStore, Depends(get_authority_store)],
) -> JSONResponse:
    require_permission(
        operator,
        OperatorPermission.DEPLOYMENT_LIFECYCLE,
        scope_kind="DEPLOYMENT",
        scope_id=deployment_id,
    )
    try:
        receipt = await store.reopen(
            deployment_id,
            body.command_id,
            operator_fingerprint=operator.operator_id,
            expected_fenced_generation=body.expected_fenced_generation,
            readiness_evidence_ids=body.readiness_evidence_ids,
        )
    except (
        LifecycleUnavailableError,
        LifecycleStateError,
        LifecycleConflictError,
        LifecycleValidationError,
    ) as exc:
        raise _map_lifecycle_error(exc) from exc
    return JSONResponse(status_code=200, content=_fencing_receipt_json(receipt))


class EnrollTenantRequest(BaseModel):
    command_id: str


@app.post("/admin/tenants/{tenant_id}/enroll")
async def enroll_tenant_route(
    tenant_id: str,
    body: EnrollTenantRequest,
    operator: Annotated[OperatorContext, Depends(authenticate_operator)],
    store: Annotated[LogLifecycleAuthorityStore, Depends(get_authority_store)],
) -> JSONResponse:
    """Independent review finding 3: a tenant must be explicitly
    enrolled before it can ever be admitted."""
    require_permission(
        operator, OperatorPermission.TENANT_ADMIN, scope_kind="TENANT", scope_id=tenant_id
    )
    try:
        receipt = await store.enroll_tenant(
            tenant_id, body.command_id, operator_fingerprint=operator.operator_id
        )
    except (LifecycleUnavailableError, LifecycleStateError, LifecycleConflictError) as exc:
        raise _map_lifecycle_error(exc) from exc
    return JSONResponse(status_code=200, content=_tenant_enrollment_receipt_json(receipt))


class RetireTenantRequest(BaseModel):
    command_id: str


@app.post("/admin/tenants/{tenant_id}/retire")
async def retire_tenant_route(
    tenant_id: str,
    body: RetireTenantRequest,
    operator: Annotated[OperatorContext, Depends(authenticate_operator)],
    store: Annotated[LogLifecycleAuthorityStore, Depends(get_authority_store)],
) -> JSONResponse:
    require_permission(
        operator, OperatorPermission.TENANT_ADMIN, scope_kind="TENANT", scope_id=tenant_id
    )
    try:
        receipt = await store.mark_tenant_retired(
            tenant_id, body.command_id, operator_fingerprint=operator.operator_id
        )
    except (LifecycleUnavailableError, LifecycleStateError, LifecycleConflictError) as exc:
        raise _map_lifecycle_error(exc) from exc
    return JSONResponse(status_code=200, content=_tenant_retirement_receipt_json(receipt))


class BeginTenantOffboardingRequest(BaseModel):
    """`deployment_id` identifies which deployment must already be
    `FENCED` -- "fence the deployment and drain workers as above".
    `evidence_ids` must resolve to real `FENCE_CONFIRM` attestations
    already submitted for this deployment's current fencing cycle --
    reuses that quiescence evidence rather than requiring a second,
    offboarding-specific submission."""

    command_id: str
    deployment_id: str
    evidence_ids: list[str]


@app.post("/admin/tenants/{tenant_id}/offboard")
async def begin_tenant_offboarding_route(
    tenant_id: str,
    body: BeginTenantOffboardingRequest,
    operator: Annotated[OperatorContext, Depends(authenticate_operator)],
    store: Annotated[LogLifecycleAuthorityStore, Depends(get_authority_store)],
) -> JSONResponse:
    """ADR-025 Phase 3 Slice C: appends the permanent terminal
    tenant-retirement decision. Full offboarding requires
    `TENANT_ADMIN`, the SAME permission `retire_tenant_route` above
    already requires -- "full tenant offboarding requires
    tenant-administration permission.\""""
    require_permission(
        operator, OperatorPermission.TENANT_ADMIN, scope_kind="TENANT", scope_id=tenant_id
    )
    try:
        receipt = await store.begin_tenant_offboarding(
            body.deployment_id,
            tenant_id,
            body.command_id,
            operator_fingerprint=operator.operator_id,
            evidence_ids=body.evidence_ids,
        )
    except (
        LifecycleUnavailableError,
        LifecycleStateError,
        LifecycleConflictError,
        LifecycleValidationError,
    ) as exc:
        raise _map_lifecycle_error(exc) from exc
    return JSONResponse(status_code=200, content=_tenant_offboarding_receipt_json(receipt))


# Self-review (2026-11-26): `acknowledge_tenant_offboarding_purge` --
# like `acknowledge_log_retirement_applied`/`acknowledge_restore_tenant_progress`/
# `acknowledge_candidate_reconciliation_complete`, none of which has an
# HTTP route in this file either -- is deliberately NOT exposed here.
# It is called directly, as a Python method, by `storage.postgres.
# backend.PostgresTelemetryStore.offboard_purge_tenant`'s own
# `authority_client` (a direct, same-trust-boundary database
# connection, never a network hop with its own separate operator
# token). An HTTP route gated on nothing but a `TENANT_ADMIN` token
# would let an operator report `LIVE_PURGED` WITHOUT the telemetry
# side having purged or verified anything at all -- the exact
# unsubstantiated-claim failure mode this whole ADR's restore/
# key-provenance review rounds spent five rounds closing. Caught in
# self-review before any independent review round had to find it.


def _evidence_attestation_receipt_json(receipt: EvidenceAttestationReceipt) -> dict[str, object]:
    return {
        "schema_version": "0.1",
        "evidence_id": receipt.evidence_id,
        "deployment_id": receipt.deployment_id,
        "operation": receipt.operation,
    }


class EvidenceAssertionBody(BaseModel):
    """Independent review (2026-11-24, unresolved design note): the
    accepted design's own content boundary excludes free-text
    diagnostics. `assertion_code` must be a member of
    `EvidenceAssertionCode`; `evidence_reference` is a bounded POINTER
    to evidence living elsewhere (a ticket ID, runbook URL, command-
    output digest) -- never free prose."""

    assertion_code: EvidenceAssertionCode
    evidence_reference: str = Field(..., max_length=256)


class AttestEvidenceRequest(BaseModel):
    """ADR-025 Phase 3 Slice A/B. `operation` is `FENCE_CONFIRM`,
    `REOPEN`, `RESTORE_BEGIN`, or `RESTORE_PROMOTE` -- fixed at
    creation, so a quiescence attestation can never later satisfy a
    readiness or restore-isolation/promotion check, or vice versa.
    `assertions` must be non-empty; the store validates every
    assertion's own code against `operation`'s closed vocabulary."""

    command_id: str
    operation: str
    assertions: list[EvidenceAssertionBody] = Field(..., min_length=1)


@app.post("/admin/deployments/{deployment_id}/fence/attest-evidence")
async def attest_evidence_route(
    deployment_id: str,
    body: AttestEvidenceRequest,
    operator: Annotated[OperatorContext, Depends(authenticate_operator)],
    store: Annotated[LogLifecycleAuthorityStore, Depends(get_authority_store)],
) -> JSONResponse:
    """Real, audited evidence submission -- this is what
    `AttestedEvidenceVerifier` checks `confirm_fenced`/`reopen`/
    `begin_restore` evidence against. An operator calls this once per
    piece of evidence, then passes the returned `evidence_id` into the
    next `fence/confirm`, `reopen`, or `restore/begin` call.

    ADR-025 Phase 3 Slice B: a `RESTORE_BEGIN` attestation requires
    `RESTORE_CONTROL`, not `DEPLOYMENT_LIFECYCLE` -- an operator trusted
    for routine fence/reopen evidence is not automatically trusted to
    attest the isolation/provenance claims a restore begins on."""
    if body.operation == "RESTORE_BEGIN":
        require_permission(
            operator,
            OperatorPermission.RESTORE_CONTROL,
            scope_kind="DEPLOYMENT",
            scope_id=deployment_id,
        )
    else:
        require_permission(
            operator,
            OperatorPermission.DEPLOYMENT_LIFECYCLE,
            scope_kind="DEPLOYMENT",
            scope_id=deployment_id,
        )
    try:
        receipt = await store.attest_evidence(
            deployment_id,
            body.command_id,
            operator_fingerprint=operator.operator_id,
            operation=body.operation,
            assertions=[
                EvidenceAssertion(
                    assertion_code=a.assertion_code, evidence_reference=a.evidence_reference
                )
                for a in body.assertions
            ],
        )
    except (
        LifecycleUnavailableError,
        LifecycleStateError,
        LifecycleConflictError,
        LifecycleValidationError,
    ) as exc:
        raise _map_lifecycle_error(exc) from exc
    return JSONResponse(status_code=200, content=_evidence_attestation_receipt_json(receipt))


def _log_retirement_receipt_json(receipt: LogRetirementReceipt) -> dict[str, object]:
    return {
        "schema_version": "0.1",
        "tenant_id": receipt.tenant_id,
        "command_id": receipt.command_id,
        "state": receipt.state,
        "reason": receipt.reason,
        "revisions": list(receipt.revisions),
        "error_code": receipt.error_code,
    }


class LogRetirementTargetBody(BaseModel):
    project_id: str
    application_id: str
    log_id: str
    retirement_key_id: str
    retirement_hmac: str
    match_rule: Literal["EXACT", "COMPATIBILITY"] = "EXACT"
    """What this target authorizes, as reported by trusted resolution on
    the telemetry side (round 7, finding 3). Defaults to the NARROW rule
    so an older client cannot widen a retirement by omitting it -- but
    omitting it for a genuinely pre-rollout identity journals a narrower
    decision than the operator intended, which a replay then cannot
    widen. The telemetry-side resolver reports the rule for exactly this
    reason; it must be carried here rather than dropped."""


class RetireLogRecordsRequest(BaseModel):
    """`targets` must already be the fully cross-key-alias-resolved set
    (`POST /v0.1/admin/log-lifecycle/resolve-retirement-targets` on the
    telemetry-side query API) -- this authority has no access to the
    telemetry database's own alias table, so it cannot resolve this
    itself."""

    command_id: str
    deployment_id: str
    reason: str
    targets: list[LogRetirementTargetBody]


@app.post("/admin/tenants/{tenant_id}/log-retirements")
async def retire_log_records_route(
    tenant_id: str,
    body: RetireLogRecordsRequest,
    operator: Annotated[OperatorContext, Depends(authenticate_operator)],
    store: Annotated[LogLifecycleAuthorityStore, Depends(get_authority_store)],
) -> JSONResponse:
    """Requires `body.deployment_id` to be currently `FENCED` --
    destructive operations run only under the maintenance fence."""
    require_permission(
        operator, OperatorPermission.LOG_RETIREMENT, scope_kind="TENANT", scope_id=tenant_id
    )
    # Independent review (2026-11-24, unresolved design note): tenant
    # scope alone is not sufficient for LOG_RETIREMENT -- every target's
    # own project/application must also fall within the operator's
    # explicitly granted scopes, checked BEFORE the journal write ever
    # happens (never after).
    for target in body.targets:
        require_log_retirement_scope(operator, tenant_id, target.project_id, target.application_id)
    try:
        receipt = await store.retire_log_records(
            body.deployment_id,
            tenant_id,
            body.command_id,
            operator_fingerprint=operator.operator_id,
            targets=[
                LogRetirementTarget(
                    project_id=t.project_id,
                    application_id=t.application_id,
                    log_id=t.log_id,
                    retirement_key_id=t.retirement_key_id,
                    retirement_hmac=t.retirement_hmac,
                    match_rule=t.match_rule,
                )
                for t in body.targets
            ],
            reason=body.reason,
        )
    except (
        LifecycleUnavailableError,
        LifecycleStateError,
        LifecycleConflictError,
        LifecycleValidationError,
    ) as exc:
        raise _map_lifecycle_error(exc) from exc
    return JSONResponse(status_code=200, content=_log_retirement_receipt_json(receipt))


def _restore_session_receipt_json(receipt: RestoreSessionReceipt) -> dict[str, object]:
    return {
        "schema_version": "0.1",
        "session_id": receipt.session_id,
        "deployment_id": receipt.deployment_id,
        "candidate_incarnation_id": receipt.candidate_incarnation_id,
        "source_generation": receipt.source_generation,
        "state": receipt.state,
        "authority_checkpoint_epoch": receipt.authority_checkpoint_epoch,
        "command_id": receipt.command_id,
        "error_code": receipt.error_code,
    }


class BeginRestoreRequest(BaseModel):
    """ADR-025 Phase 3 Slice B, increment 1. `evidence_ids` must resolve
    to `RESTORE_BEGIN` attestations (`POST .../fence/attest-evidence`
    with `operation="RESTORE_BEGIN"`) -- isolation/provenance claims, not
    the ordinary fleet-quiescence evidence `confirm_fenced` checks."""

    command_id: str
    evidence_ids: list[str]


@app.post("/admin/deployments/{deployment_id}/restore/begin")
async def begin_restore_route(
    deployment_id: str,
    body: BeginRestoreRequest,
    operator: Annotated[OperatorContext, Depends(authenticate_operator)],
    store: Annotated[LogLifecycleAuthorityStore, Depends(get_authority_store)],
) -> JSONResponse:
    """Requires the deployment to be currently `FENCED`. Mints a fresh
    `candidate_incarnation_id` (returned in the receipt) and transitions
    the deployment to `RECONCILING`, which `reopen`'s existing `FENCED`
    precondition already blocks -- no change needed there."""
    require_permission(
        operator,
        OperatorPermission.RESTORE_CONTROL,
        scope_kind="DEPLOYMENT",
        scope_id=deployment_id,
    )
    try:
        receipt = await store.begin_restore(
            deployment_id,
            body.command_id,
            operator_fingerprint=operator.operator_id,
            evidence_ids=body.evidence_ids,
        )
    except (
        LifecycleUnavailableError,
        LifecycleStateError,
        LifecycleConflictError,
        LifecycleValidationError,
    ) as exc:
        raise _map_lifecycle_error(exc) from exc
    return JSONResponse(status_code=200, content=_restore_session_receipt_json(receipt))


def _restore_finalization_receipt_json(
    receipt: RestoreFinalizationReceipt,
) -> dict[str, object]:
    return {
        "schema_version": "0.1",
        "session_id": receipt.session_id,
        "deployment_id": receipt.deployment_id,
        "command_id": receipt.command_id,
        "state": receipt.state,
        "finalized_epoch": receipt.finalized_epoch,
        "error_code": receipt.error_code,
    }


class FinalizeRestoreRequest(BaseModel):
    """ADR-025 Phase 3 Slice B, increment 2. `candidate_incarnation_id`
    must equal the EXACT value this session was begun with -- "checks
    the exact candidate database incarnation," never trusted on the
    caller's say alone."""

    command_id: str
    candidate_incarnation_id: str


@app.post("/admin/restore/{session_id}/finalize")
async def finalize_restore_route(
    session_id: str,
    body: FinalizeRestoreRequest,
    operator: Annotated[OperatorContext, Depends(authenticate_operator)],
    store: Annotated[LogLifecycleAuthorityStore, Depends(get_authority_store)],
) -> JSONResponse:
    """Deterministic completeness check -- no operator judgment
    involved, unlike `promote`. Requires the session to be `ACTIVE`,
    the given incarnation to match, and every known tenant's
    `restore_tenant_progress` row to be `completed=True` at the
    CURRENT authority epoch. A `/admin/restore/sessions/{session_id}`
    lookup resolves `deployment_id` for the permission check, since
    this route is addressed by `session_id` alone."""
    status = await store.get_restore_session(session_id)
    if status is None:
        raise AuthorityError(AuthorityErrorCode.NOT_FOUND, f"no restore session {session_id!r}")
    require_permission(
        operator,
        OperatorPermission.RESTORE_CONTROL,
        scope_kind="DEPLOYMENT",
        scope_id=status.deployment_id,
    )
    try:
        receipt = await store.finalize_restore(
            status.deployment_id,
            session_id,
            body.command_id,
            operator_fingerprint=operator.operator_id,
            candidate_incarnation_id=body.candidate_incarnation_id,
        )
    except (
        LifecycleUnavailableError,
        LifecycleStateError,
        LifecycleConflictError,
        LifecycleValidationError,
    ) as exc:
        raise _map_lifecycle_error(exc) from exc
    return JSONResponse(status_code=200, content=_restore_finalization_receipt_json(receipt))


def _restore_promotion_receipt_json(receipt: RestorePromotionReceipt) -> dict[str, object]:
    return {
        "schema_version": "0.1",
        "deployment_id": receipt.deployment_id,
        "session_id": receipt.session_id,
        "command_id": receipt.command_id,
        "state": receipt.state,
        "generation": receipt.generation,
        "authority_revision": receipt.authority_revision,
        "database_incarnation_id": receipt.database_incarnation_id,
        "error_code": receipt.error_code,
    }


class PromoteRestoreRequest(BaseModel):
    """ADR-025 Phase 3 Slice B, increment 2. `evidence_ids` must resolve
    to `RESTORE_PROMOTE` attestations (`POST .../fence/attest-evidence`
    with `operation="RESTORE_PROMOTE"`) -- "operator attestation of
    old-role/session revocation and routing readiness," a separate
    vocabulary from `RESTORE_BEGIN`'s isolation/provenance claims."""

    command_id: str
    evidence_ids: list[str]


@app.post("/admin/restore/{session_id}/promote")
async def promote_restore_route(
    session_id: str,
    body: PromoteRestoreRequest,
    operator: Annotated[OperatorContext, Depends(authenticate_operator)],
    store: Annotated[LogLifecycleAuthorityStore, Depends(get_authority_store)],
) -> JSONResponse:
    """Requires the session to be `FINALIZED` and re-checks the
    authority epoch under the same lock before promoting -- a mismatch
    un-finalizes the session back to `ACTIVE` rather than promoting on
    stale verification. Binds the candidate's own incarnation to a
    fresh serving generation; old workers (baked-in `expected_generation`)
    and workers still physically pointed at the old database (the
    incarnation-proof admission check) are both denied afterward."""
    status = await store.get_restore_session(session_id)
    if status is None:
        raise AuthorityError(AuthorityErrorCode.NOT_FOUND, f"no restore session {session_id!r}")
    require_permission(
        operator,
        OperatorPermission.RESTORE_CONTROL,
        scope_kind="DEPLOYMENT",
        scope_id=status.deployment_id,
    )
    try:
        receipt = await store.promote_restore(
            status.deployment_id,
            session_id,
            body.command_id,
            operator_fingerprint=operator.operator_id,
            evidence_ids=body.evidence_ids,
        )
    except (
        LifecycleUnavailableError,
        LifecycleStateError,
        LifecycleConflictError,
        LifecycleValidationError,
    ) as exc:
        raise _map_lifecycle_error(exc) from exc
    return JSONResponse(status_code=200, content=_restore_promotion_receipt_json(receipt))


def _key_enrollment_receipt_json(receipt: KeyEnrollmentReceipt) -> dict[str, object]:
    return {
        "schema_version": "0.1",
        "key_id": receipt.key_id,
        "command_id": receipt.command_id,
        "state": receipt.state,
        "error_code": receipt.error_code,
    }


class EnrollRetirementKeyRequest(BaseModel):
    command_id: str
    sha256_fingerprint: str


@app.post("/admin/retirement-keys/{key_id}/enroll")
async def enroll_retirement_key_route(
    key_id: str,
    body: EnrollRetirementKeyRequest,
    operator: Annotated[OperatorContext, Depends(authenticate_operator)],
    store: Annotated[LogLifecycleAuthorityStore, Depends(get_authority_store)],
) -> JSONResponse:
    """ADR-025 Phase 3 Slice B, increment 1: the independent authority
    key registry restore reconciliation checks against -- never trusts
    a telemetry-local fingerprint from a restored backup. `retirement_key_fingerprint`
    has no `deployment_id`/`tenant_id` -- a global registry, so this
    checks only permission membership (`require_global_permission`),
    not any deployment/tenant scope."""
    require_global_permission(operator, OperatorPermission.RESTORE_CONTROL)
    try:
        receipt = await store.enroll_retirement_key(
            key_id,
            body.command_id,
            operator_fingerprint=operator.operator_id,
            sha256_fingerprint=body.sha256_fingerprint,
        )
    except (LifecycleUnavailableError, LifecycleConflictError) as exc:
        raise _map_lifecycle_error(exc) from exc
    return JSONResponse(status_code=200, content=_key_enrollment_receipt_json(receipt))


# -- Phase 3 Slice B, increment 2: authority history export + status -----


def _restore_session_status_json(status: RestoreSessionStatus) -> dict[str, object]:
    return {
        "schema_version": "0.1",
        "session_id": status.session_id,
        "deployment_id": status.deployment_id,
        "candidate_incarnation_id": status.candidate_incarnation_id,
        "source_generation": status.source_generation,
        "state": status.state,
        "authority_checkpoint_epoch": status.authority_checkpoint_epoch,
        "began_at": status.began_at,
    }


@app.get("/admin/restore/sessions/{session_id}")
async def get_restore_session_route(
    session_id: str,
    operator: Annotated[OperatorContext, Depends(authenticate_operator)],
    store: Annotated[LogLifecycleAuthorityStore, Depends(get_authority_store)],
) -> JSONResponse:
    """ADR-025 Phase 3 Slice B, increment 2: a plain status read -- the
    candidate reconciliation runner uses this to re-confirm its own
    session is still `ACTIVE` before trusting any export page, and to
    recover session identity on a fresh process restart."""
    require_global_permission(operator, OperatorPermission.RESTORE_CONTROL)
    try:
        status = await store.get_restore_session(session_id)
    except LifecycleUnavailableError as exc:
        raise _map_lifecycle_error(exc) from exc
    if status is None:
        raise AuthorityError(AuthorityErrorCode.NOT_FOUND, f"no restore session {session_id!r}")
    return JSONResponse(status_code=200, content=_restore_session_status_json(status))


def _tenant_state_export_page_json(page: TenantStateExportPage) -> dict[str, object]:
    return {
        "schema_version": "0.1",
        "records": [{"tenant_id": r.tenant_id, "state": r.state} for r in page.records],
        "next_cursor": page.next_cursor,
        "current_authority_change_epoch": page.current_authority_change_epoch,
    }


@app.get("/admin/restore/export/tenant-states")
async def export_tenant_states_route(
    operator: Annotated[OperatorContext, Depends(authenticate_operator)],
    store: Annotated[LogLifecycleAuthorityStore, Depends(get_authority_store)],
    cursor: Annotated[str | None, Query()] = None,
    limit: Annotated[int, Query(gt=0, le=1000)] = 500,
) -> JSONResponse:
    """A global, keyset-paginated snapshot of every `tenant_state` row --
    the candidate reconciliation runner's only authoritative source for
    ENROLLED-vs-RETIRED. Never inferred from anything present in a
    restored backup."""
    require_global_permission(operator, OperatorPermission.RESTORE_CONTROL)
    try:
        page = await store.export_tenant_states(cursor=cursor, limit=limit)
    except (LifecycleUnavailableError, LifecycleValidationError) as exc:
        raise _map_lifecycle_error(exc) from exc
    return JSONResponse(status_code=200, content=_tenant_state_export_page_json(page))


def _key_fingerprint_export_page_json(page: KeyFingerprintExportPage) -> dict[str, object]:
    return {
        "schema_version": "0.1",
        "records": [
            {"key_id": r.key_id, "sha256_fingerprint": r.sha256_fingerprint} for r in page.records
        ],
        "next_cursor": page.next_cursor,
        "current_authority_change_epoch": page.current_authority_change_epoch,
    }


@app.get("/admin/restore/export/key-fingerprints")
async def export_key_fingerprints_route(
    operator: Annotated[OperatorContext, Depends(authenticate_operator)],
    store: Annotated[LogLifecycleAuthorityStore, Depends(get_authority_store)],
    cursor: Annotated[str | None, Query()] = None,
    limit: Annotated[int, Query(gt=0, le=1000)] = 500,
) -> JSONResponse:
    """A keyset-paginated snapshot of the immutable
    `retirement_key_fingerprint` registry -- the candidate reconciliation
    runner's only trusted source of key provenance; it must never
    register a key based on a fingerprint found in a restored backup."""
    require_global_permission(operator, OperatorPermission.RESTORE_CONTROL)
    try:
        page = await store.export_key_fingerprints(cursor=cursor, limit=limit)
    except (LifecycleUnavailableError, LifecycleValidationError) as exc:
        raise _map_lifecycle_error(exc) from exc
    return JSONResponse(status_code=200, content=_key_fingerprint_export_page_json(page))


def _retirement_journal_export_page_json(page: RetirementJournalExportPage) -> dict[str, object]:
    return {
        "schema_version": "0.1",
        "tenant_id": page.tenant_id,
        "records": [
            {
                "revision": r.revision,
                "command_id": r.command_id,
                "project_id": r.project_id,
                "application_id": r.application_id,
                "log_id": r.log_id,
                "retirement_key_id": r.retirement_key_id,
                "retirement_hmac": r.retirement_hmac,
                "reason": r.reason,
                "match_rule": r.match_rule,
                # Model Definition C: replayability follows origin, so a
                # consumer reading this journal over HTTP needs it too.
                "origin": r.origin,
                # Independent review (2026-11-28, round 8, finding 3,
                # High): the HTTP export omitted the durable match rule,
                # so any consumer reading the journal over HTTP -- rather
                # than through the in-process store -- replayed every
                # entry as if it were EXACT. A pre-rollout deletion then
                # silently stopped covering the duplicates it exists to
                # cover.
            }
            for r in page.records
        ],
        "next_cursor": page.next_cursor,
        "is_final": page.is_final,
        "final_revision": page.final_revision,
        "current_authority_change_epoch": page.current_authority_change_epoch,
        # Round 10, finding 2: a consumer reading this journal over HTTP
        # needs the same verification signal the in-process runner uses,
        # or it will replay decisions the live database never confirmed.
        # Carried as a sorted list for a stable JSON shape.
        "applied_command_ids": sorted(page.applied_command_ids),
        "applied_through_revision": page.applied_through_revision,
    }


@app.get("/admin/restore/export/retirement-journal/{tenant_id}")
async def export_retirement_journal_route(
    tenant_id: str,
    operator: Annotated[OperatorContext, Depends(authenticate_operator)],
    store: Annotated[LogLifecycleAuthorityStore, Depends(get_authority_store)],
    cursor: Annotated[int | None, Query(ge=1)] = None,
    limit: Annotated[int, Query(gt=0, le=1000)] = 500,
) -> JSONResponse:
    """Keyset-paginated (on `revision`) export of one tenant's journaled
    retirements. `is_final`/`final_revision` let a caller detect a
    complete, contiguous history; `current_authority_change_epoch` lets
    it detect drift across repeated calls -- "a maximum event ID alone
    is not completeness proof.\""""
    require_global_permission(operator, OperatorPermission.RESTORE_CONTROL)
    try:
        page = await store.export_retirement_journal(tenant_id, cursor=cursor, limit=limit)
    except (LifecycleUnavailableError, LifecycleValidationError) as exc:
        raise _map_lifecycle_error(exc) from exc
    return JSONResponse(status_code=200, content=_retirement_journal_export_page_json(page))
