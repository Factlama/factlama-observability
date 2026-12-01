"""OBS-07's first route: `GET /v0.1/ai/evaluations/{evaluation_id}`
(`docs/storage-query.md`'s target read-route list). The first real
`TenantContext`-authorized cross-tenant *query* test this platform has --
`EXECUTION_PLAN.md`'s own EPIC-02 entry names this exact gap: "Observability's
boundary authenticates a shared workload token [at ingress], not a
per-tenant `TenantContext`, and no query layer (OBS-07) exists yet to run a
`TenantContext`-authorized cross-tenant read against."

Deliberately a separate FastAPI app/process from `collector.ingress.app`:
the handoff table in `EXECUTION_PLAN.md` lists "Collector -> Query API" and
"Query API -> Dashboard" as distinct boxes, and `query` must not depend on
`collector` (`pyproject.toml`'s import-linter contract) -- this is an
independent, tenant-facing reader of the same storage, not part of the
internal ingestion path.
"""

import hashlib
import hmac
import json
import logging
import secrets
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import datetime, timedelta, timezone
from typing import Annotated

import httpx
from fastapi import Depends, FastAPI, Header, Request, Response
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field

from lifecycle.authority.operators import OperatorContext, OperatorPermission
from lifecycle.backend import LogLifecycleAuthorityReader
from lifecycle.records import TenantOffboardingReceipt
from operations.concurrency import ConcurrencyLimiter, PerTenantConcurrencyLimiter
from operations.log_admission import DeploymentAdmissionGate, is_tenant_admitted
from operations.metrics import install_metrics
from operations.request_deadline import RequestDeadlineMiddleware
from query.api.bootstrap import check_storage_ready, lifespan
from query.api.cursor import (
    CursorError,
    decode_claim_cursor,
    decode_cursor,
    decode_discovery_cursor,
    decode_log_list_cursor,
    decode_log_search_cursor,
    decode_span_cursor,
    encode_claim_cursor,
    encode_cursor,
    encode_discovery_cursor,
    encode_log_list_cursor,
    encode_log_search_cursor,
    encode_span_cursor,
    rfc3339_z,
)
from query.api.errors import QueryError, QueryErrorCode
from query.api.settings import Settings, get_settings
from schemas.log_enums import ContentAvailability
from schemas.tenancy import TenantContext
from storage.aggregates import (
    UNSET_LOG_FILTER,
    ClaimFindingCounts,
    CostBucket,
    LogListItem,
    ObservedServiceKey,
    TokenAggregate,
    UnsetLogFilterType,
)
from storage.backend import (
    LOG_ACCESS_AUDIT_CLEANUP_BATCH_SIZE_MAX,
    LOG_ACCESS_AUDIT_CLEANUP_BATCH_SIZE_MIN,
    LOG_DIGEST_CLEANUP_BATCH_SIZE_MAX,
    LOG_DIGEST_CLEANUP_BATCH_SIZE_MIN,
    LOG_RETIREMENT_TARGET_SET_MAX_LIMIT,
    LOG_SEARCH_DEFAULT_PAGE_LIMIT,
    LOG_SEARCH_MAX_PAGE_LIMIT,
    LOG_SEARCH_MAX_TEXT_CHARACTERS,
    LOG_SEARCH_MAX_WINDOW_SECONDS,
    TelemetryStore,
)
from storage.errors import (
    LogRetirementIdentityMismatchError,
    LogRetirementIdentityMissingError,
    LogRetirementManifestConflictError,
    LogRetirementNotFencedError,
    LogRetirementNotJournaledError,
    LogRetirementTargetSetTooLargeError,
    StorageUnavailableError,
    TenantOffboardingIdentityMismatchError,
    TenantOffboardingNotFencedError,
    TenantOffboardingNotJournaledError,
    TenantOffboardingPurgeIncompleteError,
)
from storage.log_content_read import (
    LogContentAuditUnavailableError,
    LogContentReadOutcome,
    LogContentSearchMatch,
    LogContentSearchOutcome,
)
from storage.logs import LogRetirementTarget, RetirementMatchRule

logger = logging.getLogger(__name__)

app = FastAPI(title="FactLama Observability Query API", version="0.1", lifespan=lifespan)
install_metrics(app, build_version="0.1")

# G6_FINAL_REVIEW_2026-10-24.md's "per-tenant overload" gap: the collector's
# ingress already bounds concurrency this way (`collector/ingress/app.py`);
# the query service had no equivalent cap at all. Same plain in-flight
# counter, same fail-fast-never-queue rationale (`operations/concurrency.py`).
app.state.concurrency_limiter = ConcurrencyLimiter(get_settings().max_concurrent_requests)
# R5 (review-evidence/g6-coverage-review-2026-10-25): the limiter above is
# one global counter applied before tenant authentication -- "one caller
# can consume the entire cap and reject other tenants." Separate
# per-tenant admission control, wired as a route dependency
# (`enforce_tenant_concurrency_limit` below), not a middleware, since it
# needs the `TenantContext` a route's own auth dependency resolves.
app.state.tenant_concurrency_limiter = PerTenantConcurrencyLimiter(
    get_settings().max_concurrent_requests_per_tenant
)
app.state.request_deadline_seconds = get_settings().request_deadline_seconds
# ADR-025 Phase 4, independent review (2026-11-25): a safe module-level
# default, mirroring `tenant_concurrency_limiter` above -- tests that
# construct `TestClient(app)` without entering it as a context manager
# never run `query.api.bootstrap.lifespan`, so `enforce_log_lifecycle_admission`
# must see a defined (fail-closed) `None` here rather than an
# `AttributeError`. `lifespan` overwrites both with real values when
# the log lifecycle authority is configured.
app.state.admission_gate = None
app.state.lifecycle_reader = None

_EXEMPT_FROM_CONCURRENCY_LIMIT = frozenset({"/health/live", "/health/ready", "/metrics"})


@app.middleware("http")
async def _enforce_concurrency_limit(
    request: Request, call_next: Callable[[Request], Awaitable[Response]]
) -> Response:
    """Rejects with a typed 503 the instant the in-flight cap is reached --
    mirrors `collector/ingress/app.py`'s own middleware exactly."""
    if request.url.path in _EXEMPT_FROM_CONCURRENCY_LIMIT:
        return await call_next(request)
    limiter: ConcurrencyLimiter = request.app.state.concurrency_limiter
    if not await limiter.try_enter():
        error = QueryError(
            QueryErrorCode.DEPENDENCY_UNAVAILABLE, "too many concurrent requests; retry shortly"
        )
        return JSONResponse(status_code=error.status_code, content=error.to_body())
    try:
        return await call_next(request)
    finally:
        await limiter.exit()


def _build_deadline_timeout_response() -> tuple[int, bytes]:
    """F3 (review-evidence/g6-coverage-fix-review-2026-10-25): raw ASGI,
    not `@app.middleware("http")` -- see `operations.request_deadline`'s
    own docstring for why `BaseHTTPMiddleware` cannot actually cancel the
    downstream handler."""
    error = QueryError(
        QueryErrorCode.DEPENDENCY_UNAVAILABLE, "request exceeded its deadline; retry shortly"
    )
    return error.status_code, json.dumps(error.to_body()).encode()


app.add_middleware(
    RequestDeadlineMiddleware,
    state=app.state,
    exempt_paths=_EXEMPT_FROM_CONCURRENCY_LIMIT,
    build_timeout_response=_build_deadline_timeout_response,
)


# OBS-07 stage-3 (2026-10-23): bounded page size and bounded time window --
# "bounded time filters and stable ... pagination" is this slice's own
# deliverable, so neither is allowed to be caller-controlled without limit
# (docs/storage-query.md's "bounded" requirement for exactly this route
# shape).
DEFAULT_LIST_LIMIT = 50
MAX_LIST_LIMIT = 200
MAX_TIME_WINDOW = timedelta(days=90)


def get_telemetry_store(request: Request) -> TelemetryStore:
    """Populated by `query.api.bootstrap.lifespan` at process startup.
    Tests override this dependency directly, so they never depend on
    `app.state` or on lifespan having actually run."""
    store: TelemetryStore = request.app.state.telemetry_store
    return store


async def get_storage_readiness(request: Request) -> bool:
    """A live check, not just "did startup succeed once" -- overridden
    directly in tests for the same reason as `get_telemetry_store`."""
    ready = await check_storage_ready(request.app)
    request.app.state.record_storage_readiness(ready)
    return ready


def get_reliability_http_client(request: Request) -> httpx.AsyncClient:
    """ADR-024 Phase 5: the one shared client the content-read relay route
    uses to call `factlama-reliability`'s API -- populated by
    `query.api.bootstrap.lifespan` at process startup, same "tests
    override this dependency directly" shape as `get_telemetry_store`
    above (here, with `httpx.MockTransport` standing in for a real
    Reliability process)."""
    client: httpx.AsyncClient = request.app.state.reliability_http_client
    return client


def _extract_bearer_token(authorization: str | None) -> str | None:
    if not authorization:
        return None
    scheme, _, token = authorization.partition(" ")
    if scheme.lower() != "bearer" or not token:
        return None
    return token


def authenticate(
    settings: Annotated[Settings, Depends(get_settings)],
    authorization: Annotated[str | None, Header()] = None,
) -> TenantContext:
    """Establish trusted tenant identity from the `Authorization` header.
    Never trusts a tenant/project/application field from the request path
    or body -- there is none in this route's URL but the evaluation_id, by
    design (`docs/storage-query.md`: "All require authenticated tenant
    scope")."""
    api_key = _extract_bearer_token(authorization)
    tenant_context = settings.tenant_store.authenticate(api_key)
    if tenant_context is None:
        raise QueryError(QueryErrorCode.UNAUTHENTICATED, "missing or invalid API key")
    return tenant_context


async def enforce_tenant_concurrency_limit(
    request: Request, tenant_context: Annotated[TenantContext, Depends(authenticate)]
) -> AsyncIterator[None]:
    """R5: the per-tenant counterpart to `_enforce_concurrency_limit`'s
    global cap -- mirrors `collector/ingress/app.py`'s own dependency
    exactly. FastAPI caches `Depends(authenticate)` per request, so this
    does not re-run authentication a second time."""
    limiter: PerTenantConcurrencyLimiter = request.app.state.tenant_concurrency_limiter
    if not await limiter.try_enter(tenant_context.tenant_id):
        raise QueryError(
            QueryErrorCode.RATE_LIMITED,
            "too many concurrent requests for this tenant; retry shortly",
        )
    try:
        yield
    finally:
        await limiter.exit(tenant_context.tenant_id)


async def enforce_log_lifecycle_admission(
    request: Request, tenant_context: Annotated[TenantContext, Depends(authenticate)]
) -> None:
    """ADR-025 Phase 4, independent review (2026-11-25): wired for the
    discovery route ONLY -- `/v0.1/ai/requests`, `/v0.1/ai/evaluations`,
    `/v0.1/ai/overview`, `/v0.1/ai/models`, etc. have nothing to do with
    ADR-025 and must keep working independently of whether the log
    lifecycle authority is configured or reachable. Mirrors
    `collector/ingress/app.py`'s own
    `_enforce_deployment_admission`/`enforce_tenant_log_admission` split
    exactly: a live, uncached `DeploymentAdmissionGate.is_admitted()`
    check (deployment state + generation), then a live
    `is_tenant_admitted` check (explicit tenant enrollment) -- both fail
    closed. Unlike collector, the gate/reader are allowed to be `None`
    at startup (`query.api.bootstrap`'s own "don't crash the whole
    service over one narrow feature" precedent); `None` here means
    "unconfigured," which is itself a fail-closed `DEPENDENCY_UNAVAILABLE`,
    never silent admission."""
    gate: DeploymentAdmissionGate | None = request.app.state.admission_gate
    if gate is None:
        raise QueryError(
            QueryErrorCode.DEPENDENCY_UNAVAILABLE,
            "log lifecycle authority is not configured for this deployment",
        )
    if not await gate.is_admitted():
        raise QueryError(
            QueryErrorCode.DEPENDENCY_UNAVAILABLE,
            "this deployment is not currently admitted to serve log discovery traffic",
        )
    reader: LogLifecycleAuthorityReader = request.app.state.lifecycle_reader
    if not await is_tenant_admitted(reader, tenant_context.tenant_id):
        raise QueryError(QueryErrorCode.FORBIDDEN, "tenant is not admitted for log discovery")


def authenticate_admin(
    settings: Annotated[Settings, Depends(get_settings)],
    authorization: Annotated[str | None, Header()] = None,
) -> None:
    """Verify the caller holds the shared admin/maintenance token --
    mirrors `collector/ingress/auth.py::authenticate_workload` exactly
    (same minimal, config-driven shared-secret shape, same fail-closed
    rule when unconfigured). Not a `TenantContext`: a retention deletion
    is an operator-authorized maintenance call, not a per-tenant read."""
    token = _extract_bearer_token(authorization)
    if (
        settings.admin_token is None
        or token is None
        or not hmac.compare_digest(token, settings.admin_token)
    ):
        raise QueryError(QueryErrorCode.UNAUTHENTICATED, "missing or invalid admin token")


def authenticate_log_retirement_operator(
    settings: Annotated[Settings, Depends(get_settings)],
    x_operator_authorization: Annotated[str | None, Header()] = None,
) -> OperatorContext:
    """Independent review (2026-11-24, unresolved design note): the
    accepted design requires `LOG_RETIREMENT` deletion permission scoped
    to tenant AND project/application -- the blanket `authenticate_admin`
    token above cannot express that, so these two routes ALSO require a
    separately-authenticated, SCOPED operator (reusing the authority's
    own `OperatorContext`/`OperatorCredentialStore` shape, since this is
    the SAME operator who will call the authority's own
    `POST /admin/tenants/{tenant_id}/log-retirements` next). A distinct
    header (not `Authorization`, which `authenticate_admin` already
    reads) so both checks can be enforced on the same request."""
    token = _extract_bearer_token(x_operator_authorization)
    operator = settings.log_retirement_operator_store.authenticate(token)
    if operator is None:
        raise QueryError(QueryErrorCode.UNAUTHENTICATED, "missing or invalid operator token")
    if OperatorPermission.LOG_RETIREMENT not in operator.permissions:
        raise QueryError(
            QueryErrorCode.FORBIDDEN,
            f"operator {operator.operator_id!r} lacks the LOG_RETIREMENT permission",
        )
    return operator


def authenticate_tenant_admin_operator(
    settings: Annotated[Settings, Depends(get_settings)],
    x_operator_authorization: Annotated[str | None, Header()] = None,
) -> OperatorContext:
    """ADR-025 Phase 3 Slice C: "full tenant offboarding requires
    tenant-administration permission." Mirrors
    `authenticate_log_retirement_operator` exactly -- a SEPARATE
    credential store/header from both the blanket `admin_token` and
    the `LOG_RETIREMENT`-scoped operator pool, since an operator
    trusted to delete specific log records is not automatically
    trusted to offboard a whole tenant."""
    token = _extract_bearer_token(x_operator_authorization)
    operator = settings.tenant_admin_operator_store.authenticate(token)
    if operator is None:
        raise QueryError(QueryErrorCode.UNAUTHENTICATED, "missing or invalid operator token")
    if OperatorPermission.TENANT_ADMIN not in operator.permissions:
        raise QueryError(
            QueryErrorCode.FORBIDDEN,
            f"operator {operator.operator_id!r} lacks the TENANT_ADMIN permission",
        )
    return operator


def _require_log_retirement_scope(
    operator: OperatorContext, tenant_id: str, project_id: str, application_id: str
) -> None:
    """Mirrors `lifecycle.authority.auth.require_log_retirement_scope`
    exactly (deliberately duplicated rather than imported across the
    service boundary this module otherwise respects -- `lifecycle.authority`
    is the authority's own FastAPI app package; only `operators.py`
    itself, a pure dataclass/JSON module, is reused directly). Raises
    `QueryError(FORBIDDEN, ...)` unless this EXACT `(tenant_id,
    project_id, application_id)` tuple is one of the operator's
    explicitly granted scopes -- never an independent allow-list per
    dimension."""
    if (tenant_id, project_id, application_id) not in operator.log_retirement_scopes:
        raise QueryError(
            QueryErrorCode.FORBIDDEN,
            f"operator {operator.operator_id!r} is not authorized for log retirement in "
            f"tenant {tenant_id!r}, project {project_id!r}, application {application_id!r}",
        )


@app.exception_handler(QueryError)
async def handle_query_error(_: Request, exc: QueryError) -> JSONResponse:
    return JSONResponse(status_code=exc.status_code, content=exc.to_body())


@app.get("/health/live")
async def health_live() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/health/ready")
async def health_ready(
    storage_ready: Annotated[bool, Depends(get_storage_readiness)],
) -> JSONResponse:
    if not storage_ready:
        return JSONResponse(status_code=503, content={"status": "unavailable"})
    return JSONResponse(status_code=200, content={"status": "ok"})


def _parse_timestamp(raw: str, field_name: str) -> datetime:
    try:
        value = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError as exc:
        raise QueryError(
            QueryErrorCode.INVALID_ARGUMENT,
            f"{field_name} is not a valid ISO 8601 timestamp: {raw!r}",
        ) from exc
    return value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)


def _resolve_window(since: str | None, until: str | None) -> tuple[datetime, datetime]:
    """Defaults `until` to now and `since` to `until - MAX_TIME_WINDOW` --
    every call is bounded even when the caller passes neither parameter,
    never an unbounded full-table scan by omission."""
    until_dt = _parse_timestamp(until, "until") if until else datetime.now(timezone.utc)
    since_dt = _parse_timestamp(since, "since") if since else until_dt - MAX_TIME_WINDOW
    if since_dt > until_dt:
        raise QueryError(QueryErrorCode.INVALID_ARGUMENT, "since must not be after until")
    if until_dt - since_dt > MAX_TIME_WINDOW:
        raise QueryError(
            QueryErrorCode.INVALID_ARGUMENT,
            f"the time window (since to until) must not exceed {MAX_TIME_WINDOW}",
        )
    return since_dt, until_dt


_NO_STORE = {"Cache-Control": "no-store"}
"""ADR-025 Section 6: "Content/search responses use `Cache-Control:
no-store` at every relay." Applied to DENIALS as well as releases on the
content routes -- a 404 body is not content, but the rule is about the
route, and an intermediary that caches one shape and not the other is
exactly the kind of inconsistency that later leaks."""


def _actor_fingerprint(http_request: Request) -> str:
    """A stable, non-reversible fingerprint of the credential that made
    this request, for `log_content_access_audit.actor_fingerprint`.

    ADR-025 Section 5 requires recording an "actor fingerprint" while
    "not storing ... raw credentials", so this is a SHA-256 digest of the
    presented bearer token, truncated to 32 hex characters. Truncation is
    deliberate: the audit needs to group and compare an actor's reads,
    not to be a verifier for the token, and a shorter digest is a weaker
    offline-guessing target than a full one.

    `hashlib` only -- no cryptographic primitive is implemented here
    (ADR-020 Section 3). An absent/unparseable credential cannot reach
    this function, because `authenticate` has already rejected the
    request; the empty-token branch exists only so this is total rather
    than relying on that ordering."""
    token = _extract_bearer_token(http_request.headers.get("authorization"))
    if not token:
        return "anonymous"
    return hashlib.sha256(token.encode("utf-8")).hexdigest()[:32]


_REQUEST_ID_MAX_LENGTH = 128
"""`log_content_access_audit.request_id`'s own column width, and the
`maxLength` that table's published contract declares."""


def _audit_request_id(http_request: Request) -> str:
    """The request id to record on an access-audit row -- always a real,
    bounded value, never `None`.

    ADR-025 Section 5 requires recording a "request ID" on every audited
    access. Reading `X-Request-Id` and storing whatever came back does not
    satisfy that, and the first version of the content-read route found
    out the hard way in two directions:

    - **Absent header.** A caller that sends no `X-Request-Id` produced a
      NULL request id, so the audit row could not be correlated with
      anything at all -- and `log_content_access_audit.schema.json`
      requires a non-empty string, which such a row does not satisfy. A
      server-assigned id is strictly better than nothing: it still joins
      the audit row to this process's own logs for the same request.
    - **Hostile header.** The column is 128 characters wide, so a longer
      header value made the audit INSERT fail, which (correctly, but
      unhelpfully) turned every content read into a 503 for as long as
      the caller kept sending it. A caller-controlled value also lands in
      an audit row and in logs, so a control character in it is a
      log-injection vector.

    So a supplied value is honored only when it is a plausible
    correlation id: 1..128 characters of printable, non-space ASCII.
    Anything else is REPLACED by a server-assigned id rather than
    truncated or escaped -- truncating a correlation id silently produces
    a different id that looks valid, which is worse than visibly
    substituting one."""
    raw = http_request.headers.get("x-request-id")
    if (
        raw is not None
        and 1 <= len(raw) <= _REQUEST_ID_MAX_LENGTH
        # Printable, non-space ASCII only: a control character here would
        # land in an audit row and in logs.
        and all("!" <= character <= "~" for character in raw)
    ):
        return raw
    return f"req_{secrets.token_hex(8)}"


def _error_response(error: QueryError) -> JSONResponse:
    """The standard error body, returned directly rather than raised, so
    a route can attach its own headers (`_NO_STORE`) to a denial. The
    global `QueryError` handler cannot do that -- it has no idea which
    route raised."""
    return JSONResponse(status_code=error.status_code, content=error.to_body(), headers=_NO_STORE)


def _narrow_tenant(
    tenant_context: TenantContext,
    *,
    project_id: str | None,
    application_id: str | None,
) -> TenantContext:
    """Lets a caller authorized for a broad scope (a whole tenant, or one
    project across applications) narrow a single read to one
    project/application (`docs/storage-query.md`: "authorized
    project/application filters"). Never widens: a key already narrowed by
    `authenticate()` to one project/application cannot request a
    different, broader, or sibling scope through these parameters --
    `TenantContext.authorizes` is the same check the storage layer's own
    post-fetch authorization already applies elsewhere
    (`storage/postgres/backend.py`'s `get_trace`).

    Deliberately `FORBIDDEN`, not `NOT_FOUND`: `QueryError`'s own
    docstring reserves `NOT_FOUND` for a single resource looked up by ID,
    where returning `FORBIDDEN` would itself leak that the ID exists under
    a different tenant/scope. A caller-supplied project/application filter
    on a list/aggregate route leaks nothing either way -- the caller typed
    the value themselves -- so this is an ordinary capability-boundary
    rejection, not an existence question."""
    if project_id is None and application_id is None:
        return tenant_context
    effective_project_id = project_id if project_id is not None else tenant_context.project_id
    effective_application_id = (
        application_id if application_id is not None else tenant_context.application_id
    )
    if not tenant_context.authorizes(effective_project_id, effective_application_id):
        raise QueryError(
            QueryErrorCode.FORBIDDEN,
            "the requested project/application scope is outside this API key's authorization",
        )
    # `model_copy(update=...)` rather than re-constructing from an
    # enumerated field list. Narrowing changes SCOPE and nothing else, so
    # every other field has to be carried forward -- and carried forward
    # by construction, not by a list someone has to remember to extend.
    #
    # ADR-025 Phase 4 item 3 found this the hard way: the enumerated
    # version predated `log_content_capture_grant`/
    # `log_content_read_grant` and silently reset both to their defaults,
    # so a correctly-granted credential could never read a body through
    # any route that narrows scope. It failed CLOSED (the defaults are
    # NONE/False), which is why nothing caught it earlier -- but the next
    # field added to `TenantContext` might not default restrictively, and
    # an authorization field that silently resets is the wrong shape of
    # bug to keep one `Field(default=...)` away from being a hole.
    return tenant_context.model_copy(
        update={
            "project_id": effective_project_id,
            "application_id": effective_application_id,
        }
    )


def _filters_json(tenant_context: TenantContext) -> dict[str, str | None]:
    """The resolved, effective project/application scope for this read --
    `docs/storage-query.md`'s own target shape names `filters` alongside
    `window`/`sample_count`; every aggregate/list route below had been
    sending a permanently empty `{}` instead."""
    return {
        "project_id": tenant_context.project_id,
        "application_id": tenant_context.application_id,
    }


@app.get("/v0.1/ai/evaluations")
async def list_evaluations(
    tenant_context: Annotated[TenantContext, Depends(authenticate)],
    _tenant_quota: Annotated[None, Depends(enforce_tenant_concurrency_limit)],
    store: Annotated[TelemetryStore, Depends(get_telemetry_store)],
    settings: Annotated[Settings, Depends(get_settings)],
    since: str | None = None,
    until: str | None = None,
    limit: int | None = None,
    cursor: str | None = None,
    project_id: str | None = None,
    application_id: str | None = None,
) -> JSONResponse:
    """OBS-07 stage-3: evaluation listing using only existing
    `ReliabilityEvent` data -- no trace/span fields, per ADR-021's
    independent-slice scoping.

    `limit`/`since`/`until` default to `None` (not yet resolved) rather
    than a fixed constant: a continuation request is expected to omit
    them and let the cursor carry its originally-resolved values forward
    (ADR-021); a continuation request that supplies one anyway is checked
    for consistency with the cursor, not silently overridden by it.
    `project_id`/`application_id` narrow the caller's own authorized scope
    (`_narrow_tenant`) and are likewise bound into the cursor -- a
    continuation page can never silently drop or widen the narrowing its
    first page was issued under."""
    scoped_tenant = _narrow_tenant(
        tenant_context, project_id=project_id, application_id=application_id
    )
    since_param = _parse_timestamp(since, "since") if since else None
    until_param = _parse_timestamp(until, "until") if until else None
    if limit is not None and not (1 <= limit <= MAX_LIST_LIMIT):
        raise QueryError(
            QueryErrorCode.INVALID_ARGUMENT, f"limit must be between 1 and {MAX_LIST_LIMIT}"
        )

    after: tuple[datetime, str] | None = None
    if cursor is not None:
        try:
            since_dt, until_dt, resolved_limit, occurred_at, event_id = decode_cursor(
                cursor,
                secret=settings.query_cursor_secret,
                tenant_id=scoped_tenant.tenant_id,
                project_id=scoped_tenant.project_id,
                application_id=scoped_tenant.application_id,
                since=since_param,
                until=until_param,
                limit=limit,
            )
        except CursorError as exc:
            raise QueryError(QueryErrorCode.INVALID_ARGUMENT, str(exc)) from exc
        after = (occurred_at, event_id)
    else:
        since_dt, until_dt = _resolve_window(since, until)
        resolved_limit = limit if limit is not None else DEFAULT_LIST_LIMIT

    try:
        page = await store.list_reliability_events(
            scoped_tenant, since=since_dt, until=until_dt, limit=resolved_limit, after=after
        )
    except StorageUnavailableError as exc:
        raise QueryError(
            QueryErrorCode.DEPENDENCY_UNAVAILABLE, "durable storage is temporarily unavailable"
        ) from exc

    next_cursor = None
    if page.next_position is not None:
        next_occurred_at, next_event_id = page.next_position
        next_cursor = encode_cursor(
            secret=settings.query_cursor_secret,
            tenant_id=scoped_tenant.tenant_id,
            project_id=scoped_tenant.project_id,
            application_id=scoped_tenant.application_id,
            since=since_dt,
            until=until_dt,
            limit=resolved_limit,
            occurred_at=next_occurred_at,
            event_id=next_event_id,
        )
    return JSONResponse(
        status_code=200,
        content={
            # LOW_LEVEL_IMPLEMENTATION.md: "Response envelopes: list
            # {schema_version,items,next_cursor,window,as_of}" -- every
            # other response in this system already carries
            # schema_version; this route had been the one exception.
            "schema_version": "0.1",
            "items": [event.model_dump(mode="json", exclude_none=True) for event in page.items],
            "next_cursor": next_cursor,
            "window": {"since": since_dt.isoformat(), "until": until_dt.isoformat()},
            "as_of": datetime.now(timezone.utc).isoformat(),
            "filters": _filters_json(scoped_tenant),
        },
    )


@app.get("/v0.1/ai/evaluations/aggregates")
async def get_evaluation_aggregates(
    tenant_context: Annotated[TenantContext, Depends(authenticate)],
    _tenant_quota: Annotated[None, Depends(enforce_tenant_concurrency_limit)],
    store: Annotated[TelemetryStore, Depends(get_telemetry_store)],
    since: str | None = None,
    until: str | None = None,
    project_id: str | None = None,
    application_id: str | None = None,
) -> JSONResponse:
    """OBS-07/14 stage-3: score/cost aggregates grouped by calibration
    class, using only existing `ReliabilityEvent` data. Registered before
    `/v0.1/ai/evaluations/{evaluation_id}` below -- otherwise "aggregates"
    would be captured as a path-matched evaluation_id instead of reaching
    this route."""
    scoped_tenant = _narrow_tenant(
        tenant_context, project_id=project_id, application_id=application_id
    )
    since_dt, until_dt = _resolve_window(since, until)
    try:
        aggregates = await store.aggregate_reliability_events(
            scoped_tenant, since=since_dt, until=until_dt
        )
    except StorageUnavailableError as exc:
        raise QueryError(
            QueryErrorCode.DEPENDENCY_UNAVAILABLE, "durable storage is temporarily unavailable"
        ) from exc
    return JSONResponse(
        status_code=200,
        content={
            # LOW_LEVEL_IMPLEMENTATION.md: "aggregate
            # {schema_version,window,as_of,filters,sample_count,metrics}" --
            # sample_count is the total events this aggregate covers, the
            # one number a caller needs before trusting any rate/average
            # computed from "metrics" below (storage-query.md: "Aggregate
            # responses include window, sample count, units...").
            "schema_version": "0.1",
            "window": {"since": since_dt.isoformat(), "until": until_dt.isoformat()},
            "as_of": datetime.now(timezone.utc).isoformat(),
            "filters": _filters_json(scoped_tenant),
            "sample_count": sum(agg.count for agg in aggregates),
            "metrics": {
                "calibration_classes": [
                    {
                        "calibration_class": agg.calibration_class,
                        "count": agg.count,
                        "cost_buckets": [
                            {
                                "currency": bucket.currency,
                                "pricing_version": bucket.pricing_version,
                                "amount": bucket.amount,
                                "measured_count": bucket.measured_count,
                            }
                            for bucket in agg.cost_buckets
                        ],
                        "cost_unavailable_count": agg.cost_unavailable_count,
                        "cost_coverage_complete": agg.cost_coverage_complete,
                        "scores": [
                            {
                                "score_name": score.score_name,
                                "measured_count": score.measured_count,
                                "average": score.average,
                                "not_applicable_count": score.not_applicable_count,
                                "unavailable_count": score.unavailable_count,
                            }
                            for score in agg.scores
                        ],
                    }
                    for agg in aggregates
                ]
            },
        },
    )


def _cost_buckets_json(buckets: list[CostBucket]) -> list[dict[str, object]]:
    """Shared by `/v0.1/ai/overview` and `/v0.1/ai/models` below --
    `get_evaluation_aggregates` above inlines the same shape once; this
    one is reused twice, so it earns being named."""
    return [
        {
            "currency": bucket.currency,
            "pricing_version": bucket.pricing_version,
            "amount": bucket.amount,
            "measured_count": bucket.measured_count,
        }
        for bucket in buckets
    ]


def _tokens_json(tokens: TokenAggregate) -> dict[str, object]:
    return {
        "input_tokens": tokens.input_tokens,
        "output_tokens": tokens.output_tokens,
        "total_tokens": tokens.total_tokens,
        "measured_count": tokens.measured_count,
        "unknown_count": tokens.unknown_count,
    }


@app.get("/v0.1/ai/overview")
async def get_overview(
    tenant_context: Annotated[TenantContext, Depends(authenticate)],
    _tenant_quota: Annotated[None, Depends(enforce_tenant_concurrency_limit)],
    store: Annotated[TelemetryStore, Depends(get_telemetry_store)],
    since: str | None = None,
    until: str | None = None,
    project_id: str | None = None,
    application_id: str | None = None,
) -> JSONResponse:
    """OBS-05/06's span-derived aggregate (`docs/LOW_LEVEL_IMPLEMENTATION.md`:
    "GET /v0.1/ai/overview | Window/bucket request rate, errors, latency
    percentiles, tokens, cost and reliability coverage"). Combines
    `TelemetryStore.aggregate_spans` (request/error/latency/token/cost)
    with `aggregate_trace_evaluation_coverage` (the coverage cell,
    including `NOT_EVALUATED`) -- two separate storage calls over the
    same window, not two routes, since `docs/dashboard.md`'s own Overview
    cell set treats them as one view sharing one window/freshness/sample
    count. Returns counts only, never a pre-computed rate -- a caller
    divides `error_count` by `known_status_count` itself, the same
    "never hide the denominator" rule `get_evaluation_aggregates` above
    already follows for cost/score averages."""
    scoped_tenant = _narrow_tenant(
        tenant_context, project_id=project_id, application_id=application_id
    )
    since_dt, until_dt = _resolve_window(since, until)
    try:
        spans_aggregate = await store.aggregate_spans(scoped_tenant, since=since_dt, until=until_dt)
        coverage = await store.aggregate_trace_evaluation_coverage(
            scoped_tenant, since=since_dt, until=until_dt
        )
    except StorageUnavailableError as exc:
        raise QueryError(
            QueryErrorCode.DEPENDENCY_UNAVAILABLE, "durable storage is temporarily unavailable"
        ) from exc
    return JSONResponse(
        status_code=200,
        content={
            "schema_version": "0.1",
            "window": {"since": since_dt.isoformat(), "until": until_dt.isoformat()},
            "as_of": datetime.now(timezone.utc).isoformat(),
            "filters": _filters_json(scoped_tenant),
            "sample_count": spans_aggregate.count,
            "metrics": {
                "request_count": spans_aggregate.count,
                "known_status_count": spans_aggregate.known_status_count,
                "error_count": spans_aggregate.error_count,
                "latency_p50_ms": spans_aggregate.latency_p50_ms,
                "latency_p95_ms": spans_aggregate.latency_p95_ms,
                "latency_measured_count": spans_aggregate.latency_measured_count,
                "tokens": _tokens_json(spans_aggregate.tokens),
                "cost_buckets": _cost_buckets_json(spans_aggregate.cost_buckets),
                "cost_unavailable_count": spans_aggregate.cost_unavailable_count,
                "reliability_coverage": {
                    "total_traces": coverage.total_traces,
                    "not_evaluated_count": coverage.not_evaluated_count,
                    "pending_count": coverage.pending_count,
                    "available_count": coverage.available_count,
                    "reconciliation_expired_count": coverage.reconciliation_expired_count,
                },
            },
        },
    )


@app.get("/v0.1/ai/models")
async def get_models(
    tenant_context: Annotated[TenantContext, Depends(authenticate)],
    _tenant_quota: Annotated[None, Depends(enforce_tenant_concurrency_limit)],
    store: Annotated[TelemetryStore, Depends(get_telemetry_store)],
    since: str | None = None,
    until: str | None = None,
    project_id: str | None = None,
    application_id: str | None = None,
) -> JSONResponse:
    """OBS-05/06's span-derived aggregate (`docs/LOW_LEVEL_IMPLEMENTATION.md`:
    "GET /v0.1/ai/models | Provider/model/version groups with request,
    error, latency, token and cost aggregates"). `TelemetryStore.
    aggregate_models` already retains an explicit `(None, None, None)`
    "unknown" group rather than dropping unattributed spans
    (`docs/LOW_LEVEL_IMPLEMENTATION.md`: "Model view ... retains unknown
    bucket")."""
    scoped_tenant = _narrow_tenant(
        tenant_context, project_id=project_id, application_id=application_id
    )
    since_dt, until_dt = _resolve_window(since, until)
    try:
        aggregates = await store.aggregate_models(scoped_tenant, since=since_dt, until=until_dt)
    except StorageUnavailableError as exc:
        raise QueryError(
            QueryErrorCode.DEPENDENCY_UNAVAILABLE, "durable storage is temporarily unavailable"
        ) from exc
    return JSONResponse(
        status_code=200,
        content={
            "schema_version": "0.1",
            "window": {"since": since_dt.isoformat(), "until": until_dt.isoformat()},
            "as_of": datetime.now(timezone.utc).isoformat(),
            "filters": _filters_json(scoped_tenant),
            "sample_count": sum(agg.count for agg in aggregates),
            "metrics": {
                "models": [
                    {
                        "provider_id": agg.provider_id,
                        "model_id": agg.model_id,
                        "model_version": agg.model_version,
                        "count": agg.count,
                        "known_status_count": agg.known_status_count,
                        "error_count": agg.error_count,
                        "latency_p50_ms": agg.latency_p50_ms,
                        "latency_p95_ms": agg.latency_p95_ms,
                        "latency_measured_count": agg.latency_measured_count,
                        "tokens": _tokens_json(agg.tokens),
                        "cost_buckets": _cost_buckets_json(agg.cost_buckets),
                        "cost_unavailable_count": agg.cost_unavailable_count,
                    }
                    for agg in aggregates
                ]
            },
        },
    )


@app.get("/v0.1/ai/requests")
async def list_requests(
    tenant_context: Annotated[TenantContext, Depends(authenticate)],
    _tenant_quota: Annotated[None, Depends(enforce_tenant_concurrency_limit)],
    store: Annotated[TelemetryStore, Depends(get_telemetry_store)],
    settings: Annotated[Settings, Depends(get_settings)],
    since: str | None = None,
    until: str | None = None,
    limit: int | None = None,
    cursor: str | None = None,
    project_id: str | None = None,
    application_id: str | None = None,
) -> JSONResponse:
    """`docs/LOW_LEVEL_IMPLEMENTATION.md`'s named `/v0.1/ai/requests` list
    -- one row per span (`storage.aggregates.SpanPage`'s own docstring:
    "one request" is one span, the same unit `aggregate_spans`'s `count`
    already uses), newest `started_at` first. `list_evaluations`'s own
    pagination/narrowing/cursor-binding shape exactly, with `list_spans`/
    `encode_span_cursor`/`decode_span_cursor` standing in for the
    evaluation-event equivalents -- a distinct cursor sort-order value
    means a cursor minted here can never be replayed against
    `/v0.1/ai/evaluations` or vice versa."""
    scoped_tenant = _narrow_tenant(
        tenant_context, project_id=project_id, application_id=application_id
    )
    since_param = _parse_timestamp(since, "since") if since else None
    until_param = _parse_timestamp(until, "until") if until else None
    if limit is not None and not (1 <= limit <= MAX_LIST_LIMIT):
        raise QueryError(
            QueryErrorCode.INVALID_ARGUMENT, f"limit must be between 1 and {MAX_LIST_LIMIT}"
        )

    after: tuple[datetime, str] | None = None
    if cursor is not None:
        try:
            since_dt, until_dt, resolved_limit, started_at, span_id = decode_span_cursor(
                cursor,
                secret=settings.query_cursor_secret,
                tenant_id=scoped_tenant.tenant_id,
                project_id=scoped_tenant.project_id,
                application_id=scoped_tenant.application_id,
                since=since_param,
                until=until_param,
                limit=limit,
            )
        except CursorError as exc:
            raise QueryError(QueryErrorCode.INVALID_ARGUMENT, str(exc)) from exc
        after = (started_at, span_id)
    else:
        since_dt, until_dt = _resolve_window(since, until)
        resolved_limit = limit if limit is not None else DEFAULT_LIST_LIMIT

    try:
        page = await store.list_spans(
            scoped_tenant, since=since_dt, until=until_dt, limit=resolved_limit, after=after
        )
    except StorageUnavailableError as exc:
        raise QueryError(
            QueryErrorCode.DEPENDENCY_UNAVAILABLE, "durable storage is temporarily unavailable"
        ) from exc

    next_cursor = None
    if page.next_position is not None:
        next_started_at, next_span_id = page.next_position
        next_cursor = encode_span_cursor(
            secret=settings.query_cursor_secret,
            tenant_id=scoped_tenant.tenant_id,
            project_id=scoped_tenant.project_id,
            application_id=scoped_tenant.application_id,
            since=since_dt,
            until=until_dt,
            limit=resolved_limit,
            started_at=next_started_at,
            span_id=next_span_id,
        )
    return JSONResponse(
        status_code=200,
        content={
            "schema_version": "0.1",
            "items": [span.model_dump(mode="json", exclude_none=True) for span in page.items],
            "next_cursor": next_cursor,
            "window": {"since": since_dt.isoformat(), "until": until_dt.isoformat()},
            "as_of": datetime.now(timezone.utc).isoformat(),
            "filters": _filters_json(scoped_tenant),
        },
    )


MAX_DISCOVERY_LIMIT = 500
"""Matches `contracts/schemas/log_service_discovery.schema.json`'s own
`entries.maxItems: 500`."""


@app.get("/v0.1/ai/logs/services")
async def list_observed_services_route(
    tenant_context: Annotated[TenantContext, Depends(authenticate)],
    _tenant_quota: Annotated[None, Depends(enforce_tenant_concurrency_limit)],
    _lifecycle_admission: Annotated[None, Depends(enforce_log_lifecycle_admission)],
    store: Annotated[TelemetryStore, Depends(get_telemetry_store)],
    settings: Annotated[Settings, Depends(get_settings)],
    since: str | None = None,
    until: str | None = None,
    project_id: str | None = None,
    application_id: str | None = None,
    cursor: str | None = None,
) -> JSONResponse:
    """`docs/dashboard.md`'s service/environment discovery contract,
    independent review (2026-11-25, finding 7): the accepted
    `log_service_discovery.schema.json`/`log_service_discovery_request.schema.json`
    contracts, not an ad hoc shape -- entries carry the FULL scoped
    `(project_id, application_id, service_namespace, service_name,
    environment)` tuple (two applications sharing a service name/
    environment are two distinct entries, never collapsed),
    `service_namespace`/`service_name`/`environment` preserve `null` on
    the wire exactly as stored (never converted to a literal "Unknown"
    string -- that is a presentation concern, not this route's), and a
    truncated result always carries a real, server-keyed continuation
    `next_cursor` (`query.api.cursor.encode_discovery_cursor`), never a
    bare `truncated: true` with no way to continue. Scope is intersected
    in SQL via `store.list_observed_services` itself, never filtered
    after; the caller's own "All" selection is simply the absence of a
    `project_id`/`application_id` filter, never a literal value passed
    through to the query."""
    scoped_tenant = _narrow_tenant(
        tenant_context, project_id=project_id, application_id=application_id
    )
    since_param = _parse_timestamp(since, "since") if since else None
    until_param = _parse_timestamp(until, "until") if until else None

    after: ObservedServiceKey | None = None
    if cursor is not None:
        try:
            (
                since_dt,
                until_dt,
                _resolved_limit,
                last_project_id,
                last_application_id,
                last_service_namespace,
                last_service_name,
                last_environment,
            ) = decode_discovery_cursor(
                cursor,
                secret=settings.query_cursor_secret,
                tenant_id=scoped_tenant.tenant_id,
                project_id=scoped_tenant.project_id,
                application_id=scoped_tenant.application_id,
                since=since_param,
                until=until_param,
                limit=MAX_DISCOVERY_LIMIT,
            )
        except CursorError as exc:
            raise QueryError(QueryErrorCode.INVALID_ARGUMENT, str(exc)) from exc
        after = (
            last_project_id,
            last_application_id,
            last_service_namespace,
            last_service_name,
            last_environment,
        )
    else:
        since_dt, until_dt = _resolve_window(since, until)

    try:
        page = await store.list_observed_services(
            scoped_tenant,
            since=since_dt,
            until=until_dt,
            limit=MAX_DISCOVERY_LIMIT,
            after=after,
        )
    except StorageUnavailableError as exc:
        raise QueryError(
            QueryErrorCode.DEPENDENCY_UNAVAILABLE, "durable storage is temporarily unavailable"
        ) from exc

    next_cursor = None
    if page.next_position is not None:
        (
            next_project_id,
            next_application_id,
            next_service_namespace,
            next_service_name,
            next_environment,
        ) = page.next_position
        next_cursor = encode_discovery_cursor(
            secret=settings.query_cursor_secret,
            tenant_id=scoped_tenant.tenant_id,
            project_id=scoped_tenant.project_id,
            application_id=scoped_tenant.application_id,
            since=since_dt,
            until=until_dt,
            limit=MAX_DISCOVERY_LIMIT,
            last_project_id=next_project_id,
            last_application_id=next_application_id,
            last_service_namespace=next_service_namespace,
            last_service_name=next_service_name,
            last_environment=next_environment,
        )
    return JSONResponse(
        status_code=200,
        content={
            "schema_version": "0.1",
            "window": {"since": rfc3339_z(since_dt), "until": rfc3339_z(until_dt)},
            "generated_at": rfc3339_z(datetime.now(timezone.utc)),
            "entries": [
                {
                    "project_id": r.project_id,
                    "application_id": r.application_id,
                    "service_namespace": r.service_namespace,
                    "service_name": r.service_name,
                    "environment": r.environment,
                    "last_observed_at": rfc3339_z(r.last_observed_at),
                }
                for r in page.records
            ],
            "truncated": next_cursor is not None,
            "next_cursor": next_cursor,
        },
    )


_LOG_LIST_FILTER_FIELDS = ("service_namespace", "service_name", "environment")
"""The three `log_list_request.schema.json` dimensions that need the
"omitted vs explicit null" distinction -- `project_id`/`application_id`
do not (they are "never null," per that schema's own description) and
are handled by the existing `_narrow_tenant` instead."""


class LogListWindowBody(BaseModel):
    since: str
    until: str


class LogListRequestBody(BaseModel):
    """Mirrors `contracts/schemas/log_list_request.schema.json` exactly,
    including its own "omitted vs null" filter discipline -- the reason
    this route is `POST`, unlike every sibling list route here (`GET
    /v0.1/ai/evaluations`, `GET /v0.1/ai/requests`, `GET
    /v0.1/ai/logs/services`): an HTTP query string has no way to
    represent a literal JSON `null` distinct from a parameter's own
    absence, and this already-accepted contract's own text requires
    exactly that distinction ("OMITTING service_namespace/service_name/
    environment means 'All'... supplying JSON null means 'filter to
    exactly the explicit-unknown entries'... an implementation MUST use
    property-presence checks, never a get-with-null-default"). Dropping
    that distinction to fit the GET convention would be narrowing an
    already-accepted requirement to make the implementation easier, not
    satisfying it -- so this route is POST instead. `request.
    model_fields_set` (Pydantic v2) is what lets the route tell which of
    the three states (omitted / explicit null / explicit value) each
    filter field was actually submitted in."""

    schema_version: str = "0.1"
    window: LogListWindowBody
    project_id: str | None = None
    application_id: str | None = None
    service_namespace: str | None = None
    service_name: str | None = None
    environment: str | None = None
    limit: int | None = None
    cursor: str | None = None


def _log_list_item_json(item: LogListItem) -> dict[str, object]:
    """`log_list_response.schema.json`'s own item shape:
    `service_namespace`/`service_name`/`environment`/`severity` are
    REQUIRED keys even when their value is `null` (never omitted);
    `trace_id`/`span_id` are genuinely optional and omitted when
    absent -- a blanket `exclude_none` dump would incorrectly drop the
    former along with the latter, so this is built by hand rather than
    via `model_dump`."""
    body: dict[str, object] = {
        "log_id": item.log_id,
        "project_id": item.project_id,
        "application_id": item.application_id,
        "effective_event_time": rfc3339_z(item.effective_event_time),
        "service_namespace": item.service_namespace,
        "service_name": item.service_name,
        "environment": item.environment,
        "severity": item.severity,
        "body_status": item.body_status,
    }
    if item.trace_id is not None:
        body["trace_id"] = item.trace_id
    if item.span_id is not None:
        body["span_id"] = item.span_id
    return body


@app.post("/v0.1/ai/logs/list")
async def list_logs_route(
    request: LogListRequestBody,
    tenant_context: Annotated[TenantContext, Depends(authenticate)],
    _tenant_quota: Annotated[None, Depends(enforce_tenant_concurrency_limit)],
    _lifecycle_admission: Annotated[None, Depends(enforce_log_lifecycle_admission)],
    store: Annotated[TelemetryStore, Depends(get_telemetry_store)],
    settings: Annotated[Settings, Depends(get_settings)],
) -> JSONResponse:
    """ADR-025 Phase 4 item 1: the metadata-only log list route --
    `log_list_request.schema.json`/`log_list_response.schema.json`.
    Reuses `GET /v0.1/ai/logs/services`'s own `enforce_log_lifecycle_admission`
    dependency (the SAME live authority admission gate, applied to this
    route for the identical reason: ADR-025 log reads, unlike the
    pre-existing trace/evaluation routes, depend on the log lifecycle
    authority being configured and reachable) and its own cursor-binding
    philosophy, applied to this route's own `(effective_event_time,
    log_id)` keyset instead of discovery's selector tuple."""
    scoped_tenant = _narrow_tenant(
        tenant_context, project_id=request.project_id, application_id=request.application_id
    )
    since_dt, until_dt = _resolve_window(request.window.since, request.window.until)
    if request.limit is not None and not (1 <= request.limit <= MAX_LIST_LIMIT):
        raise QueryError(
            QueryErrorCode.INVALID_ARGUMENT, f"limit must be between 1 and {MAX_LIST_LIMIT}"
        )

    # Only the dimensions actually present in the submitted JSON --
    # `model_fields_set` is what makes "omitted" and "explicitly null"
    # distinguishable here.
    set_filters: dict[str, str | None] = {
        name: getattr(request, name)
        for name in _LOG_LIST_FILTER_FIELDS
        if name in request.model_fields_set
    }

    after: tuple[datetime, str] | None = None
    if request.cursor is not None:
        try:
            (
                since_dt,
                until_dt,
                resolved_limit,
                cursor_filters,
                after_time,
                after_log_id,
            ) = decode_log_list_cursor(
                request.cursor,
                secret=settings.query_cursor_secret,
                tenant_id=scoped_tenant.tenant_id,
                project_id=scoped_tenant.project_id,
                application_id=scoped_tenant.application_id,
                filters=set_filters,
                since=since_dt,
                until=until_dt,
                limit=request.limit,
            )
        except CursorError as exc:
            raise QueryError(QueryErrorCode.INVALID_ARGUMENT, str(exc)) from exc
        after = (after_time, after_log_id)
        # A dimension the caller did not resupply falls back to
        # whatever this cursor was originally issued under -- carried
        # forward unchanged, never silently cleared.
        for name in _LOG_LIST_FILTER_FIELDS:
            if name not in set_filters and name in cursor_filters:
                set_filters[name] = cursor_filters[name]
    else:
        resolved_limit = request.limit if request.limit is not None else DEFAULT_LIST_LIMIT

    def _resolved_filter(name: str) -> str | UnsetLogFilterType | None:
        return set_filters.get(name, UNSET_LOG_FILTER)

    try:
        page = await store.list_logs(
            scoped_tenant,
            since=since_dt,
            until=until_dt,
            limit=resolved_limit,
            service_namespace=_resolved_filter("service_namespace"),
            service_name=_resolved_filter("service_name"),
            environment=_resolved_filter("environment"),
            after=after,
        )
    except StorageUnavailableError as exc:
        raise QueryError(
            QueryErrorCode.DEPENDENCY_UNAVAILABLE, "durable storage is temporarily unavailable"
        ) from exc

    next_cursor = None
    if page.next_position is not None:
        next_time, next_log_id = page.next_position
        next_cursor = encode_log_list_cursor(
            secret=settings.query_cursor_secret,
            tenant_id=scoped_tenant.tenant_id,
            project_id=scoped_tenant.project_id,
            application_id=scoped_tenant.application_id,
            filters=set_filters,
            since=since_dt,
            until=until_dt,
            limit=resolved_limit,
            effective_event_time=next_time,
            log_id=next_log_id,
        )
    return JSONResponse(
        status_code=200,
        content={
            "schema_version": "0.1",
            "window": {"since": rfc3339_z(since_dt), "until": rfc3339_z(until_dt)},
            "items": [_log_list_item_json(item) for item in page.items],
            "next_cursor": next_cursor,
        },
    )


@app.get("/v0.1/ai/evaluations/{evaluation_id}")
async def get_evaluation(
    evaluation_id: str,
    tenant_context: Annotated[TenantContext, Depends(authenticate)],
    _tenant_quota: Annotated[None, Depends(enforce_tenant_concurrency_limit)],
    store: Annotated[TelemetryStore, Depends(get_telemetry_store)],
) -> JSONResponse:
    try:
        event = await store.get_reliability_event(tenant_context, evaluation_id)
    except StorageUnavailableError as exc:
        raise QueryError(
            QueryErrorCode.DEPENDENCY_UNAVAILABLE, "durable storage is temporarily unavailable"
        ) from exc
    if event is None:
        raise QueryError(QueryErrorCode.NOT_FOUND, "evaluation not found")
    return JSONResponse(status_code=200, content=event.model_dump(mode="json", exclude_none=True))


def _claim_counts_json(counts: ClaimFindingCounts) -> dict[str, object]:
    """ADR-022's counts, with the availability flag that makes them
    readable. `projection_available` is what lets a consumer tell "no
    claims were found" from "no producer published claims" -- without it
    every count below is an unreadable zero. Shared by the per-evaluation
    route and the aggregate route so the two can never disagree on the
    shape."""
    return {
        "projection_available": counts.projection_available,
        "supported_count": counts.supported_count,
        "unsupported_count": counts.unsupported_count,
        "contradicted_count": counts.contradicted_count,
        "insufficient_evidence_count": counts.insufficient_evidence_count,
        "total_claim_count": counts.total_claim_count,
        "no_finding_count": counts.no_finding_count,
        "evaluations_with_projection": counts.evaluations_with_projection,
        "evaluations_without_projection": counts.evaluations_without_projection,
    }


@app.get("/v0.1/ai/evaluations/{evaluation_id}/claims")
async def get_evaluation_claims(
    evaluation_id: str,
    tenant_context: Annotated[TenantContext, Depends(authenticate)],
    _tenant_quota: Annotated[None, Depends(enforce_tenant_concurrency_limit)],
    store: Annotated[TelemetryStore, Depends(get_telemetry_store)],
) -> JSONResponse:
    """ADR-022: the request -> trace -> evaluation -> claim leg of G8's
    navigation path.

    Carries claim identities, finding statuses and bounded rationale codes
    only -- there is no claim text, prompt, response, evidence or
    free-form rationale in this projection to return. A 404 covers both a
    missing evaluation and one outside the caller's scope, the same
    existence-privacy rule `get_evaluation` applies.

    `claims` being `[]` is NOT self-explanatory, which is why
    `counts.projection_available` travels with it: `false` means the
    producer never published claim data (render "unavailable"), `true`
    with an empty list means the evaluation genuinely had no claims."""
    try:
        claims = await store.get_evaluation_claims(tenant_context, evaluation_id)
    except StorageUnavailableError as exc:
        raise QueryError(
            QueryErrorCode.DEPENDENCY_UNAVAILABLE, "durable storage is temporarily unavailable"
        ) from exc
    if claims is None:
        raise QueryError(QueryErrorCode.NOT_FOUND, "evaluation not found")
    return JSONResponse(
        status_code=200,
        content={
            "schema_version": "0.1",
            "evaluation_id": claims.evaluation_id,
            "as_of": datetime.now(timezone.utc).isoformat(),
            "filters": _filters_json(tenant_context),
            "claims": [
                {
                    "claim_id": finding.claim_id,
                    "status": finding.status,
                    "rationale_code": finding.rationale_code,
                }
                for finding in claims.findings
            ],
            "metrics": _claim_counts_json(claims.counts),
        },
    )


@app.get("/v0.1/ai/evaluations/{evaluation_id}/claims/{claim_id}/interaction-snapshot")
async def get_claim_interaction_snapshot(
    evaluation_id: str,
    claim_id: str,
    _tenant_context: Annotated[TenantContext, Depends(authenticate)],
    _tenant_quota: Annotated[None, Depends(enforce_tenant_concurrency_limit)],
    settings: Annotated[Settings, Depends(get_settings)],
    client: Annotated[httpx.AsyncClient, Depends(get_reliability_http_client)],
    authorization: Annotated[str | None, Header()] = None,
) -> JSONResponse:
    """ADR-024 Phase 5: a thin, stateless relay to
    `factlama-reliability`'s own Phase 4 content-read API
    (`GET /v0.1/verifications/{evaluation_id}/claims/{claim_id}/interaction-snapshot`)
    -- this keeps the dashboard's own stated invariant intact ("the
    browser talks only to this Query API"; `dashboard/vite.config.ts`)
    while the real authorization decision stays entirely on the
    Reliability side.

    `authenticate()` above only confirms the caller holds *some* valid
    credential for this service -- it is not a second authorization
    decision for the content itself, and `_tenant_context` is otherwise
    unused here. The **original, unmodified** `Authorization` header is
    forwarded unchanged to Reliability, which re-validates that same
    credential against its own `TenantCredentialStore` and its own
    `interaction_store_read_grant`/scope checks (deliberately not
    duplicated here -- both repos' credential stores share one API key
    per tenant by design, `operations/tenant_credentials.py`'s own
    docstring, so Reliability remains the sole authority and this route
    cannot silently drift from it).

    Every response is mapped uniformly: `200` relays Reliability's own
    governed `InteractionSnapshot` body verbatim; `404` -- for any reason
    at all (missing permission, wrong scope, nothing captured, expired)
    -- becomes this service's own identical `NOT_FOUND`, never a
    distinguishing code; anything else (`503`, an unexpected status, a
    timeout, or a connection failure) becomes `DEPENDENCY_UNAVAILABLE`,
    logged with only the exception's type name or status code -- never
    response content, which this route never inspects beyond its JSON
    shape."""
    if not settings.reliability_api_base_url:
        raise QueryError(
            QueryErrorCode.DEPENDENCY_UNAVAILABLE,
            "investigation content is not configured",
        )
    url = (
        f"{settings.reliability_api_base_url}/v0.1/verifications/"
        f"{evaluation_id}/claims/{claim_id}/interaction-snapshot"
    )
    headers = {"Authorization": authorization} if authorization else {}
    try:
        response = await client.get(
            url, headers=headers, timeout=settings.reliability_api_timeout_seconds
        )
    except httpx.HTTPError as exc:
        logger.error(
            "Content-read relay to Reliability failed for evaluation %s claim %s (%s)",
            evaluation_id,
            claim_id,
            type(exc).__name__,
        )
        raise QueryError(
            QueryErrorCode.DEPENDENCY_UNAVAILABLE,
            "investigation content is temporarily unavailable",
        ) from exc

    if response.status_code == 200:
        try:
            body = response.json()
        except ValueError as exc:
            logger.error(
                "Content-read relay to Reliability returned an unparseable body for "
                "evaluation %s claim %s",
                evaluation_id,
                claim_id,
            )
            raise QueryError(
                QueryErrorCode.DEPENDENCY_UNAVAILABLE,
                "investigation content is temporarily unavailable",
            ) from exc
        # Review finding: this route constructs a fresh response rather
        # than streaming Reliability's own headers through, so Reliability
        # sending Cache-Control itself would not reach the browser -- this
        # relay must set it explicitly, every time, since it is the only
        # thing standing between a browser cache and persisted claim content.
        return JSONResponse(status_code=200, content=body, headers={"Cache-Control": "no-store"})
    if response.status_code == 404:
        raise QueryError(QueryErrorCode.NOT_FOUND, "not found")
    logger.error(
        "Content-read relay to Reliability returned unexpected status %d for evaluation %s claim %s",
        response.status_code,
        evaluation_id,
        claim_id,
    )
    raise QueryError(
        QueryErrorCode.DEPENDENCY_UNAVAILABLE,
        "investigation content is temporarily unavailable",
    )


@app.get("/v0.1/ai/claims")
async def list_claim_findings(
    tenant_context: Annotated[TenantContext, Depends(authenticate)],
    _tenant_quota: Annotated[None, Depends(enforce_tenant_concurrency_limit)],
    store: Annotated[TelemetryStore, Depends(get_telemetry_store)],
    settings: Annotated[Settings, Depends(get_settings)],
    since: str | None = None,
    until: str | None = None,
    limit: int | None = None,
    cursor: str | None = None,
    project_id: str | None = None,
    application_id: str | None = None,
) -> JSONResponse:
    """The windowed, cross-evaluation drill-down `/v0.1/ai/claims/aggregates`
    itself cannot provide: one row per claim finding (`claim_id`,
    `evaluation_id`, `status`, `rationale_code`), newest `received_at`
    first, for every evaluation whose `occurred_at` falls in this window --
    the exact same evaluation set the aggregate route sums over, so the
    two never disagree on which claims are in scope.

    `list_requests`'s own pagination/narrowing/cursor-binding shape
    exactly, with `list_claim_findings`/`encode_claim_cursor`/
    `decode_claim_cursor` standing in for the span equivalents. Still no
    claim text, evidence, citations or free-form rationale (ADR-022) --
    `rationale_code` is the one bounded, inert explanation this view ever
    carries."""
    scoped_tenant = _narrow_tenant(
        tenant_context, project_id=project_id, application_id=application_id
    )
    since_param = _parse_timestamp(since, "since") if since else None
    until_param = _parse_timestamp(until, "until") if until else None
    if limit is not None and not (1 <= limit <= MAX_LIST_LIMIT):
        raise QueryError(
            QueryErrorCode.INVALID_ARGUMENT, f"limit must be between 1 and {MAX_LIST_LIMIT}"
        )

    after: tuple[datetime, str] | None = None
    if cursor is not None:
        try:
            since_dt, until_dt, resolved_limit, received_at, claim_id = decode_claim_cursor(
                cursor,
                secret=settings.query_cursor_secret,
                tenant_id=scoped_tenant.tenant_id,
                project_id=scoped_tenant.project_id,
                application_id=scoped_tenant.application_id,
                since=since_param,
                until=until_param,
                limit=limit,
            )
        except CursorError as exc:
            raise QueryError(QueryErrorCode.INVALID_ARGUMENT, str(exc)) from exc
        after = (received_at, claim_id)
    else:
        since_dt, until_dt = _resolve_window(since, until)
        resolved_limit = limit if limit is not None else DEFAULT_LIST_LIMIT

    try:
        page = await store.list_claim_findings(
            scoped_tenant, since=since_dt, until=until_dt, limit=resolved_limit, after=after
        )
    except StorageUnavailableError as exc:
        raise QueryError(
            QueryErrorCode.DEPENDENCY_UNAVAILABLE, "durable storage is temporarily unavailable"
        ) from exc

    next_cursor = None
    if page.next_position is not None:
        next_received_at, next_claim_id = page.next_position
        next_cursor = encode_claim_cursor(
            secret=settings.query_cursor_secret,
            tenant_id=scoped_tenant.tenant_id,
            project_id=scoped_tenant.project_id,
            application_id=scoped_tenant.application_id,
            since=since_dt,
            until=until_dt,
            limit=resolved_limit,
            received_at=next_received_at,
            claim_id=next_claim_id,
        )
    return JSONResponse(
        status_code=200,
        content={
            "schema_version": "0.1",
            "items": [
                {
                    "claim_id": row.claim_id,
                    "evaluation_id": row.evaluation_id,
                    "status": row.status,
                    "rationale_code": row.rationale_code,
                }
                for row in page.items
            ],
            "next_cursor": next_cursor,
            "window": {"since": since_dt.isoformat(), "until": until_dt.isoformat()},
            "as_of": datetime.now(timezone.utc).isoformat(),
            "filters": _filters_json(scoped_tenant),
        },
    )


@app.get("/v0.1/ai/claims/aggregates")
async def get_claim_aggregates(
    tenant_context: Annotated[TenantContext, Depends(authenticate)],
    _tenant_quota: Annotated[None, Depends(enforce_tenant_concurrency_limit)],
    store: Annotated[TelemetryStore, Depends(get_telemetry_store)],
    since: str | None = None,
    until: str | None = None,
    project_id: str | None = None,
    application_id: str | None = None,
) -> JSONResponse:
    """ADR-022's aggregate claim view -- supported/unsupported/
    contradicted/insufficient-evidence counts over one window, which is
    what the Reliability page's claim cells render.

    Registered under `/v0.1/ai/claims/`, not as another
    `/v0.1/ai/evaluations/...` sub-path, so it cannot be shadowed by the
    `/{evaluation_id}` catch-all the way `/aggregates` had to be ordered
    around."""
    scoped_tenant = _narrow_tenant(
        tenant_context, project_id=project_id, application_id=application_id
    )
    since_dt, until_dt = _resolve_window(since, until)
    try:
        counts = await store.aggregate_claim_findings(scoped_tenant, since=since_dt, until=until_dt)
    except StorageUnavailableError as exc:
        raise QueryError(
            QueryErrorCode.DEPENDENCY_UNAVAILABLE, "durable storage is temporarily unavailable"
        ) from exc
    return JSONResponse(
        status_code=200,
        content={
            "schema_version": "0.1",
            "window": {"since": since_dt.isoformat(), "until": until_dt.isoformat()},
            "as_of": datetime.now(timezone.utc).isoformat(),
            "filters": _filters_json(scoped_tenant),
            "sample_count": counts.evaluations_with_projection
            + counts.evaluations_without_projection,
            "metrics": _claim_counts_json(counts),
        },
    )


@app.get("/v0.1/ai/traces/{trace_id}")
async def get_trace(
    trace_id: str,
    tenant_context: Annotated[TenantContext, Depends(authenticate)],
    _tenant_quota: Annotated[None, Depends(enforce_tenant_concurrency_limit)],
    store: Annotated[TelemetryStore, Depends(get_telemetry_store)],
) -> JSONResponse:
    """ADR-021: the `AITrace` read projection -- spans plus evaluation
    correlation state for one trace. A missing trace and one outside the
    caller's authorized tenant/project/application scope are
    indistinguishable (`storage.backend.TelemetryStore.get_trace`'s own
    docstring), same existence-privacy rule as `get_evaluation` above."""
    try:
        trace = await store.get_trace(tenant_context, trace_id)
    except StorageUnavailableError as exc:
        raise QueryError(
            QueryErrorCode.DEPENDENCY_UNAVAILABLE, "durable storage is temporarily unavailable"
        ) from exc
    if trace is None:
        raise QueryError(QueryErrorCode.NOT_FOUND, "trace not found")
    return JSONResponse(status_code=200, content=trace.model_dump(mode="json", exclude_none=True))


class RetentionDeleteRequest(BaseModel):
    """G6_FINAL_REVIEW_2026-10-24.md: `delete_reliability_events` had no
    caller at all. No default cutoff (per explicit project-owner
    direction, 2026-10-25): `before` is always required, never implied by
    a retention-period default, matching this method's existing
    deliberate design (EXECUTION_PLAN.md: "no default retention period")."""

    tenant_id: str
    before: str
    project_id: str | None = None
    application_id: str | None = None


@app.post("/v0.1/admin/retention/delete")
async def delete_retention(
    request: RetentionDeleteRequest,
    _admin: Annotated[None, Depends(authenticate_admin)],
    store: Annotated[TelemetryStore, Depends(get_telemetry_store)],
) -> JSONResponse:
    """The retention-deletion trigger `storage.backend.TelemetryStore.
    delete_reliability_events` previously had none of (cron/admin
    endpoint/worker tick, per EXECUTION_PLAN.md's own "explicit, unbuilt
    next decision" note) -- an admin-authenticated HTTP call, per explicit
    project-owner direction 2026-10-25. Coordinated deletion of
    `reliability_events`/`spans`/orphaned `evaluation_links` markers, and
    never reviving an expired link, are this method's own existing
    contract (`tests/conformance/test_reliability_events_retention.py`);
    this route adds no new deletion semantics, only a caller."""
    before_dt = _parse_timestamp(request.before, "before")
    try:
        deleted_count = await store.delete_reliability_events(
            request.tenant_id,
            before=before_dt,
            project_id=request.project_id,
            application_id=request.application_id,
        )
    except StorageUnavailableError as exc:
        raise QueryError(
            QueryErrorCode.DEPENDENCY_UNAVAILABLE, "durable storage is temporarily unavailable"
        ) from exc
    return JSONResponse(
        status_code=200, content={"schema_version": "0.1", "deleted_count": deleted_count}
    )


class LogBatchDigestCleanupRequest(BaseModel):
    """ADR-025 Phase 2 independent review follow-up (2026-11-23):
    `delete_expired_log_batch_digests` had no caller at all -- the exact
    gap `delete_reliability_events` had before `delete_retention` above
    was built for it. `before` defaults to now (an expired-row cleanup
    has no reason to need an operator-chosen cutoff the way tenant data
    retention does -- "expired" is already absolute); `limit` is
    optional, defaulting to the store's own default, bounded at THIS
    boundary too (independent review follow-up #2, 2026-11-23:
    `limit=-1`/`0`/`1_000_000_000` previously passed straight through
    unvalidated -- pydantic's `Field` constraints reject them here with
    a 422 before this request body is even accepted, and the storage
    layer enforces the identical bound again independently)."""

    before: str | None = None
    limit: int | None = Field(
        None, ge=LOG_DIGEST_CLEANUP_BATCH_SIZE_MIN, le=LOG_DIGEST_CLEANUP_BATCH_SIZE_MAX
    )


@app.post("/v0.1/admin/log-ingestion/cleanup-digests")
async def cleanup_log_batch_digests(
    request: LogBatchDigestCleanupRequest,
    _admin: Annotated[None, Depends(authenticate_admin)],
    store: Annotated[TelemetryStore, Depends(get_telemetry_store)],
) -> JSONResponse:
    """The maintenance caller `storage.backend.TelemetryStore.
    delete_expired_log_batch_digests` previously had none of -- mirrors
    `delete_retention` above exactly (admin-authenticated HTTP call, no
    cron/worker-loop tick exists in this repo). Bounded per call
    (`storage.postgres.backend.DEFAULT_LOG_DIGEST_CLEANUP_BATCH_SIZE` by
    default); `deleted_count < limit` in the response tells an operator
    (or a script re-invoking this on a schedule) that the backlog for
    this call is exhausted, so repeated calls bound total work per call
    rather than draining an unbounded backlog in one transaction."""
    before_dt = (
        _parse_timestamp(request.before, "before")
        if request.before is not None
        else datetime.now(timezone.utc)
    )
    try:
        if request.limit is not None:
            deleted_count = await store.delete_expired_log_batch_digests(
                before=before_dt, limit=request.limit
            )
        else:
            deleted_count = await store.delete_expired_log_batch_digests(before=before_dt)
    except StorageUnavailableError as exc:
        raise QueryError(
            QueryErrorCode.DEPENDENCY_UNAVAILABLE, "durable storage is temporarily unavailable"
        ) from exc
    return JSONResponse(
        status_code=200, content={"schema_version": "0.1", "deleted_count": deleted_count}
    )


class ResolveRetirementTargetsRequest(BaseModel):
    """ADR-025 Phase 3 Slice A. Exactly one of `log_ids` (an explicit
    `DELETE` selection) or `before` (an `EXPIRE` age cutoff, no default
    retention period) must be given -- mirrors
    `storage.backend.TelemetryStore.resolve_log_retirement_targets`'s own
    contract exactly."""

    tenant_id: str
    log_ids: list[str] | None = None
    before: str | None = None
    limit: int | None = Field(None, ge=1, le=LOG_RETIREMENT_TARGET_SET_MAX_LIMIT)


def _log_retirement_target_json(target: LogRetirementTarget) -> dict[str, str]:
    """Independent review (2026-11-28, round 7, finding 3, High):
    `match_rule` is part of the resolved target.

    Trusted resolution is the ONLY place the rule is derived
    (`storage.logs.MATCH_RULE_BY_REPRESENTATION`, from the stored alias's
    representation). If the resolver does not report it, the operator
    workflow cannot carry it to the authority, every journaled entry
    silently defaults to the narrow `EXACT` rule -- and a pre-rollout
    deletion then stops covering the modern duplicates it exists to
    cover, while every HTTP step still returns 200."""
    return {
        "project_id": target.project_id,
        "application_id": target.application_id,
        "log_id": target.log_id,
        "retirement_key_id": target.retirement_key_id,
        "retirement_hmac": target.retirement_hmac,
        # Resolution always sets the rule; `None` only ever appears on a
        # caller-SUBMITTED target, which never reaches this serializer.
        "match_rule": (target.match_rule or RetirementMatchRule.EXACT).value,
    }


@app.post("/v0.1/admin/log-lifecycle/resolve-retirement-targets")
async def resolve_retirement_targets(
    request: ResolveRetirementTargetsRequest,
    _admin: Annotated[None, Depends(authenticate_admin)],
    operator: Annotated[OperatorContext, Depends(authenticate_log_retirement_operator)],
    store: Annotated[TelemetryStore, Depends(get_telemetry_store)],
) -> JSONResponse:
    """Read-only: resolves the cross-key alias fixed point for the
    operator to inspect before submitting the result to the authority's
    own `POST /admin/tenants/{tenant_id}/log-retirements` (a SEPARATE
    service this route never calls -- see `docs/log-lifecycle-control.md`'s
    own "application database credentials cannot edit its journal").
    Writes nothing.

    Independent review follow-up (2026-11-24): a prior version queried
    storage FIRST and only checked the operator's granted
    `log_retirement_scopes` against the results AFTERWARD -- an
    out-of-scope but EXISTING `log_id` then surfaced a 403 naming its
    real stored `project_id`/`application_id` (a disclosure), while a
    genuinely nonexistent `log_id` surfaced a plain 200 with no
    targets -- two different, distinguishable behaviors for
    "inaccessible" versus "doesn't exist," which this route must never
    reveal. Fixed by authorizing the requested scope BEFORE querying:
    the operator's own granted scopes for `request.tenant_id` are
    computed first and passed into storage as `allowed_scopes`, which
    restricts root selection, expiry selection and alias expansion so
    an out-of-scope record is never even visible to resolution -- it
    behaves EXACTLY like a nonexistent one. No separate scope check
    runs against the returned results."""
    if (request.log_ids is None) == (request.before is None):
        raise QueryError(
            QueryErrorCode.INVALID_ARGUMENT, "exactly one of log_ids or before must be given"
        )
    before_dt = _parse_timestamp(request.before, "before") if request.before is not None else None
    allowed_scopes = frozenset(
        (project_id, application_id)
        for (scope_tenant_id, project_id, application_id) in operator.log_retirement_scopes
        if scope_tenant_id == request.tenant_id
    )
    try:
        kwargs: dict[str, object] = {
            "log_ids": request.log_ids,
            "before": before_dt,
            "allowed_scopes": allowed_scopes,
        }
        if request.limit is not None:
            kwargs["limit"] = request.limit
        result = await store.resolve_log_retirement_targets(request.tenant_id, **kwargs)  # type: ignore[arg-type]
    except LogRetirementTargetSetTooLargeError as exc:
        raise QueryError(QueryErrorCode.INVALID_ARGUMENT, exc.message) from exc
    except LogRetirementIdentityMissingError as exc:
        raise QueryError(QueryErrorCode.INVALID_ARGUMENT, exc.message) from exc
    except StorageUnavailableError as exc:
        raise QueryError(
            QueryErrorCode.DEPENDENCY_UNAVAILABLE, "durable storage is temporarily unavailable"
        ) from exc
    return JSONResponse(
        status_code=200,
        content={
            "schema_version": "0.1",
            "root_log_ids": sorted(result.root_log_ids),
            "targets": [_log_retirement_target_json(t) for t in result.targets],
        },
    )


class LogRetirementTargetRequestBody(BaseModel):
    project_id: str
    application_id: str
    log_id: str
    retirement_key_id: str
    retirement_hmac: str
    match_rule: RetirementMatchRule | None = None
    """OPTIONAL. `apply_log_retirements` re-derives the authoritative rule
    from the stored alias and from the durable journal; this field is only
    a claim to be cross-checked, never an instruction.

    `None` means "not asserted", which is NOT the same as `EXACT`
    (independent review 2026-11-28, round 9, finding 4). An older client
    that predates the field retried a pending LEGACY retirement and was
    rejected, because round 7 defaulted the omission to `EXACT` and then
    compared it against the stored `COMPATIBILITY` alias. Omission must
    stay silent: a client cannot widen a retirement by not mentioning the
    rule, and it must not be locked out of retrying one either."""


class ApplyRetirementsRequest(BaseModel):
    """`targets` must be the EXACT list already journaled durably by the
    authority's own `retire_log_records` under this same `command_id`.
    Independent review (2026-11-24, findings 1/5): this route's own
    `store.apply_log_retirements` now AUTHENTICATES that claim against
    the authority itself (never assumes it on faith) before mutating
    anything, and re-checks that the journaled deployment is CURRENTLY
    `FENCED` -- see that method's own docstring for the full contract."""

    tenant_id: str
    command_id: str
    reason: str
    targets: list[LogRetirementTargetRequestBody]


@app.post("/v0.1/admin/log-lifecycle/apply-retirements")
async def apply_retirements(
    request: ApplyRetirementsRequest,
    _admin: Annotated[None, Depends(authenticate_admin)],
    operator: Annotated[OperatorContext, Depends(authenticate_log_retirement_operator)],
    store: Annotated[TelemetryStore, Depends(get_telemetry_store)],
) -> JSONResponse:
    """Idempotent on `command_id`: a replay applies nothing a second
    time and reports `tombstoned_count=0`.

    Independent review (2026-11-24, unresolved design note): every
    submitted target's own `(tenant_id, project_id, application_id)` is
    checked against the operator's granted `log_retirement_scopes`
    BEFORE `apply_log_retirements` is ever called -- local apply must
    preserve the exact authorized scope the journal-creation route
    already enforced, never a broader one."""
    for target in request.targets:
        _require_log_retirement_scope(
            operator, request.tenant_id, target.project_id, target.application_id
        )
    try:
        tombstoned_count = await store.apply_log_retirements(
            request.tenant_id,
            request.command_id,
            targets=[
                LogRetirementTarget(
                    project_id=t.project_id,
                    application_id=t.application_id,
                    log_id=t.log_id,
                    retirement_key_id=t.retirement_key_id,
                    retirement_hmac=t.retirement_hmac,
                    # Omission stays omission -- `None` reaches the store
                    # as "not asserted" rather than as the narrow rule.
                    match_rule=t.match_rule,
                )
                for t in request.targets
            ],
            reason=request.reason,
        )
    except ValueError as exc:
        raise QueryError(QueryErrorCode.INVALID_ARGUMENT, str(exc)) from exc
    except LogRetirementNotJournaledError as exc:
        raise QueryError(QueryErrorCode.NOT_FOUND, exc.message) from exc
    except LogRetirementManifestConflictError as exc:
        raise QueryError(QueryErrorCode.CONFLICT, exc.message) from exc
    except LogRetirementIdentityMismatchError as exc:
        raise QueryError(QueryErrorCode.CONFLICT, exc.message) from exc
    except LogRetirementNotFencedError as exc:
        raise QueryError(QueryErrorCode.CONFLICT, exc.message) from exc
    except StorageUnavailableError as exc:
        raise QueryError(
            QueryErrorCode.DEPENDENCY_UNAVAILABLE, "durable storage is temporarily unavailable"
        ) from exc
    return JSONResponse(
        status_code=200, content={"schema_version": "0.1", "tombstoned_count": tombstoned_count}
    )


def _tenant_offboarding_receipt_json(receipt: TenantOffboardingReceipt) -> dict[str, object]:
    """Mirrors `lifecycle.authority.app._tenant_offboarding_receipt_json`
    exactly -- a SEPARATE, service-local renderer (this module never
    imports from `lifecycle.authority.app`, a different service's own
    FastAPI app), conforming to the SAME published
    `contracts/schemas/log_lifecycle_receipt.schema.json`. Independent
    review (2026-11-26, finding 4): this route previously returned a
    tiny, non-conformant stub (`{"schema_version", "state"}` only) --
    this is the OTHER wire response the review named ("validate the
    wire responses for both durable decision and live purge"), the
    `begin_tenant_offboarding_route` response (authority side) being
    the first. `offboard_purge_tenant` only ever returns on success
    (`state="LIVE_PURGED"`); every failure raises before reaching this
    renderer, so `blocker`/`error_code` never need rendering here
    either. Independent review (2026-11-26, Slice C follow-up finding
    3): `reported_at` must use `_rfc3339_z` (defined above for
    discovery), not bare `.isoformat()` -- a real PostgreSQL
    `TIMESTAMPTZ` round-trips as an aware UTC `datetime`, whose
    `.isoformat()` renders `+00:00`, not the `Z` suffix the published
    schema's `Timestamp` pattern requires."""
    return {
        "schema_version": "0.1",
        "tenant_id": receipt.tenant_id,
        "command_id": receipt.command_id,
        "deployment_id": receipt.deployment_id,
        "operation": "OFFBOARD",
        "state": receipt.state,
        "reported_at": rfc3339_z(receipt.reported_at),
        "authority_revision": receipt.authority_revision,
        "deployment_generation": receipt.deployment_generation,
        "backup_cleanup_pending": True,
        "evidence_ids": list(receipt.evidence_ids),
    }


class OffboardPurgeTenantRequest(BaseModel):
    """`command_id` must be the EXACT same one already used with the
    authority's own `POST /admin/tenants/{tenant_id}/offboard` --
    `store.offboard_purge_tenant` authenticates this claim against that
    authority before purging anything local."""

    tenant_id: str
    command_id: str


@app.post("/v0.1/admin/log-lifecycle/offboard-purge")
async def offboard_purge_tenant_route(
    request: OffboardPurgeTenantRequest,
    _admin: Annotated[None, Depends(authenticate_admin)],
    operator: Annotated[OperatorContext, Depends(authenticate_tenant_admin_operator)],
    store: Annotated[TelemetryStore, Depends(get_telemetry_store)],
) -> JSONResponse:
    """ADR-025 Phase 3 Slice C, step 3 of `docs/log-lifecycle-control.md`'s
    offboarding workflow: purges this tenant's full LIVE ADR-025
    footprint and reports `LIVE_PURGED` to the authority -- the
    component-boundary analog of `apply_retirements` above. Idempotent
    on `command_id`: a replay re-verifies, re-purges (a no-op once
    empty), and re-acknowledges (a no-op once already recorded)."""
    try:
        receipt = await store.offboard_purge_tenant(
            request.tenant_id, request.command_id, operator_fingerprint=operator.operator_id
        )
    except TenantOffboardingNotJournaledError as exc:
        raise QueryError(QueryErrorCode.NOT_FOUND, exc.message) from exc
    except TenantOffboardingIdentityMismatchError as exc:
        raise QueryError(QueryErrorCode.CONFLICT, exc.message) from exc
    except TenantOffboardingNotFencedError as exc:
        raise QueryError(QueryErrorCode.CONFLICT, exc.message) from exc
    except TenantOffboardingPurgeIncompleteError as exc:
        raise QueryError(QueryErrorCode.CONFLICT, exc.message) from exc
    except StorageUnavailableError as exc:
        raise QueryError(
            QueryErrorCode.DEPENDENCY_UNAVAILABLE, "durable storage is temporarily unavailable"
        ) from exc
    return JSONResponse(status_code=200, content=_tenant_offboarding_receipt_json(receipt))


class LogContentReadRequestBody(BaseModel):
    """ADR-025 Phase 4 item 3's content-read request body.

    `POST` with a body, not `GET` with path/query parameters, for the
    reason ADR-025 Section 6 gives directly: "Use a POST body for
    potentially sensitive search text; never put it in a URL, cursor
    payload, analytics event or operational request log." This slice
    carries no search text yet, but the route is established with the
    transport discipline the search slice requires rather than migrated
    later -- and a `log_id` in a URL is itself something that lands in
    access logs and browser history.
    """

    model_config = ConfigDict(extra="forbid")

    log_id: str = Field(..., min_length=1, max_length=128)
    project_id: str | None = None
    application_id: str | None = None


_CONTENT_READ_DENIAL_STATUS: dict[LogContentReadOutcome, tuple[QueryErrorCode, str]] = {
    # ADR-025 Section 4/6: an unavailable body must not be recoverable
    # "through snippets or counts", and must not disclose which scope or
    # which availability state it was in. Every denial below therefore
    # carries a bounded, closed-vocabulary message that names the
    # CATEGORY only -- never the record's stored scope, its body_status,
    # its expiry timestamp, or whether some other scope holds it.
    LogContentReadOutcome.DENIED_NO_READ_GRANT: (
        QueryErrorCode.FORBIDDEN,
        "this credential is not authorized to read log message content",
    ),
    LogContentReadOutcome.DENIED_CAPTURE_NOT_CONTENT_BEARING: (
        QueryErrorCode.FORBIDDEN,
        "log message content is not readable under the current capture policy",
    ),
    # NOT_FOUND and the three "exists but unavailable" outcomes
    # deliberately share one status and one message. An out-of-scope
    # record, an absent record, an expired body, a redacted body and an
    # undecryptable row are all "no readable content for this id" to the
    # caller; distinguishing them is exactly the existence/attribute
    # disclosure ADR-025 forbids.
    LogContentReadOutcome.NOT_FOUND: (
        QueryErrorCode.NOT_FOUND,
        "no readable log message content for this log_id",
    ),
    LogContentReadOutcome.DENIED_NOT_AVAILABLE: (
        QueryErrorCode.NOT_FOUND,
        "no readable log message content for this log_id",
    ),
    LogContentReadOutcome.DENIED_EXPIRED: (
        QueryErrorCode.NOT_FOUND,
        "no readable log message content for this log_id",
    ),
    LogContentReadOutcome.DENIED_UNDECRYPTABLE: (
        QueryErrorCode.NOT_FOUND,
        "no readable log message content for this log_id",
    ),
}


@app.post("/v0.1/ai/logs/content")
async def read_log_content_route(
    request: LogContentReadRequestBody,
    http_request: Request,
    tenant_context: Annotated[TenantContext, Depends(authenticate)],
    _tenant_quota: Annotated[None, Depends(enforce_tenant_concurrency_limit)],
    _lifecycle_admission: Annotated[None, Depends(enforce_log_lifecycle_admission)],
    store: Annotated[TelemetryStore, Depends(get_telemetry_store)],
    settings: Annotated[Settings, Depends(get_settings)],
) -> JSONResponse:
    """ADR-025 Phase 4 item 3 (read side), slice 1: the authorized,
    audited single-record log-content read.

    Authorization is NOT established here -- it is established in the
    storage layer, on this request, against all three of ADR-025 Section
    4's conditions (the distinct read grant, currently content-capable
    capture policy, and exact stored scope as query predicates). This
    route's own job is transport discipline and bounded translation:

    - **`Cache-Control: no-store`** on every response, success or denial
      (Section 6: "Content/search responses use `Cache-Control: no-store`
      at every relay"). Denials are RETURNED rather than raised precisely
      so the header is attached to them too -- the global `QueryError`
      handler cannot know which route it is serving.
    - **Bounded error translation.** Every denial collapses to one of a
      closed set of messages that never names a stored scope, an
      availability state, or an expiry time.
    - **Audit failure releases nothing** (Section 5). A failed audit
      write becomes `DEPENDENCY_UNAVAILABLE`, deliberately NOT a 404:
      "no content" and "we could not record that you asked" are
      different facts, and reporting the latter as the former would hide
      an audit outage behind an ordinary-looking empty result.

    Reuses `enforce_log_lifecycle_admission` for the same reason the
    discovery and list routes do: an ADR-025 log read depends on the log
    lifecycle authority being configured and reachable."""
    scoped_tenant = _narrow_tenant(
        tenant_context, project_id=request.project_id, application_id=request.application_id
    )
    try:
        result = await store.read_log_content(
            scoped_tenant,
            log_id=request.log_id,
            actor_fingerprint=_actor_fingerprint(http_request),
            request_id=_audit_request_id(http_request),
            audit_retention_seconds=settings.log_access_audit_retention_seconds,
        )
    except LogContentAuditUnavailableError:
        # Section 5: release neither content nor body-derived
        # matches/counts. Nothing about the record reaches the caller --
        # not even whether it exists.
        logger.error("log content access audit could not be persisted; releasing nothing")
        return _error_response(
            QueryError(
                QueryErrorCode.DEPENDENCY_UNAVAILABLE,
                "log content access auditing is unavailable; no content was released",
            )
        )

    if result.outcome is not LogContentReadOutcome.RELEASED:
        code, message = _CONTENT_READ_DENIAL_STATUS[result.outcome]
        return _error_response(QueryError(code, message))

    return JSONResponse(
        status_code=200,
        content={
            "schema_version": "0.1",
            "log_id": request.log_id,
            "body": result.body,
        },
        headers=_NO_STORE,
    )


_LOG_SEARCH_FILTER_FIELDS = ("service_namespace", "service_name", "environment")
"""`_LOG_LIST_FILTER_FIELDS`'s own search equivalent -- the three
`log_search_request.schema.json` dimensions needing the "omitted vs
explicit null" distinction. A separate tuple from the list route's,
deliberately: the two requests are separate accepted contracts, and a
dimension added to one is not automatically a dimension of the other."""


class LogSearchWindowBody(BaseModel):
    since: str
    until: str


class LogSearchRequestBody(BaseModel):
    """Mirrors `contracts/schemas/log_search_request.schema.json` exactly.

    `POST` for the reason ADR-025 Section 6 gives directly -- "Use a POST
    body for potentially sensitive search text; never put it in a URL,
    cursor payload, analytics event or operational request log" -- and
    independently for `LogListRequestBody`'s own reason: an HTTP query
    string cannot represent a literal JSON `null` distinct from an absent
    parameter, and this contract requires exactly that distinction on
    three of its filters.

    `window` is REQUIRED on every call, continuations included (the
    contract's own `required`), unlike the optional-on-continuation
    `since`/`until` of this file's older GET list routes -- so the cursor
    compares it for exact equality rather than inheriting it."""

    model_config = ConfigDict(extra="forbid")

    schema_version: str = "0.1"
    window: LogSearchWindowBody
    project_id: str | None = None
    application_id: str | None = None
    service_namespace: str | None = None
    service_name: str | None = None
    environment: str | None = None
    search_text: str = Field(..., max_length=LOG_SEARCH_MAX_TEXT_CHARACTERS)
    limit: int | None = Field(None, ge=1, le=LOG_SEARCH_MAX_PAGE_LIMIT)
    cursor: str | None = Field(None, max_length=4096)


_CONTENT_SEARCH_DENIAL_STATUS: dict[LogContentSearchOutcome, tuple[QueryErrorCode, str]] = {
    # The same two bounded, closed-vocabulary denials
    # `_CONTENT_READ_DENIAL_STATUS` uses for these conditions, with the
    # same wording -- the two routes enforce one authorization rule and
    # must not describe it in two ways. Neither message names a scope, a
    # record, a count or a capture mode: a caller learns the CATEGORY of
    # refusal and nothing about what exists behind it.
    #
    # There is no search equivalent of the read route's four per-record
    # denials, and that is by construction rather than omission -- see
    # `LogContentSearchOutcome`. A search that found nothing is a 200
    # with an empty page, never a 404: "no match in this window" is a
    # real, complete answer to a search, while a 404 would claim
    # something about existence.
    LogContentSearchOutcome.DENIED_NO_READ_GRANT: (
        QueryErrorCode.FORBIDDEN,
        "this credential is not authorized to read log message content",
    ),
    LogContentSearchOutcome.DENIED_CAPTURE_NOT_CONTENT_BEARING: (
        QueryErrorCode.FORBIDDEN,
        "log message content is not readable under the current capture policy",
    ),
}


def _resolve_search_window(since: str, until: str) -> tuple[datetime, datetime]:
    """The search route's OWN window resolution -- deliberately not
    `_resolve_window`, which applies the metadata routes' 90-day
    `MAX_TIME_WINDOW`.

    `docs/storage-query.md` is explicit that the two cost profiles get two
    sets of bounds and that neither may be loosened or tightened to fit
    the other: a search decrypts and literal-scans every eligible row, so
    its ceiling is 24 hours. Both ends are required here (the contract
    requires `window`), so unlike `_resolve_window` there is no defaulting
    to "now" or to a window width."""
    since_dt = _parse_timestamp(since, "window.since")
    until_dt = _parse_timestamp(until, "window.until")
    if since_dt >= until_dt:
        raise QueryError(
            QueryErrorCode.INVALID_ARGUMENT, "window.until must be strictly after window.since"
        )
    if (until_dt - since_dt).total_seconds() > LOG_SEARCH_MAX_WINDOW_SECONDS:
        raise QueryError(
            QueryErrorCode.INVALID_ARGUMENT,
            f"the search window must not exceed {LOG_SEARCH_MAX_WINDOW_SECONDS // 3600} hours",
        )
    return since_dt, until_dt


def _search_item_json(match: LogContentSearchMatch) -> dict[str, object]:
    """`log_search_response.schema.json`'s own item shape.

    `body_status` is the constant `PRESENT`: a match is `PRESENT` by
    construction, since an unexpired, present, in-scope row is the only
    thing the scan may decrypt. The contract requires the key, and the
    contract also requires `body` to be present exactly when the status
    is `PRESENT` -- so the two are written together here rather than from
    separate sources that could disagree.

    Built by hand rather than dumped: `service_namespace`/`service_name`/
    `environment`/`severity` are REQUIRED keys even when null, while
    `trace_id`/`span_id` are genuinely optional and omitted when absent --
    a blanket `exclude_none` would drop the former with the latter."""
    body: dict[str, object] = {
        "log_id": match.log_id,
        "project_id": match.project_id,
        "application_id": match.application_id,
        "effective_event_time": rfc3339_z(match.effective_event_time),
        "service_namespace": match.service_namespace,
        "service_name": match.service_name,
        "environment": match.environment,
        "severity": match.severity,
        "body_status": ContentAvailability.PRESENT.value,
        "body": match.body,
    }
    if match.trace_id is not None:
        body["trace_id"] = match.trace_id
    if match.span_id is not None:
        body["span_id"] = match.span_id
    return body


@app.post("/v0.1/ai/logs/search")
async def search_log_content_route(
    request: LogSearchRequestBody,
    http_request: Request,
    tenant_context: Annotated[TenantContext, Depends(authenticate)],
    _tenant_quota: Annotated[None, Depends(enforce_tenant_concurrency_limit)],
    _lifecycle_admission: Annotated[None, Depends(enforce_log_lifecycle_admission)],
    store: Annotated[TelemetryStore, Depends(get_telemetry_store)],
    settings: Annotated[Settings, Depends(get_settings)],
) -> JSONResponse:
    """ADR-025 Phase 4 item 3, slices 2 and 3: the bounded, audited,
    continuable literal search over retained log message bodies.

    Authorization is not established here. All three of ADR-025 Section
    4's conditions -- the distinct read grant, currently content-bearing
    capture policy, and exact stored scope as query predicates -- are
    enforced in the storage layer on every request, cursor or no cursor;
    `_narrow_tenant` only lets a broadly-authorized caller narrow, never
    widen. This route's own jobs are transport discipline, the search
    route's own bounds, and cursor binding:

    - **`Cache-Control: no-store`** on every response, release and denial
      alike (Section 6, "at every relay").
    - **The 24-hour window ceiling and 256-character text ceiling**, which
      are this route's bounds, not the metadata routes' 90-day one.
    - **Cursor binding and rechecking** (slice 3): a continuation must
      present the same tenant, authorization ceiling, narrowing, resolved
      window, filters and search text, and must have been issued by the
      deployment generation currently serving. Every mismatch is a 400,
      never a silent re-scope.
    - **Audit failure releases nothing** (Section 5), including the scan
      counts -- those are body-derived counts, and reporting them for an
      unaudited execution would be exactly what that rule forbids.

    Reuses `enforce_log_lifecycle_admission` for the reason the discovery,
    list and content routes do: an ADR-025 log read depends on the log
    lifecycle authority being configured and reachable, and a fenced
    deployment must not serve one."""
    since_dt, until_dt = _resolve_search_window(request.window.since, request.window.until)
    resolved_limit = request.limit if request.limit is not None else LOG_SEARCH_DEFAULT_PAGE_LIMIT

    # Only the dimensions actually present in the submitted JSON --
    # `model_fields_set` is what makes "omitted" ("All") and "explicitly
    # null" ("only the unknown-value rows") distinguishable.
    set_filters: dict[str, str | None] = {
        name: getattr(request, name)
        for name in _LOG_SEARCH_FILTER_FIELDS
        if name in request.model_fields_set
    }
    requested_project_id = request.project_id
    requested_application_id = request.application_id
    watermark: int | None = None
    after: tuple[datetime, str] | None = None

    if request.cursor is not None:
        try:
            continuation = decode_log_search_cursor(
                request.cursor,
                secret=settings.query_cursor_secret,
                tenant_id=tenant_context.tenant_id,
                # The credential's own CEILING, from the unnarrowed
                # context -- not the scope this request narrowed to. A
                # grant narrowed between pages therefore invalidates the
                # cursor rather than silently paginating under the old
                # authorization.
                authorized_project_id=tenant_context.project_id,
                authorized_application_id=tenant_context.application_id,
                requested_project_id=requested_project_id,
                requested_application_id=requested_application_id,
                since=since_dt,
                until=until_dt,
                filters=set_filters,
                search_text=request.search_text,
                deployment_generation=settings.log_authority_expected_generation,
            )
        except CursorError as exc:
            raise QueryError(QueryErrorCode.INVALID_ARGUMENT, str(exc)) from exc
        # A dimension the caller did not resupply falls back to whatever
        # page 1 resolved -- carried forward unchanged, never cleared
        # (which would silently widen the search mid-sequence).
        requested_project_id = continuation.requested_project_id
        requested_application_id = continuation.requested_application_id
        set_filters = dict(continuation.filters)
        watermark = continuation.ingestion_high_water_mark
        after = (continuation.last_effective_event_time, continuation.last_log_id)

    scoped_tenant = _narrow_tenant(
        tenant_context,
        project_id=requested_project_id,
        application_id=requested_application_id,
    )

    try:
        if watermark is None:
            # Page 1 fixes the ingestion watermark, and every later page
            # reuses the cursor's own copy of it -- so a record committed
            # mid-sequence is excluded from this sequence entirely rather
            # than appearing in, or reordering, a page not yet seen.
            watermark = await store.read_log_ingestion_watermark(tenant_context.tenant_id)
        result = await store.search_log_content(
            scoped_tenant,
            since=since_dt,
            until=until_dt,
            search_text=request.search_text,
            limit=resolved_limit,
            ingestion_high_water_mark=watermark,
            actor_fingerprint=_actor_fingerprint(http_request),
            request_id=_audit_request_id(http_request),
            audit_retention_seconds=settings.log_access_audit_retention_seconds,
            service_namespace=_search_filter(set_filters, "service_namespace"),
            service_name=_search_filter(set_filters, "service_name"),
            environment=_search_filter(set_filters, "environment"),
            after=after,
        )
    except LogContentAuditUnavailableError:
        # Section 5: release neither content nor body-derived
        # matches/counts. Deliberately not an empty 200: "we could not
        # record that you asked" must never look like "nothing matched".
        logger.error("log search access audit could not be persisted; releasing nothing")
        return _error_response(
            QueryError(
                QueryErrorCode.DEPENDENCY_UNAVAILABLE,
                "log content access auditing is unavailable; no results were released",
            )
        )
    except StorageUnavailableError as exc:
        raise QueryError(
            QueryErrorCode.DEPENDENCY_UNAVAILABLE, "durable storage is temporarily unavailable"
        ) from exc

    if result.outcome in _CONTENT_SEARCH_DENIAL_STATUS:
        code, message = _CONTENT_SEARCH_DENIAL_STATUS[result.outcome]
        return _error_response(QueryError(code, message))

    # Two independent stopping conditions, either of which means more
    # results may exist: the scan budget, and the page cap. The response
    # contract requires a continuation for either, and forbids one only
    # when the page is unambiguously complete.
    needs_continuation = not result.exhausted or len(result.matches) >= resolved_limit
    next_cursor: str | None = None
    if needs_continuation:
        if result.last_scanned_position is None:
            # Unreachable by construction: a scan that stopped early
            # always reached at least one record, and one that reached
            # none is exhausted. Refused rather than downgraded to
            # `next_cursor: null`, which would report a partial scan as a
            # complete result -- the one thing ADR-025 Section 6 forbids
            # outright.
            logger.error(
                "log search reported an unfinished scan with no resume position; refusing "
                "to report it as complete"
            )
            return _error_response(
                QueryError(
                    QueryErrorCode.INTERNAL,
                    "the search could not produce a continuation for a partial scan",
                )
            )
        last_time, last_log_id = result.last_scanned_position
        next_cursor = encode_log_search_cursor(
            secret=settings.query_cursor_secret,
            tenant_id=tenant_context.tenant_id,
            authorized_project_id=tenant_context.project_id,
            authorized_application_id=tenant_context.application_id,
            requested_project_id=requested_project_id,
            requested_application_id=requested_application_id,
            since=since_dt,
            until=until_dt,
            filters=set_filters,
            search_text=request.search_text,
            ingestion_high_water_mark=watermark,
            deployment_generation=settings.log_authority_expected_generation,
            last_effective_event_time=last_time,
            last_log_id=last_log_id,
        )

    return JSONResponse(
        status_code=200,
        content={
            "schema_version": "0.1",
            "window": {"since": rfc3339_z(since_dt), "until": rfc3339_z(until_dt)},
            "items": [_search_item_json(match) for match in result.matches],
            "next_cursor": next_cursor,
            "scan": {
                "scanned_record_count": result.scanned_record_count,
                "scanned_byte_count": result.scanned_byte_count,
                "exhausted": result.exhausted,
            },
        },
        headers=_NO_STORE,
    )


def _search_filter(
    set_filters: dict[str, str | None], name: str
) -> str | UnsetLogFilterType | None:
    """`list_logs_route`'s own `_resolved_filter`, for this route's
    filters: a dimension absent from `set_filters` was never submitted
    ("All"), which the storage port spells `UNSET_LOG_FILTER` -- never
    `None`, which is the real, narrower "only the unknown-value rows"
    filter."""
    return set_filters.get(name, UNSET_LOG_FILTER)


class LogAccessAuditCleanupRequest(BaseModel):
    """ADR-025 Phase 4's "audit expiry enforcement" item.

    `now` defaults to the current instant and `limit` to the store's own
    default -- mirroring `LogBatchDigestCleanupRequest` exactly, including
    its bound-at-this-boundary-too discipline (pydantic rejects an
    out-of-range `limit` with a 422 before the body is accepted, and the
    storage layer enforces the identical bound again independently).

    Deliberately NO `before` parameter in the sense
    `RetentionDeleteRequest` has one: an operator does not choose this
    cutoff. Each audit row carries its own `retention_cutoff_at`,
    computed from the retention period configured when it was written, and
    the sweep compares against that stored deadline -- so a configuration
    change can never retroactively shorten an already-written row's
    obligation, and an operator cannot shorten it with a request
    parameter either. `now` exists so the boundary is testable, not so it
    can be chosen as policy."""

    model_config = ConfigDict(extra="forbid")

    now: str | None = None
    limit: int | None = Field(
        None,
        ge=LOG_ACCESS_AUDIT_CLEANUP_BATCH_SIZE_MIN,
        le=LOG_ACCESS_AUDIT_CLEANUP_BATCH_SIZE_MAX,
    )


@app.post("/v0.1/admin/log-access-audit/cleanup")
async def cleanup_log_access_audits(
    request: LogAccessAuditCleanupRequest,
    _admin: Annotated[None, Depends(authenticate_admin)],
    store: Annotated[TelemetryStore, Depends(get_telemetry_store)],
) -> JSONResponse:
    """The maintenance caller for ADR-025's independently-defined audit
    retention -- `cleanup_log_batch_digests`'s own shape (admin-
    authenticated HTTP call; this repo has no cron or worker tick), with
    the same "`deleted_count < limit` means the backlog is drained"
    convention so a scheduled script bounds work per call.

    Independence from body retention is the whole point and runs both
    ways: this route never touches `log_content`, and body expiry or
    deletion never deletes an audit row. Tenant offboarding remains the
    separate, explicitly accepted exception that purges a tenant's audit
    footprint ahead of these cutoffs.

    Deliberately NOT gated on `enforce_log_lifecycle_admission`, unlike
    every tenant-facing ADR-025 read route: deleting rows that are already
    past their own recorded retention deadline is local maintenance on
    this database, not log traffic, and an authority outage must not block
    a retention obligation from being met. The retirement/offboarding
    admin routes that DO mutate lifecycle-governed state keep their own,
    stronger operator-scoped checks."""
    now_dt = (
        _parse_timestamp(request.now, "now")
        if request.now is not None
        else datetime.now(timezone.utc)
    )
    try:
        if request.limit is not None:
            deleted_count = await store.delete_expired_log_content_access_audits(
                now=now_dt, limit=request.limit
            )
        else:
            deleted_count = await store.delete_expired_log_content_access_audits(now=now_dt)
    except StorageUnavailableError as exc:
        raise QueryError(
            QueryErrorCode.DEPENDENCY_UNAVAILABLE, "durable storage is temporarily unavailable"
        ) from exc
    return JSONResponse(
        status_code=200, content={"schema_version": "0.1", "deleted_count": deleted_count}
    )
