"""OBS-04's authenticated ingress: `POST /internal/v0.1/reliability-events`
(the internal ReliabilityEvent receiver `factlama-reliability/worker/
outbox_delivery.py`'s docstring already anticipated) and, since
2026-10-24 (ADR-021), `POST /v1/traces` -- the OTLP/HTTP Protobuf trace
receiver, once blocked on a canonical `AITrace`/span schema that now
exists in `contracts/v0.1`.
"""

import hashlib
import hmac as hmac_module
import json
import logging
from collections import Counter as RejectionCounter
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import datetime, timezone
from typing import Annotated, Any

from fastapi import Depends, FastAPI, Request, Response
from fastapi.responses import JSONResponse
from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import ExportLogsServiceResponse
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceResponse
from prometheus_client import Counter
from pydantic import ValidationError

from collector.ingress.auth import authenticate_tenant, authenticate_workload
from collector.ingress.bootstrap import check_storage_ready, lifespan
from collector.ingress.errors import IngressError, IngressErrorCode
from collector.ingress.otlp import (
    SpanParseError,
    map_resource_attributes,
    parse_request_body,
    parse_span,
)
from collector.ingress.otlp_log import (
    LogParseError,
    ScopeMappingError,
    parse_log_record,
    parse_log_request_body,
)
from collector.ingress.settings import Settings, get_settings
from collector.processing.log_attribute_mapping import (
    map_log_resource_attributes,
    map_self_declared_log_scope,
)
from lifecycle.backend import LogLifecycleAuthorityReader
from operations.concurrency import ConcurrencyLimiter, PerTenantConcurrencyLimiter
from operations.log_admission import DeploymentAdmissionGate, is_tenant_admitted
from operations.metrics import install_metrics
from operations.request_deadline import RequestDeadlineMiddleware
from schemas.log_enums import LogIngestionRejectionReason
from schemas.reliability_event import ReliabilityEvent
from schemas.tenancy import TenantContext
from storage.backend import TelemetryStore
from storage.errors import ClaimSummaryConflictError, StorageUnavailableError
from storage.logs import LogBatchResult, LogIngestionCandidate
from storage.spans import SpanRecordOutcome

logger = logging.getLogger(__name__)

app = FastAPI(title="FactLama Observability Collector", version="0.1", lifespan=lifespan)
_metrics_registry = install_metrics(app, build_version="0.1")

# OBS-11 stage-3 (2026-10-23): the generic obs_http_requests_total
# middleware (operations/metrics.py) only sees an HTTP status code, which
# cannot distinguish "accepted" from "duplicate" -- both return 200 per
# docs/collector.md's "returns success for replay" rule. This counter
# records the business-level outcome `install_metrics`'s middleware
# cannot see, on the same registry so one GET /metrics exposes both.
INGRESS_EVENTS_TOTAL = Counter(
    "obs_ingress_events_total",
    "Total ReliabilityEvent ingestion outcomes, by outcome -- the IngressErrorCode "
    "value for a rejection, or 'accepted'/'duplicate' for a successful write.",
    ["outcome"],
    registry=_metrics_registry,
)

OTLP_SPANS_TOTAL = Counter(
    "obs_otlp_spans_total",
    "Total OTLP span ingestion outcomes, by outcome (accepted, duplicate, rejected). "
    "A conflict (same identity, different content) counts as rejected.",
    ["outcome"],
    registry=_metrics_registry,
)

# ADR-025 Phase 2.
OTLP_LOGS_TOTAL = Counter(
    "obs_otlp_logs_total",
    "Total OTLP log ingestion outcomes, by outcome (accepted, duplicate, rejected).",
    ["outcome"],
    registry=_metrics_registry,
)

UNSUPPORTED_LOG_BODY_TOTAL = Counter(
    "obs_unsupported_log_body_total",
    "Total accepted log records whose body was a non-string (structured/binary) type, "
    "persisted as metadata-only with body_status=NOT_CAPTURED. docs/collector.md: "
    "an informational subset of accepted_count, never of rejected.",
    registry=_metrics_registry,
)

# G6_FINAL_REVIEW_2026-10-24.md: "Dropped-attribute counts ... are not
# wired through the current parser/storage paths." `scope` is bounded to
# "resource"/"span" -- ADR-021: "counted by bounded reason labels, not raw
# key/value labels," so the dropped keys' own names are never a label.
DROPPED_ATTRIBUTES_TOTAL = Counter(
    "obs_dropped_attributes_total",
    "Total OTLP attributes dropped during normalization (outside the recognized/"
    "allowlisted set), by scope (resource or span).",
    ["scope"],
    registry=_metrics_registry,
)

# OBS-04 stage-3 (2026-10-23): bounded request concurrency
# (LOW_LEVEL_IMPLEMENTATION.md's "Backpressure" rule). A plain module-level
# object, like the counters above -- tests reach in and swap it directly
# (`tests/test_collector_ingress.py::TestBackpressure`), the same way other
# tests swap `app.dependency_overrides`, since a middleware (unlike a
# route's own `Depends`) cannot be overridden through FastAPI's dependency
# injection.
app.state.concurrency_limiter = ConcurrencyLimiter(get_settings().max_concurrent_requests)
# R5 (review-evidence/g6-coverage-review-2026-10-25): the limiter above is
# one global counter applied before tenant authentication -- "one caller
# can consume the entire cap and reject other tenants." This is the
# separate per-tenant admission control; wired as a route dependency
# (`enforce_tenant_concurrency_limit` below), not a middleware, since it
# has no tenant identity to key on until a route's own auth dependency
# resolves one.
app.state.tenant_concurrency_limiter = PerTenantConcurrencyLimiter(
    get_settings().max_concurrent_requests_per_tenant
)
# R5: set once at import, like the limiters above -- a plain `app.state`
# value, not read fresh from `get_settings()` per request, so tests can
# swap it the same way `TestBackpressure` already swaps
# `app.state.concurrency_limiter`.
app.state.request_deadline_seconds = get_settings().request_deadline_seconds

_EXEMPT_FROM_CONCURRENCY_LIMIT = frozenset({"/health/live", "/health/ready", "/metrics"})


@app.middleware("http")
async def _enforce_concurrency_limit(
    request: Request, call_next: Callable[[Request], Awaitable[Response]]
) -> Response:
    """Rejects with a typed 503 the instant the in-flight cap is reached --
    never queues a request past it, which is the one behavior
    `asyncio.Semaphore.acquire()` cannot give (it blocks instead of
    failing fast)."""
    if request.url.path in _EXEMPT_FROM_CONCURRENCY_LIMIT:
        return await call_next(request)
    limiter: ConcurrencyLimiter = request.app.state.concurrency_limiter
    if not await limiter.try_enter():
        error = IngressError(
            IngressErrorCode.DEPENDENCY_UNAVAILABLE,
            "too many concurrent requests; retry shortly",
        )
        INGRESS_EVENTS_TOTAL.labels(outcome=error.code.value).inc()
        return JSONResponse(status_code=error.status_code, content=error.to_body())
    try:
        return await call_next(request)
    finally:
        await limiter.exit()


_ADR025_ADMISSION_PATHS = frozenset({"/v1/logs"})
"""ADR-025 Phase 1 left this include-list empty, deferring wiring to
"the first route that actually needs it" -- /v1/logs, built in Phase 2."""


@app.middleware("http")
async def _enforce_deployment_admission(
    request: Request, call_next: Callable[[Request], Awaitable[Response]]
) -> Response:
    """Phase 1's `DeploymentAdmissionGate.is_admitted()` is a live,
    uncached check against the authority on every call -- see that
    class's own docstring for why caching it was rejected. Denies with a
    retryable 503, never silently admitting a request while the
    authority's own freshness is unknown."""
    if request.url.path not in _ADR025_ADMISSION_PATHS:
        return await call_next(request)
    gate: DeploymentAdmissionGate = request.app.state.admission_gate
    if not await gate.is_admitted():
        error = IngressError(
            IngressErrorCode.DEPENDENCY_UNAVAILABLE,
            "this deployment is not currently admitted to serve log traffic",
        )
        INGRESS_EVENTS_TOTAL.labels(outcome=error.code.value).inc()
        return JSONResponse(status_code=error.status_code, content=error.to_body())
    return await call_next(request)


async def enforce_tenant_log_admission(
    request: Request, tenant: Annotated[TenantContext, Depends(authenticate_tenant)]
) -> None:
    """The per-tenant counterpart to `_enforce_deployment_admission`'s
    deployment-wide gate -- `operations.log_admission.is_tenant_admitted`
    requires explicit enrollment (independent review finding 3: absence
    of a retirement row is not authorization); an unenrolled tenant is
    denied, never admitted by default."""
    reader: LogLifecycleAuthorityReader = request.app.state.lifecycle_reader
    if not await is_tenant_admitted(reader, tenant.tenant_id):
        raise IngressError(IngressErrorCode.FORBIDDEN, "tenant is not admitted for log ingestion")


def _build_deadline_timeout_response() -> tuple[int, bytes]:
    """F3 (review-evidence/g6-coverage-fix-review-2026-10-25): raw ASGI,
    not `@app.middleware("http")` -- see `operations.request_deadline`'s
    own docstring for why `BaseHTTPMiddleware` cannot actually cancel the
    downstream handler. Counted manually, same as `_enforce_concurrency_limit`
    above: a raw ASGI middleware's own response never passes through
    `handle_ingress_error`, the one place every *route-raised* IngressError
    is otherwise counted exactly once."""
    error = IngressError(
        IngressErrorCode.DEPENDENCY_UNAVAILABLE, "request exceeded its deadline; retry shortly"
    )
    INGRESS_EVENTS_TOTAL.labels(outcome=error.code.value).inc()
    return error.status_code, json.dumps(error.to_body()).encode()


app.add_middleware(
    RequestDeadlineMiddleware,
    state=app.state,
    exempt_paths=_EXEMPT_FROM_CONCURRENCY_LIMIT,
    build_timeout_response=_build_deadline_timeout_response,
)


async def enforce_tenant_concurrency_limit(
    request: Request, tenant: Annotated[TenantContext, Depends(authenticate_tenant)]
) -> AsyncIterator[None]:
    """R5: the per-tenant counterpart to `_enforce_concurrency_limit`'s
    global cap -- a `Depends`, not a middleware, since it needs the
    `TenantContext` the route's own auth dependency resolves (FastAPI
    caches `Depends(authenticate_tenant)` per request, so this does not
    re-run authentication a second time)."""
    limiter: PerTenantConcurrencyLimiter = request.app.state.tenant_concurrency_limiter
    if not await limiter.try_enter(tenant.tenant_id):
        # `handle_ingress_error` below already counts every IngressError
        # exactly once by its own code -- no separate counter here.
        raise IngressError(
            IngressErrorCode.RATE_LIMITED,
            "too many concurrent requests for this tenant; retry shortly",
        )
    try:
        yield
    finally:
        await limiter.exit(tenant.tenant_id)


def get_telemetry_store(request: Request) -> TelemetryStore:
    """Populated by `collector.ingress.bootstrap.lifespan` at process
    startup. Tests override this dependency directly, so they never depend
    on `app.state` or on lifespan having actually run."""
    store: TelemetryStore = request.app.state.telemetry_store
    return store


async def get_storage_readiness(request: Request) -> bool:
    """A live check, not just "did startup succeed once" -- overridden
    directly in tests for the same reason as `get_telemetry_store`."""
    ready = await check_storage_ready(request.app)
    request.app.state.record_storage_readiness(ready)
    return ready


@app.exception_handler(IngressError)
async def handle_ingress_error(_: Request, exc: IngressError) -> JSONResponse:
    # Labeled by the error's own code, not a flat "rejected" -- cardinality
    # is bounded by IngressErrorCode's small fixed enum, and this is the one
    # place every IngressError (auth, size, validation, storage failure)
    # passes through exactly once, so there is no separate counter in
    # receive_reliability_event to double-count a storage failure against.
    INGRESS_EVENTS_TOTAL.labels(outcome=exc.code.value).inc()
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


def _require_json_content_type(request: Request) -> None:
    content_type = request.headers.get("content-type", "")
    media_type = content_type.split(";", 1)[0].strip().lower()
    if media_type != "application/json":
        raise IngressError(
            IngressErrorCode.INVALID_ARGUMENT,
            f"Content-Type must be application/json, got {content_type or '(none)'}",
        )


def _enforce_content_length_limit(request: Request, max_body_bytes: int) -> None:
    """A fast-path size check against the declared `Content-Length`, before
    reading the body. A malformed header must fail as a typed 400, never an
    uncontracted 500 -- the actual byte-count check after reading the body
    still catches a missing/lying header (see `_read_body_within_limit`,
    the same "don't trust Content-Length" fix
    `factlama-reliability/api/app.py` already applied for F3 of the
    2026-09-21 G0-G4 validation report -- not reintroducing that gap here)."""
    content_length = request.headers.get("content-length")
    if content_length is None:
        return
    try:
        declared_length = int(content_length)
    except ValueError as exc:
        raise IngressError(
            IngressErrorCode.INVALID_ARGUMENT,
            f"malformed Content-Length header: {content_length!r}",
        ) from exc
    if declared_length > max_body_bytes:
        raise IngressError(
            IngressErrorCode.PAYLOAD_TOO_LARGE,
            f"request body of {declared_length} bytes exceeds the {max_body_bytes}-byte limit",
        )


async def _read_body_within_limit(request: Request, max_body_bytes: int) -> bytes:
    """Stream the body, aborting as soon as more than `max_body_bytes` have
    actually been received -- never buffer an unbounded body before
    checking its size."""
    chunks: list[bytes] = []
    received = 0
    async for chunk in request.stream():
        received += len(chunk)
        if received > max_body_bytes:
            raise IngressError(
                IngressErrorCode.PAYLOAD_TOO_LARGE,
                f"request body exceeds the {max_body_bytes}-byte limit",
            )
        chunks.append(chunk)
    return b"".join(chunks)


def _validation_error_message(exc: ValidationError) -> str:
    first = exc.errors()[0]
    location = ".".join(str(part) for part in first["loc"])
    return f"{location}: {first['msg']}" if location else str(first["msg"])


def _parse_reliability_event(body: bytes) -> ReliabilityEvent:
    try:
        return ReliabilityEvent.model_validate_json(body)
    except ValidationError as exc:
        message = _validation_error_message(exc)
        code = (
            IngressErrorCode.UNSUPPORTED_VERSION
            if "Unsupported schema version" in message
            else IngressErrorCode.INVALID_ARGUMENT
        )
        raise IngressError(code, message) from exc


@app.post("/internal/v0.1/reliability-events")
async def receive_reliability_event(
    request: Request,
    _workload: Annotated[None, Depends(authenticate_workload)],
    settings: Annotated[Settings, Depends(get_settings)],
    store: Annotated[TelemetryStore, Depends(get_telemetry_store)],
) -> JSONResponse:
    _require_json_content_type(request)
    _enforce_content_length_limit(request, settings.max_body_bytes)

    body = await _read_body_within_limit(request, settings.max_body_bytes)
    event = _parse_reliability_event(body)

    try:
        newly_inserted = await store.record_reliability_event(event)
    except StorageUnavailableError as exc:
        raise IngressError(
            IngressErrorCode.DEPENDENCY_UNAVAILABLE,
            "durable storage is temporarily unavailable",
        ) from exc
    except ClaimSummaryConflictError as exc:
        # ADR-022: a second event asserting a *different* finding for a
        # claim identity already recorded. Deliberately a non-retryable
        # 409, not a 503: redelivering the same body will keep conflicting,
        # so this needs a producer fix, not a retry. `exc.details` is
        # already bounded (`MAX_REPORTED_CLAIM_CONFLICTS`) and carries only
        # claim identities and the disagreeing bounded enum values -- this
        # projection holds no claim text to leak. Not counted here:
        # `handle_ingress_error` already counts every route-raised
        # IngressError exactly once by its own code.
        raise IngressError(IngressErrorCode.CONFLICT, exc.message, details=exc.details) from exc

    INGRESS_EVENTS_TOTAL.labels(outcome="accepted" if newly_inserted else "duplicate").inc()
    response_body: dict[str, Any] = {
        "schema_version": "0.1",
        "event_id": event.event_id,
        "status": "accepted" if newly_inserted else "duplicate",
    }
    return JSONResponse(status_code=200, content=response_body)


def _require_protobuf_content_type(request: Request) -> None:
    content_type = request.headers.get("content-type", "")
    media_type = content_type.split(";", 1)[0].strip().lower()
    if media_type != "application/x-protobuf":
        raise IngressError(
            IngressErrorCode.UNSUPPORTED_VERSION,
            f"Content-Type must be application/x-protobuf, got {content_type or '(none)'}",
        )


_MAX_OTLP_DIAGNOSTICS = 10
"""docs/collector.md: "bounded diagnostics without payload content" --
caps how many per-span error strings one response carries, not how many
spans may be rejected (every rejected span still counts toward
`rejected_spans`)."""


@app.post("/v1/traces")
async def receive_otlp_traces(
    request: Request,
    tenant: Annotated[TenantContext, Depends(authenticate_tenant)],
    _tenant_quota: Annotated[None, Depends(enforce_tenant_concurrency_limit)],
    settings: Annotated[Settings, Depends(get_settings)],
    store: Annotated[TelemetryStore, Depends(get_telemetry_store)],
) -> Response:
    """ADR-021's OTLP trace ingress. Malformed Protobuf or an oversized
    batch rejects the whole request before anything is normalized or
    persisted; a problem with one span inside an otherwise-valid batch
    only rejects that span, counted in the response's
    `partial_success.rejected_spans` -- every span that did validate is
    still persisted (`docs/collector.md`)."""
    _require_protobuf_content_type(request)
    _enforce_content_length_limit(request, settings.otlp_max_body_bytes)
    body = await _read_body_within_limit(request, settings.otlp_max_body_bytes)

    try:
        batch = parse_request_body(body)
    except SpanParseError as exc:
        raise IngressError(IngressErrorCode.INVALID_ARGUMENT, str(exc)) from exc

    if batch.total_span_count > settings.otlp_max_spans_per_batch:
        raise IngressError(
            IngressErrorCode.INVALID_ARGUMENT,
            f"batch of {batch.total_span_count} spans exceeds the "
            f"{settings.otlp_max_spans_per_batch}-span limit",
        )

    rejected_count = 0
    diagnostics: list[str] = []
    for resource, resource_spans in batch.resource_groups:
        resource_attributes, resource_dropped = map_resource_attributes(resource)
        if resource_dropped:
            DROPPED_ATTRIBUTES_TOTAL.labels(scope="resource").inc(resource_dropped)
        # Phase 4 (ADR-025 discovery): the exact same recognized-attribute
        # extraction logs already use for service.namespace/service.name/
        # deployment.environment.name -- reused, not duplicated, since
        # it operates on the same raw OTLP resource attributes either way.
        mapped_resource = map_log_resource_attributes(resource.attributes)
        for otlp_span in resource_spans:
            try:
                # F2 (review-evidence/g6-coverage-fix-review-2026-10-25):
                # ADR-021 paragraph 65 -- "select the stored profile
                # before applying transformations." A replay of an
                # already-stored (tenant_id, trace_id, span_id) must
                # normalize under *that* identity's own mapping profile,
                # never whatever is currently active, so a mapping-
                # version bump can never turn a byte-identical replay
                # into a false content conflict. `None` (no prior
                # identity, or storage genuinely has nothing for it)
                # falls through to parse_span's own default: the
                # currently active profile.
                mapping_profile = await store.get_span_mapping_profile(
                    tenant.tenant_id, otlp_span.trace_id.hex(), otlp_span.span_id.hex()
                )
                normalized, span_dropped = parse_span(
                    otlp_span,
                    resource_attributes=resource_attributes,
                    tenant=tenant,
                    mapping_profile_override=mapping_profile,
                    service_namespace=mapped_resource.service_namespace,
                    service_name=mapped_resource.service_name,
                    environment=mapped_resource.environment,
                )
                if span_dropped:
                    DROPPED_ATTRIBUTES_TOTAL.labels(scope="span").inc(span_dropped)
            except StorageUnavailableError as exc:
                raise IngressError(
                    IngressErrorCode.DEPENDENCY_UNAVAILABLE,
                    "durable storage is temporarily unavailable",
                ) from exc
            except SpanParseError as exc:
                rejected_count += 1
                diagnostics.append(str(exc))
                OTLP_SPANS_TOTAL.labels(outcome="rejected").inc()
                continue

            try:
                outcome = await store.record_normalized_span(normalized)
            except StorageUnavailableError as exc:
                raise IngressError(
                    IngressErrorCode.DEPENDENCY_UNAVAILABLE,
                    "durable storage is temporarily unavailable",
                ) from exc

            if outcome == SpanRecordOutcome.CONFLICT:
                rejected_count += 1
                diagnostics.append(
                    f"span {normalized.span_id!r} conflicts with a stored span of the same identity"
                )
                OTLP_SPANS_TOTAL.labels(outcome="rejected").inc()
            else:
                # ACCEPTED or DUPLICATE -- ADR-021: "Exact replay is
                # successful acceptance, not a rejected span."
                OTLP_SPANS_TOTAL.labels(outcome=outcome.value.lower()).inc()

    response = ExportTraceServiceResponse()
    if rejected_count:
        response.partial_success.rejected_spans = rejected_count
        response.partial_success.error_message = "; ".join(diagnostics[:_MAX_OTLP_DIAGNOSTICS])
    return Response(
        content=response.SerializeToString(), media_type="application/x-protobuf", status_code=200
    )


def _compute_log_batch_digest(secret: bytes, raw_body: bytes) -> str:
    """`docs/collector.md`: "a digest of the raw OTLP request bytes" --
    server-keyed, same keying discipline as every other digest this
    platform computes over client-supplied content."""
    return hmac_module.new(secret, raw_body, hashlib.sha256).hexdigest()


_MAX_LOG_ERROR_MESSAGE_BYTES = 512


def _build_log_error_message(rejected: dict[LogIngestionRejectionReason, int]) -> str:
    """`docs/collector.md`: "a bounded (at most 512 UTF-8 bytes),
    deterministically-ordered plain-text summary built only from the
    closed LogIngestionRejectionReason vocabulary and their counts.\""""
    parts = [
        f"{count} {reason.value}"
        for reason, count in sorted(rejected.items(), key=lambda item: item[0].value)
        if count
    ]
    message = ", ".join(parts)
    return message.encode()[:_MAX_LOG_ERROR_MESSAGE_BYTES].decode(errors="ignore")


def _build_log_response(result: LogBatchResult) -> Response:
    response = ExportLogsServiceResponse()
    total_rejected = sum(result.rejected.values())
    if total_rejected:
        response.partial_success.rejected_log_records = total_rejected
        response.partial_success.error_message = _build_log_error_message(result.rejected)
    return Response(
        content=response.SerializeToString(), media_type="application/x-protobuf", status_code=200
    )


def _record_log_batch_metrics(result: LogBatchResult) -> None:
    """The single place every log outcome (whether freshly computed or
    replayed verbatim from a digest match) is counted exactly once --
    mirrors `handle_ingress_error`'s own "exactly once by its own code"
    discipline, avoiding the double-count a per-record increment during
    parsing plus a second one here would otherwise risk."""
    if result.accepted_count:
        OTLP_LOGS_TOTAL.labels(outcome="accepted").inc(result.accepted_count)
    if result.duplicate_count:
        OTLP_LOGS_TOTAL.labels(outcome="duplicate").inc(result.duplicate_count)
    for count in result.rejected.values():
        if count:
            OTLP_LOGS_TOTAL.labels(outcome="rejected").inc(count)
    if result.unsupported_body_count:
        UNSUPPORTED_LOG_BODY_TOTAL.inc(result.unsupported_body_count)


@app.post("/v1/logs")
async def receive_otlp_logs(
    request: Request,
    tenant: Annotated[TenantContext, Depends(authenticate_tenant)],
    _tenant_admitted: Annotated[None, Depends(enforce_tenant_log_admission)],
    _tenant_quota: Annotated[None, Depends(enforce_tenant_concurrency_limit)],
    settings: Annotated[Settings, Depends(get_settings)],
    store: Annotated[TelemetryStore, Depends(get_telemetry_store)],
) -> Response:
    """ADR-025's OTLP log ingress. A recognized byte-identical retry
    (the 24-hour batch digest) never reaches normalization at all and
    returns its original stored outcome verbatim
    (`store.check_log_batch_digest`). Malformed Protobuf or an oversized
    batch rejects the whole request before anything is normalized; a
    problem with one record inside an otherwise-valid batch only rejects
    that record, counted in `partial_success.rejected_log_records` --
    every record that did validate, and was not already permanently
    retired, is still persisted."""
    _require_protobuf_content_type(request)
    _enforce_content_length_limit(request, settings.otlp_max_body_bytes)
    body = await _read_body_within_limit(request, settings.otlp_max_body_bytes)

    assert settings.log_batch_digest_secret is not None  # enforced at startup (bootstrap.lifespan)
    digest = _compute_log_batch_digest(settings.log_batch_digest_secret, body)

    try:
        cached = await store.check_log_batch_digest(tenant_id=tenant.tenant_id, digest=digest)
    except StorageUnavailableError as exc:
        raise IngressError(
            IngressErrorCode.DEPENDENCY_UNAVAILABLE,
            "durable storage is temporarily unavailable",
        ) from exc
    if cached is not None:
        _record_log_batch_metrics(cached)
        return _build_log_response(cached)

    try:
        batch = parse_log_request_body(body)
    except LogParseError as exc:
        raise IngressError(IngressErrorCode.INVALID_ARGUMENT, str(exc)) from exc

    if batch.total_log_count > settings.otlp_max_logs_per_batch:
        raise IngressError(
            IngressErrorCode.INVALID_ARGUMENT,
            f"batch of {batch.total_log_count} log records exceeds the "
            f"{settings.otlp_max_logs_per_batch}-record limit",
        )

    received_at = datetime.now(timezone.utc)
    candidates: list[LogIngestionCandidate] = []
    pre_rejected: RejectionCounter[LogIngestionRejectionReason] = RejectionCounter()

    assert settings.log_retirement_active_key_id is not None  # enforced at startup
    for resource, resource_log_records in batch.resource_groups:
        mapped_resource = map_log_resource_attributes(resource.attributes)
        # Independent review (2026-11-23): the resource's own
        # self-declared scope attributes must be checked too, not just
        # the log record's -- computed once per resource group, same as
        # `mapped_resource` above.
        resource_self_declared = map_self_declared_log_scope(resource.attributes)
        for otlp_record in resource_log_records:
            try:
                parsed = parse_log_record(
                    otlp_record,
                    mapped_resource=mapped_resource,
                    resource_self_declared=resource_self_declared,
                    tenant=tenant,
                    bindings=settings.service_scope_bindings,
                    active_scope_mapping_version=settings.service_scope_active_mapping_version,
                    retirement_keys=settings.log_retirement_keys,
                    active_retirement_key_id=settings.log_retirement_active_key_id,
                    received_at=received_at,
                    capture_templates=settings.log_capture_templates,
                    capture_enabled=settings.log_content_capture_enabled,
                )
            except ScopeMappingError as exc:
                pre_rejected[exc.reason] += 1
                continue
            except LogParseError:
                pre_rejected[LogIngestionRejectionReason.VALIDATION_FAILED] += 1
                continue

            if parsed.dropped_attribute_count:
                DROPPED_ATTRIBUTES_TOTAL.labels(scope="log_record").inc(
                    parsed.dropped_attribute_count
                )
            candidates.append(
                LogIngestionCandidate(
                    normalized_log=parsed.normalized_log,
                    content=parsed.content,
                    retirement_identity_aliases=parsed.retirement_identity_aliases,
                    unsupported_body=parsed.unsupported_body,
                )
            )

    try:
        result = await store.commit_log_batch(
            tenant_id=tenant.tenant_id,
            digest=digest,
            candidates=candidates,
            pre_rejected=dict(pre_rejected),
        )
    except StorageUnavailableError as exc:
        raise IngressError(
            IngressErrorCode.DEPENDENCY_UNAVAILABLE,
            "durable storage is temporarily unavailable",
        ) from exc

    _record_log_batch_metrics(result)
    return _build_log_response(result)
