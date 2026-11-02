"""OBS-11 self-observability: one shared Prometheus-text `/metrics` route
and request-timing middleware, installed identically by both HTTP services
(`collector/ingress/app.py`, `query/api/app.py`) -- the same
one-shared-module-two-services pattern `operations/health.py` already
establishes for readiness.

Each call to `install_metrics()` creates its *own* `CollectorRegistry`,
never a shared module-level one: two independent services (and, in a
single test process, two independently-imported `FastAPI` app singletons)
must not accumulate each other's request counts into one registry.

Metric labels are deliberately low-cardinality only: a request's matched
route *template* (e.g. `/v0.1/ai/evaluations/{evaluation_id}`, never the
literal path with a real ID interpolated), HTTP method, and status code.
No tenant, trace, span or evaluation identifier is ever a label value
(ADR-021: "avoid high-cardinality tenant/trace identifiers as metric
labels") -- a label value's cardinality is bounded by this process's own
route table, not by how much traffic it has served.
"""

import logging
from collections.abc import Awaitable, Callable
from datetime import datetime, timezone
from time import monotonic

from fastapi import FastAPI, Request, Response
from prometheus_client import (
    CONTENT_TYPE_LATEST,
    CollectorRegistry,
    Counter,
    Gauge,
    Histogram,
    generate_latest,
)

RequestHandler = Callable[[Request], Awaitable[Response]]

logger = logging.getLogger(__name__)


def install_metrics(app: FastAPI, *, build_version: str) -> CollectorRegistry:
    """Attaches a request-timing/outcome middleware and a `GET /metrics`
    route to `app`. Also sets `app.state.record_storage_readiness`, a
    `bool -> None` callable the app's own readiness dependency should call
    with the result of its real check -- `obs_storage_up` otherwise never
    moves off whatever it was constructed with."""
    registry = CollectorRegistry()

    requests_total = Counter(
        "obs_http_requests_total",
        "Total HTTP requests received, by route template, method and status code.",
        ["route", "method", "status_code"],
        registry=registry,
    )
    request_duration_seconds = Histogram(
        "obs_http_request_duration_seconds",
        "HTTP request duration in seconds, by route template and method.",
        ["route", "method"],
        registry=registry,
    )
    storage_up = Gauge(
        "obs_storage_up",
        "1 if the most recent readiness check reached durable storage, else 0. "
        "Unset (reports 0) until the first readiness check runs.",
        registry=registry,
    )
    build_info = Gauge(
        "obs_build_info",
        "Always 1; the `version` label itself carries build/version metadata, "
        "the conventional Prometheus way to expose a non-numeric fact as a metric.",
        ["version"],
        registry=registry,
    )
    build_info.labels(version=build_version).set(1)

    # OBS-11: this process has no queue in the literal sense -- saturation
    # is rejected immediately with 429/503, never buffered
    # (LOW_LEVEL_IMPLEMENTATION.md: "reject... rather than growing an
    # unbounded queue"). These two gauges are the real backpressure/
    # backlog signals this architecture actually has: how close the
    # in-flight request count is to its own admission limit, and how
    # much genuinely still-PENDING reconciliation work exists right now
    # (distinct from `obs_reconciliation_expired_total`'s count of
    # transitions that already happened). Read live at scrape time, not
    # cached -- consistent with this project's "no scheduler, compute
    # lazily at read time" convention (ADR-021's own lazy expiry).
    concurrent_requests = Gauge(
        "obs_concurrent_requests",
        "In-flight requests against this process's own global admission limit "
        "(operations.concurrency.ConcurrencyLimiter), read live at scrape time.",
        registry=registry,
    )
    pending_evaluation_links = Gauge(
        "obs_pending_evaluation_links",
        "Evaluation-links genuinely still PENDING right now (excludes links whose "
        "deadline has passed but no read has yet touched them to flip the stored "
        "state) -- the real reconciliation backlog, distinct from "
        "obs_reconciliation_expired_total's count of past transitions. Unset "
        "(reports 0) if this process has no durable storage backend wired up "
        "yet, or on a storage-outage scrape, rather than raising out of /metrics.",
        registry=registry,
    )

    def record_storage_readiness(ready: bool) -> None:
        storage_up.set(1 if ready else 0)

    app.state.record_storage_readiness = record_storage_readiness

    # G6_FINAL_REVIEW_2026-10-24.md: "once-per-link reconciliation-expiry/
    # conflict metrics are not wired through the current parser/storage
    # paths." Created here, once per app/registry (not inside
    # `PostgresTelemetryStore.__init__`, which bootstrap.py's `lifespan`
    # can re-run many times against the same module-level app in tests --
    # a second `Counter(...)` call on an already-populated registry raises
    # `DuplicateTimeseries`). `bootstrap.lifespan` reads these off
    # `app.state` and hands the Counter objects themselves to the store,
    # never the registry.
    app.state.reconciliation_expired_total = Counter(
        "obs_reconciliation_expired_total",
        "Evaluation-link PENDING -> RECONCILIATION_EXPIRED transitions, counted exactly "
        "once per link regardless of how many times it is later read or touched "
        "(ADR-021's lazy-expiry design).",
        registry=registry,
    )
    app.state.reconciliation_conflict_total = Counter(
        "obs_reconciliation_conflict_total",
        "Evaluation-link scope/trace/span conflicts rejected by the correlation side "
        "effect (ADR-021: the link itself, never the underlying event/span write, which "
        "always still succeeds).",
        registry=registry,
    )

    @app.middleware("http")
    async def _record_request_metrics(request: Request, call_next: RequestHandler) -> Response:
        start = monotonic()
        response = await call_next(request)
        duration = monotonic() - start
        route = request.scope.get("route")
        # A route template keeps this label's cardinality bounded by this
        # process's own route table; an unmatched request (e.g. a 404 for
        # an unknown path) has no route object, so falls back to a single
        # fixed "unmatched" label rather than the raw, unbounded path.
        route_label = route.path if route is not None else "unmatched"
        request_duration_seconds.labels(route=route_label, method=request.method).observe(duration)
        requests_total.labels(
            route=route_label, method=request.method, status_code=str(response.status_code)
        ).inc()
        return response

    async def metrics_endpoint(request: Request) -> Response:
        limiter = getattr(request.app.state, "concurrency_limiter", None)
        if limiter is not None:
            concurrent_requests.set(limiter.current())

        store = getattr(request.app.state, "telemetry_store", None)
        if store is not None:
            # A storage outage must not take /metrics down with it --
            # every other gauge here still reports its own last-known
            # value on this scrape.
            try:
                count = await store.count_pending_evaluation_links(now=datetime.now(timezone.utc))
                pending_evaluation_links.set(count)
            except Exception:
                logger.warning(
                    "failed to refresh obs_pending_evaluation_links this scrape", exc_info=True
                )

        return Response(generate_latest(registry), media_type=CONTENT_TYPE_LATEST)

    app.add_api_route("/metrics", metrics_endpoint, methods=["GET"])
    return registry
