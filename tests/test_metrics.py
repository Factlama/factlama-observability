"""OBS-11 stage-3 (2026-10-23): `operations.metrics.install_metrics` tested
against a throwaway `FastAPI` app, independent of either real service --
`tests/test_collector_ingress.py`/`tests/test_query_api.py` each add a
thin smoke test proving their own app actually calls this module, not a
second copy of this module's own logic.
"""

from datetime import datetime

from fastapi import FastAPI
from fastapi.testclient import TestClient

from operations.metrics import install_metrics


def _build_app() -> FastAPI:
    app = FastAPI()
    install_metrics(app, build_version="9.9.9")

    @app.get("/widgets/{widget_id}")
    async def get_widget(widget_id: str) -> dict[str, str]:
        return {"widget_id": widget_id}

    return app


def test_metrics_endpoint_exposes_prometheus_text_format() -> None:
    client = TestClient(_build_app())
    response = client.get("/metrics")
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/plain")


def test_build_info_carries_the_given_version() -> None:
    client = TestClient(_build_app())
    body = client.get("/metrics").text
    assert 'obs_build_info{version="9.9.9"} 1.0' in body


def test_request_count_uses_the_route_template_not_the_literal_path() -> None:
    """Two requests for two different widget IDs must collapse into one
    route label -- a per-ID label would make this metric's cardinality grow
    without bound as real traffic accumulates (ADR-021's "avoid high-
    cardinality ... labels" rule)."""
    client = TestClient(_build_app())
    client.get("/widgets/alpha")
    client.get("/widgets/bravo")

    body = client.get("/metrics").text
    assert 'route="/widgets/{widget_id}"' in body
    assert "widgets/alpha" not in body
    assert "widgets/bravo" not in body


def test_request_count_increments_per_request() -> None:
    client = TestClient(_build_app())
    before = client.get("/metrics").text
    client.get("/widgets/alpha")
    after = client.get("/metrics").text

    def _count_for(body: str, route: str, method: str, status_code: str) -> float:
        # prometheus_client renders labels in sorted-by-name order, not
        # declaration order -- match each label independently rather than
        # assuming a fixed concatenation order.
        needles = [f'route="{route}"', f'method="{method}"', f'status_code="{status_code}"']
        for line in body.splitlines():
            if line.startswith("obs_http_requests_total{") and all(n in line for n in needles):
                return float(line.rsplit(" ", 1)[1])
        return 0.0

    before_count = _count_for(before, "/widgets/{widget_id}", "GET", "200")
    after_count = _count_for(after, "/widgets/{widget_id}", "GET", "200")
    assert after_count == before_count + 1


def test_storage_up_reflects_the_most_recent_recorded_readiness() -> None:
    app = _build_app()
    client = TestClient(app)

    app.state.record_storage_readiness(True)
    assert "obs_storage_up 1.0" in client.get("/metrics").text

    app.state.record_storage_readiness(False)
    assert "obs_storage_up 0.0" in client.get("/metrics").text


class _FakeLimiter:
    def __init__(self, in_flight: int) -> None:
        self._in_flight = in_flight

    def current(self) -> int:
        return self._in_flight


class _FakeStoreWithPendingCount:
    def __init__(self, count: int) -> None:
        self._count = count

    async def count_pending_evaluation_links(self, *, now: datetime) -> int:
        return self._count


class _FakeStoreThatFails:
    async def count_pending_evaluation_links(self, *, now: datetime) -> int:
        raise RuntimeError("simulated storage outage")


def test_concurrent_requests_reads_the_wired_limiter() -> None:
    app = _build_app()
    app.state.concurrency_limiter = _FakeLimiter(3)
    client = TestClient(app)
    assert "obs_concurrent_requests 3.0" in client.get("/metrics").text


def test_concurrent_requests_defaults_to_zero_when_no_limiter_is_wired() -> None:
    client = TestClient(_build_app())
    assert "obs_concurrent_requests 0.0" in client.get("/metrics").text


def test_pending_evaluation_links_reads_the_wired_store() -> None:
    app = _build_app()
    app.state.telemetry_store = _FakeStoreWithPendingCount(7)
    client = TestClient(app)
    assert "obs_pending_evaluation_links 7.0" in client.get("/metrics").text


def test_pending_evaluation_links_defaults_to_zero_when_no_store_is_wired() -> None:
    client = TestClient(_build_app())
    assert "obs_pending_evaluation_links 0.0" in client.get("/metrics").text


def test_pending_evaluation_links_scrape_survives_a_storage_outage() -> None:
    """A failed refresh must not take `/metrics` itself down -- every
    other gauge on this same scrape still has to report."""
    app = _build_app()
    app.state.telemetry_store = _FakeStoreThatFails()
    client = TestClient(app)
    response = client.get("/metrics")
    assert response.status_code == 200
    assert "obs_pending_evaluation_links 0.0" in response.text


def test_two_installations_do_not_share_a_registry() -> None:
    """The real reason this is a function returning a fresh registry, not a
    module-level singleton: two independently-imported app instances (as
    happens within one pytest process importing both real services) must
    not accumulate each other's request counts."""
    client_one = TestClient(_build_app())
    client_two = TestClient(_build_app())

    client_one.get("/widgets/alpha")
    client_one.get("/widgets/alpha")

    body_two = client_two.get("/metrics").text
    assert 'route="/widgets/{widget_id}"' not in body_two
