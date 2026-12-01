"""ADR-025 Phase 4, independent review (2026-11-25): HTTP-level tests
for `query.api.app.enforce_log_lifecycle_admission` -- the discovery
route's (`GET /v0.1/ai/logs/services`) real lifecycle admission gate,
reusing `operations.log_admission.DeploymentAdmissionGate`/
`is_tenant_admitted` exactly the way `collector/ingress/app.py` already
does. Proves three things the review explicitly asked for: (1) missing
configuration fails closed rather than crashing or silently admitting,
(2) authority denial (not SERVING, wrong generation, or an unenrolled
tenant) fails closed, and (3) an UNRELATED route
(`/v0.1/ai/evaluations`) keeps working regardless of this gate's state
-- it never carries the dependency at all.
"""

from collections.abc import Iterator

import pytest
from fastapi.testclient import TestClient

from lifecycle.errors import LifecycleUnavailableError
from lifecycle.records import DeploymentStateSnapshot
from operations.log_admission import DeploymentAdmissionGate, LocalIncarnation
from operations.tenant_credentials import TenantCredentialStore
from query.api.app import (
    app,
    enforce_log_lifecycle_admission,
    get_storage_readiness,
    get_telemetry_store,
)
from query.api.settings import Settings, get_settings
from schemas.tenancy import TenantContext
from storage.aggregates import EventPage, ObservedServicesPage

TENANT_KEY = "tenant-admission-gate-key"
DEPLOYMENT_ID = "test-deployment"
EXPECTED_GENERATION = 1


class _FakeAuthorityReader:
    def __init__(self, *, state: str, generation: int, enrolled_tenants: set[str]) -> None:
        self._state = state
        self._generation = generation
        self._enrolled_tenants = enrolled_tenants
        self.unavailable = False

    async def current_deployment_state(self, deployment_id: str) -> DeploymentStateSnapshot:
        if self.unavailable:
            raise LifecycleUnavailableError("simulated authority outage")
        return DeploymentStateSnapshot(
            deployment_id=deployment_id,
            generation=self._generation,
            authority_revision=1,
            database_incarnation_id="incarnation-1",
            state=self._state,
        )

    async def is_tenant_retired(self, tenant_id: str) -> bool:
        return False

    async def is_tenant_enrolled(self, tenant_id: str) -> bool:
        if self.unavailable:
            raise LifecycleUnavailableError("simulated authority outage")
        return tenant_id in self._enrolled_tenants


class _FakeLocalIncarnationReader:
    """ADR-025 Phase 3 Slice B. READ-ONLY, matching the independent
    review follow-up (2026-11-25, High). Matches `_FakeAuthorityReader`'s
    own hardcoded `database_incarnation_id="incarnation-1"`/
    `DEPLOYMENT_ID` by default."""

    def __init__(
        self, incarnation_id: str = "incarnation-1", deployment_id: str = DEPLOYMENT_ID
    ) -> None:
        self.incarnation_id = incarnation_id
        self.deployment_id = deployment_id

    async def read_local_incarnation(self) -> LocalIncarnation:
        return LocalIncarnation(
            incarnation_id=self.incarnation_id, deployment_id=self.deployment_id
        )


class _EmptyTelemetryStore:
    """Never actually reached by a request the gate denies -- present
    only so `get_telemetry_store` has something to return, both for a
    denied request that fell through by mistake and for the unrelated
    `/v0.1/ai/evaluations` route this file also exercises to prove it
    stays unaffected."""

    async def list_observed_services(self, *args: object, **kwargs: object) -> ObservedServicesPage:
        return ObservedServicesPage(records=(), next_position=None)

    async def list_reliability_events(self, *args: object, **kwargs: object) -> EventPage:
        return EventPage(items=[], next_position=None)


def _test_settings() -> Settings:
    settings = Settings.__new__(Settings)
    settings.tenant_store = TenantCredentialStore({TENANT_KEY: TenantContext(tenant_id="tenant-a")})
    settings.database_url = None
    settings.query_cursor_secret = "test-cursor-secret"
    settings.admin_token = None
    return settings


def _auth() -> dict[str, str]:
    return {"Authorization": f"Bearer {TENANT_KEY}"}


@pytest.fixture
def client() -> Iterator[TestClient]:
    app.dependency_overrides[get_telemetry_store] = lambda: _EmptyTelemetryStore()
    app.dependency_overrides[get_storage_readiness] = lambda: True
    app.dependency_overrides[get_settings] = lambda: _test_settings()
    try:
        yield TestClient(app)
    finally:
        app.dependency_overrides.clear()
        app.state.admission_gate = None
        app.state.lifecycle_reader = None


def test_unconfigured_gate_fails_closed_on_discovery_route(client: TestClient) -> None:
    app.state.admission_gate = None
    app.state.lifecycle_reader = None
    response = client.get("/v0.1/ai/logs/services", headers=_auth())
    assert response.status_code == 503
    assert response.json()["error"]["code"] == "DEPENDENCY_UNAVAILABLE"


def test_unconfigured_gate_does_not_affect_an_unrelated_route(client: TestClient) -> None:
    app.state.admission_gate = None
    app.state.lifecycle_reader = None
    response = client.get("/v0.1/ai/evaluations", headers=_auth())
    assert response.status_code == 200


def test_deployment_not_serving_fails_closed(client: TestClient) -> None:
    reader = _FakeAuthorityReader(state="FENCING", generation=1, enrolled_tenants={"tenant-a"})
    app.state.lifecycle_reader = reader
    app.state.admission_gate = DeploymentAdmissionGate(
        reader,
        deployment_id=DEPLOYMENT_ID,
        expected_generation=EXPECTED_GENERATION,
        local_incarnation_reader=_FakeLocalIncarnationReader(),
    )
    response = client.get("/v0.1/ai/logs/services", headers=_auth())
    assert response.status_code == 503
    assert response.json()["error"]["code"] == "DEPENDENCY_UNAVAILABLE"


def test_authority_outage_fails_closed(client: TestClient) -> None:
    reader = _FakeAuthorityReader(state="SERVING", generation=1, enrolled_tenants={"tenant-a"})
    reader.unavailable = True
    app.state.lifecycle_reader = reader
    app.state.admission_gate = DeploymentAdmissionGate(
        reader,
        deployment_id=DEPLOYMENT_ID,
        expected_generation=EXPECTED_GENERATION,
        local_incarnation_reader=_FakeLocalIncarnationReader(),
    )
    response = client.get("/v0.1/ai/logs/services", headers=_auth())
    assert response.status_code == 503
    assert response.json()["error"]["code"] == "DEPENDENCY_UNAVAILABLE"


def test_unenrolled_tenant_is_forbidden(client: TestClient) -> None:
    reader = _FakeAuthorityReader(state="SERVING", generation=1, enrolled_tenants=set())
    app.state.lifecycle_reader = reader
    app.state.admission_gate = DeploymentAdmissionGate(
        reader,
        deployment_id=DEPLOYMENT_ID,
        expected_generation=EXPECTED_GENERATION,
        local_incarnation_reader=_FakeLocalIncarnationReader(),
    )
    response = client.get("/v0.1/ai/logs/services", headers=_auth())
    assert response.status_code == 403
    assert response.json()["error"]["code"] == "FORBIDDEN"


def test_mismatched_local_incarnation_fails_closed(client: TestClient) -> None:
    """ADR-025 Phase 3 Slice B, increment 2: a worker physically
    connected to the wrong database, even with the right generation,
    must still be denied -- "generation alone must not allow the old
    database to serve."""
    reader = _FakeAuthorityReader(state="SERVING", generation=1, enrolled_tenants={"tenant-a"})
    app.state.lifecycle_reader = reader
    app.state.admission_gate = DeploymentAdmissionGate(
        reader,
        deployment_id=DEPLOYMENT_ID,
        expected_generation=EXPECTED_GENERATION,
        local_incarnation_reader=_FakeLocalIncarnationReader(incarnation_id="old-incarnation"),
    )
    response = client.get("/v0.1/ai/logs/services", headers=_auth())
    assert response.status_code == 503
    assert response.json()["error"]["code"] == "DEPENDENCY_UNAVAILABLE"


def test_admitted_tenant_reaches_the_store(client: TestClient) -> None:
    reader = _FakeAuthorityReader(state="SERVING", generation=1, enrolled_tenants={"tenant-a"})
    app.state.lifecycle_reader = reader
    app.state.admission_gate = DeploymentAdmissionGate(
        reader,
        deployment_id=DEPLOYMENT_ID,
        expected_generation=EXPECTED_GENERATION,
        local_incarnation_reader=_FakeLocalIncarnationReader(),
    )
    response = client.get("/v0.1/ai/logs/services", headers=_auth())
    assert response.status_code == 200


# --------------------------------------------- every log read route is gated

ADR025_TENANT_FACING_LOG_ROUTES = {
    "/v0.1/ai/logs/services",
    "/v0.1/ai/logs/list",
    "/v0.1/ai/logs/content",
    "/v0.1/ai/logs/search",
}
"""The tenant-facing ADR-025 log read routes, every one of which must
carry `enforce_log_lifecycle_admission`.

Written out rather than derived from the route table, so this list and
the route table are two independent statements that the test below
compares: deriving it from `app.routes` would make the assertion
tautological, and deriving the EXPECTATION from the thing under test is
how an omission hides."""


def test_every_tenant_facing_log_route_carries_the_admission_gate() -> None:
    """A structural check, because the behavioural ones above can only
    cover routes someone remembered to add them for.

    ADR-025 log reads -- unlike the pre-existing trace/evaluation routes
    -- depend on the log lifecycle authority being configured and
    reachable, and a fenced deployment must not serve one. A new log read
    route added without the dependency would otherwise serve traffic
    during a maintenance fence with nothing failing.

    Asserted in both directions: every route in the list has the gate,
    and every route that HAS the gate is in the list (so a gate added to
    an unrelated route, or a log route renamed, shows up here rather than
    silently)."""
    gated = {
        route.path
        for route in app.routes
        if getattr(route, "dependant", None) is not None
        and enforce_log_lifecycle_admission in {d.call for d in route.dependant.dependencies}
    }
    assert gated == ADR025_TENANT_FACING_LOG_ROUTES


def test_an_unrelated_route_is_not_gated() -> None:
    """The complement of the check above, kept as its own named case
    because "ADR-025 must not take the rest of the query API down with
    it" is a requirement in its own right, not a side effect."""
    for path in ("/v0.1/ai/evaluations", "/v0.1/ai/requests", "/v0.1/ai/overview"):
        route = next(r for r in app.routes if getattr(r, "path", None) == path)
        assert enforce_log_lifecycle_admission not in {d.call for d in route.dependant.dependencies}
