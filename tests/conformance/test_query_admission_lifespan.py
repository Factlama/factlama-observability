"""ADR-025 Phase 4, independent review follow-up (2026-11-25): real
production-lifespan reproductions for the two query-admission wiring
defects -- an authority outage taking down the WHOLE query API at
startup (not just the discovery route it was meant to gate), and an
unregistered deployment surfacing as an unhandled 500 instead of the
bounded 503 `DEPENDENCY_UNAVAILABLE` an admission denial is supposed to
produce. Mirrors `test_query_bootstrap_integration.py`'s own "the real
app, the real lifespan, real PostgreSQL, no dependency override"
discipline -- `query.api.bootstrap.lifespan` and
`operations.log_admission.DeploymentAdmissionGate` run exactly as they
would in production.
"""

from collections.abc import Iterator

import pytest
from fastapi.testclient import TestClient
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncEngine
from testcontainers.community.postgres import PostgresContainer

from lifecycle.postgres.backend import PostgresLogLifecycleAuthorityStore
from query.api.app import app
from query.api.settings import get_settings
from storage.postgres.incarnation import install_initial_local_incarnation
from tests.conformance.conftest import AcceptAllEvidenceVerifier
from tests.conformance.test_lifecycle_authority_store import _cmd, _registered_and_serving


def _admin_sql(container: PostgresContainer, statement: str) -> None:
    url = make_url(container.get_connection_url())
    assert url.username is not None
    result = container.get_wrapped_container().exec_run(
        ["psql", "-U", url.username, "-d", "postgres", "-v", "ON_ERROR_STOP=1", "-c", statement]
    )
    assert result.exit_code == 0, result.output


def _set_authority_connections(container: PostgresContainer, *, allow: bool) -> None:
    """Denies/restores real connections to the authority database,
    including pooled sessions, without changing the container address --
    the same technique `test_query_bootstrap_integration.py`'s own
    outage tests already use against the telemetry database."""
    url = make_url(container.get_connection_url())
    assert url.database is not None
    database = '"' + url.database.replace('"', '""') + '"'
    _admin_sql(container, f"ALTER DATABASE {database} ALLOW_CONNECTIONS {str(allow).lower()}")
    if not allow:
        literal = "'" + url.database.replace("'", "''") + "'"
        _admin_sql(
            container,
            f"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = {literal}",
        )


def _configure_query_env(
    monkeypatch: pytest.MonkeyPatch,
    *,
    telemetry_container: PostgresContainer,
    authority_container: PostgresContainer,
    deployment_id: str,
    expected_generation: int = 1,
) -> None:
    _, _, telemetry_rest = telemetry_container.get_connection_url().partition("://")
    _, _, authority_rest = authority_container.get_connection_url().partition("://")
    monkeypatch.setenv("FACTLAMA_DATABASE_URL", f"postgresql+asyncpg://{telemetry_rest}")
    monkeypatch.setenv(
        "FACTLAMA_LOG_AUTHORITY_DATABASE_URL", f"postgresql+asyncpg://{authority_rest}"
    )
    monkeypatch.setenv("FACTLAMA_LOG_AUTHORITY_DEPLOYMENT_ID", deployment_id)
    monkeypatch.setenv("FACTLAMA_LOG_AUTHORITY_EXPECTED_GENERATION", str(expected_generation))
    monkeypatch.setenv("FACTLAMA_TENANT_CREDENTIALS", '{"live-key": {"tenant_id": "tenant-live"}}')
    monkeypatch.setenv("FACTLAMA_ADMIN_TOKEN", "live-admin-token")
    get_settings.cache_clear()


@pytest.fixture(autouse=True)
def _reset_admission_state() -> Iterator[None]:
    """Every test below manipulates the real authority container's
    reachability -- never leave a stale gate/reader bound to a
    since-disposed engine around for an unrelated later test."""
    try:
        yield
    finally:
        app.state.admission_gate = None
        app.state.lifecycle_reader = None
        get_settings.cache_clear()


async def test_authority_outage_at_startup_does_not_take_down_query_api(
    engine: AsyncEngine,
    lifecycle_engine: AsyncEngine,
    postgres_container: PostgresContainer,
    lifecycle_postgres_container: PostgresContainer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """High: with a healthy telemetry database and a configured but
    unreachable authority, the real query lifespan used to call
    `check_authority_engine_ready` and exit before serving ANY
    traffic -- including routes with nothing to do with ADR-025. The
    authority connection is now lazy: the whole API starts regardless,
    evaluations keep working, and only the one gated route
    (discovery) sees the outage, as a bounded 503."""
    _configure_query_env(
        monkeypatch,
        telemetry_container=postgres_container,
        authority_container=lifecycle_postgres_container,
        deployment_id="dep-outage-at-startup",
    )
    _set_authority_connections(lifecycle_postgres_container, allow=False)
    try:
        with TestClient(app) as client:
            headers = {"Authorization": "Bearer live-key"}
            assert client.get("/v0.1/ai/evaluations", headers=headers).status_code == 200
            response = client.get("/v0.1/ai/logs/services", headers=headers)
            assert response.status_code == 503
            assert response.json()["error"]["code"] == "DEPENDENCY_UNAVAILABLE"
    finally:
        _set_authority_connections(lifecycle_postgres_container, allow=True)


async def test_unregistered_deployment_is_bounded_denial_not_a_500(
    engine: AsyncEngine,
    lifecycle_engine: AsyncEngine,
    postgres_container: PostgresContainer,
    lifecycle_postgres_container: PostgresContainer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Medium: `current_deployment_state` raises `LifecycleStateError`
    (not `LifecycleUnavailableError`) for a deployment that was never
    registered -- the shared `DeploymentAdmissionGate.is_admitted()`
    only caught the latter, so this propagated out as an unhandled 500
    instead of the bounded 503 `DEPENDENCY_UNAVAILABLE` an admission
    denial is supposed to produce. The authority itself is fully
    reachable here; only the deployment row is missing."""
    _configure_query_env(
        monkeypatch,
        telemetry_container=postgres_container,
        authority_container=lifecycle_postgres_container,
        deployment_id="dep-never-registered",
    )
    with TestClient(app) as client:
        headers = {"Authorization": "Bearer live-key"}
        response = client.get("/v0.1/ai/logs/services", headers=headers)
        assert response.status_code == 503
        assert response.json()["error"]["code"] == "DEPENDENCY_UNAVAILABLE"


async def test_discovery_recovers_after_authority_outage_without_restarting_query(
    engine: AsyncEngine,
    lifecycle_engine: AsyncEngine,
    postgres_container: PostgresContainer,
    lifecycle_postgres_container: PostgresContainer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The live, uncached admission check means recovery needs nothing
    beyond the authority becoming reachable again -- no restart, no
    cache to invalidate. Registers and enrolls everything needed
    (deployment SERVING at a real generation, tenant ENROLLED) while
    the authority is still reachable, THEN starts the query API with
    the authority already down, proves the outage denial, brings the
    authority back within the SAME running process, and proves
    discovery now succeeds for the enrolled tenant at the expected
    generation."""
    deployment_id = "dep-recovers-without-restart"
    authority = PostgresLogLifecycleAuthorityStore(
        lifecycle_engine, evidence_verifier=AcceptAllEvidenceVerifier()
    )
    _, serving_generation = await _registered_and_serving(authority, deployment_id)
    await authority.enroll_tenant("tenant-live", _cmd(), operator_fingerprint="op-1")
    # Independent review follow-up (2026-11-25, High): admission is now
    # read-only -- the marker must already exist, installed through an
    # explicit provisioning step, matching `_registered`'s own
    # `database_incarnation_id="incarnation-1"`. Mirrors
    # `lifecycle.authority.bootstrap`'s own `register_deployment` call
    # for the identical first-contact moment on the authority side.
    await install_initial_local_incarnation(
        engine, incarnation_id="incarnation-1", deployment_id=deployment_id
    )

    _configure_query_env(
        monkeypatch,
        telemetry_container=postgres_container,
        authority_container=lifecycle_postgres_container,
        deployment_id=deployment_id,
        expected_generation=serving_generation,
    )
    _set_authority_connections(lifecycle_postgres_container, allow=False)
    try:
        with TestClient(app) as client:
            headers = {"Authorization": "Bearer live-key"}
            assert client.get("/v0.1/ai/evaluations", headers=headers).status_code == 200
            outage_response = client.get("/v0.1/ai/logs/services", headers=headers)
            assert outage_response.status_code == 503
            assert outage_response.json()["error"]["code"] == "DEPENDENCY_UNAVAILABLE"

            _set_authority_connections(lifecycle_postgres_container, allow=True)

            recovered_response = client.get("/v0.1/ai/logs/services", headers=headers)
            assert recovered_response.status_code == 200
    finally:
        _set_authority_connections(lifecycle_postgres_container, allow=True)
