"""ADR-025 Phase 4, independent review (2026-11-25, finding 7): the
REAL HTTP route (`GET /v0.1/ai/logs/services`), backed by the REAL
PostgreSQL store, validated against the ACTUAL accepted
`log_service_discovery.schema.json` contract -- "return a schema-
validated response," not an ad hoc shape asserted only by hand-picked
field checks. Mirrors `test_log_retirement.py`'s own
`TestResolveRetirementTargetsRouteScopeIsolation`: real HTTP route, real
store, only authentication faked.
"""

import json
from datetime import datetime, timedelta, timezone

import httpx
import pytest
from jsonschema import Draft202012Validator
from referencing import Registry, Resource
from referencing.jsonschema import DRAFT202012

from query.api.app import app, authenticate, enforce_log_lifecycle_admission, get_telemetry_store
from schemas.tenancy import TenantContext
from storage.postgres.backend import PostgresTelemetryStore
from tests.architecture_repo import require
from tests.conformance.test_discovery_services import _seed_log

CONTRACTS_ROOT = require(
    "factlama-observability/contracts",
    gate="The ADR-025 service-discovery contract-validation suite",
)
COMMON_SCHEMA_ROOT = require(
    "contracts/v0.1/schemas", gate="The ADR-025 service-discovery contract-validation suite"
)

pytestmark = pytest.mark.skipif(
    CONTRACTS_ROOT is None or COMMON_SCHEMA_ROOT is None,
    reason="factlama-architecture checkout not available",
)


def _discovery_validator() -> Draft202012Validator:
    resources = []
    for schema_dir in (CONTRACTS_ROOT / "schemas", COMMON_SCHEMA_ROOT):
        for schema_path in schema_dir.glob("*.schema.json"):
            contents = json.loads(schema_path.read_text())
            resource = Resource.from_contents(contents, default_specification=DRAFT202012)
            resources.append((resource.id(), resource))
    registry = Registry().with_resources(resources)
    schema = json.loads(
        (CONTRACTS_ROOT / "schemas" / "log_service_discovery.schema.json").read_text()
    )
    return Draft202012Validator(schema, registry=registry)


async def test_real_http_response_validates_against_the_accepted_schema(
    store: PostgresTelemetryStore, engine
) -> None:
    now = datetime.now(timezone.utc)
    await _seed_log(engine, service_name="checkout-api", environment="production")
    await _seed_log(engine, service_name=None, environment=None)  # exercises null preservation

    app.dependency_overrides[authenticate] = lambda: TenantContext(tenant_id="tenant-a")
    app.dependency_overrides[get_telemetry_store] = lambda: store
    # This test validates the response body against the accepted
    # schema, not the ADR-025 Phase 4 lifecycle admission gate (which
    # `httpx.ASGITransport` never exercises here anyway -- it does not
    # run `query.api.bootstrap.lifespan`, the gate's own real wiring).
    app.dependency_overrides[enforce_log_lifecycle_admission] = lambda: None
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            response = await client.get(
                "/v0.1/ai/logs/services",
                params={
                    "since": (now - timedelta(hours=1)).isoformat(),
                    "until": (now + timedelta(hours=1)).isoformat(),
                },
            )
    finally:
        app.dependency_overrides.clear()

    assert response.status_code == 200, response.text
    body = response.json()
    validator = _discovery_validator()
    errors = sorted(validator.iter_errors(body), key=lambda e: list(e.path))
    assert errors == [], "; ".join(
        f"{'/'.join(str(p) for p in e.path) or '<root>'}: {e.message}" for e in errors
    )
    # The structural invariant the schema's own `allOf` enforces by hand
    # here too, for a readable failure message independent of jsonschema's own.
    assert (body["next_cursor"] is not None) == body["truncated"]
