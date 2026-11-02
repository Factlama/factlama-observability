"""EPIC-03's remaining gap, closed 2026-11-01: `tests/test_contract_fixtures.py`
only proves this repo's `AITrace`/`NormalizedSpan` types can *parse* the
canonical fixtures -- it never proves this repo's own serialization of a
real `AITrace` still validates against `contracts/v0.1`'s JSON Schema. The
same class of gap F1 of the 2026-09-21 G0-G4 validation report found in
`factlama-reliability` (a normal result's own `model_dump` produced 34
schema errors) and the 2026-10-29 `ReliabilityEvent` producer-conformance
pass found again -- checked here before it could recur a third time, for
a type that had never had this specific check at all.

Validates the actual producer output -- both a round-tripped realistic
`AITrace` and a live `GET /v0.1/ai/traces/{trace_id}` response -- against
`contracts/v0.1`'s own JSON Schema, the same way `contracts/validate.py`
does for the canonical examples themselves.
"""

import json
import os
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from jsonschema import Draft202012Validator
from referencing import Registry, Resource
from referencing.jsonschema import DRAFT202012

from operations.tenant_credentials import TenantCredentialStore
from query.api.app import app, get_storage_readiness, get_telemetry_store
from query.api.settings import Settings, get_settings
from schemas.aitrace import (
    AITrace,
    AITraceUsageSummary,
    CostBucket,
    EvaluationLink,
    EvaluationLinkState,
    EvaluationState,
)
from schemas.normalized_span import NormalizedSpan, OperationType, SpanStatus
from schemas.reliability_event import Usage
from schemas.tenancy import TenantContext


def _contracts_dir() -> Path | None:
    env = os.environ.get("FACTLAMA_CONTRACTS_DIR")
    if env:
        path = Path(env)
        return path if path.is_dir() else None
    local = Path(__file__).resolve().parents[2] / "factlama-architecture" / "contracts" / "v0.1"
    return local if local.is_dir() else None


def _running_in_ci() -> bool:
    """See test_contract_fixtures.py's matching helper (F10 of the
    2026-09-21 G0-G4 validation report) -- the same "must fail loudly in
    CI, not silently skip" rule applies here."""
    return os.environ.get("CI", "").lower() in ("1", "true") or bool(
        os.environ.get("GITHUB_ACTIONS")
    )


CONTRACTS_DIR = _contracts_dir()

if CONTRACTS_DIR is None and _running_in_ci():
    raise RuntimeError(
        "FACTLAMA_CONTRACTS_DIR is unset or invalid in a CI run. This wire-output "
        "schema suite is a required EPIC-03 acceptance gate, not an optional "
        "local-dev check -- refusing to silently skip it. This usually means the "
        "'Checkout factlama-architecture' step in ci.yml failed or was removed."
    )

pytestmark = pytest.mark.skipif(
    CONTRACTS_DIR is None,
    reason=(
        "contracts/v0.1 not found -- set FACTLAMA_CONTRACTS_DIR, or run inside the "
        "three-repo local workspace next to ../factlama-architecture"
    ),
)


def _validator_for(schema_filename: str) -> Draft202012Validator:
    schema_dir = CONTRACTS_DIR / "schemas"
    resources = []
    for schema_path in schema_dir.glob("*.schema.json"):
        contents = json.loads(schema_path.read_text())
        resource = Resource.from_contents(contents, default_specification=DRAFT202012)
        resources.append((resource.id(), resource))
    registry = Registry().with_resources(resources)
    schema = json.loads((schema_dir / schema_filename).read_text())
    return Draft202012Validator(schema, registry=registry)


def _aitrace_validator() -> Draft202012Validator:
    return _validator_for("aitrace.schema.json")


def _assert_valid(validator: Draft202012Validator, instance: dict) -> None:
    errors = list(validator.iter_errors(instance))
    assert not errors, "\n".join(f"{'.'.join(str(p) for p in e.path)}: {e.message}" for e in errors)


def _realistic_trace() -> AITrace:
    """Exercises every sub-object the hand-authored fixtures already
    cover individually (a span, an AVAILABLE evaluation_link, a cost
    bucket) in one combined, realistic trace -- the producer path the
    canonical fixtures alone cannot exercise, since they are never run
    through this repo's own serialization."""
    span = NormalizedSpan(
        mapping_version="factlama-genai-1",
        semconv_version="1.37.0",
        tenant_id="tenant-one",
        project_id="demo-project",
        application_id="demo-app",
        trace_id="0123456789abcdef0123456789abcdef",
        span_id="0123456789abcdef",
        operation_type=OperationType.GENERATION,
        started_at="2026-11-01T00:00:00Z",
        ended_at="2026-11-01T00:00:00.100Z",
        status=SpanStatus.OK,
        provider_id="demo-provider",
        model_id="demo-model",
        usage=Usage(input_tokens=10, output_tokens=5, total_tokens=15),
        resource_attributes={"service.name": "demo-app"},
    )
    link = EvaluationLink(
        evaluation_id="eval-1",
        span_id="0123456789abcdef",
        state=EvaluationLinkState.AVAILABLE,
        first_received_at="2026-11-01T00:00:00Z",
    )
    return AITrace(
        tenant_id="tenant-one",
        project_id="demo-project",
        application_id="demo-app",
        trace_id="0123456789abcdef0123456789abcdef",
        started_at="2026-11-01T00:00:00Z",
        ended_at="2026-11-01T00:00:00.100Z",
        spans=[span],
        evaluation_links=[link],
        evaluation_state=EvaluationState.AVAILABLE,
        usage_summary=AITraceUsageSummary(
            cost_buckets=[
                CostBucket(currency="USD", pricing_version="v1", amount=0.01, measured_count=1)
            ],
            cost_unavailable_count=0,
            cost_coverage_complete=True,
        ),
    )


def _not_evaluated_trace() -> AITrace:
    """The opposite shape from `_realistic_trace()`: no spans, no links,
    every optional top-level field left unset -- the omitted-vs-null
    distinction this project's own history has caught real bugs in before
    (`CONTRACTS.md`: "null means known absent; omitted means not
    supplied") is exercised in both directions by having one test for each."""
    return AITrace(
        tenant_id="tenant-one",
        trace_id="0123456789abcdef0123456789abcdef",
        evaluation_state=EvaluationState.NOT_EVALUATED,
    )


class TestRoundTrippedAITraceValidates:
    def test_round_tripped_output_validates(self) -> None:
        trace = _realistic_trace()
        validator = _aitrace_validator()
        _assert_valid(validator, trace.model_dump(mode="json", exclude_none=True))

    def test_not_evaluated_empty_trace_validates(self) -> None:
        trace = _not_evaluated_trace()
        validator = _aitrace_validator()
        _assert_valid(validator, trace.model_dump(mode="json", exclude_none=True))


class _FakeStoreForWireOutput:
    """Structurally satisfies `storage.backend.TelemetryStore` (a
    `Protocol` -- not subclassed directly, the same convention
    `tests/test_query_api.py::FakeTelemetryStore` already uses) with only
    the one method this route actually calls, to exercise the live
    route's own serialization -- not a persistence-layer test, which
    `tests/conformance/` already owns."""

    def __init__(self, trace: AITrace) -> None:
        self._trace = trace

    async def get_trace(self, tenant: TenantContext, trace_id: str) -> AITrace | None:
        if trace_id != self._trace.trace_id or tenant.tenant_id != self._trace.tenant_id:
            return None
        return self._trace


class TestLiveQueryApiResponseValidates:
    """The actual HTTP response body, not a model constructed in-process --
    the same distinction `factlama-reliability`'s
    `TestLiveApiResponseValidates` draws for `VerificationResult`."""

    def test_trace_response_validates(self) -> None:
        trace = _realistic_trace()
        settings = Settings.__new__(Settings)
        settings.tenant_store = TenantCredentialStore(
            {"key-1": TenantContext(tenant_id="tenant-one")}
        )
        settings.database_url = None
        settings.query_cursor_secret = "test-cursor-secret"
        settings.admin_token = None
        app.dependency_overrides[get_telemetry_store] = lambda: _FakeStoreForWireOutput(trace)
        app.dependency_overrides[get_storage_readiness] = lambda: True
        app.dependency_overrides[get_settings] = lambda: settings
        try:
            client = TestClient(app)
            response = client.get(
                f"/v0.1/ai/traces/{trace.trace_id}",
                headers={"Authorization": "Bearer key-1"},
            )
            assert response.status_code == 200
            _assert_valid(_aitrace_validator(), response.json())
        finally:
            app.dependency_overrides.clear()
