"""ADR-025 Phase 2 acceptance: `POST /v1/logs`, tested the way
`tests/test_collector_otlp.py` tests `/v1/traces` -- `TestClient` with
`app.dependency_overrides` swapping in in-memory fakes, no real database.
Also covers Phase 1's admission-gate wiring finally being exercised by a
real route (`app.state.admission_gate`/`lifecycle_reader`, which a
middleware/dependency reads directly from `app.state`, not through
`Depends`, so they are set directly here -- the same convention
`tests/test_collector_ingress.py::TestBackpressure` already uses for
`app.state.concurrency_limiter`).

Real persistence/retirement/watermark correctness is proven against a
live PostgreSQL by `tests/conformance/test_log_ingestion_storage.py`,
not re-tested here.
"""

from collections.abc import Iterator
from dataclasses import replace

import httpx
import pytest
from fastapi.testclient import TestClient
from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import (
    ExportLogsServiceRequest,
    ExportLogsServiceResponse,
)
from opentelemetry.proto.logs.v1.logs_pb2 import LogRecord as OtlpLogRecord

from collector.ingress.app import app, get_storage_readiness, get_telemetry_store
from collector.ingress.settings import Settings, get_settings
from collector.processing.log_scope_mapping import ServiceScopeBindings
from lifecycle.errors import LifecycleUnavailableError
from lifecycle.records import DeploymentStateSnapshot
from operations.concurrency import PerTenantConcurrencyLimiter
from operations.log_admission import LocalIncarnation
from operations.tenant_credentials import TenantCredentialStore
from schemas.tenancy import TenantContext
from storage.errors import StorageUnavailableError
from storage.logs import LogBatchResult

API_KEY = "test-tenant-key"
DIGEST_SECRET = b"\x33" * 32
RETIREMENT_KEY = b"\x11" * 32


class FakeLogLifecycleAuthorityReader:
    def __init__(self) -> None:
        self.deployment_state = DeploymentStateSnapshot(
            deployment_id="default",
            generation=1,
            authority_revision=0,
            database_incarnation_id="x",
            state="SERVING",
        )
        self.enrolled_tenants: set[str] = {"tenant-a"}
        self.unavailable = False

    async def current_deployment_state(self, deployment_id: str) -> DeploymentStateSnapshot:
        if self.unavailable:
            raise LifecycleUnavailableError("simulated authority outage")
        return self.deployment_state

    async def is_tenant_enrolled(self, tenant_id: str) -> bool:
        if self.unavailable:
            raise LifecycleUnavailableError("simulated authority outage")
        return tenant_id in self.enrolled_tenants


class FakeLocalIncarnationReader:
    """ADR-025 Phase 3 Slice B. READ-ONLY, matching the independent
    review follow-up (2026-11-25, High). Matches
    `FakeLogLifecycleAuthorityReader`'s own hardcoded
    `database_incarnation_id="x"`/`deployment_id="default"` by
    default."""

    def __init__(self, incarnation_id: str = "x", deployment_id: str = "default") -> None:
        self.incarnation_id = incarnation_id
        self.deployment_id = deployment_id

    async def read_local_incarnation(self) -> LocalIncarnation:
        return LocalIncarnation(
            incarnation_id=self.incarnation_id, deployment_id=self.deployment_id
        )


class FakeLogTelemetryStore:
    def __init__(self) -> None:
        self._digests: dict[tuple[str, str], LogBatchResult] = {}
        self.commit_calls = 0
        self.fail_check_next = False
        self.fail_commit_next = False

    async def check_log_batch_digest(self, *, tenant_id: str, digest: str) -> LogBatchResult | None:
        if self.fail_check_next:
            self.fail_check_next = False
            raise StorageUnavailableError("simulated outage")
        existing = self._digests.get((tenant_id, digest))
        if existing is None:
            return None
        return replace(existing, replayed=True, duplicate_count=existing.accepted_count)

    async def commit_log_batch(self, *, tenant_id, digest, candidates, pre_rejected):
        if self.fail_commit_next:
            self.fail_commit_next = False
            raise StorageUnavailableError("simulated outage")
        self.commit_calls += 1
        key = (tenant_id, digest)
        if key in self._digests:
            existing = self._digests[key]
            return replace(existing, replayed=True, duplicate_count=existing.accepted_count)
        rejected = dict(pre_rejected)
        accepted = len(candidates)
        unsupported = sum(1 for c in candidates if c.unsupported_body)
        result = LogBatchResult(
            replayed=False,
            accepted_count=accepted,
            duplicate_count=0,
            unsupported_body_count=unsupported,
            rejected=rejected,
        )
        self._digests[key] = result
        return result


@pytest.fixture
def reader() -> FakeLogLifecycleAuthorityReader:
    return FakeLogLifecycleAuthorityReader()


@pytest.fixture
def store() -> FakeLogTelemetryStore:
    return FakeLogTelemetryStore()


def _test_settings() -> Settings:
    settings = Settings.__new__(Settings)
    settings.workload_token = None
    settings.max_body_bytes = 1_000_000
    settings.otlp_max_body_bytes = 4 * 1024 * 1024
    settings.otlp_max_spans_per_batch = 1_000
    settings.otlp_max_logs_per_batch = 1_000
    settings.tenant_store = TenantCredentialStore(
        {API_KEY: TenantContext(tenant_id="tenant-a", project_id="p1", application_id="a1")}
    )
    settings.database_url = None
    settings.max_concurrent_requests_per_tenant = 5
    settings.service_scope_bindings = ServiceScopeBindings.from_json(None)
    settings.service_scope_active_mapping_version = "v1"
    settings.log_retirement_keys = {"k1": RETIREMENT_KEY}
    settings.log_retirement_active_key_id = "k1"
    settings.log_batch_digest_secret = DIGEST_SECRET
    settings.log_authority_database_url = None
    settings.log_authority_deployment_id = "default"
    settings.log_authority_expected_generation = 1
    return settings


@pytest.fixture
def client(
    store: FakeLogTelemetryStore, reader: FakeLogLifecycleAuthorityReader
) -> Iterator[TestClient]:
    from operations.log_admission import DeploymentAdmissionGate

    app.dependency_overrides[get_telemetry_store] = lambda: store
    app.dependency_overrides[get_storage_readiness] = lambda: True
    app.dependency_overrides[get_settings] = lambda: _test_settings()
    app.state.tenant_concurrency_limiter = PerTenantConcurrencyLimiter(5)
    app.state.admission_gate = DeploymentAdmissionGate(
        reader,
        deployment_id="default",
        expected_generation=1,
        local_incarnation_reader=FakeLocalIncarnationReader(),
    )
    app.state.lifecycle_reader = reader
    try:
        yield TestClient(app)
    finally:
        app.dependency_overrides.clear()


def _record(body: str | None = "hello world", observed_time_unix_nano: int = 1) -> OtlpLogRecord:
    record = OtlpLogRecord()
    if body is not None:
        record.body.string_value = body
    record.observed_time_unix_nano = observed_time_unix_nano
    return record


def _build_body(records: list[OtlpLogRecord], service_name: str | None = None) -> bytes:
    request = ExportLogsServiceRequest()
    resource_logs = request.resource_logs.add()
    if service_name is not None:
        kv = resource_logs.resource.attributes.add()
        kv.key = "service.name"
        kv.value.string_value = service_name
    scope_logs = resource_logs.scope_logs.add()
    for record in records:
        scope_logs.log_records.append(record)
    return request.SerializeToString()


def _post(client: TestClient, body: bytes, *, token: str | None = API_KEY) -> httpx.Response:
    headers: dict[str, str] = {}
    if token is not None:
        headers["Authorization"] = f"Bearer {token}"
    headers["Content-Type"] = "application/x-protobuf"
    return client.post("/v1/logs", content=body, headers=headers)


def _parse_response(response: httpx.Response) -> ExportLogsServiceResponse:
    parsed = ExportLogsServiceResponse()
    parsed.ParseFromString(response.content)
    return parsed


class TestDeploymentAdmission:
    def test_rejects_when_deployment_is_not_serving(
        self, client: TestClient, reader: FakeLogLifecycleAuthorityReader
    ) -> None:
        reader.deployment_state = replace(reader.deployment_state, state="FENCED")
        response = _post(client, _build_body([_record()]))
        assert response.status_code == 503

    def test_rejects_when_generation_does_not_match(
        self, client: TestClient, reader: FakeLogLifecycleAuthorityReader
    ) -> None:
        reader.deployment_state = replace(reader.deployment_state, generation=2)
        response = _post(client, _build_body([_record()]))
        assert response.status_code == 503

    def test_rejects_on_authority_outage(
        self, client: TestClient, reader: FakeLogLifecycleAuthorityReader
    ) -> None:
        reader.unavailable = True
        response = _post(client, _build_body([_record()]))
        assert response.status_code == 503


class TestTenantAdmission:
    def test_rejects_unenrolled_tenant(
        self, client: TestClient, reader: FakeLogLifecycleAuthorityReader
    ) -> None:
        reader.enrolled_tenants = set()
        response = _post(client, _build_body([_record()]))
        assert response.status_code == 403

    def test_accepts_enrolled_tenant(self, client: TestClient) -> None:
        response = _post(client, _build_body([_record()]))
        assert response.status_code == 200


class TestLogIngestion:
    def test_accepted_batch_returns_empty_partial_success(self, client: TestClient) -> None:
        response = _post(client, _build_body([_record(body="a"), _record(body="b")]))
        assert response.status_code == 200
        parsed = _parse_response(response)
        assert parsed.partial_success.rejected_log_records == 0

    def test_digest_replay_does_not_recommit(
        self, client: TestClient, store: FakeLogTelemetryStore
    ) -> None:
        body = _build_body([_record(body="a")])
        first = _post(client, body)
        second = _post(client, body)
        assert first.status_code == 200
        assert second.status_code == 200
        assert store.commit_calls == 1

    def test_ambiguous_scope_mapping_is_reported_in_partial_success(
        self, client: TestClient
    ) -> None:
        # A tenant-wide credential (no project/application scope) with no
        # configured service-scope binding is AMBIGUOUS_SCOPE_MAPPING.
        app.dependency_overrides[get_settings] = lambda: _wide_tenant_settings()
        try:
            response = _post(client, _build_body([_record()], service_name="svc"), token=API_KEY)
        finally:
            app.dependency_overrides[get_settings] = lambda: _test_settings()
        assert response.status_code == 200
        parsed = _parse_response(response)
        assert parsed.partial_success.rejected_log_records == 1
        assert "AMBIGUOUS_SCOPE_MAPPING" in parsed.partial_success.error_message

    def test_storage_unavailable_on_digest_check_maps_to_503(
        self, client: TestClient, store: FakeLogTelemetryStore
    ) -> None:
        store.fail_check_next = True
        response = _post(client, _build_body([_record()]))
        assert response.status_code == 503

    def test_malformed_protobuf_body_is_rejected(self, client: TestClient) -> None:
        response = _post(client, b"\xff\xfe not valid protobuf")
        assert response.status_code == 400

    def test_batch_too_large_is_rejected(self, client: TestClient) -> None:
        app.dependency_overrides[get_settings] = lambda: _small_batch_settings()
        try:
            response = _post(client, _build_body([_record(body="a"), _record(body="b")]))
        finally:
            app.dependency_overrides[get_settings] = lambda: _test_settings()
        assert response.status_code == 400


def _wide_tenant_settings() -> Settings:
    settings = _test_settings()
    settings.tenant_store = TenantCredentialStore({API_KEY: TenantContext(tenant_id="tenant-a")})
    return settings


def _small_batch_settings() -> Settings:
    settings = _test_settings()
    settings.otlp_max_logs_per_batch = 1
    return settings
