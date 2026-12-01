"""OBS-07's first slice acceptance, tested the way
`tests/test_collector_ingress.py` tests the ingress -- `TestClient` with
`app.dependency_overrides` swapping in an in-memory fake, no real database.
Real tenant-scoped persistence is proven against a live PostgreSQL by
`tests/conformance/test_reliability_events_storage.py::TestGetReliabilityEvent`,
not re-tested here.

This is this platform's first real `TenantContext`-authorized cross-tenant
*query* test -- `EXECUTION_PLAN.md`'s EPIC-02 entry names exactly this gap
as the one OBS-07 needed to exist to close.
"""

import asyncio
import time
from datetime import datetime, timedelta, timezone

import httpx
import pytest
from fastapi.testclient import TestClient

from lifecycle.authority.operators import (
    OperatorContext,
    OperatorCredentialStore,
    OperatorPermission,
)
from lifecycle.records import TenantOffboardingReceipt
from operations.concurrency import ConcurrencyLimiter, PerTenantConcurrencyLimiter
from operations.tenant_credentials import TenantCredentialStore
from query.api.app import app, authenticate, get_storage_readiness, get_telemetry_store
from query.api.settings import Settings, get_settings
from schemas.aitrace import AITrace
from schemas.reliability_event import ReliabilityEvent
from schemas.tenancy import TenantContext
from storage.aggregates import CalibrationClassAggregate, CostBucket, EventPage
from storage.errors import (
    LogRetirementTargetSetTooLargeError,
    StorageUnavailableError,
    TenantOffboardingIdentityMismatchError,
    TenantOffboardingNotFencedError,
    TenantOffboardingNotJournaledError,
    TenantOffboardingPurgeIncompleteError,
)
from storage.logs import LogRetirementTarget, LogRetirementTargetSet
from tests.conformance.conftest import make_event


def _occurred_at(event: ReliabilityEvent) -> datetime:
    return datetime.fromisoformat(event.occurred_at.replace("Z", "+00:00"))


TENANT_ONE_KEY = "tenant-one-key"
TENANT_ONE_SCOPED_KEY = "tenant-one-scoped-key"
TENANT_TWO_KEY = "tenant-two-key"
ADMIN_TOKEN = "test-admin-token"
# ADR-025 Phase 3 Slice A, independent review (2026-11-24, unresolved
# design note): the log-retirement routes also require a separately-
# authenticated, tenant/project/application-scoped operator token --
# this fake is granted exactly the (tenant-one, p1, a1) scope every
# existing fixture target already uses.
LOG_RETIREMENT_OPERATOR_TOKEN = "test-log-retirement-operator-token"
TENANT_ADMIN_OPERATOR_TOKEN = "test-tenant-admin-operator-token"
WRONG_PERMISSION_TENANT_ADMIN_POOL_TOKEN = "test-wrong-permission-tenant-admin-pool-token"


class FakeTelemetryStore:
    """An in-memory `TelemetryStore` double replicating
    `PostgresTelemetryStore.get_reliability_event`'s exact tenant/project
    scoping logic, so these tests exercise real authorization behavior
    without a database."""

    def __init__(self) -> None:
        self._events: dict[tuple[str, str], ReliabilityEvent] = {}
        self._traces: dict[tuple[str, str], AITrace] = {}
        self.fail_next = False
        self.expired_digest_count = 0
        self.resolved_targets = LogRetirementTargetSet(targets=(), root_log_ids=frozenset())
        self.applied_retirement_commands: set[str] = set()
        self.offboarding_not_journaled = False
        self.offboarding_identity_mismatch = False
        self.offboarding_not_fenced = False
        self.offboarding_purge_incomplete = False
        self.offboarded_purge_commands: set[str] = set()

    def seed_trace(self, trace: AITrace) -> None:
        self._traces[(trace.tenant_id, trace.trace_id)] = trace

    async def get_trace(self, tenant: TenantContext, trace_id: str) -> AITrace | None:
        if self.fail_next:
            self.fail_next = False
            raise StorageUnavailableError("simulated storage outage")
        trace = self._traces.get((tenant.tenant_id, trace_id))
        if trace is None:
            return None
        if not tenant.authorizes(trace.project_id, trace.application_id):
            return None
        return trace

    async def record_reliability_event(self, event: ReliabilityEvent) -> bool:
        key = (event.tenant_id, event.event_id)
        if key in self._events:
            return False
        self._events[key] = event
        return True

    async def delete_reliability_events(
        self,
        tenant_id: str,
        *,
        before: datetime,
        project_id: str | None = None,
        application_id: str | None = None,
    ) -> int:
        """Route-level behavior only (auth, serialization, error
        passthrough) -- coordinated spans/evaluation_links deletion and
        the never-revive-an-expired-link rule are the real backend's own
        contract, proven in
        `tests/conformance/test_reliability_events_retention.py`."""
        if self.fail_next:
            self.fail_next = False
            raise StorageUnavailableError("simulated storage outage")
        to_delete = [
            key
            for key, event in self._events.items()
            if event.tenant_id == tenant_id
            and _occurred_at(event) < before
            and (project_id is None or event.project_id == project_id)
            and (application_id is None or event.application_id == application_id)
        ]
        for key in to_delete:
            del self._events[key]
        return len(to_delete)

    async def delete_expired_log_batch_digests(
        self, *, before: datetime, limit: int = 1_000
    ) -> int:
        """Route-level behavior only, mirroring `delete_reliability_events`
        above -- the real bounded-batch/expiry semantics are proven
        against real PostgreSQL in `tests/conformance/
        test_log_ingestion_storage.py`. `self.expired_digest_count`
        (settable by a test) stands in for however many rows a real
        store would find expired as of `before`."""
        if self.fail_next:
            self.fail_next = False
            raise StorageUnavailableError("simulated storage outage")
        return min(self.expired_digest_count, limit)

    async def resolve_log_retirement_targets(
        self,
        tenant_id: str,
        *,
        log_ids: list[str] | None = None,
        before: datetime | None = None,
        limit: int = 1_000,
        allowed_scopes: frozenset[tuple[str, str]] | None = None,
    ):
        """Route-level behavior only -- the real fixed-point alias
        resolution (including the real `allowed_scopes` filtering) is
        proven against real PostgreSQL in
        `tests/conformance/test_log_retirement.py`.
        `self.resolved_targets` (settable by a test) stands in for
        whatever a real store would resolve; `allowed_scopes`, when
        given, filters it down the same way the real implementation
        restricts root selection -- an out-of-scope target is simply
        absent from the result, never a separate error."""
        if self.fail_next:
            self.fail_next = False
            raise StorageUnavailableError("simulated storage outage")
        targets = self.resolved_targets.targets
        root_log_ids = self.resolved_targets.root_log_ids
        if allowed_scopes is not None:
            targets = tuple(
                t for t in targets if (t.project_id, t.application_id) in allowed_scopes
            )
            root_log_ids = frozenset(t.log_id for t in targets)
        if len(targets) > limit:
            raise LogRetirementTargetSetTooLargeError("resolved target set exceeds limit")
        return LogRetirementTargetSet(targets=targets, root_log_ids=root_log_ids)

    async def apply_log_retirements(
        self,
        tenant_id: str,
        command_id: str,
        *,
        targets: list,
        reason: str,
    ) -> int:
        if self.fail_next:
            self.fail_next = False
            raise StorageUnavailableError("simulated storage outage")
        if command_id in self.applied_retirement_commands:
            return 0
        self.applied_retirement_commands.add(command_id)
        return len(targets)

    async def offboard_purge_tenant(
        self, tenant_id: str, command_id: str, *, operator_fingerprint: str
    ) -> TenantOffboardingReceipt:
        if self.fail_next:
            self.fail_next = False
            raise StorageUnavailableError("simulated storage outage")
        if self.offboarding_not_journaled:
            raise TenantOffboardingNotJournaledError(
                f"command {command_id!r} for tenant {tenant_id!r} was never durably journaled"
            )
        if self.offboarding_identity_mismatch:
            raise TenantOffboardingIdentityMismatchError(
                f"this database's own incarnation marker does not match the offboarding "
                f"decision's bound identity for tenant {tenant_id!r}"
            )
        if self.offboarding_not_fenced:
            raise TenantOffboardingNotFencedError(
                f"deployment is not currently FENCED at the bound generation for tenant "
                f"{tenant_id!r}"
            )
        if self.offboarding_purge_incomplete:
            raise TenantOffboardingPurgeIncompleteError(
                f"live footprint for tenant {tenant_id!r} is not empty after purge"
            )
        self.offboarded_purge_commands.add(command_id)
        return TenantOffboardingReceipt(
            tenant_id=tenant_id,
            deployment_id="dep-1",
            command_id=command_id,
            state="LIVE_PURGED",
            reported_at=datetime.now(timezone.utc),
            authority_revision=1,
            deployment_generation=1,
            evidence_ids=("ev-1",),
            database_incarnation_id="incarnation-1",
        )

    async def get_reliability_event(
        self, tenant: TenantContext, evaluation_id: str
    ) -> ReliabilityEvent | None:
        if self.fail_next:
            self.fail_next = False
            raise StorageUnavailableError("simulated storage outage")
        for event in self._events.values():
            if event.tenant_id != tenant.tenant_id or event.evaluation_id != evaluation_id:
                continue
            if not tenant.authorizes(event.project_id, event.application_id):
                return None
            return event
        return None

    def _scoped(self, tenant: TenantContext) -> list[ReliabilityEvent]:
        return [
            event
            for event in self._events.values()
            if event.tenant_id == tenant.tenant_id
            and tenant.authorizes(event.project_id, event.application_id)
        ]

    async def list_reliability_events(
        self,
        tenant: TenantContext,
        *,
        since: datetime,
        until: datetime,
        limit: int,
        after: tuple[datetime, str] | None = None,
    ) -> EventPage:
        """Applies the same half-open event-time window, scope and keyset
        semantics the real Postgres backend does -- this fake is faithful
        enough to actually exercise the route's window/cursor-binding
        logic; `tests/conformance/test_reliability_events_query.py`
        separately proves the real backend matches it."""
        if self.fail_next:
            self.fail_next = False
            raise StorageUnavailableError("simulated storage outage")
        matches = [e for e in self._scoped(tenant) if since <= _occurred_at(e) < until]
        matches.sort(key=lambda e: (_occurred_at(e), e.event_id), reverse=True)
        if after is not None:
            matches = [e for e in matches if (_occurred_at(e), e.event_id) < after]
        page = matches[:limit]
        next_position = (
            (_occurred_at(page[-1]), page[-1].event_id) if len(matches) > limit else None
        )
        return EventPage(items=page, next_position=next_position)

    async def aggregate_reliability_events(
        self, tenant: TenantContext, *, since: datetime, until: datetime
    ) -> list[CalibrationClassAggregate]:
        """Same half-open event-time window as `list_reliability_events`."""
        if self.fail_next:
            self.fail_next = False
            raise StorageUnavailableError("simulated storage outage")
        by_class: dict[str, list[ReliabilityEvent]] = {}
        for event in self._scoped(tenant):
            if not (since <= _occurred_at(event) < until):
                continue
            by_class.setdefault(event.calibration_class, []).append(event)
        aggregates: list[CalibrationClassAggregate] = []
        for calibration_class, events in sorted(by_class.items()):
            measured = [e for e in events if e.usage_summary.cost.status == "MEASURED"]
            buckets: dict[tuple[str, str | None], dict[str, float | int]] = {}
            for event in measured:
                cost = event.usage_summary.cost
                key = (cost.currency or "?", cost.pricing_version)
                bucket = buckets.setdefault(key, {"amount": 0.0, "measured_count": 0})
                bucket["amount"] = bucket["amount"] + (cost.amount or 0.0)
                bucket["measured_count"] = int(bucket["measured_count"]) + 1
            cost_buckets = [
                CostBucket(
                    currency=currency,
                    pricing_version=pricing_version,
                    amount=float(bucket["amount"]),
                    measured_count=int(bucket["measured_count"]),
                )
                for (currency, pricing_version), bucket in sorted(
                    buckets.items(), key=lambda item: (item[0][0], item[0][1] or "")
                )
            ]
            unavailable = len(events) - len(measured)
            aggregates.append(
                CalibrationClassAggregate(
                    calibration_class=calibration_class,
                    count=len(events),
                    cost_buckets=cost_buckets,
                    cost_unavailable_count=unavailable,
                    cost_coverage_complete=unavailable == 0,
                    scores=[],
                )
            )
        return aggregates


def _seed(store: FakeTelemetryStore, event: ReliabilityEvent) -> None:
    asyncio.run(store.record_reliability_event(event))


@pytest.fixture
def store() -> FakeTelemetryStore:
    return FakeTelemetryStore()


@pytest.fixture
def client(store: FakeTelemetryStore) -> TestClient:
    app.dependency_overrides[get_telemetry_store] = lambda: store
    app.dependency_overrides[get_storage_readiness] = lambda: True
    app.dependency_overrides[get_settings] = lambda: _test_settings()
    try:
        yield TestClient(app)
    finally:
        app.dependency_overrides.clear()


def _test_settings() -> Settings:
    settings = Settings.__new__(Settings)
    settings.tenant_store = TenantCredentialStore(
        {
            TENANT_ONE_KEY: TenantContext(tenant_id="tenant-one"),
            TENANT_ONE_SCOPED_KEY: TenantContext(tenant_id="tenant-one", project_id="proj-a"),
            TENANT_TWO_KEY: TenantContext(tenant_id="tenant-two"),
            "app-scoped-key": TenantContext(
                tenant_id="tenant-one", project_id="proj-a", application_id="app-a"
            ),
        }
    )
    settings.database_url = None
    settings.query_cursor_secret = "test-cursor-secret"
    settings.admin_token = ADMIN_TOKEN
    settings.log_retirement_operator_store = OperatorCredentialStore(
        {
            LOG_RETIREMENT_OPERATOR_TOKEN: OperatorContext(
                operator_id="test-log-retirement-operator",
                permissions=frozenset({OperatorPermission.LOG_RETIREMENT}),
                allowed_deployment_ids=None,
                allowed_tenant_ids=None,
                log_retirement_scopes=frozenset({("tenant-one", "p1", "a1")}),
            )
        }
    )
    settings.tenant_admin_operator_store = OperatorCredentialStore(
        {
            TENANT_ADMIN_OPERATOR_TOKEN: OperatorContext(
                operator_id="test-tenant-admin-operator",
                permissions=frozenset({OperatorPermission.TENANT_ADMIN}),
                allowed_deployment_ids=None,
                allowed_tenant_ids=None,
            ),
            # A token recognized by this SAME pool but lacking the
            # TENANT_ADMIN permission -- distinct from an unrecognized
            # token (401); this one authenticates but is forbidden (403).
            WRONG_PERMISSION_TENANT_ADMIN_POOL_TOKEN: OperatorContext(
                operator_id="test-wrong-permission-operator",
                permissions=frozenset({OperatorPermission.DEPLOYMENT_LIFECYCLE}),
                allowed_deployment_ids=None,
                allowed_tenant_ids=None,
            ),
        }
    )
    return settings


def _auth(token: str | None) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"} if token else {}


def _get(client: TestClient, evaluation_id: str, token: str | None) -> httpx.Response:
    return client.get(f"/v0.1/ai/evaluations/{evaluation_id}", headers=_auth(token))


def _get_trace(client: TestClient, trace_id: str, token: str | None) -> httpx.Response:
    return client.get(f"/v0.1/ai/traces/{trace_id}", headers=_auth(token))


def _make_trace(
    *,
    tenant_id: str = "tenant-one",
    trace_id: str = "0123456789abcdef0123456789abcdef",
    project_id: str | None = None,
    application_id: str | None = None,
) -> AITrace:
    return AITrace(
        tenant_id=tenant_id,
        project_id=project_id,
        application_id=application_id,
        trace_id=trace_id,
        evaluation_state="NOT_EVALUATED",
    )


class TestAuth:
    def test_missing_auth_is_rejected(self, client: TestClient) -> None:
        response = _get(client, "eval-1", token=None)
        assert response.status_code == 401
        assert response.json()["error"]["code"] == "UNAUTHENTICATED"

    def test_wrong_key_is_rejected(self, client: TestClient) -> None:
        response = _get(client, "eval-1", token="wrong-key")
        assert response.status_code == 401


class TestEvaluationLookup:
    def test_owning_tenant_can_read_its_own_evaluation(
        self, client: TestClient, store: FakeTelemetryStore
    ) -> None:
        _seed(store, make_event(tenant_id="tenant-one", evaluation_id="eval-1"))
        response = _get(client, "eval-1", token=TENANT_ONE_KEY)
        assert response.status_code == 200
        body = response.json()
        assert body["evaluation_id"] == "eval-1"
        assert body["tenant_id"] == "tenant-one"

    def test_missing_evaluation_is_not_found(self, client: TestClient) -> None:
        response = _get(client, "no-such-eval", token=TENANT_ONE_KEY)
        assert response.status_code == 404
        assert response.json()["error"]["code"] == "NOT_FOUND"

    def test_a_different_tenants_key_cannot_read_it_and_gets_the_same_not_found(
        self, client: TestClient, store: FakeTelemetryStore
    ) -> None:
        """CONTRACTS.md/docs/storage-query.md: inaccessible IDs return 404,
        never a status that would confirm the id exists under another
        tenant."""
        _seed(store, make_event(tenant_id="tenant-one", evaluation_id="eval-1"))
        response = _get(client, "eval-1", token=TENANT_TWO_KEY)
        assert response.status_code == 404
        assert response.json()["error"]["code"] == "NOT_FOUND"

    def test_a_project_scoped_key_cannot_read_a_different_projects_evaluation(
        self, client: TestClient, store: FakeTelemetryStore
    ) -> None:
        _seed(
            store,
            make_event(tenant_id="tenant-one", evaluation_id="eval-1", project_id="proj-b"),
        )
        response = _get(client, "eval-1", token=TENANT_ONE_SCOPED_KEY)
        assert response.status_code == 404

    def test_a_project_scoped_key_can_read_its_own_projects_evaluation(
        self, client: TestClient, store: FakeTelemetryStore
    ) -> None:
        _seed(
            store,
            make_event(tenant_id="tenant-one", evaluation_id="eval-1", project_id="proj-a"),
        )
        response = _get(client, "eval-1", token=TENANT_ONE_SCOPED_KEY)
        assert response.status_code == 200


class TestGetTrace:
    """ADR-021's trace-detail route, scoped identically to
    `TestEvaluationLookup` above -- missing/cross-tenant/out-of-scope
    traces all return the same 404, never a status that would confirm the
    id exists under another tenant."""

    TRACE_ID = "0123456789abcdef0123456789abcdef"

    def test_missing_auth_is_rejected(self, client: TestClient) -> None:
        response = _get_trace(client, self.TRACE_ID, token=None)
        assert response.status_code == 401

    def test_owning_tenant_can_read_its_own_trace(
        self, client: TestClient, store: FakeTelemetryStore
    ) -> None:
        store.seed_trace(_make_trace(trace_id=self.TRACE_ID))
        response = _get_trace(client, self.TRACE_ID, token=TENANT_ONE_KEY)
        assert response.status_code == 200
        body = response.json()
        assert body["trace_id"] == self.TRACE_ID
        assert body["tenant_id"] == "tenant-one"
        assert body["evaluation_state"] == "NOT_EVALUATED"

    def test_missing_trace_is_not_found(self, client: TestClient) -> None:
        response = _get_trace(client, "no-such-trace", token=TENANT_ONE_KEY)
        assert response.status_code == 404
        assert response.json()["error"]["code"] == "NOT_FOUND"

    def test_a_different_tenants_key_cannot_read_it_and_gets_the_same_not_found(
        self, client: TestClient, store: FakeTelemetryStore
    ) -> None:
        store.seed_trace(_make_trace(trace_id=self.TRACE_ID))
        response = _get_trace(client, self.TRACE_ID, token=TENANT_TWO_KEY)
        assert response.status_code == 404
        assert response.json()["error"]["code"] == "NOT_FOUND"

    def test_a_project_scoped_key_cannot_read_a_different_projects_trace(
        self, client: TestClient, store: FakeTelemetryStore
    ) -> None:
        store.seed_trace(_make_trace(trace_id=self.TRACE_ID, project_id="proj-b"))
        response = _get_trace(client, self.TRACE_ID, token=TENANT_ONE_SCOPED_KEY)
        assert response.status_code == 404

    def test_a_project_scoped_key_can_read_its_own_projects_trace(
        self, client: TestClient, store: FakeTelemetryStore
    ) -> None:
        store.seed_trace(_make_trace(trace_id=self.TRACE_ID, project_id="proj-a"))
        response = _get_trace(client, self.TRACE_ID, token=TENANT_ONE_SCOPED_KEY)
        assert response.status_code == 200

    def test_storage_failure_is_reported_as_dependency_unavailable(
        self, client: TestClient, store: FakeTelemetryStore
    ) -> None:
        store.fail_next = True
        response = _get_trace(client, self.TRACE_ID, token=TENANT_ONE_KEY)
        assert response.status_code == 503
        body = response.json()
        assert body["error"]["code"] == "DEPENDENCY_UNAVAILABLE"
        assert body["error"]["retryable"] is True


class TestStorageOutage:
    """G6 failure acceptance: "bounded storage-outage failures" -- a
    durable-store read failure must surface as a retryable 503, never an
    unhandled 500 (the same contract `tests/test_collector_ingress.py`'s
    `TestStorageOutage` already proves for the write path)."""

    def test_storage_failure_is_reported_as_dependency_unavailable(
        self, client: TestClient, store: FakeTelemetryStore
    ) -> None:
        store.fail_next = True
        response = _get(client, "eval-1", token=TENANT_ONE_KEY)
        assert response.status_code == 503
        body = response.json()
        assert body["error"]["code"] == "DEPENDENCY_UNAVAILABLE"
        assert body["error"]["retryable"] is True


@pytest.mark.parametrize("application_id, expected", [("app-a", 200), ("app-b", 404)])
def test_application_scoped_credential(
    client: TestClient, store: FakeTelemetryStore, application_id: str, expected: int
) -> None:
    event = make_event(tenant_id="tenant-one", evaluation_id="app-eval", project_id="proj-a")
    _seed(store, event.model_copy(update={"application_id": application_id}))
    assert _get(client, "app-eval", token="app-scoped-key").status_code == expected


def _list(client: TestClient, token: str | None, **params: str) -> httpx.Response:
    return client.get("/v0.1/ai/evaluations", headers=_auth(token), params=params)


def _aggregates(client: TestClient, token: str | None, **params: str) -> httpx.Response:
    return client.get("/v0.1/ai/evaluations/aggregates", headers=_auth(token), params=params)


class TestListEvaluations:
    """OBS-07 stage-3 (2026-10-23): evaluation listing -- independent of
    ADR-021's span/trace work, per the explicit stage-3 scoping."""

    def test_missing_auth_is_rejected(self, client: TestClient) -> None:
        assert _list(client, token=None).status_code == 401

    def test_returns_the_documented_envelope_shape(
        self, client: TestClient, store: FakeTelemetryStore
    ) -> None:
        """LOW_LEVEL_IMPLEMENTATION.md: "list
        {schema_version,items,next_cursor,window,as_of}"."""
        _seed(store, make_event(tenant_id="tenant-one", event_id="e1", evaluation_id="eval-1"))
        response = _list(client, token=TENANT_ONE_KEY)
        assert response.status_code == 200
        body = response.json()
        assert body["schema_version"] == "0.1"
        assert "next_cursor" in body
        assert "since" in body["window"] and "until" in body["window"]
        assert "as_of" in body
        assert [item["event_id"] for item in body["items"]] == ["e1"]

    def test_scoped_revision_is_in_the_event_read_projection(
        self, client: TestClient, store: FakeTelemetryStore
    ) -> None:
        event = make_event(
            tenant_id="tenant-one",
            event_id="context-revision",
            evaluation_id="eval-context",
            project_id="proj-a",
            application_id="app-a",
            application_context_version="ctx-2026.11",
        )
        _seed(store, event)
        response = _list(client, token=TENANT_ONE_KEY)
        assert response.status_code == 200
        item = response.json()["items"][0]
        assert item["application_context_version"] == "ctx-2026.11"

    def test_cross_tenant_isolation(self, client: TestClient, store: FakeTelemetryStore) -> None:
        _seed(store, make_event(tenant_id="tenant-one", event_id="e1"))
        response = _list(client, token=TENANT_TWO_KEY)
        assert response.status_code == 200
        assert response.json()["items"] == []

    def test_rejects_limit_below_one(self, client: TestClient) -> None:
        response = _list(client, token=TENANT_ONE_KEY, limit="0")
        assert response.status_code == 400
        assert response.json()["error"]["code"] == "INVALID_ARGUMENT"

    def test_rejects_limit_above_max(self, client: TestClient) -> None:
        response = _list(client, token=TENANT_ONE_KEY, limit="201")
        assert response.status_code == 400

    def test_rejects_since_after_until(self, client: TestClient) -> None:
        response = _list(
            client,
            token=TENANT_ONE_KEY,
            since="2026-01-02T00:00:00Z",
            until="2026-01-01T00:00:00Z",
        )
        assert response.status_code == 400
        assert response.json()["error"]["code"] == "INVALID_ARGUMENT"

    def test_rejects_a_window_wider_than_the_bound(self, client: TestClient) -> None:
        response = _list(
            client,
            token=TENANT_ONE_KEY,
            since="2020-01-01T00:00:00Z",
            until="2026-01-01T00:00:00Z",
        )
        assert response.status_code == 400

    def test_rejects_an_unparseable_timestamp(self, client: TestClient) -> None:
        response = _list(client, token=TENANT_ONE_KEY, since="not-a-timestamp")
        assert response.status_code == 400

    def test_storage_failure_is_reported_as_dependency_unavailable(
        self, client: TestClient, store: FakeTelemetryStore
    ) -> None:
        store.fail_next = True
        response = _list(client, token=TENANT_ONE_KEY)
        assert response.status_code == 503
        assert response.json()["error"]["code"] == "DEPENDENCY_UNAVAILABLE"

    def test_response_echoes_resolved_filters(self, client: TestClient) -> None:
        response = _list(client, token=TENANT_ONE_KEY)
        assert response.json()["filters"] == {"project_id": None, "application_id": None}

    def test_unscoped_key_can_narrow_to_one_project(
        self, client: TestClient, store: FakeTelemetryStore
    ) -> None:
        _seed(store, make_event(tenant_id="tenant-one", event_id="e1", project_id="proj-a"))
        _seed(store, make_event(tenant_id="tenant-one", event_id="e2", project_id="proj-b"))
        response = _list(client, token=TENANT_ONE_KEY, project_id="proj-a")
        assert response.status_code == 200, response.text
        assert [item["event_id"] for item in response.json()["items"]] == ["e1"]
        assert response.json()["filters"] == {"project_id": "proj-a", "application_id": None}

    def test_scoped_key_requesting_a_different_project_is_forbidden(
        self, client: TestClient
    ) -> None:
        response = _list(client, token=TENANT_ONE_SCOPED_KEY, project_id="proj-b")
        assert response.status_code == 403
        assert response.json()["error"]["code"] == "FORBIDDEN"

    def test_cursor_pagination_does_not_skip_or_duplicate(
        self, client: TestClient, store: FakeTelemetryStore
    ) -> None:
        base = datetime.now(timezone.utc) - timedelta(hours=1)
        for i in range(5):
            _seed(
                store,
                make_event(
                    tenant_id="tenant-one",
                    event_id=f"e{i}",
                    occurred_at=(base + timedelta(minutes=i)).isoformat(),
                ),
            )
        seen: list[str] = []
        cursor: str | None = None
        for _ in range(10):  # bounded loop guard against an infinite-pagination bug
            params = {"limit": "2"} | ({"cursor": cursor} if cursor else {})
            response = _list(client, token=TENANT_ONE_KEY, **params)
            assert response.status_code == 200
            body = response.json()
            seen.extend(item["event_id"] for item in body["items"])
            cursor = body["next_cursor"]
            if cursor is None:
                break

        assert sorted(seen) == [f"e{i}" for i in range(5)]
        assert len(seen) == len(set(seen))

    def test_a_cursor_cannot_be_reused_under_a_different_tenant(
        self, client: TestClient, store: FakeTelemetryStore
    ) -> None:
        _seed(store, make_event(tenant_id="tenant-one", event_id="e1"))
        _seed(store, make_event(tenant_id="tenant-one", event_id="e2"))
        first_page = _list(client, token=TENANT_ONE_KEY, limit="1")
        cursor = first_page.json()["next_cursor"]
        assert cursor is not None

        response = _list(client, token=TENANT_TWO_KEY, cursor=cursor)
        assert response.status_code == 400
        assert response.json()["error"]["code"] == "INVALID_ARGUMENT"

    def test_a_cursor_cannot_be_reused_with_a_different_limit(
        self, client: TestClient, store: FakeTelemetryStore
    ) -> None:
        _seed(store, make_event(tenant_id="tenant-one", event_id="e1"))
        _seed(store, make_event(tenant_id="tenant-one", event_id="e2"))
        first_page = _list(client, token=TENANT_ONE_KEY, limit="1")
        cursor = first_page.json()["next_cursor"]
        assert cursor is not None

        response = _list(client, token=TENANT_ONE_KEY, cursor=cursor, limit="2")
        assert response.status_code == 400


class TestEvaluationAggregates:
    """OBS-07/14 stage-3 (2026-10-23): calibration-class-grouped aggregates
    over existing `ReliabilityEvent` data only."""

    def test_missing_auth_is_rejected(self, client: TestClient) -> None:
        assert _aggregates(client, token=None).status_code == 401

    def test_returns_the_documented_envelope_shape(
        self, client: TestClient, store: FakeTelemetryStore
    ) -> None:
        """LOW_LEVEL_IMPLEMENTATION.md: "aggregate
        {schema_version,window,as_of,filters,sample_count,metrics}" --
        every other response in this system carries schema_version; this
        route should not be the exception."""
        _seed(
            store,
            make_event(tenant_id="tenant-one", event_id="e1", calibration_class="class-a"),
        )
        response = _aggregates(client, token=TENANT_ONE_KEY)
        assert response.status_code == 200
        body = response.json()
        assert body["schema_version"] == "0.1"
        assert "since" in body["window"] and "until" in body["window"]
        assert "as_of" in body
        assert body["sample_count"] == 1
        assert body["metrics"]["calibration_classes"] == [
            {
                "calibration_class": "class-a",
                "count": 1,
                "cost_buckets": [],
                "cost_unavailable_count": 1,
                "cost_coverage_complete": False,
                "scores": [],
            }
        ]

    def test_cross_tenant_isolation(self, client: TestClient, store: FakeTelemetryStore) -> None:
        _seed(store, make_event(tenant_id="tenant-one", event_id="e1"))
        response = _aggregates(client, token=TENANT_TWO_KEY)
        assert response.status_code == 200
        body = response.json()
        assert body["metrics"]["calibration_classes"] == []
        assert body["sample_count"] == 0

    def test_rejects_since_after_until(self, client: TestClient) -> None:
        response = _aggregates(
            client,
            token=TENANT_ONE_KEY,
            since="2026-01-02T00:00:00Z",
            until="2026-01-01T00:00:00Z",
        )
        assert response.status_code == 400

    def test_storage_failure_is_reported_as_dependency_unavailable(
        self, client: TestClient, store: FakeTelemetryStore
    ) -> None:
        store.fail_next = True
        response = _aggregates(client, token=TENANT_ONE_KEY)
        assert response.status_code == 503
        assert response.json()["error"]["code"] == "DEPENDENCY_UNAVAILABLE"

    def test_scoped_key_requesting_a_different_application_is_forbidden(
        self, client: TestClient
    ) -> None:
        response = _aggregates(client, token="app-scoped-key", application_id="app-b")
        assert response.status_code == 403
        assert response.json()["error"]["code"] == "FORBIDDEN"

    def test_the_aggregates_path_segment_does_not_collide_with_evaluation_lookup(
        self, client: TestClient, store: FakeTelemetryStore
    ) -> None:
        """A real routing-order regression: `/v0.1/ai/evaluations/aggregates`
        must not be captured as `GET /v0.1/ai/evaluations/{evaluation_id}`
        with `evaluation_id="aggregates"`."""
        response = _aggregates(client, token=TENANT_ONE_KEY)
        assert response.status_code == 200
        assert "metrics" in response.json()
        assert "evaluation_id" not in response.json()


def _delete_retention(
    client: TestClient,
    *,
    token: str | None,
    tenant_id: str = "tenant-one",
    before: str = "2030-01-01T00:00:00Z",
    project_id: str | None = None,
    application_id: str | None = None,
) -> httpx.Response:
    body: dict[str, str] = {"tenant_id": tenant_id, "before": before}
    if project_id is not None:
        body["project_id"] = project_id
    if application_id is not None:
        body["application_id"] = application_id
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    return client.post("/v0.1/admin/retention/delete", json=body, headers=headers)


class TestRetentionDelete:
    """G6_FINAL_REVIEW_2026-10-24.md: `delete_reliability_events` had no
    caller at all (cron/admin endpoint/worker tick was "an explicit,
    unbuilt next decision, not a silent gap"). An admin-authenticated HTTP
    endpoint, per explicit project-owner direction 2026-10-25."""

    def test_missing_admin_token_is_rejected(self, client: TestClient) -> None:
        response = _delete_retention(client, token=None)
        assert response.status_code == 401
        assert response.json()["error"]["code"] == "UNAUTHENTICATED"

    def test_wrong_admin_token_is_rejected(self, client: TestClient) -> None:
        response = _delete_retention(client, token="not-the-admin-token")
        assert response.status_code == 401

    def test_a_tenant_api_key_does_not_authenticate_as_admin(self, client: TestClient) -> None:
        """The admin token is a separate credential, never interchangeable
        with a per-tenant API key -- the two authenticate different
        things (an operator vs. a tenant)."""
        response = _delete_retention(client, token=TENANT_ONE_KEY)
        assert response.status_code == 401

    def test_deletes_events_before_the_given_cutoff(
        self, client: TestClient, store: FakeTelemetryStore
    ) -> None:
        old_event = make_event(
            event_id="old",
            tenant_id="tenant-one",
            occurred_at="2020-01-01T00:00:00Z",
        )
        new_event = make_event(
            event_id="new",
            tenant_id="tenant-one",
            occurred_at="2029-06-01T00:00:00Z",
        )
        _seed(store, old_event)
        _seed(store, new_event)

        response = _delete_retention(
            client, token=ADMIN_TOKEN, tenant_id="tenant-one", before="2025-01-01T00:00:00Z"
        )
        assert response.status_code == 200
        assert response.json() == {"schema_version": "0.1", "deleted_count": 1}
        assert ("tenant-one", "new") in store._events
        assert ("tenant-one", "old") not in store._events

    def test_a_malformed_before_timestamp_is_rejected(self, client: TestClient) -> None:
        response = _delete_retention(client, token=ADMIN_TOKEN, before="not-a-timestamp")
        assert response.status_code == 400
        assert response.json()["error"]["code"] == "INVALID_ARGUMENT"

    def test_storage_outage_is_reported_as_dependency_unavailable(
        self, client: TestClient, store: FakeTelemetryStore
    ) -> None:
        store.fail_next = True
        response = _delete_retention(client, token=ADMIN_TOKEN)
        assert response.status_code == 503
        assert response.json()["error"]["code"] == "DEPENDENCY_UNAVAILABLE"


def _cleanup_digests(
    client: TestClient,
    *,
    token: str | None,
    before: str | None = None,
    limit: int | None = None,
) -> httpx.Response:
    body: dict[str, str | int] = {}
    if before is not None:
        body["before"] = before
    if limit is not None:
        body["limit"] = limit
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    return client.post("/v0.1/admin/log-ingestion/cleanup-digests", json=body, headers=headers)


class TestLogBatchDigestCleanup:
    """ADR-025 Phase 2 independent review follow-up (2026-11-23):
    `delete_expired_log_batch_digests` had no caller at all -- an
    admin-authenticated HTTP endpoint, mirroring `TestRetentionDelete`
    above exactly."""

    def test_missing_admin_token_is_rejected(self, client: TestClient) -> None:
        response = _cleanup_digests(client, token=None)
        assert response.status_code == 401

    def test_a_tenant_api_key_does_not_authenticate_as_admin(self, client: TestClient) -> None:
        response = _cleanup_digests(client, token=TENANT_ONE_KEY)
        assert response.status_code == 401

    def test_returns_the_deleted_count(self, client: TestClient, store: FakeTelemetryStore) -> None:
        store.expired_digest_count = 3
        response = _cleanup_digests(client, token=ADMIN_TOKEN)
        assert response.status_code == 200
        assert response.json() == {"schema_version": "0.1", "deleted_count": 3}

    def test_respects_a_caller_supplied_limit(
        self, client: TestClient, store: FakeTelemetryStore
    ) -> None:
        store.expired_digest_count = 10
        response = _cleanup_digests(client, token=ADMIN_TOKEN, limit=2)
        assert response.status_code == 200
        assert response.json()["deleted_count"] == 2

    def test_a_malformed_before_timestamp_is_rejected(self, client: TestClient) -> None:
        response = _cleanup_digests(client, token=ADMIN_TOKEN, before="not-a-timestamp")
        assert response.status_code == 400
        assert response.json()["error"]["code"] == "INVALID_ARGUMENT"

    @pytest.mark.parametrize("bad_limit", [-1, 0, 1_000_000_000])
    def test_rejects_a_limit_outside_the_allowed_range(
        self, client: TestClient, bad_limit: int
    ) -> None:
        """Independent review follow-up #2 (2026-11-23): `limit=-1`/`0`/
        an unbounded value must be rejected by pydantic's own `Field`
        constraints before this request body is even accepted -- never
        passed through to the store unvalidated."""
        response = _cleanup_digests(client, token=ADMIN_TOKEN, limit=bad_limit)
        assert response.status_code == 422

    def test_storage_outage_is_reported_as_dependency_unavailable(
        self, client: TestClient, store: FakeTelemetryStore
    ) -> None:
        store.fail_next = True
        response = _cleanup_digests(client, token=ADMIN_TOKEN)
        assert response.status_code == 503
        assert response.json()["error"]["code"] == "DEPENDENCY_UNAVAILABLE"


def _resolve_targets(
    client: TestClient,
    *,
    token: str | None,
    tenant_id: str = "tenant-one",
    log_ids: list[str] | None = None,
    before: str | None = None,
    operator_token: str | None = LOG_RETIREMENT_OPERATOR_TOKEN,
) -> httpx.Response:
    body: dict[str, object] = {"tenant_id": tenant_id}
    if log_ids is not None:
        body["log_ids"] = log_ids
    if before is not None:
        body["before"] = before
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    if operator_token:
        headers["X-Operator-Authorization"] = f"Bearer {operator_token}"
    return client.post(
        "/v0.1/admin/log-lifecycle/resolve-retirement-targets", json=body, headers=headers
    )


class TestResolveRetirementTargets:
    """ADR-025 Phase 3 Slice A."""

    def test_missing_admin_token_is_rejected(self, client: TestClient) -> None:
        response = _resolve_targets(client, token=None, log_ids=["log-1"])
        assert response.status_code == 401

    def test_missing_operator_token_is_rejected(self, client: TestClient) -> None:
        response = _resolve_targets(
            client, token=ADMIN_TOKEN, log_ids=["log-1"], operator_token=None
        )
        assert response.status_code == 401

    def test_resolved_target_outside_operator_scope_is_omitted_not_disclosed(
        self, client: TestClient, store: FakeTelemetryStore
    ) -> None:
        """Independent review follow-up (2026-11-24): resolution must
        not expose an identity outside the operator's granted
        `(tenant, project, application)` scope -- and an out-of-scope
        but EXISTING target must behave exactly like a nonexistent one
        (plain 200, empty results), never a 403 that discloses its real
        stored `project_id`/`application_id`."""
        store.resolved_targets = LogRetirementTargetSet(
            targets=(
                LogRetirementTarget(
                    project_id="other-project",
                    application_id="other-app",
                    log_id="log-1",
                    retirement_key_id="k1",
                    retirement_hmac="a" * 64,
                ),
            ),
            root_log_ids=frozenset({"log-1"}),
        )
        response = _resolve_targets(client, token=ADMIN_TOKEN, log_ids=["log-1"])
        assert response.status_code == 200
        body = response.json()
        assert body["targets"] == []
        assert body["root_log_ids"] == []

    def test_neither_log_ids_nor_before_is_rejected(self, client: TestClient) -> None:
        response = _resolve_targets(client, token=ADMIN_TOKEN)
        assert response.status_code == 400
        assert response.json()["error"]["code"] == "INVALID_ARGUMENT"

    def test_both_log_ids_and_before_is_rejected(self, client: TestClient) -> None:
        response = _resolve_targets(
            client, token=ADMIN_TOKEN, log_ids=["log-1"], before="2026-01-01T00:00:00Z"
        )
        assert response.status_code == 400
        assert response.json()["error"]["code"] == "INVALID_ARGUMENT"

    def test_returns_the_resolved_targets(
        self, client: TestClient, store: FakeTelemetryStore
    ) -> None:
        store.resolved_targets = LogRetirementTargetSet(
            targets=(
                LogRetirementTarget(
                    project_id="p1",
                    application_id="a1",
                    log_id="log-1",
                    retirement_key_id="k1",
                    retirement_hmac="a" * 64,
                ),
            ),
            root_log_ids=frozenset({"log-1"}),
        )
        response = _resolve_targets(client, token=ADMIN_TOKEN, log_ids=["log-1"])
        assert response.status_code == 200
        body = response.json()
        assert body["root_log_ids"] == ["log-1"]
        assert body["targets"] == [
            {
                "project_id": "p1",
                "application_id": "a1",
                "log_id": "log-1",
                "retirement_key_id": "k1",
                "retirement_hmac": "a" * 64,
                # Round 7, finding 3: trusted resolution reports the rule
                # it derived; without it the operator workflow cannot
                # carry it to the authority.
                "match_rule": "EXACT",
            }
        ]

    def test_a_malformed_before_timestamp_is_rejected(self, client: TestClient) -> None:
        response = _resolve_targets(client, token=ADMIN_TOKEN, before="not-a-timestamp")
        assert response.status_code == 400
        assert response.json()["error"]["code"] == "INVALID_ARGUMENT"

    def test_storage_outage_is_reported_as_dependency_unavailable(
        self, client: TestClient, store: FakeTelemetryStore
    ) -> None:
        store.fail_next = True
        response = _resolve_targets(client, token=ADMIN_TOKEN, log_ids=["log-1"])
        assert response.status_code == 503
        assert response.json()["error"]["code"] == "DEPENDENCY_UNAVAILABLE"


def _apply_retirements(
    client: TestClient,
    *,
    token: str | None,
    tenant_id: str = "tenant-one",
    command_id: str = "cmd-apply-1",
    reason: str = "DELETE",
    targets: list[dict[str, str]] | None = None,
    operator_token: str | None = LOG_RETIREMENT_OPERATOR_TOKEN,
) -> httpx.Response:
    body = {
        "tenant_id": tenant_id,
        "command_id": command_id,
        "reason": reason,
        "targets": targets
        if targets is not None
        else [
            {
                "project_id": "p1",
                "application_id": "a1",
                "log_id": "log-1",
                "retirement_key_id": "k1",
                "retirement_hmac": "a" * 64,
            }
        ],
    }
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    if operator_token:
        headers["X-Operator-Authorization"] = f"Bearer {operator_token}"
    return client.post("/v0.1/admin/log-lifecycle/apply-retirements", json=body, headers=headers)


class TestApplyRetirements:
    """ADR-025 Phase 3 Slice A."""

    def test_missing_admin_token_is_rejected(self, client: TestClient) -> None:
        response = _apply_retirements(client, token=None)
        assert response.status_code == 401

    def test_missing_operator_token_is_rejected(self, client: TestClient) -> None:
        response = _apply_retirements(client, token=ADMIN_TOKEN, operator_token=None)
        assert response.status_code == 401

    def test_target_outside_operator_scope_is_forbidden(self, client: TestClient) -> None:
        response = _apply_retirements(
            client,
            token=ADMIN_TOKEN,
            targets=[
                {
                    "project_id": "other-project",
                    "application_id": "other-app",
                    "log_id": "log-1",
                    "retirement_key_id": "k1",
                    "retirement_hmac": "a" * 64,
                }
            ],
        )
        assert response.status_code == 403

    def test_applies_and_returns_the_tombstoned_count(self, client: TestClient) -> None:
        response = _apply_retirements(client, token=ADMIN_TOKEN)
        assert response.status_code == 200
        assert response.json()["tombstoned_count"] == 1

    def test_replaying_the_same_command_id_is_a_no_op(self, client: TestClient) -> None:
        first = _apply_retirements(client, token=ADMIN_TOKEN, command_id="cmd-apply-replay")
        second = _apply_retirements(client, token=ADMIN_TOKEN, command_id="cmd-apply-replay")
        assert first.json()["tombstoned_count"] == 1
        assert second.json()["tombstoned_count"] == 0

    def test_storage_outage_is_reported_as_dependency_unavailable(
        self, client: TestClient, store: FakeTelemetryStore
    ) -> None:
        store.fail_next = True
        response = _apply_retirements(client, token=ADMIN_TOKEN)
        assert response.status_code == 503
        assert response.json()["error"]["code"] == "DEPENDENCY_UNAVAILABLE"


def _offboard_purge(
    client: TestClient,
    *,
    token: str | None,
    tenant_id: str = "tenant-one",
    command_id: str = "cmd-offboard-1",
    operator_token: str | None = TENANT_ADMIN_OPERATOR_TOKEN,
) -> httpx.Response:
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    if operator_token:
        headers["X-Operator-Authorization"] = f"Bearer {operator_token}"
    return client.post(
        "/v0.1/admin/log-lifecycle/offboard-purge",
        json={"tenant_id": tenant_id, "command_id": command_id},
        headers=headers,
    )


class TestOffboardPurgeTenantRoute:
    """ADR-025 Phase 3 Slice C."""

    def test_missing_admin_token_is_rejected(self, client: TestClient) -> None:
        response = _offboard_purge(client, token=None)
        assert response.status_code == 401

    def test_missing_operator_token_is_rejected(self, client: TestClient) -> None:
        response = _offboard_purge(client, token=ADMIN_TOKEN, operator_token=None)
        assert response.status_code == 401

    def test_log_retirement_operator_token_is_not_accepted_here(self, client: TestClient) -> None:
        """A `LOG_RETIREMENT`-scoped token is a credential issued into a
        SEPARATE operator pool (`log_retirement_operator_store`) from
        the one this route checks (`tenant_admin_operator_store`) --
        "an operator trusted to delete specific log records is not
        automatically trusted to offboard a whole tenant." It is
        simply unrecognized here, the same as any other invalid token."""
        response = _offboard_purge(
            client, token=ADMIN_TOKEN, operator_token=LOG_RETIREMENT_OPERATOR_TOKEN
        )
        assert response.status_code == 401

    def test_an_operator_recognized_but_lacking_tenant_admin_is_forbidden(
        self, client: TestClient
    ) -> None:
        response = _offboard_purge(
            client,
            token=ADMIN_TOKEN,
            operator_token=WRONG_PERMISSION_TENANT_ADMIN_POOL_TOKEN,
        )
        assert response.status_code == 403

    def test_purges_and_returns_live_purged(
        self, client: TestClient, store: FakeTelemetryStore
    ) -> None:
        response = _offboard_purge(client, token=ADMIN_TOKEN)
        assert response.status_code == 200
        assert response.json()["state"] == "LIVE_PURGED"
        assert "cmd-offboard-1" in store.offboarded_purge_commands

    def test_response_conforms_to_the_published_receipt_schema(
        self, client: TestClient, store: FakeTelemetryStore
    ) -> None:
        """Independent review (2026-11-26, finding 4): "validate the
        wire responses for both durable decision and live purge" --
        this is the OTHER response the review named (the authority's
        own `begin_tenant_offboarding_route` being the first, covered
        in `tests/test_lifecycle_authority_app.py`). This route
        previously returned a non-conformant stub."""
        response = _offboard_purge(client, token=ADMIN_TOKEN)
        body = response.json()
        for field in (
            "schema_version",
            "tenant_id",
            "command_id",
            "deployment_id",
            "operation",
            "state",
            "reported_at",
            "authority_revision",
            "deployment_generation",
            "backup_cleanup_pending",
            "evidence_ids",
        ):
            assert field in body, f"missing required field {field!r}"
        assert body["operation"] == "OFFBOARD"
        assert body["state"] == "LIVE_PURGED"
        assert body["backup_cleanup_pending"] is True
        assert "error_code" not in body
        # Independent review (2026-11-26, Slice C follow-up finding 3):
        # `reported_at` must use the `Z` suffix the published
        # `Timestamp` pattern requires, not bare `.isoformat()`'s
        # `+00:00`.
        assert body["reported_at"].endswith("Z")
        assert "+00:00" not in body["reported_at"]

    def test_not_journaled_is_404(self, client: TestClient, store: FakeTelemetryStore) -> None:
        store.offboarding_not_journaled = True
        response = _offboard_purge(client, token=ADMIN_TOKEN)
        assert response.status_code == 404

    def test_identity_mismatch_is_409(self, client: TestClient, store: FakeTelemetryStore) -> None:
        """Independent review (2026-11-26, finding 1)."""
        store.offboarding_identity_mismatch = True
        response = _offboard_purge(client, token=ADMIN_TOKEN)
        assert response.status_code == 409

    def test_not_fenced_is_409(self, client: TestClient, store: FakeTelemetryStore) -> None:
        """Independent review (2026-11-26, finding 2)."""
        store.offboarding_not_fenced = True
        response = _offboard_purge(client, token=ADMIN_TOKEN)
        assert response.status_code == 409

    def test_purge_incomplete_is_409(self, client: TestClient, store: FakeTelemetryStore) -> None:
        store.offboarding_purge_incomplete = True
        response = _offboard_purge(client, token=ADMIN_TOKEN)
        assert response.status_code == 409

    def test_storage_outage_is_reported_as_dependency_unavailable(
        self, client: TestClient, store: FakeTelemetryStore
    ) -> None:
        store.fail_next = True
        response = _offboard_purge(client, token=ADMIN_TOKEN)
        assert response.status_code == 503
        assert response.json()["error"]["code"] == "DEPENDENCY_UNAVAILABLE"


class TestBackpressure:
    """G6_FINAL_REVIEW_2026-10-24.md's "per-tenant overload" gap: the query
    service had no concurrency cap at all, unlike the collector's ingress
    (`tests/test_collector_ingress.py::TestBackpressure`, mirrored here)."""

    def _saturate(self) -> ConcurrencyLimiter:
        original = app.state.concurrency_limiter
        app.state.concurrency_limiter = ConcurrencyLimiter(max_concurrent=1)
        entered = asyncio.run(app.state.concurrency_limiter.try_enter())
        assert entered is True
        return original

    def test_rejects_once_the_limit_is_reached(self, client: TestClient) -> None:
        original = self._saturate()
        try:
            response = _get(client, "no-such-eval", token=TENANT_ONE_KEY)
            assert response.status_code == 503
            assert response.json()["error"]["code"] == "DEPENDENCY_UNAVAILABLE"
        finally:
            app.state.concurrency_limiter = original

    def test_health_and_metrics_are_exempt_from_the_limit(self, client: TestClient) -> None:
        original = self._saturate()
        try:
            assert client.get("/health/live").status_code == 200
            assert client.get("/metrics").status_code == 200
        finally:
            app.state.concurrency_limiter = original

    def test_exit_frees_the_slot_for_the_next_request(self, client: TestClient) -> None:
        original = self._saturate()
        try:
            asyncio.run(app.state.concurrency_limiter.exit())
            response = _get(client, "no-such-eval", token=TENANT_ONE_KEY)
            assert response.status_code == 404
        finally:
            app.state.concurrency_limiter = original


class TestPerTenantConcurrency:
    """R5 (review-evidence/g6-coverage-review-2026-10-25): "one caller
    can consume the entire [global] cap and reject other tenants." A
    saturated tenant-one must be rejected while tenant-two is still
    admitted -- the global `TestBackpressure` cap above cannot
    distinguish them."""

    def _saturate_tenant_one(self) -> PerTenantConcurrencyLimiter:
        original = app.state.tenant_concurrency_limiter
        app.state.tenant_concurrency_limiter = PerTenantConcurrencyLimiter(
            max_concurrent_per_tenant=1
        )
        entered = asyncio.run(app.state.tenant_concurrency_limiter.try_enter("tenant-one"))
        assert entered is True
        return original

    def test_a_saturated_tenant_is_rejected(self, client: TestClient) -> None:
        original = self._saturate_tenant_one()
        try:
            response = _get(client, "no-such-eval", token=TENANT_ONE_KEY)
            assert response.status_code == 429
            assert response.json()["error"]["code"] == "RATE_LIMITED"
        finally:
            app.state.tenant_concurrency_limiter = original

    def test_a_different_tenant_is_still_admitted(self, client: TestClient) -> None:
        original = self._saturate_tenant_one()
        try:
            response = _get(client, "no-such-eval", token=TENANT_TWO_KEY)
            assert response.status_code == 404  # admitted; just no such evaluation
        finally:
            app.state.tenant_concurrency_limiter = original

    def test_exit_frees_the_tenants_own_slot(self, client: TestClient) -> None:
        original = self._saturate_tenant_one()
        try:
            asyncio.run(app.state.tenant_concurrency_limiter.exit("tenant-one"))
            response = _get(client, "no-such-eval", token=TENANT_ONE_KEY)
            assert response.status_code == 404
        finally:
            app.state.tenant_concurrency_limiter = original


class TestRequestDeadline:
    """R5: "neither [command_timeout nor pool_timeout] establishes an
    overall HTTP request deadline." A route whose own handling outlasts
    the deadline must fail bounded, not hang."""

    def test_a_slow_route_is_bounded_by_the_deadline(
        self, client: TestClient, store: FakeTelemetryStore
    ) -> None:
        original = app.state.request_deadline_seconds
        app.state.request_deadline_seconds = 0.05

        async def _slow_get_trace(tenant: TenantContext, trace_id: str) -> None:
            await asyncio.sleep(0.2)
            return None

        store.get_trace = _slow_get_trace  # type: ignore[method-assign]
        try:
            response = _get_trace(client, "0" * 32, token=TENANT_ONE_KEY)
            assert response.status_code == 503
            assert response.json()["error"]["code"] == "DEPENDENCY_UNAVAILABLE"
        finally:
            app.state.request_deadline_seconds = original

    async def test_the_deadline_actually_cancels_downstream_work(self) -> None:
        """F3 (review-evidence/g6-coverage-fix-review-2026-10-25):
        `TestClient`'s own synchronous wrapper does not surface whether
        the *handler itself* was cancelled, only that a 503 came back --
        the previous `@app.middleware("http")`-based deadline passed the
        test above while still letting the real handler run to
        completion in the background (`BaseHTTPMiddleware` runs it in a
        separate task `call_next`'s own `asyncio.wait_for` never
        touches). A real async ASGI client is what actually proves
        cancellation reached the handler, matching the review's own
        reproduction technique exactly."""
        completed = []

        class SlowStore:
            async def get_trace(self, tenant: TenantContext, trace_id: str) -> None:
                await asyncio.sleep(0.3)
                completed.append(True)
                return None

        prior_overrides = dict(app.dependency_overrides)
        app.dependency_overrides[authenticate] = lambda: TenantContext(tenant_id="deadline-tenant")
        app.dependency_overrides[get_telemetry_store] = lambda: SlowStore()
        original_deadline = app.state.request_deadline_seconds
        app.state.request_deadline_seconds = 0.03
        try:
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as async_client:
                start = time.monotonic()
                response = await async_client.get(f"/v0.1/ai/traces/{'0' * 32}")
                elapsed = time.monotonic() - start
            assert response.status_code == 503
            assert not completed, f"downstream completed after timeout; took {elapsed:.3f}s"
            assert elapsed < 0.2  # well under the handler's own 0.3s sleep
        finally:
            app.state.request_deadline_seconds = original_deadline
            app.dependency_overrides.clear()
            app.dependency_overrides.update(prior_overrides)


class TestMetrics:
    """OBS-11 stage-3: `operations.metrics.install_metrics`'s own logic is
    tested in `tests/test_metrics.py`; this only proves this app wires it."""

    def test_metrics_endpoint_exists(self, client: TestClient) -> None:
        response = client.get("/metrics")
        assert response.status_code == 200
        assert response.headers["content-type"].startswith("text/plain")

    def test_request_count_increases_for_a_known_route(self, client: TestClient) -> None:
        def _count(body: str) -> float:
            needles = [
                'route="/v0.1/ai/evaluations/{evaluation_id}"',
                'method="GET"',
                'status_code="404"',
            ]
            for line in body.splitlines():
                if line.startswith("obs_http_requests_total{") and all(n in line for n in needles):
                    return float(line.rsplit(" ", 1)[1])
            return 0.0

        before = _count(client.get("/metrics").text)
        _get(client, "no-such-eval", token=TENANT_ONE_KEY)
        after = _count(client.get("/metrics").text)
        assert after == before + 1
