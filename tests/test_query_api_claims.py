"""ADR-022 acceptance evidence 4: "Query responses distinguish zero,
unavailable and pending data."

HTTP layer only -- auth, envelope shape, the unavailable/zero distinction,
scope narrowing and storage-outage passthrough. Real storage correctness
(dedup, conflict rejection, tenant/project scoping) is proven against live
PostgreSQL by `tests/conformance/test_claim_summary_storage.py`.

A separate minimal fake rather than extending `tests/test_query_api.py`'s
`FakeTelemetryStore`, same reason `test_query_api_span_aggregates.py` keeps
its own: that double has no claim storage, and this file needs none of its
other machinery.
"""

from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

import httpx
import pytest
from fastapi.testclient import TestClient

from operations.tenant_credentials import TenantCredentialStore
from query.api.app import app, get_storage_readiness, get_telemetry_store
from query.api.settings import Settings, get_settings
from schemas.tenancy import TenantContext
from storage.aggregates import (
    ClaimFindingCounts,
    ClaimFindingListRow,
    ClaimFindingPage,
    ClaimFindingRow,
    EvaluationClaims,
)
from storage.errors import StorageUnavailableError

TENANT_KEY = "tenant-claims-key"
TENANT_KEY_SCOPED_TO_PROJECT_A = "tenant-claims-key-proj-a"


def _counts(
    *,
    supported: int = 0,
    unsupported: int = 0,
    contradicted: int = 0,
    insufficient: int = 0,
    total: int = 0,
    no_finding: int = 0,
    with_projection: int = 1,
    without_projection: int = 0,
) -> ClaimFindingCounts:
    return ClaimFindingCounts(
        supported_count=supported,
        unsupported_count=unsupported,
        contradicted_count=contradicted,
        insufficient_evidence_count=insufficient,
        total_claim_count=total,
        no_finding_count=no_finding,
        evaluations_with_projection=with_projection,
        evaluations_without_projection=without_projection,
    )


@dataclass
class _SeededClaimRow:
    """A fake-store row carries its own tenant/project/application scope,
    the same denormalization `evaluation_claims` itself uses (`storage/
    postgres/tables.py`), so `list_claim_findings` below can filter by
    scope without a second table to join against."""

    tenant_id: str
    project_id: str | None
    application_id: str | None
    row: ClaimFindingListRow


class _FakeClaimStore:
    def __init__(self) -> None:
        self.fail_next = False
        self.evaluation_claims: EvaluationClaims | None = EvaluationClaims(
            evaluation_id="eval-1",
            projection_available=True,
            total_claim_count=3,
            findings=[
                ClaimFindingRow(claim_id="c1", status="SUPPORTED", rationale_code="DIRECT_SUPPORT"),
                ClaimFindingRow(claim_id="c2", status="CONTRADICTED", rationale_code=None),
            ],
            counts=_counts(supported=1, contradicted=1, total=3, no_finding=1),
        )
        self.aggregate = _counts(supported=4, unsupported=2, contradicted=1, total=8, no_finding=1)
        self.claim_rows: list[_SeededClaimRow] = []

    async def get_evaluation_claims(
        self, tenant: TenantContext, evaluation_id: str
    ) -> EvaluationClaims | None:
        if self.fail_next:
            self.fail_next = False
            raise StorageUnavailableError("simulated storage outage")
        return self.evaluation_claims

    async def aggregate_claim_findings(
        self, tenant: TenantContext, *, since: datetime, until: datetime
    ) -> ClaimFindingCounts:
        if self.fail_next:
            self.fail_next = False
            raise StorageUnavailableError("simulated storage outage")
        return self.aggregate

    async def list_claim_findings(
        self,
        tenant: TenantContext,
        *,
        since: datetime,
        until: datetime,
        limit: int,
        after: tuple[datetime, str] | None = None,
    ) -> ClaimFindingPage:
        """A real (if in-memory) implementation, not a canned response --
        `list_claim_findings` is paginated, so this fake has to actually
        filter/sort/cut the way Postgres does for the pagination tests
        below (skip/duplicate, cursor-reuse rejection) to mean anything."""
        if self.fail_next:
            self.fail_next = False
            raise StorageUnavailableError("simulated storage outage")

        matching = [
            seeded.row
            for seeded in self.claim_rows
            if seeded.tenant_id == tenant.tenant_id
            and (tenant.project_id is None or seeded.project_id == tenant.project_id)
            and (tenant.application_id is None or seeded.application_id == tenant.application_id)
            and since <= seeded.row.received_at < until
        ]
        matching.sort(key=lambda row: (row.received_at, row.claim_id), reverse=True)
        if after is not None:
            matching = [row for row in matching if (row.received_at, row.claim_id) < after]

        page_rows = matching[: limit + 1]
        has_more = len(page_rows) > limit
        page_rows = page_rows[:limit]
        next_position = (
            (page_rows[-1].received_at, page_rows[-1].claim_id) if has_more and page_rows else None
        )
        return ClaimFindingPage(items=page_rows, next_position=next_position)


def _test_settings() -> Settings:
    settings = Settings.__new__(Settings)
    settings.tenant_store = TenantCredentialStore(
        {
            TENANT_KEY: TenantContext(tenant_id="tenant-a"),
            TENANT_KEY_SCOPED_TO_PROJECT_A: TenantContext(
                tenant_id="tenant-a", project_id="proj-a"
            ),
        }
    )
    settings.database_url = None
    settings.query_cursor_secret = "test-cursor-secret"
    settings.admin_token = None
    return settings


@pytest.fixture
def store() -> _FakeClaimStore:
    return _FakeClaimStore()


@pytest.fixture
def client(store: _FakeClaimStore) -> Iterator[TestClient]:
    app.dependency_overrides[get_telemetry_store] = lambda: store
    app.dependency_overrides[get_storage_readiness] = lambda: True
    app.dependency_overrides[get_settings] = lambda: _test_settings()
    try:
        yield TestClient(app)
    finally:
        app.dependency_overrides.clear()


def _auth(token: str | None) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"} if token else {}


def _seed_claim(
    store: _FakeClaimStore,
    *,
    tenant_id: str = "tenant-a",
    project_id: str | None = None,
    application_id: str | None = None,
    claim_id: str,
    evaluation_id: str = "eval-1",
    status: str = "UNSUPPORTED",
    rationale_code: str | None = "NO_SUPPORT",
    received_at: datetime | None = None,
) -> None:
    store.claim_rows.append(
        _SeededClaimRow(
            tenant_id=tenant_id,
            project_id=project_id,
            application_id=application_id,
            row=ClaimFindingListRow(
                claim_id=claim_id,
                evaluation_id=evaluation_id,
                status=status,
                rationale_code=rationale_code,
                received_at=received_at or datetime.now(timezone.utc),
            ),
        )
    )


def _list_claims(client: TestClient, token: str | None, **params: str) -> httpx.Response:
    return client.get("/v0.1/ai/claims", headers=_auth(token), params=params)


class TestEvaluationClaims:
    def test_requires_authentication(self, client: TestClient) -> None:
        assert client.get("/v0.1/ai/evaluations/eval-1/claims").status_code == 401

    def test_returns_claims_with_counts(self, client: TestClient) -> None:
        response = client.get("/v0.1/ai/evaluations/eval-1/claims", headers=_auth(TENANT_KEY))
        assert response.status_code == 200, response.text
        body = response.json()
        assert body["schema_version"] == "0.1"
        assert body["evaluation_id"] == "eval-1"
        assert body["claims"] == [
            {"claim_id": "c1", "status": "SUPPORTED", "rationale_code": "DIRECT_SUPPORT"},
            {"claim_id": "c2", "status": "CONTRADICTED", "rationale_code": None},
        ]
        metrics = body["metrics"]
        assert metrics["projection_available"] is True
        assert metrics["supported_count"] == 1
        assert metrics["contradicted_count"] == 1
        assert metrics["total_claim_count"] == 3
        assert metrics["no_finding_count"] == 1

    def test_response_carries_no_claim_text_field_at_all(self, client: TestClient) -> None:
        """ADR-022's privacy boundary at the read boundary: there is no
        field in this response that could carry claim text, a prompt, a
        response, evidence or free-form rationale."""
        body = client.get("/v0.1/ai/evaluations/eval-1/claims", headers=_auth(TENANT_KEY)).json()
        for claim in body["claims"]:
            assert set(claim) == {"claim_id", "status", "rationale_code"}

    def test_unavailable_projection_is_distinguishable_from_zero_claims(
        self, client: TestClient, store: _FakeClaimStore
    ) -> None:
        """Both responses carry `claims: []`; only `projection_available`
        separates "the producer published nothing" from "there were no
        claims". ADR-022 requires the two to stay distinct."""
        store.evaluation_claims = EvaluationClaims(
            evaluation_id="eval-none",
            projection_available=False,
            total_claim_count=0,
            findings=[],
            counts=_counts(with_projection=0, without_projection=1),
        )
        unavailable = client.get(
            "/v0.1/ai/evaluations/eval-none/claims", headers=_auth(TENANT_KEY)
        ).json()
        assert unavailable["claims"] == []
        assert unavailable["metrics"]["projection_available"] is False

        store.evaluation_claims = EvaluationClaims(
            evaluation_id="eval-zero",
            projection_available=True,
            total_claim_count=0,
            findings=[],
            counts=_counts(with_projection=1),
        )
        zero = client.get("/v0.1/ai/evaluations/eval-zero/claims", headers=_auth(TENANT_KEY)).json()
        assert zero["claims"] == []
        assert zero["metrics"]["projection_available"] is True

    def test_missing_or_inaccessible_evaluation_is_404(
        self, client: TestClient, store: _FakeClaimStore
    ) -> None:
        store.evaluation_claims = None
        response = client.get("/v0.1/ai/evaluations/nope/claims", headers=_auth(TENANT_KEY))
        assert response.status_code == 404
        assert response.json()["error"]["code"] == "NOT_FOUND"

    def test_storage_outage_returns_retryable_503(
        self, client: TestClient, store: _FakeClaimStore
    ) -> None:
        store.fail_next = True
        response = client.get("/v0.1/ai/evaluations/eval-1/claims", headers=_auth(TENANT_KEY))
        assert response.status_code == 503
        assert response.json()["error"]["retryable"] is True

    def test_claims_path_is_not_shadowed_by_the_evaluation_detail_route(
        self, client: TestClient
    ) -> None:
        """A real routing-order risk: `/v0.1/ai/evaluations/{evaluation_id}`
        must not swallow `/{evaluation_id}/claims`."""
        body = client.get("/v0.1/ai/evaluations/eval-1/claims", headers=_auth(TENANT_KEY)).json()
        assert "claims" in body
        assert "verdict" not in body


class TestClaimAggregates:
    def test_requires_authentication(self, client: TestClient) -> None:
        assert client.get("/v0.1/ai/claims/aggregates").status_code == 401

    def test_returns_the_documented_aggregate_envelope(self, client: TestClient) -> None:
        response = client.get("/v0.1/ai/claims/aggregates", headers=_auth(TENANT_KEY))
        assert response.status_code == 200, response.text
        body = response.json()
        assert body["schema_version"] == "0.1"
        assert {"since", "until"} <= body["window"].keys()
        assert "as_of" in body
        assert body["sample_count"] == 1
        metrics = body["metrics"]
        assert metrics["supported_count"] == 4
        assert metrics["unsupported_count"] == 2
        assert metrics["contradicted_count"] == 1
        assert metrics["no_finding_count"] == 1
        assert metrics["projection_available"] is True

    def test_reports_unavailable_rather_than_zero_findings(
        self, client: TestClient, store: _FakeClaimStore
    ) -> None:
        store.aggregate = _counts(with_projection=0, without_projection=5)
        metrics = client.get("/v0.1/ai/claims/aggregates", headers=_auth(TENANT_KEY)).json()[
            "metrics"
        ]
        assert metrics["projection_available"] is False
        assert metrics["supported_count"] == 0
        assert metrics["evaluations_without_projection"] == 5

    def test_echoes_resolved_scope_filters(self, client: TestClient) -> None:
        response = client.get(
            "/v0.1/ai/claims/aggregates",
            params={"project_id": "proj-a"},
            headers=_auth(TENANT_KEY),
        )
        assert response.status_code == 200, response.text
        assert response.json()["filters"] == {"project_id": "proj-a", "application_id": None}

    def test_scoped_key_cannot_widen_to_another_project(self, client: TestClient) -> None:
        response = client.get(
            "/v0.1/ai/claims/aggregates",
            params={"project_id": "proj-b"},
            headers=_auth(TENANT_KEY_SCOPED_TO_PROJECT_A),
        )
        assert response.status_code == 403
        assert response.json()["error"]["code"] == "FORBIDDEN"

    def test_storage_outage_returns_retryable_503(
        self, client: TestClient, store: _FakeClaimStore
    ) -> None:
        store.fail_next = True
        response = client.get("/v0.1/ai/claims/aggregates", headers=_auth(TENANT_KEY))
        assert response.status_code == 503
        assert response.json()["error"]["retryable"] is True


class TestListClaimFindings:
    """The windowed, cross-evaluation drill-down `/v0.1/ai/claims`:
    `/v0.1/ai/claims/aggregates`'s own counts, broken out one row per
    claim finding, so the Reliability page can show *which* claim is
    behind a count and link to its evaluation. `TestListEvaluations`'s
    own rigor (`tests/test_query_api.py`), adapted to this route's own
    cursor/window."""

    def test_requires_authentication(self, client: TestClient) -> None:
        assert _list_claims(client, token=None).status_code == 401

    def test_returns_the_documented_envelope_shape(
        self, client: TestClient, store: _FakeClaimStore
    ) -> None:
        _seed_claim(store, claim_id="c1", evaluation_id="eval-1", status="CONTRADICTED")
        response = _list_claims(client, token=TENANT_KEY)
        assert response.status_code == 200, response.text
        body = response.json()
        assert body["schema_version"] == "0.1"
        assert "next_cursor" in body
        assert "since" in body["window"] and "until" in body["window"]
        assert "as_of" in body
        assert body["items"] == [
            {
                "claim_id": "c1",
                "evaluation_id": "eval-1",
                "status": "CONTRADICTED",
                "rationale_code": "NO_SUPPORT",
            }
        ]

    def test_response_carries_no_claim_text_field_at_all(
        self, client: TestClient, store: _FakeClaimStore
    ) -> None:
        """ADR-022's privacy boundary at the read boundary, same check as
        the per-evaluation claims route."""
        _seed_claim(store, claim_id="c1")
        body = _list_claims(client, token=TENANT_KEY).json()
        for item in body["items"]:
            assert set(item) == {"claim_id", "evaluation_id", "status", "rationale_code"}

    def test_cross_tenant_isolation(self, client: TestClient, store: _FakeClaimStore) -> None:
        _seed_claim(store, tenant_id="tenant-other", claim_id="c1")
        response = _list_claims(client, token=TENANT_KEY)
        assert response.status_code == 200
        assert response.json()["items"] == []

    def test_rejects_limit_below_one(self, client: TestClient) -> None:
        response = _list_claims(client, token=TENANT_KEY, limit="0")
        assert response.status_code == 400
        assert response.json()["error"]["code"] == "INVALID_ARGUMENT"

    def test_rejects_limit_above_max(self, client: TestClient) -> None:
        response = _list_claims(client, token=TENANT_KEY, limit="201")
        assert response.status_code == 400

    def test_storage_outage_returns_retryable_503(
        self, client: TestClient, store: _FakeClaimStore
    ) -> None:
        store.fail_next = True
        response = _list_claims(client, token=TENANT_KEY)
        assert response.status_code == 503
        assert response.json()["error"]["code"] == "DEPENDENCY_UNAVAILABLE"

    def test_response_echoes_resolved_filters(self, client: TestClient) -> None:
        assert _list_claims(client, token=TENANT_KEY).json()["filters"] == {
            "project_id": None,
            "application_id": None,
        }

    def test_unscoped_key_can_narrow_to_one_project(
        self, client: TestClient, store: _FakeClaimStore
    ) -> None:
        _seed_claim(store, claim_id="c1", project_id="proj-a")
        _seed_claim(store, claim_id="c2", project_id="proj-b")
        response = _list_claims(client, token=TENANT_KEY, project_id="proj-a")
        assert response.status_code == 200, response.text
        assert [item["claim_id"] for item in response.json()["items"]] == ["c1"]

    def test_scoped_key_requesting_a_different_project_is_forbidden(
        self, client: TestClient
    ) -> None:
        response = _list_claims(client, token=TENANT_KEY_SCOPED_TO_PROJECT_A, project_id="proj-b")
        assert response.status_code == 403
        assert response.json()["error"]["code"] == "FORBIDDEN"

    def test_cursor_pagination_does_not_skip_or_duplicate(
        self, client: TestClient, store: _FakeClaimStore
    ) -> None:
        base = datetime.now(timezone.utc) - timedelta(hours=1)
        for i in range(5):
            _seed_claim(
                store,
                claim_id=f"c{i}",
                received_at=base + timedelta(minutes=i),
            )
        seen: list[str] = []
        cursor: str | None = None
        for _ in range(10):  # bounded loop guard against an infinite-pagination bug
            params = {"limit": "2"} | ({"cursor": cursor} if cursor else {})
            response = _list_claims(client, token=TENANT_KEY, **params)
            assert response.status_code == 200
            body = response.json()
            seen.extend(item["claim_id"] for item in body["items"])
            cursor = body["next_cursor"]
            if cursor is None:
                break

        assert sorted(seen) == [f"c{i}" for i in range(5)]
        assert len(seen) == len(set(seen))

    def test_a_cursor_cannot_be_reused_under_a_different_project_scope(
        self, client: TestClient, store: _FakeClaimStore
    ) -> None:
        _seed_claim(store, claim_id="c1")
        _seed_claim(store, claim_id="c2")
        first_page = _list_claims(client, token=TENANT_KEY, limit="1")
        cursor = first_page.json()["next_cursor"]
        assert cursor is not None

        response = _list_claims(client, token=TENANT_KEY_SCOPED_TO_PROJECT_A, cursor=cursor)
        assert response.status_code == 400
        assert response.json()["error"]["code"] == "INVALID_ARGUMENT"

    def test_a_cursor_cannot_be_reused_with_a_different_limit(
        self, client: TestClient, store: _FakeClaimStore
    ) -> None:
        _seed_claim(store, claim_id="c1")
        _seed_claim(store, claim_id="c2")
        first_page = _list_claims(client, token=TENANT_KEY, limit="1")
        cursor = first_page.json()["next_cursor"]
        assert cursor is not None

        response = _list_claims(client, token=TENANT_KEY, cursor=cursor, limit="2")
        assert response.status_code == 400

    def test_claims_path_is_not_shadowed_by_the_aggregates_route(
        self, client: TestClient, store: _FakeClaimStore
    ) -> None:
        """A real routing-order risk, this route's own equivalent of
        `TestEvaluationClaims::test_claims_path_is_not_shadowed_by_the_evaluation_detail_route`:
        `/v0.1/ai/claims` and `/v0.1/ai/claims/aggregates` must each reach
        their own handler."""
        _seed_claim(store, claim_id="c1")
        list_body = _list_claims(client, token=TENANT_KEY).json()
        assert "items" in list_body
        assert "metrics" not in list_body

        aggregates_body = client.get("/v0.1/ai/claims/aggregates", headers=_auth(TENANT_KEY)).json()
        assert "metrics" in aggregates_body
        assert "items" not in aggregates_body
