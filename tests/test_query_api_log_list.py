"""`POST /v0.1/ai/logs/list` -- `list_logs`'s HTTP layer (ADR-025 Phase 4
item 1), against the accepted `log_list_request.schema.json`/
`log_list_response.schema.json` contracts. Real storage filtering/
pagination correctness is proven against a live PostgreSQL by
`tests/conformance/test_log_list.py`; this file proves auth, the
omitted/null/value filter-binding discipline, envelope shape, cursor
round-tripping, and storage-outage passthrough -- the same split
`test_query_api_span_aggregates.py` already uses for the sibling
discovery route, including its own `enforce_log_lifecycle_admission`
no-op override (covered on its own in
`tests/test_query_api_log_lifecycle_admission.py`).
"""

from collections.abc import Iterator
from datetime import datetime, timedelta, timezone

import pytest
from fastapi.testclient import TestClient

from operations.tenant_credentials import TenantCredentialStore
from query.api.app import app, enforce_log_lifecycle_admission, get_telemetry_store
from query.api.cursor import encode_log_list_cursor
from query.api.settings import Settings, get_settings
from schemas.tenancy import TenantContext
from storage.aggregates import UNSET_LOG_FILTER, LogListItem, LogListPage
from storage.errors import StorageUnavailableError

TENANT_KEY = "tenant-log-list-key"
TENANT_KEY_SCOPED_TO_PROJECT_A = "tenant-log-list-key-scoped-to-proj-a"
NOW = datetime.now(timezone.utc)
CURSOR_SECRET = "test-cursor-secret"


def _item(log_id: str = "log-1", **overrides: object) -> LogListItem:
    base: dict[str, object] = {
        "log_id": log_id,
        "project_id": "proj-a",
        "application_id": "app-a",
        "effective_event_time": NOW,
        "service_namespace": None,
        "service_name": "checkout-api",
        "environment": "production",
        "trace_id": None,
        "span_id": None,
        "severity": "ERROR",
        "body_status": "NOT_CAPTURED",
    }
    base.update(overrides)
    return LogListItem(**base)  # type: ignore[arg-type]


class _FakeLogListStore:
    def __init__(self) -> None:
        self.fail_next = False
        self.page = LogListPage(items=(_item(),), next_position=None)
        self.last_call: dict[str, object] | None = None

    async def list_logs(
        self,
        tenant: TenantContext,
        *,
        since: datetime,
        until: datetime,
        limit: int,
        service_namespace: object = UNSET_LOG_FILTER,
        service_name: object = UNSET_LOG_FILTER,
        environment: object = UNSET_LOG_FILTER,
        after: tuple[datetime, str] | None = None,
    ) -> LogListPage:
        if self.fail_next:
            self.fail_next = False
            raise StorageUnavailableError("simulated storage outage")
        self.last_call = {
            "tenant": tenant,
            "since": since,
            "until": until,
            "limit": limit,
            "service_namespace": service_namespace,
            "service_name": service_name,
            "environment": environment,
            "after": after,
        }
        return self.page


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
    settings.query_cursor_secret = CURSOR_SECRET
    settings.admin_token = None
    return settings


@pytest.fixture
def store() -> _FakeLogListStore:
    return _FakeLogListStore()


@pytest.fixture
def client(store: _FakeLogListStore) -> Iterator[TestClient]:
    app.dependency_overrides[get_telemetry_store] = lambda: store
    app.dependency_overrides[get_settings] = lambda: _test_settings()
    app.dependency_overrides[enforce_log_lifecycle_admission] = lambda: None
    try:
        yield TestClient(app)
    finally:
        app.dependency_overrides.clear()


def _auth(token: str | None) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"} if token else {}


def _window(since: datetime = NOW - timedelta(hours=1), until: datetime = NOW) -> dict:
    return {"since": since.isoformat(), "until": until.isoformat()}


def _post(client: TestClient, body: dict, *, token: str | None = TENANT_KEY) -> object:
    return client.post("/v0.1/ai/logs/list", json=body, headers=_auth(token))


class TestLogListAuthAndEnvelope:
    def test_requires_authentication(self, client: TestClient) -> None:
        response = client.post("/v0.1/ai/logs/list", json={"window": _window()})
        assert response.status_code == 401

    def test_missing_window_is_a_validation_error(self, client: TestClient) -> None:
        response = _post(client, {})
        assert response.status_code == 422

    def test_returns_the_documented_envelope_shape(self, client: TestClient) -> None:
        response = _post(client, {"window": _window()})
        assert response.status_code == 200, response.text
        body = response.json()
        assert body["schema_version"] == "0.1"
        assert {"since", "until"} <= body["window"].keys()
        assert "next_cursor" in body
        assert body["items"] == [
            {
                "log_id": "log-1",
                "project_id": "proj-a",
                "application_id": "app-a",
                "effective_event_time": body["items"][0]["effective_event_time"],
                "service_namespace": None,
                "service_name": "checkout-api",
                "environment": "production",
                "severity": "ERROR",
                "body_status": "NOT_CAPTURED",
            }
        ]

    def test_required_null_fields_are_present_as_keys_not_omitted(
        self, client: TestClient, store: _FakeLogListStore
    ) -> None:
        store.page = LogListPage(
            items=(
                _item(
                    service_namespace=None,
                    service_name=None,
                    environment=None,
                    severity=None,
                    trace_id=None,
                    span_id=None,
                ),
            ),
            next_position=None,
        )
        body = _post(client, {"window": _window()}).json()
        item = body["items"][0]
        for key in ("service_namespace", "service_name", "environment", "severity"):
            assert key in item
            assert item[key] is None
        assert "trace_id" not in item
        assert "span_id" not in item

    def test_optional_identity_fields_are_included_when_present(
        self, client: TestClient, store: _FakeLogListStore
    ) -> None:
        store.page = LogListPage(
            items=(
                _item(
                    trace_id="0123456789abcdef0123456789abcdef",
                    span_id="0123456789abcdef",
                ),
            ),
            next_position=None,
        )
        item = _post(client, {"window": _window()}).json()["items"][0]
        assert item["trace_id"] == "0123456789abcdef0123456789abcdef"
        assert item["span_id"] == "0123456789abcdef"

    def test_storage_outage_is_a_bounded_503(
        self, client: TestClient, store: _FakeLogListStore
    ) -> None:
        store.fail_next = True
        response = _post(client, {"window": _window()})
        assert response.status_code == 503

    def test_window_reversed_is_400(self, client: TestClient) -> None:
        response = _post(
            client,
            {"window": {"since": NOW.isoformat(), "until": (NOW - timedelta(hours=1)).isoformat()}},
        )
        assert response.status_code == 400

    def test_window_exceeding_90_days_is_400(self, client: TestClient) -> None:
        response = _post(
            client,
            {"window": _window(since=NOW - timedelta(days=91), until=NOW)},
        )
        assert response.status_code == 400

    def test_limit_out_of_bounds_is_400(self, client: TestClient) -> None:
        response = _post(client, {"window": _window(), "limit": 500})
        assert response.status_code == 400

    def test_project_scope_narrows_but_never_widens(self, client: TestClient) -> None:
        response = _post(
            client,
            {"window": _window(), "project_id": "proj-b"},
            token=TENANT_KEY_SCOPED_TO_PROJECT_A,
        )
        assert response.status_code == 403


class TestLogListFilterThreeStateBinding:
    """The route's own reason for being `POST`: `model_fields_set` is
    what lets it tell "omitted" (`UNSET_LOG_FILTER`) apart from
    "explicit null" (`None`) apart from "an explicit value" (`str`)."""

    def test_an_omitted_filter_is_passed_through_as_unset(
        self, client: TestClient, store: _FakeLogListStore
    ) -> None:
        _post(client, {"window": _window()})
        assert store.last_call is not None
        assert store.last_call["service_name"] is UNSET_LOG_FILTER
        assert store.last_call["service_namespace"] is UNSET_LOG_FILTER
        assert store.last_call["environment"] is UNSET_LOG_FILTER

    def test_an_explicit_null_filter_is_passed_through_as_none(
        self, client: TestClient, store: _FakeLogListStore
    ) -> None:
        _post(client, {"window": _window(), "service_name": None})
        assert store.last_call is not None
        assert store.last_call["service_name"] is None

    def test_an_explicit_value_filter_is_passed_through_verbatim(
        self, client: TestClient, store: _FakeLogListStore
    ) -> None:
        _post(client, {"window": _window(), "service_name": "checkout"})
        assert store.last_call is not None
        assert store.last_call["service_name"] == "checkout"

    def test_all_three_filter_dimensions_are_independently_resolved(
        self, client: TestClient, store: _FakeLogListStore
    ) -> None:
        _post(
            client,
            {
                "window": _window(),
                "service_namespace": None,
                "service_name": "checkout",
                "environment": "production",
            },
        )
        assert store.last_call is not None
        assert store.last_call["service_namespace"] is None
        assert store.last_call["service_name"] == "checkout"
        assert store.last_call["environment"] == "production"

    def test_omitted_null_and_empty_string_are_three_distinct_requests(
        self, client: TestClient, store: _FakeLogListStore
    ) -> None:
        """Independent review (2026-11-26): "test omitted, null, and ''
        separately." A literal empty-string filter value must pass
        through verbatim, never collapsed with omission (UNSET_LOG_FILTER)
        or with an explicit null."""
        _post(client, {"window": _window()})
        assert store.last_call is not None
        assert store.last_call["service_name"] is UNSET_LOG_FILTER

        _post(client, {"window": _window(), "service_name": None})
        assert store.last_call["service_name"] is None

        _post(client, {"window": _window(), "service_name": ""})
        assert store.last_call["service_name"] == ""
        assert store.last_call["service_name"] is not None


class TestLogListCursorRoundTrip:
    def test_a_truncated_page_carries_a_next_cursor(
        self, client: TestClient, store: _FakeLogListStore
    ) -> None:
        store.page = LogListPage(items=(_item(),), next_position=(NOW, "log-1"))
        body = _post(client, {"window": _window()}).json()
        assert body["next_cursor"] is not None

    def test_a_complete_page_carries_no_next_cursor(self, client: TestClient) -> None:
        body = _post(client, {"window": _window()}).json()
        assert body["next_cursor"] is None

    def test_continuing_with_the_issued_cursor_reaches_the_bound_keyset_position(
        self, client: TestClient, store: _FakeLogListStore
    ) -> None:
        since_dt = NOW - timedelta(hours=1)
        until_dt = NOW
        store.page = LogListPage(items=(_item(),), next_position=(NOW, "log-1"))
        first = _post(
            client, {"window": {"since": since_dt.isoformat(), "until": until_dt.isoformat()}}
        ).json()
        cursor = first["next_cursor"]
        assert cursor is not None

        store.page = LogListPage(items=(_item(log_id="log-2"),), next_position=None)
        second = _post(
            client,
            {
                "window": {"since": since_dt.isoformat(), "until": until_dt.isoformat()},
                "cursor": cursor,
            },
        )
        assert second.status_code == 200, second.text
        assert store.last_call is not None
        assert store.last_call["after"] == (NOW, "log-1")

    def test_a_cursor_minted_under_one_filter_rejects_a_continuation_with_a_different_one(
        self, client: TestClient, store: _FakeLogListStore
    ) -> None:
        cursor = encode_log_list_cursor(
            secret=CURSOR_SECRET,
            tenant_id="tenant-a",
            project_id=None,
            application_id=None,
            filters={"service_name": "checkout"},
            since=NOW - timedelta(hours=1),
            until=NOW,
            limit=50,
            effective_event_time=NOW,
            log_id="log-1",
        )
        response = _post(
            client,
            {
                "window": _window(),
                "service_name": "billing",
                "cursor": cursor,
            },
        )
        assert response.status_code == 400

    def test_a_tampered_cursor_is_400(self, client: TestClient) -> None:
        response = _post(client, {"window": _window(), "cursor": "not-a-real-cursor"})
        assert response.status_code == 400
