"""ADR-024 Phase 5/6: the content-read relay route
(`GET /v0.1/ai/evaluations/{evaluation_id}/claims/{claim_id}/interaction-snapshot`).

HTTP layer only, against a **stubbed Reliability peer**
(`httpx.MockTransport`), not a second real Postgres-backed service -- this
route's own job is purely mechanical (forward the credential, map the
response uniformly), and `factlama-reliability`'s own test suite already
proves the real authorization/content/audit behavior behind that API. A
documented manual walkthrough against two real running services is this
ADR's acceptance evidence for the genuine end-to-end claim (see
ADR-024's own Phase 6 section).
"""

import httpx
from fastapi.testclient import TestClient

from operations.tenant_credentials import TenantCredentialStore
from query.api.app import app, get_reliability_http_client, get_storage_readiness
from query.api.settings import Settings, get_settings
from schemas.tenancy import TenantContext

TENANT_KEY = "tenant-interaction-snapshot-key"


def _test_settings(*, reliability_api_base_url: str | None = "http://reliability-test") -> Settings:
    settings = Settings.__new__(Settings)
    settings.tenant_store = TenantCredentialStore({TENANT_KEY: TenantContext(tenant_id="tenant-a")})
    settings.database_url = None
    settings.query_cursor_secret = "test-cursor-secret"
    settings.admin_token = None
    settings.reliability_api_base_url = reliability_api_base_url
    settings.reliability_api_timeout_seconds = 5.0
    return settings


def _client_with_transport(handler) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


def _auth(api_key: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {api_key}"}


class _ClientBuilder:
    """A small context manager (rather than a pytest fixture) since each
    test needs its own Reliability stub *and* its own settings -- a plain
    fixture would need both passed in anyway, so this keeps the override/
    teardown logic in one place without extra fixture indirection."""

    def __init__(self, reliability_client: httpx.AsyncClient, settings: Settings) -> None:
        self._reliability_client = reliability_client
        self._settings = settings

    def __enter__(self) -> TestClient:
        app.dependency_overrides[get_reliability_http_client] = lambda: self._reliability_client
        app.dependency_overrides[get_settings] = lambda: self._settings
        app.dependency_overrides[get_storage_readiness] = lambda: True
        return TestClient(app)

    def __exit__(self, *exc_info: object) -> None:
        app.dependency_overrides.clear()


def test_successful_relay_returns_content_verbatim() -> None:
    body = {"schema_version": "0.1", "claim_text_status": "PRESENT", "claim_text": "A claim."}

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/v0.1/verifications/eval-1/claims/c1/interaction-snapshot"
        assert request.headers.get("authorization") == f"Bearer {TENANT_KEY}"
        return httpx.Response(200, json=body)

    with _ClientBuilder(_client_with_transport(handler), _test_settings()) as client:
        response = client.get(
            "/v0.1/ai/evaluations/eval-1/claims/c1/interaction-snapshot", headers=_auth(TENANT_KEY)
        )
    assert response.status_code == 200
    assert response.json() == body


def test_successful_relay_sets_cache_control_no_store() -> None:
    """Review finding: this route builds a fresh `JSONResponse` rather than
    streaming Reliability's own headers through, so caching protection must
    be set here explicitly -- it cannot rely on Reliability's response
    headers (or a browser's own defaults) to prevent the content being
    cached."""
    body = {"schema_version": "0.1", "claim_text_status": "PRESENT", "claim_text": "A claim."}

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=body)

    with _ClientBuilder(_client_with_transport(handler), _test_settings()) as client:
        response = client.get(
            "/v0.1/ai/evaluations/eval-1/claims/c1/interaction-snapshot", headers=_auth(TENANT_KEY)
        )
    assert response.headers.get("cache-control") == "no-store"


def test_404_from_reliability_relays_as_the_same_uniform_not_found() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            404,
            json={
                "schema_version": "0.1",
                "error": {
                    "code": "NOT_FOUND",
                    "message": "not found",
                    "request_id": None,
                    "retryable": False,
                },
            },
        )

    with _ClientBuilder(_client_with_transport(handler), _test_settings()) as client:
        response = client.get(
            "/v0.1/ai/evaluations/eval-1/claims/c1/interaction-snapshot", headers=_auth(TENANT_KEY)
        )
    assert response.status_code == 404
    assert response.json()["error"]["code"] == "NOT_FOUND"


def test_503_from_reliability_relays_as_dependency_unavailable() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            503,
            json={
                "schema_version": "0.1",
                "error": {
                    "code": "DEPENDENCY_UNAVAILABLE",
                    "message": "content temporarily unavailable",
                    "request_id": None,
                    "retryable": True,
                },
            },
        )

    with _ClientBuilder(_client_with_transport(handler), _test_settings()) as client:
        response = client.get(
            "/v0.1/ai/evaluations/eval-1/claims/c1/interaction-snapshot", headers=_auth(TENANT_KEY)
        )
    assert response.status_code == 503
    assert response.json()["error"]["code"] == "DEPENDENCY_UNAVAILABLE"


def test_connection_failure_to_reliability_is_dependency_unavailable_not_a_crash() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection refused")

    with _ClientBuilder(_client_with_transport(handler), _test_settings()) as client:
        response = client.get(
            "/v0.1/ai/evaluations/eval-1/claims/c1/interaction-snapshot", headers=_auth(TENANT_KEY)
        )
    assert response.status_code == 503
    assert response.json()["error"]["code"] == "DEPENDENCY_UNAVAILABLE"


def test_unparseable_body_from_reliability_is_dependency_unavailable() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=b"not json")

    with _ClientBuilder(_client_with_transport(handler), _test_settings()) as client:
        response = client.get(
            "/v0.1/ai/evaluations/eval-1/claims/c1/interaction-snapshot", headers=_auth(TENANT_KEY)
        )
    assert response.status_code == 503
    assert response.json()["error"]["code"] == "DEPENDENCY_UNAVAILABLE"


def test_unconfigured_base_url_fails_closed_without_ever_calling_the_transport() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise AssertionError("must not be called when reliability_api_base_url is unset")

    with _ClientBuilder(
        _client_with_transport(handler), _test_settings(reliability_api_base_url=None)
    ) as client:
        response = client.get(
            "/v0.1/ai/evaluations/eval-1/claims/c1/interaction-snapshot", headers=_auth(TENANT_KEY)
        )
    assert response.status_code == 503
    assert response.json()["error"]["code"] == "DEPENDENCY_UNAVAILABLE"


def test_missing_credential_is_unauthenticated_before_any_relay_attempt() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise AssertionError("must not be called without a valid credential")

    with _ClientBuilder(_client_with_transport(handler), _test_settings()) as client:
        response = client.get("/v0.1/ai/evaluations/eval-1/claims/c1/interaction-snapshot")
    assert response.status_code == 401
