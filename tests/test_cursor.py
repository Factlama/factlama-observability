"""OBS-07 cursor binding (ADR-021, corrected 2026-10-24):
`query.api.cursor` in isolation. The route-level wiring (actual
pagination round-trip through the HTTP API) is proven in
`tests/test_query_api.py::TestListEvaluations`.
"""

from datetime import datetime, timedelta, timezone

import pytest

import query.api.cursor as cursor_module
from query.api.cursor import (
    CursorError,
    decode_cursor,
    decode_log_list_cursor,
    encode_cursor,
    encode_log_list_cursor,
)

SECRET = "test-secret"
SINCE = datetime(2026, 1, 1, tzinfo=timezone.utc)
UNTIL = datetime(2026, 1, 2, tzinfo=timezone.utc)
OCCURRED_AT = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)


def _encode(**overrides: object) -> str:
    kwargs: dict[str, object] = {
        "secret": SECRET,
        "tenant_id": "tenant-a",
        "project_id": None,
        "application_id": None,
        "since": SINCE,
        "until": UNTIL,
        "limit": 50,
        "occurred_at": OCCURRED_AT,
        "event_id": "event-1",
    }
    kwargs.update(overrides)
    return encode_cursor(**kwargs)  # type: ignore[arg-type]


def _decode(cursor: str, **overrides: object) -> tuple[datetime, datetime, int, datetime, str]:
    kwargs: dict[str, object] = {
        "secret": SECRET,
        "tenant_id": "tenant-a",
        "project_id": None,
        "application_id": None,
        "since": None,
        "until": None,
        "limit": None,
    }
    kwargs.update(overrides)
    return decode_cursor(cursor, **kwargs)  # type: ignore[arg-type]


def test_round_trip_returns_the_bound_values() -> None:
    cursor = _encode()
    since, until, limit, occurred_at, event_id = _decode(cursor)
    assert (since, until, limit, occurred_at, event_id) == (
        SINCE,
        UNTIL,
        50,
        OCCURRED_AT,
        "event-1",
    )


def test_a_tampered_cursor_is_rejected() -> None:
    cursor = _encode()
    tampered = cursor[:-4] + ("AAAA" if cursor[-4:] != "AAAA" else "BBBB")
    with pytest.raises(CursorError):
        _decode(tampered)


def test_garbage_input_is_rejected_not_crashed_on() -> None:
    with pytest.raises(CursorError):
        _decode("not-a-real-cursor-at-all")


def test_a_different_tenant_is_rejected() -> None:
    cursor = _encode(tenant_id="tenant-a")
    with pytest.raises(CursorError):
        _decode(cursor, tenant_id="tenant-b")


def test_a_different_project_scope_is_rejected() -> None:
    cursor = _encode(project_id="proj-a")
    with pytest.raises(CursorError):
        _decode(cursor, project_id="proj-b")


def test_a_different_application_scope_is_rejected() -> None:
    cursor = _encode(application_id="app-a")
    with pytest.raises(CursorError):
        _decode(cursor, application_id="app-b")


def test_a_continuation_request_resending_a_different_since_is_rejected() -> None:
    cursor = _encode(since=SINCE)
    with pytest.raises(CursorError):
        _decode(cursor, since=SINCE + timedelta(days=1))


def test_a_continuation_request_resending_a_different_until_is_rejected() -> None:
    cursor = _encode(until=UNTIL)
    with pytest.raises(CursorError):
        _decode(cursor, until=UNTIL + timedelta(days=1))


def test_a_continuation_request_resending_a_different_limit_is_rejected() -> None:
    cursor = _encode(limit=50)
    with pytest.raises(CursorError):
        _decode(cursor, limit=10)


def test_a_continuation_request_resending_the_same_window_and_limit_succeeds() -> None:
    cursor = _encode(since=SINCE, until=UNTIL, limit=50)
    since, until, limit, _, _ = _decode(cursor, since=SINCE, until=UNTIL, limit=50)
    assert (since, until, limit) == (SINCE, UNTIL, 50)


def test_an_expired_cursor_is_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cursor_module, "CURSOR_TTL", timedelta(seconds=-1))
    cursor = _encode()
    with pytest.raises(CursorError):
        _decode(cursor)


def test_an_incompatible_query_version_is_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cursor_module, "QUERY_VERSION", 999)
    cursor = _encode()  # signed under version 999
    monkeypatch.setattr(cursor_module, "QUERY_VERSION", 1)  # decode expects version 1
    with pytest.raises(CursorError):
        _decode(cursor)


def test_a_cursor_signed_with_a_different_secret_is_rejected() -> None:
    cursor = _encode(secret="secret-a")
    with pytest.raises(CursorError):
        _decode(cursor, secret="secret-b")


EFFECTIVE_EVENT_TIME = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)


def _encode_log_list(**overrides: object) -> str:
    kwargs: dict[str, object] = {
        "secret": SECRET,
        "tenant_id": "tenant-a",
        "project_id": None,
        "application_id": None,
        "filters": {},
        "since": SINCE,
        "until": UNTIL,
        "limit": 50,
        "effective_event_time": EFFECTIVE_EVENT_TIME,
        "log_id": "log-1",
    }
    kwargs.update(overrides)
    return encode_log_list_cursor(**kwargs)  # type: ignore[arg-type]


def _decode_log_list(
    cursor: str, **overrides: object
) -> tuple[datetime, datetime, int, dict, datetime, str]:
    kwargs: dict[str, object] = {
        "secret": SECRET,
        "tenant_id": "tenant-a",
        "project_id": None,
        "application_id": None,
        "filters": {},
        "since": SINCE,
        "until": UNTIL,
        "limit": None,
    }
    kwargs.update(overrides)
    return decode_log_list_cursor(cursor, **kwargs)  # type: ignore[arg-type]


class TestLogListCursor:
    """ADR-025 Phase 4 item 1: `encode_log_list_cursor`/
    `decode_log_list_cursor`'s own "omitted vs explicit null vs explicit
    value" filter-binding discipline -- the part genuinely new relative
    to every other cursor above (window/limit/scope binding and
    tamper/expiry/version rejection reuse the identical shared
    `_sign_and_encode`/`_verify_and_decode` machinery already covered
    exhaustively above)."""

    def test_round_trip_with_no_filters_set(self) -> None:
        cursor = _encode_log_list(filters={})
        since, until, limit, filters, effective_event_time, log_id = _decode_log_list(
            cursor, filters={}
        )
        assert (since, until, limit, filters, effective_event_time, log_id) == (
            SINCE,
            UNTIL,
            50,
            {},
            EFFECTIVE_EVENT_TIME,
            "log-1",
        )

    def test_round_trip_preserves_an_explicit_null_filter(self) -> None:
        """A filter bound as explicit JSON `null` ("filter for exactly
        the unknown-value rows") must round-trip as `None`, distinct
        from the dimension never having been in the filter set at
        all."""
        cursor = _encode_log_list(filters={"service_name": None})
        _, _, _, filters, _, _ = _decode_log_list(cursor, filters={"service_name": None})
        assert filters == {"service_name": None}

    def test_round_trip_preserves_an_explicit_value_filter(self) -> None:
        cursor = _encode_log_list(filters={"service_name": "checkout"})
        _, _, _, filters, _, _ = _decode_log_list(cursor, filters={"service_name": "checkout"})
        assert filters == {"service_name": "checkout"}

    def test_round_trip_distinguishes_omitted_null_and_empty_string(self) -> None:
        """Independent review (2026-11-26): "test omitted, null, and ''
        separately." A literal empty-string filter value is its own
        third real state, distinct from both omission and explicit
        null."""
        cursor = _encode_log_list(filters={"service_name": ""})
        _, _, _, filters, _, _ = _decode_log_list(cursor, filters={"service_name": ""})
        assert filters == {"service_name": ""}
        assert filters["service_name"] is not None

        with pytest.raises(CursorError):
            _decode_log_list(cursor, filters={"service_name": None})

    def test_a_continuation_request_omitting_a_bound_filter_is_not_checked(self) -> None:
        """Omitting a filter on continuation means "trust the cursor,"
        not "clear it" -- the decode call succeeds and returns the
        cursor's own full bound filter set for the caller to carry
        forward."""
        cursor = _encode_log_list(filters={"service_name": "checkout"})
        _, _, _, filters, _, _ = _decode_log_list(cursor, filters={})
        assert filters == {"service_name": "checkout"}

    def test_a_continuation_request_resending_a_different_value_is_rejected(self) -> None:
        cursor = _encode_log_list(filters={"service_name": "checkout"})
        with pytest.raises(CursorError):
            _decode_log_list(cursor, filters={"service_name": "billing"})

    def test_a_continuation_request_resending_null_for_a_value_bound_filter_is_rejected(
        self,
    ) -> None:
        """Explicit-null and explicit-value are different bound states
        for the same dimension -- resending one when the other was
        bound is a mismatch, not a looser match."""
        cursor = _encode_log_list(filters={"service_name": "checkout"})
        with pytest.raises(CursorError):
            _decode_log_list(cursor, filters={"service_name": None})

    def test_a_continuation_request_resending_a_value_for_a_null_bound_filter_is_rejected(
        self,
    ) -> None:
        cursor = _encode_log_list(filters={"service_name": None})
        with pytest.raises(CursorError):
            _decode_log_list(cursor, filters={"service_name": "checkout"})

    def test_a_different_sort_order_cursor_is_rejected(self) -> None:
        """A cursor minted by a DIFFERENT route's own keyset (e.g.
        `encode_cursor`'s `SORT_ORDER`) must never decode successfully
        here."""
        other_route_cursor = _encode()
        with pytest.raises(CursorError):
            _decode_log_list(other_route_cursor, filters={})
