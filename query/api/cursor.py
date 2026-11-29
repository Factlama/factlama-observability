"""OBS-07 cursor binding (ADR-021, corrected 2026-10-24): "Cursors bind
authenticated tenant/project/application scope, resolved window, filters,
sort order, query version and finite expiry, with integrity protection.
Reuse the initial resolved window on continuation; reject changed
context, tampering or expiry."

A bare `(occurred_at, event_id)` position marker is not enough: without
binding it to the request that produced it, a continuation call made
under a different tenant/window/limit (by accident, by a stale bookmark,
or by a tampered value) would silently paginate against the wrong
context instead of failing. This signs the full bound context so any of
those are detected and rejected, never silently applied.
"""

import base64
import hashlib
import hmac
import json
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

QUERY_VERSION = 1
"""Bumped whenever the bound-field set or sort order changes meaning --
an old cursor decoded under a new version must be rejected, not
reinterpreted."""

CURSOR_TTL = timedelta(hours=1)
"""Finite expiry (ADR-021). Long enough for a human paging through a
dashboard; short enough that a leaked/bookmarked cursor does not grant
indefinite replay against a since-changed authorization scope."""

SORT_ORDER = "occurred_at_desc"
SORT_ORDER_SPANS = "started_at_desc"
"""`GET /v0.1/ai/requests`'s own sort order -- a distinct value (not
reused from `SORT_ORDER` above) so a cursor minted for one route's keyset
(`occurred_at`/`event_id`) is never silently decoded as the other's
(`started_at`/`span_id`); `decode_span_cursor`'s own sort-order check
rejects a cross-issued cursor outright."""
SORT_ORDER_CLAIMS = "received_at_desc"
"""`GET /v0.1/ai/claims`'s own sort order -- same reasoning as
`SORT_ORDER_SPANS`: a distinct value so a cursor minted here
(`received_at`/`claim_id`) can never be replayed against `/requests` or
`/evaluations`."""
SORT_ORDER_DISCOVERY = "observed_service_tuple_asc"
"""`GET /v0.1/ai/logs/services`'s own sort order (ADR-025 Phase 4
discovery) -- ascending over the full `(project_id, application_id,
service_namespace, service_name, environment)` tuple, the opposite
direction from every other list route here (newest-first): a discovery
selector has no natural "newest" ordering, only a stable one. A
distinct value so a cursor minted here can never be replayed against
any other route's own keyset."""
SORT_ORDER_LOG_LIST = "effective_event_time_desc"
"""`POST /v0.1/ai/logs/list`'s own sort order (ADR-025 Phase 4 item 1) --
`(effective_event_time, log_id)` descending, newest first, same
direction as every list route except discovery's own selector. A
distinct value so a cursor minted here can never be replayed against
any other route's own keyset."""


LOG_SEARCH_QUERY_VERSION = "logsearch-1"
"""`log_search_cursor.schema.json`'s own `query_version` -- a STRING,
unlike `QUERY_VERSION` above, because that schema specifies a string and
the search cursor's signed payload is that schema's object verbatim (see
`encode_log_search_cursor`). Bumped when the bound-field set or the scan
order changes meaning, so an old cursor is rejected rather than
reinterpreted; `deployment_generation` is the separate, unrelated axis
that identifies WHICH serving incarnation issued a cursor."""

_LOG_SEARCH_FILTER_FIELDS = ("service_namespace", "service_name", "environment")
"""The three `log_search_cursor.schema.json` dimensions that are both
OPTIONAL and nullable on that schema, and whose three states
(omitted/null/value) must survive onto every page. `requested_project_id`/
`requested_application_id` are not here: they are REQUIRED and nullable on
that schema (a project identity has no "explicit unknown" state), so they
are bound unconditionally and compared on their own."""

_SEARCH_TEXT_HMAC_CONTEXT = b"factlama-log-search-text-v1"
"""Domain separation for the search-text authenticator, so a value
derived from search text can never collide with another HMAC this
platform computes under the same secret. The literal NUL separator below
is what keeps `context || text` unambiguous without needing an escaping
rule."""


class CursorError(ValueError):
    """Raised for any invalid, tampered, expired or context-mismatched
    cursor. The caller (`query/api/app.py`) maps this to a 400
    `INVALID_ARGUMENT` -- never a 500, and never silently ignored."""


def encode_cursor(
    *,
    secret: str,
    tenant_id: str,
    project_id: str | None,
    application_id: str | None,
    since: datetime,
    until: datetime,
    limit: int,
    occurred_at: datetime,
    event_id: str,
) -> str:
    """Builds the next page's cursor. `since`/`until`/`limit` are the
    *already-resolved* window this page was served under -- a
    continuation call reuses them verbatim rather than re-resolving
    (ADR-021: "Reuse the initial resolved window on continuation")."""
    payload: dict[str, Any] = {
        "v": QUERY_VERSION,
        "tenant_id": tenant_id,
        "project_id": project_id,
        "application_id": application_id,
        "since": since.isoformat(),
        "until": until.isoformat(),
        "limit": limit,
        "sort": SORT_ORDER,
        "exp": (datetime.now(timezone.utc) + CURSOR_TTL).isoformat(),
        "occurred_at": occurred_at.isoformat(),
        "event_id": event_id,
    }
    return _sign_and_encode(payload, secret)


def decode_cursor(
    cursor: str,
    *,
    secret: str,
    tenant_id: str,
    project_id: str | None,
    application_id: str | None,
    since: datetime | None,
    until: datetime | None,
    limit: int | None,
) -> tuple[datetime, datetime, int, datetime, str]:
    """Verifies integrity and expiry, then checks every bound field
    against the request currently presenting this cursor. `since`/
    `until`/`limit` here are whatever the *current* request additionally
    supplied -- `None` means the caller omitted it and is relying on the
    cursor to carry it forward, the expected continuation shape; a
    non-`None` value that disagrees with what the cursor was issued under
    is rejected rather than silently overriding it.

    Returns `(since, until, limit, occurred_at, event_id)` as bound in
    the cursor, for the caller to pass straight through to
    `TelemetryStore.list_reliability_events`."""
    payload = _verify_and_decode(cursor, secret)

    if payload.get("v") != QUERY_VERSION:
        raise CursorError("cursor was issued by an incompatible query version")
    if payload.get("sort") != SORT_ORDER:
        raise CursorError("cursor was issued under a different sort order")

    expires_at = _parse_timestamp(payload, "exp")
    if datetime.now(timezone.utc) >= expires_at:
        raise CursorError("cursor has expired; restart from the first page")

    if payload.get("tenant_id") != tenant_id:
        raise CursorError("cursor was issued for a different tenant")
    if payload.get("project_id") != project_id:
        raise CursorError("cursor was issued for a different project scope")
    if payload.get("application_id") != application_id:
        raise CursorError("cursor was issued for a different application scope")

    cursor_since = _parse_timestamp(payload, "since")
    cursor_until = _parse_timestamp(payload, "until")
    cursor_limit = payload.get("limit")
    if not isinstance(cursor_limit, int):
        raise CursorError("cursor is malformed")

    if since is not None and since != cursor_since:
        raise CursorError("since does not match the window this cursor was issued for")
    if until is not None and until != cursor_until:
        raise CursorError("until does not match the window this cursor was issued for")
    if limit is not None and limit != cursor_limit:
        raise CursorError("limit does not match the page size this cursor was issued for")

    occurred_at = _parse_timestamp(payload, "occurred_at")
    event_id = payload.get("event_id")
    if not isinstance(event_id, str):
        raise CursorError("cursor is malformed")

    return cursor_since, cursor_until, cursor_limit, occurred_at, event_id


def encode_span_cursor(
    *,
    secret: str,
    tenant_id: str,
    project_id: str | None,
    application_id: str | None,
    since: datetime,
    until: datetime,
    limit: int,
    started_at: datetime,
    span_id: str,
) -> str:
    """`encode_cursor`'s own span-level equivalent -- `GET
    /v0.1/ai/requests`'s keyset marker is `(started_at, span_id)`, not
    `(occurred_at, event_id)`."""
    payload: dict[str, Any] = {
        "v": QUERY_VERSION,
        "tenant_id": tenant_id,
        "project_id": project_id,
        "application_id": application_id,
        "since": since.isoformat(),
        "until": until.isoformat(),
        "limit": limit,
        "sort": SORT_ORDER_SPANS,
        "exp": (datetime.now(timezone.utc) + CURSOR_TTL).isoformat(),
        "started_at": started_at.isoformat(),
        "span_id": span_id,
    }
    return _sign_and_encode(payload, secret)


def decode_span_cursor(
    cursor: str,
    *,
    secret: str,
    tenant_id: str,
    project_id: str | None,
    application_id: str | None,
    since: datetime | None,
    until: datetime | None,
    limit: int | None,
) -> tuple[datetime, datetime, int, datetime, str]:
    """`decode_cursor`'s own span-level equivalent. Returns `(since,
    until, limit, started_at, span_id)`."""
    payload = _verify_and_decode(cursor, secret)

    if payload.get("v") != QUERY_VERSION:
        raise CursorError("cursor was issued by an incompatible query version")
    if payload.get("sort") != SORT_ORDER_SPANS:
        raise CursorError("cursor was issued under a different sort order")

    expires_at = _parse_timestamp(payload, "exp")
    if datetime.now(timezone.utc) >= expires_at:
        raise CursorError("cursor has expired; restart from the first page")

    if payload.get("tenant_id") != tenant_id:
        raise CursorError("cursor was issued for a different tenant")
    if payload.get("project_id") != project_id:
        raise CursorError("cursor was issued for a different project scope")
    if payload.get("application_id") != application_id:
        raise CursorError("cursor was issued for a different application scope")

    cursor_since = _parse_timestamp(payload, "since")
    cursor_until = _parse_timestamp(payload, "until")
    cursor_limit = payload.get("limit")
    if not isinstance(cursor_limit, int):
        raise CursorError("cursor is malformed")

    if since is not None and since != cursor_since:
        raise CursorError("since does not match the window this cursor was issued for")
    if until is not None and until != cursor_until:
        raise CursorError("until does not match the window this cursor was issued for")
    if limit is not None and limit != cursor_limit:
        raise CursorError("limit does not match the page size this cursor was issued for")

    started_at = _parse_timestamp(payload, "started_at")
    span_id = payload.get("span_id")
    if not isinstance(span_id, str):
        raise CursorError("cursor is malformed")

    return cursor_since, cursor_until, cursor_limit, started_at, span_id


def encode_discovery_cursor(
    *,
    secret: str,
    tenant_id: str,
    project_id: str | None,
    application_id: str | None,
    since: datetime,
    until: datetime,
    limit: int,
    last_project_id: str,
    last_application_id: str,
    last_service_namespace: str | None,
    last_service_name: str | None,
    last_environment: str | None,
) -> str:
    """`encode_cursor`'s own discovery-selector equivalent -- the
    keyset marker is the full `(project_id, application_id,
    service_namespace, service_name, environment)` tuple of the last
    entry on this page, mirroring `storage.aggregates.ObservedServiceKey`
    exactly."""
    payload: dict[str, Any] = {
        "v": QUERY_VERSION,
        "tenant_id": tenant_id,
        "project_id": project_id,
        "application_id": application_id,
        "since": since.isoformat(),
        "until": until.isoformat(),
        "limit": limit,
        "sort": SORT_ORDER_DISCOVERY,
        "exp": (datetime.now(timezone.utc) + CURSOR_TTL).isoformat(),
        "last_project_id": last_project_id,
        "last_application_id": last_application_id,
        "last_service_namespace": last_service_namespace,
        "last_service_name": last_service_name,
        "last_environment": last_environment,
    }
    return _sign_and_encode(payload, secret)


def decode_discovery_cursor(
    cursor: str,
    *,
    secret: str,
    tenant_id: str,
    project_id: str | None,
    application_id: str | None,
    since: datetime | None,
    until: datetime | None,
    limit: int | None,
) -> tuple[datetime, datetime, int, str, str, str | None, str | None, str | None]:
    """`decode_cursor`'s own discovery-selector equivalent. Returns
    `(since, until, limit, last_project_id, last_application_id,
    last_service_namespace, last_service_name, last_environment)`."""
    payload = _verify_and_decode(cursor, secret)

    if payload.get("v") != QUERY_VERSION:
        raise CursorError("cursor was issued by an incompatible query version")
    if payload.get("sort") != SORT_ORDER_DISCOVERY:
        raise CursorError("cursor was issued under a different sort order")

    expires_at = _parse_timestamp(payload, "exp")
    if datetime.now(timezone.utc) >= expires_at:
        raise CursorError("cursor has expired; restart from the first page")

    if payload.get("tenant_id") != tenant_id:
        raise CursorError("cursor was issued for a different tenant")
    if payload.get("project_id") != project_id:
        raise CursorError("cursor was issued for a different project scope")
    if payload.get("application_id") != application_id:
        raise CursorError("cursor was issued for a different application scope")

    cursor_since = _parse_timestamp(payload, "since")
    cursor_until = _parse_timestamp(payload, "until")
    cursor_limit = payload.get("limit")
    if not isinstance(cursor_limit, int):
        raise CursorError("cursor is malformed")

    if since is not None and since != cursor_since:
        raise CursorError("since does not match the window this cursor was issued for")
    if until is not None and until != cursor_until:
        raise CursorError("until does not match the window this cursor was issued for")
    if limit is not None and limit != cursor_limit:
        raise CursorError("limit does not match the page size this cursor was issued for")

    last_project_id = payload.get("last_project_id")
    last_application_id = payload.get("last_application_id")
    if not isinstance(last_project_id, str) or not isinstance(last_application_id, str):
        raise CursorError("cursor is malformed")
    last_service_namespace = payload.get("last_service_namespace")
    last_service_name = payload.get("last_service_name")
    last_environment = payload.get("last_environment")
    for value in (last_service_namespace, last_service_name, last_environment):
        if value is not None and not isinstance(value, str):
            raise CursorError("cursor is malformed")

    return (
        cursor_since,
        cursor_until,
        cursor_limit,
        last_project_id,
        last_application_id,
        last_service_namespace,
        last_service_name,
        last_environment,
    )


def encode_claim_cursor(
    *,
    secret: str,
    tenant_id: str,
    project_id: str | None,
    application_id: str | None,
    since: datetime,
    until: datetime,
    limit: int,
    received_at: datetime,
    claim_id: str,
) -> str:
    """`encode_span_cursor`'s own claim-finding equivalent -- `GET
    /v0.1/ai/claims`'s keyset marker is `(received_at, claim_id)`."""
    payload: dict[str, Any] = {
        "v": QUERY_VERSION,
        "tenant_id": tenant_id,
        "project_id": project_id,
        "application_id": application_id,
        "since": since.isoformat(),
        "until": until.isoformat(),
        "limit": limit,
        "sort": SORT_ORDER_CLAIMS,
        "exp": (datetime.now(timezone.utc) + CURSOR_TTL).isoformat(),
        "received_at": received_at.isoformat(),
        "claim_id": claim_id,
    }
    return _sign_and_encode(payload, secret)


def decode_claim_cursor(
    cursor: str,
    *,
    secret: str,
    tenant_id: str,
    project_id: str | None,
    application_id: str | None,
    since: datetime | None,
    until: datetime | None,
    limit: int | None,
) -> tuple[datetime, datetime, int, datetime, str]:
    """`decode_span_cursor`'s own claim-finding equivalent. Returns
    `(since, until, limit, received_at, claim_id)`."""
    payload = _verify_and_decode(cursor, secret)

    if payload.get("v") != QUERY_VERSION:
        raise CursorError("cursor was issued by an incompatible query version")
    if payload.get("sort") != SORT_ORDER_CLAIMS:
        raise CursorError("cursor was issued under a different sort order")

    expires_at = _parse_timestamp(payload, "exp")
    if datetime.now(timezone.utc) >= expires_at:
        raise CursorError("cursor has expired; restart from the first page")

    if payload.get("tenant_id") != tenant_id:
        raise CursorError("cursor was issued for a different tenant")
    if payload.get("project_id") != project_id:
        raise CursorError("cursor was issued for a different project scope")
    if payload.get("application_id") != application_id:
        raise CursorError("cursor was issued for a different application scope")

    cursor_since = _parse_timestamp(payload, "since")
    cursor_until = _parse_timestamp(payload, "until")
    cursor_limit = payload.get("limit")
    if not isinstance(cursor_limit, int):
        raise CursorError("cursor is malformed")

    if since is not None and since != cursor_since:
        raise CursorError("since does not match the window this cursor was issued for")
    if until is not None and until != cursor_until:
        raise CursorError("until does not match the window this cursor was issued for")
    if limit is not None and limit != cursor_limit:
        raise CursorError("limit does not match the page size this cursor was issued for")

    received_at = _parse_timestamp(payload, "received_at")
    claim_id = payload.get("claim_id")
    if not isinstance(claim_id, str):
        raise CursorError("cursor is malformed")

    return cursor_since, cursor_until, cursor_limit, received_at, claim_id


def encode_log_list_cursor(
    *,
    secret: str,
    tenant_id: str,
    project_id: str | None,
    application_id: str | None,
    filters: dict[str, str | None],
    since: datetime,
    until: datetime,
    limit: int,
    effective_event_time: datetime,
    log_id: str,
) -> str:
    """`encode_cursor`'s own metadata-log-list equivalent (ADR-025 Phase 4
    item 1). `filters` binds `log_list_request.schema.json`'s own
    "omitted vs null" filter discipline: a key present in `filters` means
    that dimension was EXPLICITLY submitted on the request that produced
    this page (its value is the explicit filter -- `None` meaning "filter
    for exactly the unknown-value rows," a `str` meaning an equality
    filter); a key ABSENT from `filters` means that dimension was
    genuinely omitted ("All," no restriction) -- the identical
    key-presence-vs-value discipline the request/response schemas
    themselves use, carried into the cursor rather than collapsed to a
    plain `str | None` that could not represent the distinction."""
    payload: dict[str, Any] = {
        "v": QUERY_VERSION,
        "tenant_id": tenant_id,
        "project_id": project_id,
        "application_id": application_id,
        "filters": dict(filters),
        "since": since.isoformat(),
        "until": until.isoformat(),
        "limit": limit,
        "sort": SORT_ORDER_LOG_LIST,
        "exp": (datetime.now(timezone.utc) + CURSOR_TTL).isoformat(),
        "effective_event_time": effective_event_time.isoformat(),
        "log_id": log_id,
    }
    return _sign_and_encode(payload, secret)


def decode_log_list_cursor(
    cursor: str,
    *,
    secret: str,
    tenant_id: str,
    project_id: str | None,
    application_id: str | None,
    filters: dict[str, str | None],
    since: datetime,
    until: datetime,
    limit: int | None,
) -> tuple[datetime, datetime, int, dict[str, str | None], datetime, str]:
    """`decode_cursor`'s own metadata-log-list equivalent. `filters` is
    the CURRENT request's own explicitly-submitted filter dimensions
    only (dimensions the caller omitted are not checked here at all --
    they fall back to whatever this cursor was originally issued under,
    same as `since`/`until`/`limit`'s own `None`-means-trust-the-cursor
    discipline elsewhere in this module); a dimension the caller DID
    resupply must match this cursor's own bound value for that
    dimension exactly, including whether it was bound as an explicit
    `None` or a `str` -- a changed filter is rejected, never silently
    applied mid-pagination. `since`/`until` are always resupplied by
    this route (its own request schema requires `window` on every call,
    unlike the optional-on-continuation `since`/`until` elsewhere), so
    they are compared for an exact match here rather than taking `None`.

    Returns `(since, until, limit, filters, effective_event_time,
    log_id)` -- the returned `filters` is this cursor's own FULL bound
    filter-dimension set (including dimensions the current request
    chose not to resupply), for the caller to merge forward into the
    next page/cursor unchanged."""
    payload = _verify_and_decode(cursor, secret)

    if payload.get("v") != QUERY_VERSION:
        raise CursorError("cursor was issued by an incompatible query version")
    if payload.get("sort") != SORT_ORDER_LOG_LIST:
        raise CursorError("cursor was issued under a different sort order")

    expires_at = _parse_timestamp(payload, "exp")
    if datetime.now(timezone.utc) >= expires_at:
        raise CursorError("cursor has expired; restart from the first page")

    if payload.get("tenant_id") != tenant_id:
        raise CursorError("cursor was issued for a different tenant")
    if payload.get("project_id") != project_id:
        raise CursorError("cursor was issued for a different project scope")
    if payload.get("application_id") != application_id:
        raise CursorError("cursor was issued for a different application scope")

    cursor_filters = payload.get("filters")
    if not isinstance(cursor_filters, dict):
        raise CursorError("cursor is malformed")
    for key, value in filters.items():
        if key not in cursor_filters or cursor_filters[key] != value:
            raise CursorError(
                f"{key} filter does not match the selection this cursor was issued for"
            )

    cursor_since = _parse_timestamp(payload, "since")
    cursor_until = _parse_timestamp(payload, "until")
    cursor_limit = payload.get("limit")
    if not isinstance(cursor_limit, int):
        raise CursorError("cursor is malformed")

    if since != cursor_since:
        raise CursorError("since does not match the window this cursor was issued for")
    if until != cursor_until:
        raise CursorError("until does not match the window this cursor was issued for")
    if limit is not None and limit != cursor_limit:
        raise CursorError("limit does not match the page size this cursor was issued for")

    effective_event_time = _parse_timestamp(payload, "effective_event_time")
    log_id = payload.get("log_id")
    if not isinstance(log_id, str):
        raise CursorError("cursor is malformed")

    return cursor_since, cursor_until, cursor_limit, cursor_filters, effective_event_time, log_id


def rfc3339_z(value: datetime) -> str:
    """`common.schema.json#/$defs/Timestamp`'s own pattern requires a
    literal `Z` suffix -- `datetime.isoformat()` alone produces `+00:00`
    for an aware UTC datetime, which that pattern rejects.

    Lives here rather than in `query/api/app.py` (its original home)
    because the search cursor's signed payload is itself a contract
    object whose timestamps must satisfy that same pattern, and one
    formatting rule with two independent implementations is one that
    drifts. `app.py` imports it from here."""
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def search_text_authenticator(search_text: str, *, secret: str) -> str:
    """The server-keyed authenticator a search cursor binds INSTEAD of the
    search text itself.

    ADR-025 Section 6: "Do not embed raw search text or a guessable
    unkeyed search hash; require resubmission of search text and bind it
    with a server-keyed authenticator." Both halves matter. Raw text in a
    cursor would put potentially sensitive search text somewhere it can be
    logged, bookmarked and shared -- the exact reason this route is a POST
    at all. An UNKEYED hash would be just as bad for a short or
    low-entropy search string, since anyone holding the cursor could
    confirm a guess offline; keying it means only this deployment can.

    SHA-256, hex, 64 characters -- within
    `log_search_cursor.schema.json`'s own 1..128 bound. The empty search
    string ("no text restriction") authenticates like any other value, so
    a caller cannot drop the text filter mid-sequence and have the cursor
    accept it."""
    message = _SEARCH_TEXT_HMAC_CONTEXT + b"\x00" + search_text.encode("utf-8")
    return hmac.new(secret.encode(), message, hashlib.sha256).hexdigest()


def encode_log_search_cursor(
    *,
    secret: str,
    tenant_id: str,
    authorized_project_id: str | None,
    authorized_application_id: str | None,
    requested_project_id: str | None,
    requested_application_id: str | None,
    since: datetime,
    until: datetime,
    filters: dict[str, str | None],
    search_text: str,
    ingestion_high_water_mark: int,
    deployment_generation: int,
    last_effective_event_time: datetime,
    last_log_id: str,
) -> str:
    """ADR-025 Phase 4 item 3 slice 3: the integrity-protected search
    continuation.

    **The signed payload is `log_search_cursor.schema.json`'s own object,
    field for field, not a private shape that happens to carry the same
    information.** That is deliberate: the schema exists so the binding
    requirement is "an executable, testable contract rather than only
    prose", and it can only be that if the thing actually signed is what
    the schema describes. `tests/test_cursor.py` validates a freshly
    minted payload against the published schema, so a field added to one
    and not the other fails rather than drifting.

    What each group of bound fields is for:

    - `authorized_*` is the CREDENTIAL'S CEILING and `requested_*` is the
      caller's own narrowing within it -- kept separate for the same
      reason `TenantContext` keeps them separate. A credential whose grant
      was narrowed between pages no longer matches the ceiling its cursor
      was minted under, so its continuation is rejected instead of
      quietly paginating under the old authorization.
    - `window` is the RESOLVED window, fixed on page 1 and reused
      verbatim, never re-resolved per page.
    - `filters` carries the three-state omitted/null/value discipline
      through unchanged: a key ABSENT from `filters` means that dimension
      was genuinely omitted ("All"), while a key present with value `None`
      means "filter to exactly the unknown-value rows". Normalizing
      "omitted" into `None` anywhere in between would silently convert
      every unfiltered search into an unknown-only one.
    - `ingestion_high_water_mark` freezes the dataset against later
      arrivals; `last_scanned_position` is where to resume within it.
    - `deployment_generation` is which serving incarnation issued this,
      so a cursor minted before a restore promotion is refused rather
      than resumed against re-issued sequence values.

    `limit` is deliberately NOT bound, unlike every other cursor in this
    module. Those are keyset pages where the page size is part of the
    query's identity; here the resumption position is absolute and the
    scan budget is per-request, so a caller asking for a different page
    size on page 3 changes how many matches come back and nothing else.
    Rejecting it would be a restriction the contract does not ask for
    (`log_search_cursor.schema.json` has no `limit` field, and
    `additionalProperties: false` forbids adding one here)."""
    issued_at = datetime.now(timezone.utc)
    payload: dict[str, Any] = {
        "schema_version": "0.1",
        "tenant_id": tenant_id,
        "authorized_project_id": authorized_project_id,
        "authorized_application_id": authorized_application_id,
        "requested_project_id": requested_project_id,
        "requested_application_id": requested_application_id,
        "window": {"since": rfc3339_z(since), "until": rfc3339_z(until)},
        "search_text_hmac": search_text_authenticator(search_text, secret=secret),
        "last_scanned_position": {
            "effective_event_time": rfc3339_z(last_effective_event_time),
            "log_id": last_log_id,
        },
        "ingestion_high_water_mark": ingestion_high_water_mark,
        "deployment_generation": deployment_generation,
        "query_version": LOG_SEARCH_QUERY_VERSION,
        "issued_at": rfc3339_z(issued_at),
        "expires_at": rfc3339_z(issued_at + CURSOR_TTL),
    }
    # Only the dimensions that were actually submitted appear at all --
    # the schema makes these three OPTIONAL as well as nullable for
    # exactly this reason.
    for name, value in filters.items():
        payload[name] = value
    return _sign_and_encode(payload, secret)


@dataclass(frozen=True)
class LogSearchContinuation:
    """What `decode_log_search_cursor` returns: the first page's own
    resolved state, for the caller to resume with unchanged.

    A dataclass rather than this module's usual tuple -- nine values of
    four different types, three of them nullable scope ids that would be
    trivial to transpose at a call site, is past the point where a
    positional tuple is readable."""

    since: datetime
    until: datetime
    requested_project_id: str | None
    requested_application_id: str | None
    filters: dict[str, str | None]
    ingestion_high_water_mark: int
    deployment_generation: int
    last_effective_event_time: datetime
    last_log_id: str


def decode_log_search_cursor(
    cursor: str,
    *,
    secret: str,
    tenant_id: str,
    authorized_project_id: str | None,
    authorized_application_id: str | None,
    requested_project_id: str | None,
    requested_application_id: str | None,
    since: datetime,
    until: datetime,
    filters: dict[str, str | None],
    search_text: str,
    deployment_generation: int,
) -> LogSearchContinuation:
    """Verify a search cursor against the request currently presenting it.

    Every rejection ADR-025 Section 6 and the slice 3 criteria name is one
    of the checks below, in this order: integrity (tampering), query
    version, expiry, tenant, the credential's authorization ceiling
    (cross-scope reuse and a since-narrowed grant), the caller's own
    requested narrowing, the resolved window, each service filter, the
    keyed search-text authenticator, and the deployment generation.

    `requested_project_id`/`requested_application_id` follow this
    module's established "`None` means the caller is relying on the cursor
    to carry it forward" discipline, which is safe in one direction only
    and that is the direction it works: inheriting the cursor's own
    narrowing can only keep a continuation as narrow as, or narrower than,
    page 1. A caller who supplies a DIFFERENT value is rejected rather
    than silently re-scoped, so this is never a way to widen.

    Service filters work the same way per dimension, and the returned
    `filters` is the cursor's own FULL bound set (including dimensions
    this request chose not to resupply) so the next page's cursor carries
    them forward unchanged.

    `since`/`until` are compared for exact equality rather than taking
    `None`: `log_search_request.schema.json` requires `window` on every
    call, so there is no continuation shape in which the caller legitimately
    omits it."""
    payload = _verify_and_decode(cursor, secret)

    if payload.get("query_version") != LOG_SEARCH_QUERY_VERSION:
        raise CursorError("cursor was issued by an incompatible query version")

    expires_at = _parse_timestamp(payload, "expires_at")
    if datetime.now(timezone.utc) >= expires_at:
        raise CursorError("cursor has expired; restart from the first page")

    if payload.get("tenant_id") != tenant_id:
        raise CursorError("cursor was issued for a different tenant")
    if payload.get("authorized_project_id") != authorized_project_id:
        raise CursorError("cursor was issued under a different authorized project scope")
    if payload.get("authorized_application_id") != authorized_application_id:
        raise CursorError("cursor was issued under a different authorized application scope")

    cursor_requested_project_id = payload.get("requested_project_id")
    cursor_requested_application_id = payload.get("requested_application_id")
    if requested_project_id is not None and requested_project_id != cursor_requested_project_id:
        raise CursorError("project_id does not match the selection this cursor was issued for")
    if (
        requested_application_id is not None
        and requested_application_id != cursor_requested_application_id
    ):
        raise CursorError("application_id does not match the selection this cursor was issued for")
    if cursor_requested_project_id is not None and not isinstance(cursor_requested_project_id, str):
        raise CursorError("cursor is malformed")
    if cursor_requested_application_id is not None and not isinstance(
        cursor_requested_application_id, str
    ):
        raise CursorError("cursor is malformed")

    window = payload.get("window")
    if not isinstance(window, dict):
        raise CursorError("cursor is malformed")
    cursor_since = _parse_timestamp(window, "since")
    cursor_until = _parse_timestamp(window, "until")
    if since != cursor_since:
        raise CursorError("since does not match the window this cursor was issued for")
    if until != cursor_until:
        raise CursorError("until does not match the window this cursor was issued for")

    cursor_filters: dict[str, str | None] = {}
    for name in _LOG_SEARCH_FILTER_FIELDS:
        if name in payload:
            value = payload[name]
            if value is not None and not isinstance(value, str):
                raise CursorError("cursor is malformed")
            cursor_filters[name] = value
    for name, value in filters.items():
        if name not in cursor_filters or cursor_filters[name] != value:
            raise CursorError(
                f"{name} filter does not match the selection this cursor was issued for"
            )

    bound_hmac = payload.get("search_text_hmac")
    if not isinstance(bound_hmac, str):
        raise CursorError("cursor is malformed")
    if not hmac.compare_digest(bound_hmac, search_text_authenticator(search_text, secret=secret)):
        raise CursorError("search text does not match the text this cursor was issued for")

    watermark = payload.get("ingestion_high_water_mark")
    if not isinstance(watermark, int) or isinstance(watermark, bool) or watermark < 0:
        raise CursorError("cursor is malformed")

    cursor_generation = payload.get("deployment_generation")
    if not isinstance(cursor_generation, int) or isinstance(cursor_generation, bool):
        raise CursorError("cursor is malformed")
    if cursor_generation != deployment_generation:
        # A promotion or a reopen rotates the generation, and a restored
        # database re-issues ingestion sequence values -- so this cursor's
        # watermark and position would address different rows now. Refused,
        # never resumed.
        raise CursorError(
            "cursor was issued by a superseded deployment generation; restart from the first page"
        )

    scan_position = payload.get("last_scanned_position")
    if not isinstance(scan_position, dict):
        raise CursorError("cursor is malformed")
    last_effective_event_time = _parse_timestamp(scan_position, "effective_event_time")
    last_log_id = scan_position.get("log_id")
    if not isinstance(last_log_id, str):
        raise CursorError("cursor is malformed")

    return LogSearchContinuation(
        since=cursor_since,
        until=cursor_until,
        requested_project_id=cursor_requested_project_id,
        requested_application_id=cursor_requested_application_id,
        filters=cursor_filters,
        ingestion_high_water_mark=watermark,
        deployment_generation=cursor_generation,
        last_effective_event_time=last_effective_event_time,
        last_log_id=last_log_id,
    )


def _canonical_json(payload: dict[str, Any]) -> bytes:
    return json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()


def _sign_and_encode(payload: dict[str, Any], secret: str) -> str:
    signature = hmac.new(secret.encode(), _canonical_json(payload), hashlib.sha256).hexdigest()
    envelope = json.dumps({"payload": payload, "sig": signature}, separators=(",", ":"))
    return base64.urlsafe_b64encode(envelope.encode()).decode("ascii")


def _verify_and_decode(cursor: str, secret: str) -> dict[str, Any]:
    try:
        raw = base64.urlsafe_b64decode(cursor.encode("ascii")).decode()
        envelope = json.loads(raw)
        payload = envelope["payload"]
        signature = envelope["sig"]
    except (ValueError, KeyError, TypeError) as exc:
        raise CursorError("cursor is malformed") from exc
    if not isinstance(payload, dict) or not isinstance(signature, str):
        raise CursorError("cursor is malformed")
    expected = hmac.new(secret.encode(), _canonical_json(payload), hashlib.sha256).hexdigest()
    if not hmac.compare_digest(expected, signature):
        raise CursorError("cursor failed integrity verification")
    return payload


def _parse_timestamp(payload: dict[str, Any], field: str) -> datetime:
    raw = payload.get(field)
    if not isinstance(raw, str):
        raise CursorError("cursor is malformed")
    try:
        return datetime.fromisoformat(raw)
    except ValueError as exc:
        raise CursorError("cursor is malformed") from exc
