"""ADR-025 Phase 4 item 3, slices 2 and 3: the bounded, audited literal
body search and its integrity-protected continuation, against real
PostgreSQL and the real HTTP route.

Every body searched here was written by the REAL Collector ingestion path
(item 2's encrypted write path), never hand-seeded ciphertext -- the
search side's whole job is to decide access to, decrypt and match what
that path actually stored, so a hand-rolled row would prove nothing about
the pairing. The one exception is marked where it occurs: the
availability cases mutate an already-ingested row's own status/expiry,
because the Collector has no way to produce an expired or deleted row at
ingestion time.

What this suite is NOT: a test of the production scan budget. Two tests
lower `LOG_SEARCH_MAX_SCANNED_RECORDS`/`LOG_SEARCH_MAX_SCANNED_BYTES` to
small values and say so in their own names and docstrings. They exercise
the budget MECHANISM -- stop early, report honestly, resume exactly --
not the accepted 10,000-record/32 MiB figures, which are a capacity
question for Phase 5 on release hardware, not something a three-record
fixture can speak to.
"""

import base64
import importlib.util
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx
import pytest
import pytest_asyncio
from alembic.migration import MigrationContext
from alembic.operations import Operations
from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import ExportLogsServiceRequest
from sqlalchemy import insert, select, text, update

from query.api.app import app, enforce_log_lifecycle_admission, get_telemetry_store
from query.api.cursor import CURSOR_TTL, LOG_SEARCH_QUERY_VERSION
from query.api.settings import get_settings as get_query_settings
from storage.postgres import backend as backend_module
from storage.postgres.backend import PostgresTelemetryStore, _predicted_plaintext_bytes
from storage.postgres.tables import log_content, log_content_access_audit, normalized_logs
from tests.conformance.test_adr025_log_content_capture import (
    CONTENT_KEY_ID,
    HEADER,
    TEMPLATES,
    _credentials,
    _ingress,
)
from tests.conformance.test_adr025_log_content_capture import (
    capture_authority as _capture_authority_fixture,
)
from tests.conformance.test_adr025_log_content_read import (
    METADATA_ONLY_READ_KEY,
    NO_READ_KEY,
    OTHER_SCOPE_READ_KEY,
    READ_KEY,
    _keyring,
    _read_credentials,
)

capture_authority = _capture_authority_fixture

CURSOR_SECRET = "search-suite-cursor-secret"
"""Set explicitly, because `Settings` falls back to a fresh random
per-process secret when `FACTLAMA_QUERY_CURSOR_SECRET` is unset -- which
is the right fail-closed default for a real deployment (pagination simply
restarts) and useless for a test that has to survive a settings reload
between two pages. A real multi-replica deployment must set it too."""

# The event-time base the capture suite's own `_structured` helper uses
# (`(1_790_000_000 + slot)` seconds). Searches here resolve a window
# around it rather than around "now", because `effective_event_time`
# comes from the OTLP record, not from ingestion.
_EVENT_BASE = datetime.fromtimestamp(1_790_000_000, timezone.utc)

LITERAL_TEMPLATE = "literal_chars"
LITERAL_PATTERN = '100% _done_ "ok" C:\\path'
"""Every character ADR-025 Section 6 names as ordinary -- `%`, `_`,
quotes and backslashes -- in one ENUM value, so one search can prove the
match is a plain substring test and not a LIKE pattern, a regex, or
anything that treats them as syntax. `{`/`}` are absent deliberately:
they are the one pair the capture profile's own template grammar
reserves, and this is a search test, not a template-escaping one."""

SEARCH_TEMPLATES = {
    LITERAL_TEMPLATE: {
        "version": 1,
        "text": "query failed: {pattern}",
        "fields": {
            "pattern": {
                "kind": "ENUM",
                "enum_values": [LITERAL_PATTERN, "nothing special here"],
            }
        },
    },
}


@pytest_asyncio.fixture
async def search_authority(capture_authority, monkeypatch):
    """`capture_authority` plus this suite's own extra template.

    Overriding `FACTLAMA_LOG_CAPTURE_TEMPLATES` after that fixture ran is
    enough because `_ingress()` clears the collector's settings cache on
    entry, so the registry is built from the environment as it stands when
    a batch is actually posted -- the same restart boundary the capture
    suite itself models."""
    monkeypatch.setenv(
        "FACTLAMA_LOG_CAPTURE_TEMPLATES", json.dumps({**TEMPLATES, **SEARCH_TEMPLATES})
    )
    return capture_authority


def _configure(monkeypatch) -> None:
    """Load the Query process's configuration for this suite.

    One MERGED credential map, holding both the collector's capture tokens
    and the query side's read tokens. The slice 1 read suite replaces the
    map with query-only credentials, which is fine there because it never
    ingests again afterwards -- here several tests ingest BETWEEN pages
    (the late-arrival case is the whole point), and `_ingress()` reloads
    the collector's settings from the same environment variable, so a
    query-only map would 401 the second batch. The two key sets are
    disjoint, so merging changes nothing either side sees.

    Clearing `get_settings`'s cache after setting the environment is this
    repo's model of a Query process restart; nothing less than that may
    change a grant's value."""
    monkeypatch.setenv(
        "FACTLAMA_TENANT_CREDENTIALS", json.dumps({**_credentials(), **_read_credentials()})
    )
    monkeypatch.setenv(
        "FACTLAMA_LOG_CONTENT_KEYS",
        json.dumps({CONTENT_KEY_ID: base64.b64encode(b"c" * 32).decode()}),
    )
    monkeypatch.setenv("FACTLAMA_QUERY_CURSOR_SECRET", CURSOR_SECRET)
    get_query_settings.cache_clear()


def _record(batch, slot, *, template="job_finished", state="READY", attempts=3, pattern=None):
    """One structured OTLP log record. A deliberate local copy of the
    capture suite's own `_structured`, extended with this suite's
    `pattern` field -- that helper hard-codes the two field names its own
    templates declare."""
    entry = batch.log_records.add()
    entry.time_unix_nano = (1_790_000_000 + slot) * 1_000_000_000
    entries = entry.body.kvlist_value.values
    entries.add(key="factlama.capture.template_id").value.string_value = template
    field_value = entries.add(key="factlama.capture.fields").value
    field_value.kvlist_value.SetInParent()
    fields = field_value.kvlist_value.values
    if template == "job_finished":
        fields.add(key="state").value.string_value = state
        fields.add(key="attempts").value.int_value = attempts
    elif template == LITERAL_TEMPLATE:
        fields.add(key="pattern").value.string_value = pattern or LITERAL_PATTERN
    return entry


async def _ingest(records, *, token="REDACTED", service_name="capture-service"):
    """Ingest `records` (a list of `_record` keyword dicts) through the
    real collector in one batch, and return the rendered body for each
    `(log_id)` as stored, newest `effective_event_time` first."""
    request = ExportLogsServiceRequest()
    resource = request.resource_logs.add()
    resource.resource.attributes.add(key="service.name").value.string_value = service_name
    batch = resource.scope_logs.add()
    for spec in records:
        _record(batch, **spec)
    async with _ingress() as client:
        response = await client.post(
            "/v1/logs",
            content=request.SerializeToString(),
            headers={**HEADER, "Authorization": f"Bearer {token}"},
        )
    assert response.status_code == 200, response.text


async def _present_rows(engine):
    """Every stored `(log_id, effective_event_time)` whose body is
    `PRESENT`, newest first -- the order a search returns them in."""
    async with engine.connect() as conn:
        return (
            await conn.execute(
                select(normalized_logs.c.log_id, normalized_logs.c.effective_event_time)
                .join(log_content, normalized_logs.c.log_id == log_content.c.log_id)
                .where(log_content.c.body_status == "PRESENT")
                .order_by(
                    normalized_logs.c.effective_event_time.desc(),
                    normalized_logs.c.log_id.desc(),
                )
            )
        ).all()


def _window(*, hours_before=1, hours_after=1):
    since = _EVENT_BASE - timedelta(hours=hours_before)
    until = _EVENT_BASE + timedelta(hours=hours_after)
    return {
        "since": since.isoformat().replace("+00:00", "Z"),
        "until": until.isoformat().replace("+00:00", "Z"),
    }


async def _search(engine, *, key=READ_KEY, **body):
    """POST the real search route against the real store.

    `enforce_log_lifecycle_admission` is overridden, exactly as the slice
    1 read suite does: that gate is independently tested at HTTP level in
    `tests/test_query_api_log_lifecycle_admission.py` (which also asserts
    this route actually carries it), and leaving it live here would mean
    every search test also depended on the authority fixture's deployment
    state."""
    store = PostgresTelemetryStore(engine, content_keyring=_keyring())
    app.dependency_overrides[get_telemetry_store] = lambda: store
    app.dependency_overrides[enforce_log_lifecycle_admission] = lambda: None
    payload = {"window": _window(), "search_text": "", **body}
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://query"
        ) as client:
            return await client.post(
                "/v0.1/ai/logs/search",
                json=payload,
                headers={"Authorization": f"Bearer {key}", "X-Request-Id": "req-search"},
            )
    finally:
        app.dependency_overrides.clear()


async def _audits(engine, *, operation="SEARCH"):
    async with engine.connect() as conn:
        return (
            await conn.execute(
                select(log_content_access_audit)
                .where(log_content_access_audit.c.operation == operation)
                .order_by(log_content_access_audit.c.occurred_at)
            )
        ).all()


# ------------------------------------------------------- literal matching


async def test_a_literal_substring_match_releases_bodies_and_audits_the_released_ids(
    search_authority, engine, monkeypatch
):
    await _ingest(
        [
            {"slot": 1, "state": "READY", "attempts": 1},
            {"slot": 2, "state": "WAITING", "attempts": 2},
            {"slot": 3, "state": "READY", "attempts": 3},
        ]
    )
    _configure(monkeypatch)

    response = await _search(engine, search_text="WAITING")

    assert response.status_code == 200, response.text
    body = response.json()
    assert [item["body"] for item in body["items"]] == [
        "Reviewed job finished with WAITING after 2 attempts"
    ]
    [item] = body["items"]
    assert item["body_status"] == "PRESENT"
    assert (item["project_id"], item["application_id"]) == ("p", "a")
    # Section 6: no-store at every relay.
    assert response.headers["cache-control"] == "no-store"
    # The scan covered every eligible record, not just the match.
    assert body["scan"]["exhausted"] is True
    assert body["scan"]["scanned_record_count"] == 3
    assert body["next_cursor"] is None

    [audit] = await _audits(engine)
    assert audit.operation == "SEARCH"
    assert audit.outcome == "RELEASED"
    assert audit.released_log_ids == [item["log_id"]]
    assert audit.log_id is None
    assert (audit.project_id, audit.application_id) == ("p", "a")
    assert audit.request_id == "req-search"
    assert len(audit.actor_fingerprint) == 32 and READ_KEY not in audit.actor_fingerprint
    assert audit.retention_cutoff_at > audit.occurred_at


async def test_empty_search_text_applies_no_text_restriction(search_authority, engine, monkeypatch):
    await _ingest([{"slot": 1, "attempts": 1}, {"slot": 2, "state": "WAITING", "attempts": 2}])
    _configure(monkeypatch)

    body = (await _search(engine, search_text="")).json()

    assert len(body["items"]) == 2
    assert body["scan"]["exhausted"] is True
    [audit] = await _audits(engine)
    assert sorted(audit.released_log_ids) == sorted(item["log_id"] for item in body["items"])


async def test_matching_is_case_sensitive(search_authority, engine, monkeypatch):
    """ADR-025 Section 6: "case-sensitive literal substring ... no Unicode
    normalization". `waiting` must not find `WAITING`."""
    await _ingest([{"slot": 1, "state": "WAITING", "attempts": 1}])
    _configure(monkeypatch)

    assert (await _search(engine, search_text="WAITING")).json()["items"]
    lowered = (await _search(engine, search_text="waiting")).json()
    assert lowered["items"] == []
    # A zero-match page over a fully scanned window is a complete answer.
    assert lowered["scan"]["exhausted"] is True
    assert lowered["next_cursor"] is None


@pytest.mark.parametrize(
    "fragment",
    ['100% _done_ "ok" C:\\path', "100%", "_done_", '"ok"', "C:\\path", "% _"],
)
async def test_percent_underscore_quote_and_backslash_are_ordinary_characters(
    search_authority, engine, monkeypatch, fragment
):
    """ADR-025 Section 6: "`%`, `_`, quotes and backslashes are ordinary
    characters". Each fragment is a literal substring of the stored body,
    so each must match exactly one record -- a LIKE-style implementation
    would treat `%`/`_` as wildcards and a regex one would choke on the
    backslash."""
    await _ingest([{"slot": 1, "template": LITERAL_TEMPLATE}])
    _configure(monkeypatch)

    items = (await _search(engine, search_text=fragment)).json()["items"]

    assert [item["body"] for item in items] == [f"query failed: {LITERAL_PATTERN}"]


async def test_a_wildcard_does_not_match_text_it_would_match_as_a_pattern(
    search_authority, engine, monkeypatch
):
    """The converse of the test above, and the one that actually fails on
    a LIKE implementation: `%done%` is not a substring of the stored body
    (which contains `_done_`), so it must find nothing. Asserting only
    that literal characters MATCH would pass even if they were being
    interpreted as wildcards."""
    await _ingest([{"slot": 1, "template": LITERAL_TEMPLATE}])
    _configure(monkeypatch)

    assert (await _search(engine, search_text="%done%")).json()["items"] == []


async def test_filters_combine_with_and(search_authority, engine, monkeypatch):
    await _ingest([{"slot": 1, "state": "WAITING", "attempts": 1}])
    _configure(monkeypatch)

    matched = await _search(engine, search_text="WAITING", service_name="capture-service")
    assert len(matched.json()["items"]) == 1

    # Same text, a service that did not produce it: AND, not OR.
    other = await _search(engine, search_text="WAITING", service_name="some-other-service")
    assert other.json()["items"] == []

    # An explicit null means "only the unknown-value rows", which this
    # record is not -- distinct from omitting the dimension entirely.
    unknown_only = await _search(engine, search_text="WAITING", service_name=None)
    assert unknown_only.json()["items"] == []


# ------------------------------------------------- the two denials, audited


async def test_a_missing_read_grant_denies_without_scanning_and_is_audited(
    search_authority, engine, monkeypatch
):
    await _ingest([{"slot": 1, "state": "WAITING"}])
    _configure(monkeypatch)

    response = await _search(engine, search_text="WAITING", key=NO_READ_KEY)

    assert response.status_code == 403
    assert response.json()["error"]["code"] == "FORBIDDEN"
    assert response.headers["cache-control"] == "no-store"
    [audit] = await _audits(engine)
    assert audit.outcome == "DENIED_NO_READ_GRANT"
    # An empty list, not SQL NULL: a denied execution released nothing,
    # and NULL is reserved for a single-record read.
    assert audit.released_log_ids == []


async def test_a_capture_downgrade_denies_searching_historical_bodies(
    search_authority, engine, monkeypatch
):
    """The search-side counterpart of the capture profile's own acceptance
    test (a): the body is still physically present and decryptable, and
    denial comes from CURRENT policy."""
    await _ingest([{"slot": 1, "state": "WAITING"}])
    _configure(monkeypatch)
    assert (await _search(engine, search_text="WAITING")).json()["items"]

    response = await _search(engine, search_text="WAITING", key=METADATA_ONLY_READ_KEY)

    assert response.status_code == 403
    outcomes = {row.outcome for row in await _audits(engine)}
    assert "DENIED_CAPTURE_NOT_CONTENT_BEARING" in outcomes


async def test_a_denial_reveals_nothing_about_what_matched(search_authority, engine, monkeypatch):
    """A denial must not differ depending on whether anything would have
    matched -- otherwise the response itself is a body-derived count."""
    await _ingest([{"slot": 1, "state": "WAITING"}])
    _configure(monkeypatch)

    would_match = await _search(engine, search_text="WAITING", key=NO_READ_KEY)
    would_not_match = await _search(engine, search_text="nothing-like-this", key=NO_READ_KEY)

    assert would_match.status_code == would_not_match.status_code == 403
    assert would_match.json() == would_not_match.json()


async def test_another_applications_credential_finds_nothing(search_authority, engine, monkeypatch):
    """Exact stored scope is a query predicate. A credential for a
    different application must see a complete, empty, fully-scanned
    result -- the same answer it would get if the record did not exist."""
    await _ingest([{"slot": 1, "state": "WAITING"}])
    _configure(monkeypatch)

    body = (await _search(engine, search_text="WAITING", key=OTHER_SCOPE_READ_KEY)).json()

    assert body["items"] == []
    assert body["scan"]["scanned_record_count"] == 0
    assert body["scan"]["exhausted"] is True
    [audit] = await _audits(engine)
    assert audit.outcome == "NO_CONTENT_RELEASED"
    assert audit.released_log_ids == []
    assert audit.application_id == "other-app"


# ----------------------------------------------------- availability states


@pytest.mark.parametrize(
    "mutation",
    [
        pytest.param({"expires_at": _EVENT_BASE - timedelta(days=365)}, id="expired"),
        pytest.param({"body_status": "DELETED"}, id="deleted"),
        pytest.param({"body_status": "REDACTED"}, id="redacted"),
    ],
)
async def test_unavailable_bodies_are_never_scanned_or_reported(
    search_authority, engine, monkeypatch, mutation
):
    """ADR-025 Section 5/6: expiry is decided before decryption, and
    unavailable content must not be recoverable "through snippets or
    counts". `scanned_record_count == 0` is the load-bearing assertion:
    an implementation that fetched the row, decrypted it and then dropped
    the match would still report having scanned it.

    This is the one place the suite mutates an ingested row rather than
    producing the state through the Collector -- the Collector cannot emit
    an expired or deleted row at ingestion time."""
    await _ingest([{"slot": 1, "state": "WAITING"}])
    _configure(monkeypatch)
    async with engine.begin() as conn:
        await conn.execute(update(log_content).values(**mutation))

    body = (await _search(engine, search_text="WAITING")).json()

    assert body["items"] == []
    assert body["scan"]["scanned_record_count"] == 0
    assert body["scan"]["scanned_byte_count"] == 0
    assert body["scan"]["exhausted"] is True


async def test_an_undecryptable_body_is_skipped_without_breaking_the_search(
    search_authority, engine, monkeypatch
):
    """A `PRESENT` row this process cannot decrypt (here: a key id the
    keyring does not retain) must not fail the request, must not match,
    and must not stop the scan from finding the records it CAN read.

    It still consumes a record's worth of scan budget and contributes no
    plaintext bytes, which is what the counts below pin."""
    await _ingest(
        [
            {"slot": 1, "state": "WAITING", "attempts": 1},
            {"slot": 2, "state": "WAITING", "attempts": 2},
        ]
    )
    _configure(monkeypatch)
    rows = await _present_rows(engine)
    async with engine.begin() as conn:
        await conn.execute(
            update(log_content)
            .where(log_content.c.log_id == rows[0].log_id)
            .values(key_id="a-key-this-deployment-never-had")
        )

    body = (await _search(engine, search_text="WAITING")).json()

    assert [item["log_id"] for item in body["items"]] == [rows[1].log_id]
    assert body["scan"]["scanned_record_count"] == 2
    assert body["scan"]["exhausted"] is True


# --------------------------------------------------------- audit integrity


async def test_the_audit_row_never_contains_the_body_or_the_search_text(
    search_authority, engine, monkeypatch
):
    """Section 5: audit "without storing body text, search text, raw
    credentials or body-derived hashes" -- asserted against every stored
    column value, including the JSONB released-id list, rather than
    trusting the column list."""
    await _ingest([{"slot": 1, "state": "WAITING"}])
    _configure(monkeypatch)
    rendered = "Reviewed job finished with WAITING after 3 attempts"

    assert (await _search(engine, search_text="WAITING")).status_code == 200

    [audit] = await _audits(engine)
    serialized = json.dumps(
        {key: str(value) for key, value in audit._mapping.items()}, ensure_ascii=False
    )
    assert rendered not in serialized
    assert "WAITING" not in serialized
    assert READ_KEY not in serialized


async def test_an_audit_that_cannot_persist_releases_nothing(search_authority, engine, monkeypatch):
    """Section 5: "If audit persistence fails, release neither content nor
    body-derived matches/counts." Both halves are asserted -- no items AND
    no scan counts anywhere in the response."""
    await _ingest([{"slot": 1, "state": "WAITING"}])
    _configure(monkeypatch)
    # Slice 1's own mechanism, reused verbatim: the rule lets the
    # always-false CHECK be attached, then dropping it leaves a table that
    # rejects every new insert. The `engine` fixture rebuilds the schema
    # per test, so there is nothing to undo afterwards.
    async with engine.begin() as conn:
        await conn.execute(
            text(
                "CREATE RULE no_search_audit AS ON INSERT TO log_content_access_audit "
                "DO INSTEAD NOTHING"
            )
        )
        await conn.execute(
            text(
                "ALTER TABLE log_content_access_audit "
                "ADD CONSTRAINT audit_insert_blocked CHECK (false) NOT VALID"
            )
        )
        await conn.execute(text("DROP RULE no_search_audit ON log_content_access_audit"))

    response = await _search(engine, search_text="WAITING")

    assert response.status_code == 503, response.text
    assert response.json()["error"]["code"] == "DEPENDENCY_UNAVAILABLE"
    assert "items" not in response.text and "scanned_record_count" not in response.text
    assert response.headers["cache-control"] == "no-store"


# ------------------------------------------------------------ route bounds


@pytest.mark.parametrize(
    "payload, field",
    [
        pytest.param({"window": _window(hours_before=25)}, "window", id="window_over_24h"),
        pytest.param({"search_text": "x" * 257}, "search_text", id="text_over_256"),
        pytest.param({"limit": 101}, "limit", id="limit_over_100"),
        pytest.param({"limit": 0}, "limit", id="limit_zero"),
    ],
)
async def test_the_search_routes_own_bounds_are_enforced(
    search_authority, engine, monkeypatch, payload, field
):
    """The search route's bounds, not the metadata routes' 90-day/200-row
    ones. A 25-hour window is well inside what `GET /v0.1/ai/evaluations`
    accepts and must still be refused here."""
    _configure(monkeypatch)

    response = await _search(engine, **{"search_text": "x", **payload})

    # 400 from the route's own check, or 422 from pydantic's field
    # constraints -- both are refusals before any scan, which is what
    # matters; the distinction is which layer caught it.
    assert response.status_code in (400, 422), response.text
    assert field in response.text
    assert await _audits(engine) == []


# --------------------------------------------------- scan budget mechanics


async def test_the_predicted_plaintext_size_matches_real_ciphertext(
    search_authority, engine, monkeypatch
):
    """The byte budget is enforced BEFORE a plaintext exists, from the
    ciphertext's length -- so that prediction has to be exact, not
    modelled. Checked against ciphertext the real Collector wrote with
    the real AES-256-GCM path rather than against a restatement of the
    tag size."""
    await _ingest([{"slot": 1, "state": "WAITING", "attempts": 4}])
    rendered = "Reviewed job finished with WAITING after 4 attempts"
    async with engine.connect() as conn:
        ciphertext = (await conn.execute(select(log_content.c.ciphertext))).scalar_one()

    assert _predicted_plaintext_bytes(ciphertext) == len(rendered.encode("utf-8"))


async def test_a_record_budget_stop_reports_a_partial_scan_with_a_continuation(
    search_authority, engine, monkeypatch
):
    """Exercises the RECORD budget mechanism with the budget lowered to 1,
    not the accepted 10,000 figure (which no fixture of this size can
    reach, and which is a Phase 5 capacity question).

    The page that stops is honest about it in three ways at once:
    `exhausted=false`, a mandatory continuation, and a scan count that
    reflects only what it really scanned."""
    await _ingest(
        [
            {"slot": 1, "state": "READY", "attempts": 1},
            {"slot": 2, "state": "READY", "attempts": 2},
            {"slot": 3, "state": "READY", "attempts": 3},
        ]
    )
    _configure(monkeypatch)
    monkeypatch.setattr(backend_module, "LOG_SEARCH_MAX_SCANNED_RECORDS", 1)

    first = (await _search(engine, search_text="nothing-matches-this")).json()

    assert first["items"] == []
    assert first["scan"] == {
        "scanned_record_count": 1,
        "scanned_byte_count": 49,
        "exhausted": False,
    }
    # A zero-match partial page MUST still carry a usable continuation --
    # `log_search_response.schema.json`'s own
    # "budget_exhausted_no_match_yet" case.
    assert first["next_cursor"] is not None

    second = (
        await _search(engine, search_text="nothing-matches-this", cursor=first["next_cursor"])
    ).json()
    assert second["scan"]["scanned_record_count"] == 1
    assert second["scan"]["exhausted"] is False
    assert second["next_cursor"] is not None

    # Both pages are audited as real executions that released nothing.
    assert [row.outcome for row in await _audits(engine)] == [
        "NO_CONTENT_RELEASED",
        "NO_CONTENT_RELEASED",
    ]
    assert [row.released_log_ids for row in await _audits(engine)] == [[], []]


async def test_a_byte_budget_stop_reports_a_partial_scan_with_a_continuation(
    search_authority, engine, monkeypatch
):
    """The BYTE budget's own stop, with the budget lowered to one body's
    worth. Separate from the record budget because ADR-025 specifies them
    as two independent limits, "whichever is reached first" -- a single
    test covering one of them would leave the other unexercised."""
    await _ingest(
        [
            {"slot": 1, "state": "READY", "attempts": 1},
            {"slot": 2, "state": "READY", "attempts": 2},
        ]
    )
    _configure(monkeypatch)
    # One rendered READY body is 49 UTF-8 bytes, so a 60-byte budget
    # admits exactly one and refuses the second (49 + 49 > 60).
    monkeypatch.setattr(backend_module, "LOG_SEARCH_MAX_SCANNED_BYTES", 60)

    first = (await _search(engine, search_text="attempts")).json()

    assert len(first["items"]) == 1
    assert first["scan"]["scanned_record_count"] == 1
    assert first["scan"]["scanned_byte_count"] == 49
    assert first["scan"]["exhausted"] is False
    assert first["next_cursor"] is not None


async def test_the_page_cap_is_its_own_stopping_condition(search_authority, engine, monkeypatch):
    """Hitting the page size is independent of either scan budget, and
    also requires a continuation: rows past the last match were never
    examined, so the window is not exhausted."""
    await _ingest(
        [
            {"slot": 1, "state": "READY", "attempts": 1},
            {"slot": 2, "state": "READY", "attempts": 2},
            {"slot": 3, "state": "READY", "attempts": 3},
        ]
    )
    _configure(monkeypatch)

    page = (await _search(engine, search_text="attempts", limit=2)).json()

    assert len(page["items"]) == 2
    assert page["scan"]["exhausted"] is False
    assert page["next_cursor"] is not None
    [audit] = await _audits(engine)
    assert audit.released_log_ids == [item["log_id"] for item in page["items"]]


# ----------------------------------------------------- slice 3: cursors


async def test_every_match_is_reachable_exactly_once_across_pages(
    search_authority, engine, monkeypatch
):
    """Matches beyond the first page are reachable, in the committed
    `(effective_event_time, log_id)` order, with no record returned twice
    and none skipped. Asserted against the full stored set rather than
    against a count, so a duplicate and an omission cannot cancel out."""
    await _ingest([{"slot": slot, "state": "READY", "attempts": 1} for slot in range(1, 6)])
    _configure(monkeypatch)
    expected = [row.log_id for row in await _present_rows(engine)]
    assert len(expected) == 5

    seen: list[str] = []
    cursor = None
    for _ in range(10):  # a bound, so a non-terminating cursor fails loudly
        page = (await _search(engine, search_text="attempts", limit=2, cursor=cursor)).json()
        seen.extend(item["log_id"] for item in page["items"])
        cursor = page["next_cursor"]
        if cursor is None:
            break
    assert cursor is None, "pagination did not terminate"
    assert seen == expected


async def test_a_late_arrival_does_not_enter_an_in_progress_page_sequence(
    search_authority, engine, monkeypatch
):
    """ADR-025 Section 6: "later arrivals do not reshuffle an in-progress
    query". The watermark is fixed on page 1, so a record committed
    between pages is excluded from this sequence entirely -- and visible
    to a fresh search, which is the other half of the requirement."""
    await _ingest([{"slot": 2, "state": "READY", "attempts": 1}])
    _configure(monkeypatch)
    first = (await _search(engine, search_text="attempts", limit=1)).json()
    assert len(first["items"]) == 1
    assert first["next_cursor"] is not None

    # A LATER record (slot 1 sorts after slot 2 descending, so it would
    # land on page 2 if it were eligible at all).
    await _ingest([{"slot": 1, "state": "READY", "attempts": 2}])

    second = (
        await _search(engine, search_text="attempts", limit=1, cursor=first["next_cursor"])
    ).json()
    assert second["items"] == []
    assert second["scan"]["exhausted"] is True
    assert second["next_cursor"] is None

    fresh = (await _search(engine, search_text="attempts")).json()
    assert len(fresh["items"]) == 2


async def test_a_record_deleted_between_pages_is_not_released(
    search_authority, engine, monkeypatch
):
    """Expiry, deletion and authorization are rechecked on continuation
    rather than frozen with the dataset -- the watermark fixes which
    records the sequence covers, not whether they are still readable."""
    await _ingest(
        [
            {"slot": 1, "state": "READY", "attempts": 1},
            {"slot": 2, "state": "READY", "attempts": 2},
        ]
    )
    _configure(monkeypatch)
    rows = await _present_rows(engine)
    first = (await _search(engine, search_text="attempts", limit=1)).json()
    assert [item["log_id"] for item in first["items"]] == [rows[0].log_id]

    async with engine.begin() as conn:
        await conn.execute(
            update(log_content)
            .where(log_content.c.log_id == rows[1].log_id)
            .values(body_status="DELETED", ciphertext=None, nonce=None, key_id=None)
        )

    second = (
        await _search(engine, search_text="attempts", limit=1, cursor=first["next_cursor"])
    ).json()
    assert second["items"] == []
    assert second["scan"]["scanned_record_count"] == 0
    assert second["scan"]["exhausted"] is True


async def test_a_grant_revoked_between_pages_denies_the_continuation(
    search_authority, engine, monkeypatch
):
    await _ingest(
        [
            {"slot": 1, "state": "READY", "attempts": 1},
            {"slot": 2, "state": "READY", "attempts": 2},
        ]
    )
    _configure(monkeypatch)
    first = (await _search(engine, search_text="attempts", limit=1)).json()

    # The same cursor, presented by a credential with no read grant. The
    # cursor itself is intact; authorization is rechecked regardless --
    # "a body reference is not authorization", and neither is a cursor.
    response = await _search(
        engine, search_text="attempts", limit=1, cursor=first["next_cursor"], key=NO_READ_KEY
    )
    assert response.status_code == 403


@pytest.mark.parametrize(
    "change",
    [
        pytest.param({"search_text": "different"}, id="changed_text"),
        pytest.param({"service_name": "capture-service"}, id="added_filter"),
        pytest.param({"window": _window(hours_after=2)}, id="changed_window"),
        pytest.param({"project_id": "other-project"}, id="changed_project"),
    ],
)
async def test_a_changed_request_cannot_reuse_a_cursor(
    search_authority, engine, monkeypatch, change
):
    """ADR-025 Section 6: "Reject modified filters... Filter changes reset
    pagination." Each change is rejected with a 400, never silently
    applied against the old position."""
    await _ingest(
        [
            {"slot": 1, "state": "READY", "attempts": 1},
            {"slot": 2, "state": "READY", "attempts": 2},
        ]
    )
    _configure(monkeypatch)
    first = (await _search(engine, search_text="attempts", limit=1)).json()

    response = await _search(
        engine,
        **{"search_text": "attempts", "limit": 1, "cursor": first["next_cursor"], **change},
    )

    assert response.status_code in (400, 403), response.text


async def test_a_tampered_cursor_is_rejected(search_authority, engine, monkeypatch):
    await _ingest(
        [
            {"slot": 1, "state": "READY", "attempts": 1},
            {"slot": 2, "state": "READY", "attempts": 2},
        ]
    )
    _configure(monkeypatch)
    first = (await _search(engine, search_text="attempts", limit=1)).json()

    raw = json.loads(base64.urlsafe_b64decode(first["next_cursor"].encode()))
    raw["payload"]["ingestion_high_water_mark"] = 10**9
    tampered = base64.urlsafe_b64encode(json.dumps(raw).encode()).decode()

    response = await _search(engine, search_text="attempts", limit=1, cursor=tampered)
    assert response.status_code == 400
    assert "integrity" in response.json()["error"]["message"]


async def test_a_cursor_from_a_superseded_deployment_generation_is_rejected(
    search_authority, engine, monkeypatch
):
    """`docs/log-lifecycle-control.md`'s promotion step 4: "Rotate the
    cursor-signing generation so all pre-restore cursors are rejected."

    A promoted candidate re-issues ingestion sequence values from its own
    rebuilt counters, so a pre-promotion cursor's watermark and position
    would address different rows -- which is why this is refused rather
    than resumed, even though every other bound field still matches."""
    await _ingest(
        [
            {"slot": 1, "state": "READY", "attempts": 1},
            {"slot": 2, "state": "READY", "attempts": 2},
        ]
    )
    _configure(monkeypatch)
    first = (await _search(engine, search_text="attempts", limit=1)).json()
    assert first["next_cursor"] is not None

    current = int(os_environ_generation())
    monkeypatch.setenv("FACTLAMA_LOG_AUTHORITY_EXPECTED_GENERATION", str(current + 1))
    get_query_settings.cache_clear()

    response = await _search(engine, search_text="attempts", limit=1, cursor=first["next_cursor"])
    assert response.status_code == 400
    assert "superseded deployment generation" in response.json()["error"]["message"]


def os_environ_generation() -> str:
    import os

    return os.environ["FACTLAMA_LOG_AUTHORITY_EXPECTED_GENERATION"]


async def test_an_expired_cursor_is_rejected(search_authority, engine, monkeypatch):
    """The 1-hour `CURSOR_TTL`, asserted by moving the clock the cursor
    module reads rather than by waiting an hour or by hand-forging a
    payload -- so the real `expires_at` the real encoder wrote is what
    gets judged."""
    await _ingest(
        [
            {"slot": 1, "state": "READY", "attempts": 1},
            {"slot": 2, "state": "READY", "attempts": 2},
        ]
    )
    _configure(monkeypatch)
    first = (await _search(engine, search_text="attempts", limit=1)).json()

    import query.api.cursor as cursor_module

    real_datetime = cursor_module.datetime

    class _LaterClock(real_datetime):
        @classmethod
        def now(cls, tz=None):
            return real_datetime.now(tz) + CURSOR_TTL + timedelta(minutes=1)

    monkeypatch.setattr(cursor_module, "datetime", _LaterClock)
    response = await _search(engine, search_text="attempts", limit=1, cursor=first["next_cursor"])

    assert response.status_code == 400
    assert "expired" in response.json()["error"]["message"]


async def test_the_minted_cursor_payload_matches_the_published_contract(
    search_authority, engine, monkeypatch
):
    """`log_search_cursor.schema.json` exists so the binding requirement
    is executable rather than prose. That only holds if what is actually
    SIGNED is what the schema describes -- so this validates a cursor the
    real route minted, decoded from the wire, against the published
    schema, and then checks the two fields a schema cannot express
    (`deployment_generation` is the live one, `query_version` is this
    build's)."""
    validator = _cursor_validator()
    if validator is None:
        pytest.skip("factlama-architecture checkout not available")
    await _ingest(
        [
            {"slot": 1, "state": "READY", "attempts": 1},
            {"slot": 2, "state": "READY", "attempts": 2},
        ]
    )
    _configure(monkeypatch)

    page = (await _search(engine, search_text="attempts", limit=1)).json()
    payload = json.loads(base64.urlsafe_b64decode(page["next_cursor"].encode()))["payload"]

    assert sorted(validator.iter_errors(payload), key=lambda e: list(e.path)) == []
    assert payload["query_version"] == LOG_SEARCH_QUERY_VERSION
    assert payload["deployment_generation"] == int(os_environ_generation())
    # Never the search text, and never an unkeyed hash of it.
    assert "attempts" not in json.dumps(payload)
    assert payload["search_text_hmac"] != "attempts"


def _cursor_validator():
    from tests.architecture_repo import require

    contracts = require(
        "factlama-observability/contracts", gate="The ADR-025 search-cursor contract suite"
    )
    common = require("contracts/v0.1/schemas", gate="The ADR-025 search-cursor contract suite")
    if contracts is None or common is None:
        return None
    from jsonschema import Draft202012Validator
    from referencing import Registry, Resource
    from referencing.jsonschema import DRAFT202012

    resources = []
    for schema_dir in (contracts / "schemas", common):
        for schema_path in schema_dir.glob("*.schema.json"):
            resource = Resource.from_contents(
                json.loads(schema_path.read_text()), default_specification=DRAFT202012
            )
            resources.append((resource.id(), resource))
    schema = json.loads((contracts / "schemas" / "log_search_cursor.schema.json").read_text())
    return Draft202012Validator(schema, registry=Registry().with_resources(resources))


# ------------------------------------- the response contract, end to end


async def test_the_real_response_validates_against_the_accepted_schema(
    search_authority, engine, monkeypatch
):
    validator = _response_validator()
    if validator is None:
        pytest.skip("factlama-architecture checkout not available")
    await _ingest(
        [
            {"slot": 1, "state": "READY", "attempts": 1},
            {"slot": 2, "state": "WAITING", "attempts": 2},
        ]
    )
    _configure(monkeypatch)

    for payload in (
        {"search_text": ""},  # a complete page with matches
        {"search_text": "no-such-text"},  # a complete page with none
        {"search_text": "", "limit": 1},  # a page-capped page with a cursor
    ):
        response = await _search(engine, **payload)
        assert response.status_code == 200, response.text
        errors = sorted(validator.iter_errors(response.json()), key=lambda e: list(e.path))
        assert errors == [], f"{payload}: {[e.message for e in errors]}"


def _response_validator():
    from tests.architecture_repo import require

    contracts = require(
        "factlama-observability/contracts", gate="The ADR-025 log-search contract suite"
    )
    common = require("contracts/v0.1/schemas", gate="The ADR-025 log-search contract suite")
    if contracts is None or common is None:
        return None
    from jsonschema import Draft202012Validator
    from referencing import Registry, Resource
    from referencing.jsonschema import DRAFT202012

    resources = []
    for schema_dir in (contracts / "schemas", common):
        for schema_path in schema_dir.glob("*.schema.json"):
            resource = Resource.from_contents(
                json.loads(schema_path.read_text()), default_specification=DRAFT202012
            )
            resources.append((resource.id(), resource))
    schema = json.loads((contracts / "schemas" / "log_search_response.schema.json").read_text())
    return Draft202012Validator(schema, registry=Registry().with_resources(resources))


async def test_real_audit_rows_validate_against_the_accepted_audit_contract(
    search_authority, engine, monkeypatch
):
    """The gap that let the audit table and
    `log_content_access_audit.schema.json` drift apart until 2026-11-28:
    nothing ever validated a stored row against the contract.

    The projection below IS the mapping that schema's own description
    specifies (four renamed columns, plus a supplied `schema_version`),
    applied to every row three different operations wrote -- a released
    search, a zero-match search, a denial, and a single-record read."""
    validator = _audit_validator()
    if validator is None:
        pytest.skip("factlama-architecture checkout not available")
    await _ingest([{"slot": 1, "state": "WAITING"}])
    _configure(monkeypatch)

    await _search(engine, search_text="WAITING")
    await _search(engine, search_text="no-such-text")
    await _search(engine, search_text="WAITING", key=NO_READ_KEY)
    log_id = (await _present_rows(engine))[0].log_id
    store = PostgresTelemetryStore(engine, content_keyring=_keyring())
    app.dependency_overrides[get_telemetry_store] = lambda: store
    app.dependency_overrides[enforce_log_lifecycle_admission] = lambda: None
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://query"
        ) as client:
            await client.post(
                "/v0.1/ai/logs/content",
                json={"log_id": log_id, "project_id": "p", "application_id": "a"},
                headers={"Authorization": f"Bearer {READ_KEY}"},
            )
    finally:
        app.dependency_overrides.clear()

    async with engine.connect() as conn:
        rows = (await conn.execute(select(log_content_access_audit))).all()
    assert len(rows) == 4
    operations = {row.operation for row in rows}
    assert operations == {"SEARCH", "READ_CONTENT"}
    for row in rows:
        record = _audit_contract_projection(row)
        errors = sorted(validator.iter_errors(record), key=lambda e: list(e.path))
        assert errors == [], f"{record}: {[e.message for e in errors]}"


def _audit_contract_projection(row) -> dict:
    """`log_content_access_audit.schema.json`'s own stored-column
    projection, applied exactly. Written as one explicit mapping rather
    than a loop over `row._mapping`, so a column added to the table
    without a field on the contract (or the reverse) shows up as a failing
    assertion below rather than being carried through silently."""
    record = {
        "schema_version": "0.1",
        "audit_id": row.audit_id,
        "tenant_id": row.tenant_id,
        "authorized_project_id": row.project_id,
        "authorized_application_id": row.application_id,
        "operation": row.operation,
        "credential_fingerprint": row.actor_fingerprint,
        "request_id": row.request_id,
        "accessed_at": row.occurred_at.astimezone(timezone.utc).isoformat().replace("+00:00", "Z"),
        "retention_cutoff_at": row.retention_cutoff_at.astimezone(timezone.utc)
        .isoformat()
        .replace("+00:00", "Z"),
        "outcome": row.outcome,
    }
    if row.operation == "READ_CONTENT":
        record["log_id"] = row.log_id
    else:
        record["released_log_ids"] = row.released_log_ids
    # Every column the table has is accounted for above; this is what
    # makes the projection a real check rather than a selective copy.
    assert set(row._mapping) == {
        "audit_id",
        "tenant_id",
        "project_id",
        "application_id",
        "actor_fingerprint",
        "request_id",
        "operation",
        "log_id",
        "released_log_ids",
        "outcome",
        "occurred_at",
        "retention_cutoff_at",
    }
    return record


def _audit_validator():
    from tests.architecture_repo import require

    contracts = require(
        "factlama-observability/contracts", gate="The ADR-025 access-audit contract suite"
    )
    common = require("contracts/v0.1/schemas", gate="The ADR-025 access-audit contract suite")
    if contracts is None or common is None:
        return None
    from jsonschema import Draft202012Validator
    from referencing import Registry, Resource
    from referencing.jsonschema import DRAFT202012

    resources = []
    for schema_dir in (contracts / "schemas", common):
        for schema_path in schema_dir.glob("*.schema.json"):
            resource = Resource.from_contents(
                json.loads(schema_path.read_text()), default_specification=DRAFT202012
            )
            resources.append((resource.id(), resource))
    schema = json.loads(
        (contracts / "schemas" / "log_content_access_audit.schema.json").read_text()
    )
    return Draft202012Validator(schema, registry=Registry().with_resources(resources))


# ----------------------------------------------------- migration 0020


_MIGRATION_0020 = (
    Path(__file__).resolve().parents[2]
    / "storage"
    / "migrations"
    / "versions"
    / "0020_adr025_audit_released_log_ids.py"
)


def _load_migration_0020():
    spec = importlib.util.spec_from_file_location("adr025_migration_0020", _MIGRATION_0020)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


async def test_migration_0020_downgrade_refuses_to_discard_released_ids(engine):
    """Driving the real `downgrade()` through Alembic's own `Operations`
    context on a real connection, not a copy of its SQL -- the refusal has
    to hold for the code an operator actually runs.

    A populated row blocks the drop (it is audit evidence recoverable from
    nowhere else); a table with only `READ_CONTENT` rows, where the column
    is legitimately NULL, downgrades cleanly."""

    def _downgrade(sync_conn):
        with Operations.context(MigrationContext.configure(sync_conn)):
            _load_migration_0020().downgrade()

    def _upgrade(sync_conn):
        with Operations.context(MigrationContext.configure(sync_conn)):
            _load_migration_0020().upgrade()

    base = {
        "tenant_id": "t",
        "actor_fingerprint": "fp",
        "operation": "SEARCH",
        "outcome": "NO_CONTENT_RELEASED",
        "occurred_at": datetime.now(timezone.utc),
        "retention_cutoff_at": datetime.now(timezone.utc) + timedelta(days=90),
    }
    async with engine.begin() as conn:
        await conn.execute(
            insert(log_content_access_audit).values(
                audit_id="a-search", released_log_ids=[], **base
            )
        )
    async with engine.begin() as conn:
        with pytest.raises(RuntimeError, match="refusing to downgrade"):
            await conn.run_sync(_downgrade)

    # Only rows that actually populated the column block it.
    async with engine.begin() as conn:
        await conn.execute(
            update(log_content_access_audit).values(
                released_log_ids=None, operation="READ_CONTENT", log_id="l", outcome="NOT_FOUND"
            )
        )
    async with engine.begin() as conn:
        await conn.run_sync(_downgrade)
    async with engine.begin() as conn:
        await conn.run_sync(_upgrade)


# ------------------------------------------- expiry DURING a scan


async def test_a_body_that_expires_during_the_scan_is_not_released(
    search_authority, engine, monkeypatch
):
    """Independent review (2026-11-29, blocker 1): a body that expires
    between the chunk's eligibility query and its own turn to be
    decrypted was still released.

    The eligibility SQL judges a whole chunk at one instant; the
    decryption then walks that chunk one record at a time. Anything that
    expires in between was already fetched, and nothing re-checked it.
    ADR-025 Section 5 says reads check expiry *before decryption* -- for
    every record, not once per batch.

    **The interleaving is forced, not raced.** A scripted clock returns
    one instant to the eligibility query and a later one to everything
    after it, so the victim is genuinely eligible when the chunk is
    selected and genuinely expired when its turn arrives. That is the
    exact ordering the defect needs, made deterministic instead of
    waited for.

    Both halves are asserted: the expired record is withheld, AND its
    unexpired sibling is still released -- otherwise a fix that simply
    stopped returning anything would pass."""
    await _ingest(
        [
            {"slot": 1, "state": "WAITING", "attempts": 1},
            {"slot": 2, "state": "WAITING", "attempts": 2},
        ]
    )
    _configure(monkeypatch)
    rows = await _present_rows(engine)
    assert len(rows) == 2
    # Descending order: rows[0] is decrypted first, rows[1] second.
    survivor, victim = rows[0].log_id, rows[1].log_id

    # The victim expires 5 seconds after the eligibility query's instant,
    # so the query includes it and the later per-record check must not.
    base = datetime.now(timezone.utc)
    async with engine.begin() as conn:
        await conn.execute(
            update(log_content)
            .where(log_content.c.log_id == victim)
            .values(expires_at=base + timedelta(seconds=5))
        )

    real_datetime = backend_module.datetime
    calls: list[int] = []

    class _ScriptedClock(real_datetime):
        @classmethod
        def now(cls, tz=None):
            calls.append(1)
            # Call 1 is the chunk's own eligibility instant; everything
            # after it happens "later", which is the whole point.
            return base if len(calls) == 1 else base + timedelta(seconds=10)

    monkeypatch.setattr(backend_module, "datetime", _ScriptedClock)

    body = (await _search(engine, search_text="WAITING")).json()

    released = [item["log_id"] for item in body["items"]]
    assert victim not in released, (
        "a body that expired between the eligibility query and its own decryption was released"
    )
    assert released == [survivor]
    # The victim WAS fetched and examined -- it counts against the scan
    # budget like any other record the scan had to look at, which is also
    # what stops a pathological dataset from doing unbounded work while
    # reporting nothing scanned.
    assert body["scan"]["scanned_record_count"] == 2
    assert body["scan"]["exhausted"] is True
