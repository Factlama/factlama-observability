"""ADR-025 Phase 4's audit-expiry item: bounded deletion of access-audit
rows past their OWN recorded retention cutoff, against real PostgreSQL
and the real admin route.

ADR-025 Section 5: "Define audit retention independently from body
retention before implementation." Independence is the thing most of this
file is about, and it runs in both directions -- a body that expires or is
deleted must leave its audit row alone, and an audit row reaching its
cutoff must say nothing about the body it describes. Both are asserted
against real rows rather than argued from the code's shape.

The cutoff is a property of the ROW, written from the retention period
configured at the time of the access. That is what makes a later
configuration change unable to retroactively shorten an obligation, and
it is why the sweep takes no operator-chosen cutoff at all.
"""

import json
from datetime import datetime, timedelta, timezone

import httpx
import pytest
from sqlalchemy import select, update

from query.api.app import (
    app,
    authenticate_admin,
    enforce_log_lifecycle_admission,
    get_telemetry_store,
)
from query.api.settings import get_settings as get_query_settings
from storage.backend import (
    LOG_ACCESS_AUDIT_CLEANUP_BATCH_SIZE_MAX,
    LOG_ACCESS_AUDIT_CLEANUP_BATCH_SIZE_MIN,
)
from storage.postgres.backend import PostgresTelemetryStore
from storage.postgres.tables import log_content, log_content_access_audit
from tests.conformance.test_adr025_log_content_capture import (
    capture_authority as _capture_authority_fixture,
)
from tests.conformance.test_adr025_log_content_read import READ_KEY, _keyring
from tests.conformance.test_adr025_log_search import (
    _configure,
    _ingest,
    _present_rows,
    _search,
)
from tests.conformance.test_adr025_log_search import (
    search_authority as _search_authority_fixture,
)

capture_authority = _capture_authority_fixture
search_authority = _search_authority_fixture

ADMIN_TOKEN = "audit-cleanup-admin-token"


async def _cleanup(engine, *, authenticated=True, **body):
    """Call the real admin cleanup route.

    `authenticate_admin` is overridden rather than configured with a
    token, except in the one test that checks the route is actually
    guarded -- that check belongs to a single test, not to every test's
    setup."""
    store = PostgresTelemetryStore(engine)
    app.dependency_overrides[get_telemetry_store] = lambda: store
    if authenticated:
        app.dependency_overrides[authenticate_admin] = lambda: None
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://query"
        ) as client:
            return await client.post("/v0.1/admin/log-access-audit/cleanup", json=body)
    finally:
        app.dependency_overrides.clear()


async def _audit_ids(engine) -> set[str]:
    async with engine.connect() as conn:
        return {
            row.audit_id
            for row in (await conn.execute(select(log_content_access_audit.c.audit_id))).all()
        }


async def _set_cutoff(engine, audit_id: str, cutoff: datetime) -> None:
    async with engine.begin() as conn:
        await conn.execute(
            update(log_content_access_audit)
            .where(log_content_access_audit.c.audit_id == audit_id)
            .values(retention_cutoff_at=cutoff)
        )


async def _one_audited_search(engine, monkeypatch) -> str:
    """Produce one real audit row through the real search route, and
    return its id."""
    await _ingest([{"slot": 1, "state": "WAITING"}])
    _configure(monkeypatch)
    assert (await _search(engine, search_text="WAITING")).status_code == 200
    (audit_id,) = await _audit_ids(engine)
    return audit_id


# ---------------------------------------------------- the cutoff is the row's


async def test_a_row_is_deleted_only_once_its_own_cutoff_is_reached(
    search_authority, engine, monkeypatch
):
    audit_id = await _one_audited_search(engine, monkeypatch)
    async with engine.connect() as conn:
        cutoff = (
            await conn.execute(select(log_content_access_audit.c.retention_cutoff_at))
        ).scalar_one()

    # One second before its cutoff: retained.
    before = await _cleanup(engine, now=(cutoff - timedelta(seconds=1)).isoformat())
    assert before.status_code == 200, before.text
    assert before.json()["deleted_count"] == 0
    assert await _audit_ids(engine) == {audit_id}

    # At its cutoff: eligible. The boundary is inclusive, matching the
    # `retention_cutoff_at <= now` predicate -- the retention period has
    # elapsed at that instant, not one second after it.
    at = await _cleanup(engine, now=cutoff.isoformat())
    assert at.json()["deleted_count"] == 1
    assert await _audit_ids(engine) == set()


async def test_each_row_is_governed_by_the_retention_configured_when_it_was_written(
    search_authority, engine, monkeypatch
):
    """A configuration change cannot retroactively move an existing row's
    deadline, because the sweep reads the stored cutoff and never
    recomputes one.

    Two rows written under two different configured retentions, swept at
    one instant: the short-retention row goes and the long-retention one
    stays, even though the process's CURRENT configuration is the long
    one for both."""
    await _ingest([{"slot": 1, "state": "WAITING"}])
    _configure(monkeypatch)
    monkeypatch.setenv("FACTLAMA_LOG_ACCESS_AUDIT_RETENTION_SECONDS", "60")
    get_query_settings.cache_clear()
    assert (await _search(engine, search_text="WAITING")).status_code == 200
    (short_id,) = await _audit_ids(engine)

    monkeypatch.setenv("FACTLAMA_LOG_ACCESS_AUDIT_RETENTION_SECONDS", str(90 * 24 * 3600))
    get_query_settings.cache_clear()
    assert (await _search(engine, search_text="WAITING")).status_code == 200
    long_id = next(iter(await _audit_ids(engine) - {short_id}))

    swept = await _cleanup(
        engine, now=(datetime.now(timezone.utc) + timedelta(hours=1)).isoformat()
    )

    assert swept.json()["deleted_count"] == 1
    assert await _audit_ids(engine) == {long_id}


# --------------------------------------------------------- independence


async def test_body_expiry_and_deletion_leave_the_audit_row_untouched(
    search_authority, engine, monkeypatch
):
    """The question an auditor asks -- who read what, when -- outlives the
    content. An expired, then deleted, then entirely absent body must not
    remove the record that someone read it."""
    audit_id = await _one_audited_search(engine, monkeypatch)

    async with engine.begin() as conn:
        await conn.execute(
            update(log_content).values(expires_at=datetime.now(timezone.utc) - timedelta(days=1))
        )
    assert await _audit_ids(engine) == {audit_id}

    async with engine.begin() as conn:
        await conn.execute(
            update(log_content).values(
                body_status="DELETED", ciphertext=None, nonce=None, key_id=None
            )
        )
    assert await _audit_ids(engine) == {audit_id}

    # And a sweep run while the body is gone still honors the audit's own
    # cutoff rather than inheriting the body's.
    assert (await _cleanup(engine)).json()["deleted_count"] == 0
    assert await _audit_ids(engine) == {audit_id}


async def test_audit_expiry_leaves_the_body_untouched(search_authority, engine, monkeypatch):
    """The other direction, which is just as easy to get wrong: the sweep
    must not join to, cascade into, or otherwise touch `log_content`."""
    audit_id = await _one_audited_search(engine, monkeypatch)
    async with engine.connect() as conn:
        before = (await conn.execute(select(log_content))).all()
    assert len(before) == 1 and before[0].body_status == "PRESENT"

    await _set_cutoff(engine, audit_id, datetime.now(timezone.utc) - timedelta(seconds=1))
    assert (await _cleanup(engine)).json()["deleted_count"] == 1

    async with engine.connect() as conn:
        after = (await conn.execute(select(log_content))).all()
    assert len(after) == 1
    assert after[0].body_status == "PRESENT"
    assert after[0].ciphertext == before[0].ciphertext


async def test_the_body_stays_readable_after_its_audit_rows_expire(
    search_authority, engine, monkeypatch
):
    """Independence, end to end through the real routes: once every audit
    row for a body has been swept, a fresh authorized search still finds
    it and writes a fresh audit row. An implementation that coupled the
    two would either have deleted the body or stopped auditing."""
    audit_id = await _one_audited_search(engine, monkeypatch)
    await _set_cutoff(engine, audit_id, datetime.now(timezone.utc) - timedelta(seconds=1))
    assert (await _cleanup(engine)).json()["deleted_count"] == 1
    assert await _audit_ids(engine) == set()

    body = (await _search(engine, search_text="WAITING")).json()

    assert len(body["items"]) == 1
    assert len(await _audit_ids(engine)) == 1


# ------------------------------------------------------- bounded per call


async def test_the_sweep_is_bounded_per_call_and_reports_when_it_is_drained(
    search_authority, engine, monkeypatch
):
    """`deleted_count < limit` is the drained signal a scheduled caller
    relies on, so a backlog is drained by repeated bounded calls rather
    than by one long transaction."""
    await _ingest([{"slot": slot, "state": "WAITING"} for slot in range(1, 4)])
    _configure(monkeypatch)
    for _ in range(3):
        assert (await _search(engine, search_text="WAITING")).status_code == 200
    expired = datetime.now(timezone.utc) - timedelta(seconds=1)
    for audit_id in await _audit_ids(engine):
        await _set_cutoff(engine, audit_id, expired)
    assert len(await _audit_ids(engine)) == 3

    first = await _cleanup(engine, limit=2)
    assert first.json()["deleted_count"] == 2
    assert len(await _audit_ids(engine)) == 1

    second = await _cleanup(engine, limit=2)
    assert second.json()["deleted_count"] == 1  # < limit: drained
    assert await _audit_ids(engine) == set()

    third = await _cleanup(engine, limit=2)
    assert third.json()["deleted_count"] == 0


@pytest.mark.parametrize(
    "limit",
    [
        0,
        -1,
        LOG_ACCESS_AUDIT_CLEANUP_BATCH_SIZE_MAX + 1,
        1_000_000_000,
    ],
)
async def test_an_out_of_range_limit_is_refused_at_the_route(engine, limit):
    response = await _cleanup(engine, limit=limit)
    assert response.status_code == 422, response.text


@pytest.mark.parametrize("limit", [0, -1, LOG_ACCESS_AUDIT_CLEANUP_BATCH_SIZE_MAX + 1])
async def test_an_out_of_range_limit_is_refused_at_the_storage_port_too(engine, limit):
    """Defense in depth: a direct caller of the port never reaches the
    route's validation, and an unbounded delete is exactly what this
    method exists to avoid."""
    store = PostgresTelemetryStore(engine)
    with pytest.raises(ValueError, match="outside the allowed range"):
        await store.delete_expired_log_content_access_audits(
            now=datetime.now(timezone.utc), limit=limit
        )
    assert LOG_ACCESS_AUDIT_CLEANUP_BATCH_SIZE_MIN == 1


async def test_the_cleanup_route_requires_the_admin_token(engine, monkeypatch):
    """A retention sweep deletes audit evidence, so it is an operator
    action -- never reachable with a tenant credential or none at all."""
    monkeypatch.setenv("FACTLAMA_ADMIN_TOKEN", ADMIN_TOKEN)
    get_query_settings.cache_clear()

    unauthenticated = await _cleanup(engine, authenticated=False)
    assert unauthenticated.status_code == 401

    store = PostgresTelemetryStore(engine)
    app.dependency_overrides[get_telemetry_store] = lambda: store
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://query"
        ) as client:
            authorized = await client.post(
                "/v0.1/admin/log-access-audit/cleanup",
                json={},
                headers={"Authorization": f"Bearer {ADMIN_TOKEN}"},
            )
    finally:
        app.dependency_overrides.clear()
    assert authorized.status_code == 200, authorized.text


async def test_the_sweep_does_not_depend_on_the_lifecycle_authority(engine, monkeypatch):
    """A retention obligation must still be satisfiable during an
    authority outage: these rows are already past the deadline recorded
    on them, and deleting them is local maintenance, not log traffic.

    Asserted structurally AND behaviourally -- the route does not carry
    the admission dependency, and a call with no admission override
    (which is what an unconfigured/unreachable authority looks like to
    every gated route) still succeeds."""
    route = next(
        r for r in app.routes if getattr(r, "path", None) == "/v0.1/admin/log-access-audit/cleanup"
    )
    dependency_calls = {d.call for d in route.dependant.dependencies}
    assert enforce_log_lifecycle_admission not in dependency_calls

    store = PostgresTelemetryStore(engine)
    app.dependency_overrides[get_telemetry_store] = lambda: store
    app.dependency_overrides[authenticate_admin] = lambda: None
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://query"
        ) as client:
            response = await client.post("/v0.1/admin/log-access-audit/cleanup", json={})
    finally:
        app.dependency_overrides.clear()
    assert response.status_code == 200


async def test_read_audits_expire_on_the_same_independent_schedule(
    search_authority, engine, monkeypatch
):
    """Both operations' rows are governed identically. A sweep must not
    quietly apply only to the shape it was built alongside."""
    await _ingest([{"slot": 1, "state": "WAITING"}])
    _configure(monkeypatch)
    log_id = (await _present_rows(engine))[0].log_id
    store = PostgresTelemetryStore(engine, content_keyring=_keyring())
    app.dependency_overrides[get_telemetry_store] = lambda: store
    app.dependency_overrides[enforce_log_lifecycle_admission] = lambda: None
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://query"
        ) as client:
            read = await client.post(
                "/v0.1/ai/logs/content",
                json={"log_id": log_id, "project_id": "p", "application_id": "a"},
                headers={"Authorization": f"Bearer {READ_KEY}"},
            )
    finally:
        app.dependency_overrides.clear()
    assert read.status_code == 200, read.text
    (audit_id,) = await _audit_ids(engine)
    async with engine.connect() as conn:
        operation = (await conn.execute(select(log_content_access_audit.c.operation))).scalar_one()
    assert operation == "READ_CONTENT"

    await _set_cutoff(engine, audit_id, datetime.now(timezone.utc) - timedelta(seconds=1))
    assert (await _cleanup(engine)).json()["deleted_count"] == 1


async def test_an_invalid_now_is_rejected_rather_than_defaulted(engine):
    """A malformed `now` must not silently fall back to the current
    instant: that would turn a typo in a scheduled job into an
    unintended immediate sweep."""
    response = await _cleanup(engine, now="not-a-timestamp")
    assert response.status_code == 400
    assert json.loads(response.text)["error"]["code"] == "INVALID_ARGUMENT"
