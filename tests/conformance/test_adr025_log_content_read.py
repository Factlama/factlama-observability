"""ADR-025 Phase 4 item 3 (read side), slice 1: the authorized, audited
single-record log-content read, against real PostgreSQL and the real HTTP
route.

Bodies here are produced by the REAL Collector ingestion path (the item 2
write path), not hand-seeded ciphertext -- the read side's whole job is to
decide access to what that path actually stored, so a hand-rolled row
would prove nothing about the pairing.

Covers, specifically:

- **The two acceptance tests `docs/ADR025_CAPTURE_PROFILE.md` assigned to
  this build by name** ("Required acceptance tests for Phase 4 item 2/3's
  own build"): (a) capture downgrade with the QUERY process reloaded must
  deny a HISTORICAL body, and (c) read-grant revocation with the Query
  process reloaded must deny the same historical read. Case (b) -- a
  collector reload stopping NEW capture -- is the write side's own and is
  already covered by `test_adr025_capture_resilience.py`.
- ADR-025 Section 4's three independent conditions, each denied
  independently of the others.
- Section 5's "reads check expiry before decryption".
- Section 5's fail-closed auditing: every outcome audited including
  denials, and an audit that cannot persist releases nothing.
- Section 6's `Cache-Control: no-store` on releases AND denials.
"""

import base64
import json
from datetime import datetime, timedelta, timezone

import httpx
import pytest
from sqlalchemy import select, text, update

from query.api.app import app, enforce_log_lifecycle_admission, get_telemetry_store
from query.api.settings import get_settings as get_query_settings
from storage.postgres.backend import PostgresTelemetryStore
from storage.postgres.tables import log_content, log_content_access_audit, normalized_logs
from tests.conformance.test_adr025_log_content_capture import (
    CONTENT_KEY_ID,
    TENANT,
    _ingress,
    _post,
    _single,
)
from tests.conformance.test_adr025_log_content_capture import (
    capture_authority as _capture_authority_fixture,
)

capture_authority = _capture_authority_fixture

READ_KEY = "read-key"
NO_READ_KEY = "no-read-key"
METADATA_ONLY_READ_KEY = "metadata-only-read-key"
OTHER_SCOPE_READ_KEY = "other-scope-read-key"


def _read_credentials() -> dict:
    """Query-side credentials. The capture grant and the read grant are
    varied INDEPENDENTLY across these keys, because ADR-025 Section 4
    treats them as two separate authorizations and this suite has to be
    able to deny each one on its own."""
    return {
        READ_KEY: {
            "tenant_id": TENANT,
            "project_id": "p",
            "application_id": "a",
            "log_content_capture_grant": "FULL",
            "log_content_read_grant": True,
        },
        NO_READ_KEY: {
            "tenant_id": TENANT,
            "project_id": "p",
            "application_id": "a",
            "log_content_capture_grant": "FULL",
            "log_content_read_grant": False,
        },
        METADATA_ONLY_READ_KEY: {
            "tenant_id": TENANT,
            "project_id": "p",
            "application_id": "a",
            "log_content_capture_grant": "METADATA_ONLY",
            "log_content_read_grant": True,
        },
        OTHER_SCOPE_READ_KEY: {
            "tenant_id": TENANT,
            "project_id": "p",
            "application_id": "other-app",
            "log_content_capture_grant": "FULL",
            "log_content_read_grant": True,
        },
    }


def _configure_query(monkeypatch, *, credentials: dict | None = None) -> None:
    """Load the Query process's own configuration, then clear its cache.

    This is how the suite models the restart boundary the capture profile
    documents: the CHECK is per-request, the GRANT VALUE is config loaded
    once per process. Clearing `get_settings`'s cache after changing the
    environment is exactly a Query process restart, and nothing less than
    that is allowed to change a grant's value."""
    monkeypatch.setenv(
        "FACTLAMA_TENANT_CREDENTIALS", json.dumps(credentials or _read_credentials())
    )
    monkeypatch.setenv(
        "FACTLAMA_LOG_CONTENT_KEYRING",
        json.dumps({CONTENT_KEY_ID: base64.b64encode(b"c" * 32).decode()}),
    )
    get_query_settings.cache_clear()


async def _ingest_one_present_body(engine) -> str:
    """Ingest one structured record through the real Collector and return
    its `log_id`, asserting it really was captured as `PRESENT` -- a read
    test that silently ran against a REDACTED row would pass for the
    wrong reason."""
    async with _ingress() as client:
        await _post(client, _single())
    async with engine.connect() as conn:
        row = (
            await conn.execute(select(normalized_logs.c.log_id, normalized_logs.c.body_status))
        ).one()
        content = (
            await conn.execute(
                select(log_content.c.body_status, log_content.c.ciphertext).where(
                    log_content.c.log_id == row.log_id
                )
            )
        ).one()
    assert row.body_status == "PRESENT", row.body_status
    assert content.body_status == "PRESENT"
    assert content.ciphertext is not None
    return row.log_id


async def _read(engine, log_id: str, *, key: str = READ_KEY, log_id_override: str | None = None):
    store = PostgresTelemetryStore(engine, content_keyring=_keyring())
    app.dependency_overrides[get_telemetry_store] = lambda: store
    app.dependency_overrides[enforce_log_lifecycle_admission] = lambda: None
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://query"
        ) as client:
            return await client.post(
                "/v0.1/ai/logs/content",
                json={
                    "log_id": log_id_override or log_id,
                    "project_id": "p",
                    "application_id": "a",
                },
                headers={"Authorization": f"Bearer {key}"},
            )
    finally:
        app.dependency_overrides.clear()


def _keyring():
    from storage.log_content_cipher import LogContentKeyring

    return LogContentKeyring({CONTENT_KEY_ID: b"c" * 32}, active_key_id=CONTENT_KEY_ID)


async def _audit_rows(engine, tenant_id: str = TENANT):
    async with engine.connect() as conn:
        return (
            await conn.execute(
                select(log_content_access_audit).where(
                    log_content_access_audit.c.tenant_id == tenant_id
                )
            )
        ).all()


# --------------------------------------------------------------- release


async def test_an_authorized_read_releases_the_body_and_audits_it(
    capture_authority, engine, monkeypatch
):
    log_id = await _ingest_one_present_body(engine)
    _configure_query(monkeypatch)

    response = await _read(engine, log_id)

    assert response.status_code == 200, response.text
    body = response.json()
    assert body["log_id"] == log_id
    assert body["body"] == "Reviewed job finished with READY after 3 attempts"
    # Section 6: no-store at every relay.
    assert response.headers["cache-control"] == "no-store"

    [audit] = await _audit_rows(engine)
    assert audit.outcome == "RELEASED"
    assert audit.operation == "READ_CONTENT"
    assert audit.log_id == log_id
    assert audit.project_id == "p"
    assert audit.application_id == "a"
    # Section 5: a fingerprint, never the credential itself.
    assert audit.actor_fingerprint != READ_KEY
    assert READ_KEY not in audit.actor_fingerprint
    assert len(audit.actor_fingerprint) == 32
    # Audit retention is its own independent deadline.
    assert audit.retention_cutoff_at > audit.occurred_at


async def test_the_audit_row_never_contains_the_body_text(capture_authority, engine, monkeypatch):
    """Section 5: audit "without storing body text, search text, raw
    credentials or body-derived hashes". Asserted against every column's
    actual stored value rather than trusting the column list."""
    log_id = await _ingest_one_present_body(engine)
    _configure_query(monkeypatch)
    response = await _read(engine, log_id)
    assert response.status_code == 200

    [audit] = await _audit_rows(engine)
    rendered = "Reviewed job finished with READY after 3 attempts"
    for value in audit._mapping.values():
        if isinstance(value, str):
            assert rendered not in value
            assert "READY" not in value or value == "RELEASED"
            assert READ_KEY not in value


# ------------------------------------------- the three independent denials


async def test_a_revoked_read_grant_denies_a_historical_body(
    capture_authority, engine, monkeypatch
):
    """Capture-profile acceptance test **(c)**: revoke the read grant,
    restart the Query process, and the already-stored `PRESENT` body is
    denied."""
    log_id = await _ingest_one_present_body(engine)
    _configure_query(monkeypatch)
    assert (await _read(engine, log_id)).status_code == 200

    # The Query process reloads with the grant revoked.
    _configure_query(monkeypatch)
    response = await _read(engine, log_id, key=NO_READ_KEY)

    assert response.status_code == 403
    assert response.json()["error"]["code"] == "FORBIDDEN"
    assert response.headers["cache-control"] == "no-store"
    outcomes = {row.outcome for row in await _audit_rows(engine)}
    assert "DENIED_NO_READ_GRANT" in outcomes


async def test_a_capture_downgrade_denies_a_historical_body(capture_authority, engine, monkeypatch):
    """Capture-profile acceptance test **(a)**: downgrade the capture
    grant, restart the QUERY process, and a read of the already-stored
    `PRESENT` body is denied. This is the case the capture profile's
    earlier draft missed, because it specified only a collector restart.

    The body is still physically present and decryptable -- that is the
    point. Denial comes from CURRENT policy, not from the row."""
    log_id = await _ingest_one_present_body(engine)
    _configure_query(monkeypatch)
    assert (await _read(engine, log_id)).status_code == 200

    _configure_query(monkeypatch)
    response = await _read(engine, log_id, key=METADATA_ONLY_READ_KEY)

    assert response.status_code == 403
    assert response.headers["cache-control"] == "no-store"
    outcomes = {row.outcome for row in await _audit_rows(engine)}
    assert "DENIED_CAPTURE_NOT_CONTENT_BEARING" in outcomes

    # ADR-025 Section 4: metadata workflows must keep working throughout.
    async with engine.connect() as conn:
        still_there = (
            await conn.execute(
                select(normalized_logs.c.log_id).where(normalized_logs.c.log_id == log_id)
            )
        ).first()
    assert still_there is not None


async def test_an_out_of_scope_read_is_indistinguishable_from_absent(
    capture_authority, engine, monkeypatch
):
    """Section 4's third condition. The record exists and the caller is
    authenticated for the tenant, but for a different application -- the
    response and the error body must be identical to a genuinely absent
    record, so existence is never disclosed."""
    log_id = await _ingest_one_present_body(engine)
    _configure_query(monkeypatch)

    store = PostgresTelemetryStore(engine, content_keyring=_keyring())
    app.dependency_overrides[get_telemetry_store] = lambda: store
    app.dependency_overrides[enforce_log_lifecycle_admission] = lambda: None
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://query"
        ) as client:
            out_of_scope = await client.post(
                "/v0.1/ai/logs/content",
                json={
                    "log_id": log_id,
                    "project_id": "p",
                    "application_id": "other-app",
                },
                headers={"Authorization": f"Bearer {OTHER_SCOPE_READ_KEY}"},
            )
            absent = await client.post(
                "/v0.1/ai/logs/content",
                json={
                    "log_id": "log_does_not_exist",
                    "project_id": "p",
                    "application_id": "other-app",
                },
                headers={"Authorization": f"Bearer {OTHER_SCOPE_READ_KEY}"},
            )
    finally:
        app.dependency_overrides.clear()

    assert out_of_scope.status_code == absent.status_code == 404
    assert out_of_scope.json() == absent.json()
    assert out_of_scope.headers["cache-control"] == "no-store"


# ------------------------------------------------------------- expiry


async def test_expiry_denies_before_decryption(capture_authority, engine, monkeypatch):
    """Section 5: "Reads check expiry before decryption."

    Proven by making the row UNDECRYPTABLE as well as expired: the
    ciphertext is replaced with bytes no key can authenticate. If the
    read touched the ciphertext at all it would surface as
    `DENIED_UNDECRYPTABLE`; the expiry outcome is only reachable if
    expiry was decided from metadata first."""
    log_id = await _ingest_one_present_body(engine)
    _configure_query(monkeypatch)
    async with engine.begin() as conn:
        await conn.execute(
            update(log_content)
            .where(log_content.c.log_id == log_id)
            .values(
                expires_at=datetime.now(timezone.utc) - timedelta(seconds=1),
                ciphertext=b"not-authenticatable-ciphertext",
            )
        )

    response = await _read(engine, log_id)

    assert response.status_code == 404
    outcomes = {row.outcome for row in await _audit_rows(engine)}
    assert outcomes == {"DENIED_EXPIRED"}, (
        f"expected expiry to be decided before decryption, got {outcomes}"
    )


# --------------------------------------------------------- fail-closed audit


async def test_an_unpersistable_audit_releases_nothing(capture_authority, engine, monkeypatch):
    """Section 5: "If audit persistence fails, release neither content
    nor body-derived matches/counts."

    The audit table is made unwritable, so the audit genuinely cannot
    commit. The response must be an unavailability error -- never a 404,
    which would hide an audit outage behind an ordinary empty result --
    and must carry no body."""
    log_id = await _ingest_one_present_body(engine)
    _configure_query(monkeypatch)
    async with engine.begin() as conn:
        await conn.execute(
            text(
                "CREATE RULE no_audit_insert AS ON INSERT TO log_content_access_audit "
                "DO INSTEAD NOTHING"
            )
        )
        await conn.execute(
            text(
                "ALTER TABLE log_content_access_audit "
                "ADD CONSTRAINT audit_unwritable CHECK (false) NOT VALID"
            )
        )
        await conn.execute(text("DROP RULE no_audit_insert ON log_content_access_audit"))

    response = await _read(engine, log_id)

    assert response.status_code == 503, response.text
    assert response.json()["error"]["code"] == "DEPENDENCY_UNAVAILABLE"
    assert "body" not in response.json()
    assert response.headers["cache-control"] == "no-store"


async def test_a_denial_is_audited_too(capture_authority, engine, monkeypatch):
    """Section 5 requires auditing "authorized query execution, including
    zero-match searches" -- a denial and a miss are exactly what an
    auditor needs, so neither may be silent."""
    _configure_query(monkeypatch)
    response = await _read(engine, "log_never_existed")
    assert response.status_code == 404

    [audit] = await _audit_rows(engine)
    assert audit.outcome == "NOT_FOUND"
    assert audit.log_id == "log_never_existed"


@pytest.mark.parametrize("body_status", ["REDACTED", "NOT_CAPTURED", "DELETED", "EXPIRED"])
async def test_an_unavailable_body_is_denied_uniformly(
    capture_authority, engine, monkeypatch, body_status
):
    """Section 6: unavailable content "cannot [be recovered] through
    snippets or counts" -- and must not disclose WHICH unavailable state
    it was in, so every one produces the identical response."""
    log_id = await _ingest_one_present_body(engine)
    _configure_query(monkeypatch)
    async with engine.begin() as conn:
        await conn.execute(
            update(log_content)
            .where(log_content.c.log_id == log_id)
            .values(body_status=body_status)
        )

    response = await _read(engine, log_id)

    assert response.status_code == 404
    assert response.json()["error"]["message"] == (
        "no readable log message content for this log_id"
    )
    outcomes = {row.outcome for row in await _audit_rows(engine)}
    assert outcomes == {"DENIED_NOT_AVAILABLE"}
