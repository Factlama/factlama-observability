"""ADR-025 Phase 4 item 2 acceptance tests, written before the capture path.

Exercise the Collector through its production lifespan and existing OTLP
endpoint. Assert durable outcomes on PostgreSQL. The content key environment
names follow the existing retirement and InteractionStore keyring convention.
Content reads and text search have their own item 3 acceptance tests.
"""

import asyncio
import base64
import json
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone

import httpx
import pytest
import pytest_asyncio
from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import (
    ExportLogsServiceRequest,
    ExportLogsServiceResponse,
)
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest
from sqlalchemy import select, text, update
from sqlalchemy.engine import make_url

from collector.ingress.app import app as collector
from collector.ingress.settings import get_settings
from collector.processing.log_retirement_identity import key_fingerprint
from lifecycle.postgres.backend import AttestedEvidenceVerifier, PostgresLogLifecycleAuthorityStore
from lifecycle.records import EvidenceAssertion, EvidenceAssertionCode
from operations.log_admission import DeploymentAdmissionGate
from schemas.tenancy import TenantContext
from storage.postgres.backend import PostgresTelemetryStore
from storage.postgres.incarnation import (
    PostgresDatabaseIncarnationReader,
    install_initial_local_incarnation,
)
from storage.postgres.tables import log_content, normalized_logs
from tests.conformance.conftest import _asyncpg_url
from tests.conformance.test_restore_promotion import _attest_and_promote, _reconcile_and_finalize

DEPLOYMENT = "item-2"
INCARNATION = "item-2-source"
TENANT = "capture-tenant"
OTHER = "metadata-tenant"
RETIREMENT_KEY = b"r" * 32
TTL_SECONDS = 3600
CONTENT_KEY_ID = "log-body-test-key"
TEMPLATE_ID = "job_finished"
RENDERED = "Reviewed job finished with READY after 3 attempts"
REJECTED_VALUE = "synthetic_value_outside_enum"
TEMPLATE_KEY = "factlama.capture.template_id"
FIELDS_KEY = "factlama.capture.fields"
TEMPLATES = {
    TEMPLATE_ID: {
        "version": 1,
        "text": "Reviewed job finished with {state} after {attempts} attempts",
        "fields": {
            "state": {"kind": "ENUM", "enum_values": ["READY", "WAITING"]},
            "attempts": {"kind": "COUNT", "max_count": 5},
        },
    },
    "byte_limit": {
        "version": 1,
        "text": "{chunk}" * 1024 + "{state}",
        "fields": {
            "chunk": {"kind": "ENUM", "enum_values": ["é" * 32]},
            "state": {"kind": "ENUM", "enum_values": ["", "x"]},
        },
    },
    "empty_message": {"version": 1, "text": "", "fields": {}},
    "bad_template": {"version": 1, "text": "{unregistered}", "fields": {}},
}
HEADER = {"Content-Type": "application/x-protobuf"}


def _credentials() -> dict:
    credentials = {"default": {"tenant_id": OTHER, "project_id": "p", "application_id": "a"}}
    for grant in ("NONE", "METADATA_ONLY", "REDACTED", "FULL"):
        credentials[grant] = {
            "tenant_id": TENANT,
            "project_id": "p",
            "application_id": "a",
            "log_content_capture_grant": grant,
        }
    return credentials


async def _attest(authority, operation, *codes):
    receipt = await authority.attest_evidence(
        DEPLOYMENT,
        f"attest-{operation}",
        operator_fingerprint="test-operator",
        operation=operation,
        assertions=[EvidenceAssertion(code, "ITEM-2-TEST") for code in codes],
    )
    return [receipt.evidence_id]


async def _fence(authority):
    await authority.begin_fencing(DEPLOYMENT, "begin-fence", operator_fingerprint="test-operator")
    evidence = await _attest(authority, "FENCE_CONFIRM", EvidenceAssertionCode.WORKERS_DRAINED)
    await authority.confirm_fenced(
        DEPLOYMENT, "confirm-fence", operator_fingerprint="test-operator", evidence_ids=evidence
    )
    return evidence


@pytest_asyncio.fixture
async def capture_authority(
    engine, lifecycle_engine, postgres_container, lifecycle_postgres_container, monkeypatch
):
    authority = PostgresLogLifecycleAuthorityStore(
        lifecycle_engine, evidence_verifier=AttestedEvidenceVerifier(lifecycle_engine)
    )
    await install_initial_local_incarnation(
        engine, deployment_id=DEPLOYMENT, incarnation_id=INCARNATION
    )
    registered = await authority.register_deployment(
        DEPLOYMENT, database_incarnation_id=INCARNATION
    )
    for tenant in (TENANT, OTHER):
        await authority.enroll_tenant(
            tenant, f"enroll-{tenant}", operator_fingerprint="test-operator"
        )
    await authority.enroll_retirement_key(
        "retirement",
        "register-retirement-key",
        operator_fingerprint="test-operator",
        sha256_fingerprint=key_fingerprint(RETIREMENT_KEY),
    )
    evidence = await _attest(authority, "REOPEN", EvidenceAssertionCode.READINESS_CONFIRMED)
    serving = await authority.reopen(
        DEPLOYMENT,
        "reopen",
        operator_fingerprint="test-operator",
        expected_fenced_generation=registered.generation,
        readiness_evidence_ids=evidence,
    )
    settings = {
        "FACTLAMA_DATABASE_URL": _asyncpg_url(postgres_container),
        "FACTLAMA_LOG_AUTHORITY_DATABASE_URL": _asyncpg_url(lifecycle_postgres_container),
        "FACTLAMA_LOG_AUTHORITY_DEPLOYMENT_ID": DEPLOYMENT,
        "FACTLAMA_LOG_AUTHORITY_EXPECTED_GENERATION": str(serving.generation),
        "FACTLAMA_TENANT_CREDENTIALS": json.dumps(_credentials()),
        "FACTLAMA_LOG_RETIREMENT_KEYS": json.dumps(
            {"retirement": base64.b64encode(RETIREMENT_KEY).decode()}
        ),
        "FACTLAMA_LOG_RETIREMENT_ACTIVE_KEY_ID": "retirement",
        "FACTLAMA_LOG_BATCH_DIGEST_SECRET": base64.b64encode(b"d" * 32).decode(),
        "FACTLAMA_LOG_CAPTURE_TEMPLATES": json.dumps(TEMPLATES),
        "FACTLAMA_LOG_CONTENT_TTL_SECONDS": str(TTL_SECONDS),
        "FACTLAMA_LOG_CONTENT_KEYS": json.dumps(
            {CONTENT_KEY_ID: base64.b64encode(b"c" * 32).decode()}
        ),
        "FACTLAMA_LOG_CONTENT_ACTIVE_KEY_ID": CONTENT_KEY_ID,
    }
    for key, value in settings.items():
        monkeypatch.setenv(key, value)
    return authority


@asynccontextmanager
async def _ingress() -> AsyncIterator[httpx.AsyncClient]:
    get_settings.cache_clear()
    try:
        async with (
            collector.router.lifespan_context(collector),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=collector), base_url="http://collector"
            ) as client,
        ):
            yield client
    finally:
        get_settings.cache_clear()


def _structured(batch, slot, *, template=TEMPLATE_ID, state="READY", attempts=3):
    record = batch.log_records.add()
    record.time_unix_nano = (1_790_000_000 + slot) * 1_000_000_000
    entries = record.body.kvlist_value.values
    entries.add(key=TEMPLATE_KEY).value.string_value = template
    field_value = entries.add(key=FIELDS_KEY).value
    field_value.kvlist_value.SetInParent()
    fields = field_value.kvlist_value.values
    if template != "empty_message":
        fields.add(key="state").value.string_value = state
    if template == TEMPLATE_ID:
        fields.add(key="attempts").value.int_value = attempts
    elif template == "byte_limit":
        fields.add(key="chunk").value.string_value = "é" * 32
    return record


def _request():
    request = ExportLogsServiceRequest()
    resource = request.resource_logs.add()
    resource.resource.attributes.add(key="service.name").value.string_value = "capture-service"
    return request, resource.scope_logs.add()


def _single(slot=1):
    request, batch = _request()
    _structured(batch, slot)
    return request.SerializeToString()


async def _post(client, body, token="REDACTED", *, rejected=0):
    response = await client.post(
        "/v1/logs", content=body, headers={**HEADER, "Authorization": f"Bearer {token}"}
    )
    assert response.status_code == 200, response.text
    result = ExportLogsServiceResponse.FromString(response.content)
    assert result.partial_success.rejected_log_records == rejected
    return response


async def _rows(engine):
    async with engine.connect() as conn:
        logs = (
            await conn.execute(
                select(normalized_logs).order_by(normalized_logs.c.effective_event_time)
            )
        ).all()
        content = (await conn.execute(select(log_content))).all()
    by_id = {row.log_id: row for row in content}
    return [(log, by_id.get(log.log_id)) for log in logs]


def _present(log, content):
    assert log.body_status == "PRESENT"
    assert content is not None and content.body_status == "PRESENT"
    assert log.capture_mode == content.capture_mode == "REDACTED"
    assert (log.tenant_id, log.project_id, log.application_id) == (
        content.tenant_id,
        content.project_id,
        content.application_id,
    )
    assert content.key_id == CONTENT_KEY_ID
    assert content.payload_version and content.nonce and content.ciphertext
    assert content.expires_at - content.captured_at == timedelta(seconds=TTL_SECONDS)
    assert RENDERED.encode() not in content.ciphertext
    assert RENDERED not in repr(log)
    assert RENDERED not in repr(content)


def _unavailable(log, content, expected=None):
    assert log.body_status != "PRESENT"
    if expected is not None:
        assert log.body_status == expected
    if content is not None:
        assert content.body_status == log.body_status
        assert content.key_id is None
        assert content.payload_version is None
        assert content.nonce is None
        assert content.ciphertext is None


async def test_valid_capture_encrypts_in_separate_rows_and_caps_full(
    capture_authority, engine, caplog, monkeypatch
):
    caplog.set_level(logging.DEBUG, logger="collector")
    caplog.set_level(logging.DEBUG, logger="storage")
    write_batch = PostgresTelemetryStore.commit_log_batch
    rendered_bodies = []

    async def record_rendered_bodies(self, *, tenant_id, digest, candidates, pre_rejected):
        rendered_bodies.extend(candidate.content.body for candidate in candidates)
        return await write_batch(
            self,
            tenant_id=tenant_id,
            digest=digest,
            candidates=candidates,
            pre_rejected=pre_rejected,
        )

    monkeypatch.setattr(PostgresTelemetryStore, "commit_log_batch", record_rendered_bodies)
    before = datetime.now(timezone.utc)
    async with _ingress() as client:
        first = await _post(client, _single())
        second = await _post(client, _single(2), token="FULL")
    after = datetime.now(timezone.utc)
    rows = await _rows(engine)
    assert len(rows) == 2
    for log, content in rows:
        _present(log, content)
        assert before <= content.captured_at <= after
    assert rendered_bodies == [RENDERED, RENDERED]
    assert rows[0][1].nonce != rows[1][1].nonce
    assert rows[0][1].ciphertext != rows[1][1].ciphertext
    assert RENDERED.encode() not in first.content
    assert RENDERED.encode() not in second.content
    assert RENDERED not in caplog.text


@pytest.mark.parametrize("token", ["default", "NONE", "METADATA_ONLY"])
async def test_default_and_lower_grants_persist_metadata_without_payload(
    capture_authority, engine, token
):
    async with _ingress() as client:
        await _post(client, _single(), token=token)
    [(log, content)] = await _rows(engine)
    _unavailable(log, content, "NOT_CAPTURED")
    assert log.service_name == "capture-service"
    assert content is None or content.expires_at is None


@pytest.mark.parametrize(
    ("setting", "replacement"),
    [
        ("FACTLAMA_LOG_CAPTURE_TEMPLATES", None),
        ("FACTLAMA_LOG_CAPTURE_TEMPLATES", "{malformed"),
        ("FACTLAMA_LOG_CONTENT_TTL_SECONDS", None),
        ("FACTLAMA_LOG_CONTENT_TTL_SECONDS", "0"),
        ("FACTLAMA_LOG_CONTENT_TTL_SECONDS", "-1"),
        ("FACTLAMA_LOG_CONTENT_KEYS", None),
    ],
)
async def test_unusable_capture_config_preserves_logs_and_trace_ingestion(
    capture_authority, engine, monkeypatch, setting, replacement
):
    if replacement is None:
        monkeypatch.delenv(setting, raising=True)
    else:
        monkeypatch.setenv(setting, replacement)

    async with _ingress() as client:
        await _post(client, _single())
        traces = ExportTraceServiceRequest()
        span = (
            traces.resource_spans.add()
            .scope_spans.add()
            .spans.add(trace_id=b"t" * 16, span_id=b"s" * 8, name="independent-trace")
        )
        span.start_time_unix_nano = 1_790_000_000_000_000_000
        span.end_time_unix_nano = span.start_time_unix_nano + 1_000_000
        response = await client.post(
            "/v1/traces",
            content=traces.SerializeToString(),
            headers={**HEADER, "Authorization": "Bearer REDACTED"},
        )
        assert response.status_code == 200, response.text

    [(log, content)] = await _rows(engine)
    _unavailable(log, content)
    assert content is None or content.expires_at is None


async def test_mixed_batch_keeps_metadata_and_rejects_invalid_bodies_without_echo(
    capture_authority, engine, caplog
):
    caplog.set_level(logging.DEBUG, logger="collector")
    caplog.set_level(logging.DEBUG, logger="storage")
    request, batch = _request()
    _structured(batch, 1)
    ordinary = _structured(batch, 2)
    ordinary.body.string_value = REJECTED_VALUE
    unrecognized = _structured(batch, 3)
    unrecognized.body.Clear()
    unrecognized.body.kvlist_value.values.add(key="ordinary").value.string_value = REJECTED_VALUE
    _structured(batch, 4, template="unknown-template")
    _structured(batch, 5, template="bad_template")
    _structured(batch, 6, state=REJECTED_VALUE)
    _structured(batch, 7, attempts=6)
    _structured(batch, 8, attempts=-1)
    missing = _structured(batch, 9)
    del missing.body.kvlist_value.values[1].value.kvlist_value.values[1]
    extra = _structured(batch, 10)
    extra.body.kvlist_value.values[1].value.kvlist_value.values.add(
        key="extra"
    ).value.string_value = REJECTED_VALUE
    missing_envelope = _structured(batch, 11)
    del missing_envelope.body.kvlist_value.values[1]
    extra_envelope = _structured(batch, 12)
    extra_envelope.body.kvlist_value.values.add(key="extra").value.string_value = REJECTED_VALUE
    duplicate_envelope = _structured(batch, 13)
    duplicate_envelope.body.kvlist_value.values.add(
        key=TEMPLATE_KEY
    ).value.string_value = TEMPLATE_ID
    duplicate_field = _structured(batch, 14)
    duplicate_field.body.kvlist_value.values[1].value.kvlist_value.values.add(
        key="state"
    ).value.string_value = "READY"
    wrong_kind = _structured(batch, 15)
    wrong_kind.body.kvlist_value.values[1].value.kvlist_value.values[1].value.bool_value = True
    wrong_envelope_kind = _structured(batch, 16)
    wrong_envelope_kind.body.kvlist_value.values[0].value.int_value = 1
    absent = _structured(batch, 17)
    absent.ClearField("body")

    async with _ingress() as client:
        response = await _post(client, request.SerializeToString())
    rows = await _rows(engine)
    assert len(rows) == 17
    _present(*rows[0])
    _unavailable(*rows[1], "REDACTED")
    _unavailable(*rows[2], "NOT_CAPTURED")
    for row in rows[3:16]:
        _unavailable(*row, "REDACTED")
    _unavailable(*rows[16], "NOT_CAPTURED")
    assert REJECTED_VALUE.encode() not in response.content
    assert REJECTED_VALUE not in caplog.text
    assert REJECTED_VALUE not in repr(rows)


async def test_valid_empty_render_is_present_and_encrypted(capture_authority, engine):
    request, batch = _request()
    _structured(batch, 1, template="empty_message")
    async with _ingress() as client:
        await _post(client, request.SerializeToString())
    [row] = await _rows(engine)
    _present(*row)


async def test_rendered_utf8_byte_limit_without_truncation(capture_authority, engine):
    request, batch = _request()
    _structured(batch, 1, template="byte_limit", state="")
    _structured(batch, 2, template="byte_limit", state="x")
    async with _ingress() as client:
        await _post(client, request.SerializeToString())
    exact_limit, over_limit = await _rows(engine)
    _present(*exact_limit)
    _unavailable(*over_limit, "NOT_CAPTURED")


async def test_duplicate_and_concurrent_retries_preserve_first_ciphertext_and_expiry(
    capture_authority, engine, monkeypatch
):
    body = _single()
    find_digest = PostgresTelemetryStore.check_log_batch_digest
    simultaneous_misses = asyncio.Event()
    misses = 0

    async def wait_for_all_prechecks(self, *, tenant_id, digest):
        nonlocal misses
        result = await find_digest(self, tenant_id=tenant_id, digest=digest)
        if result is None:
            misses += 1
            if misses == 3:
                simultaneous_misses.set()
            await asyncio.wait_for(simultaneous_misses.wait(), timeout=5)
        return result

    monkeypatch.setattr(PostgresTelemetryStore, "check_log_batch_digest", wait_for_all_prechecks)
    async with _ingress() as client:
        await asyncio.gather(*(_post(client, body) for _ in range(3)))
        assert misses == 3
        [first] = await _rows(engine)
        _present(*first)
        await _post(client, body)
        assert await _rows(engine) == [first]


async def test_capture_downgrade_after_collector_restart_stops_new_bodies(
    capture_authority, engine, monkeypatch
):
    async with _ingress() as client:
        await _post(client, _single(1))
    credentials = _credentials()
    credentials["REDACTED"]["log_content_capture_grant"] = "METADATA_ONLY"
    monkeypatch.setenv("FACTLAMA_TENANT_CREDENTIALS", json.dumps(credentials))
    async with _ingress() as client:
        await _post(client, _single(2))
    first, second = await _rows(engine)
    _present(*first)
    _unavailable(*second, "NOT_CAPTURED")


async def test_body_write_failure_keeps_metadata_and_retry_does_not_backfill(
    capture_authority, engine
):
    async with engine.begin() as conn:
        await conn.execute(
            text("ALTER TABLE log_content ADD CONSTRAINT deny_payload CHECK (ciphertext IS NULL)")
        )
    body = _single()
    try:
        async with _ingress() as client:
            await _post(client, body)
            [(log, content)] = await _rows(engine)
            _unavailable(log, content)
            async with engine.begin() as conn:
                await conn.execute(text("ALTER TABLE log_content DROP CONSTRAINT deny_payload"))
            await _post(client, body)
            assert await _rows(engine) == [(log, content)]
            await _post(client, _single(2))
            first, second = await _rows(engine)
            _unavailable(*first)
            _present(*second)
    finally:
        async with engine.begin() as conn:
            await conn.execute(
                text("ALTER TABLE log_content DROP CONSTRAINT IF EXISTS deny_payload")
            )


@pytest.mark.parametrize("reason", ["DELETE", "EXPIRE"])
async def test_retirement_clears_encrypted_payload_and_repackaged_ingest_cannot_revive_it(
    capture_authority, engine, monkeypatch, reason
):
    async with _ingress() as client:
        await _post(client, _single())
    [(log, content)] = await _rows(engine)
    _present(log, content)
    store = PostgresTelemetryStore(engine, authority_client=capture_authority)
    if reason == "EXPIRE":
        async with engine.begin() as conn:
            await conn.execute(
                update(log_content)
                .where(log_content.c.log_id == log.log_id)
                .values(expires_at=datetime.now(timezone.utc) - timedelta(seconds=1))
            )
        candidates = await store.list_candidate_expired_content(TENANT)
        assert [candidate.log_id for candidate in candidates] == [log.log_id]
    await _fence(capture_authority)
    targets = await store.resolve_log_retirement_targets(TENANT, log_ids=[log.log_id])
    await capture_authority.retire_log_records(
        DEPLOYMENT,
        TENANT,
        "retire-record",
        operator_fingerprint="test-operator",
        targets=list(targets.targets),
        reason=reason,
    )
    await store.apply_log_retirements(
        TENANT, "retire-record", targets=list(targets.targets), reason=reason
    )
    [retired] = await _rows(engine)
    _unavailable(*retired, "DELETED" if reason == "DELETE" else "EXPIRED")

    state = await capture_authority.current_deployment_state(DEPLOYMENT)
    readiness = await capture_authority.attest_evidence(
        DEPLOYMENT,
        "attest-reopen-after-retirement",
        operator_fingerprint="test-operator",
        operation="REOPEN",
        assertions=[EvidenceAssertion(EvidenceAssertionCode.READINESS_CONFIRMED, "ITEM-2-TEST")],
    )
    reopened = await capture_authority.reopen(
        DEPLOYMENT,
        "reopen-after-retirement",
        operator_fingerprint="test-operator",
        expected_fenced_generation=state.generation,
        readiness_evidence_ids=[readiness.evidence_id],
    )
    monkeypatch.setenv("FACTLAMA_LOG_AUTHORITY_EXPECTED_GENERATION", str(reopened.generation))
    retry, batch = _request()
    _structured(batch, 1)
    _structured(batch, 2)
    async with _ingress() as client:
        await _post(client, _single())
        assert await _rows(engine) == [retired]
        response = await _post(client, retry.SerializeToString(), rejected=1)
        assert b"CONTENT_RETIRED" in response.content
    first, second = await _rows(engine)
    assert first == retired
    _present(*second)


async def test_offboarding_purges_only_the_target_tenants_ciphertext(
    capture_authority, engine, monkeypatch
):
    credentials = _credentials()
    credentials["default"]["log_content_capture_grant"] = "REDACTED"
    monkeypatch.setenv("FACTLAMA_TENANT_CREDENTIALS", json.dumps(credentials))
    async with _ingress() as client:
        await _post(client, _single(1))
        await _post(client, _single(1), token="default")
    before = await _rows(engine)
    assert {log.tenant_id for log, _ in before} == {TENANT, OTHER}

    evidence = await _fence(capture_authority)
    await capture_authority.begin_tenant_offboarding(
        DEPLOYMENT, TENANT, "offboard", operator_fingerprint="test-operator", evidence_ids=evidence
    )
    store = PostgresTelemetryStore(engine, authority_client=capture_authority)
    receipt = await store.offboard_purge_tenant(
        TENANT, "offboard", operator_fingerprint="test-operator"
    )
    assert receipt.state == "LIVE_PURGED"
    assert await _rows(engine) == [row for row in before if row[0].tenant_id == OTHER]
    async with engine.connect() as conn:
        assert not (
            await conn.execute(select(log_content).where(log_content.c.tenant_id == TENANT))
        ).all()
    for row in before:
        _present(*row)


async def test_restore_real_backup_clears_collector_ciphertext_but_keeps_listable_metadata(
    capture_authority,
    engine,
    candidate_engine,
    candidate_store,
    postgres_container,
    candidate_postgres_container,
    tmp_path,
):
    async with _ingress() as client:
        await _post(client, _single())
    [(log, content)] = await _rows(engine)
    _present(log, content)

    source = make_url(postgres_container.get_connection_url())
    target = make_url(candidate_postgres_container.get_connection_url())
    backup = tmp_path / "item2-capture.sql"
    container_path = "/tmp/item2-capture.sql"
    dump = postgres_container.exec(
        [
            "pg_dump",
            "-U",
            source.username,
            "-d",
            source.database,
            "--data-only",
            "-t",
            "normalized_logs",
            "-t",
            "log_content",
            "-t",
            "log_retirement_identity_aliases",
            "-f",
            container_path,
        ]
    )
    assert dump.exit_code == 0, dump.output
    postgres_container.copy_from_container(container_path, backup)
    original_backup = backup.read_bytes()
    candidate_postgres_container.copy_into_container(backup, container_path)
    restored = candidate_postgres_container.exec(
        [
            "psql",
            "-U",
            target.username,
            "-d",
            target.database,
            "-v",
            "ON_ERROR_STOP=1",
            "-f",
            container_path,
        ]
    )
    assert restored.exit_code == 0, restored.output
    assert await _rows(candidate_engine) == [(log, content)]

    await _fence(capture_authority)
    evidence = await _attest(
        capture_authority,
        "RESTORE_BEGIN",
        EvidenceAssertionCode.CANDIDATE_ISOLATED,
        EvidenceAssertionCode.BACKUP_PROVENANCE_VERIFIED,
    )
    session = await capture_authority.begin_restore(
        DEPLOYMENT, "restore", operator_fingerprint="test-operator", evidence_ids=evidence
    )
    await _reconcile_and_finalize(
        capture_authority,
        candidate_store,
        candidate_engine,
        session.session_id,
        configured_retirement_keys={"retirement": RETIREMENT_KEY},
    )
    promoted = await _attest_and_promote(capture_authority, DEPLOYMENT, session.session_id)
    assert promoted.state == "PROMOTED"
    gate = DeploymentAdmissionGate(
        capture_authority,
        deployment_id=DEPLOYMENT,
        expected_generation=promoted.generation,
        local_incarnation_reader=PostgresDatabaseIncarnationReader(candidate_engine),
    )
    assert await gate.is_admitted()
    [unavailable] = await _rows(candidate_engine)
    _unavailable(*unavailable, "REDACTED")
    page = await candidate_store.list_logs(
        TenantContext(tenant_id=TENANT, project_id="p", application_id="a"),
        since=log.effective_event_time - timedelta(minutes=1),
        until=log.effective_event_time + timedelta(minutes=1),
        limit=10,
    )
    assert [(item.log_id, item.service_name, item.body_status) for item in page.items] == [
        (log.log_id, "capture-service", "REDACTED")
    ]
    assert await _rows(engine) == [(log, content)]
    assert backup.read_bytes() == original_backup
