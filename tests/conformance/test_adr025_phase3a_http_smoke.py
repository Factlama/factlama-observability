"""ADR-025 Phase 3 Slice A: the full-lifecycle real-HTTP smoke test named
explicitly in the project owner's own Slice A acceptance gate -- real TCP
HTTP servers, real production lifespans (`lifecycle.authority.bootstrap`,
`collector.ingress.bootstrap`, `query.api.bootstrap`), disposable
telemetry and authority PostgreSQL containers, NO dependency/verifier
overrides anywhere. This is what OBS-18's own acceptance note and every
review round of this slice carried forward as outstanding -- the
successful-ingestion-over-HTTP path, including the real, structured-
assertion attestation/fencing/reopen flow this slice actually built.

Mirrors `review-evidence/adr025-phase2-2026-11-24/test_http_smoke.py`'s
own `serve()`/`SmokeServer` scaffold exactly (that file deliberately could
not exercise successful ingestion, since the production evidence
verifier at the time -- `AlwaysDenyEvidenceVerifier` -- denied every
reopen; this test is the direct continuation once `AttestedEvidenceVerifier`
made a real reopen possible). A real production deployment generation
change always requires restarting the collector process bound to the
newly issued generation (`DeploymentAdmissionGate`'s own `expected_generation`
is fixed at THAT process's own startup, by design -- "process startup
alone cannot reopen admission" cuts both ways: an already-running
collector also cannot silently start trusting a NEW generation without a
restart) -- this test restarts the collector process twice, matching
that real operational requirement exactly rather than working around it.
"""

import asyncio
import base64
import json
import socket
from contextlib import asynccontextmanager, contextmanager

import httpx
import pytest
import uvicorn
from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import (
    ExportLogsServiceRequest,
    ExportLogsServiceResponse,
)
from sqlalchemy import func, select

from collector.ingress.app import app as collector
from collector.ingress.settings import get_settings as collector_settings
from lifecycle.authority.app import app as authority
from lifecycle.authority.settings import get_settings as authority_settings
from query.api.app import app as query
from query.api.settings import get_settings as query_settings
from storage.postgres.incarnation import install_initial_local_incarnation
from storage.postgres.tables import log_content, log_retirement_identity_aliases, normalized_logs
from tests.conformance.conftest import _asyncpg_url


class SmokeServer(uvicorn.Server):
    @contextmanager
    def capture_signals(self):
        yield


@asynccontextmanager
async def serve(app):
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    server = SmokeServer(uvicorn.Config(app, log_level="error", access_log=False))
    task = asyncio.create_task(server.serve(sockets=[sock]))
    try:
        async with asyncio.timeout(15):
            while not server.started:
                if task.done():
                    await task
                    raise AssertionError("server exited before startup")
                await asyncio.sleep(0.02)
        async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}", timeout=10) as client:
            yield client
    finally:
        server.should_exit = True
        await asyncio.wait_for(task, 15)
        sock.close()


def _attest(operation: str, assertion_code: str, command_id: str, reference: str) -> dict:
    return {
        "command_id": command_id,
        "operation": operation,
        "assertions": [{"assertion_code": assertion_code, "evidence_reference": reference}],
    }


@pytest.mark.asyncio
async def test_adr025_phase3a_full_lifecycle_http_smoke(
    engine, lifecycle_engine, postgres_container, lifecycle_postgres_container, monkeypatch
) -> None:
    retirement_key = base64.b64encode(b"k" * 32).decode()
    digest_secret = base64.b64encode(b"d" * 32).decode()
    settings = {
        "FACTLAMA_DATABASE_URL": _asyncpg_url(postgres_container),
        "FACTLAMA_LOG_AUTHORITY_DATABASE_URL": _asyncpg_url(lifecycle_postgres_container),
        "FACTLAMA_LOG_AUTHORITY_DEPLOYMENT_ID": "smoke",
        "FACTLAMA_LOG_AUTHORITY_DATABASE_INCARNATION_ID": "smoke-incarnation",
        "FACTLAMA_TENANT_CREDENTIALS": json.dumps(
            {
                "smoke-tenant-key": {
                    "tenant_id": "smoke-tenant",
                    "project_id": "p",
                    "application_id": "a",
                }
            }
        ),
        "FACTLAMA_LOG_AUTHORITY_OPERATOR_CREDENTIALS": json.dumps(
            {
                "smoke-operator": {
                    "operator_id": "smoke",
                    "permissions": ["DEPLOYMENT_LIFECYCLE", "TENANT_ADMIN", "LOG_RETIREMENT"],
                    "log_retirement_scopes": [["smoke-tenant", "p", "a"]],
                }
            }
        ),
        "FACTLAMA_LOG_RETIREMENT_OPERATOR_CREDENTIALS": json.dumps(
            {
                "smoke-lr-operator": {
                    "operator_id": "smoke-lr",
                    "permissions": ["LOG_RETIREMENT"],
                    "log_retirement_scopes": [["smoke-tenant", "p", "a"]],
                }
            }
        ),
        "FACTLAMA_LOG_RETIREMENT_KEYS": json.dumps({"k1": retirement_key}),
        "FACTLAMA_LOG_RETIREMENT_ACTIVE_KEY_ID": "k1",
        "FACTLAMA_LOG_BATCH_DIGEST_SECRET": digest_secret,
        "FACTLAMA_ADMIN_TOKEN": "smoke-admin",
    }
    for key, value in settings.items():
        monkeypatch.setenv(key, value)

    def _reset_caches() -> None:
        for factory in (authority_settings, collector_settings, query_settings):
            factory.cache_clear()

    _reset_caches()
    operator_headers = {"Authorization": "Bearer smoke-operator"}
    lr_operator_headers = {"X-Operator-Authorization": "Bearer smoke-lr-operator"}
    admin_headers = {"Authorization": "Bearer smoke-admin"}
    tenant_headers = {
        "Authorization": "Bearer smoke-tenant-key",
        "Content-Type": "application/x-protobuf",
    }

    # Independent review follow-up (2026-11-25, High): admission is now
    # read-only -- the marker must already exist, installed through an
    # explicit provisioning step, matching the SAME
    # `FACTLAMA_LOG_AUTHORITY_DATABASE_INCARNATION_ID` the authority
    # itself will register "smoke" under.
    await install_initial_local_incarnation(
        engine, incarnation_id="smoke-incarnation", deployment_id="smoke"
    )

    try:
        async with serve(authority) as admin_client, serve(query) as api:
            for name, client in (("authority", admin_client), ("query", api)):
                response = await client.get("/health/ready")
                assert response.status_code == 200, (name, response.text)

            # Step 1: deployment registration happens automatically in
            # the authority's own production lifespan
            # (`lifecycle.authority.bootstrap.lifespan`) -- confirm it
            # actually landed FENCED at generation 1, then enroll the
            # tenant.
            state = await authority.state.authority_store.current_deployment_state("smoke")
            assert state.state == "FENCED" and state.generation == 1

            enrolled = await admin_client.post(
                "/admin/tenants/smoke-tenant/enroll",
                headers=operator_headers,
                json={"command_id": "enroll-1"},
            )
            assert enrolled.status_code == 200 and enrolled.json()["enrolled"], enrolled.text

            # Step 2: a real, structured readiness attestation, then
            # reopen -- no `AcceptAllEvidenceVerifier`/`AlwaysDenyEvidenceVerifier`
            # override anywhere; this is the production `AttestedEvidenceVerifier`.
            readiness = await admin_client.post(
                "/admin/deployments/smoke/fence/attest-evidence",
                headers=operator_headers,
                json=_attest("REOPEN", "READINESS_CONFIRMED", "attest-ready-1", "RUNBOOK-1"),
            )
            assert readiness.status_code == 200, readiness.text
            reopened = await admin_client.post(
                "/admin/deployments/smoke/reopen",
                headers=operator_headers,
                json={
                    "command_id": "reopen-1",
                    "expected_fenced_generation": 1,
                    "readiness_evidence_ids": [readiness.json()["evidence_id"]],
                },
            )
            assert reopened.status_code == 200, reopened.text
            generation = reopened.json()["generation"]
            assert generation == 2

            # Step 3: start the collector bound to the NEWLY ISSUED
            # generation -- a real production deployment restarts the
            # ingress fleet after every reopen; this is not a shortcut.
            monkeypatch.setenv("FACTLAMA_LOG_AUTHORITY_EXPECTED_GENERATION", str(generation))
            collector_settings.cache_clear()
            async with serve(collector) as ingress:
                # Step 4: POST OTLP logs; verify stored metadata, the
                # retirement-identity alias, and withheld body content.
                request = ExportLogsServiceRequest()
                request.resource_logs.add().scope_logs.add().log_records.add().body.string_value = (
                    "smoke log body"
                )
                raw = request.SerializeToString()
                logged = await ingress.post("/v1/logs", content=raw, headers=tenant_headers)
                assert logged.status_code == 200, logged.text
                logged_proto = ExportLogsServiceResponse()
                logged_proto.ParseFromString(logged.content)
                assert logged_proto.partial_success.rejected_log_records == 0

                async with engine.connect() as conn:
                    log_row = (await conn.execute(select(normalized_logs))).one()
                    alias_rows = (await conn.execute(select(log_retirement_identity_aliases))).all()
                    content_row = (await conn.execute(select(log_content))).one()
                assert log_row.tenant_id == "smoke-tenant"
                assert log_row.project_id == "p" and log_row.application_id == "a"
                assert len(alias_rows) == 1
                assert content_row.body_status != "PRESENT"  # withheld under the REDACTED ceiling
                log_id = log_row.log_id

                # Step 5: retry the identical batch; verify no duplicate.
                retried = await ingress.post("/v1/logs", content=raw, headers=tenant_headers)
                assert retried.status_code == 200, retried.text
                async with engine.connect() as conn:
                    total = await conn.scalar(select(func.count()).select_from(normalized_logs))
                assert total == 1

                # Step 6: begin fencing; verify new log requests are denied.
                fencing = await admin_client.post(
                    "/admin/deployments/smoke/fence/begin",
                    headers=operator_headers,
                    json={"command_id": "fence-begin-1"},
                )
                assert fencing.status_code == 200, fencing.text
                deny_request = ExportLogsServiceRequest()
                deny_record = deny_request.resource_logs.add().scope_logs.add().log_records.add()
                deny_record.body.string_value = "should be denied while fencing"
                denied = await ingress.post(
                    "/v1/logs", content=deny_request.SerializeToString(), headers=tenant_headers
                )
                assert denied.status_code == 503, denied.text

                # Step 7: drain workers (operator-attested -- no real
                # infra automation exists in this repo), attest
                # quiescence, confirm fenced.
                quiescence = await admin_client.post(
                    "/admin/deployments/smoke/fence/attest-evidence",
                    headers=operator_headers,
                    json=_attest(
                        "FENCE_CONFIRM", "WORKERS_DRAINED", "attest-quiescence-1", "RUNBOOK-2"
                    ),
                )
                assert quiescence.status_code == 200, quiescence.text
                confirmed = await admin_client.post(
                    "/admin/deployments/smoke/fence/confirm",
                    headers=operator_headers,
                    json={
                        "command_id": "fence-confirm-1",
                        "evidence_ids": [quiescence.json()["evidence_id"]],
                    },
                )
                assert confirmed.status_code == 200, confirmed.text

                # Step 8: resolve targets (query API) -> journal
                # retirement (authority) -> apply locally (query API).
                resolved = await api.post(
                    "/v0.1/admin/log-lifecycle/resolve-retirement-targets",
                    headers={**admin_headers, **lr_operator_headers},
                    json={"tenant_id": "smoke-tenant", "log_ids": [log_id]},
                )
                assert resolved.status_code == 200, resolved.text
                targets = resolved.json()["targets"]
                assert [t["log_id"] for t in targets] == [log_id]

                journaled = await admin_client.post(
                    "/admin/tenants/smoke-tenant/log-retirements",
                    headers=operator_headers,
                    json={
                        "command_id": "retire-1",
                        "deployment_id": "smoke",
                        "reason": "DELETE",
                        "targets": targets,
                    },
                )
                assert journaled.status_code == 200, journaled.text

                # Step 9a: reopen must be BLOCKED before the retirement
                # is applied locally -- the reconciliation check.
                pre_apply_readiness = await admin_client.post(
                    "/admin/deployments/smoke/fence/attest-evidence",
                    headers=operator_headers,
                    json=_attest("REOPEN", "READINESS_CONFIRMED", "attest-ready-2", "RUNBOOK-3"),
                )
                assert pre_apply_readiness.status_code == 200, pre_apply_readiness.text
                blocked = await admin_client.post(
                    "/admin/deployments/smoke/reopen",
                    headers=operator_headers,
                    json={
                        "command_id": "reopen-2-blocked",
                        "expected_fenced_generation": generation,
                        "readiness_evidence_ids": [pre_apply_readiness.json()["evidence_id"]],
                    },
                )
                assert blocked.status_code == 409, blocked.text

                applied = await api.post(
                    "/v0.1/admin/log-lifecycle/apply-retirements",
                    headers={**admin_headers, **lr_operator_headers},
                    json={
                        "tenant_id": "smoke-tenant",
                        "command_id": "retire-1",
                        "reason": "DELETE",
                        "targets": targets,
                    },
                )
                assert applied.status_code == 200, applied.text
                assert applied.json()["tombstoned_count"] == 1

                # Step 9b: reopen succeeds AFTER application, with
                # FRESH readiness evidence (a real operator would
                # re-attest readiness, not reuse the blocked attempt's
                # own evidence).
                fresh_readiness = await admin_client.post(
                    "/admin/deployments/smoke/fence/attest-evidence",
                    headers=operator_headers,
                    json=_attest("REOPEN", "READINESS_CONFIRMED", "attest-ready-3", "RUNBOOK-4"),
                )
                assert fresh_readiness.status_code == 200, fresh_readiness.text
                reopened2 = await admin_client.post(
                    "/admin/deployments/smoke/reopen",
                    headers=operator_headers,
                    json={
                        "command_id": "reopen-2",
                        "expected_fenced_generation": generation,
                        "readiness_evidence_ids": [fresh_readiness.json()["evidence_id"]],
                    },
                )
                assert reopened2.status_code == 200, reopened2.text
                generation2 = reopened2.json()["generation"]
                assert generation2 == generation + 1

            # Step 10: restart the collector bound to the SECOND newly
            # issued generation; resubmit the retired content in a
            # DIFFERENT batch (a different instrumentation-scope name
            # changes the raw bytes/digest without touching any
            # retirement-identity field) and verify CONTENT_RETIRED.
            monkeypatch.setenv("FACTLAMA_LOG_AUTHORITY_EXPECTED_GENERATION", str(generation2))
            collector_settings.cache_clear()
            async with serve(collector) as ingress2:
                replay_request = ExportLogsServiceRequest()
                replay_scope_logs = replay_request.resource_logs.add().scope_logs.add()
                replay_scope_logs.scope.name = "smoke-retry-batch"
                replay_scope_logs.log_records.add().body.string_value = "smoke log body"
                replayed = await ingress2.post(
                    "/v1/logs",
                    content=replay_request.SerializeToString(),
                    headers=tenant_headers,
                )
                assert replayed.status_code == 200, replayed.text
                replay_proto = ExportLogsServiceResponse()
                replay_proto.ParseFromString(replayed.content)
                assert replay_proto.partial_success.rejected_log_records == 1
                assert "CONTENT_RETIRED" in replay_proto.partial_success.error_message
    finally:
        _reset_caches()
