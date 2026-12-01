"""Independent ADR-025 Item 2 review probes using disposable PostgreSQL."""

import asyncio
from dataclasses import replace
from datetime import datetime, timedelta, timezone

import httpx
import pytest
from sqlalchemy import select, text

import lifecycle.authority.app as authority_api
import query.api.app as query_api
from lifecycle.authority.operators import OperatorContext, OperatorPermission
from lifecycle.errors import LifecycleStateError, LifecycleValidationError
from lifecycle.postgres.tables import retirement_event
from lifecycle.records import EvidenceAssertionCode
from restore.replay import CandidateReconciliationRunner, ReconciliationBlockedError
from storage.errors import (
    CandidateAttemptSupersededError,
    LogRetirementIdentityMismatchError,
    LogRetirementManifestConflictError,
    StorageUnavailableError,
)
from storage.logs import RetirementIdentityRepresentation, RetirementMatchRule
from storage.postgres.backend import PostgresTelemetryStore
from storage.postgres.engine import SchemaIncompatibleError, check_ready
from storage.postgres.tables import (
    candidate_reconciliation_attempt,
    candidate_restore_progress,
    log_content,
    log_retired_identities,
)
from tests.conformance.conftest import _asyncpg_url
from tests.conformance.test_adr025_log_content_capture import (
    DEPLOYMENT,
    RETIREMENT_KEY,
    TENANT,
    _attest,
    _fence,
    _ingress,
    _post,
    _present,
    _rows,
    _single,
)
from tests.conformance.test_adr025_log_content_capture import capture_authority as capture_fixture
from tests.conformance.test_lifecycle_authority_store import _cmd
from tests.conformance.test_log_retirement import _journal_retirement
from tests.conformance.test_restore_promotion import _attest_and_promote
from tests.conformance.test_restore_reconciliation import (
    _begin_restore_session,
    _install_marker_for_session,
    _seed_candidate_log,
    _target,
)

pytest_plugins = ["tests.conformance.conftest"]
pytestmark = pytest.mark.asyncio
capture_authority = capture_fixture


async def test_a_delayed_local_claim_cannot_retake_ownership_and_clear_live_ciphertext(
    capture_authority, candidate_store, candidate_engine, candidate_postgres_container, monkeypatch
):
    await _fence(capture_authority)
    evidence = await _attest(
        capture_authority,
        "RESTORE_BEGIN",
        EvidenceAssertionCode.CANDIDATE_ISOLATED,
        EvidenceAssertionCode.BACKUP_PROVENANCE_VERIFIED,
    )
    session = await capture_authority.begin_restore(
        DEPLOYMENT, _cmd(), operator_fingerprint="review", evidence_ids=evidence
    )
    await _install_marker_for_session(capture_authority, candidate_engine, session.session_id)
    older_store = PostgresTelemetryStore(candidate_engine)
    keyring = {"retirement": RETIREMENT_KEY}
    older = CandidateReconciliationRunner(
        capture_authority, older_store, candidate_engine, configured_retirement_keys=keyring
    )
    newer = CandidateReconciliationRunner(
        capture_authority, candidate_store, candidate_engine, configured_retirement_keys=keyring
    )
    before_claim = asyncio.Event()
    allow_claim = asyncio.Event()
    before_degrade = asyncio.Event()
    allow_degrade = asyncio.Event()
    claim = older_store.claim_candidate_reconciliation_attempt
    degrade = older_store.degrade_candidate_present_content

    async def delay_old_claim(**kwargs):
        before_claim.set()
        await allow_claim.wait()
        return await claim(**kwargs)

    async def delay_old_degrade(tenant_id, **kwargs):
        if tenant_id == TENANT:
            before_degrade.set()
            await allow_degrade.wait()
        return await degrade(tenant_id, **kwargs)

    monkeypatch.setattr(older_store, "claim_candidate_reconciliation_attempt", delay_old_claim)
    monkeypatch.setattr(older_store, "degrade_candidate_present_content", delay_old_degrade)
    old_run = asyncio.create_task(older.reconcile(session.session_id))
    old_at_degrade = asyncio.create_task(before_degrade.wait())
    try:
        await asyncio.wait_for(before_claim.wait(), timeout=10)
        summary = await newer.reconcile(session.session_id)
        assert not summary.blocked
        allow_claim.set()
        done, _ = await asyncio.wait(
            {old_run, old_at_degrade}, timeout=10, return_when=asyncio.FIRST_COMPLETED
        )
        assert done, "older runner neither reached the write boundary nor exited"
        if old_run in done:
            outcome = (await asyncio.gather(old_run, return_exceptions=True))[0]
            assert isinstance(
                outcome, (CandidateAttemptSupersededError, ReconciliationBlockedError)
            )
        await capture_authority.finalize_restore(
            DEPLOYMENT,
            session.session_id,
            _cmd(),
            operator_fingerprint="review",
            candidate_incarnation_id=summary.candidate_incarnation_id,
        )
        promoted = await _attest_and_promote(capture_authority, DEPLOYMENT, session.session_id)
        monkeypatch.setenv("FACTLAMA_DATABASE_URL", _asyncpg_url(candidate_postgres_container))
        monkeypatch.setenv("FACTLAMA_LOG_AUTHORITY_EXPECTED_GENERATION", str(promoted.generation))
        async with _ingress() as collector:
            await _post(collector, _single())
        [(before, before_body)] = await _rows(candidate_engine)
        _present(before, before_body)
    finally:
        allow_claim.set()
        allow_degrade.set()
        old_at_degrade.cancel()
        await asyncio.gather(old_run, old_at_degrade, return_exceptions=True)

    [(after, after_body)] = await _rows(candidate_engine)
    assert (after.body_status, after_body.ciphertext) == ("PRESENT", before_body.ciphertext)


async def test_wrong_database_is_untouched_when_candidate_identity_is_missing(
    lifecycle_engine,
    engine,
    store,
):
    authority, session, _ = await _begin_restore_session(lifecycle_engine, "round8-source")
    runner = CandidateReconciliationRunner(authority, store, engine, configured_retirement_keys={})
    with pytest.raises(ReconciliationBlockedError, match="candidate_identity"):
        await runner.reconcile(session)

    async with engine.connect() as conn:
        claims = (await conn.execute(select(candidate_reconciliation_attempt))).all()
    assert claims == []


async def test_readiness_detects_missing_attempt_fence(engine):
    async with engine.begin() as conn:
        await conn.execute(text("DROP TABLE candidate_reconciliation_attempt"))
    with pytest.raises(SchemaIncompatibleError, match="candidate_reconciliation_attempt"):
        await check_ready(engine)


async def test_schema_gate_covers_compatibility_retirement_writes(
    lifecycle_engine,
    candidate_engine,
    candidate_store,
):
    async with candidate_engine.begin() as conn:
        await conn.execute(
            text(
                "ALTER TABLE log_retired_identities ADD CONSTRAINT only_exact "
                "CHECK (match_rule = 'EXACT')"
            )
        )
    authority, session, _ = await _begin_restore_session(lifecycle_engine, "round8-schema")
    status = await authority.get_restore_session(session)
    assert status is not None
    await _install_marker_for_session(authority, candidate_engine, session)
    runner = CandidateReconciliationRunner(
        authority, candidate_store, candidate_engine, configured_retirement_keys={}
    )
    attempt = await runner.begin_attempt(session)
    try:
        await check_ready(candidate_engine)
    except SchemaIncompatibleError:
        return
    try:
        await candidate_store.install_retirement_guard_for_candidate(
            "tenant",
            project_id="p1",
            application_id="a1",
            log_id="absent",
            retirement_key_id="k1",
            retirement_hmac="a" * 64,
            reason="DELETE",
            match_rule=RetirementMatchRule.COMPATIBILITY,
            attempt_id=attempt,
        )
    except StorageUnavailableError as exc:
        assert "only_exact" in str(exc), str(exc)
        pytest.fail("readiness passed a database that rejects a COMPATIBILITY guard")


def _http_clients(monkeypatch, store, authority_store, tenant):
    operator = OperatorContext(
        "review",
        frozenset((OperatorPermission.LOG_RETIREMENT, OperatorPermission.RESTORE_CONTROL)),
        None,
        None,
        frozenset(((tenant, "p1", "a1"),)),
    )
    for api, overrides in (
        (
            query_api,
            {
                query_api.authenticate_admin: lambda: None,
                query_api.authenticate_log_retirement_operator: lambda: operator,
                query_api.get_telemetry_store: lambda: store,
            },
        ),
        (
            authority_api,
            {
                authority_api.authenticate_operator: lambda: operator,
                authority_api.get_authority_store: lambda: authority_store,
            },
        ),
    ):
        for dependency, override in overrides.items():
            monkeypatch.setitem(api.app.dependency_overrides, dependency, override)
    return (
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=query_api.app), base_url="http://query"
        ),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=authority_api.app), base_url="http://authority"
        ),
    )


async def test_http_workflow_exports_the_durable_match_rule(
    store, engine, authority_store, monkeypatch
):
    tenant, deployment = "round8-legacy", "round8-deployment"
    await authority_store.register_deployment(deployment, database_incarnation_id="inc")
    await _seed_candidate_log(
        engine,
        tenant_id=tenant,
        log_id="legacy",
        own_representation=RetirementIdentityRepresentation.PRE_ROLLOUT,
    )
    query_client, authority_client = _http_clients(monkeypatch, store, authority_store, tenant)
    async with query_client as query, authority_client as authority:
        resolved = await query.post(
            "/v0.1/admin/log-lifecycle/resolve-retirement-targets",
            json={"tenant_id": tenant, "log_ids": ["legacy"]},
        )
        assert resolved.status_code == 200, resolved.text
        targets = resolved.json()["targets"]
        assert [target["match_rule"] for target in targets] == ["COMPATIBILITY"]
        command = {"command_id": _cmd(), "reason": "DELETE", "targets": targets}
        journaled = await authority.post(
            f"/admin/tenants/{tenant}/log-retirements",
            json={**command, "deployment_id": deployment},
        )
        assert journaled.status_code == 200, journaled.text
        applied = await query.post(
            "/v0.1/admin/log-lifecycle/apply-retirements",
            json={**command, "tenant_id": tenant},
        )
        assert applied.status_code == 200, applied.text
        exported = await authority.get(f"/admin/restore/export/retirement-journal/{tenant}")
        assert exported.status_code == 200, exported.text
        assert [row.get("match_rule") for row in exported.json()["records"]] == ["COMPATIBILITY"]


async def test_apply_rejects_a_rule_disagreeing_with_the_durable_journal(
    store, engine, authority_store, lifecycle_engine
):
    tenant = "round8-rule"
    await _seed_candidate_log(engine, tenant_id=tenant, log_id="current")
    manifest = await store.resolve_log_retirement_targets(tenant, log_ids=["current"])
    (actual,) = manifest.targets
    assert actual.match_rule is RetirementMatchRule.EXACT
    try:
        command = await _journal_retirement(
            authority_store,
            deployment_id="round8-deployment",
            tenant_id=tenant,
            targets=[replace(actual, match_rule=RetirementMatchRule.COMPATIBILITY)],
        )
    except (LifecycleStateError, LifecycleValidationError):
        return
    try:
        count = await store.apply_log_retirements(
            tenant, command, reason="DELETE", targets=[actual]
        )
    except (LogRetirementIdentityMismatchError, LogRetirementManifestConflictError):
        async with engine.connect() as conn:
            assert await conn.scalar(select(log_retired_identities.c.match_rule)) is None
        return
    async with engine.connect() as conn:
        guard = await conn.scalar(select(log_retired_identities.c.match_rule))
    async with lifecycle_engine.connect() as conn:
        journal = await conn.scalar(select(retirement_event.c.match_rule))
    assert guard == journal == RetirementMatchRule.EXACT.value, (count, guard, journal)


async def test_superseded_runner_cannot_journal_candidate_expiry(
    lifecycle_engine, candidate_engine, candidate_store, monkeypatch
):
    tenant = "round8-expiry"
    authority, session, _ = await _begin_restore_session(lifecycle_engine, "round8-expiry")
    await authority.enroll_tenant(tenant, _cmd(), operator_fingerprint="review")
    await authority.enroll_retirement_key(
        "k1", _cmd(), operator_fingerprint="review", sha256_fingerprint="a" * 64
    )
    await _seed_candidate_log(
        candidate_engine,
        tenant_id=tenant,
        log_id="expired",
        body_status="PRESENT",
        expires_at=datetime.now(timezone.utc) - timedelta(days=1),
    )
    await _install_marker_for_session(authority, candidate_engine, session)
    older = CandidateReconciliationRunner(
        authority, candidate_store, candidate_engine, configured_retirement_keys={}
    )
    newer = CandidateReconciliationRunner(
        authority, candidate_store, candidate_engine, configured_retirement_keys={}
    )
    expiry_selected = asyncio.Event()
    resume = asyncio.Event()
    retire = authority.retire_log_records

    async def hold_expiry(*args, **kwargs):
        if kwargs["reason"] == "EXPIRE":
            expiry_selected.set()
            await resume.wait()
        return await retire(*args, **kwargs)

    monkeypatch.setattr(authority, "retire_log_records", hold_expiry)
    old_run = asyncio.create_task(older.reconcile(session))
    try:
        await asyncio.wait_for(expiry_selected.wait(), timeout=10)
        await newer.begin_attempt(session)
    finally:
        resume.set()
        await asyncio.gather(old_run, return_exceptions=True)

    async with lifecycle_engine.connect() as conn:
        expired = (await conn.execute(select(retirement_event.c.reason))).scalars().all()
    assert expired == []
    async with candidate_engine.connect() as conn:
        assert await conn.scalar(select(log_content.c.body_status)) == "PRESENT"


async def test_superseded_runner_cannot_rewind_candidate_checkpoint_after_promotion(
    lifecycle_engine,
    candidate_engine,
    candidate_store,
    monkeypatch,
):
    tenant, deployment = "round8-checkpoint", "round8-checkpoint"
    authority, session, _ = await _begin_restore_session(lifecycle_engine, deployment)
    await authority.enroll_tenant(tenant, _cmd(), operator_fingerprint="review")
    await authority.enroll_retirement_key(
        "k1", _cmd(), operator_fingerprint="review", sha256_fingerprint="a" * 64
    )
    for log_id, digest in (("first", "a" * 64), ("second", "b" * 64)):
        await authority.retire_log_records(
            deployment,
            tenant,
            _cmd(),
            operator_fingerprint="review",
            targets=[_target(log_id, hmac=digest)],
            reason="DELETE",
        )
    await _install_marker_for_session(authority, candidate_engine, session)
    older = CandidateReconciliationRunner(
        authority, candidate_store, candidate_engine, configured_retirement_keys={}
    )
    newer = CandidateReconciliationRunner(
        authority, candidate_store, candidate_engine, configured_retirement_keys={}
    )
    pending, resume = asyncio.Event(), asyncio.Event()
    advance = older._advance_progress

    async def pause_before_first_checkpoint(*args, **kwargs):
        if not pending.is_set():
            pending.set()
            await resume.wait()
        return await advance(*args, **kwargs)

    async def checkpoint():
        async with candidate_engine.connect() as conn:
            return await conn.scalar(select(candidate_restore_progress.c.last_committed_revision))

    monkeypatch.setattr(older, "_advance_progress", pause_before_first_checkpoint)
    old_run = asyncio.create_task(older.reconcile(session))
    did_pause = asyncio.create_task(pending.wait())
    try:
        done, _ = await asyncio.wait(
            {old_run, did_pause}, timeout=10, return_when=asyncio.FIRST_COMPLETED
        )
        assert did_pause in done, "older runner did not reach the checkpoint write"
        summary = await newer.reconcile(session)
        assert not summary.blocked
        await authority.finalize_restore(
            deployment,
            session,
            _cmd(),
            operator_fingerprint="review",
            candidate_incarnation_id=summary.candidate_incarnation_id,
        )
        await _attest_and_promote(authority, deployment, session)
        assert await checkpoint() == 2
    finally:
        resume.set()
        did_pause.cancel()
        await asyncio.gather(old_run, did_pause, return_exceptions=True)
    assert await checkpoint() == 2
