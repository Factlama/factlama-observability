"""ADR-025 Phase 4 item 2: lock ordering, retirement-rule trust, and
attempt ownership on the authority's own writes.

Permanent home for independent review round 9's five reproductions
(2026-11-28). The review's own copy lives in
`review-evidence/adr025-item2-round9/test_review.py`, outside the default
collection; these run in CI.

Each one was a SIBLING PATH of something an earlier round had already
fixed somewhere else, which is the failure mode these rounds kept finding:

- expiry took the session lock before `deployment_state`, inverting the
  order `finalize_restore`/`promote_restore` use -- a real deadlock (f1);
- the LIVE alias closure still decided bridging per discovered row, which
  round 7 finding 4 fixed only on the replay path (f2);
- replay trusted a journaled `COMPATIBILITY` rule that live apply had
  REJECTED (f3);
- an omitted wire `match_rule` was read as an assertion of `EXACT`, so an
  older client could not retry a pending legacy retirement (f4);
- the authority's per-tenant progress write had no attempt validation,
  which round 8 finding 2 added only to the expiry journal (f5).
"""

import asyncio
from dataclasses import replace

import httpx
import pytest
from sqlalchemy import select, text

import query.api.app as query_api
from lifecycle.authority.operators import OperatorContext, OperatorPermission
from lifecycle.errors import LifecycleStateError, LifecycleValidationError
from restore.replay import CandidateReconciliationRunner
from storage.errors import LogRetirementIdentityMismatchError, LogRetirementManifestConflictError
from storage.logs import RetirementIdentityRepresentation, RetirementMatchRule
from storage.postgres.tables import log_content, normalized_logs
from tests.conformance.test_lifecycle_authority_store import _cmd
from tests.conformance.test_log_retirement import _journal_retirement
from tests.conformance.test_restore_reconciliation import (
    _begin_restore_session,
    _install_marker_for_session,
    _seed_candidate_log,
    _target,
)

pytestmark = pytest.mark.asyncio


async def test_restore_expiry_and_finalize_share_lock_order(lifecycle_engine, monkeypatch):
    deployment = "round9-locks"
    authority, session, _ = await _begin_restore_session(lifecycle_engine, deployment)
    status = await authority.get_restore_session(session)
    assert status is not None
    attempt = await authority.begin_candidate_reconciliation_attempt(
        session, candidate_incarnation_id=status.candidate_incarnation_id
    )
    check_attempt = authority._assert_current_restore_attempt
    locked = asyncio.Event()
    resume = asyncio.Event()
    expiry_pid = None

    async def hold_after_session_lock(conn, *args, **kwargs):
        nonlocal expiry_pid
        await check_attempt(conn, *args, **kwargs)
        expiry_pid = await conn.scalar(text("SELECT pg_backend_pid()"))
        locked.set()
        await resume.wait()

    monkeypatch.setattr(authority, "_assert_current_restore_attempt", hold_after_session_lock)
    expiry = asyncio.create_task(
        authority.retire_log_records(
            deployment,
            "round9-expiry",
            _cmd(),
            operator_fingerprint="restore-reconciliation-runner",
            targets=[_target("expired")],
            reason="EXPIRE",
            restore_attempt=(session, attempt.attempt_id),
        )
    )
    finalize = None
    try:
        await asyncio.wait_for(locked.wait(), timeout=10)
        finalize = asyncio.create_task(
            authority.finalize_restore(
                deployment,
                session,
                _cmd(),
                operator_fingerprint="review",
                candidate_incarnation_id=status.candidate_incarnation_id,
            )
        )
        async with lifecycle_engine.connect() as observer, asyncio.timeout(10):
            while not finalize.done() and not await observer.scalar(
                text(
                    "SELECT EXISTS (SELECT 1 FROM pg_stat_activity "
                    "WHERE :holder = ANY(pg_blocking_pids(pid)))"
                ),
                {"holder": expiry_pid},
            ):
                await observer.rollback()
                await asyncio.sleep(0.02)
    finally:
        resume.set()
        tasks = [expiry] if finalize is None else [expiry, finalize]
        outcomes = await asyncio.gather(*tasks, return_exceptions=True)
    assert len(outcomes) == 2
    expiry_outcome, finalize_outcome = outcomes
    assert getattr(expiry_outcome, "state", None) == "DECISION_DURABLE", str(expiry_outcome)
    assert isinstance(finalize_outcome, LifecycleStateError), str(finalize_outcome)


async def test_exact_live_selection_cannot_inherit_legacy_compatibility(
    store, engine, authority_store
):
    tenant = "round9-closure"
    shared_hmac = "1" * 64
    await _seed_candidate_log(
        engine,
        tenant_id=tenant,
        log_id="current-bodyless",
        hmac=shared_hmac,
        ingestion_seq=1,
    )
    await _seed_candidate_log(
        engine,
        tenant_id=tenant,
        log_id="legacy",
        hmac=shared_hmac,
        ingestion_seq=2,
        own_representation=RetirementIdentityRepresentation.PRE_ROLLOUT,
    )
    await _seed_candidate_log(
        engine,
        tenant_id=tenant,
        log_id="structured",
        hmac="2" * 64,
        ingestion_seq=3,
        body_status="PRESENT",
        extra_aliases=(("k1", shared_hmac),),
    )
    resolved = await store.resolve_log_retirement_targets(tenant, log_ids=["current-bodyless"])
    command = await _journal_retirement(
        authority_store,
        deployment_id="round9-live",
        tenant_id=tenant,
        targets=list(resolved.targets),
    )
    await store.apply_log_retirements(
        tenant, command, targets=list(resolved.targets), reason="DELETE"
    )
    async with engine.connect() as conn:
        target = (
            await conn.execute(
                select(log_content.c.body_status, log_content.c.ciphertext).where(
                    log_content.c.log_id == "structured"
                )
            )
        ).one()
    assert (target.body_status, target.ciphertext) == ("PRESENT", b"ciphertext-bytes"), (
        [(t.log_id, t.match_rule) for t in resolved.targets],
        target,
    )


async def test_rule_rejected_by_live_apply_cannot_delete_extra_candidate_content(
    store, engine, lifecycle_engine, authority_store, candidate_engine, candidate_store
):
    tenant = "round9-authority-rule"
    shared_hmac = "1" * 64
    await _seed_candidate_log(engine, tenant_id=tenant, log_id="current-bodyless", hmac=shared_hmac)
    await _seed_candidate_log(
        candidate_engine,
        tenant_id=tenant,
        log_id="structured",
        hmac="2" * 64,
        body_status="PRESENT",
        extra_aliases=(("k1", shared_hmac),),
    )
    resolved = await store.resolve_log_retirement_targets(tenant, log_ids=["current-bodyless"])
    (target,) = resolved.targets
    assert target.match_rule is RetirementMatchRule.EXACT
    authority, session, _ = await _begin_restore_session(lifecycle_engine, "round9-restore")
    try:
        command = await _journal_retirement(
            authority_store,
            deployment_id="round9-source",
            tenant_id=tenant,
            targets=[replace(target, match_rule=RetirementMatchRule.COMPATIBILITY)],
        )
    except (LifecycleValidationError, LifecycleStateError):
        return
    with pytest.raises((LogRetirementIdentityMismatchError, LogRetirementManifestConflictError)):
        await store.apply_log_retirements(tenant, command, targets=[target], reason="DELETE")

    await authority.enroll_tenant(tenant, _cmd(), operator_fingerprint="review")
    await authority.enroll_retirement_key(
        "k1", _cmd(), operator_fingerprint="review", sha256_fingerprint="a" * 64
    )
    await _install_marker_for_session(authority, candidate_engine, session)
    runner = CandidateReconciliationRunner(
        authority, candidate_store, candidate_engine, configured_retirement_keys={}
    )
    summary = await runner.reconcile(session)
    async with candidate_engine.connect() as conn:
        status = await conn.scalar(select(normalized_logs.c.body_status))
    assert summary.blocked or status != "DELETED", (summary, status)


async def test_old_wire_manifest_retries_a_pending_legacy_retirement(
    store, engine, authority_store, monkeypatch
):
    tenant = "round9-legacy-wire"
    await _seed_candidate_log(
        engine,
        tenant_id=tenant,
        log_id="legacy",
        own_representation=RetirementIdentityRepresentation.PRE_ROLLOUT,
    )
    resolved = await store.resolve_log_retirement_targets(tenant, log_ids=["legacy"])
    (target,) = resolved.targets
    assert target.match_rule is RetirementMatchRule.COMPATIBILITY
    command = await _journal_retirement(
        authority_store, deployment_id="round9-legacy", tenant_id=tenant, targets=[target]
    )
    operator = OperatorContext(
        "review",
        frozenset({OperatorPermission.LOG_RETIREMENT}),
        None,
        None,
        frozenset({(tenant, target.project_id, target.application_id)}),
    )
    for dependency, override in {
        query_api.authenticate_admin: lambda: None,
        query_api.authenticate_log_retirement_operator: lambda: operator,
        query_api.get_telemetry_store: lambda: store,
    }.items():
        monkeypatch.setitem(query_api.app.dependency_overrides, dependency, override)
    old_target = {
        "project_id": target.project_id,
        "application_id": target.application_id,
        "log_id": target.log_id,
        "retirement_key_id": target.retirement_key_id,
        "retirement_hmac": target.retirement_hmac,
    }
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=query_api.app), base_url="http://query"
    ) as client:
        response = await client.post(
            "/v0.1/admin/log-lifecycle/apply-retirements",
            json={
                "tenant_id": tenant,
                "command_id": command,
                "reason": "DELETE",
                "targets": [old_target],
            },
        )
    assert response.status_code == 200, response.text
    assert response.json()["tombstoned_count"] == 1


async def test_superseded_runner_cannot_revoke_newer_tenant_completion(
    lifecycle_engine,
    candidate_engine,
    candidate_store,
    monkeypatch,
):
    tenant, deployment = "round9-progress", "round9-progress"
    authority, session, _ = await _begin_restore_session(lifecycle_engine, deployment)
    await authority.enroll_tenant(tenant, _cmd(), operator_fingerprint="review")
    await authority.enroll_retirement_key(
        "k1", _cmd(), operator_fingerprint="review", sha256_fingerprint="a" * 64
    )
    progress_command_id = _cmd()
    await authority.retire_log_records(
        deployment,
        tenant,
        progress_command_id,
        operator_fingerprint="review",
        targets=[_target("deleted")],
        reason="DELETE",
    )
    # Round 10, findings 2/3: a journaled DELETE is replayable only once the
    # LIVE database confirms applying it.
    await authority.acknowledge_log_retirement_applied(tenant, progress_command_id)
    await _install_marker_for_session(authority, candidate_engine, session)
    older = CandidateReconciliationRunner(
        authority, candidate_store, candidate_engine, configured_retirement_keys={}
    )
    newer = CandidateReconciliationRunner(
        authority, candidate_store, candidate_engine, configured_retirement_keys={}
    )
    pending, resume = asyncio.Event(), asyncio.Event()
    acknowledge = authority.acknowledge_restore_tenant_progress

    async def hold_first_progress(*args, **kwargs):
        if kwargs["completed"] is False and not pending.is_set():
            pending.set()
            await resume.wait()
        return await acknowledge(*args, **kwargs)

    monkeypatch.setattr(authority, "acknowledge_restore_tenant_progress", hold_first_progress)
    old_run = asyncio.create_task(older.reconcile(session))
    did_pause = asyncio.create_task(pending.wait())
    try:
        done, _ = await asyncio.wait(
            {old_run, did_pause}, timeout=10, return_when=asyncio.FIRST_COMPLETED
        )
        assert did_pause in done, "older runner did not reach the authority progress write"
        summary = await newer.reconcile(session)
        assert not summary.blocked
    finally:
        resume.set()
        did_pause.cancel()
        await asyncio.gather(old_run, did_pause, return_exceptions=True)
    finalized = await authority.finalize_restore(
        deployment,
        session,
        _cmd(),
        operator_fingerprint="review",
        candidate_incarnation_id=summary.candidate_incarnation_id,
    )
    assert finalized.state == "FINALIZED"
