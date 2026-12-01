"""Round 7 findings 1 and 2: attempt ownership must fence candidate
WRITES through promotion, and registration/publication/finalization/
promotion must not race."""

import asyncio
import uuid

import pytest
from sqlalchemy import select, text

from lifecycle.postgres.tables import restore_session_completion
from restore.replay import CandidateReconciliationRunner, ReconciliationBlockedError
from storage.errors import CandidateAttemptSupersededError
from storage.postgres.tables import (
    candidate_restore_progress,
    log_content,
    normalized_logs,
)
from tests.conformance.test_lifecycle_authority_store import _cmd
from tests.conformance.test_restore_promotion import _attest_and_promote
from tests.conformance.test_restore_reconciliation import (
    _begin_restore_session,
    _install_marker_for_session,
    _journal_and_acknowledge,
    _seed_candidate_log,
    _target,
)


def _runner(authority_store, candidate_store, candidate_engine):
    return CandidateReconciliationRunner(
        authority_store, candidate_store, candidate_engine, configured_retirement_keys={}
    )


async def test_a_superseded_runner_cannot_erase_content_after_promotion(
    lifecycle_engine, candidate_engine, candidate_store
):
    """Finding 1 (High), the data-loss case: runner A is paused before
    content degradation, runner B reconciles and promotes the candidate,
    a real PRESENT body is then written, and A resumes.

    A must abort rather than degrade that row to REDACTED and null its
    ciphertext."""
    tenant_id = f"tenant-{uuid.uuid4().hex}"
    authority_store, session_id, _ = await _begin_restore_session(
        lifecycle_engine, f"dep-{uuid.uuid4().hex}"
    )
    status = await authority_store.get_restore_session(session_id)
    await authority_store.enroll_tenant(tenant_id, _cmd(), operator_fingerprint="op-1")
    await _install_marker_for_session(authority_store, candidate_engine, session_id)

    # Runner A begins its attempt and claims the candidate...
    runner_a = _runner(authority_store, candidate_store, candidate_engine)
    attempt_a = await runner_a.begin_attempt(session_id)

    # ...then runner B supersedes it, reconciles cleanly, and promotes.
    runner_b = _runner(authority_store, candidate_store, candidate_engine)
    summary_b = await runner_b.reconcile(session_id)
    assert not summary_b.blocked, summary_b
    receipt = await authority_store.finalize_restore(
        status.deployment_id,
        session_id,
        _cmd(),
        operator_fingerprint="op-1",
        candidate_incarnation_id=status.candidate_incarnation_id,
    )
    assert receipt.state == "FINALIZED"
    promoted = await _attest_and_promote(authority_store, status.deployment_id, session_id)
    assert promoted.state == "PROMOTED"

    # A real captured body lands on the now-live database.
    await _seed_candidate_log(
        candidate_engine,
        tenant_id=tenant_id,
        log_id="log-post-promotion",
        hmac="d" * 64,
        body_status="PRESENT",
        ingestion_seq=1,
    )

    # Runner A resumes with its stale attempt.
    with pytest.raises(CandidateAttemptSupersededError):
        await candidate_store.degrade_candidate_present_content(tenant_id, attempt_id=attempt_a)

    async with candidate_engine.connect() as conn:
        content = (
            await conn.execute(
                select(log_content.c.body_status, log_content.c.ciphertext).where(
                    log_content.c.log_id == "log-post-promotion"
                )
            )
        ).one()
        meta = (
            await conn.execute(
                select(normalized_logs.c.body_status).where(
                    normalized_logs.c.log_id == "log-post-promotion"
                )
            )
        ).scalar_one()
    assert content.body_status == "PRESENT", "a superseded runner degraded live content"
    assert content.ciphertext is not None, "a superseded runner destroyed real ciphertext"
    assert meta == "PRESENT"


async def test_a_retry_against_a_finalized_session_keeps_the_proof(
    lifecycle_engine, candidate_engine, candidate_store
):
    """Finding 2: a direct runner retry against a FINALIZED session used
    to delete the completion proof and only THEN reject the session --
    rejecting the caller while destroying the proof that session depends
    on."""
    tenant_id = f"tenant-{uuid.uuid4().hex}"
    authority_store, session_id, _ = await _begin_restore_session(
        lifecycle_engine, f"dep-{uuid.uuid4().hex}"
    )
    status = await authority_store.get_restore_session(session_id)
    await authority_store.enroll_tenant(tenant_id, _cmd(), operator_fingerprint="op-1")
    await _install_marker_for_session(authority_store, candidate_engine, session_id)
    runner = _runner(authority_store, candidate_store, candidate_engine)
    assert not (await runner.reconcile(session_id)).blocked
    await authority_store.finalize_restore(
        status.deployment_id,
        session_id,
        _cmd(),
        operator_fingerprint="op-1",
        candidate_incarnation_id=status.candidate_incarnation_id,
    )

    with pytest.raises(ReconciliationBlockedError):
        await runner.reconcile(session_id)

    async with lifecycle_engine.connect() as conn:
        rows = (
            await conn.execute(
                select(restore_session_completion.c.session_id).where(
                    restore_session_completion.c.session_id == session_id
                )
            )
        ).all()
    assert len(rows) == 1, "a rejected retry must not destroy a finalized session's proof"

    # ...and promotion still works, which is the point of keeping it.
    promoted = await _attest_and_promote(authority_store, status.deployment_id, session_id)
    assert promoted.state == "PROMOTED"


async def test_a_missing_fence_table_is_refused_before_the_candidate_is_claimed(
    lifecycle_engine, candidate_engine, candidate_store
):
    """Independent review (2026-11-28, round 8, finding 5): "Check 0017
    before claiming the candidate."

    The review's own probe asserts `check_ready` rejects a missing fence
    table; this asserts the ORDERING it also asked for, which that probe
    does not cover -- a runner must refuse before writing anything to a
    candidate it would not be able to fence. Without the ordering, the
    claim is attempted first and the refusal arrives only once the
    general gate runs, after the claim.
    """
    authority_store, session_id, _ = await _begin_restore_session(
        lifecycle_engine, f"dep-{uuid.uuid4().hex}"
    )
    await _install_marker_for_session(authority_store, candidate_engine, session_id)
    async with candidate_engine.begin() as conn:
        await conn.execute(text("DROP TABLE candidate_reconciliation_attempt"))

    runner = _runner(authority_store, candidate_store, candidate_engine)
    with pytest.raises(ReconciliationBlockedError) as blocked:
        await runner.begin_attempt(session_id)
    assert "candidate_reconciliation_attempt" in str(blocked.value)


async def test_a_superseded_runner_cannot_rewind_the_candidate_checkpoint(
    lifecycle_engine, candidate_engine, candidate_store, monkeypatch
):
    """Round 8, finding 2, second case, made permanent.

    An older runner, paused just before its first checkpoint write,
    resumed after a newer attempt had reconciled and the candidate had
    been promoted -- and rewound the checkpoint from revision 2 back to
    1. A rewound checkpoint makes a future resume replay events already
    applied, against a database that is now live.

    The review's own round-8 probe for this now fails on its own fixture,
    not on the guarantee: its DELETEs are journaled without the live
    acknowledgement that round 10 made a precondition for replay, so the
    older runner never reaches the checkpoint write at all. Modelling the
    acknowledgement restores the scenario the probe was built to test.
    """
    tenant_id = f"tenant-{uuid.uuid4().hex}"
    authority_store, session_id, _ = await _begin_restore_session(
        lifecycle_engine, f"dep-{uuid.uuid4().hex}"
    )
    status = await authority_store.get_restore_session(session_id)
    await authority_store.enroll_tenant(tenant_id, _cmd(), operator_fingerprint="op-1")
    await authority_store.enroll_retirement_key(
        "k1", _cmd(), operator_fingerprint="op-1", sha256_fingerprint="a" * 64
    )
    for log_id, digest in (("first", "a" * 64), ("second", "b" * 64)):
        await _journal_and_acknowledge(
            authority_store,
            deployment_id=status.deployment_id,
            tenant_id=tenant_id,
            targets=[_target(log_id, hmac=digest)],
        )
    await _install_marker_for_session(authority_store, candidate_engine, session_id)

    older = _runner(authority_store, candidate_store, candidate_engine)
    newer = _runner(authority_store, candidate_store, candidate_engine)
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
    old_run = asyncio.create_task(older.reconcile(session_id))
    did_pause = asyncio.create_task(pending.wait())
    try:
        done, _ = await asyncio.wait(
            {old_run, did_pause}, timeout=10, return_when=asyncio.FIRST_COMPLETED
        )
        assert did_pause in done, "older runner did not reach the checkpoint write"
        summary = await newer.reconcile(session_id)
        assert not summary.blocked, summary
        await authority_store.finalize_restore(
            status.deployment_id,
            session_id,
            _cmd(),
            operator_fingerprint="op-1",
            candidate_incarnation_id=summary.candidate_incarnation_id,
        )
        await _attest_and_promote(authority_store, status.deployment_id, session_id)
        assert await checkpoint() == 2
    finally:
        resume.set()
        did_pause.cancel()
        await asyncio.gather(old_run, did_pause, return_exceptions=True)
    assert await checkpoint() == 2, "a superseded runner rewound the candidate checkpoint"
