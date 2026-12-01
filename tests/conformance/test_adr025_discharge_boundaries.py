"""ADR-025 Phase 4 item 2: when the reopen gate is released.

Focused independent review (2026-11-28). Definition C's split was
accepted -- origin establishes replayability, committed work establishes
discharge -- but the implementation still released the gate too early or
left it stuck. The review supplied no probe file, so both cases are
reproduced here from its descriptions.

1. Discharge must cover the WHOLE command. Acknowledging after the first
   of two targets committed marked the entire command applied and
   advanced the authority's watermark past work that had never happened.
2. Journal admission and purge completion must SERIALIZE, not merely both
   check. A retirement paused after its terminal-state check resumed past
   a completed purge and journaled a new, undischargeable obligation.
"""

import asyncio
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import insert, select, text

from lifecycle.errors import LifecycleStateError
from lifecycle.postgres.tables import log_retirement_reconciliation
from storage.logs import RetirementIdentityRepresentation
from storage.postgres.tables import log_retirement_identity_aliases
from tests.conformance.test_adr025_effective_rule_and_verification import (
    TENANT,
    _body_state,
    _restore_runner,
)
from tests.conformance.test_adr025_log_content_capture import (
    DEPLOYMENT,
    _fence,
    _ingress,
    _post,
    _rows,
    _single,
)
from tests.conformance.test_adr025_log_content_capture import (
    TENANT as CAPTURE_TENANT,
)
from tests.conformance.test_adr025_log_content_capture import (
    capture_authority as _capture_authority_fixture,
)
from tests.conformance.test_lifecycle_authority_store import _cmd
from tests.conformance.test_restore_reconciliation import _seed_candidate_log

capture_authority = _capture_authority_fixture


async def test_a_partially_replayed_command_is_not_discharged(
    lifecycle_engine, candidate_engine, candidate_store, monkeypatch
):
    """Finding 1: stop replay after the first of two targets commits.

    The command must stay undischarged and the authority's watermark must
    not move -- the second target's work has not happened.
    """
    authority, session, runner = await _restore_runner(
        lifecycle_engine, candidate_engine, candidate_store
    )
    await authority.enroll_retirement_key(
        "k2", _cmd(), operator_fingerprint="review", sha256_fingerprint="b" * 64
    )
    # One expired record owning identities under TWO keys, so the runner's
    # own expiry command spans two revisions.
    await _seed_candidate_log(
        candidate_engine,
        tenant_id=TENANT,
        log_id="two-key",
        body_status="PRESENT",
        expires_at=datetime.now(timezone.utc) - timedelta(days=1),
    )
    async with candidate_engine.begin() as conn:
        await conn.execute(
            insert(log_retirement_identity_aliases).values(
                tenant_id=TENANT,
                project_id="p1",
                application_id="a1",
                log_id="two-key",
                key_id="k2",
                retirement_hmac="b" * 64,
                representation=RetirementIdentityRepresentation.CURRENT.value,
            )
        )

    real_install = candidate_store.install_retirement_guard_for_candidate
    installs = 0

    async def fail_after_the_first_target(*args, **kwargs):
        nonlocal installs
        installs += 1
        if installs > 1:
            raise RuntimeError("simulated failure between two targets of one command")
        return await real_install(*args, **kwargs)

    monkeypatch.setattr(
        candidate_store, "install_retirement_guard_for_candidate", fail_after_the_first_target
    )
    with pytest.raises(Exception, match="simulated failure"):
        await runner.reconcile(session)
    assert installs == 2, "the command must genuinely span two targets for this to be a test"

    page = await authority.export_retirement_journal(TENANT, cursor=None, limit=10)
    (command_id,) = {record.command_id for record in page.records}
    assert command_id not in page.applied_command_ids, (
        "a command whose second target never committed must not be discharged"
    )
    async with lifecycle_engine.connect() as conn:
        watermark = await conn.scalar(
            select(log_retirement_reconciliation.c.applied_through_revision).where(
                log_retirement_reconciliation.c.tenant_id == TENANT
            )
        )
    assert not watermark, f"the watermark must not advance past uncommitted work, got {watermark}"


async def test_a_resumed_runner_discharges_the_command_once_every_target_commits(
    lifecycle_engine, candidate_engine, candidate_store, monkeypatch
):
    """The other half of finding 1: completeness is DURABLE, so a resumed
    runner finishes the command and only then discharges it.

    This is what the review's "including when a command spans pages or
    resumes after a crash" requires, and it is why completeness is read
    from `candidate_replayed_revision` rather than from the runner's own
    position in the page."""
    authority, session, runner = await _restore_runner(
        lifecycle_engine, candidate_engine, candidate_store
    )
    await authority.enroll_retirement_key(
        "k2", _cmd(), operator_fingerprint="review", sha256_fingerprint="b" * 64
    )
    await _seed_candidate_log(
        candidate_engine,
        tenant_id=TENANT,
        log_id="two-key",
        body_status="PRESENT",
        expires_at=datetime.now(timezone.utc) - timedelta(days=1),
    )
    async with candidate_engine.begin() as conn:
        await conn.execute(
            insert(log_retirement_identity_aliases).values(
                tenant_id=TENANT,
                project_id="p1",
                application_id="a1",
                log_id="two-key",
                key_id="k2",
                retirement_hmac="b" * 64,
                representation=RetirementIdentityRepresentation.CURRENT.value,
            )
        )

    real_install = candidate_store.install_retirement_guard_for_candidate
    installs = 0

    async def fail_after_the_first_target(*args, **kwargs):
        nonlocal installs
        installs += 1
        if installs > 1:
            raise RuntimeError("simulated crash between two targets")
        return await real_install(*args, **kwargs)

    monkeypatch.setattr(
        candidate_store, "install_retirement_guard_for_candidate", fail_after_the_first_target
    )
    with pytest.raises(Exception, match="simulated crash"):
        await runner.reconcile(session)
    monkeypatch.setattr(candidate_store, "install_retirement_guard_for_candidate", real_install)

    assert not (await runner.reconcile(session)).blocked
    page = await authority.export_retirement_journal(TENANT, cursor=None, limit=10)
    expiry_commands = {r.command_id for r in page.records if r.reason == "EXPIRE"}
    assert expiry_commands <= page.applied_command_ids, (
        "every target has now committed, so the command must be discharged"
    )
    assert (await _body_state(candidate_engine, "two-key"))[0] == "EXPIRED"


async def test_journal_admission_serializes_with_purge_completion(
    capture_authority, engine, store, lifecycle_engine, monkeypatch
):
    """Finding 2: the terminal-state check must be held under the tenant
    lock, so a retirement and a purge completion cannot interleave.

    Paused just after the check, the purge's own completion must BLOCK on
    the same lock -- observed through `pg_blocking_pids`, the same way the
    round-9 lock-order probe established contention rather than guessing
    at it -- and afterwards the obligation must be discharged, not stuck.
    """
    async with _ingress() as client:
        await _post(client, _single())
    [(log, _)] = await _rows(engine)
    evidence = await _fence(capture_authority)
    selection = await store.resolve_log_retirement_targets(CAPTURE_TENANT, log_ids=[log.log_id])
    await capture_authority.begin_tenant_offboarding(
        DEPLOYMENT, CAPTURE_TENANT, "offboard", operator_fingerprint="review", evidence_ids=evidence
    )

    real_check = capture_authority._assert_tenant_not_offboarded
    holding = asyncio.Event()
    release = asyncio.Event()
    holder_pid: int | None = None

    async def pause_holding_the_tenant_lock(conn, tenant_id):
        nonlocal holder_pid
        await real_check(conn, tenant_id)
        holder_pid = await conn.scalar(text("SELECT pg_backend_pid()"))
        holding.set()
        await release.wait()

    monkeypatch.setattr(
        capture_authority, "_assert_tenant_not_offboarded", pause_holding_the_tenant_lock
    )
    journaling = asyncio.create_task(
        capture_authority.retire_log_records(
            DEPLOYMENT,
            CAPTURE_TENANT,
            "delayed-retirement",
            operator_fingerprint="review",
            targets=list(selection.targets),
            reason="DELETE",
        )
    )
    purging = None
    try:
        await asyncio.wait_for(holding.wait(), timeout=10)
        purging = asyncio.create_task(
            store.offboard_purge_tenant(CAPTURE_TENANT, "offboard", operator_fingerprint="review")
        )
        # The purge must be genuinely blocked by the journaling
        # transaction, not merely slower than it.
        # Observed on the AUTHORITY database, which is where the tenant
        # lock lives -- the telemetry engine would never see it.
        async with lifecycle_engine.connect() as observer, asyncio.timeout(10):
            while not purging.done() and not await observer.scalar(
                text(
                    "SELECT EXISTS (SELECT 1 FROM pg_stat_activity "
                    "WHERE :holder = ANY(pg_blocking_pids(pid)))"
                ),
                {"holder": holder_pid},
            ):
                await observer.rollback()
                await asyncio.sleep(0.02)
    finally:
        release.set()
        outcomes = await asyncio.gather(
            *(task for task in (journaling, purging) if task is not None),
            return_exceptions=True,
        )

    journal_outcome = outcomes[0]
    if isinstance(journal_outcome, LifecycleStateError):
        # The purge won the race: journaling is rejected, which is the
        # other acceptable order.
        return
    assert not isinstance(journal_outcome, BaseException), journal_outcome
    # The journal won: the purge must then DISCHARGE it rather than leave
    # an obligation against an empty footprint.
    page = await capture_authority.export_retirement_journal(CAPTURE_TENANT, cursor=None, limit=10)
    assert "delayed-retirement" in page.applied_command_ids, (
        "the purge committed after the journal and must have discharged it"
    )
