"""ADR-025 Phase 4 item 2: the effective retirement rule, and when a
journaled decision becomes replayable.

Permanent home for independent review round 10's six reproductions
(2026-11-28), plus two cases the review NAMED but its probes do not
assert (see the end of this module). The review's own copy lives in
`review-evidence/adr025-item2-round10/test_review.py`, outside the
default collection; these run in CI.

The three design gaps round 10 found:

1. The effective rule changed between selection, apply and replay -- an
   exact selection that matched a legacy own-identity row emitted a
   COMPATIBILITY target for it, so the guard recorded a wider
   authorization than the selection had and the restore deleted a body
   the live apply had spared. A single global bridging flag also let one
   legacy root widen an unrelated exact root in the same batch. The rule
   is now tracked per TRAVERSAL PATH and carried into the journal and
   guard.
2. `applied_through_revision` (the contiguous applied prefix) answered
   the wrong question about individual commands. The per-command
   acknowledgement already existed and is the right index.
3. An EXACT command whose manifest live apply REJECTED was still
   replayable, and tombstoned a different row whose own identity matched
   the bad hmac. An unverified decision now mutates nothing.
"""

from contextlib import suppress
from dataclasses import replace

import pytest
from sqlalchemy import select

from lifecycle.errors import LifecycleStateError, LifecycleValidationError
from lifecycle.postgres.tables import log_retirement_applied_commands
from restore.replay import CandidateReconciliationRunner, ReconciliationBlockedError
from storage.errors import LogRetirementIdentityMismatchError
from storage.logs import RetirementIdentityRepresentation, RetirementMatchRule
from storage.postgres.tables import log_content, log_retired_identities, normalized_logs
from tests.conformance.test_lifecycle_authority_store import _cmd
from tests.conformance.test_log_retirement import _journal_retirement
from tests.conformance.test_restore_reconciliation import (
    _begin_restore_session,
    _install_marker_for_session,
    _seed_candidate_log,
)

pytestmark = pytest.mark.asyncio

TENANT = "round10-tenant"
LEGACY_HMAC = "1" * 64
STRUCTURED_HMAC = "2" * 64


async def _body_state(engine, log_id):
    async with engine.connect() as conn:
        return (
            await conn.execute(
                select(log_content.c.body_status, log_content.c.ciphertext).where(
                    log_content.c.log_id == log_id
                )
            )
        ).one()


async def _guard_rule(engine, hmac):
    async with engine.connect() as conn:
        return await conn.scalar(
            select(log_retired_identities.c.match_rule).where(
                log_retired_identities.c.retirement_hmac == hmac
            )
        )


async def _restore_runner(lifecycle_engine, candidate_engine, candidate_store):
    authority, session, _ = await _begin_restore_session(lifecycle_engine, "round10-candidate")
    await authority.enroll_tenant(TENANT, _cmd(), operator_fingerprint="review")
    await authority.enroll_retirement_key(
        "k1", _cmd(), operator_fingerprint="review", sha256_fingerprint="a" * 64
    )
    await _install_marker_for_session(authority, candidate_engine, session)
    runner = CandidateReconciliationRunner(
        authority, candidate_store, candidate_engine, configured_retirement_keys={}
    )
    return authority, session, runner


async def _source_decision(store, authority, *, log_id):
    resolved = await store.resolve_log_retirement_targets(TENANT, log_ids=[log_id])
    targets = list(resolved.targets)
    command = await _journal_retirement(
        authority, deployment_id="round10-source", tenant_id=TENANT, targets=targets
    )
    return command, targets


async def _seed_legacy(engine):
    await _seed_candidate_log(
        engine,
        tenant_id=TENANT,
        log_id="legacy",
        hmac=LEGACY_HMAC,
        own_representation=RetirementIdentityRepresentation.PRE_ROLLOUT,
    )


async def _seed_structured(engine, *, compatible_with=LEGACY_HMAC, ingestion_seq=1):
    await _seed_candidate_log(
        engine,
        tenant_id=TENANT,
        log_id="structured",
        hmac=STRUCTURED_HMAC,
        body_status="PRESENT",
        extra_aliases=(("k1", compatible_with),),
        ingestion_seq=ingestion_seq,
    )


async def test_exact_live_apply_cannot_authorize_compatibility_on_restore(
    store,
    engine,
    lifecycle_engine,
    candidate_engine,
    candidate_store,
):
    authority, session, runner = await _restore_runner(
        lifecycle_engine, candidate_engine, candidate_store
    )
    await _seed_legacy(engine)
    await _seed_candidate_log(
        engine, tenant_id=TENANT, log_id="modern-bodyless", hmac=LEGACY_HMAC, ingestion_seq=2
    )
    await _seed_structured(engine, ingestion_seq=3)
    await _seed_structured(candidate_engine)

    command, targets = await _source_decision(store, authority, log_id="modern-bodyless")
    await store.apply_log_retirements(TENANT, command, targets=targets, reason="DELETE")
    assert await _body_state(engine, "structured") == ("PRESENT", b"ciphertext-bytes")
    summary = await runner.reconcile(session)
    assert not summary.blocked
    candidate_status, _ = await _body_state(candidate_engine, "structured")
    assert (await _guard_rule(engine, LEGACY_HMAC), candidate_status) == (
        RetirementMatchRule.EXACT.value,
        "REDACTED",
    )


async def test_batching_a_legacy_root_cannot_widen_an_unrelated_exact_root(
    store,
    engine,
    authority_store,
):
    unrelated_hmac = "3" * 64
    await _seed_legacy(engine)
    await _seed_candidate_log(
        engine,
        tenant_id=TENANT,
        log_id="modern-bodyless",
        hmac=unrelated_hmac,
        ingestion_seq=2,
    )
    await _seed_structured(engine, compatible_with=unrelated_hmac, ingestion_seq=3)
    resolved = await store.resolve_log_retirement_targets(
        TENANT, log_ids=["legacy", "modern-bodyless"]
    )
    command = await _journal_retirement(
        authority_store,
        deployment_id="round10-source",
        tenant_id=TENANT,
        targets=list(resolved.targets),
    )
    await store.apply_log_retirements(
        TENANT, command, targets=list(resolved.targets), reason="DELETE"
    )
    assert await _body_state(engine, "structured") == ("PRESENT", b"ciphertext-bytes")


async def test_valid_later_applied_command_is_verified_despite_earlier_gap(
    store,
    engine,
    lifecycle_engine,
    candidate_engine,
    candidate_store,
):
    authority, session, runner = await _restore_runner(
        lifecycle_engine, candidate_engine, candidate_store
    )
    await _seed_candidate_log(
        engine, tenant_id=TENANT, log_id="earlier", hmac="3" * 64, ingestion_seq=2
    )
    await _seed_legacy(engine)
    await _seed_structured(candidate_engine)
    earlier, _ = await _source_decision(store, authority, log_id="earlier")
    legacy, targets = await _source_decision(store, authority, log_id="legacy")
    assert await store.apply_log_retirements(TENANT, legacy, targets=targets, reason="DELETE") == 1
    async with lifecycle_engine.connect() as conn:
        acknowledged_ids = set(
            (await conn.execute(select(log_retirement_applied_commands.c.command_id))).scalars()
        )
    assert acknowledged_ids == {legacy}
    assert earlier != legacy
    summary = await runner.reconcile(session)
    assert not summary.blocked
    assert (await _body_state(candidate_engine, "structured"))[0] == "DELETED"


@pytest.mark.parametrize("check", ["finalization", "catch-up"])
async def test_acknowledging_a_replayed_legacy_command_invalidates_narrow_completion(
    store,
    engine,
    lifecycle_engine,
    candidate_engine,
    candidate_store,
    check,
):
    authority, session, runner = await _restore_runner(
        lifecycle_engine, candidate_engine, candidate_store
    )
    await _seed_legacy(engine)
    await _seed_structured(candidate_engine)
    command, targets = await _source_decision(store, authority, log_id="legacy")
    with suppress(ReconciliationBlockedError):
        await runner.reconcile(session)
    before = await _guard_rule(candidate_engine, LEGACY_HMAC)
    assert await store.apply_log_retirements(TENANT, command, targets=targets, reason="DELETE") == 1
    eligible = False
    if check == "finalization" and before != RetirementMatchRule.COMPATIBILITY:
        status = await authority.get_restore_session(session)
        assert status is not None
        try:
            await authority.finalize_restore(
                status.deployment_id,
                session,
                _cmd(),
                operator_fingerprint="review",
                candidate_incarnation_id=status.candidate_incarnation_id,
            )
        except LifecycleStateError:
            pass
        else:
            eligible = True
    if eligible:
        pytest.fail(
            "finalization accepted an EXACT-only completion after COMPATIBILITY was verified"
        )
    rerun = await runner.reconcile(session)
    assert not rerun.blocked
    assert (await _body_state(candidate_engine, "structured"))[0] == "DELETED"
    assert await _guard_rule(candidate_engine, LEGACY_HMAC) == RetirementMatchRule.COMPATIBILITY


async def test_unverified_exact_identity_rejected_live_cannot_tombstone_another_row(
    store,
    engine,
    lifecycle_engine,
    candidate_engine,
    candidate_store,
):
    authority, session, runner = await _restore_runner(
        lifecycle_engine, candidate_engine, candidate_store
    )
    await _seed_candidate_log(engine, tenant_id=TENANT, log_id="selected", hmac=LEGACY_HMAC)
    await _seed_structured(candidate_engine)
    resolved = await store.resolve_log_retirement_targets(TENANT, log_ids=["selected"])
    (target,) = resolved.targets
    mismatched = replace(target, retirement_hmac=STRUCTURED_HMAC)
    try:
        command = await _journal_retirement(
            authority, deployment_id="round10-source", tenant_id=TENANT, targets=[mismatched]
        )
    except (LifecycleValidationError, LifecycleStateError):
        return
    with pytest.raises(LogRetirementIdentityMismatchError):
        await store.apply_log_retirements(TENANT, command, targets=[mismatched], reason="DELETE")

    with suppress(ReconciliationBlockedError):
        await runner.reconcile(session)
    async with candidate_engine.connect() as conn:
        status = await conn.scalar(
            select(normalized_logs.c.body_status).where(normalized_logs.c.log_id == "structured")
        )
    assert status in ("PRESENT", "REDACTED")


# --------------------------------------------------------------------
# Cases the review named but its probes do not assert.
# --------------------------------------------------------------------


async def test_a_skipped_unverified_revision_is_replayed_by_a_fresh_runner(
    store,
    engine,
    lifecycle_engine,
    candidate_engine,
    candidate_store,
):
    """Round 10, finding 2, third case: "A fresh run also skipped the
    revision because it was behind the checkpoint."

    An unverified revision that matches nothing on the candidate is
    skipped rather than blocked -- but the checkpoint must NOT advance
    past it, or a later run resumes beyond it and never replays it once
    the live database confirms its command. The review's own probes do
    not re-run reconciliation after the acknowledgement, so this asserts
    it directly, with a FRESH runner to prove the guarantee is durable
    rather than held in the first runner's memory.
    """
    authority, session, runner = await _restore_runner(
        lifecycle_engine, candidate_engine, candidate_store
    )
    # Revision 1 names an identity absent from the candidate, so it is
    # skipped. Revision 2 is verified and replays.
    await _seed_candidate_log(
        engine, tenant_id=TENANT, log_id="absent-here", hmac="4" * 64, ingestion_seq=2
    )
    await _seed_legacy(engine)
    await _seed_structured(candidate_engine)
    skipped, _ = await _source_decision(store, authority, log_id="absent-here")
    legacy, targets = await _source_decision(store, authority, log_id="legacy")
    assert await store.apply_log_retirements(TENANT, legacy, targets=targets, reason="DELETE") == 1

    first = await runner.reconcile(session)
    assert not first.blocked, first
    # The skipped revision left this tenant incomplete, so nothing can be
    # finalized on a partially-verified journal.
    result = next(r for r in first.tenant_results if r.tenant_id == TENANT)
    assert result.through_revision == 0, (
        f"the checkpoint must stay behind the skipped revision, got {result.through_revision}"
    )

    # The live database now confirms the skipped command...
    await authority.acknowledge_log_retirement_applied(TENANT, skipped)

    # ...and a FRESH runner replays it rather than resuming past it.
    fresh = CandidateReconciliationRunner(
        authority, candidate_store, candidate_engine, configured_retirement_keys={}
    )
    second = await fresh.reconcile(session)
    assert not second.blocked, second
    replayed = next(r for r in second.tenant_results if r.tenant_id == TENANT)
    assert replayed.through_revision == 2, (
        f"both revisions must be replayed once verified, got {replayed.through_revision}"
    )


async def test_acknowledging_a_command_invalidates_a_recorded_completion(
    store,
    engine,
    lifecycle_engine,
    candidate_engine,
    candidate_store,
):
    """Round 10, finding 2: "make newly verified decisions invalidate
    stale completion and trigger catch-up."

    Two mechanisms do this, and this test covers the second:

    - A pass that SKIPPED an unverified entry reports the tenant not
      completed (`completed=not unverified_pending`), so there is no
      completion to go stale. That is asserted by
      `test_a_skipped_unverified_revision_is_replayed_by_a_fresh_runner`.
    - A decision journaled after a genuinely CLEAN pass invalidates that
      pass's completion, because journaling advances the authority change
      epoch and a completion carries the epoch it was verified at. A
      catch-up pass is then required before finalization.

    Stated precisely because I first "fixed" this with an extra epoch
    bump on acknowledgement, and reverting that bump failed no test --
    the journaling bump already covers every reachable case, so the extra
    one was removed rather than kept as unjustifiable belt-and-braces.
    """
    authority, session, runner = await _restore_runner(
        lifecycle_engine, candidate_engine, candidate_store
    )
    await _seed_legacy(engine)
    command, targets = await _source_decision(store, authority, log_id="legacy")
    assert await store.apply_log_retirements(TENANT, command, targets=targets, reason="DELETE") == 1

    clean = await runner.reconcile(session)
    assert not clean.blocked, clean
    status = await authority.get_restore_session(session)
    assert status is not None

    # A second command is journaled AND acknowledged after that clean pass.
    await _seed_candidate_log(
        engine, tenant_id=TENANT, log_id="later", hmac="5" * 64, ingestion_seq=2
    )
    later, later_targets = await _source_decision(store, authority, log_id="later")
    await store.apply_log_retirements(TENANT, later, targets=later_targets, reason="DELETE")

    with pytest.raises(LifecycleStateError):
        await authority.finalize_restore(
            status.deployment_id,
            session,
            _cmd(),
            operator_fingerprint="review",
            candidate_incarnation_id=status.candidate_incarnation_id,
        )

    # A catch-up pass re-establishes completion, and then finalization works.
    assert not (await runner.reconcile(session)).blocked
    finalized = await authority.finalize_restore(
        status.deployment_id,
        session,
        _cmd(),
        operator_fingerprint="review",
        candidate_incarnation_id=status.candidate_incarnation_id,
    )
    assert finalized.state == "FINALIZED"
