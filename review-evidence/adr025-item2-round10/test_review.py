"""Independent ADR-025 Item 2 checks against disposable PostgreSQL."""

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

pytest_plugins = ["tests.conformance.conftest"]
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
