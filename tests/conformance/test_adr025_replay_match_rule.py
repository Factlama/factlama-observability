"""ADR-025 Phase 4 item 2: a replayed retirement event must act on
exactly what the authority decided.

Independent review (2026-11-28, round 7, finding 4, High), both
directions: an EXACT event matched a legacy own-identity row and then
traversal used that row to tombstone an unrelated structured record;
and a valid COMPATIBILITY event replayed after an EXACT guard left the
guard EXACT, because the insert used `ON CONFLICT DO NOTHING`.
"""

import uuid

from sqlalchemy import select

from lifecycle.records import LogRetirementTarget as AuthorityTarget
from restore.replay import CandidateReconciliationRunner
from storage.logs import RetirementIdentityRepresentation
from storage.postgres.tables import log_retired_identities, normalized_logs
from tests.conformance.test_lifecycle_authority_store import _cmd
from tests.conformance.test_restore_reconciliation import (
    _begin_restore_session,
    _install_marker_for_session,
    _seed_candidate_log,
)


async def _session(lifecycle_engine, tenant_id):
    store, session_id, _ = await _begin_restore_session(lifecycle_engine, f"dep-{uuid.uuid4().hex}")
    status = await store.get_restore_session(session_id)
    await store.enroll_tenant(tenant_id, _cmd(), operator_fingerprint="op-1")
    await store.enroll_retirement_key(
        "k1", _cmd(), operator_fingerprint="op-1", sha256_fingerprint="a" * 64
    )
    return store, session_id, status.deployment_id


async def test_an_exact_event_must_not_widen_through_a_pre_rollout_row(
    lifecycle_engine, candidate_engine, candidate_store
):
    """4a: an EXACT event matched a legacy own-identity row, then
    traversal used that row to tombstone an unrelated structured row."""
    tenant_id = f"tenant-{uuid.uuid4().hex}"
    shared = "5" * 64
    # A pre-rollout record whose OWN identity is the imprecise shape.
    await _seed_candidate_log(
        candidate_engine,
        tenant_id=tenant_id,
        log_id="log-legacy",
        hmac=shared,
        ingestion_seq=1,
        own_representation=RetirementIdentityRepresentation.PRE_ROLLOUT,
    )
    # An unrelated modern structured record carrying the same imprecise
    # shape as its compatibility alias only.
    await _seed_candidate_log(
        candidate_engine,
        tenant_id=tenant_id,
        log_id="log-unrelated",
        hmac="6" * 64,
        body_status="PRESENT",
        ingestion_seq=2,
        extra_aliases=(("k1", shared),),
    )

    authority_store, session_id, deployment_id = await _session(lifecycle_engine, tenant_id)
    exact_command_id = _cmd()
    await authority_store.retire_log_records(
        deployment_id,
        tenant_id,
        exact_command_id,
        operator_fingerprint="op-1",
        targets=[
            AuthorityTarget(
                project_id="p1",
                application_id="a1",
                log_id="log-legacy",
                retirement_key_id="k1",
                retirement_hmac=shared,
                match_rule="EXACT",
            )
        ],
        reason="DELETE",
    )
    # Round 10, findings 2/3: a journaled DELETE is replayable only once the
    # LIVE database confirms applying it; a real operator deletion always has
    # that acknowledgement.
    await authority_store.acknowledge_log_retirement_applied(tenant_id, exact_command_id)
    await _install_marker_for_session(authority_store, candidate_engine, session_id)
    runner = CandidateReconciliationRunner(
        authority_store, candidate_store, candidate_engine, configured_retirement_keys={}
    )
    summary = await runner.reconcile(session_id)
    assert not summary.blocked, summary

    async with candidate_engine.connect() as conn:
        statuses = dict(
            (
                await conn.execute(
                    select(normalized_logs.c.log_id, normalized_logs.c.body_status).where(
                        normalized_logs.c.tenant_id == tenant_id
                    )
                )
            ).all()
        )
    assert statuses["log-legacy"] == "DELETED"
    assert statuses["log-unrelated"] != "DELETED", (
        "an EXACT event must not widen through a pre-rollout row it matched"
    )


async def test_a_compatibility_event_must_upgrade_an_existing_exact_guard(
    lifecycle_engine, candidate_engine, candidate_store
):
    """4b: replaying a valid COMPATIBILITY event after an EXACT guard left
    the guard EXACT, because the insert used ON CONFLICT DO NOTHING."""
    tenant_id = f"tenant-{uuid.uuid4().hex}"
    shared = "7" * 64
    await _seed_candidate_log(
        candidate_engine, tenant_id=tenant_id, log_id="log-one", hmac=shared, ingestion_seq=1
    )

    authority_store, session_id, deployment_id = await _session(lifecycle_engine, tenant_id)
    for rule in ("EXACT", "COMPATIBILITY"):
        command_id = _cmd()
        await authority_store.retire_log_records(
            deployment_id,
            tenant_id,
            command_id,
            operator_fingerprint="op-1",
            targets=[
                AuthorityTarget(
                    project_id="p1",
                    application_id="a1",
                    log_id="log-one",
                    retirement_key_id="k1",
                    retirement_hmac=shared,
                    match_rule=rule,
                )
            ],
            reason="DELETE",
        )
        # Round 9, finding 3: a replay only honours the WIDER
        # COMPATIBILITY rule for a command the LIVE database confirmed
        # applying. This test is about the GUARD UNION, so both commands
        # are acknowledged -- otherwise the compatibility event would be
        # narrowed to EXACT before the union is ever exercised.
        await authority_store.acknowledge_log_retirement_applied(tenant_id, command_id)
    await _install_marker_for_session(authority_store, candidate_engine, session_id)
    runner = CandidateReconciliationRunner(
        authority_store, candidate_store, candidate_engine, configured_retirement_keys={}
    )
    summary = await runner.reconcile(session_id)
    assert not summary.blocked, summary

    async with candidate_engine.connect() as conn:
        rules = {
            row.match_rule
            for row in (
                await conn.execute(
                    select(log_retired_identities.c.match_rule).where(
                        log_retired_identities.c.tenant_id == tenant_id,
                        log_retired_identities.c.retirement_hmac == shared,
                    )
                )
            ).all()
        }
    assert rules == {"COMPATIBILITY"}, (
        f"the union of EXACT and COMPATIBILITY must be COMPATIBILITY, got {rules}"
    )
