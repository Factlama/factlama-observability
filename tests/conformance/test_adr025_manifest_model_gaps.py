"""ADR-025 Phase 4 item 2: the manifest model's own gaps, closed.

Permanent home for the manifest-model independent review's six probes
(2026-11-28). The reviewer's copy lives under `review-evidence/`, outside
the default collection; these run in CI.

All six were gaps in the model document and implementation written in the
immediately preceding change, which is worth stating plainly: a model
published together with its implementation, in one pass, had not been
probed by its author. Four of them concern Definition C, which is why the
model stays PROPOSED until the discharge rules are accepted.

- replayability follows ORIGIN; discharge happens only after the
  candidate write commits, and an attempt may only journal for its own
  session's deployment;
- journal admission and purge completion enforce the same terminal
  tenant state;
- the runner's expiry manifest is the full closure, including identities
  under keys the expired row never had;
- apply compares the reconstructed per-identity RULES, not only the
  identity set;
- a retry's rule is compared against the durable EVENT, not against a
  request record whose shape depends on when it was written.
"""

from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import insert, select, update

from lifecycle.errors import LifecycleConflictError, LifecycleStateError
from lifecycle.postgres.tables import authority_operation
from restore.replay import ReconciliationBlockedError
from storage.errors import LogRetirementIdentityMismatchError, LogRetirementManifestConflictError
from storage.logs import RetirementIdentityRepresentation, RetirementMatchRule
from storage.postgres.tables import log_retirement_identity_aliases
from tests.conformance.test_adr025_effective_rule_and_verification import (
    LEGACY_HMAC,
    TENANT,
    _body_state,
    _guard_rule,
    _restore_runner,
    _seed_legacy,
    _source_decision,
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
    capture_authority as capture_authority,
)
from tests.conformance.test_lifecycle_authority_store import _cmd
from tests.conformance.test_log_retirement import _journal_retirement
from tests.conformance.test_restore_reconciliation import _seed_candidate_log

pytestmark = pytest.mark.asyncio


async def test_complete_manifest_cannot_narrow_one_of_two_authorized_legacy_aliases(
    store, engine, authority_store
):
    await _seed_legacy(engine)
    second_hmac = "2" * 64
    async with engine.begin() as conn:
        await conn.execute(
            insert(log_retirement_identity_aliases).values(
                tenant_id=TENANT,
                project_id="p1",
                application_id="a1",
                log_id="legacy",
                key_id="k2",
                retirement_hmac=second_hmac,
                representation=RetirementIdentityRepresentation.PRE_ROLLOUT.value,
            )
        )
    selection = await store.resolve_log_retirement_targets(TENANT, log_ids=["legacy"])
    assert {target.retirement_key_id: target.match_rule for target in selection.targets} == {
        "k1": RetirementMatchRule.COMPATIBILITY,
        "k2": RetirementMatchRule.COMPATIBILITY,
    }
    targets = [
        replace(target, match_rule=RetirementMatchRule.EXACT)
        if target.retirement_key_id == "k2"
        else target
        for target in selection.targets
    ]
    command = await _journal_retirement(
        authority_store, deployment_id="model-source", tenant_id=TENANT, targets=targets
    )
    try:
        await store.apply_log_retirements(TENANT, command, targets=targets, reason="DELETE")
    except (LogRetirementIdentityMismatchError, LogRetirementManifestConflictError):
        return
    guard = await _guard_rule(engine, second_hmac)
    pytest.fail(f"accepted a mixed-rule legacy manifest, k2 guard is {guard!r}")


async def test_runner_expiry_is_unapplied_when_replay_fails_after_journaling(
    lifecycle_engine, candidate_engine, candidate_store, monkeypatch
):
    authority, session, runner = await _restore_runner(
        lifecycle_engine, candidate_engine, candidate_store
    )
    await _seed_candidate_log(
        candidate_engine,
        tenant_id=TENANT,
        log_id="stale",
        body_status="PRESENT",
        expires_at=datetime.now(timezone.utc) - timedelta(days=1),
    )

    async def fail_before_candidate_write(*args, **kwargs):
        raise ReconciliationBlockedError("simulated failure before candidate write")

    monkeypatch.setattr(
        candidate_store, "install_retirement_guard_for_candidate", fail_before_candidate_write
    )
    with pytest.raises(ReconciliationBlockedError, match="simulated failure"):
        await runner.reconcile(session)

    page = await authority.export_retirement_journal(TENANT, cursor=None, limit=10)
    (decision,) = page.records
    assert decision.reason == "EXPIRE"
    assert await _body_state(candidate_engine, "stale") == ("PRESENT", b"ciphertext-bytes")
    assert decision.command_id not in page.applied_command_ids


async def test_a_delayed_retirement_does_not_recreate_an_obligation_after_live_purge(
    capture_authority, engine, store
):
    async with _ingress() as client:
        await _post(client, _single())
    [(log, _)] = await _rows(engine)
    evidence = await _fence(capture_authority)
    selection = await store.resolve_log_retirement_targets(CAPTURE_TENANT, log_ids=[log.log_id])
    await capture_authority.begin_tenant_offboarding(
        DEPLOYMENT, CAPTURE_TENANT, "offboard", operator_fingerprint="review", evidence_ids=evidence
    )
    result = await store.offboard_purge_tenant(
        CAPTURE_TENANT, "offboard", operator_fingerprint="review"
    )
    assert result.state == "LIVE_PURGED"

    try:
        receipt = await capture_authority.retire_log_records(
            DEPLOYMENT,
            CAPTURE_TENANT,
            "delayed-retirement",
            operator_fingerprint="review",
            targets=list(selection.targets),
            reason="DELETE",
        )
    except (LifecycleStateError, LifecycleConflictError):
        return
    page = await capture_authority.export_retirement_journal(CAPTURE_TENANT, cursor=None, limit=10)
    assert receipt.command_id in page.applied_command_ids


async def test_legacy_request_parameters_do_not_hide_an_explicitly_changed_durable_rule(
    store, engine, authority_store, lifecycle_engine
):
    await _seed_legacy(engine)
    command, targets = await _source_decision(store, authority_store, log_id="legacy")
    (target,) = targets
    assert target.match_rule == RetirementMatchRule.COMPATIBILITY
    command_row = authority_operation.c.command_id == command
    async with lifecycle_engine.begin() as conn:
        params = await conn.scalar(
            select(authority_operation.c.request_params_json).where(command_row)
        )
        del params["targets"][0]["match_rule"]
        await conn.execute(
            update(authority_operation).where(command_row).values(request_params_json=params)
        )

    await _journal_retirement(
        authority_store,
        deployment_id="round10-source",
        tenant_id=TENANT,
        targets=targets,
        command_id=command,
    )
    with pytest.raises(LifecycleConflictError):
        await _journal_retirement(
            authority_store,
            deployment_id="round10-source",
            tenant_id=TENANT,
            targets=[replace(target, match_rule=RetirementMatchRule.EXACT)],
            command_id=command,
        )


async def test_restore_attempt_can_only_create_expiry_for_its_own_deployment(
    store, engine, lifecycle_engine, candidate_engine, candidate_store
):
    authority, session, runner = await _restore_runner(
        lifecycle_engine, candidate_engine, candidate_store
    )
    attempt = await runner.begin_attempt(session)
    await authority.register_deployment("different-deployment", database_incarnation_id="other-db")
    await _seed_candidate_log(engine, tenant_id=TENANT, log_id="source", hmac=LEGACY_HMAC)
    selection = await store.resolve_log_retirement_targets(TENANT, log_ids=["source"])

    with pytest.raises((LifecycleStateError, LifecycleConflictError)):
        await authority.retire_log_records(
            "different-deployment",
            TENANT,
            _cmd(),
            operator_fingerprint="review",
            targets=list(selection.targets),
            reason="EXPIRE",
            restore_attempt=(session, attempt),
        )


async def test_runner_expiry_journals_all_own_aliases_of_the_retired_duplicates(
    lifecycle_engine, candidate_engine, candidate_store
):
    authority, session, runner = await _restore_runner(
        lifecycle_engine, candidate_engine, candidate_store
    )
    await authority.enroll_retirement_key(
        "k2", _cmd(), operator_fingerprint="review", sha256_fingerprint="b" * 64
    )
    old_hmac, new_hmac = "a" * 64, "b" * 64
    await _seed_candidate_log(
        candidate_engine,
        tenant_id=TENANT,
        log_id="before-key-enrollment",
        hmac=old_hmac,
        body_status="PRESENT",
        expires_at=datetime.now(timezone.utc) - timedelta(days=1),
    )
    await _seed_candidate_log(
        candidate_engine,
        tenant_id=TENANT,
        log_id="after-key-enrollment",
        key_id="k2",
        hmac=new_hmac,
        body_status="PRESENT",
        ingestion_seq=2,
        expires_at=datetime.now(timezone.utc) + timedelta(days=1),
    )
    async with candidate_engine.begin() as conn:
        await conn.execute(
            insert(log_retirement_identity_aliases).values(
                tenant_id=TENANT,
                project_id="p1",
                application_id="a1",
                log_id="after-key-enrollment",
                key_id="k1",
                retirement_hmac=old_hmac,
                representation=RetirementIdentityRepresentation.CURRENT.value,
            )
        )

    assert not (await runner.reconcile(session)).blocked
    assert await _body_state(candidate_engine, "after-key-enrollment") == ("EXPIRED", None)
    page = await authority.export_retirement_journal(TENANT, cursor=None, limit=10)
    assert {record.retirement_key_id for record in page.records} == {"k1", "k2"}
    assert await _guard_rule(candidate_engine, new_hmac) == RetirementMatchRule.EXACT
