"""ADR-025 Phase 4 item 2: the retirement manifest model, verified.

Permanent home for the consolidated independent review's probes plus
round 11's (2026-11-28). The reviewer's own copies live under
`review-evidence/`, outside the default collection; these run in CI.

Every case here is a consequence of one of the three definitions in
`docs/ADR025_RETIREMENT_MANIFEST_MODEL.md`:

- **A/B, the manifest**: a target's rule is the narrower of how far the
  selection reaches through its record and what that identity's own
  stored representation can justify; reachability follows authorization
  alone; and apply reconstructs reachability from the MANIFEST, which is
  what lets it detect an incomplete one.
- **C, discharge**: who created an obligation decides what discharges it
  -- live apply for an operator decision, the fenced attempt for the
  runner's own expiry, and the purge for a tenant being offboarded.
"""

import json
from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import select

from lifecycle.errors import LifecycleConflictError
from lifecycle.postgres.tables import restore_session_completion, restore_tenant_progress
from lifecycle.records import EvidenceAssertion, EvidenceAssertionCode
from storage.errors import LogRetirementIdentityMismatchError, LogRetirementManifestConflictError
from storage.logs import RetirementIdentityRepresentation, RetirementMatchRule
from storage.postgres.backend import PostgresTelemetryStore
from tests.conformance.test_adr025_effective_rule_and_verification import (
    LEGACY_HMAC,
    STRUCTURED_HMAC,
    TENANT,
    _body_state,
    _restore_runner,
    _seed_legacy,
    _seed_structured,
    _source_decision,
)
from tests.conformance.test_adr025_log_content_capture import (
    DEPLOYMENT,
    TEMPLATE_ID,
    TEMPLATES,
    _fence,
    _ingress,
    _post,
    _present,
    _request,
    _rows,
    _single,
    _structured,
)
from tests.conformance.test_adr025_log_content_capture import (
    TENANT as CAPTURE_TENANT,
)
from tests.conformance.test_adr025_log_content_capture import (
    capture_authority as capture_authority,
)
from tests.conformance.test_lifecycle_authority_store import _cmd
from tests.conformance.test_log_retirement import _journal_retirement
from tests.conformance.test_restore_promotion import _attest_and_promote
from tests.conformance.test_restore_reconciliation import _seed_candidate_log

pytestmark = pytest.mark.asyncio


async def test_apply_cannot_acknowledge_a_partial_compatibility_manifest(
    store, engine, authority_store
):
    await _seed_legacy(engine)
    await _seed_structured(engine, ingestion_seq=2)
    selection = await store.resolve_log_retirement_targets(TENANT, log_ids=["legacy"])
    assert {target.log_id for target in selection.targets} == {"legacy", "structured"}
    partial = [target for target in selection.targets if target.log_id == "legacy"]
    command = await _journal_retirement(
        authority_store, deployment_id="partial-source", tenant_id=TENANT, targets=partial
    )

    try:
        await store.apply_log_retirements(TENANT, command, targets=partial, reason="DELETE")
    except LogRetirementIdentityMismatchError:
        return

    page = await authority_store.export_retirement_journal(TENANT, cursor=None, limit=10)
    state = (await _body_state(engine, "structured")).body_status
    pytest.fail(
        f"partial manifest applied, acknowledged={command in page.applied_command_ids}, "
        f"duplicate status={state}"
    )


async def test_pending_unverified_command_does_not_publish_session_completion(
    store, engine, lifecycle_engine, candidate_engine, candidate_store
):
    authority, session, runner = await _restore_runner(
        lifecycle_engine, candidate_engine, candidate_store
    )
    await _seed_candidate_log(engine, tenant_id=TENANT, log_id="source", hmac=LEGACY_HMAC)
    await _source_decision(store, authority, log_id="source")

    summary = await runner.reconcile(session)
    async with lifecycle_engine.connect() as conn:
        tenant_completed = await conn.scalar(
            select(restore_tenant_progress.c.completed).where(
                restore_tenant_progress.c.session_id == session
            )
        )
        session_completed = await conn.scalar(
            select(restore_session_completion.c.session_id).where(
                restore_session_completion.c.session_id == session
            )
        )
    assert (tenant_completed, session_completed) == (False, None), summary


async def test_restore_generated_expiry_does_not_block_reopening_the_promoted_database(
    lifecycle_engine, candidate_engine, candidate_store
):
    authority, session, runner = await _restore_runner(
        lifecycle_engine, candidate_engine, candidate_store
    )
    await _seed_candidate_log(
        candidate_engine,
        tenant_id=TENANT,
        log_id="expired",
        body_status="PRESENT",
        expires_at=datetime.now(timezone.utc) - timedelta(days=1),
    )
    assert not (await runner.reconcile(session)).blocked
    assert await _body_state(candidate_engine, "expired") == ("EXPIRED", None)
    status = await authority.get_restore_session(session)
    assert status is not None
    deployment = status.deployment_id
    await authority.finalize_restore(
        deployment,
        session,
        _cmd(),
        operator_fingerprint="review",
        candidate_incarnation_id=status.candidate_incarnation_id,
    )
    await _attest_and_promote(authority, deployment, session)

    await authority.begin_fencing(deployment, _cmd(), operator_fingerprint="review")
    fence = await authority.attest_evidence(
        deployment,
        _cmd(),
        operator_fingerprint="review",
        operation="FENCE_CONFIRM",
        assertions=[EvidenceAssertion(EvidenceAssertionCode.WORKERS_DRAINED, "REVIEW")],
    )
    fenced = await authority.confirm_fenced(
        deployment, _cmd(), operator_fingerprint="review", evidence_ids=[fence.evidence_id]
    )
    ready = await authority.attest_evidence(
        deployment,
        _cmd(),
        operator_fingerprint="review",
        operation="REOPEN",
        assertions=[EvidenceAssertion(EvidenceAssertionCode.READINESS_CONFIRMED, "REVIEW")],
    )
    await authority.reopen(
        deployment,
        _cmd(),
        operator_fingerprint="review",
        expected_fenced_generation=fenced.generation,
        readiness_evidence_ids=[ready.evidence_id],
    )


async def test_exact_replay_requires_the_named_rows_own_identity(
    store, engine, lifecycle_engine, candidate_engine, candidate_store
):
    authority, session, runner = await _restore_runner(
        lifecycle_engine, candidate_engine, candidate_store
    )
    await _seed_candidate_log(engine, tenant_id=TENANT, log_id="same-id", hmac=LEGACY_HMAC)
    command, targets = await _source_decision(store, authority, log_id="same-id")
    assert await store.apply_log_retirements(TENANT, command, targets=targets, reason="DELETE") == 1
    await _seed_candidate_log(
        candidate_engine,
        tenant_id=TENANT,
        log_id="same-id",
        hmac=STRUCTURED_HMAC,
        body_status="PRESENT",
        extra_aliases=(("k1", LEGACY_HMAC),),
    )

    summary = await runner.reconcile(session)
    assert summary.blocked, summary


@pytest.mark.parametrize("stage", ["journal", "apply"])
async def test_reusing_a_command_with_an_explicitly_changed_rule_is_rejected(
    store, engine, authority_store, stage
):
    await _seed_candidate_log(
        engine,
        tenant_id=TENANT,
        log_id="source",
        hmac=LEGACY_HMAC,
        own_representation=RetirementIdentityRepresentation.PRE_ROLLOUT,
    )
    command, targets = await _source_decision(store, authority_store, log_id="source")
    (target,) = targets
    assert target.match_rule == RetirementMatchRule.COMPATIBILITY
    changed = [replace(target, match_rule=RetirementMatchRule.EXACT)]
    if stage == "journal":
        with pytest.raises(LifecycleConflictError):
            await _journal_retirement(
                authority_store,
                deployment_id="round10-source",
                tenant_id=TENANT,
                targets=changed,
                command_id=command,
            )
    else:
        assert (
            await store.apply_log_retirements(TENANT, command, targets=targets, reason="DELETE")
            == 1
        )
        with pytest.raises(
            (LogRetirementIdentityMismatchError, LogRetirementManifestConflictError)
        ):
            await store.apply_log_retirements(TENANT, command, targets=changed, reason="DELETE")


async def test_live_purged_offboarding_discharges_preexisting_retirement_work(
    capture_authority, engine
):
    async with _ingress() as client:
        await _post(client, _single())
    [(log, content)] = await _rows(engine)
    _present(log, content)
    store = PostgresTelemetryStore(engine, authority_client=capture_authority)
    fence_evidence = await _fence(capture_authority)
    selection = await store.resolve_log_retirement_targets(CAPTURE_TENANT, log_ids=[log.log_id])
    await capture_authority.retire_log_records(
        DEPLOYMENT,
        CAPTURE_TENANT,
        "pending-delete",
        operator_fingerprint="review",
        targets=list(selection.targets),
        reason="DELETE",
    )
    await capture_authority.begin_tenant_offboarding(
        DEPLOYMENT,
        CAPTURE_TENANT,
        "offboard",
        operator_fingerprint="review",
        evidence_ids=fence_evidence,
    )
    purge = await store.offboard_purge_tenant(
        CAPTURE_TENANT, "offboard", operator_fingerprint="review"
    )
    assert purge.state == "LIVE_PURGED"
    assert await _rows(engine) == []

    fenced = await capture_authority.current_deployment_state(DEPLOYMENT)
    ready = await capture_authority.attest_evidence(
        DEPLOYMENT,
        _cmd(),
        operator_fingerprint="review",
        operation="REOPEN",
        assertions=[EvidenceAssertion(EvidenceAssertionCode.READINESS_CONFIRMED, "REVIEW")],
    )
    await capture_authority.reopen(
        DEPLOYMENT,
        _cmd(),
        operator_fingerprint="review",
        expected_fenced_generation=fenced.generation,
        readiness_evidence_ids=[ready.evidence_id],
    )


async def test_capture_outcomes_preserve_the_full_normalized_metadata_projection(
    capture_authority, engine, monkeypatch
):
    config_var = "FACTLAMA_LOG_CAPTURE_TEMPLATES"
    oversized = {**TEMPLATES[TEMPLATE_ID], "text": "x" * 65_537}
    cases = [
        (TEMPLATES, "PRESENT"),
        (None, "REDACTED"),
        ({TEMPLATE_ID: oversized}, "NOT_CAPTURED"),
        ({"empty_message": TEMPLATES["empty_message"]}, "REDACTED"),
    ]
    observed_log_ids: set[str] = set()
    projections = []
    for index, (templates, expected_status) in enumerate(cases):
        if templates is None:
            monkeypatch.delenv(config_var)
        else:
            monkeypatch.setenv(config_var, json.dumps(templates))
        request, batch = _request()
        record = _structured(batch, slot=1)
        record.observed_time_unix_nano = record.time_unix_nano
        # Change only the transport envelope to bypass byte-identical digest
        # replay while each case submits the same record and resource fields.
        for _ in range(index):
            request.resource_logs.add()
        async with _ingress() as client:
            await _post(client, request.SerializeToString())

        [(log, content)] = [
            row for row in await _rows(engine) if row[0].log_id not in observed_log_ids
        ]
        observed_log_ids.add(log.log_id)
        assert log.body_status == expected_status
        assert content.body_status == expected_status
        assert bool(content.ciphertext) == (expected_status == "PRESENT")
        projections.append(
            {
                field: value
                for field, value in log._mapping.items()
                if field not in {"log_id", "ingestion_seq", "received_at", "body_status"}
            }
        )

    assert all(projection == projections[0] for projection in projections[1:])
