"""Round 11 additions to the ADR-025 retirement manifest model suite.

See `test_adr025_manifest_model.py` and
`docs/ADR025_RETIREMENT_MANIFEST_MODEL.md`.
"""

from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import select, update

from storage.errors import LogRetirementIdentityMismatchError
from storage.logs import RetirementIdentityRepresentation, RetirementMatchRule
from storage.postgres.tables import log_retirement_identity_aliases
from tests.conformance.test_adr025_effective_rule_and_verification import (
    TENANT as RESTORE_TENANT,
)
from tests.conformance.test_adr025_effective_rule_and_verification import (
    _body_state,
    _guard_rule,
    _restore_runner,
)
from tests.conformance.test_adr025_log_content_capture import (
    DEPLOYMENT,
    _fence,
    _ingress,
    _post,
    _present,
    _request,
    _rows,
    _structured,
)
from tests.conformance.test_adr025_log_content_capture import (
    TENANT as CAPTURE_TENANT,
)
from tests.conformance.test_adr025_log_content_capture import (
    capture_authority as capture_authority,
)
from tests.conformance.test_log_retirement import _journal_retirement
from tests.conformance.test_restore_reconciliation import _seed_candidate_log

pytestmark = pytest.mark.asyncio


async def test_legacy_retirement_can_apply_its_own_resolved_manifest(
    capture_authority, engine, store
):
    request, batch = _request()
    structured = _structured(batch, slot=1)
    batch.log_records.add(time_unix_nano=structured.time_unix_nano)
    async with _ingress() as client:
        await _post(client, request.SerializeToString())

    rows = await _rows(engine)
    [(modern, content)] = [pair for pair in rows if pair[0].body_status == "PRESENT"]
    _present(modern, content)
    [legacy] = [log for log, _ in rows if log.log_id != modern.log_id]
    async with engine.begin() as conn:
        # A bodyless record has the same canonical identity before and after
        # rollout. Mark its Collector-generated alias as the migration would.
        await conn.execute(
            update(log_retirement_identity_aliases)
            .where(log_retirement_identity_aliases.c.log_id == legacy.log_id)
            .values(representation=RetirementIdentityRepresentation.PRE_ROLLOUT.value)
        )
        compat_hmac = await conn.scalar(
            select(log_retirement_identity_aliases.c.retirement_hmac).where(
                log_retirement_identity_aliases.c.log_id == modern.log_id,
                log_retirement_identity_aliases.c.representation
                == RetirementIdentityRepresentation.PRE_ITEM2.value,
            )
        )
    assert compat_hmac == legacy.retirement_hmac != modern.retirement_hmac

    await _fence(capture_authority)
    selection = await store.resolve_log_retirement_targets(CAPTURE_TENANT, log_ids=[legacy.log_id])
    targets = list(selection.targets)
    assert {target.log_id for target in targets} == {legacy.log_id, modern.log_id}
    await capture_authority.retire_log_records(
        DEPLOYMENT,
        CAPTURE_TENANT,
        "round11-legacy-delete",
        operator_fingerprint="test-operator",
        targets=targets,
        reason="DELETE",
    )
    assert (
        await store.apply_log_retirements(
            CAPTURE_TENANT, "round11-legacy-delete", targets=targets, reason="DELETE"
        )
        == 2
    )
    assert await _body_state(engine, modern.log_id) == ("DELETED", None)
    assert await _guard_rule(engine, legacy.retirement_hmac) == RetirementMatchRule.COMPATIBILITY


async def test_an_existing_root_upgraded_to_compatibility_is_expanded_again(store, engine):
    """Use a synthetic alias graph to isolate a rule-only fixed-point step."""
    tenant = "round11-graph"
    legacy_hmac, exact_hmac, leaf_hmac = (char * 64 for char in "123")
    await _seed_candidate_log(
        engine,
        tenant_id=tenant,
        log_id="legacy-root",
        hmac=legacy_hmac,
        own_representation=RetirementIdentityRepresentation.PRE_ROLLOUT,
    )
    await _seed_candidate_log(
        engine,
        tenant_id=tenant,
        log_id="exact-root",
        hmac=exact_hmac,
        extra_aliases=(("k1", legacy_hmac),),
        ingestion_seq=2,
    )
    await _seed_candidate_log(
        engine,
        tenant_id=tenant,
        log_id="compatibility-leaf",
        hmac=leaf_hmac,
        extra_aliases=(("k1", exact_hmac),),
        ingestion_seq=3,
    )

    exact = await store.resolve_log_retirement_targets(tenant, log_ids=["exact-root"])
    assert {target.log_id: target.match_rule for target in exact.targets} == {
        "exact-root": RetirementMatchRule.EXACT,
    }
    # With only the legacy root, the first step adds a record and therefore
    # loops. Listing that same record as a second root must reach the same closure.
    legacy = await store.resolve_log_retirement_targets(tenant, log_ids=["legacy-root"])
    assert {target.log_id for target in legacy.targets} == {
        "legacy-root",
        "exact-root",
        "compatibility-leaf",
    }
    both = await store.resolve_log_retirement_targets(tenant, log_ids=["legacy-root", "exact-root"])
    assert {target.log_id: target.match_rule for target in both.targets} == {
        target.log_id: target.match_rule for target in legacy.targets
    }


async def test_operator_expiry_rejected_live_cannot_expire_an_unexpired_candidate_row(
    store, engine, lifecycle_engine, candidate_engine, candidate_store
):
    authority, session, runner = await _restore_runner(
        lifecycle_engine, candidate_engine, candidate_store
    )
    source_hmac, candidate_hmac = (char * 64 for char in "12")
    await _seed_candidate_log(engine, tenant_id=RESTORE_TENANT, log_id="source", hmac=source_hmac)
    await _seed_candidate_log(
        candidate_engine,
        tenant_id=RESTORE_TENANT,
        log_id="candidate",
        hmac=candidate_hmac,
        body_status="PRESENT",
        expires_at=datetime.now(timezone.utc) + timedelta(days=1),
    )

    resolved = await store.resolve_log_retirement_targets(RESTORE_TENANT, log_ids=["source"])
    (target,) = resolved.targets
    mismatched = replace(target, retirement_hmac=candidate_hmac)
    command = await _journal_retirement(
        authority,
        deployment_id="round11-source",
        tenant_id=RESTORE_TENANT,
        targets=[mismatched],
        reason="EXPIRE",
    )
    with pytest.raises(LogRetirementIdentityMismatchError):
        await store.apply_log_retirements(
            RESTORE_TENANT, command, targets=[mismatched], reason="EXPIRE"
        )

    await runner.reconcile(session)
    body = await _body_state(candidate_engine, "candidate")
    guard = await _guard_rule(candidate_engine, candidate_hmac)
    assert (body.body_status, guard) in {("PRESENT", None), ("REDACTED", None)}
