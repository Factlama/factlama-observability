"""ADR-025 Phase 4 item 2: `match_rule` must survive the whole retirement
workflow, and local apply must not accept a changed one.

Independent review (2026-11-28, round 7, finding 3, High): resolve,
journal, apply and export all returned 200 for a legacy retirement while
the journal and the guard stored EXACT and no response carried the rule --
so a pre-rollout deletion silently stopped covering the duplicates it
exists to cover. Separately, changing only the apply input from EXACT to
COMPATIBILITY installed a COMPATIBILITY guard.
"""

import httpx
import pytest
from sqlalchemy import select, update

from lifecycle.postgres.tables import retirement_event
from query.api.app import app, authenticate_admin, authenticate_log_retirement_operator
from query.api.app import get_telemetry_store as query_get_store
from storage.errors import (
    LogRetirementIdentityMismatchError,
    LogRetirementManifestConflictError,
)
from storage.logs import RetirementIdentityRepresentation, RetirementMatchRule
from storage.postgres.tables import log_retired_identities, log_retirement_identity_aliases
from tests.conformance.test_log_ingestion_storage import _make_candidate
from tests.conformance.test_log_retirement import _journal_retirement


def _operator():
    from lifecycle.authority.operators import OperatorContext, OperatorPermission

    return OperatorContext(
        operator_id="op-1",
        permissions=frozenset({OperatorPermission.LOG_RETIREMENT}),
        allowed_deployment_ids=None,
        allowed_tenant_ids=None,
        log_retirement_scopes=frozenset({("t-legacy", "p1", "a1")}),
    )


async def _seed(store, engine, *, tenant_id: str, log_id: str, representation):
    """One real stored record with one alias, labelled as asked. Committed
    through the real `commit_log_batch` so the alias row is written by the
    write path, then relabelled for the PRE_ROLLOUT case (which only a
    pre-rollout build could have produced)."""
    await store.commit_log_batch(
        tenant_id=tenant_id,
        digest=f"digest-{log_id}",
        candidates=[_make_candidate(tenant_id=tenant_id, log_id=log_id)],
        pre_rejected={},
    )
    if representation is not RetirementIdentityRepresentation.CURRENT:
        async with engine.begin() as conn:
            await conn.execute(
                update(log_retirement_identity_aliases)
                .where(log_retirement_identity_aliases.c.log_id == log_id)
                .values(representation=representation.value)
            )


async def test_the_workflow_carries_a_legacy_rule_end_to_end(
    store, engine, lifecycle_engine, monkeypatch
):
    """A PRE_ROLLOUT identity must surface as COMPATIBILITY from the
    resolver, be journaled as COMPATIBILITY, and install a COMPATIBILITY
    guard. Previously every step returned 200 while storing EXACT."""
    tenant_id = "t-legacy"
    await _seed(
        store,
        engine,
        tenant_id=tenant_id,
        log_id="log-legacy",
        representation=RetirementIdentityRepresentation.PRE_ROLLOUT,
    )

    # 1. Trusted resolution, through the REAL HTTP route.
    app.dependency_overrides[query_get_store] = lambda: store
    app.dependency_overrides[authenticate_admin] = lambda: None
    app.dependency_overrides[authenticate_log_retirement_operator] = lambda: _operator()
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://query"
        ) as client:
            resolved = await client.post(
                "/v0.1/admin/log-lifecycle/resolve-retirement-targets",
                json={"tenant_id": tenant_id, "log_ids": ["log-legacy"]},
            )
    finally:
        app.dependency_overrides.clear()
    assert resolved.status_code == 200, resolved.text
    targets_json = resolved.json()["targets"]
    assert [t["match_rule"] for t in targets_json] == ["COMPATIBILITY"], (
        f"the resolver must report the rule it derived, got {targets_json}"
    )

    # 2/3. Journal and apply, then assert the DURABLE values.
    resolved_targets = list(
        (await store.resolve_log_retirement_targets(tenant_id, log_ids=["log-legacy"])).targets
    )
    assert [t.match_rule for t in resolved_targets] == [RetirementMatchRule.COMPATIBILITY]
    command_id = await _journal_retirement(
        store._authority_client,
        deployment_id="dep-legacy",
        tenant_id=tenant_id,
        targets=resolved_targets,
    )
    await store.apply_log_retirements(
        tenant_id, command_id, targets=resolved_targets, reason="DELETE"
    )

    async with lifecycle_engine.connect() as conn:
        journaled = (
            (
                await conn.execute(
                    select(retirement_event.c.match_rule).where(
                        retirement_event.c.tenant_id == tenant_id
                    )
                )
            )
            .scalars()
            .all()
        )
    assert set(journaled) == {"COMPATIBILITY"}, f"journal stored {journaled}"

    async with engine.connect() as conn:
        guards = (
            (
                await conn.execute(
                    select(log_retired_identities.c.match_rule).where(
                        log_retired_identities.c.tenant_id == tenant_id
                    )
                )
            )
            .scalars()
            .all()
        )
    assert set(guards) == {"COMPATIBILITY"}, f"guard stored {guards}"


async def test_apply_rejects_a_changed_match_rule(store, engine, lifecycle_engine):
    """Changing only the apply input from EXACT to COMPATIBILITY must not
    install a COMPATIBILITY guard."""
    tenant_id = "t-tamper"
    await _seed(
        store,
        engine,
        tenant_id=tenant_id,
        log_id="log-modern",
        representation=RetirementIdentityRepresentation.CURRENT,
    )
    resolved = list(
        (await store.resolve_log_retirement_targets(tenant_id, log_ids=["log-modern"])).targets
    )
    assert [t.match_rule for t in resolved] == [RetirementMatchRule.EXACT]

    command_id = await _journal_retirement(
        store._authority_client,
        deployment_id="dep-tamper",
        tenant_id=tenant_id,
        targets=resolved,
    )

    tampered = [
        type(t)(
            project_id=t.project_id,
            application_id=t.application_id,
            log_id=t.log_id,
            retirement_key_id=t.retirement_key_id,
            retirement_hmac=t.retirement_hmac,
            match_rule=RetirementMatchRule.COMPATIBILITY,
        )
        for t in resolved
    ]
    # Either rejection is correct, and the type changed in the
    # consolidated review: `LogRetirementManifestConflictError` now fires
    # FIRST, from a check that compares the submitted rules against the
    # durable journal before anything is claimed. That check had to move
    # earlier because a REPLAY skipped the later one entirely
    # (consolidated finding 9), and "a reused command_id may not change
    # what a retirement authorizes" is the more accurate name for this
    # failure than an identity mismatch. The guarantee asserted below --
    # no guard installed -- is unchanged.
    with pytest.raises((LogRetirementIdentityMismatchError, LogRetirementManifestConflictError)):
        await store.apply_log_retirements(tenant_id, command_id, targets=tampered, reason="DELETE")

    async with engine.connect() as conn:
        guards = (
            (
                await conn.execute(
                    select(log_retired_identities.c.match_rule).where(
                        log_retired_identities.c.tenant_id == tenant_id
                    )
                )
            )
            .scalars()
            .all()
        )
    assert guards == [], f"a rejected apply must install no guard at all, got {guards}"
