"""ADR-025 Phase 3 Slice A: real-PostgreSQL conformance for log
deletion/expiry and the real evidence-attestation verifier.

Covers both databases this slice touches: the authority's own
(`lifecycle_engine`/`authority_store`, plus a dedicated store wired with
the real `AttestedEvidenceVerifier` rather than Phase 1's
`AcceptAllEvidenceVerifier` test double) and the telemetry database
(`engine`/`store`, from `tests/conformance/conftest.py` -- `store` now
always carries a real `authority_client` sharing the SAME
`lifecycle_engine`, since `apply_log_retirements` requires one). Mirrors
`test_lifecycle_authority_store.py`'s own conventions (`_cmd()`,
`_registered_and_serving`) and `test_log_ingestion_storage.py`'s own
(`_make_candidate`, `_digest`).

Independent review (2026-11-24) found six real defects against the first
version of this slice, all fixed; the test classes below are organized
to make each fix's own coverage traceable: `TestApplyRequiresAuthorityProof`
(findings 1/5), `TestReopenRequiresReconciliation` (finding 2),
`TestAttestedEvidenceVerifier::test_old_readiness_evidence_cannot_reopen_a_new_generation`
(finding 3), `TestResolveLogRetirementTargets::
test_a_different_tenants_log_id_is_never_resolved` (finding 4),
`TestApplyRequiresAuthorityProof::test_a_changed_manifest_under_a_reused_command_id_conflicts`
(finding 5), and `TestApplyLogRetirements::
test_tombstones_log_content_and_writes_a_log_id_tombstone` (finding 6).

A FOLLOW-UP review (2026-11-24) then found 3 more real defects in that
same fix round, all fixed; traceable here too:
`TestReopenRequiresReconciliation::
test_applying_a_later_command_cannot_skip_an_earlier_unapplied_one`
(follow-up finding 1 -- `GREATEST`-only reconciliation advancement),
`TestApplyValidatesStoredIdentity` (follow-up finding 2 -- a journaled
manifest never proves the submitted identity matches reality), and
`TestResolveLogRetirementTargets::
test_named_owned_record_missing_aliases_is_rejected_not_silently_omitted`
(follow-up finding 3 -- ownership must come from `normalized_logs`, not
the alias table).
"""

import asyncio
from datetime import datetime, timedelta, timezone

import pytest

from lifecycle.errors import LifecycleStateError, LifecycleValidationError
from lifecycle.postgres.backend import AttestedEvidenceVerifier, PostgresLogLifecycleAuthorityStore
from lifecycle.records import EvidenceAssertion, EvidenceAssertionCode
from lifecycle.records import LogRetirementTarget as AuthorityLogRetirementTarget
from schemas.log_enums import LogIngestionRejectionReason
from storage.errors import (
    LogRetirementIdentityMismatchError,
    LogRetirementIdentityMissingError,
    LogRetirementManifestConflictError,
    LogRetirementNotFencedError,
    LogRetirementNotJournaledError,
    LogRetirementTargetSetTooLargeError,
)
from storage.logs import LogRetirementTarget, RetirementMatchRule
from storage.postgres.backend import PostgresTelemetryStore
from tests.conformance.conftest import AcceptAllEvidenceVerifier
from tests.conformance.test_lifecycle_authority_store import _cmd, _registered_and_serving
from tests.conformance.test_log_ingestion_storage import (
    RETIREMENT_KEY_A,
    RETIREMENT_KEY_B,
    _digest,
    _make_candidate,
)


def _assertions(operation: str) -> list[EvidenceAssertion]:
    """A minimal, valid structured-assertion list for `operation` --
    independent review (2026-11-24, unresolved design note): attestation
    content is now a closed vocabulary, not free text."""
    code = (
        EvidenceAssertionCode.WORKERS_DRAINED
        if operation == "FENCE_CONFIRM"
        else EvidenceAssertionCode.READINESS_CONFIRMED
    )
    return [EvidenceAssertion(assertion_code=code, evidence_reference="TICKET-1")]


def _to_authority_targets(
    targets: list[LogRetirementTarget],
) -> list[AuthorityLogRetirementTarget]:
    """Carries values between storage's and the authority's own,
    deliberately duplicated `LogRetirementTarget` shapes -- exactly what
    `query/api/app.py`'s real admin routes do between the two packages."""
    return [
        AuthorityLogRetirementTarget(
            project_id=t.project_id,
            application_id=t.application_id,
            log_id=t.log_id,
            retirement_key_id=t.retirement_key_id,
            retirement_hmac=t.retirement_hmac,
            # Round 7, finding 3: this helper mirrors the real admin
            # routes, and like them it used to DROP the rule -- so every
            # journal entry written through it silently became EXACT.
            # `None` means the caller asserted no rule (round 9,
            # finding 4); the journal records the narrow rule for it,
            # same as the column's own default.
            match_rule=(t.match_rule or RetirementMatchRule.EXACT).value,
        )
        for t in targets
    ]


async def _journal_retirement(
    authority_store: PostgresLogLifecycleAuthorityStore,
    *,
    deployment_id: str,
    tenant_id: str,
    targets: list[LogRetirementTarget],
    reason: str = "DELETE",
    command_id: str | None = None,
) -> str:
    """Registers `deployment_id` (lands FENCED by default -- no fencing
    cycle needed just to satisfy `retire_log_records`'s own precondition)
    and durably journals one retirement command for it, returning the
    `command_id` used. Shares `lifecycle_engine` with whatever `store`
    fixture's own internal `authority_client` is pointed at, so a
    journal written here is immediately visible to `apply_log_retirements`."""
    await authority_store.register_deployment(deployment_id, database_incarnation_id="inc")
    command_id = command_id or _cmd()
    await authority_store.retire_log_records(
        deployment_id,
        tenant_id,
        command_id,
        operator_fingerprint="op-1",
        targets=_to_authority_targets(targets),
        reason=reason,
    )
    return command_id


async def _fenced_with_real_evidence(
    lifecycle_engine, deployment_id: str
) -> tuple[PostgresLogLifecycleAuthorityStore, int]:
    """Brings `deployment_id` to SERVING then FENCING via an
    `AcceptAllEvidenceVerifier`-backed store (mirrors
    `test_lifecycle_authority_store.py`'s own `approving`/`fail_closed`
    dual-store pattern -- `_registered_and_serving`'s own bootstrap
    evidence is not a real attestation, so it can never satisfy
    `AttestedEvidenceVerifier`), then returns a SEPARATE store sharing
    the same engine but wired with the real verifier under test, plus
    the SERVING generation `reopen` will need later."""
    approving = PostgresLogLifecycleAuthorityStore(
        lifecycle_engine, evidence_verifier=AcceptAllEvidenceVerifier()
    )
    deployment_id, serving_generation = await _registered_and_serving(approving, deployment_id)
    await approving.begin_fencing(deployment_id, _cmd(), operator_fingerprint="op-1")
    attested = PostgresLogLifecycleAuthorityStore(
        lifecycle_engine, evidence_verifier=AttestedEvidenceVerifier(lifecycle_engine)
    )
    return attested, serving_generation


class TestAttestedEvidenceVerifier:
    async def test_confirm_fenced_succeeds_with_a_real_attestation(self, lifecycle_engine) -> None:
        store, _ = await _fenced_with_real_evidence(lifecycle_engine, "dep-attest-1")
        deployment_id = "dep-attest-1"
        attestation = await store.attest_evidence(
            deployment_id,
            _cmd(),
            operator_fingerprint="op-1",
            operation="FENCE_CONFIRM",
            assertions=_assertions("FENCE_CONFIRM"),
        )
        receipt = await store.confirm_fenced(
            deployment_id,
            _cmd(),
            operator_fingerprint="op-1",
            evidence_ids=[attestation.evidence_id],
        )
        assert receipt.state == "DECISION_DURABLE"
        snapshot = await store.current_deployment_state(deployment_id)
        assert snapshot.state == "FENCED"

    async def test_reopen_succeeds_with_a_real_attestation(self, lifecycle_engine) -> None:
        store, serving_generation = await _fenced_with_real_evidence(
            lifecycle_engine, "dep-attest-2"
        )
        deployment_id = "dep-attest-2"
        confirm_evidence = await store.attest_evidence(
            deployment_id,
            _cmd(),
            operator_fingerprint="op-1",
            operation="FENCE_CONFIRM",
            assertions=_assertions("FENCE_CONFIRM"),
        )
        await store.confirm_fenced(
            deployment_id,
            _cmd(),
            operator_fingerprint="op-1",
            evidence_ids=[confirm_evidence.evidence_id],
        )
        reopen_evidence = await store.attest_evidence(
            deployment_id,
            _cmd(),
            operator_fingerprint="op-1",
            operation="REOPEN",
            assertions=_assertions("REOPEN"),
        )
        receipt = await store.reopen(
            deployment_id,
            _cmd(),
            operator_fingerprint="op-1",
            expected_fenced_generation=serving_generation,
            readiness_evidence_ids=[reopen_evidence.evidence_id],
        )
        assert receipt.state == "DECISION_DURABLE"
        assert receipt.generation == serving_generation + 1

    async def test_a_quiescence_attestation_cannot_satisfy_a_readiness_check(
        self, lifecycle_engine
    ) -> None:
        store, serving_generation = await _fenced_with_real_evidence(
            lifecycle_engine, "dep-attest-3"
        )
        deployment_id = "dep-attest-3"
        confirm_evidence = await store.attest_evidence(
            deployment_id,
            _cmd(),
            operator_fingerprint="op-1",
            operation="FENCE_CONFIRM",
            assertions=_assertions("FENCE_CONFIRM"),
        )
        await store.confirm_fenced(
            deployment_id,
            _cmd(),
            operator_fingerprint="op-1",
            evidence_ids=[confirm_evidence.evidence_id],
        )
        with pytest.raises(LifecycleValidationError):
            await store.reopen(
                deployment_id,
                _cmd(),
                operator_fingerprint="op-1",
                expected_fenced_generation=serving_generation,
                readiness_evidence_ids=[confirm_evidence.evidence_id],  # wrong operation
            )

    async def test_an_attestation_for_a_different_deployment_does_not_verify(
        self, lifecycle_engine
    ) -> None:
        store, _ = await _fenced_with_real_evidence(lifecycle_engine, "dep-attest-4b")
        deployment_a = "dep-attest-4a"
        deployment_b = "dep-attest-4b"
        await store.register_deployment(deployment_a, database_incarnation_id="inc-a")
        attestation_for_a = await store.attest_evidence(
            deployment_a,
            _cmd(),
            operator_fingerprint="op-1",
            operation="FENCE_CONFIRM",
            assertions=_assertions("FENCE_CONFIRM"),
        )
        with pytest.raises(LifecycleValidationError):
            await store.confirm_fenced(
                deployment_b,
                _cmd(),
                operator_fingerprint="op-1",
                evidence_ids=[attestation_for_a.evidence_id],
            )

    async def test_an_unknown_evidence_id_does_not_verify(self, lifecycle_engine) -> None:
        store, _ = await _fenced_with_real_evidence(lifecycle_engine, "dep-attest-5")
        deployment_id = "dep-attest-5"
        with pytest.raises(LifecycleValidationError):
            await store.confirm_fenced(
                deployment_id,
                _cmd(),
                operator_fingerprint="op-1",
                evidence_ids=["evidence_totally-made-up"],
            )

    async def test_old_readiness_evidence_cannot_reopen_a_new_generation(
        self, lifecycle_engine
    ) -> None:
        """Independent review (2026-11-24, finding 3): a readiness
        attestation issued for generation N must never satisfy
        verification for a LATER generation -- the exact reproduction
        the review itself supplied."""
        store = PostgresLogLifecycleAuthorityStore(
            lifecycle_engine, evidence_verifier=AttestedEvidenceVerifier(lifecycle_engine)
        )
        await store.register_deployment("dep-stale-evidence", database_incarnation_id="inc")
        evidence = await store.attest_evidence(
            "dep-stale-evidence",
            _cmd(),
            operator_fingerprint="op",
            operation="REOPEN",
            assertions=_assertions("REOPEN"),
        )
        first = await store.reopen(
            "dep-stale-evidence",
            "open1",
            operator_fingerprint="op",
            expected_fenced_generation=1,
            readiness_evidence_ids=[evidence.evidence_id],
        )
        await store.begin_fencing("dep-stale-evidence", "begin", operator_fingerprint="op")
        quiescent = await store.attest_evidence(
            "dep-stale-evidence",
            "quiet",
            operator_fingerprint="op",
            operation="FENCE_CONFIRM",
            assertions=_assertions("FENCE_CONFIRM"),
        )
        await store.confirm_fenced(
            "dep-stale-evidence",
            "confirm",
            operator_fingerprint="op",
            evidence_ids=[quiescent.evidence_id],
        )
        with pytest.raises((LifecycleStateError, LifecycleValidationError)):
            await store.reopen(
                "dep-stale-evidence",
                "open2",
                operator_fingerprint="op",
                expected_fenced_generation=first.generation,
                readiness_evidence_ids=[evidence.evidence_id],
            )

    async def test_attesting_for_an_unregistered_deployment_is_rejected(
        self, lifecycle_engine
    ) -> None:
        store = PostgresLogLifecycleAuthorityStore(
            lifecycle_engine, evidence_verifier=AttestedEvidenceVerifier(lifecycle_engine)
        )
        with pytest.raises(LifecycleStateError):
            await store.attest_evidence(
                "dep-never-registered",
                _cmd(),
                operator_fingerprint="op-1",
                operation="FENCE_CONFIRM",
                assertions=_assertions("FENCE_CONFIRM"),
            )

    async def test_a_readiness_only_assertion_code_cannot_back_a_fence_confirm(
        self, lifecycle_engine
    ) -> None:
        """Independent review follow-up (2026-11-24, unresolved design
        note): each assertion's own code must belong to `operation`'s
        closed vocabulary -- a READINESS-side code can never back a
        FENCE_CONFIRM (quiescence) attestation, or vice versa."""
        store = PostgresLogLifecycleAuthorityStore(
            lifecycle_engine, evidence_verifier=AttestedEvidenceVerifier(lifecycle_engine)
        )
        await store.register_deployment("dep-wrong-assertion", database_incarnation_id="inc")
        with pytest.raises(LifecycleValidationError):
            await store.attest_evidence(
                "dep-wrong-assertion",
                _cmd(),
                operator_fingerprint="op-1",
                operation="FENCE_CONFIRM",
                assertions=[
                    EvidenceAssertion(
                        assertion_code=EvidenceAssertionCode.READINESS_CONFIRMED,
                        evidence_reference="TICKET-1",
                    )
                ],
            )


class TestRetireLogRecords:
    async def test_requires_the_deployment_to_be_fenced(self, authority_store) -> None:
        deployment_id, _ = await _registered_and_serving(authority_store, "dep-retire-1")
        with pytest.raises(LifecycleStateError):
            await authority_store.retire_log_records(
                deployment_id,
                "tenant-a",
                _cmd(),
                operator_fingerprint="op-1",
                targets=[
                    AuthorityLogRetirementTarget(
                        project_id="p1",
                        application_id="a1",
                        log_id="log-1",
                        retirement_key_id="k1",
                        retirement_hmac="a" * 64,
                    )
                ],
                reason="DELETE",
            )

    async def test_journals_one_event_per_target_with_contiguous_revisions(
        self, authority_store, lifecycle_engine
    ) -> None:
        from sqlalchemy import select

        from lifecycle.postgres.tables import retirement_event

        deployment_id, _ = await _registered_and_serving(authority_store, "dep-retire-2")
        await authority_store.begin_fencing(deployment_id, _cmd(), operator_fingerprint="op-1")
        confirm_evidence_id = (
            await authority_store.attest_evidence(
                deployment_id,
                _cmd(),
                operator_fingerprint="op-1",
                operation="FENCE_CONFIRM",
                assertions=_assertions("FENCE_CONFIRM"),
            )
        ).evidence_id
        await authority_store.confirm_fenced(
            deployment_id, _cmd(), operator_fingerprint="op-1", evidence_ids=[confirm_evidence_id]
        )

        targets = [
            AuthorityLogRetirementTarget(
                project_id="p1",
                application_id="a1",
                log_id=f"log-{i}",
                retirement_key_id="k1",
                retirement_hmac=f"{i:064d}",
            )
            for i in range(3)
        ]
        receipt = await authority_store.retire_log_records(
            deployment_id,
            "tenant-retire-journal",
            _cmd(),
            operator_fingerprint="op-1",
            targets=targets,
            reason="DELETE",
        )
        assert receipt.state == "DECISION_DURABLE"
        assert list(receipt.revisions) == [1, 2, 3]
        assert receipt.deployment_id == deployment_id

        async with lifecycle_engine.connect() as conn:
            rows = (
                await conn.execute(
                    select(retirement_event).where(
                        retirement_event.c.tenant_id == "tenant-retire-journal"
                    )
                )
            ).all()
        assert sorted(row.revision for row in rows) == [1, 2, 3]
        assert sorted(row.log_id for row in rows) == ["log-0", "log-1", "log-2"]

    async def test_idempotent_replay_returns_the_same_revisions(self, authority_store) -> None:
        deployment_id, _ = await _registered_and_serving(authority_store, "dep-retire-3")
        await authority_store.begin_fencing(deployment_id, _cmd(), operator_fingerprint="op-1")
        confirm_evidence_id = (
            await authority_store.attest_evidence(
                deployment_id,
                _cmd(),
                operator_fingerprint="op-1",
                operation="FENCE_CONFIRM",
                assertions=_assertions("FENCE_CONFIRM"),
            )
        ).evidence_id
        await authority_store.confirm_fenced(
            deployment_id, _cmd(), operator_fingerprint="op-1", evidence_ids=[confirm_evidence_id]
        )
        command_id = _cmd()
        targets = [
            AuthorityLogRetirementTarget(
                project_id="p1",
                application_id="a1",
                log_id="log-replay",
                retirement_key_id="k1",
                retirement_hmac="b" * 64,
            )
        ]
        first = await authority_store.retire_log_records(
            deployment_id,
            "tenant-retire-replay",
            command_id,
            operator_fingerprint="op-1",
            targets=targets,
            reason="DELETE",
        )
        second = await authority_store.retire_log_records(
            deployment_id,
            "tenant-retire-replay",
            command_id,
            operator_fingerprint="op-1",
            targets=targets,
            reason="DELETE",
        )
        assert first.revisions == second.revisions
        assert first.target_fingerprint == second.target_fingerprint

    async def test_concurrent_retirements_for_the_same_tenant_allocate_disjoint_revisions(
        self, authority_store
    ) -> None:
        deployment_id, _ = await _registered_and_serving(authority_store, "dep-retire-4")
        await authority_store.begin_fencing(deployment_id, _cmd(), operator_fingerprint="op-1")
        confirm_evidence_id = (
            await authority_store.attest_evidence(
                deployment_id,
                _cmd(),
                operator_fingerprint="op-1",
                operation="FENCE_CONFIRM",
                assertions=_assertions("FENCE_CONFIRM"),
            )
        ).evidence_id
        await authority_store.confirm_fenced(
            deployment_id, _cmd(), operator_fingerprint="op-1", evidence_ids=[confirm_evidence_id]
        )

        def _target(log_id: str) -> AuthorityLogRetirementTarget:
            return AuthorityLogRetirementTarget(
                project_id="p1",
                application_id="a1",
                log_id=log_id,
                retirement_key_id="k1",
                retirement_hmac=f"{hash(log_id) % 10**16:064d}",
            )

        results = await asyncio.gather(
            authority_store.retire_log_records(
                deployment_id,
                "tenant-retire-race",
                _cmd(),
                operator_fingerprint="op-1",
                targets=[_target("race-a")],
                reason="DELETE",
            ),
            authority_store.retire_log_records(
                deployment_id,
                "tenant-retire-race",
                _cmd(),
                operator_fingerprint="op-1",
                targets=[_target("race-b")],
                reason="DELETE",
            ),
        )
        all_revisions = {r for result in results for r in result.revisions}
        assert all_revisions == {1, 2}


class TestResolveLogRetirementTargets:
    async def test_explicit_log_ids_resolve_their_own_aliases(
        self, store: PostgresTelemetryStore
    ) -> None:
        candidate = _make_candidate(tenant_id="tenant-resolve", log_id="resolve-single")
        await store.commit_log_batch(
            tenant_id="tenant-resolve",
            digest=_digest("tenant-resolve", "b1"),
            candidates=[candidate],
            pre_rejected={},
        )
        result = await store.resolve_log_retirement_targets(
            "tenant-resolve", log_ids=["resolve-single"], limit=100
        )
        assert result.root_log_ids == frozenset({"resolve-single"})
        assert {t.log_id for t in result.targets} == {"resolve-single"}

    async def test_transitive_alias_chain_is_fully_resolved(
        self, store: PostgresTelemetryStore, engine
    ) -> None:
        """Two candidates sharing one alias key_id/hmac (simulating
        duplicate semantic content ingested under different log_ids)
        must both end up in the resolved set even though only ONE of
        them was named as the root."""
        from sqlalchemy import update

        from storage.postgres.tables import log_retirement_identity_aliases

        first = _make_candidate(tenant_id="tenant-chain", log_id="chain-a")
        second = _make_candidate(tenant_id="tenant-chain", log_id="chain-b")
        await store.commit_log_batch(
            tenant_id="tenant-chain",
            digest=_digest("tenant-chain", "b1"),
            candidates=[first],
            pre_rejected={},
        )
        await store.commit_log_batch(
            tenant_id="tenant-chain",
            digest=_digest("tenant-chain", "b2"),
            candidates=[second],
            pre_rejected={},
        )
        # Force both rows to share the exact same alias identity, as if
        # they were duplicate semantic content under different log_ids.
        shared_hmac = "c" * 64
        async with engine.begin() as conn:
            await conn.execute(
                update(log_retirement_identity_aliases)
                .where(log_retirement_identity_aliases.c.log_id.in_(["chain-a", "chain-b"]))
                .values(retirement_hmac=shared_hmac)
            )

        result = await store.resolve_log_retirement_targets(
            "tenant-chain", log_ids=["chain-a"], limit=100
        )
        assert result.root_log_ids == frozenset({"chain-a"})
        assert {t.log_id for t in result.targets} == {"chain-a", "chain-b"}

    async def test_over_limit_resolution_is_rejected(self, store: PostgresTelemetryStore) -> None:
        candidates = [
            _make_candidate(tenant_id="tenant-overlimit", log_id=f"overlimit-{i}") for i in range(5)
        ]
        await store.commit_log_batch(
            tenant_id="tenant-overlimit",
            digest=_digest("tenant-overlimit", "b1"),
            candidates=candidates,
            pre_rejected={},
        )
        with pytest.raises(LogRetirementTargetSetTooLargeError):
            await store.resolve_log_retirement_targets(
                "tenant-overlimit", log_ids=[f"overlimit-{i}" for i in range(5)], limit=3
            )

    async def test_before_selection_excludes_already_retired_rows(
        self, store: PostgresTelemetryStore, engine
    ) -> None:
        from sqlalchemy import update

        from storage.postgres.tables import normalized_logs

        candidate = _make_candidate(tenant_id="tenant-expire", log_id="expire-already-gone")
        await store.commit_log_batch(
            tenant_id="tenant-expire",
            digest=_digest("tenant-expire", "b1"),
            candidates=[candidate],
            pre_rejected={},
        )
        # Simulate a row that is already tombstoned, independent of
        # `apply_log_retirements` itself -- this test is purely about
        # `resolve_log_retirement_targets`'s own `before` filter.
        async with engine.begin() as conn:
            await conn.execute(
                update(normalized_logs)
                .where(normalized_logs.c.log_id == "expire-already-gone")
                .values(body_status="DELETED")
            )
        result = await store.resolve_log_retirement_targets(
            "tenant-expire", before=datetime.now(timezone.utc) + timedelta(days=1), limit=100
        )
        assert result.root_log_ids == frozenset()

    async def test_a_different_tenants_log_id_is_never_resolved(
        self, store: PostgresTelemetryStore
    ) -> None:
        """Independent review (2026-11-24, finding 4): tenant A naming
        tenant B's own `log_id` must resolve to nothing -- not tenant
        B's scoped HMAC/targets. The exact reproduction the review
        itself supplied."""
        await store.commit_log_batch(
            tenant_id="tenant-b",
            digest=_digest("tenant-b", "b1"),
            candidates=[_make_candidate(tenant_id="tenant-b", log_id="private-log")],
            pre_rejected={},
        )
        result = await store.resolve_log_retirement_targets(
            "tenant-a", log_ids=["private-log"], limit=100
        )
        assert not result.targets
        assert result.root_log_ids == frozenset()

    async def test_cross_tenant_alias_expansion_does_not_leak_the_other_tenants_siblings(
        self, store: PostgresTelemetryStore, engine
    ) -> None:
        """A sibling alias row that happens to share project/application/
        key_id/hmac with tenant A's own target, but is OWNED by tenant
        B, must never be pulled into tenant A's resolved set -- the
        expansion step itself must stay tenant-scoped, not just the
        root selection."""
        from sqlalchemy import update

        from storage.postgres.tables import log_retirement_identity_aliases

        await store.commit_log_batch(
            tenant_id="tenant-cross-a",
            digest=_digest("tenant-cross-a", "b1"),
            candidates=[_make_candidate(tenant_id="tenant-cross-a", log_id="cross-a-log")],
            pre_rejected={},
        )
        await store.commit_log_batch(
            tenant_id="tenant-cross-b",
            digest=_digest("tenant-cross-b", "b1"),
            candidates=[_make_candidate(tenant_id="tenant-cross-b", log_id="cross-b-log")],
            pre_rejected={},
        )
        shared_hmac = "d" * 64
        async with engine.begin() as conn:
            await conn.execute(
                update(log_retirement_identity_aliases)
                .where(log_retirement_identity_aliases.c.log_id.in_(["cross-a-log", "cross-b-log"]))
                .values(retirement_hmac=shared_hmac)
            )
        result = await store.resolve_log_retirement_targets(
            "tenant-cross-a", log_ids=["cross-a-log"], limit=100
        )
        assert {t.log_id for t in result.targets} == {"cross-a-log"}

    async def test_missing_alias_inventory_is_rejected_not_silently_dropped(
        self, store: PostgresTelemetryStore, engine
    ) -> None:
        """Code-inspection concern (2026-11-24): a root log_id resolved
        via `before` that has literally zero alias rows (a genuine
        anomaly -- every accepted candidate writes at least one) must
        raise, never be silently excluded from the result."""
        from sqlalchemy import delete

        from storage.postgres.tables import log_retirement_identity_aliases

        candidate = _make_candidate(tenant_id="tenant-missing-alias", log_id="orphan-log")
        await store.commit_log_batch(
            tenant_id="tenant-missing-alias",
            digest=_digest("tenant-missing-alias", "b1"),
            candidates=[candidate],
            pre_rejected={},
        )
        async with engine.begin() as conn:
            await conn.execute(
                delete(log_retirement_identity_aliases).where(
                    log_retirement_identity_aliases.c.log_id == "orphan-log"
                )
            )
        with pytest.raises(LogRetirementIdentityMissingError):
            await store.resolve_log_retirement_targets(
                "tenant-missing-alias",
                before=datetime.now(timezone.utc) + timedelta(days=1),
                limit=100,
            )

    async def test_named_owned_record_missing_aliases_is_rejected_not_silently_omitted(
        self, store: PostgresTelemetryStore, engine
    ) -> None:
        """Independent review follow-up (2026-11-24, finding 3): the
        PREVIOUS fix for this exact concern established ownership via
        the alias table itself, which silently excluded a record that
        IS owned (exists in `normalized_logs` for this tenant) but has
        no alias rows from `root_log_ids` entirely -- so the
        missing-alias check below never even saw it. Ownership must
        come from `normalized_logs`, not the alias table. The exact
        reproduction the review itself supplied."""
        from sqlalchemy import delete

        from storage.postgres.tables import log_retirement_identity_aliases

        await store.commit_log_batch(
            tenant_id="tenant-a",
            digest=_digest("tenant-a", "legacy"),
            candidates=[_make_candidate(tenant_id="tenant-a", log_id="legacy")],
            pre_rejected={},
        )
        async with engine.begin() as conn:
            await conn.execute(delete(log_retirement_identity_aliases))
        with pytest.raises(LogRetirementIdentityMissingError):
            await store.resolve_log_retirement_targets("tenant-a", log_ids=["legacy"], limit=100)


class TestResolveLogRetirementTargetsAllowedScopes:
    """Independent review follow-up (2026-11-24): resolution must
    authorize the requested scope BEFORE querying, not filter/reject
    results afterward -- an out-of-scope but EXISTING record must be
    indistinguishable from a genuinely nonexistent one."""

    async def test_allowed_scopes_restricts_resolution_to_the_granted_project_application(
        self, store: PostgresTelemetryStore
    ) -> None:
        await store.commit_log_batch(
            tenant_id="tenant-scoped",
            digest=_digest("tenant-scoped", "in-scope"),
            candidates=[
                _make_candidate(
                    tenant_id="tenant-scoped",
                    log_id="in-scope-log",
                    project_id="p1",
                    application_id="a1",
                )
            ],
            pre_rejected={},
        )
        await store.commit_log_batch(
            tenant_id="tenant-scoped",
            digest=_digest("tenant-scoped", "out-of-scope"),
            candidates=[
                _make_candidate(
                    tenant_id="tenant-scoped",
                    log_id="out-of-scope-log",
                    project_id="p2",
                    application_id="a2",
                    body="different-body",
                )
            ],
            pre_rejected={},
        )
        result = await store.resolve_log_retirement_targets(
            "tenant-scoped",
            log_ids=["in-scope-log", "out-of-scope-log"],
            limit=100,
            allowed_scopes=frozenset({("p1", "a1")}),
        )
        assert result.root_log_ids == frozenset({"in-scope-log"})
        assert {t.log_id for t in result.targets} == {"in-scope-log"}

    async def test_an_existing_out_of_scope_log_id_behaves_exactly_like_a_nonexistent_one(
        self, store: PostgresTelemetryStore
    ) -> None:
        """The exact property the review's own `test_scope_followup.py`
        checks via HTTP: a real, existing record outside the caller's
        granted scope must resolve identically (empty, no error) to a
        log_id that was never ingested at all."""
        await store.commit_log_batch(
            tenant_id="tenant-b",
            digest=_digest("tenant-b", "private"),
            candidates=[_make_candidate(tenant_id="tenant-b", log_id="private-log")],
            pre_rejected={},
        )
        # Mirrors the route's own derivation: an operator granted scopes
        # ONLY for "tenant-a" filters down to an EMPTY allowed-scopes set
        # when the request names "tenant-b" -- `_make_candidate`'s own
        # "p1"/"a1" defaults are irrelevant here, since the mismatch is
        # the TENANT itself, which this storage-level `allowed_scopes`
        # parameter cannot (and must not) look past.
        allowed_scopes: frozenset[tuple[str, str]] = frozenset()
        found = await store.resolve_log_retirement_targets(
            "tenant-b", log_ids=["private-log"], limit=100, allowed_scopes=allowed_scopes
        )
        missing = await store.resolve_log_retirement_targets(
            "tenant-b", log_ids=["nonexistent-log"], limit=100, allowed_scopes=allowed_scopes
        )
        assert found.targets == missing.targets == ()
        assert found.root_log_ids == missing.root_log_ids == frozenset()

    async def test_empty_allowed_scopes_short_circuits_to_an_empty_result(
        self, store: PostgresTelemetryStore
    ) -> None:
        await store.commit_log_batch(
            tenant_id="tenant-no-scope",
            digest=_digest("tenant-no-scope", "b1"),
            candidates=[_make_candidate(tenant_id="tenant-no-scope", log_id="log-1")],
            pre_rejected={},
        )
        result = await store.resolve_log_retirement_targets(
            "tenant-no-scope", log_ids=["log-1"], limit=100, allowed_scopes=frozenset()
        )
        assert result.targets == ()
        assert result.root_log_ids == frozenset()

    async def test_allowed_scopes_also_restricts_expiry_selection(
        self, store: PostgresTelemetryStore
    ) -> None:
        await store.commit_log_batch(
            tenant_id="tenant-expiry-scoped",
            digest=_digest("tenant-expiry-scoped", "in-scope"),
            candidates=[
                _make_candidate(
                    tenant_id="tenant-expiry-scoped",
                    log_id="expiry-in-scope",
                    project_id="p1",
                    application_id="a1",
                )
            ],
            pre_rejected={},
        )
        await store.commit_log_batch(
            tenant_id="tenant-expiry-scoped",
            digest=_digest("tenant-expiry-scoped", "out-of-scope"),
            candidates=[
                _make_candidate(
                    tenant_id="tenant-expiry-scoped",
                    log_id="expiry-out-of-scope",
                    project_id="p2",
                    application_id="a2",
                    body="different-body",
                )
            ],
            pre_rejected={},
        )
        result = await store.resolve_log_retirement_targets(
            "tenant-expiry-scoped",
            before=datetime.now(timezone.utc) + timedelta(days=1),
            limit=100,
            allowed_scopes=frozenset({("p1", "a1")}),
        )
        assert result.root_log_ids == frozenset({"expiry-in-scope"})


class TestResolveRetirementTargetsRouteScopeIsolation:
    """Independent review follow-up (2026-11-24): the exact reproduction
    the review itself supplied (`test_scope_followup.py`), ported
    verbatim in spirit -- through the REAL HTTP route, backed by the
    REAL PostgreSQL store, with only authentication faked (mirroring
    how the reviewer's own reproduction only overrode the auth
    dependencies and `get_telemetry_store`, never storage itself)."""

    async def test_out_of_scope_existence_is_not_revealed_through_the_real_route(
        self, store: PostgresTelemetryStore
    ) -> None:
        import httpx

        from lifecycle.authority.operators import OperatorContext, OperatorPermission
        from query.api.app import (
            app,
            authenticate_admin,
            authenticate_log_retirement_operator,
            get_telemetry_store,
        )

        await store.commit_log_batch(
            tenant_id="tenant-b",
            digest=_digest("tenant-b", "private"),
            candidates=[_make_candidate(tenant_id="tenant-b", log_id="private-log")],
            pre_rejected={},
        )
        operator = OperatorContext(
            operator_id="limited",
            permissions=frozenset({OperatorPermission.LOG_RETIREMENT}),
            allowed_deployment_ids=None,
            allowed_tenant_ids=None,
            log_retirement_scopes=frozenset({("tenant-a", "p1", "a1")}),
        )
        previous = dict(app.dependency_overrides)
        app.dependency_overrides[authenticate_admin] = lambda: None
        app.dependency_overrides[authenticate_log_retirement_operator] = lambda: operator
        app.dependency_overrides[get_telemetry_store] = lambda: store
        try:
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                found = await client.post(
                    "/v0.1/admin/log-lifecycle/resolve-retirement-targets",
                    json={"tenant_id": "tenant-b", "log_ids": ["private-log"]},
                )
                missing = await client.post(
                    "/v0.1/admin/log-lifecycle/resolve-retirement-targets",
                    json={"tenant_id": "tenant-b", "log_ids": ["nonexistent"]},
                )
        finally:
            app.dependency_overrides.clear()
            app.dependency_overrides.update(previous)
        assert found.status_code == missing.status_code == 200
        assert found.json()["targets"] == missing.json()["targets"] == []
        assert found.json()["root_log_ids"] == missing.json()["root_log_ids"] == []


class TestApplyRequiresAuthorityProof:
    """Independent review (2026-11-24, findings 1/5): `apply_log_retirements`
    must authenticate its own manifest against the authority's durable
    journal before mutating anything -- the exact reproductions the
    review itself supplied."""

    async def test_apply_without_a_journal_entry_is_rejected(
        self, store: PostgresTelemetryStore
    ) -> None:
        candidate = _make_candidate(tenant_id="tenant-a", log_id="log-a")
        await store.commit_log_batch(
            tenant_id="tenant-a",
            digest=_digest("tenant-a", "b1"),
            candidates=[candidate],
            pre_rejected={},
        )
        targets = list(
            (
                await store.resolve_log_retirement_targets("tenant-a", log_ids=["log-a"], limit=10)
            ).targets
        )
        with pytest.raises(LogRetirementNotJournaledError):
            await store.apply_log_retirements(
                "tenant-a", "never-journaled", targets=targets, reason="DELETE"
            )

    async def test_a_changed_manifest_under_a_reused_command_id_conflicts(
        self, store: PostgresTelemetryStore, authority_store
    ) -> None:
        candidate = _make_candidate(tenant_id="tenant-manifest", log_id="log-manifest")
        await store.commit_log_batch(
            tenant_id="tenant-manifest",
            digest=_digest("tenant-manifest", "b1"),
            candidates=[candidate],
            pre_rejected={},
        )
        targets = list(
            (
                await store.resolve_log_retirement_targets(
                    "tenant-manifest", log_ids=["log-manifest"], limit=10
                )
            ).targets
        )
        command_id = await _journal_retirement(
            authority_store,
            deployment_id="dep-manifest",
            tenant_id="tenant-manifest",
            targets=targets,
            reason="DELETE",
        )
        applied = await store.apply_log_retirements(
            "tenant-manifest", command_id, targets=targets, reason="DELETE"
        )
        assert applied == 1
        # The SAME command_id, but reused with a DIFFERENT reason than
        # what was actually journaled -- must conflict, never silently
        # succeed (whether as a fresh apply or treated as "the same
        # replay").
        with pytest.raises(LogRetirementManifestConflictError):
            await store.apply_log_retirements(
                "tenant-manifest", command_id, targets=targets, reason="EXPIRE"
            )

    async def test_apply_requires_the_deployment_to_be_currently_fenced(
        self, store: PostgresTelemetryStore, authority_store
    ) -> None:
        candidate = _make_candidate(tenant_id="tenant-reopened", log_id="log-reopened")
        await store.commit_log_batch(
            tenant_id="tenant-reopened",
            digest=_digest("tenant-reopened", "b1"),
            candidates=[candidate],
            pre_rejected={},
        )
        targets = list(
            (
                await store.resolve_log_retirement_targets(
                    "tenant-reopened", log_ids=["log-reopened"], limit=10
                )
            ).targets
        )
        command_id = await _journal_retirement(
            authority_store,
            deployment_id="dep-reopened",
            tenant_id="tenant-reopened",
            targets=targets,
            reason="DELETE",
        )
        # Acknowledge reconciliation directly (simulating that this
        # exact command was already applied once elsewhere), freeing
        # this deployment to reopen without tripping the finding-2
        # reconciliation gate below -- isolates THIS test to finding 1's
        # own "current maintenance context" check.
        await authority_store.acknowledge_log_retirement_applied("tenant-reopened", command_id)
        await authority_store.reopen(
            "dep-reopened",
            _cmd(),
            operator_fingerprint="op-1",
            expected_fenced_generation=1,
            readiness_evidence_ids=["bootstrap-ready"],
        )
        snapshot = await authority_store.current_deployment_state("dep-reopened")
        assert snapshot.state == "SERVING"
        with pytest.raises(LogRetirementNotFencedError):
            await store.apply_log_retirements(
                "tenant-reopened", command_id, targets=targets, reason="DELETE"
            )


class TestApplyLogRetirements:
    async def test_tombstones_normalized_logs_and_writes_log_retired_identities(
        self, store: PostgresTelemetryStore, authority_store, engine
    ) -> None:
        from sqlalchemy import select

        from storage.postgres.tables import log_retired_identities, normalized_logs

        candidate = _make_candidate(tenant_id="tenant-apply", log_id="apply-1")
        await store.commit_log_batch(
            tenant_id="tenant-apply",
            digest=_digest("tenant-apply", "b1"),
            candidates=[candidate],
            pre_rejected={},
        )
        resolved = await store.resolve_log_retirement_targets(
            "tenant-apply", log_ids=["apply-1"], limit=10
        )
        command_id = await _journal_retirement(
            authority_store,
            deployment_id="dep-apply",
            tenant_id="tenant-apply",
            targets=list(resolved.targets),
            reason="DELETE",
        )
        tombstoned = await store.apply_log_retirements(
            "tenant-apply", command_id, targets=list(resolved.targets), reason="DELETE"
        )
        assert tombstoned == 1

        async with engine.connect() as conn:
            log_row = (
                await conn.execute(
                    select(normalized_logs.c.body_status).where(
                        normalized_logs.c.log_id == "apply-1"
                    )
                )
            ).one()
            retired_row = (
                await conn.execute(
                    select(log_retired_identities).where(
                        log_retired_identities.c.tenant_id == "tenant-apply"
                    )
                )
            ).first()
        assert log_row.body_status == "DELETED"
        assert retired_row is not None

    async def test_tombstones_log_content_and_writes_a_log_id_tombstone(
        self, store: PostgresTelemetryStore, authority_store, engine
    ) -> None:
        """Independent review (2026-11-24, finding 6): local apply must
        ALSO update `log_content.body_status` (not only `normalized_logs`)
        and write the "promised log-ID tombstone" -- the exact gap the
        review itself supplied a reproduction for."""
        from sqlalchemy import select

        from storage.postgres.tables import log_content, log_retirement_tombstones

        candidate = _make_candidate(tenant_id="tenant-content", log_id="content-1")
        await store.commit_log_batch(
            tenant_id="tenant-content",
            digest=_digest("tenant-content", "b1"),
            candidates=[candidate],
            pre_rejected={},
        )
        resolved = await store.resolve_log_retirement_targets(
            "tenant-content", log_ids=["content-1"], limit=10
        )
        command_id = await _journal_retirement(
            authority_store,
            deployment_id="dep-content",
            tenant_id="tenant-content",
            targets=list(resolved.targets),
            reason="DELETE",
        )
        await store.apply_log_retirements(
            "tenant-content", command_id, targets=list(resolved.targets), reason="DELETE"
        )

        async with engine.connect() as conn:
            content_row = (
                await conn.execute(
                    select(log_content.c.body_status).where(log_content.c.log_id == "content-1")
                )
            ).one()
            tombstone_row = (
                await conn.execute(
                    select(log_retirement_tombstones).where(
                        log_retirement_tombstones.c.log_id == "content-1"
                    )
                )
            ).first()
        assert content_row.body_status == "DELETED"
        assert tombstone_row is not None
        assert tombstone_row.tenant_id == "tenant-content"
        assert tombstone_row.reason == "DELETE"

    async def test_idempotent_replay_is_a_no_op(
        self, store: PostgresTelemetryStore, authority_store
    ) -> None:
        candidate = _make_candidate(tenant_id="tenant-apply-replay", log_id="apply-replay")
        await store.commit_log_batch(
            tenant_id="tenant-apply-replay",
            digest=_digest("tenant-apply-replay", "b1"),
            candidates=[candidate],
            pre_rejected={},
        )
        resolved = await store.resolve_log_retirement_targets(
            "tenant-apply-replay", log_ids=["apply-replay"], limit=10
        )
        command_id = await _journal_retirement(
            authority_store,
            deployment_id="dep-apply-replay",
            tenant_id="tenant-apply-replay",
            targets=list(resolved.targets),
            reason="DELETE",
        )
        first = await store.apply_log_retirements(
            "tenant-apply-replay", command_id, targets=list(resolved.targets), reason="DELETE"
        )
        second = await store.apply_log_retirements(
            "tenant-apply-replay", command_id, targets=list(resolved.targets), reason="DELETE"
        )
        assert first == 1
        assert second == 0

    async def test_closes_the_loop_a_retired_identity_is_rejected_on_reingestion(
        self, store: PostgresTelemetryStore, authority_store
    ) -> None:
        """End-to-end: once a record is retired and applied locally,
        re-ingesting the exact same semantic content must be rejected
        CONTENT_RETIRED by Phase 2's own `commit_log_batch` -- closing
        the loop this whole mechanism exists for."""
        candidate = _make_candidate(tenant_id="tenant-loop", log_id="loop-closure-1")
        await store.commit_log_batch(
            tenant_id="tenant-loop",
            digest=_digest("tenant-loop", "b1"),
            candidates=[candidate],
            pre_rejected={},
        )
        resolved = await store.resolve_log_retirement_targets(
            "tenant-loop", log_ids=["loop-closure-1"], limit=10
        )
        command_id = await _journal_retirement(
            authority_store,
            deployment_id="dep-loop",
            tenant_id="tenant-loop",
            targets=list(resolved.targets),
            reason="DELETE",
        )
        await store.apply_log_retirements(
            "tenant-loop", command_id, targets=list(resolved.targets), reason="DELETE"
        )

        # Re-ingest a NEW candidate with the identical semantic fields
        # (same retirement_check_hmacs as the original, different log_id
        # -- exactly the "repackaged into a different batch" scenario
        # this mechanism must still catch).
        replay_candidate = _make_candidate(tenant_id="tenant-loop", log_id="loop-closure-2")
        result = await store.commit_log_batch(
            tenant_id="tenant-loop",
            digest=_digest("tenant-loop", "b2"),
            candidates=[replay_candidate],
            pre_rejected={},
        )
        assert result.accepted_count == 0
        assert result.rejected == {LogIngestionRejectionReason.CONTENT_RETIRED: 1}


class TestReopenRequiresReconciliation:
    """Independent review (2026-11-24, finding 2): a journaled-but-
    unapplied retirement must block EVERY deployment's reopen until
    acknowledged -- the exact reproduction the review itself supplied,
    plus the end-to-end closure once `apply_log_retirements` actually
    runs and acknowledges it."""

    async def test_unapplied_journal_prevents_reopen(self, authority_store) -> None:
        deployment_id = "dep-unreconciled"
        await authority_store.register_deployment(deployment_id, database_incarnation_id="inc")
        await authority_store.retire_log_records(
            deployment_id,
            "tenant-unreconciled",
            "retire",
            operator_fingerprint="op",
            targets=[
                AuthorityLogRetirementTarget(
                    project_id="p1",
                    application_id="a1",
                    log_id="log-a",
                    retirement_key_id="k1",
                    retirement_hmac="a" * 64,
                )
            ],
            reason="DELETE",
        )
        with pytest.raises((LifecycleStateError, LifecycleValidationError)):
            await authority_store.reopen(
                deployment_id,
                "open",
                operator_fingerprint="op",
                expected_fenced_generation=1,
                readiness_evidence_ids=["bootstrap-ready"],
            )

    async def test_applying_locally_unblocks_reopen(
        self, store: PostgresTelemetryStore, authority_store
    ) -> None:
        candidate = _make_candidate(tenant_id="tenant-reconciled", log_id="reconciled-1")
        await store.commit_log_batch(
            tenant_id="tenant-reconciled",
            digest=_digest("tenant-reconciled", "b1"),
            candidates=[candidate],
            pre_rejected={},
        )
        resolved = await store.resolve_log_retirement_targets(
            "tenant-reconciled", log_ids=["reconciled-1"], limit=10
        )
        command_id = await _journal_retirement(
            authority_store,
            deployment_id="dep-reconciled",
            tenant_id="tenant-reconciled",
            targets=list(resolved.targets),
            reason="DELETE",
        )
        with pytest.raises((LifecycleStateError, LifecycleValidationError)):
            await authority_store.reopen(
                "dep-reconciled",
                "open-blocked",
                operator_fingerprint="op",
                expected_fenced_generation=1,
                readiness_evidence_ids=["bootstrap-ready"],
            )
        await store.apply_log_retirements(
            "tenant-reconciled", command_id, targets=list(resolved.targets), reason="DELETE"
        )
        receipt = await authority_store.reopen(
            "dep-reconciled",
            "open-unblocked",
            operator_fingerprint="op",
            expected_fenced_generation=1,
            readiness_evidence_ids=["bootstrap-ready"],
        )
        assert receipt.state == "DECISION_DURABLE"

    async def test_applying_a_later_command_cannot_skip_an_earlier_unapplied_one(
        self, store: PostgresTelemetryStore, authority_store, engine
    ) -> None:
        """Independent review follow-up (2026-11-24, finding 1):
        `GREATEST`-only advancement let acknowledging command 2's
        revision range jump `applied_through_revision` past command 1's
        own still-unapplied range. The exact reproduction the review
        itself supplied, extended to also confirm that applying command
        1 afterward correctly advances through BOTH ranges (the gap-
        aware prefix walk, not a second GREATEST jump)."""
        for n in (1, 2):
            await store.commit_log_batch(
                tenant_id="tenant-oo",
                digest=_digest("tenant-oo", f"b{n}"),
                candidates=[
                    _make_candidate(tenant_id="tenant-oo", log_id=f"oo-{n}", body=f"oo-body-{n}")
                ],
                pre_rejected={},
            )
        resolved = {
            n: list(
                (
                    await store.resolve_log_retirement_targets(
                        "tenant-oo", log_ids=[f"oo-{n}"], limit=10
                    )
                ).targets
            )
            for n in (1, 2)
        }
        await authority_store.register_deployment("dep-oo", database_incarnation_id="inc")
        commands = {
            n: await _journal_retirement(
                authority_store,
                deployment_id="dep-oo",
                tenant_id="tenant-oo",
                targets=resolved[n],
                reason="DELETE",
                command_id=f"command-{n}",
            )
            for n in (1, 2)
        }

        # Apply command 2 FIRST -- out of order.
        await store.apply_log_retirements(
            "tenant-oo", commands[2], targets=resolved[2], reason="DELETE"
        )
        with pytest.raises((LifecycleStateError, LifecycleValidationError)):
            await authority_store.reopen(
                "dep-oo",
                "open-still-blocked",
                operator_fingerprint="op",
                expected_fenced_generation=1,
                readiness_evidence_ids=["bootstrap-ready"],
            )
        # Command 1's own record, never applied, must still be live.
        from sqlalchemy import select

        from storage.postgres.tables import normalized_logs

        async with engine.connect() as conn:
            status = (
                await conn.execute(
                    select(normalized_logs.c.body_status).where(normalized_logs.c.log_id == "oo-1")
                )
            ).scalar_one()
        assert status not in ("DELETED", "EXPIRED")

        # Now apply command 1 -- the contiguous prefix should advance
        # through BOTH ranges, unblocking reopen.
        await store.apply_log_retirements(
            "tenant-oo", commands[1], targets=resolved[1], reason="DELETE"
        )
        receipt = await authority_store.reopen(
            "dep-oo",
            "open-now-unblocked",
            operator_fingerprint="op",
            expected_fenced_generation=1,
            readiness_evidence_ids=["bootstrap-ready"],
        )
        assert receipt.state == "DECISION_DURABLE"

    async def test_acknowledgement_retry_is_idempotent(
        self, store: PostgresTelemetryStore, authority_store
    ) -> None:
        candidate = _make_candidate(tenant_id="tenant-ack-retry", log_id="ack-retry-1")
        await store.commit_log_batch(
            tenant_id="tenant-ack-retry",
            digest=_digest("tenant-ack-retry", "b1"),
            candidates=[candidate],
            pre_rejected={},
        )
        resolved = list(
            (
                await store.resolve_log_retirement_targets(
                    "tenant-ack-retry", log_ids=["ack-retry-1"], limit=10
                )
            ).targets
        )
        command_id = await _journal_retirement(
            authority_store,
            deployment_id="dep-ack-retry",
            tenant_id="tenant-ack-retry",
            targets=resolved,
            reason="DELETE",
        )
        # Apply twice (a genuine replay) -- the second call's own
        # acknowledgment retry must not double-count or break the
        # reconciliation prefix.
        await store.apply_log_retirements(
            "tenant-ack-retry", command_id, targets=resolved, reason="DELETE"
        )
        await store.apply_log_retirements(
            "tenant-ack-retry", command_id, targets=resolved, reason="DELETE"
        )
        receipt = await authority_store.reopen(
            "dep-ack-retry",
            "open",
            operator_fingerprint="op",
            expected_fenced_generation=1,
            readiness_evidence_ids=["bootstrap-ready"],
        )
        assert receipt.state == "DECISION_DURABLE"


class TestApplyValidatesStoredIdentity:
    """Independent review follow-up (2026-11-24, finding 2): a journaled
    manifest proves WHAT WAS AUTHORIZED, never that the submitted
    scope/identity/alias-closure actually matches reality -- the
    authority has no access to this telemetry database to check that
    itself. `apply_log_retirements` must independently re-derive the
    real alias closure from the ACTUAL stored data before mutating
    anything."""

    async def test_wrong_stored_scope_and_hmac_must_not_delete(
        self, store: PostgresTelemetryStore, authority_store, engine
    ) -> None:
        """The exact reproduction the review itself supplied: a
        journaled manifest naming the correct `log_id` but an incorrect
        `project_id`/`application_id`/`retirement_hmac` must be
        rejected, not silently accepted as "the decision" and used to
        tombstone the real record under a retirement guard that can
        never match its real identity."""
        from sqlalchemy import select

        from storage.postgres.tables import normalized_logs

        await store.commit_log_batch(
            tenant_id="tenant-wrong-scope",
            digest=_digest("tenant-wrong-scope", "b1"),
            candidates=[_make_candidate(tenant_id="tenant-wrong-scope", log_id="victim")],
            pre_rejected={},
        )
        bad_targets = [
            LogRetirementTarget(
                project_id="wrong-project",
                application_id="wrong-app",
                log_id="victim",
                retirement_key_id="k1",
                retirement_hmac="a" * 64,
            )
        ]
        command_id = await _journal_retirement(
            authority_store,
            deployment_id="dep-wrong-scope",
            tenant_id="tenant-wrong-scope",
            targets=bad_targets,
            reason="DELETE",
        )
        with pytest.raises(LogRetirementIdentityMismatchError):
            await store.apply_log_retirements(
                "tenant-wrong-scope", command_id, targets=bad_targets, reason="DELETE"
            )

        async with engine.connect() as conn:
            status = (
                await conn.execute(
                    select(normalized_logs.c.body_status).where(
                        normalized_logs.c.log_id == "victim"
                    )
                )
            ).scalar_one()
        assert status not in ("DELETED", "EXPIRED")

    async def test_incomplete_manifest_missing_a_sibling_alias_is_rejected(
        self, store: PostgresTelemetryStore, authority_store
    ) -> None:
        """A record ingested under TWO retained keys has two real alias
        rows; a manifest naming only ONE of them is an INCOMPLETE
        closure (the design's own "manifest must include the complete
        same-scope alias closure" requirement) and must be rejected,
        never partially applied."""
        candidate = _make_candidate(
            tenant_id="tenant-incomplete",
            log_id="incomplete-1",
            retirement_keys={"k1": RETIREMENT_KEY_A, "k2": RETIREMENT_KEY_B},
            active_key_id="k1",
        )
        await store.commit_log_batch(
            tenant_id="tenant-incomplete",
            digest=_digest("tenant-incomplete", "b1"),
            candidates=[candidate],
            pre_rejected={},
        )
        full_closure = list(
            (
                await store.resolve_log_retirement_targets(
                    "tenant-incomplete", log_ids=["incomplete-1"], limit=10
                )
            ).targets
        )
        assert len(full_closure) == 2  # one alias row per retained key
        incomplete_targets = full_closure[:1]
        command_id = await _journal_retirement(
            authority_store,
            deployment_id="dep-incomplete",
            tenant_id="tenant-incomplete",
            targets=incomplete_targets,
            reason="DELETE",
        )
        with pytest.raises(LogRetirementIdentityMismatchError):
            await store.apply_log_retirements(
                "tenant-incomplete", command_id, targets=incomplete_targets, reason="DELETE"
            )
