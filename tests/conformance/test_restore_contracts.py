"""ADR-025 Phase 3 Slice B, increment 1: real-PostgreSQL conformance for
restore contracts, session state (`begin_restore`), and authoritative
key enrollment (`enroll_retirement_key`). Mirrors
`test_lifecycle_authority_store.py`'s own conventions (`_cmd()`,
`_registered_and_serving`) and `test_log_retirement.py`'s own
(`_fenced_with_real_evidence`, `AttestedEvidenceVerifier`).

Scope: this increment implements only `begin_restore` and
`enroll_retirement_key` -- no history export, no candidate reconciliation,
no policy enforcement, no finalize/promotion (see
`docs/ADR025_SLICE_B_PLAN.md`, sections 2-6, and the increment-1 plan).
"""

import asyncio

import pytest
from sqlalchemy import select

from lifecycle.errors import LifecycleConflictError, LifecycleStateError, LifecycleValidationError
from lifecycle.postgres.backend import AttestedEvidenceVerifier, PostgresLogLifecycleAuthorityStore
from lifecycle.postgres.tables import (
    authority_change_epoch,
    restore_session,
    retirement_key_fingerprint,
)
from lifecycle.records import EvidenceAssertion, EvidenceAssertionCode, LogRetirementTarget
from tests.conformance.conftest import AcceptAllEvidenceVerifier
from tests.conformance.test_lifecycle_authority_store import _cmd, _registered_and_serving


async def _fully_fenced_with_real_evidence(
    lifecycle_engine, deployment_id: str
) -> tuple[PostgresLogLifecycleAuthorityStore, int]:
    """Brings `deployment_id` all the way to `FENCED` using a real
    `AttestedEvidenceVerifier` (not the bootstrap-only
    `AcceptAllEvidenceVerifier`) -- `begin_restore` requires the
    "confirmed maintenance fence" precondition, so every test here needs
    a deployment that is genuinely `FENCED`, not merely `FENCING`.
    Returns `(store, serving_generation_before_fencing)`."""
    approving = PostgresLogLifecycleAuthorityStore(
        lifecycle_engine, evidence_verifier=AcceptAllEvidenceVerifier()
    )
    deployment_id, serving_generation = await _registered_and_serving(approving, deployment_id)
    await approving.begin_fencing(deployment_id, _cmd(), operator_fingerprint="op-1")
    attested = PostgresLogLifecycleAuthorityStore(
        lifecycle_engine, evidence_verifier=AttestedEvidenceVerifier(lifecycle_engine)
    )
    confirm_evidence = await attested.attest_evidence(
        deployment_id,
        _cmd(),
        operator_fingerprint="op-1",
        operation="FENCE_CONFIRM",
        assertions=[EvidenceAssertion(EvidenceAssertionCode.WORKERS_DRAINED, "TICKET-1")],
    )
    await attested.confirm_fenced(
        deployment_id,
        _cmd(),
        operator_fingerprint="op-1",
        evidence_ids=[confirm_evidence.evidence_id],
    )
    return attested, serving_generation


async def _current_epoch(lifecycle_engine) -> int:
    """A schema created via `metadata.create_all()` (this fixture's own
    setup, `tests/conformance/conftest.py`) never runs the seeding
    migration -- `authority_change_epoch` may genuinely have no row yet
    until the first real mutating command ensures it exists. Treat
    "row absent" as epoch 0, the same value the row would hold if it had
    been seeded and never bumped -- a test-fixture-only distinction, not
    a production one (production always runs the migration first)."""
    async with lifecycle_engine.connect() as conn:
        row = (
            await conn.execute(
                select(authority_change_epoch.c.current_epoch).where(
                    authority_change_epoch.c.epoch_marker == "GLOBAL"
                )
            )
        ).first()
    return row.current_epoch if row is not None else 0


async def _restore_begin_evidence_id(
    store: PostgresLogLifecycleAuthorityStore, deployment_id: str
) -> str:
    attestation = await store.attest_evidence(
        deployment_id,
        _cmd(),
        operator_fingerprint="op-1",
        operation="RESTORE_BEGIN",
        assertions=[
            EvidenceAssertion(EvidenceAssertionCode.CANDIDATE_ISOLATED, "TICKET-iso"),
            EvidenceAssertion(EvidenceAssertionCode.BACKUP_PROVENANCE_VERIFIED, "TICKET-prov"),
        ],
    )
    return attestation.evidence_id


class TestAuthorityChangeEpoch:
    async def test_epoch_starts_at_zero(self, lifecycle_engine) -> None:
        assert await _current_epoch(lifecycle_engine) == 0

    async def test_enrolling_a_tenant_bumps_the_epoch(self, lifecycle_engine) -> None:
        store = PostgresLogLifecycleAuthorityStore(
            lifecycle_engine, evidence_verifier=AcceptAllEvidenceVerifier()
        )
        before = await _current_epoch(lifecycle_engine)
        await store.enroll_tenant("tenant-epoch-1", _cmd(), operator_fingerprint="op-1")
        after = await _current_epoch(lifecycle_engine)
        assert after == before + 1

    async def test_re_enrolling_an_already_enrolled_tenant_does_not_bump_the_epoch(
        self, lifecycle_engine
    ) -> None:
        store = PostgresLogLifecycleAuthorityStore(
            lifecycle_engine, evidence_verifier=AcceptAllEvidenceVerifier()
        )
        await store.enroll_tenant("tenant-epoch-2", _cmd(), operator_fingerprint="op-1")
        before = await _current_epoch(lifecycle_engine)
        # A SECOND, brand-new command_id enrolling the SAME,
        # already-ENROLLED tenant -- a real no-op branch, not a replay
        # of the first command_id.
        await store.enroll_tenant("tenant-epoch-2", _cmd(), operator_fingerprint="op-1")
        after = await _current_epoch(lifecycle_engine)
        assert after == before

    async def test_retiring_a_tenant_bumps_the_epoch(self, lifecycle_engine) -> None:
        store = PostgresLogLifecycleAuthorityStore(
            lifecycle_engine, evidence_verifier=AcceptAllEvidenceVerifier()
        )
        before = await _current_epoch(lifecycle_engine)
        await store.mark_tenant_retired("tenant-epoch-3", _cmd(), operator_fingerprint="op-1")
        after = await _current_epoch(lifecycle_engine)
        assert after == before + 1

    async def test_enrolling_a_new_key_bumps_the_epoch(self, lifecycle_engine) -> None:
        store = PostgresLogLifecycleAuthorityStore(
            lifecycle_engine, evidence_verifier=AcceptAllEvidenceVerifier()
        )
        before = await _current_epoch(lifecycle_engine)
        await store.enroll_retirement_key(
            "key-epoch-1", _cmd(), operator_fingerprint="op-1", sha256_fingerprint="a" * 64
        )
        after = await _current_epoch(lifecycle_engine)
        assert after == before + 1


class TestBeginRestore:
    async def test_begin_restore_transitions_fenced_to_reconciling(self, lifecycle_engine) -> None:
        store, _ = await _fully_fenced_with_real_evidence(lifecycle_engine, "dep-restore-1")
        evidence_id = await _restore_begin_evidence_id(store, "dep-restore-1")
        receipt = await store.begin_restore(
            "dep-restore-1", _cmd(), operator_fingerprint="op-1", evidence_ids=[evidence_id]
        )
        assert receipt.state == "ACTIVE"
        assert receipt.session_id
        assert receipt.candidate_incarnation_id
        snapshot = await store.current_deployment_state("dep-restore-1")
        assert snapshot.state == "RECONCILING"

    async def test_begin_restore_captures_the_current_checkpoint_epoch(
        self, lifecycle_engine
    ) -> None:
        store, _ = await _fully_fenced_with_real_evidence(lifecycle_engine, "dep-restore-2")
        # Advance the epoch by one (enroll a key) before beginning the
        # restore, so the captured checkpoint is observably non-zero and
        # observably tied to a real prior change.
        await store.enroll_retirement_key(
            "key-restore-2", _cmd(), operator_fingerprint="op-1", sha256_fingerprint="a" * 64
        )
        current = await _current_epoch(lifecycle_engine)
        evidence_id = await _restore_begin_evidence_id(store, "dep-restore-2")
        receipt = await store.begin_restore(
            "dep-restore-2", _cmd(), operator_fingerprint="op-1", evidence_ids=[evidence_id]
        )
        assert receipt.authority_checkpoint_epoch == current

    async def test_begin_restore_while_serving_is_rejected(self, lifecycle_engine) -> None:
        store = PostgresLogLifecycleAuthorityStore(
            lifecycle_engine, evidence_verifier=AcceptAllEvidenceVerifier()
        )
        deployment_id, _ = await _registered_and_serving(store, "dep-restore-3")
        with pytest.raises(LifecycleStateError):
            await store.begin_restore(
                deployment_id, _cmd(), operator_fingerprint="op-1", evidence_ids=["ev-1"]
            )

    async def test_begin_restore_with_empty_evidence_is_rejected(self, lifecycle_engine) -> None:
        store, _ = await _fully_fenced_with_real_evidence(lifecycle_engine, "dep-restore-4")
        with pytest.raises(LifecycleValidationError):
            await store.begin_restore(
                "dep-restore-4", _cmd(), operator_fingerprint="op-1", evidence_ids=[]
            )

    async def test_begin_restore_with_unverified_evidence_is_rejected(
        self, lifecycle_engine
    ) -> None:
        store, _ = await _fully_fenced_with_real_evidence(lifecycle_engine, "dep-restore-5")
        with pytest.raises(LifecycleValidationError):
            await store.begin_restore(
                "dep-restore-5",
                _cmd(),
                operator_fingerprint="op-1",
                evidence_ids=["nonexistent-evidence-id"],
            )

    async def test_fence_confirm_evidence_cannot_satisfy_restore_begin(
        self, lifecycle_engine
    ) -> None:
        """A quiescence attestation (`FENCE_CONFIRM`) must never satisfy
        a `RESTORE_BEGIN` isolation check -- same discipline as
        `test_a_quiescence_attestation_cannot_satisfy_a_readiness_check`
        in `test_log_retirement.py`, extended to the new operation."""
        store, _ = await _fully_fenced_with_real_evidence(lifecycle_engine, "dep-restore-6")
        confirm_evidence = await store.attest_evidence(
            "dep-restore-6",
            _cmd(),
            operator_fingerprint="op-1",
            operation="FENCE_CONFIRM",
            assertions=[EvidenceAssertion(EvidenceAssertionCode.WORKERS_DRAINED, "TICKET-1")],
        )
        with pytest.raises(LifecycleValidationError):
            await store.begin_restore(
                "dep-restore-6",
                _cmd(),
                operator_fingerprint="op-1",
                evidence_ids=[confirm_evidence.evidence_id],
            )

    async def test_a_second_active_session_for_the_same_deployment_is_rejected(
        self, lifecycle_engine
    ) -> None:
        store, _ = await _fully_fenced_with_real_evidence(lifecycle_engine, "dep-restore-7")
        first_evidence = await _restore_begin_evidence_id(store, "dep-restore-7")
        await store.begin_restore(
            "dep-restore-7", _cmd(), operator_fingerprint="op-1", evidence_ids=[first_evidence]
        )
        second_evidence = await _restore_begin_evidence_id(store, "dep-restore-7")
        with pytest.raises(LifecycleStateError):
            await store.begin_restore(
                "dep-restore-7",
                _cmd(),
                operator_fingerprint="op-1",
                evidence_ids=[second_evidence],
            )

    async def test_begin_restore_is_blocked_while_a_tenant_has_a_pending_offboard_purge(
        self, lifecycle_engine
    ) -> None:
        """Independent review (2026-11-26, Slice C follow-up finding 1):
        "restore can supersede a fence with a pending purge. The same
        deployment could begin restore and promote a new database while
        offboarding remained DECISION_DURABLE. Check for pending
        offboarding under the deployment lock before begin_restore
        enters RECONCILING." Reuses the SAME `FENCE_CONFIRM` evidence
        vocabulary `begin_tenant_offboarding` itself requires."""
        deployment_id = "dep-restore-offboard-pending"
        store, _ = await _fully_fenced_with_real_evidence(lifecycle_engine, deployment_id)
        offboard_evidence = await store.attest_evidence(
            deployment_id,
            _cmd(),
            operator_fingerprint="op-1",
            operation="FENCE_CONFIRM",
            assertions=[
                EvidenceAssertion(EvidenceAssertionCode.WORKERS_DRAINED, "TICKET-offboard")
            ],
        )
        await store.begin_tenant_offboarding(
            deployment_id,
            "tenant-pending-purge-vs-restore",
            _cmd(),
            operator_fingerprint="admin-1",
            evidence_ids=[offboard_evidence.evidence_id],
        )
        restore_evidence = await _restore_begin_evidence_id(store, deployment_id)
        with pytest.raises(LifecycleStateError):
            await store.begin_restore(
                deployment_id,
                _cmd(),
                operator_fingerprint="op-1",
                evidence_ids=[restore_evidence],
            )
        # The deployment must remain FENCED -- it must never have
        # entered RECONCILING while this purge was pending.
        snapshot = await store.current_deployment_state(deployment_id)
        assert snapshot.state == "FENCED"

    async def test_concurrent_begin_restore_for_the_same_deployment_only_one_wins(
        self, lifecycle_engine
    ) -> None:
        """Serialized by the `deployment_state` row lock, same discipline
        as every other fencing command -- two concurrent attempts to
        begin a restore for the same deployment must not both succeed."""
        store, _ = await _fully_fenced_with_real_evidence(lifecycle_engine, "dep-restore-8")
        evidence_a = await _restore_begin_evidence_id(store, "dep-restore-8")
        evidence_b = await _restore_begin_evidence_id(store, "dep-restore-8")

        async def _attempt(evidence_id: str):
            try:
                return await store.begin_restore(
                    "dep-restore-8",
                    _cmd(),
                    operator_fingerprint="op-1",
                    evidence_ids=[evidence_id],
                )
            except LifecycleStateError as exc:
                return exc

        results = await asyncio.gather(_attempt(evidence_a), _attempt(evidence_b))
        successes = [r for r in results if not isinstance(r, Exception)]
        failures = [r for r in results if isinstance(r, Exception)]
        assert len(successes) == 1
        assert len(failures) == 1

    async def test_idempotent_replay_returns_the_same_session(self, lifecycle_engine) -> None:
        store, _ = await _fully_fenced_with_real_evidence(lifecycle_engine, "dep-restore-9")
        evidence_id = await _restore_begin_evidence_id(store, "dep-restore-9")
        command_id = _cmd()
        first = await store.begin_restore(
            "dep-restore-9", command_id, operator_fingerprint="op-1", evidence_ids=[evidence_id]
        )
        second = await store.begin_restore(
            "dep-restore-9", command_id, operator_fingerprint="op-1", evidence_ids=[evidence_id]
        )
        assert first.session_id == second.session_id
        assert first.candidate_incarnation_id == second.candidate_incarnation_id

    async def test_replaying_with_different_evidence_ids_conflicts(self, lifecycle_engine) -> None:
        store, _ = await _fully_fenced_with_real_evidence(lifecycle_engine, "dep-restore-10")
        evidence_a = await _restore_begin_evidence_id(store, "dep-restore-10")
        evidence_b = await _restore_begin_evidence_id(store, "dep-restore-10")
        command_id = _cmd()
        await store.begin_restore(
            "dep-restore-10", command_id, operator_fingerprint="op-1", evidence_ids=[evidence_a]
        )
        with pytest.raises(LifecycleConflictError):
            await store.begin_restore(
                "dep-restore-10",
                command_id,
                operator_fingerprint="op-1",
                evidence_ids=[evidence_b],
            )

    async def test_reopen_is_rejected_while_reconciling(self, lifecycle_engine) -> None:
        """No change was needed to `reopen` itself for this increment --
        it already requires `FENCED`, and a deployment in `RECONCILING`
        is not `FENCED`. Regression test confirming that, not new
        production code."""
        store, serving_generation = await _fully_fenced_with_real_evidence(
            lifecycle_engine, "dep-restore-11"
        )
        evidence_id = await _restore_begin_evidence_id(store, "dep-restore-11")
        await store.begin_restore(
            "dep-restore-11", _cmd(), operator_fingerprint="op-1", evidence_ids=[evidence_id]
        )
        reopen_evidence = await store.attest_evidence(
            "dep-restore-11",
            _cmd(),
            operator_fingerprint="op-1",
            operation="REOPEN",
            assertions=[EvidenceAssertion(EvidenceAssertionCode.READINESS_CONFIRMED, "T-1")],
        )
        with pytest.raises(LifecycleStateError):
            await store.reopen(
                "dep-restore-11",
                _cmd(),
                operator_fingerprint="op-1",
                expected_fenced_generation=serving_generation,
                readiness_evidence_ids=[reopen_evidence.evidence_id],
            )

    async def test_retire_log_records_still_works_while_reconciling(self, lifecycle_engine) -> None:
        """ADR-025 Phase 3 Slice B: an active restore session
        (`RECONCILING`) must not block an ordinary, unrelated retirement
        decision -- the plan's own "if a new decision occurs during
        replay, require catch-up to a new checkpoint" explicitly
        anticipates this. The destructive-operation precondition is
        FENCED-or-RECONCILING, never FENCED-only."""
        store, _ = await _fully_fenced_with_real_evidence(lifecycle_engine, "dep-restore-13")
        evidence_id = await _restore_begin_evidence_id(store, "dep-restore-13")
        await store.begin_restore(
            "dep-restore-13", _cmd(), operator_fingerprint="op-1", evidence_ids=[evidence_id]
        )
        snapshot = await store.current_deployment_state("dep-restore-13")
        assert snapshot.state == "RECONCILING"
        receipt = await store.retire_log_records(
            "dep-restore-13",
            "tenant-reconciling-retire",
            _cmd(),
            operator_fingerprint="op-1",
            targets=[
                LogRetirementTarget(
                    project_id="p1",
                    application_id="a1",
                    log_id="log-1",
                    retirement_key_id="k1",
                    retirement_hmac="a" * 64,
                )
            ],
            reason="DELETE",
        )
        assert receipt.state == "DECISION_DURABLE"

    async def test_restore_session_row_is_durably_recorded(self, lifecycle_engine) -> None:
        store, _ = await _fully_fenced_with_real_evidence(lifecycle_engine, "dep-restore-12")
        evidence_id = await _restore_begin_evidence_id(store, "dep-restore-12")
        receipt = await store.begin_restore(
            "dep-restore-12", _cmd(), operator_fingerprint="op-1", evidence_ids=[evidence_id]
        )
        async with lifecycle_engine.connect() as conn:
            row = (
                await conn.execute(
                    select(restore_session).where(
                        restore_session.c.session_id == receipt.session_id
                    )
                )
            ).one()
        assert row.deployment_id == "dep-restore-12"
        assert row.candidate_incarnation_id == receipt.candidate_incarnation_id
        assert row.state == "ACTIVE"
        assert row.operator_id == "op-1"


class TestEnrollRetirementKey:
    async def test_enroll_a_new_key_succeeds(self, lifecycle_engine) -> None:
        store = PostgresLogLifecycleAuthorityStore(
            lifecycle_engine, evidence_verifier=AcceptAllEvidenceVerifier()
        )
        receipt = await store.enroll_retirement_key(
            "key-enroll-1", _cmd(), operator_fingerprint="op-1", sha256_fingerprint="a" * 64
        )
        assert receipt.state == "DECISION_DURABLE"

    async def test_replaying_the_same_command_id_and_fingerprint_is_idempotent(
        self, lifecycle_engine
    ) -> None:
        store = PostgresLogLifecycleAuthorityStore(
            lifecycle_engine, evidence_verifier=AcceptAllEvidenceVerifier()
        )
        command_id = _cmd()
        first = await store.enroll_retirement_key(
            "key-enroll-2",
            command_id,
            operator_fingerprint="op-1",
            sha256_fingerprint="a" * 64,
        )
        second = await store.enroll_retirement_key(
            "key-enroll-2",
            command_id,
            operator_fingerprint="op-1",
            sha256_fingerprint="a" * 64,
        )
        assert first.state == second.state == "DECISION_DURABLE"

    async def test_replaying_the_same_command_id_with_a_different_fingerprint_conflicts(
        self, lifecycle_engine
    ) -> None:
        store = PostgresLogLifecycleAuthorityStore(
            lifecycle_engine, evidence_verifier=AcceptAllEvidenceVerifier()
        )
        command_id = _cmd()
        await store.enroll_retirement_key(
            "key-enroll-3", command_id, operator_fingerprint="op-1", sha256_fingerprint="a" * 64
        )
        with pytest.raises(LifecycleConflictError):
            await store.enroll_retirement_key(
                "key-enroll-3",
                command_id,
                operator_fingerprint="op-1",
                sha256_fingerprint="b" * 64,
            )

    async def test_a_different_command_id_enrolling_the_same_fingerprint_is_idempotent(
        self, lifecycle_engine
    ) -> None:
        """Enrolling the SAME, already-registered fingerprint under a
        BRAND NEW `command_id` is harmless -- never "automatically
        bless configured material," but re-asserting unchanged material
        is not a mismatch either."""
        store = PostgresLogLifecycleAuthorityStore(
            lifecycle_engine, evidence_verifier=AcceptAllEvidenceVerifier()
        )
        await store.enroll_retirement_key(
            "key-enroll-4", _cmd(), operator_fingerprint="op-1", sha256_fingerprint="a" * 64
        )
        receipt = await store.enroll_retirement_key(
            "key-enroll-4", _cmd(), operator_fingerprint="op-1", sha256_fingerprint="a" * 64
        )
        assert receipt.state == "DECISION_DURABLE"

    async def test_a_different_command_id_enrolling_a_different_fingerprint_is_blocked(
        self, lifecycle_engine
    ) -> None:
        """ "Do not automatically bless configured material for an
        already-referenced key" -- a genuinely NEW `command_id`
        attempting to change an already-enrolled key's fingerprint must
        never silently re-bless it."""
        store = PostgresLogLifecycleAuthorityStore(
            lifecycle_engine, evidence_verifier=AcceptAllEvidenceVerifier()
        )
        await store.enroll_retirement_key(
            "key-enroll-5", _cmd(), operator_fingerprint="op-1", sha256_fingerprint="a" * 64
        )
        with pytest.raises(LifecycleConflictError):
            await store.enroll_retirement_key(
                "key-enroll-5", _cmd(), operator_fingerprint="op-1", sha256_fingerprint="b" * 64
            )

    async def test_concurrent_enrollment_of_the_same_new_key_only_one_wins_the_insert(
        self, lifecycle_engine
    ) -> None:
        store = PostgresLogLifecycleAuthorityStore(
            lifecycle_engine, evidence_verifier=AcceptAllEvidenceVerifier()
        )

        async def _enroll():
            return await store.enroll_retirement_key(
                "key-enroll-6", _cmd(), operator_fingerprint="op-1", sha256_fingerprint="a" * 64
            )

        results = await asyncio.gather(_enroll(), _enroll())
        assert all(r.state == "DECISION_DURABLE" for r in results)
        # Both calls succeed (idempotent on identical material from
        # different command_ids) -- exactly one row exists, never two.
        async with lifecycle_engine.connect() as conn:
            rows = (
                await conn.execute(
                    select(retirement_key_fingerprint).where(
                        retirement_key_fingerprint.c.key_id == "key-enroll-6"
                    )
                )
            ).all()
        assert len(rows) == 1
