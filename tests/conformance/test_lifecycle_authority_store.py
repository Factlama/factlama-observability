"""OBS-17 (ADR-025 Phase 1): real-PostgreSQL conformance tests for
`PostgresLogLifecycleAuthorityStore` -- the fencing state machine,
idempotent command replay, evidence-verification fail-closed behavior,
and tenant enrollment/retirement. Mirrors
`tests/conformance/test_reliability_events_storage.py`'s own
concurrency-race test shape (`asyncio.gather`, then a direct read to
confirm exactly one mutation landed).

Independent review (2026-11-23) found five real defects in the first
version of this module's production code; the test classes below are
organized to make each fix's own coverage traceable:
`TestEvidenceVerificationDefaultsToDenied` (finding 2),
`TestIdempotentReplayComparesParameters` (finding 4),
`TestBlockedReceiptsAreDurable` (finding 5), and the tenant-enrollment
tests inside `TestTenantEnrollmentAndRetirement` (finding 3). Finding 1
(the admission-gate cache) has no state-machine-side test here --
see `tests/test_log_admission.py`/`test_log_admission_conformance.py`.
"""

import asyncio
import uuid

import pytest
from sqlalchemy import update

from lifecycle.errors import (
    LifecycleConflictError,
    LifecycleStateError,
    LifecycleUnavailableError,
    LifecycleValidationError,
)
from lifecycle.postgres.backend import AttestedEvidenceVerifier, PostgresLogLifecycleAuthorityStore
from lifecycle.postgres.tables import deployment_state
from lifecycle.records import EvidenceAssertion, EvidenceAssertionCode
from tests.conformance.conftest import AcceptAllEvidenceVerifier


def _cmd() -> str:
    return f"cmd-{uuid.uuid4().hex}"


async def _registered(
    store: PostgresLogLifecycleAuthorityStore, deployment_id: str = "dep-1"
) -> str:
    await store.register_deployment(deployment_id, database_incarnation_id="incarnation-1")
    return deployment_id


async def _registered_and_serving(
    store: PostgresLogLifecycleAuthorityStore, deployment_id: str = "dep-1"
) -> tuple[str, int]:
    """Registration alone now only ever reaches `FENCED` (independent
    review finding 2) -- every test that needs a `SERVING` deployment to
    exercise `begin_fencing` must first bring it there via a real,
    verified `reopen`. Returns `(deployment_id, serving_generation)`."""
    await _registered(store, deployment_id)
    receipt = await store.reopen(
        deployment_id,
        _cmd(),
        operator_fingerprint="op-bootstrap",
        expected_fenced_generation=1,
        readiness_evidence_ids=["bootstrap-ready"],
    )
    return deployment_id, receipt.generation


class TestRegisterDeployment:
    async def test_register_deployment_registers_fenced_not_serving(
        self, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        """Independent review finding 2: a prior version seeded `SERVING`
        directly, with no verification or authorization at all."""
        snapshot = await authority_store.register_deployment(
            "dep-1", database_incarnation_id="incarnation-1"
        )
        assert snapshot.state == "FENCED"
        assert snapshot.generation == 1

    async def test_register_deployment_is_idempotent(
        self, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        first = await authority_store.register_deployment("dep-1", database_incarnation_id="a")
        second = await authority_store.register_deployment("dep-1", database_incarnation_id="b")
        assert first == second
        assert second.database_incarnation_id == "a"  # unchanged, never reset
        assert second.state == "FENCED"


class TestFencingStateMachine:
    async def test_concurrent_begin_fencing_only_one_wins(
        self, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        deployment_id, _ = await _registered_and_serving(authority_store)
        results = await asyncio.gather(
            authority_store.begin_fencing(deployment_id, _cmd(), operator_fingerprint="op-1"),
            authority_store.begin_fencing(deployment_id, _cmd(), operator_fingerprint="op-1"),
            return_exceptions=True,
        )
        successes = [r for r in results if not isinstance(r, Exception)]
        failures = [r for r in results if isinstance(r, Exception)]
        assert len(successes) == 1
        assert len(failures) == 1
        assert isinstance(failures[0], LifecycleStateError)

        snapshot = await authority_store.current_deployment_state(deployment_id)
        assert snapshot.state == "FENCING"

    async def test_idempotent_command_replay_returns_identical_receipt(
        self, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        deployment_id, _ = await _registered_and_serving(authority_store)
        command_id = _cmd()
        first = await authority_store.begin_fencing(
            deployment_id, command_id, operator_fingerprint="op-1"
        )
        second = await authority_store.begin_fencing(
            deployment_id, command_id, operator_fingerprint="op-1"
        )
        assert first == second

    async def test_conflicting_command_reuse_is_rejected(
        self, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        deployment_id, _ = await _registered_and_serving(authority_store)
        command_id = _cmd()
        await authority_store.begin_fencing(deployment_id, command_id, operator_fingerprint="op-1")
        with pytest.raises(LifecycleConflictError):
            await authority_store.confirm_fenced(
                deployment_id, command_id, operator_fingerprint="op-1", evidence_ids=["ev-1"]
            )

    async def test_begin_fencing_from_non_serving_state_is_rejected(
        self, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        deployment_id, _ = await _registered_and_serving(authority_store)
        await authority_store.begin_fencing(deployment_id, _cmd(), operator_fingerprint="op-1")
        with pytest.raises(LifecycleStateError):
            await authority_store.begin_fencing(deployment_id, _cmd(), operator_fingerprint="op-1")

    async def test_full_fencing_cycle_advances_generation_and_returns_to_serving(
        self, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        deployment_id, serving_generation = await _registered_and_serving(authority_store)
        await authority_store.begin_fencing(deployment_id, _cmd(), operator_fingerprint="op-1")
        await authority_store.confirm_fenced(
            deployment_id, _cmd(), operator_fingerprint="op-1", evidence_ids=["ev-1", "ev-2"]
        )
        before = await authority_store.current_deployment_state(deployment_id)
        assert before.state == "FENCED"
        assert before.generation == serving_generation

        receipt = await authority_store.reopen(
            deployment_id,
            _cmd(),
            operator_fingerprint="op-1",
            expected_fenced_generation=serving_generation,
            readiness_evidence_ids=["ready-1"],
        )
        assert receipt.generation == serving_generation + 1

        after = await authority_store.current_deployment_state(deployment_id)
        assert after.state == "SERVING"
        assert after.generation == serving_generation + 1

    async def test_reopen_with_superseded_generation_is_rejected(
        self, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        deployment_id, serving_generation = await _registered_and_serving(authority_store)
        await authority_store.begin_fencing(deployment_id, _cmd(), operator_fingerprint="op-1")
        await authority_store.confirm_fenced(
            deployment_id, _cmd(), operator_fingerprint="op-1", evidence_ids=["ev-1"]
        )
        await authority_store.reopen(
            deployment_id,
            _cmd(),
            operator_fingerprint="op-1",
            expected_fenced_generation=serving_generation,
            readiness_evidence_ids=["ready-1"],
        )
        # Fence again, confirm again, then try to reopen citing the now-
        # superseded original generation.
        await authority_store.begin_fencing(deployment_id, _cmd(), operator_fingerprint="op-1")
        await authority_store.confirm_fenced(
            deployment_id, _cmd(), operator_fingerprint="op-1", evidence_ids=["ev-2"]
        )
        with pytest.raises(LifecycleStateError):
            await authority_store.reopen(
                deployment_id,
                _cmd(),
                operator_fingerprint="op-1",
                expected_fenced_generation=serving_generation,  # stale
                readiness_evidence_ids=["ready-2"],
            )

    async def test_concurrent_reopen_only_one_wins(
        self, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        deployment_id, serving_generation = await _registered_and_serving(authority_store)
        await authority_store.begin_fencing(deployment_id, _cmd(), operator_fingerprint="op-1")
        await authority_store.confirm_fenced(
            deployment_id, _cmd(), operator_fingerprint="op-1", evidence_ids=["ev-1"]
        )
        results = await asyncio.gather(
            authority_store.reopen(
                deployment_id,
                _cmd(),
                operator_fingerprint="op-1",
                expected_fenced_generation=serving_generation,
                readiness_evidence_ids=["r-1"],
            ),
            authority_store.reopen(
                deployment_id,
                _cmd(),
                operator_fingerprint="op-1",
                expected_fenced_generation=serving_generation,
                readiness_evidence_ids=["r-2"],
            ),
            return_exceptions=True,
        )
        successes = [r for r in results if not isinstance(r, Exception)]
        failures = [r for r in results if isinstance(r, Exception)]
        assert len(successes) == 1
        assert len(failures) == 1
        assert isinstance(failures[0], LifecycleStateError)

    async def test_confirm_fenced_requires_prior_fencing_state(
        self, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        deployment_id = await _registered(authority_store)  # FENCED, not FENCING
        with pytest.raises(LifecycleStateError):
            await authority_store.confirm_fenced(
                deployment_id, _cmd(), operator_fingerprint="op-1", evidence_ids=["ev-1"]
            )

    async def test_confirm_fenced_with_empty_evidence_is_rejected(
        self, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        deployment_id, _ = await _registered_and_serving(authority_store)
        await authority_store.begin_fencing(deployment_id, _cmd(), operator_fingerprint="op-1")
        with pytest.raises(LifecycleValidationError):
            await authority_store.confirm_fenced(
                deployment_id, _cmd(), operator_fingerprint="op-1", evidence_ids=[]
            )
        # The state-machine invariant held even though nothing else about
        # this call was wrong -- "permission alone cannot bypass this check."
        snapshot = await authority_store.current_deployment_state(deployment_id)
        assert snapshot.state == "FENCING"

    async def test_reopen_with_empty_evidence_is_rejected(
        self, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        deployment_id, serving_generation = await _registered_and_serving(authority_store)
        await authority_store.begin_fencing(deployment_id, _cmd(), operator_fingerprint="op-1")
        await authority_store.confirm_fenced(
            deployment_id, _cmd(), operator_fingerprint="op-1", evidence_ids=["ev-1"]
        )
        with pytest.raises(LifecycleValidationError):
            await authority_store.reopen(
                deployment_id,
                _cmd(),
                operator_fingerprint="op-1",
                expected_fenced_generation=serving_generation,
                readiness_evidence_ids=[],
            )
        snapshot = await authority_store.current_deployment_state(deployment_id)
        assert snapshot.state == "FENCED"  # unchanged


class TestEvidenceVerificationDefaultsToDenied:
    """Independent review finding 2: a non-empty evidence list is
    necessary but never sufficient. These tests use a plain,
    UN-overridden `PostgresLogLifecycleAuthorityStore` -- the real
    `AlwaysDenyEvidenceVerifier` default, not the `authority_store`
    fixture's approving override -- against a deployment genuinely
    brought into the right state by a SEPARATE, approving store instance
    sharing the same database."""

    async def test_confirm_fenced_fails_closed_without_a_real_verifier(
        self, lifecycle_engine
    ) -> None:
        approving = PostgresLogLifecycleAuthorityStore(
            lifecycle_engine, evidence_verifier=AcceptAllEvidenceVerifier()
        )
        deployment_id, _ = await _registered_and_serving(approving, "dep-verify-1")
        await approving.begin_fencing(deployment_id, _cmd(), operator_fingerprint="op-1")

        fail_closed = PostgresLogLifecycleAuthorityStore(lifecycle_engine)
        with pytest.raises(LifecycleValidationError):
            await fail_closed.confirm_fenced(
                deployment_id,
                _cmd(),
                operator_fingerprint="op-1",
                evidence_ids=["looks-real-but-unverifiable"],
            )
        snapshot = await fail_closed.current_deployment_state(deployment_id)
        assert snapshot.state == "FENCING"  # unchanged -- the transition never happened

    async def test_reopen_fails_closed_without_a_real_verifier(self, lifecycle_engine) -> None:
        approving = PostgresLogLifecycleAuthorityStore(
            lifecycle_engine, evidence_verifier=AcceptAllEvidenceVerifier()
        )
        deployment_id, serving_generation = await _registered_and_serving(approving, "dep-verify-2")
        await approving.begin_fencing(deployment_id, _cmd(), operator_fingerprint="op-1")
        await approving.confirm_fenced(
            deployment_id, _cmd(), operator_fingerprint="op-1", evidence_ids=["ev-1"]
        )

        fail_closed = PostgresLogLifecycleAuthorityStore(lifecycle_engine)
        with pytest.raises(LifecycleValidationError):
            await fail_closed.reopen(
                deployment_id,
                _cmd(),
                operator_fingerprint="op-1",
                expected_fenced_generation=serving_generation,
                readiness_evidence_ids=["looks-real-but-unverifiable"],
            )
        snapshot = await fail_closed.current_deployment_state(deployment_id)
        assert snapshot.state == "FENCED"  # unchanged


class TestIdempotentReplayComparesParameters:
    """Independent review finding 4: replay checks previously compared
    only the stored `operation` name -- reusing a successful command's
    `command_id` with DIFFERENT parameters returned the ORIGINAL receipt
    instead of rejecting the mismatch."""

    async def test_confirm_fenced_replay_with_different_evidence_is_rejected(
        self, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        deployment_id, _ = await _registered_and_serving(authority_store)
        await authority_store.begin_fencing(deployment_id, _cmd(), operator_fingerprint="op-1")
        command_id = _cmd()
        await authority_store.confirm_fenced(
            deployment_id, command_id, operator_fingerprint="op-1", evidence_ids=["ev-1"]
        )
        with pytest.raises(LifecycleConflictError):
            await authority_store.confirm_fenced(
                deployment_id,
                command_id,
                operator_fingerprint="op-1",
                evidence_ids=["a-completely-different-evidence-id"],
            )

    async def test_reopen_replay_with_different_generation_is_rejected(
        self, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        deployment_id, serving_generation = await _registered_and_serving(authority_store)
        await authority_store.begin_fencing(deployment_id, _cmd(), operator_fingerprint="op-1")
        await authority_store.confirm_fenced(
            deployment_id, _cmd(), operator_fingerprint="op-1", evidence_ids=["ev-1"]
        )
        command_id = _cmd()
        await authority_store.reopen(
            deployment_id,
            command_id,
            operator_fingerprint="op-1",
            expected_fenced_generation=serving_generation,
            readiness_evidence_ids=["ready-1"],
        )
        with pytest.raises(LifecycleConflictError):
            await authority_store.reopen(
                deployment_id,
                command_id,
                operator_fingerprint="op-1",
                expected_fenced_generation=999,  # different from the original submission
                readiness_evidence_ids=["ready-1"],
            )


class TestBlockedReceiptsAreDurable:
    """Independent review finding 5: every "we won the insert race but
    then rejected the command" branch wrote `BLOCKED` and raised INSIDE
    the same `engine.begin()` block, which rolled the write back on the
    raise -- a rejected command had no durable receipt at all."""

    async def test_rejected_begin_fencing_leaves_a_durable_blocked_receipt(
        self, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        deployment_id = await _registered(authority_store)  # FENCED, not SERVING
        command_id = _cmd()
        with pytest.raises(LifecycleStateError):
            await authority_store.begin_fencing(
                deployment_id, command_id, operator_fingerprint="op-1"
            )
        receipt = await authority_store.get_operation_receipt(
            scope_type="DEPLOYMENT", scope_id=deployment_id, command_id=command_id
        )
        assert receipt is not None
        assert receipt.state == "BLOCKED"
        assert receipt.error_code == "NOT_SERVING"

    async def test_retrying_a_blocked_command_id_re_raises_the_same_rejection(
        self, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        deployment_id = await _registered(authority_store)
        command_id = _cmd()
        with pytest.raises(LifecycleStateError):
            await authority_store.begin_fencing(
                deployment_id, command_id, operator_fingerprint="op-1"
            )
        # Retrying the SAME command_id must see the durable BLOCKED
        # decision and re-raise it -- never silently succeed, and never
        # claim the command was never attempted.
        with pytest.raises(LifecycleStateError):
            await authority_store.begin_fencing(
                deployment_id, command_id, operator_fingerprint="op-1"
            )


class TestTenantEnrollmentAndRetirement:
    async def test_unenrolled_tenant_is_not_enrolled(
        self, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        """Independent review finding 3: absence of a retirement row is
        not authorization."""
        assert await authority_store.is_tenant_enrolled("tenant-never-seen") is False

    async def test_is_tenant_retired_false_for_unknown_tenant(
        self, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        assert await authority_store.is_tenant_retired("tenant-never-seen") is False

    async def test_enroll_then_is_tenant_enrolled_true(
        self, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        receipt = await authority_store.enroll_tenant(
            "tenant-a", _cmd(), operator_fingerprint="admin-1"
        )
        assert receipt.enrolled is True
        assert await authority_store.is_tenant_enrolled("tenant-a") is True

    async def test_mark_tenant_retired_then_is_tenant_retired_true(
        self, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        receipt = await authority_store.mark_tenant_retired(
            "tenant-a", _cmd(), operator_fingerprint="admin-1"
        )
        assert receipt.retired is True
        assert await authority_store.is_tenant_retired("tenant-a") is True

    async def test_retiring_an_enrolled_tenant_revokes_enrollment(
        self, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        await authority_store.enroll_tenant("tenant-a", _cmd(), operator_fingerprint="admin-1")
        assert await authority_store.is_tenant_enrolled("tenant-a") is True
        await authority_store.mark_tenant_retired(
            "tenant-a", _cmd(), operator_fingerprint="admin-1"
        )
        assert await authority_store.is_tenant_enrolled("tenant-a") is False
        assert await authority_store.is_tenant_retired("tenant-a") is True

    async def test_retired_tenant_cannot_be_reactivated(
        self, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        await authority_store.mark_tenant_retired(
            "tenant-a", _cmd(), operator_fingerprint="admin-1"
        )
        with pytest.raises(LifecycleStateError):
            await authority_store.mark_tenant_retired(
                "tenant-a",
                _cmd(),
                operator_fingerprint="admin-1",  # a DIFFERENT command_id
            )

    async def test_retired_tenant_cannot_be_enrolled(
        self, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        await authority_store.mark_tenant_retired(
            "tenant-a", _cmd(), operator_fingerprint="admin-1"
        )
        with pytest.raises(LifecycleStateError):
            await authority_store.enroll_tenant("tenant-a", _cmd(), operator_fingerprint="admin-1")

    async def test_mark_tenant_retired_is_idempotent_on_same_command_id(
        self, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        command_id = _cmd()
        first = await authority_store.mark_tenant_retired(
            "tenant-a", command_id, operator_fingerprint="admin-1"
        )
        second = await authority_store.mark_tenant_retired(
            "tenant-a", command_id, operator_fingerprint="admin-1"
        )
        assert first == second

    async def test_enroll_is_idempotent_for_an_already_enrolled_tenant(
        self, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        await authority_store.enroll_tenant("tenant-a", _cmd(), operator_fingerprint="admin-1")
        # A DIFFERENT command_id enrolling an already-enrolled tenant is
        # a harmless no-op, not an error -- unlike retirement, enrolling
        # twice is not itself dangerous.
        receipt = await authority_store.enroll_tenant(
            "tenant-a", _cmd(), operator_fingerprint="admin-1"
        )
        assert receipt.enrolled is True


class TestTenantIdentityRaceIsSerialized:
    """Follow-up independent review finding (2026-11-23, medium): a
    never-before-seen `tenant_id` has no `tenant_state` row, so `SELECT
    ... FOR UPDATE` locks nothing -- two concurrent FIRST operations for
    the same `tenant_id` could both observe `existing=None` and both
    attempt an INSERT, with the loser surfacing as a generic
    `LifecycleUnavailableError` instead of a correct decision. Fixed with
    `_lock_tenant_identity`, a transaction-scoped Postgres advisory lock
    acquired before the row-presence check, mirroring
    `storage/postgres/backend.py::_lock_evaluation_identity`'s own
    precedent for this exact class of gap. These tests prove the race is
    now serialized, not merely reproduced-then-hand-waved-away: neither
    ordering, nor true concurrent execution, ever produces
    `LifecycleUnavailableError` for this race specifically."""

    async def test_enroll_then_retire_for_a_previously_unseen_tenant(
        self, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        """One explicit ordering: enrollment reaches the row first."""
        enroll_receipt = await authority_store.enroll_tenant(
            "tenant-race-1", _cmd(), operator_fingerprint="admin-1"
        )
        assert enroll_receipt.enrolled is True
        retire_receipt = await authority_store.mark_tenant_retired(
            "tenant-race-1", _cmd(), operator_fingerprint="admin-1"
        )
        assert retire_receipt.retired is True
        assert await authority_store.is_tenant_retired("tenant-race-1") is True
        assert await authority_store.is_tenant_enrolled("tenant-race-1") is False

    async def test_retire_then_enroll_for_a_previously_unseen_tenant(
        self, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        """The other explicit ordering: retirement reaches the row
        first, permanently blocking the later enrollment attempt."""
        retire_receipt = await authority_store.mark_tenant_retired(
            "tenant-race-2", _cmd(), operator_fingerprint="admin-1"
        )
        assert retire_receipt.retired is True
        with pytest.raises(LifecycleStateError):
            await authority_store.enroll_tenant(
                "tenant-race-2", _cmd(), operator_fingerprint="admin-1"
            )
        assert await authority_store.is_tenant_retired("tenant-race-2") is True

    async def test_concurrent_enroll_and_retire_for_a_new_tenant_never_leaves_it_enrolled(
        self, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        """The review's own exact reproduction: a never-before-seen
        tenant, enrollment and retirement racing concurrently. Whichever
        operation's transaction acquires the advisory lock first
        determines which ordering actually occurs above, but the
        INVARIANT that must hold regardless of which wins the race is:
        the tenant ends up RETIRED (never left ENROLLED, since
        retirement is the terminal, conservative outcome), and NEITHER
        call ever raises `LifecycleUnavailableError` -- the generic
        failure mode the unserialized race produced."""
        tenant_id = "tenant-race-concurrent-1"
        results = await asyncio.gather(
            authority_store.enroll_tenant(tenant_id, _cmd(), operator_fingerprint="admin-1"),
            authority_store.mark_tenant_retired(tenant_id, _cmd(), operator_fingerprint="admin-1"),
            return_exceptions=True,
        )
        for result in results:
            if isinstance(result, Exception):
                # The only acceptable failure is enrollment losing to an
                # already-retired tenant -- never an unavailable/
                # integrity-violation artifact of the unserialized race.
                assert isinstance(result, LifecycleStateError)
                assert not isinstance(result, LifecycleUnavailableError)

        assert await authority_store.is_tenant_retired(tenant_id) is True
        assert await authority_store.is_tenant_enrolled(tenant_id) is False

    async def test_concurrent_first_time_retirements_for_the_same_new_tenant(
        self, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        """Two concurrent `mark_tenant_retired` calls for the identical,
        never-before-seen `tenant_id` -- both would see `existing=None`
        without the advisory lock. Exactly one must succeed; the other
        must fail with the correct, informative `LifecycleStateError`
        ("already retired"), never `LifecycleUnavailableError`."""
        tenant_id = "tenant-race-concurrent-2"
        results = await asyncio.gather(
            authority_store.mark_tenant_retired(tenant_id, _cmd(), operator_fingerprint="admin-1"),
            authority_store.mark_tenant_retired(tenant_id, _cmd(), operator_fingerprint="admin-1"),
            return_exceptions=True,
        )
        successes = [r for r in results if not isinstance(r, Exception)]
        failures = [r for r in results if isinstance(r, Exception)]
        assert len(successes) == 1
        assert len(failures) == 1
        assert isinstance(failures[0], LifecycleStateError)
        assert not isinstance(failures[0], LifecycleUnavailableError)


async def _fenced(store: PostgresLogLifecycleAuthorityStore, deployment_id: str) -> tuple[str, int]:
    """Brings `deployment_id` to `FENCED` via the `authority_store`
    fixture's own `AcceptAllEvidenceVerifier` -- "fence the deployment
    and drain workers as above" is `begin_tenant_offboarding`'s own
    precondition, the identical one `begin_restore` requires. Returns
    `(evidence_id, fenced_generation)`: the FENCE_CONFIRM evidence_id
    (reusable as `begin_tenant_offboarding`'s own required evidence --
    `AcceptAllEvidenceVerifier` accepts it unconditionally, same as
    every other fixture-driven test here) and the generation this
    fencing cycle settled at (`register_deployment` starts at 1,
    `_registered_and_serving`'s own bootstrap `reopen` advances it to
    2; fencing itself never changes generation)."""
    _, generation = await _registered_and_serving(store, deployment_id)
    await store.begin_fencing(deployment_id, _cmd(), operator_fingerprint="op-1")
    evidence_id = "ev-1"
    await store.confirm_fenced(
        deployment_id, _cmd(), operator_fingerprint="op-1", evidence_ids=[evidence_id]
    )
    return evidence_id, generation


class TestTenantOffboarding:
    """ADR-025 Phase 3 Slice C: `begin_tenant_offboarding`/
    `acknowledge_tenant_offboarding_purge`. Mirrors
    `TestTenantEnrollmentAndRetirement`'s own conventions.

    Independent review (2026-11-26) found 4 real defects against this
    slice's own saved probes -- each new regression test below names
    which finding it covers."""

    async def test_begin_offboarding_requires_fenced_deployment(
        self, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        deployment_id, _ = await _registered_and_serving(authority_store, "dep-offboard-1")
        with pytest.raises(LifecycleStateError):
            await authority_store.begin_tenant_offboarding(
                deployment_id,
                "tenant-a",
                _cmd(),
                operator_fingerprint="admin-1",
                evidence_ids=["ev-1"],
            )

    async def test_begin_offboarding_requires_non_empty_evidence(
        self, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        _, _ = await _fenced(authority_store, "dep-offboard-evidence-required")
        with pytest.raises(LifecycleValidationError):
            await authority_store.begin_tenant_offboarding(
                "dep-offboard-evidence-required",
                "tenant-a",
                _cmd(),
                operator_fingerprint="admin-1",
                evidence_ids=[],
            )

    async def test_begin_offboarding_rejects_duplicate_evidence_ids(
        self, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        """Independent review (2026-11-26, Slice C follow-up finding 3):
        "the real evidence verifier also accepts a repeated evidence
        ID, which is then emitted twice" -- the published
        `log_lifecycle_receipt.schema.json`'s `evidence_ids` is
        `uniqueItems: true`. `AttestedEvidenceVerifier`/
        `AcceptAllEvidenceVerifier` both check only that each id
        resolves/is accepted, never de-duplication -- enforced
        separately, before journaling."""
        evidence_id, _ = await _fenced(authority_store, "dep-offboard-dup-evidence")
        with pytest.raises(LifecycleValidationError):
            await authority_store.begin_tenant_offboarding(
                "dep-offboard-dup-evidence",
                "tenant-a",
                _cmd(),
                operator_fingerprint="admin-1",
                evidence_ids=[evidence_id, evidence_id],
            )

    async def test_begin_offboarding_rejects_more_than_32_evidence_ids(
        self, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        """Matches the published contract's own `maxItems: 32` bound on
        `evidence_ids`."""
        await _fenced(authority_store, "dep-offboard-too-many-evidence")
        with pytest.raises(LifecycleValidationError):
            await authority_store.begin_tenant_offboarding(
                "dep-offboard-too-many-evidence",
                "tenant-a",
                _cmd(),
                operator_fingerprint="admin-1",
                evidence_ids=[f"ev-{i}" for i in range(33)],
            )

    async def test_begin_offboarding_evidence_must_be_real_fence_confirm_attestations(
        self, lifecycle_engine
    ) -> None:
        """Against the REAL `AttestedEvidenceVerifier` (not the
        `authority_store` fixture's own `AcceptAllEvidenceVerifier`,
        which would pass through any string unconditionally) -- a
        fabricated evidence_id that was never actually attested must
        be refused. Mirrors `test_restore_contracts.py`'s own
        `_fully_fenced_with_real_evidence` shape (not imported
        directly -- that module already imports FROM this one, and
        importing it back here would be circular): an "approving"
        store (`AcceptAllEvidenceVerifier`) only for the bootstrap
        register/reopen steps, then a REAL `attested` store for
        fencing and offboarding itself."""
        deployment_id = "dep-offboard-real-evidence"
        approving_store = PostgresLogLifecycleAuthorityStore(
            lifecycle_engine, evidence_verifier=AcceptAllEvidenceVerifier()
        )
        await _registered_and_serving(approving_store, deployment_id)
        attested_store = PostgresLogLifecycleAuthorityStore(
            lifecycle_engine, evidence_verifier=AttestedEvidenceVerifier(lifecycle_engine)
        )
        await attested_store.begin_fencing(deployment_id, _cmd(), operator_fingerprint="op-1")
        fence_confirm_evidence = await attested_store.attest_evidence(
            deployment_id,
            _cmd(),
            operator_fingerprint="op-1",
            operation="FENCE_CONFIRM",
            assertions=[EvidenceAssertion(EvidenceAssertionCode.WORKERS_DRAINED, "T-1")],
        )
        await attested_store.confirm_fenced(
            deployment_id,
            _cmd(),
            operator_fingerprint="op-1",
            evidence_ids=[fence_confirm_evidence.evidence_id],
        )
        confirm_evidence = await attested_store.attest_evidence(
            deployment_id,
            _cmd(),
            operator_fingerprint="op-1",
            operation="FENCE_CONFIRM",
            assertions=[EvidenceAssertion(EvidenceAssertionCode.WORKERS_DRAINED, "T-1")],
        )
        with pytest.raises(LifecycleValidationError):
            await attested_store.begin_tenant_offboarding(
                deployment_id,
                "tenant-a",
                _cmd(),
                operator_fingerprint="admin-1",
                evidence_ids=["never-actually-attested"],
            )
        # The REAL FENCE_CONFIRM evidence succeeds.
        receipt = await attested_store.begin_tenant_offboarding(
            deployment_id,
            "tenant-a",
            _cmd(),
            operator_fingerprint="admin-1",
            evidence_ids=[confirm_evidence.evidence_id],
        )
        assert receipt.state == "DECISION_DURABLE"

    async def test_begin_offboarding_journals_decision_and_retires_tenant(
        self, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        deployment_id = "dep-offboard-2"
        evidence_id, generation = await _fenced(authority_store, deployment_id)
        receipt = await authority_store.begin_tenant_offboarding(
            deployment_id,
            "tenant-a",
            _cmd(),
            operator_fingerprint="admin-1",
            evidence_ids=[evidence_id],
        )
        assert receipt.state == "DECISION_DURABLE"
        assert receipt.deployment_id == deployment_id
        assert receipt.deployment_generation == generation
        assert receipt.authority_revision >= 1
        assert receipt.evidence_ids == (evidence_id,)
        assert receipt.database_incarnation_id == "incarnation-1"
        assert await authority_store.is_tenant_retired("tenant-a") is True

    async def test_begin_offboarding_is_idempotent_on_same_command_id(
        self, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        deployment_id = "dep-offboard-3"
        evidence_id, _ = await _fenced(authority_store, deployment_id)
        command_id = _cmd()
        first = await authority_store.begin_tenant_offboarding(
            deployment_id,
            "tenant-a",
            command_id,
            operator_fingerprint="admin-1",
            evidence_ids=[evidence_id],
        )
        second = await authority_store.begin_tenant_offboarding(
            deployment_id,
            "tenant-a",
            command_id,
            operator_fingerprint="admin-1",
            evidence_ids=[evidence_id],
        )
        assert first == second

    async def test_a_tenant_already_offboarded_cannot_be_offboarded_again(
        self, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        """ "Full tenant offboarding... is decided exactly once, ever" --
        a DIFFERENT command_id for the same tenant must be refused, not
        silently treated as another success."""
        deployment_id = "dep-offboard-4"
        evidence_id, _ = await _fenced(authority_store, deployment_id)
        await authority_store.begin_tenant_offboarding(
            deployment_id,
            "tenant-a",
            _cmd(),
            operator_fingerprint="admin-1",
            evidence_ids=[evidence_id],
        )
        with pytest.raises(LifecycleConflictError):
            await authority_store.begin_tenant_offboarding(
                deployment_id,
                "tenant-a",
                _cmd(),
                operator_fingerprint="admin-1",
                evidence_ids=[evidence_id],
            )

    async def test_concurrent_offboarding_of_the_same_tenant_returns_typed_conflict(
        self, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        """Independent review (2026-11-26, finding 3): "both commands
        check for an existing decision before taking the tenant lock.
        In a forced overlap, the losing request hit a unique
        constraint and surfaced LifecycleUnavailableError." Exactly one
        of two concurrent, DIFFERENT-command_id offboarding attempts
        for the SAME tenant must succeed; the other must fail with a
        typed `LifecycleConflictError`, never `LifecycleUnavailableError`."""
        deployment_id = "dep-offboard-concurrent"
        evidence_id, _ = await _fenced(authority_store, deployment_id)
        tenant_id = "tenant-concurrent-offboard"
        results = await asyncio.gather(
            authority_store.begin_tenant_offboarding(
                deployment_id,
                tenant_id,
                _cmd(),
                operator_fingerprint="admin-1",
                evidence_ids=[evidence_id],
            ),
            authority_store.begin_tenant_offboarding(
                deployment_id,
                tenant_id,
                _cmd(),
                operator_fingerprint="admin-1",
                evidence_ids=[evidence_id],
            ),
            return_exceptions=True,
        )
        successes = [r for r in results if not isinstance(r, Exception)]
        failures = [r for r in results if isinstance(r, Exception)]
        assert len(successes) == 1
        assert len(failures) == 1
        assert isinstance(failures[0], LifecycleConflictError)
        assert not isinstance(failures[0], LifecycleUnavailableError)
        assert await authority_store.is_tenant_retired(tenant_id) is True

    async def test_an_already_admission_retired_tenant_can_still_be_fully_offboarded(
        self, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        """A tenant previously retired via the LIGHTER
        `mark_tenant_retired` admission flag (not full offboarding) must
        remain eligible for full offboarding -- that earlier flag is
        compatible with, never a conflict against, this workflow."""
        deployment_id = "dep-offboard-5"
        await authority_store.mark_tenant_retired(
            "tenant-a", _cmd(), operator_fingerprint="admin-1"
        )
        evidence_id, _ = await _fenced(authority_store, deployment_id)
        receipt = await authority_store.begin_tenant_offboarding(
            deployment_id,
            "tenant-a",
            _cmd(),
            operator_fingerprint="admin-1",
            evidence_ids=[evidence_id],
        )
        assert receipt.state == "DECISION_DURABLE"

    async def test_a_never_enrolled_tenant_can_be_permanently_offboarded(
        self, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        """Mirrors `mark_tenant_retired`'s own "may retire a tenant that
        was never enrolled at all, permanently blocking that ID.\""""
        deployment_id = "dep-offboard-6"
        evidence_id, _ = await _fenced(authority_store, deployment_id)
        receipt = await authority_store.begin_tenant_offboarding(
            deployment_id,
            "tenant-never-enrolled",
            _cmd(),
            operator_fingerprint="admin-1",
            evidence_ids=[evidence_id],
        )
        assert receipt.state == "DECISION_DURABLE"
        assert await authority_store.is_tenant_retired("tenant-never-enrolled") is True

    async def test_get_operation_receipt_dispatches_tenant_offboard(
        self, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        deployment_id = "dep-offboard-7"
        evidence_id, _ = await _fenced(authority_store, deployment_id)
        command_id = _cmd()
        await authority_store.begin_tenant_offboarding(
            deployment_id,
            "tenant-a",
            command_id,
            operator_fingerprint="admin-1",
            evidence_ids=[evidence_id],
        )
        receipt = await authority_store.get_operation_receipt(
            scope_type="TENANT", scope_id="tenant-a", command_id=command_id
        )
        assert receipt is not None
        assert receipt.state == "DECISION_DURABLE"
        assert receipt.deployment_id == deployment_id  # type: ignore[union-attr]

    async def test_acknowledge_purge_requires_decision_durable_first(
        self, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        with pytest.raises(LifecycleStateError):
            await authority_store.acknowledge_tenant_offboarding_purge(
                "tenant-never-offboarded",
                _cmd(),
                operator_fingerprint="admin-1",
                database_incarnation_id="whatever",
                fenced_generation=1,
            )

    async def test_acknowledge_purge_transitions_to_live_purged(
        self, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        deployment_id = "dep-offboard-8"
        evidence_id, generation = await _fenced(authority_store, deployment_id)
        command_id = _cmd()
        await authority_store.begin_tenant_offboarding(
            deployment_id,
            "tenant-a",
            command_id,
            operator_fingerprint="admin-1",
            evidence_ids=[evidence_id],
        )
        receipt = await authority_store.acknowledge_tenant_offboarding_purge(
            "tenant-a",
            command_id,
            operator_fingerprint="purge-operator",
            database_incarnation_id="incarnation-1",
            fenced_generation=generation,
        )
        assert receipt.state == "LIVE_PURGED"
        stored = await authority_store.get_tenant_offboarding_receipt(
            tenant_id="tenant-a", command_id=command_id
        )
        assert stored is not None
        assert stored.state == "LIVE_PURGED"

    async def test_acknowledge_purge_is_idempotent(
        self, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        deployment_id = "dep-offboard-9"
        evidence_id, generation = await _fenced(authority_store, deployment_id)
        command_id = _cmd()
        await authority_store.begin_tenant_offboarding(
            deployment_id,
            "tenant-a",
            command_id,
            operator_fingerprint="admin-1",
            evidence_ids=[evidence_id],
        )
        first = await authority_store.acknowledge_tenant_offboarding_purge(
            "tenant-a",
            command_id,
            operator_fingerprint="purge-operator",
            database_incarnation_id="incarnation-1",
            fenced_generation=generation,
        )
        second = await authority_store.acknowledge_tenant_offboarding_purge(
            "tenant-a",
            command_id,
            operator_fingerprint="purge-operator",
            database_incarnation_id="incarnation-1",
            fenced_generation=generation,
        )
        assert first == second

    async def test_acknowledge_purge_requires_matching_incarnation_binding(
        self, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        """Independent review (2026-11-26, finding 1): "bind the
        offboarding decision to the deployment, database incarnation,
        and fenced generation... require it on the acknowledgement."
        A caller reporting a DIFFERENT incarnation than the one this
        decision was actually bound to must be refused -- the exact
        "wrong database" scenario the review reproduced, caught here
        at the authority's own re-verification, independent of
        whatever the telemetry side itself already checked."""
        deployment_id = "dep-offboard-wrong-incarnation"
        evidence_id, generation = await _fenced(authority_store, deployment_id)
        command_id = _cmd()
        await authority_store.begin_tenant_offboarding(
            deployment_id,
            "tenant-a",
            command_id,
            operator_fingerprint="admin-1",
            evidence_ids=[evidence_id],
        )
        with pytest.raises(LifecycleConflictError):
            await authority_store.acknowledge_tenant_offboarding_purge(
                "tenant-a",
                command_id,
                operator_fingerprint="purge-operator",
                database_incarnation_id="some-other-databases-incarnation",
                fenced_generation=generation,
            )

    async def test_acknowledge_purge_requires_matching_fenced_generation(
        self, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        """The other half of the SAME binding -- a caller reporting
        the CORRECT incarnation but the WRONG generation must also be
        refused."""
        deployment_id = "dep-offboard-wrong-generation"
        evidence_id, generation = await _fenced(authority_store, deployment_id)
        command_id = _cmd()
        await authority_store.begin_tenant_offboarding(
            deployment_id,
            "tenant-a",
            command_id,
            operator_fingerprint="admin-1",
            evidence_ids=[evidence_id],
        )
        with pytest.raises(LifecycleConflictError):
            await authority_store.acknowledge_tenant_offboarding_purge(
                "tenant-a",
                command_id,
                operator_fingerprint="purge-operator",
                database_incarnation_id="incarnation-1",
                fenced_generation=generation + 1,
            )

    async def test_acknowledge_purge_requires_the_deployment_still_be_fenced(
        self, lifecycle_engine, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        """Independent review (2026-11-26, finding 2): "require the
        matching maintenance fence when executing it." Defense in
        depth: `reopen`'s own pending-purge block (tested separately
        below) should make this unreachable through normal operation,
        so this test manually advances the deployment's generation via
        a direct SQL update -- simulating "if that block were ever
        bypassed" -- and confirms `acknowledge_tenant_offboarding_purge`
        STILL independently refuses rather than trusting the OTHER
        guard alone."""
        deployment_id = "dep-offboard-stale-fence"
        evidence_id, generation = await _fenced(authority_store, deployment_id)
        command_id = _cmd()
        await authority_store.begin_tenant_offboarding(
            deployment_id,
            "tenant-a",
            command_id,
            operator_fingerprint="admin-1",
            evidence_ids=[evidence_id],
        )
        async with lifecycle_engine.begin() as conn:
            await conn.execute(
                update(deployment_state)
                .where(deployment_state.c.deployment_id == deployment_id)
                .values(state="SERVING")
            )
        with pytest.raises(LifecycleStateError):
            await authority_store.acknowledge_tenant_offboarding_purge(
                "tenant-a",
                command_id,
                operator_fingerprint="purge-operator",
                database_incarnation_id="incarnation-1",
                fenced_generation=generation,
            )

    async def test_get_tenant_offboarding_receipt_none_for_unknown_command(
        self, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        receipt = await authority_store.get_tenant_offboarding_receipt(
            tenant_id="tenant-a", command_id="cmd-never-issued"
        )
        assert receipt is None

    async def test_reopen_is_blocked_while_a_tenant_has_a_pending_purge(
        self, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        """Independent review (2026-11-26, finding 2): "the deployment
        can reopen before the purge. I recorded a durable decision,
        left the tenant's rows in place, and reopened successfully.
        Block reopening while that deployment has a pending purge.\""""
        deployment_id = "dep-offboard-pending-purge"
        evidence_id, generation = await _fenced(authority_store, deployment_id)
        await authority_store.begin_tenant_offboarding(
            deployment_id,
            "tenant-pending-purge",
            _cmd(),
            operator_fingerprint="admin-1",
            evidence_ids=[evidence_id],
        )
        with pytest.raises(LifecycleStateError):
            await authority_store.reopen(
                deployment_id,
                _cmd(),
                operator_fingerprint="op-1",
                expected_fenced_generation=generation,
                readiness_evidence_ids=["ready-1"],
            )

    async def test_a_different_deployments_reopen_is_unaffected_by_another_deployments_purge(
        self, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        """Unlike `UNRECONCILED_RETIREMENT` (global, since the authority
        has no tenant<->deployment mapping for log retirements), THIS
        check IS deployment-scoped, because `tenant_retirement_event`
        now carries its own `deployment_id` -- a pending purge on one
        deployment must never block a DIFFERENT deployment's reopen."""
        pending_deployment_id = "dep-offboard-pending-purge-2"
        other_deployment_id = "dep-offboard-unaffected"
        evidence_id, _ = await _fenced(authority_store, pending_deployment_id)
        await authority_store.begin_tenant_offboarding(
            pending_deployment_id,
            "tenant-pending-purge-2",
            _cmd(),
            operator_fingerprint="admin-1",
            evidence_ids=[evidence_id],
        )
        _, other_generation = await _fenced(authority_store, other_deployment_id)
        receipt = await authority_store.reopen(
            other_deployment_id,
            _cmd(),
            operator_fingerprint="op-1",
            expected_fenced_generation=other_generation,
            readiness_evidence_ids=["ready-1"],
        )
        assert receipt.state == "DECISION_DURABLE"

    async def test_reopening_the_deployment_never_resurrects_an_offboarded_tenant(
        self, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        """ "Reopen for other tenants only... never reset the retired ID
        or its lifecycle history." Once the pending purge is
        acknowledged (clearing finding 2's own reopen block), the
        deployment may resume SERVING for every OTHER tenant while the
        offboarded tenant stays permanently denied."""
        deployment_id = "dep-offboard-10"
        evidence_id, generation = await _fenced(authority_store, deployment_id)
        offboarded_tenant = "tenant-offboarded"
        other_tenant = "tenant-still-enrolled"
        command_id = _cmd()
        await authority_store.begin_tenant_offboarding(
            deployment_id,
            offboarded_tenant,
            command_id,
            operator_fingerprint="admin-1",
            evidence_ids=[evidence_id],
        )
        await authority_store.enroll_tenant(other_tenant, _cmd(), operator_fingerprint="admin-1")
        await authority_store.acknowledge_tenant_offboarding_purge(
            offboarded_tenant,
            command_id,
            operator_fingerprint="purge-operator",
            database_incarnation_id="incarnation-1",
            fenced_generation=generation,
        )

        depl = await authority_store.current_deployment_state(deployment_id)
        await authority_store.reopen(
            deployment_id,
            _cmd(),
            operator_fingerprint="op-1",
            expected_fenced_generation=depl.generation,
            readiness_evidence_ids=["ready-1"],
        )

        assert await authority_store.is_tenant_retired(offboarded_tenant) is True
        assert await authority_store.is_tenant_enrolled(offboarded_tenant) is False
        assert await authority_store.is_tenant_enrolled(other_tenant) is True
