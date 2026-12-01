"""ADR-025 Phase 3, Slice C: real-PostgreSQL conformance for the LIVE
half of tenant offboarding (`storage.postgres.backend.
PostgresTelemetryStore.offboard_purge_tenant`) and its authority-side
counterpart (`begin_tenant_offboarding`/`acknowledge_tenant_offboarding_purge`,
already covered on their own in `test_lifecycle_authority_store.py`).
Two real, independent PostgreSQL containers: the authority
(`lifecycle_engine`) and the LIVE telemetry database (`engine`/`store`)
-- never a restore candidate, which is `test_restore_reconciliation.py`'s
own concern.

`docs/log-lifecycle-control.md`'s own required test list: "Test
retries, stale credentials and backups, and isolation from other
tenants and unrelated FactLama data." Each gets its own test class
below.
"""

import uuid
from datetime import datetime, timezone

import pytest
from sqlalchemy import insert, select, update

from collector.processing.log_retirement_identity import key_fingerprint
from lifecycle.postgres.backend import PostgresLogLifecycleAuthorityStore
from lifecycle.postgres.tables import deployment_state
from lifecycle.records import EvidenceAssertion, EvidenceAssertionCode
from operations.tenant_credentials import TenantCredentialStore
from restore.replay import CandidateReconciliationRunner
from schemas.normalized_span import NormalizedSpan, OperationType, SpanStatus
from storage.errors import (
    TenantOffboardingIdentityMismatchError,
    TenantOffboardingNotFencedError,
    TenantOffboardingNotJournaledError,
)
from storage.postgres.backend import ADR025_TENANT_SCOPED_TABLES, PostgresTelemetryStore
from storage.postgres.incarnation import install_initial_local_incarnation
from storage.postgres.tables import (
    candidate_replayed_revision,
    log_retirement_key_fingerprints,
    normalized_logs,
    reliability_events,
    spans,
)
from storage.postgres.tables import metadata as storage_metadata
from tests.conformance.conftest import AcceptAllEvidenceVerifier, make_event
from tests.conformance.test_lifecycle_authority_store import _cmd, _registered_and_serving
from tests.conformance.test_restore_promotion import _attest_and_promote
from tests.conformance.test_restore_reconciliation import (
    _begin_restore_session,
    _install_marker_for_session,
    _journal_and_acknowledge,
    _seed_candidate_log,
    _target,
)


async def _fence_already_serving(authority_store, deployment_id: str) -> str:
    """Fence a deployment that is already SERVING, returning the
    FENCE_CONFIRM evidence id.

    `_fenced_deployment` registers and brings a FRESH deployment to
    SERVING first, which a just-promoted deployment is already past --
    it is SERVING at the promoted generation, so re-running that path
    fails. Offboarding after a restore has to fence from where promotion
    left it."""
    await authority_store.begin_fencing(deployment_id, _cmd(), operator_fingerprint="op-1")
    confirm = await authority_store.attest_evidence(
        deployment_id,
        _cmd(),
        operator_fingerprint="op-1",
        operation="FENCE_CONFIRM",
        assertions=[EvidenceAssertion(EvidenceAssertionCode.WORKERS_DRAINED, "T-1")],
    )
    await authority_store.confirm_fenced(
        deployment_id,
        _cmd(),
        operator_fingerprint="op-1",
        evidence_ids=[confirm.evidence_id],
    )
    return confirm.evidence_id


async def _fenced_deployment(authority_store, deployment_id: str) -> tuple[str, int]:
    """Returns `(evidence_id, fenced_generation)`."""
    _, generation = await _registered_and_serving(authority_store, deployment_id)
    await authority_store.begin_fencing(deployment_id, _cmd(), operator_fingerprint="op-1")
    confirm_evidence = await authority_store.attest_evidence(
        deployment_id,
        _cmd(),
        operator_fingerprint="op-1",
        operation="FENCE_CONFIRM",
        assertions=[EvidenceAssertion(EvidenceAssertionCode.WORKERS_DRAINED, "T-1")],
    )
    await authority_store.confirm_fenced(
        deployment_id,
        _cmd(),
        operator_fingerprint="op-1",
        evidence_ids=[confirm_evidence.evidence_id],
    )
    return confirm_evidence.evidence_id, generation


async def _install_live_incarnation(engine, deployment_id: str) -> None:
    """Tags `engine` (this test's own LIVE telemetry database) with
    the SAME `incarnation_id` `_registered`/`register_deployment`
    hardcodes at the authority ("incarnation-1") -- standing in for
    the real, out-of-band provisioning step every live telemetry
    database legitimately undergoes once, at first deployment
    (`storage.postgres.incarnation.install_initial_local_incarnation`'s
    own real-world precedent). Independent review (2026-11-26, finding
    1): `offboard_purge_tenant` now requires this marker to exist and
    match before purging anything -- every test exercising a
    legitimate purge must install it first."""
    await install_initial_local_incarnation(
        engine, incarnation_id="incarnation-1", deployment_id=deployment_id
    )


async def _offboard(authority_store, deployment_id: str, tenant_id: str, command_id: str) -> int:
    """Returns the fenced generation the decision was bound to."""
    evidence_id, generation = await _fenced_deployment(authority_store, deployment_id)
    await authority_store.begin_tenant_offboarding(
        deployment_id,
        tenant_id,
        command_id,
        operator_fingerprint="op-1",
        evidence_ids=[evidence_id],
    )
    return generation


class TestOffboardPurgeTenant:
    async def test_purge_requires_a_durable_authority_decision(
        self, engine, lifecycle_engine, store: PostgresTelemetryStore
    ) -> None:
        with pytest.raises(TenantOffboardingNotJournaledError):
            await store.offboard_purge_tenant(
                "tenant-never-offboarded", _cmd(), operator_fingerprint="purge-op"
            )

    async def test_purge_clears_the_full_live_footprint_and_reports_live_purged(
        self, engine, lifecycle_engine, store: PostgresTelemetryStore
    ) -> None:
        authority_store = PostgresLogLifecycleAuthorityStore(
            lifecycle_engine, evidence_verifier=AcceptAllEvidenceVerifier()
        )
        tenant_id = f"tenant-{uuid.uuid4().hex}"
        await _seed_candidate_log(engine, tenant_id=tenant_id, log_id="log-1")
        command_id = _cmd()
        deployment_id = f"dep-{uuid.uuid4().hex}"
        await _offboard(authority_store, deployment_id, tenant_id, command_id)
        await _install_live_incarnation(engine, deployment_id)

        await store.offboard_purge_tenant(tenant_id, command_id, operator_fingerprint="purge-op")

        async with engine.connect() as conn:
            for table in ADR025_TENANT_SCOPED_TABLES:
                row = (
                    await conn.execute(
                        select(table.c.tenant_id).where(table.c.tenant_id == tenant_id).limit(1)
                    )
                ).first()
                assert row is None, f"{table.name} still has a row for {tenant_id!r}"

        receipt = await authority_store.get_tenant_offboarding_receipt(
            tenant_id=tenant_id, command_id=command_id
        )
        assert receipt is not None
        assert receipt.state == "LIVE_PURGED"

    async def test_purge_is_idempotent_and_safely_retryable(
        self, engine, lifecycle_engine, store: PostgresTelemetryStore
    ) -> None:
        """ "Test retries." A second call after a successful first purge
        must be a harmless no-op, not an error."""
        authority_store = PostgresLogLifecycleAuthorityStore(
            lifecycle_engine, evidence_verifier=AcceptAllEvidenceVerifier()
        )
        tenant_id = f"tenant-{uuid.uuid4().hex}"
        await _seed_candidate_log(engine, tenant_id=tenant_id, log_id="log-1")
        command_id = _cmd()
        deployment_id = f"dep-{uuid.uuid4().hex}"
        await _offboard(authority_store, deployment_id, tenant_id, command_id)
        await _install_live_incarnation(engine, deployment_id)

        await store.offboard_purge_tenant(tenant_id, command_id, operator_fingerprint="purge-op")
        # Retry: the authority already recorded LIVE_PURGED; the
        # footprint is already empty. Neither should raise.
        await store.offboard_purge_tenant(tenant_id, command_id, operator_fingerprint="purge-op")

    async def test_purge_without_authority_client_configured_fails_closed(self, engine) -> None:
        unconfigured_store = PostgresTelemetryStore(engine)
        with pytest.raises(TenantOffboardingNotJournaledError):
            await unconfigured_store.offboard_purge_tenant(
                "tenant-a", _cmd(), operator_fingerprint="purge-op"
            )

    async def test_purge_retry_succeeds_after_the_deployment_reopens(
        self, engine, lifecycle_engine, store: PostgresTelemetryStore
    ) -> None:
        """Independent review (2026-11-26, Slice C follow-up finding 2):
        "a completed purge retry fails after reopening. The retry
        requires the original fence even when the authority already has
        a durable LIVE_PURGED receipt." Once LIVE_PURGED is durable, the
        deployment is free to reopen (the ONLY thing `reopen`'s own
        `PENDING_TENANT_OFFBOARD_PURGE` block cares about is whether a
        purge is still *pending* -- not whether one happened in the
        past) -- a retry of the now-completed purge must not require
        that original, now-superseded fence still hold."""
        authority_store = PostgresLogLifecycleAuthorityStore(
            lifecycle_engine, evidence_verifier=AcceptAllEvidenceVerifier()
        )
        tenant_id = f"tenant-{uuid.uuid4().hex}"
        await _seed_candidate_log(engine, tenant_id=tenant_id, log_id="log-1")
        command_id = _cmd()
        deployment_id = f"dep-{uuid.uuid4().hex}"
        generation = await _offboard(authority_store, deployment_id, tenant_id, command_id)
        await _install_live_incarnation(engine, deployment_id)

        first = await store.offboard_purge_tenant(
            tenant_id, command_id, operator_fingerprint="purge-op"
        )
        assert first.state == "LIVE_PURGED"

        # The deployment reopens for everyone else -- legitimate now
        # that the purge is durably complete, not merely pending.
        await authority_store.reopen(
            deployment_id,
            _cmd(),
            operator_fingerprint="op-1",
            expected_fenced_generation=generation,
            readiness_evidence_ids=["ready-1"],
        )
        depl = await authority_store.current_deployment_state(deployment_id)
        assert depl.state == "SERVING"
        assert depl.generation != generation

        # A retry (e.g. the caller never saw the first response) must
        # still succeed, returning the SAME saved receipt, even though
        # the deployment is no longer FENCED at the original generation.
        retry = await store.offboard_purge_tenant(
            tenant_id, command_id, operator_fingerprint="purge-op"
        )
        assert retry.state == "LIVE_PURGED"
        assert retry.deployment_generation == generation


class TestOffboardPurgeDatabaseIdentity:
    """Independent review (2026-11-26, finding 1): "the wrong database
    can report LIVE_PURGED. An empty database from another deployment
    acknowledged the purge while the source still contained the
    tenant's log." `candidate_engine` (a THIRD, independent real
    PostgreSQL container, normally standing in for a restore candidate
    elsewhere in this suite) stands in here for "another deployment's
    own live database" -- empty, and tagged with its OWN, unrelated
    identity."""

    async def test_purge_refuses_a_database_bound_to_a_different_identity(
        self, engine, candidate_engine, lifecycle_engine, store: PostgresTelemetryStore
    ) -> None:
        authority_store = PostgresLogLifecycleAuthorityStore(
            lifecycle_engine, evidence_verifier=AcceptAllEvidenceVerifier()
        )
        tenant_id = f"tenant-{uuid.uuid4().hex}"
        await _seed_candidate_log(engine, tenant_id=tenant_id, log_id="log-1")
        deployment_id = f"dep-{uuid.uuid4().hex}"
        command_id = _cmd()
        await _offboard(authority_store, deployment_id, tenant_id, command_id)
        # The REAL source database, correctly identified.
        await _install_live_incarnation(engine, deployment_id)
        # A completely different, EMPTY database -- another
        # deployment's own live database, tagged with ITS OWN,
        # unrelated identity, never the decision's bound one.
        await install_initial_local_incarnation(
            candidate_engine, incarnation_id="incarnation-unrelated", deployment_id="dep-unrelated"
        )
        wrong_store = PostgresTelemetryStore(candidate_engine, authority_client=authority_store)

        with pytest.raises(TenantOffboardingIdentityMismatchError):
            await wrong_store.offboard_purge_tenant(
                tenant_id, command_id, operator_fingerprint="purge-op"
            )

        # The real source database's data is untouched -- the review's
        # own exact symptom ("the source still contained the tenant's
        # log") must now be prevented, not merely reported after the
        # fact.
        async with engine.connect() as conn:
            row = (
                await conn.execute(
                    select(normalized_logs.c.log_id).where(normalized_logs.c.tenant_id == tenant_id)
                )
            ).first()
        assert row is not None

        # The CORRECTLY-identified database still purges successfully.
        await store.offboard_purge_tenant(tenant_id, command_id, operator_fingerprint="purge-op")
        receipt = await authority_store.get_tenant_offboarding_receipt(
            tenant_id=tenant_id, command_id=command_id
        )
        assert receipt is not None
        assert receipt.state == "LIVE_PURGED"


class TestOffboardPurgeRequiresCurrentFence:
    """Independent review (2026-11-26, finding 2): "the deployment can
    reopen before the purge... require the matching maintenance fence
    when executing it." Defense in depth, mirroring
    `test_lifecycle_authority_store.py`'s own identically-reasoned
    authority-side test: `reopen`'s own pending-purge block should
    make this unreachable through normal operation, so this simulates
    "if that block were ever bypassed" via a direct SQL update."""

    async def test_purge_refuses_if_the_deployment_is_no_longer_fenced(
        self, engine, lifecycle_engine, store: PostgresTelemetryStore
    ) -> None:
        authority_store = PostgresLogLifecycleAuthorityStore(
            lifecycle_engine, evidence_verifier=AcceptAllEvidenceVerifier()
        )
        tenant_id = f"tenant-{uuid.uuid4().hex}"
        await _seed_candidate_log(engine, tenant_id=tenant_id, log_id="log-1")
        deployment_id = f"dep-{uuid.uuid4().hex}"
        command_id = _cmd()
        await _offboard(authority_store, deployment_id, tenant_id, command_id)
        await _install_live_incarnation(engine, deployment_id)

        async with lifecycle_engine.begin() as conn:
            await conn.execute(
                update(deployment_state)
                .where(deployment_state.c.deployment_id == deployment_id)
                .values(state="SERVING")
            )

        with pytest.raises(TenantOffboardingNotFencedError):
            await store.offboard_purge_tenant(
                tenant_id, command_id, operator_fingerprint="purge-op"
            )

        async with engine.connect() as conn:
            row = (
                await conn.execute(
                    select(normalized_logs.c.log_id).where(normalized_logs.c.tenant_id == tenant_id)
                )
            ).first()
        assert row is not None


class TestOffboardingIsolation:
    """ "Isolation from other tenants and unrelated FactLama data.\""""

    async def test_other_tenants_data_in_the_same_tables_is_preserved(
        self, engine, lifecycle_engine, store: PostgresTelemetryStore
    ) -> None:
        authority_store = PostgresLogLifecycleAuthorityStore(
            lifecycle_engine, evidence_verifier=AcceptAllEvidenceVerifier()
        )
        offboarded_tenant = f"tenant-{uuid.uuid4().hex}"
        other_tenant = f"tenant-{uuid.uuid4().hex}"
        await _seed_candidate_log(engine, tenant_id=offboarded_tenant, log_id="log-offboard")
        await _seed_candidate_log(engine, tenant_id=other_tenant, log_id="log-other")
        command_id = _cmd()
        deployment_id = f"dep-{uuid.uuid4().hex}"
        await _offboard(authority_store, deployment_id, offboarded_tenant, command_id)
        await _install_live_incarnation(engine, deployment_id)

        await store.offboard_purge_tenant(
            offboarded_tenant, command_id, operator_fingerprint="purge-op"
        )

        async with engine.connect() as conn:
            remaining = (
                await conn.execute(
                    select(normalized_logs.c.log_id).where(
                        normalized_logs.c.tenant_id == other_tenant
                    )
                )
            ).all()
        assert {row.log_id for row in remaining} == {"log-other"}

    async def test_global_key_fingerprint_registry_is_preserved(
        self, engine, lifecycle_engine, store: PostgresTelemetryStore
    ) -> None:
        """`log_retirement_key_fingerprints` is deliberately excluded
        from `ADR025_TENANT_SCOPED_TABLES` -- "a GLOBAL key registry
        with no tenant_id column, never tenant-scoped data." Offboarding
        one tenant must never remove a key other tenants still need."""
        authority_store = PostgresLogLifecycleAuthorityStore(
            lifecycle_engine, evidence_verifier=AcceptAllEvidenceVerifier()
        )
        tenant_id = f"tenant-{uuid.uuid4().hex}"
        await _seed_candidate_log(engine, tenant_id=tenant_id, log_id="log-1")
        async with engine.begin() as conn:
            await conn.execute(
                insert(log_retirement_key_fingerprints).values(
                    key_id="k1",
                    fingerprint=key_fingerprint(b"k" * 32),
                    first_seen_at=datetime.now(timezone.utc),
                )
            )
        command_id = _cmd()
        deployment_id = f"dep-{uuid.uuid4().hex}"
        await _offboard(authority_store, deployment_id, tenant_id, command_id)
        await _install_live_incarnation(engine, deployment_id)

        await store.offboard_purge_tenant(tenant_id, command_id, operator_fingerprint="purge-op")

        async with engine.connect() as conn:
            row = (
                await conn.execute(
                    select(log_retirement_key_fingerprints.c.key_id).where(
                        log_retirement_key_fingerprints.c.key_id == "k1"
                    )
                )
            ).first()
        assert row is not None

    async def test_unrelated_reliability_events_for_the_same_tenant_id_are_preserved(
        self, engine, lifecycle_engine, store: PostgresTelemetryStore
    ) -> None:
        """ "Does not silently delete Reliability evaluations, traces...
        or shared credentials used by other products" -- even for the
        SAME `tenant_id` being offboarded, a `reliability_events` row
        (ADR-021/022, not part of ADR-025's log footprint at all) must
        survive. `whole-FactLama account erasure requires orchestration
        of those owners; this workflow provides one component
        receipt.\""""
        authority_store = PostgresLogLifecycleAuthorityStore(
            lifecycle_engine, evidence_verifier=AcceptAllEvidenceVerifier()
        )
        tenant_id = f"tenant-{uuid.uuid4().hex}"
        await _seed_candidate_log(engine, tenant_id=tenant_id, log_id="log-1")
        assert await store.record_reliability_event(make_event(tenant_id=tenant_id)) is True
        command_id = _cmd()
        deployment_id = f"dep-{uuid.uuid4().hex}"
        await _offboard(authority_store, deployment_id, tenant_id, command_id)
        await _install_live_incarnation(engine, deployment_id)

        await store.offboard_purge_tenant(tenant_id, command_id, operator_fingerprint="purge-op")

        async with engine.connect() as conn:
            row = (
                await conn.execute(
                    select(reliability_events.c.event_id).where(
                        reliability_events.c.tenant_id == tenant_id
                    )
                )
            ).first()
        assert row is not None

    async def test_unrelated_spans_for_the_same_tenant_id_are_preserved(
        self, engine, lifecycle_engine, store: PostgresTelemetryStore
    ) -> None:
        authority_store = PostgresLogLifecycleAuthorityStore(
            lifecycle_engine, evidence_verifier=AcceptAllEvidenceVerifier()
        )
        tenant_id = f"tenant-{uuid.uuid4().hex}"
        await _seed_candidate_log(engine, tenant_id=tenant_id, log_id="log-1")
        now = datetime.now(timezone.utc).isoformat()
        span = NormalizedSpan(
            mapping_version="factlama-genai-1",
            semconv_version="1.37.0",
            tenant_id=tenant_id,
            project_id=None,
            application_id=None,
            trace_id="0123456789abcdef0123456789abcdef",
            span_id="0123456789abcdef",
            parent_span_id=None,
            operation_type=OperationType.GENERATION,
            started_at=now,
            ended_at=now,
            status=SpanStatus.OK,
        )
        await store.record_normalized_span(span)
        command_id = _cmd()
        deployment_id = f"dep-{uuid.uuid4().hex}"
        await _offboard(authority_store, deployment_id, tenant_id, command_id)
        await _install_live_incarnation(engine, deployment_id)

        await store.offboard_purge_tenant(tenant_id, command_id, operator_fingerprint="purge-op")

        async with engine.connect() as conn:
            row = (
                await conn.execute(select(spans.c.span_id).where(spans.c.tenant_id == tenant_id))
            ).first()
        assert row is not None


class TestOffboardingStaleCredentials:
    """ "Admission never relies solely on cached tenant credentials
    afterward... restored or misconfigured copies of those grants still
    cannot override authority RETIRED state.\""""

    async def test_a_statically_configured_credential_for_an_offboarded_tenant_is_denied(
        self, lifecycle_engine
    ) -> None:
        authority_store = PostgresLogLifecycleAuthorityStore(
            lifecycle_engine, evidence_verifier=AcceptAllEvidenceVerifier()
        )
        tenant_id = f"tenant-{uuid.uuid4().hex}"
        # A credential store that still names this tenant, exactly as if
        # an operator never got around to removing the static config
        # entry -- the EXACT "stale credential" scenario.
        credential_store = TenantCredentialStore.from_json(
            f'{{"stale-key": {{"tenant_id": "{tenant_id}", "project_id": "p1", '
            f'"application_id": "a1"}}}}'
        )
        assert credential_store.authenticate("stale-key") is not None

        await _offboard(authority_store, f"dep-{uuid.uuid4().hex}", tenant_id, _cmd())

        # The credential itself still authenticates (it was never
        # revoked in the static config) -- but admission is a SEPARATE,
        # live check against the authority, which now denies it.
        assert credential_store.authenticate("stale-key") is not None
        assert await authority_store.is_tenant_retired(tenant_id) is True


class TestOffboardingBackupScrub:
    """ "Backups restored later are scrubbed by the terminal tenant
    decision before admission." Full offboarding sets the SAME
    `tenant_state=RETIRED` the restore reconciliation runner already
    reads via `export_tenant_states` -- no new code in `restore/replay.py`
    is needed for this guarantee; this test proves the EXISTING restore
    pathway (Slice B) actually honors a Slice C offboarding decision end
    to end, using a candidate hand-seeded with the offboarded tenant's
    data to stand in for "a backup taken before offboarding.\""""

    async def test_a_restored_backup_containing_the_offboarded_tenant_is_purged(
        self, lifecycle_engine, candidate_engine, candidate_store
    ) -> None:
        tenant_id = f"tenant-{uuid.uuid4().hex}"
        offboard_deployment_id = f"dep-offboard-{uuid.uuid4().hex}"
        offboarding_authority = PostgresLogLifecycleAuthorityStore(
            lifecycle_engine, evidence_verifier=AcceptAllEvidenceVerifier()
        )
        await _offboard(offboarding_authority, offboard_deployment_id, tenant_id, _cmd())
        assert await offboarding_authority.is_tenant_retired(tenant_id) is True

        # A backup taken (or restored) with this tenant's data still in
        # it -- hand-seeded directly onto the candidate, never through
        # the runner itself, exactly like every other restore
        # reconciliation test in this suite.
        await _seed_candidate_log(candidate_engine, tenant_id=tenant_id, log_id="log-in-backup")

        restore_deployment_id = f"dep-restore-{uuid.uuid4().hex}"
        restore_authority, session_id, _ = await _begin_restore_session(
            lifecycle_engine, restore_deployment_id
        )
        await _install_marker_for_session(restore_authority, candidate_engine, session_id)
        runner = CandidateReconciliationRunner(
            restore_authority, candidate_store, candidate_engine, configured_retirement_keys={}
        )
        summary = await runner.reconcile(session_id)

        assert not summary.blocked
        result = next(r for r in summary.tenant_results if r.tenant_id == tenant_id)
        assert result.state == "PURGED"
        async with candidate_engine.connect() as conn:
            remaining = (
                await conn.execute(
                    select(normalized_logs).where(normalized_logs.c.tenant_id == tenant_id)
                )
            ).all()
        assert remaining == []


class TestOffboardingAfterRestorePromotion:
    """Focused independent review (2026-11-28): offboarding a RESTORED
    database reported `LIVE_PURGED` while leaving a tenant's
    `candidate_replayed_revision` row behind -- the table was created one
    change earlier and never added to `ADR025_TENANT_SCOPED_TABLES`, the
    shared inventory both the purge and its verification use.

    The review asked for the promotion-to-offboarding reproduction to be
    kept as a regression test, and for the table to be added. Auditing
    the whole inventory rather than only the named table found a second,
    older omission: `candidate_restore_progress`, missing since Slice B
    created it.
    """

    async def test_promoting_then_offboarding_leaves_no_replay_state(
        self, lifecycle_engine, candidate_engine, candidate_store
    ) -> None:
        """A reconciled, promoted candidate's own replay bookkeeping is
        tenant data and must be purged with the rest of the footprint.

        Reaching that state through a REAL reconcile-and-promote matters:
        `candidate_replayed_revision` and `candidate_restore_progress`
        rows only exist because a restore actually replayed something, so
        a hand-seeded footprint would not have reproduced this.
        """
        tenant_id = f"tenant-{uuid.uuid4().hex}"
        authority_store, session_id, _ = await _begin_restore_session(
            lifecycle_engine, f"dep-{uuid.uuid4().hex}"
        )
        status = await authority_store.get_restore_session(session_id)
        assert status is not None
        await authority_store.enroll_tenant(tenant_id, _cmd(), operator_fingerprint="op-1")
        await authority_store.enroll_retirement_key(
            "k1", _cmd(), operator_fingerprint="op-1", sha256_fingerprint="a" * 64
        )
        await _seed_candidate_log(candidate_engine, tenant_id=tenant_id, log_id="log-replayed")
        await _journal_and_acknowledge(
            authority_store,
            deployment_id=status.deployment_id,
            tenant_id=tenant_id,
            targets=[_target("log-replayed")],
        )
        await _install_marker_for_session(authority_store, candidate_engine, session_id)
        runner = CandidateReconciliationRunner(
            authority_store, candidate_store, candidate_engine, configured_retirement_keys={}
        )
        summary = await runner.reconcile(session_id)
        assert not summary.blocked, summary

        # The replay bookkeeping this defect was about really exists now.
        async with candidate_engine.connect() as conn:
            replayed = (
                await conn.execute(
                    select(candidate_replayed_revision.c.revision).where(
                        candidate_replayed_revision.c.tenant_id == tenant_id
                    )
                )
            ).all()
        assert replayed, "the reconcile must have recorded a replayed revision to purge"

        receipt = await authority_store.finalize_restore(
            status.deployment_id,
            session_id,
            _cmd(),
            operator_fingerprint="op-1",
            candidate_incarnation_id=status.candidate_incarnation_id,
        )
        assert receipt.state == "FINALIZED"
        promoted = await _attest_and_promote(authority_store, status.deployment_id, session_id)
        assert promoted.state == "PROMOTED"

        # The promoted candidate is now the live database; offboard its
        # tenant through the ordinary purge path.
        command_id = _cmd()
        evidence_id = await _fence_already_serving(authority_store, status.deployment_id)
        await authority_store.begin_tenant_offboarding(
            status.deployment_id,
            tenant_id,
            command_id,
            operator_fingerprint="op-1",
            evidence_ids=[evidence_id],
        )
        # No `_install_live_incarnation` here: the candidate already
        # carries the incarnation marker the restore workflow installed,
        # and promotion bound the deployment to exactly that incarnation
        # -- which is the state a real promoted database is in.
        promoted_store = PostgresTelemetryStore(candidate_engine, authority_client=authority_store)
        await promoted_store.offboard_purge_tenant(
            tenant_id, command_id, operator_fingerprint="purge-op"
        )

        # Verified against the tables that ACTUALLY exist, derived from
        # the schema -- deliberately NOT by iterating
        # `ADR025_TENANT_SCOPED_TABLES`.
        #
        # That inventory drives the purge, so checking emptiness through
        # it is a tautology: a table missing from the list is skipped by
        # both the purge and the check, which is exactly how this defect
        # survived. (Confirmed: with the table removed from the
        # inventory, the list-driven version of this assertion still
        # passed.) A verification must not share its input with the
        # thing it verifies.
        async with candidate_engine.connect() as conn:
            for table in sorted(storage_metadata.tables.values(), key=lambda t: t.name):
                if "tenant_id" not in table.c or not table.name.startswith(
                    ("log_", "candidate_", "normalized_log")
                ):
                    continue
                row = (
                    await conn.execute(
                        select(table.c.tenant_id).where(table.c.tenant_id == tenant_id).limit(1)
                    )
                ).first()
                assert row is None, f"{table.name} still has a row for {tenant_id!r}"

        offboarding = await authority_store.get_tenant_offboarding_receipt(
            tenant_id=tenant_id, command_id=command_id
        )
        assert offboarding is not None and offboarding.state == "LIVE_PURGED"

    def test_every_tenant_scoped_adr025_table_is_in_the_shared_inventory(self) -> None:
        """A structural guard, so the next table cannot be forgotten.

        This defect has now happened twice -- `candidate_restore_progress`
        silently and `candidate_replayed_revision` found by review -- and
        the prose note on `ADR025_TENANT_SCOPED_TABLES` asking whoever
        adds a table to update it was not enough. Any ADR-025 log table
        carrying a `tenant_id` is tenant footprint by construction, so
        this asserts the inventory covers all of them rather than relying
        on someone reading a comment.
        """
        listed = {table.name for table in ADR025_TENANT_SCOPED_TABLES}
        expected = {
            table.name
            for table in storage_metadata.tables.values()
            if "tenant_id" in table.c
            and table.name.startswith(("log_", "candidate_", "normalized_log"))
        }
        assert expected - listed == set(), (
            "these ADR-025 tables carry a tenant_id but are absent from "
            f"ADR025_TENANT_SCOPED_TABLES: {sorted(expected - listed)}"
        )
