"""ADR-025 Phase 3 Slice B, increment 2: real-PostgreSQL conformance for
`finalize_restore`/`promote_restore` (`lifecycle/postgres/backend.py`)
and the incarnation-proof admission mechanism
(`operations/log_admission.py`, `storage/postgres/incarnation.py`).
Reuses `test_restore_reconciliation.py`'s own helpers/fixtures
(`_begin_restore_session`, `_target`, `_cmd`) and three-container
pattern.

The final test in this module is the real stale-backup drill
(`docs/ADR025_SLICE_B_PLAN.md` §7, item 1): a genuine `pg_dump`/`psql`
restore (via `PostgresContainer.exec`/`copy_from_container`/
`copy_into_container`, never a raw hand-seeded row), proving deleted
content stays unavailable after promotion and that an old worker is
denied both by generation and by the incarnation-proof mechanism.
"""

import asyncio
import base64
import json
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pytest
from sqlalchemy import insert, select, text
from sqlalchemy.engine import make_url
from testcontainers.community.postgres import PostgresContainer

from collector.processing.log_retirement_identity import key_fingerprint
from lifecycle.postgres.tables import authority_operation, tenant_retirement_event
from lifecycle.records import EvidenceAssertion, EvidenceAssertionCode
from operations.log_admission import DeploymentAdmissionGate, LocalIncarnation
from restore.reconciliation_runner import _parse_args, _run
from restore.replay import (
    CandidateReconciliationRunner,
    ReconciliationBlockedError,
    provision_candidate_identity,
)
from storage.errors import StorageUnavailableError
from storage.postgres.engine import SchemaIncompatibleError, check_ready, create_storage_engine
from storage.postgres.engine import close_engine as close_storage_engine
from storage.postgres.incarnation import (
    PostgresDatabaseIncarnationReader,
    install_initial_local_incarnation,
)
from storage.postgres.tables import (
    candidate_identity as candidate_identity_table,
)
from storage.postgres.tables import database_incarnation, log_retired_identities, normalized_logs
from storage.postgres.tables import metadata as storage_metadata
from tests.conformance.conftest import _asyncpg_url
from tests.conformance.test_lifecycle_authority_store import _cmd
from tests.conformance.test_log_ingestion_storage import _make_candidate
from tests.conformance.test_restore_reconciliation import (
    _begin_restore_session,
    _install_marker_for_session,
    _seed_candidate_log,
    _target,
)


async def _insert_pending_tenant_offboard_purge(
    lifecycle_engine, deployment_id: str, tenant_id: str
) -> None:
    """Independent review (2026-11-26, Slice C follow-up finding 1):
    bypasses `begin_tenant_offboarding` entirely -- which requires the
    deployment be `FENCED`, impossible once RECONCILING -- to simulate
    "if `begin_restore`'s own new entry-guard had a bug and let this
    through anyway." Proves `promote_restore`'s own INDEPENDENT recheck
    still refuses on its own, the same defense-in-depth pattern already
    proven for finding 1's identity binding and finding 2's fence
    recheck."""
    now = datetime.now(timezone.utc)
    command_id = _cmd()
    async with lifecycle_engine.begin() as conn:
        await conn.execute(
            insert(tenant_retirement_event).values(
                tenant_id=tenant_id,
                command_id=command_id,
                revision=1,
                decision="OFFBOARD",
                decided_at=now,
                deployment_id=deployment_id,
                database_incarnation_id="incarnation-simulated",
                fenced_generation=1,
            )
        )
        await conn.execute(
            insert(authority_operation).values(
                scope_type="TENANT",
                scope_id=tenant_id,
                command_id=command_id,
                operation="TENANT_OFFBOARD",
                state="DECISION_DURABLE",
                operator_fingerprint="admin-1",
                created_at=now,
                decided_at=now,
            )
        )


class _FixedLocalIncarnationReader:
    """READ-ONLY, matching the independent review follow-up
    (2026-11-25, High)."""

    def __init__(self, incarnation_id: str, deployment_id: str) -> None:
        self._incarnation_id = incarnation_id
        self._deployment_id = deployment_id

    async def read_local_incarnation(self) -> LocalIncarnation:
        return LocalIncarnation(
            incarnation_id=self._incarnation_id, deployment_id=self._deployment_id
        )


async def _reconcile_and_finalize(
    authority_store,
    candidate_store,
    candidate_engine,
    session_id,
    *,
    configured_retirement_keys=None,
):
    await _install_marker_for_session(authority_store, candidate_engine, session_id)
    runner = CandidateReconciliationRunner(
        authority_store,
        candidate_store,
        candidate_engine,
        configured_retirement_keys=configured_retirement_keys or {},
    )
    summary = await runner.reconcile(session_id)
    assert not summary.blocked, summary
    status = await authority_store.get_restore_session(session_id)
    assert status is not None
    receipt = await authority_store.finalize_restore(
        status.deployment_id,
        session_id,
        _cmd(),
        operator_fingerprint="op-1",
        candidate_incarnation_id=status.candidate_incarnation_id,
    )
    return status, receipt


async def _attest_and_promote(authority_store, deployment_id, session_id):
    evidence = await authority_store.attest_evidence(
        deployment_id,
        _cmd(),
        operator_fingerprint="op-1",
        operation="RESTORE_PROMOTE",
        assertions=[
            EvidenceAssertion(EvidenceAssertionCode.OLD_ACCESS_REVOKED, "T-1"),
            EvidenceAssertion(EvidenceAssertionCode.ROUTING_READY, "T-2"),
        ],
    )
    return await authority_store.promote_restore(
        deployment_id,
        session_id,
        _cmd(),
        operator_fingerprint="op-1",
        evidence_ids=[evidence.evidence_id],
    )


class TestFinalizeRestore:
    async def test_finalize_succeeds_once_every_tenant_is_complete(
        self, lifecycle_engine, candidate_engine, candidate_store
    ) -> None:
        tenant_id = f"tenant-{uuid.uuid4().hex}"
        authority_store, session_id, _ = await _begin_restore_session(
            lifecycle_engine, f"dep-{uuid.uuid4().hex}"
        )
        await authority_store.enroll_tenant(tenant_id, _cmd(), operator_fingerprint="op-1")
        _, receipt = await _reconcile_and_finalize(
            authority_store, candidate_store, candidate_engine, session_id
        )
        assert receipt.state == "FINALIZED"
        assert receipt.finalized_epoch is not None

    async def test_finalize_blocks_on_incarnation_mismatch(
        self, lifecycle_engine, candidate_engine, candidate_store
    ) -> None:
        tenant_id = f"tenant-{uuid.uuid4().hex}"
        authority_store, session_id, _ = await _begin_restore_session(
            lifecycle_engine, f"dep-{uuid.uuid4().hex}"
        )
        await authority_store.enroll_tenant(tenant_id, _cmd(), operator_fingerprint="op-1")
        await _install_marker_for_session(authority_store, candidate_engine, session_id)
        runner = CandidateReconciliationRunner(
            authority_store, candidate_store, candidate_engine, configured_retirement_keys={}
        )
        await runner.reconcile(session_id)
        status = await authority_store.get_restore_session(session_id)
        assert status is not None
        with pytest.raises(Exception):  # noqa: B017 -- LifecycleStateError
            await authority_store.finalize_restore(
                status.deployment_id,
                session_id,
                _cmd(),
                operator_fingerprint="op-1",
                candidate_incarnation_id="not-the-real-incarnation",
            )

    async def test_finalize_blocks_when_a_tenant_is_not_yet_complete(
        self, lifecycle_engine, candidate_engine, candidate_store
    ) -> None:
        tenant_id = f"tenant-{uuid.uuid4().hex}"
        deployment_id = f"dep-{uuid.uuid4().hex}"
        authority_store, session_id, _ = await _begin_restore_session(
            lifecycle_engine, deployment_id
        )
        await authority_store.enroll_tenant(tenant_id, _cmd(), operator_fingerprint="op-1")
        # Never ran reconcile() at all -- no restore_tenant_progress row
        # exists for this tenant, so finalize must refuse.
        status = await authority_store.get_restore_session(session_id)
        assert status is not None
        with pytest.raises(Exception):  # noqa: B017 -- LifecycleStateError
            await authority_store.finalize_restore(
                deployment_id,
                session_id,
                _cmd(),
                operator_fingerprint="op-1",
                candidate_incarnation_id=status.candidate_incarnation_id,
            )

    async def test_a_crash_between_reconcile_and_finalize_leaves_a_retryable_session(
        self, lifecycle_engine, candidate_engine, candidate_store
    ) -> None:
        """Regression probe (2026-11-25): a clean `reconcile()` pass
        publishes the durable completion record as its OWN last step,
        strictly before `finalize_restore` is ever called -- simulating
        a CLI crash right after reconcile (never calling finalize at
        all) must leave `restore_session.state == ACTIVE`, and a LATER,
        independent `finalize_restore` call (the operator's retry) must
        still succeed against that same completion record."""
        tenant_id = f"tenant-{uuid.uuid4().hex}"
        deployment_id = f"dep-{uuid.uuid4().hex}"
        authority_store, session_id, _ = await _begin_restore_session(
            lifecycle_engine, deployment_id
        )
        await authority_store.enroll_tenant(tenant_id, _cmd(), operator_fingerprint="op-1")
        await _install_marker_for_session(authority_store, candidate_engine, session_id)
        runner = CandidateReconciliationRunner(
            authority_store, candidate_store, candidate_engine, configured_retirement_keys={}
        )
        summary = await runner.reconcile(session_id)
        assert not summary.blocked, summary

        # Simulated crash: the CLI process died here, before ever
        # calling finalize_restore.
        status = await authority_store.get_restore_session(session_id)
        assert status is not None
        assert status.state == "ACTIVE"

        # The operator reruns the CLI (or just finalize_restore
        # directly) -- the completion record reconcile() already
        # published is still there, so this retry succeeds without
        # needing to replay anything.
        receipt = await authority_store.finalize_restore(
            deployment_id,
            session_id,
            _cmd(),
            operator_fingerprint="op-1",
            candidate_incarnation_id=status.candidate_incarnation_id,
        )
        assert receipt.state == "FINALIZED"

    async def test_replaying_the_same_finalize_command_id_is_idempotent(
        self, lifecycle_engine, candidate_engine, candidate_store
    ) -> None:
        tenant_id = f"tenant-{uuid.uuid4().hex}"
        authority_store, session_id, _ = await _begin_restore_session(
            lifecycle_engine, f"dep-{uuid.uuid4().hex}"
        )
        await authority_store.enroll_tenant(tenant_id, _cmd(), operator_fingerprint="op-1")
        await _install_marker_for_session(authority_store, candidate_engine, session_id)
        runner = CandidateReconciliationRunner(
            authority_store, candidate_store, candidate_engine, configured_retirement_keys={}
        )
        await runner.reconcile(session_id)
        status = await authority_store.get_restore_session(session_id)
        assert status is not None
        command_id = _cmd()
        first = await authority_store.finalize_restore(
            status.deployment_id,
            session_id,
            command_id,
            operator_fingerprint="op-1",
            candidate_incarnation_id=status.candidate_incarnation_id,
        )
        second = await authority_store.finalize_restore(
            status.deployment_id,
            session_id,
            command_id,
            operator_fingerprint="op-1",
            candidate_incarnation_id=status.candidate_incarnation_id,
        )
        assert first.finalized_epoch == second.finalized_epoch


class TestPromoteRestore:
    async def test_promote_binds_generation_and_incarnation(
        self, lifecycle_engine, candidate_engine, candidate_store
    ) -> None:
        tenant_id = f"tenant-{uuid.uuid4().hex}"
        authority_store, session_id, serving_generation = await _begin_restore_session(
            lifecycle_engine, f"dep-{uuid.uuid4().hex}"
        )
        await authority_store.enroll_tenant(tenant_id, _cmd(), operator_fingerprint="op-1")
        status, _ = await _reconcile_and_finalize(
            authority_store, candidate_store, candidate_engine, session_id
        )
        promote_receipt = await _attest_and_promote(
            authority_store, status.deployment_id, session_id
        )
        assert promote_receipt.state == "PROMOTED"
        assert promote_receipt.generation != serving_generation
        assert promote_receipt.database_incarnation_id == status.candidate_incarnation_id

        new_state = await authority_store.current_deployment_state(status.deployment_id)
        assert new_state.state == "SERVING"
        assert new_state.generation == promote_receipt.generation
        assert new_state.database_incarnation_id == status.candidate_incarnation_id

    async def test_promote_blocks_a_session_that_was_never_finalized(
        self, lifecycle_engine, candidate_engine, candidate_store
    ) -> None:
        tenant_id = f"tenant-{uuid.uuid4().hex}"
        authority_store, session_id, _ = await _begin_restore_session(
            lifecycle_engine, f"dep-{uuid.uuid4().hex}"
        )
        await authority_store.enroll_tenant(tenant_id, _cmd(), operator_fingerprint="op-1")
        status = await authority_store.get_restore_session(session_id)
        assert status is not None
        with pytest.raises(Exception):  # noqa: B017 -- LifecycleStateError
            await _attest_and_promote(authority_store, status.deployment_id, session_id)

    async def test_authority_change_between_finalize_and_promote_reverts_to_active(
        self, lifecycle_engine, candidate_engine, candidate_store
    ) -> None:
        """Slice B plan §6: "Recheck under the lifecycle locks that no
        newer relevant decision exists. A mismatch retains RECONCILING
        and requires catch-up." A tenant enrolled AFTER finalize bumps
        the authority's own epoch, so promote must refuse and the
        session must fall back to ACTIVE rather than promote on stale
        verification."""
        tenant_id = f"tenant-{uuid.uuid4().hex}"
        other_tenant_id = f"tenant-{uuid.uuid4().hex}"
        deployment_id = f"dep-{uuid.uuid4().hex}"
        authority_store, session_id, _ = await _begin_restore_session(
            lifecycle_engine, deployment_id
        )
        await authority_store.enroll_tenant(tenant_id, _cmd(), operator_fingerprint="op-1")
        await _reconcile_and_finalize(
            authority_store, candidate_store, candidate_engine, session_id
        )
        # A concurrent, unrelated authority mutation after finalize.
        await authority_store.enroll_tenant(other_tenant_id, _cmd(), operator_fingerprint="op-1")

        with pytest.raises(Exception):  # noqa: B017 -- LifecycleStateError
            await _attest_and_promote(authority_store, deployment_id, session_id)

        refreshed = await authority_store.get_restore_session(session_id)
        assert refreshed is not None
        assert refreshed.state == "ACTIVE"

    async def test_promote_is_blocked_while_a_tenant_has_a_pending_offboard_purge(
        self, lifecycle_engine, candidate_engine, candidate_store
    ) -> None:
        """Independent review (2026-11-26, Slice C follow-up finding 1):
        "recheck at promotion." `begin_restore` itself now refuses to
        enter RECONCILING while a purge is pending for that deployment
        (`test_restore_contracts.py::TestBeginRestoreOffboardingInteraction`),
        so reaching promotion with one already in place requires
        bypassing that entry guard -- simulated here with a direct
        insert, the same "what if the first layer had a bug" technique
        already used to prove `acknowledge_tenant_offboarding_purge`'s
        own independent fence recheck in the prior review round."""
        tenant_id = f"tenant-{uuid.uuid4().hex}"
        pending_tenant_id = f"tenant-{uuid.uuid4().hex}"
        deployment_id = f"dep-{uuid.uuid4().hex}"
        authority_store, session_id, _ = await _begin_restore_session(
            lifecycle_engine, deployment_id
        )
        await authority_store.enroll_tenant(tenant_id, _cmd(), operator_fingerprint="op-1")
        await _reconcile_and_finalize(
            authority_store, candidate_store, candidate_engine, session_id
        )

        await _insert_pending_tenant_offboard_purge(
            lifecycle_engine, deployment_id, pending_tenant_id
        )

        with pytest.raises(Exception):  # noqa: B017 -- LifecycleStateError
            await _attest_and_promote(authority_store, deployment_id, session_id)

        state = await authority_store.current_deployment_state(deployment_id)
        assert state.state == "RECONCILING"


class TestStaleBackupDrill:
    async def test_real_pg_dump_restore_denies_deleted_content_and_old_workers(
        self,
        engine,
        lifecycle_engine,
        candidate_engine,
        candidate_store,
        postgres_container,
        candidate_postgres_container,
        tmp_path: Path,
    ) -> None:
        tenant_id = f"tenant-{uuid.uuid4().hex}"
        deployment_id = f"dep-{uuid.uuid4().hex}"
        log_id = "log-predates-the-dump"

        # Seeds a row on the SOURCE (`engine`) -- `_seed_candidate_log`
        # reused here because a "candidate" is physically just another
        # instance of the exact same telemetry schema `engine` is too;
        # the real `pg_dump` below is what carries this exact row into
        # the candidate, never a direct hand-seed on it.
        await _seed_candidate_log(engine, tenant_id=tenant_id, log_id=log_id)

        authority_store, session_id, serving_generation = await _begin_restore_session(
            lifecycle_engine, deployment_id
        )
        await authority_store.enroll_tenant(tenant_id, _cmd(), operator_fingerprint="op-1")
        await authority_store.enroll_retirement_key(
            "k1", _cmd(), operator_fingerprint="op-1", sha256_fingerprint="a" * 64
        )

        source_url = make_url(postgres_container.get_connection_url())
        candidate_url = make_url(candidate_postgres_container.get_connection_url())
        assert source_url.username is not None and source_url.database is not None
        assert candidate_url.username is not None and candidate_url.database is not None

        dump_path = tmp_path / "dump.sql"
        dump_result = postgres_container.exec(
            [
                "pg_dump",
                "-U",
                source_url.username,
                "-d",
                source_url.database,
                "--data-only",
                "--inserts",
                "-t",
                "normalized_logs",
                "-t",
                "log_content",
                "-t",
                "log_retirement_identity_aliases",
                "-f",
                "/tmp/adr025_drill_dump.sql",
            ]
        )
        assert dump_result.exit_code == 0, dump_result.output
        postgres_container.copy_from_container("/tmp/adr025_drill_dump.sql", dump_path)
        assert dump_path.exists()

        # The backup now contains `log_id` as it existed BEFORE this
        # deletion -- exactly the "backup predates a deletion" scenario.
        drill_command_id = _cmd()
        await authority_store.retire_log_records(
            deployment_id,
            tenant_id,
            drill_command_id,
            operator_fingerprint="op-1",
            targets=[_target(log_id)],
            reason="DELETE",
        )
        # Round 10, findings 2/3: a journaled DELETE is replayable only
        # once the LIVE database confirms applying it; a real operator
        # deletion always has that acknowledgement.
        await authority_store.acknowledge_log_retirement_applied(tenant_id, drill_command_id)

        candidate_postgres_container.copy_into_container(dump_path, "/tmp/adr025_drill_dump.sql")
        restore_result = candidate_postgres_container.exec(
            [
                "psql",
                "-U",
                candidate_url.username,
                "-d",
                candidate_url.database,
                "-v",
                "ON_ERROR_STOP=1",
                "-f",
                "/tmp/adr025_drill_dump.sql",
            ]
        )
        assert restore_result.exit_code == 0, restore_result.output

        # Candidate reconciliation must now find and replay the
        # deletion the backup itself never saw.
        status, _ = await _reconcile_and_finalize(
            authority_store, candidate_store, candidate_engine, session_id
        )
        promote_receipt = await _attest_and_promote(authority_store, deployment_id, session_id)
        assert promote_receipt.state == "PROMOTED"

        async with candidate_engine.connect() as conn:
            row = (
                await conn.execute(
                    select(normalized_logs.c.body_status).where(normalized_logs.c.log_id == log_id)
                )
            ).one()
        assert row.body_status == "DELETED"

        # A resubmission of the identical semantic content must still
        # be rejected after promotion -- the candidate's own
        # `log_retired_identities` guard, the exact row ordinary
        # ingestion checks before accepting a record, is present.
        async with candidate_engine.connect() as conn:
            guard_row = (
                await conn.execute(
                    select(1).where(
                        log_retired_identities.c.tenant_id == tenant_id,
                        log_retired_identities.c.project_id == "p1",
                        log_retired_identities.c.application_id == "a1",
                        log_retired_identities.c.key_id == "k1",
                        log_retired_identities.c.retirement_hmac == "a" * 64,
                    )
                )
            ).first()
        assert guard_row is not None

        # Old worker: correct physical database it was ALWAYS pointed
        # at (the now-superseded original), but a STALE `expected_generation`
        # baked in before promotion -- denied by generation alone.
        old_generation_gate = DeploymentAdmissionGate(
            authority_store,
            deployment_id=deployment_id,
            expected_generation=serving_generation,
            local_incarnation_reader=_FixedLocalIncarnationReader(
                status.candidate_incarnation_id, deployment_id
            ),
        )
        assert await old_generation_gate.is_admitted() is False

        # Old worker: correct NEW generation (e.g. misconfigured to
        # match), but still physically pointed at the ORIGINAL database
        # -- denied by incarnation, "generation alone must not allow
        # the old database to serve." Independent review follow-up
        # (2026-11-25, High): admission is read-only now -- the
        # original database's own marker must be installed through the
        # SAME explicit, controlled provisioning path a real first
        # deployment would use, never self-seeded from a live check.
        await install_initial_local_incarnation(
            engine, incarnation_id="original-incarnation-marker", deployment_id=deployment_id
        )
        old_database_gate = DeploymentAdmissionGate(
            authority_store,
            deployment_id=deployment_id,
            expected_generation=promote_receipt.generation,
            local_incarnation_reader=PostgresDatabaseIncarnationReader(engine),
        )
        assert await old_database_gate.is_admitted() is False

        # A database that was NEVER marked at all -- a fresh, unrelated
        # PostgreSQL instance -- must ALSO be denied even when handed
        # the correct new generation. Read-only admission never
        # installs a marker for it.
        with PostgresContainer("postgres:16-alpine") as unmarked_container:
            unmarked_engine = create_storage_engine(_asyncpg_url(unmarked_container))
            try:
                async with unmarked_engine.begin() as conn:
                    await conn.run_sync(storage_metadata.create_all)
                unmarked_gate = DeploymentAdmissionGate(
                    authority_store,
                    deployment_id=deployment_id,
                    expected_generation=promote_receipt.generation,
                    local_incarnation_reader=PostgresDatabaseIncarnationReader(unmarked_engine),
                )
                assert await unmarked_gate.is_admitted() is False
            finally:
                await close_storage_engine(unmarked_engine)

        # New worker: correct generation, physically pointed at the
        # newly-promoted candidate -- admitted.
        await authority_store.enroll_tenant(tenant_id, _cmd(), operator_fingerprint="op-1")
        new_gate = DeploymentAdmissionGate(
            authority_store,
            deployment_id=deployment_id,
            expected_generation=promote_receipt.generation,
            local_incarnation_reader=PostgresDatabaseIncarnationReader(candidate_engine),
        )
        assert await new_gate.is_admitted() is True


class TestConfiguredKeyProvenance:
    """Regression probes (2026-11-25): `_check_configured_key_provenance`
    checks the ACTUAL runtime key material about to be promoted
    (`CandidateReconciliationRunner.__init__`'s own
    `configured_retirement_keys`) against the authority's registry --
    distinct from, and in addition to, the candidate's own possibly
    backup-inherited local fingerprint table. Missing or mismatched
    configured material blocks the ENTIRE session (never one tenant),
    before a single tenant is even considered."""

    async def test_missing_configured_key_id_blocks_the_whole_session(
        self, lifecycle_engine, candidate_engine, candidate_store
    ) -> None:
        tenant_id = f"tenant-{uuid.uuid4().hex}"
        authority_store, session_id, _ = await _begin_restore_session(
            lifecycle_engine, f"dep-{uuid.uuid4().hex}"
        )
        await authority_store.enroll_tenant(tenant_id, _cmd(), operator_fingerprint="op-1")
        await authority_store.enroll_retirement_key(
            "k1",
            _cmd(),
            operator_fingerprint="op-1",
            sha256_fingerprint=key_fingerprint(b"k" * 32),
        )
        await _install_marker_for_session(authority_store, candidate_engine, session_id)
        runner = CandidateReconciliationRunner(
            authority_store,
            candidate_store,
            candidate_engine,
            # "k2" was never enrolled with the authority at all.
            configured_retirement_keys={"k2": b"z" * 32},
        )
        with pytest.raises(ReconciliationBlockedError):
            await runner.reconcile(session_id)

    async def test_changed_configured_key_material_blocks_the_whole_session(
        self, lifecycle_engine, candidate_engine, candidate_store
    ) -> None:
        tenant_id = f"tenant-{uuid.uuid4().hex}"
        authority_store, session_id, _ = await _begin_restore_session(
            lifecycle_engine, f"dep-{uuid.uuid4().hex}"
        )
        await authority_store.enroll_tenant(tenant_id, _cmd(), operator_fingerprint="op-1")
        await authority_store.enroll_retirement_key(
            "k1",
            _cmd(),
            operator_fingerprint="op-1",
            sha256_fingerprint=key_fingerprint(b"k" * 32),
        )
        await _install_marker_for_session(authority_store, candidate_engine, session_id)
        runner = CandidateReconciliationRunner(
            authority_store,
            candidate_store,
            candidate_engine,
            # Same key_id, DIFFERENT bytes than what the authority
            # enrolled the fingerprint for.
            configured_retirement_keys={"k1": b"different-bytes-here-32-long!!!!"},
        )
        with pytest.raises(ReconciliationBlockedError):
            await runner.reconcile(session_id)


class TestReconciliationRunnerCLI:
    """ADR-025 Phase 3 Slice B, increment 2: the CLI's own orchestration
    (`restore/reconciliation_runner.py::_run`) -- a clean pass now ALSO
    calls `finalize_restore` and tags the candidate with its own
    incarnation marker. Invokes `_run` directly (never a subprocess) --
    the CLI module is a thin wrapper; this proves ITS OWN new wiring,
    not `CandidateReconciliationRunner`'s core logic, already covered
    above and in `test_restore_reconciliation.py`."""

    async def test_a_clean_run_finalizes_and_tags_the_candidate(
        self,
        lifecycle_engine,
        lifecycle_postgres_container,
        candidate_engine,
        candidate_postgres_container,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        tenant_id = f"tenant-{uuid.uuid4().hex}"
        authority_store, session_id, _ = await _begin_restore_session(
            lifecycle_engine, f"dep-{uuid.uuid4().hex}"
        )
        await authority_store.enroll_tenant(tenant_id, _cmd(), operator_fingerprint="op-1")

        # The CLI now requires FACTLAMA_LOG_RETIREMENT_KEYS -- "the SAME
        # key material the promoted collector will itself read" -- and
        # proves it against the authority's own registry, never a
        # backup-inherited fingerprint.
        key_bytes = b"k" * 32
        await authority_store.enroll_retirement_key(
            "k1",
            _cmd(),
            operator_fingerprint="op-1",
            sha256_fingerprint=key_fingerprint(key_bytes),
        )
        monkeypatch.setenv(
            "FACTLAMA_LOG_RETIREMENT_KEYS",
            json.dumps({"k1": base64.b64encode(key_bytes).decode()}),
        )

        # Independent review (2026-11-25, High): the CLI's own identity
        # check is now a pure verification -- it never installs this
        # marker itself. The real restore workflow provisions it
        # out-of-band, immediately after restoring the physical backup,
        # strictly before the CLI ever connects to the candidate.
        status_before_run = await authority_store.get_restore_session(session_id)
        assert status_before_run is not None
        await provision_candidate_identity(
            candidate_engine,
            candidate_incarnation_id=status_before_run.candidate_incarnation_id,
            restore_session_id=session_id,
            deployment_id=status_before_run.deployment_id,
        )

        args = _parse_args(
            [
                "--session-id",
                session_id,
                "--authority-database-url",
                _asyncpg_url(lifecycle_postgres_container),
                "--candidate-database-url",
                _asyncpg_url(candidate_postgres_container),
                "--operator-fingerprint",
                "op-cli-1",
            ]
        )
        exit_code = await _run(args)
        assert exit_code == 0

        status = await authority_store.get_restore_session(session_id)
        assert status is not None
        assert status.state == "FINALIZED"

        async with candidate_engine.connect() as conn:
            row = (
                await conn.execute(
                    select(database_incarnation.c.incarnation_id).where(
                        database_incarnation.c.marker == "CURRENT"
                    )
                )
            ).one()
        assert row.incarnation_id == status.candidate_incarnation_id

    async def test_cli_refuses_a_live_database_pointed_at_as_the_candidate(
        self,
        engine,
        postgres_container,
        lifecycle_engine,
        lifecycle_postgres_container,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Independent review (2026-11-25, High): "the restore CLI can
        relabel the live source database as the candidate ... accepted
        that database and replaced its valid marker with the candidate
        incarnation." Points `--candidate-database-url` at `engine` --
        the plain telemetry fixture used everywhere else in this suite
        to stand in for a live, currently-serving database, carrying
        its OWN real (non-candidate) incarnation marker -- and never
        provisions a `candidate_identity` marker for it at all. The CLI
        must refuse outright, and must leave that real marker
        untouched."""
        deployment_id = f"dep-{uuid.uuid4().hex}"
        authority_store, session_id, _ = await _begin_restore_session(
            lifecycle_engine, deployment_id
        )
        current = await authority_store.current_deployment_state(deployment_id)
        await install_initial_local_incarnation(
            engine, incarnation_id=current.database_incarnation_id, deployment_id=deployment_id
        )
        key_bytes = b"k" * 32
        await authority_store.enroll_retirement_key(
            "k1", _cmd(), operator_fingerprint="op-1", sha256_fingerprint=key_fingerprint(key_bytes)
        )
        monkeypatch.setenv(
            "FACTLAMA_LOG_RETIREMENT_KEYS",
            json.dumps({"k1": base64.b64encode(key_bytes).decode()}),
        )

        args = _parse_args(
            [
                "--session-id",
                session_id,
                "--authority-database-url",
                _asyncpg_url(lifecycle_postgres_container),
                "--candidate-database-url",
                _asyncpg_url(postgres_container),
                "--operator-fingerprint",
                "op-cli-attack",
            ]
        )
        exit_code = await _run(args)
        assert exit_code != 0

        local = await PostgresDatabaseIncarnationReader(engine).read_local_incarnation()
        assert local is not None
        assert local.incarnation_id == current.database_incarnation_id
        async with engine.connect() as conn:
            row = (await conn.execute(select(candidate_identity_table))).first()
        assert row is None


class TestCandidateSchemaCompatibility:
    """Independent review (2026-11-27, round 4, finding 2, High): a
    candidate still carrying the pre-0013 alias constraint reconciled,
    finalized and PROMOTED, after which the Collector reported ready and
    returned 503 for every `/v1/logs` request -- its insert needs a
    unique index that database does not have.

    Reconciliation is the gate, because a blocked pass never calls
    `acknowledge_candidate_reconciliation_complete`, so the session
    cannot be finalized and therefore cannot be promoted."""

    @staticmethod
    async def _degrade_to_0012(candidate_engine) -> None:
        """Put the candidate's alias table back into its pre-0013 /
        pre-0014 shape, the way a backup taken before those migrations
        would arrive."""
        async with candidate_engine.begin() as conn:
            await conn.execute(
                text(
                    "ALTER TABLE log_retirement_identity_aliases "
                    "DROP CONSTRAINT log_retirement_identity_aliases_pkey"
                )
            )
            await conn.execute(
                text(
                    "ALTER TABLE log_retirement_identity_aliases "
                    "ADD CONSTRAINT log_retirement_identity_aliases_pkey "
                    "PRIMARY KEY (log_id, key_id)"
                )
            )
            await conn.execute(
                text("ALTER TABLE log_retirement_identity_aliases DROP COLUMN representation")
            )

    @staticmethod
    async def _migrate_to_head(candidate_engine) -> None:
        """The operator's fix: run the storage migrations. Applied here as
        the DDL migrations 0013/0014 themselves perform, since this
        candidate's schema was created from metadata rather than stamped
        through Alembic."""
        async with candidate_engine.begin() as conn:
            await conn.execute(
                text(
                    "ALTER TABLE log_retirement_identity_aliases "
                    "DROP CONSTRAINT log_retirement_identity_aliases_pkey"
                )
            )
            await conn.execute(
                text(
                    "ALTER TABLE log_retirement_identity_aliases "
                    "ADD CONSTRAINT log_retirement_identity_aliases_pkey "
                    "PRIMARY KEY (log_id, key_id, retirement_hmac)"
                )
            )
            await conn.execute(
                text(
                    "ALTER TABLE log_retirement_identity_aliases "
                    "ADD COLUMN representation VARCHAR(32) NOT NULL DEFAULT 'CURRENT'"
                )
            )

    async def test_an_older_candidate_is_refused_then_works_after_migration(
        self, lifecycle_engine, candidate_engine, candidate_store
    ) -> None:
        tenant_id = f"tenant-{uuid.uuid4().hex}"
        await self._degrade_to_0012(candidate_engine)

        # The failure this gate exists to prevent is real: on this schema
        # the Collector's own insert cannot execute at all.
        with pytest.raises(StorageUnavailableError) as ingestion_failure:
            await candidate_store.commit_log_batch(
                tenant_id=tenant_id,
                digest=f"digest-{uuid.uuid4().hex}",
                candidates=[_make_candidate(tenant_id=tenant_id, log_id="log-pre-migration")],
                pre_rejected={},
            )
        assert ingestion_failure.value is not None

        # ...and readiness must not claim otherwise.
        with pytest.raises(SchemaIncompatibleError) as readiness:
            await check_ready(candidate_engine)
        assert "log_retirement_identity_aliases" in str(readiness.value)

        authority_store, session_id, _ = await _begin_restore_session(
            lifecycle_engine, f"dep-{uuid.uuid4().hex}"
        )
        await authority_store.enroll_tenant(tenant_id, _cmd(), operator_fingerprint="op-1")
        await _install_marker_for_session(authority_store, candidate_engine, session_id)
        runner = CandidateReconciliationRunner(
            authority_store, candidate_store, candidate_engine, configured_retirement_keys={}
        )

        with pytest.raises(ReconciliationBlockedError) as blocked:
            await runner.reconcile(session_id)
        message = str(blocked.value)
        assert "schema" in message
        assert "0013" in message, message

        # Blocked means never acknowledged, so promotion is unreachable:
        # finalize refuses outright.
        status = await authority_store.get_restore_session(session_id)
        assert status is not None
        with pytest.raises(Exception):  # noqa: B017 -- LifecycleStateError
            await authority_store.finalize_restore(
                status.deployment_id,
                session_id,
                _cmd(),
                operator_fingerprint="op-1",
                candidate_incarnation_id=status.candidate_incarnation_id,
            )

        # The operator migrates the candidate and reconciles again --
        # reconciliation is idempotent, so the blocked attempt cost
        # nothing.
        await self._migrate_to_head(candidate_engine)
        await check_ready(candidate_engine)

        summary = await runner.reconcile(session_id)
        assert not summary.blocked, summary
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

        # ...and the promoted database actually accepts log traffic. This
        # is the half the original defect left unproven: promotion
        # "succeeded" onto a database that could not serve a single
        # request.
        result = await candidate_store.commit_log_batch(
            tenant_id=tenant_id,
            digest=f"digest-{uuid.uuid4().hex}",
            candidates=[_make_candidate(tenant_id=tenant_id, log_id="log-post-migration")],
            pre_rejected={},
        )
        assert result.accepted_count == 1, result
        async with candidate_engine.connect() as conn:
            stored = (
                await conn.execute(
                    select(normalized_logs.c.log_id).where(
                        normalized_logs.c.log_id == "log-post-migration"
                    )
                )
            ).first()
        assert stored is not None

    async def test_a_partial_unique_index_must_not_pass_readiness(self, engine) -> None:
        async with engine.begin() as conn:
            await conn.execute(
                text(
                    "ALTER TABLE log_retirement_identity_aliases "
                    "DROP CONSTRAINT log_retirement_identity_aliases_pkey"
                )
            )
            # Exactly the expected columns, but PARTIAL -- PostgreSQL will
            # not use it to arbitrate an unqualified ON CONFLICT.
            await conn.execute(
                text(
                    "CREATE UNIQUE INDEX alias_partial ON log_retirement_identity_aliases "
                    "(log_id, key_id, retirement_hmac) WHERE representation = 'CURRENT'"
                )
            )

        with pytest.raises(SchemaIncompatibleError):
            await check_ready(engine)

    async def test_a_blocked_recheck_must_invalidate_the_previous_completion(
        self, lifecycle_engine, candidate_engine, candidate_store
    ) -> None:
        tenant_id = f"tenant-{uuid.uuid4().hex}"
        authority_store, session_id, _ = await _begin_restore_session(
            lifecycle_engine, f"dep-{uuid.uuid4().hex}"
        )
        await authority_store.enroll_tenant(tenant_id, _cmd(), operator_fingerprint="op-1")
        await _install_marker_for_session(authority_store, candidate_engine, session_id)
        runner = CandidateReconciliationRunner(
            authority_store, candidate_store, candidate_engine, configured_retirement_keys={}
        )
        first = await runner.reconcile(session_id)
        assert not first.blocked

        # The required index disappears after that successful pass.
        async with candidate_engine.begin() as conn:
            await conn.execute(
                text(
                    "ALTER TABLE log_retirement_identity_aliases "
                    "DROP CONSTRAINT log_retirement_identity_aliases_pkey"
                )
            )

        with pytest.raises(ReconciliationBlockedError):
            await runner.reconcile(session_id)

        status = await authority_store.get_restore_session(session_id)
        assert status is not None
        with pytest.raises(Exception):  # noqa: B017 -- LifecycleStateError
            await authority_store.finalize_restore(
                status.deployment_id,
                session_id,
                _cmd(),
                operator_fingerprint="op-1",
                candidate_incarnation_id=status.candidate_incarnation_id,
            )

    async def test_a_deferrable_unique_constraint_must_not_pass_readiness(self, engine) -> None:
        async with engine.begin() as conn:
            await conn.execute(
                text(
                    "ALTER TABLE log_retirement_identity_aliases "
                    "DROP CONSTRAINT log_retirement_identity_aliases_pkey"
                )
            )
            await conn.execute(
                text(
                    "ALTER TABLE log_retirement_identity_aliases "
                    "ADD CONSTRAINT alias_deferrable UNIQUE (log_id, key_id, retirement_hmac) "
                    "DEFERRABLE INITIALLY IMMEDIATE"
                )
            )

        with pytest.raises(SchemaIncompatibleError):
            await check_ready(engine)

    async def test_both_an_immediate_and_a_deferrable_constraint_is_refused(self, engine) -> None:
        """Independent review (2026-11-28, round 7, finding 5, High)
        replaced this test's previous assertion, which was wrong.

        Round 6 asserted that a schema carrying BOTH an immediate and a
        deferrable matching constraint passes readiness, on my reasoning
        that "the immediate one can arbitrate". The reviewer tried it:
        PostgreSQL 16 rejects the real alias insert outright. The check
        no longer predicts what PostgreSQL will accept -- it executes the
        write path's own statement in a rolled-back savepoint and asks."""
        async with engine.begin() as conn:
            await conn.execute(
                text(
                    "ALTER TABLE log_retirement_identity_aliases "
                    "ADD CONSTRAINT alias_deferrable UNIQUE (log_id, key_id, retirement_hmac) "
                    "DEFERRABLE INITIALLY IMMEDIATE"
                )
            )
        with pytest.raises(SchemaIncompatibleError):
            await check_ready(engine)


async def _reconcile_and_finalize_ok(
    authority_store, candidate_store, candidate_engine, session_id
):
    """One clean pass that publishes a completion proof, returning the
    runner so a test can pause its NEXT pass."""
    runner = CandidateReconciliationRunner(
        authority_store, candidate_store, candidate_engine, configured_retirement_keys={}
    )
    await _install_marker_for_session(authority_store, candidate_engine, session_id)
    summary = await runner.reconcile(session_id)
    assert not summary.blocked
    return runner


async def test_finalization_must_refuse_while_a_recheck_is_paused_mid_check(
    lifecycle_engine, candidate_engine, candidate_store, monkeypatch
) -> None:
    """The reviewer's forced pause: a second pass is suspended BEFORE its
    schema check, finalization is attempted on the earlier receipt, and
    only then is the recheck allowed to fail. Registering the attempt up
    front means the old proof is already gone during that window."""
    tenant_id = f"tenant-{uuid.uuid4().hex}"
    authority_store, session_id, _ = await _begin_restore_session(
        lifecycle_engine, f"dep-{uuid.uuid4().hex}"
    )
    await authority_store.enroll_tenant(tenant_id, _cmd(), operator_fingerprint="op-1")
    runner = await _reconcile_and_finalize_ok(
        authority_store, candidate_store, candidate_engine, session_id
    )

    paused = asyncio.Event()
    release = asyncio.Event()
    original = runner._verify_candidate_schema_compatibility

    async def paused_check():
        paused.set()
        await release.wait()
        await original()

    monkeypatch.setattr(runner, "_verify_candidate_schema_compatibility", paused_check)

    # Make the candidate schema regress, so the recheck will genuinely fail.
    async with candidate_engine.begin() as conn:
        await conn.execute(
            text(
                "ALTER TABLE log_retirement_identity_aliases "
                "DROP CONSTRAINT log_retirement_identity_aliases_pkey"
            )
        )

    second = asyncio.create_task(runner.reconcile(session_id))
    await asyncio.wait_for(paused.wait(), timeout=10)

    status = await authority_store.get_restore_session(session_id)
    with pytest.raises(Exception):  # noqa: B017 -- LifecycleStateError
        await authority_store.finalize_restore(
            status.deployment_id,
            session_id,
            _cmd(),
            operator_fingerprint="op-1",
            candidate_incarnation_id=status.candidate_incarnation_id,
        )

    release.set()
    with pytest.raises(Exception):  # noqa: B017 -- ReconciliationBlockedError
        await second


async def test_a_cancelled_runner_leaves_the_old_receipt_invalid(
    lifecycle_engine, candidate_engine, candidate_store, monkeypatch
) -> None:
    """Cancel the runner after the attempt starts. Nothing runs cleanup,
    so only "register before checking" can keep the old proof invalid."""
    tenant_id = f"tenant-{uuid.uuid4().hex}"
    authority_store, session_id, _ = await _begin_restore_session(
        lifecycle_engine, f"dep-{uuid.uuid4().hex}"
    )
    await authority_store.enroll_tenant(tenant_id, _cmd(), operator_fingerprint="op-1")
    runner = await _reconcile_and_finalize_ok(
        authority_store, candidate_store, candidate_engine, session_id
    )

    paused = asyncio.Event()

    async def hang_forever():
        paused.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(runner, "_verify_candidate_schema_compatibility", hang_forever)
    task = asyncio.create_task(runner.reconcile(session_id))
    await asyncio.wait_for(paused.wait(), timeout=10)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    status = await authority_store.get_restore_session(session_id)
    with pytest.raises(Exception):  # noqa: B017 -- LifecycleStateError
        await authority_store.finalize_restore(
            status.deployment_id,
            session_id,
            _cmd(),
            operator_fingerprint="op-1",
            candidate_incarnation_id=status.candidate_incarnation_id,
        )
