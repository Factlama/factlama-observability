"""ADR-025 Phase 3 Slice B, increment 2: real-PostgreSQL conformance for
authority history export (`export_tenant_states`, `export_key_fingerprints`,
`export_retirement_journal`) and restore-session status
(`get_restore_session`). Mirrors `test_restore_contracts.py`'s own
conventions (`_cmd()`, `_fully_fenced_with_real_evidence`, `_current_epoch`).

Scope: this increment is a pure-read extension of increment 1's
contracts -- no candidate reconciliation runner yet (that is the next
increment, the only real consumer of these exports).
"""

import uuid

import pytest

from lifecycle.errors import LifecycleValidationError
from lifecycle.postgres.backend import PostgresLogLifecycleAuthorityStore
from lifecycle.records import EvidenceAssertion, EvidenceAssertionCode, LogRetirementTarget
from tests.conformance.conftest import AcceptAllEvidenceVerifier
from tests.conformance.test_lifecycle_authority_store import _cmd
from tests.conformance.test_restore_contracts import _fully_fenced_with_real_evidence


def _target(
    log_id: str, *, project_id: str = "p1", application_id: str = "a1"
) -> LogRetirementTarget:
    return LogRetirementTarget(
        project_id=project_id,
        application_id=application_id,
        log_id=log_id,
        retirement_key_id="k1",
        retirement_hmac="a" * 64,
    )


class TestGetRestoreSession:
    async def test_unknown_session_returns_none(self, lifecycle_engine) -> None:
        store = PostgresLogLifecycleAuthorityStore(
            lifecycle_engine, evidence_verifier=AcceptAllEvidenceVerifier()
        )
        assert await store.get_restore_session(f"restore_{uuid.uuid4().hex}") is None

    async def test_known_session_returns_its_status(self, lifecycle_engine) -> None:
        store, _ = await _fully_fenced_with_real_evidence(lifecycle_engine, "dep-export-status-1")
        attestation = await store.attest_evidence(
            "dep-export-status-1",
            _cmd(),
            operator_fingerprint="op-1",
            operation="RESTORE_BEGIN",
            assertions=[
                EvidenceAssertion(EvidenceAssertionCode.CANDIDATE_ISOLATED, "T-1"),
                EvidenceAssertion(EvidenceAssertionCode.BACKUP_PROVENANCE_VERIFIED, "T-2"),
            ],
        )
        receipt = await store.begin_restore(
            "dep-export-status-1",
            _cmd(),
            operator_fingerprint="op-1",
            evidence_ids=[attestation.evidence_id],
        )
        status = await store.get_restore_session(receipt.session_id)
        assert status is not None
        assert status.session_id == receipt.session_id
        assert status.candidate_incarnation_id == receipt.candidate_incarnation_id
        assert status.state == "ACTIVE"


class TestExportTenantStates:
    async def test_paginates_across_multiple_pages(self, lifecycle_engine) -> None:
        store = PostgresLogLifecycleAuthorityStore(
            lifecycle_engine, evidence_verifier=AcceptAllEvidenceVerifier()
        )
        tenant_ids = sorted(f"tenant-export-{uuid.uuid4().hex}" for _ in range(5))
        for i, tenant_id in enumerate(tenant_ids):
            if i % 2 == 0:
                await store.enroll_tenant(tenant_id, _cmd(), operator_fingerprint="op-1")
            else:
                await store.mark_tenant_retired(tenant_id, _cmd(), operator_fingerprint="op-1")

        collected: dict[str, str] = {}
        cursor: str | None = None
        pages = 0
        while True:
            page = await store.export_tenant_states(cursor=cursor, limit=2)
            pages += 1
            for record in page.records:
                collected[record.tenant_id] = record.state
            if page.next_cursor is None:
                break
            cursor = page.next_cursor
            assert pages < 50  # guard against an infinite loop on a real bug

        for i, tenant_id in enumerate(tenant_ids):
            expected = "ENROLLED" if i % 2 == 0 else "RETIRED"
            assert collected.get(tenant_id) == expected
        assert pages >= 3  # 5 tenants at limit=2 -> at least 3 pages

    async def test_rejects_non_positive_limit(self, lifecycle_engine) -> None:
        store = PostgresLogLifecycleAuthorityStore(
            lifecycle_engine, evidence_verifier=AcceptAllEvidenceVerifier()
        )
        with pytest.raises(LifecycleValidationError):
            await store.export_tenant_states(cursor=None, limit=0)

    async def test_rejects_a_malformed_cursor(self, lifecycle_engine) -> None:
        store = PostgresLogLifecycleAuthorityStore(
            lifecycle_engine, evidence_verifier=AcceptAllEvidenceVerifier()
        )
        with pytest.raises(LifecycleValidationError):
            await store.export_tenant_states(cursor="not-valid-base64!!", limit=10)

    async def test_current_epoch_reflects_a_concurrent_change(self, lifecycle_engine) -> None:
        store = PostgresLogLifecycleAuthorityStore(
            lifecycle_engine, evidence_verifier=AcceptAllEvidenceVerifier()
        )
        first = await store.export_tenant_states(cursor=None, limit=1000)
        await store.enroll_tenant(f"tenant-{uuid.uuid4().hex}", _cmd(), operator_fingerprint="op-1")
        second = await store.export_tenant_states(cursor=None, limit=1000)
        assert second.current_authority_change_epoch == first.current_authority_change_epoch + 1


class TestExportKeyFingerprints:
    async def test_paginates_across_multiple_pages(self, lifecycle_engine) -> None:
        store = PostgresLogLifecycleAuthorityStore(
            lifecycle_engine, evidence_verifier=AcceptAllEvidenceVerifier()
        )
        key_ids = sorted(f"key-export-{uuid.uuid4().hex}" for _ in range(4))
        for key_id in key_ids:
            await store.enroll_retirement_key(
                key_id, _cmd(), operator_fingerprint="op-1", sha256_fingerprint="a" * 64
            )

        collected: dict[str, str] = {}
        cursor: str | None = None
        while True:
            page = await store.export_key_fingerprints(cursor=cursor, limit=2)
            for record in page.records:
                collected[record.key_id] = record.sha256_fingerprint
            if page.next_cursor is None:
                break
            cursor = page.next_cursor

        for key_id in key_ids:
            assert collected.get(key_id) == "a" * 64


class TestExportRetirementJournal:
    async def test_paginates_a_tenants_journal_contiguously(self, lifecycle_engine) -> None:
        store, _ = await _fully_fenced_with_real_evidence(lifecycle_engine, "dep-export-journal-1")
        tenant_id = f"tenant-{uuid.uuid4().hex}"
        targets = [_target(f"log-{i}") for i in range(5)]
        await store.retire_log_records(
            "dep-export-journal-1",
            tenant_id,
            _cmd(),
            operator_fingerprint="op-1",
            targets=targets,
            reason="DELETE",
        )

        collected: list[int] = []
        cursor: int | None = None
        last_page = None
        while True:
            page = await store.export_retirement_journal(tenant_id, cursor=cursor, limit=2)
            last_page = page
            collected.extend(r.revision for r in page.records)
            if page.next_cursor is None:
                break
            cursor = page.next_cursor

        assert collected == [1, 2, 3, 4, 5]
        assert last_page is not None
        assert last_page.is_final is True
        assert last_page.final_revision == 5

    async def test_a_tenant_with_no_journal_is_trivially_final(self, lifecycle_engine) -> None:
        store = PostgresLogLifecycleAuthorityStore(
            lifecycle_engine, evidence_verifier=AcceptAllEvidenceVerifier()
        )
        page = await store.export_retirement_journal(
            f"tenant-never-retired-{uuid.uuid4().hex}", cursor=None, limit=100
        )
        assert page.records == ()
        assert page.is_final is True
        assert page.final_revision == 0

    async def test_a_partial_page_is_not_final_and_epoch_drift_is_detected(
        self, lifecycle_engine
    ) -> None:
        store, _ = await _fully_fenced_with_real_evidence(lifecycle_engine, "dep-export-journal-2")
        tenant_id = f"tenant-{uuid.uuid4().hex}"
        await store.retire_log_records(
            "dep-export-journal-2",
            tenant_id,
            _cmd(),
            operator_fingerprint="op-1",
            targets=[_target("log-1"), _target("log-2")],
            reason="DELETE",
        )
        first_page = await store.export_retirement_journal(tenant_id, cursor=None, limit=1)
        assert first_page.is_final is False
        assert first_page.next_cursor == 1
        assert first_page.final_revision == 2

        # History moves between export calls -- a real second retirement
        # command lands for this tenant before the runner finishes
        # paging. The next export must reflect the new epoch/final
        # revision, never silently report the stale snapshot as current.
        await store.retire_log_records(
            "dep-export-journal-2",
            tenant_id,
            _cmd(),
            operator_fingerprint="op-1",
            targets=[_target("log-3")],
            reason="DELETE",
        )
        second_page = await store.export_retirement_journal(tenant_id, cursor=1, limit=10)
        assert second_page.is_final is True
        assert second_page.final_revision == 3
        assert (
            second_page.current_authority_change_epoch > first_page.current_authority_change_epoch
        )

    async def test_rejects_non_positive_limit(self, lifecycle_engine) -> None:
        store = PostgresLogLifecycleAuthorityStore(
            lifecycle_engine, evidence_verifier=AcceptAllEvidenceVerifier()
        )
        with pytest.raises(LifecycleValidationError):
            await store.export_retirement_journal("tenant-a", cursor=None, limit=0)
