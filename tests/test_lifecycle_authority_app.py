"""OBS-17 (ADR-025 Phase 1): route-level tests for the LogLifecycleAuthority
admin API (`lifecycle/authority/app.py`) against an in-memory fake store --
mirrors `tests/test_collector_ingress.py::FakeTelemetryStore`'s own scope
exactly: exercise routing, permission/scope checks and status-code
handling honestly, not Postgres-specific atomicity or evidence-
verification fail-closed behavior (those are
`tests/conformance/test_lifecycle_authority_store.py`'s job, against the
real adapter with no HTTP layer in between). This fake has no
`EvidenceVerifier` concept at all -- it accepts any non-empty evidence
list, which is correct for testing ROUTING, not security.

`TestClient(app)` without a `with` block, the same way
`tests/test_collector_ingress.py` does it: FastAPI's lifespan (which
needs `FACTLAMA_LOG_AUTHORITY_DATABASE_URL` set) never runs.
"""

from collections.abc import Iterator
from dataclasses import replace
from datetime import datetime, timezone

import pytest
from fastapi.testclient import TestClient

from lifecycle.authority.app import app, get_authority_store
from lifecycle.authority.auth import authenticate_operator
from lifecycle.authority.operators import OperatorContext, OperatorPermission
from lifecycle.errors import LifecycleConflictError, LifecycleStateError, LifecycleValidationError
from lifecycle.records import (
    EvidenceAttestationReceipt,
    FencingReceipt,
    KeyEnrollmentReceipt,
    KeyFingerprintExportPage,
    KeyFingerprintExportRecord,
    LogRetirementReceipt,
    RestoreFinalizationReceipt,
    RestorePromotionReceipt,
    RestoreSessionReceipt,
    RestoreSessionStatus,
    RetirementEventExportRecord,
    RetirementJournalExportPage,
    TenantEnrollmentReceipt,
    TenantOffboardingReceipt,
    TenantRetirementReceipt,
    TenantStateExportPage,
    TenantStateExportRecord,
)


class FakeLogLifecycleAuthorityStore:
    """An in-memory `LogLifecycleAuthorityStore` double. Enough of the
    real state machine (SERVING/FENCING/FENCED, idempotent
    `authority_operation` rows, tenant enrollment/retirement) to
    exercise routing honestly -- the real concurrency/locking/evidence-
    verification guarantees are proven against real PostgreSQL in
    `tests/conformance/test_lifecycle_authority_store.py`, not here."""

    def __init__(self) -> None:
        self._deployment_state: dict[str, dict[str, object]] = {}
        self._tenant_state: dict[str, str] = {}  # tenant_id -> "ENROLLED" | "RETIRED"
        self._operations: dict[
            tuple[str, str, str],
            FencingReceipt
            | TenantRetirementReceipt
            | TenantEnrollmentReceipt
            | TenantOffboardingReceipt
            | EvidenceAttestationReceipt
            | LogRetirementReceipt
            | RestoreSessionReceipt
            | RestoreFinalizationReceipt
            | RestorePromotionReceipt
            | KeyEnrollmentReceipt,
        ] = {}
        self._evidence: dict[str, EvidenceAttestationReceipt] = {}
        self._next_revision: dict[str, int] = {}
        self._active_restore_session: dict[str, str] = {}  # deployment_id -> session_id
        self._key_fingerprints: dict[str, str] = {}  # key_id -> sha256_fingerprint
        self._restore_session_counter = 0
        self._restore_sessions: dict[str, RestoreSessionReceipt] = {}  # session_id -> receipt
        # tenant_id -> [{"revision":..., "command_id":..., ...}], test-populated directly.
        self._retirement_journal: dict[str, list[dict]] = {}
        self._authority_change_epoch = 0
        self._tenant_offboarded: dict[str, str] = {}  # tenant_id -> command_id

    async def register_deployment(self, deployment_id: str, *, database_incarnation_id: str):
        # Matches the real backend's contract: a fresh deployment
        # registers FENCED, never SERVING (independent review finding 2).
        self._deployment_state.setdefault(
            deployment_id, {"generation": 1, "revision": 0, "state": "FENCED"}
        )

    async def current_deployment_state(self, deployment_id: str):
        raise NotImplementedError("not exercised by these route tests")

    async def is_tenant_retired(self, tenant_id: str) -> bool:
        return self._tenant_state.get(tenant_id) == "RETIRED"

    async def is_tenant_enrolled(self, tenant_id: str) -> bool:
        return self._tenant_state.get(tenant_id) == "ENROLLED"

    async def get_operation_receipt(self, *, scope_type: str, scope_id: str, command_id: str):
        return self._operations.get((scope_type, scope_id, command_id))

    async def begin_fencing(
        self, deployment_id: str, command_id: str, *, operator_fingerprint: str
    ) -> FencingReceipt:
        key = ("DEPLOYMENT", deployment_id, command_id)
        existing = self._operations.get(key)
        if existing is not None:
            if not isinstance(existing, FencingReceipt) or existing.operation != "FENCE_BEGIN":
                raise LifecycleConflictError("command_id reused for a different operation")
            return existing
        depl = self._deployment_state[deployment_id]
        if depl["state"] != "SERVING":
            raise LifecycleStateError("not SERVING")
        depl["state"] = "FENCING"
        depl["revision"] = int(depl["revision"]) + 1  # type: ignore[arg-type]
        receipt = FencingReceipt(
            deployment_id=deployment_id,
            command_id=command_id,
            operation="FENCE_BEGIN",
            state="DECISION_DURABLE",
            generation=int(depl["generation"]),  # type: ignore[arg-type]
            authority_revision=int(depl["revision"]),  # type: ignore[arg-type]
        )
        self._operations[key] = receipt
        return receipt

    async def confirm_fenced(
        self,
        deployment_id: str,
        command_id: str,
        *,
        operator_fingerprint: str,
        evidence_ids: list[str],
    ) -> FencingReceipt:
        if not evidence_ids:
            raise LifecycleValidationError("evidence_ids required")
        depl = self._deployment_state[deployment_id]
        if depl["state"] != "FENCING":
            raise LifecycleStateError("not FENCING")
        depl["state"] = "FENCED"
        depl["revision"] = int(depl["revision"]) + 1  # type: ignore[arg-type]
        receipt = FencingReceipt(
            deployment_id=deployment_id,
            command_id=command_id,
            operation="FENCE_CONFIRM",
            state="DECISION_DURABLE",
            generation=int(depl["generation"]),  # type: ignore[arg-type]
            authority_revision=int(depl["revision"]),  # type: ignore[arg-type]
        )
        self._operations[("DEPLOYMENT", deployment_id, command_id)] = receipt
        return receipt

    async def reopen(
        self,
        deployment_id: str,
        command_id: str,
        *,
        operator_fingerprint: str,
        expected_fenced_generation: int,
        readiness_evidence_ids: list[str],
    ) -> FencingReceipt:
        if not readiness_evidence_ids:
            raise LifecycleValidationError("readiness_evidence_ids required")
        depl = self._deployment_state[deployment_id]
        if depl["state"] != "FENCED" or depl["generation"] != expected_fenced_generation:
            raise LifecycleStateError("not FENCED at the expected generation")
        depl["state"] = "SERVING"
        depl["generation"] = int(depl["generation"]) + 1  # type: ignore[arg-type]
        depl["revision"] = int(depl["revision"]) + 1  # type: ignore[arg-type]
        receipt = FencingReceipt(
            deployment_id=deployment_id,
            command_id=command_id,
            operation="REOPEN",
            state="DECISION_DURABLE",
            generation=int(depl["generation"]),  # type: ignore[arg-type]
            authority_revision=int(depl["revision"]),  # type: ignore[arg-type]
        )
        self._operations[("DEPLOYMENT", deployment_id, command_id)] = receipt
        return receipt

    async def enroll_tenant(
        self, tenant_id: str, command_id: str, *, operator_fingerprint: str
    ) -> TenantEnrollmentReceipt:
        key = ("TENANT", tenant_id, command_id)
        existing = self._operations.get(key)
        if existing is not None:
            if not isinstance(existing, TenantEnrollmentReceipt):
                raise LifecycleConflictError("command_id reused for a different operation")
            return existing
        if self._tenant_state.get(tenant_id) == "RETIRED":
            raise LifecycleStateError("retired, cannot be re-enrolled")
        self._tenant_state[tenant_id] = "ENROLLED"
        receipt = TenantEnrollmentReceipt(
            tenant_id=tenant_id, command_id=command_id, state="DECISION_DURABLE", enrolled=True
        )
        self._operations[key] = receipt
        return receipt

    async def mark_tenant_retired(
        self, tenant_id: str, command_id: str, *, operator_fingerprint: str
    ) -> TenantRetirementReceipt:
        key = ("TENANT", tenant_id, command_id)
        existing = self._operations.get(key)
        if existing is not None:
            if not isinstance(existing, TenantRetirementReceipt):
                raise LifecycleConflictError("command_id reused for a different operation")
            return existing
        if self._tenant_state.get(tenant_id) == "RETIRED":
            raise LifecycleStateError("already retired")
        self._tenant_state[tenant_id] = "RETIRED"
        receipt = TenantRetirementReceipt(
            tenant_id=tenant_id, command_id=command_id, state="DECISION_DURABLE", retired=True
        )
        self._operations[key] = receipt
        return receipt

    async def begin_tenant_offboarding(
        self,
        deployment_id: str,
        tenant_id: str,
        command_id: str,
        *,
        operator_fingerprint: str,
        evidence_ids: list[str],
    ) -> TenantOffboardingReceipt:
        key = ("TENANT", tenant_id, command_id)
        existing = self._operations.get(key)
        if existing is not None:
            if not isinstance(existing, TenantOffboardingReceipt):
                raise LifecycleConflictError("command_id reused for a different operation")
            return existing
        if not evidence_ids:
            raise LifecycleValidationError("evidence_ids required")
        if len(evidence_ids) != len(set(evidence_ids)) or len(evidence_ids) > 32:
            raise LifecycleValidationError("evidence_ids must be unique and at most 32")
        if tenant_id in self._tenant_offboarded:
            raise LifecycleConflictError("already offboarded")
        depl = self._deployment_state[deployment_id]
        if depl["state"] != "FENCED":
            raise LifecycleStateError("not FENCED")
        self._tenant_state[tenant_id] = "RETIRED"
        self._tenant_offboarded[tenant_id] = command_id
        receipt = TenantOffboardingReceipt(
            tenant_id=tenant_id,
            deployment_id=deployment_id,
            command_id=command_id,
            state="DECISION_DURABLE",
            reported_at=datetime.now(timezone.utc),
            authority_revision=1,
            deployment_generation=int(depl["generation"]),  # type: ignore[arg-type]
            evidence_ids=tuple(evidence_ids),
            database_incarnation_id="fake-incarnation",
        )
        self._operations[key] = receipt
        return receipt

    async def acknowledge_tenant_offboarding_purge(
        self,
        tenant_id: str,
        command_id: str,
        *,
        operator_fingerprint: str,
        database_incarnation_id: str,
        fenced_generation: int,
    ) -> TenantOffboardingReceipt:
        existing = self._operations.get(("TENANT", tenant_id, command_id))
        if existing is None or not isinstance(existing, TenantOffboardingReceipt):
            raise LifecycleStateError("no such TENANT_OFFBOARD command")
        if existing.state == "LIVE_PURGED":
            return existing
        if existing.state != "DECISION_DURABLE":
            raise LifecycleStateError("offboarding decision is not DECISION_DURABLE")
        if (
            existing.database_incarnation_id != database_incarnation_id
            or existing.deployment_generation != fenced_generation
        ):
            raise LifecycleConflictError("incarnation/generation binding mismatch")
        receipt = TenantOffboardingReceipt(
            tenant_id=existing.tenant_id,
            deployment_id=existing.deployment_id,
            command_id=command_id,
            state="LIVE_PURGED",
            reported_at=datetime.now(timezone.utc),
            authority_revision=existing.authority_revision,
            deployment_generation=existing.deployment_generation,
            evidence_ids=existing.evidence_ids,
            database_incarnation_id=database_incarnation_id,
        )
        self._operations[("TENANT", tenant_id, command_id)] = receipt
        return receipt

    async def get_tenant_offboarding_receipt(self, *, tenant_id: str, command_id: str):
        existing = self._operations.get(("TENANT", tenant_id, command_id))
        return existing if isinstance(existing, TenantOffboardingReceipt) else None

    async def attest_evidence(
        self,
        deployment_id: str,
        command_id: str,
        *,
        operator_fingerprint: str,
        operation: str,
        assertions: list,
    ) -> EvidenceAttestationReceipt:
        key = ("DEPLOYMENT", deployment_id, command_id)
        existing = self._operations.get(key)
        if existing is not None:
            if not isinstance(existing, EvidenceAttestationReceipt):
                raise LifecycleConflictError("command_id reused for a different operation")
            return existing
        evidence_id = f"evidence-{len(self._evidence) + 1}"
        receipt = EvidenceAttestationReceipt(
            evidence_id=evidence_id, deployment_id=deployment_id, operation=operation
        )
        self._evidence[evidence_id] = receipt
        self._operations[key] = receipt
        return receipt

    async def retire_log_records(
        self,
        deployment_id: str,
        tenant_id: str,
        command_id: str,
        *,
        operator_fingerprint: str,
        targets: list,
        reason: str,
    ) -> LogRetirementReceipt:
        key = ("TENANT", tenant_id, command_id)
        existing = self._operations.get(key)
        if existing is not None:
            if not isinstance(existing, LogRetirementReceipt):
                raise LifecycleConflictError("command_id reused for a different operation")
            return existing
        depl = self._deployment_state[deployment_id]
        if depl["state"] not in ("FENCED", "RECONCILING"):
            raise LifecycleStateError("not FENCED or RECONCILING")
        start = self._next_revision.get(tenant_id, 1)
        revisions = tuple(range(start, start + len(targets)))
        self._next_revision[tenant_id] = start + len(targets)
        receipt = LogRetirementReceipt(
            tenant_id=tenant_id,
            command_id=command_id,
            state="DECISION_DURABLE",
            reason=reason,
            revisions=revisions,
            deployment_id=deployment_id,
            target_fingerprint="fake-fingerprint",
        )
        self._operations[key] = receipt
        return receipt

    async def get_log_retirement_receipt(self, *, tenant_id: str, command_id: str):
        return self._operations.get(("TENANT", tenant_id, command_id))

    async def acknowledge_log_retirement_applied(self, tenant_id: str, command_id: str) -> None:
        return None

    async def acknowledge_restore_tenant_progress(
        self,
        session_id: str,
        tenant_id: str,
        *,
        candidate_incarnation_id: str,
        through_revision: int,
        completed: bool,
        verified_through_epoch: int,
    ) -> None:
        return None

    async def acknowledge_candidate_reconciliation_complete(
        self, session_id: str, *, candidate_incarnation_id: str, verified_through_epoch: int
    ) -> None:
        return None

    async def begin_restore(
        self,
        deployment_id: str,
        command_id: str,
        *,
        operator_fingerprint: str,
        evidence_ids: list[str],
    ) -> RestoreSessionReceipt:
        key = ("DEPLOYMENT", deployment_id, command_id)
        existing = self._operations.get(key)
        if existing is not None:
            if not isinstance(existing, RestoreSessionReceipt):
                raise LifecycleConflictError("command_id reused for a different operation")
            return existing
        if not evidence_ids:
            raise LifecycleValidationError("evidence_ids required")
        depl = self._deployment_state[deployment_id]
        if depl["state"] != "FENCED":
            raise LifecycleStateError("not FENCED")
        if deployment_id in self._active_restore_session:
            raise LifecycleStateError("an ACTIVE restore session already exists")
        self._restore_session_counter += 1
        session_id = f"restore-{self._restore_session_counter}"
        candidate_incarnation_id = f"candidate-{self._restore_session_counter}"
        self._active_restore_session[deployment_id] = session_id
        receipt = RestoreSessionReceipt(
            session_id=session_id,
            deployment_id=deployment_id,
            candidate_incarnation_id=candidate_incarnation_id,
            source_generation=int(depl["generation"]),  # type: ignore[arg-type]
            state="ACTIVE",
            authority_checkpoint_epoch=self._authority_change_epoch,
            command_id=command_id,
        )
        self._operations[key] = receipt
        self._restore_sessions[session_id] = receipt
        return receipt

    async def get_restore_session(self, session_id: str):
        receipt = self._restore_sessions.get(session_id)
        if receipt is None:
            return None
        return RestoreSessionStatus(
            session_id=receipt.session_id,
            deployment_id=receipt.deployment_id,
            candidate_incarnation_id=receipt.candidate_incarnation_id,
            source_generation=receipt.source_generation,
            state=receipt.state,
            authority_checkpoint_epoch=receipt.authority_checkpoint_epoch,
            began_at="2026-11-25T00:00:00+00:00",
        )

    async def finalize_restore(
        self,
        deployment_id: str,
        session_id: str,
        command_id: str,
        *,
        operator_fingerprint: str,
        candidate_incarnation_id: str,
    ) -> RestoreFinalizationReceipt:
        key = ("DEPLOYMENT", deployment_id, command_id)
        existing = self._operations.get(key)
        if existing is not None:
            if not isinstance(existing, RestoreFinalizationReceipt):
                raise LifecycleConflictError("command_id reused for a different operation")
            return existing
        receipt = self._restore_sessions.get(session_id)
        if receipt is None or receipt.deployment_id != deployment_id or receipt.state != "ACTIVE":
            raise LifecycleStateError("restore session is not ACTIVE")
        if receipt.candidate_incarnation_id != candidate_incarnation_id:
            raise LifecycleStateError("candidate incarnation mismatch")
        self._restore_sessions[session_id] = replace(receipt, state="FINALIZED")
        finalize_receipt = RestoreFinalizationReceipt(
            session_id=session_id,
            deployment_id=deployment_id,
            command_id=command_id,
            state="FINALIZED",
            finalized_epoch=self._authority_change_epoch,
        )
        self._operations[key] = finalize_receipt
        return finalize_receipt

    async def promote_restore(
        self,
        deployment_id: str,
        session_id: str,
        command_id: str,
        *,
        operator_fingerprint: str,
        evidence_ids: list[str],
    ) -> RestorePromotionReceipt:
        key = ("DEPLOYMENT", deployment_id, command_id)
        existing = self._operations.get(key)
        if existing is not None:
            if not isinstance(existing, RestorePromotionReceipt):
                raise LifecycleConflictError("command_id reused for a different operation")
            return existing
        receipt = self._restore_sessions.get(session_id)
        if (
            receipt is None
            or receipt.deployment_id != deployment_id
            or receipt.state != "FINALIZED"
        ):
            raise LifecycleStateError("restore session is not FINALIZED")
        if not evidence_ids:
            raise LifecycleValidationError("evidence_ids required")
        depl = self._deployment_state[deployment_id]
        new_generation = int(depl["generation"]) + 1  # type: ignore[arg-type]
        new_revision = int(depl["revision"]) + 1  # type: ignore[arg-type]
        depl["generation"] = new_generation
        depl["revision"] = new_revision
        depl["state"] = "SERVING"
        self._restore_sessions[session_id] = replace(receipt, state="PROMOTED")
        promote_receipt = RestorePromotionReceipt(
            deployment_id=deployment_id,
            session_id=session_id,
            command_id=command_id,
            state="PROMOTED",
            generation=new_generation,
            authority_revision=new_revision,
            database_incarnation_id=receipt.candidate_incarnation_id,
        )
        self._operations[key] = promote_receipt
        return promote_receipt

    async def export_tenant_states(self, *, cursor: str | None, limit: int):
        tenant_ids = sorted(self._tenant_state)
        start = tenant_ids.index(cursor) + 1 if cursor is not None else 0
        page = tenant_ids[start : start + limit]
        has_more = start + limit < len(tenant_ids)
        return TenantStateExportPage(
            records=tuple(
                TenantStateExportRecord(tenant_id=t, state=self._tenant_state[t]) for t in page
            ),
            next_cursor=page[-1] if has_more and page else None,
            current_authority_change_epoch=self._authority_change_epoch,
        )

    async def export_key_fingerprints(self, *, cursor: str | None, limit: int):
        key_ids = sorted(self._key_fingerprints)
        start = key_ids.index(cursor) + 1 if cursor is not None else 0
        page = key_ids[start : start + limit]
        has_more = start + limit < len(key_ids)
        return KeyFingerprintExportPage(
            records=tuple(
                KeyFingerprintExportRecord(key_id=k, sha256_fingerprint=self._key_fingerprints[k])
                for k in page
            ),
            next_cursor=page[-1] if has_more and page else None,
            current_authority_change_epoch=self._authority_change_epoch,
        )

    async def export_retirement_journal(self, tenant_id: str, *, cursor: int | None, limit: int):
        entries = self._retirement_journal.get(tenant_id, [])
        start_revision = (cursor or 0) + 1
        eligible = [e for e in entries if e["revision"] >= start_revision]
        page = eligible[:limit]
        has_more = len(eligible) > limit
        final_revision = entries[-1]["revision"] if entries else 0
        last_in_page = page[-1]["revision"] if page else (cursor or 0)
        return RetirementJournalExportPage(
            tenant_id=tenant_id,
            records=tuple(RetirementEventExportRecord(**e) for e in page),
            next_cursor=last_in_page if has_more else None,
            is_final=(not has_more) and last_in_page >= final_revision,
            final_revision=final_revision,
            current_authority_change_epoch=self._authority_change_epoch,
        )

    async def enroll_retirement_key(
        self,
        key_id: str,
        command_id: str,
        *,
        operator_fingerprint: str,
        sha256_fingerprint: str,
    ) -> KeyEnrollmentReceipt:
        key = ("KEY", key_id, command_id)
        existing = self._operations.get(key)
        if existing is not None:
            if not isinstance(existing, KeyEnrollmentReceipt):
                raise LifecycleConflictError("command_id reused for a different operation")
            return existing
        stored_fingerprint = self._key_fingerprints.get(key_id)
        if stored_fingerprint is not None and stored_fingerprint != sha256_fingerprint:
            raise LifecycleConflictError("key already enrolled with a different fingerprint")
        self._key_fingerprints[key_id] = sha256_fingerprint
        receipt = KeyEnrollmentReceipt(
            key_id=key_id, command_id=command_id, state="DECISION_DURABLE"
        )
        self._operations[key] = receipt
        return receipt


async def _bootstrap_to_serving(
    store: FakeLogLifecycleAuthorityStore, deployment_id: str = "dep-1"
) -> int:
    """Registration alone only reaches `FENCED` now -- bring it to
    `SERVING` via a (fake, unverified) `reopen`, same as the real
    conformance suite's own `_registered_and_serving` helper."""
    await store.register_deployment(deployment_id, database_incarnation_id="incarnation-1")
    receipt = await store.reopen(
        deployment_id,
        "cmd-bootstrap",
        operator_fingerprint="op-bootstrap",
        expected_fenced_generation=1,
        readiness_evidence_ids=["bootstrap-ready"],
    )
    return receipt.generation


@pytest.fixture
def store() -> FakeLogLifecycleAuthorityStore:
    return FakeLogLifecycleAuthorityStore()


@pytest.fixture
def client(store: FakeLogLifecycleAuthorityStore) -> Iterator[TestClient]:
    app.dependency_overrides[get_authority_store] = lambda: store
    try:
        yield TestClient(app)
    finally:
        app.dependency_overrides.clear()


def _as_operator(context: OperatorContext) -> None:
    app.dependency_overrides[authenticate_operator] = lambda: context


_DEPLOYMENT_LIFECYCLE_OPERATOR = OperatorContext(
    operator_id="op-deploy-lifecycle",
    permissions=frozenset({OperatorPermission.DEPLOYMENT_LIFECYCLE}),
    allowed_deployment_ids=None,
    allowed_tenant_ids=None,
)

_TENANT_ADMIN_OPERATOR = OperatorContext(
    operator_id="op-tenant-admin",
    permissions=frozenset({OperatorPermission.TENANT_ADMIN}),
    allowed_deployment_ids=None,
    allowed_tenant_ids=None,
)

_LOG_RETIREMENT_OPERATOR = OperatorContext(
    operator_id="op-log-retirement",
    permissions=frozenset({OperatorPermission.LOG_RETIREMENT}),
    allowed_deployment_ids=None,
    allowed_tenant_ids=None,
    log_retirement_scopes=frozenset({("tenant-a", "p1", "a1")}),
)

_LOG_RETIREMENT_OPERATOR_WRONG_SCOPE = OperatorContext(
    operator_id="op-log-retirement-wrong-scope",
    permissions=frozenset({OperatorPermission.LOG_RETIREMENT}),
    allowed_deployment_ids=None,
    allowed_tenant_ids=None,
    log_retirement_scopes=frozenset({("tenant-a", "other-project", "other-app")}),
)

_RESTORE_CONTROL_OPERATOR = OperatorContext(
    operator_id="op-restore-control",
    permissions=frozenset({OperatorPermission.RESTORE_CONTROL}),
    allowed_deployment_ids=None,
    allowed_tenant_ids=None,
)


class TestOperatorAuthorization:
    def test_tenant_admin_only_operator_cannot_begin_fencing(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        _as_operator(_TENANT_ADMIN_OPERATOR)
        response = client.post("/admin/deployments/dep-1/fence/begin", json={"command_id": "cmd-1"})
        assert response.status_code == 403

    def test_operator_scoped_to_a_different_deployment_is_forbidden(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        _as_operator(
            OperatorContext(
                operator_id="op-deploy-lifecycle",
                permissions=frozenset({OperatorPermission.DEPLOYMENT_LIFECYCLE}),
                allowed_deployment_ids=frozenset({"dep-other"}),
                allowed_tenant_ids=None,
            )
        )
        response = client.post("/admin/deployments/dep-1/fence/begin", json={"command_id": "cmd-1"})
        assert response.status_code == 403

    async def test_properly_scoped_operator_can_begin_fencing(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        serving_generation = await _bootstrap_to_serving(store)
        _as_operator(_DEPLOYMENT_LIFECYCLE_OPERATOR)
        response = client.post("/admin/deployments/dep-1/fence/begin", json={"command_id": "cmd-1"})
        assert response.status_code == 200
        body = response.json()
        assert body["state"] == "DECISION_DURABLE"
        assert body["generation"] == serving_generation

    async def test_spoofed_operator_fingerprint_in_body_is_ignored(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        """The request schema has no `operator_fingerprint` field at all
        -- a caller attempting to supply one gets it silently stripped
        by pydantic's own schema validation (extra fields are dropped by
        default), never trusted."""
        await _bootstrap_to_serving(store)
        _as_operator(_DEPLOYMENT_LIFECYCLE_OPERATOR)
        response = client.post(
            "/admin/deployments/dep-1/fence/begin",
            json={"command_id": "cmd-1", "operator_fingerprint": "spoofed-identity"},
        )
        assert response.status_code == 200

    def test_tenant_admin_can_enroll_a_tenant(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        _as_operator(_TENANT_ADMIN_OPERATOR)
        response = client.post("/admin/tenants/tenant-a/enroll", json={"command_id": "cmd-enroll"})
        assert response.status_code == 200
        assert response.json()["enrolled"] is True

    def test_deployment_lifecycle_operator_cannot_enroll_a_tenant(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        _as_operator(_DEPLOYMENT_LIFECYCLE_OPERATOR)
        response = client.post("/admin/tenants/tenant-a/enroll", json={"command_id": "cmd-enroll"})
        assert response.status_code == 403

    def test_tenant_admin_can_retire_a_tenant(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        _as_operator(_TENANT_ADMIN_OPERATOR)
        response = client.post("/admin/tenants/tenant-a/retire", json={"command_id": "cmd-retire"})
        assert response.status_code == 200
        assert response.json()["retired"] is True

    def test_deployment_lifecycle_operator_cannot_retire_a_tenant(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        _as_operator(_DEPLOYMENT_LIFECYCLE_OPERATOR)
        response = client.post("/admin/tenants/tenant-a/retire", json={"command_id": "cmd-retire"})
        assert response.status_code == 403

    async def test_reopen_with_wrong_state_returns_409(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        # Bring it to SERVING first -- a SERVING deployment is the wrong
        # state for `reopen`, which requires FENCED.
        await _bootstrap_to_serving(store)
        _as_operator(_DEPLOYMENT_LIFECYCLE_OPERATOR)
        response = client.post(
            "/admin/deployments/dep-1/reopen",
            json={
                "command_id": "cmd-1",
                "expected_fenced_generation": 2,
                "readiness_evidence_ids": ["r-1"],
            },
        )
        assert response.status_code == 409

    async def test_confirm_fenced_with_empty_evidence_returns_400(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        await _bootstrap_to_serving(store)
        await store.begin_fencing("dep-1", "cmd-1", operator_fingerprint="op-deploy-lifecycle")
        _as_operator(_DEPLOYMENT_LIFECYCLE_OPERATOR)
        response = client.post(
            "/admin/deployments/dep-1/fence/confirm",
            json={"command_id": "cmd-2", "evidence_ids": []},
        )
        assert response.status_code == 400


class TestTenantOffboarding:
    """ADR-025 Phase 3 Slice C."""

    async def test_tenant_admin_can_begin_offboarding_a_fenced_deployment(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        await store.register_deployment("dep-1", database_incarnation_id="incarnation-1")
        _as_operator(_TENANT_ADMIN_OPERATOR)
        response = client.post(
            "/admin/tenants/tenant-a/offboard",
            json={
                "command_id": "cmd-offboard",
                "deployment_id": "dep-1",
                "evidence_ids": ["ev-1"],
            },
        )
        assert response.status_code == 200
        body = response.json()
        assert body["state"] == "DECISION_DURABLE"

    async def test_response_conforms_to_the_published_receipt_schema(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        """Independent review (2026-11-26, finding 4): every required
        field present, no disallowed `error_code` key."""
        await store.register_deployment("dep-1", database_incarnation_id="incarnation-1")
        _as_operator(_TENANT_ADMIN_OPERATOR)
        response = client.post(
            "/admin/tenants/tenant-a/offboard",
            json={
                "command_id": "cmd-offboard",
                "deployment_id": "dep-1",
                "evidence_ids": ["ev-1"],
            },
        )
        body = response.json()
        for field in (
            "schema_version",
            "tenant_id",
            "command_id",
            "deployment_id",
            "operation",
            "state",
            "reported_at",
            "authority_revision",
            "deployment_generation",
            "backup_cleanup_pending",
            "evidence_ids",
        ):
            assert field in body, f"missing required field {field!r}"
        assert body["operation"] == "OFFBOARD"
        assert body["backup_cleanup_pending"] is True
        assert body["evidence_ids"] == ["ev-1"]
        assert body["authority_revision"] >= 1
        assert "error_code" not in body
        # Independent review (2026-11-26, Slice C follow-up finding 3):
        # a real PostgreSQL TIMESTAMPTZ round-trips as an aware UTC
        # datetime, whose bare `.isoformat()` renders `+00:00`, not the
        # `Z` suffix `common.schema.json#/$defs/Timestamp`'s pattern
        # requires -- asserted directly here since the bug reproduces
        # for ANY aware datetime, not only a real-Postgres-sourced one.
        assert body["reported_at"].endswith("Z")
        assert "+00:00" not in body["reported_at"]

    async def test_begin_offboarding_rejects_duplicate_evidence_ids(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        """Independent review (2026-11-26, Slice C follow-up finding 3):
        "the real evidence verifier also accepts a repeated evidence
        ID, which is then emitted twice" -- the published receipt
        contract's `evidence_ids` is `uniqueItems: true`."""
        await store.register_deployment("dep-1", database_incarnation_id="incarnation-1")
        _as_operator(_TENANT_ADMIN_OPERATOR)
        response = client.post(
            "/admin/tenants/tenant-a/offboard",
            json={
                "command_id": "cmd-offboard",
                "deployment_id": "dep-1",
                "evidence_ids": ["ev-1", "ev-1"],
            },
        )
        assert response.status_code == 400

    async def test_begin_offboarding_requires_non_empty_evidence(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        await store.register_deployment("dep-1", database_incarnation_id="incarnation-1")
        _as_operator(_TENANT_ADMIN_OPERATOR)
        response = client.post(
            "/admin/tenants/tenant-a/offboard",
            json={"command_id": "cmd-offboard", "deployment_id": "dep-1", "evidence_ids": []},
        )
        assert response.status_code == 400

    async def test_deployment_lifecycle_operator_cannot_begin_offboarding(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        await store.register_deployment("dep-1", database_incarnation_id="incarnation-1")
        _as_operator(_DEPLOYMENT_LIFECYCLE_OPERATOR)
        response = client.post(
            "/admin/tenants/tenant-a/offboard",
            json={
                "command_id": "cmd-offboard",
                "deployment_id": "dep-1",
                "evidence_ids": ["ev-1"],
            },
        )
        assert response.status_code == 403

    async def test_begin_offboarding_on_a_serving_deployment_returns_409(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        await _bootstrap_to_serving(store)
        _as_operator(_TENANT_ADMIN_OPERATOR)
        response = client.post(
            "/admin/tenants/tenant-a/offboard",
            json={
                "command_id": "cmd-offboard",
                "deployment_id": "dep-1",
                "evidence_ids": ["ev-1"],
            },
        )
        assert response.status_code == 409

    async def test_offboarding_the_same_tenant_twice_returns_409(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        """Independent review (2026-11-26, finding 3): a conflicting
        reuse against an already-offboarded tenant is a typed
        conflict, not a raw unavailability error."""
        await store.register_deployment("dep-1", database_incarnation_id="incarnation-1")
        _as_operator(_TENANT_ADMIN_OPERATOR)
        first = client.post(
            "/admin/tenants/tenant-a/offboard",
            json={
                "command_id": "cmd-offboard-1",
                "deployment_id": "dep-1",
                "evidence_ids": ["ev-1"],
            },
        )
        assert first.status_code == 200
        second = client.post(
            "/admin/tenants/tenant-a/offboard",
            json={
                "command_id": "cmd-offboard-2",
                "deployment_id": "dep-1",
                "evidence_ids": ["ev-1"],
            },
        )
        assert second.status_code == 409

    # `acknowledge_tenant_offboarding_purge` has no HTTP route at all
    # (see `lifecycle/authority/app.py`'s own comment at that method's
    # call site) -- it is exercised directly, as a Python method, in
    # `tests/conformance/test_lifecycle_authority_store.py`.


class TestAttestEvidence:
    """ADR-025 Phase 3 Slice A."""

    def test_tenant_admin_cannot_attest_evidence(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        _as_operator(_TENANT_ADMIN_OPERATOR)
        response = client.post(
            "/admin/deployments/dep-1/fence/attest-evidence",
            json={
                "command_id": "cmd-attest-1",
                "operation": "FENCE_CONFIRM",
                "assertions": [
                    {"assertion_code": "WORKERS_DRAINED", "evidence_reference": "TICKET-123"}
                ],
            },
        )
        assert response.status_code == 403

    def test_deployment_lifecycle_operator_can_attest_evidence(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        _as_operator(_DEPLOYMENT_LIFECYCLE_OPERATOR)
        response = client.post(
            "/admin/deployments/dep-1/fence/attest-evidence",
            json={
                "command_id": "cmd-attest-1",
                "operation": "FENCE_CONFIRM",
                "assertions": [
                    {"assertion_code": "WORKERS_DRAINED", "evidence_reference": "TICKET-123"}
                ],
            },
        )
        assert response.status_code == 200
        body = response.json()
        assert body["evidence_id"]
        assert body["operation"] == "FENCE_CONFIRM"

    def test_replaying_the_same_command_id_returns_the_same_evidence_id(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        _as_operator(_DEPLOYMENT_LIFECYCLE_OPERATOR)
        body = {
            "command_id": "cmd-attest-1",
            "operation": "REOPEN",
            "assertions": [
                {"assertion_code": "READINESS_CONFIRMED", "evidence_reference": "TICKET-456"}
            ],
        }
        first = client.post("/admin/deployments/dep-1/fence/attest-evidence", json=body)
        second = client.post("/admin/deployments/dep-1/fence/attest-evidence", json=body)
        assert first.json()["evidence_id"] == second.json()["evidence_id"]

    def test_deployment_lifecycle_operator_cannot_attest_restore_begin_evidence(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        """ADR-025 Phase 3 Slice B: a `RESTORE_BEGIN` attestation requires
        `RESTORE_CONTROL`, not `DEPLOYMENT_LIFECYCLE` -- an operator
        trusted for routine fence/reopen evidence is not automatically
        trusted to attest restore-isolation claims."""
        _as_operator(_DEPLOYMENT_LIFECYCLE_OPERATOR)
        response = client.post(
            "/admin/deployments/dep-1/fence/attest-evidence",
            json={
                "command_id": "cmd-attest-restore-1",
                "operation": "RESTORE_BEGIN",
                "assertions": [
                    {"assertion_code": "CANDIDATE_ISOLATED", "evidence_reference": "TICKET-789"}
                ],
            },
        )
        assert response.status_code == 403

    def test_restore_control_operator_can_attest_restore_begin_evidence(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        _as_operator(_RESTORE_CONTROL_OPERATOR)
        response = client.post(
            "/admin/deployments/dep-1/fence/attest-evidence",
            json={
                "command_id": "cmd-attest-restore-1",
                "operation": "RESTORE_BEGIN",
                "assertions": [
                    {"assertion_code": "CANDIDATE_ISOLATED", "evidence_reference": "TICKET-789"}
                ],
            },
        )
        assert response.status_code == 200
        assert response.json()["operation"] == "RESTORE_BEGIN"


class TestRetireLogRecords:
    """ADR-025 Phase 3 Slice A."""

    def test_log_retirement_operator_can_retire_records(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        store._deployment_state["dep-1"] = {"generation": 1, "revision": 0, "state": "FENCED"}
        _as_operator(_LOG_RETIREMENT_OPERATOR)
        response = client.post(
            "/admin/tenants/tenant-a/log-retirements",
            json={
                "command_id": "cmd-retire-logs-1",
                "deployment_id": "dep-1",
                "reason": "DELETE",
                "targets": [
                    {
                        "project_id": "p1",
                        "application_id": "a1",
                        "log_id": "log-1",
                        "retirement_key_id": "k1",
                        "retirement_hmac": "a" * 64,
                    }
                ],
            },
        )
        assert response.status_code == 200
        body = response.json()
        assert body["state"] == "DECISION_DURABLE"
        assert body["revisions"] == [1]

    def test_tenant_admin_cannot_retire_log_records(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        store._deployment_state["dep-1"] = {"generation": 1, "revision": 0, "state": "FENCED"}
        _as_operator(_TENANT_ADMIN_OPERATOR)
        response = client.post(
            "/admin/tenants/tenant-a/log-retirements",
            json={
                "command_id": "cmd-retire-logs-1",
                "deployment_id": "dep-1",
                "reason": "DELETE",
                "targets": [
                    {
                        "project_id": "p1",
                        "application_id": "a1",
                        "log_id": "log-1",
                        "retirement_key_id": "k1",
                        "retirement_hmac": "a" * 64,
                    }
                ],
            },
        )
        assert response.status_code == 403

    def test_operator_with_a_different_project_application_scope_is_forbidden(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        """Independent review (2026-11-24, unresolved design note): the
        accepted design requires LOG_RETIREMENT scoped to tenant AND
        project/application -- an operator holding the permission but
        granted a DIFFERENT (tenant, project, application) scope must
        still be rejected, even though the tenant-level
        `allowed_tenant_ids` check alone would have passed."""
        store._deployment_state["dep-1"] = {"generation": 1, "revision": 0, "state": "FENCED"}
        _as_operator(_LOG_RETIREMENT_OPERATOR_WRONG_SCOPE)
        response = client.post(
            "/admin/tenants/tenant-a/log-retirements",
            json={
                "command_id": "cmd-retire-logs-1",
                "deployment_id": "dep-1",
                "reason": "DELETE",
                "targets": [
                    {
                        "project_id": "p1",
                        "application_id": "a1",
                        "log_id": "log-1",
                        "retirement_key_id": "k1",
                        "retirement_hmac": "a" * 64,
                    }
                ],
            },
        )
        assert response.status_code == 403

    def test_retiring_while_serving_is_rejected(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        store._deployment_state["dep-1"] = {"generation": 1, "revision": 0, "state": "SERVING"}
        _as_operator(_LOG_RETIREMENT_OPERATOR)
        response = client.post(
            "/admin/tenants/tenant-a/log-retirements",
            json={
                "command_id": "cmd-retire-logs-1",
                "deployment_id": "dep-1",
                "reason": "DELETE",
                "targets": [
                    {
                        "project_id": "p1",
                        "application_id": "a1",
                        "log_id": "log-1",
                        "retirement_key_id": "k1",
                        "retirement_hmac": "a" * 64,
                    }
                ],
            },
        )
        assert response.status_code == 409


class TestBeginRestore:
    """ADR-025 Phase 3 Slice B, increment 1."""

    def test_restore_control_operator_can_begin_restore(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        store._deployment_state["dep-1"] = {"generation": 1, "revision": 0, "state": "FENCED"}
        _as_operator(_RESTORE_CONTROL_OPERATOR)
        response = client.post(
            "/admin/deployments/dep-1/restore/begin",
            json={"command_id": "cmd-restore-1", "evidence_ids": ["ev-1"]},
        )
        assert response.status_code == 200
        body = response.json()
        assert body["state"] == "ACTIVE"
        assert body["candidate_incarnation_id"]
        assert body["session_id"]

    def test_deployment_lifecycle_operator_cannot_begin_restore(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        store._deployment_state["dep-1"] = {"generation": 1, "revision": 0, "state": "FENCED"}
        _as_operator(_DEPLOYMENT_LIFECYCLE_OPERATOR)
        response = client.post(
            "/admin/deployments/dep-1/restore/begin",
            json={"command_id": "cmd-restore-1", "evidence_ids": ["ev-1"]},
        )
        assert response.status_code == 403

    def test_begin_restore_while_serving_is_rejected(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        store._deployment_state["dep-1"] = {"generation": 1, "revision": 0, "state": "SERVING"}
        _as_operator(_RESTORE_CONTROL_OPERATOR)
        response = client.post(
            "/admin/deployments/dep-1/restore/begin",
            json={"command_id": "cmd-restore-1", "evidence_ids": ["ev-1"]},
        )
        assert response.status_code == 409

    def test_begin_restore_with_empty_evidence_returns_400(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        store._deployment_state["dep-1"] = {"generation": 1, "revision": 0, "state": "FENCED"}
        _as_operator(_RESTORE_CONTROL_OPERATOR)
        response = client.post(
            "/admin/deployments/dep-1/restore/begin",
            json={"command_id": "cmd-restore-1", "evidence_ids": []},
        )
        assert response.status_code == 400

    def test_second_active_session_for_the_same_deployment_is_rejected(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        store._deployment_state["dep-1"] = {"generation": 1, "revision": 0, "state": "FENCED"}
        _as_operator(_RESTORE_CONTROL_OPERATOR)
        first = client.post(
            "/admin/deployments/dep-1/restore/begin",
            json={"command_id": "cmd-restore-1", "evidence_ids": ["ev-1"]},
        )
        assert first.status_code == 200
        second = client.post(
            "/admin/deployments/dep-1/restore/begin",
            json={"command_id": "cmd-restore-2", "evidence_ids": ["ev-2"]},
        )
        assert second.status_code == 409

    def test_replaying_the_same_command_id_returns_the_same_session(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        store._deployment_state["dep-1"] = {"generation": 1, "revision": 0, "state": "FENCED"}
        _as_operator(_RESTORE_CONTROL_OPERATOR)
        body = {"command_id": "cmd-restore-1", "evidence_ids": ["ev-1"]}
        first = client.post("/admin/deployments/dep-1/restore/begin", json=body)
        second = client.post("/admin/deployments/dep-1/restore/begin", json=body)
        assert first.json()["session_id"] == second.json()["session_id"]


class TestFinalizeRestore:
    """ADR-025 Phase 3 Slice B, increment 2. Deep completeness/epoch
    checking is real-PostgreSQL territory
    (`tests/conformance/test_restore_promotion.py`); this file proves
    routing, permission scoping, and request/state validation."""

    def test_restore_control_operator_can_finalize_an_active_session(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        store._deployment_state["dep-1"] = {"generation": 1, "revision": 0, "state": "FENCED"}
        _as_operator(_RESTORE_CONTROL_OPERATOR)
        begin = client.post(
            "/admin/deployments/dep-1/restore/begin",
            json={"command_id": "cmd-restore-1", "evidence_ids": ["ev-1"]},
        )
        session_id = begin.json()["session_id"]
        candidate_incarnation_id = begin.json()["candidate_incarnation_id"]
        response = client.post(
            f"/admin/restore/{session_id}/finalize",
            json={
                "command_id": "cmd-finalize-1",
                "candidate_incarnation_id": candidate_incarnation_id,
            },
        )
        assert response.status_code == 200
        assert response.json()["state"] == "FINALIZED"

    def test_deployment_lifecycle_operator_cannot_finalize(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        store._deployment_state["dep-1"] = {"generation": 1, "revision": 0, "state": "FENCED"}
        _as_operator(_RESTORE_CONTROL_OPERATOR)
        begin = client.post(
            "/admin/deployments/dep-1/restore/begin",
            json={"command_id": "cmd-restore-1", "evidence_ids": ["ev-1"]},
        )
        session_id = begin.json()["session_id"]
        _as_operator(_DEPLOYMENT_LIFECYCLE_OPERATOR)
        response = client.post(
            f"/admin/restore/{session_id}/finalize",
            json={"command_id": "cmd-finalize-1", "candidate_incarnation_id": "whatever"},
        )
        assert response.status_code == 403

    def test_finalize_an_unknown_session_is_not_found(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        _as_operator(_RESTORE_CONTROL_OPERATOR)
        response = client.post(
            "/admin/restore/no-such-session/finalize",
            json={"command_id": "cmd-finalize-1", "candidate_incarnation_id": "whatever"},
        )
        assert response.status_code == 404

    def test_finalize_with_the_wrong_incarnation_is_rejected(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        store._deployment_state["dep-1"] = {"generation": 1, "revision": 0, "state": "FENCED"}
        _as_operator(_RESTORE_CONTROL_OPERATOR)
        begin = client.post(
            "/admin/deployments/dep-1/restore/begin",
            json={"command_id": "cmd-restore-1", "evidence_ids": ["ev-1"]},
        )
        session_id = begin.json()["session_id"]
        response = client.post(
            f"/admin/restore/{session_id}/finalize",
            json={"command_id": "cmd-finalize-1", "candidate_incarnation_id": "wrong-incarnation"},
        )
        assert response.status_code == 409

    def test_replaying_the_same_finalize_command_id_is_idempotent(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        store._deployment_state["dep-1"] = {"generation": 1, "revision": 0, "state": "FENCED"}
        _as_operator(_RESTORE_CONTROL_OPERATOR)
        begin = client.post(
            "/admin/deployments/dep-1/restore/begin",
            json={"command_id": "cmd-restore-1", "evidence_ids": ["ev-1"]},
        )
        session_id = begin.json()["session_id"]
        candidate_incarnation_id = begin.json()["candidate_incarnation_id"]
        body = {
            "command_id": "cmd-finalize-1",
            "candidate_incarnation_id": candidate_incarnation_id,
        }
        first = client.post(f"/admin/restore/{session_id}/finalize", json=body)
        second = client.post(f"/admin/restore/{session_id}/finalize", json=body)
        assert first.status_code == 200
        assert second.status_code == 200


class TestPromoteRestore:
    """ADR-025 Phase 3 Slice B, increment 2."""

    def _begin_and_finalize(
        self, client: TestClient, store: "FakeLogLifecycleAuthorityStore"
    ) -> str:
        store._deployment_state["dep-1"] = {"generation": 1, "revision": 0, "state": "FENCED"}
        _as_operator(_RESTORE_CONTROL_OPERATOR)
        begin = client.post(
            "/admin/deployments/dep-1/restore/begin",
            json={"command_id": "cmd-restore-1", "evidence_ids": ["ev-1"]},
        )
        session_id = begin.json()["session_id"]
        candidate_incarnation_id = begin.json()["candidate_incarnation_id"]
        client.post(
            f"/admin/restore/{session_id}/finalize",
            json={
                "command_id": "cmd-finalize-1",
                "candidate_incarnation_id": candidate_incarnation_id,
            },
        )
        return session_id

    def test_restore_control_operator_can_promote_a_finalized_session(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        session_id = self._begin_and_finalize(client, store)
        response = client.post(
            f"/admin/restore/{session_id}/promote",
            json={"command_id": "cmd-promote-1", "evidence_ids": ["ev-promote-1"]},
        )
        assert response.status_code == 200
        body = response.json()
        assert body["state"] == "PROMOTED"
        assert body["generation"] == 2
        assert body["database_incarnation_id"]

    def test_promote_without_evidence_returns_400(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        session_id = self._begin_and_finalize(client, store)
        response = client.post(
            f"/admin/restore/{session_id}/promote",
            json={"command_id": "cmd-promote-1", "evidence_ids": []},
        )
        assert response.status_code == 400

    def test_promoting_a_session_that_was_never_finalized_is_rejected(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        store._deployment_state["dep-1"] = {"generation": 1, "revision": 0, "state": "FENCED"}
        _as_operator(_RESTORE_CONTROL_OPERATOR)
        begin = client.post(
            "/admin/deployments/dep-1/restore/begin",
            json={"command_id": "cmd-restore-1", "evidence_ids": ["ev-1"]},
        )
        session_id = begin.json()["session_id"]
        response = client.post(
            f"/admin/restore/{session_id}/promote",
            json={"command_id": "cmd-promote-1", "evidence_ids": ["ev-promote-1"]},
        )
        assert response.status_code == 409

    def test_deployment_lifecycle_operator_cannot_promote(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        session_id = self._begin_and_finalize(client, store)
        _as_operator(_DEPLOYMENT_LIFECYCLE_OPERATOR)
        response = client.post(
            f"/admin/restore/{session_id}/promote",
            json={"command_id": "cmd-promote-1", "evidence_ids": ["ev-promote-1"]},
        )
        assert response.status_code == 403

    def test_replaying_the_same_promote_command_id_is_idempotent(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        session_id = self._begin_and_finalize(client, store)
        body = {"command_id": "cmd-promote-1", "evidence_ids": ["ev-promote-1"]}
        first = client.post(f"/admin/restore/{session_id}/promote", json=body)
        second = client.post(f"/admin/restore/{session_id}/promote", json=body)
        assert first.status_code == 200
        assert second.status_code == 200
        assert first.json()["generation"] == second.json()["generation"]


class TestEnrollRetirementKey:
    """ADR-025 Phase 3 Slice B, increment 1."""

    def test_restore_control_operator_can_enroll_a_key(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        _as_operator(_RESTORE_CONTROL_OPERATOR)
        response = client.post(
            "/admin/retirement-keys/key-1/enroll",
            json={"command_id": "cmd-enroll-key-1", "sha256_fingerprint": "a" * 64},
        )
        assert response.status_code == 200
        assert response.json()["state"] == "DECISION_DURABLE"

    def test_deployment_lifecycle_operator_cannot_enroll_a_key(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        _as_operator(_DEPLOYMENT_LIFECYCLE_OPERATOR)
        response = client.post(
            "/admin/retirement-keys/key-1/enroll",
            json={"command_id": "cmd-enroll-key-1", "sha256_fingerprint": "a" * 64},
        )
        assert response.status_code == 403

    def test_enrolling_a_different_fingerprint_for_the_same_key_is_rejected(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        _as_operator(_RESTORE_CONTROL_OPERATOR)
        first = client.post(
            "/admin/retirement-keys/key-1/enroll",
            json={"command_id": "cmd-enroll-key-1", "sha256_fingerprint": "a" * 64},
        )
        assert first.status_code == 200
        second = client.post(
            "/admin/retirement-keys/key-1/enroll",
            json={"command_id": "cmd-enroll-key-2", "sha256_fingerprint": "b" * 64},
        )
        assert second.status_code == 409

    def test_replaying_the_same_command_id_and_fingerprint_is_idempotent(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        _as_operator(_RESTORE_CONTROL_OPERATOR)
        body = {"command_id": "cmd-enroll-key-1", "sha256_fingerprint": "a" * 64}
        first = client.post("/admin/retirement-keys/key-1/enroll", json=body)
        second = client.post("/admin/retirement-keys/key-1/enroll", json=body)
        assert first.status_code == 200
        assert second.status_code == 200


class TestGetRestoreSession:
    """ADR-025 Phase 3 Slice B, increment 2."""

    def test_unknown_session_returns_404(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        _as_operator(_RESTORE_CONTROL_OPERATOR)
        response = client.get("/admin/restore/sessions/nonexistent")
        assert response.status_code == 404

    def test_known_session_returns_its_status(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        store._deployment_state["dep-1"] = {"generation": 1, "revision": 0, "state": "FENCED"}
        _as_operator(_RESTORE_CONTROL_OPERATOR)
        begin = client.post(
            "/admin/deployments/dep-1/restore/begin",
            json={"command_id": "cmd-restore-1", "evidence_ids": ["ev-1"]},
        )
        session_id = begin.json()["session_id"]
        response = client.get(f"/admin/restore/sessions/{session_id}")
        assert response.status_code == 200
        assert response.json()["state"] == "ACTIVE"

    def test_deployment_lifecycle_operator_cannot_read_restore_session_status(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        _as_operator(_DEPLOYMENT_LIFECYCLE_OPERATOR)
        response = client.get("/admin/restore/sessions/any")
        assert response.status_code == 403


class TestExportTenantStates:
    """ADR-025 Phase 3 Slice B, increment 2."""

    def test_restore_control_operator_can_export(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        store._tenant_state["tenant-a"] = "ENROLLED"
        store._tenant_state["tenant-b"] = "RETIRED"
        _as_operator(_RESTORE_CONTROL_OPERATOR)
        response = client.get("/admin/restore/export/tenant-states")
        assert response.status_code == 200
        body = response.json()
        assert {r["tenant_id"]: r["state"] for r in body["records"]} == {
            "tenant-a": "ENROLLED",
            "tenant-b": "RETIRED",
        }
        assert body["next_cursor"] is None

    def test_pagination_via_cursor(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        store._tenant_state["tenant-a"] = "ENROLLED"
        store._tenant_state["tenant-b"] = "ENROLLED"
        _as_operator(_RESTORE_CONTROL_OPERATOR)
        first = client.get("/admin/restore/export/tenant-states?limit=1")
        assert first.status_code == 200
        first_body = first.json()
        assert len(first_body["records"]) == 1
        assert first_body["next_cursor"] == "tenant-a"
        second = client.get("/admin/restore/export/tenant-states?limit=1&cursor=tenant-a")
        second_body = second.json()
        assert [r["tenant_id"] for r in second_body["records"]] == ["tenant-b"]
        assert second_body["next_cursor"] is None

    def test_deployment_lifecycle_operator_cannot_export(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        _as_operator(_DEPLOYMENT_LIFECYCLE_OPERATOR)
        response = client.get("/admin/restore/export/tenant-states")
        assert response.status_code == 403


class TestExportKeyFingerprints:
    """ADR-025 Phase 3 Slice B, increment 2."""

    def test_restore_control_operator_can_export(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        store._key_fingerprints["key-a"] = "a" * 64
        _as_operator(_RESTORE_CONTROL_OPERATOR)
        response = client.get("/admin/restore/export/key-fingerprints")
        assert response.status_code == 200
        body = response.json()
        assert body["records"] == [{"key_id": "key-a", "sha256_fingerprint": "a" * 64}]

    def test_deployment_lifecycle_operator_cannot_export(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        _as_operator(_DEPLOYMENT_LIFECYCLE_OPERATOR)
        response = client.get("/admin/restore/export/key-fingerprints")
        assert response.status_code == 403


class TestExportRetirementJournal:
    """ADR-025 Phase 3 Slice B, increment 2."""

    def test_full_journal_is_final(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        store._retirement_journal["tenant-a"] = [
            {
                "revision": 1,
                "command_id": "cmd-1",
                "project_id": "p1",
                "application_id": "a1",
                "log_id": "log-1",
                "retirement_key_id": "k1",
                "retirement_hmac": "a" * 64,
                "reason": "DELETE",
            }
        ]
        _as_operator(_RESTORE_CONTROL_OPERATOR)
        response = client.get("/admin/restore/export/retirement-journal/tenant-a")
        assert response.status_code == 200
        body = response.json()
        assert body["is_final"] is True
        assert body["final_revision"] == 1
        assert len(body["records"]) == 1

    def test_partial_page_is_not_final(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        store._retirement_journal["tenant-a"] = [
            {
                "revision": i,
                "command_id": f"cmd-{i}",
                "project_id": "p1",
                "application_id": "a1",
                "log_id": f"log-{i}",
                "retirement_key_id": "k1",
                "retirement_hmac": "a" * 64,
                "reason": "DELETE",
            }
            for i in (1, 2)
        ]
        _as_operator(_RESTORE_CONTROL_OPERATOR)
        response = client.get("/admin/restore/export/retirement-journal/tenant-a?limit=1")
        assert response.status_code == 200
        body = response.json()
        assert body["is_final"] is False
        assert body["next_cursor"] == 1
        assert body["final_revision"] == 2

    def test_tenant_with_no_journal_is_trivially_final(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        _as_operator(_RESTORE_CONTROL_OPERATOR)
        response = client.get("/admin/restore/export/retirement-journal/tenant-never-retired")
        assert response.status_code == 200
        body = response.json()
        assert body["is_final"] is True
        assert body["records"] == []

    def test_deployment_lifecycle_operator_cannot_export(
        self, client: TestClient, store: FakeLogLifecycleAuthorityStore
    ) -> None:
        _as_operator(_DEPLOYMENT_LIFECYCLE_OPERATOR)
        response = client.get("/admin/restore/export/retirement-journal/tenant-a")
        assert response.status_code == 403
