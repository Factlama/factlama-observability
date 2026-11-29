"""OBS-17 (ADR-025 Phase 1): real-PostgreSQL conformance tests for the
admission gateway -- what the pure-fake-based unit tests in
`tests/test_log_admission.py` cannot cover: a genuine network-level
outage, and the real authority store's enrollment/retirement checks
wired end to end. Route-level/operator-authorization tests against the
authority admin API live in `tests/test_lifecycle_authority_app.py`,
against an in-memory fake store -- mixing a real asyncpg-backed engine
with FastAPI's `TestClient` (which runs the app under its own event
loop) hits asyncpg's own loop-affinity requirement, the same reason this
repo's other route-level tests (`tests/test_collector_ingress.py`)
always use a fake store, never a real database, through `TestClient`.
"""

import asyncio

from testcontainers.community.postgres import PostgresContainer

from lifecycle.postgres.backend import PostgresLogLifecycleAuthorityStore
from lifecycle.postgres.engine import create_authority_engine
from lifecycle.postgres.tables import metadata as lifecycle_metadata
from operations.log_admission import DeploymentAdmissionGate, LocalIncarnation, is_tenant_admitted
from tests.conformance.conftest import AcceptAllEvidenceVerifier


class _FixedLocalIncarnationReader:
    """ADR-025 Phase 3 Slice B: this test's own concern is a real
    AUTHORITY outage, not the incarnation mechanism itself (that is
    `tests/conformance/test_restore_promotion.py`'s job) -- a fixed
    match keeps this test focused. READ-ONLY, matching the independent
    review follow-up (2026-11-25, High)."""

    def __init__(self, incarnation_id: str, deployment_id: str) -> None:
        self._incarnation_id = incarnation_id
        self._deployment_id = deployment_id

    async def read_local_incarnation(self) -> LocalIncarnation:
        return LocalIncarnation(
            incarnation_id=self._incarnation_id, deployment_id=self._deployment_id
        )


class TestDeploymentAdmissionGateRealOutage:
    async def test_fails_closed_against_a_real_authority_outage(self) -> None:
        """Deliberately does NOT use the shared, session-scoped
        `lifecycle_postgres_container`/`authority_store` fixtures: this
        test stops its database outright, which would break every other
        test sharing that session-scoped container. A dedicated,
        function-scoped container is stopped and discarded here instead."""
        # No `with` block: PostgresContainer.stop() already removes the
        # container outright, so letting a context manager's own
        # __exit__ call stop() a second time afterward 404s. Start and
        # stop it exactly once, manually.
        container = PostgresContainer("postgres:16-alpine").start()
        raw = container.get_connection_url()
        _, _, rest = raw.partition("://")
        engine = create_authority_engine(f"postgresql+asyncpg://{rest}")
        async with engine.begin() as conn:
            await conn.run_sync(lifecycle_metadata.create_all)
        # A fresh deployment registers FENCED (independent review
        # finding 2) -- bring it to SERVING via a real, verified reopen
        # before testing admission, so a later `False` is attributable
        # to the outage, not to the deployment simply not being SERVING.
        store = PostgresLogLifecycleAuthorityStore(
            engine, evidence_verifier=AcceptAllEvidenceVerifier()
        )
        await store.register_deployment("dep-1", database_incarnation_id="incarnation-1")
        await store.reopen(
            "dep-1",
            "cmd-bootstrap",
            operator_fingerprint="op-1",
            expected_fenced_generation=1,
            readiness_evidence_ids=["bootstrap-ready"],
        )
        gate = DeploymentAdmissionGate(
            store,
            deployment_id="dep-1",
            expected_generation=2,
            local_incarnation_reader=_FixedLocalIncarnationReader("incarnation-1", "dep-1"),
        )
        assert await gate.is_admitted() is True

        container.stop()
        # No TTL to cross (finding 1 removed the cache entirely) -- the
        # very next call must observe the outage.
        await asyncio.sleep(0.05)
        assert await gate.is_admitted() is False
        await engine.dispose()


class TestIsTenantAdmittedRealStore:
    async def test_unenrolled_tenant_is_not_admitted(
        self, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        """Independent review finding 3: absence of a retirement row is
        not authorization."""
        assert await is_tenant_admitted(authority_store, "tenant-never-enrolled") is False

    async def test_true_after_enrollment_then_false_after_retirement(
        self, authority_store: PostgresLogLifecycleAuthorityStore
    ) -> None:
        await authority_store.enroll_tenant(
            "tenant-a", "cmd-enroll-a", operator_fingerprint="admin-1"
        )
        assert await is_tenant_admitted(authority_store, "tenant-a") is True
        await authority_store.mark_tenant_retired(
            "tenant-a", "cmd-retire-a", operator_fingerprint="admin-1"
        )
        assert await is_tenant_admitted(authority_store, "tenant-a") is False
