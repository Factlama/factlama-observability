"""Shared fixtures for OBS-06's storage conformance suite, mirroring
`factlama-reliability/tests/conformance/conftest.py`: "The suite must run
against an actual instance of the chosen database... Mock-only tests do not
establish persistence correctness." `testcontainers` launches a real,
throwaway PostgreSQL via the local Docker daemon for every test function
that requests the `engine`/`store` fixtures below -- a fresh schema per
test, not a shared one, so concurrency scenarios never see cross-test
interference.

Deliberately separate from `tests/` proper (`tests/conformance/`, not a
production module), same rationale as the sibling repo.
"""

from collections.abc import AsyncIterator
from datetime import datetime, timezone

import pytest
import pytest_asyncio
from sqlalchemy.ext.asyncio import AsyncEngine
from testcontainers.community.postgres import PostgresContainer

from lifecycle.postgres.backend import PostgresLogLifecycleAuthorityStore
from lifecycle.postgres.engine import create_authority_engine
from lifecycle.postgres.tables import metadata as lifecycle_metadata
from schemas.normalized_span import NormalizedSpan, OperationType, SpanStatus
from schemas.reliability_event import (
    ClaimSummary,
    OverallVerdict,
    QualificationStatusOrMixed,
    ReliabilityEvent,
    ResultStatus,
    ScoreValue,
    Usage,
)
from storage.postgres.backend import PostgresTelemetryStore
from storage.postgres.engine import create_storage_engine
from storage.postgres.tables import metadata


@pytest.fixture(scope="session")
def postgres_container() -> AsyncIterator[PostgresContainer]:
    with PostgresContainer("postgres:16-alpine") as container:
        yield container


def _asyncpg_url(container: PostgresContainer) -> str:
    # This repo only ever talks to Postgres through asyncpg
    # (storage/postgres/engine.py); testcontainers' own default driver is
    # irrelevant here.
    raw = container.get_connection_url()
    _, _, rest = raw.partition("://")
    return f"postgresql+asyncpg://{rest}"


@pytest_asyncio.fixture
async def engine(postgres_container: PostgresContainer) -> AsyncIterator[AsyncEngine]:
    eng = create_storage_engine(_asyncpg_url(postgres_container))
    async with eng.begin() as conn:
        await conn.run_sync(metadata.drop_all)
        await conn.run_sync(metadata.create_all)
    yield eng
    await eng.dispose()


@pytest_asyncio.fixture
async def store(engine: AsyncEngine, lifecycle_engine: AsyncEngine) -> PostgresTelemetryStore:
    """ADR-025 Phase 3 Slice A, independent review (2026-11-24, findings
    1/2/5): `apply_log_retirements` now requires a real authority
    connection to verify/reconcile against -- every conformance test
    using this fixture gets one wired to the SAME `lifecycle_engine`
    fixture other tests already share, matching what a real production
    `PostgresTelemetryStore` always has (`query.api.bootstrap`). Tests
    with nothing to do with log retirement are unaffected; the
    `lifecycle_postgres_container` session fixture is created once
    regardless, not per-test."""
    return PostgresTelemetryStore(
        engine, authority_client=PostgresLogLifecycleAuthorityStore(lifecycle_engine)
    )


@pytest.fixture(scope="session")
def lifecycle_postgres_container() -> AsyncIterator[PostgresContainer]:
    """OBS-17 (ADR-025 Phase 1): a SECOND, independent real PostgreSQL
    instance for the LogLifecycleAuthority's own control database --
    deliberately separate from `postgres_container` above, the same way
    the authority's own database must be a separate deployment from the
    telemetry database in production."""
    with PostgresContainer("postgres:16-alpine") as container:
        yield container


@pytest_asyncio.fixture
async def lifecycle_engine(
    lifecycle_postgres_container: PostgresContainer,
) -> AsyncIterator[AsyncEngine]:
    eng = create_authority_engine(_asyncpg_url(lifecycle_postgres_container))
    async with eng.begin() as conn:
        await conn.run_sync(lifecycle_metadata.drop_all)
        await conn.run_sync(lifecycle_metadata.create_all)
    yield eng
    await eng.dispose()


@pytest.fixture(scope="session")
def candidate_postgres_container() -> AsyncIterator[PostgresContainer]:
    """ADR-025 Phase 3 Slice B: a THIRD, independent real PostgreSQL
    instance standing in for an isolated restore candidate -- a restored
    backup is physically just another instance of the exact telemetry
    schema, so this reuses `storage/postgres/tables.py`'s own `metadata`
    exactly like `engine`/`store` above, never a dedicated schema."""
    with PostgresContainer("postgres:16-alpine") as container:
        yield container


@pytest_asyncio.fixture
async def candidate_engine(
    candidate_postgres_container: PostgresContainer,
) -> AsyncIterator[AsyncEngine]:
    eng = create_storage_engine(_asyncpg_url(candidate_postgres_container))
    async with eng.begin() as conn:
        await conn.run_sync(metadata.drop_all)
        await conn.run_sync(metadata.create_all)
    yield eng
    await eng.dispose()


@pytest_asyncio.fixture
async def candidate_store(candidate_engine: AsyncEngine) -> PostgresTelemetryStore:
    """No `authority_client` -- the candidate reconciliation runner
    never calls `apply_log_retirements` (the LIVE telemetry database's
    own apply path, gated on a `FENCED` live deployment); it calls the
    candidate-specific `install_retirement_guard_for_candidate`/
    `purge_candidate_tenant_footprint` methods instead, neither of which
    touches an authority client at all."""
    return PostgresTelemetryStore(candidate_engine)


class AcceptAllEvidenceVerifier:
    """Test-only double standing in for a real Phase 2/3 quiescence/
    readiness verifier, which does not exist yet. Approves every
    submission unconditionally -- production code must NEVER default to
    this; see `lifecycle.postgres.backend.AlwaysDenyEvidenceVerifier`,
    the real, fail-closed default. Exercised directly, without this
    override, in `test_lifecycle_authority_store.py`'s own
    `TestEvidenceVerificationDefaultsToDenied`."""

    async def verify(self, *, deployment_id: str, operation: str, evidence_ids: list[str]) -> bool:
        return True


@pytest_asyncio.fixture
async def authority_store(lifecycle_engine: AsyncEngine) -> PostgresLogLifecycleAuthorityStore:
    """Wired with an always-approving evidence verifier so existing
    fencing-completion tests can exercise the full SERVING<->FENCING<->
    FENCED cycle -- the fail-closed PRODUCTION default
    (`AlwaysDenyEvidenceVerifier`) is proven separately, against a
    store constructed WITHOUT this override."""
    return PostgresLogLifecycleAuthorityStore(
        lifecycle_engine, evidence_verifier=AcceptAllEvidenceVerifier()
    )


def make_event(
    event_id: str = "event-1",
    tenant_id: str = "tenant-a",
    evaluation_id: str = "eval-1",
    project_id: str | None = None,
    application_id: str | None = None,
    application_context_version: str | None = None,
    trace_id: str | None = None,
    span_id: str | None = None,
    interaction_id: str | None = None,
    calibration_class: str = "class-1",
    scores: dict[str, ScoreValue] | None = None,
    usage_summary: Usage | None = None,
    occurred_at: str | None = None,
    claim_summary: ClaimSummary | None = None,
) -> ReliabilityEvent:
    return ReliabilityEvent(
        claim_summary=claim_summary,
        event_id=event_id,
        tenant_id=tenant_id,
        evaluation_id=evaluation_id,
        project_id=project_id,
        application_id=application_id,
        **(
            {"application_context_version": application_context_version}
            if application_context_version is not None
            else {}
        ),
        trace_id=trace_id,
        span_id=span_id,
        interaction_id=interaction_id,
        occurred_at=occurred_at or datetime.now(timezone.utc).isoformat(),
        status=ResultStatus.COMPLETED,
        verdict=OverallVerdict.PASS,
        scores=scores or {},
        evaluator_version="0.0.0",
        calibration_class=calibration_class,
        qualification_status=QualificationStatusOrMixed.QUALIFIED,
        usage_summary=usage_summary or Usage(),
    )


def make_span(
    span_id: str = "0123456789abcdef",
    tenant_id: str = "tenant-a",
    trace_id: str = "0123456789abcdef0123456789abcdef",
    parent_span_id: str | None = None,
    project_id: str | None = None,
    application_id: str | None = None,
    operation_type: OperationType = OperationType.GENERATION,
    evaluation_id: str | None = None,
    interaction_id: str | None = None,
    started_at: str | None = None,
    ended_at: str | None = None,
    usage: Usage | None = None,
    status: SpanStatus = SpanStatus.OK,
    provider_id: str | None = None,
    model_id: str | None = None,
    model_version: str | None = None,
    service_namespace: str | None = None,
    service_name: str | None = None,
    environment: str | None = None,
) -> NormalizedSpan:
    now = datetime.now(timezone.utc)
    return NormalizedSpan(
        mapping_version="factlama-genai-1",
        semconv_version="1.37.0",
        tenant_id=tenant_id,
        project_id=project_id,
        application_id=application_id,
        trace_id=trace_id,
        span_id=span_id,
        parent_span_id=parent_span_id,
        operation_type=operation_type,
        started_at=started_at or now.isoformat(),
        ended_at=ended_at or now.isoformat(),
        status=status,
        evaluation_id=evaluation_id,
        interaction_id=interaction_id,
        usage=usage or Usage(),
        provider_id=provider_id,
        model_id=model_id,
        model_version=model_version,
        service_namespace=service_namespace,
        service_name=service_name,
        environment=environment,
    )
