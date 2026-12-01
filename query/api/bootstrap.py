"""Composition root for the query API process, mirroring
`collector/ingress/bootstrap.py`: the one module in `query/` allowed to
import `storage.postgres` directly. Constructs one `PostgresTelemetryStore`
per process during FastAPI startup, validates it can actually reach the
database before the app accepts traffic, and disposes it on shutdown.
Everything else in `query/api` depends only on `storage.backend.TelemetryStore`
-- `pyproject.toml`'s import-linter contract carries an explicit
`ignore_imports` exception naming this module and no other.

ADR-025 Phase 3 Slice A: ALSO the one module in `query/` allowed to
import `lifecycle.postgres` directly -- constructs the concrete
`PostgresLogLifecycleAuthorityStore` the telemetry store's own
`apply_log_retirements` needs to verify/reconcile against the
LogLifecycleAuthority. ADR-025 Phase 4, independent review (2026-11-25):
the SAME authority client is now ALSO reused to build this process's own
`DeploymentAdmissionGate`, mirroring `collector.ingress.bootstrap`'s own
admission-gate wiring -- query's discovery route is the first (and so
far only) route that needs it.
"""

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI

from lifecycle.postgres.backend import PostgresLogLifecycleAuthorityStore
from lifecycle.postgres.engine import close_engine as close_authority_engine
from lifecycle.postgres.engine import create_authority_engine
from operations.log_admission import DeploymentAdmissionGate
from query.api.settings import get_settings
from storage.postgres.backend import PostgresTelemetryStore
from storage.postgres.engine import (
    StorageConfigurationError,
    check_ready,
    close_engine,
    create_storage_engine,
)
from storage.postgres.incarnation import PostgresDatabaseIncarnationReader

logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    settings = get_settings()
    if settings.database_url is None:
        raise StorageConfigurationError(
            "FACTLAMA_DATABASE_URL must be set to start the query API (OBS-06: "
            "PostgreSQL is a required dependency of the whole service)"
        )
    engine = create_storage_engine(
        settings.database_url,
        command_timeout=settings.db_command_timeout_seconds,
        pool_timeout=settings.db_pool_timeout_seconds,
    )
    # Fail startup explicitly rather than accepting traffic against a
    # database that was never reachable in the first place.
    await check_ready(engine)
    app.state.storage_engine = engine

    # ADR-025 Phase 3 Slice A, independent review (2026-11-24, findings
    # 1/2/5): a SECOND engine against the authority's own, independently
    # administered database -- `apply_log_retirements`'s own required
    # verification/reconciliation dependency, mirroring
    # `collector.ingress.bootstrap`'s own authority-engine wiring for the
    # (unrelated) admission gate. Deliberately OPTIONAL at startup
    # (unlike collector's hard requirement): most of this service's
    # routes have nothing to do with log retirement, so an unconfigured
    # authority database must not fail the WHOLE query API's startup --
    # only `apply_log_retirements` itself fails closed when it is asked
    # to do something that needs this and finds it unset.
    #
    # Independent review follow-up (2026-11-25, High): this engine's
    # readiness is deliberately NEVER probed here, unlike the telemetry
    # engine above -- a configured-but-currently-unreachable authority
    # must not take down the WHOLE query API at startup (or on every
    # later restart while the outage persists). The engine connects
    # lazily; `DeploymentAdmissionGate.is_admitted()` (a live, uncached,
    # per-request check) is what surfaces the outage as a 503 on the
    # one route that needs it, and recovers on its own the moment the
    # authority answers again, with no process restart required.
    authority_client: PostgresLogLifecycleAuthorityStore | None = None
    if settings.log_authority_database_url is not None:
        authority_engine = create_authority_engine(settings.log_authority_database_url)
        app.state.lifecycle_authority_engine = authority_engine
        authority_client = PostgresLogLifecycleAuthorityStore(authority_engine)
        logger.info("log lifecycle authority client configured")
    else:
        app.state.lifecycle_authority_engine = None
        logger.warning(
            "FACTLAMA_LOG_AUTHORITY_DATABASE_URL is not set -- log retirement apply "
            "will fail closed until it is configured"
        )

    # ADR-025 Phase 4, independent review (2026-11-25): the discovery
    # route's own lifecycle admission gate -- reuses the SAME
    # authority_client constructed just above (one authority connection
    # per process, never a second engine), deliberately OPTIONAL at
    # startup for the identical reason that client is: most of this
    # service's routes have nothing to do with ADR-025 at all, so an
    # unconfigured authority database must not fail the WHOLE query
    # API's startup -- only `query.api.app.enforce_log_lifecycle_admission`
    # itself fails closed, per-request, when it is asked to gate a
    # route and finds this unset.
    app.state.lifecycle_reader = authority_client
    app.state.admission_gate = (
        DeploymentAdmissionGate(
            authority_client,
            deployment_id=settings.log_authority_deployment_id,
            expected_generation=settings.log_authority_expected_generation,
            local_incarnation_reader=PostgresDatabaseIncarnationReader(engine),
        )
        if authority_client is not None
        else None
    )

    # ADR-025 Phase 4 item 3: the RETAINED content keys the authorized
    # read and search routes need in order to decrypt a body at all.
    #
    # This argument was missing until slice 2 was built, and its absence
    # was invisible: `content_keyring=None` is a legitimate configuration
    # (capture disabled, nothing to read), and the storage layer correctly
    # treats it as "cannot decrypt" rather than failing -- so a deployed
    # query process answered every correctly-authorized content read with
    # the same bounded 404 as a missing record, with no startup warning.
    # Logged explicitly below for that reason: "no keyring" and "a keyring
    # that cannot resolve this row's key" must be distinguishable by an
    # operator reading logs, since the caller-facing responses are
    # deliberately identical.
    if settings.log_content_keyring.retained_key_ids():
        logger.info(
            "log content keyring loaded for authorized reads",
            extra={"retained_key_count": len(settings.log_content_keyring.retained_key_ids())},
        )
    else:
        logger.warning(
            "FACTLAMA_LOG_CONTENT_KEYS is unset or unusable -- authorized log content reads "
            "and searches will release nothing until it is configured with the keys the "
            "collector wrote bodies under"
        )
    app.state.telemetry_store = PostgresTelemetryStore(
        engine,
        reconciliation_expired_counter=app.state.reconciliation_expired_total,
        reconciliation_conflict_counter=app.state.reconciliation_conflict_total,
        authority_client=authority_client,
        content_keyring=settings.log_content_keyring,
    )
    # ADR-024 Phase 5: one shared client for the content-read relay route
    # (`query.api.app.get_claim_interaction_snapshot`) -- constructed
    # unconditionally (cheap; opens no connection until actually used), so
    # an unconfigured `reliability_api_base_url` still fails closed inside
    # that one route rather than failing this whole service's startup.
    app.state.reliability_http_client = httpx.AsyncClient()
    logger.info("storage backend ready")
    try:
        yield
    finally:
        await app.state.reliability_http_client.aclose()
        await close_engine(engine)
        if app.state.lifecycle_authority_engine is not None:
            await close_authority_engine(app.state.lifecycle_authority_engine)


async def check_storage_ready(app: FastAPI) -> bool:
    """Live readiness probe for `/health/ready` -- a fresh check against the
    database, not merely "did startup succeed once"."""
    engine = app.state.storage_engine
    try:
        await check_ready(engine)
    except Exception:
        logger.exception("storage readiness check failed")
        return False
    return True
