"""Composition root for the authority admin API process, mirroring
`collector/ingress/bootstrap.py`/`query/api/bootstrap.py`: the one module
in `lifecycle/` allowed to import `lifecycle.postgres` directly.
Constructs one `PostgresLogLifecycleAuthorityStore` per process during
FastAPI startup, validates it can actually reach the authority database
before the app accepts traffic, registers this deployment if it does not
already exist, and disposes the engine on shutdown. `pyproject.toml`'s
import-linter contract carries an explicit `ignore_imports` exception
naming this module and no other within `lifecycle`.
"""

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from lifecycle.authority.settings import get_settings
from lifecycle.postgres.backend import AttestedEvidenceVerifier, PostgresLogLifecycleAuthorityStore
from lifecycle.postgres.engine import (
    AuthorityStorageConfigurationError,
    check_ready,
    close_engine,
    create_authority_engine,
)

logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    settings = get_settings()
    if settings.database_url is None:
        raise AuthorityStorageConfigurationError(
            "FACTLAMA_LOG_AUTHORITY_DATABASE_URL must be set to start the authority "
            "admin API -- this is a required, independent dependency, never defaulted "
            "to the telemetry database's own FACTLAMA_DATABASE_URL."
        )
    engine = create_authority_engine(
        settings.database_url,
        command_timeout=settings.db_command_timeout_seconds,
        pool_timeout=settings.db_pool_timeout_seconds,
    )
    # Fail startup explicitly rather than accepting traffic against a
    # database that was never reachable in the first place.
    await check_ready(engine)
    app.state.authority_engine = engine
    # ADR-025 Phase 3 Slice A: the real, attestation-backed verifier --
    # no longer the Phase 1 placeholder `AlwaysDenyEvidenceVerifier`.
    # Still fail-closed by default (an unattested/unknown evidence_id
    # never verifies); what changed is that a REAL attestation now CAN
    # pass, where nothing ever could before.
    store = PostgresLogLifecycleAuthorityStore(
        engine, evidence_verifier=AttestedEvidenceVerifier(engine)
    )
    app.state.authority_store = store
    await store.register_deployment(
        settings.deployment_id, database_incarnation_id=settings.database_incarnation_id
    )
    logger.info("authority storage backend ready for deployment %s", settings.deployment_id)
    try:
        yield
    finally:
        await close_engine(engine)


async def check_authority_ready(app: FastAPI) -> bool:
    """Live readiness probe for `/health/ready` -- a fresh check against
    the authority database, not merely "did startup succeed once"."""
    engine = app.state.authority_engine
    try:
        await check_ready(engine)
    except Exception:
        logger.exception("authority storage readiness check failed")
        return False
    return True
