"""Composition root for the ingress process, mirroring
`factlama-reliability/api/bootstrap.py`: the one module in `collector/`
allowed to import `storage.postgres` directly. Constructs one
`PostgresTelemetryStore` per process during FastAPI startup, validates it
can actually reach the database before the app accepts traffic, and
disposes it on shutdown. Everything else in `collector/ingress` depends
only on `storage.backend.TelemetryStore` -- `pyproject.toml`'s
import-linter contract carries an explicit `ignore_imports` exception
naming this module and no other.
"""

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from collector.ingress.settings import get_settings
from collector.processing.log_retirement_identity import check_key_completeness
from lifecycle.postgres.backend import PostgresLogLifecycleAuthorityStore
from lifecycle.postgres.engine import (
    AuthorityStorageConfigurationError,
    create_authority_engine,
)
from lifecycle.postgres.engine import (
    check_ready as check_authority_engine_ready,
)
from lifecycle.postgres.engine import (
    close_engine as close_authority_engine,
)
from operations.log_admission import DeploymentAdmissionGate
from storage.postgres.backend import PostgresTelemetryStore
from storage.postgres.engine import (
    StorageConfigurationError,
    check_ready,
    close_engine,
    create_storage_engine,
)
from storage.postgres.incarnation import PostgresDatabaseIncarnationReader

logger = logging.getLogger(__name__)


class LogRetirementKeyCompletenessError(Exception):
    """Raised when `collector.processing.log_retirement_identity.
    check_key_completeness` finds any problem at startup -- mirrors
    ADR-020's own key-retirement restore-enforcement precedent: fail
    startup loudly, never accept ingestion traffic with an incomplete or
    silently-changed retirement key set."""


async def _enforce_log_retirement_key_completeness(
    telemetry_store: PostgresTelemetryStore, configured_keys: dict[str, bytes]
) -> None:
    """`docs/collector.md`'s "Key completeness and identity, enforced
    fail-closed at startup" section -- run once, before accepting
    traffic, against this process's own telemetry-local
    `log_retired_identities`/`normalized_logs` state (never the
    LogLifecycleAuthority's). On a fresh database, `required_key_ids` is
    empty, so this always succeeds trivially and simply registers the
    active key's own fingerprint."""
    state = await telemetry_store.get_log_retirement_key_fingerprint_state()
    problems, to_register = check_key_completeness(
        configured_keys, set(state.required_key_ids), state.known_fingerprints
    )
    if problems:
        raise LogRetirementKeyCompletenessError(
            "refusing to start: log retirement key completeness check failed: "
            + " | ".join(problems)
        )
    await telemetry_store.register_log_retirement_key_fingerprints(to_register)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    settings = get_settings()
    if settings.database_url is None:
        raise StorageConfigurationError(
            "FACTLAMA_DATABASE_URL must be set to start the ingress (OBS-06: PostgreSQL "
            "is a required dependency of the whole service)"
        )
    if settings.log_authority_database_url is None:
        raise AuthorityStorageConfigurationError(
            "FACTLAMA_LOG_AUTHORITY_DATABASE_URL must be set to start the ingress (ADR-025 "
            "Phase 2: /v1/logs requires a working admission check against the "
            "LogLifecycleAuthority before serving traffic)"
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
    app.state.telemetry_store = PostgresTelemetryStore(
        engine,
        reconciliation_expired_counter=app.state.reconciliation_expired_total,
        reconciliation_conflict_counter=app.state.reconciliation_conflict_total,
        # ADR-025 Phase 4 item 2: injected here, at the composition root,
        # the same way every other operator-configured keyring reaches the
        # store. Both are `None`-safe: an unusable capture configuration
        # disables body capture and never blocks startup or ingestion.
        content_keyring=settings.log_content_keyring,
        content_ttl_seconds=settings.log_content_ttl_seconds,
    )
    logger.info("storage backend ready")
    if settings.log_content_capture_enabled:
        logger.info(
            "log body capture enabled",
            extra={"content_key_id": settings.log_content_keyring.active_key_id},
        )
    else:
        logger.info("log body capture disabled (metadata ingestion unaffected)")
    for template_id, problems in settings.log_capture_templates.rejected.items():
        # Bounded reason codes only -- never a rejected value, and never a
        # field name that does not itself satisfy the template grammar.
        logger.warning(
            "capture template rejected and excluded from the registry",
            extra={
                "template_id": template_id,
                "reasons": sorted({problem.reason.value for problem in problems}),
            },
        )

    if not settings.log_retirement_keys or settings.log_retirement_active_key_id is None:
        raise LogRetirementKeyCompletenessError(
            "FACTLAMA_LOG_RETIREMENT_KEYS and FACTLAMA_LOG_RETIREMENT_ACTIVE_KEY_ID must both "
            "be set before /v1/logs can accept traffic (ADR-025: retirement identity requires "
            "a keyed HMAC; there is no plaintext/unkeyed fallback)"
        )
    if settings.log_batch_digest_secret is None:
        raise LogRetirementKeyCompletenessError(
            "FACTLAMA_LOG_BATCH_DIGEST_SECRET must be set before /v1/logs can accept traffic"
        )
    await _enforce_log_retirement_key_completeness(
        app.state.telemetry_store, settings.log_retirement_keys
    )

    # ADR-025 Phase 1 (OBS-17), finally populated: a SECOND engine
    # against the authority's own, independently administered database.
    # Held only as the `LogLifecycleAuthorityReader` type -- this process
    # never gets write access, per Phase 1's own least-privilege Protocol
    # split.
    authority_engine = create_authority_engine(settings.log_authority_database_url)
    await check_authority_engine_ready(authority_engine)
    app.state.lifecycle_authority_engine = authority_engine
    app.state.lifecycle_reader = PostgresLogLifecycleAuthorityStore(authority_engine)
    app.state.admission_gate = DeploymentAdmissionGate(
        app.state.lifecycle_reader,
        deployment_id=settings.log_authority_deployment_id,
        expected_generation=settings.log_authority_expected_generation,
        local_incarnation_reader=PostgresDatabaseIncarnationReader(engine),
    )
    logger.info("log lifecycle authority reader ready")
    try:
        yield
    finally:
        await close_engine(engine)
        await close_authority_engine(authority_engine)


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
