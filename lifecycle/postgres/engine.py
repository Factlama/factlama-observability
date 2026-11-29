"""Engine/pool construction for the LogLifecycleAuthority's own,
independently administered control database -- deliberately a
near-duplicate of `storage/postgres/engine.py`, not an import from it.
The whole point of this component is independence from the telemetry
storage module (`docs/log-lifecycle-control.md`: "outside every
telemetry/content database snapshot, restore script, migration rollback
and application backup credential"); importing `storage.postgres.engine`
would couple the authority's own connection semantics to a module whose
job is a different database entirely. This repo already tolerates this
exact kind of small, deliberate duplication across a genuine independence
boundary -- `storage/postgres/engine.py`'s own docstring says it "mirrors"
a sibling repo's version rather than importing it.

`lifecycle.authority.bootstrap` is the composition root that calls this
once per process.
"""

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine


class AuthorityStorageConfigurationError(Exception):
    """Raised when `FACTLAMA_LOG_AUTHORITY_DATABASE_URL` is missing or not
    a `postgresql+asyncpg://` URL. Fails loudly at construction time
    rather than deferring to the first query."""


DEFAULT_COMMAND_TIMEOUT = 10.0
DEFAULT_POOL_TIMEOUT = 30.0


def create_authority_engine(
    database_url: str,
    *,
    pool_size: int = 10,
    pool_timeout: float = DEFAULT_POOL_TIMEOUT,
    command_timeout: float = DEFAULT_COMMAND_TIMEOUT,
) -> AsyncEngine:
    """Build one process-wide async engine against the authority's own
    database. Does not connect yet -- `check_ready` (below) performs the
    actual liveness check a startup/readiness hook should call before
    serving traffic. Calling this a second time with a different URL (the
    telemetry database's own engine, built by `storage.postgres.engine`)
    yields a fully independent engine -- nothing here is a singleton."""
    if not database_url.startswith("postgresql+asyncpg://"):
        raise AuthorityStorageConfigurationError(
            "FACTLAMA_LOG_AUTHORITY_DATABASE_URL must use the postgresql+asyncpg:// driver; "
            f"got a URL starting with {database_url.split('://', 1)[0]!r}"
        )
    return create_async_engine(
        database_url,
        pool_size=pool_size,
        pool_pre_ping=True,
        pool_timeout=pool_timeout,
        connect_args={"command_timeout": command_timeout},
    )


async def check_ready(engine: AsyncEngine) -> None:
    """Confirm the engine can actually reach the authority database.
    Raises whatever the driver raises on failure -- this function's only
    job is to fail loudly rather than mask a dead authority database as a
    passing readiness check."""
    async with engine.connect() as conn:
        await conn.execute(text("SELECT 1"))


async def close_engine(engine: AsyncEngine) -> None:
    """Dispose the engine's connection pool on process shutdown."""
    await engine.dispose()
