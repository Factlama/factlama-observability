"""Authority admin API configuration. Environment-only, mirroring
`collector/ingress/settings.py`/`query/api/settings.py`: there is no
config service. Deliberately does not import `operations.config` --
`lifecycle` is import-linter-isolated from `operations` -- so
`optional_env` is reproduced locally (one line) rather than imported.
"""

import os
from functools import lru_cache

from lifecycle.authority.operators import OperatorCredentialStore


def _optional_env(name: str, default: str) -> str:
    return os.environ.get(name) or default


DEFAULT_DB_COMMAND_TIMEOUT = 10.0
DEFAULT_DB_POOL_TIMEOUT = 30.0


class Settings:
    """Process-wide authority admin API settings, read once from the
    environment."""

    def __init__(self) -> None:
        # Only `lifecycle.authority.bootstrap`'s lifespan consumes this,
        # and it is the one that enforces "must be set" -- Settings
        # itself stays usable without a database for anything that does
        # not need one.
        self.database_url = os.environ.get("FACTLAMA_LOG_AUTHORITY_DATABASE_URL")
        self.db_command_timeout_seconds = float(
            _optional_env(
                "FACTLAMA_LOG_AUTHORITY_DB_COMMAND_TIMEOUT_SECONDS", str(DEFAULT_DB_COMMAND_TIMEOUT)
            )
        )
        self.db_pool_timeout_seconds = float(
            _optional_env(
                "FACTLAMA_LOG_AUTHORITY_DB_POOL_TIMEOUT_SECONDS", str(DEFAULT_DB_POOL_TIMEOUT)
            )
        )
        self.operator_store = OperatorCredentialStore.from_json(
            os.environ.get("FACTLAMA_LOG_AUTHORITY_OPERATOR_CREDENTIALS")
        )
        # This deployment's own identity -- the `deployment_id` every
        # admin-API call on this process operates against. A single
        # process administers exactly one deployment's fencing state in
        # Phase 1; a multi-deployment admin surface is not built.
        self.deployment_id = os.environ.get("FACTLAMA_LOG_AUTHORITY_DEPLOYMENT_ID", "default")
        # The database incarnation this process believes it is running
        # against -- recorded on `register_deployment`, so a later
        # restore-reconciliation step (Phase 3) can detect a mismatch.
        self.database_incarnation_id = os.environ.get(
            "FACTLAMA_LOG_AUTHORITY_DATABASE_INCARNATION_ID", "unset"
        )


@lru_cache
def get_settings() -> Settings:
    """The default `Settings` singleton. Tests override this via
    FastAPI's `app.dependency_overrides`, never by mutating environment
    variables mid-process."""
    return Settings()
