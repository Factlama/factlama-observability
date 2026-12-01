"""Query API configuration. Environment-only, mirroring
`collector/ingress/settings.py` and
`factlama-reliability/api/settings.py`: there is no config service.
"""

import os
import secrets
from functools import lru_cache

from lifecycle.authority.operators import OperatorCredentialStore
from operations.config import optional_env
from operations.tenant_credentials import TenantCredentialStore
from storage.log_content_cipher import LogContentKeyring

# G6_FINAL_REVIEW_2026-10-24.md's "explicit query/ingress timeout bounds"
# gap -- mirrors `storage/postgres/engine.py`'s own defaults.
DEFAULT_DB_COMMAND_TIMEOUT = 10.0
DEFAULT_DB_POOL_TIMEOUT = 30.0

# Same gap, "per-tenant overload" half: `collector/ingress/app.py` already
# bounds concurrency this way; the query service had no equivalent at all.
# Same default as collector/ingress/settings.py's DEFAULT_MAX_CONCURRENT_REQUESTS.
DEFAULT_MAX_CONCURRENT_REQUESTS = 20

# R5 (review-evidence/g6-coverage-review-2026-10-25): "one caller can
# consume the entire [global] cap and reject other tenants" -- a
# separate, smaller per-tenant slice, enforced in addition to (never
# instead of) the existing global cap above.
DEFAULT_MAX_CONCURRENT_REQUESTS_PER_TENANT = 5

# R5: "neither [command_timeout nor pool_timeout] establishes an overall
# HTTP request deadline."
DEFAULT_REQUEST_DEADLINE_SECONDS = 30.0

# ADR-024 Phase 5: bounds the relay's own outbound call to Reliability's
# content-read API -- mirrors `factlama-reliability`'s own
# `_CAPTURE_WRITE_TIMEOUT_SECONDS` precedent (a stalled dependency call
# must not hold this route, or the caller, indefinitely).
DEFAULT_RELIABILITY_API_TIMEOUT_SECONDS = 10.0

# ADR-025 Phase 4 item 3, Section 5: "Define audit retention
# independently from body retention before implementation." This is that
# independent period, and it is deliberately NOT derived from
# `FACTLAMA_LOG_CONTENT_TTL_SECONDS` (the body retention the Collector
# enforces): an access audit must outlive the body it describes, since
# the question an auditor asks -- who read what, when -- long outlives
# the content itself. 90 days is the proposed starting value, subject to
# project-owner acceptance like every other ADR-025 limit.
DEFAULT_LOG_ACCESS_AUDIT_RETENTION_SECONDS = 90 * 24 * 60 * 60


class Settings:
    """Process-wide query API settings, read once from the environment."""

    def __init__(self) -> None:
        self.tenant_store = TenantCredentialStore.from_json(
            os.environ.get("FACTLAMA_TENANT_CREDENTIALS")
        )
        # Only `query.api.bootstrap`'s lifespan consumes this, and it is the
        # one that enforces "must be set" (ADR-019 SS3's "fail
        # startup/readiness explicitly") -- Settings itself stays usable
        # without a database for anything that does not need one.
        self.database_url = os.environ.get("FACTLAMA_DATABASE_URL")
        self.db_command_timeout_seconds = float(
            optional_env("FACTLAMA_DB_COMMAND_TIMEOUT_SECONDS", str(DEFAULT_DB_COMMAND_TIMEOUT))
        )
        self.db_pool_timeout_seconds = float(
            optional_env("FACTLAMA_DB_POOL_TIMEOUT_SECONDS", str(DEFAULT_DB_POOL_TIMEOUT))
        )
        self.max_concurrent_requests = int(
            optional_env("FACTLAMA_MAX_CONCURRENT_REQUESTS", str(DEFAULT_MAX_CONCURRENT_REQUESTS))
        )
        self.max_concurrent_requests_per_tenant = int(
            optional_env(
                "FACTLAMA_MAX_CONCURRENT_REQUESTS_PER_TENANT",
                str(DEFAULT_MAX_CONCURRENT_REQUESTS_PER_TENANT),
            )
        )
        self.request_deadline_seconds = float(
            optional_env("FACTLAMA_REQUEST_DEADLINE_SECONDS", str(DEFAULT_REQUEST_DEADLINE_SECONDS))
        )
        # G6_FINAL_REVIEW_2026-10-24.md's "trace usage summaries and
        # retention operational horizon need itemized acceptance" gap --
        # `delete_reliability_events` previously had no caller at all
        # (cron/admin endpoint/worker tick was "an explicit, unbuilt next
        # decision, not a silent gap", EXECUTION_PLAN.md). A shared-secret
        # bearer token, same minimal shape as
        # `collector/ingress/auth.py::authenticate_workload` -- this is an
        # operator/admin-authenticated maintenance call, not a per-tenant
        # credential. Unconfigured (`None`) authenticates nothing, the
        # same fail-closed rule that module already documents.
        self.admin_token = os.environ.get("FACTLAMA_ADMIN_TOKEN")
        # ADR-021: "Cursors bind authenticated tenant/project/application
        # scope, resolved window, filters, sort order, query version and
        # finite expiry, with integrity protection." This HMAC-signs that
        # bound state (query/api/cursor.py). Falling back to a random
        # per-process secret when unset means pagination simply fails
        # closed (a 400 asking the caller to restart from page one) across
        # a restart or a second replica, not a security hole -- tenant
        # isolation is independently enforced by the authenticated
        # TenantContext on every call regardless of cursor content. A real
        # multi-instance deployment must set this explicitly.
        self.query_cursor_secret = os.environ.get(
            "FACTLAMA_QUERY_CURSOR_SECRET"
        ) or secrets.token_hex(32)
        # ADR-024 Phase 5: the base URL of `factlama-reliability`'s own API,
        # used only by the content-read relay route
        # (`get_claim_interaction_snapshot`). `None` is a valid, fail-closed
        # configuration -- that one route reports `DEPENDENCY_UNAVAILABLE`
        # rather than silently succeeding with nothing, the same "may be
        # unset; the one route that needs it fails loudly" pattern
        # `database_url` above already uses.
        self.reliability_api_base_url = os.environ.get("FACTLAMA_RELIABILITY_API_BASE_URL")
        self.log_access_audit_retention_seconds = int(
            optional_env(
                "FACTLAMA_LOG_ACCESS_AUDIT_RETENTION_SECONDS",
                str(DEFAULT_LOG_ACCESS_AUDIT_RETENTION_SECONDS),
            )
        )
        # ADR-025 Phase 4 item 3: the RETAINED log-content keys this
        # process needs to DECRYPT bodies for the authorized read and
        # search routes -- the same `FACTLAMA_LOG_CONTENT_KEYS` map the
        # collector reads, because a read must be able to decrypt content
        # written under an older key (`LogContentKeyring`'s own "every key
        # is RETAINED" rule) and a second, divergent key map would be a
        # way for a key to exist for writes and not for reads.
        #
        # Found while building slice 2 (search): until now nothing loaded
        # a keyring in the QUERY process at all. `query.api.bootstrap`
        # constructed `PostgresTelemetryStore` without one, so every
        # correctly-authorized content read in a deployed system resolved
        # `DENIED_UNDECRYPTABLE` and returned the bounded "no readable
        # content" 404. Slice 1's conformance suite never caught it
        # because it constructs the store directly WITH a keyring, which
        # is the right way to test the storage behavior and the wrong way
        # to find out whether the composition root wires it.
        #
        # `active_key_id` is deliberately NOT read here, even though the
        # environment variable exists: passing `None` makes
        # `LogContentKeyring.can_write()` false by construction, so this
        # process cannot encrypt a body even if a future code path asked
        # it to. Capture is the collector's job; query only ever reads.
        self.log_content_keyring = LogContentKeyring.from_env(
            os.environ.get("FACTLAMA_LOG_CONTENT_KEYS"), None
        )
        self.reliability_api_timeout_seconds = float(
            optional_env(
                "FACTLAMA_RELIABILITY_API_TIMEOUT_SECONDS",
                str(DEFAULT_RELIABILITY_API_TIMEOUT_SECONDS),
            )
        )
        # ADR-025 Phase 3 Slice A, independent review (2026-11-24,
        # findings 1/2/5): `apply_log_retirements`'s own authority-
        # verification/reconciliation dependency -- same physical
        # authority database `collector/ingress/settings.py` already
        # points at (`FACTLAMA_LOG_AUTHORITY_DATABASE_URL`), read here by
        # the query process instead. `None` is a valid, fail-closed
        # configuration -- same "may be unset; the one route/method that
        # needs it fails loudly" pattern `reliability_api_base_url`
        # above already uses; `query.api.bootstrap` logs a warning and
        # leaves the store's `authority_client` unset rather than
        # failing this whole service's startup over one narrow feature.
        self.log_authority_database_url = os.environ.get("FACTLAMA_LOG_AUTHORITY_DATABASE_URL")
        # ADR-025 Phase 4, independent review (2026-11-25): the SAME
        # deployment identity/generation `collector/ingress/settings.py`
        # already reads, for THIS process's own `DeploymentAdmissionGate`
        # (query's discovery route's admission check, wired in
        # `query.api.bootstrap`/`query.api.app` -- unrelated to the
        # retirement-apply reconciliation `log_authority_database_url`
        # above already serves).
        self.log_authority_deployment_id = os.environ.get(
            "FACTLAMA_LOG_AUTHORITY_DEPLOYMENT_ID", "default"
        )
        self.log_authority_expected_generation = int(
            optional_env("FACTLAMA_LOG_AUTHORITY_EXPECTED_GENERATION", "1")
        )
        # Independent review (2026-11-24, unresolved design note): the
        # accepted design requires LOG_RETIREMENT deletion permission
        # scoped to tenant AND project/application -- reuses the
        # authority's OWN `OperatorCredentialStore`/`OperatorContext`
        # shape (`lifecycle.authority.operators`, a pure, vendor-free
        # module) rather than inventing a second, divergent scope model,
        # since the operator calling these two routes is the SAME
        # operator who will call the authority's own
        # `POST /admin/tenants/{tenant_id}/log-retirements` next.
        # Deliberately a SEPARATE credential map/header from
        # `admin_token` -- resolving/applying retirements is scoped per
        # operator; the blanket admin token is not.
        self.log_retirement_operator_store = OperatorCredentialStore.from_json(
            os.environ.get("FACTLAMA_LOG_RETIREMENT_OPERATOR_CREDENTIALS")
        )
        # ADR-025 Phase 3 Slice C: "full tenant offboarding requires
        # tenant-administration permission" -- a SEPARATE credential
        # map/header from both `admin_token` and
        # `log_retirement_operator_store` above, for the identical
        # reason `LOG_RETIREMENT` and `TENANT_ADMIN` are two distinct
        # `OperatorPermission` values: an operator trusted to delete
        # specific log records is not automatically trusted to offboard
        # a whole tenant. This is the SAME operator who will call the
        # authority's own `POST /admin/tenants/{tenant_id}/offboard`
        # and `.../offboard/acknowledge-purge` routes.
        self.tenant_admin_operator_store = OperatorCredentialStore.from_json(
            os.environ.get("FACTLAMA_TENANT_ADMIN_OPERATOR_CREDENTIALS")
        )


@lru_cache
def get_settings() -> Settings:
    """The default `Settings` singleton. Tests override this via FastAPI's
    `app.dependency_overrides`, never by mutating environment variables
    mid-process."""
    return Settings()
