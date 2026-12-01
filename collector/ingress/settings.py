"""Ingress configuration. Environment-only, mirroring
`factlama-reliability/api/settings.py`: there is no config service, and this
repo has no other runtime to configure yet.
"""

import base64
import json
import os
from datetime import datetime, timedelta, timezone
from functools import lru_cache

from collector.processing.log_scope_mapping import ServiceScopeBindings
from collector.processing.log_structured_capture import CaptureTemplateRegistry
from operations.config import optional_env
from operations.tenant_credentials import TenantCredentialStore
from storage.log_content_cipher import LogContentKeyring

# docs/collector.md: "Enforce configured compressed/uncompressed body size
# ... before durable writes." A single ReliabilityEvent's metadata-only
# payload (no prompt/response/evidence bodies) is not expected to approach
# this; it mirrors factlama-reliability's own DEFAULT_MAX_BODY_BYTES.
DEFAULT_MAX_BODY_BYTES = 1_000_000

# OBS-04 stage-3 (2026-10-23): bounded request concurrency
# (LOW_LEVEL_IMPLEMENTATION.md's "Backpressure" rule). Sized above
# storage/postgres/engine.py's own default `pool_size=10` -- enough
# headroom that a request already past the concurrency gate is unlikely
# to be the one that exhausts the DB pool, without being high enough to
# let that same exhaustion happen anyway under real load.
DEFAULT_MAX_CONCURRENT_REQUESTS = 20

# ADR-021's "OTLP trace ingress implementation profile" (docs/collector.md),
# pinned 2026-10-24.
DEFAULT_OTLP_MAX_BODY_BYTES = 4 * 1024 * 1024
DEFAULT_OTLP_MAX_SPANS_PER_BATCH = 1_000

# ADR-025 Phase 2: the log route's own batch-size limit. Deliberately
# reuses `otlp_max_body_bytes` above for the byte-size check -- both
# routes enforce "configured compressed/uncompressed body size" the same
# way (`docs/collector.md`); only the per-batch record-count ceiling
# differs enough to need its own setting.
DEFAULT_OTLP_MAX_LOGS_PER_BATCH = 1_000

# ADR-025 Phase 1 (OBS-17): the deployment generation this collector
# process expects the LogLifecycleAuthority to currently report as
# SERVING -- an operator bumps this (alongside calling `reopen` on the
# authority) whenever a real fencing cycle completes.
DEFAULT_LOG_AUTHORITY_EXPECTED_GENERATION = 1

# G6_FINAL_REVIEW_2026-10-24.md's "explicit query/ingress timeout bounds"
# gap -- mirrors `storage/postgres/engine.py`'s own defaults, kept as
# separate constants here so each service's env var documents its own
# default independently of the storage module's.
DEFAULT_DB_COMMAND_TIMEOUT = 10.0
DEFAULT_DB_POOL_TIMEOUT = 30.0

# R5 (review-evidence/g6-coverage-review-2026-10-25): "one caller can
# consume the entire [global] cap and reject other tenants" -- a
# separate, smaller per-tenant slice of DEFAULT_MAX_CONCURRENT_REQUESTS,
# enforced in addition to (never instead of) the existing global cap.
DEFAULT_MAX_CONCURRENT_REQUESTS_PER_TENANT = 5

# R5: "neither [command_timeout nor pool_timeout] establishes an overall
# HTTP request deadline." Generous relative to DB-layer timeouts above
# (a request can legitimately make more than one DB call) but still
# finite -- no route may run forever regardless of how many individual
# calls it makes.
DEFAULT_REQUEST_DEADLINE_SECONDS = 30.0


def _parse_positive_int(raw: str | None) -> int | None:
    """ADR-025 Phase 4 item 2: `None` for absent, non-numeric, zero or
    negative -- every one of which disables body capture rather than
    being coerced to a default. Never raises: an unusable capture setting
    must not take down log or trace ingestion."""
    if raw is None:
        return None
    try:
        value = int(raw)
    except (TypeError, ValueError):
        return None
    if value <= 0:
        return None
    try:
        # Independent review (2026-11-27, finding 3): a large POSITIVE
        # value passed this check and then overflowed the expiry
        # calculation downstream, surfacing as HTTP 500 with zero metadata
        # rows. Rejected here by proving the value can actually produce a
        # representable `expires_at` -- no invented product ceiling, just
        # "must be usable."
        datetime.now(timezone.utc) + timedelta(seconds=value)
    except (OverflowError, ValueError, OSError):
        return None
    return value


def _parse_log_retirement_keys(keys_json: str | None) -> dict[str, bytes]:
    """`FACTLAMA_LOG_RETIREMENT_KEYS`: a JSON object string
    `{"<key_id>": "<base64 32-byte key>"}`, mirroring
    `ExecutionStorageKeyring.from_env`'s own parsing exactly. Empty/missing
    input yields no usable keys -- fail closed: a batch with no configured
    active key cannot compute a retirement identity at all, so ingestion
    must fail loudly rather than silently skip the retirement check."""
    if not keys_json:
        return {}
    parsed: dict[str, str] = json.loads(keys_json)
    return {key_id: base64.b64decode(encoded) for key_id, encoded in parsed.items()}


_CAPTURE_DISABLED_REGISTRY = CaptureTemplateRegistry({}, {})
_CAPTURE_DISABLED_KEYRING = LogContentKeyring({}, None)


class Settings:
    """Process-wide ingress settings, read once from the environment."""

    # ADR-025 Phase 4 item 2: class-level defaults so an instance built
    # via `Settings.__new__(Settings)` -- this repo's own test-double
    # pattern, which deliberately skips `__init__` -- still resolves to
    # capture-DISABLED rather than raising. Capture-disabled is the safe
    # fallback: a body is never captured unless all three settings were
    # explicitly configured and usable.
    log_capture_templates: CaptureTemplateRegistry = _CAPTURE_DISABLED_REGISTRY
    log_content_ttl_seconds: int | None = None
    log_content_keyring: LogContentKeyring = _CAPTURE_DISABLED_KEYRING

    def __init__(self) -> None:
        self.workload_token = os.environ.get("FACTLAMA_RELIABILITY_WORKLOAD_TOKEN")
        self.max_body_bytes = int(
            optional_env("FACTLAMA_MAX_BODY_BYTES", str(DEFAULT_MAX_BODY_BYTES))
        )
        self.max_concurrent_requests = int(
            optional_env("FACTLAMA_MAX_CONCURRENT_REQUESTS", str(DEFAULT_MAX_CONCURRENT_REQUESTS))
        )
        self.otlp_max_body_bytes = int(
            optional_env("FACTLAMA_OTLP_MAX_BODY_BYTES", str(DEFAULT_OTLP_MAX_BODY_BYTES))
        )
        self.otlp_max_spans_per_batch = int(
            optional_env("FACTLAMA_OTLP_MAX_SPANS_PER_BATCH", str(DEFAULT_OTLP_MAX_SPANS_PER_BATCH))
        )
        # ADR-021: "tenant derived from credentials" -- ADR-021's OTLP
        # route is a per-tenant SDK credential, the first this collector
        # authenticates (unlike the internal ReliabilityEvent receiver's
        # shared workload token above). Same env var, same store type
        # query/api/settings.py already uses -- one tenant-scoped API key
        # authenticates against every service in this repo.
        self.tenant_store = TenantCredentialStore.from_json(
            os.environ.get("FACTLAMA_TENANT_CREDENTIALS")
        )
        # Only `collector.ingress.bootstrap`'s lifespan consumes this, and it
        # is the one that enforces "must be set" (mirrors ADR-019 SS3's "fail
        # startup/readiness explicitly") -- Settings itself stays usable
        # without a database for anything that does not need one.
        self.database_url = os.environ.get("FACTLAMA_DATABASE_URL")
        # G6_FINAL_REVIEW_2026-10-24.md: explicit query/ingress timeout
        # bounds -- see `storage/postgres/engine.py`'s own constants/docstring.
        self.db_command_timeout_seconds = float(
            optional_env("FACTLAMA_DB_COMMAND_TIMEOUT_SECONDS", str(DEFAULT_DB_COMMAND_TIMEOUT))
        )
        self.db_pool_timeout_seconds = float(
            optional_env("FACTLAMA_DB_POOL_TIMEOUT_SECONDS", str(DEFAULT_DB_POOL_TIMEOUT))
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
        # ADR-025 Phase 2: /v1/logs' own batch-size limit.
        self.otlp_max_logs_per_batch = int(
            optional_env("FACTLAMA_OTLP_MAX_LOGS_PER_BATCH", str(DEFAULT_OTLP_MAX_LOGS_PER_BATCH))
        )
        # ADR-025 Section 2: FACTLAMA_SERVICE_SCOPE_BINDINGS/
        # ACTIVE_MAPPING_VERSION, loaded once -- "a grant, binding or
        # credential change takes effect on that process's next restart,
        # not instantaneously" (docs/collector.md), the identical
        # discipline this module's other settings already follow.
        self.service_scope_bindings = ServiceScopeBindings.from_json(
            os.environ.get("FACTLAMA_SERVICE_SCOPE_BINDINGS")
        )
        self.service_scope_active_mapping_version = os.environ.get(
            "FACTLAMA_SERVICE_SCOPE_ACTIVE_MAPPING_VERSION", "v1"
        )
        # ADR-025: FACTLAMA_LOG_RETIREMENT_KEYS (JSON
        # {"<key_id>": "<base64 32-byte key>"}), mirroring
        # ExecutionStorageKeyring.from_env's own shape -- "rotation is not
        # destruction." Retained keys are never deleted from this map;
        # only FACTLAMA_LOG_RETIREMENT_ACTIVE_KEY_ID changes which one new
        # records use.
        self.log_retirement_keys = _parse_log_retirement_keys(
            os.environ.get("FACTLAMA_LOG_RETIREMENT_KEYS")
        )
        self.log_retirement_active_key_id = os.environ.get("FACTLAMA_LOG_RETIREMENT_ACTIVE_KEY_ID")
        # ADR-025 (`docs/collector.md`): the key behind the 24-hour,
        # whole-batch transport-retry digest -- a lower-sensitivity,
        # distinct secret from FACTLAMA_LOG_RETIREMENT_KEYS above
        # (never reused for permanent retirement identity: the two are
        # separate security boundaries with separate rotation needs).
        raw_digest_secret = os.environ.get("FACTLAMA_LOG_BATCH_DIGEST_SECRET")
        self.log_batch_digest_secret = (
            base64.b64decode(raw_digest_secret) if raw_digest_secret else None
        )
        # ADR-025 Phase 4 item 2 (approved capture profile). All three
        # settings below are independently REQUIRED for capture: a missing
        # or unusable value disables body capture outright and must never
        # take down log or trace ingestion ("Body-capture failure must not
        # break existing trace/evaluation metadata workflows"). None of
        # them raises here; `log_content_capture_enabled` below is the
        # single predicate the ingress path consults.
        self.log_capture_templates = CaptureTemplateRegistry.from_env(
            os.environ.get("FACTLAMA_LOG_CAPTURE_TEMPLATES")
        )
        # ADR-025 Section 5: "Require explicit finite body retention before
        # enabling capture; missing retention configuration disables body
        # capture." Deliberately NO default -- unset, zero or negative all
        # disable capture rather than falling back to a permissive value.
        self.log_content_ttl_seconds = _parse_positive_int(
            os.environ.get("FACTLAMA_LOG_CONTENT_TTL_SECONDS")
        )
        # Its own keyring and env vars, never shared with
        # FACTLAMA_LOG_RETIREMENT_KEYS or any InteractionStore key -- ADR-025
        # Section 4: "do not couple deployments, encryption keys, grants or
        # retention policies merely to reuse code."
        self.log_content_keyring = LogContentKeyring.from_env(
            os.environ.get("FACTLAMA_LOG_CONTENT_KEYS"),
            os.environ.get("FACTLAMA_LOG_CONTENT_ACTIVE_KEY_ID"),
        )
        # ADR-025 Phase 1 (OBS-17): the SECOND database this process talks
        # to, the LogLifecycleAuthority's own -- only
        # `collector.ingress.bootstrap`'s lifespan enforces "must be set",
        # same discipline as `database_url` above.
        self.log_authority_database_url = os.environ.get("FACTLAMA_LOG_AUTHORITY_DATABASE_URL")
        self.log_authority_deployment_id = os.environ.get(
            "FACTLAMA_LOG_AUTHORITY_DEPLOYMENT_ID", "default"
        )
        self.log_authority_expected_generation = int(
            optional_env(
                "FACTLAMA_LOG_AUTHORITY_EXPECTED_GENERATION",
                str(DEFAULT_LOG_AUTHORITY_EXPECTED_GENERATION),
            )
        )

    @property
    def log_content_capture_enabled(self) -> bool:
        """The single predicate the ingress path consults before rendering
        any body (ADR-025 Phase 4 item 2). All three operator settings must
        be usable together: at least one validated template, a finite
        positive retention, and a resolvable active content key. Any one
        missing disables capture -- bodies resolve unavailable while
        metadata ingestion continues untouched."""
        return bool(
            self.log_capture_templates
            and self.log_content_ttl_seconds is not None
            and self.log_content_keyring.can_write()
        )


@lru_cache
def get_settings() -> Settings:
    """The default `Settings` singleton. Tests override this via FastAPI's
    `app.dependency_overrides`, never by mutating environment variables
    mid-process."""
    return Settings()
