"""ADR-025: the closed enum vocabularies `schemas.normalized_log`/
`schemas.log_content` are built from (`contracts/v0.1/schemas/common.schema.json`).
Kept in their own module, mirroring `schemas.normalized_span`'s own
in-module `OperationType`/`SpanStatus` pattern but split out here since
`CaptureMode`/`ContentAvailability` are shared by both `NormalizedLog` and
`LogContent`, not owned by either one alone.
"""

from enum import Enum


class LogSeverity(str, Enum):
    """OpenTelemetry Logs' own SeverityText short-name vocabulary -- NOT
    `schemas.reliability_event`'s unrelated `Violation.severity` scale.
    `null` (absent severity) is represented as `None` on the field itself,
    not as a member of this enum -- ADR-025: "preserve absent severity as
    unknown", always present as a property, never omitted."""

    TRACE = "TRACE"
    DEBUG = "DEBUG"
    INFO = "INFO"
    WARN = "WARN"
    ERROR = "ERROR"
    FATAL = "FATAL"


class CaptureMode(str, Enum):
    """PRIVACY.md's capture-mode taxonomy (NONE/METADATA_ONLY/REDACTED/
    FULL), the identical vocabulary `factlama-reliability/schemas/policy.py`
    formalized for `InteractionSnapshot` -- re-declared here rather than
    imported cross-repo, since this repo has no dependency on that one."""

    NONE = "NONE"
    METADATA_ONLY = "METADATA_ONLY"
    REDACTED = "REDACTED"
    FULL = "FULL"


class ContentAvailability(str, Enum):
    """Per-field/per-record content availability -- mirrors ADR-024's
    `InteractionSnapshot` vocabulary exactly. `PRESENT` means the
    companion body is actually populated; every other value means it is
    not, for a specific, distinguishable reason -- never collapsed into a
    single "absent" state."""

    PRESENT = "PRESENT"
    NOT_CAPTURED = "NOT_CAPTURED"
    REDACTED = "REDACTED"
    EXPIRED = "EXPIRED"
    DELETED = "DELETED"
    PENDING_CAPTURE = "PENDING_CAPTURE"
    TEMPORARILY_UNAVAILABLE = "TEMPORARILY_UNAVAILABLE"


class EventTimeSource(str, Enum):
    """ADR-025: whether `NormalizedLog.effective_event_time` came from the
    producer's own asserted `event_time`, or fell back to `observed_time`
    because none was supplied."""

    EVENT = "EVENT"
    OBSERVED_FALLBACK = "OBSERVED_FALLBACK"


class LogIngestionRejectionReason(str, Enum):
    """ADR-025 Section 1: the closed, bounded-diagnostics rejection
    vocabulary for `POST /v1/logs` -- `contracts/v0.1/schemas/
    common.schema.json#/$defs/LogIngestionRejectionReason`. Deliberately
    excludes "unsupported body type": that case is genuinely accepted
    (`body_status=NOT_CAPTURED`), counted only via `unsupported_body_count`,
    never here."""

    UNAUTHENTICATED_PRODUCER = "UNAUTHENTICATED_PRODUCER"
    AMBIGUOUS_SCOPE_MAPPING = "AMBIGUOUS_SCOPE_MAPPING"
    CONFLICTING_SCOPE_MAPPING = "CONFLICTING_SCOPE_MAPPING"
    CONFLICTING_ENVIRONMENT_ATTRIBUTES = "CONFLICTING_ENVIRONMENT_ATTRIBUTES"
    CONTENT_RETIRED = "CONTENT_RETIRED"
    BATCH_TOO_LARGE = "BATCH_TOO_LARGE"
    VALIDATION_FAILED = "VALIDATION_FAILED"
