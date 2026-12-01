"""NormalizedLog v0.1 (ADR-025): the normalized, authorized log-metadata
record the Observability collector stores after parsing an OTLP/HTTP
Protobuf `ExportLogsServiceRequest` at `POST /v1/logs`
(`contracts/v0.1/schemas/normalized_log.schema.json`). Mirrors
`schemas.normalized_span.NormalizedSpan`'s role for traces, but this
object structurally never carries body text at all -- a governed body,
when captured, lives exclusively in `schemas.log_content.LogContent`,
keyed by this record's own `log_id`.
"""

import re

from pydantic import BaseModel, ConfigDict, Field, model_validator

from schemas.log_enums import CaptureMode, ContentAvailability, EventTimeSource, LogSeverity
from schemas.reliability_event import SUPPORTED_SCHEMA_MAJOR_VERSION

_TRACE_ID_PATTERN = re.compile(r"^[0-9a-f]{32}$")
_SPAN_ID_PATTERN = re.compile(r"^[0-9a-f]{16}$")
_ZERO_TRACE_ID = "0" * 32
_ZERO_SPAN_ID = "0" * 16


def _validate_otel_id(value: str, *, pattern: re.Pattern[str], zero: str, field_name: str) -> str:
    if not pattern.match(value):
        raise ValueError(f"{field_name} must be {len(zero)} lowercase hex characters")
    if value == zero:
        raise ValueError(f"{field_name} must not be the all-zero ID")
    return value


class NormalizedLog(BaseModel):
    """See `storage.backend.TelemetryStore` for the tenant-scoped
    persistence contract this is recorded through. A stored record is
    immutable; there is no partial/streaming-update model."""

    model_config = ConfigDict(frozen=True)

    schema_version: str = Field(default="0.1")
    mapping_version: str = Field(..., min_length=1, max_length=128)
    semconv_version: str = Field(..., min_length=1, max_length=128)
    scope_mapping_version: str = Field(..., min_length=1, max_length=128)
    log_id: str = Field(..., min_length=1, max_length=128)
    retirement_hmac: str = Field(..., min_length=1, max_length=128)
    retirement_key_id: str = Field(..., min_length=1, max_length=128)
    tenant_id: str = Field(..., min_length=1, max_length=128)
    project_id: str = Field(..., min_length=1, max_length=128)
    application_id: str = Field(..., min_length=1, max_length=128)
    observed_time: str
    event_time: str | None = None
    effective_event_time: str
    effective_event_time_source: EventTimeSource
    service_namespace: str | None = Field(None, max_length=256)
    service_name: str | None = Field(None, max_length=256)
    environment: str | None = Field(None, max_length=256)
    trace_id: str | None = None
    span_id: str | None = None
    severity: LogSeverity | None = None
    capture_mode: CaptureMode
    body_status: ContentAvailability

    @model_validator(mode="after")
    def validate_schema_version(self) -> "NormalizedLog":
        major = self.schema_version.split(".")[0]
        if major != SUPPORTED_SCHEMA_MAJOR_VERSION:
            raise ValueError(
                f"Unsupported schema version: {self.schema_version}. "
                f"Supported major version: {SUPPORTED_SCHEMA_MAJOR_VERSION}"
            )
        return self

    @model_validator(mode="after")
    def validate_trace_and_span_ids(self) -> "NormalizedLog":
        if self.trace_id is not None:
            _validate_otel_id(
                self.trace_id, pattern=_TRACE_ID_PATTERN, zero=_ZERO_TRACE_ID, field_name="trace_id"
            )
        if self.span_id is not None:
            _validate_otel_id(
                self.span_id, pattern=_SPAN_ID_PATTERN, zero=_ZERO_SPAN_ID, field_name="span_id"
            )
        return self

    @model_validator(mode="after")
    def validate_effective_event_time_source(self) -> "NormalizedLog":
        """`contracts/validate.py`'s own documented gap: the structural
        half of this invariant (source truthfully reflects whether
        `event_time` was supplied) is enforced here; the value-equality
        half (`effective_event_time` literally equals `event_time`/
        `observed_time`) is this record's own constructor's job -- see
        `collector.ingress.otlp_log.parse_log_record`."""
        if (
            self.event_time is not None
            and self.effective_event_time_source != EventTimeSource.EVENT
        ):
            raise ValueError("effective_event_time_source must be EVENT when event_time is present")
        if (
            self.event_time is None
            and self.effective_event_time_source != EventTimeSource.OBSERVED_FALLBACK
        ):
            raise ValueError(
                "effective_event_time_source must be OBSERVED_FALLBACK when event_time is absent"
            )
        return self

    @model_validator(mode="after")
    def validate_body_status_structural_carve_out(self) -> "NormalizedLog":
        """ADR-025 Section 4, mirroring InteractionSnapshot's own
        structurally-enforced NONE/METADATA_ONLY carve-out: these two
        modes never make a body available, regardless of what a producer
        or redaction step claims."""
        if (
            self.capture_mode in (CaptureMode.NONE, CaptureMode.METADATA_ONLY)
            and self.body_status == ContentAvailability.PRESENT
        ):
            raise ValueError(
                f"body_status cannot be PRESENT under capture_mode={self.capture_mode}"
            )
        return self
