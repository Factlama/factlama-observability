"""LogContent v0.1 (ADR-025 Section 4): the governed, opt-in body for
exactly one log record, persisted separately from `NormalizedLog`
(`contracts/v0.1/schemas/log_content.schema.json`) -- the log analog of
`InteractionSnapshot`'s own split between metadata and governed content.
Keyed by the same `log_id` as its companion `NormalizedLog` row.

Phase 2 deliberately does not wire a real cipher: under the current
`REDACTED` platform ceiling, `body_status` can never resolve to
`PRESENT`, so `body` is never populated and the deferred-encryption
columns (`key_id`, `payload_version`, `nonce`, `ciphertext`) stay `None`.
They exist now, mirroring `InteractionSnapshot`'s own column shape, so a
future FULL-enabling phase only has to wire the cipher, not redesign this
table.
"""

from pydantic import BaseModel, ConfigDict, Field, model_validator

from schemas.log_enums import CaptureMode, ContentAvailability
from schemas.reliability_event import SUPPORTED_SCHEMA_MAJOR_VERSION


class LogContent(BaseModel):
    """See `schemas.normalized_log.NormalizedLog` for the companion
    metadata-only record this is keyed against."""

    model_config = ConfigDict(frozen=True)

    schema_version: str = Field(default="0.1")
    tenant_id: str = Field(..., min_length=1, max_length=128)
    project_id: str = Field(..., min_length=1, max_length=128)
    application_id: str = Field(..., min_length=1, max_length=128)
    log_id: str = Field(..., min_length=1, max_length=128)
    capture_mode: CaptureMode
    captured_at: str
    body_status: ContentAvailability
    body: str | None = Field(None, max_length=65536)

    @model_validator(mode="after")
    def validate_schema_version(self) -> "LogContent":
        major = self.schema_version.split(".")[0]
        if major != SUPPORTED_SCHEMA_MAJOR_VERSION:
            raise ValueError(
                f"Unsupported schema version: {self.schema_version}. "
                f"Supported major version: {SUPPORTED_SCHEMA_MAJOR_VERSION}"
            )
        return self

    @model_validator(mode="after")
    def validate_body_presence_matches_status(self) -> "LogContent":
        if self.body_status == ContentAvailability.PRESENT and self.body is None:
            raise ValueError("body is required when body_status is PRESENT")
        if self.body_status != ContentAvailability.PRESENT and self.body is not None:
            raise ValueError("body must be absent unless body_status is PRESENT")
        return self

    @model_validator(mode="after")
    def validate_structural_carve_out(self) -> "LogContent":
        if (
            self.capture_mode in (CaptureMode.NONE, CaptureMode.METADATA_ONLY)
            and self.body_status == ContentAvailability.PRESENT
        ):
            raise ValueError(
                f"body_status cannot be PRESENT under capture_mode={self.capture_mode}"
            )
        return self
