"""NormalizedSpan v0.1 (ADR-021, approved 2026-10-24): the normalized
internal span projection a collector stores after parsing an OTLP/HTTP
Protobuf `ExportTraceServiceRequest` (`contracts/v0.1/schemas/
normalized_span.schema.json`). Completed spans only -- no partial/
streaming-update model, and an accepted span is immutable. Never carries
prompt/message/content fields.

No OTLP ingress consumes this yet (OBS-04); this type exists now so the
same OBS-03-precedent compatibility check (does this repo's own type
parse every canonical fixture?) can run against the new schema, and so
`storage/postgres/` has a real typed input once it needs one.
"""

import hashlib
import json
import re
from datetime import datetime
from enum import Enum

from pydantic import BaseModel, ConfigDict, Field, model_validator

from schemas.reliability_event import SUPPORTED_SCHEMA_MAJOR_VERSION, Usage

_TRACE_ID_PATTERN = re.compile(r"^[0-9a-f]{32}$")
_SPAN_ID_PATTERN = re.compile(r"^[0-9a-f]{16}$")
_ZERO_TRACE_ID = "0" * 32
_ZERO_SPAN_ID = "0" * 16

MAX_BOUNDED_ATTRIBUTES = 64
"""Matches `contracts/v0.1/schemas/common.schema.json#/$defs/BoundedAttributes`."""

_MAPPING_VERSIONS_WITH_SERVICE_FIELDS_IN_HASH = frozenset({"factlama-genai-2"})
"""Independent review (2026-11-25, finding 6): `mapping_version` strings
whose `canonical_content_hash()` includes `service_namespace`/
`service_name`/`environment`. `"factlama-genai-1"` (the version active
before Phase 4's span fields existed) is deliberately NOT a member --
its stored `content_hash` values were computed without these fields, so
an exact replay under that same version must keep excluding them, same
as `collector.processing.otlp_attribute_mapping`'s own "never replace a
registered mapping_version's profile" precedent for the identical
compatibility reason."""


class OperationType(str, Enum):
    GENERATION = "GENERATION"
    RETRIEVAL = "RETRIEVAL"
    TOOL = "TOOL"
    VERIFICATION = "VERIFICATION"
    OTHER = "OTHER"


class SpanStatus(str, Enum):
    """ADR-021: span lifecycle and operation status are distinct. An
    omitted/default OTLP status normalizes to UNSET -- it does not itself
    imply incompleteness, success or failure."""

    UNSET = "UNSET"
    OK = "OK"
    ERROR = "ERROR"


def _validate_otel_id(value: str, *, pattern: re.Pattern[str], zero: str, field_name: str) -> str:
    if not pattern.match(value):
        raise ValueError(f"{field_name} must be {len(zero)} lowercase hex characters")
    if value == zero:
        raise ValueError(f"{field_name} must not be the all-zero ID")
    return value


class NormalizedSpan(BaseModel):
    """The normalized span this repo's eventual OTLP ingress will store.
    See `storage.backend.TelemetryStore` for the tenant-scoped persistence
    contract this is recorded through."""

    model_config = ConfigDict(frozen=True)

    schema_version: str = Field(default="0.1")
    mapping_version: str = Field(..., min_length=1)
    semconv_version: str = Field(..., min_length=1)
    tenant_id: str
    project_id: str | None = None
    application_id: str | None = None
    trace_id: str
    span_id: str
    parent_span_id: str | None = None
    operation_type: OperationType
    started_at: str
    ended_at: str
    status: SpanStatus
    interaction_id: str | None = None
    evaluation_id: str | None = None
    provider_id: str | None = None
    model_id: str | None = None
    model_version: str | None = None
    usage: Usage = Field(default_factory=Usage)
    # Phase 4 (ADR-025 discovery): mirrors `schemas.normalized_log.NormalizedLog`'s
    # own typed fields exactly -- extracted from `service.namespace`/
    # `service.name`/`deployment.environment.name` (or the legacy
    # `deployment.environment`) resource attributes, the same recognized
    # keys and resolution rule logs already use
    # (`collector.processing.log_attribute_mapping.map_log_resource_attributes`).
    # A span missing these (older data, or a batch that never set them)
    # reads back as the explicit "Unknown" discovery value, never
    # silently dropped -- see `storage.postgres.backend.list_observed_services`.
    service_namespace: str | None = Field(None, max_length=256)
    service_name: str | None = Field(None, max_length=256)
    environment: str | None = Field(None, max_length=256)
    resource_attributes: dict[str, str] = Field(default_factory=dict)
    extension_attributes: dict[str, str] = Field(default_factory=dict)

    @model_validator(mode="after")
    def validate_schema_version(self) -> "NormalizedSpan":
        major = self.schema_version.split(".")[0]
        if major != SUPPORTED_SCHEMA_MAJOR_VERSION:
            raise ValueError(
                f"Unsupported schema version: {self.schema_version}. "
                f"Supported major version: {SUPPORTED_SCHEMA_MAJOR_VERSION}"
            )
        return self

    @model_validator(mode="after")
    def validate_trace_and_span_ids(self) -> "NormalizedSpan":
        _validate_otel_id(
            self.trace_id, pattern=_TRACE_ID_PATTERN, zero=_ZERO_TRACE_ID, field_name="trace_id"
        )
        _validate_otel_id(
            self.span_id, pattern=_SPAN_ID_PATTERN, zero=_ZERO_SPAN_ID, field_name="span_id"
        )
        if self.parent_span_id is not None and not _SPAN_ID_PATTERN.match(self.parent_span_id):
            raise ValueError("parent_span_id must be 16 lowercase hex characters")
        return self

    @model_validator(mode="after")
    def validate_ended_at_not_before_started_at(self) -> "NormalizedSpan":
        """A completed-span-only invariant plain JSON Schema cannot express
        (no cross-field timestamp comparison) but a Python model can --
        `contracts/README.md` documents this gap in the schema explicitly;
        this is where it is actually enforced."""
        started = datetime.fromisoformat(self.started_at.replace("Z", "+00:00"))
        ended = datetime.fromisoformat(self.ended_at.replace("Z", "+00:00"))
        if ended < started:
            raise ValueError(f"ended_at ({self.ended_at}) is before started_at ({self.started_at})")
        return self

    @model_validator(mode="after")
    def validate_bounded_attributes(self) -> "NormalizedSpan":
        for name, attrs in (
            ("resource_attributes", self.resource_attributes),
            ("extension_attributes", self.extension_attributes),
        ):
            if len(attrs) > MAX_BOUNDED_ATTRIBUTES:
                raise ValueError(f"{name} exceeds the {MAX_BOUNDED_ATTRIBUTES}-key bound")
        return self

    def canonical_content_hash(self) -> str:
        """ADR-021: "Duplicate detection compares canonical normalized
        content... Include all persisted semantic fields: tenant/project/
        application scope, trace/span/parent IDs, interaction/evaluation
        references, operation, timestamps, status, provider/model/version,
        usage/cost provenance, normalized resource/extensions, and
        mapping/semconv versions. Normalize absent optional fields
        consistently; sort map keys but preserve ordered array values.
        Receipt timestamps, processing counters and derived link state are
        excluded."

        `model_dump(mode="json")` on a field-sorted dict of exactly those
        fields, hashed with SHA-256 -- an exact replay (byte-for-byte same
        semantic content) always hashes identically; any semantic
        difference, however small, does not.

        Independent review (2026-11-25, finding 6): `service_namespace`/
        `service_name`/`environment` (Phase 4) only participate in this
        hash for a `mapping_version` in `_MAPPING_VERSIONS_WITH_SERVICE_FIELDS_IN_HASH`
        -- unconditionally including them broke exact-replay detection
        for every span normalized under an EARLIER mapping_version
        (whose stored `content_hash` was computed before these fields
        existed at all): an identical retry would recompute a DIFFERENT
        hash purely because the new keys are now present (even as
        `null`), surfacing as a spurious `CONFLICT` instead of the
        correct `DUPLICATE`. `collector.processing.otlp_attribute_mapping`
        mints a NEW `mapping_version` string for spans normalized going
        forward with these fields in scope -- `schemas` stays a pure
        data layer with no dependency on that module (`pyproject.toml`'s
        import-linter contract); this local, string-literal set is this
        schema's own record of which versions changed the hash shape."""
        semantic_fields: dict[str, object] = {
            "schema_version": self.schema_version,
            "mapping_version": self.mapping_version,
            "semconv_version": self.semconv_version,
            "tenant_id": self.tenant_id,
            "project_id": self.project_id,
            "application_id": self.application_id,
            "trace_id": self.trace_id,
            "span_id": self.span_id,
            "parent_span_id": self.parent_span_id,
            "operation_type": self.operation_type.value,
            "started_at": self.started_at,
            "ended_at": self.ended_at,
            "status": self.status.value,
            "interaction_id": self.interaction_id,
            "evaluation_id": self.evaluation_id,
            "provider_id": self.provider_id,
            "model_id": self.model_id,
            "model_version": self.model_version,
            "usage": self.usage.model_dump(mode="json"),
            "resource_attributes": self.resource_attributes,
            "extension_attributes": self.extension_attributes,
        }
        if self.mapping_version in _MAPPING_VERSIONS_WITH_SERVICE_FIELDS_IN_HASH:
            semantic_fields["service_namespace"] = self.service_namespace
            semantic_fields["service_name"] = self.service_name
            semantic_fields["environment"] = self.environment
        canonical = json.dumps(semantic_fields, sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(canonical.encode()).hexdigest()
