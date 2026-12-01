"""ADR-025: OTLP/HTTP Protobuf log ingestion (`docs/collector.md`'s log
ingress implementation profile). Parses one `ExportLogsServiceRequest`,
resolves scope via `collector.processing.log_scope_mapping`, computes
retirement identity via `collector.processing.log_retirement_identity`,
and reports per-record accept/reject outcomes for
`collector/ingress/app.py`'s route to build an `ExportLogsServiceResponse`
from.

A log record that fails to normalize is counted as rejected and the
batch continues -- one bad record never fails the whole request (OTLP's
own `partial_success` semantics, the same discipline the trace route
already applies).
"""

from __future__ import annotations

import secrets
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone

from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import ExportLogsServiceRequest
from opentelemetry.proto.logs.v1.logs_pb2 import LogRecord as OtlpLogRecord
from opentelemetry.proto.resource.v1.resource_pb2 import Resource
from pydantic import ValidationError

from collector.processing.log_attribute_mapping import (
    RECOGNIZED_LOG_RECORD_ATTRIBUTE_KEYS,
    MappedLogResourceAttributes,
    SelfDeclaredLogScope,
    map_self_declared_log_scope,
)
from collector.processing.log_retirement_identity import RetirementFields, retirement_hmac
from collector.processing.log_scope_mapping import (
    ScopeMappingError,
    ServiceScopeBindings,
    check_environment_conflict,
    check_self_declared_scope_agreement,
    resolve_log_scope,
)
from collector.processing.log_structured_capture import (
    CaptureOutcome,
    CaptureTemplateRegistry,
    capture_from_body,
    is_structured_capture_envelope,
    structured_retirement_body,
)
from schemas.log_capture_policy import effective_log_content_capture_mode
from schemas.log_content import LogContent
from schemas.log_enums import CaptureMode, ContentAvailability, EventTimeSource, LogSeverity
from schemas.normalized_log import NormalizedLog
from schemas.tenancy import TenantContext
from storage.logs import RetirementIdentityRepresentation

MAPPING_VERSION = "factlama-log-1"
SEMCONV_VERSION = "1.37.0"

_EMPTY_REGISTRY = CaptureTemplateRegistry({}, {})
"""Used when no registry is supplied at all. Resolves every template_id
to TEMPLATE_UNKNOWN, so an unconfigured caller behaves exactly like one
whose operator never registered a template -- never a crash, and never
an accidental capture."""


class LogParseError(ValueError):
    """Raised for any one log record that cannot be normalized -- the
    caller counts this record as rejected and continues the batch.
    Also raised for a fully malformed (undecodable) request body, which
    is a batch-level failure instead, identical to the trace route's own
    `SpanParseError`."""


@dataclass(frozen=True)
class ParsedLogBatch:
    """One `ExportLogsServiceRequest`'s records, grouped under their own
    resource. `total_log_count` is computed before any per-record
    parsing, so the batch-size limit can be enforced up front."""

    resource_groups: list[tuple[Resource, list[OtlpLogRecord]]] = field(default_factory=list)
    total_log_count: int = 0


def parse_log_request_body(body: bytes) -> ParsedLogBatch:
    """Raises `LogParseError` only for a fully malformed (undecodable)
    request body -- a batch-level failure, never a per-record one."""
    request = ExportLogsServiceRequest()
    try:
        request.ParseFromString(body)
    except Exception as exc:
        raise LogParseError(f"malformed OTLP Protobuf body: {exc}") from exc

    groups: list[tuple[Resource, list[OtlpLogRecord]]] = []
    total = 0
    for resource_logs in request.resource_logs:
        records: list[OtlpLogRecord] = []
        for scope_logs in resource_logs.scope_logs:
            records.extend(scope_logs.log_records)
        groups.append((resource_logs.resource, records))
        total += len(records)
    return ParsedLogBatch(resource_groups=groups, total_log_count=total)


def _hex_id_or_none(raw: bytes) -> str | None:
    """OTLP's own zero-value convention: empty bytes means "not set",
    omitted (never the literal all-zero hex string) -- ADR-025:
    "uncorrelated logs must remain usable.\""""
    return raw.hex() if raw else None


def _nanos_to_iso(nanos: int) -> str:
    """`docs/collector.md`: truncate (never round) nanoseconds to
    microseconds -- the identical precision rule the trace route already
    applies."""
    micros = nanos // 1_000
    return (datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(microseconds=micros)).isoformat()


def _datetime_to_nanos(value: datetime) -> int:
    epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
    return int((value - epoch).total_seconds() * 1_000_000) * 1_000


# OTel's own documented SeverityNumber ranges (opentelemetry.proto.logs.v1.
# SeverityNumber): 1-4 TRACE, 5-8 DEBUG, 9-12 INFO, 13-16 WARN, 17-20
# ERROR, 21-24 FATAL. 0, or any value outside 1-24, is UNSPECIFIED --
# never guessed, normalizes to None (ADR-025: "preserve absent severity
# as unknown").
def _severity_number_to_text(severity_number: int) -> LogSeverity | None:
    if 1 <= severity_number <= 4:
        return LogSeverity.TRACE
    if 5 <= severity_number <= 8:
        return LogSeverity.DEBUG
    if 9 <= severity_number <= 12:
        return LogSeverity.INFO
    if 13 <= severity_number <= 16:
        return LogSeverity.WARN
    if 17 <= severity_number <= 20:
        return LogSeverity.ERROR
    if 21 <= severity_number <= 24:
        return LogSeverity.FATAL
    return None


def _random_log_id() -> str:
    """Server-assigned, from a CSPRNG -- deliberately NOT derived from
    this record's own content (`contracts/v0.1/schemas/
    normalized_log.schema.json`'s own `log_id` description: an earlier
    draft that derived it from content was rejected as a disclosure
    channel)."""
    return f"log_{secrets.token_hex(16)}"


@dataclass(frozen=True)
class ParsedLogRecord:
    normalized_log: NormalizedLog
    content: LogContent
    retirement_identity_aliases: tuple[tuple[str, str, RetirementIdentityRepresentation], ...]
    """Every configured retirement key's own `(key_id, hmac,
    representation)` for this record's semantic fields -- one per key per
    identity SHAPE. The storage layer tests every hmac here against
    `log_retired_identities` for its ingestion-time `CONTENT_RETIRED`
    check (`docs/collector.md`: checked against every RETAINED key, not
    just the active one) and persists each with its label, which governs
    what the alias may later be used FOR
    (`storage.logs.RetirementIdentityRepresentation`). Distinct from
    `normalized_log.retirement_hmac`/`retirement_key_id`, which stores
    only the ACTIVE key's own `CURRENT` pair."""
    unsupported_body: bool
    dropped_attribute_count: int

    @property
    def retirement_check_hmacs(self) -> tuple[tuple[str, str], ...]:
        """Every `(key_id, hmac)` the storage layer must test against
        `log_retired_identities` -- both representations, since a
        retirement journaled against a genuine pre-item-2 identity must
        still block a record replayed after rollout. Mirrors
        `storage.logs.LogIngestionCandidate.retirement_check_hmacs`."""
        return tuple(
            (key_id, hmac_value) for key_id, hmac_value, _ in self.retirement_identity_aliases
        )


def parse_log_record(
    otlp_record: OtlpLogRecord,
    *,
    mapped_resource: MappedLogResourceAttributes,
    resource_self_declared: SelfDeclaredLogScope,
    tenant: TenantContext,
    bindings: ServiceScopeBindings,
    active_scope_mapping_version: str,
    retirement_keys: dict[str, bytes],
    active_retirement_key_id: str,
    received_at: datetime,
    capture_templates: CaptureTemplateRegistry | None = None,
    capture_enabled: bool = False,
) -> ParsedLogRecord:
    """Raises `LogParseError` for a structural/validation problem, or
    `collector.processing.log_scope_mapping.ScopeMappingError` (itself a
    `ValueError`, so a caller that only catches `LogParseError` must
    catch this too -- `collector/ingress/app.py` catches both, mapping
    each `ScopeMappingError.reason` directly into `LogIngestionDiagnostics`)
    for any scope/environment conflict.

    Independent review (2026-11-23): the original version only checked
    the LOG RECORD's own `factlama.project_id`/`application_id`
    attributes against the resolved scope, never the RESOURCE's --
    `resource_self_declared` (the resource's own self-declared scope,
    extracted once per resource group by the caller, same as
    `mapped_resource`) is now checked too. Checking each source
    independently against the single resolved value is sufficient to
    also catch a resource-vs-record disagreement: if the two disagree
    with each other, at most one of them can equal `resolved`, so the
    other is caught by its own check."""
    check_environment_conflict(mapped_resource)
    resolved = resolve_log_scope(
        tenant,
        service_namespace=mapped_resource.service_namespace,
        service_name=mapped_resource.service_name,
        bindings=bindings,
        active_version=active_scope_mapping_version,
    )
    check_self_declared_scope_agreement(resource_self_declared, resolved)
    self_declared = map_self_declared_log_scope(otlp_record.attributes)
    check_self_declared_scope_agreement(self_declared, resolved)

    dropped_attribute_count = len(
        {kv.key for kv in otlp_record.attributes} - RECOGNIZED_LOG_RECORD_ATTRIBUTE_KEYS
    )

    severity = _severity_number_to_text(otlp_record.severity_number)

    # Independent review (2026-11-23): the retirement identity must encode
    # whether the PRODUCER actually supplied observed_time_unix_nano,
    # never the collector's own non-deterministic receive-time stand-in --
    # otherwise the identical record, received again after the collector
    # happened to pick a different receive time (a genuine retry after
    # the 24h digest window, or repackaged into a different batch), gets
    # a different retirement_hmac every time, silently bypassing
    # retirement. `producer_observed_nanos` (None when genuinely absent)
    # is what RetirementFields uses below; `observed_nanos`/
    # `observed_time_iso` (receive-time fallback when absent) remain the
    # STORED/display value on NormalizedLog.observed_time -- that field's
    # own "always present" contract is unaffected, only the identity is.
    producer_observed_nanos: int | None = (
        otlp_record.observed_time_unix_nano if otlp_record.observed_time_unix_nano != 0 else None
    )
    observed_nanos = (
        producer_observed_nanos
        if producer_observed_nanos is not None
        else _datetime_to_nanos(received_at)
    )
    observed_time_iso = _nanos_to_iso(observed_nanos)

    if otlp_record.time_unix_nano != 0:
        event_time_iso: str | None = _nanos_to_iso(otlp_record.time_unix_nano)
        effective_event_time = event_time_iso
        effective_event_time_source = EventTimeSource.EVENT
        event_time_nanos: int | None = otlp_record.time_unix_nano
    else:
        event_time_iso = None
        effective_event_time = observed_time_iso
        effective_event_time_source = EventTimeSource.OBSERVED_FALLBACK
        event_time_nanos = None

    body_kind = otlp_record.body.WhichOneof("value") if otlp_record.HasField("body") else None
    registry = capture_templates if capture_templates is not None else _EMPTY_REGISTRY
    # ADR-025 Phase 4 item 2: a body attempting the approved structured
    # capture profile is recognized before the ordinary body-kind
    # classification -- it is a `kvlist_value`, which would otherwise be
    # counted as an unsupported body kind. Only a body naming NEITHER
    # recognized key is "not using this profile."
    structured_attempt = otlp_record.HasField("body") and is_structured_capture_envelope(
        otlp_record.body
    )
    unsupported_body = body_kind not in (None, "string_value") and not structured_attempt

    # ADR-025 Section 4: the producer's own "request" has no explicit
    # OTLP wire field for logs -- a producer that sends a body is treated
    # as implicitly requesting the richest available capture (FULL); the
    # tenant grant and platform ceiling are the real limiting factors.
    #
    # Independent review (2026-11-27, finding 4): resolved FIRST, before
    # any validation or rendering. The approved profile requires the grant
    # to stop validation and rendering, not merely to discard the result
    # afterward -- under a non-content-bearing grant the capture validator
    # is never called at all.
    effective_capture_mode = effective_log_content_capture_mode(
        requested=CaptureMode.FULL, tenant_grant=tenant.log_content_capture_grant
    )
    content_bearing = effective_capture_mode not in (CaptureMode.NONE, CaptureMode.METADATA_ONLY)

    capture: CaptureOutcome | None = None
    if structured_attempt and content_bearing and capture_enabled:
        capture = capture_from_body(registry, otlp_record.body)

    # The RENDERED text, used only for storage.
    rendered_body = capture.rendered_text if capture is not None else None

    # The retirement-identity body, deliberately a DIFFERENT value
    # (independent review, 2026-11-27, finding 1). For a structured
    # attempt it is derived from the submitted envelope alone, so the
    # permanent identity never shifts when capture is enabled, a template
    # is edited, or a template is withdrawn. `legacy_identity_body` is the
    # pre-item-2 representation of the same record (a structured body was
    # an unsupported kind then, so its identity carried no body at all);
    # it is CHECKED against existing tombstones but never stored, so a
    # record retired before this profile shipped still matches after
    # rollout.
    identity_body: str | None = None
    structured_identity_body: str | None = None
    check_legacy_identity = False
    if structured_attempt:
        # Independent review (2026-11-27, finding 2): the envelope JSON
        # goes in its OWN identity field, never in `body` -- a plain-text
        # body equal to that JSON must not share an HMAC with it.
        structured_identity_body = structured_retirement_body(otlp_record.body)
        check_legacy_identity = True
    elif body_kind == "string_value":
        identity_body = otlp_record.body.string_value

    if content_bearing and structured_attempt:
        # The only new reachable outcome is PRESENT; an oversized render is
        # NOT_CAPTURED ("Oversized bodies are NOT_CAPTURED, not truncated
        # and called complete", Section 6); every other rejection -- and a
        # capture path that is configured off -- is REDACTED, fail-closed,
        # the same label ordinary unsanitizable free text already gets.
        if capture is None:
            body_status = ContentAvailability.REDACTED
        elif capture.rendered_text is not None:
            body_status = ContentAvailability.PRESENT
        elif capture.oversized:
            body_status = ContentAvailability.NOT_CAPTURED
        else:
            body_status = ContentAvailability.REDACTED
    elif not content_bearing:
        # No content-bearing grant: never captured, whatever the body is.
        body_status = ContentAvailability.NOT_CAPTURED
    elif body_kind != "string_value":
        # Unsupported type or genuinely absent: never captured, regardless
        # of capture_mode -- docs/collector.md: "accepted, full stop."
        body_status = ContentAvailability.NOT_CAPTURED
    else:
        # Ordinary free text: still whole-body withholding. This profile
        # creates no sanitizer for arbitrary text.
        body_status = ContentAvailability.REDACTED

    trace_id = _hex_id_or_none(otlp_record.trace_id)
    span_id = _hex_id_or_none(otlp_record.span_id)

    fields = RetirementFields(
        tenant_id=tenant.tenant_id,
        project_id=resolved.project_id,
        application_id=resolved.application_id,
        trace_id=trace_id,
        span_id=span_id,
        time_unix_nano=event_time_nanos,
        observed_time_unix_nano=producer_observed_nanos,
        severity_number=otlp_record.severity_number or None,
        body=identity_body,
        structured_body=structured_identity_body,
    )
    # Independent review (2026-11-27, finding 1): BOTH representations are
    # persisted as aliases, not merely checked at ingestion. A record
    # ingested before item 2 carried no identity body at all, so the
    # pre-item-2 shape is what links an old row to its newly-captured
    # duplicate -- without storing it, deleting the old row left the
    # duplicate's ciphertext live, because deletion resolves STORED
    # aliases only.
    #
    # Independent review (round 4, same date, finding 1, High): each one
    # is LABELED with the shape it was computed over, because the two
    # shapes have very different precision. The pre-item-2 shape erases
    # the body, so every structured record sharing this scope, these
    # timestamps and this severity has the SAME pre-item-2 hmac -- here,
    # unavoidably, since that is what the pre-rollout identity genuinely
    # was. Stored unlabeled it made those records interchangeable for
    # retirement: deleting one deleted the others and blocked their
    # re-ingestion. The label keeps it match-only.
    identity_candidates: list[tuple[RetirementFields, RetirementIdentityRepresentation]] = [
        (fields, RetirementIdentityRepresentation.CURRENT)
    ]
    if check_legacy_identity:
        identity_candidates.append(
            (
                replace(fields, body=None, structured_body=None),
                RetirementIdentityRepresentation.PRE_ITEM2,
            )
        )
    retirement_identity_aliases = tuple(
        (key_id, retirement_hmac(key, candidate), representation)
        for key_id, key in retirement_keys.items()
        for candidate, representation in identity_candidates
    )
    active_hmac = retirement_hmac(retirement_keys[active_retirement_key_id], fields)

    try:
        normalized = NormalizedLog(
            mapping_version=MAPPING_VERSION,
            semconv_version=SEMCONV_VERSION,
            scope_mapping_version=resolved.scope_mapping_version,
            log_id=_random_log_id(),
            retirement_hmac=active_hmac,
            retirement_key_id=active_retirement_key_id,
            tenant_id=tenant.tenant_id,
            project_id=resolved.project_id,
            application_id=resolved.application_id,
            observed_time=observed_time_iso,
            event_time=event_time_iso,
            effective_event_time=effective_event_time,
            effective_event_time_source=effective_event_time_source,
            service_namespace=mapped_resource.service_namespace,
            service_name=mapped_resource.service_name,
            environment=mapped_resource.environment,
            trace_id=trace_id,
            span_id=span_id,
            severity=severity,
            capture_mode=effective_capture_mode,
            body_status=body_status,
        )
    except ValidationError as exc:
        raise LogParseError("log record failed normalized-log validation") from exc

    content = LogContent(
        tenant_id=normalized.tenant_id,
        project_id=normalized.project_id,
        application_id=normalized.application_id,
        log_id=normalized.log_id,
        capture_mode=effective_capture_mode,
        captured_at=received_at.isoformat(),
        body_status=body_status,
        # The collector's own rendered output, only when this record
        # resolved PRESENT. `LogContent.body` is plaintext here and is
        # encrypted by the storage layer before it ever reaches a durable
        # row (`storage.postgres.backend._log_content_to_row`); it is
        # never logged, never echoed in a response, and never persisted
        # in the clear.
        body=rendered_body if body_status == ContentAvailability.PRESENT else None,
    )

    return ParsedLogRecord(
        normalized_log=normalized,
        content=content,
        retirement_identity_aliases=retirement_identity_aliases,
        unsupported_body=unsupported_body,
        dropped_attribute_count=dropped_attribute_count,
    )


__all__ = [
    "LogParseError",
    "ParsedLogBatch",
    "ParsedLogRecord",
    "ScopeMappingError",
    "parse_log_record",
    "parse_log_request_body",
]
