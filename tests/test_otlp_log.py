"""ADR-025: `collector.ingress.otlp_log`'s OTLP log parsing -- the log
analog of `tests/test_collector_otlp.py`'s own span-parsing unit tests,
but exercising `parse_log_record`/`parse_log_request_body` directly
(no HTTP layer; `tests/test_collector_ingress_logs.py` covers the route)."""

from datetime import datetime, timedelta, timezone

import pytest
from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import ExportLogsServiceRequest
from opentelemetry.proto.logs.v1.logs_pb2 import LogRecord as OtlpLogRecord
from opentelemetry.proto.resource.v1.resource_pb2 import Resource

from collector.ingress.otlp_log import LogParseError, parse_log_record, parse_log_request_body
from collector.processing.log_attribute_mapping import (
    map_log_resource_attributes,
    map_self_declared_log_scope,
)
from collector.processing.log_scope_mapping import ScopeMappingError, ServiceScopeBindings
from schemas.log_enums import CaptureMode, ContentAvailability, EventTimeSource, LogSeverity
from schemas.tenancy import TenantContext

TEST_KEY = b"\x11" * 32
OTHER_KEY = b"\x22" * 32
TENANT = TenantContext(
    tenant_id="t1",
    project_id="p1",
    application_id="a1",
    log_content_capture_grant=CaptureMode.FULL,
)
RECEIVED_AT = datetime(2026, 11, 23, 12, 0, 0, tzinfo=timezone.utc)
EMPTY_BINDINGS = ServiceScopeBindings.from_json(None)


def _resource(**attrs: str) -> Resource:
    resource = Resource()
    for key, value in attrs.items():
        kv = resource.attributes.add()
        kv.key = key
        kv.value.string_value = value
    return resource


def _mapped_resource(resource: Resource):
    return map_log_resource_attributes(resource.attributes)


def _record(
    *,
    body: str | None = None,
    body_kv: int | None = None,
    severity_number: int = 0,
    time_unix_nano: int = 0,
    observed_time_unix_nano: int = 0,
    trace_id: str = "",
    span_id: str = "",
) -> OtlpLogRecord:
    record = OtlpLogRecord()
    if body is not None:
        record.body.string_value = body
    elif body_kv is not None:
        record.body.int_value = body_kv
    record.severity_number = severity_number
    record.time_unix_nano = time_unix_nano
    record.observed_time_unix_nano = observed_time_unix_nano
    if trace_id:
        record.trace_id = bytes.fromhex(trace_id)
    if span_id:
        record.span_id = bytes.fromhex(span_id)
    return record


def _parse(record: OtlpLogRecord, resource: Resource | None = None, **overrides):
    kwargs = {
        "mapped_resource": _mapped_resource(resource or Resource()),
        "resource_self_declared": map_self_declared_log_scope((resource or Resource()).attributes),
        "tenant": TENANT,
        "bindings": EMPTY_BINDINGS,
        "active_scope_mapping_version": "v1",
        "retirement_keys": {"k1": TEST_KEY, "k2": OTHER_KEY},
        "active_retirement_key_id": "k1",
        "received_at": RECEIVED_AT,
    }
    kwargs.update(overrides)
    return parse_log_record(record, **kwargs)


class TestParseLogRequestBody:
    def test_malformed_body_raises(self) -> None:
        with pytest.raises(LogParseError):
            parse_log_request_body(b"not a valid protobuf message \xff\xfe")

    def test_groups_records_by_resource(self) -> None:
        request = ExportLogsServiceRequest()
        resource_logs = request.resource_logs.add()
        scope_logs = resource_logs.scope_logs.add()
        scope_logs.log_records.append(_record(body="hello"))
        scope_logs.log_records.append(_record(body="world"))
        batch = parse_log_request_body(request.SerializeToString())
        assert batch.total_log_count == 2
        assert len(batch.resource_groups) == 1


class TestParseLogRecord:
    def test_basic_string_body_record(self) -> None:
        record = _record(
            body="payment timed out",
            severity_number=17,
            time_unix_nano=1_763_769_600_500_000_000,
            observed_time_unix_nano=1_763_769_601_000_000_000,
            trace_id="0123456789abcdef0123456789abcdef",
            span_id="0123456789abcdef",
        )
        parsed = _parse(record)
        normalized = parsed.normalized_log
        assert normalized.tenant_id == "t1"
        assert normalized.project_id == "p1"
        assert normalized.application_id == "a1"
        assert normalized.severity == LogSeverity.ERROR
        assert normalized.trace_id == "0123456789abcdef0123456789abcdef"
        assert normalized.span_id == "0123456789abcdef"
        assert normalized.effective_event_time_source == EventTimeSource.EVENT
        assert normalized.event_time is not None
        assert normalized.capture_mode == CaptureMode.REDACTED
        assert normalized.body_status == ContentAvailability.REDACTED
        assert not parsed.unsupported_body
        assert parsed.content.body is None
        assert parsed.content.body_status == ContentAvailability.REDACTED

    def test_log_id_is_random_and_not_content_derived(self) -> None:
        record = _record(body="same content", observed_time_unix_nano=1)
        first = _parse(record)
        second = _parse(record)
        assert first.normalized_log.log_id != second.normalized_log.log_id

    def test_missing_event_time_falls_back_to_observed(self) -> None:
        record = _record(body="x", observed_time_unix_nano=1_763_769_601_000_000_000)
        parsed = _parse(record)
        assert parsed.normalized_log.event_time is None
        assert (
            parsed.normalized_log.effective_event_time_source == EventTimeSource.OBSERVED_FALLBACK
        )
        assert parsed.normalized_log.effective_event_time == parsed.normalized_log.observed_time

    def test_missing_observed_time_falls_back_to_receive_time(self) -> None:
        record = _record(body="x")
        parsed = _parse(record)
        assert parsed.normalized_log.observed_time.startswith("2026-11-23")

    def test_zero_severity_is_unspecified(self) -> None:
        record = _record(body="x", severity_number=0)
        parsed = _parse(record)
        assert parsed.normalized_log.severity is None

    @pytest.mark.parametrize(
        ("number", "expected"),
        [
            (1, LogSeverity.TRACE),
            (4, LogSeverity.TRACE),
            (5, LogSeverity.DEBUG),
            (8, LogSeverity.DEBUG),
            (9, LogSeverity.INFO),
            (12, LogSeverity.INFO),
            (13, LogSeverity.WARN),
            (16, LogSeverity.WARN),
            (17, LogSeverity.ERROR),
            (20, LogSeverity.ERROR),
            (21, LogSeverity.FATAL),
            (24, LogSeverity.FATAL),
            (25, None),
        ],
    )
    def test_severity_number_ranges(self, number: int, expected: LogSeverity | None) -> None:
        record = _record(body="x", severity_number=number)
        parsed = _parse(record)
        assert parsed.normalized_log.severity == expected

    def test_empty_trace_and_span_id_are_omitted(self) -> None:
        record = _record(body="x")
        parsed = _parse(record)
        assert parsed.normalized_log.trace_id is None
        assert parsed.normalized_log.span_id is None

    def test_non_string_body_is_unsupported_and_accepted(self) -> None:
        record = _record(body_kv=42)
        parsed = _parse(record)
        assert parsed.unsupported_body
        assert parsed.normalized_log.body_status == ContentAvailability.NOT_CAPTURED
        assert parsed.content.body_status == ContentAvailability.NOT_CAPTURED

    def test_absent_body_is_not_captured_and_not_unsupported(self) -> None:
        record = _record()
        parsed = _parse(record)
        assert not parsed.unsupported_body
        assert parsed.normalized_log.body_status == ContentAvailability.NOT_CAPTURED

    def test_none_tenant_grant_forces_not_captured_even_for_string_body(self) -> None:
        record = _record(body="x")
        tenant = TenantContext(
            tenant_id="t1",
            project_id="p1",
            application_id="a1",
            log_content_capture_grant=CaptureMode.NONE,
        )
        parsed = _parse(record, tenant=tenant)
        assert parsed.normalized_log.capture_mode == CaptureMode.NONE
        assert parsed.normalized_log.body_status == ContentAvailability.NOT_CAPTURED

    def test_retirement_check_hmacs_cover_every_configured_key(self) -> None:
        record = _record(body="x", observed_time_unix_nano=1)
        parsed = _parse(record)
        key_ids = {key_id for key_id, _ in parsed.retirement_check_hmacs}
        assert key_ids == {"k1", "k2"}

    def test_active_key_hmac_matches_the_stored_retirement_hmac(self) -> None:
        record = _record(body="x", observed_time_unix_nano=1)
        parsed = _parse(record)
        active_pair = dict(parsed.retirement_check_hmacs)["k1"]
        assert parsed.normalized_log.retirement_hmac == active_pair
        assert parsed.normalized_log.retirement_key_id == "k1"

    def test_identical_semantic_content_produces_the_same_retirement_hmac(self) -> None:
        record = _record(
            body="same",
            observed_time_unix_nano=1_763_769_601_000_000_000,
            severity_number=17,
        )
        first = _parse(record)
        second = _parse(record)
        assert first.normalized_log.retirement_hmac == second.normalized_log.retirement_hmac

    def test_environment_attribute_conflict_rejects(self) -> None:
        resource = _resource(
            **{
                "deployment.environment.name": "prod",
                "deployment.environment": "staging",
            }
        )
        record = _record(body="x", observed_time_unix_nano=1)
        with pytest.raises(ScopeMappingError):
            _parse(record, resource=resource)

    def test_self_declared_project_conflict_rejects(self) -> None:
        record = _record(body="x", observed_time_unix_nano=1)
        kv = record.attributes.add()
        kv.key = "factlama.project_id"
        kv.value.string_value = "different-project"
        with pytest.raises(ScopeMappingError):
            _parse(record)

    def test_dropped_attribute_count(self) -> None:
        record = _record(body="x", observed_time_unix_nano=1)
        kv = record.attributes.add()
        kv.key = "some.unrecognized.key"
        kv.value.string_value = "value"
        parsed = _parse(record)
        assert parsed.dropped_attribute_count == 1

    def test_conflicting_resource_scope_attribute_rejects(self) -> None:
        """Independent review (2026-11-23): the original version only
        checked the log RECORD's own self-declared scope attributes --
        a RESOURCE declaring a different factlama.project_id went
        unchecked entirely, contradicting the documented resource-
        attribute conflict rule."""
        resource = _resource(**{"factlama.project_id": "other-project"})
        with pytest.raises(ScopeMappingError):
            _parse(_record(body="hello"), resource=resource)

    def test_missing_producer_observed_timestamp_has_stable_retirement_identity(self) -> None:
        """Independent review (2026-11-23): when the producer omits
        observed_time_unix_nano, the collector's own receive-time
        fallback must never enter the retirement identity -- otherwise
        the identical record gets a different retirement_hmac on every
        submission, silently bypassing retirement after repackaging or
        digest-window expiry."""
        record = _record(body="retired content", time_unix_nano=1_000_000)
        first = _parse(record, received_at=RECEIVED_AT)
        replay = _parse(record, received_at=RECEIVED_AT + timedelta(seconds=1))
        assert first.retirement_check_hmacs == replay.retirement_check_hmacs
        assert first.normalized_log.retirement_hmac == replay.normalized_log.retirement_hmac
        # The STORED observed_time field itself is unaffected -- it still
        # reflects each call's own receive time, just never feeds the
        # identity.
        assert first.normalized_log.observed_time != replay.normalized_log.observed_time
