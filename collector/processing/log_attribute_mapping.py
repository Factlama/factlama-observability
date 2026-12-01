"""ADR-025 Section 2: recognized-attribute extraction for one OTLP log
record's resource and the record's own self-declared scope attributes.

Extraction only -- deliberately contains no conflict/resolution decision:
those live in `collector.processing.log_scope_mapping`, which consumes
this module's output. Logs carry no GenAI operation/model attributes the
way spans do (`collector.processing.otlp_attribute_mapping`'s own
`RECOGNIZED_ATTRIBUTE_KEYS`), so this is a smaller, log-specific table,
not a reuse of that one.
"""

from collections.abc import Iterable
from dataclasses import dataclass

from opentelemetry.proto.common.v1.common_pb2 import AnyValue, KeyValue

RECOGNIZED_LOG_RESOURCE_ATTRIBUTE_KEYS = frozenset(
    {"service.namespace", "service.name", "deployment.environment.name", "deployment.environment"}
)
RECOGNIZED_LOG_RECORD_ATTRIBUTE_KEYS = frozenset({"factlama.project_id", "factlama.application_id"})


def _as_dict(attributes: Iterable[KeyValue]) -> dict[str, AnyValue]:
    return {kv.key: kv.value for kv in attributes}


def _str_value(value: AnyValue | None) -> str | None:
    if value is not None and value.HasField("string_value"):
        return value.string_value
    return None


@dataclass(frozen=True)
class MappedLogResourceAttributes:
    """`environment_conflict=True` means `deployment.environment.name`
    (current) and the legacy `deployment.environment` disagreed -- this
    function only detects and reports that; the caller
    (`log_scope_mapping.check_environment_conflict`) is what rejects
    `CONFLICTING_ENVIRONMENT_ATTRIBUTES`."""

    service_namespace: str | None
    service_name: str | None
    environment: str | None
    environment_conflict: bool


def map_log_resource_attributes(attributes: Iterable[KeyValue]) -> MappedLogResourceAttributes:
    """Extracts `service_namespace`/`service_name`/`environment` from one
    `ResourceLogs`' own resource attributes."""
    attrs = _as_dict(attributes)
    service_namespace = _str_value(attrs.get("service.namespace"))
    service_name = _str_value(attrs.get("service.name"))
    current_env = _str_value(attrs.get("deployment.environment.name"))
    legacy_env = _str_value(attrs.get("deployment.environment"))
    conflict = current_env is not None and legacy_env is not None and current_env != legacy_env
    environment = current_env if current_env is not None else legacy_env
    return MappedLogResourceAttributes(
        service_namespace=service_namespace,
        service_name=service_name,
        environment=environment,
        environment_conflict=conflict,
    )


@dataclass(frozen=True)
class SelfDeclaredLogScope:
    """This log record's own `factlama.project_id`/`factlama.application_id`
    attributes, if supplied -- read-only; the caller
    (`log_scope_mapping.check_self_declared_scope_agreement`) decides
    whether they conflict with the resolved scope."""

    project_id: str | None
    application_id: str | None


def map_self_declared_log_scope(attributes: Iterable[KeyValue]) -> SelfDeclaredLogScope:
    attrs = _as_dict(attributes)
    return SelfDeclaredLogScope(
        project_id=_str_value(attrs.get("factlama.project_id")),
        application_id=_str_value(attrs.get("factlama.application_id")),
    )
