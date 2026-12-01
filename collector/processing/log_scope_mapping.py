"""ADR-025 Section 2: service-to-application scope mapping
(`docs/collector.md`'s "Scope resolution" section) -- a direct
implementation of the already-accepted, already-precisely-specified
algorithm; no design decisions are made in this module.

`FACTLAMA_SERVICE_SCOPE_BINDINGS` is a JSON object keyed by an opaque
`scope_mapping_version` string: `{"<version>": {"bindings": [{"tenant_id",
"service_namespace": str|null, "service_name", "project_id",
"application_id"}, ...]}}`. `FACTLAMA_SERVICE_SCOPE_ACTIVE_MAPPING_VERSION`
names which version new ingestion resolves against. A lookup matches
`tenant_id` and `service_name` exactly, and `service_namespace` by strict
equality (`None` matches only `None`, never `""`).
"""

from __future__ import annotations

import json
from dataclasses import dataclass

from collector.processing.log_attribute_mapping import (
    MappedLogResourceAttributes,
    SelfDeclaredLogScope,
)
from schemas.log_enums import LogIngestionRejectionReason
from schemas.tenancy import TenantContext

CREDENTIAL_FIXED_SCOPE_MAPPING_VERSION = "credential-fixed"
"""ADR-025 Section 2: a reserved literal, never a real version string --
stamped when the credential's own fixed project/application scope is
used directly, regardless of whether a binding also happens to exist for
this record's service identity (one is, at most, consulted for the
conflict check below, never to determine the value in that case)."""


class ScopeMappingError(ValueError):
    """Raised for any rejected scope/environment resolution. `reason` is
    the bounded `LogIngestionRejectionReason` the caller reports in
    `LogIngestionDiagnostics`."""

    def __init__(self, reason: LogIngestionRejectionReason, message: str) -> None:
        super().__init__(message)
        self.reason = reason


@dataclass(frozen=True)
class ServiceScopeBinding:
    tenant_id: str
    service_namespace: str | None
    service_name: str
    project_id: str
    application_id: str


class ServiceScopeBindings:
    """Parsed `FACTLAMA_SERVICE_SCOPE_BINDINGS`, loaded once per process
    (`collector.ingress.settings.Settings.__init__`)."""

    def __init__(self, versions: dict[str, list[ServiceScopeBinding]]) -> None:
        self._versions = versions

    @classmethod
    def from_json(cls, raw: str | None) -> ServiceScopeBindings:
        if not raw:
            return cls({})
        parsed: dict[str, dict[str, list[dict[str, str | None]]]] = json.loads(raw)
        versions: dict[str, list[ServiceScopeBinding]] = {}
        for version, body in parsed.items():
            bindings = [
                ServiceScopeBinding(
                    tenant_id=str(entry["tenant_id"]),
                    service_namespace=(
                        None
                        if entry.get("service_namespace") is None
                        else str(entry["service_namespace"])
                    ),
                    service_name=str(entry["service_name"]),
                    project_id=str(entry["project_id"]),
                    application_id=str(entry["application_id"]),
                )
                for entry in body.get("bindings", [])
            ]
            versions[version] = bindings
        return cls(versions)

    def lookup(
        self, version: str, *, tenant_id: str, service_namespace: str | None, service_name: str
    ) -> ServiceScopeBinding | None:
        for binding in self._versions.get(version, []):
            if (
                binding.tenant_id == tenant_id
                and binding.service_namespace == service_namespace
                and binding.service_name == service_name
            ):
                return binding
        return None


@dataclass(frozen=True)
class ResolvedLogScope:
    project_id: str
    application_id: str
    scope_mapping_version: str


def resolve_log_scope(
    tenant: TenantContext,
    *,
    service_namespace: str | None,
    service_name: str | None,
    bindings: ServiceScopeBindings,
    active_version: str,
) -> ResolvedLogScope:
    """The 3-case algorithm, `docs/collector.md`'s "Scope resolution"
    section. `service_name` is required for a binding lookup to mean
    anything; a record with no `service.name` resource attribute at all
    can still resolve via case 1 (fully narrowed, no lookup needed) but
    never via case 2/3, where it is `AMBIGUOUS_SCOPE_MAPPING` -- there is
    no service identity to look a binding up by."""
    if tenant.project_id is not None and tenant.application_id is not None:
        # Case 1: fully narrowed -- the credential's own scope is used
        # directly. A binding is, at most, a conflict check.
        if service_name is not None:
            binding = bindings.lookup(
                active_version,
                tenant_id=tenant.tenant_id,
                service_namespace=service_namespace,
                service_name=service_name,
            )
            if binding is not None and (
                binding.project_id != tenant.project_id
                or binding.application_id != tenant.application_id
            ):
                raise ScopeMappingError(
                    LogIngestionRejectionReason.CONFLICTING_SCOPE_MAPPING,
                    "configured service-scope binding disagrees with the credential's own "
                    "authorized project/application",
                )
        return ResolvedLogScope(
            project_id=tenant.project_id,
            application_id=tenant.application_id,
            scope_mapping_version=CREDENTIAL_FIXED_SCOPE_MAPPING_VERSION,
        )

    if tenant.project_id is not None:
        # Case 2: project-scoped only -- a binding is required to supply
        # the missing application_id.
        if service_name is None:
            raise ScopeMappingError(
                LogIngestionRejectionReason.AMBIGUOUS_SCOPE_MAPPING,
                "no service.name attribute to resolve a service-scope binding against",
            )
        binding = bindings.lookup(
            active_version,
            tenant_id=tenant.tenant_id,
            service_namespace=service_namespace,
            service_name=service_name,
        )
        if binding is None:
            raise ScopeMappingError(
                LogIngestionRejectionReason.AMBIGUOUS_SCOPE_MAPPING,
                "no configured service-scope binding supplies the application_id this "
                "project-scoped credential's service identity needs",
            )
        if binding.project_id != tenant.project_id:
            raise ScopeMappingError(
                LogIngestionRejectionReason.CONFLICTING_SCOPE_MAPPING,
                "configured service-scope binding's project_id disagrees with the "
                "credential's own authorized project",
            )
        return ResolvedLogScope(
            project_id=tenant.project_id,
            application_id=binding.application_id,
            scope_mapping_version=active_version,
        )

    # Case 3: tenant-wide -- a binding supplies both project_id and
    # application_id.
    if service_name is None:
        raise ScopeMappingError(
            LogIngestionRejectionReason.AMBIGUOUS_SCOPE_MAPPING,
            "no service.name attribute to resolve a service-scope binding against",
        )
    binding = bindings.lookup(
        active_version,
        tenant_id=tenant.tenant_id,
        service_namespace=service_namespace,
        service_name=service_name,
    )
    if binding is None:
        raise ScopeMappingError(
            LogIngestionRejectionReason.AMBIGUOUS_SCOPE_MAPPING,
            "no configured service-scope binding exists for this tenant-wide credential's "
            "service identity",
        )
    return ResolvedLogScope(
        project_id=binding.project_id,
        application_id=binding.application_id,
        scope_mapping_version=active_version,
    )


def check_environment_conflict(mapped_resource: MappedLogResourceAttributes) -> None:
    """Raises `CONFLICTING_ENVIRONMENT_ATTRIBUTES` when
    `deployment.environment.name` and the legacy `deployment.environment`
    disagreed on this record's resource."""
    if mapped_resource.environment_conflict:
        raise ScopeMappingError(
            LogIngestionRejectionReason.CONFLICTING_ENVIRONMENT_ATTRIBUTES,
            "deployment.environment.name disagrees with the legacy deployment.environment",
        )


def check_self_declared_scope_agreement(
    self_declared: SelfDeclaredLogScope, resolved: ResolvedLogScope
) -> None:
    """Raises `CONFLICTING_SCOPE_MAPPING` when this log record's own
    `factlama.project_id`/`factlama.application_id` attributes disagree
    with the already-resolved scope. These attributes never themselves
    supply the scope for logs (unlike spans' own
    `otlp_attribute_mapping.check_scope_agreement`) -- ADR-025 Section 2
    resolves log scope exclusively via the service-to-application
    binding mechanism above; a self-declared attribute here is checked
    for disagreement only, never trusted to fill a gap."""
    if (
        self_declared.project_id is not None and self_declared.project_id != resolved.project_id
    ) or (
        self_declared.application_id is not None
        and self_declared.application_id != resolved.application_id
    ):
        raise ScopeMappingError(
            LogIngestionRejectionReason.CONFLICTING_SCOPE_MAPPING,
            "factlama.project_id/application_id attribute disagrees with the resolved scope",
        )
