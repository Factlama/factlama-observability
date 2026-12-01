"""ADR-025 Section 2: the 3-case scope-resolution algorithm and its two
conflict checks."""

import pytest

from collector.processing.log_attribute_mapping import (
    MappedLogResourceAttributes,
    SelfDeclaredLogScope,
)
from collector.processing.log_scope_mapping import (
    CREDENTIAL_FIXED_SCOPE_MAPPING_VERSION,
    ScopeMappingError,
    ServiceScopeBindings,
    check_environment_conflict,
    check_self_declared_scope_agreement,
    resolve_log_scope,
)
from schemas.log_enums import LogIngestionRejectionReason
from schemas.tenancy import TenantContext

ACTIVE_VERSION = "v1"


def _bindings(*entries: dict) -> ServiceScopeBindings:
    import json

    return ServiceScopeBindings.from_json(json.dumps({ACTIVE_VERSION: {"bindings": list(entries)}}))


class TestFullyNarrowedCredential:
    def test_uses_credential_scope_directly_with_no_binding(self) -> None:
        tenant = TenantContext(tenant_id="t1", project_id="p1", application_id="a1")
        resolved = resolve_log_scope(
            tenant,
            service_namespace=None,
            service_name="svc",
            bindings=_bindings(),
            active_version=ACTIVE_VERSION,
        )
        assert resolved.project_id == "p1"
        assert resolved.application_id == "a1"
        assert resolved.scope_mapping_version == CREDENTIAL_FIXED_SCOPE_MAPPING_VERSION

    def test_agreeing_binding_is_accepted(self) -> None:
        tenant = TenantContext(tenant_id="t1", project_id="p1", application_id="a1")
        bindings = _bindings(
            {
                "tenant_id": "t1",
                "service_namespace": None,
                "service_name": "svc",
                "project_id": "p1",
                "application_id": "a1",
            }
        )
        resolved = resolve_log_scope(
            tenant,
            service_namespace=None,
            service_name="svc",
            bindings=bindings,
            active_version=ACTIVE_VERSION,
        )
        assert resolved.scope_mapping_version == CREDENTIAL_FIXED_SCOPE_MAPPING_VERSION

    def test_disagreeing_binding_is_rejected(self) -> None:
        tenant = TenantContext(tenant_id="t1", project_id="p1", application_id="a1")
        bindings = _bindings(
            {
                "tenant_id": "t1",
                "service_namespace": None,
                "service_name": "svc",
                "project_id": "p1",
                "application_id": "a2",
            }
        )
        with pytest.raises(ScopeMappingError) as exc_info:
            resolve_log_scope(
                tenant,
                service_namespace=None,
                service_name="svc",
                bindings=bindings,
                active_version=ACTIVE_VERSION,
            )
        assert exc_info.value.reason == LogIngestionRejectionReason.CONFLICTING_SCOPE_MAPPING


class TestProjectScopedOnly:
    def test_binding_supplies_application_id(self) -> None:
        tenant = TenantContext(tenant_id="t1", project_id="p1", application_id=None)
        bindings = _bindings(
            {
                "tenant_id": "t1",
                "service_namespace": None,
                "service_name": "svc",
                "project_id": "p1",
                "application_id": "a1",
            }
        )
        resolved = resolve_log_scope(
            tenant,
            service_namespace=None,
            service_name="svc",
            bindings=bindings,
            active_version=ACTIVE_VERSION,
        )
        assert resolved.project_id == "p1"
        assert resolved.application_id == "a1"
        assert resolved.scope_mapping_version == ACTIVE_VERSION

    def test_no_binding_is_ambiguous(self) -> None:
        tenant = TenantContext(tenant_id="t1", project_id="p1", application_id=None)
        with pytest.raises(ScopeMappingError) as exc_info:
            resolve_log_scope(
                tenant,
                service_namespace=None,
                service_name="svc",
                bindings=_bindings(),
                active_version=ACTIVE_VERSION,
            )
        assert exc_info.value.reason == LogIngestionRejectionReason.AMBIGUOUS_SCOPE_MAPPING

    def test_binding_project_disagreement_is_conflicting(self) -> None:
        tenant = TenantContext(tenant_id="t1", project_id="p1", application_id=None)
        bindings = _bindings(
            {
                "tenant_id": "t1",
                "service_namespace": None,
                "service_name": "svc",
                "project_id": "p2",
                "application_id": "a1",
            }
        )
        with pytest.raises(ScopeMappingError) as exc_info:
            resolve_log_scope(
                tenant,
                service_namespace=None,
                service_name="svc",
                bindings=bindings,
                active_version=ACTIVE_VERSION,
            )
        assert exc_info.value.reason == LogIngestionRejectionReason.CONFLICTING_SCOPE_MAPPING

    def test_no_service_name_is_ambiguous(self) -> None:
        tenant = TenantContext(tenant_id="t1", project_id="p1", application_id=None)
        with pytest.raises(ScopeMappingError) as exc_info:
            resolve_log_scope(
                tenant,
                service_namespace=None,
                service_name=None,
                bindings=_bindings(),
                active_version=ACTIVE_VERSION,
            )
        assert exc_info.value.reason == LogIngestionRejectionReason.AMBIGUOUS_SCOPE_MAPPING


class TestTenantWide:
    def test_binding_supplies_full_scope(self) -> None:
        tenant = TenantContext(tenant_id="t1")
        bindings = _bindings(
            {
                "tenant_id": "t1",
                "service_namespace": "ns",
                "service_name": "svc",
                "project_id": "p1",
                "application_id": "a1",
            }
        )
        resolved = resolve_log_scope(
            tenant,
            service_namespace="ns",
            service_name="svc",
            bindings=bindings,
            active_version=ACTIVE_VERSION,
        )
        assert resolved.project_id == "p1"
        assert resolved.application_id == "a1"
        assert resolved.scope_mapping_version == ACTIVE_VERSION

    def test_no_matching_binding_is_ambiguous(self) -> None:
        tenant = TenantContext(tenant_id="t1")
        with pytest.raises(ScopeMappingError) as exc_info:
            resolve_log_scope(
                tenant,
                service_namespace=None,
                service_name="svc",
                bindings=_bindings(),
                active_version=ACTIVE_VERSION,
            )
        assert exc_info.value.reason == LogIngestionRejectionReason.AMBIGUOUS_SCOPE_MAPPING

    def test_namespace_must_match_strictly_none_vs_empty(self) -> None:
        tenant = TenantContext(tenant_id="t1")
        bindings = _bindings(
            {
                "tenant_id": "t1",
                "service_namespace": "",
                "service_name": "svc",
                "project_id": "p1",
                "application_id": "a1",
            }
        )
        with pytest.raises(ScopeMappingError):
            resolve_log_scope(
                tenant,
                service_namespace=None,
                service_name="svc",
                bindings=bindings,
                active_version=ACTIVE_VERSION,
            )


class TestEnvironmentConflict:
    def test_no_conflict_passes(self) -> None:
        mapped = MappedLogResourceAttributes(
            service_namespace=None,
            service_name=None,
            environment="prod",
            environment_conflict=False,
        )
        check_environment_conflict(mapped)  # must not raise

    def test_conflict_raises_with_bounded_reason(self) -> None:
        mapped = MappedLogResourceAttributes(
            service_namespace=None, service_name=None, environment="prod", environment_conflict=True
        )
        with pytest.raises(ScopeMappingError) as exc_info:
            check_environment_conflict(mapped)
        assert (
            exc_info.value.reason == LogIngestionRejectionReason.CONFLICTING_ENVIRONMENT_ATTRIBUTES
        )


class TestSelfDeclaredScopeAgreement:
    def test_no_self_declared_attributes_passes(self) -> None:
        from collector.processing.log_scope_mapping import ResolvedLogScope

        resolved = ResolvedLogScope(
            project_id="p1", application_id="a1", scope_mapping_version="v1"
        )
        check_self_declared_scope_agreement(
            SelfDeclaredLogScope(project_id=None, application_id=None), resolved
        )

    def test_agreeing_self_declared_attributes_pass(self) -> None:
        from collector.processing.log_scope_mapping import ResolvedLogScope

        resolved = ResolvedLogScope(
            project_id="p1", application_id="a1", scope_mapping_version="v1"
        )
        check_self_declared_scope_agreement(
            SelfDeclaredLogScope(project_id="p1", application_id="a1"), resolved
        )

    def test_disagreeing_project_id_is_conflicting(self) -> None:
        from collector.processing.log_scope_mapping import ResolvedLogScope

        resolved = ResolvedLogScope(
            project_id="p1", application_id="a1", scope_mapping_version="v1"
        )
        with pytest.raises(ScopeMappingError) as exc_info:
            check_self_declared_scope_agreement(
                SelfDeclaredLogScope(project_id="p2", application_id=None), resolved
            )
        assert exc_info.value.reason == LogIngestionRejectionReason.CONFLICTING_SCOPE_MAPPING


class TestOffboardingStaleServiceBinding:
    """`docs/log-lifecycle-control.md`'s "Tenant offboarding" step 3:
    "Remove log-specific service bindings and disable log-specific
    grants/producer delivery; restored or misconfigured copies of those
    grants still cannot override authority RETIRED state."

    This module has zero awareness of tenant admission/retirement --
    `resolve_log_scope` resolves a `FACTLAMA_SERVICE_SCOPE_BINDINGS`
    entry purely by `(tenant_id, service_namespace, service_name)`
    match, with no authority lookup at all. So a binding an operator
    forgot to remove after offboarding resolves exactly as if the
    tenant were still active -- this layer alone does NOT enforce
    offboarding. That is exactly why removing the binding is its own
    required runbook step (`docs/runbooks/tenant-log-offboarding.md`),
    not an optional cleanup: the ACTUAL backstop is the separate, live
    admission check (`operations.log_admission.is_tenant_admitted` /
    `is_tenant_retired`, proven in
    `tests/conformance/test_tenant_offboarding_purge.py::
    TestOffboardingStaleCredentials`) that runs before scope resolution
    is ever reached and denies the offboarded tenant regardless of
    whatever this module alone would do with a stale binding."""

    def test_a_stale_binding_still_resolves_scope_with_no_retirement_awareness(self) -> None:
        tenant = TenantContext(tenant_id="retired-tenant")
        bindings = _bindings(
            {
                "tenant_id": "retired-tenant",
                "service_namespace": "ns",
                "service_name": "svc",
                "project_id": "p1",
                "application_id": "a1",
            }
        )
        resolved = resolve_log_scope(
            tenant,
            service_namespace="ns",
            service_name="svc",
            bindings=bindings,
            active_version=ACTIVE_VERSION,
        )
        assert resolved.project_id == "p1"
        assert resolved.application_id == "a1"
