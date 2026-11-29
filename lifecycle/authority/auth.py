"""Operator authentication and permission/scope checking for the
authority's own admin API (ADR-025 Phase 1, OBS-17). Mirrors
`collector/ingress/auth.py`'s bearer-token extraction exactly.

`require_permission` checks membership/scope only -- it never bypasses
`lifecycle.postgres.backend`'s own state-machine invariants (wrong
deployment state, a superseded generation, empty evidence). Per the
project owner's explicit direction: "Reopen must still require verified
reconciliation/fencing evidence -- permission alone cannot bypass those
checks."
"""

from typing import Annotated

from fastapi import Depends, Header

from lifecycle.authority.errors import AuthorityError, AuthorityErrorCode
from lifecycle.authority.operators import OperatorContext, OperatorPermission
from lifecycle.authority.settings import Settings, get_settings


def _extract_bearer_token(authorization: str | None) -> str | None:
    if not authorization:
        return None
    scheme, _, token = authorization.partition(" ")
    if scheme.lower() != "bearer" or not token:
        return None
    return token


def authenticate_operator(
    settings: Annotated[Settings, Depends(get_settings)],
    authorization: Annotated[str | None, Header()] = None,
) -> OperatorContext:
    """Establish the authenticated `OperatorContext`. Its `operator_id`
    is what every command's `operator_fingerprint` is populated from --
    routes must never accept an `operator_fingerprint`-shaped field from
    a request body."""
    token = _extract_bearer_token(authorization)
    operator = settings.operator_store.authenticate(token)
    if operator is None:
        raise AuthorityError(
            AuthorityErrorCode.UNAUTHENTICATED, "missing or invalid operator token"
        )
    return operator


def require_permission(
    operator: OperatorContext,
    permission: OperatorPermission,
    *,
    scope_kind: str,
    scope_id: str,
) -> None:
    """Raises `AuthorityError(FORBIDDEN, ...)` if `operator` lacks
    `permission`, or if its allow-list for `scope_kind` is not `None` and
    does not contain `scope_id`. Called before the store method; the
    store method's own invariants still apply unconditionally after."""
    if permission not in operator.permissions:
        raise AuthorityError(
            AuthorityErrorCode.FORBIDDEN,
            f"operator {operator.operator_id!r} lacks permission {permission.value}",
        )
    allowed = (
        operator.allowed_deployment_ids
        if scope_kind == "DEPLOYMENT"
        else operator.allowed_tenant_ids
    )
    if allowed is not None and scope_id not in allowed:
        raise AuthorityError(
            AuthorityErrorCode.FORBIDDEN,
            f"operator {operator.operator_id!r} is not authorized for {scope_kind} {scope_id!r}",
        )


def require_global_permission(operator: OperatorContext, permission: OperatorPermission) -> None:
    """ADR-025 Phase 3 Slice B: for a command with no natural
    deployment/tenant scope to check against (`enroll_retirement_key` --
    `retirement_key_fingerprint` has no `deployment_id`/`tenant_id` at
    all). Raises `AuthorityError(FORBIDDEN, ...)` unless `operator` holds
    `permission`; deliberately does not consult
    `allowed_deployment_ids`/`allowed_tenant_ids`, since neither applies
    to a global registry."""
    if permission not in operator.permissions:
        raise AuthorityError(
            AuthorityErrorCode.FORBIDDEN,
            f"operator {operator.operator_id!r} lacks permission {permission.value}",
        )


def require_log_retirement_scope(
    operator: OperatorContext, tenant_id: str, project_id: str, application_id: str
) -> None:
    """Independent review (2026-11-24, unresolved design note): the
    accepted design requires `LOG_RETIREMENT` scoped to tenant AND
    project/application -- `require_permission`'s own `allowed_tenant_ids`
    check is necessary but not sufficient for this permission. Raises
    `AuthorityError(FORBIDDEN, ...)` unless this EXACT
    `(tenant_id, project_id, application_id)` tuple is one of the
    operator's explicitly granted `log_retirement_scopes` -- never an
    independent tenant/project/application allow-list, which would
    authorize combinations never actually granted."""
    if (tenant_id, project_id, application_id) not in operator.log_retirement_scopes:
        raise AuthorityError(
            AuthorityErrorCode.FORBIDDEN,
            f"operator {operator.operator_id!r} is not authorized for log retirement in "
            f"tenant {tenant_id!r}, project {project_id!r}, application {application_id!r}",
        )
