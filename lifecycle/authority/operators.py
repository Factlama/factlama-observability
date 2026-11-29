"""Operator credential/permission model for the authority's own admin
API (ADR-025 Phase 1, OBS-17) -- mirrors
`operations/tenant_credentials.py::TenantCredentialStore`'s exact shape
(env-var JSON map, `authenticate() -> Context | None`, `None` = fail
closed), but scoped per-operator rather than per-tenant, and deliberately
NOT imported from `operations` (`lifecycle` is import-linter-isolated
from it) -- this is `lifecycle`'s own, independent copy of that pattern,
living here rather than cross-importing across the isolation boundary.

Per the project owner's explicit direction: two distinct operator
permissions from the start, each independently scopable to specific
deployment/tenant IDs, via a configured credential map (no IdP/UI needed
yet). `operator_id` is the audit-trail identity every command's
`operator_fingerprint` is populated from -- it is never accepted from a
request body; see `lifecycle/authority/auth.py::authenticate_operator`.
"""

import json
from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class OperatorPermission(str, Enum):
    DEPLOYMENT_LIFECYCLE = (
        "DEPLOYMENT_LIFECYCLE"  # begin_fencing, confirm_fenced, reopen, attest_evidence
    )
    TENANT_ADMIN = "TENANT_ADMIN"  # mark_tenant_retired
    # ADR-025 Phase 3 Slice A: `log-lifecycle-control.md` -- "a dedicated
    # operator permission scopes deletion to explicit tenant/project/
    # application; full tenant offboarding requires tenant-administration
    # permission." Deliberately separate from TENANT_ADMIN -- an operator
    # trusted to delete specific log records is not automatically trusted
    # to offboard a whole tenant (a future, larger permission).
    LOG_RETIREMENT = "LOG_RETIREMENT"  # retire_log_records
    # ADR-025 Phase 3 Slice B: deliberately separate from
    # DEPLOYMENT_LIFECYCLE, for the identical reason LOG_RETIREMENT was
    # split from TENANT_ADMIN -- an operator trusted for routine fence/
    # reopen is not automatically trusted to begin a restore that blocks
    # fleet-wide reopen, or to seed the key-trust roots reconciliation
    # depends on.
    RESTORE_CONTROL = "RESTORE_CONTROL"  # begin_restore, enroll_retirement_key


@dataclass(frozen=True)
class OperatorContext:
    """`operator_id` is the authoritative audit identity -- derived
    server-side from the authenticated credential, never caller-supplied.
    `allowed_deployment_ids`/`allowed_tenant_ids` of `None` means
    "authorized for all" within that permission; a non-`None` frozenset
    narrows to exactly those scope IDs.

    Independent review (2026-11-24, unresolved design note): the
    accepted design requires `LOG_RETIREMENT` deletion permission scoped
    to tenant AND project/application -- `allowed_tenant_ids` alone does
    not satisfy that. `log_retirement_scopes` is a set of explicit
    `(tenant_id, project_id, application_id)` TUPLES, deliberately not
    three independent allow-lists (tenants x projects x applications
    would authorize combinations that were never actually granted).
    Defaults to empty -- fail closed; an operator with the
    `LOG_RETIREMENT` permission but no scopes configured is authorized
    for nothing."""

    operator_id: str
    permissions: frozenset[OperatorPermission]
    allowed_deployment_ids: frozenset[str] | None
    allowed_tenant_ids: frozenset[str] | None
    log_retirement_scopes: frozenset[tuple[str, str, str]] = field(default_factory=frozenset)


class OperatorCredentialStore:
    """Maps an opaque bearer token to the `OperatorContext` it
    authenticates."""

    def __init__(self, operators: dict[str, OperatorContext]) -> None:
        self._operators = operators

    @classmethod
    def from_json(cls, raw: str | None) -> "OperatorCredentialStore":
        """Build a store from a JSON object string:
        `{"<token>": {"operator_id": "...", "permissions": ["DEPLOYMENT_LIFECYCLE"],
        "allowed_deployment_ids": ["dep-1"] | null, "allowed_tenant_ids": [...] | null,
        "log_retirement_scopes": [["tenant-a", "p1", "a1"], ["tenant-a", "p1", "a2"]]}}`.
        `log_retirement_scopes` is a list of explicit
        `[tenant_id, project_id, application_id]` triples (omitted or
        empty means no `LOG_RETIREMENT` authorization at all -- fail
        closed, never implicitly "all projects/applications" the way
        `allowed_tenant_ids=null` means for other permissions). Empty/
        missing input yields a store that authenticates nothing -- fail
        closed, never fail open, matching
        `TenantCredentialStore.from_json`'s own rule."""
        if not raw:
            return cls({})
        parsed: dict[str, Any] = json.loads(raw)
        operators: dict[str, OperatorContext] = {}
        for token, entry in parsed.items():
            allowed_deployment_ids = entry.get("allowed_deployment_ids")
            allowed_tenant_ids = entry.get("allowed_tenant_ids")
            operators[token] = OperatorContext(
                operator_id=entry["operator_id"],
                permissions=frozenset(OperatorPermission(p) for p in entry.get("permissions", [])),
                allowed_deployment_ids=(
                    frozenset(allowed_deployment_ids)
                    if allowed_deployment_ids is not None
                    else None
                ),
                allowed_tenant_ids=(
                    frozenset(allowed_tenant_ids) if allowed_tenant_ids is not None else None
                ),
                log_retirement_scopes=frozenset(
                    (scope[0], scope[1], scope[2])
                    for scope in entry.get("log_retirement_scopes", [])
                ),
            )
        return cls(operators)

    def authenticate(self, token: str | None) -> OperatorContext | None:
        """Return the authenticated `OperatorContext` for a valid token,
        or `None`."""
        if not token:
            return None
        return self._operators.get(token)
