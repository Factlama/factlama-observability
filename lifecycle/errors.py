"""Typed, vendor-agnostic errors for the LogLifecycleAuthority (ADR-025
Phase 1, OBS-17), mirroring `storage/errors.py`'s role exactly:
`lifecycle/postgres/backend.py` translates every vendor-specific failure
into one of these, so a caller in `operations.log_admission` or
`lifecycle.authority.app` never needs to catch a driver exception
directly.
"""

from typing import Any


class LifecycleError(Exception):
    """Base exception for authority-layer failures."""

    def __init__(self, message: str, details: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.message = message
        self.details = details or {}


class LifecycleUnavailableError(LifecycleError):
    """The authority database could not be reached or answer a readiness
    check -- a connection failure, not a decision. Every admission-gate
    caller (`operations/log_admission.py`) treats this as "freshness
    unknown," and fails closed, never as "still SERVING" or "not
    retired.\""""


class LifecycleStateError(LifecycleError):
    """A command was rejected because the authority's current state does
    not permit it: wrong `deployment_state.state` for the requested
    transition, a `reopen` citing an already-superseded generation, or a
    tenant that is already retired under a different `command_id`. The
    state-machine's own invariant, never bypassable by operator
    permission alone."""


class LifecycleConflictError(LifecycleError):
    """A `command_id` was reused for a different operation than the one it
    was first accepted for -- `(scope_type, scope_id, command_id)` is an
    idempotency key, not a free-form client nonce; reusing it for a
    second, different command is rejected, never silently applied."""


class LifecycleValidationError(LifecycleError):
    """A command's own required evidence is missing or malformed --
    e.g. an empty `evidence_ids`/`readiness_evidence_ids` list on
    `confirm_fenced`/`reopen`. Enforced inside `lifecycle.postgres.backend`
    itself, so a correctly-permissioned, correctly-scoped operator still
    cannot skip it."""
