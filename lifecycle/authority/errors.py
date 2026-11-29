"""The shared HTTP error contract (CONTRACTS.md): `{schema_version, error:
{code, message, request_id, retryable, details?}}` -- identical in shape
to `collector/ingress/errors.py::IngressError` / `query/api/errors.py::QueryError`.
A separate type, not a shared import, for the same reason those two are
separate: `lifecycle` is import-linter-isolated from `collector`/`query`/
`operations`, so each boundary defines its own copy of this wire shape
rather than coupling across it.
"""

from enum import Enum
from typing import Any


class AuthorityErrorCode(str, Enum):
    """CONTRACTS.md's stable HTTP error codes."""

    INVALID_ARGUMENT = "INVALID_ARGUMENT"
    UNAUTHENTICATED = "UNAUTHENTICATED"
    FORBIDDEN = "FORBIDDEN"
    NOT_FOUND = "NOT_FOUND"
    CONFLICT = "CONFLICT"
    DEPENDENCY_UNAVAILABLE = "DEPENDENCY_UNAVAILABLE"
    INTERNAL = "INTERNAL"


_STATUS_BY_CODE: dict[AuthorityErrorCode, int] = {
    AuthorityErrorCode.INVALID_ARGUMENT: 400,
    AuthorityErrorCode.UNAUTHENTICATED: 401,
    AuthorityErrorCode.FORBIDDEN: 403,
    AuthorityErrorCode.NOT_FOUND: 404,
    AuthorityErrorCode.CONFLICT: 409,
    AuthorityErrorCode.DEPENDENCY_UNAVAILABLE: 503,
    AuthorityErrorCode.INTERNAL: 500,
}

_RETRYABLE_CODES = frozenset({AuthorityErrorCode.DEPENDENCY_UNAVAILABLE})


class AuthorityError(Exception):
    """A typed, client-visible authority-API failure."""

    def __init__(
        self,
        code: AuthorityErrorCode,
        message: str,
        request_id: str | None = None,
        details: dict[str, Any] | None = None,
    ) -> None:
        self.code = code
        self.message = message
        self.request_id = request_id
        self.details = details
        super().__init__(message)

    @property
    def status_code(self) -> int:
        return _STATUS_BY_CODE[self.code]

    def to_body(self) -> dict[str, Any]:
        error: dict[str, Any] = {
            "code": self.code.value,
            "message": self.message,
            "request_id": self.request_id,
            "retryable": self.code in _RETRYABLE_CODES,
        }
        if self.details:
            error["details"] = self.details
        return {"schema_version": "0.1", "error": error}
