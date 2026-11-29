"""ADR-025 Phase 4 item 3 (read side): the authorized log-content read
and search port's own types.

A storage-port module like `storage/logs.py`, not a wire contract --
`query/api/app.py` decides how each outcome becomes an HTTP response.

ADR-025 Section 4 is the governing rule for everything here: **"A body
reference is not authorization. Every content read and text search
requires current content-capable capture policy, the distinct read grant,
and exact stored scope authorization."** Three independent conditions, all
checked per request, none implied by holding a `log_id`.
"""

from dataclasses import dataclass
from datetime import datetime
from enum import Enum


class LogContentReadOutcome(str, Enum):
    """The bounded outcome vocabulary written to
    `log_content_access_audit.outcome` and used to pick the HTTP
    response. Closed by design -- the same rule every other rejection
    enum in this repo follows, so an audit row can never carry free text
    that might embed a message, a credential, or a search string.

    ADR-025 Section 5: "Do not label a successful server release as a
    human view." `RELEASED` means the server returned the body to an
    authorized caller; it makes no claim that a person read it.

    `NOT_FOUND` deliberately covers BOTH "no such log" and "exists but
    outside the caller's authorized scope". The scope predicate is part
    of the lookup query rather than a filter applied to its result, so
    the two cases are indistinguishable at this layer by construction --
    which is also exactly what keeps a probing caller from learning that
    another scope's record exists.
    """

    RELEASED = "RELEASED"
    """The body was decrypted and returned."""

    DENIED_NO_READ_GRANT = "DENIED_NO_READ_GRANT"
    """`TenantContext.log_content_read_grant` is false for this caller."""

    DENIED_CAPTURE_NOT_CONTENT_BEARING = "DENIED_CAPTURE_NOT_CONTENT_BEARING"
    """The tenant's CURRENT capture policy is not content-bearing, so
    historical bodies are denied too -- ADR-025 Section 4: "Downgrading to
    NONE/METADATA_ONLY ... denies subsequent access to historical
    bodies.\""""

    DENIED_EXPIRED = "DENIED_EXPIRED"
    """`now >= expires_at`. Section 5: "Reads check expiry before
    decryption" -- so this is decided from the row's metadata and the
    ciphertext is never touched."""

    DENIED_NOT_AVAILABLE = "DENIED_NOT_AVAILABLE"
    """The record exists and is in scope, but its `body_status` is not
    `PRESENT` (`REDACTED`, `NOT_CAPTURED`, `DELETED`, `EXPIRED`, or a
    content row that was never written). Section 6: content that is
    unavailable "cannot [be recovered] through snippets or counts", so
    this never discloses which of those states it was."""

    NOT_FOUND = "NOT_FOUND"
    """No record matched the caller's authorized scope. See the class
    docstring: this is also what an out-of-scope record produces."""

    DENIED_UNDECRYPTABLE = "DENIED_UNDECRYPTABLE"
    """The row claimed `PRESENT` but its ciphertext could not be
    authenticated or decrypted with the configured keyring -- a retired
    or mis-provisioned content key, or a tampered row. Never falls back
    to returning anything."""


RELEASING_OUTCOMES = frozenset({LogContentReadOutcome.RELEASED})
"""The outcomes that actually hand a body to the caller. Named so the
audit-before-release rule can be expressed once: if the audit write does
not commit, nothing in this set may be returned."""


@dataclass(frozen=True)
class LogContentReadResult:
    """One authorized-read attempt's outcome.

    `body` is non-`None` only for `RELEASED`. Every other outcome carries
    `body=None`, including the denials that know perfectly well what the
    body was -- the point of the outcome vocabulary is that the caller
    learns the bounded reason and nothing else."""

    outcome: LogContentReadOutcome
    body: str | None = None
    audit_id: str | None = None
    """The durable audit row this read is recorded under. Present for
    every outcome that was audited at all, which is every outcome
    reached after authentication -- including denials and `NOT_FOUND`
    (ADR-025 Section 5 requires auditing "authorized query execution,
    including zero-match searches")."""


class LogContentSearchOutcome(str, Enum):
    """`LogContentReadOutcome`'s own equivalent for slice 2's bounded
    search, written to the same `log_content_access_audit.outcome` column
    and drawn from the same closed vocabulary
    (`log_content_access_audit.schema.json` pins each operation's own
    permitted subset).

    Only four values, and the four the read path has that this one does
    not are absent BY CONSTRUCTION rather than by omission:
    `DENIED_EXPIRED`, `DENIED_NOT_AVAILABLE`, `NOT_FOUND` and
    `DENIED_UNDECRYPTABLE` are all per-record conditions, and a search
    has no single record to report them about. Its eligibility rules
    (`PRESENT`, unexpired, in exact stored scope, inside the window and
    at or below the ingestion watermark) are SQL predicates, so a record
    in any of those states is simply never eligible for the scan -- which
    is also exactly what ADR-025 Section 6 requires: unavailable content
    "cannot [be recovered] through snippets or counts", so a search must
    not be able to report anything about it at all, not even a reason."""

    RELEASED = "RELEASED"
    """At least one body was decrypted and returned on this page."""

    NO_CONTENT_RELEASED = "NO_CONTENT_RELEASED"
    """The search executed and released nothing: no eligible record
    matched, or the scan budget ran out before any match was found. ADR-025
    Section 5 requires auditing "authorized query execution, including
    zero-match searches", and this is that row -- distinct from every
    denial below, because the caller WAS authorized and the scan really
    ran."""

    DENIED_NO_READ_GRANT = "DENIED_NO_READ_GRANT"
    """`TenantContext.log_content_read_grant` is false for this caller.
    Nothing was scanned or decrypted."""

    DENIED_CAPTURE_NOT_CONTENT_BEARING = "DENIED_CAPTURE_NOT_CONTENT_BEARING"
    """The tenant's CURRENT capture policy is not content-bearing, so
    historical bodies are not searchable either -- the identical rule the
    single-record read applies, for the identical reason (ADR-025 Section
    4: "Downgrading to NONE/METADATA_ONLY ... denies subsequent access to
    historical bodies")."""


RELEASING_SEARCH_OUTCOMES = frozenset({LogContentSearchOutcome.RELEASED})
"""`RELEASING_OUTCOMES`'s own search equivalent -- the outcomes that hand
bodies to the caller, named once so "if the audit write does not commit,
nothing in this set may be returned" stays one rule rather than an
inlined comparison at each call site."""


@dataclass(frozen=True)
class LogContentSearchMatch:
    """One record whose retained, permitted body contains the caller's
    literal search text -- `log_search_response.schema.json`'s own item
    shape.

    `body_status` is deliberately NOT a field: a match is `PRESENT` by
    construction (an unexpired, `PRESENT`, in-scope row is the only thing
    the scan is allowed to decrypt at all), so carrying a status that can
    only hold one value would invite a caller to believe some other value
    is reachable here. `query/api/app.py` writes the constant into the
    response, where the contract requires the key."""

    log_id: str
    project_id: str
    application_id: str
    effective_event_time: datetime
    service_namespace: str | None
    service_name: str | None
    environment: str | None
    trace_id: str | None
    span_id: str | None
    severity: str | None
    body: str


@dataclass(frozen=True)
class LogContentSearchResult:
    """One bounded search execution's outcome.

    Every field below is a RELEASED fact -- matches, and the scan counts
    ADR-025 Section 6 calls "body-derived ... counts" -- so none of it may
    reach a caller unless `audit_id` names a committed audit row. The
    storage layer enforces that by raising
    `LogContentAuditUnavailableError` instead of returning this object at
    all when the audit cannot be persisted."""

    outcome: LogContentSearchOutcome
    matches: tuple[LogContentSearchMatch, ...] = ()
    scanned_record_count: int = 0
    scanned_byte_count: int = 0
    exhausted: bool = True
    """True iff every eligible record in the resolved window at or below
    the bound ingestion watermark was scanned. False means a scan budget
    stopped the scan first, and `last_scanned_position` is where to
    resume -- never reported as a complete, exhaustive no-match result
    (ADR-025 Section 6).

    Defaults to `True` for the DENIAL outcomes, which scan nothing: there
    is no partial scan to continue, and a denial that advertised a
    continuation would invite a caller to page through a refusal."""

    last_scanned_position: tuple[datetime, str] | None = None
    """The `(effective_event_time, log_id)` of the last record this scan
    REACHED -- deliberately the scan position, not the last match. A page
    whose budget ran out before finding anything still has a real position
    to resume from, which is exactly the
    `log_search_response.schema.json` "budget_exhausted_no_match_yet"
    case: zero items, a mandatory continuation.

    `None` when the scan reached no eligible record at all, which is only
    ever a genuinely complete empty result or a denial."""

    audit_id: str | None = None
    """The durable audit row this execution is recorded under. Present for
    every outcome, denials included -- ADR-025 Section 5 requires auditing
    "authorized query execution", and a denial is what an auditor most
    needs to see."""


class LogContentAuditUnavailableError(Exception):
    """The access audit could not be persisted.

    ADR-025 Section 5: "If audit persistence fails, release neither
    content nor body-derived matches/counts." Raised INSTEAD of returning
    a result, so there is no code path on which a body is returned
    alongside a failed audit -- the caller translates this to an
    unavailability response, never to a denial that might read as "no
    such content"."""
