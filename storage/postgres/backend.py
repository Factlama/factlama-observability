"""`PostgresTelemetryStore`: the concrete `storage.backend.TelemetryStore`
implementation for OBS-06, mirroring
`factlama-reliability/storage/postgres/backend.py`'s idempotent-insert
pattern: `INSERT ... ON CONFLICT DO NOTHING RETURNING`, inside one
`AsyncEngine.begin()` transaction, atomically wins or loses the
`(tenant_id, event_id)` dedup race without a separate read-then-write step.

Both storage methods catch driver `PostgresError` and `OSError` alongside
`SQLAlchemyError`: a connection
dropped mid-query (e.g. the database process stopping) can surface as a bare
asyncpg/transport `OSError` that SQLAlchemy does not always wrap in a
`SQLAlchemyError` subclass -- a real outage reproduction found this
(P2, `review-evidence/g6-2026-10-22/REVIEW.md`), where catching only
`SQLAlchemyError` let the failure escape as an unhandled 500 instead of the
contracted retryable 503.
"""

import logging
import secrets
from collections import Counter as StatusCounter
from collections.abc import Sequence
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from typing import Any

from asyncpg import PostgresError  # type: ignore[import-untyped]
from prometheus_client import Counter
from sqlalchemy import (
    Table,
    and_,
    case,
    delete,
    exists,
    func,
    literal,
    or_,
    select,
    tuple_,
    union,
    update,
)
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine
from sqlalchemy.sql.elements import ColumnElement

from lifecycle.backend import LogLifecycleAuthorityStore
from lifecycle.errors import LifecycleStateError, LifecycleUnavailableError
from lifecycle.records import TenantOffboardingReceipt
from schemas.aitrace import (
    AITrace,
    AITraceUsageSummary,
    EvaluationLink,
    EvaluationLinkState,
    EvaluationState,
)
from schemas.aitrace import CostBucket as AITraceCostBucket
from schemas.log_capture_policy import effective_log_content_capture_mode
from schemas.log_content import LogContent
from schemas.log_enums import CaptureMode, ContentAvailability, LogIngestionRejectionReason
from schemas.normalized_log import NormalizedLog
from schemas.normalized_span import NormalizedSpan, OperationType, SpanStatus
from schemas.reliability_event import (
    ClaimFindingStatus,
    OverallVerdict,
    QualificationStatusOrMixed,
    ReliabilityEvent,
    ResultStatus,
    ScoreValue,
    Usage,
)
from schemas.tenancy import TenantContext
from storage.aggregates import (
    UNSET_LOG_FILTER,
    CalibrationClassAggregate,
    ClaimFindingCounts,
    ClaimFindingListRow,
    ClaimFindingPage,
    ClaimFindingRow,
    CostBucket,
    EvaluationClaims,
    EventPage,
    LogListItem,
    LogListPage,
    ModelAggregate,
    ObservedServiceKey,
    ObservedServiceRecord,
    ObservedServicesPage,
    ScoreAggregate,
    SpanOverviewAggregate,
    SpanPage,
    TokenAggregate,
    TraceEvaluationCoverageAggregate,
    UnsetLogFilterType,
)
from storage.backend import (
    LOG_ACCESS_AUDIT_CLEANUP_BATCH_SIZE_DEFAULT,
    LOG_ACCESS_AUDIT_CLEANUP_BATCH_SIZE_MAX,
    LOG_ACCESS_AUDIT_CLEANUP_BATCH_SIZE_MIN,
    LOG_DIGEST_CLEANUP_BATCH_SIZE_DEFAULT,
    LOG_DIGEST_CLEANUP_BATCH_SIZE_MAX,
    LOG_DIGEST_CLEANUP_BATCH_SIZE_MIN,
    LOG_RETIREMENT_TARGET_SET_MAX_LIMIT,
    LOG_SEARCH_MAX_PAGE_LIMIT,
    LOG_SEARCH_MAX_SCANNED_BYTES,
    LOG_SEARCH_MAX_SCANNED_RECORDS,
    LOG_SEARCH_MAX_TEXT_CHARACTERS,
    TelemetryStore,
)
from storage.correlation import (
    AVAILABLE,
    PENDING,
    RECONCILIATION_EXPIRED,
    EvaluationLinkConflict,
    EvaluationLinkRow,
    InteractionSpanCandidate,
    LinkIdentity,
    SpanIdentity,
    apply_lazy_expiry,
    derive_trace_evaluation_state,
    new_link,
    select_unique_matching_link,
    select_unique_matching_span,
    select_unique_trace_for_interaction,
    touch_link,
)
from storage.errors import (
    MAX_REPORTED_CLAIM_CONFLICTS,
    CandidateAliasInventoryIncompleteError,
    CandidateAttemptSupersededError,
    CandidateIdentityUnverifiedError,
    ClaimSummaryConflictError,
    LogRetirementIdentityMismatchError,
    LogRetirementIdentityMissingError,
    LogRetirementKeyFingerprintConflictError,
    LogRetirementManifestConflictError,
    LogRetirementNotFencedError,
    LogRetirementNotJournaledError,
    LogRetirementTargetSetTooLargeError,
    StorageUnavailableError,
    TenantOffboardingIdentityMismatchError,
    TenantOffboardingNotFencedError,
    TenantOffboardingNotJournaledError,
    TenantOffboardingPurgeIncompleteError,
)
from storage.log_content_cipher import (
    EncryptedLogBody,
    LogContentDecryptionFailed,
    LogContentKeyring,
    decrypt_log_body,
    encrypt_log_body,
)
from storage.log_content_read import (
    LogContentAuditUnavailableError,
    LogContentReadOutcome,
    LogContentReadResult,
    LogContentSearchMatch,
    LogContentSearchOutcome,
    LogContentSearchResult,
)
from storage.logs import (
    MATCH_RULE_BY_REPRESENTATION,
    OWN_IDENTITY_REPRESENTATION_VALUES,
    OWN_IDENTITY_REPRESENTATIONS,
    LogBatchResult,
    LogIngestionCandidate,
    LogRetirementKeyFingerprintState,
    LogRetirementTarget,
    LogRetirementTargetSet,
    RetirementMatchRule,
    log_retirement_target_fingerprint,
    narrower_match_rule,
)
from storage.postgres.guard_statements import build_guard_upsert, guard_match_rule_union
from storage.postgres.incarnation import PostgresDatabaseIncarnationReader
from storage.postgres.tables import (
    candidate_identity,
    candidate_reconciliation_attempt,
    candidate_replayed_revision,
    candidate_restore_progress,
    evaluation_claims,
    evaluation_links,
    log_batch_ingestion_digests,
    log_content,
    log_content_access_audit,
    log_ingestion_counters,
    log_retired_identities,
    log_retirement_command_ledger,
    log_retirement_identity_aliases,
    log_retirement_key_fingerprints,
    log_retirement_tombstones,
    normalized_logs,
    reliability_events,
    retired_evaluations,
    spans,
)
from storage.spans import SpanRecordOutcome

logger = logging.getLogger(__name__)

DEFAULT_RECONCILIATION_WINDOW = timedelta(hours=24)
"""ADR-021: "Default 24 hours, configurable within (0, 72 hours]." """
MAX_RECONCILIATION_WINDOW = timedelta(hours=72)

DEFAULT_REPLAY_HORIZON = MAX_RECONCILIATION_WINDOW
"""R6 (review-evidence/g6-coverage-review-2026-10-25): ADR-021: "Retain
bounded expiry markers for as long as the corresponding source/identity
can be replayed under the supported retention policy." This is a
separate time budget from the caller's own retention `before` cutoff --
"a caller-supplied before cutoff is not a replay admission boundary;
deleting markers without one would revive expired identities" (same
review). An expired marker must stay protected for at least this long
*after* its own deadline, regardless of how aggressive a `before` the
caller passes -- bounded here to the same 72-hour ceiling ADR-021 already
places on the reconciliation window itself, the system's own stated
upper bound on how stale a legitimate redelivery could be."""

LOG_BATCH_DIGEST_WINDOW = timedelta(hours=24)
"""ADR-025 (`docs/collector.md`): the log-ingestion batch-digest's own
24-hour, whole-batch-level transport-retry convenience window --
unrelated to `DEFAULT_RECONCILIATION_WINDOW`/`DEFAULT_REPLAY_HORIZON`
above, which govern the ReliabilityEvent/span correlation mechanism, not
log ingestion. This digest is never a security boundary; permanent
resurrection prevention is `retirement_hmac`'s own, separate job."""

# ADR-025 Phase 3 Slice B, independent review (2026-11-25, findings 1/5):
# "Use one explicit ADR-025 footprint inventory for restore and
# offboarding" -- the single canonical list of every tenant-scoped table
# this ADR's log-lifecycle machinery writes to, reused by
# `list_distinct_adr025_tenant_ids` (which tenants exist on a candidate
# at all), `purge_candidate_tenant_footprint` (what a RETIRED tenant's
# purge must clear), and `verify_candidate_tenant_footprint_empty` (what
# must be checked empty before acknowledging that purge complete).
# Deliberately excludes `log_retirement_key_fingerprints` -- a GLOBAL
# key registry with no `tenant_id` column, never tenant-scoped data.
#
# ADR-025 Phase 3 Slice C: reused exactly as anticipated, by
# `purge_tenant_footprint`/`verify_tenant_footprint_empty`/
# `offboard_purge_tenant` -- the LIVE-telemetry analogs of the three
# candidate-side methods above. `docs/log-lifecycle-control.md`'s own
# offboarding step 3 also names "log access audits" and "service-
# discovery projections"/"local cursor/session state" -- stated
# plainly: the `log_content_access_audit` table NOW EXISTS (Phase 4
# item 3, read side) and is listed below. Discovery cursors remain
# stateless, server-keyed opaque tokens (`query.api.cursor`) with no
# backing table at all, so there is still nothing to purge for those.
# The instruction this comment previously carried -- "add the new
# access-audit table to THIS list the moment it exists" -- has been
# carried out; there is still exactly ONE tenant-scoped table list.
ADR025_TENANT_SCOPED_TABLES: tuple[Table, ...] = (
    normalized_logs,
    log_content,
    # Focused review (2026-11-28): `candidate_replayed_revision` is
    # tenant-scoped candidate data and belongs here. Offboarding a
    # restored database reported LIVE_PURGED while leaving a tenant's
    # replay record behind -- the table was added last turn and not
    # added to this inventory, which is precisely what the note above
    # warns about.
    #
    # Auditing the whole list rather than only the table the review
    # named found a SECOND omission: `candidate_restore_progress` has
    # been missing since Slice B created it. It is also per-tenant
    # candidate state, so an offboarded tenant left its replay
    # checkpoint behind too. Safe to purge: the runner never writes a
    # candidate-side checkpoint for a RETIRED tenant -- it purges,
    # verifies, and reports PURGED without replaying -- so nothing
    # re-creates a row after verification.
    candidate_replayed_revision,
    candidate_restore_progress,
    # Phase 4 item 3: added the moment this table came into existence,
    # exactly as the note above instructed whoever built item 2/3 --
    # `docs/log-lifecycle-control.md`'s offboarding step 3 names "log
    # access audits", and the ADR-025 lifecycle supplement's accepted
    # scope covers "removal of per-log access audits on offboarding
    # while retaining a permanent minimal tenant-denial record". Audit
    # RETENTION is independent of body retention, but tenant
    # OFFBOARDING removes these rows like every other tenant-scoped
    # table here.
    log_content_access_audit,
    log_retired_identities,
    log_retirement_identity_aliases,
    log_retirement_tombstones,
    log_ingestion_counters,
    log_batch_ingestion_digests,
    log_retirement_command_ledger,
)


@dataclass(frozen=True)
class CandidateGuardOutcome:
    """What one replayed revision did, and whether its COMMAND is now
    complete.

    Focused review (2026-11-28, finding 1): the runner may acknowledge a
    command only once every revision in its range has committed on this
    candidate. `command_complete` is computed in the SAME transaction as
    the guard write, from `candidate_replayed_revision`, so it can never
    report completion for work that did not commit -- and it stays
    correct across page boundaries and after a resume, because the record
    is durable rather than held in the runner's memory."""

    tombstoned: int
    command_complete: bool


@dataclass(frozen=True)
class CandidateExpiredContentRecord:
    """One `log_content` row on a restore candidate whose `expires_at`
    has already passed, together with every key it was ever computed
    under (`log_retirement_identity_aliases`) -- returned by
    `PostgresTelemetryStore.list_candidate_expired_content` for the
    candidate reconciliation runner to journal an `EXPIRE` retirement
    against the authority for each alias, never to clear content
    directly from a read alone."""

    log_id: str
    project_id: str
    application_id: str
    aliases: tuple[tuple[str, str, str], ...]
    """`(key_id, retirement_hmac, match_rule)` triples -- own-identity
    aliases only (round 5, finding 1), each carrying what a retirement
    against it would authorize (round 6, findings 1/2), so the EXPIRE the
    runner journals is as precise as the identity it names."""


def _parse_timestamp(value: str) -> datetime:
    """`ReliabilityEvent.occurred_at` is a plain RFC 3339 string
    (contracts/v0.1 represents timestamps as JSON strings), but the
    `DateTime(timezone=True)` column needs a real `datetime` -- asyncpg
    does not coerce a string itself. `fromisoformat` predates Python 3.11's
    own "Z" support, so normalize the zone suffix first."""
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def _event_to_row(event: ReliabilityEvent, received_at: datetime) -> dict[str, Any]:
    return {
        "tenant_id": event.tenant_id,
        "event_id": event.event_id,
        "evaluation_id": event.evaluation_id,
        "project_id": event.project_id,
        "application_id": event.application_id,
        "application_context_version": event.application_context_version,
        "judge_summary_json": event.judge_summary.model_dump(mode="json")
        if event.judge_summary is not None
        else None,
        "interaction_id": event.interaction_id,
        "trace_id": event.trace_id,
        "span_id": event.span_id,
        "occurred_at": _parse_timestamp(event.occurred_at),
        "status": event.status.value,
        "verdict": event.verdict.value,
        "scores_json": {
            name: score.model_dump(mode="json") for name, score in event.scores.items()
        },
        "evaluator_version": event.evaluator_version,
        "calibration_class": event.calibration_class,
        "calibration_classes_json": event.calibration_classes,
        "qualification_status": event.qualification_status.value,
        "usage_summary_json": event.usage_summary.model_dump(mode="json"),
        # ADR-022: None (no projection) persists as SQL NULL, which reads
        # back as "unavailable". 0 means the evaluation genuinely had no
        # claims. Never conflate the two.
        "claim_total_count": (
            event.claim_summary.total_claim_count if event.claim_summary is not None else None
        ),
        "received_at": received_at,
    }


def _row_to_event(row: Any) -> ReliabilityEvent:
    return ReliabilityEvent(
        event_id=row.event_id,
        tenant_id=row.tenant_id,
        evaluation_id=row.evaluation_id,
        project_id=row.project_id,
        application_id=row.application_id,
        **(
            {"application_context_version": row.application_context_version}
            if row.application_context_version is not None
            else {}
        ),
        **({"judge_summary": row.judge_summary_json} if row.judge_summary_json is not None else {}),
        interaction_id=row.interaction_id,
        trace_id=row.trace_id,
        span_id=row.span_id,
        occurred_at=row.occurred_at.astimezone(timezone.utc).isoformat().replace("+00:00", "Z"),
        status=ResultStatus(row.status),
        verdict=OverallVerdict(row.verdict),
        scores={name: ScoreValue.model_validate(value) for name, value in row.scores_json.items()},
        evaluator_version=row.evaluator_version,
        calibration_class=row.calibration_class,
        calibration_classes=row.calibration_classes_json,
        qualification_status=QualificationStatusOrMixed(row.qualification_status),
        usage_summary=Usage.model_validate(row.usage_summary_json),
    )


def _span_to_row(span: NormalizedSpan, content_hash: str, received_at: datetime) -> dict[str, Any]:
    return {
        "tenant_id": span.tenant_id,
        "trace_id": span.trace_id,
        "span_id": span.span_id,
        "parent_span_id": span.parent_span_id,
        "project_id": span.project_id,
        "application_id": span.application_id,
        "operation_type": span.operation_type.value,
        "started_at": _parse_timestamp(span.started_at),
        "ended_at": _parse_timestamp(span.ended_at),
        "status": span.status.value,
        "interaction_id": span.interaction_id,
        "evaluation_id": span.evaluation_id,
        "provider_id": span.provider_id,
        "model_id": span.model_id,
        "model_version": span.model_version,
        "usage_json": span.usage.model_dump(mode="json"),
        "service_namespace": span.service_namespace,
        "service_name": span.service_name,
        "environment": span.environment,
        "resource_attributes_json": span.resource_attributes,
        "extension_attributes_json": span.extension_attributes,
        "mapping_version": span.mapping_version,
        "semconv_version": span.semconv_version,
        "schema_version": span.schema_version,
        "content_hash": content_hash,
        "received_at": received_at,
    }


def _row_to_span(row: Any) -> NormalizedSpan:
    return NormalizedSpan(
        schema_version=row.schema_version,
        mapping_version=row.mapping_version,
        semconv_version=row.semconv_version,
        tenant_id=row.tenant_id,
        project_id=row.project_id,
        application_id=row.application_id,
        trace_id=row.trace_id,
        span_id=row.span_id,
        parent_span_id=row.parent_span_id,
        operation_type=OperationType(row.operation_type),
        started_at=row.started_at.isoformat(),
        ended_at=row.ended_at.isoformat(),
        status=SpanStatus(row.status),
        interaction_id=row.interaction_id,
        evaluation_id=row.evaluation_id,
        provider_id=row.provider_id,
        model_id=row.model_id,
        model_version=row.model_version,
        usage=Usage.model_validate(row.usage_json),
        service_namespace=row.service_namespace,
        service_name=row.service_name,
        environment=row.environment,
        resource_attributes=row.resource_attributes_json,
        extension_attributes=row.extension_attributes_json,
    )


def _normalized_log_to_row(
    log: NormalizedLog, ingestion_seq: int, received_at: datetime
) -> dict[str, Any]:
    return {
        "log_id": log.log_id,
        "schema_version": log.schema_version,
        "mapping_version": log.mapping_version,
        "semconv_version": log.semconv_version,
        "scope_mapping_version": log.scope_mapping_version,
        "retirement_hmac": log.retirement_hmac,
        "retirement_key_id": log.retirement_key_id,
        "tenant_id": log.tenant_id,
        "project_id": log.project_id,
        "application_id": log.application_id,
        "observed_time": _parse_timestamp(log.observed_time),
        "event_time": _parse_timestamp(log.event_time) if log.event_time is not None else None,
        "effective_event_time": _parse_timestamp(log.effective_event_time),
        "effective_event_time_source": log.effective_event_time_source.value,
        "service_namespace": log.service_namespace,
        "service_name": log.service_name,
        "environment": log.environment,
        "trace_id": log.trace_id,
        "span_id": log.span_id,
        "severity": log.severity.value if log.severity is not None else None,
        "capture_mode": log.capture_mode.value,
        "body_status": log.body_status.value,
        "ingestion_seq": ingestion_seq,
        "received_at": received_at,
    }


_LOG_ACCESS_OPERATION_READ = "READ_CONTENT"
_LOG_ACCESS_OPERATION_SEARCH = "SEARCH"
"""The two values `log_content_access_audit.operation` may hold --
`log_content_access_audit.schema.json`'s own `operation` enum verbatim.
Named constants rather than inline literals so the search and read paths
cannot drift into two spellings of the same operation, which is exactly
how the contract and this table diverged before 2026-11-28."""

_LOG_SEARCH_SCAN_CHUNK = 100
"""How many eligible rows one scan iteration fetches.

Bounds PEAK PLAINTEXT AND CIPHERTEXT held in this process: a chunk is at
most 100 rows of at most 64 KiB each (~6.4 MiB), against a per-request
budget of 32 MiB and a per-request record budget of 10,000. Fetching the
whole budget at once would mean holding up to 640 MiB of bodies in memory
to decide which few of them match, which is the opposite of ADR-025
Section 6's "bounded server memory".

Deliberately equal to the 100-result page cap, which makes the common
case -- a dense window where most records match -- exactly one round
trip."""

_GCM_TAG_BYTES = 16
"""AES-256-GCM's authentication tag length. `storage.log_content_cipher`
uses `cryptography`'s `AESGCM`, whose ciphertext is the plaintext plus
this tag, so plaintext length is derivable from ciphertext length without
decrypting -- which is what lets the scan's byte budget be enforced
BEFORE a plaintext exists. Asserted against a real captured body in
`tests/conformance/test_adr025_log_search.py` rather than trusted as a
modelled property of the dependency."""


def _predicted_plaintext_bytes(ciphertext: bytes) -> int:
    """How many UTF-8 bytes `ciphertext` will decrypt to.

    Exact for AES-256-GCM (see `_GCM_TAG_BYTES`), and used only to decide
    whether the next record still fits the scan's byte budget. The budget
    is then charged the ACTUAL decrypted length, so a wrong prediction
    would show up as a wrong budget decision, not as a wrong reported
    count -- and the conformance suite pins the prediction against real
    ciphertext so it cannot quietly become wrong."""
    return max(0, len(ciphertext) - _GCM_TAG_BYTES)


def _log_content_to_row(
    content: LogContent,
    *,
    keyring: LogContentKeyring | None = None,
    ttl_seconds: int | None = None,
) -> dict[str, Any]:
    """ADR-025 Phase 4 item 2: encrypts a PRESENT body before it reaches a
    durable row -- `log_content` never holds plaintext.

    A body is stored only when it arrived `PRESENT` AND a usable active
    key AND a finite positive retention are both configured. Any of those
    missing yields the unavailable shape below rather than a plaintext
    fallback (ADR-025 Section 4). `captured_at` is the retention anchor:
    `expires_at = captured_at + ttl`, so a retry of an already-stored
    record cannot extend it -- the first accepted capture's own
    `captured_at` is what persists (Section 5: "Retention starts at first
    accepted capture; a retry cannot extend it")."""
    captured_at = _parse_timestamp(content.captured_at)
    row: dict[str, Any] = {
        "log_id": content.log_id,
        "schema_version": content.schema_version,
        "tenant_id": content.tenant_id,
        "project_id": content.project_id,
        "application_id": content.application_id,
        "capture_mode": content.capture_mode.value,
        "captured_at": captured_at,
        "body_status": content.body_status.value,
        "key_id": None,
        "payload_version": None,
        "nonce": None,
        "ciphertext": None,
        "expires_at": None,
    }
    if (
        content.body is None
        or content.body_status != ContentAvailability.PRESENT
        or keyring is None
        or not keyring.can_write()
        or ttl_seconds is None
    ):
        if content.body is not None:
            # A rendered body with no usable keyring/retention must never
            # be written in the clear, and must not be reported PRESENT
            # either -- downgrade this row to unavailable.
            row["body_status"] = ContentAvailability.NOT_CAPTURED.value
        return row

    try:
        expires_at = captured_at + timedelta(seconds=ttl_seconds)
    except (OverflowError, ValueError, OSError):
        # Independent review (2026-11-27, finding 3): an out-of-range TTL
        # must never break ingestion. Settings rejects such values up
        # front, so reaching here means a caller constructed the store
        # directly -- fail closed on the BODY only, inside the optional
        # capture path, never by raising out of the batch.
        row["body_status"] = ContentAvailability.NOT_CAPTURED.value
        return row

    key_id, key = keyring.active()
    encrypted = encrypt_log_body(
        content.body,
        tenant_id=content.tenant_id,
        project_id=content.project_id,
        application_id=content.application_id,
        log_id=content.log_id,
        key_id=key_id,
        key=key,
    )
    row.update(
        key_id=encrypted.key_id,
        payload_version=encrypted.payload_version,
        nonce=encrypted.nonce,
        ciphertext=encrypted.ciphertext,
        expires_at=expires_at,
    )
    return row


def _row_to_log_batch_result(row: Any, *, replayed: bool) -> LogBatchResult:
    return LogBatchResult(
        replayed=replayed,
        accepted_count=row.original_accepted_count,
        duplicate_count=row.original_accepted_count if replayed else 0,
        unsupported_body_count=row.original_unsupported_body_count,
        rejected={
            LogIngestionRejectionReason(reason): count
            for reason, count in row.original_rejected_json.items()
        },
    )


def _link_to_row(link: EvaluationLinkRow) -> dict[str, Any]:
    return {
        "tenant_id": link.tenant_id,
        "evaluation_id": link.evaluation_id,
        "project_id": link.project_id,
        "application_id": link.application_id,
        "trace_id": link.trace_id,
        "span_id": link.span_id,
        "interaction_id": link.interaction_id,
        "state": link.state,
        "first_received_at": link.first_received_at,
        "expires_at": link.expires_at,
        "event_received": link.event_received,
        "span_received": link.span_received,
    }


def _row_to_link(row: Any) -> EvaluationLinkRow:
    return EvaluationLinkRow(
        tenant_id=row.tenant_id,
        evaluation_id=row.evaluation_id,
        project_id=row.project_id,
        application_id=row.application_id,
        trace_id=row.trace_id,
        span_id=row.span_id,
        interaction_id=row.interaction_id,
        state=row.state,
        first_received_at=row.first_received_at,
        expires_at=row.expires_at,
        event_received=row.event_received,
        span_received=row.span_received,
    )


def _tenant_scope_clauses(tenant: TenantContext) -> list[ColumnElement[bool]]:
    """SQL-level equivalent of `TenantContext.authorizes()`, for queries
    that can return many rows (unlike `get_reliability_event`'s single-row
    post-fetch check): always scoped to the tenant; additionally to
    `project_id`/`application_id` only when `tenant` itself is narrowed to
    that scope."""
    clauses: list[ColumnElement[bool]] = [reliability_events.c.tenant_id == tenant.tenant_id]
    if tenant.project_id is not None:
        clauses.append(reliability_events.c.project_id == tenant.project_id)
    if tenant.application_id is not None:
        clauses.append(reliability_events.c.application_id == tenant.application_id)
    return clauses


def _content_scope_clauses(tenant: TenantContext) -> list[ColumnElement[bool]]:
    """`_tenant_scope_clauses`'s equivalent for `log_content`.

    ADR-025 Phase 4 item 3: these are PREDICATES ON THE LOOKUP, never a
    check applied to a fetched row. A single-record read by `log_id`
    could have been written as "fetch, then compare scope", but that
    discloses the existence (and the scope attributes) of a record the
    caller is not authorized for -- the exact pattern an earlier review
    round rejected elsewhere in this repo. Scoping the query instead
    makes an out-of-scope record and an absent one the same answer."""
    clauses: list[ColumnElement[bool]] = []
    if tenant.project_id is not None:
        clauses.append(log_content.c.project_id == tenant.project_id)
    if tenant.application_id is not None:
        clauses.append(log_content.c.application_id == tenant.application_id)
    return clauses


def _span_tenant_scope_clauses(tenant: TenantContext) -> list[ColumnElement[bool]]:
    """`_tenant_scope_clauses`'s own equivalent for queries against
    `spans` instead of `reliability_events`."""
    clauses: list[ColumnElement[bool]] = [spans.c.tenant_id == tenant.tenant_id]
    if tenant.project_id is not None:
        clauses.append(spans.c.project_id == tenant.project_id)
    if tenant.application_id is not None:
        clauses.append(spans.c.application_id == tenant.application_id)
    return clauses


def _null_aware_key_components(
    col: ColumnElement[str | None],
) -> tuple[ColumnElement[int], ColumnElement[str]]:
    """Independent review follow-up (2026-11-25, discovery keyset
    finding): `func.coalesce(col, "")` alone maps a truly-NULL value
    and an actual empty string onto the exact same sort-key component,
    making two different rows indistinguishable to a keyset `>`
    comparison -- one gets silently skipped under small-page
    pagination. Expands one nullable dimension into an explicit
    `(is_null_flag, coalesced_value)` pair so NULL always sorts before
    (and compares distinct from) `""`."""
    return (case((col.is_(None), 0), else_=1), func.coalesce(col, ""))


def _null_aware_literal_components(
    value: str | None,
) -> tuple[ColumnElement[int], ColumnElement[str]]:
    """The `after`-cursor counterpart to `_null_aware_key_components` --
    converts one decoded cursor value into the same `(is_null_flag,
    coalesced_value)` shape so the continuation comparison uses an
    identical key to the `ORDER BY` itself."""
    if value is None:
        return (literal(0), literal(""))
    return (literal(1), literal(value))


def _log_tenant_scope_clauses(tenant: TenantContext) -> list[ColumnElement[bool]]:
    """`_span_tenant_scope_clauses`'s own equivalent for queries against
    `normalized_logs` instead of `spans` -- Phase 4 discovery's own
    cross-table scope-intersection, baked into the query itself, never
    filtered after. `project_id`/`application_id` are required on
    `normalized_logs` (unlike spans' own optional columns), but the
    clause is still conditional here since a caller's `tenant` may
    leave either `None` to mean "every project/application this
    credential is authorized for," not "every project/application this
    log happens to have.\""""
    clauses: list[ColumnElement[bool]] = [normalized_logs.c.tenant_id == tenant.tenant_id]
    if tenant.project_id is not None:
        clauses.append(normalized_logs.c.project_id == tenant.project_id)
    if tenant.application_id is not None:
        clauses.append(normalized_logs.c.application_id == tenant.application_id)
    return clauses


def _link_tenant_scope_clauses(tenant: TenantContext) -> list[ColumnElement[bool]]:
    """`_tenant_scope_clauses`'s own equivalent for queries against
    `evaluation_links` instead of `reliability_events`. The same tenant_id
    can legitimately own the same trace_id under two different
    project/application scopes (nothing in the schema forbids it), so a
    project/application-narrowed query must apply this same narrowing to
    `evaluation_links`, not just to `spans` -- otherwise a project-scoped
    read can see another project's evaluation state for a trace_id it
    happens to share (review-evidence/g8-span-aggregates-review-2026-10-29)."""
    clauses: list[ColumnElement[bool]] = [evaluation_links.c.tenant_id == tenant.tenant_id]
    if tenant.project_id is not None:
        clauses.append(evaluation_links.c.project_id == tenant.project_id)
    if tenant.application_id is not None:
        clauses.append(evaluation_links.c.application_id == tenant.application_id)
    return clauses


def _claim_tenant_scope_clauses(tenant: TenantContext) -> list[ColumnElement[bool]]:
    """`_tenant_scope_clauses`'s own equivalent for `evaluation_claims`.

    The same reason `_link_tenant_scope_clauses` exists for
    `evaluation_links`: `evaluation_claims` carries its own denormalized
    project/application columns precisely so a project-scoped claim read
    is an indexed SQL predicate and never has to trust that an
    evaluation_id is unique across a tenant's projects."""
    clauses: list[ColumnElement[bool]] = [evaluation_claims.c.tenant_id == tenant.tenant_id]
    if tenant.project_id is not None:
        clauses.append(evaluation_claims.c.project_id == tenant.project_id)
    if tenant.application_id is not None:
        clauses.append(evaluation_claims.c.application_id == tenant.application_id)
    return clauses


def _claim_counts(
    *,
    statuses: Sequence[str],
    total_claim_count: int,
    evaluations_with_projection: int,
    evaluations_without_projection: int,
) -> ClaimFindingCounts:
    """Tallies ADR-022's four finding statuses and derives
    `no_finding_count`.

    `max(0, ...)` on the derived count is defensive, not expected:
    `schemas.reliability_event.ClaimSummary` already rejects a projection
    whose `total_claim_count` is below its own finding count, so the
    subtraction cannot legitimately go negative. Clamping means a future
    write path that bypassed that validation surfaces as a zero rather
    than a negative count leaking into a dashboard cell."""
    counts = StatusCounter(statuses)
    finding_total = len(statuses)
    return ClaimFindingCounts(
        supported_count=counts.get(ClaimFindingStatus.SUPPORTED.value, 0),
        unsupported_count=counts.get(ClaimFindingStatus.UNSUPPORTED.value, 0),
        contradicted_count=counts.get(ClaimFindingStatus.CONTRADICTED.value, 0),
        insufficient_evidence_count=counts.get(ClaimFindingStatus.INSUFFICIENT_EVIDENCE.value, 0),
        total_claim_count=total_claim_count,
        no_finding_count=max(0, total_claim_count - finding_total),
        evaluations_with_projection=evaluations_with_projection,
        evaluations_without_projection=evaluations_without_projection,
    )


def _percentile(sorted_values: Sequence[float], fraction: float) -> float:
    """Nearest-rank percentile over an already-sorted sequence --
    deliberately simple (no interpolation) since this method's own
    inputs are fetched-and-sorted-in-Python, same tradeoff
    `aggregate_reliability_events` already makes elsewhere in this file
    (full-row fetch, Python-side aggregation, not a SQL window
    function). `sorted_values` must be non-empty; callers only call this
    once `latency_measured_count > 0`."""
    index = min(len(sorted_values) - 1, int(fraction * len(sorted_values)))
    return sorted_values[index]


def _token_aggregate(usage_jsons: Sequence[dict[str, Any]]) -> TokenAggregate:
    """`docs/LOW_LEVEL_IMPLEMENTATION.md`: "token totals use known counts
    and report unknown count" -- a span whose `usage.total_tokens` is
    `None` contributes to `unknown_count` only, never as zero to the
    sums. Shared shape with `_cost_totals_by_bucket` below: both read
    directly from a `Usage`-shaped dict (`ReliabilityEvent.usage_summary`
    or `NormalizedSpan.usage` -- identical schema)."""
    input_tokens = 0
    output_tokens = 0
    total_tokens = 0
    measured_count = 0
    unknown_count = 0
    for usage in usage_jsons:
        total = usage.get("total_tokens")
        if total is None:
            unknown_count += 1
            continue
        measured_count += 1
        total_tokens += total
        input_tokens += usage.get("input_tokens") or 0
        output_tokens += usage.get("output_tokens") or 0
    return TokenAggregate(
        input_tokens=input_tokens,
        output_tokens=output_tokens,
        total_tokens=total_tokens,
        measured_count=measured_count,
        unknown_count=unknown_count,
    )


def _span_group_statistics(
    rows: Sequence[Any],
) -> tuple[int, int, float | None, float | None, int, TokenAggregate, list[CostBucket], int]:
    """Shared per-group computation for both `aggregate_spans` (one
    group: the whole window) and `aggregate_models` (one group per
    provider/model/version) -- same formulas, same `known_status_count`/
    `error_count`/latency/token/cost rules either way (`storage.aggregates.
    SpanOverviewAggregate`'s own docstring has the exact definitions).
    Returns `(known_status_count, error_count, latency_p50_ms,
    latency_p95_ms, latency_measured_count, tokens, cost_buckets,
    cost_unavailable_count)`."""
    known_status_count = 0
    error_count = 0
    latencies_ms: list[float] = []
    for row in rows:
        if row.status != SpanStatus.UNSET.value:
            known_status_count += 1
            if row.status == SpanStatus.ERROR.value:
                error_count += 1
        latencies_ms.append((row.ended_at - row.started_at).total_seconds() * 1000.0)

    latencies_ms.sort()
    latency_measured_count = len(latencies_ms)
    latency_p50_ms = _percentile(latencies_ms, 0.50) if latencies_ms else None
    latency_p95_ms = _percentile(latencies_ms, 0.95) if latencies_ms else None

    tokens = _token_aggregate([row.usage_json for row in rows])
    cost_totals, cost_unavailable_count = _cost_totals_by_bucket(
        [row.usage_json.get("cost") or {} for row in rows]
    )
    cost_buckets = [
        CostBucket(
            currency=currency, pricing_version=pricing_version, amount=amount, measured_count=count
        )
        for currency, pricing_version, amount, count in cost_totals
    ]
    return (
        known_status_count,
        error_count,
        latency_p50_ms,
        latency_p95_ms,
        latency_measured_count,
        tokens,
        cost_buckets,
        cost_unavailable_count,
    )


class PostgresTelemetryStore(TelemetryStore):
    """See `storage.backend.TelemetryStore` for the contract this
    implements. Construct one instance per process, sharing one
    `AsyncEngine` from `storage.postgres.engine.create_storage_engine`."""

    def __init__(
        self,
        engine: AsyncEngine,
        *,
        reconciliation_window: timedelta = DEFAULT_RECONCILIATION_WINDOW,
        replay_horizon: timedelta = DEFAULT_REPLAY_HORIZON,
        reconciliation_expired_counter: Counter | None = None,
        reconciliation_conflict_counter: Counter | None = None,
        authority_client: LogLifecycleAuthorityStore | None = None,
        content_keyring: LogContentKeyring | None = None,
        content_ttl_seconds: int | None = None,
    ) -> None:
        if not (timedelta(0) < reconciliation_window <= MAX_RECONCILIATION_WINDOW):
            raise ValueError(
                f"reconciliation_window must be in (0, {MAX_RECONCILIATION_WINDOW}], "
                f"got {reconciliation_window}"
            )
        if replay_horizon <= timedelta(0):
            raise ValueError(f"replay_horizon must be positive, got {replay_horizon}")
        self._engine = engine
        self._reconciliation_window = reconciliation_window
        self._replay_horizon = replay_horizon
        # ADR-025 Phase 3 Slice A, independent review (2026-11-24,
        # findings 1/2/5): `apply_log_retirements`'s own load-bearing
        # verification/reconciliation dependency on the
        # LogLifecycleAuthority -- `None` is a valid, deliberately
        # fail-closed configuration (that ONE method refuses to mutate
        # anything without it, never silently skips verification); every
        # other method on this store is wholly unaffected. The
        # composition root (`query.api.bootstrap`) is what constructs
        # and injects a real instance, mirroring
        # `collector.ingress.bootstrap`'s own authority-engine wiring
        # for the (unrelated) admission gate.
        self._authority_client = authority_client
        # ADR-025 Phase 4 item 2 (approved capture profile): the
        # LogContentStore's own independent keyring and finite retention.
        # Both `None` is a valid, fail-closed configuration -- a body that
        # arrives PRESENT with no usable keyring is persisted unavailable
        # rather than in the clear ("No usable sanitizer/policy means no
        # body capture, not plaintext fallback"). The composition root
        # (`collector.ingress.bootstrap`) injects the real values.
        self._content_keyring = content_keyring
        self._content_ttl_seconds = content_ttl_seconds
        # G6_FINAL_REVIEW_2026-10-24.md: "once-per-link reconciliation-
        # expiry/conflict metrics are not wired through the current
        # parser/storage paths." `None` (the default, used by every
        # conformance test that does not pass one) simply means metrics
        # are not recorded -- never affects correlation behavior, same
        # "best-effort side effect" rule ADR-021 already applies to this
        # module's other instrumentation. Callers pass the already-built
        # Counter (from `operations.metrics.install_metrics`), never a bare
        # registry: this constructor can run many times against the same
        # registry (`bootstrap.lifespan` re-entering in tests), and a
        # second `Counter(...)` call on an already-populated registry
        # raises `DuplicateTimeseries`.
        self._reconciliation_expired_total = reconciliation_expired_counter
        self._reconciliation_conflict_total = reconciliation_conflict_counter

    async def _record_claim_summary(
        self,
        conn: AsyncConnection,
        event: ReliabilityEvent,
        received_at: datetime,
    ) -> None:
        """ADR-022: persist this event's claim findings, idempotently, and
        reject a conflicting assertion rather than overwriting it.

        Runs inside `record_reliability_event`'s own transaction, so a
        rejected conflict rolls the whole event back -- accepting the
        event while silently dropping its claims would leave
        `claim_total_count` describing findings that were never stored.

        Order matters: insert with `ON CONFLICT DO NOTHING` first, then
        read back every row for this evaluation's claim identities and
        compare. A row that already existed with identical status and
        rationale code is a replay and is accepted silently; one that
        differs is a genuine producer disagreement and raises. Doing it in
        this order (rather than select-then-insert) keeps the check
        correct under a concurrent insert of the same identity: the loser
        of the race still reads the winner's committed row and compares
        against it."""
        summary = event.claim_summary
        if summary is None or not summary.findings:
            return

        rows = [
            {
                "tenant_id": event.tenant_id,
                "evaluation_id": event.evaluation_id,
                "claim_id": claim_id,
                "project_id": event.project_id,
                "application_id": event.application_id,
                "status": finding.status.value,
                "rationale_code": finding.rationale_code,
                "received_at": received_at,
            }
            for claim_id, finding in summary.findings.items()
        ]
        await conn.execute(
            pg_insert(evaluation_claims)
            .values(rows)
            .on_conflict_do_nothing(index_elements=["tenant_id", "evaluation_id", "claim_id"])
        )

        stored = (
            await conn.execute(
                select(
                    evaluation_claims.c.claim_id,
                    evaluation_claims.c.status,
                    evaluation_claims.c.rationale_code,
                ).where(
                    evaluation_claims.c.tenant_id == event.tenant_id,
                    evaluation_claims.c.evaluation_id == event.evaluation_id,
                    evaluation_claims.c.claim_id.in_(list(summary.findings)),
                )
            )
        ).all()

        conflicts: list[dict[str, Any]] = []
        for row in stored:
            finding = summary.findings[row.claim_id]
            if row.status == finding.status.value and row.rationale_code == (
                finding.rationale_code
            ):
                continue
            if len(conflicts) < MAX_REPORTED_CLAIM_CONFLICTS:
                # Bounded diagnostics (ADR-022): claim identity and the two
                # disagreeing bounded values only -- there is no claim text
                # in this projection to leak even by accident.
                conflicts.append(
                    {
                        "claim_id": row.claim_id,
                        "stored_status": row.status,
                        "stored_rationale_code": row.rationale_code,
                        "incoming_status": finding.status.value,
                        "incoming_rationale_code": finding.rationale_code,
                    }
                )
        if conflicts:
            raise ClaimSummaryConflictError(
                f"event {event.event_id!r} asserts claim findings that conflict with "
                f"those already recorded for evaluation {event.evaluation_id!r}",
                details={
                    "evaluation_id": event.evaluation_id,
                    "conflicts": conflicts,
                    "reported_conflict_limit": MAX_REPORTED_CLAIM_CONFLICTS,
                },
            )

    async def record_reliability_event(self, event: ReliabilityEvent) -> bool:
        received_at = datetime.now(timezone.utc)
        stmt = (
            pg_insert(reliability_events)
            .values(**_event_to_row(event, received_at))
            .on_conflict_do_nothing(index_elements=["tenant_id", "event_id"])
            .returning(reliability_events.c.event_id)
        )
        # F4 (review-evidence/g6-coverage-fix-review-2026-10-25): accumulated
        # across every `_touch_evaluation_link` call in this one transaction,
        # applied only after it commits -- see that method's own docstring.
        expired_delta_total = 0
        conflict_delta_total = 0
        try:
            async with self._engine.begin() as conn:
                inserted = (await conn.execute(stmt)).first()
                # ADR-022: run on *every* delivery, not only a new insert.
                # A redelivery of an already-stored event must still be
                # checked for claim agreement -- that is exactly the
                # "duplicate events are idempotent, conflicting ones are
                # rejected" pair the ADR requires, and skipping it for
                # duplicates would let a disagreeing producer slip through
                # simply by reusing an event_id. The insert itself is
                # `ON CONFLICT DO NOTHING`, so a true replay writes nothing.
                await self._record_claim_summary(conn, event, received_at)
                if inserted is not None:
                    # ADR-021: every event with evaluation_id (always set --
                    # it is a required ReliabilityEvent field) touches a
                    # link, from either arrival order. Only a *new* insert
                    # touches it -- a replay of an already-stored event
                    # must not re-advance correlation state a second time.
                    link, expired_delta, conflict_delta = await self._touch_evaluation_link(
                        conn,
                        tenant_id=event.tenant_id,
                        evaluation_id=event.evaluation_id,
                        project_id=event.project_id,
                        application_id=event.application_id,
                        trace_id=event.trace_id,
                        span_id=event.span_id,
                        interaction_id=event.interaction_id,
                        source="event",
                        now=received_at,
                    )
                    expired_delta_total += expired_delta
                    conflict_delta_total += conflict_delta

                    # G6_FINAL_REVIEW_2026-10-24.md: "Interaction-only
                    # unique/ambiguous matching ... [is] not established by
                    # the current evaluation-ID-centric matching." An event
                    # naming no trace/span but an interaction_id can still
                    # resolve a trace -- ADR-021: "Interaction-only matches
                    # remain pending when ambiguous; do not guess a trace" --
                    # if exactly one distinct trace_id among this tenant's
                    # spans sharing that interaction_id is compatible with
                    # the link's own established scope. Only attempted while
                    # the link's trace is still unknown: once resolved
                    # (here or by any other touch), it is fixed forever, the
                    # same rule already governing project/application scope.
                    resolved_trace_id = event.trace_id
                    if (
                        resolved_trace_id is None
                        and event.interaction_id is not None
                        and link is not None
                        and link.trace_id is None
                    ):
                        interaction_rows = (
                            await conn.execute(
                                select(
                                    spans.c.trace_id, spans.c.project_id, spans.c.application_id
                                ).where(
                                    spans.c.tenant_id == event.tenant_id,
                                    spans.c.interaction_id == event.interaction_id,
                                )
                            )
                        ).all()
                        resolved = select_unique_trace_for_interaction(
                            link_project_id=link.project_id,
                            link_application_id=link.application_id,
                            candidates=[
                                InteractionSpanCandidate(
                                    row.trace_id, row.project_id, row.application_id
                                )
                                for row in interaction_rows
                            ],
                        )
                        if resolved is not None:
                            # R2 (review-evidence/g6-coverage-review-2026-10-25):
                            # resolving this trace already required finding
                            # spans sharing this interaction_id -- that is
                            # span-side proof on its own. `source="span"`
                            # (not "event", which only re-affirms a flag
                            # already set by this function's first touch
                            # above) completes the match directly; routing
                            # this through the exact-unique-span-matching
                            # block below instead left the link PENDING
                            # forever whenever the resolved trace legitimately
                            # contains more than one span, since that block
                            # requires picking exactly *one* span, which a
                            # trace-level match (ADR-021: "using trace_id
                            # alone") was never supposed to need.
                            link, expired_delta, conflict_delta = await self._touch_evaluation_link(
                                conn,
                                tenant_id=event.tenant_id,
                                evaluation_id=event.evaluation_id,
                                project_id=link.project_id,
                                application_id=link.application_id,
                                trace_id=resolved,
                                span_id=None,
                                interaction_id=event.interaction_id,
                                source="span",
                                now=received_at,
                            )
                            expired_delta_total += expired_delta
                            conflict_delta_total += conflict_delta
                            resolved_trace_id = resolved

                    # R3/F2 (review-evidence/g6-final-2026-10-24 and
                    # g6-fix-followup-2026-10-24): an event naming a
                    # trace -- an exact span_id if it has one, or ADR-021's
                    # "trace-level event ... using trace_id alone" if it
                    # does not -- correlates to a span even when the span
                    # itself carries no evaluation_id back-reference.
                    # Candidates are filtered against the *link's own
                    # established scope* (never the event's own, which may
                    # be absent or may not even be what finally won this
                    # link if a concurrent touch set it) -- a trace-level
                    # reference with more than one scope-compatible
                    # candidate is ambiguous and is never guessed.
                    if resolved_trace_id is not None and link is not None:
                        candidate_rows = (
                            await conn.execute(
                                select(
                                    spans.c.span_id, spans.c.project_id, spans.c.application_id
                                ).where(
                                    spans.c.tenant_id == event.tenant_id,
                                    spans.c.trace_id == resolved_trace_id,
                                )
                            )
                        ).all()
                        matched_span = select_unique_matching_span(
                            link_project_id=link.project_id,
                            link_application_id=link.application_id,
                            required_span_id=event.span_id,
                            candidates=[
                                SpanIdentity(row.span_id, row.project_id, row.application_id)
                                for row in candidate_rows
                            ],
                        )
                        if matched_span is not None:
                            # Representing the span's own actual scope here
                            # (not the event's) keeps this consistent with
                            # what the span's own native touch would have
                            # supplied.
                            _, expired_delta, conflict_delta = await self._touch_evaluation_link(
                                conn,
                                tenant_id=event.tenant_id,
                                evaluation_id=event.evaluation_id,
                                project_id=matched_span.project_id,
                                application_id=matched_span.application_id,
                                trace_id=resolved_trace_id,
                                span_id=matched_span.span_id,
                                interaction_id=event.interaction_id,
                                source="span",
                                now=received_at,
                            )
                            expired_delta_total += expired_delta
                            conflict_delta_total += conflict_delta
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise StorageUnavailableError(
                f"could not record reliability event {event.event_id!r}: {exc}"
            ) from exc
        # Only reached once the transaction above has actually committed.
        if self._reconciliation_expired_total is not None and expired_delta_total:
            self._reconciliation_expired_total.inc(expired_delta_total)
        if self._reconciliation_conflict_total is not None and conflict_delta_total:
            self._reconciliation_conflict_total.inc(conflict_delta_total)
        return inserted is not None

    async def _lock_evaluation_identity(
        self, conn: AsyncConnection, tenant_id: str, evaluation_id: str
    ) -> None:
        """R1 (review-evidence/g6-retirement-review-2026-10-25): serializes
        every path that can create or revive a link for one evaluation
        identity against `delete_reliability_events`'s own tombstone-then-
        delete for that same identity. A transaction-scoped Postgres
        advisory lock -- released automatically on commit or rollback,
        never needing an explicit unlock that a crash could skip -- keyed
        by a hash of (tenant_id, evaluation_id). `hashtext()` is not
        collision-free, but a collision here only ever makes two unrelated
        identities serialize against each other; it can never make an
        identity go unprotected, so it is safe to use for this purpose.

        Acquired before the caller reads `retired_evaluations` or decides
        what to tombstone, so that whichever side gets here first finishes
        its *entire* transaction -- commit or rollback -- before the other
        proceeds. A bare `SELECT` from `retired_evaluations` with no lock
        cannot close this gap on its own: it only ever answers "was this
        identity retired as of a moment that already passed," and a second
        transaction can still write the tombstone in the gap between that
        answer and this one's own write."""
        await conn.execute(
            select(
                func.pg_advisory_xact_lock(func.hashtext(tenant_id), func.hashtext(evaluation_id))
            )
        )

    async def _is_retired(self, conn: AsyncConnection, tenant_id: str, evaluation_id: str) -> bool:
        return (
            await conn.execute(
                select(1).where(
                    retired_evaluations.c.tenant_id == tenant_id,
                    retired_evaluations.c.evaluation_id == evaluation_id,
                )
            )
        ).first() is not None

    async def _touch_evaluation_link(
        self,
        conn: AsyncConnection,
        *,
        tenant_id: str,
        evaluation_id: str,
        project_id: str | None,
        application_id: str | None,
        trace_id: str | None,
        span_id: str | None,
        interaction_id: str | None,
        source: str,
        now: datetime,
    ) -> tuple[EvaluationLinkRow | None, int, int]:
        """Best-effort correlation side effect (ADR-021): never raises,
        and never affects whether the caller's own event/span insert
        succeeds -- a scope/reference conflict here is logged and the
        touch is dropped, except for a lazy-expiry flip, which is always
        persisted even then. Returns `(link, expired_delta, conflict_delta)`
        -- the link row (its established scope is what a caller doing
        trace-level matching afterwards must filter candidates by -- never
        the touch's own possibly-incompatible input), or `None` only in
        the pathological case noted below, plus how many expiry/conflict
        transitions this one call made.

        F4 (review-evidence/g6-coverage-fix-review-2026-10-25): this
        deliberately does *not* increment the metrics itself -- this
        method runs inside the caller's own open transaction, which a
        later statement in that same transaction can still roll back.
        Incrementing a process-wide Prometheus counter cannot be rolled
        back with it, so every caller must accumulate these deltas and
        apply them only after its own `async with ... begin()` block has
        exited successfully (i.e. after a real commit).

        R1 (review-evidence/g6-final-2026-10-24): a bare SELECT-then-
        INSERT/UPDATE previously let a concurrent first arrival's own
        contribution vanish -- it lost the `ON CONFLICT DO NOTHING` race
        for a brand-new row and simply returned without ever applying
        its own flag to the row the other transaction won. This now
        always attempts the insert first. If it wins, this transaction
        created the row with its own contribution already in it, done.
        If it loses, Postgres's own unique-index conflict check blocks
        this statement until the winning transaction commits (or rolls
        back) -- so by the time we resume, the winning row is guaranteed
        committed and visible. The following `SELECT ... FOR UPDATE` then
        locks it before merging, serializing against any other
        concurrent toucher of the same identity for the rest of this
        transaction, so no update here is ever lost to another one
        in flight.

        F1 (review-evidence/g6-coverage-fix-review-2026-10-25): checked
        before anything else -- a retired identity (its full marker row
        already deleted, but its tombstone still present) must never get
        a fresh `PENDING` link at all. This is what actually enforces
        the replay boundary; the deletion floor on the full marker row
        only ever governed when that row becomes eligible for removal,
        never whether the identity could be revived afterward."""
        # R1 (review-evidence/g6-retirement-review-2026-10-25): unlocked
        # fast path -- cheap, and correct on its own for the overwhelming
        # majority of calls, where nothing is concurrently retiring this
        # exact identity. Deliberately NOT locked: a real, authoritative
        # recheck only has to happen around the one branch below that can
        # actually revive a retired identity (a brand-new row, with no
        # existing row for Postgres's own unique index to naturally
        # serialize against) -- see the comment at that branch. Guarding
        # every touch unconditionally here, before this caller's own
        # earlier work in this transaction, would block
        # `delete_reliability_events`'s own lock attempt on this identity
        # for that whole span even though retention's actual work is
        # fast, and would also defeat the ordinary existing-row
        # conflict/merge path's own concurrency (two genuinely concurrent
        # first arrivals for the same identity, unrelated to retirement,
        # rely on reaching their own `INSERT ... ON CONFLICT` together).
        if await self._is_retired(conn, tenant_id, evaluation_id):
            return None, 0, 0

        link = new_link(
            tenant_id=tenant_id,
            evaluation_id=evaluation_id,
            project_id=project_id,
            application_id=application_id,
            trace_id=trace_id,
            span_id=span_id,
            interaction_id=interaction_id,
            source=source,  # type: ignore[arg-type]
            now=now,
            window=self._reconciliation_window,
        )
        inserted = (
            await conn.execute(
                pg_insert(evaluation_links)
                .values(**_link_to_row(link))
                .on_conflict_do_nothing(index_elements=["tenant_id", "evaluation_id"])
                .returning(evaluation_links.c.tenant_id)
            )
        ).first()
        if inserted is not None:
            # R1 (review-evidence/g6-retirement-review-2026-10-25): this
            # is exactly the dangerous branch -- a brand-new row, with no
            # existing row for Postgres's own unique index to naturally
            # serialize this against `delete_reliability_events`'s own
            # tombstone-then-delete of the *same* identity. The fast
            # check above can be stale (it ran before this insert, and a
            # concurrent retention run could have committed its tombstone
            # in between): only this authoritative, lock-protected
            # recheck -- taken immediately after the row exists, before
            # this transaction commits it -- can close that gap. The lock
            # is `delete_reliability_events`'s own per-identity lock (see
            # `_lock_evaluation_identity`), so whichever side gets here
            # first for this identity finishes its whole transaction
            # before the other proceeds. If retention already committed,
            # this recheck sees the tombstone and this insert is undone
            # before anything else can observe it; if retention is still
            # waiting for this same lock, it will see this transaction's
            # own fresh row once it gets to act, and correctly skip
            # tombstoning an identity that is not actually source-free.
            await self._lock_evaluation_identity(conn, tenant_id, evaluation_id)
            if await self._is_retired(conn, tenant_id, evaluation_id):
                await conn.execute(
                    delete(evaluation_links).where(
                        evaluation_links.c.tenant_id == tenant_id,
                        evaluation_links.c.evaluation_id == evaluation_id,
                    )
                )
                return None, 0, 0
            return link, 0, 0  # this transaction created the row fresh; nothing more to merge

        existing_row = (
            await conn.execute(
                select(evaluation_links)
                .where(
                    evaluation_links.c.tenant_id == tenant_id,
                    evaluation_links.c.evaluation_id == evaluation_id,
                )
                .with_for_update()
            )
        ).first()
        if existing_row is None:
            # The insert conflicted, so a row must exist -- a concurrent
            # delete between the conflict and this read would be the
            # only way here, which `delete_reliability_events` never
            # does within an overlapping window (it only ever removes a
            # fully-orphaned marker, never one a touch just created).
            return None, 0, 0

        existing = _row_to_link(existing_row)
        try:
            updated = touch_link(
                existing,
                project_id=project_id,
                application_id=application_id,
                trace_id=trace_id,
                span_id=span_id,
                interaction_id=interaction_id,
                source=source,  # type: ignore[arg-type]
                now=now,
            )
        except EvaluationLinkConflict as exc:
            logger.warning("evaluation_link conflict for %r: %s", evaluation_id, exc)
            expired = apply_lazy_expiry(existing, now=now)
            if expired.state != existing.state:
                await conn.execute(
                    update(evaluation_links)
                    .where(
                        evaluation_links.c.tenant_id == tenant_id,
                        evaluation_links.c.evaluation_id == evaluation_id,
                    )
                    .values(state=expired.state)
                )
                return expired, 1, 1
            return existing, 0, 1

        expired_delta = (
            1
            if existing.state != RECONCILIATION_EXPIRED and updated.state == RECONCILIATION_EXPIRED
            else 0
        )

        link_values = _link_to_row(updated)
        del link_values["tenant_id"], link_values["evaluation_id"]
        await conn.execute(
            update(evaluation_links)
            .where(
                evaluation_links.c.tenant_id == tenant_id,
                evaluation_links.c.evaluation_id == evaluation_id,
            )
            .values(**link_values)
        )
        return updated, expired_delta, 0

    async def get_reliability_event(
        self, tenant: TenantContext, evaluation_id: str
    ) -> ReliabilityEvent | None:
        try:
            async with self._engine.connect() as conn:
                row = (
                    await conn.execute(
                        select(reliability_events)
                        .where(
                            reliability_events.c.tenant_id == tenant.tenant_id,
                            reliability_events.c.evaluation_id == evaluation_id,
                        )
                        # Multiple rows can share (tenant_id, evaluation_id) --
                        # the PK is (tenant_id, event_id) -- so pick the most
                        # recently received one, same recency rule a future
                        # `supersedes` lineage would need anyway.
                        .order_by(reliability_events.c.received_at.desc())
                        .limit(1)
                    )
                ).first()
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise StorageUnavailableError(
                f"could not read evaluation {evaluation_id!r}: {exc}"
            ) from exc
        if row is None:
            return None
        if not tenant.authorizes(row.project_id, row.application_id):
            return None
        return _row_to_event(row)

    async def list_reliability_events(
        self,
        tenant: TenantContext,
        *,
        since: datetime,
        until: datetime,
        limit: int,
        after: tuple[datetime, str] | None = None,
    ) -> EventPage:
        clauses = _tenant_scope_clauses(tenant)
        # Half-open [since, until): ADR-021's "adjacent windows do not
        # overlap" -- occurred_at == until belongs to the *next* window,
        # not this one.
        clauses.append(reliability_events.c.occurred_at >= since)
        clauses.append(reliability_events.c.occurred_at < until)
        if after is not None:
            after_occurred_at, after_event_id = after
            clauses.append(
                tuple_(reliability_events.c.occurred_at, reliability_events.c.event_id)
                < tuple_(literal(after_occurred_at), literal(after_event_id))
            )
        stmt = (
            select(reliability_events)
            .where(*clauses)
            .order_by(reliability_events.c.occurred_at.desc(), reliability_events.c.event_id.desc())
            # One extra row: its presence alone tells us whether a next page
            # exists, without a separate COUNT query.
            .limit(limit + 1)
        )
        try:
            async with self._engine.connect() as conn:
                rows = (await conn.execute(stmt)).all()
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise StorageUnavailableError(f"could not list reliability events: {exc}") from exc
        has_more = len(rows) > limit
        page_rows = rows[:limit]
        next_position = (
            (page_rows[-1].occurred_at, page_rows[-1].event_id) if has_more and page_rows else None
        )
        return EventPage(
            items=[_row_to_event(row) for row in page_rows], next_position=next_position
        )

    async def aggregate_reliability_events(
        self, tenant: TenantContext, *, since: datetime, until: datetime
    ) -> list[CalibrationClassAggregate]:
        clauses = _tenant_scope_clauses(tenant)
        # Event time, not receipt time (ADR-021: "Evaluation aggregate
        # windows use occurred_at, not received_at"), half-open for the
        # same adjacent-window reason as list_reliability_events above.
        clauses.append(reliability_events.c.occurred_at >= since)
        clauses.append(reliability_events.c.occurred_at < until)
        stmt = select(reliability_events).where(*clauses)
        try:
            async with self._engine.connect() as conn:
                rows = (await conn.execute(stmt)).all()
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise StorageUnavailableError(f"could not aggregate reliability events: {exc}") from exc
        return _aggregate_rows(rows)

    async def delete_reliability_events(
        self,
        tenant_id: str,
        *,
        before: datetime,
        project_id: str | None = None,
        application_id: str | None = None,
    ) -> int:
        """Coordinated retention (docs/storage-query.md, ADR-021): deletes
        this tenant's `reliability_events` rows older than `before`, plus
        any now-eligible `spans` and non-expired `evaluation_links` rows,
        all in one transaction -- never on independent per-table cutoffs,
        since dropping an `evaluation_links` marker while its source
        record (or a still-live redelivery of it) remains is exactly
        what would let a later replay revive an already-expired
        correlation. A `PENDING`/`AVAILABLE` `evaluation_links` row is
        only ever removed once nothing with its identity remains in
        either source table, and even then only once the marker itself
        is at least as old as this same cutoff -- so a link still
        legitimately waiting on its other half is never dropped early.

        R6 (review-evidence/g6-coverage-review-2026-10-25): a bounded
        replay horizon, superseding R4 (review-evidence/
        g6-final-2026-10-24)'s "retain every expired marker indefinitely"
        rule -- that rule was deliberately provisional ("until a real,
        separately-tested replay-horizon mechanism exists"), and the new
        admin-authenticated deletion endpoint made permanent retention an
        actual operational path rather than a theoretical one. ADR-021:
        "Retain bounded expiry markers for as long as the corresponding
        source/identity can be replayed under the supported retention
        policy." Per explicit project-owner direction (no default
        retention period, `before` always the caller's own decision):
        the operator's own `before` cutoff *is* the replay horizon here
        too, applied to the marker's `expires_at` rather than exempting
        `RECONCILIATION_EXPIRED` rows altogether -- a marker is eligible
        for deletion once its deadline is at least as old as `before`,
        the same safety margin a non-expired marker already gets against
        its own `first_received_at`. The existing source-nonexistence
        guards below still apply identically to both cases.
        """
        event_clauses: list[ColumnElement[bool]] = [
            reliability_events.c.tenant_id == tenant_id,
            reliability_events.c.received_at < before,
        ]
        span_clauses: list[ColumnElement[bool]] = [
            spans.c.tenant_id == tenant_id,
            spans.c.received_at < before,
        ]
        # R6: the hard floor a caller's own `before` can never shorten --
        # an expired marker must stay protected for at least
        # `self._replay_horizon` *past its own deadline*, regardless of
        # how aggressive a `before` is passed. Evaluated against the real
        # clock, not `before` itself, so this floor cannot be bypassed by
        # simply choosing a far-future cutoff.
        replay_eligible_before = datetime.now(timezone.utc) - self._replay_horizon
        no_source_remains = [
            ~exists(
                select(1).where(
                    reliability_events.c.tenant_id == evaluation_links.c.tenant_id,
                    reliability_events.c.evaluation_id == evaluation_links.c.evaluation_id,
                )
            ),
            ~exists(
                select(1).where(
                    spans.c.tenant_id == evaluation_links.c.tenant_id,
                    spans.c.trace_id == evaluation_links.c.trace_id,
                    spans.c.span_id == evaluation_links.c.span_id,
                )
            ),
        ]
        # F1 (review-evidence/g6-coverage-fix-review-2026-10-25): isolated
        # from the non-expired branch below so a tombstone (see
        # `retired_evaluations`) can be written for exactly this set,
        # and only this set, right before it is deleted.
        expired_and_eligible = and_(
            evaluation_links.c.state == RECONCILIATION_EXPIRED,
            evaluation_links.c.expires_at.isnot(None),
            evaluation_links.c.expires_at < before,
            evaluation_links.c.expires_at < replay_eligible_before,
            *no_source_remains,
        )
        scope_clauses: list[ColumnElement[bool]] = []
        if project_id is not None:
            event_clauses.append(reliability_events.c.project_id == project_id)
            span_clauses.append(spans.c.project_id == project_id)
            scope_clauses.append(evaluation_links.c.project_id == project_id)
        if application_id is not None:
            event_clauses.append(reliability_events.c.application_id == application_id)
            span_clauses.append(spans.c.application_id == application_id)
            scope_clauses.append(evaluation_links.c.application_id == application_id)

        def _clauses_for(
            eligible: ColumnElement[bool],
        ) -> tuple[list[ColumnElement[bool]], list[ColumnElement[bool]]]:
            link = [
                evaluation_links.c.tenant_id == tenant_id,
                *scope_clauses,
                or_(
                    and_(
                        evaluation_links.c.state != RECONCILIATION_EXPIRED,
                        evaluation_links.c.first_received_at < before,
                        *no_source_remains,
                    ),
                    eligible,
                ),
            ]
            marker = [
                evaluation_links.c.tenant_id == tenant_id,
                *scope_clauses,
                eligible,
            ]
            return link, marker

        # Discovery only -- not yet safe to act on, since nothing has
        # locked these identities against a concurrent touch yet. The
        # R1 lock loop inside the transaction below turns this into the
        # authoritative, race-safe set actually used for the tombstone
        # write and the matching delete.
        _, discovery_marker_clauses = _clauses_for(expired_and_eligible)
        expired_rowcount = 0
        try:
            async with self._engine.begin() as conn:
                # Normalize state first: a link past its deadline that
                # nothing has touched/read yet still literally stores
                # PENDING (lazy expiry is only applied on a touch or a
                # read) -- without this, `state != RECONCILIATION_EXPIRED`
                # below would not catch it, reopening R4's exact hole for
                # a row simply nobody happened to touch recently.
                expiry_result = await conn.execute(
                    update(evaluation_links)
                    .where(
                        evaluation_links.c.tenant_id == tenant_id,
                        evaluation_links.c.state == PENDING,
                        evaluation_links.c.expires_at.isnot(None),
                        evaluation_links.c.expires_at <= datetime.now(timezone.utc),
                    )
                    .values(state=RECONCILIATION_EXPIRED)
                )
                # F4 (review-evidence/g6-coverage-fix-review-2026-10-25):
                # the rowcount is captured here, but the counter itself
                # must not be incremented until this transaction actually
                # commits -- a later statement in this same transaction
                # (the deletes below) can still fail and roll back this
                # UPDATE along with everything else. Incrementing a
                # process-wide Prometheus counter cannot be rolled back
                # with it, so doing it here would overcount on any later
                # failure, including one a retry of this same call would
                # then double-count again.
                expired_rowcount = expiry_result.rowcount
                event_result = await conn.execute(delete(reliability_events).where(*event_clauses))
                await conn.execute(delete(spans).where(*span_clauses))

                # R1 (review-evidence/g6-retirement-review-2026-10-25): a
                # bare tombstone check in `_touch_evaluation_link` races
                # this method's own tombstone write -- a concurrent touch
                # for the same identity can check `retired_evaluations`,
                # find nothing, and only create its fresh link *after*
                # this method has already committed that identity's
                # tombstone. Locking every candidate identity here, before
                # writing anything, forces whichever side arrives first to
                # finish its entire transaction before the other proceeds:
                # if this method gets there first, the touch's own check
                # (now serialized behind the same lock) sees the committed
                # tombstone and refuses; if the touch gets there first,
                # this method blocks until that touch's transaction
                # commits, and the re-query below then naturally excludes
                # that identity (it has a fresh source again, so
                # `no_source_remains` is now false).
                candidate_ids = sorted(
                    {
                        row.evaluation_id
                        for row in (
                            await conn.execute(
                                select(evaluation_links.c.evaluation_id).where(
                                    *discovery_marker_clauses
                                )
                            )
                        ).all()
                    }
                )
                for candidate_evaluation_id in candidate_ids:
                    await self._lock_evaluation_identity(conn, tenant_id, candidate_evaluation_id)
                # Authoritative now that every candidate's lock is held:
                # re-querying with the exact same (still unrestricted)
                # clauses picks up only identities that are both still
                # eligible *and* were actually locked above -- anything
                # that stopped qualifying while we were acquiring locks
                # (a touch that got there first and added a fresh source)
                # drops out on its own; anything that only became eligible
                # after our candidate scan was never locked, so it is left
                # for the next retention run rather than acted on unsafely.
                locked_ids = {
                    row.evaluation_id
                    for row in (
                        await conn.execute(
                            select(evaluation_links.c.evaluation_id).where(
                                *discovery_marker_clauses
                            )
                        )
                    ).all()
                } & set(candidate_ids)
                locked_restriction = (
                    evaluation_links.c.evaluation_id.in_(locked_ids)
                    if locked_ids
                    else literal(False)
                )
                link_clauses, expired_marker_clauses = _clauses_for(
                    and_(expired_and_eligible, locked_restriction)
                )

                # F1 (review-evidence/g6-coverage-fix-review-2026-10-25):
                # write a permanent tombstone for exactly the identities
                # about to lose their full marker row below -- this, not
                # the deletion floor itself, is what actually blocks a
                # later replay of the same identity from reviving it.
                # `ON CONFLICT DO NOTHING`: idempotent against a retry of
                # this same call, or a second call racing on the same
                # identity.
                await conn.execute(
                    pg_insert(retired_evaluations)
                    .from_select(
                        ["tenant_id", "evaluation_id", "retired_at"],
                        select(
                            evaluation_links.c.tenant_id,
                            evaluation_links.c.evaluation_id,
                            literal(datetime.now(timezone.utc)),
                        ).where(*expired_marker_clauses),
                    )
                    .on_conflict_do_nothing(index_elements=["tenant_id", "evaluation_id"])
                )
                # The marker goes last: by the time this runs, the source
                # rows it could still be protecting have already been
                # removed above within this same transaction, and its
                # tombstone (if it was in RECONCILIATION_EXPIRED state) is
                # already written.
                await conn.execute(delete(evaluation_links).where(*link_clauses))
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise StorageUnavailableError(
                f"could not delete reliability events for tenant {tenant_id!r}: {exc}"
            ) from exc
        # Only reached once `async with self._engine.begin()` has exited
        # without raising -- i.e. after a successful commit.
        if self._reconciliation_expired_total is not None and expired_rowcount:
            self._reconciliation_expired_total.inc(expired_rowcount)
        return event_result.rowcount

    async def record_normalized_span(self, span: NormalizedSpan) -> SpanRecordOutcome:
        content_hash = span.canonical_content_hash()
        received_at = datetime.now(timezone.utc)
        insert_stmt = (
            pg_insert(spans)
            .values(**_span_to_row(span, content_hash, received_at))
            .on_conflict_do_nothing(index_elements=["tenant_id", "trace_id", "span_id"])
            .returning(spans.c.content_hash)
        )
        # F4 (review-evidence/g6-coverage-fix-review-2026-10-25): see
        # _touch_evaluation_link's own docstring -- applied only after the
        # transaction below commits.
        expired_delta_total = 0
        conflict_delta_total = 0
        try:
            async with self._engine.begin() as conn:
                inserted = (await conn.execute(insert_stmt)).first()
                if inserted is not None:
                    outcome = SpanRecordOutcome.ACCEPTED
                else:
                    existing = (
                        await conn.execute(
                            select(spans.c.content_hash).where(
                                spans.c.tenant_id == span.tenant_id,
                                spans.c.trace_id == span.trace_id,
                                spans.c.span_id == span.span_id,
                            )
                        )
                    ).first()
                    # ADR-021: "Exact replay is successful acceptance, not
                    # a rejected span" -- same hash means DUPLICATE, a
                    # no-op success; a different hash under the same
                    # identity is CONFLICT, rejected without modifying
                    # the stored span.
                    #
                    # F2 (review-evidence/g6-coverage-fix-review-2026-10-25):
                    # this is a plain hash comparison, deliberately not a
                    # mapping-version-aware one -- re-normalizing under the
                    # *stored* identity's own profile (ADR-021 paragraph 65)
                    # happens upstream, in collector/ingress/otlp.py::parse_span,
                    # which has the raw OTLP attributes this layer does not.
                    # By the time a span reaches here, it has already been
                    # normalized under the correct profile if one was stored
                    # for this identity (collector/ingress/app.py looks it up
                    # before calling parse_span); a hash mismatch at this
                    # point is a genuine content difference, not a mapping-
                    # version artifact this layer could silently paper over.
                    outcome = (
                        SpanRecordOutcome.DUPLICATE
                        if existing is not None and existing.content_hash == content_hash
                        else SpanRecordOutcome.CONFLICT
                    )
                if outcome != SpanRecordOutcome.CONFLICT:
                    if span.evaluation_id is not None:
                        _, expired_delta, conflict_delta = await self._touch_evaluation_link(
                            conn,
                            tenant_id=span.tenant_id,
                            evaluation_id=span.evaluation_id,
                            project_id=span.project_id,
                            application_id=span.application_id,
                            trace_id=span.trace_id,
                            span_id=span.span_id,
                            interaction_id=span.interaction_id,
                            source="span",
                            now=received_at,
                        )
                        expired_delta_total += expired_delta
                        conflict_delta_total += conflict_delta
                    # R3/F2 (review-evidence/g6-final-2026-10-24 and
                    # g6-fix-followup-2026-10-24): a span carrying no
                    # evaluation_id back-reference at all can still be
                    # the span an already-stored event is waiting for --
                    # either one naming this exact span_id, or ADR-021's
                    # "trace-level event ... using trace_id alone" (a
                    # link with no span_id yet). Candidates are filtered
                    # against *this span's own* scope; more than one
                    # scope-compatible trace-level candidate is ambiguous
                    # and is never guessed.
                    candidate_rows = (
                        await conn.execute(
                            select(
                                evaluation_links.c.evaluation_id,
                                evaluation_links.c.span_id,
                                evaluation_links.c.project_id,
                                evaluation_links.c.application_id,
                            ).where(
                                evaluation_links.c.tenant_id == span.tenant_id,
                                evaluation_links.c.trace_id == span.trace_id,
                            )
                        )
                    ).all()
                    matched_link = select_unique_matching_link(
                        span_id=span.span_id,
                        span_project_id=span.project_id,
                        span_application_id=span.application_id,
                        candidates=[
                            LinkIdentity(
                                row.evaluation_id, row.span_id, row.project_id, row.application_id
                            )
                            for row in candidate_rows
                            if row.evaluation_id != span.evaluation_id
                        ],
                    )
                    if matched_link is not None:
                        _, expired_delta, conflict_delta = await self._touch_evaluation_link(
                            conn,
                            tenant_id=span.tenant_id,
                            evaluation_id=matched_link.evaluation_id,
                            project_id=span.project_id,
                            application_id=span.application_id,
                            trace_id=span.trace_id,
                            span_id=span.span_id,
                            interaction_id=span.interaction_id,
                            source="span",
                            now=received_at,
                        )
                        expired_delta_total += expired_delta
                        conflict_delta_total += conflict_delta

                    # G6_FINAL_REVIEW_2026-10-24.md: the reverse of the
                    # interaction-only resolution `record_reliability_event`
                    # performs -- a span arriving *after* an interaction-only
                    # event (so the link's trace_id is still unknown) can
                    # now supply the missing trace, the same uniqueness rule
                    # applied in the other direction. Every PENDING link
                    # still waiting on a trace for this interaction_id is
                    # re-checked, since this new span may be exactly what
                    # breaks (or resolves) its ambiguity.
                    if span.interaction_id is not None:
                        pending_links_rows = (
                            await conn.execute(
                                select(
                                    evaluation_links.c.evaluation_id,
                                    evaluation_links.c.project_id,
                                    evaluation_links.c.application_id,
                                ).where(
                                    evaluation_links.c.tenant_id == span.tenant_id,
                                    evaluation_links.c.interaction_id == span.interaction_id,
                                    evaluation_links.c.trace_id.is_(None),
                                    evaluation_links.c.state == PENDING,
                                )
                            )
                        ).all()
                        if pending_links_rows:
                            interaction_span_rows = (
                                await conn.execute(
                                    select(
                                        spans.c.trace_id,
                                        spans.c.project_id,
                                        spans.c.application_id,
                                    ).where(
                                        spans.c.tenant_id == span.tenant_id,
                                        spans.c.interaction_id == span.interaction_id,
                                    )
                                )
                            ).all()
                            interaction_candidates = [
                                InteractionSpanCandidate(
                                    row.trace_id, row.project_id, row.application_id
                                )
                                for row in interaction_span_rows
                            ]
                            for pending_link_row in pending_links_rows:
                                resolved = select_unique_trace_for_interaction(
                                    link_project_id=pending_link_row.project_id,
                                    link_application_id=pending_link_row.application_id,
                                    candidates=interaction_candidates,
                                )
                                if resolved is not None:
                                    (
                                        _,
                                        expired_delta,
                                        conflict_delta,
                                    ) = await self._touch_evaluation_link(
                                        conn,
                                        tenant_id=span.tenant_id,
                                        evaluation_id=pending_link_row.evaluation_id,
                                        project_id=pending_link_row.project_id,
                                        application_id=pending_link_row.application_id,
                                        trace_id=resolved,
                                        span_id=None,
                                        interaction_id=span.interaction_id,
                                        source="span",
                                        now=received_at,
                                    )
                                    expired_delta_total += expired_delta
                                    conflict_delta_total += conflict_delta
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise StorageUnavailableError(
                f"could not record span {span.span_id!r} for trace {span.trace_id!r}: {exc}"
            ) from exc
        # Only reached once the transaction above has actually committed.
        if self._reconciliation_expired_total is not None and expired_delta_total:
            self._reconciliation_expired_total.inc(expired_delta_total)
        if self._reconciliation_conflict_total is not None and conflict_delta_total:
            self._reconciliation_conflict_total.inc(conflict_delta_total)
        return outcome

    async def get_span_mapping_profile(
        self, tenant_id: str, trace_id: str, span_id: str
    ) -> tuple[str, str] | None:
        try:
            async with self._engine.connect() as conn:
                row = (
                    await conn.execute(
                        select(spans.c.mapping_version, spans.c.semconv_version).where(
                            spans.c.tenant_id == tenant_id,
                            spans.c.trace_id == trace_id,
                            spans.c.span_id == span_id,
                        )
                    )
                ).first()
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise StorageUnavailableError(
                f"could not read mapping profile for span {span_id!r}: {exc}"
            ) from exc
        if row is None:
            return None
        return row.mapping_version, row.semconv_version

    async def get_trace(self, tenant: TenantContext, trace_id: str) -> AITrace | None:
        # F4 (review-evidence/g6-coverage-fix-review-2026-10-25): applied
        # only after the transaction below commits -- see
        # _touch_evaluation_link's docstring for why.
        expired_delta_total = 0
        try:
            async with self._engine.begin() as conn:
                span_rows = (
                    await conn.execute(
                        select(spans).where(
                            spans.c.tenant_id == tenant.tenant_id, spans.c.trace_id == trace_id
                        )
                    )
                ).all()
                link_rows = (
                    await conn.execute(
                        select(evaluation_links).where(
                            evaluation_links.c.tenant_id == tenant.tenant_id,
                            evaluation_links.c.trace_id == trace_id,
                        )
                    )
                ).all()

                span_candidates = [
                    SpanIdentity(row.span_id, row.project_id, row.application_id)
                    for row in span_rows
                ]

                links: list[EvaluationLinkRow] = []

                # R1 (review-evidence/g6-coverage-review-2026-10-25): an
                # interaction-only link (no trace_id at all) can never be
                # found by the `trace_id == trace_id` query above, so a
                # concurrent-arrival race where neither
                # record_reliability_event's nor record_normalized_span's
                # own resolution attempt saw the other's row before
                # committing leaves it permanently stuck at `trace_id IS
                # NULL`, invisible to every future read of the trace it
                # should belong to -- unlike every other PENDING link,
                # which the lazy-expiry loop below always revisits. This
                # is that same lazy-recovery point for the interaction-only
                # case: any still-unresolved link sharing an interaction_id
                # with one of this trace's own spans is worth re-checking
                # now, against every span in the tenant sharing that
                # interaction_id (not just this trace's), the same
                # uniqueness rule the write path already applies.
                interaction_ids_in_trace = {
                    row.interaction_id for row in span_rows if row.interaction_id is not None
                }
                if interaction_ids_in_trace:
                    pending_interaction_rows = (
                        await conn.execute(
                            select(evaluation_links).where(
                                evaluation_links.c.tenant_id == tenant.tenant_id,
                                evaluation_links.c.interaction_id.in_(interaction_ids_in_trace),
                                evaluation_links.c.trace_id.is_(None),
                                evaluation_links.c.state == PENDING,
                            )
                        )
                    ).all()
                    for pending_row in pending_interaction_rows:
                        locked_pending_row = (
                            await conn.execute(
                                select(evaluation_links)
                                .where(
                                    evaluation_links.c.tenant_id == tenant.tenant_id,
                                    evaluation_links.c.evaluation_id == pending_row.evaluation_id,
                                )
                                .with_for_update()
                            )
                        ).first()
                        if locked_pending_row is None or locked_pending_row.state != PENDING:
                            # Already resolved or expired by whichever
                            # transaction held this lock before us --
                            # nothing left for this read to recover; it
                            # will show up via the normal `trace_id ==
                            # trace_id` query above on this or a later read.
                            continue
                        pending_link = _row_to_link(locked_pending_row)
                        now = datetime.now(timezone.utc)
                        if pending_link.expires_at is not None and now >= pending_link.expires_at:
                            expired_delta_total += 1
                            await conn.execute(
                                update(evaluation_links)
                                .where(
                                    evaluation_links.c.tenant_id == tenant.tenant_id,
                                    evaluation_links.c.evaluation_id == pending_link.evaluation_id,
                                )
                                .values(state=RECONCILIATION_EXPIRED)
                            )
                            if pending_link.interaction_id in interaction_ids_in_trace:
                                links.append(replace(pending_link, state=RECONCILIATION_EXPIRED))
                            continue

                        interaction_span_rows = (
                            await conn.execute(
                                select(
                                    spans.c.trace_id, spans.c.project_id, spans.c.application_id
                                ).where(
                                    spans.c.tenant_id == tenant.tenant_id,
                                    spans.c.interaction_id == pending_link.interaction_id,
                                )
                            )
                        ).all()
                        resolved = select_unique_trace_for_interaction(
                            link_project_id=pending_link.project_id,
                            link_application_id=pending_link.application_id,
                            candidates=[
                                InteractionSpanCandidate(
                                    row.trace_id, row.project_id, row.application_id
                                )
                                for row in interaction_span_rows
                            ],
                        )
                        if resolved is None:
                            continue
                        # R1 (review-evidence/g6-retirement-review-2026-10-25):
                        # defensive invariant -- lazy reconciliation must
                        # never promote a retired identity to AVAILABLE,
                        # even though the race this guards against is
                        # already closed at the write side by
                        # `_lock_evaluation_identity`. A tombstoned
                        # identity with a live PENDING link here would
                        # only mean some other, not-yet-understood path
                        # created one; refusing to promote it is strictly
                        # safer than reconciling it.
                        if await self._is_retired(
                            conn, tenant.tenant_id, pending_link.evaluation_id
                        ):
                            continue
                        # R2's same fix applies here: resolving the trace
                        # already required a scope-compatible span to
                        # exist sharing this interaction_id -- that is
                        # span-side proof on its own, and an
                        # interaction-only link's creator can only ever
                        # have been an event (a span always carries its
                        # own real trace_id, never `None`), so
                        # event_received is already true.
                        resolved_link = replace(
                            pending_link,
                            trace_id=resolved,
                            span_received=True,
                            state=AVAILABLE,
                        )
                        await conn.execute(
                            update(evaluation_links)
                            .where(
                                evaluation_links.c.tenant_id == tenant.tenant_id,
                                evaluation_links.c.evaluation_id == pending_link.evaluation_id,
                            )
                            .values(
                                trace_id=resolved_link.trace_id,
                                span_received=resolved_link.span_received,
                                state=resolved_link.state,
                            )
                        )
                        if resolved == trace_id:
                            links.append(resolved_link)
                        # else: resolved to a different trace than the one
                        # this call is reading -- correctly persisted for
                        # that trace's own future reads, but not part of
                        # this result.

                for row in link_rows:
                    if row.state != PENDING:
                        # AVAILABLE and RECONCILIATION_EXPIRED are both
                        # terminal -- nothing below can ever change them,
                        # so there is nothing to reconcile or guard here.
                        links.append(_row_to_link(row))
                        continue

                    # P2 (review-evidence/g6-cas-review-2026-10-25): a
                    # volatile SQL function (clock_timestamp()) embedded
                    # in a conditional UPDATE's own WHERE clause is not
                    # reliably re-evaluated after that statement has to
                    # wait behind another transaction's row lock --
                    # PostgreSQL's EvalPlanQual re-check only triggers
                    # when the lock holder actually wrote a new tuple
                    # version; a holder that only read (e.g. a touch
                    # whose conflict ended in a no-op) releases without
                    # producing one, so the blocked statement can still
                    # apply its pre-wait qual result. Locking this row
                    # explicitly first, then capturing wall-clock time
                    # only once that lock is actually held, removes any
                    # dependency on that engine-internal behavior --
                    # F3's own lazy reconciliation is this lazy design's
                    # recovery point for a concurrent write-time miss
                    # (review-evidence/g6-fix-followup-2026-10-24); this
                    # lock only ever runs for a link still PENDING here,
                    # never for every trace read.
                    locked_row = (
                        await conn.execute(
                            select(evaluation_links)
                            .where(
                                evaluation_links.c.tenant_id == tenant.tenant_id,
                                evaluation_links.c.evaluation_id == row.evaluation_id,
                            )
                            .with_for_update()
                        )
                    ).first()
                    if locked_row is None:
                        links.append(_row_to_link(row))
                        continue
                    if locked_row.state != PENDING:
                        # Finalized by whichever transaction held this
                        # lock before us -- trust it completely.
                        links.append(_row_to_link(locked_row))
                        continue

                    link = _row_to_link(locked_row)
                    now = datetime.now(timezone.utc)
                    if link.expires_at is not None and now >= link.expires_at:
                        expired_delta_total += 1
                        await conn.execute(
                            update(evaluation_links)
                            .where(
                                evaluation_links.c.tenant_id == tenant.tenant_id,
                                evaluation_links.c.evaluation_id == link.evaluation_id,
                            )
                            .values(state=RECONCILIATION_EXPIRED)
                        )
                        links.append(replace(link, state=RECONCILIATION_EXPIRED))
                        continue

                    matched_span = (
                        None
                        if link.span_received
                        else select_unique_matching_span(
                            link_project_id=link.project_id,
                            link_application_id=link.application_id,
                            required_span_id=link.span_id,
                            candidates=span_candidates,
                        )
                    )
                    if matched_span is None:
                        links.append(link)
                        continue

                    # R1 (review-evidence/g6-retirement-review-2026-10-25):
                    # same defensive invariant as the interaction-only
                    # recovery block above -- never persist a promotion
                    # to AVAILABLE for a retired identity.
                    if await self._is_retired(conn, tenant.tenant_id, link.evaluation_id):
                        links.append(link)
                        continue

                    # Safe to apply unconditionally: this transaction
                    # holds the exclusive lock on this row for the rest
                    # of its own duration, so nothing else can race this
                    # write. `matched_span is not None` only when
                    # `span_received` was False, which only ever happens
                    # when this link was created by an event touch --
                    # `event_received` is therefore already true here.
                    updated = replace(
                        link,
                        span_id=link.span_id or matched_span.span_id,
                        span_received=True,
                        state=AVAILABLE,
                    )
                    await conn.execute(
                        update(evaluation_links)
                        .where(
                            evaluation_links.c.tenant_id == tenant.tenant_id,
                            evaluation_links.c.evaluation_id == link.evaluation_id,
                        )
                        .values(
                            state=updated.state,
                            span_received=updated.span_received,
                            span_id=updated.span_id,
                        )
                    )
                    links.append(updated)
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise StorageUnavailableError(f"could not read trace {trace_id!r}: {exc}") from exc
        # Only reached once the transaction above has actually committed.
        if self._reconciliation_expired_total is not None and expired_delta_total:
            self._reconciliation_expired_total.inc(expired_delta_total)

        # Authorization (docs/storage-query.md: "Queries must not expose
        # existence across tenants"): a span/link outside tenant's
        # authorized project/application scope is excluded, same as
        # get_reliability_event's own post-fetch check.
        authorized_spans = [
            _row_to_span(row)
            for row in span_rows
            if tenant.authorizes(row.project_id, row.application_id)
        ]
        authorized_links = [
            link for link in links if tenant.authorizes(link.project_id, link.application_id)
        ]
        if not authorized_spans and not authorized_links:
            return None

        project_id = next((s.project_id for s in authorized_spans if s.project_id), None) or next(
            (link.project_id for link in authorized_links if link.project_id), None
        )
        application_id = next(
            (s.application_id for s in authorized_spans if s.application_id), None
        ) or next((link.application_id for link in authorized_links if link.application_id), None)

        evaluation_state = derive_trace_evaluation_state([link.state for link in authorized_links])

        # ADR-021: "usage/cost summaries with explicit availability and
        # grouping metadata." `None` (never an all-zero summary) when
        # there are no spans at all -- distinct from a summary that
        # exists but measured nothing (G6_FINAL_REVIEW_2026-10-24.md's
        # "trace usage summaries ... need itemized acceptance").
        usage_summary = None
        if authorized_spans:
            cost_totals, cost_unavailable_count = _cost_totals_by_bucket(
                [span.usage.cost.model_dump(mode="json") for span in authorized_spans]
            )
            usage_summary = AITraceUsageSummary(
                cost_buckets=[
                    AITraceCostBucket(
                        currency=currency,
                        pricing_version=pricing_version,
                        amount=amount,
                        measured_count=count,
                    )
                    for currency, pricing_version, amount, count in cost_totals
                ],
                cost_unavailable_count=cost_unavailable_count,
                cost_coverage_complete=cost_unavailable_count == 0,
            )

        return AITrace(
            tenant_id=tenant.tenant_id,
            project_id=project_id,
            application_id=application_id,
            trace_id=trace_id,
            started_at=min((s.started_at for s in authorized_spans), default=None),
            ended_at=max((s.ended_at for s in authorized_spans), default=None),
            spans=authorized_spans,
            usage_summary=usage_summary,
            evaluation_links=[
                EvaluationLink(
                    evaluation_id=link.evaluation_id,
                    span_id=link.span_id,
                    state=EvaluationLinkState(link.state),
                    first_received_at=link.first_received_at.isoformat(),
                    expires_at=link.expires_at.isoformat() if link.expires_at is not None else None,
                )
                for link in authorized_links
            ],
            evaluation_state=EvaluationState(evaluation_state),
        )

    async def count_pending_evaluation_links(self, *, now: datetime) -> int:
        # Matches `storage.correlation.apply_lazy_expiry`'s own boundary
        # exactly (`now >= expires_at` flips to RECONCILIATION_EXPIRED,
        # so a link is still genuinely pending only while `now <
        # expires_at`) -- a stale `state == PENDING` row whose deadline
        # already passed must not inflate this count just because no
        # read has touched it yet to flip it.
        try:
            async with self._engine.begin() as conn:
                count = await conn.scalar(
                    select(func.count()).where(
                        evaluation_links.c.state == PENDING,
                        or_(
                            evaluation_links.c.expires_at.is_(None),
                            evaluation_links.c.expires_at > now,
                        ),
                    )
                )
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise StorageUnavailableError(
                f"could not count pending evaluation links: {exc}"
            ) from exc
        return count or 0

    async def aggregate_spans(
        self, tenant: TenantContext, *, since: datetime, until: datetime
    ) -> SpanOverviewAggregate:
        clauses = _span_tenant_scope_clauses(tenant)
        # Half-open [since, until), same adjacent-window rule as
        # aggregate_reliability_events -- here over spans.started_at.
        clauses.append(spans.c.started_at >= since)
        clauses.append(spans.c.started_at < until)
        stmt = select(spans).where(*clauses)
        try:
            async with self._engine.connect() as conn:
                rows = (await conn.execute(stmt)).all()
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise StorageUnavailableError(f"could not aggregate spans: {exc}") from exc

        (
            known_status_count,
            error_count,
            latency_p50_ms,
            latency_p95_ms,
            latency_measured_count,
            tokens,
            cost_buckets,
            cost_unavailable_count,
        ) = _span_group_statistics(rows)
        return SpanOverviewAggregate(
            count=len(rows),
            known_status_count=known_status_count,
            error_count=error_count,
            latency_p50_ms=latency_p50_ms,
            latency_p95_ms=latency_p95_ms,
            latency_measured_count=latency_measured_count,
            tokens=tokens,
            cost_buckets=cost_buckets,
            cost_unavailable_count=cost_unavailable_count,
        )

    async def aggregate_models(
        self, tenant: TenantContext, *, since: datetime, until: datetime
    ) -> list[ModelAggregate]:
        clauses = _span_tenant_scope_clauses(tenant)
        clauses.append(spans.c.started_at >= since)
        clauses.append(spans.c.started_at < until)
        stmt = select(spans).where(*clauses)
        try:
            async with self._engine.connect() as conn:
                rows = (await conn.execute(stmt)).all()
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise StorageUnavailableError(f"could not aggregate models: {exc}") from exc

        by_group: dict[tuple[str | None, str | None, str | None], list[Any]] = {}
        for row in rows:
            key = (row.provider_id, row.model_id, row.model_version)
            by_group.setdefault(key, []).append(row)

        aggregates = []
        for (provider_id, model_id, model_version), group_rows in by_group.items():
            (
                known_status_count,
                error_count,
                latency_p50_ms,
                latency_p95_ms,
                latency_measured_count,
                tokens,
                cost_buckets,
                cost_unavailable_count,
            ) = _span_group_statistics(group_rows)
            aggregates.append(
                ModelAggregate(
                    provider_id=provider_id,
                    model_id=model_id,
                    model_version=model_version,
                    count=len(group_rows),
                    known_status_count=known_status_count,
                    error_count=error_count,
                    latency_p50_ms=latency_p50_ms,
                    latency_p95_ms=latency_p95_ms,
                    latency_measured_count=latency_measured_count,
                    tokens=tokens,
                    cost_buckets=cost_buckets,
                    cost_unavailable_count=cost_unavailable_count,
                )
            )
        # None sorts before every str in Python 3 for same-type tuples,
        # but a mixed sort across rows raises TypeError -- same
        # None-substitution trick _cost_totals_by_bucket already uses.
        aggregates.sort(
            key=lambda agg: (agg.provider_id or "", agg.model_id or "", agg.model_version or "")
        )
        return aggregates

    async def aggregate_trace_evaluation_coverage(
        self, tenant: TenantContext, *, since: datetime, until: datetime
    ) -> TraceEvaluationCoverageAggregate:
        span_clauses = _span_tenant_scope_clauses(tenant)
        span_clauses.append(spans.c.started_at >= since)
        span_clauses.append(spans.c.started_at < until)
        try:
            async with self._engine.connect() as conn:
                trace_id_rows = (
                    await conn.execute(select(spans.c.trace_id).distinct().where(*span_clauses))
                ).all()
                trace_ids = [row.trace_id for row in trace_id_rows]
                link_rows = (
                    (
                        await conn.execute(
                            select(evaluation_links.c.trace_id, evaluation_links.c.state).where(
                                *_link_tenant_scope_clauses(tenant),
                                evaluation_links.c.trace_id.in_(trace_ids),
                            )
                        )
                    ).all()
                    if trace_ids
                    else []
                )
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise StorageUnavailableError(
                f"could not aggregate trace evaluation coverage: {exc}"
            ) from exc

        states_by_trace: dict[str, list[str]] = {trace_id: [] for trace_id in trace_ids}
        for row in link_rows:
            states_by_trace.setdefault(row.trace_id, []).append(row.state)

        counts = {state.value: 0 for state in EvaluationState}
        for link_states in states_by_trace.values():
            counts[derive_trace_evaluation_state(link_states)] += 1

        return TraceEvaluationCoverageAggregate(
            total_traces=len(trace_ids),
            not_evaluated_count=counts[EvaluationState.NOT_EVALUATED.value],
            pending_count=counts[EvaluationState.PENDING.value],
            available_count=counts[EvaluationState.AVAILABLE.value],
            reconciliation_expired_count=counts[EvaluationState.RECONCILIATION_EXPIRED.value],
        )

    async def get_evaluation_claims(
        self, tenant: TenantContext, evaluation_id: str
    ) -> EvaluationClaims | None:
        """ADR-022's per-evaluation claim read.

        Returns `None` when no event for this `evaluation_id` is visible in
        the caller's scope -- indistinguishable from "no such evaluation",
        the same existence-privacy rule `get_reliability_event` already
        applies (`docs/storage-query.md`: "Queries must not expose
        existence across tenants; inaccessible IDs return 404").

        A found evaluation whose stored `claim_total_count` is NULL
        reports `projection_available=False`: the producer sent no claim
        projection. That is deliberately NOT the same return value as an
        evaluation with a projection and zero claims, which reports
        `projection_available=True, total_claim_count=0`."""
        event_clauses = _tenant_scope_clauses(tenant)
        event_clauses.append(reliability_events.c.evaluation_id == evaluation_id)
        try:
            async with self._engine.connect() as conn:
                event_row = (
                    await conn.execute(
                        select(
                            reliability_events.c.claim_total_count,
                            reliability_events.c.project_id,
                            reliability_events.c.application_id,
                        )
                        .where(*event_clauses)
                        # Newest receipt wins if an evaluation somehow has
                        # more than one event row; the claim rows
                        # themselves are keyed by evaluation, not event.
                        .order_by(reliability_events.c.received_at.desc())
                        .limit(1)
                    )
                ).first()
                if event_row is None:
                    return None
                claim_rows = (
                    await conn.execute(
                        select(
                            evaluation_claims.c.claim_id,
                            evaluation_claims.c.status,
                            evaluation_claims.c.rationale_code,
                        )
                        .where(
                            *_claim_tenant_scope_clauses(tenant),
                            evaluation_claims.c.evaluation_id == evaluation_id,
                        )
                        .order_by(evaluation_claims.c.claim_id)
                    )
                ).all()
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise StorageUnavailableError(
                f"could not read claims for evaluation {evaluation_id!r}: {exc}"
            ) from exc

        projection_available = event_row.claim_total_count is not None
        total_claim_count = event_row.claim_total_count or 0
        findings = [
            ClaimFindingRow(
                claim_id=row.claim_id, status=row.status, rationale_code=row.rationale_code
            )
            for row in claim_rows
        ]
        return EvaluationClaims(
            evaluation_id=evaluation_id,
            projection_available=projection_available,
            total_claim_count=total_claim_count,
            findings=findings,
            counts=_claim_counts(
                statuses=[row.status for row in claim_rows],
                total_claim_count=total_claim_count,
                evaluations_with_projection=1 if projection_available else 0,
                evaluations_without_projection=0 if projection_available else 1,
            ),
        )

    async def aggregate_claim_findings(
        self, tenant: TenantContext, *, since: datetime, until: datetime
    ) -> ClaimFindingCounts:
        """ADR-022's aggregate claim view, over events whose `occurred_at`
        falls in the half-open window `[since, until)` -- the same event-time
        window `aggregate_reliability_events` uses, so the Reliability page's
        claim counts and its verdict/score counts describe the same set of
        evaluations.

        Claim rows are scoped by `_claim_tenant_scope_clauses` *and*
        restricted to the evaluations selected by the windowed, scoped
        event query -- not merely by tenant. The same reused-`trace_id`
        class of leak ADR-021 scoping exists to prevent applies here to
        `evaluation_id`."""
        event_clauses = _tenant_scope_clauses(tenant)
        event_clauses.append(reliability_events.c.occurred_at >= since)
        event_clauses.append(reliability_events.c.occurred_at < until)
        try:
            async with self._engine.connect() as conn:
                event_rows = (
                    await conn.execute(
                        select(
                            reliability_events.c.evaluation_id,
                            reliability_events.c.claim_total_count,
                        ).where(*event_clauses)
                    )
                ).all()
                evaluation_ids = sorted({row.evaluation_id for row in event_rows})
                claim_rows = (
                    (
                        await conn.execute(
                            select(evaluation_claims.c.status).where(
                                *_claim_tenant_scope_clauses(tenant),
                                evaluation_claims.c.evaluation_id.in_(evaluation_ids),
                            )
                        )
                    ).all()
                    if evaluation_ids
                    else []
                )
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise StorageUnavailableError(f"could not aggregate claim findings: {exc}") from exc

        # One evaluation can have several event rows (a redelivery under a
        # fresh event_id); its claim total must be counted once, and its
        # projection counted as available if any of its events carried one.
        totals_by_evaluation: dict[str, int | None] = {}
        for row in event_rows:
            existing = totals_by_evaluation.get(row.evaluation_id)
            if row.claim_total_count is not None and (
                existing is None or row.claim_total_count > existing
            ):
                totals_by_evaluation[row.evaluation_id] = row.claim_total_count
            else:
                totals_by_evaluation.setdefault(row.evaluation_id, existing)
        with_projection = sum(1 for total in totals_by_evaluation.values() if total is not None)
        return _claim_counts(
            statuses=[row.status for row in claim_rows],
            total_claim_count=sum(
                total for total in totals_by_evaluation.values() if total is not None
            ),
            evaluations_with_projection=with_projection,
            evaluations_without_projection=len(totals_by_evaluation) - with_projection,
        )

    async def list_claim_findings(
        self,
        tenant: TenantContext,
        *,
        since: datetime,
        until: datetime,
        limit: int,
        after: tuple[datetime, str] | None = None,
    ) -> ClaimFindingPage:
        """`GET /v0.1/ai/claims`'s backing query -- same two-step shape as
        `aggregate_claim_findings`: resolve the windowed, scoped evaluation
        set first, then read claim rows restricted to it, so a drill-down
        list and its own aggregate panel never disagree on which claims
        are in scope. Keyset-paginated like `list_spans`, just over
        `(received_at, claim_id)` instead of `(started_at, span_id)`."""
        event_clauses = _tenant_scope_clauses(tenant)
        event_clauses.append(reliability_events.c.occurred_at >= since)
        event_clauses.append(reliability_events.c.occurred_at < until)
        try:
            async with self._engine.connect() as conn:
                event_rows = (
                    await conn.execute(
                        select(reliability_events.c.evaluation_id).where(*event_clauses)
                    )
                ).all()
                evaluation_ids = sorted({row.evaluation_id for row in event_rows})
                if not evaluation_ids:
                    return ClaimFindingPage(items=[], next_position=None)

                clauses = _claim_tenant_scope_clauses(tenant)
                clauses.append(evaluation_claims.c.evaluation_id.in_(evaluation_ids))
                if after is not None:
                    after_received_at, after_claim_id = after
                    clauses.append(
                        tuple_(evaluation_claims.c.received_at, evaluation_claims.c.claim_id)
                        < tuple_(literal(after_received_at), literal(after_claim_id))
                    )
                stmt = (
                    select(
                        evaluation_claims.c.claim_id,
                        evaluation_claims.c.evaluation_id,
                        evaluation_claims.c.status,
                        evaluation_claims.c.rationale_code,
                        evaluation_claims.c.received_at,
                    )
                    .where(*clauses)
                    .order_by(
                        evaluation_claims.c.received_at.desc(),
                        evaluation_claims.c.claim_id.desc(),
                    )
                    .limit(limit + 1)
                )
                rows = (await conn.execute(stmt)).all()
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise StorageUnavailableError(f"could not list claim findings: {exc}") from exc

        has_more = len(rows) > limit
        page_rows = rows[:limit]
        next_position = (
            (page_rows[-1].received_at, page_rows[-1].claim_id) if has_more and page_rows else None
        )
        return ClaimFindingPage(
            items=[
                ClaimFindingListRow(
                    claim_id=row.claim_id,
                    evaluation_id=row.evaluation_id,
                    status=row.status,
                    rationale_code=row.rationale_code,
                    received_at=row.received_at,
                )
                for row in page_rows
            ],
            next_position=next_position,
        )

    async def list_observed_services(
        self,
        tenant: TenantContext,
        *,
        since: datetime,
        until: datetime,
        limit: int,
        after: ObservedServiceKey | None = None,
    ) -> ObservedServicesPage:
        """Phase 4 (ADR-025 discovery), independent review (2026-11-25,
        finding 7): `DISTINCT (project_id, application_id,
        service_namespace, service_name, environment)` across BOTH
        `normalized_logs` and `spans`, scope- and window-intersected in
        SQL for each table independently (never a post-fetch filter).
        Grouped by the FULL scoped tuple -- two different applications
        sharing a service name/environment are two distinct entries,
        never collapsed by a plain `UNION` over `(service_name,
        environment)` alone. `last_observed_at` is `MAX(effective_event_time
        | started_at)` per combination, re-aggregated across BOTH
        tables (a bare `UNION` of two already-aggregated sub-selects
        would keep duplicate rows whenever the same combination's own
        per-table freshness differs). Rows with no resolved `project_id`/
        `application_id` (possible on `spans`, never on
        `normalized_logs`) are excluded -- this contract's own entries
        require a definite authorization identity, never an ambiguous
        one. Keyset-paginated, `SpanPage`'s own shape."""
        log_clauses = _log_tenant_scope_clauses(tenant)
        log_clauses.append(normalized_logs.c.effective_event_time >= since)
        log_clauses.append(normalized_logs.c.effective_event_time < until)
        log_select = (
            select(
                normalized_logs.c.project_id,
                normalized_logs.c.application_id,
                normalized_logs.c.service_namespace,
                normalized_logs.c.service_name,
                normalized_logs.c.environment,
                func.max(normalized_logs.c.effective_event_time).label("last_observed_at"),
            )
            .where(*log_clauses)
            .group_by(
                normalized_logs.c.project_id,
                normalized_logs.c.application_id,
                normalized_logs.c.service_namespace,
                normalized_logs.c.service_name,
                normalized_logs.c.environment,
            )
        )

        span_clauses = _span_tenant_scope_clauses(tenant)
        span_clauses.append(spans.c.started_at >= since)
        span_clauses.append(spans.c.started_at < until)
        span_clauses.append(spans.c.project_id.isnot(None))
        span_clauses.append(spans.c.application_id.isnot(None))
        span_select = (
            select(
                spans.c.project_id,
                spans.c.application_id,
                spans.c.service_namespace,
                spans.c.service_name,
                spans.c.environment,
                func.max(spans.c.started_at).label("last_observed_at"),
            )
            .where(*span_clauses)
            .group_by(
                spans.c.project_id,
                spans.c.application_id,
                spans.c.service_namespace,
                spans.c.service_name,
                spans.c.environment,
            )
        )

        unioned = union(log_select, span_select).subquery("observed_union")
        grouped = (
            select(
                unioned.c.project_id,
                unioned.c.application_id,
                unioned.c.service_namespace,
                unioned.c.service_name,
                unioned.c.environment,
                func.max(unioned.c.last_observed_at).label("last_observed_at"),
            )
            .group_by(
                unioned.c.project_id,
                unioned.c.application_id,
                unioned.c.service_namespace,
                unioned.c.service_name,
                unioned.c.environment,
            )
            .subquery("observed_grouped")
        )

        # `project_id`/`application_id` are required (never NULL) on
        # every surfaced row -- this method's own docstring/query
        # already excludes rows without them. `service_namespace`/
        # `service_name`/`environment` are genuinely nullable, so each
        # expands into a null-aware `(is_null_flag, coalesced_value)`
        # pair, used identically for both ordering and continuation.
        key = (
            grouped.c.project_id,
            grouped.c.application_id,
            *_null_aware_key_components(grouped.c.service_namespace),
            *_null_aware_key_components(grouped.c.service_name),
            *_null_aware_key_components(grouped.c.environment),
        )
        stmt = select(grouped).order_by(*key).limit(limit + 1)
        if after is not None:
            (
                after_project_id,
                after_application_id,
                after_namespace,
                after_name,
                after_environment,
            ) = after
            after_components = (
                literal(after_project_id),
                literal(after_application_id),
                *_null_aware_literal_components(after_namespace),
                *_null_aware_literal_components(after_name),
                *_null_aware_literal_components(after_environment),
            )
            stmt = stmt.where(tuple_(*key) > tuple_(*after_components))

        try:
            async with self._engine.connect() as conn:
                rows = (await conn.execute(stmt)).all()
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise StorageUnavailableError(f"could not list observed services: {exc}") from exc
        has_more = len(rows) > limit
        page_rows = rows[:limit]
        next_position: ObservedServiceKey | None = None
        if has_more and page_rows:
            last = page_rows[-1]
            next_position = (
                last.project_id,
                last.application_id,
                last.service_namespace,
                last.service_name,
                last.environment,
            )
        return ObservedServicesPage(
            records=tuple(
                ObservedServiceRecord(
                    project_id=row.project_id,
                    application_id=row.application_id,
                    service_namespace=row.service_namespace,
                    service_name=row.service_name,
                    environment=row.environment,
                    last_observed_at=row.last_observed_at,
                )
                for row in page_rows
            ),
            next_position=next_position,
        )

    async def list_logs(
        self,
        tenant: TenantContext,
        *,
        since: datetime,
        until: datetime,
        limit: int,
        service_namespace: str | UnsetLogFilterType | None = UNSET_LOG_FILTER,
        service_name: str | UnsetLogFilterType | None = UNSET_LOG_FILTER,
        environment: str | UnsetLogFilterType | None = UNSET_LOG_FILTER,
        after: tuple[datetime, str] | None = None,
    ) -> LogListPage:
        """Phase 4 item 1 (ADR-025 metadata log list). `list_reliability_events`'s
        own keyset-pagination contract, applied to `normalized_logs`.
        `service_namespace`/`service_name`/`environment` each take
        `UNSET_LOG_FILTER` (no filter), `None` (filter for `IS NULL`), or
        a `str` (filter for equality) -- see `TelemetryStore.list_logs`'s
        own docstring for why a third state is needed at all."""
        clauses = _log_tenant_scope_clauses(tenant)
        clauses.append(normalized_logs.c.effective_event_time >= since)
        clauses.append(normalized_logs.c.effective_event_time < until)
        for column, value in (
            (normalized_logs.c.service_namespace, service_namespace),
            (normalized_logs.c.service_name, service_name),
            (normalized_logs.c.environment, environment),
        ):
            if isinstance(value, UnsetLogFilterType):
                continue
            clauses.append(column.is_(None) if value is None else column == value)
        if after is not None:
            after_time, after_log_id = after
            clauses.append(
                tuple_(normalized_logs.c.effective_event_time, normalized_logs.c.log_id)
                < tuple_(literal(after_time), literal(after_log_id))
            )
        # A deliberate column list, never `select(normalized_logs)` --
        # `retirement_hmac`/`retirement_key_id`/`tenant_id`/`mapping_version`/
        # etc. are never read into memory for this metadata-only path at
        # all, not merely dropped at serialization time.
        stmt = (
            select(
                normalized_logs.c.log_id,
                normalized_logs.c.project_id,
                normalized_logs.c.application_id,
                normalized_logs.c.effective_event_time,
                normalized_logs.c.service_namespace,
                normalized_logs.c.service_name,
                normalized_logs.c.environment,
                normalized_logs.c.trace_id,
                normalized_logs.c.span_id,
                normalized_logs.c.severity,
                normalized_logs.c.body_status,
            )
            .where(*clauses)
            .order_by(
                normalized_logs.c.effective_event_time.desc(), normalized_logs.c.log_id.desc()
            )
            .limit(limit + 1)
        )
        try:
            async with self._engine.connect() as conn:
                rows = (await conn.execute(stmt)).all()
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise StorageUnavailableError(f"could not list logs: {exc}") from exc
        has_more = len(rows) > limit
        page_rows = rows[:limit]
        next_position = (
            (page_rows[-1].effective_event_time, page_rows[-1].log_id)
            if has_more and page_rows
            else None
        )
        return LogListPage(
            items=tuple(
                LogListItem(
                    log_id=row.log_id,
                    project_id=row.project_id,
                    application_id=row.application_id,
                    effective_event_time=row.effective_event_time,
                    service_namespace=row.service_namespace,
                    service_name=row.service_name,
                    environment=row.environment,
                    trace_id=row.trace_id,
                    span_id=row.span_id,
                    severity=row.severity,
                    body_status=row.body_status,
                )
                for row in page_rows
            ),
            next_position=next_position,
        )

    async def list_spans(
        self,
        tenant: TenantContext,
        *,
        since: datetime,
        until: datetime,
        limit: int,
        after: tuple[datetime, str] | None = None,
    ) -> SpanPage:
        """`list_reliability_events`'s own span-level equivalent -- same
        half-open `[since, until)` window, same `(timestamp, id)` keyset
        pagination, same "one extra row tells us if there's a next page"
        trick, scoped by `_span_tenant_scope_clauses` instead of
        `_tenant_scope_clauses`."""
        clauses = _span_tenant_scope_clauses(tenant)
        clauses.append(spans.c.started_at >= since)
        clauses.append(spans.c.started_at < until)
        if after is not None:
            after_started_at, after_span_id = after
            clauses.append(
                tuple_(spans.c.started_at, spans.c.span_id)
                < tuple_(literal(after_started_at), literal(after_span_id))
            )
        stmt = (
            select(spans)
            .where(*clauses)
            .order_by(spans.c.started_at.desc(), spans.c.span_id.desc())
            .limit(limit + 1)
        )
        try:
            async with self._engine.connect() as conn:
                rows = (await conn.execute(stmt)).all()
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise StorageUnavailableError(f"could not list spans: {exc}") from exc
        has_more = len(rows) > limit
        page_rows = rows[:limit]
        next_position = (
            (page_rows[-1].started_at, page_rows[-1].span_id) if has_more and page_rows else None
        )
        return SpanPage(items=[_row_to_span(row) for row in page_rows], next_position=next_position)

    async def check_log_batch_digest(self, *, tenant_id: str, digest: str) -> LogBatchResult | None:
        now = datetime.now(timezone.utc)
        try:
            async with self._engine.connect() as conn:
                row = (
                    await conn.execute(
                        select(
                            log_batch_ingestion_digests.c.original_accepted_count,
                            log_batch_ingestion_digests.c.original_unsupported_body_count,
                            log_batch_ingestion_digests.c.original_rejected_json,
                        ).where(
                            log_batch_ingestion_digests.c.tenant_id == tenant_id,
                            log_batch_ingestion_digests.c.digest == digest,
                            # Independent review (2026-11-23): an expired
                            # digest row is not a replay -- it must not
                            # suppress a genuinely new submission. The
                            # row itself is reclaimed (overwritten, not
                            # deleted here) by `commit_log_batch`'s own
                            # `ON CONFLICT ... WHERE expires_at <= now()`
                            # upsert, and by `delete_expired_log_batch_digests`
                            # for bounded cleanup of rows nobody resubmits.
                            log_batch_ingestion_digests.c.expires_at > now,
                        )
                    )
                ).first()
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise StorageUnavailableError(f"could not check log batch digest: {exc}") from exc
        if row is None:
            return None
        return _row_to_log_batch_result(row, replayed=True)

    async def commit_log_batch(
        self,
        *,
        tenant_id: str,
        digest: str,
        candidates: Sequence[LogIngestionCandidate],
        pre_rejected: dict[LogIngestionRejectionReason, int],
    ) -> LogBatchResult:
        now = datetime.now(timezone.utc)
        fresh_values = {
            "tenant_id": tenant_id,
            "digest": digest,
            "first_seen_at": now,
            "expires_at": now + LOG_BATCH_DIGEST_WINDOW,
            "original_accepted_count": 0,
            "original_unsupported_body_count": 0,
            "original_rejected_json": {},
        }
        insert_stmt = pg_insert(log_batch_ingestion_digests).values(**fresh_values)
        # Independent review (2026-11-23): a plain `ON CONFLICT DO
        # NOTHING` treated an EXPIRED digest row identically to a live
        # one -- the 24-hour dedup window never actually expired
        # operationally, since the row simply sat there forever,
        # replaying its original outcome indefinitely. `DO UPDATE ...
        # WHERE expires_at <= now()` reclaims an expired row atomically
        # (the row-level lock Postgres already takes for the conflicting
        # key makes this race-safe against a second concurrent
        # committer -- whichever transaction's UPDATE actually applies
        # wins, and the loser's own WHERE then evaluates against the
        # winner's freshly-committed, no-longer-expired row and
        # correctly does not match); a non-expired existing row's WHERE
        # never matches, so it is left untouched, identical to the
        # previous DO NOTHING behavior for a genuine replay.
        reservation_stmt = insert_stmt.on_conflict_do_update(
            index_elements=["tenant_id", "digest"],
            set_=fresh_values,
            where=(log_batch_ingestion_digests.c.expires_at <= now),
        ).returning(log_batch_ingestion_digests.c.tenant_id)
        try:
            async with self._engine.begin() as conn:
                reserved = (await conn.execute(reservation_stmt)).first()
                if reserved is None:
                    # Either a genuine replay (existing row still live)
                    # or -- in principle -- a race this transaction lost
                    # against a concurrent reclaim of an expired row;
                    # either way, the authoritative stored outcome is
                    # whatever is committed right now, read back here.
                    existing = (
                        await conn.execute(
                            select(
                                log_batch_ingestion_digests.c.original_accepted_count,
                                log_batch_ingestion_digests.c.original_unsupported_body_count,
                                log_batch_ingestion_digests.c.original_rejected_json,
                            ).where(
                                log_batch_ingestion_digests.c.tenant_id == tenant_id,
                                log_batch_ingestion_digests.c.digest == digest,
                            )
                        )
                    ).first()
                    if existing is None:
                        # The insert conflicted, so a row must exist --
                        # same reasoning as _touch_evaluation_link's own
                        # "insert conflicted but SELECT finds nothing"
                        # branch: only a concurrent delete in the gap
                        # could cause this, which nothing in this phase
                        # does.
                        raise StorageUnavailableError(
                            f"log batch digest {digest!r} conflicted but no row could be read back"
                        )
                    return _row_to_log_batch_result(existing, replayed=True)

                (
                    retired_count,
                    accepted_count,
                    unsupported_body_count,
                ) = await self._insert_log_batch_candidates(conn, tenant_id, candidates, now)
                rejected = StatusCounter(
                    {reason.value: count for reason, count in pre_rejected.items()}
                )
                if retired_count:
                    rejected[LogIngestionRejectionReason.CONTENT_RETIRED.value] += retired_count
                rejected_json = {reason: count for reason, count in rejected.items() if count > 0}

                await conn.execute(
                    update(log_batch_ingestion_digests)
                    .where(
                        log_batch_ingestion_digests.c.tenant_id == tenant_id,
                        log_batch_ingestion_digests.c.digest == digest,
                    )
                    .values(
                        original_accepted_count=accepted_count,
                        original_unsupported_body_count=unsupported_body_count,
                        original_rejected_json=rejected_json,
                    )
                )
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise StorageUnavailableError(f"could not commit log batch {digest!r}: {exc}") from exc

        return LogBatchResult(
            replayed=False,
            accepted_count=accepted_count,
            duplicate_count=0,
            unsupported_body_count=unsupported_body_count,
            rejected={
                LogIngestionRejectionReason(reason): count
                for reason, count in rejected_json.items()
            },
        )

    async def _insert_log_batch_candidates(
        self,
        conn: AsyncConnection,
        tenant_id: str,
        candidates: Sequence[LogIngestionCandidate],
        received_at: datetime,
    ) -> tuple[int, int, int]:
        """Runs inside `commit_log_batch`'s own open transaction. Returns
        `(retired_count, accepted_count, unsupported_body_count)`.

        Ensures `log_ingestion_counters` has a row for `tenant_id` before
        locking it -- `SELECT ... FOR UPDATE` on a row that does not yet
        exist locks nothing (the identical gap Phase 1's own
        `_lock_tenant_identity` fix closed for `tenant_state`); inserting
        first with `ON CONFLICT DO NOTHING` guarantees a row always
        exists for the `FOR UPDATE` select that follows, closing the same
        race structurally rather than via an advisory lock, since this
        counter's own primary key already gives every concurrent first
        batch for a new tenant something real to serialize on."""
        await conn.execute(
            pg_insert(log_ingestion_counters)
            .values(tenant_id=tenant_id, committed_through_seq=0)
            .on_conflict_do_nothing(index_elements=["tenant_id"])
        )
        counter_row = (
            await conn.execute(
                select(log_ingestion_counters.c.committed_through_seq)
                .where(log_ingestion_counters.c.tenant_id == tenant_id)
                .with_for_update()
            )
        ).one()
        next_seq = counter_row.committed_through_seq + 1

        retired_count = 0
        accepted_count = 0
        unsupported_body_count = 0
        for candidate in candidates:
            normalized = candidate.normalized_log
            is_retired = False
            if candidate.retirement_identity_aliases:
                # Independent review (2026-11-27, round 6, finding 1,
                # High): which GUARDS a given hmac may be tested against
                # depends on which of this record's representations the
                # hmac is -- the hmac value itself carries no provenance,
                # and a modern bodyless record's own identity is shaped
                # exactly like a structured record's compatibility
                # alias. Previously every hmac was tested against every
                # guard, so deleting a modern bodyless record installed
                # a guard that rejected unrelated structured records
                # arriving afterwards as CONTENT_RETIRED.
                #
                #  - a record's OWN identity may match any guard: an
                #    EXACT guard means this same record was retired, and
                #    a COMPATIBILITY guard means a pre-rollout deletion
                #    legitimately covers it.
                #  - a record's COMPATIBILITY alias may match
                #    COMPATIBILITY guards ONLY. It is not an identity,
                #    so it must never satisfy a guard that named one
                #    specific record exactly.
                own_identity_tuples: list[tuple[str, str, str, str, str]] = []
                compatibility_tuples: list[tuple[str, str, str, str, str]] = []
                for key_id, hmac_value, representation in candidate.retirement_identity_aliases:
                    target = (
                        normalized.tenant_id,
                        normalized.project_id,
                        normalized.application_id,
                        key_id,
                        hmac_value,
                    )
                    if representation in OWN_IDENTITY_REPRESENTATIONS:
                        own_identity_tuples.append(target)
                    else:
                        compatibility_tuples.append(target)

                guard_identity = tuple_(
                    log_retired_identities.c.tenant_id,
                    log_retired_identities.c.project_id,
                    log_retired_identities.c.application_id,
                    log_retired_identities.c.key_id,
                    log_retired_identities.c.retirement_hmac,
                )
                guard_conditions: list[ColumnElement[bool]] = []
                if own_identity_tuples:
                    guard_conditions.append(guard_identity.in_(own_identity_tuples))
                if compatibility_tuples:
                    guard_conditions.append(
                        and_(
                            guard_identity.in_(compatibility_tuples),
                            log_retired_identities.c.match_rule
                            == RetirementMatchRule.COMPATIBILITY.value,
                        )
                    )
                is_retired = (
                    await conn.execute(select(1).where(or_(*guard_conditions)))
                ).first() is not None
            if is_retired:
                retired_count += 1
                continue

            # Independent review (2026-11-27, finding 3): the content row
            # is built FIRST, because storage can decline a capture the
            # collector accepted (an unusable keyring, an unrepresentable
            # expiry). Its resolved `body_status` is then the single
            # source of truth for BOTH rows -- inserting the metadata row
            # from the collector's own optimistic decision produced a
            # PRESENT metadata row beside a NOT_CAPTURED companion with no
            # ciphertext, which a metadata-only reader would report as an
            # available body that cannot be read.
            content_row = _log_content_to_row(
                candidate.content,
                keyring=self._content_keyring,
                ttl_seconds=self._content_ttl_seconds,
            )
            metadata_row = _normalized_log_to_row(normalized, next_seq, received_at)
            metadata_row["body_status"] = content_row["body_status"]
            await conn.execute(pg_insert(normalized_logs).values(**metadata_row))
            try:
                # SAVEPOINT: a failing CONTENT write must never abort this
                # batch's metadata + digest transaction. ADR-025 Section 4:
                # "Body-capture failure must not break existing trace/
                # evaluation metadata workflows; represent it as
                # unavailable content rather than a confirmed empty
                # message." The digest still commits, so a later retry of
                # the identical batch is correctly a duplicate and does
                # NOT backfill the body.
                async with conn.begin_nested():
                    await conn.execute(pg_insert(log_content).values(**content_row))
            except (SQLAlchemyError, OSError, PostgresError):
                logger.warning(
                    "log content write failed; persisting body as unavailable",
                    extra={"log_id": candidate.content.log_id},
                )
                unavailable = dict(content_row)
                unavailable.update(
                    body_status=ContentAvailability.NOT_CAPTURED.value,
                    key_id=None,
                    payload_version=None,
                    nonce=None,
                    ciphertext=None,
                    expires_at=None,
                )
                try:
                    # Independent review (2026-11-27, finding 2): the
                    # fallback needs its OWN savepoint. The first version
                    # wrote it on the outer transaction, so a content
                    # table rejecting EVERY insert (not just a ciphertext
                    # one) aborted the whole batch -- 503 with zero
                    # metadata rows committed, the exact opposite of
                    # "body-capture failure must not break existing
                    # trace/evaluation metadata workflows."
                    async with conn.begin_nested():
                        await conn.execute(pg_insert(log_content).values(**unavailable))
                except (SQLAlchemyError, OSError, PostgresError):
                    # Not even an unavailable marker can be written. The
                    # metadata row and the batch digest must still commit;
                    # `log_content` simply has no row for this log_id,
                    # which readers already treat as an absent body.
                    logger.warning(
                        "log content table is unwritable; committing metadata with no content row",
                        extra={"log_id": candidate.content.log_id},
                    )
                await conn.execute(
                    update(normalized_logs)
                    .where(normalized_logs.c.log_id == candidate.content.log_id)
                    .values(body_status=ContentAvailability.NOT_CAPTURED.value)
                )
            if candidate.retirement_identity_aliases:
                # Independent review (2026-11-23): persist every retained
                # key's own hmac for this record NOW, in the same
                # transaction as the record itself -- a future deletion
                # (Phase 3) must be able to retire this identity under
                # every key it was ever computed under, and cannot
                # recompute these later since the raw body is withheld
                # under the current REDACTED ceiling. One row per
                # (log_id, key_id, hmac), including the active key, for a
                # uniform read path with no special-casing.
                #
                # Independent review (2026-11-27, round 4, finding 1):
                # each row carries the identity SHAPE it was computed
                # over. Unlabeled, a record's imprecise pre-item-2 alias
                # was indistinguishable from its own precise identity,
                # and retirement treated every record sharing the former
                # as the same record.
                await conn.execute(
                    pg_insert(log_retirement_identity_aliases)
                    .values(
                        [
                            {
                                "log_id": normalized.log_id,
                                "key_id": key_id,
                                "tenant_id": normalized.tenant_id,
                                "project_id": normalized.project_id,
                                "application_id": normalized.application_id,
                                "retirement_hmac": hmac_value,
                                "representation": representation.value,
                            }
                            for key_id, hmac_value, representation in (
                                candidate.retirement_identity_aliases
                            )
                        ]
                    )
                    .on_conflict_do_nothing(index_elements=["log_id", "key_id", "retirement_hmac"])
                )
            accepted_count += 1
            if candidate.unsupported_body:
                unsupported_body_count += 1
            next_seq += 1

        # `next_seq - 1` is the last seq actually assigned, or the
        # original (unchanged) watermark when nothing was accepted --
        # `next_seq` only ever advances on acceptance, so this is correct
        # in both cases without a separate branch.
        await conn.execute(
            update(log_ingestion_counters)
            .where(log_ingestion_counters.c.tenant_id == tenant_id)
            .values(committed_through_seq=next_seq - 1)
        )
        return retired_count, accepted_count, unsupported_body_count

    async def get_log_retirement_key_fingerprint_state(
        self,
    ) -> LogRetirementKeyFingerprintState:
        try:
            async with self._engine.connect() as conn:
                retired_key_ids = {
                    row.key_id
                    for row in (
                        await conn.execute(select(log_retired_identities.c.key_id).distinct())
                    ).all()
                }
                alias_key_ids = {
                    row.key_id
                    for row in (
                        await conn.execute(
                            select(log_retirement_identity_aliases.c.key_id).distinct()
                        )
                    ).all()
                }
                # Independent review follow-up (2026-11-23): the alias
                # table is written going forward, but a live row can
                # exist WITHOUT any alias rows at all -- not just a
                # hypothetical "pre-alias legacy row," but also the
                # ordinary case of a row whose own `retirement_keys`
                # configuration at ingestion time only ever had ONE key
                # (so its alias IS its active key, yet nothing else makes
                # that key_id appear anywhere except this column). Relying
                # on the alias table ALONE silently dropped such a row's
                # own active key from the required set the moment no
                # alias happened to reference it independently -- this
                # column must remain its own, independent source, never
                # subsumed by the alias table.
                live_key_ids = {
                    row.retirement_key_id
                    for row in (
                        await conn.execute(select(normalized_logs.c.retirement_key_id).distinct())
                    ).all()
                }
                fingerprint_rows = (
                    await conn.execute(
                        select(
                            log_retirement_key_fingerprints.c.key_id,
                            log_retirement_key_fingerprints.c.fingerprint,
                        )
                    )
                ).all()
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise StorageUnavailableError(
                f"could not read log retirement key fingerprint state: {exc}"
            ) from exc
        return LogRetirementKeyFingerprintState(
            required_key_ids=frozenset(retired_key_ids | alias_key_ids | live_key_ids),
            known_fingerprints={row.key_id: row.fingerprint for row in fingerprint_rows},
        )

    async def register_log_retirement_key_fingerprints(self, fingerprints: dict[str, str]) -> None:
        if not fingerprints:
            return
        now = datetime.now(timezone.utc)
        rows = [
            {"key_id": key_id, "fingerprint": fingerprint, "first_seen_at": now}
            for key_id, fingerprint in fingerprints.items()
        ]
        try:
            async with self._engine.begin() as conn:
                # Independent review (2026-11-23): `ON CONFLICT DO
                # NOTHING` alone let a concurrent racer's conflicting
                # fingerprint for the same genuinely-new `key_id` be
                # silently discarded -- both startups then reported
                # success even though only one process's own key
                # material matches what got persisted. `RETURNING`
                # tells us exactly which rows this call actually
                # inserted; for every key_id it did NOT insert (a
                # conflict), read back what is now durably stored and
                # compare it against what THIS call tried to register --
                # a mismatch means a concurrent racer's different
                # material won the race, and this call must fail rather
                # than silently proceed as if its own material were the
                # one in effect.
                inserted_ids = {
                    row.key_id
                    for row in (
                        await conn.execute(
                            pg_insert(log_retirement_key_fingerprints)
                            .values(rows)
                            .on_conflict_do_nothing(index_elements=["key_id"])
                            .returning(log_retirement_key_fingerprints.c.key_id)
                        )
                    ).all()
                }
                conflicting_ids = set(fingerprints) - inserted_ids
                if conflicting_ids:
                    existing_rows = (
                        await conn.execute(
                            select(
                                log_retirement_key_fingerprints.c.key_id,
                                log_retirement_key_fingerprints.c.fingerprint,
                            ).where(log_retirement_key_fingerprints.c.key_id.in_(conflicting_ids))
                        )
                    ).all()
                    mismatches = [
                        row.key_id
                        for row in existing_rows
                        if row.fingerprint != fingerprints[row.key_id]
                    ]
                    if mismatches:
                        raise LogRetirementKeyFingerprintConflictError(
                            "concurrent registration already persisted different key material "
                            f"for key_id(s) {sorted(mismatches)!r} -- this process's own "
                            "configured material does not match what is now durably stored",
                            details={"key_ids": sorted(mismatches)},
                        )
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise StorageUnavailableError(
                f"could not register log retirement key fingerprints: {exc}"
            ) from exc

    async def delete_expired_log_batch_digests(
        self, *, before: datetime, limit: int = LOG_DIGEST_CLEANUP_BATCH_SIZE_DEFAULT
    ) -> int:
        # Independent review follow-up (2026-11-23): a caller passing
        # limit=-1/0/an unbounded value previously passed straight
        # through -- the storage layer must enforce this bound too, not
        # rely solely on query/api/app.py's own request validation (a
        # future direct caller of this Protocol method would otherwise
        # have no enforcement at all).
        if not (LOG_DIGEST_CLEANUP_BATCH_SIZE_MIN <= limit <= LOG_DIGEST_CLEANUP_BATCH_SIZE_MAX):
            raise ValueError(
                f"limit={limit!r} is outside the allowed range "
                f"[{LOG_DIGEST_CLEANUP_BATCH_SIZE_MIN}, {LOG_DIGEST_CLEANUP_BATCH_SIZE_MAX}]"
            )
        # Independent review follow-up (2026-11-23): an unbounded DELETE
        # over every matching row in one transaction is itself the thing
        # a bounded cleanup is supposed to avoid -- one call against a
        # large backlog would hold a long-running transaction and a wide
        # row-lock footprint. `(tenant_id, digest) IN (SELECT ... LIMIT
        # :limit)` bounds the batch size the same way a caller re-invokes
        # this repeatedly (each call processes at most `limit` rows,
        # `rowcount < limit` means the backlog is exhausted) --
        # mirroring the bounded-page convention this codebase's own query
        # routes already use for reads, applied here to a delete.
        #
        # Independent review follow-up #2 (2026-11-23): the subquery
        # above is evaluated ONCE, as an uncorrelated InitPlan -- if this
        # statement has to wait for a row lock held by a concurrent
        # `commit_log_batch` reclaim (its own `ON CONFLICT DO UPDATE ...
        # WHERE expires_at <= now()`), PostgreSQL's EvalPlanQual recheck
        # re-evaluates the row against the WHOLE WHERE clause using the
        # row's NEW version, but does NOT re-execute an uncorrelated
        # subquery -- so the stale "this row was expired" membership in
        # the subquery's cached result would otherwise still match, and
        # a freshly-reclaimed row would be deleted anyway (confirmed by
        # a deterministic real-PostgreSQL reproduction: the DELETE waits
        # on the reclaiming transaction's lock, then deletes the row the
        # reclaim just committed). The fix is the OUTER, direct
        # `expires_at < before` conjunct below: a plain column reference
        # on the row itself, which EvalPlanQual DOES re-evaluate against
        # the new row version -- so a row whose `expires_at` was just
        # bumped into the future by a concurrent reclaim correctly fails
        # this check on recheck and is excluded from the delete, even
        # though the (now-stale) subquery-membership half still matches.
        candidate_keys = (
            select(log_batch_ingestion_digests.c.tenant_id, log_batch_ingestion_digests.c.digest)
            .where(log_batch_ingestion_digests.c.expires_at < before)
            .limit(limit)
        )
        try:
            async with self._engine.begin() as conn:
                result = await conn.execute(
                    delete(log_batch_ingestion_digests).where(
                        log_batch_ingestion_digests.c.expires_at < before,
                        tuple_(
                            log_batch_ingestion_digests.c.tenant_id,
                            log_batch_ingestion_digests.c.digest,
                        ).in_(candidate_keys),
                    )
                )
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise StorageUnavailableError(
                f"could not delete expired log batch digests: {exc}"
            ) from exc
        return result.rowcount

    async def _resolve_alias_closure(
        self,
        conn: AsyncConnection,
        tenant_id: str,
        root_log_ids: frozenset[str],
        limit: int,
        allowed_scopes: frozenset[tuple[str, str]] | None = None,
        root_authorization: dict[str, RetirementMatchRule] | None = None,
    ) -> tuple[LogRetirementTarget, ...]:
        """The fixed-point alias-closure algorithm itself
        (log-lifecycle-control.md: "resolve the transitive alias set to
        a fixed point"), factored out so it can run on an EXISTING
        connection -- shared by `resolve_log_retirement_targets` (its
        own read-only connection) and `apply_log_retirements`
        (independent review 2026-11-24, finding 2: re-derives the
        ACTUAL alias closure from the real stored data, on the SAME
        connection as its own mutating transaction, rather than trusting
        a caller-supplied target list on faith).

        `allowed_scopes` -- a set of `(project_id, application_id)`
        pairs, or `None` for no restriction beyond `tenant_id`
        (`apply_log_retirements`'s own internal re-validation call: it
        checks against the AUTHORITY's manifest, not an operator grant,
        so no operator-scope restriction applies there). Independent
        review follow-up (2026-11-24): every expansion step is filtered
        by `allowed_scopes` too, not only the root set the caller
        already restricted -- an out-of-scope alias must never even be
        considered reachable, let alone returned or reported missing.

        Raises `LogRetirementTargetSetTooLargeError` if the resolved set
        exceeds `limit` -- checked against the initial root set as well
        as every expansion step. Raises `LogRetirementIdentityMissingError`
        if any NON-EMPTY root `log_id` ends up with zero alias rows (a
        real anomaly -- every accepted candidate writes at least one).
        An empty `root_log_ids` returns `()` without error.

        **Representation rules** (independent review 2026-11-27: round 4
        finding 1 and round 5 finding 2, both High). Alias rows are not
        interchangeable, and which rows a seed may match depends on
        WHOSE identity the seed is -- never on its hmac value:

        - **Seeds** (what a known record contributes to the search) are
          its own-identity rows only (`OWN_IDENTITY_REPRESENTATIONS`). A
          `PRE_ITEM2` row is not an identity at all, just a record's
          note of what its identity would have been pre-rollout; it is
          shared by every structured record in a scope with the same
          timestamps and severity, so seeding from it walked straight
          into unrelated records and retired them (round 4).
        - **Matches** depend on the seed:
          - a `PRE_ROLLOUT` seed may match rows of ANY representation.
            This is the rollout bridge, and the imprecision is inherent
            to pre-rollout data rather than introduced here.
          - a `CURRENT` seed may match own-identity rows ONLY. Round 5:
            a modern record with no body has `body=None,
            structured_body=None`, byte-identical to a structured
            record's `PRE_ITEM2` shape, so deleting it reached unrelated
            structured records. The hmac value cannot distinguish these;
            only the representation can.
        - **Returned targets** are own-identity rows only, so a
          match-only alias never becomes a retirement target and never
          becomes a `log_retired_identities` guard that would reject
          unrelated records' future ingestion as `CONTENT_RETIRED`.

        See `storage.logs.RetirementIdentityRepresentation`."""
        own_identity_only = log_retirement_identity_aliases.c.representation.in_(
            OWN_IDENTITY_REPRESENTATION_VALUES
        )
        # `docs/ADR025_RETIREMENT_MANIFEST_MODEL.md` Definitions A and B.
        #
        # `authorization(record)` is how far the SELECTION reaches through
        # a record; `ownership(row)` is what stored data can justify for
        # one exact identity. A target's rule is the narrower of the two,
        # and REACHABILITY is governed by authorization alone.
        #
        # Eleven review rounds reached this by elimination: per-row
        # bridging widened exact selections (r7/r9), a single global flag
        # let one legacy root widen an unrelated exact root (r10), pure
        # path propagation made a modern duplicate inherit COMPATIBILITY
        # so live apply rejected the selection's own manifest
        # (consolidated f1), and pure ownership let an exact selection
        # write a COMPATIBILITY guard (r10 f1).
        #
        # `root_authorization` is how APPLY and REPLAY share this one
        # definition without knowing the operator's roots: they pass the
        # broadest rule their MANIFEST carries per record, and the same
        # expansion then reproduces the selection's closure exactly. A
        # manifest missing a record its own COMPATIBILITY rule reaches is
        # therefore detectably incomplete (consolidated f2).
        if root_authorization is not None:
            auth_by_log_id: dict[str, RetirementMatchRule] = dict(root_authorization)
        else:
            auth_by_log_id = {}
            root_rows = (
                (
                    await conn.execute(
                        select(
                            log_retirement_identity_aliases.c.log_id,
                            log_retirement_identity_aliases.c.representation,
                        ).where(
                            log_retirement_identity_aliases.c.tenant_id == tenant_id,
                            log_retirement_identity_aliases.c.log_id.in_(root_log_ids),
                            own_identity_only,
                        )
                    )
                ).all()
                if root_log_ids
                else []
            )
            for row in root_rows:
                derived = MATCH_RULE_BY_REPRESENTATION[row.representation]
                if auth_by_log_id.get(row.log_id) is not RetirementMatchRule.COMPATIBILITY:
                    auth_by_log_id[row.log_id] = derived
        known_log_ids: set[str] = set(root_log_ids)
        if len(known_log_ids) > limit:
            # The root set itself can already exceed the limit before
            # any alias expansion runs at all -- checking only growth
            # from expansion (below) would miss this case whenever
            # expansion adds no NEW ids (e.g. every named id is already
            # each other's only alias).
            raise LogRetirementTargetSetTooLargeError(
                f"resolved target set for tenant {tenant_id!r} exceeds the "
                f"{limit}-record limit (no chunked/resumable deletion is built "
                "in this phase -- narrow the selection)"
            )
        # Independent review (2026-11-24): a fixed iteration cap here
        # would silently stop expanding (and return an INCOMPLETE set)
        # for a legitimately long alias chain before it ever reached a
        # true fixed point -- `limit` (checked every iteration below) is
        # the only bound that actually matters, and it terminates this
        # loop on its own: each non-breaking iteration adds at least one
        # new id, so this can run at most `limit + 1` times.
        while known_log_ids:
            # Scoped by `tenant_id` and keyed on `key_id` in addition to
            # `retirement_hmac` -- an hmac is only a valid match under
            # the SAME retained key; comparing across different keys'
            # hmac values conflates two unrelated key epochs.
            scope_conditions = [
                log_retirement_identity_aliases.c.tenant_id == tenant_id,
                log_retirement_identity_aliases.c.log_id.in_(known_log_ids),
                # Seeds: own-identity rows only. See the representation
                # rules in this method's own docstring.
                own_identity_only,
            ]
            if allowed_scopes is not None:
                scope_conditions.append(
                    tuple_(
                        log_retirement_identity_aliases.c.project_id,
                        log_retirement_identity_aliases.c.application_id,
                    ).in_(allowed_scopes)
                )
            scope_rows = (
                await conn.execute(
                    select(
                        log_retirement_identity_aliases.c.log_id,
                        log_retirement_identity_aliases.c.tenant_id,
                        log_retirement_identity_aliases.c.project_id,
                        log_retirement_identity_aliases.c.application_id,
                        log_retirement_identity_aliases.c.key_id,
                        log_retirement_identity_aliases.c.retirement_hmac,
                        log_retirement_identity_aliases.c.representation,
                    )
                    .where(*scope_conditions)
                    .distinct()
                )
            ).all()
            if not scope_rows:
                break
            # Reachability is governed by AUTHORIZATION alone (model
            # Definition B). A pre-rollout record discovered during an
            # exact traversal does not widen it.
            by_auth: dict[RetirementMatchRule, list[tuple[str, str, str, str, str]]] = {
                RetirementMatchRule.EXACT: [],
                RetirementMatchRule.COMPATIBILITY: [],
            }
            for row in scope_rows:
                record_auth = auth_by_log_id.get(row.log_id, RetirementMatchRule.EXACT)
                by_auth[record_auth].append(
                    (
                        row.tenant_id,
                        row.project_id,
                        row.application_id,
                        row.key_id,
                        row.retirement_hmac,
                    )
                )
            identity_tuple = tuple_(
                log_retirement_identity_aliases.c.tenant_id,
                log_retirement_identity_aliases.c.project_id,
                log_retirement_identity_aliases.c.application_id,
                log_retirement_identity_aliases.c.key_id,
                log_retirement_identity_aliases.c.retirement_hmac,
            )
            matched_log_ids: set[str] = set()
            upgraded = False
            for record_auth, seed_tuples in by_auth.items():
                if not seed_tuples:
                    continue
                match_conditions = [identity_tuple.in_(seed_tuples)]
                if record_auth is RetirementMatchRule.EXACT:
                    match_conditions.append(own_identity_only)
                sibling_rows = (
                    await conn.execute(
                        select(log_retirement_identity_aliases.c.log_id)
                        .where(*match_conditions)
                        .distinct()
                    )
                ).all()
                for row in sibling_rows:
                    matched_log_ids.add(row.log_id)
                    # Authorization is inherited, and a record reached
                    # both ways keeps the broader one, so the result does
                    # not depend on traversal order.
                    if (
                        record_auth is RetirementMatchRule.COMPATIBILITY
                        and auth_by_log_id.get(row.log_id) is not RetirementMatchRule.COMPATIBILITY
                    ):
                        auth_by_log_id[row.log_id] = record_auth
                        upgraded = True
            new_log_ids = matched_log_ids - known_log_ids
            # Consolidated finding 7: fixed point means fixed point. An
            # iteration that adds no RECORD may still have UPGRADED one's
            # authorization, and that upgrade enables the next hop --
            # stopping on "no new ids" alone skipped it.
            if not new_log_ids and not upgraded:
                break
            known_log_ids |= new_log_ids
            if len(known_log_ids) > limit:
                raise LogRetirementTargetSetTooLargeError(
                    f"resolved target set for tenant {tenant_id!r} exceeds the "
                    f"{limit}-record limit (no chunked/resumable deletion is built "
                    "in this phase -- narrow the selection)"
                )

        if not known_log_ids:
            return ()

        final_conditions = [
            log_retirement_identity_aliases.c.tenant_id == tenant_id,
            log_retirement_identity_aliases.c.log_id.in_(known_log_ids),
            # Returned targets: own-identity rows only -- a match-only
            # compatibility alias must never become a retirement target
            # or guard.
            own_identity_only,
        ]
        if allowed_scopes is not None:
            final_conditions.append(
                tuple_(
                    log_retirement_identity_aliases.c.project_id,
                    log_retirement_identity_aliases.c.application_id,
                ).in_(allowed_scopes)
            )
        alias_rows = (
            await conn.execute(select(log_retirement_identity_aliases).where(*final_conditions))
        ).all()
        found_log_ids = {row.log_id for row in alias_rows}
        missing = root_log_ids - found_log_ids
        if missing:
            # Independent code-inspection concern (2026-11-24): every
            # accepted ingestion candidate writes at least one alias row
            # (Phase 2) -- a root log_id with literally none is a real
            # anomaly. Silently omitting it would make the caller
            # believe it had resolved a complete set while quietly
            # leaving an unretireable record live. Only ever reached for
            # a root log_id that already passed the scope-restricted
            # root selection below, so this can never report on (or
            # thereby disclose the existence of) an out-of-scope record.
            raise LogRetirementIdentityMissingError(
                f"log_id(s) {sorted(missing)!r} for tenant {tenant_id!r} have no "
                "log_retirement_identity_aliases rows at all -- refusing to resolve an "
                "incomplete target set"
            )
        return tuple(
            LogRetirementTarget(
                project_id=row.project_id,
                application_id=row.application_id,
                log_id=row.log_id,
                retirement_key_id=row.key_id,
                retirement_hmac=row.retirement_hmac,
                # Round 6 findings 1/2: the rule travels WITH the
                # target. Round 10 finding 1: it is the rule of the PATH
                # that reached this record, NOT the rule its own alias
                # row's representation would imply.
                #
                # The difference is the defect: an EXACT selection that
                # matched a legacy own-identity row used to emit a
                # COMPATIBILITY target for it, so the journal and guard
                # recorded a wider authorization than the selection ever
                # had -- and the restore that replayed that guard deleted
                # a body the live apply had correctly spared.
                # Model Definition A: the NARROWER of how far the
                # selection reaches through this record and what this
                # exact identity's own stored representation can justify.
                match_rule=narrower_match_rule(
                    auth_by_log_id.get(row.log_id, RetirementMatchRule.EXACT),
                    MATCH_RULE_BY_REPRESENTATION[row.representation],
                ),
            )
            for row in alias_rows
        )

    async def resolve_log_retirement_targets(
        self,
        tenant_id: str,
        *,
        log_ids: list[str] | None = None,
        before: datetime | None = None,
        limit: int = LOG_RETIREMENT_TARGET_SET_MAX_LIMIT,
        allowed_scopes: frozenset[tuple[str, str]] | None = None,
    ) -> LogRetirementTargetSet:
        """`allowed_scopes` -- a set of `(project_id, application_id)`
        pairs the caller is authorized to resolve within this
        `tenant_id`, or `None` for no restriction. Independent review
        follow-up (2026-11-24): a prior version queried BEFORE checking
        the caller's own authorized scope, then filtered/rejected
        results afterward -- an out-of-scope but EXISTING `log_id`
        surfaced different, scope-revealing behavior (a 403 naming its
        real stored `project_id`/`application_id`) than a genuinely
        NONEXISTENT one (a plain empty result). Fixed by authorizing
        the requested scope BEFORE querying: `allowed_scopes` restricts
        root selection, expiry selection and every alias-expansion step
        (`_resolve_alias_closure`) so an out-of-scope record is never
        even visible to this method, let alone reported on -- it
        behaves EXACTLY like a nonexistent one, with no distinguishing
        signal of any kind. An empty `allowed_scopes` (the caller has
        no authorized scope at all for `tenant_id`) short-circuits to
        an empty result without issuing any query."""
        if (log_ids is None) == (before is None):
            raise ValueError("exactly one of log_ids or before must be given")
        if allowed_scopes is not None and not allowed_scopes:
            return LogRetirementTargetSet(targets=(), root_log_ids=frozenset())
        try:
            async with self._engine.connect() as conn:
                if log_ids is not None:
                    # Independent review follow-up (2026-11-24, finding
                    # 3): ownership is established via `normalized_logs`
                    # -- NOT the alias table. The previous alias-table
                    # ownership check silently excluded a named `log_id`
                    # that exists (and is owned by this tenant) but has
                    # literally no alias rows -- the exact anomaly the
                    # missing-alias check below exists to catch -- from
                    # `root_log_ids` entirely, before that check ever
                    # ran. A `log_id` genuinely nonexistent, owned by a
                    # different tenant, OR outside `allowed_scopes` is
                    # simply absent here, an indistinguishable no-op,
                    # never an error and never a disclosure.
                    root_conditions = [
                        normalized_logs.c.tenant_id == tenant_id,
                        normalized_logs.c.log_id.in_(log_ids),
                    ]
                    if allowed_scopes is not None:
                        root_conditions.append(
                            tuple_(
                                normalized_logs.c.project_id, normalized_logs.c.application_id
                            ).in_(allowed_scopes)
                        )
                    owned_rows = (
                        await conn.execute(select(normalized_logs.c.log_id).where(*root_conditions))
                    ).all()
                    root_log_ids = frozenset(row.log_id for row in owned_rows)
                else:
                    # EXPIRE selection: every still-live row for this
                    # tenant older than `before` -- no default retention
                    # period, always the caller's own explicit cutoff,
                    # the same discipline `delete_reliability_events`
                    # already follows. Already-retired rows are excluded
                    # -- re-including a large historical backlog that is
                    # already tombstoned would be pure waste, not a
                    # correctness requirement (apply_log_retirements is
                    # idempotent-safe against them regardless).
                    expiry_conditions = [
                        normalized_logs.c.tenant_id == tenant_id,
                        normalized_logs.c.effective_event_time < before,
                        normalized_logs.c.body_status.notin_(["DELETED", "EXPIRED"]),
                    ]
                    if allowed_scopes is not None:
                        expiry_conditions.append(
                            tuple_(
                                normalized_logs.c.project_id, normalized_logs.c.application_id
                            ).in_(allowed_scopes)
                        )
                    root_rows = (
                        await conn.execute(
                            select(normalized_logs.c.log_id).where(*expiry_conditions)
                        )
                    ).all()
                    root_log_ids = frozenset(row.log_id for row in root_rows)

                targets = await self._resolve_alias_closure(
                    conn, tenant_id, root_log_ids, limit, allowed_scopes
                )
        except (LogRetirementTargetSetTooLargeError, LogRetirementIdentityMissingError):
            raise
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise StorageUnavailableError(
                f"could not resolve log retirement targets for tenant {tenant_id!r}: {exc}"
            ) from exc
        return LogRetirementTargetSet(targets=targets, root_log_ids=root_log_ids)

    async def apply_log_retirements(
        self,
        tenant_id: str,
        command_id: str,
        *,
        targets: list[LogRetirementTarget],
        reason: str,
    ) -> int:
        if reason not in ("DELETE", "EXPIRE"):
            raise ValueError(f"reason must be DELETE or EXPIRE, got {reason!r}")

        # Independent review (2026-11-24, findings 1/5): authenticate
        # this call's own manifest against the authority's durable
        # journal BEFORE touching any local state -- never trust a
        # caller-supplied command_id/reason/targets on faith.
        if self._authority_client is None:
            raise LogRetirementNotJournaledError(
                "no authority_client is configured on this store -- cannot verify the "
                "LogLifecycleAuthority's own retirement journal before mutating local state"
            )
        try:
            receipt = await self._authority_client.get_log_retirement_receipt(
                tenant_id=tenant_id, command_id=command_id
            )
        except LifecycleUnavailableError as exc:
            raise StorageUnavailableError(
                f"could not verify the retirement journal for tenant {tenant_id!r}, "
                f"command {command_id!r}: {exc}"
            ) from exc
        if receipt is None or receipt.state != "DECISION_DURABLE":
            raise LogRetirementNotJournaledError(
                f"command {command_id!r} for tenant {tenant_id!r} was never durably "
                "journaled by the LogLifecycleAuthority -- refusing to apply it locally"
            )
        # Consolidated finding 9, apply half: a rule check that lives
        # inside the fresh-apply branch is skipped entirely by a REPLAY,
        # so an already-applied command could be resubmitted with an
        # explicitly changed rule and silently accepted as "the same
        # command". This comparison needs no stored data -- it is the
        # submitted manifest against the durable journal -- so it runs
        # for every call, replay included, before anything is claimed.
        journaled_rules = {
            (p_, a_, l_, k_, h_): RetirementMatchRule(rule)
            for p_, a_, l_, k_, h_, rule in receipt.journaled_match_rules
        }
        for t in targets:
            if t.match_rule is None:
                continue
            journaled_for_target = journaled_rules.get(
                (
                    t.project_id,
                    t.application_id,
                    t.log_id,
                    t.retirement_key_id,
                    t.retirement_hmac,
                )
            )
            if journaled_for_target is not None and journaled_for_target != t.match_rule:
                raise LogRetirementManifestConflictError(
                    f"command {command_id!r} for tenant {tenant_id!r} was journaled with a "
                    "different match rule than this call submits for the same identity -- a "
                    "reused command_id may not change what a retirement authorizes"
                )
        submitted_fingerprint = log_retirement_target_fingerprint(targets)
        if receipt.reason != reason or receipt.target_fingerprint != submitted_fingerprint:
            # Independent review finding 5: a reused command_id with a
            # DIFFERENT reason/target manifest must conflict, never
            # silently succeed (whether as a fresh apply or a "replay").
            raise LogRetirementManifestConflictError(
                f"command {command_id!r} for tenant {tenant_id!r} was journaled with a "
                "different reason/target manifest than this call is submitting"
            )
        try:
            deployment_snapshot = await self._authority_client.current_deployment_state(
                receipt.deployment_id
            )
        except LifecycleStateError as exc:
            raise LogRetirementNotFencedError(
                f"deployment {receipt.deployment_id!r} is not registered: {exc}"
            ) from exc
        except LifecycleUnavailableError as exc:
            raise StorageUnavailableError(
                f"could not verify fencing state for deployment {receipt.deployment_id!r}: {exc}"
            ) from exc
        if deployment_snapshot.state != "FENCED":
            # Independent review finding 1: "current maintenance
            # context," re-checked fresh -- never assumed still true
            # just because it was FENCED when `retire_log_records`
            # originally journaled this command.
            raise LogRetirementNotFencedError(
                f"deployment {receipt.deployment_id!r} is {deployment_snapshot.state!r}, not "
                "FENCED -- destructive local mutation requires the current maintenance fence"
            )

        try:
            async with self._engine.begin() as conn:
                claimed = (
                    await conn.execute(
                        pg_insert(log_retirement_command_ledger)
                        .values(
                            tenant_id=tenant_id,
                            command_id=command_id,
                            applied_at=datetime.now(timezone.utc),
                        )
                        .on_conflict_do_nothing(index_elements=["tenant_id", "command_id"])
                        .returning(log_retirement_command_ledger.c.tenant_id)
                    )
                ).first()
                tombstoned = 0
                if claimed is not None and targets:
                    # Fresh apply only -- a replay (claimed is None) is
                    # a pure no-op locally; the authority's own journal
                    # is the durable decision, never re-touched here a
                    # second time. Independent review follow-up
                    # (2026-11-24, finding 2): this ordering is
                    # deliberate -- a verified REPLAY (recognized via
                    # THIS tenant/command's own local ledger row) must
                    # short-circuit before the identity re-validation
                    # below ever runs, so records that have since
                    # genuinely disappeared for an UNRELATED reason
                    # never get misread as "this replay's validation
                    # failed."
                    #
                    # The authority's own journal proves WHAT WAS
                    # AUTHORIZED, not that the submitted identities
                    # actually match reality -- the authority has no
                    # access to this telemetry database to check that
                    # itself. A journaled manifest naming the right
                    # log_id but the WRONG project_id/application_id/
                    # key_id/hmac would otherwise install a retirement
                    # guard that can never match the record's REAL
                    # identity (never actually preventing resurrection)
                    # while still tombstoning the real row by log_id
                    # alone -- exactly the gap the review's own
                    # `test_journaled_but_wrong_stored_scope_must_not_delete`
                    # reproduction demonstrated. Fixed by independently
                    # RE-DERIVING the alias closure from the REAL stored
                    # data (the same algorithm `resolve_log_retirement_targets`
                    # itself uses, on THIS transaction's own connection)
                    # rooted at the submitted targets' own log_ids, and
                    # requiring it to match the submitted manifest
                    # EXACTLY -- same scope, same identities, same
                    # completeness. Any mismatch rejects the WHOLE
                    # transaction before a single row is touched.
                    root_log_ids = frozenset(t.log_id for t in targets)
                    # Model Definition B: apply reconstructs
                    # reachability from the MANIFEST, not from the roots
                    # it cannot see. `authorization(record)` is the
                    # broadest rule the submitted manifest carries for
                    # that record, so:
                    #
                    #  - an all-EXACT manifest expands to own-identity
                    #    rows only, agreeing with an exact selection;
                    #  - a manifest carrying COMPATIBILITY expands
                    #    through it, so a manifest MISSING a duplicate
                    #    that bridge reaches is detectably incomplete
                    #    (consolidated finding 2).
                    submitted_authorization: dict[str, RetirementMatchRule] = {}
                    for t in targets:
                        asserted = t.match_rule
                        if asserted is None:
                            # An omission asserts nothing (round 9 f4);
                            # the journal's rule stands in for it here so
                            # reachability is still reconstructed from
                            # the manifest rather than from a guess.
                            asserted = next(
                                (
                                    RetirementMatchRule(rule)
                                    for p_, a_, l_, k_, h_, rule in receipt.journaled_match_rules
                                    if (p_, a_, l_, k_, h_)
                                    == (
                                        t.project_id,
                                        t.application_id,
                                        t.log_id,
                                        t.retirement_key_id,
                                        t.retirement_hmac,
                                    )
                                ),
                                RetirementMatchRule.EXACT,
                            )
                        if (
                            submitted_authorization.get(t.log_id)
                            is not RetirementMatchRule.COMPATIBILITY
                        ):
                            submitted_authorization[t.log_id] = asserted
                    actual_targets = await self._resolve_alias_closure(
                        conn,
                        tenant_id,
                        root_log_ids,
                        LOG_RETIREMENT_TARGET_SET_MAX_LIMIT,
                        root_authorization=submitted_authorization,
                    )
                    # Identity only. The RULE is verified separately,
                    # just below -- folding it into this comparison
                    # conflated "is this the same target set" with "is
                    # this the same authorization", and the two have
                    # different sources of truth (round 10, finding 1).
                    submitted_tuples = {
                        (
                            t.project_id,
                            t.application_id,
                            t.log_id,
                            t.retirement_key_id,
                            t.retirement_hmac,
                        )
                        for t in targets
                    }
                    actual_tuples = {
                        (
                            t.project_id,
                            t.application_id,
                            t.log_id,
                            t.retirement_key_id,
                            t.retirement_hmac,
                        )
                        for t in actual_targets
                    }
                    # Independent review (2026-11-28, round 10, finding
                    # 1, High): the rule is VERIFIED here, never
                    # re-derived.
                    #
                    # The effective rule is a property of the traversal
                    # PATH the resolver took, and an applier cannot
                    # reconstruct that -- it sees the closure, not the
                    # selection. Round 8 compared a re-derived rule for
                    # equality, which made resolve and apply disagree
                    # whenever a legacy row was reached by an exact path.
                    #
                    # So the authoritative rule comes from the journal,
                    # bounded by two independent checks:
                    #
                    #  1. UPPER BOUND from stored data -- a target may be
                    #     COMPATIBILITY only if its own alias row is
                    #     PRE_ROLLOUT. EXACT is always permissible, being
                    #     narrower. This rejects a rule tampered to
                    #     COMPATIBILITY for a modern identity (rounds
                    #     8/9) without the applier needing to know the
                    #     selection.
                    #  2. AGREEMENT with the caller, when the caller
                    #     asserted a rule at all. An omission stays an
                    #     omission (round 9, finding 4) and takes the
                    #     journal's value.
                    journaled_rule_by_identity = {
                        (p, a, lid, k, h): RetirementMatchRule(rule)
                        for p, a, lid, k, h, rule in receipt.journaled_match_rules
                    }
                    # The upper bound comes from the stored alias's own
                    # REPRESENTATION, read directly -- not from
                    # `actual_targets.match_rule`, which is a PATH rule
                    # from this re-derivation (pinned to EXACT here) and
                    # says nothing about what the row could justify.
                    bound_rows = (
                        await conn.execute(
                            select(
                                log_retirement_identity_aliases.c.project_id,
                                log_retirement_identity_aliases.c.application_id,
                                log_retirement_identity_aliases.c.log_id,
                                log_retirement_identity_aliases.c.key_id,
                                log_retirement_identity_aliases.c.retirement_hmac,
                                log_retirement_identity_aliases.c.representation,
                            ).where(
                                log_retirement_identity_aliases.c.tenant_id == tenant_id,
                                log_retirement_identity_aliases.c.log_id.in_(
                                    {t.log_id for t in actual_targets}
                                ),
                                log_retirement_identity_aliases.c.representation.in_(
                                    OWN_IDENTITY_REPRESENTATION_VALUES
                                ),
                            )
                        )
                    ).all()
                    stored_bound_by_identity = {
                        (
                            row.project_id,
                            row.application_id,
                            row.log_id,
                            row.key_id,
                            row.retirement_hmac,
                        ): MATCH_RULE_BY_REPRESENTATION[row.representation]
                        for row in bound_rows
                    }
                    effective_rule_by_identity: dict[
                        tuple[str, str, str, str, str], RetirementMatchRule
                    ] = {}
                    for identity, stored_bound in stored_bound_by_identity.items():
                        journaled = journaled_rule_by_identity.get(identity)
                        if journaled is None:
                            raise LogRetirementIdentityMismatchError(
                                f"command {command_id!r} for tenant {tenant_id!r} journaled no "
                                "rule for an identity its own stored alias closure contains -- "
                                "refusing to mutate anything"
                            )
                        if (
                            journaled is RetirementMatchRule.COMPATIBILITY
                            and stored_bound is not RetirementMatchRule.COMPATIBILITY
                        ):
                            raise LogRetirementIdentityMismatchError(
                                f"command {command_id!r} for tenant {tenant_id!r} journaled a "
                                "COMPATIBILITY rule for an identity this database's own stored "
                                "alias cannot justify -- only a pre-rollout own identity may be "
                                "matched that way, so nothing is mutated"
                            )
                        effective_rule_by_identity[identity] = journaled
                    for t in targets:
                        if t.match_rule is None:
                            continue
                        submitted_identity = (
                            t.project_id,
                            t.application_id,
                            t.log_id,
                            t.retirement_key_id,
                            t.retirement_hmac,
                        )
                        if effective_rule_by_identity.get(submitted_identity) != t.match_rule:
                            raise LogRetirementIdentityMismatchError(
                                f"the rule submitted for command {command_id!r}, tenant "
                                f"{tenant_id!r} disagrees with the durable journaled rule for "
                                "the same identity -- nothing is mutated"
                            )
                    # Manifest-model review (finding 4): compare the
                    # RECONSTRUCTED per-identity rules as well as the
                    # identity set. With two legacy aliases on one
                    # record, apply accepted one COMPATIBILITY and one
                    # EXACT and wrote the weaker guard -- the
                    # reconstruction authorizes COMPATIBILITY for both,
                    # so a manifest asserting EXACT for one of them is
                    # not the manifest this database would have produced.
                    #
                    # The ownership bound below is a one-sided check
                    # (nothing may be WIDER than stored data justifies);
                    # this is the other side (nothing may be narrower
                    # than the reconstruction either), and together they
                    # pin the rule exactly.
                    reconstructed_rule_by_identity = {
                        (
                            t.project_id,
                            t.application_id,
                            t.log_id,
                            t.retirement_key_id,
                            t.retirement_hmac,
                        ): t.match_rule
                        for t in actual_targets
                    }
                    for t in targets:
                        if t.match_rule is None:
                            continue
                        identity = (
                            t.project_id,
                            t.application_id,
                            t.log_id,
                            t.retirement_key_id,
                            t.retirement_hmac,
                        )
                        reconstructed = reconstructed_rule_by_identity.get(identity)
                        if reconstructed is not None and reconstructed != t.match_rule:
                            raise LogRetirementIdentityMismatchError(
                                f"command {command_id!r} for tenant {tenant_id!r} submits a "
                                "match rule for an identity that disagrees with the rule this "
                                "database's own manifest reconstruction produces for it -- "
                                "nothing is mutated"
                            )
                    if submitted_tuples != actual_tuples:
                        raise LogRetirementIdentityMismatchError(
                            f"the journaled manifest for command {command_id!r}, tenant "
                            f"{tenant_id!r} does not match the actual stored scope/identity/"
                            "alias closure for its own log_id(s) -- refusing to mutate anything"
                        )

                    now = datetime.now(timezone.utc)
                    # Independent review (round 7, finding 4) made this
                    # insert `ON CONFLICT DO UPDATE` so a COMPATIBILITY
                    # rule can upgrade an existing EXACT guard. That
                    # change needs the batch DE-DUPLICATED first:
                    # `DO UPDATE` cannot affect one row twice in a single
                    # command (`DO NOTHING` tolerated it), and two
                    # targets legitimately share a guard key, because the
                    # guard is keyed on identity WITHOUT `log_id` while
                    # targets are per-record. The within-batch fold uses
                    # the same union rule as the on-conflict clause, so
                    # duplicates inside one command and collisions
                    # against stored rows resolve identically.
                    guard_rows: dict[tuple[str, str, str, str, str], str] = {}
                    for t in actual_targets:
                        guard_key = (
                            tenant_id,
                            t.project_id,
                            t.application_id,
                            t.retirement_key_id,
                            t.retirement_hmac,
                        )
                        # Round 6/7: the rule comes from `actual_targets`
                        # -- re-derived from the real stored aliases on
                        # this transaction's own connection -- never from
                        # the caller's submitted list, so a tampered rule
                        # cannot reach a durable guard even if the
                        # mismatch check above were ever bypassed.
                        # Round 10, finding 1: the guard records the
                        # journal-authenticated effective rule, so
                        # selection, apply and replay all agree about
                        # what this command authorized.
                        effective = effective_rule_by_identity.get(
                            (
                                t.project_id,
                                t.application_id,
                                t.log_id,
                                t.retirement_key_id,
                                t.retirement_hmac,
                            ),
                            RetirementMatchRule.EXACT,
                        )
                        existing = guard_rows.get(guard_key)
                        guard_rows[guard_key] = (
                            RetirementMatchRule.COMPATIBILITY.value
                            if RetirementMatchRule.COMPATIBILITY.value
                            in (existing, effective.value)
                            else effective.value
                        )
                    await conn.execute(
                        build_guard_upsert(
                            [
                                {
                                    "tenant_id": key[0],
                                    "project_id": key[1],
                                    "application_id": key[2],
                                    "key_id": key[3],
                                    "retirement_hmac": key[4],
                                    "retired_at": now,
                                    "match_rule": rule,
                                }
                                for key, rule in guard_rows.items()
                            ]
                        )
                    )

                    log_ids = {t.log_id for t in targets}
                    new_status = "DELETED" if reason == "DELETE" else "EXPIRED"
                    result = await conn.execute(
                        update(normalized_logs)
                        .where(
                            normalized_logs.c.tenant_id == tenant_id,
                            normalized_logs.c.log_id.in_(log_ids),
                            normalized_logs.c.body_status.notin_(["DELETED", "EXPIRED"]),
                        )
                        .values(body_status=new_status)
                    )
                    tombstoned = result.rowcount

                    # Independent review finding 6: local apply must
                    # also update `log_content` (the original version
                    # only ever touched `normalized_logs`), and clear
                    # the deferred-encryption columns -- a real
                    # content-clearing operation, not merely a status
                    # flip, so once encryption IS wired this does not
                    # leave ciphertext behind a DELETED/EXPIRED record.
                    await conn.execute(
                        update(log_content)
                        .where(
                            log_content.c.tenant_id == tenant_id,
                            log_content.c.log_id.in_(log_ids),
                            log_content.c.body_status.notin_(["DELETED", "EXPIRED"]),
                        )
                        .values(
                            body_status=new_status,
                            key_id=None,
                            payload_version=None,
                            nonce=None,
                            ciphertext=None,
                        )
                    )

                    # Finding 6's own "promised log-ID tombstone": a
                    # durable, log_id-keyed record of retirement,
                    # distinct from `log_retired_identities`'
                    # content-hmac-keyed identity.
                    await conn.execute(
                        pg_insert(log_retirement_tombstones)
                        .values(
                            [
                                {
                                    "log_id": log_id,
                                    "tenant_id": tenant_id,
                                    "reason": reason,
                                    "retired_at": now,
                                }
                                for log_id in log_ids
                            ]
                        )
                        .on_conflict_do_nothing(index_elements=["log_id"])
                    )
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise StorageUnavailableError(
                f"could not apply log retirements for tenant {tenant_id!r}: {exc}"
            ) from exc

        try:
            # Independent review finding 2: attempted unconditionally
            # (fresh apply OR replay), so an acknowledgment failure
            # after a successful local apply is retried on the next
            # call rather than permanently lost -- `reopen`'s own
            # reconciliation check depends on this actually landing.
            await self._authority_client.acknowledge_log_retirement_applied(tenant_id, command_id)
        except LifecycleUnavailableError as exc:
            raise StorageUnavailableError(
                f"log retirements were applied locally for tenant {tenant_id!r} but could "
                f"not be acknowledged to the authority: {exc}"
            ) from exc
        return tombstoned

    async def list_distinct_retirement_keys_for_tenant(self, tenant_id: str) -> frozenset[str]:
        """ADR-025 Phase 3 Slice B, independent review (2026-11-25,
        finding 3): every `retirement_key_id` this tenant's LIVE data
        references on this candidate -- `normalized_logs.retirement_key_id`
        (every row's own active key, journaled or not) UNION
        `log_retirement_identity_aliases.key_id` (every key a record was
        EVER computed under, including past-rotated ones). The candidate
        reconciliation runner checks every one of these against the
        authority's key registry, not merely the keys referenced by
        journaled retirement targets -- "an enrolled tenant with logs
        and no retirement journal" must not pass key provenance checks
        merely because nothing was ever retired for it."""
        try:
            async with self._engine.connect() as conn:
                active_keys = (
                    await conn.execute(
                        select(normalized_logs.c.retirement_key_id)
                        .where(normalized_logs.c.tenant_id == tenant_id)
                        .distinct()
                    )
                ).all()
                alias_keys = (
                    await conn.execute(
                        select(log_retirement_identity_aliases.c.key_id)
                        .where(log_retirement_identity_aliases.c.tenant_id == tenant_id)
                        .distinct()
                    )
                ).all()
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise StorageUnavailableError(
                f"could not list retirement keys for tenant {tenant_id!r}: {exc}"
            ) from exc
        return frozenset(row.retirement_key_id for row in active_keys) | frozenset(
            row.key_id for row in alias_keys
        )

    async def list_distinct_retired_identity_key_ids_for_tenant(
        self, tenant_id: str
    ) -> frozenset[str]:
        """ADR-025 Phase 3 Slice B, independent review follow-up
        (2026-11-25, High): a key referenced only by an already-applied
        retirement -- never by a currently-live row or alias, since the
        replay that applied it already cleared/removed those -- must
        still be checked on a RESUMED run. `log_retired_identities` is
        the permanent guard this runner itself installs for every
        applied retirement, present or absent locally at the time it
        was applied (`install_retirement_guard_for_candidate` always
        writes one); its own `key_id` column is therefore a complete,
        candidate-local record of every key ANY applied retirement for
        this tenant has ever used, regardless of checkpoint position."""
        try:
            async with self._engine.connect() as conn:
                rows = (
                    await conn.execute(
                        select(log_retired_identities.c.key_id)
                        .where(log_retired_identities.c.tenant_id == tenant_id)
                        .distinct()
                    )
                ).all()
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise StorageUnavailableError(
                f"could not list retired-identity guard keys for tenant {tenant_id!r}: {exc}"
            ) from exc
        return frozenset(row.key_id for row in rows)

    async def candidate_identity_matches(
        self,
        tenant_id: str,
        *,
        project_id: str,
        application_id: str,
        retirement_key_id: str,
        retirement_hmac: str,
        match_rule: RetirementMatchRule,
    ) -> bool:
        """Would a retirement of this identity, under this rule, reach any
        row on this candidate?

        Independent review (2026-11-28, round 10, findings 2/3): a
        journaled decision the live database has NOT confirmed applying
        must not mutate this candidate -- but an unverified decision that
        matches nothing here is harmless and must not stall the restore
        either (the reviewer's own probe requires a later, genuinely
        applied command to replay despite an earlier unverified gap). So
        the runner asks this question first and blocks only when the
        answer is yes.

        Matching follows the rule exactly as replay would: `EXACT` sees
        own-identity rows only, `COMPATIBILITY` sees any
        representation."""
        conditions = [
            log_retirement_identity_aliases.c.tenant_id == tenant_id,
            log_retirement_identity_aliases.c.project_id == project_id,
            log_retirement_identity_aliases.c.application_id == application_id,
            log_retirement_identity_aliases.c.key_id == retirement_key_id,
            log_retirement_identity_aliases.c.retirement_hmac == retirement_hmac,
        ]
        if match_rule is RetirementMatchRule.EXACT:
            conditions.append(
                log_retirement_identity_aliases.c.representation.in_(
                    OWN_IDENTITY_REPRESENTATION_VALUES
                )
            )
        try:
            async with self._engine.connect() as conn:
                found = (
                    await conn.execute(
                        select(log_retirement_identity_aliases.c.log_id).where(*conditions).limit(1)
                    )
                ).first()
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise StorageUnavailableError(
                f"could not check candidate identity matches for tenant {tenant_id!r}: {exc}"
            ) from exc
        return found is not None

    async def install_retirement_guard_for_candidate(
        self,
        tenant_id: str,
        *,
        log_id: str,
        project_id: str,
        application_id: str,
        retirement_key_id: str,
        retirement_hmac: str,
        reason: str,
        match_rule: RetirementMatchRule = RetirementMatchRule.EXACT,
        attempt_id: str,
        candidate_incarnation_id: str,
        revision: int,
        command_revisions: tuple[int, int],
    ) -> CandidateGuardOutcome:
        """ADR-025 Phase 3 Slice B, candidate reconciliation runner:
        installs a permanent retirement guard for ONE authority-journaled
        identity against THIS store's own database -- used when this
        store is wired to an isolated RESTORE CANDIDATE, never the live
        telemetry database. Unlike `apply_log_retirements` (which
        requires an exact match between a submitted manifest and the
        live alias closure, authenticated against a durable authority
        receipt and the live `FENCED` precondition), this method has
        NEITHER requirement: the authority's own exported
        `retirement_event` row already IS the verified source of truth
        (`docs/ADR025_SLICE_B_PLAN.md`: "never trust a local command
        ledger copied from the source backup to skip replay"), and a
        restore candidate has no `FENCED` concept of its own at all.

        Always installs the `log_retired_identities` guard row for this
        EXACT identity, whether or not any matching record currently
        exists in this candidate's own data -- "a journaled record
        absent from an older backup is legitimate; still install its
        permanent identity guard" (`log-lifecycle-control.md`). THEN, if
        one or more local `log_id`s already share this identity (found
        via `log_retirement_identity_aliases`, not via any marker copied
        in from the backup), expands the SAME fixed-point alias-closure
        algorithm `apply_log_retirements` uses (`_resolve_alias_closure`,
        seeded here from the MATCHED local log_ids rather than a
        caller-supplied root set) and tombstones every record found --
        the candidate-scoped analogue of "find duplicate copies through
        aliases." Returns the number of local rows actually tombstoned
        (`0` if no local copy existed for this identity).

        Independent review (2026-11-25, finding 4): `log_id` -- the
        journal's OWN scoped identity for this record -- is what
        distinguishes a genuinely absent record from an EXISTING one
        with an incomplete alias inventory. If a `normalized_logs` row
        with this exact `log_id` exists on this candidate but has NO
        `log_retirement_identity_aliases` row for its own journaled
        identity, that is never treated as "absent" -- raises
        `storage.errors.CandidateAliasInventoryIncompleteError` instead
        of silently leaving that live record untouched while replay
        advances past it.

        Idempotent by construction -- every write is `ON CONFLICT DO
        NOTHING` or an update to an already-matching value, so calling
        this twice for the same identity is harmless. The candidate
        reconciliation runner relies on exactly this to resume safely
        after a crash without needing its own ledger table here."""
        if reason not in ("DELETE", "EXPIRE"):
            raise ValueError(f"reason must be DELETE or EXPIRE, got {reason!r}")
        now = datetime.now(timezone.utc)
        tombstoned = 0
        try:
            async with self._engine.begin() as conn:
                # Round 7, finding 1: ownership is asserted INSIDE this
                # transaction, so it cannot change before the write.
                await self._assert_candidate_attempt(conn, attempt_id)
                candidate_guard_insert = pg_insert(log_retired_identities)
                await conn.execute(
                    candidate_guard_insert.values(
                        tenant_id=tenant_id,
                        project_id=project_id,
                        application_id=application_id,
                        key_id=retirement_key_id,
                        retirement_hmac=retirement_hmac,
                        retired_at=now,
                        match_rule=match_rule.value,
                    ).on_conflict_do_update(
                        index_elements=[
                            "tenant_id",
                            "project_id",
                            "application_id",
                            "key_id",
                            "retirement_hmac",
                        ],
                        # Round 7, finding 4: preserve the union, never
                        # discard the incoming rule. A resumed replay
                        # applies the same events again in whatever
                        # order; the durable result must not depend on
                        # which one landed first.
                        set_={
                            "match_rule": guard_match_rule_union(candidate_guard_insert.excluded)
                        },
                    )
                )
                existing_row = (
                    await conn.execute(
                        select(normalized_logs.c.log_id).where(
                            normalized_logs.c.tenant_id == tenant_id,
                            normalized_logs.c.log_id == log_id,
                        )
                    )
                ).first()
                # Consolidated finding 6: the existence check must
                # demand the representation the RULE needs, because the
                # match below does. An EXACT event satisfied by a
                # match-only alias passed this check, then matched
                # nothing, left the row live, and advanced the
                # checkpoint -- the check and the match were asking
                # different questions (model Definition C).
                own_alias_conditions = [
                    log_retirement_identity_aliases.c.tenant_id == tenant_id,
                    log_retirement_identity_aliases.c.log_id == log_id,
                    log_retirement_identity_aliases.c.project_id == project_id,
                    log_retirement_identity_aliases.c.application_id == application_id,
                    log_retirement_identity_aliases.c.key_id == retirement_key_id,
                    log_retirement_identity_aliases.c.retirement_hmac == retirement_hmac,
                ]
                if match_rule is RetirementMatchRule.EXACT:
                    own_alias_conditions.append(
                        log_retirement_identity_aliases.c.representation.in_(
                            OWN_IDENTITY_REPRESENTATION_VALUES
                        )
                    )
                own_alias_row = (
                    await conn.execute(
                        select(log_retirement_identity_aliases.c.log_id).where(
                            *own_alias_conditions
                        )
                    )
                ).first()
                if existing_row is not None and own_alias_row is None:
                    raise CandidateAliasInventoryIncompleteError(
                        f"log {log_id!r} for tenant {tenant_id!r} exists on this candidate "
                        "but has no alias row for its own journaled identity -- cannot "
                        "distinguish this from a genuinely different identity"
                    )
                seed_rows = (
                    await conn.execute(
                        select(log_retirement_identity_aliases.c.log_id).where(
                            log_retirement_identity_aliases.c.tenant_id == tenant_id,
                            log_retirement_identity_aliases.c.project_id == project_id,
                            log_retirement_identity_aliases.c.application_id == application_id,
                            log_retirement_identity_aliases.c.key_id == retirement_key_id,
                            log_retirement_identity_aliases.c.retirement_hmac == retirement_hmac,
                            # Round 5 finding 1 restricted roots to
                            # own-identity rows, so an EXACT retirement
                            # could not be widened by discovering
                            # someone else's compatibility alias.
                            #
                            # Round 6 finding 2: that is right for an
                            # EXACT retirement and WRONG for a verified
                            # pre-rollout one. When the original record
                            # is absent from the backup, the modern
                            # duplicate's compatibility alias is the
                            # ONLY thing that entry can match -- so a
                            # legacy deletion found nothing and
                            # tombstoned nothing, leaving the duplicate
                            # merely REDACTED by the general
                            # restored-content rule. The journal entry's
                            # own rule decides, which is why it had to
                            # become journaled data.
                            *(
                                ()
                                if match_rule is RetirementMatchRule.COMPATIBILITY
                                else (
                                    log_retirement_identity_aliases.c.representation.in_(
                                        OWN_IDENTITY_REPRESENTATION_VALUES
                                    ),
                                )
                            ),
                        )
                    )
                ).all()
                if seed_rows:
                    # Independent review (2026-11-28, round 7, finding 4,
                    # High): this used to expand the matched set through
                    # `_resolve_alias_closure`, whose bridging decision is
                    # made PER ALIAS ROW. An EXACT event that happened to
                    # match a pre-rollout own-identity row therefore
                    # bridged off that row and tombstoned an unrelated
                    # structured record -- the event's own rule was
                    # carried into root selection but then ignored by
                    # traversal. "Carry the event's rule through
                    # traversal."
                    #
                    # It is carried by not traversing at all, which is
                    # the honest answer for a REPLAY rather than a
                    # shortcut. `retire_log_records` journals one event
                    # per `(log_id, key_id, hmac)` target, and those
                    # targets are themselves the full alias closure
                    # computed once on the live database under the
                    # authority's fence. The journal already IS the
                    # closure; re-deriving one here re-computes it from
                    # the BACKUP's aliases, which is a different dataset
                    # and exactly how the widening happened.
                    #
                    # What the event's rule still governs is which
                    # records hold the journaled identity (the widened
                    # root selection above), which is what lets a
                    # pre-rollout deletion reach a modern duplicate whose
                    # original row is absent from the backup (round 6,
                    # finding 2) -- without authorizing anything beyond
                    # the identity the authority actually decided on.
                    log_ids = {row.log_id for row in seed_rows}
                    new_status = "DELETED" if reason == "DELETE" else "EXPIRED"
                    result = await conn.execute(
                        update(normalized_logs)
                        .where(
                            normalized_logs.c.tenant_id == tenant_id,
                            normalized_logs.c.log_id.in_(log_ids),
                            normalized_logs.c.body_status.notin_(["DELETED", "EXPIRED"]),
                        )
                        .values(body_status=new_status)
                    )
                    tombstoned = result.rowcount
                    await conn.execute(
                        update(log_content)
                        .where(
                            log_content.c.tenant_id == tenant_id,
                            log_content.c.log_id.in_(log_ids),
                            log_content.c.body_status.notin_(["DELETED", "EXPIRED"]),
                        )
                        .values(
                            body_status=new_status,
                            key_id=None,
                            payload_version=None,
                            nonce=None,
                            ciphertext=None,
                        )
                    )
                    await conn.execute(
                        pg_insert(log_retirement_tombstones)
                        .values(
                            [
                                {
                                    "log_id": log_id,
                                    "tenant_id": tenant_id,
                                    "reason": reason,
                                    "retired_at": now,
                                }
                                for log_id in log_ids
                            ]
                        )
                        .on_conflict_do_nothing(index_elements=["log_id"])
                    )
                # Finding 1: record THIS revision as replayed, in the
                # same transaction as the guard above, and decide
                # command completeness from the durable record -- never
                # from the runner's own position in the page.
                await conn.execute(
                    pg_insert(candidate_replayed_revision)
                    .values(
                        candidate_incarnation_id=candidate_incarnation_id,
                        tenant_id=tenant_id,
                        revision=revision,
                        replayed_at=now,
                    )
                    .on_conflict_do_nothing(
                        index_elements=["candidate_incarnation_id", "tenant_id", "revision"]
                    )
                )
                command_start, command_end = command_revisions
                replayed_in_command = (
                    await conn.execute(
                        select(func.count())
                        .select_from(candidate_replayed_revision)
                        .where(
                            candidate_replayed_revision.c.candidate_incarnation_id
                            == candidate_incarnation_id,
                            candidate_replayed_revision.c.tenant_id == tenant_id,
                            candidate_replayed_revision.c.revision >= command_start,
                            candidate_replayed_revision.c.revision <= command_end,
                        )
                    )
                ).scalar_one()
                command_complete = replayed_in_command >= (command_end - command_start + 1)
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise StorageUnavailableError(
                f"could not install retirement guard for tenant {tenant_id!r}, identity "
                f"(project={project_id!r}, application={application_id!r}, "
                f"key={retirement_key_id!r}): {exc}"
            ) from exc
        return CandidateGuardOutcome(tombstoned=tombstoned, command_complete=command_complete)

    async def claim_candidate_reconciliation_attempt(
        self,
        *,
        candidate_incarnation_id: str,
        session_id: str,
        attempt_id: str,
        attempt_seq: int,
    ) -> None:
        """Claim this candidate database for one reconciliation attempt.

        Independent review (2026-11-28): round 7 finding 1 introduced
        this claim; round 8 findings 1 and 4 fixed two holes in it, both
        inside this single transaction.

        **Ordering (finding 1, High).** The claim only wins if it
        strictly ADVANCES the authority-issued `attempt_seq`. Previously
        it was an unconditional upsert, so a runner that registered first
        and claimed late overwrote a newer runner's claim and regained
        write access to a database that had already been reconciled and
        promoted -- then cleared a freshly ingested body's ciphertext. A
        late claim from an older attempt is now a no-op, and this method
        raises rather than letting that runner continue believing it owns
        the database.

        **Provisioned identity (finding 4).** `candidate_identity` is
        verified HERE, in the transaction that writes the claim, so an
        unprovisioned or differently-provisioned database is never
        written to at all. Previously identity was checked after this
        row had already been committed, which left an attempt row on a
        database that was never this session's candidate."""
        try:
            async with self._engine.begin() as conn:
                identity = (
                    await conn.execute(
                        select(
                            candidate_identity.c.restore_session_id,
                            candidate_identity.c.candidate_incarnation_id,
                        )
                    )
                ).first()
                if (
                    identity is None
                    or identity.restore_session_id != session_id
                    or identity.candidate_incarnation_id != candidate_incarnation_id
                ):
                    raise CandidateIdentityUnverifiedError(
                        "this database has no candidate_identity row matching restore session "
                        f"{session_id!r} and candidate incarnation "
                        f"{candidate_incarnation_id!r} -- refusing to claim it, and writing "
                        "nothing to it"
                    )
                claimed = (
                    await conn.execute(
                        pg_insert(candidate_reconciliation_attempt)
                        .values(
                            candidate_incarnation_id=candidate_incarnation_id,
                            session_id=session_id,
                            attempt_id=attempt_id,
                            attempt_seq=attempt_seq,
                            claimed_at=datetime.now(timezone.utc),
                        )
                        .on_conflict_do_update(
                            index_elements=["candidate_incarnation_id"],
                            set_={
                                "session_id": session_id,
                                "attempt_id": attempt_id,
                                "attempt_seq": attempt_seq,
                                "claimed_at": datetime.now(timezone.utc),
                            },
                            # The ordering guard. A claim that does not
                            # advance the sequence updates nothing.
                            where=candidate_reconciliation_attempt.c.attempt_seq < attempt_seq,
                        )
                        .returning(candidate_reconciliation_attempt.c.attempt_id)
                    )
                ).first()
                if claimed is None or claimed.attempt_id != attempt_id:
                    raise CandidateAttemptSupersededError(
                        f"reconciliation attempt {attempt_id!r} (ordering {attempt_seq}) cannot "
                        "claim this candidate: a newer attempt already holds it. This attempt "
                        "must not proceed -- the newer one may already have reconciled and "
                        "promoted this database."
                    )
        except (CandidateIdentityUnverifiedError, CandidateAttemptSupersededError):
            raise
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise StorageUnavailableError(
                f"could not claim this candidate for reconciliation attempt {attempt_id!r}: {exc}"
            ) from exc

    async def advance_candidate_restore_progress(
        self,
        *,
        candidate_incarnation_id: str,
        tenant_id: str,
        revision: int,
        attempt_id: str,
    ) -> None:
        """Advance one tenant's candidate-local replay checkpoint, fenced
        and monotonic.

        Independent review (2026-11-28, round 8, finding 2, High). This
        checkpoint was previously written straight from the runner, the
        one candidate mutation that did not pass through this store -- so
        it had no attempt fence, and an older runner rewound a promoted
        candidate's checkpoint from revision 2 back to 1. A rewound
        checkpoint makes a future resume replay events that were already
        applied, against a database that is now live.

        Two independent guards, in one transaction:
        - the attempt fence, so a superseded runner cannot write at all;
        - `WHERE last_committed_revision < revision`, so a checkpoint
          never moves backwards even for a legitimately-ordered retry.
        """
        try:
            async with self._engine.begin() as conn:
                await self._assert_candidate_attempt(conn, attempt_id)
                await conn.execute(
                    pg_insert(candidate_restore_progress)
                    .values(
                        candidate_incarnation_id=candidate_incarnation_id,
                        tenant_id=tenant_id,
                        last_committed_revision=revision,
                    )
                    .on_conflict_do_update(
                        index_elements=["candidate_incarnation_id", "tenant_id"],
                        set_={"last_committed_revision": revision},
                        where=candidate_restore_progress.c.last_committed_revision < revision,
                    )
                )
        except CandidateAttemptSupersededError:
            raise
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise StorageUnavailableError(
                f"could not advance the candidate restore checkpoint for tenant "
                f"{tenant_id!r}: {exc}"
            ) from exc

    async def _assert_candidate_attempt(self, conn: AsyncConnection, attempt_id: str) -> None:
        """Abort unless THIS runner still owns the candidate.

        Executed inside the caller's own transaction, which is the whole
        point (round 7, finding 1): an authority lookup before a write
        leaves a window in which ownership can change, and the write is
        what happens in that window. Reading the claim in the same
        transaction as the mutation closes it.

        A missing row is also a failure, not a pass -- an unclaimed
        candidate means either this runner never claimed it (a
        programming error) or someone cleared the fence, and neither is
        a licence to mutate restored data."""
        claimed = (
            await conn.execute(
                select(candidate_reconciliation_attempt.c.attempt_id).with_for_update()
            )
        ).first()
        if claimed is None or claimed.attempt_id != attempt_id:
            raise CandidateAttemptSupersededError(
                f"reconciliation attempt {attempt_id!r} no longer owns this candidate "
                "database -- a newer attempt has claimed it, and may already have "
                "reconciled and promoted it. Refusing to mutate restored data."
            )

    async def purge_candidate_tenant_footprint(self, tenant_id: str, *, attempt_id: str) -> None:
        """ADR-025 Phase 3 Slice B, candidate reconciliation runner: for
        a tenant the authority reports as `RETIRED`, purges that
        tenant's FULL ADR-025 candidate footprint -- every table in
        `ADR025_TENANT_SCOPED_TABLES`, independent review (2026-11-25,
        finding 5)'s "one explicit ADR-025 footprint inventory," not a
        hand-picked subset -- before this candidate is ever allowed to
        serve. The authority's own denial marker (`tenant_state=RETIRED`)
        is what's preserved; nothing tenant-specific needs preserving
        locally on the candidate. Only ever called when this store is
        wired to an isolated restore candidate, never the live telemetry
        database."""
        try:
            async with self._engine.begin() as conn:
                # Round 7, finding 1: ownership is asserted INSIDE this
                # transaction, so it cannot change before the write.
                await self._assert_candidate_attempt(conn, attempt_id)
                for table in ADR025_TENANT_SCOPED_TABLES:
                    await conn.execute(delete(table).where(table.c.tenant_id == tenant_id))
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise StorageUnavailableError(
                f"could not purge candidate footprint for retired tenant {tenant_id!r}: {exc}"
            ) from exc

    async def verify_candidate_tenant_footprint_empty(self, tenant_id: str) -> bool:
        """ADR-025 Phase 3 Slice B, independent review (2026-11-25,
        finding 5): "verify that footprint is empty before acknowledging
        completion" -- checked across the SAME `ADR025_TENANT_SCOPED_TABLES`
        list `purge_candidate_tenant_footprint` just deleted from. The
        candidate reconciliation runner calls this immediately after a
        purge and refuses to report `PURGED` if anything remains,
        instead of trusting the delete calls alone to have succeeded."""
        try:
            async with self._engine.connect() as conn:
                for table in ADR025_TENANT_SCOPED_TABLES:
                    row = (
                        await conn.execute(
                            select(table.c.tenant_id).where(table.c.tenant_id == tenant_id).limit(1)
                        )
                    ).first()
                    if row is not None:
                        return False
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise StorageUnavailableError(
                f"could not verify candidate footprint for tenant {tenant_id!r}: {exc}"
            ) from exc
        return True

    async def purge_tenant_footprint(self, tenant_id: str) -> None:
        """ADR-025 Phase 3 Slice C: the LIVE-telemetry analog of
        `purge_candidate_tenant_footprint` above -- same table list
        (`ADR025_TENANT_SCOPED_TABLES`, "Slice C's own future
        tenant-offboarding workflow is expected to reuse this exact
        list"), same unconditional per-table `DELETE`, but against
        THIS store's own live database rather than an isolated restore
        candidate. Deliberately a separate, clearly-named method rather
        than reusing the candidate one directly under its own name --
        that method's docstring explicitly promises it is "only ever
        called when wired to an isolated restore candidate, never the
        live telemetry database," and this call site is exactly that
        exception. Never called directly by a route -- see
        `offboard_purge_tenant`, which authenticates against the
        authority FIRST."""
        try:
            async with self._engine.begin() as conn:
                for table in ADR025_TENANT_SCOPED_TABLES:
                    await conn.execute(delete(table).where(table.c.tenant_id == tenant_id))
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise StorageUnavailableError(
                f"could not purge live footprint for offboarded tenant {tenant_id!r}: {exc}"
            ) from exc

    async def verify_tenant_footprint_empty(self, tenant_id: str) -> bool:
        """The LIVE-telemetry analog of `verify_candidate_tenant_footprint_empty`
        above -- identical check, same table list, against this store's
        own live database."""
        try:
            async with self._engine.connect() as conn:
                for table in ADR025_TENANT_SCOPED_TABLES:
                    row = (
                        await conn.execute(
                            select(table.c.tenant_id).where(table.c.tenant_id == tenant_id).limit(1)
                        )
                    ).first()
                    if row is not None:
                        return False
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise StorageUnavailableError(
                f"could not verify live footprint for offboarded tenant {tenant_id!r}: {exc}"
            ) from exc
        return True

    async def offboard_purge_tenant(
        self, tenant_id: str, command_id: str, *, operator_fingerprint: str
    ) -> TenantOffboardingReceipt:
        """ADR-025 Phase 3 Slice C, step 3 of `docs/log-lifecycle-control.md`'s
        own offboarding workflow: purges this tenant's full live
        ADR-025 footprint and durably records `LIVE_PURGED` with the
        authority -- the component-boundary analog of
        `apply_log_retirements`'s own "authenticate against the
        authority before mutating anything" discipline.

        Order, each step a precondition for the next: (1) verify
        `(tenant_id, command_id)` already has a `DECISION_DURABLE` (or
        already `LIVE_PURGED`) `TENANT_OFFBOARD` decision -- raises
        `TenantOffboardingNotJournaledError` otherwise, never purging on
        an unauthenticated claim. Independent review (2026-11-26, Slice
        C follow-up finding 2): if this decision is ALREADY `LIVE_PURGED`,
        return the saved receipt here and stop -- a retry of a completed
        purge never re-touches telemetry and never requires the
        ORIGINAL fence still hold, since the deployment may have validly
        reopened (and advanced generation) once the purge was durably
        acknowledged. Steps (2)-(6) below apply only to a still-pending
        (`DECISION_DURABLE`) purge, which DOES still require its bound
        fence be current (step 3); (2)
        independent review (2026-11-26, finding 1): verify THIS
        store's own LOCAL `database_incarnation` marker matches the
        decision's bound `deployment_id`/`database_incarnation_id` --
        raises `TenantOffboardingIdentityMismatchError` otherwise,
        never purging a database the decision was not actually made
        against ("an empty database from another deployment
        acknowledged the purge while the source still contained the
        tenant's log"); (3) independent review (2026-11-26, finding
        2): re-verify, fresh, that the bound deployment is CURRENTLY
        `FENCED` at the bound `deployment_generation` -- raises
        `TenantOffboardingNotFencedError` otherwise ("require the
        matching maintenance fence when executing it"); (4) purge; (5)
        verify empty -- raises `TenantOffboardingPurgeIncompleteError`
        if anything remains, rather than acknowledging an unverified
        claim; (6) acknowledge to the authority (passing the SAME
        incarnation/generation binding just verified, which the
        authority independently re-checks against its own stored
        decision before recording completion), which durably records
        `LIVE_PURGED`.

        Idempotent and safely retryable end to end: a retry after a
        crash re-verifies (now already `LIVE_PURGED` if the authority
        ack from a prior attempt actually landed), re-purges (a no-op
        once empty), and re-acknowledges (a no-op once already
        `LIVE_PURGED`)."""
        if self._authority_client is None:
            raise TenantOffboardingNotJournaledError(
                "no authority_client is configured on this store -- cannot verify the "
                "LogLifecycleAuthority's own offboarding decision before purging local state"
            )
        try:
            receipt = await self._authority_client.get_tenant_offboarding_receipt(
                tenant_id=tenant_id, command_id=command_id
            )
        except LifecycleUnavailableError as exc:
            raise StorageUnavailableError(
                f"could not verify the offboarding decision for tenant {tenant_id!r}, "
                f"command {command_id!r}: {exc}"
            ) from exc
        if receipt is None or receipt.state not in ("DECISION_DURABLE", "LIVE_PURGED"):
            raise TenantOffboardingNotJournaledError(
                f"command {command_id!r} for tenant {tenant_id!r} was never durably "
                "journaled as a TENANT_OFFBOARD decision by the LogLifecycleAuthority -- "
                "refusing to purge local state"
            )
        if receipt.state == "LIVE_PURGED":
            # Independent review (2026-11-26, Slice C follow-up finding
            # 2): a retry of an ALREADY-completed purge must not require
            # the original fence still hold -- the deployment may have
            # legitimately reopened (and advanced generation) since this
            # tenant's purge was acknowledged, which is exactly what
            # `reopen()`'s own PENDING_TENANT_OFFBOARD_PURGE block exists
            # to allow once LIVE_PURGED is durable. The decision/command
            # is already authorized and verified above; nothing here
            # touches telemetry again -- the saved receipt is returned
            # as-is, matching every other command's own
            # replay-returns-the-original-decision discipline.
            return receipt

        local = await PostgresDatabaseIncarnationReader(self._engine).read_local_incarnation()
        if (
            local is None
            or local.incarnation_id != receipt.database_incarnation_id
            or local.deployment_id != receipt.deployment_id
        ):
            raise TenantOffboardingIdentityMismatchError(
                f"this database's own incarnation marker does not match the offboarding "
                f"decision's bound identity for tenant {tenant_id!r} (expected deployment "
                f"{receipt.deployment_id!r}, incarnation {receipt.database_incarnation_id!r}) "
                "-- refusing to purge a database this decision was not made against"
            )

        try:
            deployment_snapshot = await self._authority_client.current_deployment_state(
                receipt.deployment_id
            )
        except LifecycleStateError as exc:
            raise TenantOffboardingNotFencedError(
                f"deployment {receipt.deployment_id!r} is not registered: {exc}"
            ) from exc
        except LifecycleUnavailableError as exc:
            raise StorageUnavailableError(
                f"could not verify fencing state for deployment {receipt.deployment_id!r}: {exc}"
            ) from exc
        if (
            deployment_snapshot.state != "FENCED"
            or deployment_snapshot.generation != receipt.deployment_generation
        ):
            raise TenantOffboardingNotFencedError(
                f"deployment {receipt.deployment_id!r} is {deployment_snapshot.state!r} at "
                f"generation {deployment_snapshot.generation}, not FENCED at the bound "
                f"generation {receipt.deployment_generation} -- destructive local mutation "
                "requires the current maintenance fence"
            )

        await self.purge_tenant_footprint(tenant_id)
        if not await self.verify_tenant_footprint_empty(tenant_id):
            raise TenantOffboardingPurgeIncompleteError(
                f"live footprint for tenant {tenant_id!r} is not empty after purge -- "
                "refusing to acknowledge LIVE_PURGED on an unverified claim"
            )

        try:
            return await self._authority_client.acknowledge_tenant_offboarding_purge(
                tenant_id,
                command_id,
                operator_fingerprint=operator_fingerprint,
                database_incarnation_id=local.incarnation_id,
                fenced_generation=receipt.deployment_generation,
            )
        except LifecycleUnavailableError as exc:
            raise StorageUnavailableError(
                f"live footprint for tenant {tenant_id!r} was purged and verified empty "
                f"but could not be acknowledged to the authority: {exc}"
            ) from exc

    async def list_distinct_adr025_tenant_ids(self) -> frozenset[str]:
        """ADR-025 Phase 3 Slice B, independent review (2026-11-25,
        finding 1): every tenant_id present ANYWHERE in this candidate's
        own ADR-025 footprint (`ADR025_TENANT_SCOPED_TABLES`), regardless
        of whether the authority's own tenant-state export ever mentioned
        it. The candidate reconciliation runner diffs this against the
        authority's known tenant set and blocks any tenant found here
        but absent there -- "a candidate containing only an unknown
        tenant" must never report success merely because the runner's
        own loop iterates the AUTHORITY's list and never looks at what
        the CANDIDATE itself actually contains."""
        try:
            async with self._engine.connect() as conn:
                combined = union(
                    *(select(table.c.tenant_id).distinct() for table in ADR025_TENANT_SCOPED_TABLES)
                )
                rows = (await conn.execute(combined)).all()
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise StorageUnavailableError(
                f"could not inventory candidate tenant ids: {exc}"
            ) from exc
        return frozenset(row.tenant_id for row in rows)

    async def degrade_candidate_present_content(self, tenant_id: str, *, attempt_id: str) -> int:
        """ADR-025 Phase 3 Slice B §5 (restored-content policy): the
        current platform-wide capture ceiling
        (`schemas.log_capture_policy.PLATFORM_CAPTURE_CEILING`,
        fixed at `REDACTED`) means no row may legitimately show
        `body_status='PRESENT'` right now -- a restored backup may
        predate this ceiling (or postdate a future one that later
        tightened again), so any PRESENT content found on a candidate
        must be degraded before this candidate may ever serve. "Old
        FULL/PRESENT content cannot become readable merely because it
        exists in a backup."

        Reuses `apply_log_retirements`'s own dual-table clear-content
        shape verbatim (`body_status` flipped on BOTH `normalized_logs`
        and `log_content`, deferred-encryption columns nulled on
        `log_content`) -- this is a direct, candidate-local policy
        correction, not a deletion decision, so unlike EXPIRE it is
        never journaled through the authority. Returns the number of
        rows degraded (idempotent: `0` on a re-run once nothing is left
        in `PRESENT`)."""
        try:
            async with self._engine.begin() as conn:
                # Round 7, finding 1: ownership is asserted INSIDE this
                # transaction, so it cannot change before the write.
                await self._assert_candidate_attempt(conn, attempt_id)
                present_rows = (
                    await conn.execute(
                        select(log_content.c.log_id).where(
                            log_content.c.tenant_id == tenant_id,
                            log_content.c.body_status == "PRESENT",
                        )
                    )
                ).all()
                log_ids = [row.log_id for row in present_rows]
                if not log_ids:
                    return 0
                await conn.execute(
                    update(normalized_logs)
                    .where(
                        normalized_logs.c.tenant_id == tenant_id,
                        normalized_logs.c.log_id.in_(log_ids),
                    )
                    .values(body_status="REDACTED")
                )
                result = await conn.execute(
                    update(log_content)
                    .where(
                        log_content.c.tenant_id == tenant_id,
                        log_content.c.log_id.in_(log_ids),
                    )
                    .values(
                        body_status="REDACTED",
                        key_id=None,
                        payload_version=None,
                        nonce=None,
                        ciphertext=None,
                    )
                )
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise StorageUnavailableError(
                f"could not degrade stale PRESENT content for tenant {tenant_id!r}: {exc}"
            ) from exc
        return result.rowcount

    async def read_log_content(
        self,
        tenant: TenantContext,
        *,
        log_id: str,
        actor_fingerprint: str,
        request_id: str,
        audit_retention_seconds: int,
    ) -> LogContentReadResult:
        """ADR-025 Phase 4 item 3: the authorized, audited single-record
        content read.

        Section 4's three independent conditions, every one checked on
        THIS request -- "A body reference is not authorization":

        1. **The distinct read grant.** `log_content_read_grant`, which
           no other grant in this platform implies.
        2. **Current content-capable capture policy.** Evaluated against
           what this process currently has loaded, which is what makes a
           capture downgrade deny HISTORICAL bodies
           (`docs/ADR025_CAPTURE_PROFILE.md`, "Revocation and update
           timing": the CHECK is per-request, the GRANT VALUE is
           restart-effective config -- both named, neither called "live"
           on its own).
        3. **Exact stored scope authorization.** Enforced as PREDICATES
           ON THE LOOKUP, never as a filter over its result, so an
           out-of-scope record is indistinguishable from an absent one
           and no caller can learn that another scope's record exists.

        Ordering is load-bearing and deliberate:

        - **Expiry is decided before decryption** (Section 5: "Reads
          check expiry before decryption"). `now >= expires_at` resolves
          from the row's own metadata; the ciphertext is never touched.
        - **The audit row is committed BEFORE anything is released**
          (Section 5: "If audit persistence fails, release neither
          content nor body-derived matches/counts"). The outcome is fully
          determined first, then audited, then -- and only then -- the
          body is decrypted and returned. An audit write that fails
          raises `LogContentAuditUnavailableError` instead of returning,
          so there is no path where a body escapes an unaudited read.
          Over-auditing is the safe direction: a committed audit for a
          read whose response is later lost is correct, while the reverse
          is not.
        - Decryption happens LAST, after every authorization, state and
          expiry condition has already passed.

        Every outcome reached here is audited, including `NOT_FOUND` and
        every denial -- Section 5 requires auditing "authorized query
        execution, including zero-match searches", and a denial is
        precisely what an auditor most needs to see.
        """
        effective_capture = effective_log_content_capture_mode(
            requested=CaptureMode.FULL, tenant_grant=tenant.log_content_capture_grant
        )
        content_bearing = effective_capture not in (CaptureMode.NONE, CaptureMode.METADATA_ONLY)

        outcome = LogContentReadOutcome.RELEASED
        payload: EncryptedLogBody | None = None
        resolved_key: bytes | None = None
        row_project_id: str | None = None
        row_application_id: str | None = None

        if not tenant.log_content_read_grant:
            outcome = LogContentReadOutcome.DENIED_NO_READ_GRANT
        elif not content_bearing:
            outcome = LogContentReadOutcome.DENIED_CAPTURE_NOT_CONTENT_BEARING
        else:
            # Scope is part of the QUERY. `_content_scope_clauses` adds
            # the credential's own narrowing project/application
            # predicates, so a row outside them simply does not match.
            try:
                async with self._engine.connect() as conn:
                    row = (
                        await conn.execute(
                            select(
                                log_content.c.project_id,
                                log_content.c.application_id,
                                log_content.c.body_status,
                                log_content.c.expires_at,
                                log_content.c.key_id,
                                log_content.c.payload_version,
                                log_content.c.nonce,
                                log_content.c.ciphertext,
                            ).where(
                                log_content.c.log_id == log_id,
                                log_content.c.tenant_id == tenant.tenant_id,
                                *_content_scope_clauses(tenant),
                            )
                        )
                    ).first()
            except (SQLAlchemyError, OSError, PostgresError) as exc:
                raise StorageUnavailableError(
                    f"could not read log content for tenant {tenant.tenant_id!r}: {exc}"
                ) from exc

            if row is None:
                outcome = LogContentReadOutcome.NOT_FOUND
            else:
                row_project_id = row.project_id
                row_application_id = row.application_id
                if row.body_status != ContentAvailability.PRESENT.value:
                    outcome = LogContentReadOutcome.DENIED_NOT_AVAILABLE
                elif row.expires_at is not None and datetime.now(timezone.utc) >= row.expires_at:
                    # Before decryption, from metadata alone.
                    outcome = LogContentReadOutcome.DENIED_EXPIRED
                elif (
                    row.key_id is None
                    or row.payload_version is None
                    or row.nonce is None
                    or row.ciphertext is None
                ):
                    # A row claiming PRESENT without complete ciphertext
                    # metadata is unusable; never guessed at.
                    outcome = LogContentReadOutcome.DENIED_UNDECRYPTABLE
                elif self._content_keyring is None:
                    outcome = LogContentReadOutcome.DENIED_UNDECRYPTABLE
                else:
                    resolved_key = self._content_keyring.resolve(row.key_id)
                    if resolved_key is None:
                        outcome = LogContentReadOutcome.DENIED_UNDECRYPTABLE
                    else:
                        payload = EncryptedLogBody(
                            key_id=row.key_id,
                            payload_version=row.payload_version,
                            nonce=row.nonce,
                            ciphertext=row.ciphertext,
                        )

        audit_id = await self._record_log_content_access(
            tenant_id=tenant.tenant_id,
            project_id=tenant.project_id,
            application_id=tenant.application_id,
            actor_fingerprint=actor_fingerprint,
            request_id=request_id,
            operation=_LOG_ACCESS_OPERATION_READ,
            log_id=log_id,
            released_log_ids=None,
            outcome=outcome,
            audit_retention_seconds=audit_retention_seconds,
        )

        if payload is None or resolved_key is None:
            return LogContentReadResult(outcome=outcome, audit_id=audit_id)

        # Decryption is the LAST thing that happens, after the audit for
        # this exact outcome is already durable.
        try:
            body = decrypt_log_body(
                payload,
                tenant_id=tenant.tenant_id,
                project_id=row_project_id or "",
                application_id=row_application_id or "",
                log_id=log_id,
                key=resolved_key,
            )
        except LogContentDecryptionFailed:
            # The audit already recorded RELEASED, which is now wrong.
            # Correct it rather than leaving a false release on the
            # record: an auditor reading RELEASED must be able to trust
            # that a body actually left the server.
            await self._amend_log_content_access_outcome(
                audit_id, LogContentReadOutcome.DENIED_UNDECRYPTABLE
            )
            return LogContentReadResult(
                outcome=LogContentReadOutcome.DENIED_UNDECRYPTABLE, audit_id=audit_id
            )
        return LogContentReadResult(
            outcome=LogContentReadOutcome.RELEASED, body=body, audit_id=audit_id
        )

    async def read_log_ingestion_watermark(self, tenant_id: str) -> int:
        """This tenant's committed ingestion watermark -- see
        `TelemetryStore.read_log_ingestion_watermark` for why an unlocked
        read is safe by construction here, and why `0` is the right answer
        for a tenant that has never ingested a log."""
        try:
            async with self._engine.connect() as conn:
                value = (
                    await conn.execute(
                        select(log_ingestion_counters.c.committed_through_seq).where(
                            log_ingestion_counters.c.tenant_id == tenant_id
                        )
                    )
                ).scalar()
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise StorageUnavailableError(
                f"could not read the log ingestion watermark for tenant {tenant_id!r}: {exc}"
            ) from exc
        return int(value) if value is not None else 0

    def _search_eligibility_clauses(
        self,
        tenant: TenantContext,
        *,
        since: datetime,
        until: datetime,
        ingestion_high_water_mark: int,
        service_namespace: str | UnsetLogFilterType | None,
        service_name: str | UnsetLogFilterType | None,
        environment: str | UnsetLogFilterType | None,
        now: datetime,
    ) -> list[ColumnElement[bool]]:
        """Every condition that decides whether a record is ELIGIBLE to be
        decrypted and scanned, expressed as SQL predicates.

        All of it is in the query rather than applied to fetched rows,
        which is the same rule `read_log_content` follows and for stronger
        reasons here: a scan that fetched broadly and filtered afterwards
        would decrypt out-of-scope bodies into this process's memory
        before deciding it was not allowed to, and would make the scan
        counts it reports describe records the caller was never authorized
        to have scanned.

        Tenant and project/application scope are applied to BOTH tables,
        not just one. The write path keeps them identical
        (`commit_log_batch` derives both rows from the same resolved
        scope), so this is redundant today on purpose: `log_content`'s own
        columns are the scope the ciphertext is cryptographically bound to
        (`_associated_data`), while `normalized_logs`' are what the
        window/filter predicates run against, and a search must not be
        able to pair one record's metadata with another's body if the two
        ever diverged -- a restored backup is exactly the situation where
        that could happen.

        Availability and expiry are decided here too, so an expired,
        redacted, not-captured or deleted body is never a candidate for
        decryption at all (ADR-025 Section 5: "Reads check expiry before
        decryption"; Section 6: unavailable content must not be
        recoverable "through snippets or counts"). `expires_at IS NULL` is
        included because a `PRESENT` row written before retention was
        configured has no deadline -- not because a null deadline means
        "never expires" as policy, but because such a row's expiry is
        unknown and the capture path no longer produces one."""
        clauses = _log_tenant_scope_clauses(tenant)
        clauses.append(log_content.c.tenant_id == tenant.tenant_id)
        clauses.extend(_content_scope_clauses(tenant))
        clauses.append(normalized_logs.c.effective_event_time >= since)
        clauses.append(normalized_logs.c.effective_event_time < until)
        # The watermark fixed on page 1: a record committed after this
        # page sequence began is excluded from the whole sequence, rather
        # than silently appearing in, or reordering, a page the caller has
        # not seen yet (ADR-025 Section 6).
        clauses.append(normalized_logs.c.ingestion_seq <= ingestion_high_water_mark)
        for column, value in (
            (normalized_logs.c.service_namespace, service_namespace),
            (normalized_logs.c.service_name, service_name),
            (normalized_logs.c.environment, environment),
        ):
            if isinstance(value, UnsetLogFilterType):
                continue
            clauses.append(column.is_(None) if value is None else column == value)
        clauses.append(log_content.c.body_status == ContentAvailability.PRESENT.value)
        clauses.append(or_(log_content.c.expires_at.is_(None), log_content.c.expires_at > now))
        return clauses

    async def search_log_content(
        self,
        tenant: TenantContext,
        *,
        since: datetime,
        until: datetime,
        search_text: str,
        limit: int,
        ingestion_high_water_mark: int,
        actor_fingerprint: str,
        request_id: str,
        audit_retention_seconds: int,
        service_namespace: str | UnsetLogFilterType | None = UNSET_LOG_FILTER,
        service_name: str | UnsetLogFilterType | None = UNSET_LOG_FILTER,
        environment: str | UnsetLogFilterType | None = UNSET_LOG_FILTER,
        after: tuple[datetime, str] | None = None,
    ) -> LogContentSearchResult:
        """ADR-025 Phase 4 item 3 slice 2 -- see
        `TelemetryStore.search_log_content` for the contract.

        The order of operations is the whole design:

        1. **Authorization first, and it short-circuits.** A caller
           without the read grant, or whose current capture policy is not
           content-bearing, is denied and audited WITHOUT a single row
           being fetched or decrypted. Both denials are the same two
           conditions `read_log_content` checks, deliberately evaluated in
           the same order, so one surface can never be more permissive
           than the other.
        2. **Bounded, chunked keyset scan.** Eligible rows are fetched in
           small chunks in `(effective_event_time, log_id)` descending
           order and decrypted one at a time, so peak plaintext held is a
           chunk's worth rather than the whole budget. Each record's
           plaintext size is PREDICTED from its ciphertext length before
           decryption, so the byte budget is enforced before the plaintext
           exists rather than after the fact.
        3. **Audit, then release.** The audit row -- naming every released
           log id -- commits before this returns. Decryption happens
           earlier of necessity: a search cannot name what it released
           until it has matched it. Decryption into this process's memory
           is not release; the caller receives nothing unless the audit
           committed, because a failed audit raises instead of returning.

        Deliberately NOT one long-running statement holding a snapshot:
        the ingestion watermark already fixes the dataset against later
        arrivals, and ADR-025 Section 6 requires expiry, deletion and
        authorization to be RE-checked on continuation -- so a scan that
        froze its view of deletions across pages would be the wrong
        behavior, not a stronger one."""
        if not (1 <= limit <= LOG_SEARCH_MAX_PAGE_LIMIT):
            # Defense in depth: `query/api/app.py` validates this too, but
            # a direct caller of this port must be bounded as well (the
            # rule `delete_expired_log_batch_digests` already establishes).
            raise ValueError(
                f"limit={limit!r} is outside the allowed range [1, {LOG_SEARCH_MAX_PAGE_LIMIT}]"
            )
        if len(search_text) > LOG_SEARCH_MAX_TEXT_CHARACTERS:
            raise ValueError(
                f"search_text is {len(search_text)} characters, exceeding the "
                f"{LOG_SEARCH_MAX_TEXT_CHARACTERS}-character maximum"
            )

        effective_capture = effective_log_content_capture_mode(
            requested=CaptureMode.FULL, tenant_grant=tenant.log_content_capture_grant
        )
        content_bearing = effective_capture not in (CaptureMode.NONE, CaptureMode.METADATA_ONLY)
        if not tenant.log_content_read_grant:
            return await self._audited_search(
                tenant,
                outcome=LogContentSearchOutcome.DENIED_NO_READ_GRANT,
                actor_fingerprint=actor_fingerprint,
                request_id=request_id,
                audit_retention_seconds=audit_retention_seconds,
            )
        if not content_bearing:
            return await self._audited_search(
                tenant,
                outcome=LogContentSearchOutcome.DENIED_CAPTURE_NOT_CONTENT_BEARING,
                actor_fingerprint=actor_fingerprint,
                request_id=request_id,
                audit_retention_seconds=audit_retention_seconds,
            )

        matches: list[LogContentSearchMatch] = []
        scanned_record_count = 0
        scanned_byte_count = 0
        position = after
        exhausted = False
        stopped_early = False

        while not stopped_early:
            # `now` is re-read per chunk, not fixed for the whole scan: a
            # body that expires mid-scan must stop being eligible, not be
            # carried along by a stale instant.
            clauses = self._search_eligibility_clauses(
                tenant,
                since=since,
                until=until,
                ingestion_high_water_mark=ingestion_high_water_mark,
                service_namespace=service_namespace,
                service_name=service_name,
                environment=environment,
                now=datetime.now(timezone.utc),
            )
            if position is not None:
                position_time, position_log_id = position
                clauses.append(
                    tuple_(normalized_logs.c.effective_event_time, normalized_logs.c.log_id)
                    < tuple_(literal(position_time), literal(position_log_id))
                )
            stmt = (
                select(
                    normalized_logs.c.log_id,
                    normalized_logs.c.effective_event_time,
                    normalized_logs.c.service_namespace,
                    normalized_logs.c.service_name,
                    normalized_logs.c.environment,
                    normalized_logs.c.trace_id,
                    normalized_logs.c.span_id,
                    normalized_logs.c.severity,
                    # From `log_content`, not `normalized_logs`: these are
                    # the scope the ciphertext is bound to as AEAD
                    # associated data, so they are what decryption must be
                    # given and what the released item must report.
                    log_content.c.project_id,
                    log_content.c.application_id,
                    # Selected so expiry can be re-decided PER RECORD,
                    # immediately before that record is decrypted -- see
                    # the loop below. The chunk's own SQL predicate is
                    # not enough on its own.
                    log_content.c.expires_at,
                    log_content.c.key_id,
                    log_content.c.payload_version,
                    log_content.c.nonce,
                    log_content.c.ciphertext,
                )
                .select_from(
                    normalized_logs.join(
                        log_content, normalized_logs.c.log_id == log_content.c.log_id
                    )
                )
                .where(*clauses)
                .order_by(
                    normalized_logs.c.effective_event_time.desc(),
                    normalized_logs.c.log_id.desc(),
                )
                .limit(_LOG_SEARCH_SCAN_CHUNK)
            )
            try:
                async with self._engine.connect() as conn:
                    rows = (await conn.execute(stmt)).all()
            except (SQLAlchemyError, OSError, PostgresError) as exc:
                raise StorageUnavailableError(
                    f"could not search log content for tenant {tenant.tenant_id!r}: {exc}"
                ) from exc

            if not rows:
                exhausted = True
                break

            for row in rows:
                predicted_bytes = _predicted_plaintext_bytes(row.ciphertext)
                budget_spent = (
                    scanned_record_count >= LOG_SEARCH_MAX_SCANNED_RECORDS
                    or scanned_byte_count + predicted_bytes > LOG_SEARCH_MAX_SCANNED_BYTES
                )
                # `scanned_record_count` guards forward progress: a page
                # must always scan at least one record, or a single row
                # whose predicted size alone exceeded the byte budget
                # would make every continuation return the same empty,
                # non-exhausted page forever. Retained bodies are capped
                # at 64 KiB against a 32 MiB budget, so this cannot happen
                # today -- it is here so that it cannot start happening
                # from a limit change elsewhere.
                if budget_spent and scanned_record_count > 0:
                    stopped_early = True
                    break

                scanned_record_count += 1
                position = (row.effective_event_time, row.log_id)

                # ADR-025 Section 5: "Reads check expiry before
                # decryption" -- for EVERY record, immediately before
                # decrypting it, never once per chunk.
                #
                # Independent review (2026-11-29, blocker 1): the SQL
                # predicate above decides a whole chunk's eligibility at
                # one instant, and the loop then walks that chunk one
                # record at a time. A body that expired in between had
                # already been fetched and nothing re-checked it, so it
                # was decrypted and released -- reproduced against real
                # PostgreSQL. The SQL predicate stays, because keeping an
                # ineligible row out of the fetch entirely is the stronger
                # property and means its ciphertext never enters memory;
                # this check is what closes the window the fetch cannot.
                #
                # Counted as scanned before the check, deliberately: this
                # record was fetched and examined, it consumed that work,
                # and a dataset expiring under a long scan must still
                # exhaust the record budget rather than doing unbounded
                # work while reporting nothing scanned.
                if row.expires_at is not None and datetime.now(timezone.utc) >= row.expires_at:
                    continue

                body = self._decrypt_scanned_body(row, tenant_id=tenant.tenant_id)
                if body is None:
                    # Counted as scanned (this record consumed a record's
                    # worth of budget) but contributes no plaintext bytes
                    # and can never match. A body this process cannot
                    # decrypt is unavailable content, which ADR-025
                    # Section 6 requires search not report on at all --
                    # the single-record read route is where a caller asks
                    # about one specific log_id and gets a bounded answer.
                    continue
                scanned_byte_count += len(body.encode("utf-8"))
                if search_text and search_text not in body:
                    continue
                matches.append(
                    LogContentSearchMatch(
                        log_id=row.log_id,
                        project_id=row.project_id,
                        application_id=row.application_id,
                        effective_event_time=row.effective_event_time,
                        service_namespace=row.service_namespace,
                        service_name=row.service_name,
                        environment=row.environment,
                        trace_id=row.trace_id,
                        span_id=row.span_id,
                        severity=row.severity,
                        body=body,
                    )
                )
                if len(matches) >= limit:
                    # The page-size stopping condition, independent of
                    # either scan budget. The scan is NOT exhausted here:
                    # rows beyond this one were never examined, so the
                    # honest report is a partial scan with a continuation,
                    # never a complete result that happens to be full.
                    stopped_early = True
                    break

            if not stopped_early and len(rows) < _LOG_SEARCH_SCAN_CHUNK:
                # A short chunk means the eligible set is exhausted. This
                # is only reached when nothing above stopped the scan, so
                # it can never mark a budget- or page-capped page complete.
                exhausted = True
                break

        outcome = (
            LogContentSearchOutcome.RELEASED
            if matches
            else LogContentSearchOutcome.NO_CONTENT_RELEASED
        )
        audit_id = await self._record_log_content_access(
            tenant_id=tenant.tenant_id,
            project_id=tenant.project_id,
            application_id=tenant.application_id,
            actor_fingerprint=actor_fingerprint,
            request_id=request_id,
            operation=_LOG_ACCESS_OPERATION_SEARCH,
            log_id=None,
            released_log_ids=[match.log_id for match in matches],
            outcome=outcome,
            audit_retention_seconds=audit_retention_seconds,
        )
        return LogContentSearchResult(
            outcome=outcome,
            matches=tuple(matches),
            scanned_record_count=scanned_record_count,
            scanned_byte_count=scanned_byte_count,
            exhausted=exhausted,
            last_scanned_position=position,
            audit_id=audit_id,
        )

    def _decrypt_scanned_body(self, row: Any, *, tenant_id: str) -> str | None:
        """Decrypt one eligible row's body, or `None` if this process
        cannot.

        `None` covers an incomplete ciphertext triple on a row claiming
        `PRESENT`, a `key_id` this deployment no longer retains, and a
        failed authentication tag -- the same three conditions
        `read_log_content` reports as `DENIED_UNDECRYPTABLE` for a single
        record. A scan cannot report a per-record reason (it has no
        per-record outcome to report), so it logs the condition for an
        operator with the `log_id` only -- never the ciphertext, never a
        body-derived value -- and moves on. It never substitutes empty or
        placeholder text for content it could not read."""
        if (
            row.key_id is None
            or row.payload_version is None
            or row.nonce is None
            or row.ciphertext is None
            or self._content_keyring is None
        ):
            logger.warning(
                "skipping a PRESENT log body with no usable ciphertext or keyring during search",
                extra={"log_id": row.log_id},
            )
            return None
        key = self._content_keyring.resolve(row.key_id)
        if key is None:
            logger.warning(
                "skipping a log body whose content key is no longer retained during search",
                extra={"log_id": row.log_id, "content_key_id": row.key_id},
            )
            return None
        try:
            return decrypt_log_body(
                EncryptedLogBody(
                    key_id=row.key_id,
                    payload_version=row.payload_version,
                    nonce=row.nonce,
                    ciphertext=row.ciphertext,
                ),
                tenant_id=tenant_id,
                project_id=row.project_id,
                application_id=row.application_id,
                log_id=row.log_id,
                key=key,
            )
        except LogContentDecryptionFailed:
            logger.warning(
                "skipping a log body that failed authenticated decryption during search",
                extra={"log_id": row.log_id},
            )
            return None

    async def _audited_search(
        self,
        tenant: TenantContext,
        *,
        outcome: LogContentSearchOutcome,
        actor_fingerprint: str,
        request_id: str,
        audit_retention_seconds: int,
    ) -> LogContentSearchResult:
        """Audit a search that never scanned anything, and return the
        matching empty result.

        `released_log_ids=[]` rather than `None`: a denied execution
        released nothing, and the empty list is how this table says so
        (`log_content_access_audit.schema.json` reserves SQL `NULL` for a
        single-record read, which has no released-id list at all). The
        counts stay zero and `exhausted` stays `True` -- there is no
        partial scan to continue, and advertising a continuation for a
        refusal would invite a caller to page through it."""
        audit_id = await self._record_log_content_access(
            tenant_id=tenant.tenant_id,
            project_id=tenant.project_id,
            application_id=tenant.application_id,
            actor_fingerprint=actor_fingerprint,
            request_id=request_id,
            operation=_LOG_ACCESS_OPERATION_SEARCH,
            log_id=None,
            released_log_ids=[],
            outcome=outcome,
            audit_retention_seconds=audit_retention_seconds,
        )
        return LogContentSearchResult(outcome=outcome, audit_id=audit_id)

    async def delete_expired_log_content_access_audits(
        self, *, now: datetime, limit: int = LOG_ACCESS_AUDIT_CLEANUP_BATCH_SIZE_DEFAULT
    ) -> int:
        """Bounded cleanup of access-audit rows past their OWN stored
        `retention_cutoff_at` -- `delete_expired_log_batch_digests`'s own
        shape, applied to the audit table.

        Each row's cutoff was computed from the retention period
        configured when it was written, so this sweep compares against
        that stored deadline and never recomputes one from current
        configuration. Nothing here reads, joins to or touches
        `log_content`: audit retention and body retention are independent
        periods (ADR-025 Section 5), and this method is where that
        independence has to be visible in code rather than only in prose.

        The `retention_cutoff_at <= now` conjunct is repeated OUTSIDE the
        `IN (SELECT ... LIMIT)` subquery for the reason migration 0016's
        sibling cleanup documents at length: an uncorrelated subquery is
        evaluated once, and PostgreSQL's EvalPlanQual recheck after a lock
        wait re-evaluates plain column references but not that cached
        membership. Audit rows are append-only and their cutoff is never
        bumped, so no writer can create that race today -- the conjunct is
        kept because `_amend_log_content_access_outcome` already updates
        this table, and "no writer touches this column" is a property a
        future change could remove silently."""
        if not (
            LOG_ACCESS_AUDIT_CLEANUP_BATCH_SIZE_MIN
            <= limit
            <= LOG_ACCESS_AUDIT_CLEANUP_BATCH_SIZE_MAX
        ):
            raise ValueError(
                f"limit={limit!r} is outside the allowed range "
                f"[{LOG_ACCESS_AUDIT_CLEANUP_BATCH_SIZE_MIN}, "
                f"{LOG_ACCESS_AUDIT_CLEANUP_BATCH_SIZE_MAX}]"
            )
        candidate_keys = (
            select(log_content_access_audit.c.audit_id)
            .where(log_content_access_audit.c.retention_cutoff_at <= now)
            .limit(limit)
        )
        try:
            async with self._engine.begin() as conn:
                result = await conn.execute(
                    delete(log_content_access_audit).where(
                        log_content_access_audit.c.retention_cutoff_at <= now,
                        log_content_access_audit.c.audit_id.in_(candidate_keys),
                    )
                )
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise StorageUnavailableError(
                f"could not delete expired log content access audits: {exc}"
            ) from exc
        return result.rowcount or 0

    async def _record_log_content_access(
        self,
        *,
        tenant_id: str,
        project_id: str | None,
        application_id: str | None,
        actor_fingerprint: str,
        request_id: str,
        operation: str,
        log_id: str | None,
        released_log_ids: list[str] | None,
        outcome: LogContentReadOutcome | LogContentSearchOutcome,
        audit_retention_seconds: int,
    ) -> str:
        """Persist one access-audit row in its OWN transaction and return
        its id. Raises `LogContentAuditUnavailableError` if it cannot be
        committed -- the caller must then release nothing.

        `log_id` and `released_log_ids` are the two record-reference
        shapes, and exactly one is populated per row:
        `_LOG_ACCESS_OPERATION_READ` names one record and passes
        `released_log_ids=None`; `_LOG_ACCESS_OPERATION_SEARCH` passes
        `log_id=None` and a list that MAY BE EMPTY, which is a real value
        meaning "this search released nothing" rather than an absent one
        (`log_content_access_audit.schema.json`'s own rule). Both are
        required keyword arguments with no defaults on purpose: a caller
        that forgets one gets a `TypeError`, not a silently half-populated
        audit row.

        Its own transaction on purpose: the audit must be durable
        independently of anything the read itself did, and the read is a
        pure `connect()` read with no transaction to join.

        `retention_cutoff_at` is computed from `audit_retention_seconds`,
        which is configured SEPARATELY from body retention (ADR-025
        Section 5: "Define audit retention independently from body
        retention"). Nothing here is derived from a body, a search
        string, or a credential: `actor_fingerprint` arrives already
        digested by the caller."""
        now = datetime.now(timezone.utc)
        try:
            cutoff = now + timedelta(seconds=audit_retention_seconds)
        except OverflowError as exc:
            # Mirrors the ingestion-side TTL guard: an unrepresentable
            # retention deadline must not be silently clamped into a
            # different policy.
            raise LogContentAuditUnavailableError(
                "configured log access-audit retention produces an unrepresentable "
                "retention deadline"
            ) from exc
        audit_id = f"lca_{secrets.token_hex(16)}"
        try:
            async with self._engine.begin() as conn:
                await conn.execute(
                    pg_insert(log_content_access_audit).values(
                        audit_id=audit_id,
                        tenant_id=tenant_id,
                        project_id=project_id,
                        application_id=application_id,
                        actor_fingerprint=actor_fingerprint,
                        request_id=request_id,
                        operation=operation,
                        log_id=log_id,
                        released_log_ids=released_log_ids,
                        outcome=outcome.value,
                        occurred_at=now,
                        retention_cutoff_at=cutoff,
                    )
                )
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise LogContentAuditUnavailableError(
                f"could not persist the log content access audit for tenant {tenant_id!r}: {exc}"
            ) from exc
        return audit_id

    async def _amend_log_content_access_outcome(
        self, audit_id: str, outcome: LogContentReadOutcome
    ) -> None:
        """Correct an already-committed audit row's outcome.

        Only ever used to downgrade a `RELEASED` row when the decryption
        that was about to happen then failed, so the audit never claims a
        body left the server when none did. Best-effort: the read already
        returns no content either way, and failing here must not convert
        a clean denial into an error."""
        try:
            async with self._engine.begin() as conn:
                await conn.execute(
                    update(log_content_access_audit)
                    .where(log_content_access_audit.c.audit_id == audit_id)
                    .values(outcome=outcome.value)
                )
        except (SQLAlchemyError, OSError, PostgresError):
            logger.warning(
                "could not amend a log content access audit outcome; it may still read "
                "RELEASED for a body that was never returned",
                extra={"audit_id": audit_id},
            )

    async def list_candidate_expired_content(
        self, tenant_id: str
    ) -> tuple[CandidateExpiredContentRecord, ...]:
        """ADR-025 Phase 3 Slice B §5: content whose `expires_at` has
        already passed must not be resurrected by a restore --
        "respect original expiry deadlines... newly required EXPIRE
        decisions must be journaled before candidate deletion under the
        restore-session fence." This method only READS; the caller
        (`restore.replay.CandidateReconciliationRunner`) journals an
        `EXPIRE` retirement through the authority for every alias
        returned here, then lets the existing replay loop install the
        guard/tombstone -- never clears content directly from this
        read alone.

        Joins each stale `log_content` row against its OWN
        `log_retirement_identity_aliases` rows (every key it was ever
        computed under), so the constructed `EXPIRE` targets cover every
        alias, the same way an operator-issued DELETE already must."""
        try:
            async with self._engine.connect() as conn:
                stale_rows = (
                    await conn.execute(
                        select(
                            log_content.c.log_id,
                            log_content.c.project_id,
                            log_content.c.application_id,
                        ).where(
                            log_content.c.tenant_id == tenant_id,
                            log_content.c.expires_at.isnot(None),
                            log_content.c.expires_at <= datetime.now(timezone.utc),
                            log_content.c.body_status.notin_(["DELETED", "EXPIRED"]),
                        )
                    )
                ).all()
                if not stale_rows:
                    return ()
                # Manifest-model review (finding 3): the expiry
                # manifest must be the full CLOSURE, not just the
                # expired rows' own aliases.
                #
                # Replay expires every record the closure reaches, and
                # one of those duplicates can own identities under keys
                # the expired row never had -- the reviewer's case was a
                # newer duplicate owning identities under both k1 and
                # k2, where the journal and guards covered only k1. Its
                # k2 identity was then expired with no journaled
                # decision and no guard, so a replay of that identity
                # would never be blocked. This reproduces with CURRENT
                # identities alone, so it is not a legacy-compatibility
                # artefact.
                #
                # The same `_resolve_alias_closure` the live resolver
                # uses, on the candidate's own graph: one definition of a
                # complete manifest (model Definitions A/B), not a
                # second one for expiry.
                closure = await self._resolve_alias_closure(
                    conn,
                    tenant_id,
                    frozenset(row.log_id for row in stale_rows),
                    LOG_RETIREMENT_TARGET_SET_MAX_LIMIT,
                )
                log_ids = sorted({t.log_id for t in closure} | {r.log_id for r in stale_rows})
                alias_rows = (
                    await conn.execute(
                        select(
                            log_retirement_identity_aliases.c.log_id,
                            log_retirement_identity_aliases.c.project_id,
                            log_retirement_identity_aliases.c.application_id,
                            log_retirement_identity_aliases.c.key_id,
                            log_retirement_identity_aliases.c.retirement_hmac,
                            log_retirement_identity_aliases.c.representation,
                        ).where(
                            log_retirement_identity_aliases.c.tenant_id == tenant_id,
                            log_retirement_identity_aliases.c.log_id.in_(log_ids),
                            # Independent review (2026-11-27, round 5,
                            # finding 1, High): own-identity rows only.
                            # Journaling an EXPIRE against a record's
                            # match-only compatibility alias retires
                            # every other record sharing that imprecise
                            # shape -- the reviewer expired one body and
                            # an unrelated one was marked EXPIRED too.
                            # Expiry is a retirement like any other and
                            # gets the identical exact-identity rule as
                            # `_resolve_alias_closure`'s targets.
                            log_retirement_identity_aliases.c.representation.in_(
                                OWN_IDENTITY_REPRESENTATION_VALUES
                            ),
                        )
                    )
                ).all()
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise StorageUnavailableError(
                f"could not list expired candidate content for tenant {tenant_id!r}: {exc}"
            ) from exc
        aliases_by_log_id: dict[str, list[tuple[str, str, str]]] = {}
        for row in alias_rows:
            aliases_by_log_id.setdefault(row.log_id, []).append(
                (
                    row.key_id,
                    row.retirement_hmac,
                    MATCH_RULE_BY_REPRESENTATION[row.representation].value,
                )
            )
        # One record per CLOSURE member, not per stale row (finding 3).
        # Replay expires every record the closure reaches, so every one
        # of them needs its own identities journaled and guarded --
        # returning only the stale rows' records dropped a duplicate's
        # identities under a key the expired row never had.
        scope_by_log_id = {row.log_id: (row.project_id, row.application_id) for row in stale_rows}
        for row in alias_rows:
            scope_by_log_id.setdefault(row.log_id, (row.project_id, row.application_id))
        return tuple(
            CandidateExpiredContentRecord(
                log_id=log_id,
                project_id=scope_by_log_id[log_id][0],
                application_id=scope_by_log_id[log_id][1],
                aliases=tuple(aliases_by_log_id.get(log_id, [])),
            )
            for log_id in log_ids
            if log_id in scope_by_log_id and aliases_by_log_id.get(log_id)
        )

    async def rebuild_ingestion_counter_for_candidate_tenant(
        self, tenant_id: str, *, attempt_id: str
    ) -> int:
        """ADR-025 Phase 3 Slice B §5: `log_ingestion_counters.committed_through_seq`
        copied in from a backup is untrusted -- "rebuild each active
        tenant counter to at least the maximum stored ingestion
        sequence and any valid retained counter, then allocate strictly
        above it." Computes `GREATEST(existing committed_through_seq,
        MAX(normalized_logs.ingestion_seq) for this tenant)` and
        upserts -- idempotent by construction (safe to re-run on
        crash/retry; never allocates below either source). Returns the
        resulting counter value."""
        try:
            async with self._engine.begin() as conn:
                # Round 7, finding 1: ownership is asserted INSIDE this
                # transaction, so it cannot change before the write.
                await self._assert_candidate_attempt(conn, attempt_id)
                max_seq = (
                    await conn.execute(
                        select(func.max(normalized_logs.c.ingestion_seq)).where(
                            normalized_logs.c.tenant_id == tenant_id
                        )
                    )
                ).scalar()
                max_seq = max_seq or 0
                await conn.execute(
                    pg_insert(log_ingestion_counters)
                    .values(tenant_id=tenant_id, committed_through_seq=max_seq)
                    .on_conflict_do_update(
                        index_elements=["tenant_id"],
                        set_={
                            "committed_through_seq": func.greatest(
                                log_ingestion_counters.c.committed_through_seq, max_seq
                            )
                        },
                    )
                )
                rebuilt = (
                    await conn.execute(
                        select(log_ingestion_counters.c.committed_through_seq).where(
                            log_ingestion_counters.c.tenant_id == tenant_id
                        )
                    )
                ).scalar_one()
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise StorageUnavailableError(
                f"could not rebuild ingestion counter for tenant {tenant_id!r}: {exc}"
            ) from exc
        return rebuilt


def _aggregate_rows(rows: Sequence[Any]) -> list[CalibrationClassAggregate]:
    """Groups already-fetched rows by `calibration_class`. `MIXED` is just
    another class name here -- the caller never redistributes it (ADR-021:
    "keep MIXED explicit, not redistributed among component classes").
    Each row is one `(tenant_id, event_id)` primary-key row, so a
    redelivered duplicate was already resolved to a single row by
    `record_reliability_event`'s `ON CONFLICT DO NOTHING` before this ever
    runs -- this function does not need its own dedup pass."""
    by_class: dict[str, list[Any]] = {}
    for row in rows:
        by_class.setdefault(row.calibration_class, []).append(row)
    return [
        _aggregate_one_class(calibration_class, class_rows)
        for calibration_class, class_rows in sorted(by_class.items())
    ]


def _cost_totals_by_bucket(
    cost_jsons: Sequence[dict[str, Any]],
) -> tuple[list[tuple[str, str | None, float, int]], int]:
    """Groups a sequence of `Cost`-shaped dicts (`Usage.cost`, from either
    a `ReliabilityEvent` or a `NormalizedSpan` -- both share the same
    `Usage`/`Cost` types) by (currency, pricing_version) -- ADR-021:
    "Group cost by the tuple (currency, pricing source, pricing version)
    ... a list of versions beside one pooled amount is not separate
    grouping." `pricing_version=None` is itself a distinct key (an
    explicit "measured but no recorded pricing-version provenance"
    bucket), never merged into a specific version's total for the same
    currency. Shared by `_aggregate_one_class` (evaluation aggregates) and
    `PostgresTelemetryStore.get_trace` (trace usage summary) -- each
    builds its own bucket type (`storage.aggregates.CostBucket` vs.
    `schemas.aitrace.CostBucket`) from these plain tuples, so the two
    never drift on the grouping rule itself. Each tuple is
    (currency, pricing_version, amount, measured_count)."""
    cost_totals: dict[tuple[str, str | None], dict[str, Any]] = {}
    unavailable_count = 0
    for cost in cost_jsons:
        if (
            cost.get("status") == "MEASURED"
            and cost.get("currency")
            and cost.get("amount") is not None
        ):
            key = (cost["currency"], cost.get("pricing_version"))
            bucket = cost_totals.setdefault(key, {"amount": 0.0, "measured_count": 0})
            bucket["amount"] += float(cost["amount"])
            bucket["measured_count"] += 1
        else:
            # Missing/UNAVAILABLE cost is never treated as zero and never
            # silently excluded from the count -- it is its own explicit
            # counter, so a caller can tell "we know this cost nothing"
            # apart from "we don't know what this cost."
            unavailable_count += 1

    buckets = [
        (currency, pricing_version, bucket["amount"], bucket["measured_count"])
        # None sorts before every str in Python 3's comparison rules for
        # same-type tuples, but str vs None across different rows in a
        # mixed sort raises TypeError -- sort on a key that substitutes ""
        # for None instead of comparing pricing_version directly.
        for (currency, pricing_version), bucket in sorted(
            cost_totals.items(), key=lambda item: (item[0][0], item[0][1] or "")
        )
    ]
    return buckets, unavailable_count


def _aggregate_one_class(calibration_class: str, rows: Sequence[Any]) -> CalibrationClassAggregate:
    cost_totals, cost_unavailable_count = _cost_totals_by_bucket(
        [row.usage_summary_json.get("cost") or {} for row in rows]
    )
    cost_buckets = [
        CostBucket(
            currency=currency, pricing_version=pricing_version, amount=amount, measured_count=count
        )
        for currency, pricing_version, amount, count in cost_totals
    ]

    score_values: dict[str, list[dict[str, Any]]] = {}
    for row in rows:
        for score_name, score_value in row.scores_json.items():
            score_values.setdefault(score_name, []).append(score_value)

    scores = [
        _aggregate_score(score_name, values) for score_name, values in sorted(score_values.items())
    ]

    return CalibrationClassAggregate(
        calibration_class=calibration_class,
        count=len(rows),
        cost_buckets=cost_buckets,
        cost_unavailable_count=cost_unavailable_count,
        # A caller may show the partial subtotal above, but only this flag
        # tells it whether that subtotal is the *complete* total -- ADR-021:
        # "a known subtotal may be exposed only with explicit coverage/
        # counts; never label it a complete total."
        cost_coverage_complete=cost_unavailable_count == 0,
        scores=scores,
    )


def _aggregate_score(score_name: str, values: Sequence[dict[str, Any]]) -> ScoreAggregate:
    measured = [
        v["value"] for v in values if v.get("status") == "MEASURED" and v.get("value") is not None
    ]
    return ScoreAggregate(
        score_name=score_name,
        measured_count=len(measured),
        average=sum(measured) / len(measured) if measured else None,
        not_applicable_count=sum(1 for v in values if v.get("status") == "NOT_APPLICABLE"),
        unavailable_count=sum(1 for v in values if v.get("status") == "UNAVAILABLE"),
    )
