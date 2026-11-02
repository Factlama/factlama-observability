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
from collections import Counter as StatusCounter
from collections.abc import Sequence
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from typing import Any

from asyncpg import PostgresError  # type: ignore[import-untyped]
from prometheus_client import Counter
from sqlalchemy import and_, delete, exists, func, literal, or_, select, tuple_, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine
from sqlalchemy.sql.elements import ColumnElement

from schemas.aitrace import (
    AITrace,
    AITraceUsageSummary,
    EvaluationLink,
    EvaluationLinkState,
    EvaluationState,
)
from schemas.aitrace import CostBucket as AITraceCostBucket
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
    CalibrationClassAggregate,
    ClaimFindingCounts,
    ClaimFindingRow,
    CostBucket,
    EvaluationClaims,
    EventPage,
    ModelAggregate,
    ScoreAggregate,
    SpanOverviewAggregate,
    SpanPage,
    TokenAggregate,
    TraceEvaluationCoverageAggregate,
)
from storage.backend import TelemetryStore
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
    ClaimSummaryConflictError,
    StorageUnavailableError,
)
from storage.postgres.tables import (
    evaluation_claims,
    evaluation_links,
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
        interaction_id=row.interaction_id,
        trace_id=row.trace_id,
        span_id=row.span_id,
        occurred_at=row.occurred_at.isoformat(),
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
        resource_attributes=row.resource_attributes_json,
        extension_attributes=row.extension_attributes_json,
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


def _span_tenant_scope_clauses(tenant: TenantContext) -> list[ColumnElement[bool]]:
    """`_tenant_scope_clauses`'s own equivalent for queries against
    `spans` instead of `reliability_events`."""
    clauses: list[ColumnElement[bool]] = [spans.c.tenant_id == tenant.tenant_id]
    if tenant.project_id is not None:
        clauses.append(spans.c.project_id == tenant.project_id)
    if tenant.application_id is not None:
        clauses.append(spans.c.application_id == tenant.application_id)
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
