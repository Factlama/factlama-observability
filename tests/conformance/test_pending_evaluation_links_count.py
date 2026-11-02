"""OBS-11, 2026-11-01: `PostgresTelemetryStore.count_pending_evaluation_links`
is the real "pending work" backlog gauge `/metrics` exposes
(`obs_pending_evaluation_links`), distinct from
`obs_reconciliation_expired_total`'s count of transitions that already
happened. The one correctness property worth proving against real
PostgreSQL: a link whose `expires_at` has already passed but whose
stored `state` column still physically reads `PENDING` (because nothing
has read/touched it yet to flip it -- ADR-021's lazy-expiry design) must
NOT be counted, even though a naive `WHERE state = 'PENDING'` query would
include it.
"""

from datetime import datetime, timedelta, timezone

from sqlalchemy.ext.asyncio import AsyncEngine

from storage.postgres.backend import PostgresTelemetryStore
from tests.conformance.conftest import make_event, make_span


async def test_counts_zero_with_no_links_at_all(engine: AsyncEngine) -> None:
    store = PostgresTelemetryStore(engine)
    assert await store.count_pending_evaluation_links(now=datetime.now(timezone.utc)) == 0


async def test_counts_a_genuinely_pending_link(engine: AsyncEngine) -> None:
    store = PostgresTelemetryStore(engine, reconciliation_window=timedelta(hours=1))
    await store.record_reliability_event(
        make_event(evaluation_id="eval-pending-1", project_id="proj-a", application_id="app-a")
    )
    assert await store.count_pending_evaluation_links(now=datetime.now(timezone.utc)) == 1


async def test_resolving_a_link_removes_it_from_the_pending_count(engine: AsyncEngine) -> None:
    store = PostgresTelemetryStore(engine, reconciliation_window=timedelta(hours=1))
    await store.record_reliability_event(
        make_event(evaluation_id="eval-pending-2", project_id="proj-a", application_id="app-a")
    )
    assert await store.count_pending_evaluation_links(now=datetime.now(timezone.utc)) == 1

    span = make_span(evaluation_id="eval-pending-2", project_id="proj-a", application_id="app-a")
    await store.record_normalized_span(span)
    assert await store.count_pending_evaluation_links(now=datetime.now(timezone.utc)) == 0


async def test_a_stale_untouched_pending_row_is_not_counted(engine: AsyncEngine) -> None:
    """The core correctness property: `expires_at` has passed, but
    nothing has read/touched this link yet, so its stored `state` column
    still physically reads `PENDING` in the database. A naive `WHERE
    state = 'PENDING'` count would wrongly include it; this must not."""
    store = PostgresTelemetryStore(engine, reconciliation_window=timedelta(seconds=0.1))
    await store.record_reliability_event(
        make_event(evaluation_id="eval-stale-1", project_id="proj-a", application_id="app-a")
    )
    assert await store.count_pending_evaluation_links(now=datetime.now(timezone.utc)) == 1

    future = datetime.now(timezone.utc) + timedelta(seconds=1)
    assert await store.count_pending_evaluation_links(now=future) == 0


async def test_multiple_pending_links_are_all_counted(engine: AsyncEngine) -> None:
    store = PostgresTelemetryStore(engine, reconciliation_window=timedelta(hours=1))
    await store.record_reliability_event(
        make_event(
            event_id="event-multi-1",
            evaluation_id="eval-multi-1",
            project_id="proj-a",
            application_id="app-a",
        )
    )
    await store.record_reliability_event(
        make_event(
            event_id="event-multi-2",
            evaluation_id="eval-multi-2",
            project_id="proj-a",
            application_id="app-a",
        )
    )
    assert await store.count_pending_evaluation_links(now=datetime.now(timezone.utc)) == 2
