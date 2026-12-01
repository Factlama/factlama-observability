"""ADR-025 Phase 4: real-PostgreSQL conformance for
`PostgresTelemetryStore.list_observed_services` -- the distinct
`(project_id, application_id, service_namespace, service_name,
environment)` discovery query across both `normalized_logs` and
`spans`, against the accepted `log_service_discovery.schema.json`
contract. Mirrors `test_span_aggregates.py`'s own conventions
(`store`/`engine` fixtures, `make_span`); hand-seeds `normalized_logs`
rows directly via SQLAlchemy Core, the same way
`test_restore_reconciliation.py` hand-seeds candidate data, since the
full log-ingestion pipeline (`commit_log_batch`) is unrelated machinery
this read-only discovery query does not exercise.
"""

import uuid
from datetime import datetime, timedelta, timezone

from sqlalchemy import insert

from schemas.tenancy import TenantContext
from storage.postgres.backend import PostgresTelemetryStore
from storage.postgres.tables import normalized_logs
from tests.conformance.conftest import make_span

NOW = datetime.now(timezone.utc)


async def _seed_log(
    engine,
    *,
    tenant_id: str = "tenant-a",
    project_id: str = "p1",
    application_id: str = "a1",
    service_name: str | None,
    environment: str | None,
    effective_event_time: datetime | None = None,
) -> None:
    now = effective_event_time or NOW
    async with engine.begin() as conn:
        await conn.execute(
            insert(normalized_logs).values(
                log_id=f"log-{uuid.uuid4().hex}",
                schema_version="0.1",
                mapping_version="factlama-log-1",
                semconv_version="1.37.0",
                scope_mapping_version="0.1",
                retirement_hmac="a" * 64,
                retirement_key_id="k1",
                tenant_id=tenant_id,
                project_id=project_id,
                application_id=application_id,
                observed_time=now,
                event_time=None,
                effective_event_time=now,
                effective_event_time_source="OBSERVED_FALLBACK",
                service_namespace=None,
                service_name=service_name,
                environment=environment,
                trace_id=None,
                span_id=None,
                severity=None,
                capture_mode="NONE",
                body_status="NOT_CAPTURED",
                ingestion_seq=1,
                received_at=now,
            )
        )


def _tuples(records) -> set[tuple[str, str, str | None, str | None, str | None]]:
    return {
        (r.project_id, r.application_id, r.service_namespace, r.service_name, r.environment)
        for r in records
    }


async def test_discovers_distinct_service_environment_pairs_from_logs(
    store: PostgresTelemetryStore, engine
) -> None:
    await _seed_log(engine, service_name="checkout-api", environment="production")
    await _seed_log(engine, service_name="checkout-api", environment="staging")
    await _seed_log(engine, service_name="checkout-api", environment="production")  # duplicate

    page = await store.list_observed_services(
        TenantContext(tenant_id="tenant-a"),
        since=NOW - timedelta(hours=1),
        until=NOW + timedelta(hours=1),
        limit=100,
    )

    assert _tuples(page.records) == {
        ("p1", "a1", None, "checkout-api", "production"),
        ("p1", "a1", None, "checkout-api", "staging"),
    }
    assert page.next_position is None


async def test_discovers_pairs_from_spans_too_and_unions_with_logs(
    store: PostgresTelemetryStore, engine
) -> None:
    await _seed_log(engine, service_name="checkout-api", environment="production")
    await store.record_normalized_span(
        make_span(
            span_id="b" * 16,
            project_id="p1",
            application_id="a1",
            service_name="payments-api",
            environment="production",
        )
    )

    page = await store.list_observed_services(
        TenantContext(tenant_id="tenant-a"),
        since=NOW - timedelta(hours=1),
        until=NOW + timedelta(hours=1),
        limit=100,
    )

    assert _tuples(page.records) == {
        ("p1", "a1", None, "checkout-api", "production"),
        ("p1", "a1", None, "payments-api", "production"),
    }


async def test_the_same_service_observed_on_both_tables_surfaces_once(
    store: PostgresTelemetryStore, engine
) -> None:
    await _seed_log(engine, service_name="checkout-api", environment="production")
    await store.record_normalized_span(
        make_span(
            span_id="c" * 16,
            project_id="p1",
            application_id="a1",
            service_name="checkout-api",
            environment="production",
        )
    )

    page = await store.list_observed_services(
        TenantContext(tenant_id="tenant-a"),
        since=NOW - timedelta(hours=1),
        until=NOW + timedelta(hours=1),
        limit=100,
    )

    assert len(page.records) == 1


async def test_a_more_recent_observation_on_the_other_table_wins_last_observed_at(
    store: PostgresTelemetryStore, engine
) -> None:
    """The same `(project, application, namespace, service, environment)`
    tuple observed on BOTH tables must re-aggregate `last_observed_at`
    as the MAX across both -- a plain `UNION` of two already-aggregated
    sub-selects would keep two separate rows instead of merging them."""
    earlier = NOW - timedelta(minutes=30)
    later = NOW
    await _seed_log(
        engine,
        service_name="checkout-api",
        environment="production",
        effective_event_time=earlier,
    )
    await store.record_normalized_span(
        make_span(
            span_id="d" * 16,
            project_id="p1",
            application_id="a1",
            service_name="checkout-api",
            environment="production",
            started_at=later.isoformat(),
            ended_at=later.isoformat(),
        )
    )

    page = await store.list_observed_services(
        TenantContext(tenant_id="tenant-a"),
        since=NOW - timedelta(hours=1),
        until=NOW + timedelta(hours=1),
        limit=100,
    )

    assert len(page.records) == 1
    record = page.records[0]
    assert abs((record.last_observed_at - later).total_seconds()) < 1


async def test_two_applications_with_the_same_service_and_environment_are_distinct(
    store: PostgresTelemetryStore, engine
) -> None:
    """Independent review (2026-11-25, finding 7): grouping only by
    `(service_name, environment)` collapsed two different applications
    into one result -- the full scoped tuple must disambiguate them."""
    await _seed_log(engine, application_id="a1", service_name="api", environment="prod")
    await _seed_log(engine, application_id="a2", service_name="api", environment="prod")

    page = await store.list_observed_services(
        TenantContext(tenant_id="tenant-a"),
        since=NOW - timedelta(hours=1),
        until=NOW + timedelta(hours=1),
        limit=100,
    )

    assert len(page.records) == 2
    assert {r.application_id for r in page.records} == {"a1", "a2"}


async def test_missing_service_or_environment_preserves_null_not_a_sentinel(
    store: PostgresTelemetryStore, engine
) -> None:
    await _seed_log(engine, service_name=None, environment="production")
    await _seed_log(engine, service_name="checkout-api", environment=None)

    page = await store.list_observed_services(
        TenantContext(tenant_id="tenant-a"),
        since=NOW - timedelta(hours=1),
        until=NOW + timedelta(hours=1),
        limit=100,
    )

    pairs = {(r.service_name, r.environment) for r in page.records}
    assert pairs == {(None, "production"), ("checkout-api", None)}


async def test_scope_is_intersected_in_the_query_not_filtered_after(
    store: PostgresTelemetryStore, engine
) -> None:
    await _seed_log(
        engine, tenant_id="tenant-a", service_name="tenant-a-service", environment="production"
    )
    await _seed_log(
        engine, tenant_id="tenant-b", service_name="tenant-b-service", environment="production"
    )

    page = await store.list_observed_services(
        TenantContext(tenant_id="tenant-a"),
        since=NOW - timedelta(hours=1),
        until=NOW + timedelta(hours=1),
        limit=100,
    )

    assert {r.service_name for r in page.records} == {"tenant-a-service"}


async def test_project_scope_is_also_intersected_in_the_query(
    store: PostgresTelemetryStore, engine
) -> None:
    await _seed_log(engine, project_id="proj-a", service_name="service-a", environment="production")
    await _seed_log(engine, project_id="proj-b", service_name="service-b", environment="production")

    page = await store.list_observed_services(
        TenantContext(tenant_id="tenant-a", project_id="proj-a"),
        since=NOW - timedelta(hours=1),
        until=NOW + timedelta(hours=1),
        limit=100,
    )

    assert {r.service_name for r in page.records} == {"service-a"}


async def test_window_excludes_records_outside_it(store: PostgresTelemetryStore, engine) -> None:
    old = NOW - timedelta(days=2)
    await _seed_log(
        engine,
        service_name="old-service",
        environment="production",
        effective_event_time=old,
    )

    page = await store.list_observed_services(
        TenantContext(tenant_id="tenant-a"),
        since=NOW - timedelta(hours=1),
        until=NOW + timedelta(hours=1),
        limit=100,
    )

    assert page.records == ()


async def test_result_set_exceeding_the_limit_is_paginated_with_a_real_cursor(
    store: PostgresTelemetryStore, engine
) -> None:
    for i in range(3):
        await _seed_log(engine, service_name=f"service-{i}", environment="production")

    first_page = await store.list_observed_services(
        TenantContext(tenant_id="tenant-a"),
        since=NOW - timedelta(hours=1),
        until=NOW + timedelta(hours=1),
        limit=2,
    )

    assert len(first_page.records) == 2
    assert first_page.next_position is not None

    second_page = await store.list_observed_services(
        TenantContext(tenant_id="tenant-a"),
        since=NOW - timedelta(hours=1),
        until=NOW + timedelta(hours=1),
        limit=2,
        after=first_page.next_position,
    )

    # Stable, no duplicates/skips across the two pages combined.
    all_names = {r.service_name for r in first_page.records} | {
        r.service_name for r in second_page.records
    }
    assert all_names == {"service-0", "service-1", "service-2"}
    assert second_page.next_position is None


async def test_discovery_cursor_keeps_null_and_empty_name_distinct(
    store: PostgresTelemetryStore, engine
) -> None:
    """Independent review follow-up (2026-11-25, Medium): the SQL's own
    `GROUP BY` already treats a truly-NULL `service_name` and an actual
    empty-string `service_name` as two distinct groups, but the keyset
    sort key collapsed both onto the same `COALESCE(col, "")`
    component -- with a one-entry page, the second of the two rows was
    silently skipped on either page. The sort/continuation key now
    carries an explicit null flag per nullable dimension, so both rows
    survive pagination."""
    for name in (None, ""):
        await _seed_log(engine, service_name=name, environment="prod")
    tenant = TenantContext(tenant_id="tenant-a")
    window = {"since": NOW - timedelta(days=1), "until": NOW + timedelta(days=1)}

    first = await store.list_observed_services(tenant, **window, limit=1)
    assert first.next_position is not None
    second = await store.list_observed_services(
        tenant, **window, limit=1, after=first.next_position
    )

    assert {record.service_name for record in first.records + second.records} == {None, ""}
