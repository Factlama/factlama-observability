"""ADR-025 Phase 4 item 1: real-PostgreSQL conformance for
`PostgresTelemetryStore.list_logs` -- the metadata-only log list query
backing `POST /v0.1/ai/logs/list`, against the accepted
`log_list_request.schema.json`/`log_list_response.schema.json`
contracts. Hand-seeds `normalized_logs` rows directly via SQLAlchemy
Core, the same way `test_discovery_services.py` does, since the full
log-ingestion pipeline is unrelated machinery this read-only query does
not exercise.
"""

import uuid
from datetime import datetime, timedelta, timezone

from sqlalchemy import insert

from schemas.tenancy import TenantContext
from storage.aggregates import UNSET_LOG_FILTER
from storage.postgres.backend import PostgresTelemetryStore
from storage.postgres.tables import normalized_logs

NOW = datetime.now(timezone.utc)


async def _seed_log(
    engine,
    *,
    tenant_id: str = "tenant-a",
    project_id: str = "p1",
    application_id: str = "a1",
    service_namespace: str | None = None,
    service_name: str | None = None,
    environment: str | None = None,
    severity: str | None = None,
    body_status: str = "NOT_CAPTURED",
    trace_id: str | None = None,
    span_id: str | None = None,
    effective_event_time: datetime | None = None,
) -> str:
    log_id = f"log-{uuid.uuid4().hex}"
    when = effective_event_time or NOW
    async with engine.begin() as conn:
        await conn.execute(
            insert(normalized_logs).values(
                log_id=log_id,
                schema_version="0.1",
                mapping_version="factlama-log-1",
                semconv_version="1.37.0",
                scope_mapping_version="0.1",
                retirement_hmac="a" * 64,
                retirement_key_id="k1",
                tenant_id=tenant_id,
                project_id=project_id,
                application_id=application_id,
                observed_time=when,
                event_time=None,
                effective_event_time=when,
                effective_event_time_source="OBSERVED_FALLBACK",
                service_namespace=service_namespace,
                service_name=service_name,
                environment=environment,
                trace_id=trace_id,
                span_id=span_id,
                severity=severity,
                capture_mode="NONE",
                body_status=body_status,
                ingestion_seq=1,
                received_at=when,
            )
        )
    return log_id


class TestListLogsWindowAndScope:
    async def test_only_rows_within_the_half_open_window_are_returned(
        self, engine, store: PostgresTelemetryStore
    ) -> None:
        in_window = await _seed_log(engine, effective_event_time=NOW)
        await _seed_log(engine, effective_event_time=NOW - timedelta(days=10))  # before window
        await _seed_log(engine, effective_event_time=NOW + timedelta(seconds=1))  # at/after until

        page = await store.list_logs(
            TenantContext(tenant_id="tenant-a"),
            since=NOW - timedelta(hours=1),
            until=NOW + timedelta(seconds=1),
            limit=50,
        )
        assert {item.log_id for item in page.items} == {in_window}

    async def test_only_the_scoped_tenants_rows_are_returned(
        self, engine, store: PostgresTelemetryStore
    ) -> None:
        mine = await _seed_log(engine, tenant_id="tenant-a")
        await _seed_log(engine, tenant_id="tenant-b")

        page = await store.list_logs(
            TenantContext(tenant_id="tenant-a"),
            since=NOW - timedelta(hours=1),
            until=NOW + timedelta(hours=1),
            limit=50,
        )
        assert {item.log_id for item in page.items} == {mine}

    async def test_a_narrowed_project_scope_is_intersected_in_sql(
        self, engine, store: PostgresTelemetryStore
    ) -> None:
        in_scope = await _seed_log(engine, project_id="p1", application_id="a1")
        await _seed_log(engine, project_id="p2", application_id="a2")

        page = await store.list_logs(
            TenantContext(tenant_id="tenant-a", project_id="p1", application_id="a1"),
            since=NOW - timedelta(hours=1),
            until=NOW + timedelta(hours=1),
            limit=50,
        )
        assert {item.log_id for item in page.items} == {in_scope}


class TestListLogsFiltersThreeState:
    """`UNSET_LOG_FILTER` (no restriction) / `None` (filter for `IS
    NULL`) / a `str` (equality filter) -- the three states
    `log_list_request.schema.json`'s own "omitted vs null" discipline
    requires."""

    async def test_unset_filter_returns_every_row_regardless_of_value(
        self, engine, store: PostgresTelemetryStore
    ) -> None:
        with_name = await _seed_log(engine, service_name="checkout")
        without_name = await _seed_log(engine, service_name=None)

        page = await store.list_logs(
            TenantContext(tenant_id="tenant-a"),
            since=NOW - timedelta(hours=1),
            until=NOW + timedelta(hours=1),
            limit=50,
            service_name=UNSET_LOG_FILTER,
        )
        assert {item.log_id for item in page.items} == {with_name, without_name}

    async def test_explicit_none_filters_to_exactly_the_null_rows(
        self, engine, store: PostgresTelemetryStore
    ) -> None:
        with_name = await _seed_log(engine, service_name="checkout")
        without_name = await _seed_log(engine, service_name=None)

        page = await store.list_logs(
            TenantContext(tenant_id="tenant-a"),
            since=NOW - timedelta(hours=1),
            until=NOW + timedelta(hours=1),
            limit=50,
            service_name=None,
        )
        assert {item.log_id for item in page.items} == {without_name}
        assert with_name not in {item.log_id for item in page.items}

    async def test_explicit_value_filters_to_exactly_that_value(
        self, engine, store: PostgresTelemetryStore
    ) -> None:
        checkout = await _seed_log(engine, service_name="checkout")
        await _seed_log(engine, service_name="billing")
        await _seed_log(engine, service_name=None)

        page = await store.list_logs(
            TenantContext(tenant_id="tenant-a"),
            since=NOW - timedelta(hours=1),
            until=NOW + timedelta(hours=1),
            limit=50,
            service_name="checkout",
        )
        assert {item.log_id for item in page.items} == {checkout}

    async def test_all_three_filter_dimensions_apply_independently(
        self, engine, store: PostgresTelemetryStore
    ) -> None:
        match = await _seed_log(
            engine, service_namespace="acme", service_name="checkout", environment="production"
        )
        await _seed_log(
            engine, service_namespace="acme", service_name="checkout", environment="staging"
        )

        page = await store.list_logs(
            TenantContext(tenant_id="tenant-a"),
            since=NOW - timedelta(hours=1),
            until=NOW + timedelta(hours=1),
            limit=50,
            service_namespace="acme",
            service_name="checkout",
            environment="production",
        )
        assert {item.log_id for item in page.items} == {match}

    async def test_omitted_null_and_empty_string_are_three_distinct_states(
        self, engine, store: PostgresTelemetryStore
    ) -> None:
        """Independent review (2026-11-26): "give discovered values
        distinct selector IDs and test omitted, null, and '' separately."
        A legitimately-empty-string `service_name` is a real, distinct
        stored value -- never collapsed with `None` (no value at all) or
        with the UNSET_LOG_FILTER sentinel (no filter at all)."""
        with_empty_string = await _seed_log(engine, service_name="")
        with_none = await _seed_log(engine, service_name=None)
        with_real_value = await _seed_log(engine, service_name="checkout")

        unset_page = await store.list_logs(
            TenantContext(tenant_id="tenant-a"),
            since=NOW - timedelta(hours=1),
            until=NOW + timedelta(hours=1),
            limit=50,
        )  # service_name omitted entirely -- UNSET_LOG_FILTER, every row returned
        assert {item.log_id for item in unset_page.items} == {
            with_empty_string,
            with_none,
            with_real_value,
        }

        null_page = await store.list_logs(
            TenantContext(tenant_id="tenant-a"),
            since=NOW - timedelta(hours=1),
            until=NOW + timedelta(hours=1),
            limit=50,
            service_name=None,
        )
        assert {item.log_id for item in null_page.items} == {with_none}

        empty_string_page = await store.list_logs(
            TenantContext(tenant_id="tenant-a"),
            since=NOW - timedelta(hours=1),
            until=NOW + timedelta(hours=1),
            limit=50,
            service_name="",
        )
        assert {item.log_id for item in empty_string_page.items} == {with_empty_string}


class TestListLogsPagination:
    async def test_keyset_pagination_returns_every_row_exactly_once_newest_first(
        self, engine, store: PostgresTelemetryStore
    ) -> None:
        log_ids = [
            await _seed_log(engine, effective_event_time=NOW - timedelta(seconds=i))
            for i in range(5)
        ]  # log_ids[0] is newest

        seen: list[str] = []
        after = None
        for _ in range(10):
            page = await store.list_logs(
                TenantContext(tenant_id="tenant-a"),
                since=NOW - timedelta(hours=1),
                until=NOW + timedelta(hours=1),
                limit=2,
                after=after,
            )
            seen.extend(item.log_id for item in page.items)
            if page.next_position is None:
                break
            after = page.next_position
        assert seen == log_ids

    async def test_a_full_page_with_no_more_rows_has_no_next_position(
        self, engine, store: PostgresTelemetryStore
    ) -> None:
        await _seed_log(engine)
        await _seed_log(engine)
        page = await store.list_logs(
            TenantContext(tenant_id="tenant-a"),
            since=NOW - timedelta(hours=1),
            until=NOW + timedelta(hours=1),
            limit=2,
        )
        assert len(page.items) == 2
        assert page.next_position is None


class TestListLogsItemShape:
    async def test_item_preserves_null_metadata_fields_and_selects_only_the_projected_columns(
        self, engine, store: PostgresTelemetryStore
    ) -> None:
        log_id = await _seed_log(
            engine,
            service_namespace=None,
            service_name=None,
            environment=None,
            severity=None,
            trace_id=None,
            span_id=None,
        )
        page = await store.list_logs(
            TenantContext(tenant_id="tenant-a"),
            since=NOW - timedelta(hours=1),
            until=NOW + timedelta(hours=1),
            limit=50,
        )
        item = next(i for i in page.items if i.log_id == log_id)
        assert item.service_namespace is None
        assert item.service_name is None
        assert item.environment is None
        assert item.severity is None
        assert item.trace_id is None
        assert item.span_id is None
        assert item.body_status == "NOT_CAPTURED"
        assert not hasattr(item, "retirement_hmac")

    async def test_item_carries_full_metadata_when_present(
        self, engine, store: PostgresTelemetryStore
    ) -> None:
        log_id = await _seed_log(
            engine,
            service_namespace="acme",
            service_name="checkout",
            environment="production",
            severity="ERROR",
            trace_id="0123456789abcdef0123456789abcdef",
            span_id="0123456789abcdef",
        )
        page = await store.list_logs(
            TenantContext(tenant_id="tenant-a"),
            since=NOW - timedelta(hours=1),
            until=NOW + timedelta(hours=1),
            limit=50,
        )
        item = next(i for i in page.items if i.log_id == log_id)
        assert item.service_namespace == "acme"
        assert item.service_name == "checkout"
        assert item.environment == "production"
        assert item.severity == "ERROR"
        assert item.trace_id == "0123456789abcdef0123456789abcdef"
        assert item.span_id == "0123456789abcdef"
