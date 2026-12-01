"""ADR-025 Phase 2: real-PostgreSQL conformance for the log-ingestion
storage port (`storage.postgres.backend.PostgresTelemetryStore`'s new
`check_log_batch_digest`/`commit_log_batch`/
`get_log_retirement_key_fingerprint_state`/
`register_log_retirement_key_fingerprints` methods).

Mirrors Phase 1's own established pattern (`test_lifecycle_authority_store.py`):
real-Postgres tests call store methods directly, no HTTP layer at all --
mixing a real asyncpg-backed store with FastAPI's `TestClient` crashes on
event-loop affinity (discovered during Phase 1). End-to-end HTTP-level
verification is the documented manual smoke test, not an automated test
here.

Reuses `tests/conformance/conftest.py`'s `engine`/`store` fixtures --
`storage.postgres.tables.metadata.create_all` already includes this
phase's 6 new tables, since they are registered on that same `MetaData`
object.
"""

import asyncio
import hashlib
import hmac
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import select, text, update
from sqlalchemy.ext.asyncio import AsyncEngine

from collector.ingress.bootstrap import (
    LogRetirementKeyCompletenessError,
    _enforce_log_retirement_key_completeness,
)
from collector.processing.log_retirement_identity import RetirementFields, retirement_hmac
from schemas.log_content import LogContent
from schemas.log_enums import (
    CaptureMode,
    ContentAvailability,
    EventTimeSource,
    LogIngestionRejectionReason,
)
from schemas.normalized_log import NormalizedLog
from storage.errors import LogRetirementKeyFingerprintConflictError
from storage.logs import LogIngestionCandidate, RetirementIdentityRepresentation
from storage.postgres.backend import PostgresTelemetryStore, _normalized_log_to_row
from storage.postgres.tables import (
    log_batch_ingestion_digests,
    log_retired_identities,
    normalized_logs,
)

RETIREMENT_KEY_A = b"\x11" * 32
RETIREMENT_KEY_B = b"\x22" * 32


def _digest(tenant_id: str, label: str) -> str:
    return hmac.new(
        b"test-digest-secret", f"{tenant_id}:{label}".encode(), hashlib.sha256
    ).hexdigest()


def _make_candidate(
    *,
    tenant_id: str = "tenant-a",
    project_id: str = "p1",
    application_id: str = "a1",
    log_id: str,
    body: str | None = "hello",
    severity_number: int | None = 9,
    retirement_keys: dict[str, bytes] | None = None,
    active_key_id: str = "k1",
    unsupported_body: bool = False,
) -> LogIngestionCandidate:
    now = datetime.now(timezone.utc)
    fields = RetirementFields(
        tenant_id=tenant_id,
        project_id=project_id,
        application_id=application_id,
        trace_id=None,
        span_id=None,
        time_unix_nano=None,
        observed_time_unix_nano=1,
        severity_number=severity_number,
        body=body,
    )
    keys = retirement_keys or {"k1": RETIREMENT_KEY_A}
    active_hmac = retirement_hmac(keys[active_key_id], fields)
    normalized = NormalizedLog(
        mapping_version="factlama-log-1",
        semconv_version="1.37.0",
        scope_mapping_version="credential-fixed",
        log_id=log_id,
        retirement_hmac=active_hmac,
        retirement_key_id=active_key_id,
        tenant_id=tenant_id,
        project_id=project_id,
        application_id=application_id,
        observed_time=now.isoformat(),
        event_time=None,
        effective_event_time=now.isoformat(),
        effective_event_time_source=EventTimeSource.OBSERVED_FALLBACK,
        severity=None,
        capture_mode=CaptureMode.METADATA_ONLY,
        body_status=ContentAvailability.NOT_CAPTURED,
    )
    content = LogContent(
        tenant_id=tenant_id,
        project_id=project_id,
        application_id=application_id,
        log_id=log_id,
        capture_mode=CaptureMode.METADATA_ONLY,
        captured_at=now.isoformat(),
        body_status=ContentAvailability.NOT_CAPTURED,
        body=None,
    )
    retirement_identity_aliases = tuple(
        (key_id, retirement_hmac(key, fields), RetirementIdentityRepresentation.CURRENT)
        for key_id, key in keys.items()
    )
    return LogIngestionCandidate(
        normalized_log=normalized,
        content=content,
        retirement_identity_aliases=retirement_identity_aliases,
        unsupported_body=unsupported_body,
    )


class TestCommitLogBatch:
    @pytest.mark.asyncio
    async def test_fresh_batch_persists_and_assigns_sequential_ingestion_seq(
        self, store: PostgresTelemetryStore, engine: AsyncEngine
    ) -> None:
        candidates = [
            _make_candidate(log_id="log-1"),
            _make_candidate(log_id="log-2"),
            _make_candidate(log_id="log-3"),
        ]
        result = await store.commit_log_batch(
            tenant_id="tenant-a",
            digest=_digest("tenant-a", "batch-1"),
            candidates=candidates,
            pre_rejected={},
        )
        assert result.replayed is False
        assert result.accepted_count == 3
        assert result.rejected == {}

        async with engine.connect() as conn:
            rows = (
                await conn.execute(
                    select(normalized_logs.c.log_id, normalized_logs.c.ingestion_seq)
                    .where(normalized_logs.c.tenant_id == "tenant-a")
                    .order_by(normalized_logs.c.ingestion_seq)
                )
            ).all()
        assert [row.ingestion_seq for row in rows] == [1, 2, 3]
        assert [row.log_id for row in rows] == ["log-1", "log-2", "log-3"]

    @pytest.mark.asyncio
    async def test_digest_replay_returns_original_outcome_without_reprocessing(
        self, store: PostgresTelemetryStore, engine: AsyncEngine
    ) -> None:
        digest = _digest("tenant-a", "batch-replay")
        first = await store.commit_log_batch(
            tenant_id="tenant-a",
            digest=digest,
            candidates=[_make_candidate(log_id="log-replay-1")],
            pre_rejected={},
        )
        assert first.replayed is False
        assert first.accepted_count == 1

        cached = await store.check_log_batch_digest(tenant_id="tenant-a", digest=digest)
        assert cached is not None
        assert cached.replayed is True
        assert cached.accepted_count == 1
        assert cached.duplicate_count == 1

        second = await store.commit_log_batch(
            tenant_id="tenant-a",
            digest=digest,
            candidates=[_make_candidate(log_id="log-replay-should-not-be-inserted")],
            pre_rejected={},
        )
        assert second.replayed is True
        assert second.accepted_count == 1

        async with engine.connect() as conn:
            count = (
                await conn.execute(
                    select(normalized_logs.c.log_id).where(
                        normalized_logs.c.tenant_id == "tenant-a"
                    )
                )
            ).all()
        assert len(count) == 1

    @pytest.mark.asyncio
    async def test_concurrent_duplicate_batch_submission_exactly_one_commits(
        self, store: PostgresTelemetryStore, engine: AsyncEngine
    ) -> None:
        digest = _digest("tenant-a", "concurrent-dup")

        async def _attempt(log_id: str):
            return await store.commit_log_batch(
                tenant_id="tenant-a",
                digest=digest,
                candidates=[_make_candidate(log_id=log_id)],
                pre_rejected={},
            )

        results = await asyncio.gather(_attempt("log-race-a"), _attempt("log-race-b"))
        replayed_flags = sorted(result.replayed for result in results)
        assert replayed_flags == [False, True]

        async with engine.connect() as conn:
            rows = (
                await conn.execute(
                    select(normalized_logs.c.log_id).where(
                        normalized_logs.c.tenant_id == "tenant-a"
                    )
                )
            ).all()
        assert len(rows) == 1

    @pytest.mark.asyncio
    async def test_retired_content_is_rejected_and_never_stored(
        self, store: PostgresTelemetryStore, engine: AsyncEngine
    ) -> None:
        candidate = _make_candidate(log_id="log-retired-1")
        key_id, retired_hmac = candidate.retirement_check_hmacs[0]
        async with engine.begin() as conn:
            await conn.execute(
                log_retired_identities.insert().values(
                    tenant_id="tenant-a",
                    project_id="p1",
                    application_id="a1",
                    key_id=key_id,
                    retirement_hmac=retired_hmac,
                    retired_at=datetime.now(timezone.utc),
                )
            )

        result = await store.commit_log_batch(
            tenant_id="tenant-a",
            digest=_digest("tenant-a", "batch-retired"),
            candidates=[candidate],
            pre_rejected={},
        )
        assert result.accepted_count == 0
        assert result.rejected == {LogIngestionRejectionReason.CONTENT_RETIRED: 1}

        async with engine.connect() as conn:
            rows = (
                await conn.execute(
                    select(normalized_logs.c.log_id).where(
                        normalized_logs.c.log_id == "log-retired-1"
                    )
                )
            ).all()
        assert rows == []

    @pytest.mark.asyncio
    async def test_ingestion_seq_is_contiguous_across_sequential_batches(
        self, store: PostgresTelemetryStore
    ) -> None:
        first = await store.commit_log_batch(
            tenant_id="tenant-seq",
            digest=_digest("tenant-seq", "b1"),
            candidates=[
                _make_candidate(tenant_id="tenant-seq", log_id="seq-1"),
                _make_candidate(tenant_id="tenant-seq", log_id="seq-2"),
            ],
            pre_rejected={},
        )
        second = await store.commit_log_batch(
            tenant_id="tenant-seq",
            digest=_digest("tenant-seq", "b2"),
            candidates=[_make_candidate(tenant_id="tenant-seq", log_id="seq-3")],
            pre_rejected={},
        )
        assert first.accepted_count == 2
        assert second.accepted_count == 1

    @pytest.mark.asyncio
    async def test_different_tenants_do_not_block_each_other(
        self, store: PostgresTelemetryStore
    ) -> None:
        results = await asyncio.gather(
            store.commit_log_batch(
                tenant_id="tenant-x",
                digest=_digest("tenant-x", "b1"),
                candidates=[_make_candidate(tenant_id="tenant-x", log_id="x-1")],
                pre_rejected={},
            ),
            store.commit_log_batch(
                tenant_id="tenant-y",
                digest=_digest("tenant-y", "b1"),
                candidates=[_make_candidate(tenant_id="tenant-y", log_id="y-1")],
                pre_rejected={},
            ),
        )
        assert all(result.accepted_count == 1 for result in results)

    @pytest.mark.asyncio
    async def test_pre_rejected_counts_are_merged_and_survive_replay(
        self, store: PostgresTelemetryStore
    ) -> None:
        digest = _digest("tenant-a", "batch-pre-rejected")
        fresh = await store.commit_log_batch(
            tenant_id="tenant-a",
            digest=digest,
            candidates=[],
            pre_rejected={LogIngestionRejectionReason.AMBIGUOUS_SCOPE_MAPPING: 2},
        )
        assert fresh.rejected == {LogIngestionRejectionReason.AMBIGUOUS_SCOPE_MAPPING: 2}

        replayed = await store.check_log_batch_digest(tenant_id="tenant-a", digest=digest)
        assert replayed is not None
        assert replayed.rejected == {LogIngestionRejectionReason.AMBIGUOUS_SCOPE_MAPPING: 2}


class TestLogRetirementKeyFingerprintState:
    @pytest.mark.asyncio
    async def test_fresh_database_has_empty_required_key_ids(
        self, store: PostgresTelemetryStore
    ) -> None:
        state = await store.get_log_retirement_key_fingerprint_state()
        assert state.required_key_ids == frozenset()
        assert state.known_fingerprints == {}

    @pytest.mark.asyncio
    async def test_register_and_read_back_fingerprints(self, store: PostgresTelemetryStore) -> None:
        await store.register_log_retirement_key_fingerprints({"k1": "fp-1", "k2": "fp-2"})
        state = await store.get_log_retirement_key_fingerprint_state()
        assert state.known_fingerprints == {"k1": "fp-1", "k2": "fp-2"}

    @pytest.mark.asyncio
    async def test_required_key_ids_union_retired_and_live_normalized_logs(
        self, store: PostgresTelemetryStore, engine: AsyncEngine
    ) -> None:
        await store.commit_log_batch(
            tenant_id="tenant-fp",
            digest=_digest("tenant-fp", "b1"),
            candidates=[
                _make_candidate(tenant_id="tenant-fp", log_id="fp-live-1", active_key_id="k1")
            ],
            pre_rejected={},
        )
        async with engine.begin() as conn:
            await conn.execute(
                log_retired_identities.insert().values(
                    tenant_id="tenant-fp",
                    project_id="p1",
                    application_id="a1",
                    key_id="k-retired-only",
                    retirement_hmac="deadbeef",
                    retired_at=datetime.now(timezone.utc),
                )
            )
        state = await store.get_log_retirement_key_fingerprint_state()
        assert state.required_key_ids == frozenset({"k1", "k-retired-only"})

    @pytest.mark.asyncio
    async def test_required_key_ids_include_alias_only_keys(
        self, store: PostgresTelemetryStore
    ) -> None:
        """Independent review (2026-11-23): a key that only ever backs a
        non-active ALIAS for a live record (never the active key for any
        row) must still be required -- removing it would silently
        disable resurrection prevention for that alias forever."""
        keys = {"k1": RETIREMENT_KEY_A, "k2": RETIREMENT_KEY_B}
        await store.commit_log_batch(
            tenant_id="tenant-alias",
            digest=_digest("tenant-alias", "b1"),
            candidates=[
                _make_candidate(
                    tenant_id="tenant-alias",
                    log_id="alias-1",
                    retirement_keys=keys,
                    active_key_id="k1",
                )
            ],
            pre_rejected={},
        )
        state = await store.get_log_retirement_key_fingerprint_state()
        assert state.required_key_ids == frozenset({"k1", "k2"})


class TestConcurrentKeyRegistration:
    @pytest.mark.asyncio
    async def test_concurrent_different_key_material_cannot_both_pass_startup(
        self, store: PostgresTelemetryStore
    ) -> None:
        """Independent review (2026-11-23): two concurrent collector
        startups can both read an empty/absent fingerprint record for
        the same genuinely-unreferenced key_id before either registers,
        and each decide to register their OWN (different) configured
        material under it. Exactly one must fail -- never both silently
        succeeding with different material than what got persisted."""
        arrivals = 0
        ready = asyncio.Event()

        class SimultaneousStartup:
            async def get_log_retirement_key_fingerprint_state(self):
                nonlocal arrivals
                state = await store.get_log_retirement_key_fingerprint_state()
                arrivals += 1
                if arrivals == 2:
                    ready.set()
                await asyncio.wait_for(ready.wait(), 5)
                return state

            async def register_log_retirement_key_fingerprints(self, values):
                await store.register_log_retirement_key_fingerprints(values)

        results = await asyncio.gather(
            _enforce_log_retirement_key_completeness(SimultaneousStartup(), {"k1": b"a" * 32}),
            _enforce_log_retirement_key_completeness(SimultaneousStartup(), {"k1": b"b" * 32}),
            return_exceptions=True,
        )
        exceptions = [result for result in results if isinstance(result, Exception)]
        assert len(exceptions) == 1, results
        assert isinstance(exceptions[0], LogRetirementKeyFingerprintConflictError)


class TestLogBatchDigestExpiry:
    @pytest.mark.asyncio
    async def test_expired_digest_is_not_a_replay(
        self, store: PostgresTelemetryStore, engine: AsyncEngine
    ) -> None:
        digest = _digest("tenant-a", "expiry-1")
        await store.commit_log_batch(
            tenant_id="tenant-a",
            digest=digest,
            candidates=[_make_candidate(log_id="log-expiry-1")],
            pre_rejected={},
        )
        async with engine.begin() as conn:
            await conn.execute(
                update(log_batch_ingestion_digests).values(
                    expires_at=datetime.now(timezone.utc) - timedelta(days=1)
                )
            )
        assert await store.check_log_batch_digest(tenant_id="tenant-a", digest=digest) is None

    @pytest.mark.asyncio
    async def test_expired_digest_can_be_committed_again(
        self, store: PostgresTelemetryStore, engine: AsyncEngine
    ) -> None:
        digest = _digest("tenant-a", "expiry-2")
        await store.commit_log_batch(
            tenant_id="tenant-a",
            digest=digest,
            candidates=[_make_candidate(log_id="log-expiry-2a")],
            pre_rejected={},
        )
        async with engine.begin() as conn:
            await conn.execute(
                update(log_batch_ingestion_digests).values(
                    expires_at=datetime.now(timezone.utc) - timedelta(days=1)
                )
            )
        result = await store.commit_log_batch(
            tenant_id="tenant-a",
            digest=digest,
            candidates=[_make_candidate(log_id="log-expiry-2b")],
            pre_rejected={},
        )
        assert not result.replayed
        assert result.accepted_count == 1

    @pytest.mark.asyncio
    async def test_concurrent_commits_against_the_same_expired_digest_do_not_double_insert(
        self, store: PostgresTelemetryStore, engine: AsyncEngine
    ) -> None:
        digest = _digest("tenant-a", "expiry-3")
        await store.commit_log_batch(
            tenant_id="tenant-a",
            digest=digest,
            candidates=[_make_candidate(log_id="log-expiry-3a")],
            pre_rejected={},
        )
        async with engine.begin() as conn:
            await conn.execute(
                update(log_batch_ingestion_digests).values(
                    expires_at=datetime.now(timezone.utc) - timedelta(days=1)
                )
            )

        async def _attempt(log_id: str):
            return await store.commit_log_batch(
                tenant_id="tenant-a",
                digest=digest,
                candidates=[_make_candidate(log_id=log_id)],
                pre_rejected={},
            )

        results = await asyncio.gather(_attempt("log-expiry-3b"), _attempt("log-expiry-3c"))
        replayed_flags = sorted(result.replayed for result in results)
        assert replayed_flags == [False, True]


class TestLiveRecordKeyInventory:
    @pytest.mark.asyncio
    async def test_live_record_without_alias_cannot_disappear_from_required_key_inventory(
        self, store: PostgresTelemetryStore, engine: AsyncEngine
    ) -> None:
        """Independent review follow-up (2026-11-23): a live
        `normalized_logs` row with NO corresponding
        `log_retirement_identity_aliases` rows at all (a pre-alias
        legacy row, or any row whose alias write failed/was never
        reached) must not become invisible to the fail-closed
        completeness gate just because the alias table has nothing for
        it -- `normalized_logs.retirement_key_id` must remain its own,
        independent source in the union, never subsumed by the alias
        table."""
        candidate = _make_candidate(log_id="legacy-live")
        async with engine.begin() as conn:
            await conn.execute(
                normalized_logs.insert().values(
                    **_normalized_log_to_row(
                        candidate.normalized_log, 1, datetime.now(timezone.utc)
                    )
                )
            )
        with pytest.raises(LogRetirementKeyCompletenessError):
            await _enforce_log_retirement_key_completeness(store, {"new": b"n" * 32})


class TestLogBatchDigestCleanup:
    @pytest.mark.asyncio
    async def test_cleanup_is_bounded_by_limit(
        self, store: PostgresTelemetryStore, engine: AsyncEngine
    ) -> None:
        """Independent review follow-up (2026-11-23): one call must
        never delete an unbounded backlog in a single transaction --
        bounded by `limit`, with the caller re-invoking for the rest."""
        now = datetime.now(timezone.utc)
        expired = now - timedelta(days=1)
        async with engine.begin() as conn:
            for i in range(5):
                await conn.execute(
                    log_batch_ingestion_digests.insert().values(
                        tenant_id="tenant-cleanup",
                        digest=hashlib.sha256(f"cleanup-{i}".encode()).hexdigest(),
                        first_seen_at=now,
                        expires_at=expired,
                        original_accepted_count=0,
                        original_unsupported_body_count=0,
                        original_rejected_json={},
                    )
                )
        deleted_first = await store.delete_expired_log_batch_digests(before=now, limit=2)
        assert deleted_first == 2
        deleted_second = await store.delete_expired_log_batch_digests(before=now, limit=10)
        assert deleted_second == 3
        deleted_third = await store.delete_expired_log_batch_digests(before=now, limit=10)
        assert deleted_third == 0

    @pytest.mark.asyncio
    async def test_cleanup_racing_concurrent_digest_reclamation_is_safe(
        self, store: PostgresTelemetryStore, engine: AsyncEngine
    ) -> None:
        """Independent review follow-up (2026-11-23): cleanup must be
        tested alongside the concurrency it can race against -- a
        `commit_log_batch` call reclaiming the SAME expired digest row
        at the same time cleanup is trying to delete it. Neither call
        may raise, and whatever state survives must be internally
        consistent, regardless of which operation's effect won."""
        digest = _digest("tenant-a", "cleanup-race")
        await store.commit_log_batch(
            tenant_id="tenant-a",
            digest=digest,
            candidates=[_make_candidate(log_id="cleanup-race-pre")],
            pre_rejected={},
        )
        now = datetime.now(timezone.utc)
        async with engine.begin() as conn:
            await conn.execute(
                update(log_batch_ingestion_digests).values(expires_at=now - timedelta(days=1))
            )

        results = await asyncio.gather(
            store.delete_expired_log_batch_digests(before=now),
            store.commit_log_batch(
                tenant_id="tenant-a",
                digest=digest,
                candidates=[_make_candidate(log_id="cleanup-race-post")],
                pre_rejected={},
            ),
            return_exceptions=True,
        )
        assert not any(isinstance(result, Exception) for result in results), results
        commit_result = results[1]
        assert commit_result.accepted_count == 1

        async with engine.connect() as conn:
            row = (
                await conn.execute(
                    select(log_batch_ingestion_digests).where(
                        log_batch_ingestion_digests.c.tenant_id == "tenant-a",
                        log_batch_ingestion_digests.c.digest == digest,
                    )
                )
            ).first()
        # Independent review follow-up #2 (2026-11-23): whichever
        # ordering won, the row must still EXIST -- a reclaim committing
        # a fresh, non-expired row must never be deleted by a concurrent
        # cleanup call just because it matched at THAT call's own
        # selection time. (The original version of this test only
        # checked the row's shape "if it still exists at all," which
        # silently tolerated exactly the bug this asserts against now --
        # a lenient assertion is not the same as a passing one.)
        assert row is not None
        assert row.original_accepted_count == 1
        assert row.expires_at > now

    @pytest.mark.asyncio
    async def test_cleanup_must_not_delete_concurrently_refreshed_digest(
        self, store: PostgresTelemetryStore, engine: AsyncEngine
    ) -> None:
        """Independent review follow-up #2 (2026-11-23): a deterministic
        reproduction (not left to `asyncio.gather` scheduling chance) --
        forces `delete_expired_log_batch_digests` to select the expired
        row, then block on the row lock a concurrent `commit_log_batch`
        reclaim already holds, confirmed via `pg_stat_activity` before
        releasing the reclaim. The DELETE must recheck expiry against
        the row's NEW (just-reclaimed, non-expired) state rather than
        deleting it on the strength of its own stale, already-selected
        candidate list."""
        digest = "d" * 64
        await store.commit_log_batch(
            tenant_id="tenant-a",
            digest=digest,
            candidates=[_make_candidate(log_id="cleanup-followup-first")],
            pre_rejected={},
        )
        now = datetime.now(timezone.utc)
        async with engine.begin() as conn:
            await conn.execute(
                update(log_batch_ingestion_digests).values(expires_at=now - timedelta(days=1))
            )

        reserved = asyncio.Event()
        release = asyncio.Event()
        original = store._insert_log_batch_candidates

        async def paused(*args, **kwargs):
            reserved.set()
            await asyncio.wait_for(release.wait(), 10)
            return await original(*args, **kwargs)

        store._insert_log_batch_candidates = paused
        reclaim = asyncio.create_task(
            store.commit_log_batch(
                tenant_id="tenant-a",
                digest=digest,
                candidates=[_make_candidate(log_id="cleanup-followup-second")],
                pre_rejected={},
            )
        )
        try:
            await asyncio.wait_for(reserved.wait(), 5)
            cleanup = asyncio.create_task(store.delete_expired_log_batch_digests(before=now))
            try:
                async with engine.connect() as conn:
                    waiting = False
                    for _ in range(100):
                        waiting = await conn.scalar(
                            text(
                                """
                            SELECT count(*) FROM pg_stat_activity
                            WHERE wait_event_type = 'Lock'
                            AND query LIKE 'DELETE FROM log_batch_ingestion_digests%'
                            """
                            )
                        )
                        if waiting:
                            break
                        await asyncio.sleep(0.02)
                    assert waiting, "cleanup never reached the contested row lock"
            finally:
                release.set()
                await asyncio.gather(reclaim, cleanup)
        finally:
            store._insert_log_batch_candidates = original
        assert await store.check_log_batch_digest(tenant_id="tenant-a", digest=digest) is not None

    @pytest.mark.asyncio
    @pytest.mark.parametrize("bad_limit", [-1, 0, 1_000_000_000])
    async def test_rejects_a_limit_outside_the_allowed_range(
        self, store: PostgresTelemetryStore, bad_limit: int
    ) -> None:
        """Independent review follow-up #2 (2026-11-23): the storage
        layer must enforce the same bound the HTTP route validates --
        defense in depth for any future direct caller of this Protocol
        method, not only requests that happen to go through the route."""
        with pytest.raises(ValueError):
            await store.delete_expired_log_batch_digests(
                before=datetime.now(timezone.utc), limit=bad_limit
            )
