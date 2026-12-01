"""ADR-025 Phase 4: readiness and the restore schema gate must agree with
the WRITE PATH, not with a prediction about it.

Independent review (2026-11-28, round 7, finding 5, High). Catalog
predicates had been wrong three rounds running -- a missing non-partial
check, then a missing immediate check, then the discovery that PostgreSQL
16 rejects the alias insert when BOTH an immediate and a deferrable
matching constraint exist, a case the previous version asserted was fine
on my reasoning rather than on a trial. Readiness also passed with the
0015 guard column missing, and with a table in an earlier search_path
schema shadowing the one that supplied `representation`.

So these tests compare readiness against the real statements, and the
check itself now executes those statements in a rolled-back savepoint.
"""

import pytest
from sqlalchemy import text
from sqlalchemy.exc import ProgrammingError

from storage.postgres.engine import SchemaIncompatibleError, check_ready
from tests.conformance.test_log_ingestion_storage import _make_candidate


async def _real_insert_works(store, engine) -> bool:
    """Does the ACTUAL write path succeed? This is the ground truth
    readiness is supposed to predict."""
    import uuid

    try:
        await store.commit_log_batch(
            tenant_id="tenant-a",
            digest=f"d-{uuid.uuid4().hex}",
            candidates=[_make_candidate(log_id=f"log-{uuid.uuid4().hex}")],
            pre_rejected={},
        )
    except Exception:
        return False
    return True


async def test_both_immediate_and_deferrable_constraints(store, engine):
    """5a: PostgreSQL 16 rejects the real alias insert when BOTH an
    immediate and a deferrable matching constraint exist -- readiness
    passed anyway."""
    async with engine.begin() as conn:
        await conn.execute(
            text(
                "ALTER TABLE log_retirement_identity_aliases "
                "ADD CONSTRAINT alias_deferrable UNIQUE (log_id, key_id, retirement_hmac) "
                "DEFERRABLE INITIALLY IMMEDIATE"
            )
        )
    insert_ok = await _real_insert_works(store, engine)
    ready = True
    try:
        await check_ready(engine)
    except SchemaIncompatibleError:
        ready = False
    assert ready == insert_ok, f"readiness said {ready} but the real insert said {insert_ok}"


async def test_missing_0015_guard_column(store, engine):
    """5b: readiness passed with log_retired_identities.match_rule gone.

    Asserted as "readiness rejects AND a real write-path statement that
    needs the column really does fail" -- not as "readiness agrees with
    one arbitrarily chosen statement". The ingestion insert alone does
    not reference the column, so an equality assertion against it would
    have called the correct rejection a false positive."""
    async with engine.begin() as conn:
        await conn.execute(text("ALTER TABLE log_retired_identities DROP COLUMN match_rule"))

    with pytest.raises(SchemaIncompatibleError) as rejected:
        await check_ready(engine)
    assert "match_rule" in str(rejected.value)

    # And the rejection is justified: the guard insert the write path
    # actually emits cannot execute on this schema.
    from storage.postgres.schema_compatibility import _write_path_probes

    guard_probe = next(p for p in _write_path_probes() if "log_retired_identities" in p.label)
    with pytest.raises(ProgrammingError):
        async with engine.begin() as conn:
            await conn.execute(guard_probe.statement)


async def test_a_shadowing_alias_table(store, engine):
    """5c: a table in an earlier search_path schema shadows the one that
    supplied `representation`; readiness resolved columns on a different
    relation than the index check."""
    async with engine.begin() as conn:
        await conn.execute(text("CREATE SCHEMA shadow"))
        # Same name, same unique index, but NO representation column.
        await conn.execute(
            text(
                "CREATE TABLE shadow.log_retirement_identity_aliases ("
                "log_id varchar(128), key_id varchar(128), tenant_id varchar(128),"
                "project_id varchar(128), application_id varchar(128),"
                "retirement_hmac varchar(128),"
                "PRIMARY KEY (log_id, key_id, retirement_hmac))"
            )
        )
        await conn.execute(text("SET search_path TO shadow, public"))

    async with engine.connect() as conn:
        await conn.execute(text("SET search_path TO shadow, public"))
        from storage.postgres.schema_compatibility import write_path_schema_problems

        problems = await write_path_schema_problems(conn)
    assert problems, (
        "readiness must reject a schema whose resolved alias table lacks representation"
    )
