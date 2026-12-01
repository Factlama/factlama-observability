"""Does this database's schema actually support the writes this build
performs?

Independent review (2026-11-27, round 4, finding 2, High): a restore
candidate still carrying the pre-0013 alias constraint reconciled cleanly
and was promoted. Nothing in the restore workflow had any opinion about
the candidate's SCHEMA -- only about its identity markers, its retirement
journal and its key provenance -- and `check_ready`'s `SELECT 1` cannot
see a missing index either, so the Collector reported ready and then
failed every `/v1/logs` request with 503 once real traffic arrived. The
database was intact and correctly reconciled; it simply could not accept
the insert this build emits.

The checks here are deliberately CAPABILITY checks against the live
catalog, not a comparison of `alembic_version` against an expected label:

- The failure that actually occurred was a missing unique index backing an
  `ON CONFLICT` target. That is what must be verified, and it is what an
  operator must fix -- a revision string is a proxy that can be stamped
  without the DDL having run (a hand-repaired database, a partially
  applied migration, a dump restored without its indexes).
- Each requirement names the revision that introduces it anyway, so the
  error tells an operator exactly which migration to run.

`alembic_version` is still REPORTED in the error when it can be read,
because "you are on 0012, you need 0013" is the fastest actionable
message -- it is just never the thing being trusted.
"""

from dataclasses import dataclass
from datetime import datetime, timezone

from asyncpg import PostgresError  # type: ignore[import-untyped]
from sqlalchemy import text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine
from sqlalchemy.sql import Executable

from storage.logs import RetirementIdentityRepresentation, RetirementMatchRule
from storage.postgres.guard_statements import build_guard_upsert
from storage.postgres.tables import (
    candidate_reconciliation_attempt,
    log_retirement_identity_aliases,
)

_ALIAS_TABLE = "log_retirement_identity_aliases"
_GUARD_TABLE = "log_retired_identities"


@dataclass(frozen=True)
class RequiredUniqueIndex:
    """A unique index this build's write path needs, because it is an
    `ON CONFLICT` target. PostgreSQL rejects an `ON CONFLICT (cols)`
    whose columns have no matching unique index, at statement time -- so
    a database missing one fails every affected insert while looking
    perfectly healthy to any connectivity probe."""

    table: str
    columns: tuple[str, ...]
    introduced_by: str
    needed_for: str


@dataclass(frozen=True)
class RequiredColumn:
    table: str
    column: str
    introduced_by: str
    needed_for: str


REQUIRED_UNIQUE_INDEXES: tuple[RequiredUniqueIndex, ...] = (
    RequiredUniqueIndex(
        table=_ALIAS_TABLE,
        columns=("log_id", "key_id", "retirement_hmac"),
        introduced_by="0013",
        needed_for=(
            "every accepted log record's retirement-identity aliases "
            "(commit_log_batch's ON CONFLICT target)"
        ),
    ),
)

REQUIRED_COLUMNS: tuple[RequiredColumn, ...] = (
    RequiredColumn(
        table=_GUARD_TABLE,
        column="match_rule",
        introduced_by="0015",
        needed_for=(
            "telling an exact retirement guard from a pre-rollout compatibility one, "
            "which both the ingestion guard lookup and every guard insert reference"
        ),
    ),
    RequiredColumn(
        table=_ALIAS_TABLE,
        column="representation",
        introduced_by="0014",
        needed_for=(
            "distinguishing a record's own identity from the imprecise pre-item-2 "
            "shape, without which deleting one record retires unrelated records"
        ),
    ),
)

_UNIQUE_INDEX_SQL = text(
    """
    SELECT 1
    FROM pg_index i
    -- Independent review (2026-11-27, round 6): resolve the SAME
    -- relation the Collector's insert resolves. Matching on relname
    -- plus `current_schemas(false)` could match a table in a LATER
    -- search_path entry than the one the statement actually binds;
    -- `to_regclass` applies the identical resolution rules.
    WHERE i.indrelid = to_regclass(:table)
      AND i.indisunique
      AND i.indisvalid
      AND i.indisready
      -- Round 6, finding 3, High: `ON CONFLICT` requires an IMMEDIATE
      -- arbiter. A DEFERRABLE unique constraint's index has
      -- `indimmediate = false`, and PostgreSQL rejects the write
      -- outright -- readiness returned 200 while ingestion returned
      -- 503. A schema carrying both a deferrable and an immediate
      -- constraint on these columns is still fine, which is why this
      -- is a filter rather than a uniqueness assertion over indexes.
      AND i.indimmediate
      -- Independent review (2026-11-27, round 5, finding 3, High): an
      -- index on exactly the right columns is not necessarily one
      -- PostgreSQL will ARBITRATE an unqualified `ON CONFLICT (cols)`
      -- with. A PARTIAL index (`indpred`) qualifies only if the
      -- statement carries a matching WHERE clause, and this build's
      -- insert carries none; an EXPRESSION index (`indexprs`) indexes
      -- computed values, not these columns. Either one passed the
      -- earlier column-set check while ingestion still failed, so
      -- readiness reported 200 against a database returning 503.
      AND i.indpred IS NULL
      AND i.indexprs IS NULL
      AND i.indnkeyatts = :column_count
      AND (
          SELECT array_agg(a.attname::text ORDER BY a.attname)
          FROM unnest(i.indkey[0:i.indnkeyatts - 1]) AS k(attnum)
          JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
      ) = :sorted_columns
    LIMIT 1
    """
)

_COLUMN_SQL = text(
    """
    SELECT 1
    FROM pg_attribute a
    -- Independent review (2026-11-28, round 7, finding 5, High):
    -- resolved on the SAME relation as every other check here, via
    -- `to_regclass`. The previous version queried
    -- `information_schema.columns` filtered by
    -- `table_schema = ANY (current_schemas(false))`, which matches a
    -- same-named table in ANY schema on the search path -- so a table in
    -- an earlier schema could shadow the one the insert binds while a
    -- LATER one still supplied the column, and readiness passed against a
    -- relation the write path never touches.
    WHERE a.attrelid = to_regclass(:table)
      AND a.attname = :column
      AND a.attnum > 0
      AND NOT a.attisdropped
    LIMIT 1
    """
)

_REVISION_SQL = text("SELECT version_num FROM alembic_version LIMIT 1")


_PROBE_SENTINEL = "__factlama_schema_probe__"
"""Every value a write probe inserts is this constant or another literal
defined here -- never tenant data, a real identity, or anything derived
from a request. A database error raised by a probe can therefore only
echo these constants back, which is what makes it safe to surface
verbatim to an operator."""


@dataclass(frozen=True)
class WritePathProbe:
    """One statement the write path actually emits, executed for real
    inside a SAVEPOINT that is always rolled back.

    Independent review (2026-11-28, round 7, finding 5, High) is the
    reason this exists at all. Catalog predicates had now been wrong
    three rounds running -- first a missing non-partial check, then a
    missing immediate check, and then the discovery that PostgreSQL 16
    rejects this insert when BOTH an immediate and a deferrable matching
    constraint exist, a case the previous version asserted was fine
    because I reasoned about it instead of trying it. The review's
    instruction was direct: "Check the arbiter the actual insert uses."

    So the check no longer predicts what PostgreSQL will accept; it asks
    PostgreSQL. The statements below are built from the SAME table
    objects and the SAME `on_conflict_do_nothing` arbiters the write path
    uses, so a change to the write path changes the probe with it rather
    than silently drifting from it."""

    label: str
    statement: Executable
    needed_for: str
    required_before_claim: bool = False
    """Whether this capability must hold BEFORE a reconciliation runner
    claims the candidate. Round 8, finding 5: the claim itself needs
    migration 0017's fence table, and readiness used to pass with it
    absent -- so that one statement is verified earlier than the rest,
    which are verified before any replay work instead."""


def _write_path_probes() -> tuple[WritePathProbe, ...]:
    return (
        WritePathProbe(
            label="log_retirement_identity_aliases ON CONFLICT insert",
            statement=pg_insert(log_retirement_identity_aliases)
            .values(
                log_id=_PROBE_SENTINEL,
                key_id=_PROBE_SENTINEL,
                tenant_id=_PROBE_SENTINEL,
                project_id=_PROBE_SENTINEL,
                application_id=_PROBE_SENTINEL,
                retirement_hmac=_PROBE_SENTINEL,
                representation=RetirementIdentityRepresentation.CURRENT.value,
            )
            .on_conflict_do_nothing(index_elements=["log_id", "key_id", "retirement_hmac"]),
            needed_for="every accepted log record's retirement-identity aliases",
        ),
        WritePathProbe(
            label="log_retired_identities guard upsert (both match rules)",
            # Round 8, finding 5: the SAME statement builder the
            # retirement write path uses, exercising BOTH match rules.
            # The previous probe hand-built `DO NOTHING` with `EXACT`
            # only, so readiness passed a database carrying a constraint
            # that rejects a real COMPATIBILITY guard -- the probe was
            # testing a statement runtime never emits.
            statement=build_guard_upsert(
                [
                    {
                        "tenant_id": _PROBE_SENTINEL,
                        "project_id": _PROBE_SENTINEL,
                        "application_id": _PROBE_SENTINEL,
                        "key_id": _PROBE_SENTINEL,
                        "retirement_hmac": f"{_PROBE_SENTINEL}-{rule.value}",
                        "retired_at": datetime(2000, 1, 1, tzinfo=timezone.utc),
                        "match_rule": rule.value,
                    }
                    for rule in RetirementMatchRule
                ]
            ),
            needed_for="every permanent retirement guard a deletion installs",
        ),
        WritePathProbe(
            label="candidate_reconciliation_attempt claim upsert",
            # Round 8, finding 5: readiness passed with migration 0017's
            # attempt table absent entirely -- the table that fences a
            # superseded runner out of a promoted candidate. The restore
            # gate checks this BEFORE claiming, because claiming is the
            # first thing that needs it.
            statement=pg_insert(candidate_reconciliation_attempt)
            .values(
                candidate_incarnation_id=_PROBE_SENTINEL,
                session_id=_PROBE_SENTINEL,
                attempt_id=_PROBE_SENTINEL,
                attempt_seq=1,
                claimed_at=datetime(2000, 1, 1, tzinfo=timezone.utc),
            )
            .on_conflict_do_update(
                index_elements=["candidate_incarnation_id"],
                set_={"attempt_id": _PROBE_SENTINEL},
                where=candidate_reconciliation_attempt.c.attempt_seq < 1,
            ),
            needed_for="fencing a superseded reconciliation runner out of this candidate",
            required_before_claim=True,
        ),
    )


async def verify_candidate_fence_schema(engine: AsyncEngine) -> tuple[str, ...]:
    """Verify only the capabilities a reconciliation CLAIM itself needs.

    Round 8, finding 5: "Check 0017 before claiming the candidate." The
    claim writes `candidate_reconciliation_attempt`, so a candidate
    missing that table cannot be fenced at all -- and an unfenced
    candidate is exactly how a superseded runner destroyed live
    ciphertext. Checked before the claim rather than with the rest of the
    gate, which runs before any replay work."""
    async with engine.connect() as conn:
        try:
            problems = [
                problem
                for probe in _write_path_probes()
                if probe.required_before_claim
                for problem in await _probe_one(conn, probe)
            ]
        finally:
            await conn.rollback()
    return tuple(problems)


async def _probe_one(conn: AsyncConnection, probe: WritePathProbe) -> list[str]:
    savepoint = await conn.begin_nested()
    try:
        await conn.execute(probe.statement)
    except (SQLAlchemyError, OSError, PostgresError) as exc:
        return [
            f"the write path's own {probe.label} is rejected by this database "
            f"({type(exc).__name__}: {exc}). It is required for {probe.needed_for}, "
            "so every such write will fail until the schema is corrected."
        ]
    finally:
        await savepoint.rollback()
    return []


async def _probe_problems(conn: AsyncConnection) -> list[str]:
    """Execute each write probe inside its own SAVEPOINT and roll it
    back. Nothing is ever committed: the savepoint is rolled back on
    success as well as on failure, and `verify_write_path_schema` rolls
    the enclosing transaction back too.

    A probe that raises is reported with the database's own message,
    which is the actionable part -- "there is no unique or exclusion
    constraint matching the ON CONFLICT specification" tells an operator
    exactly what to fix, and no tenant data can appear in it because
    every value inserted is a constant defined above."""
    problems: list[str] = []
    for probe in _write_path_probes():
        problems.extend(await _probe_one(conn, probe))
    return problems


async def read_schema_revision(conn: AsyncConnection) -> str | None:
    """This database's stamped Alembic revision, or `None` if the table
    is absent or empty. Reported for operator actionability only -- never
    used as the compatibility decision itself."""
    try:
        return (await conn.execute(_REVISION_SQL)).scalar()
    except Exception:
        # A database with no alembic_version at all is a legitimate state
        # to report on (it still gets the capability findings below); the
        # missing revision simply cannot be named.
        return None


async def write_path_schema_problems(conn: AsyncConnection) -> tuple[str, ...]:
    """Every way this database's schema cannot support this build's write
    path, as operator-actionable sentences. Empty means compatible.

    Each message names only this module's OWN declared constants and the
    live catalog's answer about them -- no caller-supplied or
    tenant-supplied value is ever interpolated, so these are safe to log
    verbatim."""
    problems: list[str] = []
    for required in REQUIRED_UNIQUE_INDEXES:
        found = (
            await conn.execute(
                _UNIQUE_INDEX_SQL,
                {
                    "table": required.table,
                    "column_count": len(required.columns),
                    "sorted_columns": sorted(required.columns),
                },
            )
        ).first()
        if found is None:
            problems.append(
                f"table {required.table!r} has no unique index on "
                f"({', '.join(required.columns)}) that can arbitrate an unqualified "
                f"ON CONFLICT -- it must be valid, immediate, non-partial and "
                f"non-expression, which "
                f"migration {required.introduced_by} creates. It is the ON CONFLICT target "
                f"for {required.needed_for}, so every such insert will fail until it exists."
            )
    for column in REQUIRED_COLUMNS:
        found = (
            await conn.execute(_COLUMN_SQL, {"table": column.table, "column": column.column})
        ).first()
        if found is None:
            problems.append(
                f"table {column.table!r} has no {column.column!r} column, which migration "
                f"{column.introduced_by} adds. It is required for {column.needed_for}."
            )
    # The empirical check runs LAST, and only when the structural checks
    # found nothing: a probe against a table missing a declared column
    # would fail for that reason and bury the clearer diagnostic.
    if not problems:
        problems.extend(await _probe_problems(conn))
    return tuple(problems)


async def verify_write_path_schema(engine: AsyncEngine) -> tuple[str, ...]:
    """`write_path_schema_problems` on a fresh connection, with the
    stamped revision appended to the first problem for actionability."""
    async with engine.connect() as conn:
        # ALWAYS rolled back -- the write probes really do insert, and
        # nothing they touch may survive.
        try:
            problems = await write_path_schema_problems(conn)
            if not problems:
                return ()
            revision = await read_schema_revision(conn)
        finally:
            await conn.rollback()
    stamped = (
        f"this database is stamped at Alembic revision {revision!r}"
        if revision is not None
        else "this database has no readable alembic_version row"
    )
    return (*problems, f"{stamped} -- run the storage migrations to head.")
