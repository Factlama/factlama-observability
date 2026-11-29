"""Migrations 0013/0014 must refuse to discard retirement-identity
information, against real PostgreSQL.

Independent review (2026-11-27, round 4, finding 3): the original
`downgrade` collapsed each `(log_id, key_id)` group to its
lexicographically lowest `retirement_hmac` so the narrow primary key
could be recreated. The reviewer ran the downgrade and a re-upgrade and
confirmed the surviving row can be the one NOT referenced by
`normalized_logs.retirement_hmac` -- permanently discarding the identity
the live record actually carries.

Driving the real migration function (not a copy of its SQL) through
Alembic's own `Operations` context on a real connection, since the
refusal has to hold for the code an operator actually runs. `run_sync`
supplies the sync connection Alembic needs from this repo's asyncpg
engine, the same bridge `storage/migrations/env.py` itself uses.
"""

import importlib.util
import sys
from pathlib import Path

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import delete, insert, select

from storage.logs import RetirementIdentityRepresentation
from storage.postgres.tables import log_retirement_identity_aliases

_VERSIONS = Path(__file__).resolve().parents[2] / "storage" / "migrations" / "versions"
_MIGRATION_PATH = _VERSIONS / "0013_adr025_item2_alias_identity_pk.py"
_MIGRATION_0014_PATH = _VERSIONS / "0014_adr025_alias_representation.py"


def _load_migration(path=None, name="adr025_migration_0013"):
    spec = importlib.util.spec_from_file_location(name, path or _MIGRATION_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    # Registered before exec so any dataclass/annotation resolution
    # inside the module can find its own __module__ (the same
    # requirement `test_log_structured_capture_reference_conformance.py`
    # documents for the reference loader).
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def _run_downgrade(sync_conn) -> None:
    context = MigrationContext.configure(sync_conn)
    with Operations.context(context):
        _load_migration().downgrade()


def _run_0014_downgrade(sync_conn) -> None:
    context = MigrationContext.configure(sync_conn)
    with Operations.context(context):
        _load_migration(_MIGRATION_0014_PATH, "adr025_migration_0014").downgrade()


async def _seed_alias(engine, *, log_id: str, hmac: str, representation) -> None:
    async with engine.begin() as conn:
        await conn.execute(
            insert(log_retirement_identity_aliases).values(
                log_id=log_id,
                key_id="k1",
                tenant_id="tenant-a",
                project_id="p1",
                application_id="a1",
                retirement_hmac=hmac,
                representation=representation.value,
            )
        )


async def _alias_hmacs(engine, log_id: str) -> set[str]:
    async with engine.connect() as conn:
        rows = (
            await conn.execute(
                select(log_retirement_identity_aliases.c.retirement_hmac).where(
                    log_retirement_identity_aliases.c.log_id == log_id
                )
            )
        ).all()
    return {row.retirement_hmac for row in rows}


async def _primary_key_columns(engine) -> list[str]:
    def _inspect(sync_conn):
        from sqlalchemy import inspect

        return inspect(sync_conn).get_pk_constraint("log_retirement_identity_aliases")[
            "constrained_columns"
        ]

    async with engine.connect() as conn:
        return await conn.run_sync(_inspect)


async def test_downgrade_refuses_to_discard_a_second_identity(engine) -> None:
    """The record carries its own structured identity AND its pre-item-2
    representation -- exactly what 0013 exists to permit, and exactly
    what the narrow key cannot express."""
    # "zzzz" sorts LAST, so the original implementation would have kept
    # "aaaa" and deleted this one. Making the live record's own identity
    # the high-sorting value is the reviewer's point: the lexicographic
    # choice is unrelated to which identity matters.
    await _seed_alias(
        engine,
        log_id="log-multi",
        hmac="z" * 64,
        representation=RetirementIdentityRepresentation.CURRENT,
    )
    await _seed_alias(
        engine,
        log_id="log-multi",
        hmac="a" * 64,
        representation=RetirementIdentityRepresentation.PRE_ITEM2,
    )

    with pytest.raises(RuntimeError) as refusal:
        async with engine.begin() as conn:
            await conn.run_sync(_run_downgrade)
    message = str(refusal.value)
    assert "refusing to downgrade" in message
    assert "more than one retirement identity" in message

    # Nothing was discarded, and the wide key is intact.
    assert await _alias_hmacs(engine, "log-multi") == {"z" * 64, "a" * 64}
    assert await _primary_key_columns(engine) == ["log_id", "key_id", "retirement_hmac"]


async def test_downgrade_still_succeeds_when_the_narrow_key_can_represent_the_data(
    engine,
) -> None:
    """A rollback performed before any record acquired a second identity
    is representable, so it must still work -- the refusal above is
    specific to data the narrow key cannot hold, not a blanket block."""
    await _seed_alias(
        engine,
        log_id="log-single",
        hmac="b" * 64,
        representation=RetirementIdentityRepresentation.CURRENT,
    )

    async with engine.begin() as conn:
        await conn.run_sync(_run_downgrade)

    assert await _alias_hmacs(engine, "log-single") == {"b" * 64}
    assert await _primary_key_columns(engine) == ["log_id", "key_id"]


async def _representations(engine) -> dict[str, str]:
    async with engine.connect() as conn:
        rows = (
            await conn.execute(
                select(
                    log_retirement_identity_aliases.c.retirement_hmac,
                    log_retirement_identity_aliases.c.representation,
                )
            )
        ).all()
    return {row.retirement_hmac: row.representation for row in rows}


async def _column_exists(engine) -> bool:
    def _inspect(sync_conn):
        from sqlalchemy import inspect

        names = {
            column["name"]
            for column in inspect(sync_conn).get_columns("log_retirement_identity_aliases")
        }
        return "representation" in names

    async with engine.connect() as conn:
        return await conn.run_sync(_inspect)


async def test_0014_downgrade_refuses_to_discard_the_alias_classification(engine) -> None:
    """Independent review (2026-11-27, round 5, finding 5): downgrading
    to 0013 and re-upgrading turned a `PRE_ITEM2` alias into `CURRENT`,
    promoting a match-only compatibility alias into a legitimate
    retirement target and reinstating round 4's defect."""
    await _seed_alias(
        engine,
        log_id="log-classified",
        hmac="c" * 64,
        representation=RetirementIdentityRepresentation.CURRENT,
    )
    await _seed_alias(
        engine,
        log_id="log-classified",
        hmac="d" * 64,
        representation=RetirementIdentityRepresentation.PRE_ITEM2,
    )

    with pytest.raises(RuntimeError) as refusal:
        async with engine.begin() as conn:
            await conn.run_sync(_run_0014_downgrade)
    assert "refusing to downgrade" in str(refusal.value)

    # The classification survives, so a re-upgrade cannot relabel it.
    assert await _column_exists(engine)
    assert await _representations(engine) == {
        "c" * 64: RetirementIdentityRepresentation.CURRENT.value,
        "d" * 64: RetirementIdentityRepresentation.PRE_ITEM2.value,
    }


async def test_0014_downgrade_is_allowed_only_against_an_empty_table(engine) -> None:
    """Independent review (2026-11-27, round 6, finding 5) replaced round
    5's rule. Refusing only on a non-`CURRENT` label was wrong: 0014's
    upgrade backfills every surviving row to `PRE_ROLLOUT`, so an
    all-`CURRENT` database that downgraded and re-upgraded came back with
    its modern row labeled `PRE_ROLLOUT` -- silently GRANTING it legacy
    compatibility matching. The round trip changed identity semantics even
    though the downgrade itself dropped a uniform label.

    An empty table is the only state that genuinely round-trips, so that
    is the only state the downgrade allows."""
    # Even an all-CURRENT table is refused now.
    await _seed_alias(
        engine,
        log_id="log-plain",
        hmac="e" * 64,
        representation=RetirementIdentityRepresentation.CURRENT,
    )
    with pytest.raises(RuntimeError) as refusal:
        async with engine.begin() as conn:
            await conn.run_sync(_run_0014_downgrade)
    assert "refusing to downgrade" in str(refusal.value)
    # Refusal leaves the schema and every label untouched.
    assert await _column_exists(engine)
    assert await _representations(engine) == {
        "e" * 64: RetirementIdentityRepresentation.CURRENT.value
    }

    # Empty, it succeeds.
    async with engine.begin() as conn:
        await conn.execute(delete(log_retirement_identity_aliases))
    async with engine.begin() as conn:
        await conn.run_sync(_run_0014_downgrade)
    assert not await _column_exists(engine)
