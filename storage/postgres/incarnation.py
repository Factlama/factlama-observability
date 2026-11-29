"""ADR-025 Phase 3 Slice B: the concrete, telemetry-engine-backed
implementation of `operations.log_admission.LocalDatabaseIncarnationReader`
-- a small, focused module rather than folding into
`storage/postgres/backend.py`'s already-large `PostgresTelemetryStore`,
since this concern (which physical database am I) has nothing to do
with telemetry CRUD.

Independent review follow-up (2026-11-25, High): the original design
let the ADMISSION-CHECK path itself self-seed an empty marker row from
whatever the authority currently reported -- a worker connected to the
WRONG (unmarked) database, at the exact moment the authority already
reflected a post-promotion incarnation, got silently admitted, because
the live request itself installed the marker it was supposed to be
verified against. Worker admission is now READ-ONLY
(`PostgresDatabaseIncarnationReader.read_local_incarnation`, no insert,
no update, ever). The marker is installed/replaced ONLY through the
two explicit, operator/runner-driven write paths below:
`install_initial_local_incarnation` (first-ever deployment,
provisioning-time, insert-only, refuses to touch an existing row) and
`install_candidate_incarnation` (the restore workflow, unconditional
replace-and-verify, run by the restore CLI strictly before
`finalize_restore`). Neither is ever reachable from a live admission
check.
"""

import argparse
import asyncio
import logging
import sys
from collections.abc import Sequence
from datetime import datetime, timezone

from asyncpg import PostgresError  # type: ignore[import-untyped]
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncEngine

from lifecycle.errors import LifecycleUnavailableError
from operations.log_admission import LocalIncarnation
from storage.postgres.engine import close_engine, create_storage_engine
from storage.postgres.tables import database_incarnation

logger = logging.getLogger(__name__)

_MARKER = "CURRENT"


class PostgresDatabaseIncarnationReader:
    """Structurally satisfies `operations.log_admission.
    LocalDatabaseIncarnationReader` -- no shared base class, no import
    of `operations` here, keeping this module's only dependency the
    telemetry engine it already needs.

    Raises `lifecycle.errors.LifecycleUnavailableError` (never a raw
    storage exception) on any failure reaching this database -- the
    same cross-subsystem translation `storage/postgres/backend.py`'s
    own authority-facing methods already perform, so
    `DeploymentAdmissionGate.is_admitted()` can fail closed on this
    exactly like every other lifecycle-layer failure, without
    `operations/log_admission.py` ever importing `storage`."""

    def __init__(self, engine: AsyncEngine) -> None:
        self._engine = engine

    async def read_local_incarnation(self) -> LocalIncarnation | None:
        """A plain, read-only lookup -- never inserts, never updates.
        `None` means this database has no marker at all, which
        `DeploymentAdmissionGate.is_admitted()` now treats as an
        unconditional denial, never as "go ahead and adopt whatever the
        authority currently says.\""""
        try:
            async with self._engine.connect() as conn:
                row = (
                    await conn.execute(
                        select(
                            database_incarnation.c.incarnation_id,
                            database_incarnation.c.deployment_id,
                        ).where(database_incarnation.c.marker == _MARKER)
                    )
                ).first()
        except (SQLAlchemyError, OSError, PostgresError) as exc:
            raise LifecycleUnavailableError(
                f"could not read this database's own incarnation marker: {exc}"
            ) from exc
        if row is None:
            return None
        return LocalIncarnation(incarnation_id=row.incarnation_id, deployment_id=row.deployment_id)


async def install_initial_local_incarnation(
    engine: AsyncEngine, *, incarnation_id: str, deployment_id: str
) -> None:
    """Provisioning-time only, for a deployment's FIRST-EVER database --
    "install the initial marker through an explicit provisioning step
    before reopening." Insert-only: refuses (raises
    `LifecycleUnavailableError`) if a marker row already exists, so this
    can never be mistaken for the restore workflow's own unconditional
    replace below. Never called from `collector`/`query` bootstrap or
    from any live admission check -- an operator runs this once, out of
    band, matching `lifecycle.authority.bootstrap`'s own
    `register_deployment` call for the identical first-contact moment on
    the authority side."""
    try:
        async with engine.begin() as conn:
            result = await conn.execute(
                pg_insert(database_incarnation)
                .values(
                    marker=_MARKER,
                    incarnation_id=incarnation_id,
                    deployment_id=deployment_id,
                    established_at=datetime.now(timezone.utc),
                )
                .on_conflict_do_nothing(index_elements=["marker"])
                .returning(database_incarnation.c.marker)
            )
            inserted = result.first() is not None
    except (SQLAlchemyError, OSError, PostgresError) as exc:
        raise LifecycleUnavailableError(
            f"could not install the initial incarnation marker: {exc}"
        ) from exc
    if not inserted:
        raise LifecycleUnavailableError(
            "this database already has an incarnation marker -- install_initial_local_incarnation "
            "is for a brand-new deployment's first-ever database only; use the restore "
            "workflow's own install_candidate_incarnation to replace an existing marker"
        )


async def install_candidate_incarnation(
    engine: AsyncEngine, *, candidate_incarnation_id: str, deployment_id: str
) -> None:
    """Restore workflow only -- the maintenance-role write path that
    replaces whatever a backup's own `database_incarnation` row says
    (if anything; a full backup can carry the SOURCE's own marker in
    verbatim) with the AUTHORITY-ISSUED candidate incarnation for this
    restore session. Unconditional replace, never "insert if absent" --
    a backup's inherited marker must never survive onto the isolated
    candidate it was restored into. Re-reads and verifies the committed
    value before returning; never trusts the write alone. Run by the
    restore CLI strictly BEFORE `finalize_restore` -- if this fails or
    the CLI crashes first, the session simply stays unfinalized and the
    operator can retry."""
    now = datetime.now(timezone.utc)
    try:
        async with engine.begin() as conn:
            await conn.execute(
                pg_insert(database_incarnation)
                .values(
                    marker=_MARKER,
                    incarnation_id=candidate_incarnation_id,
                    deployment_id=deployment_id,
                    established_at=now,
                )
                .on_conflict_do_update(
                    index_elements=["marker"],
                    set_={
                        "incarnation_id": candidate_incarnation_id,
                        "deployment_id": deployment_id,
                        "established_at": now,
                    },
                )
            )
            committed = (
                await conn.execute(
                    select(
                        database_incarnation.c.incarnation_id,
                        database_incarnation.c.deployment_id,
                    ).where(database_incarnation.c.marker == _MARKER)
                )
            ).one()
    except (SQLAlchemyError, OSError, PostgresError) as exc:
        raise LifecycleUnavailableError(
            f"could not install the candidate incarnation marker: {exc}"
        ) from exc
    if (
        committed.incarnation_id != candidate_incarnation_id
        or committed.deployment_id != deployment_id
    ):
        raise LifecycleUnavailableError(
            "committed incarnation marker does not match what this restore workflow just wrote -- "
            f"expected ({candidate_incarnation_id!r}, {deployment_id!r}), got "
            f"({committed.incarnation_id!r}, {committed.deployment_id!r})"
        )


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="ADR-025 Phase 3: one-time provisioning of a brand-new deployment's "
        "FIRST database incarnation marker. Never used for a restore candidate -- "
        "restore/reconciliation_runner.py installs that one automatically."
    )
    parser.add_argument(
        "--database-url", required=True, help="postgresql+asyncpg://... for the telemetry database"
    )
    parser.add_argument("--incarnation-id", required=True)
    parser.add_argument("--deployment-id", required=True)
    return parser.parse_args(argv)


async def _run(args: argparse.Namespace) -> int:
    engine = create_storage_engine(args.database_url)
    try:
        await install_initial_local_incarnation(
            engine, incarnation_id=args.incarnation_id, deployment_id=args.deployment_id
        )
    except LifecycleUnavailableError as exc:
        logger.error("could not provision initial incarnation marker: %s", exc)
        return 1
    finally:
        await close_engine(engine)
    logger.info(
        "installed initial incarnation marker %s for deployment %s",
        args.incarnation_id,
        args.deployment_id,
    )
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    args = _parse_args(argv)
    return asyncio.run(_run(args))


if __name__ == "__main__":
    sys.exit(main())
