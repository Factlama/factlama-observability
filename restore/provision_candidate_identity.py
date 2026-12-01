"""ADR-025 Phase 3, Slice B: the genuinely out-of-band provisioning
tool for `candidate_identity` -- a separate executable from
`restore/reconciliation_runner.py`, deliberately, so that provisioning
a restore candidate can never be something the reconciliation runner
(or an operator pointing it at the wrong database by mistake) performs
on its own first contact.

Independent review (2026-11-25, High): the original design let the
reconciliation runner's own identity CHECK silently install the marker
it was checking on first contact. An operator who pointed
`--candidate-database-url` at the live source database by mistake had
that database accepted as the candidate, and its real
`database_incarnation` marker overwritten as a result. "Require an
independently provisioned, session-bound candidate identity before any
write."

Run this ONCE, directly against the restored candidate, immediately
after `pg_restore` finishes -- strictly BEFORE
`restore/reconciliation_runner.py` ever connects to it:

    python -m restore.provision_candidate_identity \\
        --session-id restore_... \\
        --authority-database-url postgresql+asyncpg://... \\
        --candidate-database-url postgresql+asyncpg://...

`candidate_incarnation_id`/`deployment_id` are read from the restore
session itself (via `--session-id` against the authority) rather than
accepted as separate flags, so this tool can never be pointed at a
session and tag a database with the wrong incarnation by typo.
"""

import argparse
import asyncio
import logging
import sys
from collections.abc import Sequence

from lifecycle.errors import LifecycleError
from lifecycle.postgres.backend import PostgresLogLifecycleAuthorityStore
from lifecycle.postgres.engine import close_engine as close_authority_engine
from lifecycle.postgres.engine import create_authority_engine
from restore.replay import ReconciliationBlockedError, provision_candidate_identity
from storage.postgres.engine import close_engine as close_candidate_engine
from storage.postgres.engine import create_storage_engine

logger = logging.getLogger(__name__)


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="ADR-025 Phase 3 Slice B: one-time, out-of-band provisioning of a "
        "restore candidate's candidate_identity marker. Run this directly against the "
        "restored candidate, before restore.reconciliation_runner ever connects to it."
    )
    parser.add_argument(
        "--session-id", required=True, help="the restore_session_id returned by begin_restore"
    )
    parser.add_argument(
        "--authority-database-url",
        required=True,
        help="postgresql+asyncpg://... for the independent LogLifecycleAuthority database, "
        "used only to look up this session's authority-minted candidate_incarnation_id "
        "and deployment_id",
    )
    parser.add_argument(
        "--candidate-database-url",
        required=True,
        help="postgresql+asyncpg://... for the isolated restore candidate -- NEVER the live "
        "telemetry database",
    )
    return parser.parse_args(argv)


async def _run(args: argparse.Namespace) -> int:
    authority_engine = create_authority_engine(args.authority_database_url)
    candidate_engine = create_storage_engine(args.candidate_database_url)
    try:
        authority_store = PostgresLogLifecycleAuthorityStore(authority_engine)
        status = await authority_store.get_restore_session(args.session_id)
        if status is None:
            logger.error("no such restore session %s", args.session_id)
            return 1
        try:
            await provision_candidate_identity(
                candidate_engine,
                candidate_incarnation_id=status.candidate_incarnation_id,
                restore_session_id=args.session_id,
                deployment_id=status.deployment_id,
            )
        except ReconciliationBlockedError as exc:
            logger.error("could not provision candidate identity: %s", exc)
            return 1
        except LifecycleError as exc:
            logger.error("could not reach the authority: %s", exc)
            return 1
    finally:
        await close_authority_engine(authority_engine)
        await close_candidate_engine(candidate_engine)
    logger.info(
        "provisioned candidate_identity marker (incarnation %s, deployment %s) for "
        "restore session %s",
        status.candidate_incarnation_id,
        status.deployment_id,
        args.session_id,
    )
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    args = _parse_args(argv)
    return asyncio.run(_run(args))


if __name__ == "__main__":
    sys.exit(main())
