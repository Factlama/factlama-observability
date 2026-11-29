"""ADR-025 Phase 3, Slice B: the candidate reconciliation runner's CLI
entry point -- this repository's first real CLI (no prior
`argparse`/`click` convention existed to follow). Two explicit,
independent database connections: the authority (read-only from this
runner's perspective) and the isolated restore candidate it reconciles.

Usage::

    FACTLAMA_LOG_RETIREMENT_KEYS='{"k1": "<base64 32-byte key>"}' \\
    python -m restore.reconciliation_runner \\
        --session-id restore_... \\
        --authority-database-url postgresql+asyncpg://... \\
        --candidate-database-url postgresql+asyncpg://... \\
        --operator-fingerprint op-...

`FACTLAMA_LOG_RETIREMENT_KEYS` is REQUIRED -- the same env var, same
format, the promoted collector will itself read. This proves the
ACTUAL key material about to be promoted against the authority
registry, not merely whatever fingerprint a backup happened to carry.

Independent review follow-up (2026-11-25, High): "database identity
must be established before reconciliation, and successful
reconciliation must be recorded before finalization." The strict order
below is now load-bearing, not incidental:

1. `ensure_candidate_identity` -- verify this IS the candidate
   provisioned for this restore session, before touching anything else.
   Independent review (2026-11-25, High): this is now a PURE
   VERIFICATION -- it never creates the `candidate_identity` marker it
   checks. An operator must have already run
   `restore.replay.provision_candidate_identity` against this exact
   database, out-of-band, immediately after restoring the physical
   backup. Pointing this CLI at the live source database (or any other
   database that was never independently provisioned as a candidate)
   is now refused here, before step 2 ever runs -- previously, a
   missing marker was silently self-installed, so a misconfigured
   `--candidate-database-url` could relabel a live database as the
   candidate and have its real incarnation marker overwritten by step 2.
2. `install_candidate_incarnation` -- replace the candidate's own
   `database_incarnation` marker (a full backup can carry the SOURCE's
   own marker in verbatim) with this session's authority-issued
   incarnation, and verify the committed value. If this fails or the
   CLI crashes here, the session simply stays unfinalized.
3. `reconcile()` -- verifies the marker (read-only), replays, and
   publishes the durable completion record itself, but ONLY once an
   entire pass is genuinely clean.
4. `finalize_restore` -- requires that completion record; never
   reachable by an operator calling the endpoint with a bare ID alone.

`promote_restore` is NEVER called from this CLI -- that requires a
separate, manual operator attestation (old-role/session revocation,
routing readiness) against the authority's own HTTP API, the same way
`confirm_fenced`/`reopen` already are.
"""

import argparse
import asyncio
import logging
import os
import sys
import uuid
from collections.abc import Sequence

from collector.ingress.settings import _parse_log_retirement_keys
from lifecycle.errors import LifecycleError
from lifecycle.postgres.backend import PostgresLogLifecycleAuthorityStore
from lifecycle.postgres.engine import close_engine as close_authority_engine
from lifecycle.postgres.engine import create_authority_engine
from restore.replay import CandidateReconciliationRunner, ReconciliationBlockedError
from storage.postgres.backend import PostgresTelemetryStore
from storage.postgres.engine import close_engine as close_candidate_engine
from storage.postgres.engine import create_storage_engine
from storage.postgres.incarnation import install_candidate_incarnation

logger = logging.getLogger(__name__)


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="ADR-025 Phase 3 Slice B candidate reconciliation runner"
    )
    parser.add_argument(
        "--session-id", required=True, help="the restore_session_id returned by begin_restore"
    )
    parser.add_argument(
        "--authority-database-url",
        required=True,
        help="postgresql+asyncpg://... for the independent LogLifecycleAuthority database",
    )
    parser.add_argument(
        "--candidate-database-url",
        required=True,
        help="postgresql+asyncpg://... for the isolated restore candidate -- NEVER the live "
        "telemetry database",
    )
    parser.add_argument(
        "--operator-fingerprint",
        required=True,
        help="attributed to the automatic finalize_restore call this runner makes after a "
        "clean (unblocked) reconciliation pass -- finalize is deterministic, unlike "
        "promote_restore, which always requires a separate, manual operator attestation",
    )
    return parser.parse_args(argv)


async def _run(args: argparse.Namespace) -> int:
    configured_retirement_keys = _parse_log_retirement_keys(
        os.environ.get("FACTLAMA_LOG_RETIREMENT_KEYS")
    )
    if not configured_retirement_keys:
        logger.error(
            "FACTLAMA_LOG_RETIREMENT_KEYS must be set to the SAME key material the promoted "
            "collector will use -- reconciliation cannot prove key provenance without it"
        )
        return 1

    authority_engine = create_authority_engine(args.authority_database_url)
    candidate_engine = create_storage_engine(args.candidate_database_url)
    try:
        authority_store = PostgresLogLifecycleAuthorityStore(authority_engine)
        candidate_store = PostgresTelemetryStore(candidate_engine)
        runner = CandidateReconciliationRunner(
            authority_store,
            candidate_store,
            candidate_engine,
            configured_retirement_keys=configured_retirement_keys,
        )

        status = await authority_store.get_restore_session(args.session_id)
        if status is None:
            logger.error("no such restore session %s", args.session_id)
            return 1

        # Step 0: register the reconciliation attempt FIRST, which
        # invalidates any previous completion proof.
        #
        # Independent review (2026-11-28, round 7, finding 2, High):
        # steps 1 and 2 below can fail, and while registration happened
        # only inside `reconcile()` a failed preflight here left the
        # earlier proof usable -- the operator saw this command exit 1
        # and finalization still accepted the old receipt. Registering
        # before any check means a failed preflight fails CLOSED.
        try:
            attempt_id = await runner.begin_attempt(args.session_id)
        except ReconciliationBlockedError as exc:
            logger.error("could not begin a reconciliation attempt: %s", exc)
            return 1

        # Step 1: confirm this physical database IS the candidate
        # provisioned for this session, BEFORE touching its marker.
        try:
            await runner.ensure_candidate_identity(
                args.session_id, status.candidate_incarnation_id, status.deployment_id
            )
        except ReconciliationBlockedError as exc:
            logger.error("candidate identity check failed: %s", exc)
            await runner.fail_attempt(args.session_id, attempt_id)
            return 1

        # Step 2: replace whatever marker a backup carried in (if any)
        # with THIS session's authority-issued incarnation, verified
        # committed. "Database identity must be established before
        # reconciliation." If this raises or the process dies here,
        # the session stays unfinalized -- rerun to retry.
        try:
            await install_candidate_incarnation(
                candidate_engine,
                candidate_incarnation_id=status.candidate_incarnation_id,
                deployment_id=status.deployment_id,
            )
        except LifecycleError as exc:
            logger.error("could not install candidate incarnation marker: %s", exc)
            await runner.fail_attempt(args.session_id, attempt_id)
            return 1
        logger.info(
            "candidate incarnation marker set to %s for deployment %s",
            status.candidate_incarnation_id,
            status.deployment_id,
        )

        # Step 3: reconcile. A clean pass publishes the durable,
        # session-wide completion record itself, as its own last step.
        try:
            summary = await runner.reconcile(args.session_id, attempt_id)
        except ReconciliationBlockedError as exc:
            logger.error("reconciliation blocked: %s", exc)
            return 1

        for result in summary.tenant_results:
            reason = f", reason={result.block_reason!r}" if result.block_reason else ""
            logger.info(
                "tenant %s: %s (through_revision=%s, tombstoned=%s%s)",
                result.tenant_id,
                result.state,
                result.through_revision,
                result.tombstoned,
                reason,
            )
        if summary.blocked:
            logger.error(
                "reconciliation incomplete for session %s: one or more tenants are "
                "BLOCKED -- this candidate must not be promoted",
                args.session_id,
            )
            return 1
        logger.info(
            "reconciliation complete for session %s, candidate incarnation %s",
            args.session_id,
            summary.candidate_incarnation_id,
        )

        # Step 4: finalize_restore is deterministic (no operator
        # judgment involved) -- safe to always attempt once reconcile()
        # itself reports no BLOCKED tenant AND has already published
        # the completion record finalize now requires.
        try:
            finalize_receipt = await authority_store.finalize_restore(
                status.deployment_id,
                args.session_id,
                f"restore-finalize-{uuid.uuid4()}",
                operator_fingerprint=args.operator_fingerprint,
                candidate_incarnation_id=summary.candidate_incarnation_id,
            )
        except LifecycleError as exc:
            logger.error("finalize blocked for session %s: %s", args.session_id, exc)
            return 1
        logger.info(
            "finalized session %s at authority epoch %s -- ready for operator-attested "
            "promote_restore",
            args.session_id,
            finalize_receipt.finalized_epoch,
        )
        return 0
    finally:
        await close_authority_engine(authority_engine)
        await close_candidate_engine(candidate_engine)


def main(argv: Sequence[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    args = _parse_args(argv)
    return asyncio.run(_run(args))


if __name__ == "__main__":
    sys.exit(main())
