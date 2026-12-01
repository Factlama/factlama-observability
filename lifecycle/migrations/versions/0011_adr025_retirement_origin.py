"""ADR-025 Phase 4 item 2: record who created each retirement obligation.

Consolidated independent review (2026-11-28), findings 3 and 4. Replay
had exempted every `EXPIRE` command from the live-acknowledgement
requirement, inferring "the runner made this" from the reason code. Both
halves of that inference were wrong:

- an OPERATOR expiry that live apply had REJECTED was replayed on a
  candidate and expired a row that was not due to expire;
- the RUNNER's own expiry, which the live database can never acknowledge
  because the live database is not where it applies, counted as an
  undischarged obligation forever -- so a promoted candidate's next
  ordinary fence-and-reopen cycle failed.

`origin` makes the distinction journaled data rather than an inference.

**Existing rows are backfilled from the command's own operator
fingerprint, not defaulted.** The manifest-model review caught the first
version defaulting every existing row to `OPERATOR`: the runner's expiry
path predates item 2 (it is Phase 3 Slice B), so a deployment may already
hold runner-created expiries, and labelling them `OPERATOR` would demand
a live acknowledgement they can never receive -- leaving a promoted
database permanently unable to reopen, which is the very defect `origin`
exists to prevent.

The runner journals with a fixed fingerprint
(`restore.replay._RESTORE_RUNNER_OPERATOR_FINGERPRINT`), recorded on the
command's `authority_operation` row, so origin IS establishable for
existing rows. `OPERATOR` remains the default for anything that cannot be
attributed, which is the stricter side.

Revision ID: 0011
Revises: 0010
"""

import sqlalchemy as sa
from alembic import op

revision: str = "0011"
down_revision: str | None = "0010"
branch_labels: str | None = None
depends_on: str | None = None

_TABLE = "retirement_event"
_COLUMN = "origin"


_RUNNER_FINGERPRINT = "restore-reconciliation-runner"


def upgrade() -> None:
    op.add_column(
        _TABLE,
        sa.Column(_COLUMN, sa.String(32), nullable=False, server_default="OPERATOR"),
    )
    # Attribute existing rows from the command that created them. Matched
    # on the authority's own operation ledger, which records the
    # fingerprint the runner journals under.
    op.execute(
        sa.text(
            f"""
            UPDATE {_TABLE} AS e
            SET {_COLUMN} = 'RESTORE_RUNNER'
            FROM authority_operation AS o
            WHERE o.scope_type = 'TENANT'
              AND o.scope_id = e.tenant_id
              AND o.command_id = e.command_id
              AND o.operation = 'LOG_RETIREMENT'
              AND o.operator_fingerprint = :runner
            """
        ).bindparams(runner=_RUNNER_FINGERPRINT)
    )


def downgrade() -> None:
    op.execute(sa.text(f"LOCK TABLE {_TABLE} IN ACCESS EXCLUSIVE MODE"))
    runner_rows = (
        op.get_bind()
        .execute(sa.text(f"SELECT count(*) FROM {_TABLE} WHERE {_COLUMN} <> 'OPERATOR'"))
        .scalar()
    )
    if runner_rows:
        raise RuntimeError(
            f"refusing to downgrade: {runner_rows} journaled retirement(s) in {_TABLE} were "
            "created by the restore reconciliation runner, and dropping 'origin' would make "
            "them indistinguishable from operator decisions. Replay would then require a live "
            "acknowledgement they can never receive, leaving a promoted database unable to "
            "reopen (ADR-025 Phase 4 item 2, consolidated findings 3/4)."
        )
    op.drop_column(_TABLE, _COLUMN)
