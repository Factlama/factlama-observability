"""ADR-025 Phase 4 item 2: record on each journaled retirement WHAT IT
AUTHORIZES -- an exact match, or a legacy compatibility match.

Independent review (2026-11-27, round 6, findings 1 and 2). The alias
table knew why a match was allowed, but the journal did not, so the rule
was lost the moment a retirement was journaled. Restore replay therefore
had nothing to consult: having correctly tightened root selection to
own-identity rows, it could no longer find a modern duplicate through its
compatibility alias, so a genuine pre-rollout deletion whose original row
was absent from the backup tombstoned nothing at all -- it left the row
`REDACTED` by the general restored-content rule with zero tombstones.

**Backfill: `COMPATIBILITY`.** Every entry journaled before this column
existed came from a build that only ever computed the single pre-rollout
identity shape, so each one IS a compatibility retirement -- establishable
from the entry's age, which is the only thing that can establish it (the
hmac alone cannot distinguish a modern bodyless record's identity from a
legacy one). New entries default to `EXACT`, the narrow rule, so nothing
gains compatibility matching by omission.

Existing receipts are unaffected: `log_retirement_target_fingerprint`
deliberately excludes `match_rule`, so every already-journaled command
still fingerprints exactly as it did and remains retryable.

Revision ID: 0008
Revises: 0007
"""

import sqlalchemy as sa
from alembic import op

revision: str = "0008"
down_revision: str | None = "0007"
branch_labels: str | None = None
depends_on: str | None = None

_TABLE = "retirement_event"
_COLUMN = "match_rule"


def upgrade() -> None:
    op.add_column(
        _TABLE,
        sa.Column(_COLUMN, sa.String(32), nullable=False, server_default="COMPATIBILITY"),
    )
    op.alter_column(_TABLE, _COLUMN, server_default="EXACT")


def downgrade() -> None:
    # Independent review (2026-11-28, round 7, finding 6): this
    # repeated the exact bug round 6 fixed in migration 0014, and the
    # review said so plainly -- "The empty-table requirement used by
    # 0014 applies to both migrations unless rollback can preserve the
    # rules."
    #
    # Refusing only on a non-EXACT row was wrong for the same reason it
    # was wrong there: this migration's own upgrade backfills every
    # surviving row to COMPATIBILITY (it cannot know which rows are
    # modern), so an all-EXACT table that downgrades and re-upgrades
    # comes back entirely COMPATIBILITY -- silently widening exact
    # retirements into compatibility ones. The round trip changes
    # semantics even when the downgrade discards a uniform label.
    #
    # I knew this lesson one round earlier and applied it to one
    # migration instead of to the class. The rule is now the same
    # everywhere: refuse while the table has any rows; an empty table
    # round-trips losslessly.
    op.execute(sa.text(f"LOCK TABLE {_TABLE} IN ACCESS EXCLUSIVE MODE"))
    remaining = op.get_bind().execute(sa.text(f"SELECT count(*) FROM {_TABLE}")).scalar()
    if remaining:
        raise RuntimeError(
            f"refusing to downgrade: {_TABLE} holds {remaining} row(s). Dropping "
            f"{_COLUMN!r} discards each row's match rule, and this migration's own "
            "upgrade would then relabel every surviving row COMPATIBILITY -- widening "
            "exact retirements into compatibility ones, so one record's deletion would "
            "again reach unrelated records (ADR-025 Phase 4 item 2). The rules cannot be "
            f"reconstructed, so roll back past this revision only against an empty {_TABLE}."
        )
    op.drop_column(_TABLE, _COLUMN)
