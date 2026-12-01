"""ADR-025 Phase 4 item 2: record on each permanent retirement guard WHY
it may be matched.

Independent review (2026-11-27, round 6, finding 1, High). The alias table
knew why a match was allowed, but `log_retired_identities` did not -- so
the distinction was lost the moment a retirement became a permanent guard.
Ingestion then tested a new record's compatibility hmac against guards of
unknown provenance, and because a modern bodyless record's own identity is
shaped exactly like a structured record's compatibility alias, deleting
that bodyless record rejected unrelated structured records arriving
afterwards as `CONTENT_RETIRED`.

`match_rule` is `EXACT` or `COMPATIBILITY`
(`storage.logs.RetirementMatchRule`):

- `EXACT` guards may only be matched by a record's OWN identity.
- `COMPATIBILITY` guards -- a verified pre-rollout retirement -- may also
  be matched by a record's compatibility alias, which is what keeps a
  pre-rollout deletion effective across the boundary.

**Backfill: `COMPATIBILITY`.** Every guard that exists before this
migration was written by a build that only ever computed the single
pre-rollout identity shape, so each one IS a compatibility retirement.
This is the one case where the review's "backfill historical provenance
only where the migration can establish it" is satisfiable: the
establishing fact is the guard's own age, not its hmac -- and the review
is explicit that "the HMAC alone cannot tell you whether a guard came
from a modern bodyless record or a legacy retirement", which is precisely
why this cannot be inferred per-row and must come from the schema version
instead.

The column default is `EXACT`, the NARROW rule, so a guard written by code
that does not set it explicitly never gains compatibility matching by
omission.

`downgrade` refuses while any guard carries `COMPATIBILITY`, for the same
reason migration 0014's does: dropping the column discards the
classification, and a re-upgrade would relabel every surviving row at
once -- here turning pre-rollout guards into exact ones, which silently
un-retires records a pre-rollout deletion covered.

Revision ID: 0015
Revises: 0014
"""

import sqlalchemy as sa
from alembic import op

revision: str = "0015"
down_revision: str | None = "0014"
branch_labels: str | None = None
depends_on: str | None = None

_TABLE = "log_retired_identities"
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
