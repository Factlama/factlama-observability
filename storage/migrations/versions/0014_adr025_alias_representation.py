"""ADR-025 Phase 4 item 2: label each retirement-identity alias with the
identity SHAPE its hmac was computed over.

Independent review (2026-11-27, round 4, finding 1, High). Migration 0013
made it possible to store a record's pre-item-2 identity representation
alongside its own. Storing them UNLABELED made them interchangeable, and
the pre-item-2 shape is deliberately imprecise -- it erases the body, so
every structured record sharing a scope, timestamps and severity collapses
onto one hmac. Retirement therefore resolved one modern record's deletion
onto unrelated modern records, deleted them too, and installed a guard on
the imprecise identity that rejected their future ingestion as
`CONTENT_RETIRED`.

`representation` restores the distinction: only own-identity rows
(`CURRENT`, `PRE_ROLLOUT`) may be retirement targets, retirement guards, or
seeds for alias expansion; `PRE_ITEM2` rows are MATCH-ONLY, which is all a
rollout needs them for. See `storage.logs.RetirementIdentityRepresentation`
for the full rule, including why a `CURRENT` seed may not match a
`PRE_ITEM2` row (round 5, finding 2).

**Backfill: `PRE_ROLLOUT`, not `CURRENT`.** Every row that exists before
this migration was written by a build with no representation concept, so
each is that record's OWN identity as the pre-rollout build computed it --
for a structured body, necessarily the imprecise shape, because that is
all the old build could compute. `PRE_ROLLOUT` says exactly that, and it
is what lets such a record bridge the rollout boundary and reach the
duplicate a producer re-sent afterwards.

Labeling them `CURRENT` instead would be actively wrong, and was the round
5 finding 2 defect: `CURRENT` means "a build that knows about structured
capture computed this", which licenses the resolver to assume the hmac is
precise. A modern record with no body produces exactly the imprecise shape
as its own `CURRENT` identity, so the resolver cannot tell the two apart by
value -- only this label distinguishes them.

The column default stays `CURRENT` for NEW inserts (the Collector always
writes the label explicitly; the default only keeps a hand-written or
older-code insert from failing NOT NULL).

`downgrade` refuses whenever the table has any rows -- see its own
comment for why an all-`CURRENT` table is NOT safe to round-trip.

Revision ID: 0014
Revises: 0013
"""

import sqlalchemy as sa
from alembic import op

revision: str = "0014"
down_revision: str | None = "0013"
branch_labels: str | None = None
depends_on: str | None = None

_TABLE = "log_retirement_identity_aliases"
_COLUMN = "representation"


def upgrade() -> None:
    # Added with PRE_ROLLOUT as the default so every pre-existing row is
    # backfilled correctly in one statement (see the module docstring),
    # then switched to CURRENT for subsequent inserts.
    op.add_column(
        _TABLE,
        sa.Column(
            _COLUMN,
            sa.String(32),
            nullable=False,
            server_default="PRE_ROLLOUT",
        ),
    )
    op.alter_column(_TABLE, _COLUMN, server_default="CURRENT")


def downgrade() -> None:
    # Independent review (2026-11-27, round 5 finding 5, then round 6
    # finding 5). Round 5's version refused only when a row carried a
    # non-CURRENT label, reasoning that an all-CURRENT table loses
    # nothing. That was wrong: 0014's upgrade backfills every surviving
    # row to PRE_ROLLOUT (it cannot know which rows are modern), so the
    # reviewer downgraded an all-CURRENT database, re-upgraded, and a
    # modern row came back PRE_ROLLOUT -- silently GRANTING it legacy
    # compatibility matching. The round trip changes identity semantics
    # even when the downgrade itself discards "only" a uniform label.
    #
    # The classification cannot survive a schema with nowhere to put it,
    # and it cannot be reconstructed afterwards, so the rule is the
    # simple safe one the review asked for: refuse whenever the table
    # has any rows at all. An empty table round-trips losslessly, which
    # keeps the rollback available for a fresh deployment.
    #
    # ACCESS EXCLUSIVE, inside the migration's own transaction, so a
    # concurrent insert cannot land between this count and the
    # DROP COLUMN -- a refusal must not be decided from a stale read.
    op.execute(sa.text(f"LOCK TABLE {_TABLE} IN ACCESS EXCLUSIVE MODE"))
    remaining = op.get_bind().execute(sa.text(f"SELECT count(*) FROM {_TABLE}")).scalar()
    if remaining:
        raise RuntimeError(
            f"refusing to downgrade: {_TABLE} holds {remaining} row(s). Dropping "
            f"{_COLUMN!r} discards each alias's classification, and 0014's own upgrade "
            "would then relabel every surviving row PRE_ROLLOUT -- granting modern "
            "aliases legacy compatibility matching, so deleting one record would once "
            "again retire unrelated records (ADR-025 Phase 4 item 2). The classification "
            "cannot be reconstructed from the hmacs, so there is no safe automatic "
            "round trip. Roll back past revision 0014 only against an empty "
            f"{_TABLE}."
        )
    op.drop_column(_TABLE, _COLUMN)
