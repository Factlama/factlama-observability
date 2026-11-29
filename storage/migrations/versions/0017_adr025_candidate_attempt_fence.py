"""ADR-025 Phase 4 item 2: the candidate-side reconciliation attempt
fence.

Independent review (2026-11-28, round 7, finding 1, High). A superseded
reconciliation runner destroyed real Collector-produced content: runner A
was paused before content degradation, runner B reconciled and promoted
the same candidate, a real encrypted log was ingested through the
Collector, and A then degraded that row from PRESENT to REDACTED and
nulled its ciphertext.

This table is read and compared inside the SAME transaction as every
candidate mutation, so ownership cannot change between the check and the
write -- which an authority lookup before each write could not promise.
It also fences promotion transitively: promotion requires a completed
attempt, a completed attempt must have claimed this row, and claiming it
displaces whatever the previous runner held.

Revision ID: 0017
Revises: 0016
"""

import sqlalchemy as sa
from alembic import op

revision: str = "0017"
down_revision: str | None = "0016"
branch_labels: str | None = None
depends_on: str | None = None

_TABLE = "candidate_reconciliation_attempt"


def upgrade() -> None:
    op.create_table(
        _TABLE,
        sa.Column("candidate_incarnation_id", sa.String(128), primary_key=True),
        sa.Column("session_id", sa.String(128), nullable=False),
        sa.Column("attempt_id", sa.String(128), nullable=False),
        sa.Column("claimed_at", sa.DateTime(timezone=True), nullable=False),
    )


def downgrade() -> None:
    # Safe to drop unconditionally, unlike the match-rule migrations:
    # this table holds no decision and no classification, only which
    # attempt currently owns an in-progress restore. Dropping it loses
    # the fence (so a downgraded deployment must not run concurrent
    # runners), but it discards no durable fact that cannot be
    # re-established by the next attempt claiming the database again.
    op.drop_table(_TABLE)
