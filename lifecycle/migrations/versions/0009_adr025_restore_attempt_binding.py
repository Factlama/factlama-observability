"""ADR-025 Phase 3 Slice B: bind a reconciliation completion proof to the
ATTEMPT that established it, and register an attempt before the runner
checks anything.

Independent review (2026-11-27, round 6, finding 4, High). Round 5 made a
blocked pass revoke the previous completion, but revocation happens when a
pass FINISHES, and the reviewer paused a second pass BEFORE its schema
check: during that window the old receipt was still valid and
finalization succeeded, after which the recheck failed. Revoking after the
fact also cannot cover a runner that is killed mid-pass -- there is
nothing left to run the cleanup.

The fix inverts the order: the authority atomically registers a new
attempt and invalidates the previous completion as the FIRST thing that
happens, before any candidate check. Finalization then refuses while an
attempt is `IN_PROGRESS` or `FAILED`, and `attempt_id` on the completion
row means only the currently-registered attempt can publish one -- an
older runner that was still mid-pass is locked out by identity rather
than by timing.

`attempt_id` is NOT NULL with no default: any completion row written
before this migration belongs to no registered attempt and must not be
honoured, so existing rows are DELETED rather than back-filled with a
fabricated attempt. That is the fail-closed direction -- the operator
re-runs reconciliation, which is idempotent and resumable.

Revision ID: 0009
Revises: 0008
"""

import sqlalchemy as sa
from alembic import op

revision: str = "0009"
down_revision: str | None = "0008"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.create_table(
        "restore_session_attempt",
        sa.Column("session_id", sa.String(128), primary_key=True),
        sa.Column("attempt_id", sa.String(128), nullable=False),
        sa.Column("candidate_incarnation_id", sa.String(128), nullable=False),
        sa.Column("state", sa.String(32), nullable=False),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
    )
    # Fail closed: a completion that predates attempt binding cannot be
    # attributed to any registered attempt, so it is not a usable proof.
    op.execute(sa.text("DELETE FROM restore_session_completion"))
    op.add_column(
        "restore_session_completion",
        sa.Column("attempt_id", sa.String(128), nullable=False),
    )


def downgrade() -> None:
    op.drop_column("restore_session_completion", "attempt_id")
    op.drop_table("restore_session_attempt")
