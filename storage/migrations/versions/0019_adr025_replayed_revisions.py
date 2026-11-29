"""ADR-025 Phase 4 item 2: record which journal revisions a candidate has
actually committed a replay for.

Focused independent review (2026-11-28, finding 1). A retirement command
spans one revision per target. The runner acknowledged the command as
applied after installing the guard for its FIRST target, so stopping
replay between two targets left the authority reporting the entire
command applied and its watermark advanced past work that had never
happened.

`candidate_restore_progress` cannot answer "is this command complete?":
it is a watermark, a command's revisions can straddle a page boundary,
and a crash can interrupt a command midway. This table lists each
revision whose candidate write is durable, written in the same
transaction as the guard it records -- so the runner can acknowledge only
once every revision in a command's range is present, including across
pages and after a resume.

Revision ID: 0019
Revises: 0018
"""

import sqlalchemy as sa
from alembic import op

revision: str = "0019"
down_revision: str | None = "0018"
branch_labels: str | None = None
depends_on: str | None = None

_TABLE = "candidate_replayed_revision"


def upgrade() -> None:
    op.create_table(
        _TABLE,
        sa.Column("candidate_incarnation_id", sa.String(128), primary_key=True),
        sa.Column("tenant_id", sa.String(128), primary_key=True),
        sa.Column("revision", sa.BigInteger, primary_key=True),
        sa.Column("replayed_at", sa.DateTime(timezone=True), nullable=False),
    )


def downgrade() -> None:
    # Safe to drop unconditionally: this records progress within an
    # in-flight restore, not a durable decision. Losing it makes a
    # resumed runner re-replay revisions it had already applied, which is
    # idempotent, and re-derive which commands are complete.
    op.drop_table(_TABLE)
