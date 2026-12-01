"""ADR-025 Phase 4 item 2: an authority-issued ordering for reconciliation
attempts.

Independent review (2026-11-28, round 8, finding 1, High). `attempt_id`
identified an attempt but could not ORDER two of them, so a runner that
registered first and claimed the candidate late overwrote a newer
runner's claim and regained write access to a database that had already
been reconciled and promoted -- then cleared a freshly ingested body's
ciphertext.

`attempt_seq` increments per session under that session's row lock. The
candidate-side claim refuses to move backwards in it, which is what makes
a late claim from an older attempt a no-op rather than a takeover.

Existing rows default to 1: any attempt registered before this migration
is the oldest possible, so a genuinely newer attempt always outranks it.

Revision ID: 0010
Revises: 0009
"""

import sqlalchemy as sa
from alembic import op

revision: str = "0010"
down_revision: str | None = "0009"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.add_column(
        "restore_session_attempt",
        sa.Column("attempt_seq", sa.BigInteger, nullable=False, server_default="1"),
    )


def downgrade() -> None:
    op.drop_column("restore_session_attempt", "attempt_seq")
