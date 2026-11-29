"""ADR-025 Phase 3 Slice B, increment 2: finalize/promote state on
restore_session

Revision ID: 0005
Revises: 0004
Create Date: 2026-11-25

`restore_session.state` is an unconstrained `String(32)` -- its own
docstring already reserved `FINALIZED`/`ABORTED` as future values; this
revision is what actually starts using `FINALIZED`, plus a new terminal
`PROMOTED`, so no CHECK constraint changes are needed. Adds the two
columns `finalize_restore` needs to durably record once a candidate
passes its completeness/epoch checks: `finalized_at` (when) and
`finalized_epoch` (the exact authority epoch verified stable at that
moment, re-checked under the lock at promote time per
`docs/ADR025_SLICE_B_PLAN.md` §6: "Recheck under the lifecycle locks
that no newer relevant decision exists").
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0005"
down_revision: str | None = "0004"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "restore_session", sa.Column("finalized_at", sa.DateTime(timezone=True), nullable=True)
    )
    op.add_column("restore_session", sa.Column("finalized_epoch", sa.BigInteger(), nullable=True))


def downgrade() -> None:
    op.drop_column("restore_session", "finalized_epoch")
    op.drop_column("restore_session", "finalized_at")
