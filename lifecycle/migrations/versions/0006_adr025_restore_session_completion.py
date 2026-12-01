"""ADR-025 Phase 3 Slice B, independent review follow-up (2026-11-25):
durable, session-wide reconciliation completion proof

Revision ID: 0006
Revises: 0005
Create Date: 2026-11-25

`finalize_restore` previously proved completeness only by walking
tenants the authority already knew about -- blind to candidate-side-
only facts (an unknown tenant inventoried on the candidate, policy/
counter work, the committed incarnation marker, configured-key
provenance) that never had anywhere durable to live, so finalization
could succeed even after the runner itself reported the pass BLOCKED.
`restore_session_completion` is published by the trusted runner alone
(never reachable through any HTTP route) once an entire pass is
genuinely clean across all of those checks; `finalize_restore` now
requires this record, and `promote_restore` rechecks the identical
binding again under its own lock.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0006"
down_revision: str | None = "0005"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "restore_session_completion",
        sa.Column("session_id", sa.String(128), primary_key=True),
        sa.Column("candidate_incarnation_id", sa.String(128), nullable=False),
        sa.Column("verified_through_epoch", sa.BigInteger(), nullable=False),
        sa.Column("acknowledged_at", sa.DateTime(timezone=True), nullable=False),
    )


def downgrade() -> None:
    op.drop_table("restore_session_completion")
