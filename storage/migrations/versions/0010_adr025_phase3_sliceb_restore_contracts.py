"""ADR-025 Phase 3 Slice B, increment 1: candidate-side restore contracts

Revision ID: 0010
Revises: 0009
Create Date: 2026-11-24

Mirrors `storage/postgres/tables.py` exactly -- see that module's own
comments. A "candidate" is physically a restored instance of this same
telemetry schema; these two tables are schema-only contracts for the
later candidate-reconciliation increment (docs/ADR025_SLICE_B_PLAN.md,
section 1) -- no application code writes to them yet.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0010"
down_revision: str | None = "0009"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "candidate_identity",
        sa.Column("candidate_incarnation_id", sa.String(128), primary_key=True),
        sa.Column("restore_session_id", sa.String(128), nullable=False),
        sa.Column("deployment_id", sa.String(128), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
    )

    op.create_table(
        "candidate_restore_progress",
        sa.Column("candidate_incarnation_id", sa.String(128), primary_key=True),
        sa.Column("tenant_id", sa.String(128), primary_key=True),
        sa.Column("last_committed_revision", sa.BigInteger(), nullable=False, server_default="0"),
    )


def downgrade() -> None:
    op.drop_table("candidate_restore_progress")
    op.drop_table("candidate_identity")
