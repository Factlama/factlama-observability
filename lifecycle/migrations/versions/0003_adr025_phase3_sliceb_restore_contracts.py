"""ADR-025 Phase 3 Slice B, increment 1: restore contracts, session
state, authoritative key enrollment

Revision ID: 0003
Revises: 0002
Create Date: 2026-11-24

Mirrors `lifecycle/postgres/tables.py` exactly -- see that module's own
comments for the rationale behind each table. `retirement_key_fingerprint`
already exists (0001, schema-only); this revision gives it its first real
writer's audit columns and adds the new restore-session/epoch tables
docs/ADR025_SLICE_B_PLAN.md section 1 calls for. `restore_tenant_progress`
is schema-only in this revision -- its writer is a later, separate
increment (candidate reconciliation).
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0003"
down_revision: str | None = "0002"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "retirement_key_fingerprint",
        sa.Column("registered_by_operator_id", sa.String(256), nullable=False, server_default=""),
    )
    op.add_column(
        "retirement_key_fingerprint",
        sa.Column("command_id", sa.String(128), nullable=False, server_default=""),
    )
    op.alter_column("retirement_key_fingerprint", "registered_by_operator_id", server_default=None)
    op.alter_column("retirement_key_fingerprint", "command_id", server_default=None)

    op.create_table(
        "authority_change_epoch",
        sa.Column("epoch_marker", sa.String(16), primary_key=True),
        sa.Column("current_epoch", sa.BigInteger(), nullable=False, server_default="0"),
    )
    op.execute(
        "INSERT INTO authority_change_epoch (epoch_marker, current_epoch) VALUES ('GLOBAL', 0)"
    )

    op.create_table(
        "restore_session",
        sa.Column("session_id", sa.String(128), primary_key=True),
        sa.Column("deployment_id", sa.String(128), nullable=False),
        sa.Column("candidate_incarnation_id", sa.String(128), nullable=False, unique=True),
        sa.Column("source_generation", sa.Integer(), nullable=False),
        sa.Column("operator_id", sa.String(256), nullable=False),
        sa.Column("command_id", sa.String(128), nullable=False),
        sa.Column("state", sa.String(32), nullable=False),
        sa.Column("authority_checkpoint_epoch", sa.BigInteger(), nullable=False),
        sa.Column("began_at", sa.DateTime(timezone=True), nullable=False),
    )
    op.create_index("ix_restore_session_deployment", "restore_session", ["deployment_id"])

    op.create_table(
        "restore_tenant_progress",
        sa.Column("session_id", sa.String(128), primary_key=True),
        sa.Column("tenant_id", sa.String(128), primary_key=True),
        sa.Column("applied_through_revision", sa.BigInteger(), nullable=False, server_default="0"),
        sa.Column("completed", sa.Boolean(), nullable=False, server_default="false"),
    )


def downgrade() -> None:
    op.drop_table("restore_tenant_progress")
    op.drop_index("ix_restore_session_deployment", table_name="restore_session")
    op.drop_table("restore_session")
    op.drop_table("authority_change_epoch")
    op.drop_column("retirement_key_fingerprint", "command_id")
    op.drop_column("retirement_key_fingerprint", "registered_by_operator_id")
