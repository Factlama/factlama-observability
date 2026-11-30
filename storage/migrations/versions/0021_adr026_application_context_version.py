"""ADR-026: persist application generation-context revision on events.

Revision ID: 0021
Revises: 0020
Create Date: 2026-11-30

Nullable and without a backfill: older ReliabilityEvents did not carry this
metadata, so existing rows correctly remain unknown.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0021"
down_revision: str | None = "0020"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "reliability_events",
        sa.Column("application_context_version", sa.String(128), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("reliability_events", "application_context_version")
