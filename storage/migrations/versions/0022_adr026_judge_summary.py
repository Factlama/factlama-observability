"""ADR-026's optional metadata-only judge coverage projection.

Revision ID: 0022
Revises: 0021
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

revision: str = "0022"
down_revision: str | None = "0021"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "reliability_events",
        sa.Column("judge_summary_json", JSONB(none_as_null=True), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("reliability_events", "judge_summary_json")
