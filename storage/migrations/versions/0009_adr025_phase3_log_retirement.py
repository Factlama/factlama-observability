"""ADR-025 Phase 3 Slice A: log deletion/expiry local-apply ledger

Revision ID: 0009
Revises: 0008
Create Date: 2026-11-24

Mirrors `storage/postgres/tables.py` exactly -- see that module's own
comments. `log_retired_identities`/`log_retirement_identity_aliases`
already exist (0008); this revision adds the new idempotency ledger
`apply_log_retirements` needs, plus (independent review, 2026-11-24,
finding 6) the log_id-keyed tombstone table that same method now writes.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0009"
down_revision: str | None = "0008"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "log_retirement_command_ledger",
        sa.Column("tenant_id", sa.String(128), primary_key=True),
        sa.Column("command_id", sa.String(128), primary_key=True),
        sa.Column("applied_at", sa.DateTime(timezone=True), nullable=False),
    )

    op.create_table(
        "log_retirement_tombstones",
        sa.Column("log_id", sa.String(128), primary_key=True),
        sa.Column("tenant_id", sa.String(128), nullable=False),
        sa.Column("reason", sa.String(16), nullable=False),
        sa.Column("retired_at", sa.DateTime(timezone=True), nullable=False),
    )


def downgrade() -> None:
    op.drop_table("log_retirement_tombstones")
    op.drop_table("log_retirement_command_ledger")
