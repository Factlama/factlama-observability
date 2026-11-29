"""ADR-025 Phase 3 Slice B, increment 2: database_incarnation (the
incarnation-proof admission check's local ground truth)

Revision ID: 0012
Revises: 0011
Create Date: 2026-11-25

Mirrors `storage/postgres/tables.py`'s own comments on this table.
Deliberately a single-row table (fixed `marker="CURRENT"` PK, same
convention as `lifecycle.postgres.tables.authority_change_epoch`'s own
`epoch_marker="GLOBAL"`), physically written into whichever database
this telemetry schema is deployed against -- never fetched fresh from
the authority on every check. Lives on EVERY telemetry database (the
live one and any restore candidate), same as every other table in this
file; this is schema-only here -- `operations.log_admission.
DeploymentAdmissionGate` is this table's first writer, self-seeding it
lazily on first contact rather than at startup (so a configured-but-
unreachable authority cannot crash the whole service over this check).
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0012"
down_revision: str | None = "0011"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "database_incarnation",
        sa.Column("marker", sa.String(16), primary_key=True),
        sa.Column("incarnation_id", sa.String(128), nullable=False),
        sa.Column("deployment_id", sa.String(128), nullable=False),
        sa.Column("established_at", sa.DateTime(timezone=True), nullable=False),
    )


def downgrade() -> None:
    op.drop_table("database_incarnation")
