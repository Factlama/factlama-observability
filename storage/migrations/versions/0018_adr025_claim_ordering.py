"""ADR-025 Phase 4 item 2: record the authority-issued ordering on the
candidate-side attempt claim.

Independent review (2026-11-28, round 8, finding 1, High). The claim
recorded only which attempt held it, so a runner that registered first
and claimed late simply overwrote a newer runner's claim and regained
write access to a database that had already been reconciled and promoted
-- then cleared a freshly ingested body's ciphertext.

With the ordering stored, a claim is only accepted when it strictly
advances it, so a late claim from an older attempt is a no-op.

Existing rows default to 0, the lowest possible, so any real attempt
outranks a claim written before this migration.

Revision ID: 0018
Revises: 0017
"""

import sqlalchemy as sa
from alembic import op

revision: str = "0018"
down_revision: str | None = "0017"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.add_column(
        "candidate_reconciliation_attempt",
        sa.Column("attempt_seq", sa.BigInteger, nullable=False, server_default="0"),
    )


def downgrade() -> None:
    op.drop_column("candidate_reconciliation_attempt", "attempt_seq")
