"""ADR-025 Phase 3 Slice B, independent review follow-up (2026-11-25):
bind restore-tenant completion to a verified candidate incarnation and
authority epoch

Revision ID: 0004
Revises: 0003
Create Date: 2026-11-25

Finding: `completed` was OR-merged on every acknowledgement, so a
tenant's durable `completed=true` could survive a LATER reconciliation
pass that discovered a new block (a newly journaled retirement
referencing a missing key). `restore_tenant_progress` had no column
recording which candidate incarnation or which authority epoch a given
`completed` value was actually verified against, so there was nothing
for a future promotion step to re-check staleness against either.

This revision adds `candidate_incarnation_id` (the specific candidate
database this row's completion claim is about -- `restore/replay.py`
now verifies it against `restore_session.candidate_incarnation_id`
before writing) and `verified_through_epoch` (the authority's own
`current_authority_change_epoch` as observed at the start of the
reconciliation pass that produced this row's current `completed`
value). Both columns, together with `completed` itself, are now
overwritten plainly on every acknowledgement -- never OR-merged or
monotonic -- so a later BLOCKED pass correctly clears a stale
`completed=true` back to `false`. `applied_through_revision` keeps its
existing GREATEST-monotonic merge: replay progress and completion
status are tracked independently, per the review's own instruction.

No existing rows exist yet (this table has had no real writer prior to
this review round), so the new columns can be added NOT NULL directly
without a backfill default.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0004"
down_revision: str | None = "0003"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "restore_tenant_progress",
        sa.Column("candidate_incarnation_id", sa.String(128), nullable=False, server_default=""),
    )
    op.add_column(
        "restore_tenant_progress",
        sa.Column("verified_through_epoch", sa.BigInteger(), nullable=False, server_default="0"),
    )
    op.alter_column("restore_tenant_progress", "candidate_incarnation_id", server_default=None)
    op.alter_column("restore_tenant_progress", "verified_through_epoch", server_default=None)


def downgrade() -> None:
    op.drop_column("restore_tenant_progress", "verified_through_epoch")
    op.drop_column("restore_tenant_progress", "candidate_incarnation_id")
