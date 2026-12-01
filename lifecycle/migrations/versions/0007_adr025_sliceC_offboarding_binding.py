"""ADR-025 Phase 3 Slice C, independent review (2026-11-26): bind the
tenant offboarding decision to the deployment, database incarnation,
and fenced generation it was actually decided against

Revision ID: 0007
Revises: 0006
Create Date: 2026-11-26

Finding: `offboard_purge_tenant` verified only that the authority held
a `DECISION_DURABLE` decision for `(tenant_id, command_id)` -- nothing
tied that decision to a SPECIFIC physical database. An empty database
belonging to a different deployment could satisfy "footprint is
empty" trivially and acknowledge `LIVE_PURGED`, while the tenant's real
data remained untouched on the correct, original database -- the same
class of gap Slice B's own restore candidate-identity review already
found and fixed for `begin_restore`/`provision_candidate_identity`.

This revision adds `deployment_id`, `database_incarnation_id`, and
`fenced_generation` to `tenant_retirement_event`, captured once at
`begin_tenant_offboarding` time from that call's own locked
`deployment_state` read. `storage.postgres.backend.
PostgresTelemetryStore.offboard_purge_tenant` now verifies the LOCAL
database's own incarnation marker against this binding BEFORE any
deletion, and `acknowledge_tenant_offboarding_purge` requires the
caller to supply (and re-verifies) the same binding, plus a fresh
check that the deployment is STILL fenced at this exact generation,
before recording completion.

No existing rows exist yet (this table's first writer was Slice C,
added in the immediately preceding review round), so the new columns
can be added NOT NULL directly without a real backfill -- the
temporary `server_default` below exists only to satisfy Alembic's
own column-add mechanics, not to backfill real data.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0007"
down_revision: str | None = "0006"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "tenant_retirement_event",
        sa.Column("deployment_id", sa.String(128), nullable=False, server_default=""),
    )
    op.add_column(
        "tenant_retirement_event",
        sa.Column("database_incarnation_id", sa.String(128), nullable=False, server_default=""),
    )
    op.add_column(
        "tenant_retirement_event",
        sa.Column("fenced_generation", sa.Integer(), nullable=False, server_default="0"),
    )
    op.alter_column("tenant_retirement_event", "deployment_id", server_default=None)
    op.alter_column("tenant_retirement_event", "database_incarnation_id", server_default=None)
    op.alter_column("tenant_retirement_event", "fenced_generation", server_default=None)


def downgrade() -> None:
    op.drop_column("tenant_retirement_event", "fenced_generation")
    op.drop_column("tenant_retirement_event", "database_incarnation_id")
    op.drop_column("tenant_retirement_event", "deployment_id")
