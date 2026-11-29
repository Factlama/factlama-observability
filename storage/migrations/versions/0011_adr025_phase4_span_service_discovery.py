"""ADR-025 Phase 4: typed service/environment fields on spans

Revision ID: 0011
Revises: 0010
Create Date: 2026-11-25

Mirrors `storage/postgres/tables.py` exactly -- see that module's own
comments. `normalized_logs` already carries `service_namespace`/
`service_name`/`environment` as first-class fields; `spans` only ever
had them reachable, unindexed, inside `resource_attributes_json`. This
revision adds the matching typed columns plus the discovery selector's
own composite index.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0011"
down_revision: str | None = "0010"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column("spans", sa.Column("service_namespace", sa.String(256), nullable=True))
    op.add_column("spans", sa.Column("service_name", sa.String(256), nullable=True))
    op.add_column("spans", sa.Column("environment", sa.String(256), nullable=True))
    op.create_index(
        "ix_spans_tenant_service_environment",
        "spans",
        ["tenant_id", "service_name", "environment"],
    )


def downgrade() -> None:
    op.drop_index("ix_spans_tenant_service_environment", table_name="spans")
    op.drop_column("spans", "environment")
    op.drop_column("spans", "service_name")
    op.drop_column("spans", "service_namespace")
