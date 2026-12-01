"""OBS-17: LogLifecycleAuthority foundation schema (ADR-025 Phase 1)

Revision ID: 0001
Revises: None
Create Date: 2026-11-23

Mirrors `lifecycle/postgres/tables.py` exactly -- see that module's own
comments for the rationale behind each table and column. Creates all six
authority record types; only `deployment_state`, `tenant_state` and
`authority_operation` carry real command logic in Phase 1.

Revised 2026-11-23 (independent review, before this schema shipped to any
real deployment -- edited in place rather than adding a second
migration): `deployment_state.state` now defaults `FENCED`, not
`SERVING` (finding 2); `tenant_state.state` has no default, since it is
now a real two-value lifecycle (`ENROLLED`/`RETIRED`) rather than
"presence always means retired" (finding 3); `authority_operation`
gained `request_params_json` (finding 4).
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

revision: str = "0001"
down_revision: str | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "deployment_state",
        sa.Column("deployment_id", sa.String(128), primary_key=True),
        sa.Column("generation", sa.Integer(), nullable=False, server_default="1"),
        sa.Column("authority_revision", sa.BigInteger(), nullable=False, server_default="0"),
        sa.Column("database_incarnation_id", sa.String(128), nullable=False),
        sa.Column("state", sa.String(32), nullable=False, server_default="FENCED"),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
    )

    op.create_table(
        "tenant_state",
        sa.Column("tenant_id", sa.String(128), primary_key=True),
        sa.Column("state", sa.String(32), nullable=False),
        sa.Column("command_id", sa.String(128), nullable=False),
        sa.Column("authority_revision", sa.BigInteger(), nullable=False),
        sa.Column("operator_fingerprint", sa.String(256), nullable=False),
        sa.Column("decided_at", sa.DateTime(timezone=True), nullable=False),
    )

    op.create_table(
        "authority_operation",
        sa.Column("scope_type", sa.String(16), primary_key=True),
        sa.Column("scope_id", sa.String(128), primary_key=True),
        sa.Column("command_id", sa.String(128), primary_key=True),
        sa.Column("operation", sa.String(32), nullable=False),
        sa.Column("state", sa.String(32), nullable=False),
        sa.Column("error_code", sa.String(64), nullable=True),
        sa.Column("operator_fingerprint", sa.String(256), nullable=False),
        sa.Column("request_params_json", JSONB, nullable=False, server_default="{}"),
        sa.Column("evidence_ids_json", JSONB, nullable=False, server_default="[]"),
        sa.Column("generation", sa.Integer(), nullable=True),
        sa.Column("authority_revision", sa.BigInteger(), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("decided_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.create_index(
        "ix_authority_operation_scope_created",
        "authority_operation",
        ["scope_type", "scope_id", "created_at"],
    )

    op.create_table(
        "retirement_event",
        sa.Column("tenant_id", sa.String(128), primary_key=True),
        sa.Column("revision", sa.BigInteger(), primary_key=True),
        sa.Column("command_id", sa.String(128), nullable=False),
        sa.Column("project_id", sa.String(128), nullable=False),
        sa.Column("application_id", sa.String(128), nullable=False),
        sa.Column("log_id", sa.String(128), nullable=False),
        sa.Column("retirement_key_id", sa.String(128), nullable=False),
        sa.Column("retirement_hmac", sa.String(64), nullable=False),
        sa.Column("reason", sa.String(16), nullable=False),
        sa.Column("decided_at", sa.DateTime(timezone=True), nullable=False),
    )
    op.create_index(
        "ix_retirement_event_tenant_command", "retirement_event", ["tenant_id", "command_id"]
    )

    op.create_table(
        "tenant_retirement_event",
        sa.Column("tenant_id", sa.String(128), primary_key=True),
        sa.Column("command_id", sa.String(128), nullable=False),
        sa.Column("revision", sa.BigInteger(), nullable=False),
        sa.Column("decision", sa.String(32), nullable=False),
        sa.Column("decided_at", sa.DateTime(timezone=True), nullable=False),
    )

    op.create_table(
        "retirement_key_fingerprint",
        sa.Column("key_id", sa.String(128), primary_key=True),
        sa.Column("sha256_fingerprint", sa.String(64), nullable=False),
        sa.Column("registered_at", sa.DateTime(timezone=True), nullable=False),
    )


def downgrade() -> None:
    op.drop_table("retirement_key_fingerprint")
    op.drop_table("tenant_retirement_event")
    op.drop_index("ix_retirement_event_tenant_command", table_name="retirement_event")
    op.drop_table("retirement_event")
    op.drop_index("ix_authority_operation_scope_created", table_name="authority_operation")
    op.drop_table("authority_operation")
    op.drop_table("tenant_state")
    op.drop_table("deployment_state")
