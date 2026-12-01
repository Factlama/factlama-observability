"""ADR-025 Phase 3 Slice A: log deletion/expiry + evidence attestation

Revision ID: 0002
Revises: 0001
Create Date: 2026-11-24

Mirrors `lifecycle/postgres/tables.py` exactly -- see that module's own
comments for the rationale behind each table. `retirement_event` already
exists (0001, schema-only); this revision adds the two tables this slice
needs and gives `retirement_event` its first real writer.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

revision: str = "0002"
down_revision: str | None = "0001"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "fencing_evidence_attestation",
        sa.Column("evidence_id", sa.String(128), primary_key=True),
        sa.Column("deployment_id", sa.String(128), nullable=False),
        sa.Column("operation", sa.String(32), nullable=False),
        sa.Column("operator_fingerprint", sa.String(256), nullable=False),
        # Independent review follow-up (2026-11-24, unresolved design
        # note): the accepted design's own content boundary excludes
        # free-text diagnostics -- a list of structured
        # `{"assertion_code":..., "evidence_reference":...}` objects,
        # each a BOUNDED pointer to evidence living elsewhere, never
        # free prose.
        sa.Column("assertions_json", JSONB(), nullable=False),
        # Independent review (2026-11-24, finding 3): binds each
        # attestation to the exact fencing cycle/physical database it
        # was issued against, so a stale attestation can never satisfy
        # verification for a later generation or a restored incarnation.
        sa.Column("generation", sa.Integer(), nullable=False),
        sa.Column("database_incarnation_id", sa.String(128), nullable=False),
        sa.Column("attested_at", sa.DateTime(timezone=True), nullable=False),
    )
    op.create_index(
        "ix_fencing_evidence_attestation_deployment",
        "fencing_evidence_attestation",
        ["deployment_id"],
    )

    op.create_table(
        "log_retirement_journal_counters",
        sa.Column("tenant_id", sa.String(128), primary_key=True),
        sa.Column("next_revision", sa.BigInteger(), nullable=False, server_default="1"),
    )

    # Independent review (2026-11-24, finding 2): tracks, per tenant, how
    # far the telemetry side has durably confirmed applying a journaled
    # retirement -- `reopen` requires every tenant to be caught up before
    # any deployment may resume SERVING.
    op.create_table(
        "log_retirement_reconciliation",
        sa.Column("tenant_id", sa.String(128), primary_key=True),
        sa.Column("applied_through_revision", sa.BigInteger(), nullable=False, server_default="0"),
    )

    # Independent review follow-up (2026-11-24, finding 1): one row per
    # (tenant, command) ever acknowledged, so reconciliation can advance
    # only through a CONTIGUOUS prefix of completed command ranges,
    # never past a gap left by a still-unapplied earlier command.
    op.create_table(
        "log_retirement_applied_commands",
        sa.Column("tenant_id", sa.String(128), primary_key=True),
        sa.Column("command_id", sa.String(128), primary_key=True),
        sa.Column("start_revision", sa.BigInteger(), nullable=False),
        sa.Column("end_revision", sa.BigInteger(), nullable=False),
        sa.Column("acknowledged_at", sa.DateTime(timezone=True), nullable=False),
    )
    op.create_index(
        "ix_log_retirement_applied_commands_tenant_start",
        "log_retirement_applied_commands",
        ["tenant_id", "start_revision"],
    )


def downgrade() -> None:
    op.drop_index(
        "ix_log_retirement_applied_commands_tenant_start",
        table_name="log_retirement_applied_commands",
    )
    op.drop_table("log_retirement_applied_commands")
    op.drop_table("log_retirement_reconciliation")
    op.drop_table("log_retirement_journal_counters")
    op.drop_index(
        "ix_fencing_evidence_attestation_deployment", table_name="fencing_evidence_attestation"
    )
    op.drop_table("fencing_evidence_attestation")
