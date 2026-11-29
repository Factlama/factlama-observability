"""ADR-025 Phase 2: log ingestion, scope mapping, storage, retirement controls

Revision ID: 0008
Revises: 0007
Create Date: 2026-11-23

Mirrors `storage/postgres/tables.py` exactly -- see that module's own
comments for the rationale behind each table's shape. All six tables are
telemetry-local (this database, not the LogLifecycleAuthority's own
separate database), per the project owner's explicit confirmation that
`log_retired_identities`/`log_retirement_key_fingerprints` are a fast,
local check with no cross-database call on the hot ingestion path.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

revision: str = "0008"
down_revision: str | None = "0007"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "normalized_logs",
        sa.Column("log_id", sa.String(128), primary_key=True),
        sa.Column("schema_version", sa.String(16), nullable=False),
        sa.Column("mapping_version", sa.String(128), nullable=False),
        sa.Column("semconv_version", sa.String(128), nullable=False),
        sa.Column("scope_mapping_version", sa.String(128), nullable=False),
        sa.Column("retirement_hmac", sa.String(128), nullable=False),
        sa.Column("retirement_key_id", sa.String(128), nullable=False),
        sa.Column("tenant_id", sa.String(128), nullable=False),
        sa.Column("project_id", sa.String(128), nullable=False),
        sa.Column("application_id", sa.String(128), nullable=False),
        sa.Column("observed_time", sa.DateTime(timezone=True), nullable=False),
        sa.Column("event_time", sa.DateTime(timezone=True), nullable=True),
        sa.Column("effective_event_time", sa.DateTime(timezone=True), nullable=False),
        sa.Column("effective_event_time_source", sa.String(32), nullable=False),
        sa.Column("service_namespace", sa.String(256), nullable=True),
        sa.Column("service_name", sa.String(256), nullable=True),
        sa.Column("environment", sa.String(256), nullable=True),
        sa.Column("trace_id", sa.String(32), nullable=True),
        sa.Column("span_id", sa.String(16), nullable=True),
        sa.Column("severity", sa.String(16), nullable=True),
        sa.Column("capture_mode", sa.String(32), nullable=False),
        sa.Column("body_status", sa.String(32), nullable=False),
        sa.Column("ingestion_seq", sa.BigInteger(), nullable=False),
        sa.Column("received_at", sa.DateTime(timezone=True), nullable=False),
    )
    op.create_index(
        "ix_normalized_logs_tenant_seq", "normalized_logs", ["tenant_id", "ingestion_seq"]
    )
    op.create_index(
        "ix_normalized_logs_tenant_effective_event_time",
        "normalized_logs",
        ["tenant_id", "effective_event_time"],
    )

    op.create_table(
        "log_content",
        sa.Column("log_id", sa.String(128), primary_key=True),
        sa.Column("schema_version", sa.String(16), nullable=False),
        sa.Column("tenant_id", sa.String(128), nullable=False),
        sa.Column("project_id", sa.String(128), nullable=False),
        sa.Column("application_id", sa.String(128), nullable=False),
        sa.Column("capture_mode", sa.String(32), nullable=False),
        sa.Column("captured_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("body_status", sa.String(32), nullable=False),
        sa.Column("key_id", sa.String(128), nullable=True),
        sa.Column("payload_version", sa.String(32), nullable=True),
        sa.Column("nonce", sa.LargeBinary(), nullable=True),
        sa.Column("ciphertext", sa.LargeBinary(), nullable=True),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.create_index("ix_log_content_expiry", "log_content", ["expires_at"])

    op.create_table(
        "log_batch_ingestion_digests",
        sa.Column("tenant_id", sa.String(128), primary_key=True),
        sa.Column("digest", sa.String(64), primary_key=True),
        sa.Column("first_seen_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("original_accepted_count", sa.Integer(), nullable=False),
        sa.Column("original_unsupported_body_count", sa.Integer(), nullable=False),
        sa.Column("original_rejected_json", JSONB(), nullable=False),
    )
    op.create_index("ix_log_batch_digests_expiry", "log_batch_ingestion_digests", ["expires_at"])

    op.create_table(
        "log_retired_identities",
        sa.Column("tenant_id", sa.String(128), primary_key=True),
        sa.Column("project_id", sa.String(128), primary_key=True),
        sa.Column("application_id", sa.String(128), primary_key=True),
        sa.Column("key_id", sa.String(128), primary_key=True),
        sa.Column("retirement_hmac", sa.String(128), primary_key=True),
        sa.Column("retired_at", sa.DateTime(timezone=True), nullable=False),
    )

    op.create_table(
        "log_retirement_key_fingerprints",
        sa.Column("key_id", sa.String(128), primary_key=True),
        sa.Column("fingerprint", sa.String(64), nullable=False),
        sa.Column("first_seen_at", sa.DateTime(timezone=True), nullable=False),
    )

    op.create_table(
        "log_ingestion_counters",
        sa.Column("tenant_id", sa.String(128), primary_key=True),
        sa.Column("committed_through_seq", sa.BigInteger(), nullable=False, server_default="0"),
    )

    # Independent review (2026-11-23): added in place -- this migration
    # has never shipped to a real deployment, same precedent OBS-17's
    # own 0001 migration followed for its own round-1 fixes.
    op.create_table(
        "log_retirement_identity_aliases",
        sa.Column("log_id", sa.String(128), primary_key=True),
        sa.Column("key_id", sa.String(128), primary_key=True),
        sa.Column("tenant_id", sa.String(128), nullable=False),
        sa.Column("project_id", sa.String(128), nullable=False),
        sa.Column("application_id", sa.String(128), nullable=False),
        sa.Column("retirement_hmac", sa.String(128), nullable=False),
    )
    op.create_index(
        "ix_log_retirement_identity_aliases_key_id",
        "log_retirement_identity_aliases",
        ["key_id"],
    )


def downgrade() -> None:
    op.drop_index(
        "ix_log_retirement_identity_aliases_key_id",
        table_name="log_retirement_identity_aliases",
    )
    op.drop_table("log_retirement_identity_aliases")
    op.drop_table("log_ingestion_counters")
    op.drop_table("log_retirement_key_fingerprints")
    op.drop_table("log_retired_identities")
    op.drop_index("ix_log_batch_digests_expiry", table_name="log_batch_ingestion_digests")
    op.drop_table("log_batch_ingestion_digests")
    op.drop_index("ix_log_content_expiry", table_name="log_content")
    op.drop_table("log_content")
    op.drop_index("ix_normalized_logs_tenant_effective_event_time", table_name="normalized_logs")
    op.drop_index("ix_normalized_logs_tenant_seq", table_name="normalized_logs")
    op.drop_table("normalized_logs")
