"""ADR-025 Phase 4 item 3 (read side): the durable, fail-closed log
content access audit.

ADR-025 Section 5: "Content reads and searches use durable fail-closed
access auditing. Audit authorized query execution, including zero-match
searches, without storing body text, search text, raw credentials or
body-derived hashes. Record scope, actor fingerprint, request ID,
operation, timestamp and bounded outcome... If audit persistence fails,
release neither content nor body-derived matches/counts. Define audit
retention independently from body retention before implementation."

The column set is deliberately minimal, and what it OMITS is the point:
no body text, no ciphertext copy, no search text, no digest of search
text, and no body-derived hash of any kind -- so this table can never
become a second retained representation of a message. `actor_fingerprint`
is a digest of the presented credential, never the credential.

`retention_cutoff_at` is stored per row rather than derived at read time,
so audit retention is a property of the record itself and stays
independent of body retention (which lives on `log_content.expires_at`
and is unrelated). Content expiry never touches this table.

Revision ID: 0016
Revises: 0015
"""

import sqlalchemy as sa
from alembic import op

revision: str = "0016"
down_revision: str | None = "0015"
branch_labels: str | None = None
depends_on: str | None = None

_TABLE = "log_content_access_audit"


def upgrade() -> None:
    op.create_table(
        _TABLE,
        sa.Column("audit_id", sa.String(128), primary_key=True),
        sa.Column("tenant_id", sa.String(128), nullable=False),
        sa.Column("project_id", sa.String(128), nullable=True),
        sa.Column("application_id", sa.String(128), nullable=True),
        sa.Column("actor_fingerprint", sa.String(128), nullable=False),
        sa.Column("request_id", sa.String(128), nullable=True),
        sa.Column("operation", sa.String(32), nullable=False),
        sa.Column("log_id", sa.String(128), nullable=True),
        sa.Column("outcome", sa.String(48), nullable=False),
        sa.Column("occurred_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("retention_cutoff_at", sa.DateTime(timezone=True), nullable=False),
    )
    op.create_index("ix_log_content_access_audit_tenant_time", _TABLE, ["tenant_id", "occurred_at"])
    op.create_index("ix_log_content_access_audit_retention", _TABLE, ["retention_cutoff_at"])


def downgrade() -> None:
    # Dropping an access-audit table destroys audit history, which is the
    # one thing it exists to retain. Refuse while it holds rows rather
    # than discarding them as a schema side effect; an operator who
    # genuinely intends to discard audit history must do so explicitly.
    # Decided under ACCESS EXCLUSIVE inside the migration's own
    # transaction so a concurrent read cannot audit between the count and
    # the DROP.
    op.execute(sa.text(f"LOCK TABLE {_TABLE} IN ACCESS EXCLUSIVE MODE"))
    rows = op.get_bind().execute(sa.text(f"SELECT count(*) FROM {_TABLE}")).scalar()
    if rows:
        raise RuntimeError(
            f"refusing to downgrade: {_TABLE} holds {rows} audit row(s), and dropping the "
            "table would destroy access-audit history that ADR-025 Section 5 requires be "
            "retained on its own independently-defined schedule. Expire or export them "
            "deliberately first."
        )
    op.drop_index("ix_log_content_access_audit_retention", table_name=_TABLE)
    op.drop_index("ix_log_content_access_audit_tenant_time", table_name=_TABLE)
    op.drop_table(_TABLE)
