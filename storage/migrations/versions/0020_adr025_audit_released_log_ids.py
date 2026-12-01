"""ADR-025 Phase 4 item 3 slice 2: let one audit row name the records a
search actually released.

`log_content_access_audit` was built for slice 1's single-record read, so
its only record reference is the scalar `log_id` column. A search has no
single record of its own -- it spans a window and a scope and releases up
to one page of bodies -- and ADR-025 Section 5 requires auditing it with
"bounded released log IDs" rather than merely recording that a search ran.
`log_content_access_audit.schema.json`'s own `released_log_ids` field has
specified that since 2026-11-22; this is the column it needs.

`JSONB`, not a child table or a delimited string:

- A child table would make a search's audit non-atomic -- the parent row
  could commit while its released-id rows did not, and Section 5's rule
  is that an audit either commits in full before release or releases
  nothing. One row, one commit.
- A delimited string has no escaping rule, the same defect ADR-025's own
  scope-binding keys were rejected for; `log_id` is an `OpaqueId` and
  nothing constrains it away from a delimiter.
- `JSONB` also distinguishes the EMPTY LIST from SQL `NULL`, which this
  table genuinely needs: `[]` records a search that released nothing (a
  zero-match run, a budget-exhausted page with no match yet, or a denied
  execution) and is a real audited outcome, while `NULL` is reserved for
  a `READ_CONTENT` row, which has no released-id list at all. Collapsing
  those two would make "the search ran and found nothing" -- the case
  Section 5 calls out by name -- indistinguishable from "this is not a
  search".

Nullable, with no backfill. Every existing row predates search and is a
`READ_CONTENT` row, for which `NULL` is the correct and intended value;
writing `[]` onto them would assert they were searches that released
nothing. The `operation`-dependent shape is enforced by the writer and by
the contract, not by a column-level `NOT NULL` that cannot express "iff".

Revision ID: 0020
Revises: 0019
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0020"
down_revision: str | None = "0019"
branch_labels: str | None = None
depends_on: str | None = None

_TABLE = "log_content_access_audit"
_COLUMN = "released_log_ids"


def upgrade() -> None:
    op.add_column(_TABLE, sa.Column(_COLUMN, postgresql.JSONB, nullable=True))


def downgrade() -> None:
    # Same rule as migration 0016's own downgrade, for the same reason:
    # this column holds audit history (which records a search released,
    # recoverable from nowhere else), so dropping it is destroying audit
    # history, not reverting a schema. Only rows that actually populated
    # it block the drop -- a deployment that upgraded but never ran a
    # search can still downgrade cleanly. ACCESS EXCLUSIVE inside the
    # migration's own transaction so a concurrent search cannot audit
    # between the count and the drop.
    op.execute(sa.text(f"LOCK TABLE {_TABLE} IN ACCESS EXCLUSIVE MODE"))
    rows = (
        op.get_bind()
        .execute(sa.text(f"SELECT count(*) FROM {_TABLE} WHERE {_COLUMN} IS NOT NULL"))
        .scalar()
    )
    if rows:
        raise RuntimeError(
            f"refusing to downgrade: {_TABLE}.{_COLUMN} is populated on {rows} row(s), each "
            "recording which log records an authorized search actually released. ADR-025 "
            "Section 5 requires that evidence be retained on its own independently-defined "
            "schedule; dropping the column would destroy it. Expire or export those rows "
            "deliberately first."
        )
    op.drop_column(_TABLE, _COLUMN)
