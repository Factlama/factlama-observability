"""ADR-025 Phase 4 item 2: allow more than one retirement identity per
(log_id, key_id) in log_retirement_identity_aliases.

Independent review (2026-11-27, finding 1, High). The structured capture
profile gives one record TWO identity representations under the same key:
its own envelope-derived identity, and the pre-item-2 representation (a
structured body was an unsupported kind then, so it carried no identity
body at all). Both must be PERSISTED, not merely checked at ingestion --
deletion resolves stored aliases, so without the second row, deleting a
record ingested before item 2 left its newly-captured duplicate's
ciphertext live.

The old primary key `(log_id, key_id)` could not express that: the insert
uses `ON CONFLICT (log_id, key_id) DO NOTHING`, so the second identity was
silently dropped. `retirement_hmac` joins the key, which is exactly the
column that distinguishes the two representations.

Widening a primary key is safe going forward: every existing row remains
valid and uniquely identified under the wider key.

`downgrade` is NOT unconditionally safe, and deliberately refuses rather
than pretending otherwise. Independent review (2026-11-27, round 4,
finding 3): an earlier version collapsed each `(log_id, key_id)` group to
its lexicographically lowest `retirement_hmac`. That is silent, permanent
destruction of exactly the data this migration exists to preserve -- the
reviewer confirmed against PostgreSQL that the surviving row can be the
one NOT referenced by `normalized_logs.retirement_hmac`, leaving a live
record whose own identity has no alias at all (which
`_resolve_alias_closure` then reports as an anomaly, and which
`install_retirement_guard_for_candidate` treats as an incomplete alias
inventory). Choosing the referenced row instead is no better: it still
discards the other representation, which is the round-3 defect verbatim.

There is no way to preserve two hmacs per `(log_id, key_id)` under a key
that permits one, so `downgrade` raises as soon as any record actually has
more than one. It still succeeds on a database where no record ever got a
second alias, which is the only case where the narrow key can represent
the data -- so a rollback performed before any multi-alias record was
written works, and one performed after fails loudly instead of corrupting
the identity inventory.

Revision ID: 0013
Revises: 0012
"""

import sqlalchemy as sa
from alembic import op

revision: str = "0013"
down_revision: str | None = "0012"
branch_labels: str | None = None
depends_on: str | None = None

_TABLE = "log_retirement_identity_aliases"
_OLD_PK = f"{_TABLE}_pkey"


def upgrade() -> None:
    op.drop_constraint(_OLD_PK, _TABLE, type_="primary")
    op.create_primary_key(_OLD_PK, _TABLE, ["log_id", "key_id", "retirement_hmac"])


def downgrade() -> None:
    # Refuse rather than discard an identity. See this module's docstring
    # (independent review 2026-11-27, round 4, finding 3) -- a record with
    # two representations under one key cannot be expressed by the narrow
    # primary key, and dropping either one silently breaks retirement.
    affected = (
        op.get_bind()
        .execute(
            sa.text(
                f"""
                SELECT count(*) FROM (
                    SELECT log_id, key_id
                    FROM {_TABLE}
                    GROUP BY log_id, key_id
                    HAVING count(*) > 1
                ) AS multi
                """
            )
        )
        .scalar()
    )
    if affected:
        raise RuntimeError(
            f"refusing to downgrade: {affected} (log_id, key_id) group(s) in {_TABLE} hold "
            "more than one retirement identity, and the narrow (log_id, key_id) primary key "
            "this downgrade restores cannot represent them. Dropping either identity would "
            "silently break record deletion across the Phase 4 item 2 rollout boundary "
            "(ADR-025). To roll back past revision 0013 you must first establish, per "
            "affected record, that the discarded representation is genuinely unreachable -- "
            "there is no tested automatic way to do that, so this migration will not guess."
        )
    op.drop_constraint(_OLD_PK, _TABLE, type_="primary")
    op.create_primary_key(_OLD_PK, _TABLE, ["log_id", "key_id"])
