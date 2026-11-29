"""The retirement-guard write statement, shared by the write path and the
schema probe.

Independent review (2026-11-28, round 8, finding 5): the schema probe
built its own `ON CONFLICT DO NOTHING` insert with an `EXACT` rule while
runtime emitted `DO UPDATE` with the union expression and wrote BOTH
rules -- so readiness passed a database carrying a constraint that
rejects a real `COMPATIBILITY` guard. The probe was testing a statement
runtime never emits.

Its own module rather than a function on the backend, because
`storage.postgres.engine` imports the schema checker and the backend
imports the engine -- sharing it through the backend would be a cycle.
Depends only on the table definitions and the rule enum.
"""

from typing import Any

from sqlalchemy import case, or_
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.sql import Executable

from storage.logs import RetirementMatchRule
from storage.postgres.tables import log_retired_identities

_GUARD_CONFLICT_COLUMNS = [
    "tenant_id",
    "project_id",
    "application_id",
    "key_id",
    "retirement_hmac",
]


def guard_match_rule_union(incoming_values: Any) -> Any:
    """The `ON CONFLICT` update preserving the UNION of two durable match
    rules when a guard row collides.

    Independent review (2026-11-27, round 7, finding 4, High): both guard
    inserts used `ON CONFLICT DO NOTHING`, so replaying a valid
    `COMPATIBILITY` retirement against an existing `EXACT` guard silently
    kept the guard `EXACT` -- and a compatibility retirement that cannot
    install its compatibility guard stops covering the records it exists
    to cover.

    `COMPATIBILITY` is the broader authorization, so the union is: if
    EITHER the stored rule or the incoming one is `COMPATIBILITY`, the row
    ends up `COMPATIBILITY`. Symmetric and order-independent, so replaying
    the same two events in either order reaches the same durable state --
    which is what makes a resumed replay safe. A `COMPATIBILITY` guard is
    never narrowed back to `EXACT` by a later exact retirement."""
    compatibility = RetirementMatchRule.COMPATIBILITY.value
    return case(
        (
            or_(
                incoming_values.match_rule == compatibility,
                log_retired_identities.c.match_rule == compatibility,
            ),
            compatibility,
        ),
        else_=RetirementMatchRule.EXACT.value,
    )


def build_guard_upsert(rows: list[dict[str, Any]]) -> Executable:
    """The guard-insert statement the retirement write path emits.

    `rows` must already be de-duplicated on the conflict key: `DO UPDATE`
    cannot affect one row twice in a single command (round 7)."""
    guard_insert = pg_insert(log_retired_identities)
    return guard_insert.values(rows).on_conflict_do_update(
        index_elements=_GUARD_CONFLICT_COLUMNS,
        set_={"match_rule": guard_match_rule_union(guard_insert.excluded)},
    )
