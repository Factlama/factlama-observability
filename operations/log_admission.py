"""Cross-cutting ADR-025 admission primitives shared by `collector` and
`query` (ADR-025 Phase 1, OBS-17) -- the only package both may import for
this (`pyproject.toml`'s import-linter contract keeps `collector` and
`query` independent of each other), mirroring
`operations/concurrency.py`'s own "framework-free primitive, FastAPI
wiring lives in each app.py" split.

Two checks, two different shapes, matching
`factlama-architecture/factlama-observability/docs/log-lifecycle-control.md`'s
own admission requirement exactly -- both now **live, uncached, per-
request lookups**:

- **Deployment generation**: `DeploymentAdmissionGate`, wired as
  middleware in each service's own `app.py`. "Cached SERVING state
  cannot authorize a new request while authority freshness is unknown."
  Independent review (2026-11-23) found the original TTL cache violated
  this directly: after `begin_fencing` had already committed `FENCING`,
  `is_admitted()` still returned `True` for up to the cache's own TTL --
  a real admission-after-fencing-began bug, not just staleness risk.
  Fixed by removing the cache entirely; every call re-checks the
  authority. These are cheap, indexed single-row reads, and the
  correctness requirement (no window where a committed `FENCING` is not
  yet observed) is worth more than the round-trip saved by caching it.
- **Tenant admission**: `is_tenant_admitted`, exposed as a `Depends`
  (`enforce_tenant_not_retired`-style caller in each app, chained after
  tenant auth, mirroring `enforce_tenant_concurrency_limit`'s own
  "a per-tenant gate that must run after auth, as a dependency, not
  middleware" shape). Independent review finding 3: "absence of a
  retirement row is not authorization" -- this now checks
  `is_tenant_enrolled`, not `is_tenant_retired`. A tenant that was never
  explicitly enrolled is denied, never admitted by default.

ADR-025 Phase 3 Slice B, increment 2: `DeploymentAdmissionGate` ALSO
checks database incarnation now, not just generation -- "admission must
check both incarnation and generation; generation alone must not allow
the old database to serve." See `LocalDatabaseIncarnationReader` below.

Independent review follow-up (2026-11-25, High): the ORIGINAL version
of this check let the live admission path itself self-seed an empty
marker from whatever the authority currently reported -- a worker
connected to the WRONG (unmarked) database got silently admitted the
moment the authority already reflected a post-promotion incarnation,
because the request that was supposed to be DENIED is what installed
the marker it then compared against. Worker admission is now
READ-ONLY: `LocalDatabaseIncarnationReader.read_local_incarnation`
never writes anything, and a missing marker is an unconditional denial,
never an invitation to adopt one. The marker is installed/replaced only
through two explicit, out-of-band write paths in
`storage.postgres.incarnation` (provisioning for a brand-new deployment;
the restore workflow for a candidate) -- neither reachable from here.
"""

from dataclasses import dataclass
from typing import Protocol

from lifecycle.backend import LogLifecycleAuthorityReader
from lifecycle.errors import LifecycleStateError, LifecycleUnavailableError


@dataclass(frozen=True)
class LocalIncarnation:
    """What `LocalDatabaseIncarnationReader.read_local_incarnation`
    returns -- a plain value type, not re-exported from `storage`, so
    this module stays storage-agnostic."""

    incarnation_id: str
    deployment_id: str


class LocalDatabaseIncarnationReader(Protocol):
    """A structural seam, not a storage dependency -- `operations`
    stays storage-agnostic (no import of `storage` anywhere in this
    module); the concrete implementation
    (`storage.postgres.incarnation.PostgresDatabaseIncarnationReader`)
    is constructed by each service's own `bootstrap.py` composition
    root and passed in here, the same way `LogLifecycleAuthorityReader`
    itself is."""

    async def read_local_incarnation(self) -> LocalIncarnation | None:
        """A plain, READ-ONLY lookup of this physical database's own
        marker -- never inserts, never updates, never seeds anything.
        `None` means no marker exists at all, which the gate treats as
        an unconditional denial. Raises
        `lifecycle.errors.LifecycleUnavailableError` on any failure
        reaching this database, never a raw storage exception, so
        callers here never need to import `storage`."""
        ...


class DeploymentAdmissionGate:
    """One process-wide instance per app. `is_admitted()` is a live
    check against the authority on every call -- no cache, no TTL.
    Fails closed (denies) on any `LifecycleUnavailableError`, never
    defaulting to "admitted" when the authority cannot be reached.

    Independent review follow-up (2026-11-25, Medium): also fails
    closed on `LifecycleStateError` -- `current_deployment_state` raises
    this (not `LifecycleUnavailableError`) for a deployment that is not
    registered at all. Before this fix, that case propagated uncaught
    out of this method into an unhandled 500, rather than the bounded
    503 `DEPENDENCY_UNAVAILABLE` an admission denial is supposed to
    produce. An unregistered deployment is exactly as inadmissible as
    an unreachable authority -- both are "cannot confirm SERVING," just
    for different reasons -- so both collapse to the same `False`.

    ADR-025 Phase 3 Slice B, increment 2: generation alone is not
    sufficient -- a worker could hold the correct `expected_generation`
    while still being physically connected to the WRONG (pre-promotion)
    database. `local_incarnation_reader` closes this: the local marker
    is a property of the physical database bytes, read-only from here,
    and compared live against the authority's current
    `database_incarnation_id` AND `deployment_id` on every call, exactly
    like generation already is. Independent review follow-up
    (2026-11-25, High): a MISSING marker denies -- it is never installed
    from here."""

    def __init__(
        self,
        reader: LogLifecycleAuthorityReader,
        *,
        deployment_id: str,
        expected_generation: int,
        local_incarnation_reader: LocalDatabaseIncarnationReader,
    ) -> None:
        self._reader = reader
        self._deployment_id = deployment_id
        self._expected_generation = expected_generation
        self._local_incarnation_reader = local_incarnation_reader

    async def is_admitted(self) -> bool:
        try:
            snapshot = await self._reader.current_deployment_state(self._deployment_id)
            if snapshot.state != "SERVING" or snapshot.generation != self._expected_generation:
                return False
            local = await self._local_incarnation_reader.read_local_incarnation()
        except (LifecycleUnavailableError, LifecycleStateError):
            return False
        if local is None:
            return False
        return (
            local.incarnation_id == snapshot.database_incarnation_id
            and local.deployment_id == self._deployment_id
        )


async def is_tenant_admitted(reader: LogLifecycleAuthorityReader, tenant_id: str) -> bool:
    """`True` iff `tenant_id` is currently `ENROLLED`. Fails closed
    (returns `False`) on any `LifecycleUnavailableError` -- never
    defaults to "admitted" on an authority outage, and never admits a
    tenant merely because it has not been retired (independent review
    finding 3: enrollment must be explicit)."""
    try:
        return await reader.is_tenant_enrolled(tenant_id)
    except LifecycleUnavailableError:
        return False
