"""ADR-025 Phase 4 item 2: the lifecycle overlap matrix, with real
Collector-produced ciphertext.

The last named item 2 acceptance item. Every case here drives a genuine
`PRESENT` body through the Collector's OTLP ingress and the encrypted
`LogContentStore` -- never a hand-seeded placeholder -- because the point
is what happens to *real retained content* when two lifecycle operations
overlap. Where a case needs that content on a restore candidate, the
Collector's own rows are copied there, which is what restoring a backup
physically is.

**Forced interleaving, not sequential ordering.** ADR-024's own round-2
review established that passing sequential tests say nothing about
concurrent correctness, and ADR-025's rounds 7-9 then produced three
separate real defects (lost ciphertext twice, one deadlock) that only
appeared under a forced interleaving. So each case pauses one operation
at a chosen point, runs the other to completion, and releases.

**Each case covers the order its pause point produces, and no more.**
An earlier version of this docstring claimed the invariants hold for
both orders; the review corrected that, and every case below now states
which order it exercises. A pause point fixes the interleaving -- it does
not survey the alternatives.

## Which cells are even reachable

Building the matrix turned up a structural result worth stating before
the cases, because it is what makes the matrix small: **the states that
admit traffic and the states that permit destructive work are
disjoint.** `DeploymentAdmissionGate.is_admitted` serves only `SERVING`,
and `apply_log_retirements` / the offboarding purge require `FENCED` or
`RECONCILING` (`lifecycle/postgres/backend.py:2654`). So no data-plane
operation can *begin* while a destructive one is running.

That is a guarantee, not an excuse to skip the cells -- it is load
bearing, so `test_only_serving_admits_log_traffic` pins it directly,
including default-deny for a state nobody has invented yet. If that
property ever regressed, every data-plane cell below would open at once.

What remains reachable is the narrower window the gate cannot close.
Both gates are evaluated **once, at request entry**, so a request that
already passed them can still be running when the fence lands. Three
cases sit in that window, and the review required their claims be stated
at their real strength rather than as overlap guarantees:

- `test_ingest_during_retirement_apply` and `test_read_during_retirement_apply`
  each exercise **one order only** -- the local deletion has already
  committed when the batch or read arrives, because the pause point is
  the authority acknowledgement that follows the local apply. They show a
  durable deletion is enforced against later in-flight work. They say
  nothing about the opposite order.
- `test_ingest_during_offboarding_purge` stubs the deployment gate and
  then runs a **fresh per-tenant check**, so it shows only that
  `is_tenant_admitted` refuses a batch for a tenant whose offboarding has
  begun.

**What is NOT closed, recorded by `test_a_request_past_both_gates_writes_after_live_purged`.**
A request admitted by both gates before an offboarding started, resumed
after `LIVE_PURGED`, does write new ciphertext for the purged tenant and
answers `200`. No entry-time admission check can prevent this, because
any state those checks read may change while the request is still
running. The control is actually draining in-flight work before treating
the fence as effective -- what the `WORKERS_DRAINED` evidence assertion
attests -- so **real worker drain remains a Phase 5 release gate** and
item 2 does not claim to have solved it. A write-time tenant-state check
inside the commit transaction would close it in-process; that is a
possible defence in depth, not the current protocol, and is not built
here.

Rows are the operation held mid-flight; columns the one running during
the pause. `--` is a pair with no shared state to contend over.

| held \\ concurrent | ingest | retire | read | purge | promote |
|---|---|---|---|---|---|
| **ingest**   | --          | `test_ingest_during_retirement_apply` (one order) | --                                              | `test_ingest_during_offboarding_purge` (fresh tenant check); boundary: `test_a_request_past_both_gates_writes_after_live_purged` | round 7 (data loss) |
| **retire**   | (same cell) | --                                                | `test_read_during_retirement_apply` (one order) | follow-up (discharge)                                                                                                           | rounds 3/6 (replay) |
| **restore**  | round 7     | consolidated f5                                   | --                                              | **rejected**: `test_offboarding_is_rejected_while_the_same_deployment_is_reconciling`                                            | rounds 8/9 (fencing) |

The offboard-against-restore cell deserves its own note, because the
first version of this module got it wrong. Real offboarding of a tenant
on a deployment that is already `RECONCILING` is **refused** (`deployment
... is not FENCED`) -- the concurrent ordering does not exist. The
reachable ordering is offboard-then-restore, covered by
`test_restore_after_offboarding_purges_real_captured_ciphertext` with the
Collector's own encrypted body copied onto the candidate the way a
restored backup carries it. The earlier case reached its state by calling
`mark_tenant_retired` directly with placeholder ciphertext, which bypassed
the authority's own admission and proved nothing about real bodies.

Cells naming an earlier round are covered by that round's own permanent
regression test and are not duplicated here.
"""

import asyncio
import uuid

import pytest
from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import ExportLogsServiceResponse
from sqlalchemy import insert, select, text

from lifecycle.errors import LifecycleStateError
from lifecycle.records import (
    DeploymentStateSnapshot,
    EvidenceAssertion,
    EvidenceAssertionCode,
)
from operations.log_admission import DeploymentAdmissionGate, LocalIncarnation
from restore.replay import CandidateReconciliationRunner
from storage.postgres.backend import ADR025_TENANT_SCOPED_TABLES, PostgresTelemetryStore
from storage.postgres.tables import (
    log_content,
    log_retirement_identity_aliases,
    normalized_logs,
)
from tests.conformance.test_adr025_log_content_capture import (
    DEPLOYMENT,
    TENANT,
    _fence,
    _ingress,
    _post,
    _present,
    _request,
    _rows,
    _single,
    _structured,
)
from tests.conformance.test_adr025_log_content_capture import (
    capture_authority as _capture_authority_fixture,
)
from tests.conformance.test_adr025_log_content_read import (
    _configure_query,
    _keyring,
    _read,
)
from tests.conformance.test_lifecycle_authority_store import _cmd
from tests.conformance.test_restore_reconciliation import _install_marker_for_session

capture_authority = _capture_authority_fixture


async def _captured_body(engine) -> tuple[str, bytes]:
    """Ingest one record through the real Collector and return its
    `(log_id, ciphertext)`, asserting the body really was captured.

    Every case in this module starts here. A test that silently ran
    against a `REDACTED` row would pass for the wrong reason -- the whole
    subject is retained content.
    """
    async with _ingress() as client:
        await _post(client, _single())
    [(log, content)] = await _rows(engine)
    _present(log, content)
    assert content.ciphertext
    return log.log_id, content.ciphertext


async def _retire(store, authority, log_id: str, command_id: str) -> list:
    """Resolve and journal a DELETE for one record, returning its
    targets. Leaves the local apply to the caller, which is the step
    these tests interleave against."""
    await _fence(authority)
    selection = await store.resolve_log_retirement_targets(TENANT, log_ids=[log_id])
    targets = list(selection.targets)
    await authority.retire_log_records(
        DEPLOYMENT,
        TENANT,
        command_id,
        operator_fingerprint="overlap-op",
        targets=targets,
        reason="DELETE",
    )
    return targets


async def _tenant_footprint_rows(engine, tenant_id: str) -> dict[str, int]:
    """Every ADR-025 tenant-scoped row count, keyed by table.

    Derived from `ADR025_TENANT_SCOPED_TABLES` here deliberately: these
    tests assert *content* outcomes, and the inventory's own completeness
    is asserted independently by the schema-derived guard in
    `test_tenant_offboarding_purge.py` -- the lesson from that defect
    being that a verification must not share its input with the thing it
    verifies, so the two concerns are checked separately."""
    counts: dict[str, int] = {}
    async with engine.connect() as conn:
        for table in ADR025_TENANT_SCOPED_TABLES:
            counts[table.name] = len(
                (
                    await conn.execute(
                        select(table.c.tenant_id).where(table.c.tenant_id == tenant_id)
                    )
                ).all()
            )
    return counts


_GENERATION = 7
_INCARNATION = "overlap-incarnation"


class _StateReader:
    """The authority as seen by the admission gate, pinned to one state."""

    def __init__(self, state: str) -> None:
        self._state = state

    async def current_deployment_state(self, deployment_id: str) -> DeploymentStateSnapshot:
        return DeploymentStateSnapshot(
            deployment_id=deployment_id,
            generation=_GENERATION,
            authority_revision=1,
            database_incarnation_id=_INCARNATION,
            state=self._state,
        )


class _LocalIncarnation:
    def __init__(self, incarnation_id: str, deployment_id: str) -> None:
        self._value = LocalIncarnation(incarnation_id=incarnation_id, deployment_id=deployment_id)

    async def read_local_incarnation(self) -> LocalIncarnation:
        return self._value


class _AlreadyAdmitted:
    """Stands in for a request that passed `is_admitted()` a moment
    before the fence landed.

    The deployment gate is middleware, not a dependency, so it cannot be
    overridden through `dependency_overrides` the way the query side's
    admission check is; replacing `app.state.admission_gate` is the
    equivalent seam. This is the *only* thing stubbed in these tests --
    the Collector's normalization, encryption and writes, the per-tenant
    admission gate, and every storage path stay real.
    """

    async def is_admitted(self) -> bool:
        return True


async def _post_in_flight(collector_app, payload: bytes):
    """Submit a real OTLP batch as an already-admitted in-flight request."""
    async with _ingress() as client:
        collector_app.state.admission_gate = _AlreadyAdmitted()
        return await client.post(
            "/v1/logs",
            content=payload,
            headers={
                "Content-Type": "application/x-protobuf",
                "Authorization": "Bearer REDACTED",
            },
        )


# ------------------------------------------------- the bound on the whole table


async def test_only_serving_admits_log_traffic():
    """Ingestion is admitted in `SERVING` and denied in every other
    state, including one that does not exist yet.

    This is the property that makes most of the matrix unreachable (see
    the module docstring), so it is asserted as default-deny rather than
    by listing today's states: a lifecycle state added later is denied
    until someone deliberately admits it, instead of silently opening
    ingestion against a database being destructively modified.
    """
    local = _LocalIncarnation(_INCARNATION, DEPLOYMENT)

    async def admitted_in(state: str) -> bool:
        gate = DeploymentAdmissionGate(
            _StateReader(state),
            deployment_id=DEPLOYMENT,
            expected_generation=_GENERATION,
            local_incarnation_reader=local,
        )
        return await gate.is_admitted()

    assert await admitted_in("SERVING")
    for state in ("FENCING", "FENCED", "RECONCILING", "A_STATE_FROM_A_LATER_PHASE"):
        assert not await admitted_in(state), f"{state} must not admit log traffic"


# ------------------------------------------------------------- ingest x retire


async def test_ingest_during_retirement_apply(capture_authority, engine, monkeypatch):
    """A body captured while a deletion for its identity is mid-apply.

    **Scope, narrowed by the review.** This exercises exactly ONE order:
    the local deletion has already committed when the batch arrives,
    because the pause point is the authority acknowledgement that follows
    the local apply. It therefore shows that a durable deletion is
    enforced against a later in-flight batch. It does **not** cover the
    opposite order -- a batch whose write commits before the deletion --
    and must not be read as covering both. Nothing here controls which
    transaction commits first in production; see the module docstring for
    what closes that gap and what does not.

    What the asserted invariant forbids: a live `PRESENT` ciphertext
    coexisting with a permanent guard for its own identity, a body
    simultaneously retained and retired.
    """
    log_id, _ = await _captured_body(engine)
    store = PostgresTelemetryStore(engine, authority_client=capture_authority)
    command_id = f"overlap-retire-{uuid.uuid4().hex}"
    targets = await _retire(store, capture_authority, log_id, command_id)

    applying = asyncio.Event()
    release = asyncio.Event()
    real_ack = capture_authority.acknowledge_log_retirement_applied

    async def pause_after_local_apply(*args, **kwargs):
        # The local tombstone has committed by the time the authority is
        # acknowledged, so this pauses with the deletion durable and the
        # command not yet discharged.
        applying.set()
        await release.wait()
        return await real_ack(*args, **kwargs)

    monkeypatch.setattr(
        capture_authority, "acknowledge_log_retirement_applied", pause_after_local_apply
    )
    apply_task = asyncio.create_task(
        store.apply_log_retirements(TENANT, command_id, targets=targets, reason="DELETE")
    )
    try:
        await asyncio.wait_for(applying.wait(), timeout=10)
        # A batch carrying the SAME semantic record -- so the same
        # canonical retirement identity -- already admitted and in flight
        # when the deletion began. Only the transport envelope differs:
        # a byte-identical batch would take the digest-replay path and
        # return the first submission's recorded outcome without ever
        # consulting the guard, which is not the overlap under test.
        replay, batch = _request()
        _structured(batch, slot=1)
        replay.resource_logs.add()
        from collector.ingress.app import app as collector_app

        response = await _post_in_flight(collector_app, replay.SerializeToString())
    finally:
        release.set()
        await asyncio.gather(apply_task, return_exceptions=True)

    # The OTLP envelope succeeds -- the batch was well formed -- while the
    # record itself is refused. Asserting the refusal count, not just the
    # absence of a row, is what makes this test load bearing: a batch that
    # wrote nothing for some unrelated reason (digest replay, a dropped
    # record) would otherwise satisfy every assertion below.
    assert response.status_code == 200, response.text
    assert (
        ExportLogsServiceResponse.FromString(response.content).partial_success.rejected_log_records
        == 1
    ), "the in-flight record must be refused while a deletion for its identity is durable"

    async with engine.connect() as conn:
        live = (
            await conn.execute(select(normalized_logs.c.log_id, normalized_logs.c.body_status))
        ).all()
        bodies = dict(
            (await conn.execute(select(log_content.c.log_id, log_content.c.ciphertext))).all()
        )
    statuses = {row.log_id: row.body_status for row in live}
    assert statuses.get(log_id) == "DELETED", (
        f"the retired record must not survive the overlap, got {statuses.get(log_id)!r}"
    )
    assert bodies.get(log_id) is None, "the retired record's ciphertext must be cleared"

    # The real invariant, stated over identities rather than over the one
    # log_id above: nothing retained may sit under a retired identity.
    # Either order is allowed -- what is forbidden is a body that is
    # simultaneously retained and retired, which is what an operator's
    # DELETE is supposed to make impossible from then on.
    async with engine.connect() as conn:
        retained_under_guard = (
            await conn.execute(
                text(
                    "SELECT l.log_id, l.body_status FROM normalized_logs l "
                    "JOIN log_retired_identities g "
                    "  ON g.tenant_id = l.tenant_id "
                    " AND g.retirement_hmac = l.retirement_hmac "
                    "WHERE l.body_status = 'PRESENT' "
                    "   OR EXISTS (SELECT 1 FROM log_content c "
                    "              WHERE c.log_id = l.log_id AND c.ciphertext IS NOT NULL)"
                )
            )
        ).all()
    assert not retained_under_guard, (
        f"a retired identity still holds retained content: {[tuple(r) for r in retained_under_guard]}"
    )


# -------------------------------------------------------------- read x retire


async def test_read_during_retirement_apply(capture_authority, engine, monkeypatch):
    """An authorized content read concurrent with that body's deletion.

    **Scope, narrowed by the review.** Like the ingest case above, the
    pause point puts this test in one order only: the deletion is already
    durable when the read runs. So it shows a read is denied *after* a
    committed deletion, and that the audit records the denial that
    actually happened (item 3 slice 1, ADR-025 section 5). A read that
    resolves *before* the deletion commits may legitimately release the
    body and is not exercised here.

    The read also bypasses the query side's admission dependency, which
    in production would refuse it outright while the deployment is
    fenced; that override is what makes this an in-flight read rather
    than a rejected one.
    """
    log_id, ciphertext = await _captured_body(engine)
    store = PostgresTelemetryStore(
        engine, authority_client=capture_authority, content_keyring=_keyring()
    )
    command_id = f"overlap-read-{uuid.uuid4().hex}"
    targets = await _retire(store, capture_authority, log_id, command_id)
    _configure_query(monkeypatch)

    deleting = asyncio.Event()
    release = asyncio.Event()
    real_ack = capture_authority.acknowledge_log_retirement_applied

    async def pause_with_the_deletion_durable(*args, **kwargs):
        deleting.set()
        await release.wait()
        return await real_ack(*args, **kwargs)

    monkeypatch.setattr(
        capture_authority, "acknowledge_log_retirement_applied", pause_with_the_deletion_durable
    )
    apply_task = asyncio.create_task(
        store.apply_log_retirements(TENANT, command_id, targets=targets, reason="DELETE")
    )
    try:
        await asyncio.wait_for(deleting.wait(), timeout=10)
        response = await _read(engine, log_id)
    finally:
        release.set()
        await asyncio.gather(apply_task, return_exceptions=True)

    # The deletion was already durable when the read ran, so the read
    # must be denied -- a released body here would be content handed out
    # after its deletion committed.
    assert response.status_code == 404, response.text
    assert ciphertext not in response.content

    async with engine.connect() as conn:
        outcomes = (
            (await conn.execute(text("SELECT outcome FROM log_content_access_audit")))
            .scalars()
            .all()
        )
    assert outcomes and "RELEASED" not in outcomes, (
        f"the audit must record the denial that actually happened, got {outcomes}"
    )


# -------------------------------------------------------------- ingest x purge


async def test_ingest_during_offboarding_purge(capture_authority, engine, monkeypatch):
    """A batch submitted while the tenant's offboarding purge is in flight.

    **Scope, corrected by the review.** This case stubs the deployment
    gate admitted and then runs a **fresh per-tenant check**, so what it
    actually shows is narrow: `is_tenant_admitted` refuses a batch for a
    tenant whose offboarding has begun, and the purge's `LIVE_PURGED`
    receipt is true with respect to that batch.

    It is NOT evidence that a genuinely in-flight request is refused. A
    request that passed *both* gates before the offboarding started and
    resumes after `LIVE_PURGED` does write new ciphertext --
    `test_a_request_past_both_gates_writes_after_live_purged` records
    that, and real worker drain, not an admission check, is the control
    for it.
    """
    await _captured_body(engine)
    store = PostgresTelemetryStore(engine, authority_client=capture_authority)
    evidence = await _fence(capture_authority)
    command_id = f"overlap-offboard-{uuid.uuid4().hex}"
    await capture_authority.begin_tenant_offboarding(
        DEPLOYMENT,
        TENANT,
        command_id,
        operator_fingerprint="overlap-op",
        evidence_ids=evidence,
    )

    purging = asyncio.Event()
    release = asyncio.Event()
    real_ack = capture_authority.acknowledge_tenant_offboarding_purge

    async def pause_before_acknowledging(*args, **kwargs):
        # The local purge has committed; the authority has not yet been
        # told, so this is the window in which a late body could land.
        purging.set()
        await release.wait()
        return await real_ack(*args, **kwargs)

    monkeypatch.setattr(
        capture_authority, "acknowledge_tenant_offboarding_purge", pause_before_acknowledging
    )
    purge_task = asyncio.create_task(
        store.offboard_purge_tenant(TENANT, command_id, operator_fingerprint="overlap-op")
    )
    late_response = None
    try:
        await asyncio.wait_for(purging.wait(), timeout=10)
        late, batch = _request()
        _structured(batch, slot=7)
        from collector.ingress.app import app as collector_app

        late_response = await _post_in_flight(collector_app, late.SerializeToString())
        # The deployment gate is stubbed admitted here, so the per-tenant
        # gate is the one being tested: an offboarding tenant must be
        # refused by `is_tenant_admitted`, which is what keeps the
        # `LIVE_PURGED` receipt true against an in-flight batch.
        assert late_response.status_code == 403, late_response.text
        assert b"not admitted" in late_response.content, late_response.text
    finally:
        release.set()
        outcome = (await asyncio.gather(purge_task, return_exceptions=True))[0]

    assert not isinstance(outcome, BaseException), outcome
    assert outcome.state == "LIVE_PURGED"

    counts = await _tenant_footprint_rows(engine, TENANT)
    leaked = {name: n for name, n in counts.items() if n}
    assert not leaked, (
        "LIVE_PURGED was reported while this tenant still holds rows: "
        f"{leaked} (late ingest returned {getattr(late_response, 'status_code', None)})"
    )


# ------------------------------------------------ the in-flight boundary itself


async def test_a_request_past_both_gates_writes_after_live_purged(
    capture_authority, engine, monkeypatch
):
    """A request admitted by BOTH gates before the offboarding began, and
    resumed after `LIVE_PURGED`, writes new ciphertext for the purged
    tenant.

    This records a boundary rather than a guarantee, and it exists
    because the review reproduced it: pausing a real request after it
    cleared the deployment middleware and the per-tenant dependency, then
    completing fence -> `begin_tenant_offboarding` -> purge, then
    resuming, leaves one metadata row and one ciphertext row behind. The
    request answers `200`.

    **Why no admission check closes this.** Both gates are evaluated once,
    at request entry. Any state they read can change while the request is
    still running, so no amount of checking at entry can make a statement
    about what is in flight. The control is actually draining in-flight
    work before declaring the fence effective -- which is exactly what
    the `WORKERS_DRAINED` evidence assertion attests, and why real drain
    remains a **Phase 5 release gate** rather than something item 2
    claims to have solved. A write-time tenant-state check inside the
    commit transaction would close it in-process and is worth
    considering for defence in depth, but it is not what the fence
    protocol currently relies on and is not built here.

    If this test ever starts failing because the write is refused, that
    is an improvement: re-read it, and move the guarantee into the
    module docstring instead of this boundary note.
    """
    await _captured_body(engine)
    store = PostgresTelemetryStore(engine, authority_client=capture_authority)
    command_id = f"inflight-offboard-{uuid.uuid4().hex}"

    past_both_gates = asyncio.Event()
    release = asyncio.Event()
    real_commit = PostgresTelemetryStore.commit_log_batch

    async def pause_past_both_gates(self, **kwargs):
        # Reached only after the deployment middleware and the per-tenant
        # dependency have both admitted the request, so no gate is
        # stubbed in this case -- unlike the two above it.
        past_both_gates.set()
        await release.wait()
        return await real_commit(self, **kwargs)

    monkeypatch.setattr(PostgresTelemetryStore, "commit_log_batch", pause_past_both_gates)

    in_flight, batch = _request()
    _structured(batch, slot=11)
    in_flight.resource_logs.add()

    async def send():
        async with _ingress() as client:
            return await client.post(
                "/v1/logs",
                content=in_flight.SerializeToString(),
                headers={
                    "Content-Type": "application/x-protobuf",
                    "Authorization": "Bearer REDACTED",
                },
            )

    flight = asyncio.create_task(send())
    try:
        await asyncio.wait_for(past_both_gates.wait(), timeout=10)
        evidence = await _fence(capture_authority)
        await capture_authority.begin_tenant_offboarding(
            DEPLOYMENT,
            TENANT,
            command_id,
            operator_fingerprint="overlap-op",
            evidence_ids=evidence,
        )
        purge = await store.offboard_purge_tenant(
            TENANT, command_id, operator_fingerprint="overlap-op"
        )
        assert purge.state == "LIVE_PURGED"
    finally:
        release.set()
        response = await flight

    assert response.status_code == 200, response.text
    counts = await _tenant_footprint_rows(engine, TENANT)
    written = {name: n for name, n in counts.items() if n}
    assert written, (
        "this case records that an in-flight request DOES write after LIVE_PURGED; "
        "if the write is now refused, the boundary has been closed and this test "
        "should be rewritten as a guarantee"
    )
    assert counts["normalized_logs"] == 1 and counts["log_content"] == 1, written


# --------------------------------------------------------- offboard x restore


async def _restore_backup_of(live_engine, candidate_engine, tenant_id: str) -> None:
    """Copy a tenant's real rows from the live database onto the
    candidate, which is what restoring a backup physically is.

    The review's correction: the earlier version of this case inserted a
    hand-written `b"real-looking-ciphertext"` placeholder, so it proved
    nothing about real encrypted bodies. These rows are whatever the
    Collector actually wrote -- AES-256-GCM ciphertext, its nonce, and
    the metadata projection that belongs with it.
    """
    for table in (normalized_logs, log_content, log_retirement_identity_aliases):
        async with live_engine.connect() as conn:
            rows = [
                dict(row._mapping)
                for row in (
                    await conn.execute(select(table).where(table.c.tenant_id == tenant_id))
                ).all()
            ]
        if not rows:
            continue
        async with candidate_engine.begin() as conn:
            await conn.execute(insert(table), rows)


async def test_restore_after_offboarding_purges_real_captured_ciphertext(
    capture_authority, engine, candidate_engine, candidate_store
):
    """The reachable ordering: a tenant is offboarded, and a *later*
    restore of a backup taken before that must not resurrect its bodies.

    This replaces a case that called `mark_tenant_retired` directly with
    placeholder ciphertext. Here the tenant is retired by a real
    offboarding -- fence, `begin_tenant_offboarding`, purge to
    `LIVE_PURGED` -- and the candidate holds the Collector's own
    encrypted body, copied as a restored backup would carry it.

    `LIVE_PURGED` is a claim about the live database only. The candidate
    is the other half: reconciliation classifies the tenant from the
    authority, so an offboarded tenant must be PURGED there rather than
    replayed, and the restore must still finalize.
    """
    log_id, ciphertext = await _captured_body(engine)
    await _restore_backup_of(engine, candidate_engine, TENANT)
    async with candidate_engine.connect() as conn:
        restored = (
            await conn.execute(
                select(log_content.c.ciphertext).where(log_content.c.log_id == log_id)
            )
        ).scalar()
    assert restored == ciphertext, "the candidate must hold the Collector's own ciphertext"

    store = PostgresTelemetryStore(engine, authority_client=capture_authority)
    evidence = await _fence(capture_authority)
    command_id = f"offboard-{uuid.uuid4().hex}"
    await capture_authority.begin_tenant_offboarding(
        DEPLOYMENT, TENANT, command_id, operator_fingerprint="overlap-op", evidence_ids=evidence
    )
    purge = await store.offboard_purge_tenant(TENANT, command_id, operator_fingerprint="overlap-op")
    assert purge.state == "LIVE_PURGED"

    # The restore begins only after the offboarding completed -- the
    # deployment is still FENCED, which is what `begin_restore` requires.
    # The opposite order is not reachable; see the test below.
    attestation = await capture_authority.attest_evidence(
        DEPLOYMENT,
        _cmd(),
        operator_fingerprint="overlap-op",
        operation="RESTORE_BEGIN",
        assertions=[
            EvidenceAssertion(EvidenceAssertionCode.CANDIDATE_ISOLATED, "OVERLAP"),
            EvidenceAssertion(EvidenceAssertionCode.BACKUP_PROVENANCE_VERIFIED, "OVERLAP"),
        ],
    )
    receipt = await capture_authority.begin_restore(
        DEPLOYMENT,
        _cmd(),
        operator_fingerprint="overlap-op",
        evidence_ids=[attestation.evidence_id],
    )
    session_id = receipt.session_id
    status = await capture_authority.get_restore_session(session_id)
    assert status is not None

    await _install_marker_for_session(capture_authority, candidate_engine, session_id)
    runner = CandidateReconciliationRunner(
        capture_authority, candidate_store, candidate_engine, configured_retirement_keys={}
    )
    summary = await runner.reconcile(session_id)
    assert not summary.blocked, summary
    result = next(r for r in summary.tenant_results if r.tenant_id == TENANT)
    assert result.state == "PURGED", result

    counts = await _tenant_footprint_rows(candidate_engine, TENANT)
    leaked = {name: n for name, n in counts.items() if n}
    assert not leaked, f"an offboarded tenant's candidate footprint survived: {leaked}"
    # Stated over the bytes as well as the row counts: the Collector's
    # actual ciphertext must be gone from the candidate, not merely
    # unreferenced by a metadata row.
    async with candidate_engine.connect() as conn:
        surviving = (
            await conn.execute(
                select(log_content.c.log_id).where(log_content.c.ciphertext == ciphertext)
            )
        ).all()
    assert not surviving, "the restored backup's real ciphertext survived the purge"

    finalized = await capture_authority.finalize_restore(
        DEPLOYMENT,
        session_id,
        _cmd(),
        operator_fingerprint="overlap-op",
        candidate_incarnation_id=status.candidate_incarnation_id,
    )
    assert finalized.state == "FINALIZED"


async def test_offboarding_is_rejected_while_the_same_deployment_is_reconciling(
    capture_authority, engine
):
    """The other half of the cell, and the reason the case above uses the
    offboard-then-restore order: real offboarding of a tenant on a
    deployment that is already RECONCILING is **rejected**.

    The review confirmed this independently. It matters because the
    earlier version of this case appeared to cover "offboard during an
    active restore" while actually reaching that state through
    `mark_tenant_retired`, which bypasses the admission the authority
    performs. Recording the rejection is what makes the matrix honest:
    the concurrent ordering is refused, not handled.
    """
    await _captured_body(engine)
    evidence = await _fence(capture_authority)
    attestation = await capture_authority.attest_evidence(
        DEPLOYMENT,
        _cmd(),
        operator_fingerprint="overlap-op",
        operation="RESTORE_BEGIN",
        assertions=[
            EvidenceAssertion(EvidenceAssertionCode.CANDIDATE_ISOLATED, "OVERLAP"),
            EvidenceAssertion(EvidenceAssertionCode.BACKUP_PROVENANCE_VERIFIED, "OVERLAP"),
        ],
    )
    await capture_authority.begin_restore(
        DEPLOYMENT,
        _cmd(),
        operator_fingerprint="overlap-op",
        evidence_ids=[attestation.evidence_id],
    )
    state = await capture_authority.current_deployment_state(DEPLOYMENT)
    assert state.state == "RECONCILING"

    # Pinned to the state refusal specifically: a broad exception class
    # here would also be satisfied by a stale-evidence or conflict error,
    # which would not be the rejection this case claims to record.
    with pytest.raises(LifecycleStateError, match="not FENCED"):
        await capture_authority.begin_tenant_offboarding(
            DEPLOYMENT,
            TENANT,
            f"offboard-{uuid.uuid4().hex}",
            operator_fingerprint="overlap-op",
            evidence_ids=evidence,
        )


# --------------------------------------------------------------- fence x ingest


async def test_ingestion_is_refused_while_the_deployment_is_fenced(capture_authority, engine):
    """The matrix's simplest cell, included because it is the precondition
    every other row assumes: destructive lifecycle work runs under the
    maintenance fence, and ingestion must not proceed during it.

    Asserted with a real capture attempt rather than by reading the
    admission gate's own state, so this covers the Collector's actual
    behaviour and not just the authority's opinion.
    """
    await _captured_body(engine)
    await _fence(capture_authority)

    async with _ingress() as client:
        response = await client.post(
            "/v1/logs",
            content=_single(slot=9),
            headers={
                "Content-Type": "application/x-protobuf",
                "Authorization": "Bearer REDACTED",
            },
        )
    assert response.status_code == 503, response.text
    async with engine.connect() as conn:
        rows = (await conn.execute(select(normalized_logs.c.log_id))).all()
    assert len(rows) == 1, "a fenced deployment must not accept new content"

    # Reopening restores service, so the fence is a gate and not a
    # one-way door -- the other half of what every destructive-path test
    # in this suite relies on.
    state = await capture_authority.current_deployment_state(DEPLOYMENT)
    readiness = await capture_authority.attest_evidence(
        DEPLOYMENT,
        _cmd(),
        operator_fingerprint="overlap-op",
        operation="REOPEN",
        assertions=[EvidenceAssertion(EvidenceAssertionCode.READINESS_CONFIRMED, "OVERLAP")],
    )
    try:
        await capture_authority.reopen(
            DEPLOYMENT,
            _cmd(),
            operator_fingerprint="overlap-op",
            expected_fenced_generation=state.generation,
            readiness_evidence_ids=[readiness.evidence_id],
        )
    except LifecycleStateError as exc:  # pragma: no cover - diagnostic only
        pytest.fail(f"a fenced deployment with no outstanding work must reopen: {exc}")
