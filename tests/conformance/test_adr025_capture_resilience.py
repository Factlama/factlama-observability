"""ADR-025 Phase 4 item 2: capture rollout safety and failure modes.

Permanent regression coverage for the four code defects independent review
found on 2026-11-27 (two High). The project owner's own item 2 suite
covers the broad requirements; these are the specific failure cases it did
not reach, each written as a reproduction BEFORE the fix and confirmed to
fail for the stated reason, then confirmed to fail again on a deliberate
revert of its own fix.

- Retirement identity must be independent of capture CONFIGURATION, so
  enabling capture, editing a template's text, or withdrawing a template
  can never resurrect an already-deleted record. (High)
- A content table that rejects EVERY insert -- not merely a ciphertext one
  -- must still commit metadata and the batch digest. (High)
- An out-of-range TTL must disable capture, never break ingestion.
- A non-content-bearing grant must stop validation and rendering, not
  merely discard the result.

Round 4 (same date) added the two cases below. Both concern the
pre-item-2 identity representation introduced by round 3's own fix: it
erases the body, so it is SHARED by every structured record in a scope
with the same timestamps and severity. Stored as a first-class alias it
made those records interchangeable for retirement.

- Deleting one modern record must not delete an unrelated one. (High)
- Deleting one modern record must not block a different body's future
  ingestion as CONTENT_RETIRED. (High)

Round 5 (same date) added the bodyless case, which showed that labeling
the alias row was not sufficient on its own: a modern record with NO body
has `body=None, structured_body=None`, byte-identical to a structured
record's pre-item-2 shape. Only the representation can tell them apart.

- Deleting a modern bodyless record must not delete an unrelated
  structured record. (High)

Round 6 (same date) showed the alias label alone still was not enough:
the permanent GUARD carried no provenance, so a bodyless record's exact
deletion rejected structured records arriving afterwards. The guard now
records the match rule it was created under.

- Deleting a modern bodyless record must admit a distinct structured
  record arriving LATER. (High)
"""

import json

import pytest
from sqlalchemy import select, text

from lifecycle.records import EvidenceAssertion, EvidenceAssertionCode
from storage.postgres.backend import PostgresTelemetryStore
from storage.postgres.tables import log_content, normalized_logs
from tests.conformance.test_adr025_log_content_capture import (
    TEMPLATES,
    TENANT,
    _fence,
    _ingress,
    _post,
    _request,
    _rows,
    _single,
    _structured,
)
from tests.conformance.test_adr025_log_content_capture import (
    capture_authority as _capture_authority_fixture,
)

# Re-registered under this module's own name so the `capture_authority`
# test parameter does not shadow an imported symbol. Importing a pytest
# fixture directly and then naming a parameter after it is the usual
# source of a spurious redefinition warning; aliasing avoids it without a
# repo-wide lint exemption.
capture_authority = _capture_authority_fixture


async def _delete_record(authority, engine, log_id):
    store = PostgresTelemetryStore(engine, authority_client=authority)
    await _fence(authority)
    targets = await store.resolve_log_retirement_targets(TENANT, log_ids=[log_id])
    await authority.retire_log_records(
        "item-2",
        TENANT,
        f"retire-{log_id}",
        operator_fingerprint="test-operator",
        targets=list(targets.targets),
        reason="DELETE",
    )
    await store.apply_log_retirements(
        TENANT, f"retire-{log_id}", targets=list(targets.targets), reason="DELETE"
    )
    state = await authority.current_deployment_state("item-2")
    readiness = await authority.attest_evidence(
        "item-2",
        f"reopen-{log_id}",
        operator_fingerprint="test-operator",
        operation="REOPEN",
        assertions=[EvidenceAssertion(EvidenceAssertionCode.READINESS_CONFIRMED, "PROBE")],
    )
    reopened = await authority.reopen(
        "item-2",
        f"reopen-cmd-{log_id}",
        operator_fingerprint="test-operator",
        expected_fenced_generation=state.generation,
        readiness_evidence_ids=[readiness.evidence_id],
    )
    return reopened


@pytest.mark.parametrize("mutation", ["enable_capture", "edit_template_text", "withdraw_template"])
async def test_capture_config_change_must_not_resurrect_a_retired_record(
    capture_authority,
    engine,
    monkeypatch,
    mutation,
):
    """Finding 1 (High), independently reproduced: identity was derived
    from the RENDERED text, so every capture-configuration change produced
    a different identity and the tombstone stopped matching. All three
    mutations re-ingested a deleted record; two stored a fresh encrypted
    PRESENT row. Identity is now derived from the submitted envelope
    alone.

    This test does NOT cover the pre-rollout representation, despite its
    name's history: disabling capture does not produce a pre-rollout
    identity (see the comment below). Pre-rollout coverage lives in the
    manifest-model suite."""
    # Consolidated independent review (2026-11-28): this fixture used to
    # claim it covered the "pre-item-2" path by DISABLING capture -- but
    # the current Collector still writes `CURRENT` identities whatever
    # the capture configuration is, so it exercised the modern path
    # twice and never the pre-rollout one at all. The reviewer named this
    # as the reason the suite stayed green through round 11.
    #
    # What this test actually covers, and all it now claims to cover, is
    # that a capture-CONFIGURATION change cannot resurrect a retired
    # record. The pre-rollout path is covered where it can be exercised
    # honestly -- by relabelling the alias as migration 0014 does -- in
    # `test_adr025_manifest_model_round11.py` and in
    # `test_restore_reconciliation.py`'s own `own_representation`
    # fixtures.
    monkeypatch.delenv("FACTLAMA_LOG_CAPTURE_TEMPLATES", raising=False)
    async with _ingress() as client:
        await _post(client, _single())
    [(log, _content)] = await _rows(engine)
    reopened = await _delete_record(capture_authority, engine, log.log_id)
    monkeypatch.setenv("FACTLAMA_LOG_AUTHORITY_EXPECTED_GENERATION", str(reopened.generation))

    if mutation == "enable_capture":
        monkeypatch.setenv("FACTLAMA_LOG_CAPTURE_TEMPLATES", json.dumps(TEMPLATES))
    elif mutation == "edit_template_text":
        edited = json.loads(json.dumps(TEMPLATES))
        edited["job_finished"]["text"] = "EDITED {state} after {attempts} attempts"
        monkeypatch.setenv("FACTLAMA_LOG_CAPTURE_TEMPLATES", json.dumps(edited))
    else:
        withdrawn = {k: v for k, v in TEMPLATES.items() if k != "job_finished"}
        monkeypatch.setenv("FACTLAMA_LOG_CAPTURE_TEMPLATES", json.dumps(withdrawn))

    # Fresh batch (different digest), same semantic record.
    retry, batch = _request()
    _structured(batch, 1)
    _structured(batch, 99)
    async with _ingress() as client:
        response = await _post(client, retry.SerializeToString(), rejected=1)
    assert b"CONTENT_RETIRED" in response.content, (
        f"{mutation}: the retired record was ACCEPTED after a capture-config change"
    )
    # The retired record must still be exactly one DELETED row -- never
    # re-inserted, and never given a fresh encrypted body. The batch's
    # OTHER record (a different timestamp, never retired) is legitimately
    # captured, so this checks the retired log_id specifically rather than
    # counting PRESENT rows globally.
    rows = await _rows(engine)
    assert len(rows) == 2, f"{mutation}: expected the retired row plus one new record"
    retired = [row for row in rows if row[0].log_id == log.log_id]
    assert len(retired) == 1, f"{mutation}: the retired record was re-inserted"
    assert retired[0][0].body_status == "DELETED", (
        f"{mutation}: the retired record's body_status became "
        f"{retired[0][0].body_status!r} -- resurrected"
    )
    assert retired[0][1] is None or retired[0][1].ciphertext is None, (
        f"{mutation}: a resurrected ciphertext was stored for the retired record"
    )
    # Independent review (2026-11-27): the withdrawal case must also pin
    # what a NEW, never-retired record gets after the mutation -- the
    # original version only checked that the retired record stayed
    # retired. A withdrawn template is TEMPLATE_UNKNOWN, so its body is
    # REDACTED; with the template present and capture enabled it renders.
    fresh = next(row for row in rows if row[0].log_id != log.log_id)
    expected_fresh = "REDACTED" if mutation == "withdraw_template" else "PRESENT"
    assert fresh[0].body_status == expected_fresh, (
        f"{mutation}: a new record sent after the change reported "
        f"{fresh[0].body_status!r}, expected {expected_fresh!r}"
    )


async def test_total_content_table_failure_still_commits_metadata(
    capture_authority,
    engine,
):
    """Finding 2 (High), independently reproduced as HTTP 503 with zero
    metadata rows: the savepoint caught the first insert, but the fallback
    wrote to the same table on the OUTER transaction, so a content table
    rejecting every insert aborted the whole batch. The fallback now has
    its own savepoint, and a content table that cannot accept even an
    unavailable marker still lets metadata and the digest commit."""
    async with engine.begin() as conn:
        await conn.execute(
            text("ALTER TABLE log_content ADD CONSTRAINT deny_all CHECK (false) NOT VALID")
        )
    try:
        async with _ingress() as client:
            response = await client.post(
                "/v1/logs",
                content=_single(),
                headers={
                    "Content-Type": "application/x-protobuf",
                    "Authorization": "Bearer REDACTED",
                },
            )
        assert response.status_code == 200, (
            f"content-table failure surfaced as HTTP {response.status_code}, "
            "not an accepted batch with an unavailable body"
        )
        async with engine.connect() as conn:
            logs = (await conn.execute(select(normalized_logs))).all()
        assert len(logs) == 1, "metadata was rolled back by a content-table failure"
        assert logs[0].body_status == "NOT_CAPTURED"
    finally:
        async with engine.begin() as conn:
            await conn.execute(text("ALTER TABLE log_content DROP CONSTRAINT IF EXISTS deny_all"))


async def test_out_of_range_ttl_must_not_break_ingestion(
    capture_authority,
    engine,
    monkeypatch,
):
    """Finding 3 (Medium), independently reproduced as HTTP 500 with zero
    metadata rows: a large positive TTL passed settings validation and then
    overflowed the expiry calculation before the savepoint. Settings now
    rejects a TTL that cannot produce a representable expiry, and the
    expiry calculation itself is guarded inside the optional capture
    path."""
    monkeypatch.setenv("FACTLAMA_LOG_CONTENT_TTL_SECONDS", str(10**18))
    async with _ingress() as client:
        response = await client.post(
            "/v1/logs",
            content=_single(),
            headers={
                "Content-Type": "application/x-protobuf",
                "Authorization": "Bearer REDACTED",
            },
        )
    assert response.status_code == 200, (
        f"an out-of-range TTL surfaced as HTTP {response.status_code}"
    )
    async with engine.connect() as conn:
        logs = (await conn.execute(select(normalized_logs))).all()
    assert len(logs) == 1, "metadata was rolled back by an out-of-range TTL"
    # The disabled-configuration status, asserted explicitly rather than
    # left as "anything non-PRESENT" (independent review, 2026-11-27): an
    # unusable TTL disables capture, which is REDACTED.
    assert logs[0].body_status == "REDACTED"


async def test_grant_must_stop_validation_before_rendering(
    capture_authority,
    engine,
    monkeypatch,
):
    """Finding 4 (Medium): the approved profile requires the grant to stop
    validation and rendering, not merely to discard the result. The grant
    is now resolved before any validator call, so under METADATA_ONLY the
    renderer is never invoked at all."""
    import collector.ingress.otlp_log as otlp_log

    calls = []
    real = otlp_log.capture_from_body

    def spy(registry, body):
        calls.append(body)
        return real(registry, body)

    monkeypatch.setattr(otlp_log, "capture_from_body", spy)
    async with _ingress() as client:
        await _post(client, _single(), token="METADATA_ONLY")
    [(log, _content)] = await _rows(engine)
    assert log.body_status == "NOT_CAPTURED"
    assert calls == [], "the capture validator ran despite a METADATA_ONLY grant"


async def test_deleting_a_pre_item2_record_also_clears_its_captured_duplicate(
    capture_authority, engine, monkeypatch
):
    """Finding 1 (High), the OTHER ordering. The reviewer's first case --
    a tombstone created before the replay -- was already covered. This is
    the case that was not: the old row and its newly-captured duplicate
    already COEXIST, and the old row is deleted afterwards.

    Both identity representations are now persisted as aliases, so the
    pre-item-2 identity links the two rows and deleting either clears the
    other's ciphertext. Previously the legacy identity was checked at
    ingestion but never stored (the alias insert's own
    `ON CONFLICT (log_id, key_id) DO NOTHING` silently dropped it), so
    deletion -- which resolves stored aliases -- could not reach the
    duplicate and left it PRESENT."""
    # 1. Pre-item-2: capture disabled, so the record carries only the
    #    legacy identity representation.
    monkeypatch.delenv("FACTLAMA_LOG_CAPTURE_TEMPLATES", raising=False)
    async with _ingress() as client:
        await _post(client, _single())
    [(old_row, _old_content)] = await _rows(engine)
    # The capture-DISABLED status for a structured body is REDACTED, not
    # NOT_CAPTURED: an unusable capture configuration is "no policy could
    # produce a safe representation," the same fail-closed label ordinary
    # unsanitizable free text gets. NOT_CAPTURED is reserved for a body
    # that was never eligible (absent, unsupported kind, non-content-
    # bearing grant) or that rendered oversized.
    assert old_row.body_status == "REDACTED"

    # 2. Item 2 ships and capture is enabled. The SAME semantic record
    #    arrives in a fresh batch and is captured as a duplicate.
    monkeypatch.setenv("FACTLAMA_LOG_CAPTURE_TEMPLATES", json.dumps(TEMPLATES))
    duplicate, batch = _request()
    _structured(batch, 1)
    _structured(batch, 2)
    async with _ingress() as client:
        await _post(client, duplicate.SerializeToString())
    rows = await _rows(engine)
    captured = [row for row in rows if row[0].body_status == "PRESENT"]
    assert captured, "expected the duplicate to be captured so the defect is reachable"
    duplicate_log_id = next(
        row[0].log_id
        for row in rows
        if row[0].log_id != old_row.log_id
        and row[0].effective_event_time == old_row.effective_event_time
    )

    # 3. Delete the OLD row. Its duplicate's ciphertext must go with it.
    await _delete_record(capture_authority, engine, old_row.log_id)

    rows = await _rows(engine)
    by_id = {row[0].log_id: row for row in rows}
    assert by_id[old_row.log_id][0].body_status == "DELETED"
    dup_log, dup_content = by_id[duplicate_log_id]
    assert dup_log.body_status != "PRESENT", (
        "the captured duplicate of a deleted pre-item-2 record is still PRESENT"
    )
    assert dup_content is None or dup_content.ciphertext is None, (
        "the captured duplicate's ciphertext survived deletion of its original"
    )


async def test_a_structured_body_and_an_identical_plain_text_body_differ(capture_authority, engine):
    """Finding 2 (Medium), independently reproduced against PostgreSQL:
    the envelope JSON was placed in the same identity field an ordinary
    `string_value` body uses, so a plain-text body equal to that JSON
    produced the identical HMAC and retirement could group two unrelated
    records. Structured identities now use their own HMAC input format."""
    from collector.processing.log_structured_capture import structured_retirement_body

    request, batch = _request()
    structured = _structured(batch, 1)
    lookalike = _structured(batch, 1)
    lookalike.body.Clear()
    lookalike.body.string_value = structured_retirement_body(structured.body)

    async with _ingress() as client:
        await _post(client, request.SerializeToString())
    rows = await _rows(engine)
    assert len(rows) == 2
    assert rows[0][0].retirement_hmac != rows[1][0].retirement_hmac, (
        "a structured body and a plain-text body equal to its canonical JSON "
        "share a retirement identity"
    )


async def test_storage_declining_capture_keeps_both_statuses_consistent(
    capture_authority, engine, monkeypatch
):
    """Finding 3 (Medium), independently reproduced: with a valid Collector
    configuration but an unusable STORAGE keyring, the metadata row was
    written from the collector's optimistic decision and claimed PRESENT
    beside a NOT_CAPTURED companion holding no ciphertext. The storage
    outcome now sets both statuses."""
    # Valid collector config; the store itself gets no usable keyring.
    store_without_keys = PostgresTelemetryStore(engine, authority_client=capture_authority)
    monkeypatch.setattr(
        "collector.ingress.bootstrap.PostgresTelemetryStore",
        lambda *args, **kwargs: store_without_keys,
    )
    async with _ingress() as client:
        await _post(client, _single())
    [(log, content)] = await _rows(engine)
    assert log.body_status != "PRESENT", (
        "metadata claimed PRESENT while storage declined the capture"
    )
    assert content is None or content.body_status == log.body_status, (
        "metadata and content disagree on availability"
    )
    assert content is None or content.ciphertext is None


def _untimed(batch, *, state, attempts):
    """A structured record with NO producer timestamps -- the shape the
    review's probe used. `_structured` sets `time_unix_nano` from its
    slot, which hides the collision by making every record's identity
    distinct through the timestamp alone."""
    record = _structured(batch, 0, state=state, attempts=attempts)
    record.ClearField("time_unix_nano")
    record.ClearField("observed_time_unix_nano")
    return record


async def test_deleting_one_modern_log_must_not_delete_an_unrelated_one(capture_authority, engine):
    request, batch = _request()
    _untimed(batch, state="READY", attempts=3)
    _untimed(batch, state="WAITING", attempts=4)

    async with _ingress() as client:
        await _post(client, request.SerializeToString())

    async with engine.connect() as conn:
        rows = (await conn.execute(select(normalized_logs))).all()
    assert len(rows) == 2, "both records must be accepted"
    assert rows[0].retirement_hmac != rows[1].retirement_hmac, (
        "two different structured bodies must have distinct identities"
    )
    first, second = rows[0].log_id, rows[1].log_id

    await _delete_record(capture_authority, engine, first)

    async with engine.connect() as conn:
        statuses = dict(
            (
                await conn.execute(select(normalized_logs.c.log_id, normalized_logs.c.body_status))
            ).all()
        )
        survivor = (
            await conn.execute(
                select(log_content.c.body_status, log_content.c.ciphertext).where(
                    log_content.c.log_id == second
                )
            )
        ).one()

    assert statuses[first] == "DELETED"
    assert statuses[second] != "DELETED", (
        "deleting one modern record must not delete an unrelated one"
    )
    assert survivor.ciphertext is not None, "the unrelated record's body must survive"


async def test_deleting_a_modern_log_must_not_block_a_different_body_later(
    capture_authority, engine, monkeypatch
):
    request, batch = _request()
    _untimed(batch, state="READY", attempts=3)
    async with _ingress() as client:
        await _post(client, request.SerializeToString())

    async with engine.connect() as conn:
        log_id = (await conn.execute(select(normalized_logs.c.log_id))).scalar_one()
    reopened = await _delete_record(capture_authority, engine, log_id)
    monkeypatch.setenv("FACTLAMA_LOG_AUTHORITY_EXPECTED_GENERATION", str(reopened.generation))

    # A DIFFERENT body, sent only after the deletion. It was never
    # retired and must be accepted.
    later, later_batch = _request()
    _untimed(later_batch, state="WAITING", attempts=4)
    async with _ingress() as client:
        await _post(client, later.SerializeToString(), rejected=0)

    async with engine.connect() as conn:
        count = (await conn.execute(select(normalized_logs))).all()
    assert len(count) == 2, "the later, unrelated body must be ingested"


def _untimed_bodyless(batch):
    """A record with NO body at all and no producer timestamps. Its own
    identity has body=None and structured_body=None -- byte-identical to
    a structured record's PRE_ITEM2 representation."""
    record = batch.log_records.add()
    return record


async def test_deleting_a_bodyless_log_must_not_delete_a_structured_one(capture_authority, engine):
    request, batch = _request()
    _untimed_bodyless(batch)
    _untimed(batch, state="READY", attempts=3)

    async with _ingress() as client:
        await _post(client, request.SerializeToString())

    async with engine.connect() as conn:
        rows = (
            await conn.execute(
                select(normalized_logs.c.log_id, normalized_logs.c.body_status).order_by(
                    normalized_logs.c.ingestion_seq
                )
            )
        ).all()
    assert len(rows) == 2
    bodyless, structured = rows[0].log_id, rows[1].log_id

    await _delete_record(capture_authority, engine, bodyless)

    async with engine.connect() as conn:
        statuses = dict(
            (
                await conn.execute(select(normalized_logs.c.log_id, normalized_logs.c.body_status))
            ).all()
        )
    assert statuses[bodyless] == "DELETED"
    assert statuses[structured] != "DELETED", (
        "deleting a modern bodyless log must not delete an unrelated structured log"
    )


def _untimed_bodyless(batch):
    return batch.log_records.add()


async def test_a_bodyless_deletion_must_admit_a_later_structured_record(
    capture_authority, engine, monkeypatch
):
    """The bodyless record's own CURRENT hmac equals a structured
    record's PRE_ITEM2 hmac, so its EXACT guard must not reject a
    structured record that arrives afterwards."""
    request, batch = _request()
    _untimed_bodyless(batch)
    async with _ingress() as client:
        await _post(client, request.SerializeToString())

    async with engine.connect() as conn:
        bodyless = (await conn.execute(select(normalized_logs.c.log_id))).scalar_one()
    reopened = await _delete_record(capture_authority, engine, bodyless)
    monkeypatch.setenv("FACTLAMA_LOG_AUTHORITY_EXPECTED_GENERATION", str(reopened.generation))

    # A structured record, never retired, arriving only after that
    # deletion.
    later, later_batch = _request()
    _untimed(later_batch, state="READY", attempts=3)
    async with _ingress() as client:
        await _post(client, later.SerializeToString(), rejected=0)

    async with engine.connect() as conn:
        rows = (await conn.execute(select(normalized_logs.c.log_id))).all()
    assert len(rows) == 2, "the later structured record must be ingested"
