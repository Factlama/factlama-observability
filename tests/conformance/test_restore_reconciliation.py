"""ADR-025 Phase 3, Slice B: real-three-database conformance for the
candidate reconciliation runner (`restore/replay.py`). Three independent
real PostgreSQL containers: the authority (`lifecycle_engine`), the
original telemetry database the retirement was journaled against
(`engine`/`store`, used only to produce a realistic authority journal --
the runner itself never touches it), and the isolated restore candidate
(`candidate_engine`/`candidate_store`, hand-seeded here to stand in for
"what a restored backup contained," since actually invoking `pg_dump`/
`pg_restore` between two throwaway containers is unnecessary to prove
this runner's own logic).

Mirrors `test_restore_contracts.py`'s conventions (`_cmd()`,
`_fully_fenced_with_real_evidence`) and `test_log_retirement.py`'s own
alias-table seeding style.
"""

import asyncio
import uuid
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import insert, select

import restore.replay as restore_replay
from collector.processing.log_retirement_identity import key_fingerprint
from lifecycle.postgres.backend import PostgresLogLifecycleAuthorityStore
from lifecycle.postgres.tables import restore_tenant_progress, retirement_event
from lifecycle.records import EvidenceAssertion, EvidenceAssertionCode, LogRetirementTarget
from restore.replay import (
    CandidateReconciliationRunner,
    ReconciliationBlockedError,
    provision_candidate_identity,
)
from storage.logs import RetirementIdentityRepresentation
from storage.postgres.incarnation import install_candidate_incarnation
from storage.postgres.tables import (
    candidate_identity,
    candidate_restore_progress,
    log_content,
    log_ingestion_counters,
    log_retired_identities,
    log_retirement_identity_aliases,
    log_retirement_key_fingerprints,
    log_retirement_tombstones,
    normalized_logs,
)
from tests.conformance.conftest import AcceptAllEvidenceVerifier
from tests.conformance.test_lifecycle_authority_store import _cmd
from tests.conformance.test_restore_contracts import _fully_fenced_with_real_evidence


def _target(
    log_id: str,
    *,
    key_id: str = "k1",
    hmac: str = "a" * 64,
    match_rule: str = "EXACT",
) -> LogRetirementTarget:
    """`match_rule` defaults to the NARROW rule, matching the journal's
    own default. A test standing in for a PRE-ROLLOUT deletion must pass
    `"COMPATIBILITY"` -- which is what trusted resolution actually
    derives for a `PRE_ROLLOUT` own-identity alias
    (`storage.logs.MATCH_RULE_BY_REPRESENTATION`), so passing it here is
    modelling the real journal entry, not weakening the assertion."""
    return LogRetirementTarget(
        project_id="p1",
        application_id="a1",
        log_id=log_id,
        retirement_key_id=key_id,
        retirement_hmac=hmac,
        match_rule=match_rule,
    )


async def _journal_and_acknowledge(
    authority_store,
    *,
    deployment_id: str,
    tenant_id: str,
    targets,
    reason: str = "DELETE",
    command_id: str | None = None,
) -> str:
    """Journal one retirement AND record the live acknowledgement.

    Independent review (2026-11-28, round 10, findings 2/3): a journaled
    DELETE is only replayable once the LIVE database has confirmed
    applying that command, because that acknowledgement is the only
    evidence its manifest was ever verified against real data -- the
    reviewer journaled an EXACT command whose hmac live apply REJECTED
    and watched a replay tombstone a different row.

    A real operator deletion always has that acknowledgement (and
    `reopen` stays blocked until it does), so modelling it here is what
    makes these fixtures realistic. `EXPIRE` needs no equivalent: those
    are journaled by the runner itself under its own attempt fence.
    """
    command_id = command_id or _cmd()
    await authority_store.retire_log_records(
        deployment_id,
        tenant_id,
        command_id,
        operator_fingerprint="op-1",
        targets=targets,
        reason=reason,
    )
    await authority_store.acknowledge_log_retirement_applied(tenant_id, command_id)
    return command_id


async def _begin_restore_session(
    lifecycle_engine, deployment_id: str
) -> tuple[PostgresLogLifecycleAuthorityStore, str, int]:
    """Returns `(authority_store, session_id, serving_generation)`."""
    store, serving_generation = await _fully_fenced_with_real_evidence(
        lifecycle_engine, deployment_id
    )
    attestation = await store.attest_evidence(
        deployment_id,
        _cmd(),
        operator_fingerprint="op-1",
        operation="RESTORE_BEGIN",
        assertions=[
            EvidenceAssertion(EvidenceAssertionCode.CANDIDATE_ISOLATED, "T-1"),
            EvidenceAssertion(EvidenceAssertionCode.BACKUP_PROVENANCE_VERIFIED, "T-2"),
        ],
    )
    receipt = await store.begin_restore(
        deployment_id, _cmd(), operator_fingerprint="op-1", evidence_ids=[attestation.evidence_id]
    )
    return store, receipt.session_id, serving_generation


async def _install_marker_for_session(authority_store, candidate_engine, session_id: str) -> None:
    """Independent review follow-up (2026-11-25, High): "database
    identity must be established before reconciliation" --
    `reconcile()` now verifies (read-only) that the candidate's own
    `database_incarnation` marker already matches this session, AND
    (independent review, 2026-11-25, High) that this database already
    has an independently provisioned `candidate_identity` marker --
    neither is ever installed by `reconcile()` itself. Every test that
    calls `reconcile()` directly must establish both first, exactly as
    the real restore workflow now does: `provision_candidate_identity`
    (out-of-band, by an operator, immediately after restoring the
    backup) followed by `install_candidate_incarnation` (the CLI's own
    step 2)."""
    status = await authority_store.get_restore_session(session_id)
    assert status is not None
    await provision_candidate_identity(
        candidate_engine,
        candidate_incarnation_id=status.candidate_incarnation_id,
        restore_session_id=session_id,
        deployment_id=status.deployment_id,
    )
    await install_candidate_incarnation(
        candidate_engine,
        candidate_incarnation_id=status.candidate_incarnation_id,
        deployment_id=status.deployment_id,
    )


async def _seed_candidate_log(
    candidate_engine,
    *,
    tenant_id: str,
    log_id: str,
    key_id: str = "k1",
    hmac: str = "a" * 64,
    body_status: str = "NOT_CAPTURED",
    ingestion_seq: int = 1,
    expires_at: datetime | None = None,
    extra_aliases: tuple[tuple[str, str], ...] = (),
    own_representation: RetirementIdentityRepresentation = (
        RetirementIdentityRepresentation.CURRENT
    ),
) -> None:
    """Hand-seeds one minimal `normalized_logs`/`log_content`/alias row
    directly on the candidate, standing in for "what a restored backup
    already contained" -- never through the runner itself.

    `body_status`/`ingestion_seq`/`expires_at` default to values every
    OTHER existing test here already relies on implicitly
    (`NOT_CAPTURED`, `1`, no expiry) -- new independent review
    follow-up tests (2026-11-25, Slice B §5) override them to seed a
    stale `PRESENT` row or a past-deadline row without touching any
    existing call site.

    `extra_aliases` seeds ADDITIONAL `(key_id, retirement_hmac)` alias
    rows beyond the record's own identity -- the shape a record carries
    when it was computed under more than one representation (independent
    review 2026-11-27, finding 1: a structured record also carries its
    pre-item-2 representation). Defaults to empty, so no existing call
    site changes.

    `own_representation` labels the record's OWN identity. Defaults to
    `CURRENT` (a modern record). A test standing in for a genuinely
    PRE-ROLLOUT record must pass `PRE_ROLLOUT`, which is what lets that
    record's identity bridge the rollout boundary and reach a duplicate's
    compatibility alias -- independent review 2026-11-27 round 5 finding
    2: a modern record must NOT do that, because a modern bodyless
    record's own hmac is shaped exactly like the imprecise form."""
    now = datetime.now(timezone.utc)
    async with candidate_engine.begin() as conn:
        await conn.execute(
            insert(normalized_logs).values(
                log_id=log_id,
                schema_version="0.1",
                mapping_version="factlama-genai-1",
                semconv_version="1.37.0",
                scope_mapping_version="0.1",
                retirement_hmac=hmac,
                retirement_key_id=key_id,
                tenant_id=tenant_id,
                project_id="p1",
                application_id="a1",
                observed_time=now,
                event_time=None,
                effective_event_time=now,
                effective_event_time_source="OBSERVED",
                service_namespace=None,
                service_name=None,
                environment=None,
                trace_id=None,
                span_id=None,
                severity=None,
                capture_mode="NONE",
                body_status=body_status,
                ingestion_seq=ingestion_seq,
                received_at=now,
            )
        )
        await conn.execute(
            insert(log_content).values(
                log_id=log_id,
                schema_version="0.1",
                tenant_id=tenant_id,
                project_id="p1",
                application_id="a1",
                capture_mode="NONE",
                captured_at=now,
                body_status=body_status,
                key_id="content-key-1" if body_status == "PRESENT" else None,
                payload_version="1" if body_status == "PRESENT" else None,
                nonce=b"nonce-bytes" if body_status == "PRESENT" else None,
                ciphertext=b"ciphertext-bytes" if body_status == "PRESENT" else None,
                expires_at=expires_at,
            )
        )
        # The record's OWN identity is a CURRENT alias; everything in
        # `extra_aliases` is the imprecise pre-item-2 shape, which is
        # exactly what `representation` must record (independent review
        # 2026-11-27, round 4, finding 1). Seeding these unlabeled would
        # let the column's `CURRENT` server default make the pre-item-2
        # alias a closure SEED, which is the defect itself -- so this
        # test would pass without exercising the real rule.
        aliases = [(key_id, hmac, own_representation)] + [
            (alias_key_id, alias_hmac, RetirementIdentityRepresentation.PRE_ITEM2)
            for alias_key_id, alias_hmac in extra_aliases
        ]
        for alias_key_id, alias_hmac, representation in aliases:
            await conn.execute(
                insert(log_retirement_identity_aliases).values(
                    log_id=log_id,
                    key_id=alias_key_id,
                    tenant_id=tenant_id,
                    project_id="p1",
                    application_id="a1",
                    retirement_hmac=alias_hmac,
                    representation=representation.value,
                )
            )


async def _seed_candidate_key_fingerprint(
    candidate_engine, *, key_id: str, fingerprint: str
) -> None:
    now = datetime.now(timezone.utc)
    async with candidate_engine.begin() as conn:
        await conn.execute(
            insert(log_retirement_key_fingerprints).values(
                key_id=key_id, fingerprint=fingerprint, first_seen_at=now
            )
        )


async def _set_candidate_checkpoint(
    candidate_engine, *, candidate_incarnation_id: str, tenant_id: str, revision: int
) -> None:
    """Directly hand-sets a tenant's saved local checkpoint
    (`candidate_restore_progress.last_committed_revision`), bypassing
    `CandidateReconciliationRunner._advance_progress` entirely --
    standing in for a checkpoint that is stale, corrupted, or copied in
    from an unrelated incarnation, rather than one this runner itself
    ever legitimately advanced to."""
    async with candidate_engine.begin() as conn:
        await conn.execute(
            insert(candidate_restore_progress).values(
                candidate_incarnation_id=candidate_incarnation_id,
                tenant_id=tenant_id,
                last_committed_revision=revision,
            )
        )


class TestPurgesRetiredTenant:
    async def test_purges_full_candidate_footprint(
        self, lifecycle_engine, candidate_engine, candidate_store
    ) -> None:
        tenant_id = f"tenant-{uuid.uuid4().hex}"
        await _seed_candidate_log(candidate_engine, tenant_id=tenant_id, log_id="log-retired-1")

        authority_store, session_id, _ = await _begin_restore_session(
            lifecycle_engine, f"dep-{uuid.uuid4().hex}"
        )
        await authority_store.mark_tenant_retired(tenant_id, _cmd(), operator_fingerprint="op-1")

        runner = CandidateReconciliationRunner(
            authority_store, candidate_store, candidate_engine, configured_retirement_keys={}
        )
        await _install_marker_for_session(authority_store, candidate_engine, session_id)
        summary = await runner.reconcile(session_id)

        assert not summary.blocked
        result = next(r for r in summary.tenant_results if r.tenant_id == tenant_id)
        assert result.state == "PURGED"
        async with candidate_engine.connect() as conn:
            remaining = (
                await conn.execute(
                    select(normalized_logs).where(normalized_logs.c.tenant_id == tenant_id)
                )
            ).all()
        assert remaining == []


class TestReplaysActiveTenant:
    async def test_installs_guard_even_for_a_record_absent_from_the_backup(
        self, lifecycle_engine, candidate_engine, candidate_store
    ) -> None:
        tenant_id = f"tenant-{uuid.uuid4().hex}"
        deployment_id = f"dep-{uuid.uuid4().hex}"
        # log-present was captured in this backup; log-absent was NOT
        # (never seeded onto the candidate at all) -- the authority
        # still journaled a retirement naming both.
        await _seed_candidate_log(candidate_engine, tenant_id=tenant_id, log_id="log-present")

        authority_store, session_id, _ = await _begin_restore_session(
            lifecycle_engine, deployment_id
        )
        await authority_store.enroll_tenant(tenant_id, _cmd(), operator_fingerprint="op-1")
        await authority_store.enroll_retirement_key(
            "k1", _cmd(), operator_fingerprint="op-1", sha256_fingerprint="a" * 64
        )
        await _journal_and_acknowledge(
            authority_store,
            deployment_id=deployment_id,
            tenant_id=tenant_id,
            targets=[
                _target("log-present", hmac="a" * 64),
                _target("log-absent", hmac="b" * 64),
            ],
        )

        runner = CandidateReconciliationRunner(
            authority_store, candidate_store, candidate_engine, configured_retirement_keys={}
        )
        await _install_marker_for_session(authority_store, candidate_engine, session_id)
        summary = await runner.reconcile(session_id)

        assert not summary.blocked
        result = next(r for r in summary.tenant_results if r.tenant_id == tenant_id)
        assert result.state == "REPLAYED"
        assert result.through_revision == 2
        assert result.tombstoned == 1  # only "log-present" existed locally

        async with candidate_engine.connect() as conn:
            present_row = (
                await conn.execute(
                    select(normalized_logs.c.body_status).where(
                        normalized_logs.c.log_id == "log-present"
                    )
                )
            ).one()
            assert present_row.body_status == "DELETED"

            guards = (
                await conn.execute(
                    select(log_retired_identities.c.retirement_hmac).where(
                        log_retired_identities.c.tenant_id == tenant_id
                    )
                )
            ).all()
            guard_hmacs = {row.retirement_hmac for row in guards}
            # Both identities get a permanent guard -- including
            # "log-absent," which never existed on this candidate at all.
            assert guard_hmacs == {"a" * 64, "b" * 64}

            tombstones = (
                await conn.execute(
                    select(log_retirement_tombstones.c.log_id).where(
                        log_retirement_tombstones.c.tenant_id == tenant_id
                    )
                )
            ).all()
            # Only the record that actually existed locally gets a
            # log_id-keyed tombstone -- "log-absent" has no log_id to
            # tombstone against on this candidate.
            assert {row.log_id for row in tombstones} == {"log-present"}

    async def test_replaying_a_pre_item2_identity_also_clears_a_captured_duplicate(
        self, lifecycle_engine, candidate_engine, candidate_store
    ) -> None:
        """Independent review (2026-11-27, finding 1, High), restore half:
        "include the same case in restore verification."

        `tests/conformance/test_adr025_capture_resilience.py` covers this
        on the LIVE path (both orderings). The same rollout shape can be
        frozen into a BACKUP: one record ingested before Phase 4 item 2
        (structured bodies carried no identity body at all then, so its
        identity is the legacy representation `L`), and the duplicate the
        producer re-sent after item 2 -- which captured a real encrypted
        body and carries BOTH its own structured identity `S` and the
        pre-item-2 representation `L`.

        An operator deleting the legacy record journals only `L`. Replay
        on the candidate must reach the duplicate through `L` and clear
        its ciphertext too, or a restore silently resurrects the
        encrypted body of a record whose deletion was already journaled.

        This is exactly what migration 0013 makes possible: under the old
        `(log_id, key_id)` primary key the duplicate could hold only ONE
        of `L`/`S`, so a retirement naming `L` never resolved to it."""
        tenant_id = f"tenant-{uuid.uuid4().hex}"
        deployment_id = f"dep-{uuid.uuid4().hex}"
        legacy_hmac = "c" * 64
        structured_hmac = "d" * 64

        await _seed_candidate_log(
            candidate_engine,
            tenant_id=tenant_id,
            log_id="log-pre-item2",
            hmac=legacy_hmac,
            ingestion_seq=1,
            # A genuinely pre-rollout record: its own identity IS the
            # imprecise shape, because that is all the pre-rollout build
            # could compute. Only this label licenses the rollout bridge
            # (round 5, finding 2).
            own_representation=RetirementIdentityRepresentation.PRE_ROLLOUT,
        )
        await _seed_candidate_log(
            candidate_engine,
            tenant_id=tenant_id,
            log_id="log-captured-duplicate",
            hmac=structured_hmac,
            body_status="PRESENT",
            ingestion_seq=2,
            extra_aliases=(("k1", legacy_hmac),),
        )

        authority_store, session_id, _ = await _begin_restore_session(
            lifecycle_engine, deployment_id
        )
        await authority_store.enroll_tenant(tenant_id, _cmd(), operator_fingerprint="op-1")
        await authority_store.enroll_retirement_key(
            "k1", _cmd(), operator_fingerprint="op-1", sha256_fingerprint="a" * 64
        )
        # Only the LEGACY identity is journaled -- the operator deleted
        # the pre-item-2 record, and never saw the duplicate's own
        # structured identity.
        legacy_command_id = _cmd()
        await authority_store.retire_log_records(
            deployment_id,
            tenant_id,
            legacy_command_id,
            operator_fingerprint="op-1",
            # A pre-rollout deletion, journaled with the rule trusted
            # resolution derives for a PRE_ROLLOUT identity. Round 7
            # finding 4: the event's rule is what authorizes reaching the
            # modern duplicate at all -- an EXACT event must NOT.
            targets=[_target("log-pre-item2", hmac=legacy_hmac, match_rule="COMPATIBILITY")],
            reason="DELETE",
        )
        # Round 9, finding 3: a replay only honours the WIDER
        # COMPATIBILITY rule for a command the LIVE database confirmed
        # applying -- from candidate data alone, a legitimate legacy
        # deletion is indistinguishable from one journaled with a rule
        # live apply REJECTED. A real legacy deletion IS applied live
        # (and `reopen` stays blocked until it is), so modelling that
        # acknowledgement is what makes this fixture realistic, not what
        # makes it pass: the review's own round-7 wording is "a VERIFIED
        # pre-rollout retirement can use compatibility matching".
        await authority_store.acknowledge_log_retirement_applied(tenant_id, legacy_command_id)

        runner = CandidateReconciliationRunner(
            authority_store, candidate_store, candidate_engine, configured_retirement_keys={}
        )
        await _install_marker_for_session(authority_store, candidate_engine, session_id)
        summary = await runner.reconcile(session_id)

        assert not summary.blocked
        result = next(r for r in summary.tenant_results if r.tenant_id == tenant_id)
        assert result.state == "REPLAYED"
        # BOTH records -- the journaled one and the duplicate reached
        # only through the shared legacy alias.
        assert result.tombstoned == 2

        async with candidate_engine.connect() as conn:
            statuses = dict(
                (
                    await conn.execute(
                        select(normalized_logs.c.log_id, normalized_logs.c.body_status).where(
                            normalized_logs.c.tenant_id == tenant_id
                        )
                    )
                ).all()
            )
            assert statuses == {"log-pre-item2": "DELETED", "log-captured-duplicate": "DELETED"}

            duplicate = (
                await conn.execute(
                    select(
                        log_content.c.body_status,
                        log_content.c.ciphertext,
                        log_content.c.nonce,
                        log_content.c.key_id,
                        log_content.c.payload_version,
                    ).where(
                        log_content.c.tenant_id == tenant_id,
                        log_content.c.log_id == "log-captured-duplicate",
                    )
                )
            ).one()
            assert duplicate.body_status == "DELETED"
            # The encrypted body itself is gone, not merely flagged.
            assert duplicate.ciphertext is None
            assert duplicate.nonce is None
            assert duplicate.key_id is None
            assert duplicate.payload_version is None

            tombstones = (
                await conn.execute(
                    select(log_retirement_tombstones.c.log_id).where(
                        log_retirement_tombstones.c.tenant_id == tenant_id
                    )
                )
            ).all()
            assert {row.log_id for row in tombstones} == {
                "log-pre-item2",
                "log-captured-duplicate",
            }

    async def test_journaled_after_begin_restore_is_still_replayed(
        self, lifecycle_engine, candidate_engine, candidate_store
    ) -> None:
        """Export reflects CURRENT authority state, never a snapshot
        frozen at `begin_restore` time -- a retirement journaled AFTER
        the session began must still be replayed."""
        tenant_id = f"tenant-{uuid.uuid4().hex}"
        deployment_id = f"dep-{uuid.uuid4().hex}"
        await _seed_candidate_log(candidate_engine, tenant_id=tenant_id, log_id="log-late")

        authority_store, session_id, _ = await _begin_restore_session(
            lifecycle_engine, deployment_id
        )
        await authority_store.enroll_tenant(tenant_id, _cmd(), operator_fingerprint="op-1")
        await authority_store.enroll_retirement_key(
            "k1", _cmd(), operator_fingerprint="op-1", sha256_fingerprint="a" * 64
        )
        # Journaled AFTER begin_restore already minted the session.
        await _journal_and_acknowledge(
            authority_store,
            deployment_id=deployment_id,
            tenant_id=tenant_id,
            targets=[_target("log-late")],
        )

        runner = CandidateReconciliationRunner(
            authority_store, candidate_store, candidate_engine, configured_retirement_keys={}
        )
        await _install_marker_for_session(authority_store, candidate_engine, session_id)
        summary = await runner.reconcile(session_id)

        result = next(r for r in summary.tenant_results if r.tenant_id == tenant_id)
        assert result.state == "REPLAYED"
        assert result.tombstoned == 1


class TestCandidateExpiryUsesExactIdentity:
    """Independent review (2026-11-27, round 5, finding 1, High):
    restored-content EXPIRY is a retirement like any other and gets the
    identical exact-identity rule. It was journaling an EXPIRE against
    every alias a stale record carried, including its match-only
    pre-item-2 shape, so expiring one body marked an unrelated one
    EXPIRED too."""

    async def test_candidate_expiry_must_not_retire_an_unrelated_body(
        self, lifecycle_engine, candidate_engine, candidate_store
    ) -> None:
        tenant_id = f"tenant-{uuid.uuid4().hex}"
        shared_pre_item2 = "e" * 64
        past = datetime.now(timezone.utc) - timedelta(hours=1)

        # Two modern structured records with DIFFERENT bodies: distinct own
        # identities, the same imprecise PRE_ITEM2 alias. Only the first is
        # due for expiry.
        await _seed_candidate_log(
            candidate_engine,
            tenant_id=tenant_id,
            log_id="log-expiring",
            hmac="1" * 64,
            body_status="PRESENT",
            ingestion_seq=1,
            expires_at=past,
            extra_aliases=(("k1", shared_pre_item2),),
        )
        await _seed_candidate_log(
            candidate_engine,
            tenant_id=tenant_id,
            log_id="log-unrelated",
            hmac="2" * 64,
            body_status="PRESENT",
            ingestion_seq=2,
            expires_at=None,
            extra_aliases=(("k1", shared_pre_item2),),
        )

        authority_store, session_id, _ = await _begin_restore_session(
            lifecycle_engine, f"dep-{uuid.uuid4().hex}"
        )
        await authority_store.enroll_tenant(tenant_id, _cmd(), operator_fingerprint="op-1")
        await authority_store.enroll_retirement_key(
            "k1", _cmd(), operator_fingerprint="op-1", sha256_fingerprint="a" * 64
        )
        await _install_marker_for_session(authority_store, candidate_engine, session_id)
        runner = CandidateReconciliationRunner(
            authority_store, candidate_store, candidate_engine, configured_retirement_keys={}
        )
        summary = await runner.reconcile(session_id)
        assert not summary.blocked, summary

        async with candidate_engine.connect() as conn:
            statuses = dict(
                (
                    await conn.execute(
                        select(normalized_logs.c.log_id, normalized_logs.c.body_status).where(
                            normalized_logs.c.tenant_id == tenant_id
                        )
                    )
                ).all()
            )
        assert statuses["log-expiring"] == "EXPIRED"
        assert statuses["log-unrelated"] != "EXPIRED", (
            "expiring one body must not expire an unrelated one through a shared PRE_ITEM2 alias"
        )

        # The reviewer's stated defect is the JOURNALING itself: an EXPIRE
        # must never be journaled against a match-only compatibility alias,
        # independently of whether the guard install would then act on it.
        # A durable authority decision naming an imprecise identity is wrong
        # on its own, and would be replayed by any later pass.
        async with lifecycle_engine.connect() as conn:
            journaled = (
                await conn.execute(
                    select(retirement_event.c.log_id, retirement_event.c.retirement_hmac).where(
                        retirement_event.c.tenant_id == tenant_id,
                        retirement_event.c.reason == "EXPIRE",
                    )
                )
            ).all()
        assert {row.retirement_hmac for row in journaled} == {"1" * 64}, (
            "EXPIRE was journaled against identities other than the expiring record's own"
        )
        assert {row.log_id for row in journaled} == {"log-expiring"}


class TestLegacyRetirementMatchRule:
    """Independent review (2026-11-27, round 6, finding 2): a verified
    PRE-ROLLOUT retirement must still be able to reach a modern
    duplicate through its compatibility alias. Round 5 correctly
    tightened root selection to own-identity rows, which made an EXACT
    retirement unwidenable -- and also made a legacy deletion whose
    original row is absent from the backup match nothing at all, so it
    tombstoned nothing and left the duplicate merely REDACTED. The
    journal entry's own match rule is what decides."""

    async def test_a_legacy_deletion_must_tombstone_a_duplicate_only_in_the_backup(
        self, lifecycle_engine, candidate_engine, candidate_store
    ) -> None:
        """The pre-rollout original is ABSENT from the backup; only the
        modern duplicate is present, carrying the legacy identity as its
        compatibility alias. The journaled legacy deletion must still find
        and tombstone it."""
        tenant_id = f"tenant-{uuid.uuid4().hex}"
        legacy_hmac = "9" * 64

        await _seed_candidate_log(
            candidate_engine,
            tenant_id=tenant_id,
            log_id="log-duplicate",
            hmac="8" * 64,
            body_status="PRESENT",
            ingestion_seq=1,
            extra_aliases=(("k1", legacy_hmac),),
        )

        authority_store, session_id, _ = await _begin_restore_session(
            lifecycle_engine, f"dep-{uuid.uuid4().hex}"
        )
        deployment_id = (await authority_store.get_restore_session(session_id)).deployment_id
        await authority_store.enroll_tenant(tenant_id, _cmd(), operator_fingerprint="op-1")
        await authority_store.enroll_retirement_key(
            "k1", _cmd(), operator_fingerprint="op-1", sha256_fingerprint="a" * 64
        )
        # A pre-rollout deletion: journaled against the legacy identity, with
        # COMPATIBILITY provenance, naming a log_id that is not in the backup.
        from lifecycle.records import LogRetirementTarget as AuthorityTarget

        legacy_command_id = _cmd()
        await authority_store.retire_log_records(
            deployment_id,
            tenant_id,
            legacy_command_id,
            operator_fingerprint="op-1",
            targets=[
                AuthorityTarget(
                    project_id="p1",
                    application_id="a1",
                    log_id="log-original-absent",
                    retirement_key_id="k1",
                    retirement_hmac=legacy_hmac,
                    match_rule="COMPATIBILITY",
                )
            ],
            reason="DELETE",
        )
        # Round 9, finding 3: the wider COMPATIBILITY rule is only
        # honoured on replay for a command the LIVE database confirmed
        # applying -- see the matching note in
        # `test_replaying_a_pre_item2_identity_also_clears_a_captured_duplicate`.
        await authority_store.acknowledge_log_retirement_applied(tenant_id, legacy_command_id)

        await _install_marker_for_session(authority_store, candidate_engine, session_id)
        runner = CandidateReconciliationRunner(
            authority_store, candidate_store, candidate_engine, configured_retirement_keys={}
        )
        summary = await runner.reconcile(session_id)
        assert not summary.blocked, summary
        result = next(r for r in summary.tenant_results if r.tenant_id == tenant_id)

        async with candidate_engine.connect() as conn:
            status = (
                await conn.execute(
                    select(normalized_logs.c.body_status).where(
                        normalized_logs.c.log_id == "log-duplicate"
                    )
                )
            ).scalar_one()
            content = (
                await conn.execute(
                    select(log_content.c.body_status, log_content.c.ciphertext).where(
                        log_content.c.log_id == "log-duplicate"
                    )
                )
            ).one()
            tombstones = (
                await conn.execute(
                    select(log_retirement_tombstones.c.log_id).where(
                        log_retirement_tombstones.c.tenant_id == tenant_id
                    )
                )
            ).all()

        assert result.tombstoned == 1, "the duplicate must be tombstoned, not merely redacted"
        assert status == "DELETED", f"expected DELETED, got {status!r}"
        assert content.ciphertext is None
        assert {row.log_id for row in tombstones} == {"log-duplicate"}


class TestKeyProvenanceBlocks:
    async def test_missing_authority_fingerprint_blocks_the_tenant(
        self, lifecycle_engine, candidate_engine, candidate_store
    ) -> None:
        tenant_id = f"tenant-{uuid.uuid4().hex}"
        deployment_id = f"dep-{uuid.uuid4().hex}"
        await _seed_candidate_log(
            candidate_engine, tenant_id=tenant_id, log_id="log-1", key_id="k-missing"
        )

        authority_store, session_id, _ = await _begin_restore_session(
            lifecycle_engine, deployment_id
        )
        await authority_store.enroll_tenant(tenant_id, _cmd(), operator_fingerprint="op-1")
        # Deliberately never enrolled in the authority's key registry.
        await _journal_and_acknowledge(
            authority_store,
            deployment_id=deployment_id,
            tenant_id=tenant_id,
            targets=[_target("log-1", key_id="k-missing")],
        )

        runner = CandidateReconciliationRunner(
            authority_store, candidate_store, candidate_engine, configured_retirement_keys={}
        )
        await _install_marker_for_session(authority_store, candidate_engine, session_id)
        summary = await runner.reconcile(session_id)

        assert summary.blocked
        result = next(r for r in summary.tenant_results if r.tenant_id == tenant_id)
        assert result.state == "BLOCKED"
        assert "k-missing" in (result.block_reason or "")

    async def test_changed_key_material_blocks_the_tenant(
        self, lifecycle_engine, candidate_engine, candidate_store
    ) -> None:
        tenant_id = f"tenant-{uuid.uuid4().hex}"
        deployment_id = f"dep-{uuid.uuid4().hex}"
        await _seed_candidate_log(
            candidate_engine, tenant_id=tenant_id, log_id="log-1", key_id="k-changed"
        )
        # The candidate's OWN local registry (inherited from the
        # backup) disagrees with the authority's.
        await _seed_candidate_key_fingerprint(
            candidate_engine, key_id="k-changed", fingerprint="b" * 64
        )

        authority_store, session_id, _ = await _begin_restore_session(
            lifecycle_engine, deployment_id
        )
        await authority_store.enroll_tenant(tenant_id, _cmd(), operator_fingerprint="op-1")
        await authority_store.enroll_retirement_key(
            "k-changed", _cmd(), operator_fingerprint="op-1", sha256_fingerprint="a" * 64
        )
        await _journal_and_acknowledge(
            authority_store,
            deployment_id=deployment_id,
            tenant_id=tenant_id,
            targets=[_target("log-1", key_id="k-changed")],
        )

        runner = CandidateReconciliationRunner(
            authority_store, candidate_store, candidate_engine, configured_retirement_keys={}
        )
        await _install_marker_for_session(authority_store, candidate_engine, session_id)
        summary = await runner.reconcile(session_id)

        assert summary.blocked
        result = next(r for r in summary.tenant_results if r.tenant_id == tenant_id)
        assert result.state == "BLOCKED"
        assert "material changed" in (result.block_reason or "")

    async def test_a_required_key_absent_from_the_configured_keyring_blocks_the_tenant(
        self, lifecycle_engine, candidate_engine, candidate_store
    ) -> None:
        """Independent review follow-up (2026-11-25, High): checking
        every CONFIGURED key against the authority is not enough --
        every key a live row/alias/journal entry REQUIRES must also be
        present in the configured keyring. Enrolls k1 and k2 (both
        valid), seeds a record requiring k1, but configures only k2 --
        the exact scenario the review reproduced ("I enrolled k1 and
        k2, restored a record requiring k1, and configured only the
        valid k2. Reconciliation reported success.")."""
        tenant_id = f"tenant-{uuid.uuid4().hex}"
        k1_bytes, k2_bytes = b"a" * 32, b"b" * 32
        await _seed_candidate_log(
            candidate_engine, tenant_id=tenant_id, log_id="requires-k1", key_id="k1"
        )

        authority_store, session_id, _ = await _begin_restore_session(
            lifecycle_engine, f"dep-{uuid.uuid4().hex}"
        )
        await authority_store.enroll_tenant(tenant_id, _cmd(), operator_fingerprint="op-1")
        await authority_store.enroll_retirement_key(
            "k1", _cmd(), operator_fingerprint="op-1", sha256_fingerprint=key_fingerprint(k1_bytes)
        )
        await authority_store.enroll_retirement_key(
            "k2", _cmd(), operator_fingerprint="op-1", sha256_fingerprint=key_fingerprint(k2_bytes)
        )

        runner = CandidateReconciliationRunner(
            authority_store,
            candidate_store,
            candidate_engine,
            # k2 is valid and correctly configured -- k1, the key this
            # tenant's own data actually requires, is simply absent.
            configured_retirement_keys={"k2": k2_bytes},
        )
        await _install_marker_for_session(authority_store, candidate_engine, session_id)
        summary = await runner.reconcile(session_id)

        assert summary.blocked
        result = next(r for r in summary.tenant_results if r.tenant_id == tenant_id)
        assert result.state == "BLOCKED"
        assert "k1" in (result.block_reason or "")


class TestKeyProvenanceOnResume:
    async def test_a_key_referenced_only_by_an_already_applied_retirement_is_still_required(
        self, lifecycle_engine, candidate_engine, candidate_store
    ) -> None:
        """Independent review follow-up (2026-11-25, High): "a key
        needed by an already replayed retirement can disappear from
        the runtime keyring." Journals a retirement under k1 for a log
        that never existed on this candidate at all -- after a clean
        replay, its ONLY trace here is the permanent guard row in
        `log_retired_identities` and the already-applied journal entry
        itself, never a live row or alias (which never existed for it
        either). A first pass, correctly configured with k1, replays it
        cleanly and advances the checkpoint past it. A SECOND,
        independent runner instance -- standing in for a resumed
        process with a narrower configured keyring -- must still fail
        closed on k1, even though nothing live/aliased references it
        any more and the journal-replay loop itself would skip straight
        past this already-applied revision."""
        tenant_id = f"tenant-{uuid.uuid4().hex}"
        deployment_id = f"dep-{uuid.uuid4().hex}"
        k1_bytes, k2_bytes = b"a" * 32, b"b" * 32

        authority_store, session_id, _ = await _begin_restore_session(
            lifecycle_engine, deployment_id
        )
        await authority_store.enroll_tenant(tenant_id, _cmd(), operator_fingerprint="op-1")
        await authority_store.enroll_retirement_key(
            "k1", _cmd(), operator_fingerprint="op-1", sha256_fingerprint=key_fingerprint(k1_bytes)
        )
        await authority_store.enroll_retirement_key(
            "k2", _cmd(), operator_fingerprint="op-1", sha256_fingerprint=key_fingerprint(k2_bytes)
        )
        await _journal_and_acknowledge(
            authority_store,
            deployment_id=deployment_id,
            tenant_id=tenant_id,
            # Never seeded onto this candidate -- its only trace here,
            # after replay, is the guard row and the journal itself.
            targets=[_target("log-absent", key_id="k1", hmac="a" * 64)],
        )

        await _install_marker_for_session(authority_store, candidate_engine, session_id)
        first_runner = CandidateReconciliationRunner(
            authority_store,
            candidate_store,
            candidate_engine,
            configured_retirement_keys={"k1": k1_bytes},
        )
        first_summary = await first_runner.reconcile(session_id)
        assert not first_summary.blocked

        # A resumed run, standing in for a separate process restart,
        # with a NARROWER configured keyring that no longer includes k1.
        second_runner = CandidateReconciliationRunner(
            authority_store,
            candidate_store,
            candidate_engine,
            configured_retirement_keys={"k2": k2_bytes},
        )
        second_summary = await second_runner.reconcile(session_id)

        assert second_summary.blocked
        result = next(r for r in second_summary.tenant_results if r.tenant_id == tenant_id)
        assert result.state == "BLOCKED"
        assert "k1" in (result.block_reason or "")


class TestCheckpointSubstantiation:
    """Independent review follow-up (2026-11-25, High): "the
    independent authority must substantiate candidate progress" -- a
    saved local checkpoint is never, by itself, proof that the
    authority's own journal actually reaches that far."""

    async def test_a_checkpoint_beyond_the_journal_blocks_including_at_finalization(
        self, lifecycle_engine, candidate_engine, candidate_store
    ) -> None:
        tenant_id = f"tenant-{uuid.uuid4().hex}"
        deployment_id = f"dep-{uuid.uuid4().hex}"
        k1_bytes = b"a" * 32

        authority_store, session_id, _ = await _begin_restore_session(
            lifecycle_engine, deployment_id
        )
        await authority_store.enroll_tenant(tenant_id, _cmd(), operator_fingerprint="op-1")
        await authority_store.enroll_retirement_key(
            "k1", _cmd(), operator_fingerprint="op-1", sha256_fingerprint=key_fingerprint(k1_bytes)
        )
        # The authoritative journal ends at revision 1.
        await _journal_and_acknowledge(
            authority_store,
            deployment_id=deployment_id,
            tenant_id=tenant_id,
            targets=[_target("log-1", key_id="k1", hmac="a" * 64)],
        )
        status = await authority_store.get_restore_session(session_id)
        assert status is not None
        await _install_marker_for_session(authority_store, candidate_engine, session_id)
        # The saved checkpoint claims revision 2 -- one past what the
        # journal actually contains.
        await _set_candidate_checkpoint(
            candidate_engine,
            candidate_incarnation_id=status.candidate_incarnation_id,
            tenant_id=tenant_id,
            revision=2,
        )

        runner = CandidateReconciliationRunner(
            authority_store,
            candidate_store,
            candidate_engine,
            configured_retirement_keys={"k1": k1_bytes},
        )
        summary = await runner.reconcile(session_id)

        assert summary.blocked
        result = next(r for r in summary.tenant_results if r.tenant_id == tenant_id)
        assert result.state == "BLOCKED"
        assert "revision 1" in (result.block_reason or "")
        assert "revision 2" in (result.block_reason or "")

        # The saved checkpoint is preserved for diagnosis, not reset.
        async with candidate_engine.connect() as conn:
            row = (
                await conn.execute(
                    select(candidate_restore_progress.c.last_committed_revision).where(
                        candidate_restore_progress.c.candidate_incarnation_id
                        == status.candidate_incarnation_id,
                        candidate_restore_progress.c.tenant_id == tenant_id,
                    )
                )
            ).one()
        assert row.last_committed_revision == 2

        # Blocked at reconciliation means finalize must refuse too --
        # the deployment stays fenced.
        with pytest.raises(Exception):  # noqa: B017 -- LifecycleStateError
            await authority_store.finalize_restore(
                deployment_id,
                session_id,
                _cmd(),
                operator_fingerprint="op-1",
                candidate_incarnation_id=status.candidate_incarnation_id,
            )

    async def test_a_checkpoint_exactly_at_the_journal_end_passes_without_replaying(
        self, lifecycle_engine, candidate_engine, candidate_store
    ) -> None:
        tenant_id = f"tenant-{uuid.uuid4().hex}"
        deployment_id = f"dep-{uuid.uuid4().hex}"
        k1_bytes = b"a" * 32

        authority_store, session_id, _ = await _begin_restore_session(
            lifecycle_engine, deployment_id
        )
        await authority_store.enroll_tenant(tenant_id, _cmd(), operator_fingerprint="op-1")
        await authority_store.enroll_retirement_key(
            "k1", _cmd(), operator_fingerprint="op-1", sha256_fingerprint=key_fingerprint(k1_bytes)
        )
        await _journal_and_acknowledge(
            authority_store,
            deployment_id=deployment_id,
            tenant_id=tenant_id,
            targets=[_target("log-1", key_id="k1", hmac="a" * 64)],
        )
        status = await authority_store.get_restore_session(session_id)
        assert status is not None
        await _install_marker_for_session(authority_store, candidate_engine, session_id)
        # The checkpoint is set to EXACTLY the journal's own end -- as
        # if an earlier process already replayed revision 1 and this is
        # a clean resume, but WITHOUT this test ever having installed
        # the revision-1 guard itself.
        await _set_candidate_checkpoint(
            candidate_engine,
            candidate_incarnation_id=status.candidate_incarnation_id,
            tenant_id=tenant_id,
            revision=1,
        )

        runner = CandidateReconciliationRunner(
            authority_store,
            candidate_store,
            candidate_engine,
            configured_retirement_keys={"k1": k1_bytes},
        )
        summary = await runner.reconcile(session_id)

        assert not summary.blocked
        result = next(r for r in summary.tenant_results if r.tenant_id == tenant_id)
        assert result.state == "REPLAYED"
        assert result.tombstoned == 0

        # Revision 1 was never re-applied this pass -- no guard exists.
        async with candidate_engine.connect() as conn:
            guard = (
                await conn.execute(
                    select(log_retired_identities).where(
                        log_retired_identities.c.tenant_id == tenant_id
                    )
                )
            ).first()
        assert guard is None

    async def test_a_checkpoint_on_a_page_boundary_with_more_journal_beyond_it_passes(
        self, lifecycle_engine, candidate_engine, candidate_store, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(restore_replay, "RUNNER_PAGE_SIZE", 2)
        tenant_id = f"tenant-{uuid.uuid4().hex}"
        deployment_id = f"dep-{uuid.uuid4().hex}"
        k1_bytes = b"a" * 32

        authority_store, session_id, _ = await _begin_restore_session(
            lifecycle_engine, deployment_id
        )
        await authority_store.enroll_tenant(tenant_id, _cmd(), operator_fingerprint="op-1")
        await authority_store.enroll_retirement_key(
            "k1", _cmd(), operator_fingerprint="op-1", sha256_fingerprint=key_fingerprint(k1_bytes)
        )
        # Three journal entries (revisions 1-3); the saved checkpoint
        # (2) lands exactly at the end of the first page (page size 2),
        # with revision 3 still ahead of it in the real journal.
        for log_id in ("log-1", "log-2", "log-3"):
            await _journal_and_acknowledge(
                authority_store,
                deployment_id=deployment_id,
                tenant_id=tenant_id,
                targets=[_target(log_id, key_id="k1", hmac=f"{log_id}-hmac".ljust(64, "0"))],
            )
        status = await authority_store.get_restore_session(session_id)
        assert status is not None
        await _install_marker_for_session(authority_store, candidate_engine, session_id)
        await _set_candidate_checkpoint(
            candidate_engine,
            candidate_incarnation_id=status.candidate_incarnation_id,
            tenant_id=tenant_id,
            revision=2,
        )

        runner = CandidateReconciliationRunner(
            authority_store,
            candidate_store,
            candidate_engine,
            configured_retirement_keys={"k1": k1_bytes},
        )
        summary = await runner.reconcile(session_id)

        assert not summary.blocked
        result = next(r for r in summary.tenant_results if r.tenant_id == tenant_id)
        assert result.state == "REPLAYED"
        # Only revision 3 (beyond the checkpoint) is actually replayed.
        assert result.through_revision == 3
        async with candidate_engine.connect() as conn:
            guard_hmacs = (
                await conn.execute(
                    select(log_retired_identities.c.retirement_hmac).where(
                        log_retired_identities.c.tenant_id == tenant_id
                    )
                )
            ).all()
        assert {row.retirement_hmac for row in guard_hmacs} == {"log-3-hmac".ljust(64, "0")}

    async def test_a_fresh_restore_at_revision_zero_is_always_valid(
        self, lifecycle_engine, candidate_engine, candidate_store
    ) -> None:
        tenant_id = f"tenant-{uuid.uuid4().hex}"
        authority_store, session_id, _ = await _begin_restore_session(
            lifecycle_engine, f"dep-{uuid.uuid4().hex}"
        )
        await authority_store.enroll_tenant(tenant_id, _cmd(), operator_fingerprint="op-1")
        # No journal entries at all, and no saved checkpoint row --
        # `_get_last_committed_revision` defaults to 0 for a brand-new
        # tenant on a brand-new candidate.
        runner = CandidateReconciliationRunner(
            authority_store, candidate_store, candidate_engine, configured_retirement_keys={}
        )
        await _install_marker_for_session(authority_store, candidate_engine, session_id)
        summary = await runner.reconcile(session_id)

        assert not summary.blocked
        result = next(r for r in summary.tenant_results if r.tenant_id == tenant_id)
        assert result.state == "REPLAYED"
        assert result.through_revision == 0

    async def test_a_negative_checkpoint_blocks_instead_of_looping(
        self, lifecycle_engine, candidate_engine, candidate_store
    ) -> None:
        """Independent review follow-up (2026-11-25, High): only `0` is
        the fresh-restore sentinel. A saved checkpoint of `-1` against
        an EMPTY authority journal used to be treated identically to a
        fresh restore by `last_committed <= 0`, but then fed straight
        into `cursor = last_committed or None` in both this scan and
        the replay loop below -- `-1` is truthy, so it survives as a
        real cursor rather than collapsing to `None`. Against a journal
        that never reaches a negative cursor, the export page comes
        back with `next_cursor=None` but `is_final=False`, and the
        replay loop's own "history moved, retry" branch resets the
        cursor right back to `-1` -- an unbounded loop requesting the
        identical empty page forever. Bounded with a short timeout so
        a regression here fails fast instead of hanging the whole
        suite."""
        tenant_id = f"tenant-{uuid.uuid4().hex}"
        authority_store, session_id, _ = await _begin_restore_session(
            lifecycle_engine, f"dep-{uuid.uuid4().hex}"
        )
        await authority_store.enroll_tenant(tenant_id, _cmd(), operator_fingerprint="op-1")
        status = await authority_store.get_restore_session(session_id)
        assert status is not None
        await _install_marker_for_session(authority_store, candidate_engine, session_id)
        await _set_candidate_checkpoint(
            candidate_engine,
            candidate_incarnation_id=status.candidate_incarnation_id,
            tenant_id=tenant_id,
            revision=-1,
        )

        runner = CandidateReconciliationRunner(
            authority_store, candidate_store, candidate_engine, configured_retirement_keys={}
        )
        async with asyncio.timeout(5):
            summary = await runner.reconcile(session_id)

        assert summary.blocked
        result = next(r for r in summary.tenant_results if r.tenant_id == tenant_id)
        assert result.state == "BLOCKED"
        assert "-1" in (result.block_reason or "")

        # The saved checkpoint is preserved for diagnosis, not reset.
        async with candidate_engine.connect() as conn:
            row = (
                await conn.execute(
                    select(candidate_restore_progress.c.last_committed_revision).where(
                        candidate_restore_progress.c.candidate_incarnation_id
                        == status.candidate_incarnation_id,
                        candidate_restore_progress.c.tenant_id == tenant_id,
                    )
                )
            ).one()
        assert row.last_committed_revision == -1


class TestCandidateIdentityGuard:
    async def test_a_candidate_already_claimed_by_a_different_session_is_refused(
        self, lifecycle_engine, candidate_engine, candidate_store
    ) -> None:
        _, session_a, _ = await _begin_restore_session(lifecycle_engine, f"dep-{uuid.uuid4().hex}")
        authority_store_b, session_b, _ = await _begin_restore_session(
            lifecycle_engine, f"dep-{uuid.uuid4().hex}"
        )
        # Provisioned (out-of-band, exactly as the real restore workflow
        # now requires) for session_a's own authority store (same
        # underlying engine, separate receipt instance).
        authority_store_a = PostgresLogLifecycleAuthorityStore(
            lifecycle_engine, evidence_verifier=AcceptAllEvidenceVerifier()
        )
        runner_a = CandidateReconciliationRunner(
            authority_store_a, candidate_store, candidate_engine, configured_retirement_keys={}
        )
        await _install_marker_for_session(authority_store_a, candidate_engine, session_a)
        await runner_a.reconcile(session_a)

        runner_b = CandidateReconciliationRunner(
            authority_store_b, candidate_store, candidate_engine, configured_retirement_keys={}
        )
        with pytest.raises(ReconciliationBlockedError):
            await runner_b.reconcile(session_b)

    async def test_a_never_provisioned_database_is_refused_not_self_tagged(
        self, lifecycle_engine, candidate_engine, candidate_store
    ) -> None:
        """Independent review (2026-11-25, High): the ONLY thing that
        distinguishes a genuine, isolated restore candidate from a
        live database pointed at by mistake is whether it was
        independently provisioned out-of-band -- `reconcile()` must
        refuse outright, and must NOT self-tag, when that provisioning
        never happened. Deliberately never calls
        `provision_candidate_identity`/`_install_marker_for_session` at
        all, standing in for `--candidate-database-url` pointed at any
        database that was never provisioned as a candidate -- including
        the live source database itself."""
        authority_store, session_id, _ = await _begin_restore_session(
            lifecycle_engine, f"dep-{uuid.uuid4().hex}"
        )
        runner = CandidateReconciliationRunner(
            authority_store, candidate_store, candidate_engine, configured_retirement_keys={}
        )
        with pytest.raises(ReconciliationBlockedError):
            await runner.reconcile(session_id)
        async with candidate_engine.connect() as conn:
            row = (await conn.execute(select(candidate_identity))).first()
        assert row is None


class TestResumeSafety:
    async def test_reconciling_the_same_session_twice_is_idempotent(
        self, lifecycle_engine, candidate_engine, candidate_store
    ) -> None:
        tenant_id = f"tenant-{uuid.uuid4().hex}"
        deployment_id = f"dep-{uuid.uuid4().hex}"
        await _seed_candidate_log(candidate_engine, tenant_id=tenant_id, log_id="log-resume")

        authority_store, session_id, _ = await _begin_restore_session(
            lifecycle_engine, deployment_id
        )
        await authority_store.enroll_tenant(tenant_id, _cmd(), operator_fingerprint="op-1")
        await authority_store.enroll_retirement_key(
            "k1", _cmd(), operator_fingerprint="op-1", sha256_fingerprint="a" * 64
        )
        await _journal_and_acknowledge(
            authority_store,
            deployment_id=deployment_id,
            tenant_id=tenant_id,
            targets=[_target("log-resume")],
        )

        runner = CandidateReconciliationRunner(
            authority_store, candidate_store, candidate_engine, configured_retirement_keys={}
        )
        await _install_marker_for_session(authority_store, candidate_engine, session_id)
        first = await runner.reconcile(session_id)
        second = await runner.reconcile(session_id)

        first_result = next(r for r in first.tenant_results if r.tenant_id == tenant_id)
        second_result = next(r for r in second.tenant_results if r.tenant_id == tenant_id)
        assert first_result.state == second_result.state == "REPLAYED"
        assert first_result.through_revision == second_result.through_revision == 1
        # Nothing left to tombstone the second time -- already DELETED.
        assert second_result.tombstoned == 0

    async def test_unknown_session_is_refused(
        self, lifecycle_engine, candidate_engine, candidate_store
    ) -> None:
        authority_store = PostgresLogLifecycleAuthorityStore(
            lifecycle_engine, evidence_verifier=AcceptAllEvidenceVerifier()
        )
        runner = CandidateReconciliationRunner(
            authority_store, candidate_store, candidate_engine, configured_retirement_keys={}
        )
        with pytest.raises(ReconciliationBlockedError):
            await runner.reconcile(f"restore_{uuid.uuid4().hex}")


class TestAuthoritySideProgress:
    """ADR-025 Phase 3 Slice B: `restore_tenant_progress` is this
    increment's own authority-side first writer -- session-scoped,
    never Slice A's tenant-global `log_retirement_reconciliation`
    watermark."""

    async def test_replayed_tenant_is_recorded_completed_at_the_right_revision(
        self, lifecycle_engine, candidate_engine, candidate_store
    ) -> None:
        tenant_id = f"tenant-{uuid.uuid4().hex}"
        deployment_id = f"dep-{uuid.uuid4().hex}"
        await _seed_candidate_log(candidate_engine, tenant_id=tenant_id, log_id="log-progress")

        authority_store, session_id, _ = await _begin_restore_session(
            lifecycle_engine, deployment_id
        )
        await authority_store.enroll_tenant(tenant_id, _cmd(), operator_fingerprint="op-1")
        await authority_store.enroll_retirement_key(
            "k1", _cmd(), operator_fingerprint="op-1", sha256_fingerprint="a" * 64
        )
        await _journal_and_acknowledge(
            authority_store,
            deployment_id=deployment_id,
            tenant_id=tenant_id,
            targets=[_target("log-progress")],
        )

        runner = CandidateReconciliationRunner(
            authority_store, candidate_store, candidate_engine, configured_retirement_keys={}
        )
        await _install_marker_for_session(authority_store, candidate_engine, session_id)
        await runner.reconcile(session_id)

        async with lifecycle_engine.connect() as conn:
            row = (
                await conn.execute(
                    select(restore_tenant_progress).where(
                        restore_tenant_progress.c.session_id == session_id,
                        restore_tenant_progress.c.tenant_id == tenant_id,
                    )
                )
            ).one()
        assert row.applied_through_revision == 1
        assert row.completed is True

    async def test_purged_tenant_is_recorded_completed(
        self, lifecycle_engine, candidate_engine, candidate_store
    ) -> None:
        tenant_id = f"tenant-{uuid.uuid4().hex}"
        authority_store, session_id, _ = await _begin_restore_session(
            lifecycle_engine, f"dep-{uuid.uuid4().hex}"
        )
        await authority_store.mark_tenant_retired(tenant_id, _cmd(), operator_fingerprint="op-1")

        runner = CandidateReconciliationRunner(
            authority_store, candidate_store, candidate_engine, configured_retirement_keys={}
        )
        await _install_marker_for_session(authority_store, candidate_engine, session_id)
        await runner.reconcile(session_id)

        async with lifecycle_engine.connect() as conn:
            row = (
                await conn.execute(
                    select(restore_tenant_progress).where(
                        restore_tenant_progress.c.session_id == session_id,
                        restore_tenant_progress.c.tenant_id == tenant_id,
                    )
                )
            ).one()
        assert row.completed is True

    async def test_blocked_pass_clears_a_stale_completed_flag(
        self, lifecycle_engine, candidate_engine, candidate_store
    ) -> None:
        """Independent review follow-up (2026-11-25, High): a tenant
        completed one pass, then a LATER pass blocked on a newly
        journaled event referencing a missing key. Before this fix,
        `completed` was OR-merged, so the durable row kept reporting
        `completed=true` even though the runner itself returned
        `BLOCKED` -- a promotion step trusting that row alone would
        have proceeded on stale data. `completed` is now plainly
        overwritten on every acknowledgement, so this second, blocked
        pass must clear it back to `false`."""
        tenant_id = f"tenant-{uuid.uuid4().hex}"
        deployment_id = f"dep-{uuid.uuid4().hex}"
        authority_store, session_id, _ = await _begin_restore_session(
            lifecycle_engine, deployment_id
        )
        await authority_store.enroll_tenant(tenant_id, _cmd(), operator_fingerprint="op-1")

        runner = CandidateReconciliationRunner(
            authority_store, candidate_store, candidate_engine, configured_retirement_keys={}
        )
        await _install_marker_for_session(authority_store, candidate_engine, session_id)
        first_pass = await runner.reconcile(session_id)
        assert not first_pass.blocked

        await _journal_and_acknowledge(
            authority_store,
            deployment_id=deployment_id,
            tenant_id=tenant_id,
            targets=[_target("new-target", key_id="missing-key")],
        )
        second_pass = await runner.reconcile(session_id)
        assert second_pass.blocked

        async with lifecycle_engine.connect() as conn:
            completed = await conn.scalar(
                select(restore_tenant_progress.c.completed).where(
                    restore_tenant_progress.c.session_id == session_id,
                    restore_tenant_progress.c.tenant_id == tenant_id,
                )
            )
        assert completed is not True


class TestCandidatePolicyAndCounterRebuild:
    """ADR-025 Phase 3 Slice B §5 (restored-content policy and
    serving-state invariants): candidate-local content policy
    enforcement and the untrusted ingestion-counter rebuild, both run
    as part of an ordinary `reconcile()` pass for an `ENROLLED` tenant."""

    async def test_stale_present_content_is_degraded_to_redacted(
        self, lifecycle_engine, candidate_engine, candidate_store
    ) -> None:
        """ "Old FULL/PRESENT content cannot become readable merely
        because it exists in a backup" -- the current platform ceiling
        is REDACTED, so a candidate row restored from an older/future
        backup showing `PRESENT` must be degraded before this candidate
        may ever serve."""
        tenant_id = f"tenant-{uuid.uuid4().hex}"
        await _seed_candidate_log(
            candidate_engine, tenant_id=tenant_id, log_id="log-present", body_status="PRESENT"
        )
        authority_store, session_id, _ = await _begin_restore_session(
            lifecycle_engine, f"dep-{uuid.uuid4().hex}"
        )
        await authority_store.enroll_tenant(tenant_id, _cmd(), operator_fingerprint="op-1")
        await authority_store.enroll_retirement_key(
            "k1", _cmd(), operator_fingerprint="op-1", sha256_fingerprint="a" * 64
        )

        runner = CandidateReconciliationRunner(
            authority_store, candidate_store, candidate_engine, configured_retirement_keys={}
        )
        await _install_marker_for_session(authority_store, candidate_engine, session_id)
        summary = await runner.reconcile(session_id)
        assert not summary.blocked

        async with candidate_engine.connect() as conn:
            content_row = (
                await conn.execute(select(log_content).where(log_content.c.log_id == "log-present"))
            ).one()
            normalized_row = (
                await conn.execute(
                    select(normalized_logs.c.body_status).where(
                        normalized_logs.c.log_id == "log-present"
                    )
                )
            ).one()
        assert content_row.body_status == "REDACTED"
        assert content_row.key_id is None
        assert content_row.payload_version is None
        assert content_row.nonce is None
        assert content_row.ciphertext is None
        assert normalized_row.body_status == "REDACTED"

    async def test_expired_content_is_journaled_as_expire_and_tombstoned(
        self, lifecycle_engine, candidate_engine, candidate_store
    ) -> None:
        """ "Newly required EXPIRE decisions must be journaled before
        candidate deletion under the restore-session fence" -- content
        past its own `expires_at` is never cleared directly; it is
        journaled through the authority (reusing the EXISTING `EXPIRE`
        reason `retire_log_records` already accepts) and replayed
        through the existing guard/tombstone mechanism."""
        tenant_id = f"tenant-{uuid.uuid4().hex}"
        past = datetime.now(timezone.utc) - timedelta(days=1)
        await _seed_candidate_log(
            candidate_engine,
            tenant_id=tenant_id,
            log_id="log-expired",
            body_status="PRESENT",
            expires_at=past,
        )
        authority_store, session_id, _ = await _begin_restore_session(
            lifecycle_engine, f"dep-{uuid.uuid4().hex}"
        )
        await authority_store.enroll_tenant(tenant_id, _cmd(), operator_fingerprint="op-1")
        await authority_store.enroll_retirement_key(
            "k1", _cmd(), operator_fingerprint="op-1", sha256_fingerprint="a" * 64
        )

        runner = CandidateReconciliationRunner(
            authority_store, candidate_store, candidate_engine, configured_retirement_keys={}
        )
        await _install_marker_for_session(authority_store, candidate_engine, session_id)
        summary = await runner.reconcile(session_id)
        assert not summary.blocked

        page = await authority_store.export_retirement_journal(tenant_id, cursor=None, limit=100)
        assert any(record.reason == "EXPIRE" for record in page.records)

        async with candidate_engine.connect() as conn:
            normalized_row = (
                await conn.execute(
                    select(normalized_logs.c.body_status).where(
                        normalized_logs.c.log_id == "log-expired"
                    )
                )
            ).one()
            tombstone_row = (
                await conn.execute(
                    select(log_retirement_tombstones.c.reason).where(
                        log_retirement_tombstones.c.log_id == "log-expired"
                    )
                )
            ).first()
        assert normalized_row.body_status == "EXPIRED"
        assert tombstone_row is not None
        assert tombstone_row.reason == "EXPIRE"

    async def test_reconciling_an_already_expired_tenant_twice_does_not_rejournal(
        self, lifecycle_engine, candidate_engine, candidate_store
    ) -> None:
        """Idempotent by construction: once a stale row is journaled,
        tombstoned, and marked `EXPIRED`, a later pass's own expired-
        content scan (`body_status.notin_(["DELETED", "EXPIRED"])`)
        finds nothing left to journal -- re-running `reconcile()` must
        never double-journal the same identity."""
        tenant_id = f"tenant-{uuid.uuid4().hex}"
        past = datetime.now(timezone.utc) - timedelta(days=1)
        await _seed_candidate_log(
            candidate_engine,
            tenant_id=tenant_id,
            log_id="log-expired-twice",
            body_status="PRESENT",
            expires_at=past,
        )
        authority_store, session_id, _ = await _begin_restore_session(
            lifecycle_engine, f"dep-{uuid.uuid4().hex}"
        )
        await authority_store.enroll_tenant(tenant_id, _cmd(), operator_fingerprint="op-1")
        await authority_store.enroll_retirement_key(
            "k1", _cmd(), operator_fingerprint="op-1", sha256_fingerprint="a" * 64
        )

        runner = CandidateReconciliationRunner(
            authority_store, candidate_store, candidate_engine, configured_retirement_keys={}
        )
        await _install_marker_for_session(authority_store, candidate_engine, session_id)
        assert not (await runner.reconcile(session_id)).blocked
        first_page = await authority_store.export_retirement_journal(
            tenant_id, cursor=None, limit=100
        )
        assert sum(1 for r in first_page.records if r.reason == "EXPIRE") == 1

        assert not (await runner.reconcile(session_id)).blocked
        second_page = await authority_store.export_retirement_journal(
            tenant_id, cursor=None, limit=100
        )
        assert sum(1 for r in second_page.records if r.reason == "EXPIRE") == 1

    async def test_ingestion_counter_rebuilds_to_at_least_the_max_stored_seq(
        self, lifecycle_engine, candidate_engine, candidate_store
    ) -> None:
        """ "Rebuild each active tenant counter to at least the maximum
        stored ingestion sequence and any valid retained counter" --
        the backup's own copied `committed_through_seq` is untrusted
        and must never leave the counter BELOW the real maximum
        `ingestion_seq` actually present on the candidate."""
        tenant_id = f"tenant-{uuid.uuid4().hex}"
        await _seed_candidate_log(
            candidate_engine, tenant_id=tenant_id, log_id="log-high-seq", ingestion_seq=50
        )
        async with candidate_engine.begin() as conn:
            await conn.execute(
                insert(log_ingestion_counters).values(tenant_id=tenant_id, committed_through_seq=5)
            )
        authority_store, session_id, _ = await _begin_restore_session(
            lifecycle_engine, f"dep-{uuid.uuid4().hex}"
        )
        await authority_store.enroll_tenant(tenant_id, _cmd(), operator_fingerprint="op-1")
        await authority_store.enroll_retirement_key(
            "k1", _cmd(), operator_fingerprint="op-1", sha256_fingerprint="a" * 64
        )

        runner = CandidateReconciliationRunner(
            authority_store, candidate_store, candidate_engine, configured_retirement_keys={}
        )
        await _install_marker_for_session(authority_store, candidate_engine, session_id)
        assert not (await runner.reconcile(session_id)).blocked

        async with candidate_engine.connect() as conn:
            counter_row = (
                await conn.execute(
                    select(log_ingestion_counters.c.committed_through_seq).where(
                        log_ingestion_counters.c.tenant_id == tenant_id
                    )
                )
            ).one()
        assert counter_row.committed_through_seq >= 50
