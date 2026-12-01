"""The `LogLifecycleAuthority` Protocol layer (ADR-025 Phase 1, OBS-17),
mirroring `storage/backend.py`'s "Protocol + concrete adapter" pattern
exactly: everything above this layer depends on the Protocol only, never
the concrete `lifecycle.postgres` adapter (`pyproject.toml`'s
import-linter contract enforces this, with each service's own
`bootstrap.py` as the sole exempted composition root).

Split deliberately into a read-only `LogLifecycleAuthorityReader` and a
write-capable `LogLifecycleAuthorityStore` superset: `collector`/`query`
(via `operations/log_admission.py`) only ever hold a `Reader` -- they
never see the write methods at all, a code-level enforcement of least
privilege layered on top of the real Postgres-role-level separation the
design doc requires ("Application database credentials cannot edit its
journal, reopen a fenced deployment, or reuse a retired tenant"). Only
`lifecycle.authority.bootstrap` constructs the `Store`.

No method here takes or returns a SQLAlchemy `Connection`/`Engine` or a
driver-specific exception -- failures are one of `lifecycle.errors`'s
typed exceptions.

Revised 2026-11-23 after independent review found five real defects in
the concrete adapter's first version (see `lifecycle/postgres/backend.py`'s
own module docstring for the full list). Two of those findings changed
this Protocol's own shape: `is_tenant_enrolled`/`enroll_tenant` are new
(finding 3 -- absence of a retirement row is not authorization; a tenant
must be explicitly enrolled before it can ever be admitted), and
`register_deployment`'s own contract changed (finding 2 -- a new
deployment now registers `FENCED`, never `SERVING`, since reaching
`SERVING` always requires a verified `reopen`).
"""

from typing import Protocol

from lifecycle.records import (
    DeploymentStateSnapshot,
    EvidenceAssertion,
    EvidenceAttestationReceipt,
    FencingReceipt,
    KeyEnrollmentReceipt,
    KeyFingerprintExportPage,
    LogRetirementReceipt,
    LogRetirementTarget,
    ReconciliationAttempt,
    RestoreFinalizationReceipt,
    RestorePromotionReceipt,
    RestoreSessionReceipt,
    RestoreSessionStatus,
    RetirementJournalExportPage,
    TenantEnrollmentReceipt,
    TenantOffboardingReceipt,
    TenantRetirementReceipt,
    TenantStateExportPage,
)


class LogLifecycleAuthorityReader(Protocol):
    """The admission-side read surface. Cheap, per-request-safe lookups
    only -- no command issuance."""

    async def current_deployment_state(self, deployment_id: str) -> DeploymentStateSnapshot:
        """Raises `LifecycleUnavailableError` if the authority database
        cannot be reached -- the caller
        (`operations.log_admission.DeploymentAdmissionGate`) treats this
        as "freshness unknown," never as "still SERVING.\""""
        ...

    async def is_tenant_retired(self, tenant_id: str) -> bool:
        """`True` only for a tenant with a stored `RETIRED` record.
        Raises `LifecycleUnavailableError` on an authority outage;
        callers fail closed, never default to `False` on a failure.
        Note: this is NOT the admission check -- see
        `is_tenant_enrolled` below, independent review finding 3."""
        ...

    async def is_tenant_enrolled(self, tenant_id: str) -> bool:
        """`True` only for a tenant with a stored `ENROLLED` record.
        `False` for any tenant with no `tenant_state` row at all --
        absence means "never enrolled," never "authorized by default."
        This, not `is_tenant_retired`, is the admission check
        (`operations.log_admission.is_tenant_admitted`). Raises
        `LifecycleUnavailableError` on an authority outage; callers fail
        closed."""
        ...

    async def get_operation_receipt(
        self, *, scope_type: str, scope_id: str, command_id: str
    ) -> (
        FencingReceipt
        | TenantRetirementReceipt
        | TenantEnrollmentReceipt
        | TenantOffboardingReceipt
        | RestoreSessionReceipt
        | KeyEnrollmentReceipt
        | None
    ):
        """The idempotent-replay lookup: `None` if this
        `(scope_type, scope_id, command_id)` was never submitted,
        otherwise the exact decision already made -- never a freshly
        recomputed one. ADR-025 Phase 3 Slice B, increment 1:
        `scope_type="DEPLOYMENT"` with `operation="RESTORE_BEGIN"`
        returns a `RestoreSessionReceipt` (discriminated from a
        `FencingReceipt` by its stored `operation`); `scope_type="KEY"`
        returns a `KeyEnrollmentReceipt`. ADR-025 Phase 3 Slice C:
        `scope_type="TENANT"` with `operation="TENANT_OFFBOARD"` returns
        a `TenantOffboardingReceipt` (discriminated from a
        `TenantRetirementReceipt`/`TenantEnrollmentReceipt` by its
        stored `operation`, the same way those two already are)."""
        ...

    async def get_log_retirement_receipt(
        self, *, tenant_id: str, command_id: str
    ) -> LogRetirementReceipt | None:
        """ADR-025 Phase 3 Slice A, independent review (2026-11-24,
        findings 1/5): the dedicated read `storage.postgres.backend.
        PostgresTelemetryStore.apply_log_retirements` uses to
        authenticate its own manifest against this authority's durable
        `LOG_RETIREMENT` journal entry for `(tenant_id, command_id)`
        BEFORE mutating any local telemetry state -- `None` if no such
        command was ever journaled (an "apply" for a command that was
        never durably decided here must never silently succeed).
        Deliberately a narrower, purpose-built lookup rather than
        `get_operation_receipt`'s own `Union` return, so a caller that
        only ever expects `LOG_RETIREMENT` receipts never has to
        discriminate a union by hand."""
        ...


class LogLifecycleAuthorityStore(LogLifecycleAuthorityReader, Protocol):
    """The privileged write surface. Only `lifecycle.authority.bootstrap`
    constructs an instance of this; every `operator_fingerprint`
    parameter below **must** be populated by the caller from an
    authenticated `lifecycle.authority.operators.OperatorContext.operator_id`
    -- never from a request body field. This is enforced at the route
    layer (`lifecycle/authority/app.py`), not here, but every docstring
    below states it so the invariant cannot be missed on a future change.

    Every command here is idempotent on `(scope_id, command_id)`: a
    retry with the EXACT SAME parameters returns the original decision;
    a retry with DIFFERENT parameters under the same `command_id` raises
    `LifecycleConflictError` (independent review finding 4 -- the first
    version compared only the operation name, not the parameters)."""

    async def register_deployment(
        self, deployment_id: str, *, database_incarnation_id: str
    ) -> DeploymentStateSnapshot:
        """One-time bootstrap: creates `deployment_state`'s single row
        for a new deployment at generation 1, state **`FENCED`**
        (independent review finding 2 -- a prior version seeded `SERVING`
        directly, an ungated, unverified path into a trusted-serving
        state). Reaching `SERVING` always requires a verified `reopen`,
        even the first time. Idempotent on `deployment_id` -- a second
        call for an already-registered deployment returns the existing
        row unchanged rather than resetting it."""
        ...

    async def begin_fencing(
        self, deployment_id: str, command_id: str, *, operator_fingerprint: str
    ) -> FencingReceipt:
        """`SERVING` -> `FENCING` for this deployment's current
        generation. Raises `LifecycleStateError` if the deployment is
        not currently `SERVING`."""
        ...

    async def confirm_fenced(
        self,
        deployment_id: str,
        command_id: str,
        *,
        operator_fingerprint: str,
        evidence_ids: list[str],
    ) -> FencingReceipt:
        """`FENCING` -> `FENCED`. `evidence_ids` must be both non-empty
        AND pass the store's own configured `EvidenceVerifier`
        (`lifecycle/postgres/backend.py`) -- in this phase that verifier
        is `AlwaysDenyEvidenceVerifier` by default, so this call fails
        closed (`LifecycleValidationError`) until a real quiescence-
        verification mechanism exists (independent review finding 2: a
        non-empty list alone was previously treated as sufficient, which
        it is not). Raises `LifecycleStateError` if not currently
        `FENCING`."""
        ...

    async def reopen(
        self,
        deployment_id: str,
        command_id: str,
        *,
        operator_fingerprint: str,
        expected_fenced_generation: int,
        readiness_evidence_ids: list[str],
    ) -> FencingReceipt:
        """`FENCED` -> `SERVING` at a newly minted generation
        (`expected_fenced_generation + 1`). Raises `LifecycleStateError`
        if the deployment is not `FENCED`, or if its current generation
        no longer matches `expected_fenced_generation`. Same evidence-
        verification requirement as `confirm_fenced` -- fails closed by
        default in this phase.

        Independent review (2026-11-24, finding 2): ALSO raises
        `LifecycleStateError` if any tenant has a journaled
        `retire_log_records` revision not yet acknowledged via
        `acknowledge_log_retirement_applied` -- a destructive decision
        that is durable here but never confirmed applied to telemetry
        must block every deployment's reopen, system-wide (this
        authority has no tenant<->deployment mapping to scope the check
        more narrowly). Checked unconditionally, independent of
        `readiness_evidence_ids` -- evidence can never vouch for
        reconciliation state it did not itself capture."""
        ...

    async def enroll_tenant(
        self, tenant_id: str, command_id: str, *, operator_fingerprint: str
    ) -> TenantEnrollmentReceipt:
        """The explicit admission-authorization step independent review
        finding 3 required: a tenant is admitted only after this call
        succeeds, never merely because it has not (yet) been retired.
        Idempotent; raises `LifecycleStateError` if the tenant is
        `RETIRED` (never re-enrollable, even via this path)."""
        ...

    async def mark_tenant_retired(
        self, tenant_id: str, command_id: str, *, operator_fingerprint: str
    ) -> TenantRetirementReceipt:
        """The admission-level terminal `RETIRED` flag only -- not Phase
        3's full offboarding workflow (no `retirement_event`/
        `tenant_retirement_event` journal write, no data purge happens
        here). Idempotent on `(tenant_id, command_id)`; raises
        `LifecycleStateError` if the tenant is already retired under a
        *different* `command_id` (never reactivated, never re-decided).
        May retire a tenant that was never enrolled at all, permanently
        blocking that ID."""
        ...

    async def begin_tenant_offboarding(
        self,
        deployment_id: str,
        tenant_id: str,
        command_id: str,
        *,
        operator_fingerprint: str,
        evidence_ids: list[str],
    ) -> TenantOffboardingReceipt:
        """ADR-025 Phase 3 Slice C: appends the permanent, terminal
        `tenant_retirement_event` decision -- "the offboarding
        access-revocation effective point. Admission never relies
        solely on cached tenant credentials afterward. A crash cannot
        undo the terminal decision." Also ensures `tenant_state` is
        `RETIRED` (the SAME terminal transition `mark_tenant_retired`
        already performs, reused here, not re-decided independently).

        Requires `deployment_id`'s own `deployment_state.state ==
        "FENCED"` -- "fence the deployment and drain workers" is this
        workflow's own precondition, exactly like `begin_restore`'s.
        Raises `LifecycleStateError` with `error_code="NOT_FENCED"` if
        not. Raises `LifecycleConflictError` if a `tenant_retirement_event`
        already exists for this tenant under a *different* `command_id`
        -- full offboarding, like admission-retirement, is decided
        EXACTLY once, ever. Idempotent on `(tenant_id, command_id)`.

        `evidence_ids` must be non-empty and resolve to real
        `FENCE_CONFIRM` attestations for this deployment at its CURRENT
        generation/incarnation (the SAME `EvidenceVerifier` every other
        fencing-gated command already uses) -- reuses the quiescence
        evidence already captured for this fencing cycle rather than
        inventing a second, offboarding-specific evidence vocabulary.
        Independent review (2026-11-26, Slice C follow-up finding 3):
        `evidence_ids` must also be unique and number at most 32,
        matching the published `log_lifecycle_receipt.schema.json`'s
        own `uniqueItems`/`maxItems` bounds on the field this list is
        journaled into and later emitted verbatim as -- raises
        `LifecycleValidationError` with `error_code="EVIDENCE_IDS_INVALID"`
        otherwise, checked before journaling (the evidence verifier
        checks only that each id resolves to a real attestation, never
        de-duplication or a count bound).

        Independent review (2026-11-26, findings 1/3): captures
        `deployment_state.database_incarnation_id`/`generation` (read
        under the SAME row lock used for the FENCED check) into
        `tenant_retirement_event` as this decision's own permanent
        binding, and acquires `_lock_tenant_identity` BEFORE checking
        whether this tenant was already offboarded -- a concurrent
        overlap for the same tenant now serializes cleanly instead of
        one side surfacing a raw `LifecycleUnavailableError` from a
        unique-constraint violation."""
        ...

    async def acknowledge_tenant_offboarding_purge(
        self,
        tenant_id: str,
        command_id: str,
        *,
        operator_fingerprint: str,
        database_incarnation_id: str,
        fenced_generation: int,
    ) -> TenantOffboardingReceipt:
        """ADR-025 Phase 3 Slice C: the durable record that the LIVE
        telemetry footprint for `(tenant_id, command_id)` was purged and
        VERIFIED empty -- published only by the side that can actually
        reach the telemetry database (`storage.postgres.backend.
        PostgresTelemetryStore.offboard_purge_tenant`), never by this
        authority itself, which has no access to telemetry data at all.
        Requires the SAME `(tenant_id, command_id)`'s own
        `begin_tenant_offboarding` decision to already be
        `DECISION_DURABLE` -- raises `LifecycleStateError` otherwise
        ("successful purge must be recorded only once the terminal
        decision that authorized it is itself durable"). Idempotent: a
        repeat call once already `LIVE_PURGED` returns the same receipt
        unchanged, never re-decided.

        Independent review (2026-11-26, findings 1/2): `database_incarnation_id`/
        `fenced_generation` must match this decision's own stored
        binding exactly -- raises `LifecycleConflictError` otherwise,
        never trusting the caller's claim on faith. Also re-verifies,
        fresh, that `deployment_id` is CURRENTLY `FENCED` at this exact
        `fenced_generation` -- "require the matching maintenance fence
        when executing it" -- raising `LifecycleStateError` with
        `error_code="NOT_FENCED"` if the fence has since lifted or
        advanced, even though the terminal decision itself remains
        permanently in force either way."""
        ...

    async def get_tenant_offboarding_receipt(
        self, *, tenant_id: str, command_id: str
    ) -> TenantOffboardingReceipt | None:
        """The dedicated read `storage.postgres.backend.
        PostgresTelemetryStore.offboard_purge_tenant` uses to
        authenticate its own purge against this authority's durable
        `TENANT_OFFBOARD` decision for `(tenant_id, command_id)` BEFORE
        purging any local telemetry state -- `None` if no such command
        was ever journaled. Mirrors `get_log_retirement_receipt`'s own
        rationale exactly: a narrower, purpose-built lookup so a caller
        that only ever expects this one receipt type never has to
        discriminate `get_operation_receipt`'s own `Union` by hand."""
        ...

    async def attest_evidence(
        self,
        deployment_id: str,
        command_id: str,
        *,
        operator_fingerprint: str,
        operation: str,
        assertions: list[EvidenceAssertion],
    ) -> EvidenceAttestationReceipt:
        """ADR-025 Phase 3 Slice A: records one operator attestation --
        a real, audited submission `AttestedEvidenceVerifier` can check
        `confirm_fenced`/`reopen`/`begin_restore`/`promote_restore`
        evidence against, replacing `AlwaysDenyEvidenceVerifier` in
        production. `operation` must be `"FENCE_CONFIRM"`, `"REOPEN"`,
        `"RESTORE_BEGIN"`, or `"RESTORE_PROMOTE"`, fixed at creation --
        a quiescence attestation can never later satisfy a readiness
        check, or vice versa, and the same discipline extends to the
        two restore-specific operations.

        Independent review (2026-11-24, unresolved design note): the
        accepted design's own content boundary excludes free-text
        diagnostics -- `assertions` must be a non-empty list of
        `EvidenceAssertion`s, each drawn from the closed,
        operation-appropriate vocabulary
        (`EVIDENCE_ASSERTION_CODES_BY_OPERATION`); raises
        `LifecycleValidationError` for an empty list or any assertion
        code that does not belong to `operation`'s own vocabulary. Each
        assertion's `evidence_reference` is a bounded POINTER to
        evidence living elsewhere (a ticket ID, runbook URL, command-
        output digest) -- never the evidence itself, and never free
        prose; this repo has no orchestration layer to verify the
        underlying infrastructure claim, so this is honest about its
        own limit -- it proves an audited, structured submission
        happened, not that the infrastructure claim is true. Idempotent
        on `(deployment_id, command_id)`."""
        ...

    async def retire_log_records(
        self,
        deployment_id: str,
        tenant_id: str,
        command_id: str,
        *,
        operator_fingerprint: str,
        targets: list[LogRetirementTarget],
        reason: str,
        restore_attempt: tuple[str, str] | None = None,
    ) -> LogRetirementReceipt:
        """ADR-025 Phase 3 Slice A: durably journals one
        `retirement_event` row per `target` (contiguous per-tenant
        `revision` numbers), **before** any local telemetry copy is
        touched -- `log-lifecycle-control.md`: "Publish each retirement
        event durably to the authority before deleting any local
        copy." `deployment_id` names the deployment this destructive
        operation is scoped to (mirroring `begin_fencing`/`confirm_fenced`'s
        own explicit `deployment_id` parameter) -- requires that
        deployment to be currently `FENCED` OR `RECONCILING` (the
        destructive-operation precondition; `RECONCILING` is included
        deliberately -- ADR-025 Phase 3 Slice B's own "if a new decision
        occurs during replay, require catch-up to a new checkpoint"
        explicitly anticipates new retirements landing while a restore
        session is active, which is exactly what every export page's
        `current_authority_change_epoch` drift check exists to let the
        candidate reconciliation runner detect); raises
        `LifecycleStateError` for any other state. `targets` must already
        be the FULLY cross-key-alias-resolved set (`storage.backend.
        TelemetryStore.resolve_log_retirement_targets`) -- this method
        does not itself resolve aliases, since those live in the
        telemetry database, which this authority has no access to.
        `reason` is `"DELETE"` or `"EXPIRE"`. Idempotent on `(tenant_id,
        command_id)`, reusing the same `authority_operation` ledger
        every other command here does, under `operation="LOG_RETIREMENT"`.

        Raises `storage.errors.StorageUnavailableError`-equivalent
        (`lifecycle.errors.LifecycleUnavailableError`) on a durable-store
        failure, same as every other method here."""
        ...

    async def begin_restore(
        self,
        deployment_id: str,
        command_id: str,
        *,
        operator_fingerprint: str,
        evidence_ids: list[str],
    ) -> RestoreSessionReceipt:
        """ADR-025 Phase 3 Slice B, increment 1 (`docs/ADR025_SLICE_B_PLAN.md`,
        section 2): the only restore-session command this increment
        implements. Requires `deployment_state.state == "FENCED"` (the
        "confirmed maintenance fence" precondition) -- raises
        `LifecycleStateError` otherwise. Requires `evidence_ids` non-empty
        and verified against `operation="RESTORE_BEGIN"` via the same
        `EvidenceVerifier` used by `confirm_fenced`/`reopen` -- raises
        `LifecycleValidationError` otherwise. Raises `LifecycleStateError`
        if this deployment already has an `ACTIVE` restore session (only
        one at a time).

        On success, under the same `deployment_state` row lock
        `begin_fencing`/`confirm_fenced`/`reopen` already use: mints a
        fresh `candidate_incarnation_id` (server-assigned, never
        operator-supplied), captures the deployment's current
        `generation` as `source_generation` and the current
        `authority_change_epoch` as `authority_checkpoint_epoch`,
        transitions `deployment_state` `FENCED` -> `RECONCILING`. A
        deployment in `RECONCILING` is not `FENCED`, so `reopen`'s
        existing precondition already blocks it -- no change needed
        there.

        Idempotent on `(deployment_id, command_id)`, same full-parameter-
        comparison discipline as every other command here (a replay with
        different `evidence_ids` under a reused `command_id` is a
        conflict, not a silent success)."""
        ...

    async def finalize_restore(
        self,
        deployment_id: str,
        session_id: str,
        command_id: str,
        *,
        operator_fingerprint: str,
        candidate_incarnation_id: str,
    ) -> RestoreFinalizationReceipt:
        """ADR-025 Phase 3 Slice B, increment 2 (`docs/ADR025_SLICE_B_PLAN.md`,
        section 6): the deterministic, no-judgment-required check that
        a candidate's own `reconcile()` pass is actually COMPLETE,
        before any operator attestation is asked for. Under the same
        `deployment_state` row lock every other fencing command uses,
        plus a fresh `authority_change_epoch` read under
        `_lock_authority_change_epoch`:

        - `restore_session` must exist, belong to `deployment_id`, and
          be `ACTIVE` -- raises `LifecycleStateError` otherwise.
        - the caller-supplied `candidate_incarnation_id` must equal
          `restore_session.candidate_incarnation_id` -- "checks the
          exact candidate database incarnation" -- raises
          `LifecycleStateError` on a mismatch, never silently trusted.
        - EVERY tenant the authority currently knows about must have a
          `restore_tenant_progress` row for THIS `session_id` with
          `completed=True` AND `verified_through_epoch` equal to the
          epoch just read under this same lock -- any gap leaves
          `restore_session.state` at `ACTIVE` (never advances) and
          returns a `BLOCKED` receipt; the caller must re-run
          `reconcile()` and retry.

        On success: `restore_session.state` -> `FINALIZED`,
        `finalized_at`/`finalized_epoch` recorded. `deployment_state`
        itself is untouched (still `RECONCILING`) -- finalization is a
        candidate-completeness fact, not a promotion decision.

        Idempotent on `(deployment_id, session_id, command_id)`, same
        full-parameter-comparison discipline as every other command."""
        ...

    async def promote_restore(
        self,
        deployment_id: str,
        session_id: str,
        command_id: str,
        *,
        operator_fingerprint: str,
        evidence_ids: list[str],
    ) -> RestorePromotionReceipt:
        """ADR-025 Phase 3 Slice B, increment 2 (`docs/ADR025_SLICE_B_PLAN.md`,
        section 6): the operator-attested step that actually binds the
        reconciled candidate to a fresh serving generation. Under the
        `deployment_state` row lock:

        - `restore_session` must be `FINALIZED` and belong to
          `deployment_id` -- raises `LifecycleStateError` otherwise.
        - **Rechecks the epoch under the lock**: if the current
          `authority_change_epoch` no longer equals
          `restore_session.finalized_epoch`, something mutated between
          finalize and promote -- reverts `restore_session.state` back
          to `ACTIVE` (un-finalizing it) and raises `LifecycleStateError`,
          forcing a fresh reconcile+finalize cycle. "A mismatch retains
          RECONCILING and requires catch-up."
        - `deployment_state.state` must be `RECONCILING` (the only
          reachable state for an active restore session).
        - `evidence_ids` non-empty and verified against
          `operation="RESTORE_PROMOTE"` via the same `EvidenceVerifier`
          every other attested operation uses -- "operator attestation
          of old-role/session revocation and routing readiness."

        On success: `deployment_state` -> `state="SERVING"`,
        `generation += 1`, `database_incarnation_id =
        restore_session.candidate_incarnation_id`, `authority_revision
        += 1`; `restore_session.state` -> `PROMOTED`. "Admission must
        check both incarnation and generation; generation alone must
        not allow the old database to serve" -- this is the one place
        that actually REBINDS the authority's own
        `database_incarnation_id`, which `operations.log_admission`'s
        incarnation-proof mechanism compares against.

        Idempotent on `(deployment_id, session_id, command_id)`."""
        ...

    async def enroll_retirement_key(
        self,
        key_id: str,
        command_id: str,
        *,
        operator_fingerprint: str,
        sha256_fingerprint: str,
    ) -> KeyEnrollmentReceipt:
        """ADR-025 Phase 3 Slice B, increment 1 (`docs/ADR025_SLICE_B_PLAN.md`,
        section 3): the first real writer to `retirement_key_fingerprint`
        -- restore cannot trust key fingerprints from a backup, so this
        is the independent, authority-side registry reconciliation
        checks against instead. Global (no `deployment_id`/`tenant_id`
        scope -- the registry itself has none).

        Insert-only: a replay with the IDENTICAL `sha256_fingerprint` for
        an already-enrolled `key_id` is idempotent; a replay with a
        DIFFERENT fingerprint raises `LifecycleConflictError` -- "do not
        automatically bless configured material for an already-
        referenced key." No fenced/`deployment_state` precondition: the
        registry is not deployment-scoped, so there is nothing deployment-
        specific to fence against here."""
        ...

    async def get_restore_session(self, session_id: str) -> RestoreSessionStatus | None:
        """ADR-025 Phase 3 Slice B, increment 2: a plain status read of
        one `restore_session` row -- `None` if `session_id` was never
        minted. The candidate reconciliation runner calls this to
        re-confirm its own session is still `ACTIVE` before trusting any
        export page it reads, and to recover `candidate_incarnation_id`/
        `authority_checkpoint_epoch` on a fresh process restart without
        needing to re-run `begin_restore`."""
        ...

    async def export_tenant_states(
        self, *, cursor: str | None, limit: int
    ) -> TenantStateExportPage:
        """ADR-025 Phase 3 Slice B, increment 2 (`docs/ADR025_SLICE_B_PLAN.md`,
        section 2): a global, keyset-paginated snapshot of every
        `tenant_state` row -- the candidate reconciliation runner's only
        authoritative source for ENROLLED-vs-RETIRED. `cursor` is an
        opaque, authority-internal token (never
        `query.api.cursor`'s cross-service HMAC-signed cursor -- this
        route is already operator-bearer-token-authenticated, and
        `lifecycle` is import-linter-isolated from `query` regardless).
        Every page's `current_authority_change_epoch` is read fresh, so
        a caller can detect drift across a multi-page export."""
        ...

    async def export_key_fingerprints(
        self, *, cursor: str | None, limit: int
    ) -> KeyFingerprintExportPage:
        """Keyset-paginated snapshot of the immutable
        `retirement_key_fingerprint` registry -- the candidate
        reconciliation runner's only trusted source of key provenance
        (`docs/ADR025_SLICE_B_PLAN.md`, section 3: "check provenance
        against the authority rather than registering keys based on
        restored fingerprints")."""
        ...

    async def export_retirement_journal(
        self, tenant_id: str, *, cursor: int | None, limit: int
    ) -> RetirementJournalExportPage:
        """Keyset-paginated (on `revision`) export of one tenant's
        `retirement_event` rows, starting at `cursor + 1` (or `1`).
        `is_final`/`final_revision` are set once this page reaches
        `log_retirement_journal_counters.next_revision - 1` as read
        under the same `SELECT ... FOR UPDATE` lock every other command
        here uses on that counter -- a caller must still treat a changed
        `current_authority_change_epoch` on a LATER call as a signal to
        re-export and revalidate, since `final_revision` can advance
        again after this page was read."""
        ...

    async def acknowledge_restore_tenant_progress(
        self,
        session_id: str,
        tenant_id: str,
        *,
        candidate_incarnation_id: str,
        through_revision: int,
        completed: bool,
        verified_through_epoch: int,
        restore_attempt: tuple[str, str] | None = None,
    ) -> None:
        """ADR-025 Phase 3 Slice B: called by the candidate reconciliation
        runner after every outcome of reconciling one tenant for one
        pass -- a candidate-local commit, a purge, or a fail-closed
        block -- never only on success. Scoped by `session_id`, never
        Slice A's tenant-global `log_retirement_reconciliation`
        watermark -- existing acknowledgements there prove application
        to the ORIGINAL database, not this restored candidate.

        `applied_through_revision` alone is monotonic (GREATEST-merged,
        never regresses): the candidate reconciliation runner is the
        only caller, and it always advances through one tenant's
        revisions strictly in order, never skipping ahead. Unlike that,
        `completed` and `verified_through_epoch` are written together
        and PLAINLY OVERWRITTEN on every call -- independent review
        (2026-11-25): OR-merging `completed` let a tenant's durable
        `completed=true` survive a LATER pass that discovered a new
        block, which must instead clear it back to `false`.
        `candidate_incarnation_id` binds this row's `completed` claim
        to one specific candidate database -- the implementation
        verifies it against this session's own recorded
        `restore_session.candidate_incarnation_id` and fails closed on
        a mismatch, rather than trusting the caller's own claim.
        `verified_through_epoch` records the authority's own
        `current_authority_change_epoch` as observed stable at the
        start of the pass that produced this call -- a future
        promotion step re-checks this epoch under its own lock before
        trusting `completed=true` as still current.

        Deliberately NOT an operator command -- no `operator_fingerprint`,
        no `authority_operation` ledger entry, mirroring
        `acknowledge_log_retirement_applied`'s identical discipline:
        this records an internal system fact, not an operator-directed
        decision."""
        ...

    async def begin_candidate_reconciliation_attempt(
        self, session_id: str, *, candidate_incarnation_id: str
    ) -> ReconciliationAttempt:
        """Atomically register a new reconciliation attempt and
        invalidate any previous completion, BEFORE the runner checks the
        candidate. Returns the new `attempt_id`.

        ADR-025 Phase 3 Slice B, independent review (2026-11-27, round
        6, finding 4, High): revoking a stale proof when a pass FINISHES
        leaves the whole pass as a window in which the old receipt is
        still valid, and covers nothing at all if the runner is killed
        mid-pass. Registering the attempt first closes both: finalization
        refuses while an attempt is `IN_PROGRESS` or `FAILED`, and a
        completion is only honoured from the currently-registered
        attempt."""
        ...

    async def fail_candidate_reconciliation_attempt(self, session_id: str, attempt_id: str) -> None:
        """Record that this attempt finished without establishing
        completion. Finalization already refuses on `IN_PROGRESS`, so
        this distinguishes "still running" from "ran and failed" rather
        than being what withholds the proof. A superseded attempt is left
        untouched."""
        ...

    async def revoke_candidate_reconciliation_completion(self, session_id: str) -> None:
        """Withdraw the session-wide completion proof recorded by
        `acknowledge_candidate_reconciliation_complete`, so
        `finalize_restore` can no longer rely on it.

        ADR-025 Phase 3 Slice B, independent review (2026-11-27, round
        5, finding 4, High): completion was recorded on a clean pass and
        then simply never refreshed by a later one. A pass that
        reconciled successfully, then blocked on a RE-CHECK after the
        candidate's schema regressed, left the earlier receipt standing
        -- and finalization succeeded on it. Completion asserts a
        CURRENT fact about this candidate, so a pass that cannot
        re-establish it must take it away rather than leave a stale
        proof behind.

        Called by the trusted runner alone, like its positive
        counterpart, and idempotent: revoking a completion that was
        never recorded is a no-op."""
        ...

    async def acknowledge_candidate_reconciliation_complete(
        self,
        session_id: str,
        *,
        attempt_id: str,
        candidate_incarnation_id: str,
        verified_through_epoch: int,
    ) -> None:
        """ADR-025 Phase 3 Slice B, independent review follow-up
        (2026-11-25, High): `finalize_restore`'s own per-tenant progress
        check is blind to candidate-side-only facts (an unknown tenant
        inventoried on the candidate, policy/counter work, the
        committed incarnation marker, configured-key provenance) --
        this is the SEPARATE, durable, session-wide proof that an
        entire `reconcile()` pass was genuinely clean across ALL of
        those, not just per-tenant. Called by the TRUSTED RUNNER alone,
        as the LAST step of a clean pass -- never reachable through any
        HTTP route, so "an operator calling the finalize endpoint with
        a matching ID alone cannot establish completion."

        Plain overwrite on every call (never merged), mirroring
        `acknowledge_restore_tenant_progress`'s own "completion is a
        current fact, not an accumulating one" discipline. Verifies
        `candidate_incarnation_id` against this session's own recorded
        value and fails closed on a mismatch, same as that method.
        `finalize_restore` requires this record to match the candidate
        incarnation and the epoch locked at finalize time;
        `promote_restore` rechecks the identical binding again under
        its own lock ("promotion must recheck the same binding").

        Deliberately NOT an operator command -- no `operator_fingerprint`,
        no `authority_operation` ledger entry, identical rationale to
        `acknowledge_restore_tenant_progress`."""
        ...

    async def acknowledge_log_retirement_applied(self, tenant_id: str, command_id: str) -> None:
        """ADR-025 Phase 3 Slice A, independent review (2026-11-24,
        finding 2): called by `storage.postgres.backend.
        PostgresTelemetryStore.apply_log_retirements` immediately after
        its own local, telemetry-side apply durably commits (or is
        confirmed to have already committed, on an idempotent replay) --
        records that this tenant's retirement journal is reconciled
        THROUGH the applied command's own revision range, so a later
        `reopen` can require full reconciliation before resuming
        `SERVING`. Monotonic only (never regresses a tenant's recorded
        `applied_through_revision` backwards); a no-op if `command_id`
        does not correspond to a `DECISION_DURABLE` `LOG_RETIREMENT`
        journal entry (nothing to reconcile).

        Deliberately NOT an operator command: no `operator_fingerprint`,
        no `authority_operation` ledger entry. This records an internal
        system fact about what has actually been durably applied, not a
        decision an operator directs -- the operator-directed decision
        already happened at `retire_log_records` time."""
        ...
