"""SQLAlchemy Core table definitions for the LogLifecycleAuthority's own,
independently administered control database (ADR-025 Phase 1, OBS-17) --
a *different* PostgreSQL deployment from `storage/postgres/tables.py`'s
telemetry database, on purpose: "outside every telemetry/content database
snapshot, restore script, migration rollback and application backup
credential" (`factlama-architecture/factlama-observability/docs/
log-lifecycle-control.md`).

Only `deployment_state`, `tenant_state` and `authority_operation` carry
real command logic in Phase 1 (this module); the other three
(`retirement_event`, `tenant_retirement_event`, `retirement_key_fingerprint`)
exist now so Phase 2/3 extend an already-live schema instead of guessing
one under deadline. Core (`Table`/`select`/`insert`), never the ORM/
session layer -- mirrors `storage/postgres/tables.py`'s own rationale.
"""

from sqlalchemy import (
    BigInteger,
    Boolean,
    Column,
    DateTime,
    Index,
    Integer,
    MetaData,
    String,
    Table,
)
from sqlalchemy.dialects.postgresql import JSONB

metadata = MetaData()

deployment_state = Table(
    "deployment_state",
    metadata,
    # One row per deployment. Its own SELECT...FOR UPDATE lock is the
    # serialization point for every fencing/reopen command -- "only the
    # authority issues a new generation."
    Column("deployment_id", String(128), primary_key=True),
    Column("generation", Integer, nullable=False, server_default="1"),
    Column("authority_revision", BigInteger, nullable=False, server_default="0"),
    Column("database_incarnation_id", String(128), nullable=False),
    # SERVING | FENCING | FENCED | RECONCILING. Only authority commands
    # (lifecycle.postgres.backend) ever write this column -- "Application
    # environment variables cannot set SERVING." Independent review
    # finding 2: a new row defaults to FENCED, never SERVING -- a fresh
    # deployment registers with no verification/authorization of any
    # kind, so it must never land directly in a trusted-serving state;
    # reaching SERVING always requires a verified `reopen`, even the
    # very first time.
    Column("state", String(32), nullable=False, server_default="FENCED"),
    Column("updated_at", DateTime(timezone=True), nullable=False),
)

tenant_state = Table(
    "tenant_state",
    metadata,
    # Independent review finding 3: row ABSENCE must mean "never
    # enrolled, deny" -- the first version treated absence as "not
    # retired, therefore admitted," which is backwards: the design
    # requires explicit enrollment, never inferred from the mere absence
    # of a retirement record. `state` is now a real two-value lifecycle,
    # ENROLLED | RETIRED, not merely "present = retired." RETIRED is
    # still terminal -- "retired IDs can never be reused or reactivated,"
    # enforced by rejecting any transition back to ENROLLED.
    Column("tenant_id", String(128), primary_key=True),
    Column("state", String(32), nullable=False),
    Column("command_id", String(128), nullable=False),
    Column("authority_revision", BigInteger, nullable=False),
    Column("operator_fingerprint", String(256), nullable=False),
    Column("decided_at", DateTime(timezone=True), nullable=False),
)

# Phase 1's own idempotency/audit ledger. Every fencing/reopen/
# admission-retire command -- deployment- or tenant-scoped -- lands
# exactly one row here, keyed on (scope_type, scope_id, command_id): "a
# retried command returns its existing decision; conflicting command
# reuse is rejected."
authority_operation = Table(
    "authority_operation",
    metadata,
    Column("scope_type", String(16), primary_key=True),  # DEPLOYMENT | TENANT
    Column("scope_id", String(128), primary_key=True),
    Column("command_id", String(128), primary_key=True),
    # Internal operation vocabulary -- deliberately NOT
    # log_lifecycle_receipt.schema.json's public DELETE|EXPIRE|RESTORE|
    # OFFBOARD enum, which has no fencing value and isn't meant to:
    # FENCE_BEGIN | FENCE_CONFIRM | REOPEN | TENANT_ENROLL |
    # TENANT_RETIRE_ADMISSION.
    Column("operation", String(32), nullable=False),
    # Internal state vocabulary, a strict subset of the public receipt's
    # ACCEPTED|DECISION_DURABLE|BLOCKED -- LIVE_PURGED never applies to a
    # Phase 1 command, since none of them delete application data.
    Column("state", String(32), nullable=False),
    Column("error_code", String(64), nullable=True),
    Column("operator_fingerprint", String(256), nullable=False),
    # Independent review finding 4: idempotent replay previously compared
    # only `operation`, so resubmitting a `command_id` with DIFFERENT
    # parameters (different evidence, a different expected generation)
    # silently returned the FIRST decision instead of flagging the
    # mismatch. The exact canonical parameters of the first submission
    # are now stored here and compared on every replay --
    # `lifecycle/postgres/backend.py::_check_replay`.
    Column("request_params_json", JSONB, nullable=False, server_default="{}"),
    Column("evidence_ids_json", JSONB, nullable=False, server_default="[]"),
    # The resulting deployment generation at decision time (DEPLOYMENT
    # scope only; null for TENANT scope). Stored, not re-derived from the
    # current deployment_state row, so an idempotent replay of an old
    # `reopen` command still reports the generation IT produced even if a
    # later command has since advanced the deployment further --
    # "retries return the existing decision," not the current one.
    Column("generation", Integer, nullable=True),
    Column("authority_revision", BigInteger, nullable=True),
    Column("created_at", DateTime(timezone=True), nullable=False),
    Column("decided_at", DateTime(timezone=True), nullable=True),
    Index("ix_authority_operation_scope_created", "scope_type", "scope_id", "created_at"),
)

# Phase 2/3 writer, Phase 1 schema-only: per-tenant contiguous revision
# journal of individual record retirements. No command in this phase
# inserts here. `retirement_hmac`'s format (^[0-9a-f]{64}$) mirrors
# contracts/schemas/log_lifecycle_event.schema.json exactly so a future
# emitted event is a direct projection of this row, never a re-derivation.
retirement_event = Table(
    "retirement_event",
    metadata,
    Column("tenant_id", String(128), primary_key=True),
    Column("revision", BigInteger, primary_key=True),
    Column("command_id", String(128), nullable=False),
    Column("project_id", String(128), nullable=False),
    Column("application_id", String(128), nullable=False),
    Column("log_id", String(128), nullable=False),
    Column("retirement_key_id", String(128), nullable=False),
    Column("retirement_hmac", String(64), nullable=False),
    Column("reason", String(16), nullable=False),  # DELETE | EXPIRE
    # Independent review (2026-11-27, round 6, findings 1/2): the journal
    # must carry WHAT THIS RETIREMENT AUTHORIZES, not only which identity
    # it names. Restore replay reads this to decide whether legacy
    # compatibility matching is permitted for an entry whose original
    # record may be absent from the backup entirely -- without it, a
    # genuine pre-rollout deletion could not find the modern duplicate it
    # covers, and tombstoned nothing.
    #
    # "EXACT" | "COMPATIBILITY" (mirrors storage.logs.RetirementMatchRule
    # as a plain string -- this control plane must not import the
    # telemetry layer). COMPATIBILITY backfills every pre-existing row
    # (migration 0008): an entry journaled before this column existed
    # came from a build that only ever computed the single pre-rollout
    # identity shape. New entries default to the NARROW rule.
    Column("match_rule", String(32), nullable=False, server_default="EXACT"),
    # `docs/ADR025_RETIREMENT_MANIFEST_MODEL.md` Definition C: WHO created
    # this obligation, because that decides what discharges it.
    #
    # "OPERATOR" -- discharged by live apply acknowledging the command.
    # "RESTORE_RUNNER" -- journaled by the reconciliation runner during a
    # restore, from the candidate's own expired content. The live
    # database is not where it applies and can never acknowledge it, so
    # it is discharged at journal time by the fenced attempt that created
    # it.
    #
    # Consolidated findings 3 and 4 are the two halves of having inferred
    # this from `reason` instead: exempting every EXPIRE let an OPERATOR
    # expiry that live apply had REJECTED expire an unexpired candidate
    # row, while requiring live acknowledgement for the runner's own
    # expiry left a promoted database permanently unable to reopen.
    Column("origin", String(32), nullable=False, server_default="OPERATOR"),
    Column("decided_at", DateTime(timezone=True), nullable=False),
    Index("ix_retirement_event_tenant_command", "tenant_id", "command_id"),
)

# Phase 3 writer, Phase 1 schema-only: the permanent terminal tenant
# offboarding decision -- distinct from tenant_state's admission-only
# flag above. This is the irreversible, audit-retained record Phase 3's
# offboarding workflow journals once and never rolls back.
#
# Independent review (2026-11-26, Slice C finding 1): "an empty
# database from another deployment acknowledged the purge while the
# source still contained the tenant's log" -- a purge must be bound to
# the EXACT physical database (and fencing cycle) the decision was
# actually made against, the same class of gap Slice B's own restore
# candidate-identity review already found and fixed. `deployment_id`/
# `database_incarnation_id`/`fenced_generation` are captured once, at
# `begin_tenant_offboarding` time, from that call's own locked
# `deployment_state` read -- never re-derived later, and never
# updated after this row is inserted. `database_incarnation_id` is
# purely an internal verification value (checked by
# `storage.postgres.backend.PostgresTelemetryStore.offboard_purge_tenant`
# before any deletion, and again by `acknowledge_tenant_offboarding_purge`
# before recording completion) -- it is never rendered on the public
# wire receipt (`contracts/schemas/log_lifecycle_receipt.schema.json`
# has no such field).
tenant_retirement_event = Table(
    "tenant_retirement_event",
    metadata,
    Column("tenant_id", String(128), primary_key=True),
    Column("command_id", String(128), nullable=False),
    Column("revision", BigInteger, nullable=False),
    Column("decision", String(32), nullable=False),  # terminal decision code
    Column("decided_at", DateTime(timezone=True), nullable=False),
    Column("deployment_id", String(128), nullable=False),
    Column("database_incarnation_id", String(128), nullable=False),
    Column("fenced_generation", Integer, nullable=False),
)

# Phase 3 Slice B increment 1 writer (`enroll_retirement_key`), Phase 1
# schema-only until now: immutable key-fingerprint registry ("immutable
# once registered" -- no update path is ever built here, only insert; a
# later mismatch against this row is a fail-closed reconciliation-blocking
# check, not this table's job). `registered_by_operator_id`/`command_id`
# added in Slice B so this table carries the same operator-audit trail
# every other authority command already does.
retirement_key_fingerprint = Table(
    "retirement_key_fingerprint",
    metadata,
    Column("key_id", String(128), primary_key=True),
    Column("sha256_fingerprint", String(64), nullable=False),
    Column("registered_by_operator_id", String(256), nullable=False),
    Column("command_id", String(128), nullable=False),
    Column("registered_at", DateTime(timezone=True), nullable=False),
)

# ADR-025 Phase 3 Slice A: the operator-attested evidence the real
# `AttestedEvidenceVerifier` checks `confirm_fenced`/`reopen` submissions
# against, replacing `AlwaysDenyEvidenceVerifier` in production
# (`lifecycle/authority/bootstrap.py`). `evidence_id` is server-assigned
# (CSPRNG, mirroring `log_id`'s own "never guessable" convention) --
# never an operator-supplied string, which would just be the bare
# permission-check Phase 1's own review already rejected (finding 2).
# `operation` is fixed at creation so a quiescence attestation can never
# later satisfy a readiness check, or vice versa.
fencing_evidence_attestation = Table(
    "fencing_evidence_attestation",
    metadata,
    Column("evidence_id", String(128), primary_key=True),
    Column("deployment_id", String(128), nullable=False),
    Column("operation", String(32), nullable=False),  # FENCE_CONFIRM | REOPEN
    Column("operator_fingerprint", String(256), nullable=False),
    # Independent review follow-up (2026-11-24, unresolved design note):
    # the accepted design's own content boundary excludes free-text
    # diagnostics -- replaces the original free-text `description`
    # column with a list of structured `{"assertion_code":...,
    # "evidence_reference":...}` objects
    # (`lifecycle.records.EvidenceAssertion`), each from a closed,
    # bounded vocabulary (`EvidenceAssertionCode`), each reference a
    # BOUNDED pointer to evidence living elsewhere, never free prose.
    Column("assertions_json", JSONB, nullable=False),
    # Independent review (2026-11-24, finding 3): a quiescence/readiness
    # attestation checked only deployment_id+operation, so a readiness
    # attestation issued once could silently authorize EVERY subsequent
    # fencing cycle forever -- an operator's "I confirmed this" from
    # generation N was being accepted for generation N+2, long after
    # reality had moved on. Fixed: the deployment's CURRENT
    # `generation`/`database_incarnation_id` are captured here at the
    # moment of attestation, and `AttestedEvidenceVerifier.verify()`
    # requires BOTH to still match the deployment's CURRENT state at
    # verification time -- an attestation only ever vouches for the
    # exact fencing cycle (and physical database) it was issued against.
    Column("generation", Integer, nullable=False),
    Column("database_incarnation_id", String(128), nullable=False),
    Column("attested_at", DateTime(timezone=True), nullable=False),
    Index("ix_fencing_evidence_attestation_deployment", "deployment_id"),
)

# ADR-025 Phase 3 Slice A writer: the per-tenant contiguous revision
# counter for `retirement_event` -- mirrors `storage/postgres/tables.py`'s
# own `log_ingestion_counters` exactly (one row per tenant,
# `SELECT ... FOR UPDATE` within the same transaction that appends
# journal rows and advances this counter, no separate sequence object).
log_retirement_journal_counters = Table(
    "log_retirement_journal_counters",
    metadata,
    Column("tenant_id", String(128), primary_key=True),
    Column("next_revision", BigInteger, nullable=False, server_default="1"),
)

# Independent review (2026-11-24, finding 2): a deployment could reopen
# into SERVING while a journaled `retirement_event` had never actually
# been applied to the telemetry database -- the destructive decision was
# durable here, but nothing ever confirmed the local, telemetry-side
# tombstone had actually landed before resuming traffic. One row per
# tenant that has ever had a retirement journaled; `apply_log_retirements`
# (`storage.postgres.backend`) advances this monotonically (never
# backwards: `GREATEST`) immediately after its own local apply commits,
# via the SAME authority connection it already holds to verify the
# journal exists in the first place. `reopen` requires every such
# tenant's `applied_through_revision` to have caught up to its own
# `log_retirement_journal_counters.next_revision - 1` before resuming.
# Global, not deployment-scoped: this authority has no tenant<->deployment
# mapping (`tenant_state` is deployment-agnostic by design), so this is a
# conservative, system-wide check -- a stated scope boundary matching
# this repo's practical one-deployment-per-authority reality, not a
# silently-assumed finer-grained one.
log_retirement_reconciliation = Table(
    "log_retirement_reconciliation",
    metadata,
    Column("tenant_id", String(128), primary_key=True),
    Column("applied_through_revision", BigInteger, nullable=False, server_default="0"),
)

# Independent review follow-up (2026-11-24, finding 1): `GREATEST`-only
# advancement let acknowledging a LATER command's revision range jump
# `applied_through_revision` past an EARLIER, still-unapplied command's
# own range -- reopen would then wrongly see "caught up" while the
# earlier command's records were never actually tombstoned locally.
# One row per (tenant, command) ever acknowledged -- `storage.postgres.
# backend.PostgresTelemetryStore.apply_log_retirements` inserts one here
# (idempotent) immediately after its own local apply commits, then
# `acknowledge_log_retirement_applied` recomputes `log_retirement_
# reconciliation.applied_through_revision` as the longest CONTIGUOUS
# prefix of consecutive completed command ranges starting at revision 1
# -- never the mere maximum of any acknowledged range. A gap (an
# unapplied command sitting between two applied ones) permanently caps
# the prefix at the gap until that specific command is also applied.
log_retirement_applied_commands = Table(
    "log_retirement_applied_commands",
    metadata,
    Column("tenant_id", String(128), primary_key=True),
    Column("command_id", String(128), primary_key=True),
    Column("start_revision", BigInteger, nullable=False),
    Column("end_revision", BigInteger, nullable=False),
    Column("acknowledged_at", DateTime(timezone=True), nullable=False),
    Index("ix_log_retirement_applied_commands_tenant_start", "tenant_id", "start_revision"),
)

# ADR-025 Phase 3 Slice B increment 1 (docs/ADR025_SLICE_B_PLAN.md,
# section 1): a single row (`epoch_marker='GLOBAL'`), ensured to exist
# via `ON CONFLICT DO NOTHING` before every `SELECT ... FOR UPDATE` --
# same discipline as every other counter table in this module, since a
# schema created via `metadata.create_all()` (every conformance test's
# fixture setup) never runs the seeding migration. Bumped by one inside
# the SAME transaction as every command that mutates retirement commands, tenant
# state, or key inventory (`retire_log_records`, `enroll_tenant`,
# `mark_tenant_retired`, `enroll_retirement_key`) -- exactly the three
# categories the plan names. `begin_restore` reads (never advances) this
# row to capture a session's anchor checkpoint. Deliberately NOT proof of
# export completeness by itself (the plan's own warning: "a maximum
# event ID alone is not completeness proof") -- contiguity/completeness
# proof is the authority history-export increment's job, not this
# counter's.
authority_change_epoch = Table(
    "authority_change_epoch",
    metadata,
    Column("epoch_marker", String(16), primary_key=True),
    Column("current_epoch", BigInteger, nullable=False, server_default="0"),
)

# ADR-025 Phase 3 Slice B increment 1 writer (`begin_restore`): one row
# per restore session, server-assigned `session_id` (CSPRNG, mirroring
# `log_id`/`evidence_id`'s own "never guessable" convention).
# `candidate_incarnation_id` is likewise server-minted here, never
# operator-supplied -- `begin_restore` returns it so an operator can tag
# the physical candidate database in a later, manual/CLI step (Slice B's
# own candidate-reconciliation increment, not this one). `state` moves
# ACTIVE -> FINALIZED (`finalize_restore`, increment 2) -> PROMOTED
# (`promote_restore`, same increment), or ACTIVE -> ABORTED (not yet
# implemented); mirrors `deployment_state.state`'s own reserved-value
# comment style. Only one ACTIVE session may exist per `deployment_id`
# at a time -- enforced in `lifecycle.postgres.backend.begin_restore`
# under the same `deployment_state` row lock used by every other
# fencing command. `finalized_at`/`finalized_epoch` are set once, by
# `finalize_restore`, and re-checked (never trusted stale) by
# `promote_restore` under the same lock.
restore_session = Table(
    "restore_session",
    metadata,
    Column("session_id", String(128), primary_key=True),
    Column("deployment_id", String(128), nullable=False),
    Column("candidate_incarnation_id", String(128), nullable=False, unique=True),
    Column("source_generation", Integer, nullable=False),
    Column("operator_id", String(256), nullable=False),
    Column("command_id", String(128), nullable=False),
    Column("state", String(32), nullable=False),  # ACTIVE | FINALIZED | PROMOTED | ABORTED
    Column("authority_checkpoint_epoch", BigInteger, nullable=False),
    Column("began_at", DateTime(timezone=True), nullable=False),
    Column("finalized_at", DateTime(timezone=True), nullable=True),
    Column("finalized_epoch", BigInteger, nullable=True),
    Index("ix_restore_session_deployment", "deployment_id"),
)

# The authority's own ledger of which tenants a given candidate
# incarnation has reconciled, used by the (not-yet-built) finalize step
# to verify completeness before promotion. Deliberately keyed by
# `session_id`, never by `tenant_id` alone, so this can never be
# confused with (or accidentally satisfy) `log_retirement_reconciliation`
# -- which proves application to the ORIGINAL database, not a candidate.
#
# Independent review follow-up (2026-11-25): `completed` and
# `verified_through_epoch` are written together, plainly overwritten on
# every acknowledgement -- never OR-merged or monotonic -- so a LATER
# pass that discovers a new block correctly clears a stale
# `completed=true` back to `false`. `candidate_incarnation_id` binds
# each row to the specific candidate database its `completed` value is
# about (checked against `restore_session.candidate_incarnation_id` in
# `lifecycle.postgres.backend.acknowledge_restore_tenant_progress`
# before writing). `applied_through_revision` alone stays
# GREATEST-monotonic -- replay progress and completion status are
# tracked independently, per the review's own instruction.
restore_tenant_progress = Table(
    "restore_tenant_progress",
    metadata,
    Column("session_id", String(128), primary_key=True),
    Column("tenant_id", String(128), primary_key=True),
    Column("applied_through_revision", BigInteger, nullable=False, server_default="0"),
    Column("completed", Boolean, nullable=False, server_default="false"),
    Column("candidate_incarnation_id", String(128), nullable=False),
    Column("verified_through_epoch", BigInteger, nullable=False, server_default="0"),
)

# Independent review follow-up (2026-11-25, High): per-tenant progress
# alone let finalization succeed after a pass the runner itself
# reported BLOCKED -- `finalize_restore` only ever walked tenants the
# AUTHORITY already knew about, blind to candidate-side-only facts
# (an unknown tenant inventoried on the candidate, policy/counter work,
# the committed incarnation marker, configured-key provenance) that
# never had anywhere durable to live. This table is that durable,
# session-wide completion proof: the TRUSTED RUNNER (never an operator,
# never reachable through any HTTP route -- "an operator calling the
# finalize endpoint with a matching ID alone cannot establish
# completion") publishes exactly one row per session, ONLY once an
# entire `reconcile()` pass is clean across every one of those checks.
# Plain overwrite on every acknowledgement (never merged) -- the same
# "completion is a current fact, not an accumulating one" discipline
# `restore_tenant_progress.completed` already uses. `finalize_restore`
# requires this record to match the candidate incarnation and the
# epoch locked at finalize time; `promote_restore` rechecks the
# identical binding again under its own lock.
restore_session_completion = Table(
    "restore_session_completion",
    metadata,
    Column("session_id", String(128), primary_key=True),
    Column("candidate_incarnation_id", String(128), nullable=False),
    Column("verified_through_epoch", BigInteger, nullable=False),
    Column("acknowledged_at", DateTime(timezone=True), nullable=False),
    # Independent review (2026-11-27, round 6, finding 4, High): which
    # ATTEMPT established this proof. Completion is only acceptable from
    # the attempt that is currently registered, so an older runner that
    # was still mid-pass when a newer attempt started cannot publish,
    # and finalization cannot reuse a receipt from a superseded attempt.
    Column("attempt_id", String(128), nullable=False),
)

# Round 6, finding 4: a reconciliation attempt is REGISTERED BEFORE the
# runner checks anything, and registering it atomically invalidates any
# previous completion. Cleanup-after-failure cannot cover the cases that
# matter -- a runner paused mid-check, or killed outright, leaves nothing
# behind to clean up -- so the attempt's existence, not its failure, is
# what withholds finalization.
#
# state: IN_PROGRESS | COMPLETE | FAILED.
restore_session_attempt = Table(
    "restore_session_attempt",
    metadata,
    Column("session_id", String(128), primary_key=True),
    Column("attempt_id", String(128), nullable=False),
    # Independent review (2026-11-28, round 8, finding 1, High): a
    # monotonically increasing, AUTHORITY-ISSUED ordering for this
    # session's attempts.
    #
    # `attempt_id` alone could not order two attempts, so a runner that
    # registered first but CLAIMED the candidate late overwrote a newer
    # runner's claim and regained write access -- after that newer
    # runner had already reconciled and the candidate had been promoted.
    # The stale runner then cleared a freshly ingested body's ciphertext.
    # Issued under this session's row lock, so the increment is
    # serialized with every other attempt operation.
    Column("attempt_seq", BigInteger, nullable=False, server_default="1"),
    Column("candidate_incarnation_id", String(128), nullable=False),
    Column("state", String(32), nullable=False),
    Column("started_at", DateTime(timezone=True), nullable=False),
    Column("updated_at", DateTime(timezone=True), nullable=False),
)
