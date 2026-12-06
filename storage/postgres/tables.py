"""SQLAlchemy Core table definitions for OBS-06's PostgreSQL storage
backend. Core (`Table`/`select`/`insert`), never the ORM/session layer --
mirrors `factlama-reliability/storage/postgres/tables.py`'s rationale: this
keeps `storage.backend`'s public signatures free of ORM sessions, and using
Core throughout removes the temptation to leak one. Only `storage/postgres/*`
may import this module (enforced by `pyproject.toml`'s import-linter
contracts); `storage/backend.py` knows nothing about these column names.

`spans`/`evaluation_links` (2026-10-24, ADR-021) store the normalized span
and evaluation-correlation state LOW_LEVEL_IMPLEMENTATION.md's table list
already named; building them earlier would have meant guessing a shape
ahead of the now-canonical `AITrace`/span contract, the same reason OBS-03
originally deferred the model.
"""

from sqlalchemy import (
    BigInteger,
    Boolean,
    Column,
    DateTime,
    Index,
    Integer,
    LargeBinary,
    MetaData,
    String,
    Table,
)
from sqlalchemy.dialects.postgresql import JSONB

from storage.logs import RetirementIdentityRepresentation, RetirementMatchRule

metadata = MetaData()

reliability_events = Table(
    "reliability_events",
    metadata,
    # contracts/v0.1: "Event identity is stable across retries, and
    # consumers deduplicate on (tenant_id,event_id)." The primary key alone
    # gives `record_reliability_event` its idempotent-replay guarantee.
    Column("tenant_id", String(128), primary_key=True),
    Column("event_id", String(128), primary_key=True),
    Column("evaluation_id", String(128), nullable=False),
    Column("project_id", String(128), nullable=True),
    Column("application_id", String(128), nullable=True),
    Column("application_context_version", String(128), nullable=True),
    Column("judge_summary_json", JSONB(none_as_null=True), nullable=True),
    Column("interaction_id", String(128), nullable=True),
    Column("trace_id", String(128), nullable=True),
    Column("span_id", String(128), nullable=True),
    Column("occurred_at", DateTime(timezone=True), nullable=False),
    Column("status", String(32), nullable=False),
    Column("verdict", String(32), nullable=False),
    Column("scores_json", JSONB, nullable=False),
    Column("evaluator_version", String(64), nullable=False),
    Column("calibration_class", String(128), nullable=False),
    Column("calibration_classes_json", JSONB, nullable=True),
    Column("qualification_status", String(32), nullable=False),
    Column("usage_summary_json", JSONB, nullable=False),
    # ADR-022: NULL means this event carried no claim projection at all --
    # read downstream as "claim data unavailable", which is a different
    # state from 0 ("the evaluation genuinely had no claims"). Nullable is
    # load-bearing here, not laziness: collapsing the two would report a
    # clean reliability picture for producers that simply do not publish
    # claims, the false-metric outcome ADR-022 rejects by name.
    Column("claim_total_count", Integer, nullable=True),
    Column("received_at", DateTime(timezone=True), nullable=False),
    # storage-query.md: "Indexes include tenant and time before
    # high-cardinality IDs" -- supports a future evaluation-detail lookup
    # (OBS-07) without a full tenant scan.
    Index("ix_reliability_events_evaluation", "tenant_id", "evaluation_id"),
    # Retention's own cutoff (storage/postgres/backend.py::delete_reliability_events)
    # is receipt-time by nature ("how long have we stored this"), not
    # event-time; kept for that query, even though the listing/aggregate
    # routes below moved off it.
    Index("ix_reliability_events_tenant_received", "tenant_id", "received_at"),
    # OBS-07's listing/aggregate routes filter and keyset-paginate by
    # (tenant_id, occurred_at) -- event time, corrected 2026-10-24 per
    # ADR-021 from the original (tenant_id, received_at) above. Without
    # this, every bounded-time-window query would be a full per-tenant
    # scan.
    Index("ix_reliability_events_tenant_occurred", "tenant_id", "occurred_at"),
)

spans = Table(
    "spans",
    metadata,
    # ADR-021: (tenant_id, trace_id, span_id) is span identity.
    Column("tenant_id", String(128), primary_key=True),
    Column("trace_id", String(32), primary_key=True),
    Column("span_id", String(16), primary_key=True),
    Column("parent_span_id", String(16), nullable=True),
    Column("project_id", String(128), nullable=True),
    Column("application_id", String(128), nullable=True),
    Column("operation_type", String(32), nullable=False),
    Column("started_at", DateTime(timezone=True), nullable=False),
    Column("ended_at", DateTime(timezone=True), nullable=False),
    Column("status", String(16), nullable=False),
    Column("interaction_id", String(128), nullable=True),
    Column("evaluation_id", String(128), nullable=True),
    Column("provider_id", String(128), nullable=True),
    Column("model_id", String(128), nullable=True),
    Column("model_version", String(128), nullable=True),
    Column("usage_json", JSONB, nullable=False),
    # Phase 4 (ADR-025 discovery): typed, indexable fields mirroring
    # `normalized_logs`' own `service_namespace`/`service_name`/
    # `environment` columns exactly -- unlike those, these are NEW on
    # spans (previously only ever reachable, unindexed, inside
    # `resource_attributes_json`). `NULL` means "never observed on this
    # span" -- the discovery query surfaces that as the literal "Unknown"
    # value, never a silent drop.
    Column("service_namespace", String(256), nullable=True),
    Column("service_name", String(256), nullable=True),
    Column("environment", String(256), nullable=True),
    Column("resource_attributes_json", JSONB, nullable=False),
    Column("extension_attributes_json", JSONB, nullable=False),
    Column("mapping_version", String(64), nullable=False),
    Column("semconv_version", String(32), nullable=False),
    Column("schema_version", String(16), nullable=False),
    # ADR-021: "Duplicate detection compares canonical normalized content."
    # A SHA-256 hex digest of every persisted semantic field (never receipt
    # time/processing counters/link state) lets an exact replay be detected
    # as a cheap equality check instead of re-comparing every field on
    # every insert attempt.
    Column("content_hash", String(64), nullable=False),
    Column("received_at", DateTime(timezone=True), nullable=False),
    Index("ix_spans_tenant_trace", "tenant_id", "trace_id"),
    Index("ix_spans_tenant_evaluation", "tenant_id", "evaluation_id"),
    # G6_FINAL_REVIEW_2026-10-24.md: interaction-only correlation needs to
    # find every span sharing one (tenant_id, interaction_id) to decide
    # whether exactly one distinct trace_id is scope-compatible.
    Index("ix_spans_tenant_interaction", "tenant_id", "interaction_id"),
    # Phase 4: the discovery selector's own scope-intersected DISTINCT
    # query (service_name, environment) -- never a post-hoc filter.
    Index("ix_spans_tenant_service_environment", "tenant_id", "service_name", "environment"),
)

evaluation_links = Table(
    "evaluation_links",
    metadata,
    # One link row per evaluation_id this process has any awareness of,
    # from either arrival order (ADR-021: "Persist first-receipt time and
    # absolute deadline for each unmatched evaluation event and each span
    # with explicit evaluation intent").
    Column("tenant_id", String(128), primary_key=True),
    Column("evaluation_id", String(128), primary_key=True),
    Column("project_id", String(128), nullable=True),
    Column("application_id", String(128), nullable=True),
    Column("trace_id", String(32), nullable=True),
    Column("span_id", String(16), nullable=True),
    # ADR-021: "Interaction-only matches remain pending when ambiguous;
    # do not guess a trace." Fixed forever at whatever the first toucher
    # supplied (`touch_link`'s same "scope fixed at first touch" rule),
    # so a link resolved via this interaction_id to one trace_id does not
    # silently re-resolve to a different trace later.
    Column("interaction_id", String(128), nullable=True),
    Column("state", String(32), nullable=False),
    Column("first_received_at", DateTime(timezone=True), nullable=False),
    Column("expires_at", DateTime(timezone=True), nullable=True),
    Column("event_received", Boolean, nullable=False, server_default="false"),
    Column("span_received", Boolean, nullable=False, server_default="false"),
    Index("ix_evaluation_links_tenant_trace", "tenant_id", "trace_id"),
    Index("ix_evaluation_links_tenant_interaction", "tenant_id", "interaction_id"),
)

retired_evaluations = Table(
    "retired_evaluations",
    metadata,
    # F1 (review-evidence/g6-coverage-fix-review-2026-10-25): a bounded
    # *deletion* floor on the full `evaluation_links` row (above) is not
    # itself a replay admission boundary -- once that row is actually
    # gone, nothing stopped a replay of the same identity from creating
    # a brand-new PENDING link and completing normally, reviving a
    # correlation ADR-021 requires to stay permanently expired. This is
    # the "durable mechanism to reject retired identities" the review
    # names as the alternative to retaining the full marker forever: a
    # minimal (tenant_id, evaluation_id, retired_at) tombstone, written
    # the moment `delete_reliability_events` is about to remove a
    # RECONCILIATION_EXPIRED marker, and never deleted itself -- its
    # footprint (one identity pair plus a timestamp, no trace/span/scope
    # content) is negligible compared to the full row it replaces, so
    # retaining it permanently does not reopen the storage-growth problem
    # bounding the full marker's own retention was meant to solve.
    Column("tenant_id", String(128), primary_key=True),
    Column("evaluation_id", String(128), primary_key=True),
    Column("retired_at", DateTime(timezone=True), nullable=False),
)


evaluation_claims = Table(
    "evaluation_claims",
    metadata,
    # ADR-022: claim identity is (tenant, evaluation, claim) -- "a stable
    # claim identifier scoped to the evaluation". The primary key is what
    # makes a replayed event idempotent; `record_reliability_event`
    # compares an already-stored row's own status/rationale before
    # accepting, so a *conflicting* second assertion for this identity is
    # rejected rather than silently overwriting the first.
    #
    # Deliberately its own table rather than a JSONB blob on
    # `reliability_events`: the claim counts are aggregated across many
    # evaluations in one window (the Reliability view), and tenant/project
    # scoping has to be a real indexed predicate, not a JSON traversal.
    Column("tenant_id", String(128), primary_key=True),
    Column("evaluation_id", String(128), primary_key=True),
    Column("claim_id", String(128), primary_key=True),
    # Copied from the owning event so a scoped aggregate never has to join
    # back to `reliability_events` -- the same denormalization
    # `evaluation_links` already makes, and for the same reason: scope must
    # be filterable in SQL. Nullable exactly as the event's own are.
    Column("project_id", String(128), nullable=True),
    Column("application_id", String(128), nullable=True),
    Column("status", String(32), nullable=False),
    Column("rationale_code", String(64), nullable=True),
    Column("received_at", DateTime(timezone=True), nullable=False),
    # The Reliability view aggregates every claim for a tenant (optionally
    # narrowed by project/application) in one window.
    Index("ix_evaluation_claims_tenant_received", "tenant_id", "received_at"),
)


# --- ADR-025 Phase 2: log ingestion, scope mapping, storage, retirement
# controls ----------------------------------------------------------------
# All telemetry-local (this database, not the LogLifecycleAuthority's own
# separate database) -- confirmed via explicit project-owner direction:
# log_retired_identities/log_retirement_key_fingerprints are a fast, local
# check with no cross-database call on the hot ingestion path. The
# authority's own retirement_event/retirement_key_fingerprint tables
# (schema-only, lifecycle/postgres/tables.py) remain Phase 3's concern.

normalized_logs = Table(
    "normalized_logs",
    metadata,
    # ADR-025: log_id is a server-assigned random OpaqueId (never
    # content-derived) -- the sole identity, unlike spans' own
    # (tenant_id, trace_id, span_id) composite.
    Column("log_id", String(128), primary_key=True),
    Column("schema_version", String(16), nullable=False),
    Column("mapping_version", String(128), nullable=False),
    Column("semconv_version", String(128), nullable=False),
    Column("scope_mapping_version", String(128), nullable=False),
    # Independent review rounds 4-5 (ADR-025): the permanent, server-keyed
    # retirement identity -- required, never nullable, on every row.
    Column("retirement_hmac", String(128), nullable=False),
    Column("retirement_key_id", String(128), nullable=False),
    Column("tenant_id", String(128), nullable=False),
    # Required (unlike spans' own optional project_id/application_id):
    # ADR-025 Section 2 resolves and authorizes scope at ingestion time
    # and fails the record closed on any ambiguous/conflicting mapping
    # before it is ever persisted.
    Column("project_id", String(128), nullable=False),
    Column("application_id", String(128), nullable=False),
    Column("observed_time", DateTime(timezone=True), nullable=False),
    Column("event_time", DateTime(timezone=True), nullable=True),
    Column("effective_event_time", DateTime(timezone=True), nullable=False),
    Column("effective_event_time_source", String(32), nullable=False),
    Column("service_namespace", String(256), nullable=True),
    Column("service_name", String(256), nullable=True),
    Column("environment", String(256), nullable=True),
    Column("trace_id", String(32), nullable=True),
    Column("span_id", String(16), nullable=True),
    Column("severity", String(16), nullable=True),
    Column("capture_mode", String(32), nullable=False),
    Column("body_status", String(32), nullable=False),
    # The per-tenant commit-safe ingestion watermark's own assigned value
    # (storage/postgres/backend.py::allocate_log_ingestion_seq) -- a pure
    # ordering/pagination key, never a security boundary.
    Column("ingestion_seq", BigInteger, nullable=False),
    Column("received_at", DateTime(timezone=True), nullable=False),
    Index("ix_normalized_logs_tenant_seq", "tenant_id", "ingestion_seq"),
    Index("ix_normalized_logs_tenant_effective_event_time", "tenant_id", "effective_event_time"),
)

log_content = Table(
    "log_content",
    metadata,
    # No DB-level FK to normalized_logs.log_id -- same "metadata/content
    # split, no shared deployment/key/retention coupling" reasoning
    # ADR-025 Section 4 states explicitly, mirroring InteractionSnapshot's
    # own content/metadata split.
    Column("log_id", String(128), primary_key=True),
    Column("schema_version", String(16), nullable=False),
    Column("tenant_id", String(128), nullable=False),
    Column("project_id", String(128), nullable=False),
    Column("application_id", String(128), nullable=False),
    Column("capture_mode", String(32), nullable=False),
    Column("captured_at", DateTime(timezone=True), nullable=False),
    Column("body_status", String(32), nullable=False),
    # Deferred-encryption columns, mirroring InteractionSnapshot's own
    # column shape -- all NULL in this phase: no cipher is wired, and
    # under the current REDACTED ceiling body_status can never resolve to
    # PRESENT, so no real content ever reaches these.
    Column("key_id", String(128), nullable=True),
    Column("payload_version", String(32), nullable=True),
    Column("nonce", LargeBinary, nullable=True),
    Column("ciphertext", LargeBinary, nullable=True),
    Column("expires_at", DateTime(timezone=True), nullable=True),
    Index("ix_log_content_expiry", "expires_at"),
)

log_batch_ingestion_digests = Table(
    "log_batch_ingestion_digests",
    metadata,
    # docs/collector.md: "a digest of the raw OTLP request bytes" --
    # transport-retry convenience only, 24-hour-bounded, never a security
    # boundary (resurrection prevention is retirement_hmac's job, a
    # wholly separate, permanent mechanism below).
    Column("tenant_id", String(128), primary_key=True),
    Column("digest", String(64), primary_key=True),
    Column("first_seen_at", DateTime(timezone=True), nullable=False),
    Column("expires_at", DateTime(timezone=True), nullable=False),
    # Independent review round 5: a replay must report the ORIGINAL
    # outcome verbatim, never a freshly recomputed one -- captured once,
    # atomically, with the digest reservation itself.
    Column("original_accepted_count", Integer, nullable=False),
    Column("original_unsupported_body_count", Integer, nullable=False),
    Column("original_rejected_json", JSONB, nullable=False),
    Index("ix_log_batch_digests_expiry", "expires_at"),
)

log_retired_identities = Table(
    "log_retired_identities",
    metadata,
    # docs/storage-query.md: "a separate, permanent mechanism ... no
    # expiry." Scoped to (tenant, project, application) -- independent
    # review round 5: one application's deletion must never reject a
    # different, unrelated application's future content.
    Column("tenant_id", String(128), primary_key=True),
    Column("project_id", String(128), primary_key=True),
    Column("application_id", String(128), primary_key=True),
    Column("key_id", String(128), primary_key=True),
    Column("retirement_hmac", String(128), primary_key=True),
    Column("retired_at", DateTime(timezone=True), nullable=False),
    # Independent review (2026-11-27, round 6, finding 1, High): a guard
    # must carry WHY it may be matched. Without it, ingestion tested a
    # new record's compatibility hmac against guards of unknown
    # provenance -- and a modern bodyless record's own identity is
    # shaped exactly like a structured record's compatibility alias, so
    # its EXACT guard rejected unrelated structured records as
    # CONTENT_RETIRED. "The HMAC alone cannot tell you whether a guard
    # came from a modern bodyless record or a legacy retirement."
    #
    # COMPATIBILITY is the correct backfill for every pre-existing row
    # (migration 0015): a guard written before this column existed came
    # from a build that only ever computed the single pre-rollout
    # identity shape, which is exactly a compatibility retirement. New
    # guards default to EXACT -- the narrow rule -- so nothing gains
    # compatibility matching by omission.
    Column(
        "match_rule",
        String(32),
        nullable=False,
        server_default=RetirementMatchRule.EXACT.value,
    ),
)

# ADR-025 Phase 4 item 3 (read side), Section 5: "Content reads and
# searches use durable fail-closed access auditing. Audit authorized
# query execution, including zero-match searches, without storing body
# text, search text, raw credentials or body-derived hashes. Record
# scope, actor fingerprint, request ID, operation, timestamp and bounded
# outcome."
#
# What is deliberately NOT here, because ADR-025 names each one as
# something this table must never contain:
#  - no body text, and no ciphertext/nonce/key_id copy;
#  - no search text, and no hash OF search text (a keyed or unkeyed
#    digest of a short literal is a recoverable representation of it);
#  - no raw credential -- `actor_fingerprint` is a digest of the
#    presented API key, never the key;
#  - no body-derived hash of any kind, so this table can never become a
#    second retained representation of a message.
#
# `outcome` is a CLOSED vocabulary (storage.log_content_read.
# LogContentReadOutcome), not free text -- the same bounded-diagnostics
# rule every other rejection enum in this repo follows, and the reason
# an out-of-scope read and a genuinely absent record share one
# `NOT_FOUND` outcome: the scope predicate is part of the query, so the
# two are indistinguishable here by construction rather than by
# redaction after the fact.
#
# ADR-025 Section 5: "Do not label a successful server release as a
# human view" -- the released outcome is RELEASED, never "VIEWED".
#
# Audit retention is defined INDEPENDENTLY of body retention (Section
# 5), so this table has no `expires_at` and is never touched by content
# expiry; `retention_cutoff_at` carries its own deletion deadline.
log_content_access_audit = Table(
    "log_content_access_audit",
    metadata,
    Column("audit_id", String(128), primary_key=True),
    Column("tenant_id", String(128), nullable=False),
    # The scope the read was AUTHORIZED under, which is what an auditor
    # needs; nullable exactly like the credential's own narrowing scopes.
    Column("project_id", String(128), nullable=True),
    Column("application_id", String(128), nullable=True),
    Column("actor_fingerprint", String(128), nullable=False),
    Column("request_id", String(128), nullable=True),
    Column("operation", String(32), nullable=False),
    # `log_id` is the single-record read's own subject; `released_log_ids`
    # (migration 0020) is a SEARCH's own bounded released set. Exactly one
    # of the two is populated per row, by operation -- enforced by the
    # writer and by `log_content_access_audit.schema.json`'s own `allOf`,
    # which a column-level constraint cannot express as an "iff".
    Column("log_id", String(128), nullable=True),
    # JSONB so the EMPTY LIST survives as a real value: `[]` is a search
    # that released nothing (zero matches, a budget-exhausted page with no
    # match yet, or a denial) and is itself an audited outcome ADR-025
    # Section 5 names explicitly, while NULL means "not a search at all".
    # A delimited string could not carry that distinction, and has no
    # escaping rule for an OpaqueId that contains the delimiter.
    #
    # `none_as_null=True` is load-bearing, not a style choice: SQLAlchemy's
    # JSON types persist Python `None` as the JSON scalar `null` by
    # default, which is a PRESENT value. Without this, a READ_CONTENT row
    # would store JSON `null` rather than SQL NULL -- so `released_log_ids
    # IS NOT NULL` (migration 0020's own downgrade guard) would be true
    # for every single-record read, and the "no released-id list at all"
    # state the contract reserves for a read would not be representable.
    Column("released_log_ids", JSONB(none_as_null=True), nullable=True),
    Column("outcome", String(48), nullable=False),
    Column("occurred_at", DateTime(timezone=True), nullable=False),
    Column("retention_cutoff_at", DateTime(timezone=True), nullable=False),
    Index("ix_log_content_access_audit_tenant_time", "tenant_id", "occurred_at"),
    Index("ix_log_content_access_audit_retention", "retention_cutoff_at"),
)

log_retirement_key_fingerprints = Table(
    "log_retirement_key_fingerprints",
    metadata,
    # collector.processing.log_retirement_identity.check_key_completeness's
    # own fail-closed startup gate reads/writes this table -- telemetry-
    # local, checked against this same database's own
    # log_retired_identities/log_retirement_identity_aliases, never the
    # LogLifecycleAuthority's.
    Column("key_id", String(128), primary_key=True),
    Column("fingerprint", String(64), nullable=False),
    Column("first_seen_at", DateTime(timezone=True), nullable=False),
)

log_retirement_identity_aliases = Table(
    "log_retirement_identity_aliases",
    metadata,
    # Independent review (2026-11-23): `NormalizedLog` stores only the
    # ACTIVE key's own retirement_hmac/retirement_key_id -- but the
    # accepted lifecycle design requires that a FUTURE deletion (Phase 3)
    # be able to retire this record's identity under every key it was
    # ever computed under, not just the one active at ingestion time.
    # Since the raw body is withheld under the current REDACTED ceiling,
    # Phase 3 cannot RECOMPUTE those other keys' hmacs later from stored
    # data -- they must be persisted now, while the semantic fields are
    # still in memory at ingestion time. One row per (log_id, key_id)
    # for every key `retirement_check_hmacs` was computed under
    # (including the active one, for a uniform, no-special-case read
    # path).
    #
    # Independent review (2026-11-27, finding 1, High): `retirement_hmac`
    # is part of the primary key (migration 0013). ADR-025 Phase 4 item
    # 2's structured capture profile gives one record TWO identity
    # representations under the same key -- its envelope-derived identity
    # and the pre-item-2 representation -- and BOTH must persist, because
    # deletion resolves stored aliases. Under the previous
    # (log_id, key_id) key the insert's own ON CONFLICT DO NOTHING
    # silently dropped the second one, so deleting a record ingested
    # before item 2 left its newly-captured duplicate's ciphertext live.
    Column("log_id", String(128), primary_key=True),
    Column("key_id", String(128), primary_key=True),
    Column("tenant_id", String(128), nullable=False),
    Column("project_id", String(128), nullable=False),
    Column("retirement_hmac", String(128), primary_key=True),
    Column("application_id", String(128), nullable=False),
    # Independent review (2026-11-27, round 4, finding 1, High):
    # migration 0013 made it possible to store both representations, and
    # storing them UNLABELED then made them interchangeable -- so
    # deleting one modern record retired every other record sharing the
    # imprecise pre-item-2 shape, and installed a guard that blocked
    # their future ingestion as CONTENT_RETIRED. The label is what makes
    # the pre-item-2 shape MATCH-ONLY; see
    # `storage.logs.RetirementIdentityRepresentation` for the full rule
    # and `_resolve_alias_closure` for its enforcement. `CURRENT` is the
    # correct backfill for every pre-0014 row: before item 2 the only
    # alias a record ever had was its own full identity.
    Column(
        "representation",
        String(32),
        nullable=False,
        server_default=RetirementIdentityRepresentation.CURRENT.value,
    ),
    # check_key_completeness's own required_key_ids computation must
    # also union over every key_id referenced here -- a key only ever
    # used for a live record's ALIAS (never yet the active key for any
    # row) is just as "required" as one referenced by normalized_logs
    # or log_retired_identities: removing it would silently disable
    # resurrection prevention for that alias forever.
    Index("ix_log_retirement_identity_aliases_key_id", "key_id"),
)

log_ingestion_counters = Table(
    "log_ingestion_counters",
    metadata,
    # The per-tenant commit-safe ingestion watermark
    # (contracts/ingestion_watermark_reference.py's accepted design,
    # round 7): exactly one counter row per tenant, no sequence object,
    # no reservation ledger. SELECT ... FOR UPDATE on this row is what
    # serializes concurrent same-tenant ingestion commits; a different
    # tenant's row is never blocked by it.
    Column("tenant_id", String(128), primary_key=True),
    Column("committed_through_seq", BigInteger, nullable=False, server_default="0"),
)

# ADR-025 Phase 3 Slice A: idempotency ledger for
# `apply_log_retirements` -- this step assumes the authority's own
# `retire_log_records` already succeeded durably (log-lifecycle-
# control.md: "publish ... before deleting any local copy") and never
# calls out to the authority itself; a replayed `command_id` must be a
# pure no-op here, never re-touching `log_retired_identities`/
# `normalized_logs` a second time.
log_retirement_command_ledger = Table(
    "log_retirement_command_ledger",
    metadata,
    Column("tenant_id", String(128), primary_key=True),
    Column("command_id", String(128), primary_key=True),
    Column("applied_at", DateTime(timezone=True), nullable=False),
)

# Independent review (2026-11-24, finding 6): "the implementation also
# lacks the promised log-ID tombstone." Distinct from `log_retired_identities`
# (keyed by the content-derived `(project_id, application_id, key_id,
# retirement_hmac)` identity, for resurrection prevention on re-ingestion)
# -- this is a durable, log_id-keyed record that THIS SPECIFIC record was
# retired, for a cheap direct "was this exact log_id retired" lookup
# without recomputing any HMAC, and as the first concrete piece of the
# log-ID-level tombstone a future restore-safety check can reconcile
# against. `log_id` alone is a sufficient primary key -- it is already a
# CSPRNG-random, globally unique identity.
log_retirement_tombstones = Table(
    "log_retirement_tombstones",
    metadata,
    Column("log_id", String(128), primary_key=True),
    Column("tenant_id", String(128), nullable=False),
    Column("reason", String(16), nullable=False),  # DELETE | EXPIRE
    Column("retired_at", DateTime(timezone=True), nullable=False),
)

# ADR-025 Phase 3 Slice B, increment 1 (docs/ADR025_SLICE_B_PLAN.md,
# section 1). Schema-only in this increment, no writer yet -- a
# "candidate" is physically a restored instance of THIS SAME telemetry
# schema, migrated through this same Alembic chain (never a separate
# third migration chain); these two tables are the candidate-side
# contracts the restore-reconciliation increment writes to. Populated
# once a later, manual/CLI step provisions a physical candidate database
# and tags it with the authority-minted `candidate_incarnation_id` from
# `begin_restore`'s receipt (`lifecycle.backend.LogLifecycleAuthorityStore
# .begin_restore`) -- this table is how that candidate database records
# which session/deployment it was restored for.
candidate_identity = Table(
    "candidate_identity",
    metadata,
    Column("candidate_incarnation_id", String(128), primary_key=True),
    Column("restore_session_id", String(128), nullable=False),
    Column("deployment_id", String(128), nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False),
)

# Schema-only in this increment, no writer yet: the local, restartable
# per-tenant replay checkpoint a future reconciliation runner resumes
# from after a crash. docs/ADR025_SLICE_B_PLAN.md section 1: "Markers
# copied from a backup are untrusted. A new restore session must
# reset/rebuild its own progress ... bind progress to the actual
# database being operated on, not merely a caller-supplied environment
# value" -- this table lives ON the candidate database itself (not the
# authority), keyed by the candidate's own `candidate_incarnation_id`,
# so a restored backup's pre-existing rows (if any slipped through) are
# never read as if they were this candidate's own progress; the
# reconciliation runner is expected to reset this table for a fresh
# session rather than trust whatever a restored snapshot happened to
# contain.
# ADR-025 Phase 4 item 2, independent review (2026-11-28, round 7,
# finding 1, High): the CANDIDATE-side fence that stops a superseded
# reconciliation runner from writing to a database it no longer owns.
#
# The failure it prevents was real data loss: runner A was paused before
# content degradation; runner B reconciled the same candidate and
# promoted it; a real encrypted log was then ingested through the
# Collector; and when A resumed it degraded that row from PRESENT to
# REDACTED and nulled its ciphertext. Production content, destroyed by a
# runner whose attempt had been superseded several steps earlier.
#
# Why the fence lives HERE, on the candidate, rather than as an authority
# lookup before each write: an authority check is a time-of-check /
# time-of-use window, and A's write is the use. This row is read and
# compared INSIDE the same transaction as every candidate mutation, so
# ownership cannot change between the check and the write.
#
# It also covers promotion without needing the authority to reach into
# this database: promotion requires a COMPLETED attempt, which requires
# that attempt to have claimed this row, which overwrites whatever A had
# claimed. A is therefore fenced from the moment B BEGINS -- strictly
# earlier than promotion, which is the guarantee the review asked for.
candidate_reconciliation_attempt = Table(
    "candidate_reconciliation_attempt",
    metadata,
    # One row per database. The literal single-row constraint is what
    # makes "whoever claimed last owns it" unambiguous.
    Column("candidate_incarnation_id", String(128), primary_key=True),
    Column("session_id", String(128), nullable=False),
    Column("attempt_id", String(128), nullable=False),
    # Round 8, finding 1: the authority-issued ordering this claim was
    # made under. A claim never moves this backwards, so an attempt that
    # registered earlier cannot retake ownership by claiming later --
    # which is exactly how a stale runner regained write access to an
    # already-promoted database and cleared a live body's ciphertext.
    Column("attempt_seq", BigInteger, nullable=False, server_default="0"),
    Column("claimed_at", DateTime(timezone=True), nullable=False),
)

# Focused independent review (2026-11-28, finding 1): which journal
# REVISIONS this candidate has actually committed a replay for.
#
# `candidate_restore_progress` is a watermark and cannot answer this: a
# command spans several revisions, a page boundary can split them, and a
# crash can interrupt a command midway. Acknowledging a command after its
# FIRST target committed marked the whole command applied and advanced the
# authority's watermark past work that had never happened.
#
# Written in the SAME transaction as the guard it records, so a revision
# is listed only if its candidate write is durable. Model Definition C:
# discharge records a fact.
candidate_replayed_revision = Table(
    "candidate_replayed_revision",
    metadata,
    Column("candidate_incarnation_id", String(128), primary_key=True),
    Column("tenant_id", String(128), primary_key=True),
    Column("revision", BigInteger, primary_key=True),
    Column("replayed_at", DateTime(timezone=True), nullable=False),
)

candidate_restore_progress = Table(
    "candidate_restore_progress",
    metadata,
    Column("candidate_incarnation_id", String(128), primary_key=True),
    Column("tenant_id", String(128), primary_key=True),
    Column("last_committed_revision", BigInteger, nullable=False, server_default="0"),
)

# ADR-025 Phase 3 Slice B, increment 2: the incarnation-proof admission
# check's own local ground truth -- "admission must check both
# incarnation and generation; generation alone must not allow the old
# database to serve." Exactly one row, fixed `marker="CURRENT"` PK
# (same singleton-row convention as `authority_change_epoch`'s own
# `epoch_marker="GLOBAL"`), physically written into THIS database --
# never fetched fresh from the authority on every admission check (that
# would just be the SAME `expected_generation`-style "baked in at
# startup" value, not a property of which physical database bytes a
# worker is actually talking to). `operations.log_admission.
# DeploymentAdmissionGate` self-seeds this row on first contact
# (`ensure_local_incarnation`), then compares it against the
# authority's OWN `database_incarnation_id` on every live call --
# an old worker still pointed at the ORIGINAL database, even if
# mistakenly given the NEW generation, already self-seeded this to the
# original value long before any promotion and can never match
# afterward. The candidate reconciliation runner writes this row
# proactively, using its own `candidate_identity.candidate_incarnation_id`,
# as the LAST step of a successful `finalize_restore` -- so the
# self-seed path never fires for a newly-promoted database at all.
database_incarnation = Table(
    "database_incarnation",
    metadata,
    Column("marker", String(16), primary_key=True),
    Column("incarnation_id", String(128), nullable=False),
    Column("deployment_id", String(128), nullable=False),
    Column("established_at", DateTime(timezone=True), nullable=False),
)
