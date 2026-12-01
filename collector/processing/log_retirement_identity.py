"""ADR-025's log retirement-identity mechanism (`docs/collector.md`'s
"Replay/retirement identity" section) -- a byte-for-byte verbatim port of
`factlama-observability/contracts/retirement_identity_reference.py`
(the authoritative specification; its own module docstring requires this:
"any real implementation must produce byte-identical `canonical_bytes()`
output"). `tests/test_log_retirement_identity.py` asserts this module's
output against that reference module's own pinned golden vectors.

Do not change `_canonical_dict`/`canonical_bytes`/`retirement_hmac`/
`key_fingerprint`/`check_key_completeness` here without updating the
reference module identically -- a divergence between the two means
identities computed by one will never match identities retired by the
other.
"""

from __future__ import annotations

import hashlib
import hmac
import json
from dataclasses import dataclass


@dataclass(frozen=True)
class RetirementFields:
    """The exact, closed set of fields a retirement identity is computed
    over. See the reference module's own docstring for why each field is
    here and why resource/log attributes are deliberately excluded."""

    tenant_id: str
    project_id: str
    application_id: str
    trace_id: str | None
    span_id: str | None
    time_unix_nano: int | None
    observed_time_unix_nano: int | None
    """Independent review (2026-11-23, Phase 2 implementation): widened
    from a required `int` to `int | None`. The original reference
    intended this to mean "always resolvable, since the collector fills
    in its own receive time when the producer omits it" -- but using
    that collector-assigned, non-deterministic value IN THE IDENTITY
    itself means the same semantic record gets a different
    retirement_hmac on every submission whenever the producer omits
    ObservedTimestamp, silently defeating retirement after repackaging
    or digest-window expiry. The caller now passes the PRODUCER's own
    value only (`None` when genuinely absent); a collector-assigned
    receive-time fallback remains correct for a STORED/display
    timestamp field, just never for this identity."""
    severity_number: int | None
    body: str | None
    structured_body: str | None = None
    """Independent review (2026-11-27, finding 2): the ADR-025 Phase 4
    item 2 structured capture profile derives its identity from the
    submitted envelope, encoded as canonical JSON. Putting that JSON in
    `body` -- the same field an ordinary `string_value` body uses -- made
    a plain-text body that happens to EQUAL that JSON string produce the
    identical HMAC, so retirement could group two unrelated records.
    Reproduced against real PostgreSQL.

    Structured identities therefore use their own HMAC input format: the
    envelope JSON goes here, `body` stays `None`, and `_canonical_dict`
    includes this key ONLY when it is set. A plain-text or absent-body
    record keeps the byte-identical canonical form it has always had, so
    every identity computed before this change still matches -- the
    compatibility half of the same finding."""


def _canonical_dict(fields: RetirementFields) -> dict[str, str | int | None]:
    canonical: dict[str, str | int | None] = {
        "tenant_id": fields.tenant_id,
        "project_id": fields.project_id,
        "application_id": fields.application_id,
        "trace_id": fields.trace_id,
        "span_id": fields.span_id,
        "time_unix_nano": fields.time_unix_nano,
        "observed_time_unix_nano": fields.observed_time_unix_nano,
        "severity_number": fields.severity_number,
        "body": fields.body,
    }
    if fields.structured_body is not None:
        # Present ONLY for a structured-capture identity. Deliberately a
        # conditional key, against this encoding's own "every key always
        # present" rule, because adding it unconditionally would change
        # the canonical bytes of every plain-text identity ever computed
        # and orphan every existing tombstone. Two disjoint canonical
        # forms is what keeps the two kinds of body from colliding while
        # leaving the older form untouched -- the same versioned-shape
        # discipline ADR-021's `canonical_content_hash` already uses for
        # its own added fields.
        canonical["structured_body"] = fields.structured_body
    return canonical


def canonical_bytes(fields: RetirementFields) -> bytes:
    """The exact, deterministic pre-HMAC byte string -- see the reference
    module's own docstring for why `sort_keys`/`separators`/`ensure_ascii`
    are each load-bearing here."""
    return json.dumps(
        _canonical_dict(fields), sort_keys=True, separators=(",", ":"), ensure_ascii=True
    ).encode("ascii")


def retirement_hmac(key: bytes, fields: RetirementFields) -> str:
    """hex-encoded HMAC-SHA256 -- server-KEYED, never a bare hash of
    `canonical_bytes()` alone."""
    return hmac.new(key, canonical_bytes(fields), hashlib.sha256).hexdigest()


def key_fingerprint(key: bytes) -> str:
    """hex-encoded SHA-256 of the KEY MATERIAL itself -- see the
    reference module's own docstring for why a bare, unkeyed hash is
    correct here (unlike `retirement_hmac` above)."""
    return hashlib.sha256(key).hexdigest()


def check_key_completeness(
    configured_keys: dict[str, bytes],
    required_key_ids: set[str],
    known_fingerprints: dict[str, str],
) -> tuple[list[str], dict[str, str]]:
    """The fail-CLOSED startup gate -- see the reference module's own
    docstring for the full rule table and rationale. Returns
    `(problems, to_register)`; `problems` empty iff startup may proceed."""
    problems: list[str] = []
    to_register: dict[str, str] = {}

    for key_id in sorted(required_key_ids):
        if key_id not in configured_keys:
            problems.append(
                f"key_id {key_id!r} is referenced by existing retirement/retirement-eligible "
                "records but is MISSING from the currently configured keys -- removing it "
                "silently disables permanent resurrection prevention for everything computed "
                "under it. Restore the key material or explicitly approve and migrate those "
                "records before removing it."
            )
            continue
        current_fp = key_fingerprint(configured_keys[key_id])
        known_fp = known_fingerprints.get(key_id)
        if known_fp is None:
            problems.append(
                f"key_id {key_id!r} is referenced by existing retirement/retirement-eligible "
                "records but has NO recorded fingerprint -- a referenced key must already have "
                "been fingerprinted the first time it was actually used, so a missing record "
                "means this platform has no authoritative source for its original material. "
                "Never auto-established from the currently supplied secret for an already-"
                "referenced key_id: that would let replacement material be silently accepted "
                "as the new baseline. Restore the fingerprint record from an authoritative "
                "source before this key_id can be trusted again."
            )
            continue
        if known_fp != current_fp:
            problems.append(
                f"key_id {key_id!r} is configured, but its key material does not match the "
                f"fingerprint this platform last recorded for it ({known_fp[:12]}... != "
                f"{current_fp[:12]}...) -- the secret bytes behind this key_id have changed "
                "without a key_id change, which silently invalidates every retirement_hmac "
                "previously computed under it. This is distinct from rotation (a NEW key_id "
                "with its own material is always safe to add) -- reusing a key_id with "
                "different bytes is not."
            )

    for key_id, key_bytes in configured_keys.items():
        if key_id in required_key_ids:
            continue
        current_fp = key_fingerprint(key_bytes)
        known_fp = known_fingerprints.get(key_id)
        if known_fp is None:
            to_register[key_id] = current_fp
        elif known_fp != current_fp:
            problems.append(
                f"key_id {key_id!r} is not currently referenced by any retirement-eligible "
                "record, but its configured material does not match a fingerprint this "
                f"platform previously recorded for it ({known_fp[:12]}... != {current_fp[:12]}...) "
                "-- rejected rather than silently re-registered, since this key_id may become "
                "referenced again later and its identity must stay authoritative."
            )

    if problems:
        return problems, {}
    return [], to_register
