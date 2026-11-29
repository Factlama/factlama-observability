"""ADR-025 Phase 4 item 2: application-level authenticated encryption for
retained log bodies (`LogContentStore`). AES-256-GCM via `cryptography`'s
`AESGCM`, mirroring `factlama-reliability`'s own `core.interaction_storage`
/`core.execution_storage` discipline exactly (ADR-020 section 3: "do not
implement cryptographic primitives locally").

Deliberately NOT a shared module with, nor a reuse of, either of those --
ADR-025 Section 4 is explicit: "Reuse reviewed security mechanisms where
suitable, but do not couple deployments, encryption keys, grants or
retention policies merely to reuse code." A log body and an
`InteractionSnapshot` have different identities, volumes, read patterns and
deletion lifecycles, so this keyring gets its own env vars
(`FACTLAMA_LOG_CONTENT_KEYS`/`FACTLAMA_LOG_CONTENT_ACTIVE_KEY_ID`) and its
own retirement/restore procedures. The duplication is the point.

Ciphertext is bound to `(tenant_id, project_id, application_id, log_id,
payload_version)` as AEAD associated data, so a ciphertext substituted or
replayed from a different record, tenant or scope fails authentication
outright rather than merely failing to parse. That tuple is the same
scope-authorization boundary every other ADR-025 mechanism already uses.
"""

import base64
import json
import os
from dataclasses import dataclass

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

PAYLOAD_VERSION = "1"
"""Stored as a string, matching `log_content.payload_version`'s own
`String(32)` column. Bound into the AEAD associated data below, so a
future version bump cannot be silently reinterpreted under the old one."""

_NONCE_BYTES = 12  # AESGCM's standard nonce size (96 bits).
_KEY_BYTES = 32  # AES-256.


class LogContentConfigurationError(Exception):
    """Raised when a log body is eligible for capture but no usable
    content key is configured. Callers treat this as "capture is
    unavailable" and persist the body as unavailable -- never a silent
    plaintext fallback (ADR-025 Section 4: "No usable sanitizer/policy
    means no body capture, not plaintext fallback")."""


class LogContentDecryptionFailed(Exception):
    """Raised when stored ciphertext fails authenticated decryption --
    tampered, wrong key, or bound to a different record/scope than the
    caller is claiming. Wraps `cryptography`'s own `InvalidTag` so callers
    in `storage.postgres` never import `cryptography` directly just to
    catch this one condition."""


@dataclass(frozen=True)
class EncryptedLogBody:
    """What gets persisted in `log_content`: opaque ciphertext plus exactly
    the metadata needed to decrypt and re-authenticate it later -- never
    the key itself, and never the plaintext."""

    key_id: str
    payload_version: str
    nonce: bytes
    ciphertext: bytes


def _associated_data(
    *, tenant_id: str, project_id: str, application_id: str, log_id: str, payload_version: str
) -> bytes:
    # json.dumps rather than f-string concatenation: a delimiter-joined
    # string has no escaping rule, which is the exact defect ADR-025's own
    # service-scope-binding keys were rejected for in an earlier review
    # round. A scope component containing the delimiter must not be able
    # to collide with a different tuple.
    return json.dumps(
        [tenant_id, project_id, application_id, log_id, payload_version],
        separators=(",", ":"),
        ensure_ascii=True,
    ).encode("ascii")


def encrypt_log_body(
    body: str,
    *,
    tenant_id: str,
    project_id: str,
    application_id: str,
    log_id: str,
    key_id: str,
    key: bytes,
) -> EncryptedLogBody:
    """Encrypt one already-rendered, already-validated log body.

    `body` is the collector's own rendered output from the approved
    structured capture profile (`collector.processing.log_structured_capture`),
    never arbitrary producer text -- this function does not sanitize and
    must never be handed unvalidated input."""
    nonce = os.urandom(_NONCE_BYTES)
    ciphertext = AESGCM(key).encrypt(
        nonce,
        body.encode("utf-8"),
        _associated_data(
            tenant_id=tenant_id,
            project_id=project_id,
            application_id=application_id,
            log_id=log_id,
            payload_version=PAYLOAD_VERSION,
        ),
    )
    return EncryptedLogBody(
        key_id=key_id, payload_version=PAYLOAD_VERSION, nonce=nonce, ciphertext=ciphertext
    )


def decrypt_log_body(
    payload: EncryptedLogBody,
    *,
    tenant_id: str,
    project_id: str,
    application_id: str,
    log_id: str,
    key: bytes,
) -> str:
    """Decrypt one stored log body.

    Raises `LogContentDecryptionFailed` on any tamper, wrong key, or
    ciphertext bound to a different record/scope -- callers never fall
    back to empty or placeholder content as if it were real. Used by
    Phase 4 item 3's audited read/search path; expiry and authorization
    are checked by that caller BEFORE this is ever invoked (ADR-025
    Section 5: "Reads check expiry before decryption")."""
    try:
        plaintext = AESGCM(key).decrypt(
            payload.nonce,
            payload.ciphertext,
            _associated_data(
                tenant_id=tenant_id,
                project_id=project_id,
                application_id=application_id,
                log_id=log_id,
                payload_version=payload.payload_version,
            ),
        )
    except InvalidTag as exc:
        raise LogContentDecryptionFailed(
            f"log body for {log_id!r} failed authenticated decryption (tampered, "
            "wrong key, or bound to a different tenant/project/application/log)"
        ) from exc
    return plaintext.decode("utf-8")


class LogContentKeyring:
    """Config-driven `key_id -> raw key bytes` resolution, the same shape
    `FACTLAMA_LOG_RETIREMENT_KEYS` already uses in this repo: every key is
    RETAINED (a read must be able to decrypt content written under an older
    key), while only `active_key_id` selects which one new writes use.

    Deliberately permissive about EXTRA retained keys and strict about the
    ACTIVE one: a keyring with no usable active key cannot write, which
    disables capture rather than falling back to plaintext."""

    def __init__(self, keys: dict[str, bytes], active_key_id: str | None) -> None:
        self._keys = keys
        self._active_key_id = active_key_id

    @classmethod
    def from_env(cls, keys_json: str | None, active_key_id: str | None) -> "LogContentKeyring":
        """`FACTLAMA_LOG_CONTENT_KEYS` is a JSON object of
        `{"<key_id>": "<base64 32-byte key>"}`; `FACTLAMA_LOG_CONTENT_ACTIVE_KEY_ID`
        names which one new writes use. Malformed JSON, a non-base64 value,
        or a wrong-length key yields an EMPTY keyring rather than raising --
        the caller (`collector.ingress.settings`) treats an unusable
        keyring as "capture disabled," which must never take down log or
        trace ingestion (ADR-025 Section 4: "Body-capture failure must not
        break existing trace/evaluation metadata workflows")."""
        if not keys_json:
            return cls({}, None)
        try:
            parsed = json.loads(keys_json)
        except (ValueError, TypeError):
            return cls({}, None)
        if not isinstance(parsed, dict):
            return cls({}, None)
        keys: dict[str, bytes] = {}
        for key_id, encoded in parsed.items():
            if not isinstance(key_id, str) or not isinstance(encoded, str):
                continue
            try:
                raw = base64.b64decode(encoded, validate=True)
            except (ValueError, TypeError):
                continue
            if len(raw) == _KEY_BYTES:
                keys[key_id] = raw
        return cls(keys, active_key_id)

    @property
    def active_key_id(self) -> str | None:
        return self._active_key_id

    def can_write(self) -> bool:
        """True iff a usable ACTIVE key exists -- the one condition under
        which new content may be captured."""
        return self._active_key_id is not None and self._active_key_id in self._keys

    def active(self) -> tuple[str, bytes]:
        """The `(key_id, key)` new writes use.

        Raises `LogContentConfigurationError` when no usable active key is
        configured -- callers check `can_write()` first and persist the
        body as unavailable instead; this exists so a programming error
        fails loudly rather than writing plaintext."""
        if not self.can_write():
            raise LogContentConfigurationError(
                "no usable active log-content key is configured "
                "(FACTLAMA_LOG_CONTENT_KEYS/FACTLAMA_LOG_CONTENT_ACTIVE_KEY_ID)"
            )
        assert self._active_key_id is not None
        return self._active_key_id, self._keys[self._active_key_id]

    def retained_key_ids(self) -> frozenset[str]:
        """Which key ids this keyring can decrypt with -- for an operator-
        facing startup log, never for an authorization decision.

        Exposed as a set of IDS rather than letting a caller inspect
        `_keys`, so no caller can reach a raw key through it. The count,
        not the material, is what tells an operator whether the reader
        process was configured at all."""
        return frozenset(self._keys)

    def resolve(self, key_id: str) -> bytes | None:
        """The retained key a stored row was written under, or `None` if
        this platform no longer has it. A read whose `key_id` cannot be
        resolved reports the body unavailable; it never guesses with
        another key."""
        return self._keys.get(key_id)
