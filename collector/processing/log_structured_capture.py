"""ADR-025 Phase 4 item 2: the approved structured log-body capture
profile (`docs/ADR025_CAPTURE_PROFILE.md`, approved 2026-11-26).

This is the production implementation of
`factlama-architecture/factlama-observability/contracts/log_structured_capture_reference.py`,
and must reproduce that module's behavior exactly for every one of its 36
golden vectors -- the same relationship
`collector.processing.log_retirement_identity` already has to
`retirement_identity_reference.py`. The reference survived three
independent review rounds; the reasoning behind each rule lives there and
in the profile doc, not restated here.

What this module does NOT do: sanitize arbitrary text. There is no field
kind that accepts free text, so secret exclusion is a property of the
accepted input SHAPE rather than something detected. See the profile's
"Why this profile, not a sanitizer or a denylist" section.

The platform capture ceiling stays `REDACTED`
(`schemas.log_capture_policy.PLATFORM_CAPTURE_CEILING`): this
profile is the first real instance of `REDACTED`'s own already-accepted
"persist only the configured sanitized representation" definition, not a
relaxation of it.
"""

from __future__ import annotations

import json
import re
import string
from dataclasses import dataclass
from enum import Enum

from opentelemetry.proto.common.v1.common_pb2 import AnyValue, KeyValue

TEMPLATE_ID_KEY = "factlama.capture.template_id"
FIELDS_KEY = "factlama.capture.fields"

TEMPLATE_FIELD_NAME_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,63}$")
"""Plain-identifier grammar, applied with `.fullmatch()` (never `.match()`
-- Python's `$` also matches immediately before a final newline, which an
independent review round reproduced as a validation bypass and
log-injection vector). Removes the positional/attribute/subscript meanings
`str.format()` would otherwise assign inside a placeholder."""

RENDERED_TEXT_MAX_BYTES = 65536
"""ADR-025 Section 6's own "64 KiB UTF-8 per retained message" bound,
measured on the UTF-8 encoding of the fully-substituted text. Inclusive:
exactly 65536 bytes is accepted, 65537 is not."""


class FieldKind(str, Enum):
    ENUM = "ENUM"
    COUNT = "COUNT"


@dataclass(frozen=True)
class TemplateField:
    name: str
    kind: FieldKind
    enum_values: frozenset[str] = frozenset()
    max_count: int = 0


@dataclass(frozen=True)
class MessageTemplate:
    template_id: str
    version: int
    text: str
    fields: tuple[TemplateField, ...]


class TemplateRejectionReason(str, Enum):
    """Closed vocabulary for registry-validation diagnostics. Bounded
    codes only -- a rejected VALUE is never carried in a diagnostic, and a
    field NAME only when it itself satisfies the grammar."""

    TEXT_MALFORMED = "TEXT_MALFORMED"
    TEXT_NOT_UTF8_ENCODABLE = "TEXT_NOT_UTF8_ENCODABLE"
    PLACEHOLDER_POSITIONAL = "PLACEHOLDER_POSITIONAL"
    PLACEHOLDER_NAME_INVALID = "PLACEHOLDER_NAME_INVALID"
    PLACEHOLDER_HAS_FORMAT_SPEC = "PLACEHOLDER_HAS_FORMAT_SPEC"
    PLACEHOLDER_HAS_CONVERSION = "PLACEHOLDER_HAS_CONVERSION"
    PLACEHOLDER_UNDECLARED = "PLACEHOLDER_UNDECLARED"
    FIELD_NAME_INVALID = "FIELD_NAME_INVALID"
    ENUM_VALUE_NOT_UTF8_ENCODABLE = "ENUM_VALUE_NOT_UTF8_ENCODABLE"
    REGISTRY_ENTRY_MALFORMED = "REGISTRY_ENTRY_MALFORMED"


@dataclass(frozen=True)
class TemplateProblem:
    reason: TemplateRejectionReason
    field_name: str | None = None


class CaptureRejectionReason(str, Enum):
    """Closed vocabulary for per-record capture rejection. Never carries a
    producer-supplied value."""

    TEMPLATE_UNKNOWN = "TEMPLATE_UNKNOWN"
    FIELD_MISSING = "FIELD_MISSING"
    FIELD_UNEXPECTED = "FIELD_UNEXPECTED"
    FIELD_TYPE_INVALID = "FIELD_TYPE_INVALID"
    FIELD_VALUE_NOT_ALLOWED = "FIELD_VALUE_NOT_ALLOWED"
    FIELD_VALUE_OUT_OF_RANGE = "FIELD_VALUE_OUT_OF_RANGE"
    RENDERED_TEXT_TOO_LARGE = "RENDERED_TEXT_TOO_LARGE"
    DUPLICATE_KEY = "DUPLICATE_KEY"
    FIELD_VALUE_KIND_UNSUPPORTED = "FIELD_VALUE_KIND_UNSUPPORTED"
    ENVELOPE_KEY_MISSING = "ENVELOPE_KEY_MISSING"
    ENVELOPE_KEY_UNEXPECTED = "ENVELOPE_KEY_UNEXPECTED"


def _safe_field_name(name: str) -> str | None:
    """A name echoed into a diagnostic only when it is provably a bounded
    identifier. `.fullmatch()`, never `.match()`."""
    return name if TEMPLATE_FIELD_NAME_PATTERN.fullmatch(name) else None


def validate_template(template: MessageTemplate) -> tuple[TemplateProblem, ...]:
    """Every problem found; empty iff the template may be used. A template
    that passes cannot make `str.format()` or `.encode("utf-8")` raise."""
    problems: list[TemplateProblem] = []

    declared_names: set[str] = set()
    for field in template.fields:
        if _safe_field_name(field.name) is None:
            problems.append(TemplateProblem(TemplateRejectionReason.FIELD_NAME_INVALID))
        else:
            declared_names.add(field.name)

    try:
        parsed = list(string.Formatter().parse(template.text))
    except ValueError:
        return (TemplateProblem(TemplateRejectionReason.TEXT_MALFORMED),)

    referenced_names: set[str] = set()
    for _literal, field_name, format_spec, conversion in parsed:
        if field_name is None:
            continue
        if field_name == "" or field_name.isdigit():
            problems.append(TemplateProblem(TemplateRejectionReason.PLACEHOLDER_POSITIONAL))
            continue
        if _safe_field_name(field_name) is None:
            problems.append(TemplateProblem(TemplateRejectionReason.PLACEHOLDER_NAME_INVALID))
            continue
        if format_spec:
            problems.append(
                TemplateProblem(
                    TemplateRejectionReason.PLACEHOLDER_HAS_FORMAT_SPEC,
                    _safe_field_name(field_name),
                )
            )
        if conversion is not None:
            problems.append(
                TemplateProblem(
                    TemplateRejectionReason.PLACEHOLDER_HAS_CONVERSION,
                    _safe_field_name(field_name),
                )
            )
        referenced_names.add(field_name)

    for undeclared in sorted(referenced_names - declared_names):
        problems.append(
            TemplateProblem(
                TemplateRejectionReason.PLACEHOLDER_UNDECLARED, _safe_field_name(undeclared)
            )
        )

    try:
        template.text.encode("utf-8")
    except UnicodeEncodeError:
        problems.append(TemplateProblem(TemplateRejectionReason.TEXT_NOT_UTF8_ENCODABLE))

    for field in template.fields:
        if field.kind is not FieldKind.ENUM:
            continue
        for value in field.enum_values:
            try:
                value.encode("utf-8")
            except UnicodeEncodeError:
                problems.append(
                    TemplateProblem(
                        TemplateRejectionReason.ENUM_VALUE_NOT_UTF8_ENCODABLE,
                        _safe_field_name(field.name),
                    )
                )
                break

    return tuple(problems)


def _template_from_config(template_id: str, body: object) -> MessageTemplate | None:
    """One raw `FACTLAMA_LOG_CAPTURE_TEMPLATES` entry, or `None` if its
    JSON shape is unusable at all (distinct from a well-shaped entry that
    fails `validate_template`)."""
    if not isinstance(body, dict):
        return None
    text = body.get("text")
    raw_fields = body.get("fields", {})
    version = body.get("version", 1)
    if not isinstance(text, str) or not isinstance(raw_fields, dict):
        return None
    if not isinstance(version, int) or isinstance(version, bool):
        return None
    fields: list[TemplateField] = []
    for name, spec in raw_fields.items():
        if not isinstance(name, str) or not isinstance(spec, dict):
            return None
        kind_raw = spec.get("kind")
        if kind_raw == FieldKind.ENUM.value:
            values = spec.get("enum_values")
            if not isinstance(values, list) or not all(isinstance(v, str) for v in values):
                return None
            fields.append(
                TemplateField(name=name, kind=FieldKind.ENUM, enum_values=frozenset(values))
            )
        elif kind_raw == FieldKind.COUNT.value:
            max_count = spec.get("max_count")
            if not isinstance(max_count, int) or isinstance(max_count, bool):
                return None
            fields.append(TemplateField(name=name, kind=FieldKind.COUNT, max_count=max_count))
        else:
            return None
    return MessageTemplate(
        template_id=template_id, version=version, text=text, fields=tuple(fields)
    )


class CaptureTemplateRegistry:
    """The validated registry a real request may resolve against.

    Built once per process from `FACTLAMA_LOG_CAPTURE_TEMPLATES`
    (`collector.ingress.settings`), mirroring every other operator-config
    keyring/binding in this repo. A registry change is NOT live: it takes
    effect only at the next collector process restart, and is a
    capture-time gate only -- it never retroactively affects already-stored
    content (profile, "Revocation and update timing").

    An entry that fails validation is EXCLUDED, with its bounded problems
    retained for an operator-facing startup diagnostic. Using that
    `template_id` later resolves `TEMPLATE_UNKNOWN` through the ordinary
    fail-closed path; metadata ingestion and every other template are
    unaffected."""

    def __init__(
        self,
        templates: dict[str, MessageTemplate],
        rejected: dict[str, tuple[TemplateProblem, ...]],
    ) -> None:
        self._templates = templates
        self._rejected = rejected

    @classmethod
    def from_env(cls, templates_json: str | None) -> CaptureTemplateRegistry:
        """Malformed or absent JSON yields an EMPTY registry rather than
        raising -- an unusable capture config disables capture and must
        never take down log or trace ingestion."""
        if not templates_json:
            return cls({}, {})
        try:
            parsed = json.loads(templates_json)
        except (ValueError, TypeError):
            return cls({}, {})
        if not isinstance(parsed, dict):
            return cls({}, {})
        valid: dict[str, MessageTemplate] = {}
        rejected: dict[str, tuple[TemplateProblem, ...]] = {}
        for template_id, body in parsed.items():
            if not isinstance(template_id, str):
                continue
            template = _template_from_config(template_id, body)
            if template is None:
                rejected[template_id] = (
                    TemplateProblem(TemplateRejectionReason.REGISTRY_ENTRY_MALFORMED),
                )
                continue
            problems = validate_template(template)
            if problems:
                rejected[template_id] = problems
            else:
                valid[template_id] = template
        return cls(valid, rejected)

    def __bool__(self) -> bool:
        return bool(self._templates)

    @property
    def rejected(self) -> dict[str, tuple[TemplateProblem, ...]]:
        return dict(self._rejected)

    def get(self, template_id: str) -> MessageTemplate | None:
        return self._templates.get(template_id)


@dataclass(frozen=True)
class CaptureOutcome:
    """`rendered_text` is set iff this record's body may be stored
    `PRESENT`. `oversized` distinguishes the one rejection reason that
    resolves `NOT_CAPTURED` rather than `REDACTED` (ADR-025 Section 6:
    "Oversized bodies are NOT_CAPTURED, not truncated and called
    complete")."""

    rendered_text: str | None
    rejection_reasons: tuple[CaptureRejectionReason, ...] = ()

    @property
    def oversized(self) -> bool:
        return CaptureRejectionReason.RENDERED_TEXT_TOO_LARGE in self.rejection_reasons


def _pairs(value: AnyValue) -> tuple[tuple[str, AnyValue], ...]:
    entries: tuple[KeyValue, ...] = tuple(value.kvlist_value.values)
    return tuple((entry.key, entry.value) for entry in entries)


def _kind(value: AnyValue) -> str:
    return value.WhichOneof("value") or "absent"


def _dict_from_pairs(
    pairs: tuple[tuple[str, AnyValue], ...], *, allowed_kinds: frozenset[str]
) -> tuple[dict[str, AnyValue] | None, tuple[CaptureRejectionReason, ...]]:
    """Duplicate keys are rejected BEFORE any dictionary is built. OTLP's
    `KeyValueList` is a repeated field, not a map -- converting it without
    checking would silently resolve a duplicate by last-value-wins, hiding
    a malformed submission behind an unambiguous-looking answer."""
    seen: set[str] = set()
    for key, _value in pairs:
        if key in seen:
            return None, (CaptureRejectionReason.DUPLICATE_KEY,)
        seen.add(key)
    if any(_kind(value) not in allowed_kinds for _key, value in pairs):
        return None, (CaptureRejectionReason.FIELD_VALUE_KIND_UNSUPPORTED,)
    return dict(pairs), ()


def is_structured_capture_envelope(body: AnyValue) -> bool:
    """Whether this body ATTEMPTS the profile at all.

    The single fall-through rule: a body is "not using this profile" iff it
    names NEITHER recognized key. A body naming at least one has clearly
    attempted it, and every malformation from there is a real, fail-closed
    rejection rather than a silent reclassification as "unsupported body
    kind" (which would give the producer no diagnostic)."""
    if _kind(body) != "kvlist_value":
        return False
    keys = {key for key, _value in _pairs(body)}
    return bool({TEMPLATE_ID_KEY, FIELDS_KEY} & keys)


def structured_retirement_body(body: AnyValue) -> str:
    """A canonical, capture-configuration-INDEPENDENT representation of
    what the PRODUCER actually submitted, for the permanent retirement
    identity (`collector.processing.log_retirement_identity`).

    Independent review (2026-11-27, finding 1, High): the first version of
    item 2 fed the collector's RENDERED text into the retirement identity.
    That made the identity depend on operator capture configuration, so
    enabling capture, editing a template's text, or withdrawing a template
    all produced a different identity -- and an already-deleted record
    sailed past its own tombstone and was re-ingested, in one case stored
    as a fresh encrypted `PRESENT` row. Retirement must survive rollout
    and registry edits, so identity is derived here from the submitted
    envelope alone: it never consults the registry, the capture grant, or
    whether capture is enabled at all.

    Total and deterministic by construction -- it is computed for every
    structured attempt, including a malformed one that capture itself
    rejects, and never raises. Key order is normalized (each kvlist's
    pairs are sorted) so two submissions differing only in field order are
    the same record, the same reordering-invariance the retirement
    reference's own canonical JSON already guarantees. Duplicate keys are
    preserved rather than collapsed, since they are a real difference in
    what was submitted. Value KIND is encoded alongside the value, so a
    string `"3"` and an int `3` are never conflated."""

    def encode(value: AnyValue) -> object:
        kind = _kind(value)
        if kind == "string_value":
            return ["s", value.string_value]
        if kind == "int_value":
            return ["i", value.int_value]
        if kind == "kvlist_value":
            pairs = [[key, encode(entry)] for key, entry in _pairs(value)]
            return [
                "kv",
                sorted(pairs, key=lambda pair: json.dumps(pair, sort_keys=True, default=str)),
            ]
        # Every other AnyValue kind collapses to its kind alone: this
        # profile never reads such a value, and encoding its content would
        # pull unvalidated producer bytes into the identity.
        return [kind, None]

    return json.dumps(encode(body), sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def render_structured_capture(
    registry: CaptureTemplateRegistry, template_id: str, fields: dict[str, object]
) -> CaptureOutcome:
    """Collects EVERY problem before returning -- never first-problem-wins
    -- so one pass yields the complete diagnostic picture. Rendering is
    attempted only when zero problems were found."""
    template = registry.get(template_id)
    if template is None:
        return CaptureOutcome(None, (CaptureRejectionReason.TEMPLATE_UNKNOWN,))

    declared = {field.name: field for field in template.fields}
    reasons: list[CaptureRejectionReason] = []

    if any(name not in declared for name in fields):
        reasons.append(CaptureRejectionReason.FIELD_UNEXPECTED)
    if any(name not in fields for name in declared):
        reasons.append(CaptureRejectionReason.FIELD_MISSING)

    for name in sorted(declared):
        if name not in fields:
            continue
        field = declared[name]
        value = fields[name]
        if field.kind is FieldKind.ENUM:
            if not isinstance(value, str):
                reasons.append(CaptureRejectionReason.FIELD_TYPE_INVALID)
            elif value not in field.enum_values:
                reasons.append(CaptureRejectionReason.FIELD_VALUE_NOT_ALLOWED)
        else:
            if not isinstance(value, int) or isinstance(value, bool):
                reasons.append(CaptureRejectionReason.FIELD_TYPE_INVALID)
            elif value < 0 or value > field.max_count:
                reasons.append(CaptureRejectionReason.FIELD_VALUE_OUT_OF_RANGE)

    if reasons:
        return CaptureOutcome(None, tuple(reasons))

    rendered = template.text.format(**fields)
    if len(rendered.encode("utf-8")) > RENDERED_TEXT_MAX_BYTES:
        return CaptureOutcome(None, (CaptureRejectionReason.RENDERED_TEXT_TOO_LARGE,))
    return CaptureOutcome(rendered)


def capture_from_body(registry: CaptureTemplateRegistry, body: AnyValue) -> CaptureOutcome:
    """Decode the OTLP envelope and render, for a body already confirmed by
    `is_structured_capture_envelope`. Wire-level checks (duplicate keys,
    unsupported `AnyValue` kinds, missing/extra envelope keys) run before
    any dictionary is built."""
    top_pairs = _pairs(body)
    top, top_reasons = _dict_from_pairs(
        top_pairs, allowed_kinds=frozenset({"string_value", "kvlist_value"})
    )
    if top is None:
        return CaptureOutcome(None, top_reasons)
    if not {TEMPLATE_ID_KEY, FIELDS_KEY} <= set(top):
        return CaptureOutcome(None, (CaptureRejectionReason.ENVELOPE_KEY_MISSING,))
    if set(top) != {TEMPLATE_ID_KEY, FIELDS_KEY}:
        return CaptureOutcome(None, (CaptureRejectionReason.ENVELOPE_KEY_UNEXPECTED,))

    template_value = top[TEMPLATE_ID_KEY]
    fields_value = top[FIELDS_KEY]
    if _kind(template_value) != "string_value" or _kind(fields_value) != "kvlist_value":
        return CaptureOutcome(None, (CaptureRejectionReason.FIELD_VALUE_KIND_UNSUPPORTED,))

    field_dict, field_reasons = _dict_from_pairs(
        _pairs(fields_value), allowed_kinds=frozenset({"string_value", "int_value"})
    )
    if field_dict is None:
        return CaptureOutcome(None, field_reasons)

    plain: dict[str, object] = {}
    for name, value in field_dict.items():
        kind = _kind(value)
        plain[name] = value.string_value if kind == "string_value" else value.int_value
    return render_structured_capture(registry, template_value.string_value, plain)
