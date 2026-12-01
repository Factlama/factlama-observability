"""ADR-025 Phase 4 item 2: `collector.processing.log_structured_capture`'s
own docstring claims it "must reproduce [the approved reference module's]
behavior exactly." This file is that claim made mechanical, rather than
asserted in prose and checked by hand once.

Mirrors `tests/test_log_retirement_identity.py`'s own relationship to
`retirement_identity_reference.py`. Skipped when the
`factlama-architecture` sibling checkout is unavailable, the same
discipline `tests/conformance/test_discovery_contract_validation.py`
already uses for the published JSON Schemas.

Deliberately drives the PRODUCTION module through real OTLP `AnyValue`
construction while driving the REFERENCE through its own plain-Python
`WireValue`, so the two independently-written decoders are compared on
behavior rather than on shared code.
"""

import importlib.util
import json
import sys

import pytest
from opentelemetry.proto.common.v1.common_pb2 import AnyValue, KeyValue

from collector.processing import log_structured_capture as prod
from tests.architecture_repo import require

_REFERENCE_PATH = require(
    "factlama-observability/contracts/log_structured_capture_reference.py",
    gate="The ADR-025 capture-profile reference-parity suite",
)

pytestmark = pytest.mark.skipif(
    _REFERENCE_PATH is None, reason="factlama-architecture checkout not available"
)


_REFERENCE_MODULE_NAME = "_adr025_capture_reference"


def _load_reference():
    """Registered in `sys.modules` BEFORE `exec_module`: the reference
    defines `@dataclass` types, and `dataclasses` resolves each class's
    own `__module__` through `sys.modules`, so an unregistered module
    raises `AttributeError: 'NoneType' object has no attribute
    '__dict__'` at class-creation time. Cached so repeated parametrized
    cases do not re-execute it."""
    cached = sys.modules.get(_REFERENCE_MODULE_NAME)
    if cached is not None:
        return cached
    spec = importlib.util.spec_from_file_location(_REFERENCE_MODULE_NAME, _REFERENCE_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[_REFERENCE_MODULE_NAME] = module
    spec.loader.exec_module(module)
    return module


# One registry definition, fed to both implementations. Includes every
# malformed entry the three independent review rounds reproduced, so the
# registry-exclusion behavior is compared too, not just rendering.
_RAW_TEMPLATES: dict[str, dict] = {
    "payment_outcome": {
        "version": 1,
        "text": "Payment {outcome} for order with {item_count} item(s)",
        "fields": {
            "outcome": {"kind": "ENUM", "enum_values": ["SUCCESS", "FAILURE", "PENDING"]},
            "item_count": {"kind": "COUNT", "max_count": 1000},
        },
    },
    "broken_undeclared_placeholder": {
        "version": 1,
        "text": "Payment {outcome} via {payment_method}",
        "fields": {"outcome": {"kind": "ENUM", "enum_values": ["SUCCESS"]}},
    },
    "broken_malformed_format_string": {
        "version": 1,
        "text": "Payment {outcome",
        "fields": {"outcome": {"kind": "ENUM", "enum_values": ["SUCCESS"]}},
    },
    "broken_positional_placeholder": {
        "version": 1,
        "text": "Payment {0}",
        "fields": {"0": {"kind": "ENUM", "enum_values": ["SUCCESS"]}},
    },
    "broken_dotted_placeholder": {
        "version": 1,
        "text": "Payment {value.missing}",
        "fields": {"value.missing": {"kind": "ENUM", "enum_values": ["SUCCESS"]}},
    },
    "broken_trailing_newline_field_name": {
        "version": 1,
        "text": "Status {status}",
        "fields": {"status\n": {"kind": "ENUM", "enum_values": ["OK"]}},
    },
    "broken_trailing_newline_placeholder": {
        "version": 1,
        "text": "Status {status\n}",
        "fields": {"status": {"kind": "ENUM", "enum_values": ["OK"]}},
    },
}

_VALID_RENDER = "Payment SUCCESS for order with 3 item(s)"


def _reference_registry(reference):
    def to_template(template_id: str, body: dict):
        fields = []
        for name, spec in body["fields"].items():
            if spec["kind"] == "ENUM":
                fields.append(
                    reference.TemplateField(
                        name, reference.FieldKind.ENUM, frozenset(spec["enum_values"])
                    )
                )
            else:
                fields.append(
                    reference.TemplateField(
                        name, reference.FieldKind.COUNT, max_count=spec["max_count"]
                    )
                )
        return reference.MessageTemplate(template_id, body["version"], body["text"], tuple(fields))

    return reference.build_validated_registry(
        {tid: to_template(tid, body) for tid, body in _RAW_TEMPLATES.items()}
    )


def _sv(value: str) -> AnyValue:
    any_value = AnyValue()
    any_value.string_value = value
    return any_value


def _iv(value: int) -> AnyValue:
    any_value = AnyValue()
    any_value.int_value = value
    return any_value


def _kv(pairs: list[tuple[str, AnyValue]]) -> AnyValue:
    any_value = AnyValue()
    any_value.kvlist_value.SetInParent()
    for key, value in pairs:
        any_value.kvlist_value.values.append(KeyValue(key=key, value=value))
    return any_value


_T = prod.TEMPLATE_ID_KEY
_F = prod.FIELDS_KEY
_GOOD_FIELDS = [("outcome", _sv("SUCCESS")), ("item_count", _iv(3))]

# (case name, OTLP top-level envelope pairs, expected reference reason or
# None for a successful render)
_CASES: list[tuple[str, list[tuple[str, AnyValue]], str | None]] = [
    ("valid", [(_T, _sv("payment_outcome")), (_F, _kv(_GOOD_FIELDS))], None),
    ("unknown_template", [(_T, _sv("absent")), (_F, _kv([]))], "TEMPLATE_UNKNOWN"),
    (
        "registry_rejected_template_is_unknown",
        [(_T, _sv("broken_positional_placeholder")), (_F, _kv([("0", _sv("SUCCESS"))]))],
        "TEMPLATE_UNKNOWN",
    ),
    (
        "extra_field",
        [(_T, _sv("payment_outcome")), (_F, _kv([*_GOOD_FIELDS, ("extra", _sv("x"))]))],
        "FIELD_UNEXPECTED",
    ),
    (
        "missing_field",
        [(_T, _sv("payment_outcome")), (_F, _kv([("outcome", _sv("SUCCESS"))]))],
        "FIELD_MISSING",
    ),
    (
        "credential_shaped_enum_value",
        [
            (_T, _sv("payment_outcome")),
            (_F, _kv([("outcome", _sv("sk_live_51H8f2xJ9pQ7example")), ("item_count", _iv(3))])),
        ],
        "FIELD_VALUE_NOT_ALLOWED",
    ),
    (
        "count_over_max",
        [
            (_T, _sv("payment_outcome")),
            (_F, _kv([("outcome", _sv("SUCCESS")), ("item_count", _iv(1_000_001))])),
        ],
        "FIELD_VALUE_OUT_OF_RANGE",
    ),
    (
        "count_negative",
        [
            (_T, _sv("payment_outcome")),
            (_F, _kv([("outcome", _sv("SUCCESS")), ("item_count", _iv(-1))])),
        ],
        "FIELD_VALUE_OUT_OF_RANGE",
    ),
    (
        "duplicate_top_level_key",
        [(_T, _sv("payment_outcome")), (_T, _sv("payment_outcome")), (_F, _kv(_GOOD_FIELDS))],
        "DUPLICATE_KEY",
    ),
    (
        "duplicate_field_key",
        [(_T, _sv("payment_outcome")), (_F, _kv([*_GOOD_FIELDS, ("item_count", _iv(9))]))],
        "DUPLICATE_KEY",
    ),
    ("envelope_key_missing", [(_T, _sv("payment_outcome"))], "ENVELOPE_KEY_MISSING"),
    (
        "envelope_key_unexpected",
        [(_T, _sv("payment_outcome")), (_F, _kv(_GOOD_FIELDS)), ("extra", _sv("x"))],
        "ENVELOPE_KEY_UNEXPECTED",
    ),
    (
        "template_id_wrong_kind",
        [(_T, _iv(1)), (_F, _kv(_GOOD_FIELDS))],
        "FIELD_VALUE_KIND_UNSUPPORTED",
    ),
]


def test_registry_validation_agrees_with_the_approved_reference():
    """Both implementations must admit and exclude exactly the same
    entries -- including every malformed template the three independent
    review rounds reproduced."""
    reference = _load_reference()
    reference_valid, reference_rejected = _reference_registry(reference)
    production = prod.CaptureTemplateRegistry.from_env(json.dumps(_RAW_TEMPLATES))

    assert set(reference_valid) == {"payment_outcome"}
    assert {tid for tid in _RAW_TEMPLATES if production.get(tid) is not None} == set(
        reference_valid
    )
    assert set(production.rejected) == set(reference_rejected)


def test_production_diagnostics_never_echo_a_rejected_value_or_unbounded_name():
    """The bounded-diagnostics rule, asserted as a property over every
    rejected entry rather than case by case."""
    production = prod.CaptureTemplateRegistry.from_env(json.dumps(_RAW_TEMPLATES))
    for problems in production.rejected.values():
        for problem in problems:
            assert isinstance(problem.reason, prod.TemplateRejectionReason)
            assert (
                problem.field_name is None
                or prod.TEMPLATE_FIELD_NAME_PATTERN.fullmatch(problem.field_name) is not None
            )


@pytest.mark.parametrize(("name", "pairs", "expected_reason"), _CASES, ids=[c[0] for c in _CASES])
def test_production_decode_matches_the_reference(name, pairs, expected_reason):
    reference = _load_reference()
    reference_valid, _ = _reference_registry(reference)
    production = prod.CaptureTemplateRegistry.from_env(json.dumps(_RAW_TEMPLATES))

    body = _kv(pairs)
    assert prod.is_structured_capture_envelope(body), name
    actual = prod.capture_from_body(production, body)

    # Drive the reference through its OWN wire representation, so the two
    # decoders are compared on behavior, not shared code.
    def to_wire(value: AnyValue):
        kind = value.WhichOneof("value")
        if kind == "string_value":
            return reference.WireValue("string_value", value.string_value)
        if kind == "int_value":
            return reference.WireValue("int_value", value.int_value)
        if kind == "kvlist_value":
            return reference.WireValue(
                "kvlist_value",
                tuple((entry.key, to_wire(entry.value)) for entry in value.kvlist_value.values),
            )
        return reference.WireValue("other", None)

    expected, is_envelope = reference.process_structured_capture(
        reference_valid, tuple((key, to_wire(value)) for key, value in pairs)
    )
    assert is_envelope is True
    assert expected is not None

    if expected_reason is None:
        assert actual.rendered_text == _VALID_RENDER == expected.rendered_text
        assert actual.rejection_reasons == ()
    else:
        assert actual.rendered_text is None and expected.rendered_text is None
        assert expected_reason in {reason.value for reason in expected.rejection_reasons}
        assert expected_reason in {reason.value for reason in actual.rejection_reasons}


def test_a_body_naming_neither_recognized_key_is_not_an_envelope_in_either():
    """The single fall-through rule, agreed by both implementations."""
    reference = _load_reference()
    reference_valid, _ = _reference_registry(reference)
    pairs = [("some.other.key", _sv("value"))]

    assert prod.is_structured_capture_envelope(_kv(pairs)) is False
    outcome, is_envelope = reference.process_structured_capture(
        reference_valid, (("some.other.key", reference.WireValue("string_value", "value")),)
    )
    assert is_envelope is False and outcome is None


def test_rendered_byte_limit_boundary_is_inclusive():
    """ADR-025 Section 6's 64 KiB bound, pinned from both sides. 'é' is
    two UTF-8 bytes, so 32768 of them is exactly the limit."""
    templates = {
        "exact": {
            "version": 1,
            "text": "{chunk}" * 1024,
            "fields": {"chunk": {"kind": "ENUM", "enum_values": ["é" * 32]}},
        }
    }
    registry = prod.CaptureTemplateRegistry.from_env(json.dumps(templates))
    at_limit = prod.render_structured_capture(registry, "exact", {"chunk": "é" * 32})
    assert at_limit.rendered_text is not None
    assert len(at_limit.rendered_text.encode("utf-8")) == prod.RENDERED_TEXT_MAX_BYTES
    assert not at_limit.oversized

    over = prod.render_structured_capture(
        prod.CaptureTemplateRegistry.from_env(
            json.dumps(
                {
                    "over": {
                        "version": 1,
                        "text": "{chunk}" * 1024 + "x",
                        "fields": {"chunk": {"kind": "ENUM", "enum_values": ["é" * 32]}},
                    }
                }
            )
        ),
        "over",
        {"chunk": "é" * 32},
    )
    assert over.rendered_text is None
    assert over.oversized
    assert over.rejection_reasons == (prod.CaptureRejectionReason.RENDERED_TEXT_TOO_LARGE,)
