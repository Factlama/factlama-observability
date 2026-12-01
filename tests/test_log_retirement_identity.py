"""ADR-025: asserts `collector.processing.log_retirement_identity` is
byte-for-byte identical to its authoritative specification,
`factlama-observability/contracts/retirement_identity_reference.py`
(the same repo-under-test, but the docs/contracts side of the
three-repo workspace). The pinned hex literals below are copied verbatim
from that reference module's own golden vectors -- the single most
important correctness test in ADR-025 Phase 2, per the implementation
plan: a divergence here means identities computed by one module will
never match identities retired by the other.
"""

from collector.processing.log_retirement_identity import (
    RetirementFields,
    canonical_bytes,
    check_key_completeness,
    key_fingerprint,
    retirement_hmac,
)

_TEST_KEY_V1 = b"\x11" * 32
_TEST_KEY_V2 = b"\x22" * 32

_BASE = RetirementFields(
    tenant_id="t-acme",
    project_id="p-demo",
    application_id="a-rag",
    trace_id="0123456789abcdef0123456789abcdef",
    span_id="0123456789abcdef",
    time_unix_nano=1763769600500000000,
    observed_time_unix_nano=1763769601000000000,
    severity_number=17,
    body="payment provider returned a timeout after 3 retries",
)

_MISSING = RetirementFields(
    tenant_id="t-acme",
    project_id="p-demo",
    application_id="a-rag",
    trace_id=None,
    span_id=None,
    time_unix_nano=None,
    observed_time_unix_nano=1763769601000000000,
    severity_number=None,
    body=None,
)

_DIFFERENT_APPLICATION = RetirementFields(
    tenant_id="t-acme",
    project_id="p-demo",
    application_id="a-batch",
    trace_id="0123456789abcdef0123456789abcdef",
    span_id="0123456789abcdef",
    time_unix_nano=1763769600500000000,
    observed_time_unix_nano=1763769601000000000,
    severity_number=17,
    body="payment provider returned a timeout after 3 retries",
)


class TestCanonicalBytes:
    def test_reordering_invariance(self) -> None:
        reordered_dict = {
            "body": _BASE.body,
            "severity_number": _BASE.severity_number,
            "observed_time_unix_nano": _BASE.observed_time_unix_nano,
            "time_unix_nano": _BASE.time_unix_nano,
            "span_id": _BASE.span_id,
            "trace_id": _BASE.trace_id,
            "application_id": _BASE.application_id,
            "project_id": _BASE.project_id,
            "tenant_id": _BASE.tenant_id,
        }
        import json

        reordered_bytes = json.dumps(
            reordered_dict, sort_keys=True, separators=(",", ":"), ensure_ascii=True
        ).encode("ascii")
        assert reordered_bytes == canonical_bytes(_BASE)

    def test_missing_values_produce_pinned_deterministic_form(self) -> None:
        expected = (
            b'{"application_id":"a-rag","body":null,"observed_time_unix_nano":1763769601000000000,'
            b'"project_id":"p-demo","severity_number":null,"span_id":null,"tenant_id":"t-acme",'
            b'"time_unix_nano":null,"trace_id":null}'
        )
        assert canonical_bytes(_MISSING) == expected

    def test_missing_value_record_differs_from_base(self) -> None:
        assert canonical_bytes(_MISSING) != canonical_bytes(_BASE)

    def test_different_application_differs_from_base(self) -> None:
        assert canonical_bytes(_BASE) != canonical_bytes(_DIFFERENT_APPLICATION)


class TestRetirementHmac:
    def test_pinned_literal_digest_under_key_v1(self) -> None:
        assert (
            retirement_hmac(_TEST_KEY_V1, _BASE)
            == "1ee7d03d3cc7e3afe2392202246bf8ce7f94563c802016c3a07506992c8e89ea"
        )

    def test_pinned_literal_digest_under_key_v2(self) -> None:
        assert (
            retirement_hmac(_TEST_KEY_V2, _BASE)
            == "3339ab3d0e2caee8ebf37a5525d51e7e49c3a94b6a1ae2b4ced7e49ebccf0ba6"
        )

    def test_pinned_literal_digest_for_different_application(self) -> None:
        assert (
            retirement_hmac(_TEST_KEY_V1, _DIFFERENT_APPLICATION)
            == "96065925c7c5f5b305d1ace8c94ce1256a74c446d4bb8402713377298568fcb8"
        )

    def test_key_rotation_changes_the_hmac(self) -> None:
        assert retirement_hmac(_TEST_KEY_V1, _BASE) != retirement_hmac(_TEST_KEY_V2, _BASE)

    def test_same_key_same_content_is_deterministic(self) -> None:
        first = retirement_hmac(_TEST_KEY_V1, _BASE)
        second = retirement_hmac(_TEST_KEY_V1, _BASE)
        assert first == second


class TestKeyFingerprint:
    def test_pinned_literal_digest(self) -> None:
        assert (
            key_fingerprint(_TEST_KEY_V1)
            == "02d449a31fbb267c8f352e9968a79e3e5fc95c1bbeaa502fd6454ebde5a4bedc"
        )


class TestCheckKeyCompleteness:
    def test_healthy_case_reports_nothing(self) -> None:
        fp_v1 = key_fingerprint(_TEST_KEY_V1)
        fp_v2 = key_fingerprint(_TEST_KEY_V2)
        problems, to_register = check_key_completeness(
            configured_keys={"k1": _TEST_KEY_V1, "k2": _TEST_KEY_V2},
            required_key_ids={"k1", "k2"},
            known_fingerprints={"k1": fp_v1, "k2": fp_v2},
        )
        assert problems == []
        assert to_register == {}

    def test_removed_required_key_is_reported(self) -> None:
        fp_v1 = key_fingerprint(_TEST_KEY_V1)
        fp_v2 = key_fingerprint(_TEST_KEY_V2)
        problems, to_register = check_key_completeness(
            configured_keys={"k2": _TEST_KEY_V2},
            required_key_ids={"k1", "k2"},
            known_fingerprints={"k1": fp_v1, "k2": fp_v2},
        )
        assert len(problems) == 1
        assert "k1" in problems[0]
        assert "MISSING" in problems[0]
        assert to_register == {}

    def test_replaced_key_material_is_reported(self) -> None:
        fp_v1 = key_fingerprint(_TEST_KEY_V1)
        fp_v2 = key_fingerprint(_TEST_KEY_V2)
        problems, to_register = check_key_completeness(
            configured_keys={"k1": _TEST_KEY_V2, "k2": _TEST_KEY_V2},
            required_key_ids={"k1", "k2"},
            known_fingerprints={"k1": fp_v1, "k2": fp_v2},
        )
        assert len(problems) == 1
        assert "k1" in problems[0]
        assert "fingerprint" in problems[0]
        assert to_register == {}

    def test_required_key_with_no_recorded_fingerprint_fails_closed(self) -> None:
        problems, to_register = check_key_completeness(
            configured_keys={"old": b"x" * 32},
            required_key_ids={"old"},
            known_fingerprints={},
        )
        assert len(problems) == 1
        assert "old" in problems[0]
        assert "NO recorded fingerprint" in problems[0]
        assert to_register == {}

    def test_genuinely_unreferenced_new_key_registers(self) -> None:
        fp_v1 = key_fingerprint(_TEST_KEY_V1)
        problems, to_register = check_key_completeness(
            configured_keys={"k1": _TEST_KEY_V1, "k3": b"\x33" * 32},
            required_key_ids={"k1"},
            known_fingerprints={"k1": fp_v1},
        )
        assert problems == []
        assert to_register == {"k3": key_fingerprint(b"\x33" * 32)}

    def test_atomic_failure_registers_nothing(self) -> None:
        problems, to_register = check_key_completeness(
            configured_keys={"k3": b"\x33" * 32},
            required_key_ids={"k1"},
            known_fingerprints={},
        )
        assert len(problems) >= 1
        assert to_register == {}
