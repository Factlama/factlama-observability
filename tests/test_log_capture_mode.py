"""ADR-025 Section 4: the three-term capture-mode minimum, extended by the
platform-wide ceiling term."""

import pytest

from schemas.log_capture_policy import effective_log_content_capture_mode
from schemas.log_enums import CaptureMode


class TestEffectiveLogContentCaptureMode:
    @pytest.mark.parametrize(
        ("requested", "tenant_grant", "expected"),
        [
            (CaptureMode.FULL, CaptureMode.FULL, CaptureMode.REDACTED),  # ceiling wins
            (CaptureMode.FULL, CaptureMode.REDACTED, CaptureMode.REDACTED),
            (CaptureMode.FULL, CaptureMode.METADATA_ONLY, CaptureMode.METADATA_ONLY),
            (CaptureMode.FULL, CaptureMode.NONE, CaptureMode.NONE),
            (CaptureMode.METADATA_ONLY, CaptureMode.FULL, CaptureMode.METADATA_ONLY),
            (CaptureMode.NONE, CaptureMode.FULL, CaptureMode.NONE),
        ],
    )
    def test_least_content_rich_wins(
        self, requested: CaptureMode, tenant_grant: CaptureMode, expected: CaptureMode
    ) -> None:
        assert (
            effective_log_content_capture_mode(requested=requested, tenant_grant=tenant_grant)
            == expected
        )

    def test_platform_ceiling_can_be_overridden_for_testing(self) -> None:
        assert (
            effective_log_content_capture_mode(
                requested=CaptureMode.FULL,
                tenant_grant=CaptureMode.FULL,
                platform_ceiling=CaptureMode.FULL,
            )
            == CaptureMode.FULL
        )

    def test_never_resolves_above_the_default_redacted_ceiling(self) -> None:
        assert (
            effective_log_content_capture_mode(
                requested=CaptureMode.FULL, tenant_grant=CaptureMode.FULL
            )
            == CaptureMode.REDACTED
        )
