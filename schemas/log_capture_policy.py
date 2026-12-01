"""ADR-025 Section 4: the three-term minimum resolving a log record's
effective body-capture policy.

Lives in `schemas/` -- the pure data layer with no internal dependencies
-- because BOTH sides of the feature need this exact rule and must never
hold two copies of it: the Collector resolves it at capture time
(`collector.ingress.otlp_log`), and the Query API/storage layer resolves
it again at READ time, which is what makes a capture downgrade deny
access to historical bodies (ADR-025 Section 4: "Downgrading to
NONE/METADATA_ONLY ... denies subsequent access to historical bodies").
It originally sat in `collector/processing/` only because the Collector
was its first and then only user; moved for Phase 4 item 3's audited read
path rather than duplicated, since a second implementation of a
three-term minimum is exactly the kind of divergence that silently
changes one side's policy. Extends
`factlama-reliability/schemas/policy.py::resolve_effective_interaction_capture_mode`'s
exact "effective mode is the least content-rich of the inputs, never
more than any one alone would allow" reasoning by one term: a platform-
wide ceiling, currently fixed at `REDACTED`, since this platform has no
sanitizer it is willing to claim is enforceable for free-text log bodies
yet (`docs/storage-query.md`'s "FULL-mode secret exclusion" section).
"""

from schemas.log_enums import CaptureMode

_RANK: dict[CaptureMode, int] = {
    CaptureMode.NONE: 0,
    CaptureMode.METADATA_ONLY: 1,
    CaptureMode.REDACTED: 2,
    CaptureMode.FULL: 3,
}

PLATFORM_CAPTURE_CEILING = CaptureMode.REDACTED
"""A stated, revisable platform policy, not a permanent wire-contract
constraint -- enforced here at the resolution function, never baked into
`normalized_log.schema.json`'s own structural enum. Raising this
requires an enforceable secret-exclusion mechanism to be built and
explicitly approved first."""


def effective_log_content_capture_mode(
    *,
    requested: CaptureMode,
    tenant_grant: CaptureMode,
    platform_ceiling: CaptureMode = PLATFORM_CAPTURE_CEILING,
) -> CaptureMode:
    """The least content-rich of `requested`, `tenant_grant` and
    `platform_ceiling` -- never more than any one alone would allow. A
    tenant's `log_content_capture_grant` may still be configured as
    `FULL` (forward-compatible, never rejected as a config value); it
    simply never resolves above `platform_ceiling` until that ceiling is
    explicitly raised."""
    return min((requested, tenant_grant, platform_ceiling), key=lambda mode: _RANK[mode])
