"""Resolve application-owned judge settings for explicit verification calls."""

import json
import os
import re
from typing import Any

from sdk.errors import FactLamaConfigError

_ENV = "FACTLAMA_APPLICATION_JUDGE_PROFILE"
_REFERENCE_FIELDS = {"profile_id", "configuration_version", "credential_ref"}
_IDENTIFIER = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}")
JUDGE_REQUEST_FIELDS = ("judge_profile", "force_judge_call", "disable_judge_call")


def judge_request_defaults(request: dict[str, Any]) -> dict[str, Any]:
    """Translate app configuration to existing ADR-026 request fields."""
    setting = os.environ.get(_ENV)
    if setting is None:
        return {}
    if setting == "off":
        return {"disable_judge_call": True}
    if request.get("disable_judge_call") is True or "judge_profile" in request:
        return {}

    error = f"{_ENV} must be off or a complete registered judge profile reference"
    try:
        profile = json.loads(setting)
    except ValueError:
        raise FactLamaConfigError(error) from None
    if not isinstance(profile, dict):
        raise FactLamaConfigError(error)
    force = profile.pop("force_judge_call", False)
    if (
        not isinstance(force, bool)
        or profile.keys() != _REFERENCE_FIELDS
        or any(
            not isinstance(value, str) or _IDENTIFIER.fullmatch(value) is None
            for value in profile.values()
        )
    ):
        raise FactLamaConfigError(error)

    defaults: dict[str, Any] = {"judge_profile": profile}
    if force and "force_judge_call" not in request:
        defaults["force_judge_call"] = True
    return defaults
