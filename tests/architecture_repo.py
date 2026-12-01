"""Locating the `factlama-architecture` checkout, for the suites that
validate against its published schemas and reference modules.

Independent review (2026-11-27, finding 5): four test files each walked
`Path(__file__).parents[N] / "factlama-architecture"` and skipped when it
was absent. That path is the LOCAL three-repo layout (architecture beside
this repo); CI checks architecture out INSIDE the workspace
(`path: factlama-architecture` in `.github/workflows/ci.yml`), so every
one of those suites silently skipped in CI -- including three
contract-validation suites that had been "passing" for several rounds
without ever running there.

This centralizes the resolution and reuses the discipline
`tests/test_aitrace_wire_output_schema.py` and
`tests/test_contract_fixtures.py` already established for
`FACTLAMA_CONTRACTS_DIR`: env var first, then both layouts, and a
**loud failure rather than a skip when running in CI**.
"""

import os
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parents[1]


def architecture_root() -> Path | None:
    """The `factlama-architecture` checkout, or `None` if unavailable.

    Resolution order: `FACTLAMA_ARCHITECTURE_DIR`, then the CI layout
    (inside this repo's workspace), then the local three-repo layout
    (beside this repo)."""
    env = os.environ.get("FACTLAMA_ARCHITECTURE_DIR")
    if env:
        path = Path(env)
        return path if path.is_dir() else None
    for candidate in (
        _REPO_ROOT / "factlama-architecture",  # CI: checked out into the workspace
        _REPO_ROOT.parent / "factlama-architecture",  # local three-repo workspace
    ):
        if candidate.is_dir():
            return candidate
    return None


def running_in_ci() -> bool:
    """See `tests/test_contract_fixtures.py`'s matching helper (F10 of the
    2026-09-21 G0-G4 validation report) -- the same "must fail loudly in
    CI, not silently skip" rule applies to every architecture-repo
    suite."""
    return os.environ.get("CI", "").lower() in ("1", "true") or bool(
        os.environ.get("GITHUB_ACTIONS")
    )


def require(relative: str, *, gate: str) -> Path | None:
    """Resolve one path inside the architecture checkout.

    Returns the path, or `None` when the checkout is unavailable locally
    (the caller then skips). **Raises in CI**, where a missing
    architecture checkout or a pinned revision that predates `relative`
    is a broken gate, not an optional local-dev check -- `gate` names the
    suite in that error so the cause is obvious from the CI log."""
    root = architecture_root()
    resolved = (root / relative) if root is not None else None
    if resolved is not None and resolved.exists():
        return resolved
    if running_in_ci():
        raise RuntimeError(
            f"{gate} requires {relative!r} from the factlama-architecture checkout, "
            f"which was not found (resolved root: {root}). This is a required "
            "acceptance gate, not an optional local-dev check -- refusing to "
            "silently skip it. Either the 'Checkout factlama-architecture' step in "
            "ci.yml failed or was removed, or its pinned `ref` predates the file: "
            "bump that pin in the same change that adds it."
        )
    return None
