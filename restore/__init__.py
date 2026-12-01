"""ADR-025 Phase 3, Slice B: the candidate reconciliation runner.

Deliberately not one of `pyproject.toml`'s import-linter `root_packages`
-- this package is a composition root (like each service's own
`bootstrap.py`), free to import both `lifecycle.postgres.backend`'s and
`storage.postgres.backend`'s concrete adapters directly.
"""
