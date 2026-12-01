"""ADR-025 Phase 3 Slice C, independent review (2026-11-26, follow-up
finding 3): "receipts still fail schema validation with production
values. Real PostgreSQL timestamps serialize with +00:00, while the
contract requires Z." Validates the REAL renderer functions
(`lifecycle.authority.app._tenant_offboarding_receipt_json`,
`query.api.app._tenant_offboarding_receipt_json`) against a receipt
produced by the REAL `PostgresLogLifecycleAuthorityStore` -- a real
`TIMESTAMPTZ` round-trip, not a `datetime.now()` value constructed
in-process -- validated with `jsonschema` against the ACTUAL published
`log_lifecycle_receipt.schema.json`. Mirrors
`test_discovery_contract_validation.py`'s own registry-resolution
approach.
"""

import json

import pytest
from jsonschema import Draft202012Validator
from referencing import Registry, Resource
from referencing.jsonschema import DRAFT202012

from lifecycle.authority.app import _tenant_offboarding_receipt_json as _authority_receipt_json
from lifecycle.postgres.backend import PostgresLogLifecycleAuthorityStore
from query.api.app import _tenant_offboarding_receipt_json as _query_receipt_json
from tests.architecture_repo import require
from tests.conformance.conftest import AcceptAllEvidenceVerifier
from tests.conformance.test_tenant_offboarding_purge import _cmd, _offboard

CONTRACTS_ROOT = require(
    "factlama-observability/contracts", gate="The ADR-025 offboarding-receipt schema suite"
)
COMMON_SCHEMA_ROOT = require(
    "contracts/v0.1/schemas", gate="The ADR-025 offboarding-receipt schema suite"
)

pytestmark = pytest.mark.skipif(
    CONTRACTS_ROOT is None or COMMON_SCHEMA_ROOT is None,
    reason="factlama-architecture checkout not available",
)


def _receipt_validator() -> Draft202012Validator:
    resources = []
    for schema_dir in (CONTRACTS_ROOT / "schemas", COMMON_SCHEMA_ROOT):
        for schema_path in schema_dir.glob("*.schema.json"):
            contents = json.loads(schema_path.read_text())
            resource = Resource.from_contents(contents, default_specification=DRAFT202012)
            resources.append((resource.id(), resource))
    registry = Registry().with_resources(resources)
    schema = json.loads(
        (CONTRACTS_ROOT / "schemas" / "log_lifecycle_receipt.schema.json").read_text()
    )
    return Draft202012Validator(schema, registry=registry)


async def test_a_real_postgres_sourced_receipt_validates_against_the_published_schema(
    lifecycle_engine,
) -> None:
    authority_store = PostgresLogLifecycleAuthorityStore(
        lifecycle_engine, evidence_verifier=AcceptAllEvidenceVerifier()
    )
    tenant_id = "tenant-receipt-schema"
    command_id = _cmd()
    await _offboard(authority_store, "dep-receipt-schema", tenant_id, command_id)
    receipt = await authority_store.get_tenant_offboarding_receipt(
        tenant_id=tenant_id, command_id=command_id
    )
    assert receipt is not None

    validator = _receipt_validator()

    authority_body = _authority_receipt_json(receipt)
    authority_errors = list(validator.iter_errors(authority_body))
    assert authority_errors == [], (
        f"authority renderer produced a non-conformant receipt: {authority_errors}"
    )

    query_body = _query_receipt_json(receipt)
    query_errors = list(validator.iter_errors(query_body))
    assert query_errors == [], f"query renderer produced a non-conformant receipt: {query_errors}"

    # The literal defect the review named: a real TIMESTAMPTZ round-trip
    # must never serialize with the `+00:00` offset form.
    assert authority_body["reported_at"].endswith("Z")
    assert query_body["reported_at"].endswith("Z")
