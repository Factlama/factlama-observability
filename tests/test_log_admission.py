"""OBS-17 (ADR-025 Phase 1): `operations.log_admission` in isolation,
against fake `LogLifecycleAuthorityReader` implementations -- no real
Postgres needed for these. The real-outage variant
(`DeploymentAdmissionGate` against an actually-stopped authority
database) lives in
`tests/conformance/test_log_admission_conformance.py`.

Independent review (2026-11-23) found two real defects fixed here:
finding 1 -- the gate's own TTL cache let a request be admitted for up
to its TTL after a fencing transition had already committed, so the
cache is removed entirely (every call is now a live check, no TTL
tests remain); finding 3 -- `is_tenant_admitted` used to treat "not
retired" as "admitted," so an unenrolled tenant was admitted by default.
It now requires explicit enrollment.
"""

from lifecycle.backend import LogLifecycleAuthorityReader
from lifecycle.errors import LifecycleUnavailableError
from lifecycle.records import DeploymentStateSnapshot, FencingReceipt, TenantRetirementReceipt
from operations.log_admission import DeploymentAdmissionGate, LocalIncarnation, is_tenant_admitted


class _FakeReader:
    """A minimal stand-in for `LogLifecycleAuthorityReader`."""

    def __init__(
        self,
        *,
        state: str = "SERVING",
        generation: int = 1,
        raise_unavailable: bool = False,
        enrolled_tenants: frozenset[str] = frozenset(),
        retired_tenants: frozenset[str] = frozenset(),
    ) -> None:
        self.state = state
        self.generation = generation
        self.raise_unavailable = raise_unavailable
        self.enrolled_tenants = enrolled_tenants
        self.retired_tenants = retired_tenants
        self.fetch_count = 0

    async def current_deployment_state(self, deployment_id: str) -> DeploymentStateSnapshot:
        self.fetch_count += 1
        if self.raise_unavailable:
            raise LifecycleUnavailableError("authority unreachable")
        return DeploymentStateSnapshot(
            deployment_id=deployment_id,
            generation=self.generation,
            authority_revision=0,
            database_incarnation_id="incarnation-1",
            state=self.state,
        )

    async def is_tenant_retired(self, tenant_id: str) -> bool:
        if self.raise_unavailable:
            raise LifecycleUnavailableError("authority unreachable")
        return tenant_id in self.retired_tenants

    async def is_tenant_enrolled(self, tenant_id: str) -> bool:
        if self.raise_unavailable:
            raise LifecycleUnavailableError("authority unreachable")
        return tenant_id in self.enrolled_tenants

    async def get_operation_receipt(
        self, *, scope_type: str, scope_id: str, command_id: str
    ) -> FencingReceipt | TenantRetirementReceipt | None:
        return None


def _as_reader(fake: _FakeReader) -> LogLifecycleAuthorityReader:
    return fake  # structural typing -- _FakeReader satisfies the Protocol


class _FakeLocalIncarnationReader:
    """A minimal stand-in for `LocalDatabaseIncarnationReader`.
    READ-ONLY, matching the independent review follow-up (2026-11-25,
    High): a missing marker (`present=False`) denies, never self-seeds.
    Defaults (`incarnation_id="incarnation-1"`, `deployment_id="dep-1"`)
    match `_FakeReader`'s own hardcoded values, so existing
    generation-only tests are unaffected unless a test deliberately
    mismatches or omits the marker."""

    def __init__(
        self,
        *,
        incarnation_id: str = "incarnation-1",
        deployment_id: str = "dep-1",
        present: bool = True,
        raise_unavailable: bool = False,
    ) -> None:
        self.incarnation_id = incarnation_id
        self.deployment_id = deployment_id
        self.present = present
        self.raise_unavailable = raise_unavailable
        self.call_count = 0

    async def read_local_incarnation(self) -> LocalIncarnation | None:
        self.call_count += 1
        if self.raise_unavailable:
            raise LifecycleUnavailableError("local database unreachable")
        if not self.present:
            return None
        return LocalIncarnation(
            incarnation_id=self.incarnation_id, deployment_id=self.deployment_id
        )


class TestDeploymentAdmissionGate:
    async def test_admits_when_serving_and_generation_matches(self) -> None:
        gate = DeploymentAdmissionGate(
            _as_reader(_FakeReader(state="SERVING", generation=1)),
            deployment_id="dep-1",
            expected_generation=1,
            local_incarnation_reader=_FakeLocalIncarnationReader(),
        )
        assert await gate.is_admitted() is True

    async def test_denies_when_state_is_not_serving(self) -> None:
        gate = DeploymentAdmissionGate(
            _as_reader(_FakeReader(state="FENCING", generation=1)),
            deployment_id="dep-1",
            expected_generation=1,
            local_incarnation_reader=_FakeLocalIncarnationReader(),
        )
        assert await gate.is_admitted() is False

    async def test_denies_when_generation_mismatched(self) -> None:
        gate = DeploymentAdmissionGate(
            _as_reader(_FakeReader(state="SERVING", generation=2)),
            deployment_id="dep-1",
            expected_generation=1,
            local_incarnation_reader=_FakeLocalIncarnationReader(),
        )
        assert await gate.is_admitted() is False

    async def test_denies_when_local_incarnation_does_not_match_the_authority(self) -> None:
        """ADR-025 Phase 3 Slice B, increment 2: a worker physically
        connected to the WRONG (e.g. pre-promotion) database, even with
        the correct generation baked in, must still be denied -- the
        exact gap "generation alone must not allow the old database to
        serve" names."""
        gate = DeploymentAdmissionGate(
            _as_reader(_FakeReader(state="SERVING", generation=1)),
            deployment_id="dep-1",
            expected_generation=1,
            local_incarnation_reader=_FakeLocalIncarnationReader(incarnation_id="old-incarnation"),
        )
        assert await gate.is_admitted() is False

    async def test_denies_when_local_marker_is_missing(self) -> None:
        """Independent review follow-up (2026-11-25, High): the
        ORIGINAL design let the admission check itself self-seed an
        empty marker from whatever the authority currently reported --
        a worker connected to an UNMARKED database got silently
        admitted. A missing marker is now an unconditional denial,
        never installed from here."""
        gate = DeploymentAdmissionGate(
            _as_reader(_FakeReader(state="SERVING", generation=1)),
            deployment_id="dep-1",
            expected_generation=1,
            local_incarnation_reader=_FakeLocalIncarnationReader(present=False),
        )
        assert await gate.is_admitted() is False

    async def test_denies_when_local_marker_names_a_different_deployment(self) -> None:
        """ "Deny if its deployment or incarnation differs from the
        authority's" -- the incarnation id alone matching is not
        enough if the marker was installed for a DIFFERENT deployment."""
        gate = DeploymentAdmissionGate(
            _as_reader(_FakeReader(state="SERVING", generation=1)),
            deployment_id="dep-1",
            expected_generation=1,
            local_incarnation_reader=_FakeLocalIncarnationReader(deployment_id="dep-other"),
        )
        assert await gate.is_admitted() is False

    async def test_fails_closed_when_reader_raises_unavailable(self) -> None:
        gate = DeploymentAdmissionGate(
            _as_reader(_FakeReader(raise_unavailable=True)),
            deployment_id="dep-1",
            expected_generation=1,
            local_incarnation_reader=_FakeLocalIncarnationReader(),
        )
        assert await gate.is_admitted() is False

    async def test_fails_closed_when_local_incarnation_reader_raises_unavailable(self) -> None:
        gate = DeploymentAdmissionGate(
            _as_reader(_FakeReader(state="SERVING", generation=1)),
            deployment_id="dep-1",
            expected_generation=1,
            local_incarnation_reader=_FakeLocalIncarnationReader(raise_unavailable=True),
        )
        assert await gate.is_admitted() is False

    async def test_every_call_is_a_live_check_no_caching(self) -> None:
        """Independent review finding 1: the prior TTL cache let
        `is_admitted()` keep returning `True` for up to its TTL after a
        fencing transition had already committed. There is no cache at
        all now -- every call re-fetches."""
        fake = _FakeReader(state="SERVING", generation=1)
        gate = DeploymentAdmissionGate(
            _as_reader(fake),
            deployment_id="dep-1",
            expected_generation=1,
            local_incarnation_reader=_FakeLocalIncarnationReader(),
        )
        await gate.is_admitted()
        await gate.is_admitted()
        await gate.is_admitted()
        assert fake.fetch_count == 3  # one fetch per call, never reused

    async def test_observes_a_fencing_transition_on_the_very_next_call(self) -> None:
        fake = _FakeReader(state="SERVING", generation=1)
        gate = DeploymentAdmissionGate(
            _as_reader(fake),
            deployment_id="dep-1",
            expected_generation=1,
            local_incarnation_reader=_FakeLocalIncarnationReader(),
        )
        assert await gate.is_admitted() is True
        fake.state = "FENCING"  # simulates begin_fencing committing elsewhere
        assert await gate.is_admitted() is False  # observed immediately, no stale window


class TestIsTenantAdmitted:
    async def test_false_for_a_tenant_with_no_enrollment_record(self) -> None:
        """Independent review finding 3: absence of a retirement row is
        not authorization -- a never-enrolled tenant must be denied."""
        reader = _as_reader(_FakeReader())
        assert await is_tenant_admitted(reader, "tenant-never-enrolled") is False

    async def test_true_for_an_enrolled_tenant(self) -> None:
        reader = _as_reader(_FakeReader(enrolled_tenants=frozenset({"tenant-a"})))
        assert await is_tenant_admitted(reader, "tenant-a") is True

    async def test_false_for_a_retired_tenant_even_if_once_enrolled(self) -> None:
        # Enrollment is revoked on retirement -- never both enrolled and
        # retired at once (see the conformance suite's own
        # test_retiring_an_enrolled_tenant_revokes_enrollment), but the
        # admission check itself only needs to know "not enrolled."
        reader = _as_reader(
            _FakeReader(enrolled_tenants=frozenset(), retired_tenants=frozenset({"tenant-a"}))
        )
        assert await is_tenant_admitted(reader, "tenant-a") is False

    async def test_fails_closed_on_authority_outage(self) -> None:
        reader = _as_reader(_FakeReader(raise_unavailable=True))
        assert await is_tenant_admitted(reader, "tenant-a") is False
