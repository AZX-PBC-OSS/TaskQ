"""Behavioural tests for code-owned cron convergence, atomic schedule updates,
and ScheduleSpec / client boundary validation.

Exercises both ``InMemoryBackend`` and real PostgreSQL (via ``PostgresBackend``
and ``JobsClient``) to pin definition-only convergence, atomic timing updates,
boundary validation, and the typed payload / factory doors on
``converge_schedule``. Bulk drain tests live in ``tests/test_cron_bulk_drain.py``;
worker bootstrap, ownership matrix, and OTel gauge wiring live in
``tests/test_cron_bootstrap_wiring.py``.
"""

from __future__ import annotations

import asyncio
import time
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any, ClassVar
from zoneinfo import ZoneInfo

import asyncpg
import pytest
from pydantic import BaseModel

from taskq import (
    CronScheduleSpec,
    PayloadValidationError,
    ScheduleConvergenceResult,
    actor,
    cron,
    register_cron,
)
from taskq import scheduler as scheduler_mod
from taskq._ids import new_uuid
from taskq.backend._protocol import (
    Backend,
    ScheduleCreateArgs,
    ScheduleRecord,
    ScheduleUpdateArgs,
    validate_timezone,
)
from taskq.backend.postgres import PostgresBackend
from taskq.client import JobsClient
from taskq.cron import compute_next_fire_after
from taskq.testing.clock import FakeClock
from taskq.testing.fixtures import JobsApp, ModulePgSchema
from taskq.testing.in_memory import InMemoryBackend

from ._cron_helpers import (
    PARITY_BACKEND_PARAMS,
    START_TIME,
    authoritative_now,
    cleanup_tasks,
    fetch_schedule,
    make_parity_backend,
    now_for_backend,
    seed_last_fired_at,
)
from ._pg_locks import wait_for_lock_waiter


@pytest.fixture(params=PARITY_BACKEND_PARAMS)
def parity_backend(request: pytest.FixtureRequest) -> Backend:
    return make_parity_backend(request)


# ── Unit: Spec, decorator & boundary validation ────────────────────────────


class TestDefinitionOwnershipSpec:
    """Orthogonal definition_owner validation and defaults on CronScheduleSpec and cron()."""

    def test_defaults_preserve_operator_definition_ownership(self) -> None:
        spec = CronScheduleSpec(actor="daily_job", cron_expr="0 3 * * *")
        assert spec.owner == "code"
        assert spec.definition_owner == "operator"

    def test_cron_decorator_accepts_definition_owner_and_rejects_owner_kwarg(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(scheduler_mod, "_CRON_REGISTRY", [])
        spec_default = cron("0 3 * * *", "actor_default")
        spec_code = cron("0 4 * * *", "actor_code", definition_owner="code")

        assert spec_default.definition_owner == "operator"
        assert spec_default.owner == "code"
        assert spec_code.definition_owner == "code"
        assert spec_code.owner == "code"

        with pytest.raises(TypeError, match="owner"):
            cron("0 3 * * *", "actor_bad", owner="operator")  # type: ignore[call-arg]  # Why: verifying owner= is deliberately not accepted on cron()

    @pytest.mark.parametrize(
        ("kwargs", "match"),
        [
            ({"owner": "invalid"}, "Invalid owner"),
            ({"definition_owner": "invalid"}, "Invalid definition_owner"),
        ],
        ids=["invalid_owner", "invalid_definition_owner"],
    )
    def test_spec_rejects_invalid_ownership_values(
        self, kwargs: dict[str, Any], match: str
    ) -> None:
        with pytest.raises(ValueError, match=match):
            CronScheduleSpec(actor="a", cron_expr="0 3 * * *", **kwargs)

    @pytest.mark.parametrize(
        "bad_tz",
        ["", "Mars/Olympus_Mons", "UTC\x00"],
        ids=["empty", "unknown_iana", "nul_byte"],
    )
    def test_validate_timezone_and_cron_reject_invalid_zones_as_value_error(
        self, bad_tz: str, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(scheduler_mod, "_CRON_REGISTRY", [])
        with pytest.raises(ValueError):
            validate_timezone(bad_tz)

        with pytest.raises(ValueError):
            compute_next_fire_after("0 3 * * *", bad_tz, START_TIME)

        with pytest.raises(ValueError):
            cron("0 3 * * *", "bad_tz_actor", timezone=bad_tz)
        assert scheduler_mod._CRON_REGISTRY == []

        with pytest.raises(ValueError):
            register_cron(
                CronScheduleSpec(actor="bad_tz_reg", cron_expr="0 3 * * *", timezone=bad_tz)
            )
        assert scheduler_mod._CRON_REGISTRY == []

    def test_register_cron_rejects_invalid_dst_strategy(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(scheduler_mod, "_CRON_REGISTRY", [])
        spec = CronScheduleSpec(
            actor="bad_dst_actor",
            cron_expr="0 3 * * *",
            dst_strategy="bogus",  # type: ignore[arg-type]  # Why: deliberately invalid dst_strategy for boundary check
        )
        with pytest.raises(ValueError, match="Invalid dst_strategy"):
            register_cron(spec)
        assert scheduler_mod._CRON_REGISTRY == []

    def test_spec_and_create_args_reject_invalid_overlap(self) -> None:
        with pytest.raises(ValueError, match=r"Invalid overlap: 'bogus'.*'allow'.*'skip'"):
            CronScheduleSpec(
                actor="bad_overlap_actor",
                cron_expr="0 3 * * *",
                overlap="bogus",  # type: ignore[arg-type]  # Why: deliberately invalid overlap for boundary check
            )
        with pytest.raises(ValueError, match=r"Invalid overlap: 'bogus'.*'allow'.*'skip'"):
            ScheduleCreateArgs(
                actor="bad_overlap_actor",
                cron_expr="0 3 * * *",
                timezone="UTC",
                next_fire_at=START_TIME,
                overlap="bogus",  # type: ignore[arg-type]  # Why: deliberately invalid overlap for boundary check
            )

    def test_spec_positional_definition_fields_keep_their_meaning(self) -> None:
        spec = CronScheduleSpec(
            "positional_actor",
            "0 3 * * *",
            "America/New_York",
            "allof",
            "myapp.payloads.build",
            None,
            "nightly",
            "tenant-1",
            False,
            "operator",
            "code",
        )

        assert spec.payload_factory == "myapp.payloads.build"
        assert spec.static_payload is None
        assert spec.name == "nightly"
        assert spec.identity_key == "tenant-1"
        assert spec.enabled is False
        assert spec.owner == "operator"
        assert spec.definition_owner == "code"
        assert spec.overlap == "allow"

    def test_create_args_positional_definition_fields_keep_their_meaning(self) -> None:
        args = ScheduleCreateArgs(
            "positional_actor",
            "0 3 * * *",
            "UTC",
            START_TIME,
            "firstof",
            "myapp.payloads.build",
            False,
            "operator",
            "nightly",
            "tenant-1",
            {"keep": True},
        )

        assert args.payload_factory == "myapp.payloads.build"
        assert args.enabled is False
        assert args.owner == "operator"
        assert args.name == "nightly"
        assert args.identity_key == "tenant-1"
        assert args.metadata == {"keep": True}
        assert args.overlap == "allow"

    def test_update_args_positional_fields_keep_their_meaning(self) -> None:
        next_fire_at = START_TIME + timedelta(days=1)
        args = ScheduleUpdateArgs(
            "0 4 * * *",
            "Europe/London",
            "allof",
            next_fire_at,
            False,
            None,
            True,
            {"keep": True},
            3,
            "boom",
        )

        assert args.next_fire_at == next_fire_at
        assert args.enabled is False
        assert args.payload_factory is None
        assert args.clear_payload_factory is True
        assert args.metadata == {"keep": True}
        assert args.consecutive_failures == 3
        assert args.last_fire_error == "boom"
        assert args.overlap is None

    @pytest.mark.parametrize(
        ("kwargs", "match"),
        [
            ({"cron_expr": "0\x00 * * * *"}, "cron_expr contains a NUL"),
            ({"timezone": "UTC\x00"}, "timezone contains a NUL"),
            ({"timezone": ""}, "Invalid timezone"),
            ({"timezone": "No/Such_Zone"}, "Invalid timezone"),
            ({"cron_expr": "not-valid"}, "Invalid cron expression"),
            ({"dst_strategy": "bogus"}, "Invalid dst_strategy"),
            ({"overlap": "bogus"}, "Invalid overlap"),
        ],
        ids=[
            "nul_cron_expr",
            "nul_timezone",
            "empty_timezone",
            "unknown_timezone",
            "invalid_cron_expr",
            "invalid_dst_strategy",
            "invalid_overlap",
        ],
    )
    def test_schedule_update_args_validates_at_boundary(
        self, kwargs: dict[str, Any], match: str
    ) -> None:
        with pytest.raises(ValueError, match=match):
            ScheduleUpdateArgs(**kwargs)


class TestClientBoundaryValidationNoDbWork:
    """Client and backend validation rejects bad inputs before touching storage."""

    async def test_create_converge_update_reject_invalid_inputs_before_backend(self) -> None:
        clock = FakeClock(START_TIME)
        backend = InMemoryBackend(clock=clock)
        client = JobsClient(backend, clock=clock)

        async def fail_call(*_args: object, **_kwargs: object) -> object:
            raise AssertionError("backend must not be called on invalid input")

        object.__setattr__(backend, "create_schedule", fail_call)
        object.__setattr__(backend, "converge_schedule", fail_call)
        object.__setattr__(backend, "update_schedule", fail_call)

        for method in (client.create_schedule, client.converge_schedule):
            with pytest.raises(ValueError, match="Invalid timezone"):
                await method("actor_a", "0 * * * *", timezone="Mars/Base")
            with pytest.raises(ValueError, match="timezone contains a NUL"):
                await method("actor_a", "0 * * * *", timezone="UTC\x00")
            with pytest.raises(ValueError, match="Invalid dst_strategy"):
                await method(
                    "actor_a",
                    "0 * * * *",
                    dst_strategy="bogus",  # type: ignore[arg-type]  # Why: deliberately invalid
                )
            with pytest.raises(ValueError, match="Invalid overlap"):
                await method(
                    "actor_a",
                    "0 * * * *",
                    overlap="bogus",  # type: ignore[arg-type]  # Why: deliberately invalid
                )
            with pytest.raises(ValueError, match="Invalid owner"):
                await method(
                    "actor_a",
                    "0 * * * *",
                    owner="bogus",  # type: ignore[arg-type]  # Why: deliberately invalid
                )
            with pytest.raises(ValueError, match="actor contains a NUL"):
                await method("bad\x00actor", "0 * * * *")

        with pytest.raises(ValueError, match="Invalid timezone"):
            await client.update_schedule(new_uuid(), timezone="Mars/Base")
        with pytest.raises(ValueError, match="Invalid dst_strategy"):
            await client.update_schedule(
                new_uuid(),
                dst_strategy="bogus",  # type: ignore[arg-type]  # Why: deliberately invalid
            )
        with pytest.raises(ValueError, match="Invalid overlap"):
            await client.update_schedule(
                new_uuid(),
                overlap="bogus",  # type: ignore[arg-type]  # Why: deliberately invalid
            )

    async def test_pool_backed_create_and_converge_validate_before_pool_acquire_or_clock_read(
        self,
    ) -> None:
        """On a pool-backed client, invalid create_schedule / converge_schedule
        inputs must fail BEFORE pool.acquire() or SELECT clock_timestamp()."""

        class _FailOnAcquirePool:
            def __init__(self) -> None:
                self.acquire_calls = 0

            def acquire(self) -> object:
                self.acquire_calls += 1
                raise AssertionError(
                    "pool.acquire() must not be called before schedule input validation"
                )

        class _PoolBackedBackend:
            supports_transactional_simulation: ClassVar[bool] = False

            def __init__(self) -> None:
                self.worker_pool = _FailOnAcquirePool()

            async def create_schedule(self, args: ScheduleCreateArgs) -> ScheduleRecord:
                raise AssertionError("create_schedule must not be reached on invalid input")

            async def converge_schedule(
                self, args: ScheduleCreateArgs
            ) -> ScheduleConvergenceResult:
                raise AssertionError("converge_schedule must not be reached on invalid input")

        backend = _PoolBackedBackend()
        client = JobsClient(backend)  # type: ignore[arg-type]  # Why: narrow pool-backed test double exercising only the pre-clock validation boundary

        invalid_calls: list[tuple[tuple[str, str], dict[str, Any], str]] = [
            (("actor_a", "not-a-cron"), {}, "Invalid cron expression"),
            (("actor_a", "0\x00 * * * *"), {}, "Invalid cron expression"),
            (("actor_a", "0 * * * *"), {"timezone": "Mars/Base"}, "Invalid timezone"),
            (("actor_a", "0 * * * *"), {"timezone": "UTC\x00"}, "timezone contains a NUL"),
            (("actor_a", "0 * * * *"), {"dst_strategy": "bogus"}, "Invalid dst_strategy"),
            (("actor_a", "0 * * * *"), {"overlap": "bogus"}, "Invalid overlap"),
            (("actor_a", "0 * * * *"), {"owner": "bogus"}, "Invalid owner"),
            (
                ("actor_a", "0 * * * *"),
                {"payload_factory": "pkg.fn", "static_payload": {"k": 1}},
                "mutually exclusive",
            ),
            (("bad\x00actor", "0 * * * *"), {}, "actor contains a NUL"),
            (("actor_a", "0 * * * *"), {"name": "bad\x00name"}, "name contains a NUL"),
            (
                ("actor_a", "0 * * * *"),
                {"payload_factory": "pkg.\x00fn"},
                "payload_factory contains a NUL",
            ),
            (
                ("actor_a", "0 * * * *"),
                {"identity_key": "id\x00key"},
                "identity_key contains a NUL",
            ),
        ]

        for method in (client.create_schedule, client.converge_schedule):
            for (actor_name, expr), kwargs, match in invalid_calls:
                with pytest.raises(ValueError, match=match):
                    await method(actor_name, expr, **kwargs)

            with pytest.raises(PayloadValidationError, match="_cron_convergence_payload_actor"):
                await method(
                    _cron_convergence_payload_actor,
                    "0 * * * *",
                    static_payload=_WrongConvergedPayload(),  # pyright: ignore[reportCallIssue]  # Why: runtime validation must reject the mismatch before the seed-clock read.
                )
            with pytest.raises(ValueError, match="lambda"):
                await method(
                    _cron_convergence_payload_actor,
                    "0 * * * *",
                    payload_factory=lambda: _ConvergedAmount(amount=Decimal("1")),
                )

        assert backend.worker_pool.acquire_calls == 0


# ── Differential Parity: InMemoryBackend vs PostgresBackend ────────────────


class TestScheduleUpdateParity:
    """Atomic update_schedule semantics across InMemoryBackend and PostgresBackend."""

    async def test_timezone_dst_cron_and_idempotent_updates(self, parity_backend: Backend) -> None:
        client = JobsClient(
            parity_backend,
            clock=parity_backend._clock if isinstance(parity_backend, InMemoryBackend) else None,
        )
        handle = await client.create_schedule(
            "upd_actor",
            "0 9 * * *",
            timezone="UTC",
            dst_strategy="allof",
        )

        # Same-value idempotent update preserves exact stored next_fire_at.
        custom_fire = now_for_backend(parity_backend) + timedelta(days=3, minutes=17)
        seeded = await parity_backend.update_schedule(
            handle.schedule_id,
            ScheduleUpdateArgs(next_fire_at=custom_fire),
        )
        assert seeded.next_fire_at == custom_fire

        same_val = await client.update_schedule(
            handle.schedule_id,
            cron_expr="0 9 * * *",
            timezone="UTC",
            dst_strategy="allof",
        )
        assert same_val.next_fire_at == custom_fire

        # Timezone-only update recomputes next_fire_at in the new timezone while
        # preserving cron_expr and non-default dst_strategy.
        tz_updated = await client.update_schedule(
            handle.schedule_id,
            timezone="America/New_York",
        )
        assert tz_updated.timezone == "America/New_York"
        assert tz_updated.cron_expr == "0 9 * * *"
        assert tz_updated.dst_strategy == "allof"
        assert tz_updated.next_fire_at != custom_fire
        assert tz_updated.next_fire_at.astimezone(ZoneInfo("America/New_York")).hour == 9

        # Cron-only update preserves stored non-UTC timezone and non-default dst_strategy.
        cron_updated = await client.update_schedule(
            handle.schedule_id,
            cron_expr="30 14 * * *",
        )
        assert cron_updated.cron_expr == "30 14 * * *"
        assert cron_updated.timezone == "America/New_York"
        assert cron_updated.dst_strategy == "allof"
        ny_fire = cron_updated.next_fire_at.astimezone(ZoneInfo("America/New_York"))
        assert (ny_fire.hour, ny_fire.minute) == (14, 30)

        # DST-only update changes dst_strategy and recomputes next_fire_at from
        # the backend's authoritative clock (seed a deliberately stale next_fire_at
        # first so removing dst_strategy from the recompute trigger fails this test
        # on both InMemory and PostgreSQL).
        stale_dst_fire = now_for_backend(parity_backend) + timedelta(days=10, minutes=19)
        seeded_stale = await parity_backend.update_schedule(
            handle.schedule_id,
            ScheduleUpdateArgs(next_fire_at=stale_dst_fire),
        )
        assert seeded_stale.next_fire_at == stale_dst_fire

        before_dst = await authoritative_now(parity_backend)
        dst_updated = await client.update_schedule(
            handle.schedule_id,
            dst_strategy="firstof",
        )
        after_dst = await authoritative_now(parity_backend)
        expected_lo = compute_next_fire_after(
            "30 14 * * *", "America/New_York", before_dst, dst_strategy="firstof"
        )[0]
        expected_hi = compute_next_fire_after(
            "30 14 * * *", "America/New_York", after_dst, dst_strategy="firstof"
        )[0]
        assert dst_updated.dst_strategy == "firstof"
        assert dst_updated.timezone == "America/New_York"
        assert dst_updated.cron_expr == "30 14 * * *"
        assert dst_updated.next_fire_at != stale_dst_fire
        assert expected_lo <= dst_updated.next_fire_at <= expected_hi

        # Combined update applies all three atomically.
        combined = await client.update_schedule(
            handle.schedule_id,
            cron_expr="15 6 * * *",
            timezone="Asia/Tokyo",
            dst_strategy="skip",
        )
        assert combined.cron_expr == "15 6 * * *"
        assert combined.timezone == "Asia/Tokyo"
        assert combined.dst_strategy == "skip"
        tokyo_fire = combined.next_fire_at.astimezone(ZoneInfo("Asia/Tokyo"))
        assert (tokyo_fire.hour, tokyo_fire.minute) == (6, 15)

        # Explicit ScheduleUpdateArgs.next_fire_at override still works for direct callers.
        explicit_fire = now_for_backend(parity_backend) + timedelta(days=7)
        overridden = await parity_backend.update_schedule(
            handle.schedule_id,
            ScheduleUpdateArgs(
                cron_expr="0 1 * * *",
                timezone="Europe/London",
                dst_strategy="allof",
                next_fire_at=explicit_fire,
            ),
        )
        assert overridden.cron_expr == "0 1 * * *"
        assert overridden.timezone == "Europe/London"
        assert overridden.dst_strategy == "allof"
        assert overridden.next_fire_at == explicit_fire

        # Unlandable expression leaves every column unchanged.
        with pytest.raises(ValueError, match="never matches any calendar date"):
            await client.update_schedule(handle.schedule_id, cron_expr="0 0 30 2 *")
        after_err = await fetch_schedule(parity_backend, "upd_actor")
        assert after_err == overridden

        # Missing ID raises KeyError.
        with pytest.raises(KeyError):
            await client.update_schedule(new_uuid(), timezone="UTC")

    async def test_overlap_create_converge_update_parity(self, parity_backend: Backend) -> None:
        """Both backends store, return, converge, and update overlap identically,
        and changing overlap never recomputes next_fire_at."""
        client = JobsClient(
            parity_backend,
            clock=parity_backend._clock if isinstance(parity_backend, InMemoryBackend) else None,
        )
        default_handle = await client.create_schedule("overlap_actor", "0 9 * * *", name="default")
        skip_handle = await client.create_schedule(
            "overlap_actor", "0 9 * * *", name="skip", overlap="skip"
        )
        assert default_handle.overlap == "allow"
        assert skip_handle.overlap == "skip"

        stored = await parity_backend.get_schedule_by_name("overlap_actor", "skip")
        assert stored is not None and stored.overlap == "skip"
        listed = {
            rec.name: rec.overlap
            for rec in await parity_backend.list_schedules(actor="overlap_actor")
        }
        assert listed == {"default": "allow", "skip": "skip"}

        custom_fire = now_for_backend(parity_backend) + timedelta(days=2, minutes=13)
        seeded = await parity_backend.update_schedule(
            skip_handle.schedule_id, ScheduleUpdateArgs(next_fire_at=custom_fire)
        )
        assert seeded.overlap == "skip"

        unchanged = await client.update_schedule(skip_handle.schedule_id, overlap=None)
        assert unchanged.overlap == "skip"
        assert unchanged.next_fire_at == custom_fire

        allowed = await client.update_schedule(skip_handle.schedule_id, overlap="allow")
        assert allowed.overlap == "allow"
        assert allowed.next_fire_at == custom_fire

        toggled = await client.update_schedule(skip_handle.schedule_id, overlap="skip")
        assert toggled.overlap == "skip"
        assert toggled.next_fire_at == custom_fire

        converged = await client.converge_schedule(
            "overlap_actor", "0 9 * * *", name="skip", overlap="allow"
        )
        assert converged.created is False
        assert converged.schedule.overlap == "allow"
        assert converged.schedule.next_fire_at == custom_fire

        fresh = await client.converge_schedule(
            "overlap_actor", "0 9 * * *", name="fresh", overlap="skip"
        )
        assert fresh.created is True
        assert fresh.schedule.overlap == "skip"

    async def test_re_enable_with_explicit_failure_fields_lets_explicit_values_win(
        self, parity_backend: Backend
    ) -> None:
        """Combining ``enabled=True`` with explicit ``consecutive_failures`` and/or
        ``last_fire_error`` applies the explicit values without duplicate SQL
        column assignments on PostgreSQL and matches ``InMemoryBackend``."""
        created = await parity_backend.create_schedule(
            ScheduleCreateArgs(
                actor="reenable_explicit_actor",
                name="main",
                cron_expr="0 3 * * *",
                timezone="UTC",
                next_fire_at=now_for_backend(parity_backend) + timedelta(hours=2),
                metadata={},
            )
        )
        await parity_backend.update_schedule(
            created.id,
            ScheduleUpdateArgs(enabled=False, consecutive_failures=4, last_fire_error="boom"),
        )

        # Both explicit fields supplied together with enabled=True.
        both = await parity_backend.update_schedule(
            created.id,
            ScheduleUpdateArgs(enabled=True, consecutive_failures=7, last_fire_error="still boom"),
        )
        assert both.enabled is True
        assert both.disabled_by is None
        assert both.consecutive_failures == 7
        assert both.last_fire_error == "still boom"

        # Only consecutive_failures supplied -> last_fire_error resets to None.
        cf_only = await parity_backend.update_schedule(
            created.id,
            ScheduleUpdateArgs(enabled=True, consecutive_failures=2),
        )
        assert cf_only.enabled is True
        assert cf_only.disabled_by is None
        assert cf_only.consecutive_failures == 2
        assert cf_only.last_fire_error is None

        # Only last_fire_error supplied -> consecutive_failures resets to 0.
        err_only = await parity_backend.update_schedule(
            created.id,
            ScheduleUpdateArgs(enabled=True, last_fire_error="retained note"),
        )
        assert err_only.enabled is True
        assert err_only.disabled_by is None
        assert err_only.consecutive_failures == 0
        assert err_only.last_fire_error == "retained note"


async def test_in_memory_dst_only_update_recomputes_across_overlap_seed() -> None:
    """Changing only dst_strategy recomputes next_fire_at under the new DST rule."""
    # 2025-11-02 01:30 America/New_York is repeated: fold-0 is 05:30Z, fold-1 is 06:30Z.
    # Seeding at 05:45Z (fold-0 inside the repeated hour, after 01:30 fold-0):
    #   - 'skip' advances past the repeated hour -> next day 01:30 EST (2025-11-03 06:30Z).
    #   - 'allof' owes the fold-1 replay -> same day 01:30 EST (2025-11-02 06:30Z).
    overlap_seed = datetime(2025, 11, 2, 5, 45, 0, tzinfo=UTC)
    clock = FakeClock(overlap_seed)
    backend = InMemoryBackend(clock=clock)
    client = JobsClient(backend, clock=clock)

    handle = await client.create_schedule(
        "dst_actor",
        "30 1 * * *",
        timezone="America/New_York",
        dst_strategy="skip",
    )
    assert handle.next_fire_at.astimezone(UTC) == datetime(2025, 11, 3, 6, 30, 0, tzinfo=UTC)

    updated = await client.update_schedule(handle.schedule_id, dst_strategy="allof")
    assert updated.dst_strategy == "allof"
    assert updated.next_fire_at.astimezone(UTC) == datetime(2025, 11, 2, 6, 30, 0, tzinfo=UTC)


class TestConvergenceParity:
    """converge_schedule semantics across InMemoryBackend and PostgresBackend."""

    async def test_converge_definition_only_and_metadata_scoping(
        self, parity_backend: Backend
    ) -> None:
        base_fire = now_for_backend(parity_backend) + timedelta(hours=2)
        later_fire = base_fire + timedelta(hours=5)

        # Fresh insert with operator-disabled provenance and extra metadata key.
        first = await parity_backend.converge_schedule(
            ScheduleCreateArgs(
                actor="conv_actor",
                name="main",
                cron_expr="0 3 * * *",
                timezone="UTC",
                dst_strategy="skip",
                next_fire_at=base_fire,
                enabled=False,
                owner="operator",
                metadata={"static_payload": {"v": 1}, "unrelated": {"keep": True}},
            )
        )
        assert isinstance(first, ScheduleConvergenceResult)
        assert first.created is True
        assert first.schedule.enabled is False
        assert first.schedule.disabled_by == "operator"
        assert first.schedule.next_fire_at == base_fire
        assert first.schedule.metadata == {"static_payload": {"v": 1}, "unrelated": {"keep": True}}

        # Seed failure counters and last_fired_at to verify convergence never clears them.
        seeded_last_fired_at = now_for_backend(parity_backend) - timedelta(hours=1)
        await parity_backend.update_schedule(
            first.schedule.id,
            ScheduleUpdateArgs(consecutive_failures=4, last_fire_error="transient boom"),
        )
        await seed_last_fired_at(parity_backend, first.schedule.id, seeded_last_fired_at)

        # Unchanged timing + updated static_payload + extra key in caller metadata:
        # preserves exact next_fire_at, last_fired_at, unrelated stored key, enabled,
        # disabled_by, and failure counters, and ignores extra keys from caller metadata.
        second = await parity_backend.converge_schedule(
            ScheduleCreateArgs(
                actor="conv_actor",
                name="main",
                cron_expr="0 3 * * *",
                timezone="UTC",
                dst_strategy="skip",
                next_fire_at=later_fire,
                enabled=True,
                owner="code",
                identity_key="tenant-1",
                metadata={"static_payload": {"v": 2}, "ignored_extra": "nope"},
            )
        )
        assert second.created is False
        assert second.schedule.id == first.schedule.id
        assert second.schedule.next_fire_at == base_fire
        assert second.schedule.last_fired_at == seeded_last_fired_at
        assert second.schedule.identity_key == "tenant-1"
        assert second.schedule.metadata == {
            "static_payload": {"v": 2},
            "unrelated": {"keep": True},
        }
        assert second.schedule.enabled is False
        assert second.schedule.disabled_by == "operator"
        assert second.schedule.consecutive_failures == 4
        assert second.schedule.last_fire_error == "transient boom"

        # Switching static_payload -> payload_factory strips only 'static_payload',
        # preserves unrelated metadata, last_fired_at, and exact next_fire_at.
        third = await parity_backend.converge_schedule(
            ScheduleCreateArgs(
                actor="conv_actor",
                name="main",
                cron_expr="0 3 * * *",
                timezone="UTC",
                dst_strategy="skip",
                payload_factory="pkg.mod.make_payload",
                next_fire_at=later_fire,
                enabled=True,
                owner="code",
                identity_key="tenant-1",
                metadata={},
            )
        )
        assert third.created is False
        assert third.schedule.id == first.schedule.id
        assert third.schedule.payload_factory == "pkg.mod.make_payload"
        assert third.schedule.metadata == {"unrelated": {"keep": True}}
        assert third.schedule.next_fire_at == base_fire
        assert third.schedule.last_fired_at == seeded_last_fired_at

        # Changing cron_expr, timezone, or dst_strategy updates next_fire_at while
        # preserving last_fired_at and lifecycle state.
        fourth = await parity_backend.converge_schedule(
            ScheduleCreateArgs(
                actor="conv_actor",
                name="main",
                cron_expr="0 6 * * *",
                timezone="America/New_York",
                dst_strategy="allof",
                payload_factory="pkg.mod.make_payload",
                next_fire_at=later_fire,
                enabled=True,
                owner="code",
                metadata={},
            )
        )
        assert fourth.created is False
        assert fourth.schedule.id == first.schedule.id
        assert fourth.schedule.cron_expr == "0 6 * * *"
        assert fourth.schedule.timezone == "America/New_York"
        assert fourth.schedule.dst_strategy == "allof"
        assert fourth.schedule.next_fire_at == later_fire
        assert fourth.schedule.last_fired_at == seeded_last_fired_at
        assert fourth.schedule.enabled is False
        assert fourth.schedule.disabled_by == "operator"
        assert fourth.schedule.consecutive_failures == 4

    async def test_converge_dst_only_change_updates_strategy_and_recomputes_next_fire_at(
        self, parity_backend: Backend
    ) -> None:
        """Changing only ``dst_strategy`` in ``converge_schedule`` (with
        identical ``cron_expr``, ``timezone``, and ``static_payload``) updates
        ``dst_strategy`` and applies the recomputed ``next_fire_at`` on both
        InMemory and PostgreSQL."""
        base_fire = now_for_backend(parity_backend) + timedelta(hours=2)
        recomputed_fire = base_fire + timedelta(hours=6)
        third_fire = base_fire + timedelta(hours=12)

        first = await parity_backend.converge_schedule(
            ScheduleCreateArgs(
                actor="conv_dst_only_actor",
                name="dst-only",
                cron_expr="0 3 * * *",
                timezone="America/New_York",
                dst_strategy="skip",
                next_fire_at=base_fire,
                metadata={"static_payload": {"v": 1}},
            )
        )
        assert first.created is True
        assert first.schedule.dst_strategy == "skip"
        assert first.schedule.next_fire_at == base_fire

        second = await parity_backend.converge_schedule(
            ScheduleCreateArgs(
                actor="conv_dst_only_actor",
                name="dst-only",
                cron_expr="0 3 * * *",
                timezone="America/New_York",
                dst_strategy="allof",
                next_fire_at=recomputed_fire,
                metadata={"static_payload": {"v": 1}},
            )
        )
        assert second.created is False
        assert second.schedule.id == first.schedule.id
        assert second.schedule.cron_expr == "0 3 * * *"
        assert second.schedule.timezone == "America/New_York"
        assert second.schedule.dst_strategy == "allof"
        assert second.schedule.metadata == {"static_payload": {"v": 1}}
        assert second.schedule.next_fire_at == recomputed_fire

        # Subsequent converge with unchanged dst_strategy keeps recomputed_fire.
        third = await parity_backend.converge_schedule(
            ScheduleCreateArgs(
                actor="conv_dst_only_actor",
                name="dst-only",
                cron_expr="0 3 * * *",
                timezone="America/New_York",
                dst_strategy="allof",
                next_fire_at=third_fire,
                metadata={"static_payload": {"v": 1}},
            )
        )
        assert third.created is False
        assert third.schedule.next_fire_at == recomputed_fire


class _ConvergedAmount(BaseModel):
    amount: Decimal


class _WrongConvergedPayload(BaseModel):
    other: str = ""


@actor(name="_cron_convergence_payload_actor")
async def _cron_convergence_payload_actor(payload: _ConvergedAmount) -> None:
    pass


def _converged_amount_factory() -> _ConvergedAmount:
    return _ConvergedAmount(amount=Decimal("3"))


class TestConvergeSchedulePayloadParity:
    """``converge_schedule``'s typed payload and factory doors on both backends."""

    @staticmethod
    def _client(backend: Backend) -> JobsClient:
        clock = backend._clock if isinstance(backend, InMemoryBackend) else None
        return JobsClient(backend, clock=clock)

    async def test_converge_stores_a_typed_payload_in_json_mode(
        self, parity_backend: Backend
    ) -> None:
        """A model payload is validated against the declared actor and stored JSON-safe."""
        client = self._client(parity_backend)

        first = await client.converge_schedule(
            _cron_convergence_payload_actor,
            "0 * * * *",
            static_payload=_ConvergedAmount(amount=Decimal("1.25")),
            name="typed",
        )
        assert first.created is True
        assert first.schedule.actor == "_cron_convergence_payload_actor"
        assert first.schedule.metadata["static_payload"] == {"amount": "1.25"}

        second = await client.converge_schedule(
            _cron_convergence_payload_actor,
            "0 * * * *",
            static_payload=_ConvergedAmount(amount=Decimal("2.50")),
            name="typed",
        )
        assert second.created is False
        assert second.schedule.id == first.schedule.id
        assert second.schedule.metadata["static_payload"] == {"amount": "2.50"}

    async def test_converge_stores_a_callable_factory_as_its_dotted_path(
        self, parity_backend: Backend
    ) -> None:
        """The callable itself is never stored; the importable path is."""
        client = self._client(parity_backend)

        result = await client.converge_schedule(
            _cron_convergence_payload_actor,
            "0 * * * *",
            payload_factory=_converged_amount_factory,
            name="factory",
        )

        assert result.created is True
        assert result.schedule.payload_factory == f"{__name__}._converged_amount_factory"
        assert "static_payload" not in result.schedule.metadata

    async def test_converge_rejects_another_actors_payload_before_storage(
        self, parity_backend: Backend
    ) -> None:
        """A mismatched model fails closed and leaves no row behind."""
        client = self._client(parity_backend)

        with pytest.raises(PayloadValidationError, match="_cron_convergence_payload_actor"):
            await client.converge_schedule(
                _cron_convergence_payload_actor,
                "0 * * * *",
                static_payload=_WrongConvergedPayload(),  # pyright: ignore[reportCallIssue]  # Why: the test's point is the static mismatch the overload rejects and the runtime validation catches.
                name="wrong",
            )

        assert await client.list_schedules(actor="_cron_convergence_payload_actor") == []


class TestScheduleByKeyParity:
    """The by-key schedule read and delete answer identically on both backends."""

    @staticmethod
    def _args(actor: str, name: str = "", **overrides: Any) -> ScheduleCreateArgs:
        base: dict[str, Any] = {
            "actor": actor,
            "name": name,
            "cron_expr": "0 3 * * *",
            "timezone": "UTC",
        }
        base.update(overrides)
        return ScheduleCreateArgs(**base)

    async def test_get_by_name_returns_only_the_matching_key(self, parity_backend: Backend) -> None:
        """``name=""`` is the canonical default key, not a wildcard, and a
        sibling schedule of the same actor never answers for another name."""
        fire = now_for_backend(parity_backend) + timedelta(hours=1)
        default_named = await parity_backend.create_schedule(
            self._args("key_actor", next_fire_at=fire)
        )
        named = await parity_backend.create_schedule(
            self._args("key_actor", "nightly", cron_expr="0 4 * * *", next_fire_at=fire)
        )

        by_default_name = await parity_backend.get_schedule_by_name("key_actor")
        assert by_default_name is not None
        assert by_default_name.id == default_named.id

        by_name = await parity_backend.get_schedule_by_name("key_actor", "nightly")
        assert by_name is not None
        assert by_name.id == named.id
        assert by_name.cron_expr == "0 4 * * *"

        assert await parity_backend.get_schedule_by_name("key_actor", "hourly") is None
        assert await parity_backend.get_schedule_by_name("other_actor") is None

    async def test_delete_by_name_removes_one_key_and_reports_it(
        self, parity_backend: Backend
    ) -> None:
        """Returns whether a row went, so a repeat call reports ``False``
        instead of raising, and only the named key is deleted."""
        fire = now_for_backend(parity_backend) + timedelta(hours=1)
        kept = await parity_backend.create_schedule(self._args("key_actor", next_fire_at=fire))
        await parity_backend.create_schedule(self._args("key_actor", "nightly", next_fire_at=fire))

        assert await parity_backend.delete_schedule_by_name("key_actor", "nightly") is True
        assert await parity_backend.delete_schedule_by_name("key_actor", "nightly") is False
        assert await parity_backend.get_schedule_by_name("key_actor", "nightly") is None

        survivor = await parity_backend.get_schedule_by_name("key_actor")
        assert survivor is not None
        assert survivor.id == kept.id

    async def test_deleting_by_id_frees_the_key(self, parity_backend: Backend) -> None:
        """The existing ID-based delete also keeps the by-key index reusable."""
        fire = now_for_backend(parity_backend) + timedelta(hours=1)
        first = await parity_backend.create_schedule(
            self._args("key_actor", "tenant:acme", next_fire_at=fire)
        )

        await parity_backend.delete_schedule(first.id)

        assert await parity_backend.get_schedule_by_name("key_actor", "tenant:acme") is None
        recreated = await parity_backend.create_schedule(
            self._args("key_actor", "tenant:acme", next_fire_at=fire)
        )
        fetched = await parity_backend.get_schedule_by_name("key_actor", "tenant:acme")
        assert fetched is not None
        assert fetched.id == recreated.id

    async def test_recreating_a_deleted_key_indexes_it_again(self, parity_backend: Backend) -> None:
        """The freed key takes a new row, and convergence on it updates that
        row in place rather than adding a second one for the same key."""
        fire = now_for_backend(parity_backend) + timedelta(hours=1)
        first = await parity_backend.create_schedule(
            self._args("key_actor", "tenant:acme", next_fire_at=fire)
        )
        assert await parity_backend.delete_schedule_by_name("key_actor", "tenant:acme") is True

        recreated = await parity_backend.create_schedule(
            self._args("key_actor", "tenant:acme", next_fire_at=fire)
        )
        assert recreated.id != first.id
        fetched = await parity_backend.get_schedule_by_name("key_actor", "tenant:acme")
        assert fetched is not None
        assert fetched.id == recreated.id

        converged = await parity_backend.converge_schedule(
            self._args("key_actor", "tenant:acme", cron_expr="0 5 * * *", next_fire_at=fire)
        )
        assert converged.created is False
        assert converged.schedule.id == recreated.id
        after_converge = await parity_backend.get_schedule_by_name("key_actor", "tenant:acme")
        assert after_converge is not None
        assert (after_converge.id, after_converge.cron_expr) == (recreated.id, "0 5 * * *")
        assert len(await parity_backend.list_schedules(actor="key_actor")) == 1

    async def test_pruning_an_orphan_frees_its_key(self, parity_backend: Backend) -> None:
        """A pruned row leaves no stale ``(actor, name)`` key behind: the read
        reports it absent and the key admits a fresh schedule."""
        fire = now_for_backend(parity_backend) + timedelta(hours=1)
        kept = await parity_backend.create_schedule(
            self._args("key_actor", "keep", next_fire_at=fire)
        )
        await parity_backend.create_schedule(self._args("key_actor", "orphan", next_fire_at=fire))

        deleted = await parity_backend.prune_orphan_schedules(
            [("key_actor", "keep")], owned_actors=["key_actor"]
        )
        assert deleted == 1
        assert await parity_backend.get_schedule_by_name("key_actor", "orphan") is None
        kept_row = await parity_backend.get_schedule_by_name("key_actor", "keep")
        assert kept_row is not None
        assert kept_row.id == kept.id

        replaced = await parity_backend.create_schedule(
            self._args("key_actor", "orphan", next_fire_at=fire)
        )
        orphan_row = await parity_backend.get_schedule_by_name("key_actor", "orphan")
        assert orphan_row is not None
        assert orphan_row.id == replaced.id

    @pytest.mark.parametrize(
        ("actor", "name", "error", "match"),
        [
            pytest.param(7, "", TypeError, "must be str", id="non_str_actor"),
            pytest.param("key_actor", 7, TypeError, "must be str", id="non_str_name"),
            pytest.param("   ", "", ValueError, "must be non-blank", id="blank_actor"),
            pytest.param("bad\x00actor", "", ValueError, "actor contains a NUL", id="nul_actor"),
            pytest.param(
                "key_actor",
                "  ",
                ValueError,
                "must be '' or a non-blank name",
                id="whitespace_name",
            ),
            pytest.param(
                "key_actor",
                "bad\x00name",
                ValueError,
                "schedule name contains a NUL",
                id="nul_name",
            ),
        ],
    )
    async def test_invalid_keys_fail_closed_before_storage(
        self,
        parity_backend: Backend,
        actor: Any,
        name: Any,
        error: type[Exception],
        match: str,
    ) -> None:
        """An invalid key raises the shared validator's own error on both
        backends, and the stored row survives untouched.

        On PostgreSQL the error *type* is what proves the ordering: a NUL bound
        as text raises asyncpg's own ``CharacterNotInRepertoireError`` and a
        non-string fails in the driver's parameter encoding, so the shared
        validator's ``ValueError``/``TypeError`` and its message can only come
        from the check running before the statement.
        """
        fire = now_for_backend(parity_backend) + timedelta(hours=1)
        stored = await parity_backend.create_schedule(
            self._args("key_actor", "stable", next_fire_at=fire)
        )

        with pytest.raises(error, match=match):
            await parity_backend.get_schedule_by_name(actor, name)
        with pytest.raises(error, match=match):
            await parity_backend.delete_schedule_by_name(actor, name)

        survivor = await parity_backend.get_schedule_by_name("key_actor", "stable")
        assert survivor is not None
        assert survivor.id == stored.id


# ── Real PostgreSQL: Schedule Update & Convergence Concurrency ─────────────


@pytest.mark.integration
class TestScheduleUpdateAndConvergencePostgres:
    """Real-PG row-lock serialization and bounded lock timeouts for schedule updates."""

    async def test_concurrent_update_schedule_eliminates_toctou(
        self,
        clean_jobs_app: JobsApp,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """Concurrent timezone update and cron update serialize on FOR UPDATE so
        the second recomputation observes the first committed definition."""
        backend = clean_jobs_app.backend
        schema = module_pg_schema.schema_name
        client = JobsClient(backend)

        handle = await client.create_schedule("toctou_actor", "0 3 * * *", timezone="UTC")

        holder = await asyncpg.connect(module_pg_schema.pg_dsn)
        spawned: list[asyncio.Task[Any]] = []
        try:
            async with holder.transaction():
                await holder.execute(
                    f'UPDATE "{schema}".cron_schedules SET timezone = $2 WHERE id = $1',  # noqa: S608  # Why: test-fixture schema identifier; values are $-bound
                    handle.schedule_id,
                    "America/New_York",
                )
                # Launch cron-only update while holder holds the row lock with
                # uncommitted timezone='America/New_York'.
                update_task = asyncio.create_task(
                    client.update_schedule(handle.schedule_id, cron_expr="0 9 * * *")
                )
                spawned.append(update_task)
                try:
                    await wait_for_lock_waiter(
                        holder,
                        query_fragment="cron_schedules",
                        schema=schema,
                    )
                except BaseException:
                    update_task.cancel()
                    raise
            # Holder committed timezone='America/New_York'; update_task must now
            # compute 09:00 in America/New_York (not stale UTC).
            updated = await update_task
        finally:
            await cleanup_tasks(spawned)
            await holder.close()

        assert updated.timezone == "America/New_York"
        assert updated.cron_expr == "0 9 * * *"
        assert updated.next_fire_at.astimezone(ZoneInfo("America/New_York")).hour == 9
        assert updated.next_fire_at.astimezone(UTC).hour in (13, 14)

    async def test_concurrent_converge_schedule_preserves_single_row_and_stable_id(
        self,
        clean_jobs_app: JobsApp,
    ) -> None:
        backend = clean_jobs_app.backend
        fire = datetime.now(UTC) + timedelta(hours=1)
        args = ScheduleCreateArgs(
            actor="race_conv_actor",
            name="shared",
            cron_expr="*/10 * * * *",
            timezone="UTC",
            next_fire_at=fire,
            metadata={"static_payload": {"k": "v"}},
        )

        results = await asyncio.gather(*(backend.converge_schedule(args) for _ in range(8)))
        ids = {r.schedule.id for r in results}
        created_count = sum(1 for r in results if r.created)

        assert len(ids) == 1
        assert created_count == 1
        assert len(await backend.list_schedules(actor="race_conv_actor")) == 1

    async def test_update_schedule_fails_bounded_on_contended_row_lock(
        self,
        clean_jobs_app: JobsApp,
        module_pg_schema: ModulePgSchema,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Both mutating ``update_schedule`` branches (timing-lock ``FOR UPDATE``
        and plain ``UPDATE``) fail in bounded time with ``LockNotAvailableError``
        when another transaction holds a row lock on the target schedule."""
        backend = clean_jobs_app.backend
        assert isinstance(backend, PostgresBackend)
        schema = module_pg_schema.schema_name
        monkeypatch.setattr(clean_jobs_app.deps.settings, "dispatcher_command_timeout", 0.2)

        created = await backend.create_schedule(
            ScheduleCreateArgs(
                actor="lock_bound_actor",
                name="contended",
                cron_expr="0 3 * * *",
                timezone="UTC",
                next_fire_at=datetime.now(UTC) + timedelta(hours=2),
            )
        )

        holder = await asyncpg.connect(module_pg_schema.pg_dsn)
        try:
            async with holder.transaction():
                await holder.fetchrow(
                    f'SELECT id FROM "{schema}".cron_schedules WHERE id = $1 FOR UPDATE',  # noqa: S608  # Why: test-fixture schema identifier; id is $-bound
                    created.id,
                )
                for args in (
                    ScheduleUpdateArgs(timezone="America/New_York"),
                    ScheduleUpdateArgs(enabled=False),
                ):
                    started = time.monotonic()
                    with pytest.raises(asyncpg.LockNotAvailableError):
                        await backend.update_schedule(created.id, args)
                    elapsed = time.monotonic() - started
                    assert elapsed < 2.0, f"update_schedule waited too long on row lock: {elapsed}s"
        finally:
            await holder.close()

        # Once the lock is released, update_schedule succeeds cleanly.
        updated = await backend.update_schedule(
            created.id,
            ScheduleUpdateArgs(timezone="America/New_York"),
        )
        assert updated.timezone == "America/New_York"
