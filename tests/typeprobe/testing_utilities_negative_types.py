"""Static type checks for the public testing helpers (pyright + ty).

Run:  uv run --no-sync python tests/typeprobe/_gate.py

The package contract of ``taskq.testing`` carries four doors beyond the fakes
and assertion helpers: the DI test harness (``di_test_harness`` /
``DITestHarness``), the actor seeder (``seed_actors`` / ``reset_schema``), and
the two dispatch helpers. The green face below pins what a consumer can rely
on: the harness accepts a mapping or a sequence of refs, ``get[T]`` preserves
the registered type, and the seeder and dispatch helpers take an ``ActorRef``
plus the ``RetryKind`` vocabulary.

The red face pins what they must never accept silently: a harness result used
as the wrong type, a bare string where the actor collection belongs, a retry
kind outside the vocabulary, and a resolve target or passthrough shape no real
call produces. The template helpers' ``actors`` door is pinned the same way: a
name or ref sequence is clean on both checkers, while an int, mapping, bytes
value, or wrong-shaped element reds before any database is touched.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import assert_type

import asyncpg
from pydantic import BaseModel

from taskq import RetryKind, actor
from taskq.backend.postgres import PostgresBackend
from taskq.di import ProviderRegistry, Scope
from taskq.testing import (
    DITestHarness,
    FakeClock,
    InMemoryBackend,
    di_test_harness,
    enqueue_and_dispatch_memory,
    enqueue_and_dispatch_pg,
    reset_schema,
    seed_actors,
)
from taskq.testing.template import (
    create_migrated_scratch_db,
    ensure_migrated_template_db,
    migration_fingerprint,
    template_db_name,
)


class QueuePayload(BaseModel):
    key: str = "value"


class DispatchBudget:
    """LOOP-scoped provider the typed actor requires from the registry."""


@actor(name="typed_harness_actor", queue="billing")
async def typed_harness_actor(payload: QueuePayload, budget: DispatchBudget) -> None:
    del payload, budget


def build_registry() -> ProviderRegistry:
    registry = ProviderRegistry()
    registry.register_value(DispatchBudget, Scope.LOOP, DispatchBudget())
    return registry


def build_memory_backend() -> InMemoryBackend:
    return InMemoryBackend(FakeClock(datetime(2026, 1, 1, tzinfo=UTC)))


# ── Green face: documented consumer usage ────────────────────────────────


async def resolve_an_actor_ref_through_the_harness() -> None:
    """Green face: both actor shapes resolve an ``ActorRef``'s DI kwargs."""
    async with di_test_harness(build_registry(), actors=[typed_harness_actor]) as harness:
        assert_type(harness, DITestHarness)
        kwargs = await harness.resolve(typed_harness_actor)
        assert_type(kwargs, dict[str, object])
        budget = await harness.get(DispatchBudget)
        assert_type(budget, DispatchBudget)

    async with di_test_harness(
        build_registry(), actors={"typed": typed_harness_actor}, factory_timeout=1.0
    ) as mapped:
        await mapped.resolve(typed_harness_actor, passthrough={"extra": budget})


async def resolve_a_plain_callable_through_the_harness() -> None:
    """Green face: a bare callable resolves from the same registry."""

    async def load_budget(budget: DispatchBudget) -> DispatchBudget:
        return budget

    async with di_test_harness(build_registry()) as harness:
        await harness.resolve(load_budget)


async def seed_and_reset_actor_config_rows(conn: asyncpg.Connection) -> None:
    """Green face: refs and plain names mix in one seeding call."""
    await seed_actors(conn, "taskq_test", actors=[typed_harness_actor, "plain_actor"])
    await reset_schema(conn, "taskq_test", actors=[typed_harness_actor])
    await seed_actors(conn, "taskq_test")


async def dispatch_one_job_on_each_backend(
    backend: PostgresBackend,
    retry_kind: RetryKind,
) -> None:
    """Green face: both helpers take the actor's queue and a ``RetryKind``."""
    await enqueue_and_dispatch_pg(
        backend,
        actor=typed_harness_actor.name,
        queue=typed_harness_actor.queue,
        retry_kind=retry_kind,
    )
    await enqueue_and_dispatch_memory(
        build_memory_backend(),
        queue=typed_harness_actor.queue,
        retry_kind="non_retryable",
    )


async def derive_and_build_templates_for_a_custom_actor_set(admin_dsn: str) -> None:
    """Green face: names and refs mix, empty collections are accepted, and
    every template helper still returns the template's name."""
    assert_type(migration_fingerprint(actors=[typed_harness_actor, "plain_actor"]), str)
    assert_type(migration_fingerprint(actors=()), str)
    assert_type(migration_fingerprint(actors=None), str)
    assert_type(template_db_name(actors=(typed_harness_actor,)), str)
    assert_type(
        await ensure_migrated_template_db(admin_dsn, actors=["plain_actor"]),
        str,
    )
    assert_type(
        await create_migrated_scratch_db(
            admin_dsn, "tq_scratch_typed_actors", actors=[typed_harness_actor]
        ),
        str,
    )


# ── Red face ──────────────────────────────────────────────────────────────


async def a_harness_result_is_not_another_type() -> None:
    """The registry's type is the result's type: an int assignment must red."""
    async with di_test_harness(build_registry()) as harness:
        cost: int = await harness.get(
            DispatchBudget
        )  # MUST_ERROR(reportAssignmentType, invalid-assignment): get[T] returns the registered type
        del cost


async def pass_a_bare_string_as_the_actor_collection() -> None:
    """``actors`` is a collection of refs, never a single name string."""
    di_test_harness(
        build_registry(), actors="typed_harness_actor"
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): actors takes refs, not a name


async def dispatch_with_an_unknown_retry_kind() -> None:
    """A retry kind outside the ``RetryKind`` vocabulary must red."""
    await enqueue_and_dispatch_memory(
        build_memory_backend(), retry_kind="someday"
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): retry_kind is a RetryKind literal


async def resolve_something_that_is_not_a_target() -> None:
    """``resolve`` takes an ``ActorRef`` or a callable, not a payload value."""
    async with di_test_harness(build_registry()) as harness:
        await harness.resolve(
            42
        )  # MUST_ERROR(reportArgumentType, invalid-argument-type): resolve takes an ActorRef or a callable


async def resolve_with_a_pair_list_as_passthrough() -> None:
    """``passthrough`` is a name -> value mapping, not a pair list."""
    async with di_test_harness(build_registry()) as harness:
        await harness.resolve(
            typed_harness_actor, passthrough=[("extra", object())]
        )  # MUST_ERROR(reportArgumentType, invalid-argument-type): passthrough is a Mapping[str, object]


async def pass_wrong_actor_collections_to_the_template_helpers(admin_dsn: str) -> None:
    """``actors`` is a sequence of names or refs, never an int, mapping,
    bytes value, or an element of another type."""
    migration_fingerprint(
        actors=[42]
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): actors takes names or ActorRefs
    template_db_name(
        actors={"typed": typed_harness_actor}
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): actors is a sequence, not a mapping
    await ensure_migrated_template_db(
        admin_dsn, actors=42
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): actors is a sequence, not a scalar
    await create_migrated_scratch_db(
        admin_dsn, "tq_scratch_wrong_actors", actors=b"typed_harness_actor"
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): actors is a sequence of names or refs, not bytes
