from __future__ import annotations

"""Pytest fixtures for TaskQ test suites.

Blueprint anchor:  Defines fixtures that downstream tests
consume:

- **memory_jobs**, function-scoped, yields a fresh ``InMemoryBackend``.
- **jobs_app**, function-scoped, opens ``WorkerDeps`` + ``PostgresBackend``
  against the database named by the ``pg_dsn`` fixture.
- **actor_runner**, function-scoped, yields a callable that runs an actor
  function with a synthetic ``JobContext``.
- **backend_pair**, function-scoped, parametrised ``["memory", "pg"]``,
  yields a single ``Backend`` instance per param id.
- **module_pg_schema**, module-scoped, creates a per-file PG schema,
  applies migrations, seeds default data.  Drops the schema on module
  teardown.
- **module_redis_url**, module-scoped, assigns a unique Redis DB per
  test module via the invocation-wide, file-locked counter every worker
  shares (never reused).  FLUSHDB at setup AND again on module teardown.
- **clean_pg_conn**, function-scoped, truncates all tables (FK-safe
  CASCADE) then re-seeds default data within the module's PG schema.
  Returns a clean ``asyncpg.Connection``.
- **clean_jobs_app**, function-scoped, same truncate+seed as
  ``clean_pg_conn``, then opens ``WorkerDeps`` + ``PostgresBackend``
  against the module's schema.
- **clean_redis_url**, function-scoped, ``FLUSHDB`` on the module's
  Redis DB, returns the clean URL.
- **clean_redis_client**, function-scoped, returns a fresh
  ``redis.asyncio.Redis`` client connected to the module's DB.

These fixtures test at the Backend level (``write_cancel_request``), not
the ``JobsClient`` public API level.  ``JobsClient.cancel()`` is a thin
wrapper that calls ``write_cancel_request`` and returns a ``CancelResult``.
The ``memory_jobs`` fixture exposes ``InMemoryBackend`` directly so tests
can call ``write_cancel_request`` + ``tick_cancel_polling`` without
depending on ``JobsClient``.

Consumer contracts
------------------
**PG fixtures need a consumer-provided ``pg_dsn`` fixture.** The name is
part of the contract, ``jobs_app``, ``backend_pair``, ``module_pg_schema``
(and everything built on them) request it by name. Minimum scope is
``module``; it must point at a PostgreSQL cluster this test run owns
EXCLUSIVELY: schema names are stable across runs (hashes of module path /
node id) and fixture setup is DROP-first, so two concurrent runs sharing a
cluster drop each other's schemas. TaskQ's own suite defines ``pg_dsn`` in
``tests/conftest.py`` as a per-module database on a session-scoped container
pair shared by the xdist workers of ONE invocation (see
:mod:`taskq.testing._shared_containers`).

**Event-loop scope.** All async fixtures here use
``pytest_asyncio.fixture`` explicitly, so they work under both
``asyncio_mode = "auto"`` and ``"strict"``. The suite must also keep
pytest-asyncio's default loop scopes at ``module``
(``asyncio_default_fixture_loop_scope`` / ``asyncio_default_test_loop_scope``,
as TaskQ's own ``pyproject.toml`` sets): asyncpg pools and connections are
bound to the event loop that created them, so the module-scoped fixtures
(``module_pg_pool``, ``module_jobs_app``) and the tests consuming them must
share one loop per module.

**Redis DB budget.** The shared Dragonfly container is started with
``--dbnum 1024``: DB 0 is reserved for ad-hoc use and DBs 1-1023 are handed
out by the monotonic counter, never reused within the process (sharing
would let one consumer's FLUSHDB wipe another's mid-run state). Exhaustion
raises ``RuntimeError``.

**Crash cleanup.** The shared Postgres and Dragonfly containers belong to
ONE pytest invocation, every xdist worker of it shares them, and no other
invocation, of this repo or any other, can find or reuse them (per-invocation
state dir, :func:`taskq.testing._shared_containers.invocation_state_dir`;
references tracked by live holder pids in a per-invocation registry under a
filelock, containers pid-labelled, with a stale-leftover sweep on startup ,
see :mod:`taskq.testing._shared_containers`); Ryuk is disabled for them, so
crash cleanup relies on the pid-ownership sweep rather than the sidecar.
Because every schema/DB identifier is per-run unique, anything that does
survive is a resource-only leak, it can never collide with a future run's
names.

This is the only file in ``taskq.testing`` (besides the internal
:mod:`taskq.testing._shared_containers` machinery it uses) that may import
asyncpg, testcontainers, docker, filelock, and pytest, and only inside the
fixture definitions. ``InMemoryBackend`` and ``FakeClock`` modules remain
stdlib-only.
"""

import asyncio
import inspect
import os
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Iterator, Mapping
from contextlib import AsyncExitStack, asynccontextmanager, suppress
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any, NamedTuple, Protocol, cast
from uuid import UUID

import pytest
import pytest_asyncio
import structlog
from pydantic import BaseModel

from taskq._ids import new_job_id, new_uuid
from taskq.backend._protocol import JobId
from taskq.client._enqueuer import SubJobEnqueuer, parent_tags, resolve_job_lineage
from taskq.constants import ROOT_JOB_ID_METADATA_KEY
from taskq.obs import bind_job_context
from taskq.testing._shared_containers import (
    DRAGONFLY_IMAGE,
    DRAGONFLY_RESOURCE_FLAGS,
    creator_labels,
    invocation_state_dir,
    next_redis_logical_db,
    shared_service_pair,
    skip_test_without_docker,
    with_ephemeral_data,
)
from taskq.testing.clock import FakeClock
from taskq.testing.in_memory import InMemoryBackend, PassthroughPayload
from taskq.testing.job_context import JobContext
from taskq.testing.jobs import make_job_row
from taskq.testing.pg import (
    DEFAULT_ACTORS,
    _create_worker,  # pyright: ignore[reportPrivateUsage]  # Why: _create_worker is a shared test helper published by the testing module; private prefix scopes it within the testing package.
    create_workered_running_job,
    drop_schema_bounded,
    reset_schema,
    seed_actors,
)

if TYPE_CHECKING:
    import asyncpg
    from testcontainers.community.redis import RedisContainer

    from taskq.actor import ActorRef
    from taskq.backend import Backend
    from taskq.backend.postgres import PostgresBackend
    from taskq.worker.deps import WorkerDeps
else:
    WorkerDeps = PostgresBackend = Backend = object


if TYPE_CHECKING:

    class JobsApp(NamedTuple):
        deps: WorkerDeps  # type: ignore[valid-type]  # Why: WorkerDeps is only imported under TYPE_CHECKING; pyright cannot resolve the forward reference for the NamedTuple field annotation at runtime.
        backend: PostgresBackend  # type: ignore[valid-type]  # Why: PostgresBackend is only imported under TYPE_CHECKING; pyright cannot resolve the forward reference for the NamedTuple field annotation at runtime.

    class ModulePgSchema(NamedTuple):
        """Module-scoped PG schema reference returned by :func:`module_pg_schema`."""

        schema_name: str
        pg_dsn: str

else:

    class JobsApp(NamedTuple):
        deps: object
        backend: object

    class ModulePgSchema(NamedTuple):
        schema_name: str
        pg_dsn: str


__all__ = [
    "RUN_TOKEN_ENV_VAR",
    "TEST_REDIS_CONNECT_TIMEOUT_SECS",
    "ActorRunnerCallable",
    "JobsApp",
    "ModulePgSchema",
    "RedisContainerLike",
    "actor_runner",
    "backend_pair",
    "clean_jobs_app",
    "clean_pg_conn",
    "clean_redis_client",
    "clean_redis_url",
    "jobs_app",
    "killable_redis_container",
    "memory_jobs",
    "module_jobs_app",
    "module_pg_pool",
    "module_pg_schema",
    "module_redis_url",
    "pg_backend_on_throwaway_schema",
    "private_redis_url",
    "redis_container",
    "redis_url",
    "redis_url_for",
    "run_isolation_token",
    "worker_with_running_job",
]


# ── ActorRunnerCallable protocol ───────────────────────────────────────


class ActorRunnerCallable(Protocol):
    """Protocol for the callable yielded by the ``actor_runner`` fixture.

    ``actor_fn`` accepts a bare handler function or an
    :class:`~taskq.actor.ActorRef` (the decorated handle); the runner
    omits the ``ctx`` argument when the handler does not declare one,
    mirroring the production dispatch decision
    (``worker/dispatch.py`` reads ``actor_ref.wants_ctx``).

    ``payload`` is permissively typed: a :class:`pydantic.BaseModel`
    (typed actor payload) or a ``dict[str, object]`` / ``object`` that
    the runner wraps in a :class:`PassthroughPayload` model. The
    ``JobContext.payload`` handed to the actor is always a
    :class:`pydantic.BaseModel` per the locked architecture; the
    coercion happens here so test authors don't have to declare a model
    for ad-hoc payloads.
    """

    async def __call__(
        self,
        actor_fn: Callable[..., object] | ActorRef[Any, Any],
        payload: BaseModel | dict[str, object] | object,
        *,
        backend: InMemoryBackend,
        job_id: JobId | UUID | None = ...,
        attempt: int = ...,
        claim_epoch: int = ...,
        snooze_count: int = ...,
        cancel_event: asyncio.Event | None = ...,
        parent_id: JobId | UUID | None = ...,
        root_job_id: JobId | UUID | None = ...,
        actor: str = ...,
        queue: str = ...,
        **deps: object,
    ) -> object: ...


# ── memory_jobs ─────────────────────────────────────────────────────────


@pytest_asyncio.fixture
async def memory_jobs() -> AsyncIterator[InMemoryBackend]:
    """Yield a fresh ``InMemoryBackend`` with a ``FakeClock`` starting at
    ``datetime(2025, 1, 1, 0, 0, 0, tzinfo=UTC)``.  Default cancellation
    and cleanup grace from ``InMemoryBackend.__init__`` (30s each).
    No teardown beyond GC (fully isolated per fixture instance, each call
    constructs a new backend and clock; nothing is shared at module level).
    """
    clock = FakeClock(start=datetime(2025, 1, 1, tzinfo=UTC))
    backend = InMemoryBackend(clock=clock)
    for actor in DEFAULT_ACTORS:
        backend.register_actor_config(actor=actor)
    yield backend


# ── actor_runner ────────────────────────────────────────────────────────


def _handler_call_shape(fn: Callable[..., object]) -> tuple[bool, frozenset[str] | None]:
    """Decide how the ``actor_runner`` fixture may call handler *fn*.

    Returns ``(wants_ctx, declared_deps)``. Mirrors the real dispatch
    decision (``worker/dispatch.py`` reads ``actor_ref.wants_ctx`` and
    injects only the dependency parameters the handler declared):

    - An :class:`~taskq.actor.ActorRef` carries the decorator's own
      decision in ``wants_ctx`` and its declared DI surface in
      ``dependencies``; both are read duck-typed so this module never
      imports ``taskq.actor`` at runtime (the driver-free testing
      boundary).
    - A bare handler function is inspected: a parameter named ``ctx``
      (or annotated with ``JobContext``) means the handler wants the
      context, any other named parameter is a DI dependency the fixture
      may fill from ``**deps``.
    - ``declared_deps`` is ``None`` when the callable cannot be
      inspected; the fixture then injects no DI kwargs instead of
      guessing a signature it cannot see.
    """
    wants_attr = getattr(fn, "wants_ctx", None)
    if isinstance(wants_attr, bool):
        dependencies = getattr(fn, "dependencies", None)
        deps_map = cast("dict[str, object]", dependencies) if isinstance(dependencies, dict) else {}
        declared: frozenset[str] = frozenset(deps_map)
        return wants_attr, declared

    try:
        sig = inspect.signature(fn)
    except (TypeError, ValueError):
        return True, None

    wants_ctx = False
    dep_names: set[str] = set()
    for name, param in sig.parameters.items():
        if name == "payload":
            continue
        if name == "ctx" or "JobContext" in str(param.annotation):
            wants_ctx = True
        elif param.kind is not param.VAR_KEYWORD:
            dep_names.add(name)
    return wants_ctx, frozenset(dep_names)


def _lineage_marker_value(value: object) -> object:
    """Format a UUID for row metadata while preserving non-UUID runtime values verbatim."""
    return str(value) if isinstance(value, UUID) else value


@pytest.fixture
def actor_runner() -> ActorRunnerCallable:
    """Yield a callable that constructs a synthetic ``JobContext`` and
    calls ``actor_fn(payload, ctx)``, or ``actor_fn(payload)`` when the
    handler declares no ``ctx`` parameter (a bare ``payload``-only
    handler, or an :class:`~taskq.actor.ActorRef` whose ``wants_ctx`` is
    false; calling a no-ctx actor with a context raises ``TypeError`` in
    production, so the fixture must mirror that contract).

    Accepts ``cancel_event`` to test cancellation paths and ``**deps``
    to forward ad-hoc keyword-injected collaborators (e.g. stub HTTP
    clients or database sessions) directly to ``actor_fn`` without
    wiring the full DI scope hierarchy. Only the dependency parameters
    the handler declared are injected as keyword arguments (the same
    selectivity as the production DI pass); the full ``deps`` mapping is
    also available to the actor as ``ctx.deps``.

    ``parent_id`` / ``root_job_id`` state the fan-out lineage the context
    reports: a real worker derives both from the claimed row, the fixture
    has no row to derive them from, so a test simulating a descendant
    passes them explicitly (both default to ``None``, a standalone job).
    The same simulated row scopes ``ctx.jobs``: a root's children use its
    ``job_id`` as their root, a descendant's inherit ``root_job_id``, and a
    legacy child's carry no root.
    """

    async def run_actor(
        actor_fn: Callable[..., object] | ActorRef[Any, Any],
        payload: BaseModel | dict[str, object] | object,
        *,
        backend: InMemoryBackend,
        job_id: JobId | UUID | None = None,
        attempt: int = 1,
        # The same one-claim default attempt carries: a fresh dispatch
        # hands the actor attempt 1 and epoch 1, so the context's epoch
        # fence is satisfiable against a row the fixture's caller just
        # dispatched. A caller that overrides either value must keep the
        # pair consistent with the row it dispatched (fences compare the
        # epoch for equality; a stale one no-ops the terminal write).
        claim_epoch: int = 1,
        snooze_count: int = 0,
        cancel_event: asyncio.Event | None = None,
        parent_id: JobId | UUID | None = None,
        root_job_id: JobId | UUID | None = None,
        actor: str = "test_actor",
        queue: str = "default",
        **deps: object,
    ) -> object:
        jid: JobId = JobId(job_id) if job_id is not None else new_job_id()
        evt = cancel_event or asyncio.Event()
        backend.register_cancel_event(jid, evt)

        # Coerce arbitrary payload shapes into BaseModel, the production
        # JobContext requires P: BaseModel. Real test payloads (BaseModel
        # instances) pass through; raw dicts and other shapes get wrapped
        # in the permissive PassthroughPayload (extra="allow").
        ctx_payload: BaseModel
        if isinstance(payload, BaseModel):
            ctx_payload = payload
        elif isinstance(payload, dict):
            ctx_payload = PassthroughPayload.model_validate(payload)
        else:
            ctx_payload = PassthroughPayload.model_validate({"value": payload})

        # Derive attempt and child lineage through the production row parser
        # so the fixture shares the exact canonical-marker and legacy-child
        # semantics with the worker.
        simulated_parent_id = JobId(parent_id) if parent_id is not None else None
        simulated_metadata: dict[str, object] = (
            {ROOT_JOB_ID_METADATA_KEY: _lineage_marker_value(root_job_id)}
            if root_job_id is not None
            else {}
        )
        simulated_row = replace(
            make_job_row(attempt=attempt, actor=actor, queue=queue),
            id=jid,
            parent_id=simulated_parent_id,
            metadata=simulated_metadata,
        )
        lineage = resolve_job_lineage(simulated_row)

        ctx: JobContext[BaseModel] = JobContext(
            job_id=jid,
            actor=actor,
            queue=queue,
            attempt=attempt,
            claim_epoch=claim_epoch,
            snooze_count=snooze_count,
            payload=ctx_payload,
            cancel_event=evt,
            worker_id=backend._worker_id,  # type: ignore[reportPrivateUsage]  # Why: fixture is an owned helper; _worker_id is private to InMemoryBackend but readable here for JobContext construction
            parent_id=simulated_row.parent_id,
            root_job_id=lineage.root_job_id,
            # Why a marker for worker_pool: SubJobEnqueuer only None-checks
            # the pool (the gate on its autonomous fallback arm, which
            # writes through the backend and never dereferences it); the
            # in-memory backend has no asyncpg pool, and without the
            # marker every ctx.jobs.enqueue would raise "ctx.jobs is only
            # available inside an actor body".
            jobs=SubJobEnqueuer(
                loop_scope_resolved=None,
                worker_pool=object(),  # type: ignore[arg-type]  # Why: SubJobEnqueuer only None-checks the pool, it gates its autonomous fallback arm which writes through the backend and never dereferences it; the in-memory backend has no asyncpg pool.
                backend=backend,
                idempotency_max_bytes=backend._idempotency_max_bytes,  # type: ignore[reportPrivateUsage]  # Why: fixture is an owned helper forwarding the backend's configured idempotency bound.
            ),
            log=bind_job_context(
                structlog.get_logger("taskq.testing.actor_runner"),
                job_id=jid,
                actor=actor,
                queue=queue,
                attempt=attempt,
                identity_key=None,
                trace_id="",
            ),
            deps=deps if deps else None,
        )

        wants_ctx, declared_deps = _handler_call_shape(actor_fn)
        call_deps = (
            {name: deps[name] for name in declared_deps if name in deps}
            if declared_deps is not None
            else {}
        )
        # An ActorRef's handler declares a typed payload model, so it is
        # handed the coerced BaseModel the production worker would pass;
        # a bare test function keeps the historic raw-payload shape.
        ref_like = isinstance(getattr(actor_fn, "wants_ctx", None), bool)
        # Why the cast: the earlier payload-shape narrowing leaves the
        # parameter's residual union partially unknown (dict[Unknown]);
        # the fixture only needs the top type here.
        payload_arg: object = cast("object", ctx_payload if ref_like else payload)
        with parent_tags((), job_id=jid, root_job_id=lineage.children_root_job_id):
            if wants_ctx:
                # Why the ignore: an ActorRef's __call__ declares
                # JobContext[Any] for the ctx parameter and that generic is
                # invariant, so the fixture's JobContext[BaseModel] cannot be
                # proven assignable even though the runtime contract is exact.
                result: object = actor_fn(payload_arg, ctx, **call_deps)  # type: ignore[arg-type]  # Why: see comment above.
            else:
                result = actor_fn(payload_arg, **call_deps)
            if isinstance(result, Awaitable):
                result = await cast(Awaitable[object], result)
        return result

    return run_actor


# ── PG helper (shared by jobs_app, clean_jobs_app, and backend_pair) ───


@asynccontextmanager
async def pg_backend_on_throwaway_schema(
    pg_dsn: str,
    *,
    prefix: str,
    settings_overrides: Mapping[str, str] | None = None,
    migration_target: str | None = None,
) -> AsyncGenerator[JobsApp]:
    """A ``JobsApp`` on a schema of its own, dropped when the block exits.

    For tests that mutate the SCHEMA rather than its rows (``ALTER COLUMN``,
    ``ADD COLUMN``): a module-scoped schema carries that DDL into every later
    test in the file, which is how a later test stops exercising the branch it
    names and starts passing vacuously. The name is ``<prefix>_<base62>`` so the
    migration ledger, the NOTIFY channel derivation and the drop's ``CASCADE``
    stay short and unique; the drop runs even when the block raises.

    ``migration_target`` stops the chain at one historical checkpoint (a
    ``{version}_{seq}`` key), which is how a test builds the schema shape a
    pre-``target`` deployment actually ran.
    """
    import asyncpg

    from taskq._ids import new_base62

    schema_name = f"{prefix}_{new_base62()}".lower()
    try:
        stack, deps, backend = await _open_pg_backend(
            pg_dsn,
            schema_name=schema_name,
            settings_overrides=settings_overrides,
            migration_target=migration_target,
        )
        try:
            yield JobsApp(deps=deps, backend=backend)
        finally:
            await stack.aclose()
    finally:
        # Setup can fail after migrations but before the block yields, and pool
        # teardown can fail after it: neither path may strand the mutated schema.
        # A vanished database (the ``pg_dsn`` fixture's teardown ran first) took
        # the schema with it, so there is nothing to drop.
        with suppress(asyncpg.InvalidCatalogNameError):
            await drop_schema_bounded(pg_dsn, schema_name)


async def _open_pg_backend(
    pg_dsn: str,
    schema_name: str,
    *,
    settings_overrides: Mapping[str, str] | None = None,
    migration_target: str | None = None,
) -> tuple[AsyncExitStack, WorkerDeps, PostgresBackend]:
    """Open WorkerDeps + PostgresBackend against the PG container.

    Returns ``(stack, deps, backend)`` where *stack* is an
    :class:`AsyncExitStack` that the caller must close (LIFO teardown
    closes pools), *deps* is a ``WorkerDeps`` instance, and *backend*
    is a ``PostgresBackend`` instance.

    Performs: settings construction → schema drop/recreate → migrations →
    pool open → backend construction.

    ``settings_overrides`` rides into :func:`make_integration_settings_dict`
    for callers whose test asserts state, not timing, and so must not
    inherit the blitz heartbeat defaults' tight client-side command
    timeout (a timing test wants that bound; a load-flaky one drowns in
    it under parallel CI).

    Heavy imports (asyncpg, WorkerSettings, PostgresBackend, etc.) are
    done inside this function to keep the module-level import surface
    stdlib-only.
    """
    import asyncpg

    from taskq.backend.clock import SystemClock
    from taskq.backend.postgres import PostgresBackend
    from taskq.migrate import apply_pending
    from taskq.settings import WorkerSettings

    # 1. Build settings with fast integration-test defaults (blitz heartbeat,
    #    minimal grace periods) so test timeouts are bounded.
    from taskq.testing.settings import make_integration_settings_dict
    from taskq.worker.deps import open_worker_deps

    settings = WorkerSettings.load_from_dict(
        make_integration_settings_dict(pg_dsn, **(settings_overrides or {}))
    )
    # Override schema name, make_integration_settings_dict defaults to a
    # per-call unique name, but these fixtures manage the schema lifecycle
    # themselves (drop/migrate/seed) under a caller-chosen name.
    settings.schema_name = schema_name

    # 2. Open connection, drop schema, apply migrations
    conn = await asyncpg.connect(str(settings.pg_dsn))
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{settings.schema_name}" CASCADE')
        await apply_pending(conn, schema=settings.schema_name, target=migration_target)
        await seed_actors(conn, settings.schema_name)
    finally:
        await conn.close()

    # 3. DSN narrowing, direct DSN is guaranteed set after post_load
    assert settings.pg_dsn_direct is not None  # post-load guarantee

    # 4. Open WorkerDeps via AsyncExitStack for proper lifo teardown.
    #    If PostgresBackend construction fails after entering the context,
    #    we close the stack before re-raising so asyncpg pools are not leaked.
    stack = AsyncExitStack()
    deps: WorkerDeps = await stack.enter_async_context(open_worker_deps(settings))

    try:
        # 5. Coerce float seconds to timedelta (research)
        cancellation_grace = timedelta(seconds=deps.settings.cancellation_grace_period)
        cleanup_grace = timedelta(seconds=deps.settings.cleanup_grace_period)

        # 6. Construct backend
        backend: PostgresBackend = PostgresBackend(
            deps,
            clock=SystemClock(),
            cancellation_grace_period=cancellation_grace,
            cleanup_grace_period=cleanup_grace,
        )
    except BaseException:
        await stack.aclose()
        raise

    return stack, deps, backend


# ── _open_two_pg_workers ────────────────────────────────────────────────


@asynccontextmanager
async def _open_two_pg_workers(  # type: ignore[reportUnusedFunction]  # Why: module-private helper consumed by downstream test modules (two-pod integration and chaos tests)
    pg_dsn: str,
    *,
    schema: str,
) -> AsyncGenerator[
    tuple[
        tuple[AsyncExitStack, WorkerDeps, PostgresBackend, UUID],
        tuple[AsyncExitStack, WorkerDeps, PostgresBackend, UUID],
    ],
    None,
]:
    """Open two WorkerDeps instances against the same PG container for
    two-pod election and chaos scenarios.

    Each pod gets an independent ``WorkerDeps`` + ``PostgresBackend``
    with its own pools, ``leader_conn``, ``is_leader`` event, and
    ``worker_id``. Both pods share the same migrated schema. The helper
    does not start the leader loops, callers construct
    ``MaintenanceLeader`` themselves with different initial states.

    Teardown is LIFO on one ``AsyncExitStack``: pod B's pools close, then
    pod A's, then the schema is dropped.

    Used by integration tests for two-pod races and chaos kill scenarios.
    """
    import asyncpg

    from taskq.backend.clock import SystemClock
    from taskq.backend.postgres import PostgresBackend
    from taskq.migrate import apply_pending
    from taskq.settings import WorkerSettings
    from taskq.worker.deps import open_worker_deps

    settings = WorkerSettings.load_from_dict(
        {
            "pg_dsn": pg_dsn,
            "schema_name": schema,
        }
    )

    conn = await asyncpg.connect(str(settings.pg_dsn))
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{settings.schema_name}" CASCADE')
        await apply_pending(conn, schema=settings.schema_name)
    finally:
        await conn.close()

    assert settings.pg_dsn_direct is not None

    worker_id_a = new_uuid()
    worker_id_b = new_uuid()

    # Pod A
    stack_a = AsyncExitStack()
    deps_a: WorkerDeps = await stack_a.enter_async_context(open_worker_deps(settings))
    try:
        cancellation_grace = timedelta(seconds=deps_a.settings.cancellation_grace_period)
        cleanup_grace = timedelta(seconds=deps_a.settings.cleanup_grace_period)
        backend_a: PostgresBackend = PostgresBackend(
            deps_a,
            clock=SystemClock(),
            cancellation_grace_period=cancellation_grace,
            cleanup_grace_period=cleanup_grace,
        )
    except BaseException:
        await stack_a.aclose()
        raise

    # Pod B
    stack_b = AsyncExitStack()
    deps_b: WorkerDeps = await stack_b.enter_async_context(open_worker_deps(settings))
    try:
        cancellation_grace = timedelta(seconds=deps_b.settings.cancellation_grace_period)
        cleanup_grace = timedelta(seconds=deps_b.settings.cleanup_grace_period)
        backend_b: PostgresBackend = PostgresBackend(
            deps_b,
            clock=SystemClock(),
            cancellation_grace_period=cancellation_grace,
            cleanup_grace_period=cleanup_grace,
        )
    except BaseException:
        await stack_b.aclose()
        await stack_a.aclose()
        raise

    # One stack owns the whole unwind so the LIFO contract holds on every
    # exit path: callbacks run in reverse push order and each runs even if
    # an earlier one raised, so both pods' pools close (stack_b, then
    # stack_a) before the schema drop runs last.
    teardown = AsyncExitStack()
    teardown.push_async_callback(drop_schema_bounded, str(settings.pg_dsn), settings.schema_name)
    teardown.push_async_callback(stack_a.aclose)
    teardown.push_async_callback(stack_b.aclose)

    try:
        # Create worker rows (both must exist before leader upsert, FK constraint)
        async with deps_a.dispatcher_pool.acquire() as conn_a:
            await _create_worker(conn_a, settings.schema_name, worker_id_a)
        async with deps_b.dispatcher_pool.acquire() as conn_b:
            await _create_worker(conn_b, settings.schema_name, worker_id_b)

        yield (
            (stack_a, deps_a, backend_a, worker_id_a),
            (stack_b, deps_b, backend_b, worker_id_b),
        )
    finally:
        await teardown.aclose()


# ── jobs_app ───────────────────────────────────────────────────────────


@pytest_asyncio.fixture
async def jobs_app(pg_dsn: str, request: pytest.FixtureRequest) -> AsyncIterator[JobsApp]:
    """Yield a :class:`JobsApp` named tuple ``(deps, backend)`` against the
    database named by the consumer-provided ``pg_dsn`` fixture.

    Access the fields as ``jobs_app.deps`` and ``jobs_app.backend`` instead
    of unpacking, the named-tuple interface is clearer and type-safe.

    Per-test isolation: drops the schema CASCADE before each test (schema
    name is hashed from the test's own node id via
    :func:`_schema_name_from_test`, so distinct tests never share a schema),
    applies migrations, opens pools, constructs the backend.  Teardown via
    ``AsyncExitStack`` unwind closes pools; the schema is dropped at the
    next invocation's setup for the same test, same pattern as ``pg_conn``.
    """
    stack, deps, backend = await _open_pg_backend(
        pg_dsn, schema_name=_schema_name_from_test(request)
    )
    try:
        yield JobsApp(deps=deps, backend=backend)
    finally:
        await stack.aclose()


# ── backend_pair ───────────────────────────────────────────────────────


@pytest_asyncio.fixture(params=["memory", "pg"], ids=["memory", "pg"])
async def backend_pair(request: pytest.FixtureRequest) -> AsyncIterator[Backend]:
    """Yield a single ``Backend`` instance per parametrize id.

    - ``memory``: same construction as ``memory_jobs``.
    - ``pg``: requires a consumer-provided ``pg_dsn`` fixture (see the
      module docstring) plus migrations; reuses the same settings /
      migration sequence via :func:`_open_pg_backend`.  Returns the
      ``PostgresBackend`` instance.

    Tests using this fixture must be marked ``@pytest.mark.integration``
    so the PG branch does not run in the unit tier.  The guard below
    enforces this: the ``pg`` param is automatically skipped when the
    test lacks ``@pytest.mark.integration``, preventing testcontainers
    from booting during unit-only runs.

    ``pg_dsn`` is resolved lazily via ``request.getfixturevalue`` only
    inside the ``pg`` branch (after the integration-marker check) so
    the ``memory`` variant never triggers the ``pg_dsn`` fixture
    chain and stays container-free.
    """
    if request.param == "memory":
        clock = FakeClock(start=datetime(2025, 1, 1, tzinfo=UTC))
        backend: Backend = InMemoryBackend(clock=clock)
        for actor in DEFAULT_ACTORS:
            backend.register_actor_config(actor=actor)
        yield backend
    else:
        if not request.node.get_closest_marker("integration"):
            pytest.skip("PG backend requires @pytest.mark.integration")
        pg_dsn: str = request.getfixturevalue("pg_dsn")
        stack, _deps, pg_backend = await _open_pg_backend(
            pg_dsn, schema_name=_schema_name_from_test(request)
        )
        try:
            yield pg_backend
        finally:
            await stack.aclose()


# ── Redis container fixtures ───────────────────────────────────────────────

# Dragonfly image and startup flags live in ``taskq.testing._shared_containers``
# (``DRAGONFLY_IMAGE``, ``DRAGONFLY_RESOURCE_FLAGS``), the single source of truth
# shared by the shared-session pair and the disposable killable container below;
# see that module for the pinning and resource-sizing rationale.


class RedisContainerLike(Protocol):
    """The ``RedisContainer`` surface ``redis_url_for`` needs, structural, so both
    the real testcontainers object (``killable_redis_container``) and the shared-pair
    shim (``redis_container``) satisfy it."""

    def get_container_host_ip(self) -> str: ...

    def get_exposed_port(self, port: int) -> int: ...


@dataclass(frozen=True, slots=True)
class _RedisContainerShim:
    """Minimal shim matching the interface ``redis_url_for`` needs:
    ``get_container_host_ip`` and ``get_exposed_port``. Wraps the SHARED Dragonfly
    (one container per pytest invocation, shared by every xdist worker of it, see
    :mod:`taskq.testing._shared_containers`) so tests that take ``redis_container``
    as a fixture parameter work without starting a per-worker container.
    ``state_dir`` carries the invocation's state directory so the logical-DB
    allocator can draw from the invocation's counter (see ``next_redis_logical_db``).
    """

    host: str
    port: int
    state_dir: Path

    def get_container_host_ip(self) -> str:
        return self.host

    def get_exposed_port(self, port: int) -> int:
        # Why *port* is ignored: this shim stands in for a
        # testcontainers container object, whose callers ask for the host
        # mapping of a given container port. The shared container
        # publishes exactly one port, already resolved into self.port, so
        # the lookup is constant, but the parameter must stay for callers
        # written against the real testcontainers interface.
        return self.port


@pytest.fixture(scope="session")
def redis_container(tmp_path_factory: pytest.TempPathFactory) -> Iterator[_RedisContainerShim]:
    """One shared Dragonfly (Redis-compatible) container per pytest invocation ,
    every xdist worker of it, and no other invocation of any repo.

    Backs onto :func:`taskq.testing._shared_containers.shared_service_pair` (file
    lock + per-invocation holder registry under the invocation's state dir, see
    :func:`taskq.testing._shared_containers.invocation_state_dir`): the first
    worker to take the lock boots the pair (``--dbnum 1024`` so every consumer ,
    module or test function, across ALL workers of the invocation, gets its own
    logical DB; sharing would let one consumer's FLUSHDB wipe another's mid-run
    state); later workers reuse it; the last worker to finish removes it. The
    shim exposes ``get_container_host_ip`` / ``get_exposed_port`` so
    ``redis_url_for(redis_container, db)`` keeps working unchanged. Skips
    with a reason (never errors) when the Docker daemon is unreachable.
    """
    skip_test_without_docker()
    state_dir = invocation_state_dir(tmp_path_factory)
    with shared_service_pair(state_dir) as services:
        yield _RedisContainerShim(
            host=services.redis_host, port=services.redis_port, state_dir=state_dir
        )


@pytest.fixture
def killable_redis_container() -> Iterator[RedisContainer]:
    """Function-scoped disposable Dragonfly for chaos tests that stop/restart Redis.

    Chaos tests must never stop the shared container (``redis_container``) ,
    every worker of the run shares it, and a slow restart leaks failures into
    unrelated tests. Each kill test gets its own container (~1s boot). The
    ownership labels (``creator_labels``) keep a crashed run's leftovers
    sweepable, Ryuk is disabled process-wide by the shared-container machinery
    (see :mod:`taskq.testing._shared_containers`), so labeling is what lets the
    next run's stale sweep remove these once their owner pids are dead.
    Its ``/data`` directory is a tmpfs (``with_ephemeral_data``), so a restart
    comes back with an EMPTY data directory by design: a test that needs keys to
    survive a broker restart is not a fit for this fixture.
    Skips with a reason (never errors) when the Docker daemon is unreachable.
    """
    skip_test_without_docker()
    from testcontainers.community.redis import RedisContainer

    with with_ephemeral_data(
        RedisContainer(image=DRAGONFLY_IMAGE)
        .with_command(DRAGONFLY_RESOURCE_FLAGS)
        .with_kwargs(labels=creator_labels())
    ) as rc:
        yield rc


def redis_url_for(container: RedisContainerLike, db: int = 0) -> str:
    """Build a ``redis://host:port/{db}`` URL for *container*.

    Accepts anything with the ``RedisContainer`` host/port surface, the real
    testcontainers object or the shared-pair shim.
    """
    host = container.get_container_host_ip()
    port = container.get_exposed_port(6379)
    return f"redis://{host}:{port}/{db}"


@pytest.fixture
def redis_url(redis_container: _RedisContainerShim) -> str:
    """Per-test Redis URL with a UNIQUE logical DB, a guaranteed clean slate.

    Each test function gets its own DB (never reused within the invocation), so no
    setup/teardown flushing is needed and no two tests can observe each other's
    keys. DB indices are drawn from the invocation's counter (see
    ``next_redis_logical_db``) so consumers on different xdist workers can never
    collide inside the one shared Dragonfly.

    Tenancy contract (what MAY run here, and what MUST not)
    -------------------------------------------------------
    ``redis_url`` (and the SHARED Dragonfly behind it) is one broker for every
    redis-marked test of the invocation across all xdist workers. A test may
    keep it as its broker only if ALL of these hold:

    * every command is scoped to the test's own logical DB (get/set/eval/
      subscribe on unique keys and channels) — no broker-GLOBAL command
      (``CLIENT PAUSE``/``CLIENT KILL``/``CONFIG``/``FLUSHALL``/restart), which
      hits every co-tenant's connection at once;
    * no assertion measures broker latency (a PING budget, a fanout deadline) —
      a co-tenant's stall band lands on the shared broker and reds the
      assertion without any defect in the code under test;
    * no assertion depends on wall-clock boundary timing measured across
      broker round trips — the same stall band shifts the boundary.

    Everything else (chaos kills/restarts, ``CLIENT PAUSE`` scenarios, ping
    assertions, pub/sub fanout- and boundary-timing pins) takes
    :func:`private_redis_url` — a per-test disposable Dragonfly, ~1s boot, the
    same image and flags as the shared pair. The historical record: every
    cross/extras-leg "weather" red of this class (the subscriber wake, the
    ping pins, the attack478 ``CLIENT PAUSE``) was the shared broker's
    co-tenancy, and every fix that patched one test's budget found the next
    exposed test in the following run. The durable fix is tenancy
    discipline, not budget inflation.
    """
    return redis_url_for(redis_container, db=_next_redis_db(redis_container))


@pytest.fixture
def private_redis_url(killable_redis_container: RedisContainer) -> str:
    """Per-test PRIVATE Dragonfly URL — for every test the shared pair must not host.

    This is the ``killable_redis_container`` + ``redis_url_for`` idiom as a
    drop-in URL fixture: one function-scoped container (``creator_labels()``
    ownership tags, same image/flags as the shared pair, ~1s boot), DB 0, and
    no co-tenants — not even a sibling test on another xdist worker. A test on
    ``private_redis_url`` may pause it, kill it, time its replies, and assert
    fanout deadlines: whatever it does to this broker, it does to NOBODY else,
    and a stall band on the shared pair cannot reach its assertions.

    Consumers: the ``CLIENT PAUSE`` conservation attacks, the ping-budget
    pins, the pub/sub fanout-timing pins, the skew-proxy crossings, and the
    wall-clock boundary pins — see the tenancy contract on :func:`redis_url`
    for the line between the two brokers.
    """
    return redis_url_for(killable_redis_container, db=0)


# ── Redis DB counter ──────────────────────────────────────────────────────

# One logical DB per consumer (test module or test function) across every xdist
# worker of the invocation; the shared container runs --dbnum 1024. Allocation and
# the never-reuse rule live in ``taskq.testing._shared_containers.next_redis_logical_db``
# (file-backed under the pair's lock, a per-process counter would hand the same
# DB to different workers' consumers on the shared container).


def _next_redis_db(container: _RedisContainerShim) -> int:
    """Next never-reused logical DB id on the shared Dragonfly (1-1023)."""
    return next_redis_logical_db(container.state_dir)


# ── Per-run isolation token ────────────────────────────────────────────────

RUN_TOKEN_ENV_VAR = "TASKQ_TEST_RUN_TOKEN"  # noqa: S105 # Why: env-var name, not a credential; the value it names carries a per-run isolation label (basetemp dir / xdist worker id).


def run_isolation_token() -> str:
    """The token mixed into every hashed per-module/per-test database and schema
    name: the conftest-published per-invocation token (the invocation-unique
    basetemp PATH - the numbered invocation dir plus the xdist worker's own
    subdirectory, so it is invocation-unique and worker-distinct and distinct
    from any subprocess pytest's own fresh numbered dir), ``master`` as a
    last-resort fallback (direct library use outside this repo's conftest).

    The token's essential job is WITHIN one invocation: the shared pair
    serves every xdist worker of it, and two workers hashing the same module
    or node id must not land the same database or schema on that one pair ,
    each worker's ``DROP DATABASE ... WITH (FORCE)`` / ``DROP SCHEMA ... CASCADE``
    would kill the other's live pools mid-test. and ACROSS sessions sharing
    one cluster: a parent session and its own subprocess pytest (the scratch
    runs) both publish a token, and the basetemp path keeps the child's
    names off the parent's (the mutual-drop class's root fix - see
    tests/conftest.py::_publish_run_isolation_token).

    Invocation-uniqueness of the token (the conftest publishes the
    invocation-unique basetemp dir name, e.g. ``pytest-41``) and the
    ``master`` fallback are defense-in-depth, not the isolation mechanism:
    the pair itself is per-invocation
    (:func:`taskq.testing._shared_containers.invocation_state_dir`), so two
    invocations' names can never land in one cluster. If that pair isolation
    ever regressed, per-invocation tokens would still keep the runs' names
    distinct on whatever they ended up sharing, mutual clobbering could not
    silently return.
    """
    token = os.environ.get(RUN_TOKEN_ENV_VAR)
    if token:
        return token
    return os.environ.get("PYTEST_XDIST_WORKER", "master")


def _schema_name_from_test(request: pytest.FixtureRequest) -> str:
    """Derive a unique, lowercase schema name from the test's node id.

    Used by function-scoped PG fixtures (``jobs_app``, ``backend_pair``)
    that must not share a schema across different tests within the same
    xdist worker, the worker id alone is not a valid isolation key since
    many test functions run sequentially within one worker process.  Hashed
    for the same 13-char PostgreSQL identifier / NOTIFY-channel budget as
    :func:`_schema_name_from_module`.

    The run token (see :func:`run_isolation_token`) prefixes the hash input
    so two workers of one invocation hashing the same node id never collide
    on one schema in the invocation's shared-pair database; the invocation
    leg of the token is defense-in-depth (the pair is per-invocation, so
    other invocations' names live in other clusters).
    """
    import hashlib

    token = run_isolation_token()
    nodeid: str = request.node.nodeid.replace(".", "_").replace("/", "_").lower()  # pyright: ignore[reportUnknownVariableType]  # Why: pytest.FixtureRequest types are incomplete; return value is always a str.
    return "tq_" + hashlib.md5(f"{token}_{nodeid}".encode()).hexdigest()[:10]  # noqa: S324 # Why: non-cryptographic hash for test schema naming; collisions across test nodeids are negligible with 10 hex chars.


def _schema_name_from_module(request: pytest.FixtureRequest) -> str:
    """Derive a unique, lowercase schema name from the test module path.

    Module names are hashed to a short fixed width so that the schema
    identifier itself stays under PostgreSQL's 63-char limit whatever the
    module path (NOTIFY channels no longer constrain it: they embed a hash
    of the schema, not the schema).

    The run token (see :func:`run_isolation_token`), the xdist worker id
    under xdist, the per-invocation token in serial runs, is incorporated
    into the hash input so that the same module never collides across
    parallel workers or concurrent serial invocations.
    """
    import hashlib

    token = run_isolation_token()
    full = request.module.__name__.replace(".", "_").replace("/", "_").lower()  # pyright: ignore[reportUnknownVariableType]  # Why: pytest.FixtureRequest types are incomplete; return value is always a str.
    # Always hash (with token): hashing guarantees both uniqueness across
    # workers and a bounded identifier length.
    return "tq_" + hashlib.md5(f"{token}_{full}".encode()).hexdigest()[:10]  # noqa: S324 # Why: non-cryptographic hash for test schema naming; collisions across ~100 test modules are negligible with 10 hex chars.


# ── Module-scoped PG schema ─────────────────────────────────────────────


@pytest_asyncio.fixture(scope="module")
async def module_pg_schema(
    request: pytest.FixtureRequest,
    pg_dsn: str,
) -> AsyncIterator[ModulePgSchema]:
    """Module-scoped PG schema: create once per test file, truncate per test.

    Derives a unique schema name from the test module, applies migrations,
    seeds default actor_config rows.  Drops the schema CASCADE on module
    teardown.

    All tests in the module share the same schema; per-function isolation
    is provided by :func:`clean_pg_conn` and :func:`clean_jobs_app` which
    truncate every table before each test.
    """
    import asyncpg

    from taskq.migrate import apply_pending

    schema_name = _schema_name_from_module(request)
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await apply_pending(conn, schema=schema_name)
        await seed_actors(conn, schema_name)
    finally:
        await conn.close()

    yield ModulePgSchema(schema_name=schema_name, pg_dsn=pg_dsn)

    # the module database's lifecycle belongs to ``pg_dsn``
    # (tests/conftest.py), whose teardown may already have dropped it when this
    # finalizer runs — pytest-asyncio defers async-module-fixture finalization
    # to the module loop's teardown, which can land after the sync pg_dsn
    # teardown. A vanished database means the cleanup is already complete (the
    # schema lived in the database); re-raising would only stain the worker's
    # summary with an error that names no defect. Connect failures of any other
    # shape (the cluster is down, credentials rotated) still raise.
    try:
        await drop_schema_bounded(pg_dsn, schema_name)
    except asyncpg.InvalidCatalogNameError:
        return


# ── Module-scoped Redis DB ──────────────────────────────────────────────

TEST_REDIS_CONNECT_TIMEOUT_SECS: float = 30.0
"""Connect budget for every fixture client that dials a test broker.

redis-py 8 defaults ``socket_connect_timeout`` to 5s. On a loaded runner
that budget is a red band, not a safety net: the testcontainer's address
resolution (``getaddrinfo``, in the loop's executor) can out-run 5s and
the first command dies with ``Timeout connecting to server`` — one
observed red in ~12.7k runs on Python 3.13's connect band. The connect phase
is setup weather, never a pin's subject — the pins' own bounds are the
tests' ``overall_timeout``s and the suite-wide pytest-timeout — so every
fixture client dials with this budget instead: the tree's outside-system
bound (:data:`~taskq.client._transport.POLL_FAILURE_BUDGET_SECS`, the
reload factory timeout, the notify reconnect ceiling — all 30).
"""


@pytest.fixture(scope="module")
def module_redis_url(
    redis_container: _RedisContainerShim,
) -> Iterator[str]:
    """Module-scoped Redis URL with a unique DB per test file.

    Assigns a unique Redis DB id (1-1023, never reused, unique across ALL
    workers of the invocation, see ``_next_redis_db``) and returns
    ``redis://host:port/{db}``. FLUSHDB at setup (clean slate even after a
    crashed run) and again on teardown.
    """
    import redis as redis_sync

    url = redis_url_for(redis_container, db=_next_redis_db(redis_container))
    # socket_timeout=None: the setup/teardown flushes open a fresh
    # connection per module, and redis-py 8's 5s default read budget loses
    # the hello handshake race on a co-tenanted runner (the eee setup-error
    # class on the cross legs). A wedged connection is the suite-wide
    # pytest-timeout's job, not a fixture budget.
    # socket_connect_timeout=TEST_REDIS_CONNECT_TIMEOUT_SECS: redis-py 8's
    # 5s connect default is its own band - on a loaded runner the
    # testcontainer's address resolution (getaddrinfo in the loop's
    # executor) can out-run 5s and the first command dies with
    # ``Timeout connecting to server`` (one observed red in ~12.7k runs,
    # Python 3.13's connect band). The connect phase is setup weather, not
    # a pin's subject: bound it at the tree's outside-system budget.
    with redis_sync.from_url(
        url,
        decode_responses=False,
        socket_timeout=None,
        socket_connect_timeout=TEST_REDIS_CONNECT_TIMEOUT_SECS,
    ) as client:
        client.flushdb()
    yield url

    # Teardown: flushdb the module's DB via sync client (safe in any context).
    with redis_sync.from_url(
        url,
        decode_responses=False,
        socket_timeout=None,
        socket_connect_timeout=TEST_REDIS_CONNECT_TIMEOUT_SECS,
    ) as client:
        client.flushdb()


# ── Module-scoped PG pool ────────────────────────────────────────────────


@pytest_asyncio.fixture(scope="module")
async def module_pg_pool(module_pg_schema: ModulePgSchema) -> AsyncIterator[asyncpg.Pool]:
    """Module-scoped asyncpg pool for the module's PG schema.

    Pool is shared by all tests in a module. Per-test isolation is handled
    by clean_pg_conn/clean_jobs_app which truncate tables between tests.
    """
    import asyncpg

    from taskq.connections import (
        DEFAULT_MAX_CACHEABLE_STATEMENT_SIZE,
        DEFAULT_MAX_CACHED_STATEMENT_LIFETIME,
        DEFAULT_STATEMENT_CACHE_SIZE,
        pool_size_kwargs,
    )

    # The cacheable cap is part of TaskQ's tuning, not optional: without it a
    # multi-kilobyte statement (the dispatch claim, a reclaim sweep) is
    # re-parsed and re-planned on every execution, and a test that measures
    # statement execution through this pool would be measuring a different
    # driver configuration than the production one.
    pool = await asyncpg.create_pool(
        module_pg_schema.pg_dsn,
        statement_cache_size=DEFAULT_STATEMENT_CACHE_SIZE,
        max_cached_statement_lifetime=DEFAULT_MAX_CACHED_STATEMENT_LIFETIME,
        max_cacheable_statement_size=DEFAULT_MAX_CACHEABLE_STATEMENT_SIZE,
        **pool_size_kwargs(1, 4),
    )
    try:
        yield pool
    finally:
        await pool.close()


# ── Module-scoped JobsApp ────────────────────────────────────────────────


@pytest_asyncio.fixture(scope="module")
async def module_jobs_app(module_pg_schema: ModulePgSchema) -> AsyncIterator[JobsApp]:
    """Module-scoped JobsApp (WorkerDeps + PostgresBackend) on the module's PG schema.

    Pools are opened once per test module. Per-test isolation is handled by
    clean_jobs_app which truncates tables between tests against the same schema.
    The backend instance is shared, callers should not cache or mutate backend
    state across test boundaries.
    """
    stack, deps, backend = await _open_pg_backend_on_schema(
        module_pg_schema.pg_dsn,
        module_pg_schema.schema_name,
    )
    try:
        yield JobsApp(deps=deps, backend=backend)
    finally:
        await stack.aclose()


# ── Function-scoped cleanup (per-test isolation) ────────────────────────


@pytest_asyncio.fixture
async def clean_pg_conn(module_pg_schema: ModulePgSchema) -> AsyncIterator[asyncpg.Connection]:
    """Per-test clean asyncpg connection on the module's PG schema.

    Truncates every dynamic table (FK-safe CASCADE) then re-seeds default
    actor_config rows, guaranteeing a blank slate for each test while
    keeping migration state intact.
    """
    import asyncpg as _asyncpg

    conn = await _asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await reset_schema(conn, module_pg_schema.schema_name)
        yield conn
    finally:
        await conn.close()


@pytest_asyncio.fixture
async def worker_with_running_job(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> AsyncIterator[tuple[UUID, UUID, asyncpg.Connection]]:
    """Per-test clean connection with a pre-created worker + running job.

    Yields ``(worker_id, job_id, conn)`` where *conn* is the same
    ``asyncpg.Connection`` provided by :func:`clean_pg_conn`.  The
    connection lifecycle is managed by ``clean_pg_conn``, this fixture
    only inserts the worker and job rows.
    """
    wid, jid = await create_workered_running_job(clean_pg_conn, module_pg_schema.schema_name)
    yield wid, jid, clean_pg_conn


async def _open_pg_backend_on_schema(
    pg_dsn: str,
    schema_name: str,
) -> tuple[AsyncExitStack, WorkerDeps, PostgresBackend]:
    """Open WorkerDeps + PostgresBackend on an already-migrated schema.

    Unlike :func:`_open_pg_backend`, this does not drop or recreate the
    schema, the caller must handle truncation/reset via :func:`reset_schema`.
    """
    from taskq.backend.clock import SystemClock
    from taskq.backend.postgres import PostgresBackend
    from taskq.settings import WorkerSettings
    from taskq.testing.settings import make_integration_settings_dict
    from taskq.worker.deps import open_worker_deps

    settings = WorkerSettings.load_from_dict(make_integration_settings_dict(pg_dsn))
    settings.schema_name = schema_name
    assert settings.pg_dsn_direct is not None

    stack = AsyncExitStack()
    deps: WorkerDeps = await stack.enter_async_context(open_worker_deps(settings))
    try:
        cancellation_grace = timedelta(seconds=deps.settings.cancellation_grace_period)
        cleanup_grace = timedelta(seconds=deps.settings.cleanup_grace_period)
        backend: PostgresBackend = PostgresBackend(
            deps,
            clock=SystemClock(),
            cancellation_grace_period=cancellation_grace,
            cleanup_grace_period=cleanup_grace,
        )
    except BaseException:
        await stack.aclose()
        raise

    return stack, deps, backend


@pytest_asyncio.fixture
async def clean_jobs_app(module_pg_schema: ModulePgSchema) -> AsyncIterator[JobsApp]:
    """Per-test clean ``JobsApp`` (WorkerDeps + PostgresBackend) on the
    module's PG schema.

    Truncates + re-seeds before each test, then opens WorkerDeps and
    constructs a PostgresBackend.  Faster than the ``jobs_app`` fixture
    which drops/recreates the schema every test.
    """
    import asyncpg

    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await reset_schema(conn, module_pg_schema.schema_name)
    finally:
        await conn.close()

    stack, deps, backend = await _open_pg_backend_on_schema(
        module_pg_schema.pg_dsn,
        module_pg_schema.schema_name,
    )
    try:
        yield JobsApp(deps=deps, backend=backend)
    finally:
        await stack.aclose()


# ── Function-scoped Redis cleanup ───────────────────────────────────────


@pytest.fixture
def clean_redis_url(module_redis_url: str) -> str:
    """Per-test clean Redis URL.

    FLUSHDB on the module's Redis DB before each test, guaranteeing
    no cross-test state within the module.  Uses the synchronous
    ``redis.Redis`` client so the flush is reliable regardless of
    whether tests are sync or async.
    """
    import redis as redis_sync

    # socket_timeout=None: same fresh-connection hello race as
    # module_redis_url above; the per-test flush must not inherit the 5s
    # read budget on a co-tenanted runner.
    # socket_connect_timeout: the dns/connect band (see module_redis_url).
    client = redis_sync.from_url(
        module_redis_url,
        decode_responses=False,
        socket_timeout=None,
        socket_connect_timeout=TEST_REDIS_CONNECT_TIMEOUT_SECS,
    )
    try:
        client.flushdb()
    finally:
        client.close()

    return module_redis_url


@pytest_asyncio.fixture
async def clean_redis_client(clean_redis_url: str) -> AsyncIterator[object]:
    """Per-test clean Redis async client against the module's DB.

    Returns a fresh ``redis.asyncio.Redis`` client with ``decode_responses=False``.
    """
    from redis.asyncio import from_url as redis_from_url

    # socket_timeout=None: the client handed to every test of a module
    # rides the shared co-tenanted broker for the test's whole life; the
    # suite-wide pytest-timeout owns wedged connections, not a 5s read
    # budget redis-py 8 started defaulting (the pre-8 behaviour).
    # socket_connect_timeout: the dns/connect band (see module_redis_url).
    client = redis_from_url(
        clean_redis_url,
        decode_responses=False,
        socket_timeout=None,
        socket_connect_timeout=TEST_REDIS_CONNECT_TIMEOUT_SECS,
    )
    try:
        yield client
    finally:
        await client.aclose()
