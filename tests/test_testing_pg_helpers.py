"""Behavioural tests for the one-job dispatch helpers, the PG running-job
seeding helpers, and the assembled testing stack.

``enqueue_and_dispatch_memory`` and ``enqueue_and_dispatch_pg`` enqueue and
claim a job through each backend's real dispatch path, recording the worker's
queue and surfacing a clear diagnostic if PostgreSQL's ``actor_config``
prerequisite is missing. The running-job helpers persist the actor, queue and
progress snapshot a test seeds, and refuse an invalid seed before any
statement runs. The assembled test at the end drives the DI harness, actor
seeding, real dispatch, and the OTel meter as one flow over PostgreSQL.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Iterator, Mapping
from types import MappingProxyType
from uuid import UUID

import pytest
from pydantic import BaseModel

from taskq._ids import new_uuid
from taskq._json import loads
from taskq.actor import actor
from taskq.constants import BIGINT_MAX
from taskq.di import ProviderRegistry, Scope
from taskq.testing import (
    create_running_job,
    create_workered_running_job,
    di_test_harness,
    enqueue_and_dispatch_memory,
    enqueue_and_dispatch_pg,
    seed_actors,
    setup_running_job,
    wait_for_condition,
    wait_for_job_status,
)
from taskq.testing.fixtures import JobsApp
from taskq.testing.in_memory import InMemoryBackend


class DispatchPayload(BaseModel):
    key: str = "value"


class DispatchBudget:
    """LOOP-scoped provider the assembled actor receives, recording its work."""

    def __init__(self) -> None:
        self.handled: list[DispatchPayload] = []


@actor(name="billing_actor", queue="billing")
async def billing_actor(payload: DispatchPayload) -> None:
    """Billing-queue actor. Never executed here: only its declared queue is under test."""
    del payload


@actor(name="di_billing_actor", queue="billing_di")
async def di_billing_actor(payload: DispatchPayload, budget: DispatchBudget) -> None:
    """Billing-queue actor that needs one DI provider."""
    budget.handled.append(payload)


async def test_enqueue_and_dispatch_memory_keeps_the_requested_retry_kind(
    memory_jobs: InMemoryBackend,
) -> None:
    job_id, worker_id = await enqueue_and_dispatch_memory(
        memory_jobs, queue="billing", retry_kind="indefinite"
    )

    row = await memory_jobs.get(job_id)
    assert row is not None
    assert row.retry_kind == "indefinite"
    assert row.queue == "billing"
    assert row.status == "running"
    assert row.locked_by_worker == worker_id


@pytest.mark.integration
async def test_enqueue_and_dispatch_pg_registers_its_worker_on_the_dispatched_queue(
    clean_jobs_app: JobsApp,
) -> None:
    deps, backend = clean_jobs_app
    schema = deps.settings.schema_name
    async with deps.worker_pool.acquire() as conn:
        await seed_actors(conn, schema, actors=[billing_actor])

    job_id, worker_id = await enqueue_and_dispatch_pg(
        backend, actor=billing_actor.name, queue=billing_actor.queue
    )

    async with deps.worker_pool.acquire() as conn:
        worker_row = await conn.fetchrow(
            f'SELECT queues FROM "{schema}".workers WHERE id = $1',  # noqa: S608  # Why: validated fixture schema identifier.
            worker_id,
        )
        job_row = await conn.fetchrow(
            f'SELECT queue, status, locked_by_worker FROM "{schema}".jobs WHERE id = $1',  # noqa: S608  # Why: validated fixture schema identifier.
            job_id,
        )

    assert worker_row is not None
    assert list(worker_row["queues"]) == ["billing"]
    assert job_row is not None
    assert job_row["queue"] == "billing"
    assert job_row["status"] == "running"
    assert job_row["locked_by_worker"] == worker_id


@pytest.mark.integration
async def test_enqueue_and_dispatch_pg_reports_missing_actor_config_with_seeding_hint(
    clean_jobs_app: JobsApp,
) -> None:
    """When actor_config has no row for the actor, the claim returns 0 rows
    and the helper fails naming the actor, queue, count, and seed_actors."""
    _, backend = clean_jobs_app

    with pytest.raises(
        AssertionError,
        match=(
            r"actor 'unseeded_billing_actor'.*queue 'billing'.*got 0 dispatched"
            r".*actor_config.*seed_actors"
        ),
    ):
        await enqueue_and_dispatch_pg(
            backend,
            actor="unseeded_billing_actor",
            queue="billing",
        )


# ── Running-job seeding: actor, queue, and the progress snapshot ─────────


class _StatementRecorder:
    """Database boundary double that records every statement and its bind args."""

    def __init__(self) -> None:
        self.statements: list[str] = []
        self.args: list[tuple[object, ...]] = []

    async def execute(self, query: str, *args: object) -> str:
        self.statements.append(query)
        self.args.append(args)
        return "INSERT 0 1"


class _SingleReadMapping(Mapping[str, object]):
    """Stateful mapping that permits one materialization and fails on any second read."""

    def __init__(
        self,
        data: dict[str, object],
        *,
        on_iter: Callable[[], None] | None = None,
    ) -> None:
        self._data = data
        self._on_iter = on_iter
        self.read_count = 0

    def __getitem__(self, key: str) -> object:
        return self._data[key]

    def __iter__(self) -> Iterator[str]:
        self.read_count += 1
        if self.read_count > 1:
            raise AssertionError("progress_state mapping was read more than once")
        if self._on_iter is not None:
            self._on_iter()
        return iter(self._data)

    def __len__(self) -> int:
        return len(self._data)


#: The two helpers that create the worker row themselves, and therefore the
#: two that can leave an orphan worker behind if a seed is validated late.
type _WorkeredSeedHelper = Callable[..., Awaitable[tuple[UUID, UUID]]]

_WORKERED_SEED_HELPERS: list[_WorkeredSeedHelper] = [
    setup_running_job,
    create_workered_running_job,
]


@pytest.mark.integration
@pytest.mark.parametrize("seed_helper", _WORKERED_SEED_HELPERS)
async def test_workered_running_job_helpers_keep_the_documented_defaults(
    clean_jobs_app: JobsApp,
    seed_helper: _WorkeredSeedHelper,
) -> None:
    deps, backend = clean_jobs_app
    schema = deps.settings.schema_name

    async with deps.worker_pool.acquire() as conn:
        worker_id, job_id = await seed_helper(conn, schema)
        worker_row = await conn.fetchrow(
            f'SELECT queues FROM "{schema}".workers WHERE id = $1',  # noqa: S608  # Why: validated fixture schema identifier.
            worker_id,
        )

    row = await backend.get(job_id)
    assert row is not None
    assert (row.actor, row.queue) == ("test_actor", "default")
    assert row.progress_state == {}
    assert row.progress_seq == 0
    assert worker_row is not None
    assert list(worker_row["queues"]) == ["default"]


@pytest.mark.integration
async def test_create_running_job_keeps_the_documented_defaults(clean_jobs_app: JobsApp) -> None:
    deps, backend = clean_jobs_app
    schema = deps.settings.schema_name

    async with deps.worker_pool.acquire() as conn:
        job_id = await create_running_job(conn, schema, new_uuid())

    row = await backend.get(job_id)
    assert row is not None
    assert (row.actor, row.queue) == ("test_actor", "default")
    assert row.progress_state == {}
    assert row.progress_seq == 0


@pytest.mark.integration
async def test_create_running_job_persists_a_custom_seed(clean_jobs_app: JobsApp) -> None:
    deps, backend = clean_jobs_app
    schema = deps.settings.schema_name
    progress_state = {"step": 3, "nested": {"pct": 75}}

    async with deps.worker_pool.acquire() as conn:
        job_id = await create_running_job(
            conn,
            schema,
            new_uuid(),
            actor="billing_actor",
            queue="billing.east-1",
            progress_state=progress_state,
            progress_seq=3,
        )
        actor_config_row = await conn.fetchrow(
            f'SELECT actor FROM "{schema}".actor_config WHERE actor = $1',  # noqa: S608  # Why: validated fixture schema identifier.
            "billing_actor",
        )

    row = await backend.get(job_id)
    assert row is not None
    assert (row.actor, row.queue) == ("billing_actor", "billing.east-1")
    assert row.progress_state == progress_state
    assert row.progress_seq == 3
    # The caller's mapping is read, never aliased into the row or rewritten.
    assert progress_state == {"step": 3, "nested": {"pct": 75}}
    assert actor_config_row is None


@pytest.mark.integration
async def test_create_running_job_accepts_a_read_only_mapping(clean_jobs_app: JobsApp) -> None:
    deps, backend = clean_jobs_app
    schema = deps.settings.schema_name

    async with deps.worker_pool.acquire() as conn:
        job_id = await create_running_job(
            conn,
            schema,
            new_uuid(),
            progress_state=MappingProxyType({"step": 3}),
        )

    row = await backend.get(job_id)
    assert row is not None
    assert row.progress_state == {"step": 3}


@pytest.mark.integration
@pytest.mark.parametrize("seed_helper", _WORKERED_SEED_HELPERS)
async def test_workered_running_job_helpers_accept_a_read_only_mapping(
    clean_jobs_app: JobsApp,
    seed_helper: _WorkeredSeedHelper,
) -> None:
    deps, backend = clean_jobs_app
    schema = deps.settings.schema_name

    async with deps.worker_pool.acquire() as conn:
        _, job_id = await seed_helper(
            conn,
            schema,
            progress_state=MappingProxyType({"step": 3}),
        )

    row = await backend.get(job_id)
    assert row is not None
    assert row.progress_state == {"step": 3}


@pytest.mark.integration
async def test_running_job_seed_accepts_upper_bounds_without_rewriting_the_actor(
    clean_jobs_app: JobsApp,
) -> None:
    deps, backend = clean_jobs_app
    schema = deps.settings.schema_name
    actor_name = f" {'a' * 253} "
    queue_name = "q" * 255

    async with deps.worker_pool.acquire() as conn:
        job_id = await create_running_job(
            conn,
            schema,
            new_uuid(),
            actor=actor_name,
            queue=queue_name,
            progress_seq=BIGINT_MAX,
        )

    row = await backend.get(job_id)
    assert row is not None
    assert (row.actor, row.queue) == (actor_name, queue_name)
    assert row.progress_seq == BIGINT_MAX


@pytest.mark.integration
@pytest.mark.parametrize("seed_helper", _WORKERED_SEED_HELPERS)
async def test_workered_running_job_helpers_persist_a_custom_seed_on_the_same_queue(
    clean_jobs_app: JobsApp,
    seed_helper: _WorkeredSeedHelper,
) -> None:
    deps, backend = clean_jobs_app
    schema = deps.settings.schema_name

    async with deps.worker_pool.acquire() as conn:
        worker_id, job_id = await seed_helper(
            conn,
            schema,
            actor="billing_actor",
            queue="billing.east-1",
            progress_state={"step": 3, "nested": {"pct": 75}},
            progress_seq=3,
        )
        worker_row = await conn.fetchrow(
            f'SELECT queues FROM "{schema}".workers WHERE id = $1',  # noqa: S608  # Why: validated fixture schema identifier.
            worker_id,
        )
        actor_config_row = await conn.fetchrow(
            f'SELECT actor FROM "{schema}".actor_config WHERE actor = $1',  # noqa: S608  # Why: validated fixture schema identifier.
            "billing_actor",
        )

    row = await backend.get(job_id)
    assert row is not None
    assert (row.actor, row.queue) == ("billing_actor", "billing.east-1")
    assert row.progress_state == {"step": 3, "nested": {"pct": 75}}
    assert row.progress_seq == 3
    assert worker_row is not None
    assert list(worker_row["queues"]) == ["billing.east-1"]
    assert actor_config_row is None


@pytest.mark.integration
@pytest.mark.parametrize(
    ("progress_state", "progress_seq"),
    [({}, 7), ({"step": 1}, 0)],
    ids=["empty-state-nonzero-seq", "nonempty-state-zero-seq"],
)
async def test_progress_state_and_seq_are_independent_halves_of_the_snapshot(
    clean_jobs_app: JobsApp,
    progress_state: dict[str, object],
    progress_seq: int,
) -> None:
    deps, backend = clean_jobs_app
    schema = deps.settings.schema_name

    async with deps.worker_pool.acquire() as conn:
        _, job_id = await setup_running_job(
            conn,
            schema,
            progress_state=progress_state,
            progress_seq=progress_seq,
        )

    row = await backend.get(job_id)
    assert row is not None
    assert row.progress_state == progress_state
    assert row.progress_seq == progress_seq


@pytest.mark.parametrize(
    ("seed", "error", "message"),
    [
        ({"actor": 7}, TypeError, r"actor must be a str"),
        ({"actor": ""}, ValueError, r"actor must be a non-empty, non-whitespace string"),
        ({"actor": "   "}, ValueError, r"actor must be a non-empty, non-whitespace string"),
        ({"actor": "a\x00b"}, ValueError, r"actor contains a NUL character"),
        ({"actor": "bad\udcff"}, ValueError, r"valid UTF-8"),
        ({"actor": "a" * 256}, ValueError, r"actor name exceeds 255 characters"),
        ({"queue": 7}, TypeError, r"queue must be a str"),
        ({"queue": "billing:eu"}, ValueError, r"invalid queue name"),
        ({"queue": ""}, ValueError, r"invalid queue name"),
        ({"progress_state": [1, 2]}, TypeError, r"progress_state must be a mapping or None"),
        ({"progress_state": '{"step": 1}'}, TypeError, r"progress_state must be a mapping"),
        ({"progress_state": 7}, TypeError, r"progress_state must be a mapping"),
        ({"progress_state": {"note": "a\x00b"}}, ValueError, r"NUL"),
        ({"progress_state": {"name": "\udcff"}}, TypeError, r"surrogates not allowed"),
        ({"progress_seq": True}, TypeError, r"progress_seq must be an int"),
        ({"progress_seq": "3"}, TypeError, r"progress_seq must be an int"),
        ({"progress_seq": -1}, ValueError, r"progress_seq must be in the signed bigint range"),
        ({"progress_seq": 2**63}, ValueError, r"progress_seq must be in the signed bigint"),
    ],
    ids=[
        "actor-not-str",
        "actor-empty",
        "actor-whitespace",
        "actor-nul",
        "actor-unencodable",
        "actor-too-long",
        "queue-not-str",
        "queue-invalid-character",
        "queue-empty",
        "state-list",
        "state-str",
        "state-int",
        "state-nul",
        "state-unencodable",
        "seq-bool",
        "seq-str",
        "seq-negative",
        "seq-over-bigint",
    ],
)
@pytest.mark.parametrize("seed_helper", _WORKERED_SEED_HELPERS)
async def test_an_invalid_seed_fails_before_any_statement_so_no_worker_is_orphaned(
    seed_helper: _WorkeredSeedHelper,
    seed: dict[str, object],
    error: type[Exception],
    message: str,
) -> None:
    conn = _StatementRecorder()

    with pytest.raises(error, match=message):
        await seed_helper(conn, "taskq", **seed)

    # The worker INSERT runs first, so zero statements also means no orphan row.
    assert conn.statements == []


@pytest.mark.parametrize(
    ("seed", "error", "message"),
    [
        ({"actor": "   "}, ValueError, r"non-whitespace"),
        ({"actor": "bad\udcff"}, ValueError, r"valid UTF-8"),
        ({"queue": "billing:eu"}, ValueError, r"invalid queue name"),
        ({"progress_state": [1]}, TypeError, r"mapping or None"),
        ({"progress_seq": -1}, ValueError, r"signed bigint range"),
    ],
    ids=[
        "actor-whitespace",
        "actor-unencodable",
        "queue-invalid-character",
        "state-list",
        "seq-negative",
    ],
)
async def test_create_running_job_validates_its_own_seed_before_the_insert(
    seed: dict[str, object],
    error: type[Exception],
    message: str,
) -> None:
    conn = _StatementRecorder()

    with pytest.raises(error, match=message):
        await create_running_job(conn, "taskq", new_uuid(), **seed)

    assert conn.statements == []


@pytest.mark.integration
@pytest.mark.parametrize("seed_helper", _WORKERED_SEED_HELPERS)
async def test_workered_running_job_rejects_surrogate_actor_without_orphaning_a_worker(
    clean_jobs_app: JobsApp,
    seed_helper: _WorkeredSeedHelper,
) -> None:
    deps, _backend = clean_jobs_app
    schema = deps.settings.schema_name

    async with deps.worker_pool.acquire() as conn:
        before = await conn.fetchval(f'SELECT count(*) FROM "{schema}".workers')  # noqa: S608  # Why: validated fixture schema identifier.
        with pytest.raises(ValueError, match=r"valid UTF-8"):
            await seed_helper(conn, schema, actor="report\udcffing")
        after = await conn.fetchval(f'SELECT count(*) FROM "{schema}".workers')  # noqa: S608  # Why: validated fixture schema identifier.

    assert (before, after) == (0, 0)


@pytest.mark.parametrize("seed_helper", _WORKERED_SEED_HELPERS)
async def test_workered_running_job_materializes_progress_state_once_before_worker_insert(
    seed_helper: _WorkeredSeedHelper,
) -> None:
    conn = _StatementRecorder()
    statements_at_read: list[int] = []
    state = _SingleReadMapping(
        {"step": 2, "pct": 50},
        on_iter=lambda: statements_at_read.append(len(conn.statements)),
    )

    await seed_helper(conn, "taskq", progress_state=state, progress_seq=2)

    assert state.read_count == 1
    assert statements_at_read == [0]
    assert len(conn.statements) == 3
    bound_progress_json = conn.args[1][13]
    assert isinstance(bound_progress_json, str)
    assert loads(bound_progress_json) == {"step": 2, "pct": 50}


@pytest.mark.integration
async def test_the_testing_utilities_assemble_over_real_postgres_otel_and_di(
    clean_jobs_app: JobsApp,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One flow through all four testing slices, each at its real boundary.

    A custom-queue actor is resolved from a real scope chain
    (``di_test_harness``), seeded as an ``ActorRef`` (``seed_actors``), claimed
    by a worker bound to its queue (``enqueue_and_dispatch_pg``), observed on
    the production instruments (``setup_meter``), and confirmed through the
    bounded waits. An optional extra is skipped inside the body rather than at
    module scope so the rest of this file still collects without it.
    """
    pytest.importorskip("opentelemetry.sdk")

    from taskq.testing.otel import histogram_points, setup_meter

    deps, backend = clean_jobs_app
    schema = deps.settings.schema_name

    budget = DispatchBudget()
    registry = ProviderRegistry()
    registry.register_value(DispatchBudget, Scope.LOOP, budget)

    async with di_test_harness(registry, actors=[di_billing_actor]) as harness:
        kwargs = await harness.resolve(di_billing_actor)
        assert kwargs == {"budget": budget}
        await di_billing_actor(DispatchPayload(key="resolved"), **kwargs)
    assert [payload.key for payload in budget.handled] == ["resolved"]

    reader = setup_meter(monkeypatch)

    async with deps.worker_pool.acquire() as conn:
        await seed_actors(conn, schema, actors=[di_billing_actor])

    job_id, worker_id = await enqueue_and_dispatch_pg(
        backend, actor=di_billing_actor.name, queue=di_billing_actor.queue
    )

    row = await wait_for_job_status(backend, job_id, "running")
    assert row.queue == di_billing_actor.queue
    assert row.locked_by_worker == worker_id
    await wait_for_condition(
        lambda: bool(histogram_points(reader, "taskq.dispatch.pool_acquire_duration")),
        description="the claim recorded its dispatcher pool-acquire duration",
    )
