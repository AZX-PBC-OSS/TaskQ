"""The public ``make_job_context`` factory: the harness context from one call.

``make_job_context(payload)`` is the ergonomic entry point for a direct actor
unit test: one payload in, a complete :class:`taskq.testing.JobContext` out,
with the job id, cancel event, bound logger, sub-job enqueuer, worker identity,
and simulated lineage derived rather than hand-passed. This module owns that
factory's behaviour - the defaults it supplies, the supplied backend's worker
identity and cancel registration, the end-to-end ``ctx.jobs`` enqueue the
in-memory dispatch then drains, and the production lineage semantics its
``parent_id`` / ``root_job_id`` overrides follow.

The mirror class itself (its inherited actor-facing surface, its documented
extras) is pinned in ``tests/test_job_context_mirror_field_parity.py`` and
``tests/test_mirror_context_actor_surface.py``; the ``actor_runner``
delegation that consumes this factory is pinned in ``tests/test_actor_runner.py``.
"""

import asyncio
import threading
from datetime import UTC, datetime
from uuid import UUID

import pytest
import structlog
from opentelemetry.trace import NonRecordingSpan, SpanContext
from pydantic import BaseModel

import taskq.testing.job_context as job_context_module
from taskq import actor, parent_tags
from taskq._ids import new_uuid
from taskq.backend._protocol import JobId
from taskq.client._enqueuer import current_parent_id, current_root_job_id
from taskq.clock import FakeClock
from taskq.constants import ROOT_JOB_ID_METADATA_KEY
from taskq.context import CancelOrigin
from taskq.context import JobContext as ProductionJobContext
from taskq.testing import InMemoryBackend, JobContext, make_job_context
from taskq.testing._runner import _make_in_memory_enqueuer
from taskq.testing.fixtures import ActorRunnerCallable
from taskq.testing.jobs import enqueue_and_dispatch_memory


class Payload(BaseModel):
    value: int = 0


class ChildPayload(BaseModel):
    value: int = 0


@actor(name="job_context_child")
async def child_actor(payload: ChildPayload) -> None:
    return None


# ── Defaults ───────────────────────────────────────────────────────────


def test_a_payload_alone_yields_a_complete_production_context() -> None:
    """One argument is enough: every job-scope field the context contract
    documents has a usable default, and the result IS a production context."""
    ctx = make_job_context(Payload(value=1))

    assert isinstance(ctx, ProductionJobContext)
    assert isinstance(ctx, JobContext)
    assert ctx.payload == Payload(value=1)
    assert ctx.actor == "test_actor"
    assert ctx.queue == "default"
    assert (ctx.attempt, ctx.claim_epoch, ctx.snooze_count) == (1, 1, 0)
    assert ctx.cancel_origin is CancelOrigin.NONE
    assert ctx.cancel_event.is_set() is False
    assert ctx.span is None
    assert (ctx.parent_id, ctx.root_job_id) == (None, None)
    assert ctx.deps is None
    assert ctx.progress_reports == []


def test_defaults_are_minted_per_context_not_shared() -> None:
    """Two factory contexts share no mutable harness state: each owns its job
    id, cancel event, worker id, and progress sink."""
    first = make_job_context(Payload())
    second = make_job_context(Payload())

    assert first.job_id != second.job_id
    assert first.cancel_event is not second.cancel_event
    assert first.worker_id != second.worker_id
    assert first.progress_reports is not second.progress_reports


def test_the_default_logger_is_bound_to_the_job_scope() -> None:
    """``ctx.log`` is a working logger already carrying the job-scope fields,
    so an actor's log line lands with the same identity a worker binds."""
    ctx = make_job_context(Payload())

    with structlog.testing.capture_logs() as logs:
        ctx.log.info("charged", order_id="ord-1")

    assert len(logs) == 1
    entry = logs[0]
    assert entry["event"] == "charged"
    assert entry["order_id"] == "ord-1"
    assert {key: entry[key] for key in ("job_id", "actor", "queue", "attempt")} == {
        "job_id": str(ctx.job_id),
        "actor": "test_actor",
        "queue": "default",
        "attempt": 1,
    }


async def test_the_default_sub_job_enqueuer_writes_through_an_in_memory_backend() -> None:
    """With neither ``backend`` nor ``jobs`` supplied the factory builds its own
    in-memory backend, so ``ctx.jobs.enqueue`` takes the autonomous arm instead
    of failing closed with "only available inside an actor body"."""
    ctx = make_job_context(Payload())

    handle = await ctx.jobs.enqueue(child_actor, ChildPayload(value=3))

    assert handle.row.actor == "job_context_child"
    assert handle.row.payload == {"value": 3}
    assert handle.row.created_at == datetime(2025, 1, 1, tzinfo=UTC)


async def test_the_default_enqueuer_suppresses_fallback_warnings_over_a_hundred_writes(
    memory_jobs: InMemoryBackend,
) -> None:
    """The harness enqueuer is autonomous by design, so a 100-write fan-out
    lands every child without emitting a production misconfiguration warning."""
    ctx = make_job_context(Payload(), backend=memory_jobs)

    with structlog.testing.capture_logs() as logs:
        handles = [
            await ctx.jobs.enqueue(child_actor, ChildPayload(value=index)) for index in range(100)
        ]

    assert len(handles) == 100
    for handle in handles:
        assert await memory_jobs.get(handle.job_id) is not None
    assert [entry for entry in logs if entry["event"] == "sub_enqueue_autonomous_fallback"] == []


# ── Supplied jobs enqueuer ─────────────────────────────────────────────


def test_a_supplied_enqueuer_is_used_verbatim(memory_jobs: InMemoryBackend) -> None:
    """A caller that brings its own ``jobs`` enqueuer gets it on the context
    together with the worker id it declared."""
    jobs = _make_in_memory_enqueuer(memory_jobs)
    worker_id = new_uuid()

    ctx = make_job_context(Payload(), jobs=jobs, worker_id=worker_id)

    assert ctx.jobs is jobs
    assert ctx.worker_id == worker_id


def test_a_supplied_enqueuer_skips_backend_allocation_and_mints_a_worker_id(
    memory_jobs: InMemoryBackend,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With no backend declared, a custom enqueuer needs no hidden backend:
    the factory skips that allocation and mints a UUIDv7 worker identity."""
    jobs = _make_in_memory_enqueuer(memory_jobs)

    def unexpected_backend_allocation(*args: object, **kwargs: object) -> None:
        raise AssertionError("a supplied enqueuer must not allocate an unused backend")

    monkeypatch.setattr(job_context_module, "InMemoryBackend", unexpected_backend_allocation)

    ctx = make_job_context(Payload(), jobs=jobs)

    assert ctx.jobs is jobs
    assert ctx.worker_id != memory_jobs.worker_id
    assert isinstance(ctx.worker_id, UUID)
    assert ctx.worker_id.version == 7


# ── Supplied backend ───────────────────────────────────────────────────


def test_a_supplied_backend_supplies_the_worker_identity(memory_jobs: InMemoryBackend) -> None:
    """The context's worker identity is the backend's own, not a fresh UUID:
    the identity a dispatch of this job would claim under."""
    ctx = make_job_context(Payload(), backend=memory_jobs)

    assert ctx.worker_id == memory_jobs.worker_id


async def test_a_supplied_backend_registers_the_cancel_event(
    memory_jobs: InMemoryBackend,
) -> None:
    """The factory registers the context's cancel event with the backend, so
    the backend's cancel-poll simulation fires it on the context's own job."""
    job_id, _ = await enqueue_and_dispatch_memory(memory_jobs)
    cancel_event = asyncio.Event()
    ctx = make_job_context(Payload(), backend=memory_jobs, job_id=job_id, cancel_event=cancel_event)
    assert ctx.cancel_event is cancel_event
    assert cancel_event.is_set() is False

    assert await memory_jobs.write_cancel_request(job_id, reason="operator requested") is True
    await memory_jobs.tick_cancel_polling()

    assert cancel_event.is_set() is True


async def test_a_supplied_backend_registers_a_context_with_custom_jobs(
    memory_jobs: InMemoryBackend,
) -> None:
    """Supplying both collaborators keeps the custom enqueuer while the
    declared backend still supplies worker identity and cancel registration."""
    job_id, _ = await enqueue_and_dispatch_memory(memory_jobs)
    jobs = _make_in_memory_enqueuer(memory_jobs)
    ctx = make_job_context(Payload(), backend=memory_jobs, jobs=jobs, job_id=job_id)

    assert ctx.jobs is jobs
    assert ctx.worker_id == memory_jobs.worker_id
    assert await memory_jobs.write_cancel_request(job_id, reason="operator requested") is True
    await memory_jobs.tick_cancel_polling()
    assert ctx.cancel_event.is_set() is True


# ── End-to-end: sub-job enqueue through the in-memory dispatch ─────────


async def test_a_child_enqueued_through_ctx_jobs_runs_under_the_same_worker(
    memory_jobs: InMemoryBackend,
) -> None:
    """``ctx.jobs.enqueue`` + ``run_until_drained`` executes the child for real:
    the stub runs to completion and observes the parent's worker identity,
    which is what makes the harness's ``worker_id`` contract reachable."""
    observed_worker_ids: list[object] = []

    def child_stub(payload: ChildPayload, ctx: JobContext[ChildPayload]) -> None:
        observed_worker_ids.append(ctx.worker_id)

    memory_jobs.register_stub(child_actor, child_stub)
    ctx = make_job_context(Payload(), backend=memory_jobs)

    handle = await ctx.jobs.enqueue(child_actor, ChildPayload(value=7))
    await memory_jobs.run_until_drained()

    assert observed_worker_ids == [memory_jobs.worker_id]
    assert ctx.worker_id == memory_jobs.worker_id
    row = await memory_jobs.get(handle.job_id)
    assert row is not None
    assert row.status == "succeeded"
    assert row.actor == "job_context_child"


# ── Lineage ────────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    ("has_parent", "has_root"),
    [
        pytest.param(False, False, id="standalone"),
        pytest.param(True, False, id="legacy-child"),
        pytest.param(True, True, id="descendant"),
        pytest.param(False, True, id="root-with-marker"),
    ],
)
def test_lineage_overrides_resolve_through_production_semantics(
    has_parent: bool,
    has_root: bool,
) -> None:
    """``parent_id`` / ``root_job_id`` land on the context as the production
    row parser reads them: a root job reports no root, a legacy child with an
    unknown root reports none, and a marked descendant reports both."""
    parent_id, root_job_id = new_uuid(), new_uuid()

    ctx = make_job_context(
        Payload(),
        parent_id=parent_id if has_parent else None,
        root_job_id=root_job_id if has_root else None,
    )

    assert ctx.parent_id == (parent_id if has_parent else None)
    assert ctx.root_job_id == (root_job_id if has_root else None)
    expected_children_root = (
        JobId(root_job_id) if has_root else (None if has_parent else JobId(ctx.job_id))
    )
    assert ctx.children_root_job_id == expected_children_root


@pytest.mark.parametrize(
    ("has_parent", "has_root"),
    [
        pytest.param(False, False, id="root"),
        pytest.param(True, True, id="marked-descendant"),
        pytest.param(True, False, id="legacy-child"),
    ],
)
async def test_child_enqueue_lineage_matches_actor_runner_across_lineage_shapes(
    actor_runner: ActorRunnerCallable,
    memory_jobs: InMemoryBackend,
    has_parent: bool,
    has_root: bool,
) -> None:
    """Wrapping a direct call in ``parent_tags((), job_id=ctx.job_id,
    root_job_id=ctx.children_root_job_id)`` stamps the exact child
    ``parent_id`` and root-job metadata that ``actor_runner`` stamps for root
    jobs, marked descendants, and legacy children."""
    job_id = new_uuid()
    parent_id = new_uuid() if has_parent else None
    root_job_id = new_uuid() if has_root else None
    runner_backend = InMemoryBackend(clock=FakeClock(start=datetime(2025, 1, 1, tzinfo=UTC)))

    async def fan_out(payload: Payload, ctx: JobContext[Payload]) -> JobId:
        handle = await ctx.jobs.enqueue(child_actor, ChildPayload(value=payload.value))
        return handle.job_id

    runner_child_id = await actor_runner(
        fan_out,
        Payload(value=1),
        backend=runner_backend,
        job_id=job_id,
        parent_id=parent_id,
        root_job_id=root_job_id,
    )
    assert isinstance(runner_child_id, UUID)

    ctx = make_job_context(
        Payload(value=1),
        backend=memory_jobs,
        job_id=job_id,
        parent_id=parent_id,
        root_job_id=root_job_id,
    )
    with parent_tags((), job_id=ctx.job_id, root_job_id=ctx.children_root_job_id):
        direct_child_id = await fan_out(ctx.payload, ctx)

    runner_child = await runner_backend.get(JobId(runner_child_id))
    direct_child = await memory_jobs.get(direct_child_id)
    assert runner_child is not None
    assert direct_child is not None
    assert direct_child.parent_id == runner_child.parent_id == JobId(job_id)
    assert direct_child.metadata.get(ROOT_JOB_ID_METADATA_KEY) == runner_child.metadata.get(
        ROOT_JOB_ID_METADATA_KEY
    )
    expected_root_marker = str(root_job_id) if has_root else (None if has_parent else str(job_id))
    assert direct_child.metadata.get(ROOT_JOB_ID_METADATA_KEY) == expected_root_marker


@pytest.mark.parametrize("has_parent", [False, True], ids=["root", "legacy-child"])
def test_a_non_canonical_root_marker_is_not_lineage(has_parent: bool) -> None:
    """Only the canonical lowercase text form is lineage truth; an uppercase
    rendering is rejected exactly as the worker's row parser rejects it."""
    ctx = make_job_context(
        Payload(),
        parent_id=new_uuid() if has_parent else None,
        # Why: a runtime non-canonical string, the shape a pre-lineage row holds.
        root_job_id="0195F0A0-0000-7000-8000-0000000000AA",  # type: ignore[arg-type]
    )

    assert ctx.root_job_id is None
    assert ctx.children_root_job_id == (None if has_parent else JobId(ctx.job_id))


def test_lineage_resolution_leaves_the_ambient_parent_tags_alone() -> None:
    """The factory leaves an existing child-enqueue scope untouched rather
    than replacing or clearing its lineage while deriving the context's own."""
    ambient_parent_id, ambient_root_id = new_uuid(), new_uuid()

    with parent_tags(("ambient",), job_id=ambient_parent_id, root_job_id=ambient_root_id):
        make_job_context(Payload(), parent_id=new_uuid(), root_job_id=new_uuid())

        assert current_parent_id() == ambient_parent_id
        assert current_root_job_id() == ambient_root_id


# ── Explicit fields ────────────────────────────────────────────────────


def test_explicit_fields_surface_verbatim_on_the_context(memory_jobs: InMemoryBackend) -> None:
    """Every declared override reaches the context unchanged: the factory
    derives only what the caller left out."""
    job_id = new_uuid()
    worker_id = new_uuid()
    cancel_event = asyncio.Event()
    abort_requested = threading.Event()
    span = NonRecordingSpan(SpanContext(0, 0, is_remote=False))
    log = structlog.get_logger("test.explicit")
    deps: dict[str, object] = {"http_client": object()}

    ctx = make_job_context(
        Payload(value=5),
        backend=memory_jobs,
        job_id=job_id,
        actor="charge_order",
        queue="billing",
        attempt=3,
        claim_epoch=9,
        snooze_count=2,
        cancel_event=cancel_event,
        cancel_origin=CancelOrigin.SHUTDOWN,
        abort_requested=abort_requested,
        span=span,
        worker_id=worker_id,
        log=log,
        deps=deps,
    )

    assert ctx.job_id == JobId(job_id)
    assert (ctx.actor, ctx.queue) == ("charge_order", "billing")
    assert (ctx.attempt, ctx.claim_epoch, ctx.snooze_count) == (3, 9, 2)
    assert ctx.cancel_event is cancel_event
    assert ctx.cancel_origin is CancelOrigin.SHUTDOWN
    assert ctx.abort_requested is abort_requested
    assert ctx.span is span
    assert ctx.worker_id == worker_id
    assert ctx.log is log
    assert ctx.deps is deps
