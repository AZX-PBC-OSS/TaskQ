"""Test-only :class:`JobContext`: the production context plus harness hooks.

:class:`JobContext` subclasses :class:`taskq.context.JobContext`, so a test
context IS the production contract: an ``isinstance`` check, the DI
passthrough gate, and a parameter annotated ``JobContext[P]`` all accept it.
On top of the inherited contract it carries two testing-only dataclass fields:

``deps``
    A mapping the ``actor_runner`` fixture and a small number of
    compatibility tests use to forward injected stub collaborators.
``progress_reports``
    The recorded sink for :meth:`JobContext.progress`; the fixture path has
    no Redis/Postgres wiring, so reports are recorded rather than published.

It also exposes two harness-only convenience properties: ``abort_requested``,
aliasing the inherited ``_abort_requested`` sync-cancel event so both
cancellation spellings share one event, and ``children_root_job_id``, the
root-job marker this job's child enqueues should carry under ``parent_tags()``.

:func:`make_job_context` is the ergonomic entry point: it builds this class
from a payload and derives the job id, cancel event, bound logger, sub-job
enqueuer, worker identity, and lineage a dispatch would otherwise supply.

Why ``deps`` exists here rather than on production: dependency resolution in
production goes through :func:`taskq._di.solver.solve_dependencies`, which
operates on the actor's typed parameter list, not a mapping. ``deps`` gives
actor test bodies a simple ``(payload, ctx, **deps)`` signature for injecting
ad-hoc stubs without wiring the production DI scope hierarchy into a unit test.
"""

import asyncio
import threading
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from typing import override
from uuid import UUID

import structlog
from opentelemetry.trace import Span
from pydantic import BaseModel

from taskq._decisions import DecisionSink, as_decision_sink
from taskq._ids import new_job_id, new_uuid
from taskq.backend._protocol import JobId
from taskq.client._enqueuer import JobLineage, SubJobEnqueuer, resolve_job_lineage
from taskq.clock import FakeClock
from taskq.constants import ROOT_JOB_ID_METADATA_KEY
from taskq.context import (
    CancelOrigin,
    _validate_progress_args,  # pyright: ignore[reportPrivateUsage]  # Why: share production's exact scalar progress() validation so the harness cannot certify inputs production rejects.
)
from taskq.context import JobContext as _ProductionJobContext
from taskq.obs import bind_job_context
from taskq.testing._runner import _make_in_memory_enqueuer
from taskq.testing.in_memory import InMemoryBackend
from taskq.testing.jobs import make_job_row

__all__ = ["JobContext", "make_job_context"]


@dataclass(frozen=True, slots=True, init=False)
class JobContext[P: BaseModel](_ProductionJobContext[P]):
    """The production job context plus the harness's ``deps`` and progress sink.

    Every actor-facing member of :class:`taskq.context.JobContext` is
    inherited unchanged (``cancellation_requested``, ``cancel_origin``,
    ``cancel_reason``, ``cancel_principal``, ``check_cancelled``,
    ``should_abort``, ``for_each``, ``record_decision``, the cancel stamps);
    only :meth:`progress` is overridden, to validate and record instead of
    publish. ``deps`` and ``progress_reports`` are the two testing-only
    dataclass fields, while ``abort_requested`` and ``children_root_job_id``
    are harness-only convenience properties.

    The constructor keeps this class's established positional order, which
    differs from :class:`taskq.context.JobContext`, so keyword arguments
    are recommended when constructing directly. It deliberately omits
    production's private worker-wiring parameters, which also makes
    ``dataclasses.replace`` unsupported: the generated ``replace`` would try
    to hand those parameters back to this constructor.
    """

    deps: dict[str, object] | None = None
    # Every progress() call appends one record here, the harness half of
    # the documented progress contract: the report lands observably (the
    # actor or its test inspects this list), with `seq` strictly monotone
    # per call as production guarantees. The fixture path has no Redis/
    # Postgres wiring, so nothing is published; the ProgressTooLarge size
    # cap is a WorkerSettings concern the fixture does not carry (its
    # enforcement is pinned by the dedicated progress suites).
    progress_reports: list[dict[str, object]] = field(
        default_factory=list[dict[str, object]],
    )

    def __init__(
        self,
        job_id: JobId,
        actor: str,
        queue: str,
        attempt: int,
        claim_epoch: int,
        payload: P,
        cancel_event: asyncio.Event,
        worker_id: UUID,
        jobs: SubJobEnqueuer,
        log: structlog.stdlib.BoundLogger,
        snooze_count: int = 0,
        # The fixture path is uninstrumented, so `span` holds the documented
        # OTel-disabled value production actors see when no tracer is active.
        span: Span | None = None,
        deps: dict[str, object] | None = None,
        abort_requested: threading.Event | None = None,
        progress_reports: list[dict[str, object]] | None = None,
        # The harness never stamps a cancel origin; pass one explicitly to
        # exercise the shutdown branch of `ctx.cancel_origin`.
        cancel_origin: CancelOrigin = CancelOrigin.NONE,
        parent_id: JobId | None = None,
        root_job_id: JobId | None = None,
        decision_sink: DecisionSink | None = None,
    ) -> None:
        _ProductionJobContext.__init__(
            self,
            job_id=job_id,
            actor=actor,
            queue=queue,
            attempt=attempt,
            claim_epoch=claim_epoch,
            worker_id=worker_id,
            payload=payload,
            jobs=jobs,
            log=log,
            snooze_count=snooze_count,
            span=span,
            cancel_event=cancel_event,
            parent_id=parent_id,
            root_job_id=root_job_id,
            _abort_requested=(
                abort_requested if abort_requested is not None else threading.Event()
            ),
            _cancel_origin=cancel_origin,
            _decision_sink=decision_sink,
        )
        object.__setattr__(self, "deps", deps)
        object.__setattr__(
            self, "progress_reports", progress_reports if progress_reports is not None else []
        )

    @property
    def abort_requested(self) -> threading.Event:
        """The sync cancellation flag the inherited :meth:`should_abort` polls.

        One :class:`threading.Event`, not a second copy: the cancel
        controller sets it on the inherited private field, so
        ``ctx.abort_requested`` and ``ctx.should_abort()`` can never
        disagree.
        """
        return self._abort_requested

    @property
    def children_root_job_id(self) -> JobId | None:
        """The ``root_job_id`` value this job's child enqueues should carry.

        Mirrors :attr:`taskq.client._enqueuer.JobLineage.children_root_job_id`:
        a marked descendant propagates its ``root_job_id``, a root job
        (``parent_id is None``) stamps its own ``job_id``, and a legacy child
        with no canonical root marker leaves its children's root ``None``.

        Pass this to ``parent_tags((), job_id=ctx.job_id, root_job_id=ctx.children_root_job_id)``
        around a direct actor invocation so ``ctx.jobs.enqueue(...)`` stamps the
        same lineage a worker or ``actor_runner`` would.
        """
        if self.root_job_id is not None:
            return self.root_job_id
        return JobId(self.job_id) if self.parent_id is None else None

    @override
    async def progress(
        self,
        *,
        step: int | None = None,
        percent: float | None = None,
        detail: str | None = None,
        # jsonb boundary: arbitrary optional JSON data; the runtime requires a dict with str keys.
        data: dict[str, object] | None = None,
    ) -> None:
        """Record a progress report on the context (see
        ``progress_reports``). Signature, scalar argument validation, and
        ``seq`` monotonicity mirror the production
        :meth:`taskq.context.JobContext.progress`; the harness never blocks
        on the network because it never publishes."""
        _validate_progress_args(step=step, percent=percent, detail=detail)
        self.progress_reports.append(
            {
                "seq": len(self.progress_reports) + 1,
                "step": step,
                "percent": percent,
                "detail": detail,
                "data": data,
            }
        )


def _root_marker_value(value: object) -> object:
    """Format a root marker for row metadata, preserving non-UUID runtime values."""
    return str(value) if isinstance(value, UUID) else value


def _resolve_simulated_lineage(
    *,
    job_id: JobId,
    parent_id: JobId | UUID | None,
    root_job_id: JobId | UUID | None,
) -> tuple[JobLineage, JobId | None]:
    """Derive the lineage a worker would report for a simulated dispatch.

    The harness has no claimed row, so it builds the row this job's dispatch
    would carry and hands it to the production
    :func:`~taskq.client._enqueuer.resolve_job_lineage`: the canonical-marker
    rule (only the canonical lowercase text form is lineage truth) and the
    legacy child's unknowable-root rule stay production's, never re-derived
    here. Returns the lineage, whose ``children_root_job_id`` scopes the
    child-enqueue tags, and the row's normalized ``parent_id``.
    """
    simulated_row = replace(
        make_job_row(job_id=job_id),
        parent_id=JobId(parent_id) if parent_id is not None else None,
        metadata=(
            {ROOT_JOB_ID_METADATA_KEY: _root_marker_value(root_job_id)}
            if root_job_id is not None
            else {}
        ),
    )
    return resolve_job_lineage(simulated_row), simulated_row.parent_id


def make_job_context[P: BaseModel](
    payload: P,
    *,
    backend: InMemoryBackend | None = None,
    job_id: JobId | UUID | None = None,
    actor: str = "test_actor",
    queue: str = "default",
    attempt: int = 1,
    claim_epoch: int = 1,
    snooze_count: int = 0,
    cancel_event: asyncio.Event | None = None,
    cancel_origin: CancelOrigin = CancelOrigin.NONE,
    abort_requested: threading.Event | None = None,
    span: Span | None = None,
    worker_id: UUID | None = None,
    jobs: SubJobEnqueuer | None = None,
    log: structlog.stdlib.BoundLogger | None = None,
    deps: dict[str, object] | None = None,
    parent_id: JobId | UUID | None = None,
    root_job_id: JobId | UUID | None = None,
) -> JobContext[P]:
    """Build a harness :class:`JobContext` for *payload* with every other
    job-scope field defaulted.

    A direct unit test needs a context without the ten-plus arguments a
    dispatch supplies. This factory derives the missing wiring from one
    place: it mints a job id, a cancel event, a bound logger, and the
    simulated lineage, and - unless *jobs* is supplied - an
    :class:`~taskq.testing.in_memory.InMemoryBackend` on a
    :class:`~taskq.clock.FakeClock` starting at ``2025-01-01 UTC`` whose
    ``ctx.jobs`` enqueuer writes through it. Supplying *backend* instead
    reuses that backend's worker identity by default and registers the
    context's cancel event with it. To exercise cancellation, pass the
    *job_id* of a running row in that backend; ``write_cancel_request``
    plus ``tick_cancel_polling`` then reach the context as they would for a
    dispatched job.

    A caller that brings its own *jobs* enqueuer skips backend allocation
    when *backend* is omitted; the worker id is then *worker_id* or a
    freshly minted UUIDv7. When both collaborators are supplied, *backend*
    still provides the default worker identity and cancel registration.

    ``parent_id`` / ``root_job_id`` state the fan-out lineage the context
    reports. They resolve through production
    :func:`~taskq.client._enqueuer.resolve_job_lineage` semantics, exactly
    as a claimed row would, and never touch the ambient ``parent_tags()``
    contextvars: a test that wants child enqueues scoped to this job wraps
    its own call in
    ``with parent_tags((), job_id=ctx.job_id, root_job_id=ctx.children_root_job_id):``.
    """
    resolved_job_id: JobId = JobId(job_id) if job_id is not None else new_job_id()
    resolved_cancel_event = cancel_event if cancel_event is not None else asyncio.Event()

    resolved_backend: InMemoryBackend | None
    resolved_jobs: SubJobEnqueuer
    if jobs is not None:
        resolved_backend = backend
        resolved_jobs = jobs
    else:
        resolved_backend = (
            backend
            if backend is not None
            else InMemoryBackend(clock=FakeClock(start=datetime(2025, 1, 1, tzinfo=UTC)))
        )
        resolved_jobs = _make_in_memory_enqueuer(resolved_backend)

    resolved_worker_id = worker_id
    if resolved_worker_id is None:
        resolved_worker_id = (
            resolved_backend.worker_id if resolved_backend is not None else new_uuid()
        )

    lineage, resolved_parent_id = _resolve_simulated_lineage(
        job_id=resolved_job_id, parent_id=parent_id, root_job_id=root_job_id
    )

    resolved_log = (
        log
        if log is not None
        else bind_job_context(
            structlog.get_logger("taskq.testing.job_context"),
            job_id=resolved_job_id,
            actor=actor,
            queue=queue,
            attempt=attempt,
            identity_key=None,
            trace_id="",
        )
    )

    if resolved_backend is not None:
        resolved_backend.register_cancel_event(resolved_job_id, resolved_cancel_event)

    return JobContext[P](
        job_id=resolved_job_id,
        actor=actor,
        queue=queue,
        attempt=attempt,
        claim_epoch=claim_epoch,
        snooze_count=snooze_count,
        payload=payload,
        cancel_event=resolved_cancel_event,
        worker_id=resolved_worker_id,
        jobs=resolved_jobs,
        log=resolved_log,
        span=span,
        deps=deps,
        abort_requested=abort_requested,
        cancel_origin=cancel_origin,
        parent_id=resolved_parent_id,
        root_job_id=lineage.root_job_id,
        decision_sink=(
            as_decision_sink(resolved_backend) if resolved_backend is not None else None
        ),
    )
