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

It also exposes ``abort_requested``, a harness-only convenience property
aliasing the inherited ``_abort_requested`` sync-cancel event so both
cancellation spellings share one event.

Why ``deps`` exists here rather than on production: dependency resolution in
production goes through :func:`taskq._di.solver.solve_dependencies`, which
operates on the actor's typed parameter list, not a mapping. ``deps`` gives
actor test bodies a simple ``(payload, ctx, **deps)`` signature for injecting
ad-hoc stubs without wiring the production DI scope hierarchy into a unit test.
"""

import asyncio
import threading
from dataclasses import dataclass, field
from typing import override
from uuid import UUID

import structlog
from opentelemetry.trace import Span
from pydantic import BaseModel

from taskq.backend._protocol import JobId
from taskq.client._enqueuer import SubJobEnqueuer
from taskq.context import (
    CancelOrigin,
    _validate_progress_args,  # pyright: ignore[reportPrivateUsage]  # Why: share production's exact scalar progress() validation so the harness cannot certify inputs production rejects.
)
from taskq.context import JobContext as _ProductionJobContext

__all__ = ["JobContext"]


@dataclass(frozen=True, slots=True, init=False)
class JobContext[P: BaseModel](_ProductionJobContext[P]):
    """The production job context plus the harness's ``deps`` and progress sink.

    Every actor-facing member of :class:`taskq.context.JobContext` is
    inherited unchanged (``cancellation_requested``, ``cancel_origin``,
    ``cancel_reason``, ``cancel_principal``, ``check_cancelled``,
    ``should_abort``, ``for_each``, the cancel stamps); only
    :meth:`progress` is overridden, to validate and record instead of
    publish. ``deps`` and ``progress_reports`` are the two testing-only
    dataclass fields, while ``abort_requested`` is a harness-only
    convenience property aliasing ``_abort_requested``.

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

    @override
    async def progress(
        self,
        *,
        step: int | None = None,
        percent: float | None = None,
        detail: str | None = None,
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
