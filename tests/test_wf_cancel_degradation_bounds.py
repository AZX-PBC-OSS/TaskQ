"""The operator-cancel estate's degradation signals.

An operator reading a failure record must be able to tell *what* failed, on
two surfaces:

1. The cancelled-claim recovery sweep's pool checkouts are BOUNDED. The
   project already names this failure mode in ``worker/_bootstrap.py``: "the
   dispatcher pool's ``command_timeout`` does not bound a pool ACQUIRE: under
   pool starvation a bare ``pool.acquire`` waits forever, observed once as a
   300s CI hang in this exact path". A bare ``pool.acquire`` would park the
   leader's sole recovery owner of a cancelled workflow claim with no timeout
   signal, no rows metric and no sweep warning.

2. A workflow-cancel write failure records its failure CLASS, the settlement
   STAGE and the pool-checkout BOUND, so a pool-acquire/statement timeout and a
   Postgres error — different remedies — are distinguishable. The same module's
   ``drain-local-queue-failed`` records the same trio; this is its sibling arm.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import Any
from unittest.mock import MagicMock
from uuid import UUID

import pytest
import structlog

from taskq._ids import new_uuid
from taskq.backend._protocol import JobId
from taskq.client._enqueuer import SubJobEnqueuer
from taskq.context import CancelOrigin, JobContext
from taskq.obs import bind_job_context
from taskq.testing.in_memory import PassthroughPayload
from taskq.worker import (
    shutdown as shutdown_mod,  # pyright: ignore[reportPrivateImportUsage]  # Why: the module's own lookups are what the probe patches.
)
from taskq.worker.cancel import _ActiveJob
from taskq.workflows._sweep import reclaim_cancelled_claims


class _StarvationPool:
    """A pool whose connections are all checked out, exactly as asyncpg's is.

    ``asyncpg.Pool.acquire(timeout=None)`` waits on the pool queue with no
    bound; a caller that passes ``timeout=`` gets ``asyncio.TimeoutError``
    when it elapses. The fake reproduces the first shape and records the
    bound each caller asked for.
    """

    def __init__(self) -> None:
        self.acquire_timeouts: list[float | None] = []

    def acquire(self, **kwargs: Any) -> Any:
        self.acquire_timeouts.append(kwargs.get("timeout"))

        @asynccontextmanager
        async def _never() -> AsyncGenerator[Any, None]:
            await asyncio.Event().wait()
            yield MagicMock()  # pragma: no cover - unreachable

        return _never()


async def test_the_cancelled_claim_sweep_bounds_its_pool_wait() -> None:
    """A starved pool must not park the leader's cancel recovery silently."""
    pool = _StarvationPool()
    wsql = MagicMock()
    wsql.schema = "taskq_probe"

    with pytest.raises(TimeoutError):
        await asyncio.wait_for(
            reclaim_cancelled_claims(
                pool,  # type: ignore[arg-type]
                wsql,
                cancellation_grace=timedelta(seconds=0),
                cleanup_grace=timedelta(seconds=0),
                batch_size=10,
            ),
            0.2,
        )

    assert pool.acquire_timeouts, "the sweep never attempted a pool checkout"
    assert pool.acquire_timeouts[0] is not None, (
        "the cancelled-claim recovery sweep makes a bare pool.acquire(): under "
        "pool starvation it waits forever, with no timeout signal, no rows "
        "metric and no sweep-failure warning — the leader's only owner of "
        "cancel-marked workflow nodes is silently parked. Pass a bound (the "
        "worker-side call has deps.settings.dispatcher_command_timeout) and "
        "forward it to terminalize_operator_cancelled_claim's acquire_timeout."
    )


async def test_the_cancelled_claim_sweep_forwards_its_settlement_options(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each settlement inherits the sweep's checkout bound and SQL topology."""
    from taskq.workflows import _worker_execution as wf_exec

    job_id = new_uuid()
    observed: list[tuple[float | None, object]] = []

    class _Conn:
        async def fetch(self, *args: object, **kwargs: object) -> list[dict[str, object]]:
            return [
                {
                    "id": job_id,
                    "locked_by_worker": new_uuid(),
                    "attempt": 1,
                    "claim_epoch": 0,
                }
            ]

    class _Pool:
        def __init__(self) -> None:
            self.acquire_timeouts: list[float | None] = []

        def acquire(self, *, timeout: float | None = None) -> Any:
            self.acquire_timeouts.append(timeout)

            @asynccontextmanager
            async def _cm() -> AsyncGenerator[Any, None]:
                yield _Conn()

            return _cm()

    async def _fenced(*args: object, **kwargs: object) -> str:
        observed.append((kwargs["acquire_timeout"], kwargs.get("prefer_sql")))  # type: ignore[arg-type]
        return "fenced"

    monkeypatch.setattr(wf_exec, "terminalize_operator_cancelled_claim", _fenced)
    pool = _Pool()
    wsql = MagicMock()
    wsql.schema = "taskq_probe"
    wsql.prefer_sql = True

    settled = await reclaim_cancelled_claims(
        pool,  # type: ignore[arg-type]
        wsql,
        cancellation_grace=timedelta(seconds=0),
        cleanup_grace=timedelta(seconds=0),
        acquire_timeout=0.375,
    )

    assert settled == 0
    assert pool.acquire_timeouts == [0.375]
    assert observed == [(0.375, True)]


def _active_job() -> _ActiveJob:
    job_id = UUID("22222222-2222-2222-2222-222222222222")
    task = MagicMock()
    task.done.return_value = False
    task.cancelling.return_value = 0
    ctx = JobContext(
        job_id=job_id,
        actor="flow",
        queue="default",
        attempt=1,
        claim_epoch=0,
        worker_id=new_uuid(),
        payload=PassthroughPayload(),
        jobs=SubJobEnqueuer(
            loop_scope_resolved=None,
            worker_pool=None,
            backend=MagicMock(),
        ),
        log=bind_job_context(
            structlog.get_logger("taskq.test"),
            job_id=job_id,
            actor="flow",
            queue="default",
            attempt=1,
            identity_key=None,
            trace_id="",
        ),
    )
    return _ActiveJob(
        job_id=JobId(job_id),
        task=task,
        ctx=ctx,
        cancel_origin=CancelOrigin.OPERATOR,
        workflow_claim=True,
    )


async def test_the_shutdown_cancel_write_failure_records_its_class(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A settlement *timeout* and a Postgres error must be distinguishable.

    Both arrive at ``_shielded_workflow_cancel``'s ``except Exception``, and
    neither is a clean fence refusal: the entry is unsettled. ``asyncio.timeout``'s
    ``TimeoutError`` carries no message at all, so a record built from
    ``error=str(exc)`` alone renders the exhausted-pool case as an empty string.
    The record therefore carries the failure class, the settlement stage (the
    fallback name when the raised error carries no tag of its own) and the
    pool-checkout bound.
    """
    active = _active_job()

    async def _times_out(*args: object, **kwargs: object) -> Any:
        # The shape ``_finalize_within`` raises: ``asyncio.timeout`` produces
        # a bare TimeoutError with no args and an empty message.
        raise TimeoutError()

    monkeypatch.setattr(shutdown_mod, "terminalize_workflow_operator_cancel", _times_out)
    deps = MagicMock()
    deps.settings.dispatcher_command_timeout = 3.5

    with structlog.testing.capture_logs() as logs:
        verdict = await shutdown_mod._shielded_workflow_cancel(  # pyright: ignore[reportPrivateUsage]  # Why: the arm's own failure record is the subject.
            deps, new_uuid(), active
        )

    # A write that did not answer is neither a verdict nor a clean refusal.
    assert verdict is None
    records = [e for e in logs if e.get("event") == "workflow-cancel-write-failed"]
    assert records, f"the arm did not warn: {[e.get('event') for e in logs]}"
    record = records[0]
    assert record.get("error_type") or record.get("error_class"), (
        "the write-failure record does not name the failure class: "
        f"{sorted(record)!r}. A pool-acquire or statement timeout (TimeoutError, "
        "empty message) and a Postgres error render identically here, and the "
        "sibling arm drain-local-queue-failed in the same module already "
        "carries error_class + stage precisely so a starvation stall is "
        "diagnosable instead of a mystery."
    )
    assert record["error_type"] == "TimeoutError"
    assert record["stage"] == "terminalize_workflow_operator_cancel"
    assert record["acquire_timeout_s"] == 3.5


async def test_an_unbounded_settlement_timeout_does_not_invent_a_bound() -> None:
    """A settings-less caller's pool timeout must not render as ``Nones``.

    The low-level door deliberately keeps ``acquire_timeout=None`` as its
    unbounded contract. A pool-side command timeout can still expire, and the
    diagnostic must name the stage and the absence of an explicit bound rather
    than formatting Python's ``None`` with an ``s`` suffix.
    """
    from taskq.exceptions import settlement_stage_of
    from taskq.workflows._worker_execution import terminalize_operator_cancelled_claim

    class _TimeoutConn:
        async def fetchrow(self, *args: object, **kwargs: object) -> None:
            raise TimeoutError()

    class _Pool:
        def acquire(self, *, timeout: float | None = None) -> Any:
            assert timeout is None

            @asynccontextmanager
            async def _cm() -> AsyncGenerator[Any, None]:
                yield _TimeoutConn()

            return _cm()

    with pytest.raises(TimeoutError) as caught:
        await terminalize_operator_cancelled_claim(
            _Pool(),  # type: ignore[arg-type]
            schema="taskq_probe",
            worker_id=JobId(new_uuid()),
            job_id=JobId(new_uuid()),
        )

    assert str(caught.value) == "read_claim timed out with no explicit bound"
    assert "Nones" not in str(caught.value)
    assert settlement_stage_of(caught.value) == "read_claim"
