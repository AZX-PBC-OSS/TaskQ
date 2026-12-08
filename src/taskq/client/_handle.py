"""Generic :class:`JobHandle`, typed handle to an enqueued job.

Carries a :class:`pydantic.TypeAdapter` for the actor's return type
``R``, which is the mechanism that prevents ``R`` from being a phantom
type parameter. The single blocking accessor :meth:`wait` returns ``R``
(never ``R | None``); it raises on missing / failed / timeout.

The handle reads the backend through ``self._backend`` for
:meth:`wait`; read-back operations (:meth:`status`, :meth:`refresh`,
:meth:`attempts`, :meth:`cancel`) require a :class:`JobsClient` and
raise :class:`RuntimeError` when the handle was constructed without
one.
"""

import asyncio
import contextlib
from collections.abc import AsyncGenerator, AsyncIterator
from datetime import UTC, datetime
from typing import TYPE_CHECKING, cast

from pydantic import BaseModel, TypeAdapter, ValidationError

from taskq.backend._protocol import AttemptRow, Backend, JobId, JobRow, JobStatus
from taskq.backend.statemachine import TERMINAL_STATUSES
from taskq.client._transport import (
    parse_progress_event,
    pg_poll_event_stream,
    redis_event_stream,
)
from taskq.constants import progress_channel
from taskq.exceptions import JobFailed, ResultUnavailable
from taskq.progress._events import ProgressEvent
from taskq.types import CancelResult

if TYPE_CHECKING:
    import redis.asyncio as redis_async

    from taskq.client._jobs import JobsClient
    from taskq.settings import TaskQSettings

__all__ = ["JobHandle"]

_WAIT_POLL_INTERVAL: float = 0.5


class JobHandle[R: BaseModel | None]:
    """Typed handle to a single enqueued job.

    Created by :class:`JobsClient` methods (:meth:`~JobsClient.enqueue`,
    :meth:`~JobsClient.get`) or by :class:`SubJobEnqueuer` (with
    ``backend=`` only). The type parameter ``R`` flows from the
    actor's declared return type through :class:`ActorRef` into this
    handle: ``JobHandle[OrderResult]`` for an actor returning
    ``OrderResult``, ``JobHandle[None]`` for fire-and-forget actors.

    At least one of ``client`` or ``backend`` must be supplied. When
    ``client`` is provided, ``_backend`` is filled from
    ``client.backend``. When only ``backend`` is provided, the four
    read-back methods (:meth:`status`, :meth:`refresh`,
    :meth:`attempts`, :meth:`cancel`) raise :class:`RuntimeError`
    because they require the client's higher-level coordination.
    :meth:`wait` always works (it reads through ``_backend`` directly).

    Why ``result_adapter: TypeAdapter[R]`` is a constructor arg: pyright
    only infers ``R`` for a generic class when the type parameter
    appears in at least one field or method signature. The adapter is
    that field, without it ``R`` would be phantom and inference would
    silently fall back to ``Unknown``.
    """

    def __init__(
        self,
        *,
        row: JobRow,
        result_adapter: TypeAdapter[R],
        was_existing: bool,
        client: "JobsClient | None" = None,
        backend: Backend | None = None,
        _redis_client: "redis_async.Redis | None" = None,
        _settings: "TaskQSettings | None" = None,
    ) -> None:
        if client is None and backend is None:
            raise ValueError(
                "JobHandle requires at least one of client= or backend= (received neither)"
            )
        self._row = row
        self._result_adapter = result_adapter
        self.was_existing: bool = was_existing
        self._deduplicated_onto_terminal: bool = was_existing and row.status in TERMINAL_STATUSES
        self._client = client
        self._backend: Backend = backend if backend is not None else client.backend  # pyright: ignore[reportOptionalMemberAccess]  # Why: client is guaranteed non-None when backend is None; the ValueError above ensures at least one is provided
        self._redis_client: "redis_async.Redis | None" = _redis_client  # noqa: UP037  # Why: redis_async is under TYPE_CHECKING; string annotation prevents a runtime import cycle.
        self._handle_settings: "TaskQSettings | None" = _settings  # noqa: UP037  # Why: TaskQSettings is under TYPE_CHECKING; string annotation prevents a runtime import cycle.

    # ── Properties ─────────────────────────────────────────────────────

    @property
    def job_id(self) -> JobId:
        """The job's unique id."""
        return self._row.id

    @property
    def deduplicated_onto_terminal(self) -> bool:
        """This enqueue deduplicated onto a job that had already finished.

        ``was_existing`` cannot carry this on its own: it is ``True`` for
        every dedup, and the overwhelmingly common dedup, onto a live
        pending or running job, is the mechanism working, the whole
        point of an identity key. The case that needs a signal is the
        rare one where the match was a job that already reached a
        terminal state: no worker will pick that work up, and with a long
        dedup horizon the caller can wait for the rest of the window
        before anyone notices, because the strand looks exactly like the
        success until the work was needed.

        Decided from the row the creating call handed back, so learning
        this costs no second round trip, and frozen there rather than
        re-read from the live row, because it is a verdict about the
        enqueue, not about the job's status now: a dedup onto a running
        job that later finishes was never a strand. It pairs with the
        ``WARN``-level ``enqueue_deduplicated`` line the backend emits
        for the same hit: that one is the operator's signal, this one is
        the caller's.
        """
        return self._deduplicated_onto_terminal

    @property
    def archived(self) -> bool:
        """The last observed row came from the archive tier.

        Mirrors :attr:`row`'s last-observed discipline: it reads
        :attr:`row`'s ``archived`` flag, so it is ``True`` exactly when
        the job's row now lives in ``jobs_archive`` (the hot row was
        pruned), and it advances with every :meth:`refresh` /
        :meth:`status` / :meth:`wait` fetch like the row itself.
        Constructing from an enqueue always starts ``False``.
        """
        return self._row.archived

    @property
    def actor_name(self) -> str:
        """The actor this job targets."""
        return self._row.actor

    @property
    def queue(self) -> str:
        """The queue this job was enqueued on."""
        return self._row.queue

    @property
    def row(self) -> JobRow:
        """The last :class:`JobRow` this handle observed.

        Seeded at construction with the row the creating call fetched,
        and advanced by every successful row fetch through the handle ,
        :meth:`refresh`, :meth:`status`, and :meth:`wait`'s polling loop
        each record the row they just read. :meth:`progress_stream`
        does not advance it, its Redis path fetches no rows, and
        advancing only on the PG fallback would make the semantics
        backend-dependent. Reading the property costs no backend round
        trip: ``handle = await tq.get(id)`` followed by ``handle.row``
        is the single-read pattern for full row state, and a
        long-lived handle's ``row`` stays current as its owner
        refreshes or waits.

        The row is returned by reference (it is frozen and backends
        hand the handle an isolated row); repeated reads between
        fetches return the same object.
        """
        return self._row

    # ── Read-back operations ────────────────────────────────────────────

    def _observe(self, row: JobRow) -> None:
        """Record *row* as the last row this handle observed (:attr:`row`).

         Why a named seam instead of bare ``self._row = row`` at each
         fetch site: the assignment is a dead store from the fetch
         method's own perspective, so an un-named one reads as removable.
         Every successful row fetch through the handle goes through here
        , that single rule is what ``row``'s last-observed semantics are
         built on. :meth:`progress_stream`'s internal polls are
         deliberately outside it: its Redis path fetches no rows, and
         advancing only on the PG fallback would make ``row``'s
         semantics backend-dependent.
        """
        self._row = row

    def _observe_deferred_write(self, row: JobRow, *, was_existing: bool) -> None:
        """Reconcile a deferred write with the row its flush or replay landed.

        An idempotency hit can replace both the original row identity and the
        dedup verdict after the caller already holds this handle.
        """
        self._observe(row)
        self.was_existing = was_existing
        self._deduplicated_onto_terminal = was_existing and row.status in TERMINAL_STATUSES

    async def status(self) -> JobStatus:
        """Return the current status of this job (live read).

        Cheap, non-blocking: a single ``backend.get`` and a status
        projection. No polling. Use this when you want to know the
        state without waiting for a terminal transition. Advances
        :attr:`row` to the fetched row. An id whose row the prune moved
        to ``jobs_archive`` answers from there (its terminal status,
        :attr:`archived` ``True``); only an id that exists in neither
        tier raises.

        Raises:
            RuntimeError: this handle was constructed without a
                :class:`JobsClient`.
            KeyError: the job exists in neither ``jobs`` nor
                ``jobs_archive``.
        """
        if self._client is None:
            raise RuntimeError(
                "JobHandle.status() requires a JobsClient. "
                "This handle was constructed via ctx.jobs.enqueue(); use "
                "the worker's JobsClient to read job state externally."
            )
        row = await self._client.backend.get(self.job_id)
        if row is None:
            raise KeyError(self.job_id)
        self._observe(row)
        return row.status

    async def refresh(self) -> JobRow:
        """Re-read the row from the backend and return the raw
        :class:`JobRow`.

        Useful for callers that want full row state (timestamps,
        attempt counts, error metadata) without going through
        :meth:`wait`. Does not block on terminal state, returns the
        current row whatever its status. Advances :attr:`row` to the
        fetched row, so after a refresh ``handle.row`` and the return
        value are the same row. An id whose row the prune moved to
        ``jobs_archive`` refreshes from there (``archived=True`` on the
        row); only an id that exists in neither tier raises.

        Raises:
            RuntimeError: this handle was constructed without a
                :class:`JobsClient`.
            KeyError: the job exists in neither ``jobs`` nor
                ``jobs_archive``.
        """
        if self._client is None:
            raise RuntimeError(
                "JobHandle.refresh() requires a JobsClient. "
                "This handle was constructed via ctx.jobs.enqueue(); use "
                "the worker's JobsClient to read job state externally."
            )
        row = await self._client.backend.get(self.job_id)
        if row is None:
            raise KeyError(self.job_id)
        self._observe(row)
        return row

    async def attempts(self) -> list[AttemptRow]:
        """Return the attempt rows for this job, ordered by attempt number.

        Raises:
            RuntimeError: this handle was constructed without a
                :class:`JobsClient`.
        """
        if self._client is None:
            raise RuntimeError(
                "JobHandle.attempts() requires a JobsClient. "
                "This handle was constructed via ctx.jobs.enqueue(); use "
                "the worker's JobsClient to read job state externally."
            )
        return await self._client.backend.get_attempts(self.job_id)

    # ── Cancel ─────────────────────────────────────────────────────────

    async def cancel(self, reason: str | None = None) -> CancelResult:
        """Delegate to :meth:`JobsClient.cancel`.

        Raises:
            RuntimeError: this handle was constructed without a
                :class:`JobsClient`.
            KeyError: the job does not exist (never enqueued, or pruned
                past retention); the delegate's contract, a typo'd id and
                a pruned job are indistinguishable here.
        """
        if self._client is None:
            raise RuntimeError(
                "JobHandle.cancel() requires a JobsClient. "
                "This handle was constructed via ctx.jobs.enqueue(); use "
                "the worker's JobsClient to read job state externally."
            )
        return await self._client.cancel(self.job_id, reason)

    # ── Wait ───────────────────────────────────────────────────────────

    async def wait(self, *, timeout: float | None = None) -> R:  # noqa: ASYNC109  # Why: timeout is part of the public API contract; asyncio.timeout() context-manager doesn't fit a polling loop
        """Block until the job reaches a terminal status, then return ``R``.

        Returns the actor's return value, validated through
        :attr:`result_adapter`. The result type is ``R`` exactly ,
        never ``R | None``. Missing or failed results raise. Advances
        :attr:`row` to each row the polling loop fetches, on return,
        the terminal row the result was extracted from. A job whose row
        the prune moved to ``jobs_archive`` waits on (and returns) the
        archived terminal row (:attr:`archived` ``True``); only an id
        that exists in neither tier raises ``KeyError``.

        Raises:
            ResultUnavailable: terminal state reached but no result was
                stored (result TTL expired, actor returned ``None``
                while ``R`` is non-``None``, etc.).
            JobFailed: the job ended in a non-success terminal state
                (``failed`` / ``cancelled`` / ``crashed`` / ``abandoned``);
                the row is attached to the exception for inspection.
            KeyError: the job exists in neither ``jobs`` nor
                ``jobs_archive``.
            TimeoutError: ``timeout`` elapsed before any terminal
                transition was observed.
        """
        deadline: float | None = None
        if timeout is not None:
            deadline = asyncio.get_running_loop().time() + timeout

        while True:
            row = await self._fetch_row_bounded_by(deadline)
            if row is None:
                raise KeyError(self.job_id)
            self._observe(row)
            if row.status in TERMINAL_STATUSES:
                return self._extract_result(row)

            remaining: float
            if deadline is not None:
                remaining = deadline - asyncio.get_running_loop().time()
                if remaining <= 0:
                    raise TimeoutError()
                sleep = min(_WAIT_POLL_INTERVAL, remaining)
            else:
                sleep = _WAIT_POLL_INTERVAL

            await asyncio.sleep(sleep)

    async def _fetch_row_bounded_by(self, deadline: float | None) -> JobRow | None:
        """One backend row fetch for :meth:`wait`, carrying *deadline* onto
        the in-flight fetch itself.

        Why the fetch is bounded and not merely the gaps between polls:
        ``backend.get`` is a wait on something outside the process, and a
        fetch that wedges, a pool acquire with no timeout of its own, a
        black-holed connection, a hung custom backend, would otherwise
        park :meth:`wait` inside the fetch while the caller's deadline
        expires unenforced. :func:`asyncio.wait_for` cancels the wedged
        fetch at the deadline and raises the ``TimeoutError`` :meth:`wait`
        documents. With ``deadline is None`` the fetch is unbounded,
        matching :meth:`wait` called without a timeout.
        """
        if deadline is None:
            return await self._backend.get(self.job_id)
        remaining = deadline - asyncio.get_running_loop().time()
        if remaining <= 0:
            raise TimeoutError()
        return await asyncio.wait_for(self._backend.get(self.job_id), timeout=remaining)

    def _extract_result(self, row: JobRow) -> R:
        """Convert a terminal :class:`JobRow` into ``R`` or raise."""
        if row.status != "succeeded":
            raise JobFailed(row)
        if row.result is None:
            # For ``R = NoneType`` the adapter accepts ``None`` and returns
            # ``None``; for any other ``R`` the adapter raises a
            # :class:`ValidationError` which we surface as
            # :class:`ResultUnavailable`.
            try:
                return self._result_adapter.validate_python(None)
            except ValidationError as exc:
                raise ResultUnavailable(row) from exc
        return self._result_adapter.validate_python(row.result)

    # ── progress_stream ────────────────────────────────────────────────

    async def progress_stream(self) -> AsyncIterator[ProgressEvent]:
        """Stream live progress events for this job.

        When Redis is configured, subscribes to the per-job Redis pub/sub
        channel and yields :class:`~taskq.progress.ProgressEvent` objects in
        real time. When Redis is not available, falls back to polling Postgres
        at 500 ms intervals (jittered ±20%) and synthesising events from row
        diffs; a pool or connection error on a poll is retried on the next
        one.

        Raises :class:`NotImplementedError` when the backend does not
        support progress streaming (the in-memory backend sets its
        ``supports_progress_stream`` capability to False, it has no
        pub/sub), and :class:`~taskq.exceptions.StreamUnavailable` when
        the row could not be re-read for 30 s straight — the Postgres
        poll's own reads, and on the Redis path the safety-net re-reads
        behind the subscription (an infra error out of a re-read is
        retried inside a 30 s budget, one warning per failure; a
        non-infra error propagates untouched).

        The first event on the Redis path is the row as it stands when
        the stream is opened — the same contract :meth:`TaskQ.stream`
        documents: an already-terminal job yields its terminal event and
        returns instead of waiting on a channel that will never speak
        again, and a non-terminal row carrying content (progress has
        moved, or the status moved past the row the handle was
        constructed with) is replayed as the first event, so a fresh
        consumer — a re-attach after a transport cut — does not starve
        until the actor's next publish. A row with nothing to replay
        (``progress_seq == 0`` and no status change) yields nothing
        extra.

        The stream terminates: every poll timeout re-reads the row as a
        safety net (a terminal write whose pub/sub message was dropped —
        Redis pub/sub is fire-and-forget — still ends the stream), and a
        ``terminal=True`` event ends it as on the PG path. The one case
        that never terminates on the Redis path is a job id that reads
        back as missing: the stream cannot know the job's state, so it
        falls through to the subscription (the PG fallback warns and ends
        instead).

        Does not advance :attr:`row`, the Redis path fetches no rows
        through the subscription (the snapshot read and the on-timeout
        safety net below read through ``_backend`` directly without
        recording), and advancing only there would make the semantics
        backend-dependent.
        """
        # getattr with the protocol default (True), not a bare attribute
        # read: ``Backend`` is a Protocol, so a structural (duck-typed)
        # backend that predates this capability does not inherit the
        # ClassVar default, and a bare read would turn the pre-capability
        # behavior (the stream runs and fails however its transport fails)
        # into an AttributeError on the flag read itself. The tolerant read
        # keeps missing-flag == True == exactly the pre-capability
        # behavior; the subscribe_* wake capabilities in worker/ use the
        # same pattern for structural backends.
        if not getattr(self._backend, "supports_progress_stream", True):
            raise NotImplementedError(
                "progress_stream requires Redis; in-memory backend does not support SSE."
            )

        if self._redis_client is not None and self._handle_settings is not None:
            # The snapshot TaskQ.stream's Redis arm takes before
            # subscribing: a job already terminal when this call was made
            # has nothing left to publish, so without this read the
            # generator waited on a silent channel forever (red-proven:
            # tests/test_public_api_ergonomics.py). A missing row falls
            # through to the subscription unchanged.
            current = await self._backend.get(self.job_id)
            if current is not None and current.status in TERMINAL_STATUSES:
                yield self._row_to_progress_event(current, status_changed=True)
                return
            # Native replay for a fresh consumer: a non-terminal row that
            # carries content — progress has moved (progress_seq > 0), or
            # the status moved past the row the handle was constructed
            # with — is yielded as the first event, the same "the row as
            # it stands when the stream is opened" contract TaskQ.stream
            # documents. Without it a re-attach after a transport cut
            # starved until the actor's next publish, minutes on a slow
            # actor. A seq-0 row unchanged from the handle's row yields
            # nothing: the consumer already holds that state, and a
            # phantom first event would double-deliver it. Overlap with
            # the live tail is deduped downstream (decode drops
            # seq <= last_seq below, the on-timeout re-fetch drops
            # unchanged rows).
            if current is not None and (
                current.progress_seq > 0 or current.status != self._row.status
            ):
                # The same discriminator the admission condition above
                # uses: a replay whose status moved past the row the
                # handle holds is a state_change, matching the PG
                # fallback's first event (its last_status seeds None, so
                # its first event is always kind="state_change");
                # progress-only movement stays kind="progress".
                yield self._row_to_progress_event(
                    current, status_changed=current.status != self._row.status
                )
            # aclosing: closed FROM upstream on every exit that is not the
            # transport's own exhaustion - a consumer's ``break`` on the
            # terminal event closes it via GeneratorExit inside the
            # consumer's aclosing, never by draining to StopAsyncIteration.
            # A bare ``async for`` would abandon it suspended at its yield
            # for the GC's asyncgen finalizer to close later, one
            # ``async_generator_athrow`` task per abandoned generator - the
            # residue the loop-leak guard names.
            async with contextlib.aclosing(
                self._progress_stream_redis(
                    last_seq=current.progress_seq if current is not None else -1,
                    last_status=current.status if current is not None else None,
                )
            ) as feed:
                async for event in feed:
                    yield event
        else:
            # aclosing: same upstream-close contract as the Redis path above.
            async with contextlib.aclosing(self._progress_stream_pg()) as feed:
                async for event in feed:
                    yield event

    def _row_to_progress_event(self, row: JobRow, status_changed: bool) -> ProgressEvent:
        """Synthesize a :class:`ProgressEvent` from a :class:`JobRow` snapshot.

        Shared by the PG polling fallback (which maps every poll) and the
        Redis path's snapshot / on-timeout re-fetch (which map a row read
        outside the subscription), so both transports emit identically
        shaped events for the same row.
        """
        kind = "state_change" if status_changed else "progress"
        terminal = row.status in TERMINAL_STATUSES
        return ProgressEvent(
            kind=kind,  # type: ignore[arg-type]  # Why: kind is narrowed to "progress"|"state_change" by the ternary but pyright cannot track str→Literal narrowing.
            job_id=self.job_id,
            actor=row.actor,
            ts=datetime.now(UTC),
            seq=row.progress_seq,
            status=row.status,
            step=row.progress_state.get("step"),  # type: ignore[arg-type]  # Why: progress_state is dict[str, object]; field types are runtime-correct but pyright cannot verify narrowing through a generic dict.
            percent=row.progress_state.get("percent"),  # type: ignore[arg-type]  # Why: same erasure boundary as above.
            detail=row.progress_state.get("detail"),  # type: ignore[arg-type]  # Why: same erasure boundary as above.
            data=row.progress_state.get("data"),  # type: ignore[arg-type]  # Why: same erasure boundary as above.
            terminal=terminal,
        )

    async def _progress_stream_redis(
        self,
        *,
        last_seq: int = -1,
        last_status: JobStatus | None = None,
    ) -> AsyncGenerator[ProgressEvent, None]:
        """Redis pub/sub path for progress_stream."""
        assert self._redis_client is not None
        assert self._handle_settings is not None
        channel = progress_channel(self._handle_settings.schema_name, self.job_id)

        async def _refetch() -> ProgressEvent | None:
            """The safety-net row read behind the subscription, the same
            shape ``TaskQ.stream``'s Redis arm uses: Redis pub/sub is
            fire-and-forget, so a terminal write whose message was
            dropped (or that landed between the snapshot read and the
            subscribe) would otherwise hang the stream forever. A changed
            row yields its event, and a terminal row ends the stream via
            redis_event_stream's terminal check."""
            nonlocal last_seq, last_status
            row = await self._backend.get(self.job_id)
            if row is None:
                return None
            if row.progress_seq == last_seq and row.status == last_status:
                return None
            event = self._row_to_progress_event(row, status_changed=row.status != last_status)
            last_seq = row.progress_seq
            last_status = row.status
            return event

        async def decode(raw_str: str) -> ProgressEvent | None:
            nonlocal last_seq, last_status
            event = parse_progress_event(raw_str, job_id=self.job_id)
            if event is None:
                return None
            if event.kind == "progress" and event.seq <= last_seq:
                return None
            last_seq = event.seq
            # Why the cast: ProgressEvent.status is a plain str on the wire
            # (Redis pub/sub payload), the state variable carries JobStatus
            # for the row-diff comparison; every value here originated as a
            # JobRow.status literal.
            last_status = cast("JobStatus", event.status)
            return event

        # aclosing: closed FROM upstream on every exit that is not the
        # transport's own exhaustion (progress_stream's GeneratorExit); a
        # bare ``async for`` would abandon redis_event_stream suspended
        # mid-iteration, deferring the pubsub unsubscribe/close to the GC's
        # asyncgen finalizer - an ``async_generator_athrow`` task the
        # loop-leak guard names, and an unbounded delay on the cleanup.
        async with contextlib.aclosing(
            redis_event_stream(
                self._redis_client,
                channel,
                poll_timeout=30.0,
                decode_message=decode,
                on_timeout=_refetch,
                job_id=self.job_id,
            )
        ) as stream:
            async for event in stream:
                yield event

    async def _progress_stream_pg(self) -> AsyncGenerator[ProgressEvent, None]:
        """PG polling fallback path for progress_stream."""

        def row_to_event(row: JobRow, status_changed: bool) -> ProgressEvent:
            return self._row_to_progress_event(row, status_changed)

        # aclosing: closed FROM upstream on every exit that is not the
        # transport's own exhaustion (progress_stream's GeneratorExit); a
        # bare ``async for`` would abandon pg_poll_event_stream suspended
        # mid-iteration for the GC's asyncgen finalizer to close later -
        # an ``async_generator_athrow`` task the loop-leak guard names.
        async with contextlib.aclosing(
            pg_poll_event_stream(
                lambda: self._backend.get(self.job_id),
                row_to_event,
                job_id=self.job_id,
                poll_interval=_WAIT_POLL_INTERVAL,
            )
        ) as stream:
            async for event in stream:
                yield event
