"""Generic :class:`JobHandle`, typed handle to an enqueued job.

Carries a :class:`pydantic.TypeAdapter` for the actor's return type
``R``, which is the mechanism that prevents ``R`` from being a phantom
type parameter. The blocking accessor :meth:`wait` returns ``R`` (never
``R | None``) and raises on missing / failed / timeout; the bounded
single-read :meth:`poll_result` returns ``R | NotFinished`` for callers
that poll the backend themselves.

The handle reads the backend through ``self._backend`` for
:meth:`wait` and :meth:`poll_result`; read-back operations
(:meth:`status`, :meth:`refresh`, :meth:`attempts`, :meth:`cancel`)
require a :class:`JobsClient` and raise :class:`RuntimeError` when the
handle was constructed without one.
"""

import asyncio
import contextlib
import math
from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import TYPE_CHECKING

from pydantic import BaseModel, TypeAdapter, ValidationError

from taskq.backend._protocol import AttemptRow, Backend, JobId, JobRow, JobStatus
from taskq.backend.statemachine import TERMINAL_STATUSES
from taskq.client._transport import progress_event_stream
from taskq.exceptions import JobFailed, ResultUnavailable
from taskq.progress._events import ProgressEvent
from taskq.types import CancelResult

if TYPE_CHECKING:
    import redis.asyncio as redis_async

    from taskq.client._jobs import JobsClient
    from taskq.settings import TaskQSettings

__all__ = ["JobHandle", "NotFinished"]

_WAIT_POLL_INTERVAL: float = 0.5
"""Cadence :meth:`JobHandle.wait` re-reads a non-terminal row at.

Distinct from the progress transport's own Postgres cadence
(``_transport.PROGRESS_STREAM_PG_POLL_INTERVAL_SECS``): waiting for a result
and streaming progress are different observations, and each bounds its own
poll."""


def _validated_timeout(value: object, *, name: str, allow_zero: bool) -> float:
    """Validate a caller-supplied timeout bound before any backend I/O.

    ``bool`` is rejected even though it subclasses ``int`` (``True`` as a
    budget is an accident, not a delay), as are non-numeric values,
    ``nan``/``inf``, and out-of-range values. Failing here rather than after
    the read keeps a mistyped bound from parking a caller — ``nan`` in
    particular compares false against every deadline.
    """
    bound = "non-negative" if allow_zero else "positive"
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a finite, {bound} number of seconds, got {value!r}")
    try:
        number = float(value)
    except OverflowError as exc:
        raise ValueError(
            f"{name} must be a finite, {bound} number of seconds, got {value!r}"
        ) from exc
    if not math.isfinite(number) or (number < 0 if allow_zero else number <= 0):
        raise ValueError(f"{name} must be a finite, {bound} number of seconds, got {value!r}")
    return number


@dataclass(frozen=True, slots=True)
class NotFinished:
    """The :meth:`JobHandle.poll_result` outcome for a non-terminal job.

    ``status`` is the status the single read observed (``pending``,
    ``scheduled``, or ``running``), so a poll endpoint can answer with the live
    state without a second read. A terminal job never returns this: it returns
    the validated result ``R`` or raises exactly as :meth:`JobHandle.wait`
    does.
    """

    status: JobStatus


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
    :meth:`wait` and :meth:`poll_result` always work (they read through
    ``_backend`` directly).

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
        :meth:`status` / :meth:`wait` / :meth:`poll_result` fetch like the
        row itself. Constructing from an enqueue always starts ``False``.
        """
        return self._row.archived

    @property
    def actor_name(self) -> str:
        """The actor this job targets."""
        return self._row.actor

    @property
    def queue(self) -> str:
        """The recorded placement label (``jobs.queue``) for this job.

        This stays the first-placement and historical label even when
        ``row.queue_override`` pins live routing to another queue.
        """
        return self._row.queue

    @property
    def row(self) -> JobRow:
        """The last :class:`JobRow` this handle observed.

        Seeded at construction with the row the creating call fetched,
        and advanced by every successful row fetch through the handle:
        :meth:`refresh`, :meth:`status`, :meth:`wait`'s polling loop, and
        :meth:`poll_result` each record the row they just read.
        :meth:`progress_stream` does not advance it, its transport reads are
        not recorded on the handle, and advancing only on the PG fallback
        would make the semantics backend-dependent. Reading the property costs
        no backend round trip: ``handle = await tq.get(id)`` followed by ``handle.row``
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
         built on. :meth:`progress_stream`'s internal reads are
         deliberately outside it, and advancing only on the PG fallback
         would make ``row``'s semantics backend-dependent.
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
            KeyError: the job exists in neither ``jobs`` nor
                ``jobs_archive``. A typo'd id and an archive-expired id
                are indistinguishable here.
        """
        if self._client is None:
            raise RuntimeError(
                "JobHandle.cancel() requires a JobsClient. "
                "This handle was constructed via ctx.jobs.enqueue(); use "
                "the worker's JobsClient to read job state externally."
            )
        return await self._client.cancel(self.job_id, reason)

    # ── Read result ────────────────────────────────────────────────────

    async def poll_result(self, *, read_timeout: float | None = None) -> R | NotFinished:
        """Read the job once and return ``R`` only if it has finished.

        Performs at most one ``backend.get`` and never polls or sleeps, so a
        caller that owns the poll cadence (an HTTP endpoint, an orchestrator
        checking terminal results, a backend-only handle) can read the current
        outcome without blocking. Works identically on client-backed and
        backend-only handles. Advances :attr:`row` (and :attr:`archived`) to
        the fetched row, exactly as :meth:`wait` does.

        Args:
            read_timeout: Maximum seconds for the single backend read. ``None``
                leaves the read unbounded, as :meth:`wait` without a timeout
                does. Must be a finite positive number when given.

        Returns:
            ``NotFinished(status=...)`` when the job is not terminal, else the
            validated result. A terminal ``JobHandle[None]`` returns ``None``,
            unambiguously distinct from ``NotFinished``.

        Raises:
            ValueError: ``read_timeout`` is not a finite positive number. Raised
                before the backend is touched.
            KeyError: the job exists in neither ``jobs`` nor ``jobs_archive``.
                :attr:`row` keeps the last row this handle observed.
            JobFailed: the job ended in a non-success terminal state.
            ResultUnavailable: the job succeeded but no usable result is stored.
            pydantic.ValidationError: the stored result does not match ``R``.
            TimeoutError: ``read_timeout`` elapsed before the read returned.
        """
        bounded_read = (
            None
            if read_timeout is None
            else _validated_timeout(read_timeout, name="read_timeout", allow_zero=False)
        )
        async with asyncio.timeout(bounded_read):
            row = await self._backend.get(self.job_id)
        if row is None:
            raise KeyError(self.job_id)
        self._observe(row)
        if row.status not in TERMINAL_STATUSES:
            return NotFinished(status=row.status)
        return self._extract_result(row)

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
            ValueError: ``timeout`` is not a finite non-negative number.
                Raised before the backend is touched.
        """
        deadline: float | None = None
        if timeout is not None:
            bounded_wait = _validated_timeout(timeout, name="timeout", allow_zero=True)
            deadline = asyncio.get_running_loop().time() + bounded_wait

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

    def _live_redis_client(self) -> "redis_async.Redis | None":
        """The Redis client this handle's stream subscribes through, per use.

        Resolved through the owning :class:`~taskq.client.JobsClient` when
        the handle has one, so a credential rotation that installs a
        replacement client is followed onto the live generation rather than
        a construction-time snapshot. A backend-only handle has no client
        owner and therefore always streams via the Postgres fallback.
        """
        if self._client is not None:
            return self._client.redis_client
        return None

    async def progress_stream(
        self, *, include_children: bool = False
    ) -> AsyncIterator[ProgressEvent]:
        """Stream live progress events for this job, or for its root tree.

        When Redis is configured, subscribes to the per-job Redis pub/sub
        channel and yields :class:`~taskq.progress.ProgressEvent` objects in
        real time. When Redis is not available, falls back to polling Postgres
        at 500 ms intervals (jittered ±20%) and synthesising events from row
        diffs; a pool or connection error on a poll is retried on the next
        one.

        ``include_children=True`` streams the stamped sub-job fan-out tree
        rooted at this job instead: this job's own channel plus the tree
        channel every stamped descendant publishes to, on one pubsub
        connection, at any depth. The stream then ends only when Postgres
        reports both that the root is terminal and that no stamped descendant
        is still live, so a root that finishes before its children keeps the
        stream open until the tree comes to rest. Pre-stamp descendants
        (parent-linked rows without a canonical ``root_job_id`` marker) and
        workflow nodes are outside tree streaming, so a legacy root with
        unstamped descendants may end its stream before those descendants
        finish. Tree mode requires Redis - a descendant set has no bounded
        Postgres poll fallback - and raises :class:`NotImplementedError`
        without it. It raises :class:`ValueError` when this job is itself a
        descendant (naming its root when stamped, or stating that its root
        cannot be determined for a parent-linked row without a canonical
        ``root_job_id`` marker).

        Raises :class:`NotImplementedError` when the backend does not
        support progress streaming (the in-memory backend sets its
        ``supports_progress_stream`` capability to False, it has no
        pub/sub), :class:`~taskq.exceptions.ClientNotOpenError` (a
        :class:`RuntimeError` subclass) if the owning client closes between
        transport selection and opening the Redis subscription, and
        :class:`~taskq.exceptions.StreamUnavailable` when
        the row could not be re-read for 30 s straight — the Postgres
        poll's own reads, and on the Redis path the safety-net re-reads
        behind the subscription (an infra error out of a re-read is
        retried inside a 30 s budget, one warning per failure; a
        non-infra error propagates untouched).

        The opening read applies the "row as it stands when the stream opens"
        contract :meth:`TaskQ.stream` documents, refined for a handle that
        already holds a snapshot and applied uniformly across the Redis, tree,
        and Postgres polling transports. In single-job mode, a terminal row
        always yields its terminal event and returns instead of waiting on a
        channel that will never speak again. A non-terminal row is replayed as
        the first event only when the handle's snapshot differs from it in
        ``progress_seq`` or status (a bare job id handed to
        :meth:`TaskQ.progress_stream` holds no snapshot, so it always replays
        the opening row); a handle snapshot that already matches the current
        sequence, zero or nonzero, and status receives no duplicate opening
        event, and the live tail starts at the current
        ``(progress_seq, status)``. A sequence-0 row with no status change
        therefore yields nothing extra.

        The stream terminates: every poll timeout re-reads the row as a
        safety net (a terminal write whose pub/sub message was dropped,
        because Redis pub/sub is fire-and-forget, still ends the stream), and a
        ``terminal=True`` event ends it as on the PG path. The one case
        that never terminates on the single-job Redis path is a job id that
        reads back as missing: the stream cannot know the job's state, so it
        falls through to the subscription (the PG fallback warns and ends
        instead). A *tree* stream cannot be proven at rest without its root
        row, so ``include_children=True`` raises :class:`KeyError` for a root
        that exists in neither ``jobs`` nor ``jobs_archive``.

        In tree mode, envelopes naming another tree are dropped (with a
        warning) and never delivered or tracked, ``(seq, status)`` repeats per
        job are suppressed while a status change at an unchanged ``seq`` still
        delivers, and a tree exceeding 4096 distinct jobs ever seen across the
        stream's lifetime ends the stream with
        :class:`~taskq.exceptions.ProgressTreeTooLargeError` rather than
        silently forgetting an earlier job.

        Does not advance :attr:`row`: the opening reads and on-timeout
        safety-net reads go through ``_backend`` directly without being
        recorded, and advancing only on the PG fallback would make the
        semantics backend-dependent.
        """
        async with contextlib.aclosing(
            progress_event_stream(
                self._backend,
                self.job_id,
                snapshot=self._row,
                resolve_redis_client=self._live_redis_client,
                schema_name=(
                    self._handle_settings.schema_name if self._handle_settings is not None else None
                ),
                include_children=include_children,
            )
        ) as feed:
            async for event in feed:
                yield event
