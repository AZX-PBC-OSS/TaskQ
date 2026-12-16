"""Regression tests for the worker and client hardening contracts.

Each section pins one behavioural contract: progress-flush atomicity,
rate-limit registry idempotence, terminal-write failure propagation, SQL
template time domains and attempt fencing, sub-job batch id passthrough,
and token-bucket cold-start admission. Tests that need a live Postgres
are marked ``integration`` and reuse the shared fixtures from
:mod:`taskq.testing.fixtures` via ``tests/conftest.py``.
"""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import timedelta
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID

import pytest

from taskq._ids import new_base62, new_uuid
from taskq.progress._buffer import _ProgressBuffer
from taskq.progress._flush import _flush_buffer
from taskq.ratelimit.registry import RateLimitRegistry
from taskq.ratelimit.token_bucket import TokenBucket
from taskq.testing.fixtures import _open_pg_backend

_JOB_ID = UUID("aaaaaaaa-bbbb-cccc-dddd-000000000001")
_WORKER_ID = UUID("11111111-2222-3333-4444-555555555555")


# ── Progress flush survives a late update landing mid-flight ────────────


def _make_gated_pool(
    *, returning_row: dict[str, object] | None, release_event: asyncio.Event
) -> MagicMock:
    """A pool mock whose fetchrow blocks on `release_event` before returning.

    Lets the test mutate the buffer while `_flush_buffer` is suspended
    inside the `await conn.fetchrow(...)` call, simulating a ctx.progress()
    call landing mid-flight.
    """
    conn = AsyncMock()

    async def _fetchrow(*_args: object, **_kwargs: object) -> dict[str, object] | None:
        await release_event.wait()
        return returning_row

    conn.fetchrow.side_effect = _fetchrow

    pool = MagicMock()

    @asynccontextmanager
    async def _acquire(
        timeout: float | None = None,  # noqa: ASYNC109  # Why: mirrors asyncpg.Pool.acquire's signature; the flush's checkout budget must reach the double.
    ) -> AsyncGenerator[AsyncMock, None]:
        yield conn

    pool.acquire = _acquire
    return pool


@pytest.mark.asyncio
async def test_flush_buffer_survives_late_update_mid_flight() -> None:
    """A ctx.progress() call landing during the DB await is not discarded.

    Regression for the lost-update race: the old `_flush_buffer` snapshot
    the buffer, awaited the DB write, then wholesale-reset
    (base_seq=returned, delta=0, dirty=False, pending_state={}) - silently
    dropping any mutation that happened during the await.
    """
    release_event = asyncio.Event()
    pool = _make_gated_pool(returning_row={"progress_seq": 5}, release_event=release_event)

    progress_buffers: dict[UUID, _ProgressBuffer] = {}
    buf = _ProgressBuffer(job_id=_JOB_ID, base_seq=0)
    buf.pending_seq_delta = 5
    buf.pending_state["step"] = "phase-1"
    buf.dirty = True
    progress_buffers[_JOB_ID] = buf

    flush_task = asyncio.create_task(
        _flush_buffer(pool, "taskq", _JOB_ID, _WORKER_ID, buf, progress_buffers)
    )
    await asyncio.sleep(0)  # let the flush task reach the gated fetchrow

    # Late update lands while the flush is suspended awaiting the DB.
    buf.pending_seq_delta += 1
    buf.pending_state["step"] = "phase-2"

    release_event.set()
    await flush_task

    # The DB write reflects the snapshot (delta=5); base_seq is now 5.
    assert buf.base_seq == 5
    # The late delta (+1) survives - not clobbered by a delta=0 reset.
    assert buf.pending_seq_delta == 1
    # The late state mutation survives.
    assert buf.pending_state == {"step": "phase-2"}
    # Buffer remains dirty so the next flush picks up the late update.
    assert buf.dirty is True


@pytest.mark.asyncio
async def test_flush_buffer_clean_when_no_late_update() -> None:
    """Sanity check: with no concurrent mutation, flush still fully clears."""
    release_event = asyncio.Event()
    release_event.set()
    pool = _make_gated_pool(returning_row={"progress_seq": 3}, release_event=release_event)

    progress_buffers: dict[UUID, _ProgressBuffer] = {}
    buf = _ProgressBuffer(job_id=_JOB_ID, base_seq=0)
    buf.pending_seq_delta = 3
    buf.pending_state["step"] = "done"
    buf.dirty = True
    progress_buffers[_JOB_ID] = buf

    await _flush_buffer(pool, "taskq", _JOB_ID, _WORKER_ID, buf, progress_buffers)

    assert buf.base_seq == 3
    assert buf.pending_seq_delta == 0
    assert buf.pending_state == {}
    assert buf.dirty is False


# ── Rate-limit registry: register() is idempotent by value ─────────────


def test_register_identical_token_bucket_is_noop() -> None:
    registry = RateLimitRegistry()
    a = TokenBucket(name="dup", capacity=10, refill_per_second=1, backend="memory")
    b = TokenBucket(name="dup", capacity=10, refill_per_second=1, backend="memory")

    registry.register(a)
    registry.register(b)  # identical config - no-op, no raise

    assert registry.get_rate_limit("dup") is a


def test_register_conflicting_token_bucket_raises_naming_both() -> None:
    registry = RateLimitRegistry()
    a = TokenBucket(name="dup", capacity=10, refill_per_second=1, backend="memory")
    b = TokenBucket(name="dup", capacity=20, refill_per_second=1, backend="memory")

    registry.register(a)
    with pytest.raises(ValueError) as excinfo:
        registry.register(b)

    message = str(excinfo.value)
    assert "dup" in message
    # the refusal names the differing fields with both sides' values — never
    # the repr (an address, not a diagnosis).
    assert "capacity: 10 vs 20" in message
    assert "object at 0x" not in message


# ── Terminal-write failure propagates, never mislabels the actor error ──


class _RaisingBackend:
    """Backend stub whose mark_failed_or_retry raises once, then would succeed.

    Only the raising behaviour is exercised - the test checks that the
    infra exception propagates out of ``_handle_generic_exception`` (so
    the caller - ``_run_terminal_path`` or ``dispatch.py`` - can catch it
    consistently), rather than being swallowed internally (which would
    cause a false terminal Redis publish via ``_run_terminal_path``).
    """

    def __init__(self, exc: BaseException) -> None:
        self._exc = exc
        self.calls = 0

    async def mark_failed_or_retry(self, **_kwargs: object) -> None:
        self.calls += 1
        raise self._exc

    async def get(self, _job_id: object) -> None:
        """The exhausted-budget acknowledgement check reads the row back."""
        return None


@pytest.mark.asyncio
async def test_handle_generic_exception_propagates_infra_write_failure() -> None:
    """An infra exception from the terminal write propagates out of
    _handle_generic_exception, so _run_terminal_path's outer guard (or the
    dispatch.py direct-call guard) catches it consistently - instead of
    swallowing it and causing a false terminal Redis publish."""
    import asyncpg
    import structlog

    from taskq.retry import RetryPolicy
    from taskq.testing.actor import StubActorConfig
    from taskq.testing.jobs import make_job_row
    from taskq.worker._handlers import _TERMINAL_WRITE_ATTEMPTS, _handle_generic_exception

    infra_exc = asyncpg.PostgresConnectionError("connection lost")
    backend = _RaisingBackend(infra_exc)
    job = make_job_row(attempt=1, max_attempts=3)
    actor_config = StubActorConfig(retry=RetryPolicy(max_attempts=3))
    log = structlog.get_logger("test")

    class _FakeSpan:
        def add_event(self, *_args: object, **_kwargs: object) -> None:
            return None

    actor_exc = RuntimeError("actor blew up")

    # The infra exception now propagates - the caller is responsible for
    # catching it (see _run_terminal_path and dispatch.py).
    with pytest.raises(asyncpg.PostgresConnectionError):
        await _handle_generic_exception(
            backend,  # type: ignore[arg-type]
            job,
            _WORKER_ID,
            actor_exc,
            actor_config,
            timedelta(hours=24),
            _FakeSpan(),  # type: ignore[arg-type]
            log,
        )

    # Every attempt of the bounded retry budget was spent on the write and
    # nothing else was written: the infra error is neither swallowed nor
    # re-routed into a second terminal write.
    assert backend.calls == _TERMINAL_WRITE_ATTEMPTS


@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["timeout", "snooze", "generic"])
async def test_dispatch_exception_swallows_infra_failure_all_handlers(
    path: str,
) -> None:
    """Infra failures during any terminal handler's write are caught in
    _run_terminal_path - not just _handle_generic_exception's - so they can
    never be re-dispatched into generic handling as the actor's failure."""
    import asyncpg
    import structlog

    from taskq.exceptions import Snooze
    from taskq.retry import RetryPolicy
    from taskq.testing.actor import StubActorConfig
    from taskq.testing.jobs import make_job_row
    from taskq.worker._handlers import _TERMINAL_WRITE_ATTEMPTS, _dispatch_exception

    infra_exc = asyncpg.PostgresConnectionError("connection lost")

    class _RaisingTerminalBackend:
        def __init__(self) -> None:
            self.calls = 0

        async def mark_failed_or_retry(self, *_args: object, **_kwargs: object) -> object:
            self.calls += 1
            raise infra_exc

        async def mark_snoozed(self, *_args: object, **_kwargs: object) -> str:
            self.calls += 1
            raise infra_exc

        async def get(self, _job_id: object) -> None:
            """The exhausted-budget acknowledgement check reads the row back."""
            return None

    backend = _RaisingTerminalBackend()
    job = make_job_row(attempt=1, max_attempts=3)
    actor_config = StubActorConfig(retry=RetryPolicy(max_attempts=3))
    log = structlog.get_logger("test")

    class _FakeSpan:
        def add_event(self, *_args: object, **_kwargs: object) -> None:
            return None

    if path == "timeout":
        exc: BaseException = TimeoutError("actor timed out")
    elif path == "snooze":
        exc = Snooze(timedelta(seconds=30))
    else:
        exc = RuntimeError("actor blew up")

    # Must not raise - the infra exception is caught in _run_terminal_path.
    outcome = await _dispatch_exception(
        exc,
        backend=backend,  # type: ignore[arg-type]
        job=job,
        worker_id=_WORKER_ID,
        actor_config=actor_config,
        max_retry_backoff=timedelta(hours=24),
        consumer_span=_FakeSpan(),  # type: ignore[arg-type]
        log=log,
        progress_buffers=None,
        worker_pool=None,
        settings=None,
        redis_client=None,
    )

    assert backend.calls == _TERMINAL_WRITE_ATTEMPTS
    assert outcome in ("failed", "scheduled")


# ── Rendered templates use clock_timestamp(), never now() ───────────────


def test_no_rendered_sql_template_uses_now() -> None:
    """No template in ``SqlTemplates`` may call ``now()``.

    ``now()`` is transaction-START time; ``clock_timestamp()`` is statement
    time.  Several of these templates run as the Nth statement of a
    transaction the caller opened (the batch templates take a caller-supplied
    connection; the terminal writes and sweeps run inside multi-statement
    transactions), so under ``now()`` their predicates and stamps are judged
    against a stale instant.  See
    ``test_clock_domain_isolation.test_sweeps_judge_cutoffs_at_statement_time_
    not_transaction_start`` for the behavioural proof that this is a live
    difference, not a stylistic one.

    Why a source-text assertion is legitimate here - and must not be
    "fixed" into a behavioural one: this is an INVENTORY guard over
    generated SQL, the same category as the CI-workflow tests.  There is no
    runtime expression to observe; a new template is a new string, and the
    only way to hold the whole set to the invariant is to read the set.  A
    behavioural test per template would cost a container round-trip each and
    still miss the template added tomorrow.

    SQL comments are stripped first: several templates discuss ``now()`` in
    prose explaining why they do not use it.
    """
    import dataclasses
    import re
    from typing import cast

    from taskq.backend._sql_templates import render

    sql = render("taskq")
    offenders: list[str] = []
    for field in dataclasses.fields(sql):
        value: object = getattr(sql, field.name)
        # SqlTemplates carries three shapes of field, and only two are SQL:
        # template text (str) and column-name tuples (checked too, so a future
        # template field of either shape is covered). The rest are the
        # get-or-create capability attestations that SELECT which conflict
        # clause to render - ``supports_on_conflict_do_select`` (bool). It carries no SQL text,
        # so there is nothing here to police; the DO SELECT arms they select
        # between are real str fields (``enqueue_do_select``,
        # ``enqueue_batch_do_select``) and ARE walked below. Skipping them is
        # not a coverage gap - it is the difference between a template and the
        # switch that picks one.
        if isinstance(value, str):
            parts: list[str] = [value]
        elif isinstance(value, tuple):
            parts = list(cast(tuple[str, ...], value))
        else:
            continue
        if any("now()" in re.sub(r"--[^\n]*", "", part) for part in parts):
            offenders.append(field.name)
    assert offenders == [], (
        f"templates using transaction-start now() instead of statement-time "
        f"clock_timestamp(): {offenders}"
    )


# ── Attempt-epoch fencing: every worker-fenced terminal template ──────
# carries the attempt conjunct


def test_worker_fenced_terminal_templates_carry_the_attempt_epoch_conjunct() -> None:
    """Every worker-fenced terminal-write template must fence on the
    attempt epoch, one conjunct deeper than the worker fence.

    The worker fence (``status = 'running' and locked_by_worker = $n``)
    cannot distinguish attempt N's stale handler from attempt N+1's live
    one on the same worker after a stall → sweep reclaim → same-worker
    redispatch: the stale handler's terminal write matches the guard and
    falsely terminalises the redispatched attempt with the old attempt's
    result. Guard against this with an attempt-identity epoch on every
    terminal write - a conjunct binding the update to the specific
    redispatched attempt so a stale handler's late write cannot land on
    its row. The behavioural pin is
    ``tests/test_rt_terminal_write_fencing.py`` (integration) and
    ``tests/test_in_memory_terminal_writes.py`` (the twin mirror); this
    is the template inventory guard - every arm of every fenced
    template must carry the conjunct, and the expected counts pin that
    no arm is missed.

    Source-text assertion over rendered SQL - the same inventory-guard
    category and rationale as ``test_no_rendered_sql_template_uses_now``
    above: the guard shape IS the contract, and only reading the set
    holds every arm of every template (including the one added tomorrow)
    to it.
    """
    from taskq.backend._sql_templates import render

    sql = render("taskq")
    # (template, conjunct needle, expected occurrences - one per fenced
    # UPDATE arm). The single-statement templates have one arm; the
    # multi-arm arbiters carry the conjunct in every arm so a stale
    # epoch cannot reach any outcome.
    fenced: tuple[tuple[str, str, int], ...] = (
        ("mark_succeeded", "AND attempt = $8", 1),
        ("mark_failed", "AND attempt = $8", 1),
        ("mark_cancelled", "AND attempt = $5", 1),
        ("mark_retry", "AND j.attempt = (SELECT attempt FROM params)", 2),
        # mark_snoozed has exactly three arms (snoozed, deadline_cancelled,
        # deadline_failed): a deferral's terminal exits are the job's own
        # deadline, which a cancel-carrying row exits as 'cancelled' (the
        # cancel-first arm) and a clean row as 'failed'; the
        # denial/budget arm no longer exists to fence.
        ("mark_snoozed", "AND j.attempt = (SELECT attempt FROM params)", 3),
        ("mark_retry_after_consume_true", "AND j.attempt = (SELECT attempt FROM params)", 4),
        ("mark_retry_after_consume_false", "AND j.attempt = (SELECT attempt FROM params)", 3),
    )
    for template, needle, expected in fenced:
        rendered: str = getattr(sql, template)
        assert rendered.count(needle) == expected, (
            f"{template} must fence every UPDATE arm on the attempt epoch "
            f"({needle!r} expected {expected}x, found {rendered.count(needle)}x) - "
            "a stale attempt's terminal write must no-op after a same-worker "
            "reclaim/redispatch, exactly as a different worker's late write "
            "already does"
        )


# ── SubJobEnqueuer.enqueue_batch passes a supplied batch_id through ─────


@pytest.mark.asyncio
async def test_sub_job_enqueuer_enqueue_batch_uses_supplied_batch_id() -> None:
    import dataclasses
    from datetime import UTC, datetime

    from examples.actors.basic import CounterPayload, counter

    from taskq.backend._protocol import BatchRow, EnqueueArgs, JobRow
    from taskq.batch import EnqueueItem
    from taskq.client._enqueuer import SubJobEnqueuer
    from taskq.testing.jobs import make_job_row

    class _EnqueueOnlyBackend:
        supports_transactional_simulation = False

        def __init__(self) -> None:
            self.get_batch_calls: list[UUID] = []

        async def enqueue(self, args: EnqueueArgs) -> JobRow:
            base = make_job_row(actor=args.actor, queue=args.queue, payload=args.payload)
            return dataclasses.replace(base, id=args.id, metadata=dict(args.metadata))

        async def get_actor_max_pending(self) -> dict[str, int | None]:
            # No stored rows → capacity resolution falls back to literals,
            # the pre-operator-ownership behavior this test exercises.
            return {}

        async def get_batch(self, batch_id: UUID) -> BatchRow | None:
            # The fallback arm reads the batch row before writing members:
            # a terminal row must refuse, an active row appends. The double
            # answers with an active row so the write proceeds, and records
            # the queried id so the test pins the supplied batch_id
            # passthrough at the read boundary too.
            self.get_batch_calls.append(batch_id)
            return BatchRow(
                id=batch_id,
                queue="default",
                status="active",
                expected_size=1,
                consecutive_failures=0,
                failure_threshold=None,
                finalizer_job_id=None,
                originating_actor=None,
                created_at=datetime.now(UTC),
                completed_at=None,
                metadata={},
            )

    backend = _EnqueueOnlyBackend()
    enqueuer = SubJobEnqueuer(
        loop_scope_resolved=None,
        worker_pool=MagicMock(),
        backend=backend,  # type: ignore[arg-type]
    )

    supplied_batch_id = new_uuid()

    items = [EnqueueItem(actor_ref=counter, payload=CounterPayload(n=1))]

    batch = await enqueuer.enqueue_batch(items, batch_id=supplied_batch_id)

    assert len(batch.item_handles) == 1
    row = batch.item_handles[0]._row
    assert batch.batch_id == supplied_batch_id
    assert row.metadata is not None
    assert row.metadata.get("batch_id") == str(supplied_batch_id)
    # The fallback arm's terminal-batch preflight queried this id: the
    # supplied batch_id reached the read boundary, not a regenerated one.
    assert backend.get_batch_calls == [supplied_batch_id]


# ── Token-bucket PG cold-start admits exactly one of two racers ─────────


@pytest.mark.integration
@pytest.mark.asyncio
async def test_pg_token_bucket_cold_start_single_admission(pg_dsn: str) -> None:
    """Two concurrent first acquires on a capacity=1 bucket admit exactly 1.

    Regression for the cold-start race: SELECT ... FOR UPDATE cannot lock a
    row that doesn't exist yet, so two concurrent first acquires can both
    read `row is None`, each computing tokens=capacity
    independently and both being admitted.
    """
    from datetime import UTC, datetime

    from taskq.settings import WorkerSettings
    from taskq.testing.clock import FakeClock

    schema = f"tbcs_{new_base62()}".lower()
    stack, deps, _backend = await _open_pg_backend(pg_dsn, schema_name=schema)
    try:
        settings = WorkerSettings.load_from_dict(
            {"pg_dsn": pg_dsn, "schema_name": deps.settings.schema_name}
        )
        clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
        bucket = TokenBucket(
            name=f"cold-{new_base62()}",
            capacity=1.0,
            refill_per_second=0.0,
            backend="postgres",
        )

        barrier = asyncio.Barrier(2)

        async def _acquire() -> bool:
            await barrier.wait()
            decision = await bucket.acquire(
                1.0, pg_pool=deps.worker_pool, clock=clock, settings=settings
            )
            return decision.allowed

        results = await asyncio.gather(_acquire(), _acquire())
        assert sum(1 for r in results if r) == 1, (
            f"expected exactly 1 admission on cold-start, got {sum(1 for r in results if r)}"
        )
    finally:
        await stack.aclose()


# ── Traceback regression: format the explicit exception, not the ambient ──


class _RecordingTerminalBackend:
    """Backend stub recording mark_failed_or_retry kwargs; never raises.

    Used by direct-call handler tests that take the retry path, where the
    handler only needs the write to succeed (the returned row is unused).
    """

    def __init__(self) -> None:
        self.mark_failed_or_retry_calls: list[dict[str, object]] = []

    async def mark_failed_or_retry(self, **kwargs: object) -> None:
        self.mark_failed_or_retry_calls.append(kwargs)


class _FakeSpan:
    def add_event(self, *_args: object, **_kwargs: object) -> None:
        return None


@pytest.mark.asyncio
async def test_generic_exception_traceback_without_active_exception() -> None:
    """Direct call outside an except block: error_traceback must come from
    the explicit exception, not the ambient (empty) one."""
    import structlog

    from taskq.retry import RetryPolicy
    from taskq.testing.actor import StubActorConfig
    from taskq.testing.jobs import make_job_row
    from taskq.worker._handlers import _handle_generic_exception

    backend = _RecordingTerminalBackend()
    job = make_job_row(attempt=1, max_attempts=3)
    actor_config = StubActorConfig(retry=RetryPolicy(max_attempts=3))
    log = MagicMock(spec=structlog.stdlib.BoundLogger)
    log.bind.return_value = log

    actor_exc = RuntimeError("actor blew up")  # constructed, never raised

    await _handle_generic_exception(
        backend,  # type: ignore[arg-type]
        job,
        _WORKER_ID,
        actor_exc,
        actor_config,
        timedelta(hours=24),
        _FakeSpan(),  # type: ignore[arg-type]
        log,
    )

    # Level-agnostic: the level pins live in test_consumer.py; this test
    # pins the traceback regression only.
    job_exception_calls = [
        c
        for c in (*log.warning.call_args_list, *log.error.call_args_list)
        if c.args and c.args[0] == "job_exception"
    ]
    assert len(job_exception_calls) == 1, (
        f"expected 1 job_exception log, got {len(job_exception_calls)}"
    )
    tb = job_exception_calls[0].kwargs["error_traceback"]
    assert "RuntimeError: actor blew up" in tb
    assert "NoneType" not in tb


@pytest.mark.asyncio
async def test_timeout_traceback_without_active_exception() -> None:
    """Same regression pin for _handle_timeout."""
    import structlog

    from taskq.retry import RetryPolicy
    from taskq.testing.actor import StubActorConfig
    from taskq.testing.jobs import make_job_row
    from taskq.worker._handlers import _handle_timeout

    backend = _RecordingTerminalBackend()
    job = make_job_row(attempt=1, max_attempts=3)
    actor_config = StubActorConfig(retry=RetryPolicy(max_attempts=3))
    log = MagicMock(spec=structlog.stdlib.BoundLogger)
    log.bind.return_value = log

    timeout_exc = TimeoutError("db slow")  # constructed, never raised

    await _handle_timeout(
        backend,  # type: ignore[arg-type]
        job,
        _WORKER_ID,
        timeout_exc,
        actor_config,
        timedelta(hours=24),
        _FakeSpan(),  # type: ignore[arg-type]
        log,
    )

    job_timeout_calls = [
        c
        for c in (*log.warning.call_args_list, *log.error.call_args_list)
        if c.args and c.args[0] == "job_timeout"
    ]
    assert len(job_timeout_calls) == 1, f"expected 1 job_timeout log, got {len(job_timeout_calls)}"
    tb = job_timeout_calls[0].kwargs["error_traceback"]
    assert "TimeoutError: db slow" in tb
    assert "NoneType" not in tb


# ── terminal-write-failed: job/infra traceback fields ────────────────────


def test_log_terminal_write_failed_includes_tracebacks() -> None:
    """Error-path terminal write failure logs one ERROR event carrying real
    tracebacks for both the actor exception and the infra exception."""
    import structlog

    from taskq.testing.jobs import make_job_row
    from taskq.worker._handlers import _log_terminal_write_failed

    try:
        raise RuntimeError("actor blew up")
    except RuntimeError as exc:
        job_exc = exc

    try:
        raise OSError("db socket closed")
    except OSError as exc:
        infra_exc = exc

    job = make_job_row()
    log = MagicMock(spec=structlog.stdlib.BoundLogger)
    log.bind.return_value = log

    _log_terminal_write_failed(log, job, job_exc, infra_exc)

    log.error.assert_called_once()
    call = log.error.call_args
    assert call.args[0] == "terminal-write-failed"
    kwargs = call.kwargs
    assert kwargs["kind"] == "terminal-write-failed"
    assert kwargs["actor_succeeded"] is False
    assert kwargs["job_error_class"] == "RuntimeError"
    assert "RuntimeError: actor blew up" in kwargs["job_error_traceback"]
    assert kwargs["infra_error_class"] == "OSError"
    assert "OSError: db socket closed" in kwargs["infra_error_traceback"]


def test_log_terminal_write_failed_success_path_omits_job_fields() -> None:
    """Success-path terminal write failure (job_exc=None): actor_succeeded
    is True and the job_* fields are None; infra fields stay populated."""
    import structlog

    from taskq.testing.jobs import make_job_row
    from taskq.worker._handlers import _log_terminal_write_failed

    try:
        raise OSError("db socket closed")
    except OSError as exc:
        infra_exc = exc

    job = make_job_row()
    log = MagicMock(spec=structlog.stdlib.BoundLogger)
    log.bind.return_value = log

    _log_terminal_write_failed(log, job, None, infra_exc)

    log.error.assert_called_once()
    call = log.error.call_args
    assert call.args[0] == "terminal-write-failed"
    kwargs = call.kwargs
    assert kwargs["actor_succeeded"] is True
    assert kwargs["job_error_class"] is None
    assert kwargs["job_error_message"] is None
    assert kwargs["job_error_traceback"] is None
    assert kwargs["infra_error_class"] == "OSError"
    assert "OSError: db socket closed" in kwargs["infra_error_traceback"]
