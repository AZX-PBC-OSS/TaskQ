"""Shared test utilities for the taskq.web.admin test suite.

Stub classes for duck-typing asyncpg and Redis primitives in unit tests, and
the parser both Alpine-contract suites read a served page with. Pytest
fixtures that use these classes live in ``_fixtures.py``, which
``tests/conftest.py`` imports and registers so fixture resolution never
depends on conftest adjacency (see that module's docstring).
"""

from __future__ import annotations

import re
from datetime import UTC, datetime
from html.parser import HTMLParser
from typing import Any
from uuid import UUID

from taskq.backend._protocol import (
    EnqueueArgs,
    JobRow,
    OperatorSnoozeResult,
)
from taskq.dlq import (
    DeadLetterEntry,
    DeadLetterFilter,
    DeadLetterPage,
    DiscardBatchResult,
    RedriveBatchResult,
)

__all__ = [
    "CheckoutRecordingPool",
    "ClosableStubPool",
    "RedisProbe",
    "ServedPage",
    "SizedPool",
    "StubAcquireContext",
    "StubBackend",
    "StubConnection",
    "StubPipelinedRedis",
    "StubPool",
    "StubRecord",
    "StubRedisPipeline",
    "_stub_job_row",
    "bounded",
    "is_bounded_read_setup",
    "queue_overview_row",
    "revision_memo",
    "script_progress_state",
]


_ALPINE_ATTRIBUTE = re.compile(
    r"^(?:x-[a-z][a-z0-9-]*(?::[a-z0-9:_-]+)?(?:\.[a-z0-9_-]+)*"
    r"|:[a-z][a-z0-9:_-]*(?:\.[a-z0-9_-]+)*"
    r"|@[a-z][a-z0-9:_-]*(?:\.[a-z0-9_-]+)*)$"
)


class ServedPage(HTMLParser):
    """The script inputs a rendered admin page carries.

    ``directives`` is every Alpine attribute the page binds (name, value, in
    document order) - the contract the CSP evaluator is judged against -
    ``islands`` is the text of each inert ``type="application/json"`` element
    a served ``/static/*.js`` parses, and ``htmx_config`` is the first HTMX
    configuration meta's content, matching the vendored script's lookup.
    Collected from the parsed response, never from template source, so a
    rendered page is the only input.

    ``handle_startendtag`` shares ``handle_starttag``: a self-closing element
    (``<input ... />``) still carries the directives that matter.
    """

    def __init__(self) -> None:
        super().__init__()
        self.directives: list[tuple[str, str | None]] = []
        self.islands: dict[str, str] = {}
        self.htmx_config: str | None = None
        self._island_id: str | None = None
        self._body: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        attributes = dict(attrs)
        if self.htmx_config is None and tag == "meta" and attributes.get("name") == "htmx-config":
            self.htmx_config = attributes.get("content")
        if tag == "script" and (attributes.get("type") or "").strip().lower() == "application/json":
            self._island_id = attributes.get("id") or ""
            self._body = []
        for name, value in attrs:
            if _ALPINE_ATTRIBUTE.match(name):
                self.directives.append((name, value))

    handle_startendtag = handle_starttag

    def handle_data(self, data: str) -> None:
        if self._island_id is not None:
            self._body.append(data)

    def handle_endtag(self, tag: str) -> None:
        if tag == "script" and self._island_id is not None:
            self.islands[self._island_id] = "".join(self._body)
            self._island_id = None
            self._body = []

    def island(self, island_id: str) -> str:
        """One island's text, or a failure naming the island the page owes."""
        assert island_id in self.islands, f"the page must render the #{island_id} JSON island"
        return self.islands[island_id]


def queue_overview_row(html: str, queue: str) -> dict[str, str]:
    """Visible cell text of one queue-overview row, keyed by header label."""
    headers = [
        re.sub(r"<[^>]+>", "", header).strip()
        for header in re.findall(r"<th[^>]*>(.*?)</th>", html, re.DOTALL)
    ]
    row = next(
        (
            block
            for block in re.findall(r"<tr\b.*?</tr>", html, re.DOTALL)
            if f"/queues/{queue}" in block
        ),
        None,
    )
    assert row is not None, f"row for queue {queue!r} not found"
    cells = re.findall(r"<td[^>]*>(.*?)</td>", row, re.DOTALL)
    return {
        header: re.sub(r"<[^>]+>", "", cells[index]).strip() for index, header in enumerate(headers)
    }


def is_bounded_read_setup(query: str) -> bool:
    """Whether *query* is the bounded-read contract's per-statement setup.

    Every admin read opens its own transaction with a transaction-local
    ``statement_timeout``. That statement is setup, not a mutation, so a double
    that counts statements as mutations, or answers a scripted mutation result,
    must not spend either on it. The statement is the contract's own, imported
    rather than copied, so a change there cannot silently stop matching.
    """
    from taskq.web.admin._bounded_read import (
        _SET_STATEMENT_TIMEOUT,  # pyright: ignore[reportPrivateUsage]  # Why: matching the contract's own statement keeps both ends in step; a copied literal would drift.
    )

    return query.strip() == _SET_STATEMENT_TIMEOUT


def bounded(pool: Any) -> Any:
    """Wrap a raw pool the way every admin handler receives it.

    Handlers take a :class:`taskq.web._pool.BoundedPool` (every checkout is
    bounded), so a test driving a handler that checks out - or that keys
    stream state on the pool behind the wrapper - must hand it the same
    shape production does, not the raw pool.
    """
    from taskq.web._pool import BoundedPool

    return BoundedPool(pool, acquire_timeout=5.0, role="test")


def revision_memo() -> Any:
    """A fresh run-stream revision memo, as ``register_actions`` builds one."""
    import time

    from taskq.web.admin._wf_actions import _REVISION_MEMO_TTL_S, _RevisionMemo

    return _RevisionMemo(ttl=_REVISION_MEMO_TTL_S, clock=time.monotonic)


class StubRecord(dict[str, object]):
    """Minimal asyncpg.Record duck type for testing."""


class StubTransaction:
    """Minimal asyncpg transaction duck type that records how it was opened.

    ``readonly`` and ``isolation`` are the flags the real connection applies,
    so a route's transaction contract (the fleet snapshot's per-statement
    read-only reads, for one) is asserted at the seam where production talks to
    asyncpg rather than by inspecting the route's source.
    """

    def __init__(
        self,
        *,
        readonly: bool = False,
        isolation: str | None = None,
        connection: StubConnection | None = None,
    ) -> None:
        self.readonly = readonly
        self.isolation = isolation
        self.exits = 0
        self._connection = connection
        self._started = False

    async def start(self) -> None:
        if not self._started:
            self._started = True
            if self._connection is not None:
                self._connection._txn_depth += 1

    async def __aenter__(self) -> None:
        await self.start()
        return None

    async def __aexit__(self, *args: object) -> None:
        self.exits += 1
        if self._started:
            self._started = False
            if self._connection is not None:
                self._connection._txn_depth -= 1
        return None

    async def commit(self) -> None:
        if self._started:
            self._started = False
            if self._connection is not None:
                self._connection._txn_depth -= 1

    async def rollback(self) -> None:
        await self.commit()


class StubConnection:
    """FAIL-CLOSED admin connection double (the house rule): the blind
    defaults the old stub answered — ``fetch`` → ``[]``,
    ``fetchval`` → ``False``, ``execute`` → ``""`` — died there. A
    statement reaching this double now needs a NAMED script: *scripts*
    maps a distinctive SQL fragment to the answer (a list for ``fetch``,
    a record or ``None`` for ``fetchrow``, a scalar for ``fetchval``, a
    tag string for ``execute``); an unscripted statement raises
    AssertionError naming the fragment. The server-clock probe stays a
    named answer (Postgres answers it unconditionally).

    The render-only surface (no execution) is a stub with no scripts: a
    render that needs a row must script it, a render that queries
    unscripted statements is not render-only - it is a route test whose
    happy path belongs to the real-PG packs
    (tests/test_web_admin_integration.py, tests/test_web_admin_actors.py,
    tests/test_insights.py, tests/web_admin/test_batch_detail_pg.py).
    """

    def __init__(self, *, scripts: dict[str, object] | None = None) -> None:
        # The render tier's page scripts are the default: a directly
        # constructed stub renders the pages (empty) through the same
        # named scripts the fixture uses - never blind defaults.
        self._scripts: dict[str, object] = dict(RENDER_ONLY_SCRIPTS) if scripts is None else scripts
        self.executed_calls: list[tuple[str, tuple[object, ...]]] = []
        self.fetch_calls: list[tuple[str, tuple[object, ...]]] = []
        self.fetchrow_calls: list[tuple[str, tuple[object, ...]]] = []
        self.transactions: list[StubTransaction] = []
        self._txn_depth = 0

    def is_in_transaction(self) -> bool:
        return self._txn_depth > 0

    def is_closed(self) -> bool:
        return False

    def _answer(self, query: str) -> object | None:
        for fragment, answer in self._scripts.items():
            if fragment in query:
                return answer
        raise AssertionError(
            f"StubConnection: no script answers statement {query!r} - the "
            "fail-closed rule forbids a blind "
            "default. Script the statement (scripts={fragment: answer}), or "
            "the happy path belongs to the real-PG admin packs."
        )

    def transaction(
        self, *, readonly: bool = False, isolation: str | None = None, **_kwargs: object
    ) -> StubTransaction:
        # The admin mutation routes wrap their writes in
        # conn.transaction() (the audit row commits with the mutation) and the
        # fleet snapshot opens one READ ONLY transaction per statement; the real
        # connection's block is where atomicity and the flags live, the stub
        # only has to be enterable and to record what was asked of it.
        transaction = StubTransaction(readonly=readonly, isolation=isolation, connection=self)
        self.transactions.append(transaction)
        return transaction

    def get_server_version(self) -> Any:
        # A real connection answers the capability probe from its startup
        # packet, so a TaskQ client opened over this pool settles the probe
        # from metadata rather than needing a scripted statement.
        from tests._pg_capability_stub import server_version_metadata

        return server_version_metadata()

    async def fetch(self, query: str, *args: object) -> list[StubRecord]:
        self.fetch_calls.append((query, args))
        answer = self._answer(query)
        if callable(answer):
            answer = answer(args)
        if answer is None:
            return []
        if not isinstance(answer, list):
            raise AssertionError(
                f"StubConnection: the script for {query!r} is a scalar - "
                "scalar scripts answer fetchval only; script a list for fetch"
            )
        return [row if isinstance(row, StubRecord) else StubRecord(dict(row)) for row in answer]  # type: ignore[arg-type]

    async def fetchrow(self, query: str, *args: object) -> StubRecord | None:
        self.fetchrow_calls.append((query, args))
        answer = self._answer(query)
        if callable(answer):
            answer = answer(args)
        if answer is None:
            return None
        if isinstance(answer, list):
            return StubRecord(dict(answer[0])) if answer else None
        if isinstance(answer, StubRecord):
            return answer
        raise AssertionError(
            f"StubConnection: the script for {query!r} is neither a record "
            "nor a list - script a record (or None) for fetchrow"
        )

    async def fetchval(self, query: str, *args: object) -> object:
        if query.strip() == "SELECT clock_timestamp()":
            # Postgres answers a server-clock read with a timestamp
            # unconditionally. Returning the generic False here handed the
            # admin factory's clock-offset probe a bool where the real
            # database hands it a datetime.
            return datetime.now(UTC)
        answer = self._answer(query)
        if isinstance(answer, list | StubRecord):
            raise AssertionError(
                f"StubConnection: the script for {query!r} is a row shape - "
                "row scripts answer fetch/fetchrow; script a scalar for fetchval"
            )
        return answer

    async def execute(self, query: str, *args: object) -> str:
        self.executed_calls.append((query, args))
        answer = self._answer(query)
        return answer if isinstance(answer, str) else "UPDATE 0"


class StubAcquireContext:
    """Async context manager yielding a StubConnection.

    When *connections* is supplied, every connection it yields joins that list,
    so a test can inspect what one request did through a pool it cannot reach
    directly (a connection is minted per checkout).
    """

    async def __aenter__(self) -> StubConnection:
        connection = StubConnection(scripts=self._scripts)
        self._connections.append(connection)
        return connection

    async def __aexit__(self, *args: object) -> None:
        pass

    def __init__(
        self,
        scripts: dict[str, object] | None = None,
        connections: list[StubConnection] | None = None,
    ) -> None:
        self._scripts = scripts if scripts is not None else {}
        self._connections: list[StubConnection] = [] if connections is None else connections


# ── The render tier's named page scripts ────────────────────────────────
#
# The render-only tests (nav structure, table headers, pagination bars,
# styling) drive pages that legitimately query: the render fixture scripts
# each page's own list/count statement once, centrally, with the empty-page
# answer — a named script per page, never a blind default (the fail-closed
# rule). A render test needing rows scripts the page's fragment with them;
# the page's happy-path data belongs to the real-PG packs
# (tests/test_web_admin_integration.py, tests/test_web_admin_actors.py,
# tests/test_insights.py, tests/web_admin/test_batch_detail_pg.py).


def _render_retirement_status_rows(args: tuple[object, ...]) -> list[StubRecord]:
    """Driver-bound row shape for the retirement-status read in render tests."""
    names = args[0] if args and isinstance(args[0], list) else []
    return [
        StubRecord(
            queue=str(name),
            retiring_at=None,
            actor_assignments=0,
            override_pending_scheduled=0,
            override_running=0,
            override_terminal_retryable=0,
            producer_pending_scheduled=0,
            assignment_pending_scheduled=0,
            assignment_running=0,
            active_routed_rows=0,
        )
        for name in names
    ]


RENDER_ONLY_SCRIPTS: dict[str, object] = {
    # queues page: the per-queue census + the overview aggregates
    "SELECT queue, count(*) FILTER (WHERE status": [],
    # the bounded retirement-status read behind the queue pages
    "AS actor_assignments": _render_retirement_status_rows,
    "current_setting('statement_timeout')": [
        StubRecord(
            prev_statement_timeout="0",
            prev_transaction_timeout="0",
            prev_transaction_timeout_ms=0,
            applied_statement_timeout_ms=1750,
        )
    ],
    "u.actor,": [],  # the per-actor/queue census join (the u.* aggregate)
    # reservations page: the per-bucket slot summary (its unique column)
    "AS free_count": [],
    # the pages' queue-filter dropdown: the distinct live-queue probe
    "SELECT DISTINCT j.queue FROM": [],
    # the queues page's orphan census (materialized live queue set, effective
    # routing target, bound liveness window)
    "SELECT DISTINCT COALESCE(j.queue_override": [],
    # the queues page's stranded-queue census (materialized live queue set,
    # bound liveness window, unserved-queue warning)
    "SELECT r.routing_queue AS queue, count(*) AS stranded_count": [],
    # the queues page's queues-table reads: the population census and the
    # stored-state read for the rows that render
    "SELECT name, paused_at": [],
    # the queues page's queue-cap occupancy read (the held AND draining counts)
    "AND (job_id IS NOT NULL OR draining)": [],
    # queue detail: the active-partition page (the insights partition read,
    # bounded by its own keyset page)
    "split_part(rs.bucket_name, ':', 4) = $1": [],
    # the workers-per-queue census (the queues page's worker counts)
    "SELECT q AS queue, count(*) AS worker_count": [],
    # the jobs page's list query (``_LIVE_COLS`` opens with these columns)
    "SELECT id, actor, queue, status, created_at, scheduled_at": [],
    # the history page's list union (its shared column list opens with these)
    "SELECT id, actor, queue, status, finished_at, created_at, started_at": [],
    # history page: the bounded error-class facet (the filter's suggestions)
    "SELECT DISTINCT error_class FROM": [],
    # history page: the per-status summary over the recent window (its narrow
    # projection is the ordering tuple plus the status the cards count)
    "SELECT status, finished_at, created_at, id": [],
    # batch detail: the member listing
    "SELECT id, queue, actor, status, scheduled_at, attempt, max_attempts": [],
    # reservations page: the slot listing
    "SELECT rs.bucket_name, rs.slot_index, rs.job_id, rs.held_by_worker_id": [],
    # job detail: no row scripted - the render tests script their own
    # workers page: the fleet listing
    "SELECT w.*, (ml.worker_id IS NOT NULL) AS is_leader": [],
    # leader page: the lease row join
    "SELECT ml.*, w.hostname, w.pid": [],
    # schedules page: the schedule listing
    "SELECT id, actor, cron_expr, timezone, enabled": [],
    # rate-limits page: the bucket listing
    'FROM "taskq".rate_limit_buckets ORDER BY bucket_name': [],
    # batches page: the batch listing
    "SELECT id, queue, status, expected_size": [],
    # actors page: the actor census
    "SELECT ac.actor, ac.max_concurrent": [],
    # the workers EXISTS probe (the polling badge's live-worker check, queue
    # bound as $1 and liveness window as $2)
    "SELECT EXISTS (": False,
    # the jobs page's capped filtered count (the header's "of N" and the
    # /jobs/count route read the same statement)
    "SELECT count(*) FROM (SELECT 1 FROM": 0,
    # job detail's lookup: the render tier's default row set is empty -
    # the detail page's 404 shape; a render test scripting its own row
    # overrides this fragment with the record.
    'SELECT * FROM "taskq".jobs WHERE id = $1': None,
    'SELECT * FROM "taskq".jobs_archive WHERE id = $1': None,
    # the fleet console's six reads: the failure summary and the open
    # dead-letter row answer one record each (their statements use fetchrow),
    # while the trend, census, imbalance and wait reads answer an empty page.
    # Their per-statement plan controls answer the no-op tag. The open
    # dead-letter script must precede the dead-letters page's shared FROM
    # fragment below, which also matches its statement.
    "AS current_failed": StubRecord(
        as_of=datetime(2026, 12, 15, 7, 30, 24, tzinfo=UTC),
        current_failed=0,
        current_crashed=0,
        prior_failed=0,
        prior_crashed=0,
    ),
    "FROM series s": [],
    "AS draining_slots": [],
    "AS routed_actor_count": [],
    "AS p50_wait_s": [],
    "AS oldest_age_seconds": StubRecord(depth=0, oldest_open_at=None, oldest_age_seconds=None),
    "set_config('statement_timeout'": "SELECT 1",
    "set_config('plan_cache_mode'": "SELECT 1",
    # dead-letters page: the paged open list (the detail page's keyed read
    # carries the same FROM).
    'FROM "taskq".dead_letter_entries': [],
    # JobInspector / RunReviewer read seams rendered by the job and workflow
    # detail pages (empty pages, truthful absent lineage, unpruned decisions).
    "WITH RECURSIVE ancestors AS (": [],
    "WHERE j.parent_id = $1": [],
    "WITH step_events AS (": [],
    "AND kind = $2": [],
    # the workflow run page's child forks and the run diff page's zero-toast
    # step/edge reads (empty pages for the render tier).
    "j.metadata @> $1::jsonb": [],
    "j.metadata->'wf_fork_seed' AS wf_fork_seed": [],
    "WHERE e.flow_id = ANY($1::uuid[])": [],
    "AS pruned_through_id": StubRecord(
        pruned_through_id=0,
        pruned_updated_at=None,
        job_created_at=None,
        timescaledb_present=False,
    ),
}


class StubPool:
    """Minimal asyncpg.Pool duck type for testing.

    *scripts* is the fail-closed stub's named-answer map (fragment →
    answer), handed to every connection this pool yields. The ``stub_pool``
    fixture builds the pool with the render tier's own page scripts
    (``RENDER_ONLY_SCRIPTS``); a test needing its own rows mutates the
    pool's ``scripts`` dict directly."""

    def __init__(self, *, scripts: dict[str, object] | None = None) -> None:
        # The render tier's page scripts are the default: a directly
        # constructed pool renders the pages (empty) through the same
        # named scripts the fixture uses - never blind defaults.
        self._scripts: dict[str, object] = dict(RENDER_ONLY_SCRIPTS) if scripts is None else scripts
        self.connections: list[StubConnection] = []

    @property
    def scripts(self) -> dict[str, object]:
        """The pool's named-answer map (mutate to script a statement)."""
        return self._scripts

    def acquire(self, *, timeout: float | None = None) -> StubAcquireContext:
        return StubAcquireContext(scripts=self._scripts, connections=self.connections)


_StubPool = StubPool  # backward-compatible alias used by test modules


def script_progress_state(pool: StubPool, progress_seq: int = 1) -> None:
    """Script the nested progress state query on *pool* with *progress_seq*."""
    pool.scripts["SELECT progress_state, progress_seq, status"] = [
        {
            "progress_state": {"step": progress_seq},
            "progress_seq": progress_seq,
            "status": "running",
        }
    ]


class CheckoutRecordingPool(StubPool):
    """A working pool stub that counts every connection checkout.

    The observable a dependency-isolation test asserts on: a route that runs
    before the router's dynamic dependencies shows zero checkouts, and one
    registered after them shows the clock-offset probe's single cold checkout.
    When *progress_seq* is supplied, also scripts the nested progress read.
    """

    def __init__(self, *, progress_seq: int | None = None) -> None:
        super().__init__()
        self.checkouts = 0
        if progress_seq is not None:
            script_progress_state(self, progress_seq)

    def acquire(self, *, timeout: float | None = None) -> StubAcquireContext:
        self.checkouts += 1
        return super().acquire(timeout=timeout)


class ClosableStubPool(StubPool):
    """A render-capable pool that refuses checkouts after its owner closes it.

    It also answers asyncpg's size accessors, so a LISTEN-slot acquisition can
    price its budget against it (a real pool always can).
    """

    def __init__(self, *, progress_seq: int = 1) -> None:
        super().__init__()
        self.closed = False
        script_progress_state(self, progress_seq)

    def get_max_size(self) -> int:
        return 4

    def get_size(self) -> int:
        return 1

    def get_idle_size(self) -> int:
        return 1

    def acquire(self, *, timeout: float | None = None) -> Any:
        if self.closed:
            raise RuntimeError("pool is closed")
        return super().acquire(timeout=timeout)

    async def close(self) -> None:
        self.closed = True

    def terminate(self) -> None:
        self.closed = True


class RedisProbe:
    """Redis-client double whose verdict (and lifecycle calls) the test owns.

    Speaks the two lifecycle calls a TaskQ client makes on a caller-supplied
    or URL-opened handle: nothing for a probe-only use, ``initialize()`` at
    open and ``aclose()`` at teardown.
    """

    def __init__(self, *, reachable: bool) -> None:
        self._reachable = reachable
        self.ping_calls = 0
        self.aclose_calls = 0

    async def ping(self) -> bool:
        self.ping_calls += 1
        if not self._reachable:
            raise ConnectionError("redis unreachable")
        return True

    async def initialize(self) -> RedisProbe:
        """The eager first round trip ``JobsClient._open_redis()`` performs."""
        return self

    async def aclose(self) -> None:
        """Teardown hook ``close_redis_bounded`` calls."""
        self.aclose_calls += 1


class SizedPool(StubPool):
    """Pool duck-type exposing asyncpg's get_max_size / get_size / get_idle_size."""

    def __init__(self, *, max_size: int, size: int = 1, idle: int = 1) -> None:
        super().__init__()
        self._max_size = max_size
        self._size = size
        self._idle = idle

    def get_max_size(self) -> int:
        return self._max_size

    def get_size(self) -> int:
        return self._size

    def get_idle_size(self) -> int:
        return self._idle


_SizedPool = SizedPool  # alias matching _StubPool convention


def _stub_job_row(
    job_id: UUID,
    *,
    status: str = "pending",
) -> JobRow:
    """Build a minimal JobRow for testing."""
    return JobRow(
        id=job_id,  # pyright: ignore[reportArgumentType]
        actor="test_actor",
        queue="default",
        identity_key=None,
        fairness_key=None,
        payload={},
        payload_schema_ver=1,
        status=status,  # pyright: ignore[reportArgumentType]
        priority=0,
        attempt=0,
        max_attempts=3,
        retry_kind="transient",
        schedule_to_close=None,
        start_to_close=None,
        heartbeat_timeout=None,
        created_at=datetime.now(UTC),
        scheduled_at=datetime.now(UTC),
        started_at=None,
        finished_at=None,
        last_heartbeat_at=None,
        locked_by_worker=None,
        lock_expires_at=None,
        cancel_requested_at=None,
        cancel_phase=0,  # pyright: ignore[reportArgumentType]
        error_class=None,
        error_message=None,
        error_traceback=None,
        progress_state={},
        progress_seq=0,
        result=None,
        result_size_bytes=None,
        result_expires_at=None,
        idempotency_key=None,
        idempotency_scope="",
        trace_id=None,
        span_id=None,
        metadata={},
        tags=(),
    )


class StubBackend:
    """Minimal Backend stub that records method calls for assertion.

    The bulk dead-letter methods answer the configured result and record their
    calls: the mutation routes' job is to send the documented backend arguments
    and render the documented result, so the double plays the backend contract
    boundary while the real-PostgreSQL pack proves the contract itself. Its
    ``list_dead_letters`` answers the configured ``dead_letter_entries`` (none
    by default), which is what the page renders.
    """

    def __init__(
        self,
        *,
        job_row: JobRow | None = None,
        retry_result: bool = True,
        cancel_result: bool = True,
        snooze_result: OperatorSnoozeResult | None = None,
        redrive_batch_result: RedriveBatchResult | None = None,
        discard_result: DiscardBatchResult | None = None,
        dead_letter_entries: list[DeadLetterEntry] | None = None,
        cancel_candidate_ids: tuple[UUID, ...] = (),
    ) -> None:
        self._job_row = job_row
        self._retry_result = retry_result
        self._cancel_result = cancel_result
        self._snooze_result = snooze_result
        self._redrive_batch_result = redrive_batch_result
        self._discard_result = discard_result
        self._dead_letter_entries = dead_letter_entries or []
        self._cancel_candidate_ids = cancel_candidate_ids
        self.cancel_calls: list[tuple[UUID, str | None]] = []
        self.retry_calls: list[UUID] = []
        self.snooze_calls: list[tuple[Any, int, str, str | None]] = []
        self.enqueue_calls: list[EnqueueArgs] = []
        self.redrive_dead_letters_calls: list[tuple[DeadLetterFilter, dict[str, Any]]] = []
        self.discard_dead_letters_calls: list[tuple[Any, dict[str, Any]]] = []
        self.list_cancel_candidates_calls: list[tuple[Any, int]] = []

    async def get(self, job_id: Any) -> JobRow | None:
        return self._job_row

    async def list_cancel_candidates(self, filter: Any, *, limit: int) -> tuple[UUID, ...]:
        """The bulk-cancel review probe, answered from the configured ids.

        The default empty tuple is the render tier's answer (a review page
        over no candidates renders its empty case); a test driving the
        review-then-write flow configures the ids the way a real backend's
        probe would return them and asserts the call's arguments here.
        """
        self.list_cancel_candidates_calls.append((filter, limit))
        return self._cancel_candidate_ids

    async def write_cancel_request(self, job_id: Any, reason: str | None) -> bool:
        self.cancel_calls.append((job_id, reason))
        return self._cancel_result

    async def retry_job(self, job_id: Any) -> bool:
        self.retry_calls.append(job_id)
        return self._retry_result

    async def snooze_job(
        self,
        job_id: Any,
        *,
        delay_seconds: int,
        operator_subject: str,
        operator_reason: str | None = None,
    ) -> OperatorSnoozeResult:
        # The admin route runs ONE uniform same-transaction path for every
        # backend: the caller-supplied-connection form. A route that special-
        # cased its way here would fail loudly instead of quietly checking out
        # a second connection outside the audited transaction.
        raise AssertionError(
            "POST /jobs/{id}/snooze must call snooze_job_with_conn, not snooze_job"
        )

    async def snooze_job_with_conn(
        self,
        conn: Any,
        job_id: Any,
        *,
        delay_seconds: int,
        operator_subject: str,
        operator_reason: str | None = None,
    ) -> OperatorSnoozeResult:
        self.snooze_calls.append((job_id, delay_seconds, operator_subject, operator_reason))
        assert self._snooze_result is not None, "test must configure snooze_result"
        return self._snooze_result

    async def enqueue(self, args: EnqueueArgs) -> JobRow:
        self.enqueue_calls.append(args)
        assert self._job_row is not None
        return self._job_row

    async def list_dead_letters(
        self, filters: DeadLetterFilter, *, limit: int = 50, cursor: str | None = None
    ) -> DeadLetterPage:
        return DeadLetterPage(entries=list(self._dead_letter_entries), next_cursor=None)

    async def get_dead_letter(self, dead_letter_id: UUID) -> DeadLetterEntry | None:
        """The detail page's keyed read (the AdminReadBackend protocol's
        third verb), answered from the same entries ``list_dead_letters``
        serves so a double never advertises an entry it cannot then read."""
        for entry in self._dead_letter_entries:
            if entry.dead_letter_id == dead_letter_id:
                return entry
        return None

    async def redrive_dead_letters(
        self, filters: DeadLetterFilter, **kwargs: Any
    ) -> RedriveBatchResult:
        self.redrive_dead_letters_calls.append((filters, kwargs))
        assert self._redrive_batch_result is not None, "test must configure redrive_batch_result"
        return self._redrive_batch_result

    async def discard_dead_letters(
        self, target: Any, *, reason: str, **kwargs: Any
    ) -> DiscardBatchResult:
        self.discard_dead_letters_calls.append((target, {"reason": reason, **kwargs}))
        assert self._discard_result is not None, "test must configure discard_result"
        return self._discard_result


# ── Redis pipeline transport double ───────────────────────────────────────
#
# The admin rate-limits fetch (taskq.web.admin.ops._fetch_redis_rl_state)
# reads every bucket through one redis-py pipeline: N commands queued, a
# single execute() round trip. These doubles speak that transport, mirroring
# the recording pattern in tests/test_sweepaudit_admin_redis_batch.py.


class StubRedisPipeline:
    """redis-py pipeline double: queues reads, resolves them at execute().

    Commands are recorded (not executed) as they are queued; one
    ``execute()`` call resolves them in order by replaying each read
    against the owning client's direct readers. A reader that raises
    therefore surfaces at the round trip - exactly where a live Redis
    failure would - which is the failure seam the fetch's degrade-to-None
    guard protects.
    """

    def __init__(self, client: StubPipelinedRedis) -> None:
        self._client = client
        self.commands: list[tuple[str, str]] = []

    def hgetall(self, key: str) -> StubRedisPipeline:
        self.commands.append(("hgetall", key))
        return self

    def get(self, key: str) -> StubRedisPipeline:
        self.commands.append(("get", key))
        return self

    def zcard(self, key: str) -> StubRedisPipeline:
        self.commands.append(("zcard", key))
        return self

    async def execute(self) -> list[object]:
        results: list[object] = []
        for command, key in self.commands:
            if command == "hgetall":
                results.append(await self._client.hgetall(key))
            elif command == "get":
                results.append(await self._client.get(key))
            else:
                results.append(await self._client.zcard(key))
        return results


class StubPipelinedRedis:
    """Redis client double for the admin fetch's pipeline transport.

    ``pipeline()`` hands back a :class:`StubRedisPipeline` whose
    ``execute()`` resolves queued reads through these direct readers, so a
    key read via the pipeline is exactly a key the direct transport would
    have read. Subclasses script per-key data by overriding the readers;
    the defaults are a Redis holding no state: empty hash, missing key,
    empty zset.
    """

    def pipeline(self) -> StubRedisPipeline:
        return StubRedisPipeline(self)

    async def hgetall(self, key: str) -> dict[str, str] | list[tuple[bytes, bytes]]:
        return {}

    async def get(self, key: str) -> bytes | str | None:
        return None

    async def zcard(self, key: str) -> int:
        return 0
