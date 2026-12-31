"""Fixtures + seed helpers for the workflow pin suites, registered from the
root conftest.

These fixtures live here instead of ``tests/workflows/conftest.py`` for the
same reason ``tests/web_admin/_fixtures.py`` does: pytest 9.1.1 drops a
nested conftest's fixtures for a file revisited non-adjacently in the
argument list (pytest-dev/pytest#14971). The workflow pins span four files
(the engine's finalize/sweep/fork families, the schema's structural +
band families, the ledger family), so the seed helpers and the red-log
recorder live here once.

Every helper drives the REAL engine surfaces (``taskq.workflows``); the
seed shapes are the flow-row/join-row/running-node representations the
engine's own statements read back.
"""

from __future__ import annotations

import asyncio
import json
import os
import tempfile
import time
from collections.abc import AsyncGenerator, AsyncIterator, Callable, Mapping
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path
from typing import Any, Final, NoReturn, cast
from uuid import (
    uuid4,  # noqa: TID251  # Why: the failure log run ID is deliberately not a persisted id — no B-tree, no ordering; randomness is the point (attribution token).
)

import asyncpg
import pytest
import pytest_asyncio

from taskq._ids import new_uuid
from taskq.backend._protocol import JobId
from taskq.connections import (
    DEFAULT_MAX_CACHED_STATEMENT_LIFETIME,
    DEFAULT_STATEMENT_CACHE_SIZE,
)
from taskq.workflows import Promise
from taskq.workflows._sql import WorkflowSql
from taskq.workflows.engine import render_workflow_sql

MEASUREMENTS = Path(__file__).parent.parent / ".measurements"


class SpawnHostSentinel:
    """A stand-in for one of ``_SpawnHost``'s declared fields: attribute
    reads succeed (returning the sentinel), any invocation fails loudly."""

    def __getattr__(self, name: str) -> SpawnHostSentinel:
        return self

    def __call__(self, *args: object, **kwargs: object) -> NoReturn:
        raise AssertionError("the spawn used a host field before its target check")


class StubSpawnHost:
    """All eleven ``_SpawnHost`` fields as inert sentinels: a harmless ``self.*``
    read before a spawn refusal costs nothing, and the first real use (a
    method call, a query) raises. The workflow pin suites' one spawn-host
    double — a new ``_SpawnHost`` field lands here once, not in three
    hand-maintained mirrors."""

    __slots__ = (
        "_acquire_timeout",
        "_ledger_id",
        "_loop_iteration",
        "_map_index",
        "_pool",
        "_wsql",
        "attempt",
        "claim_epoch",
        "flow_id",
        "job_id",
        "node_key",
    )

    def __init__(self) -> None:
        sentinel = SpawnHostSentinel()
        self.flow_id = sentinel
        self.job_id = sentinel
        self.node_key = sentinel
        self.attempt = sentinel
        self.claim_epoch = sentinel
        self._pool = sentinel
        self._wsql = sentinel
        self._ledger_id = sentinel
        self._loop_iteration = None
        self._map_index = None
        self._acquire_timeout = None


class SingleCheckoutTimeoutPool:
    """Expire one selected checkout while delegating every other to PostgreSQL."""

    def __init__(self, inner: asyncpg.Pool, *, fail_on: int) -> None:
        self._inner = inner
        self._fail_on = fail_on
        self.timeouts: list[float | None] = []

    def acquire(self, *, timeout: float | None = None) -> Any:
        self.timeouts.append(timeout)
        if len(self.timeouts) == self._fail_on:
            raise TimeoutError("simulated pool exhaustion")
        return self._inner.acquire(timeout=timeout)


class StatementTimeoutPool:
    """Expire the first statement matching a caller-selected SQL fragment.

    Arming happens inside the workflow body, so earlier create and claim
    statements run normally. The matching statement raises the same builtin
    ``TimeoutError`` asyncpg produces when its ``command_timeout`` expires;
    every later statement delegates to PostgreSQL. Connections are customized
    through asyncpg's public ``connection_class`` hook, never its internals.
    """

    def __init__(self, pool: asyncpg.Pool | None = None) -> None:
        self._pool = pool
        self._fragment: str | None = None
        self.expired: list[str] = []

    @classmethod
    async def create(cls, dsn: str) -> StatementTimeoutPool:
        controller = cls(None)

        class _TimeoutConnection(asyncpg.Connection):
            def _check(self, sql: str) -> None:
                if controller._fragment is not None and controller._fragment in sql:
                    controller.expired.append(sql)
                    controller._fragment = None
                    raise TimeoutError("simulated machinery statement timeout")

            async def fetch(self, query: str, *args: object, **kwargs: object) -> Any:
                self._check(query)
                return await super().fetch(query, *args, **kwargs)  # type: ignore[arg-type]

            async def fetchrow(self, query: str, *args: object, **kwargs: object) -> Any:
                self._check(query)
                return await super().fetchrow(query, *args, **kwargs)  # type: ignore[arg-type]

            async def fetchval(self, query: str, *args: object, **kwargs: object) -> Any:
                self._check(query)
                return await super().fetchval(query, *args, **kwargs)  # type: ignore[arg-type]

            async def execute(self, query: str, *args: object, **kwargs: object) -> Any:
                self._check(query)
                return await super().execute(query, *args, **kwargs)  # type: ignore[arg-type]

            async def executemany(self, command: str, *args: object, **kwargs: object) -> Any:
                self._check(command)
                return await super().executemany(command, *args, **kwargs)  # type: ignore[arg-type]

            def transaction(self, *args: object, **kwargs: object) -> Any:
                transaction = super().transaction(*args, **kwargs)  # type: ignore[arg-type]
                check = self._check

                class _Transaction:
                    async def __aenter__(self) -> Any:
                        return await transaction.__aenter__()

                    async def __aexit__(self, *exc: object) -> Any:
                        await transaction.__aexit__(*exc)
                        check("RELEASE SAVEPOINT")

                return _Transaction()

        pool = await asyncpg.create_pool(
            dsn, min_size=1, max_size=2, connection_class=_TimeoutConnection
        )
        controller._pool = pool
        return controller

    def expire_matching(self, fragment: str) -> None:
        self._fragment = fragment

    async def close(self) -> None:
        assert self._pool is not None
        await self._pool.close()

    async def __aenter__(self) -> StatementTimeoutPool:
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self.close()

    def __getattr__(self, name: str) -> Any:
        return getattr(self._pool, name)


class OneShotCheckoutTimeoutPool:
    """A pass-through pool whose next BOUNDED checkout expires once.

    ``expire_next_bounded_checkout()`` arms it: the next
    ``acquire(timeout=<finite>)``, which is the runner's own settlement bound,
    spends its entry raising ``TimeoutError``, exactly what asyncpg raises when
    no connection arrives inside the caller's bound, and every later checkout
    delegates to PostgreSQL.
    A body arms it to model a pool that saturates the instant the attempt's own
    machinery runs. Unbounded checkouts keep working, so the arm can never be
    spent by a caller that passes no bound.
    """

    def __init__(self, inner: asyncpg.Pool) -> None:
        self._inner = inner
        self.expired: list[float] = []
        self._armed = False
        self._message: str | None = "no pool connection arrived inside the caller's bound"

    def expire_next_bounded_checkout(
        self, *, message: str | None = "no pool connection arrived inside the caller's bound"
    ) -> None:
        self._armed = True
        self._message = message

    def acquire(self, *, timeout: float | None = None) -> Any:
        if self._armed and timeout is not None:
            self._armed = False
            self.expired.append(timeout)
            return _RefusingCheckout(self._message)
        return self._inner.acquire(timeout=timeout)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


class _RefusingCheckout:
    """The asyncpg shape of a refused checkout: ``acquire()`` returns a
    context manager and the wait for a connection happens on entry
    (``PoolAcquireContext.__aenter__``), never at the call itself."""

    def __init__(self, message: str | None) -> None:
        self._message = message

    async def __aenter__(self) -> Any:
        if self._message is None:
            raise TimeoutError()
        raise TimeoutError(self._message)

    async def __aexit__(self, *args: object) -> None:
        return None


def runtime_refusal_builder(fn: Callable[[], object]) -> Callable[[], Promise[object]]:
    """The negative probe's named seam (the typed door's runtime face):
    the ``@app.workflow`` decorator takes ``Callable[[], Promise[R]]`` —
    a build function whose runtime return is not a promise (a bare dict,
    a bare ``None``) is refused STATICALLY at the decoration site (the
    probe corpus pins that refusal). The runtime refusals such a lying
    declaration would otherwise reach — the build door's "the return IS
    the terminal promise" ``TypeError``, the E2 produced-never-consumed
    verdict — are still runtime behavior worth pinning: the probes
    construct the static-impossible shape through THIS seam, one cast,
    so the checker sees the lie typed and the runtime door keeps its
    pin."""
    return cast("Callable[[], Promise[object]]", fn)


REDLOG_CAPTURES_DIR_ENV = "TASKQ_REDLG_CAPTURES_DIR"


def redlog_captures_root() -> Path:
    """Directory for scratch capture receipts written by workflow pin tests."""
    pinned = os.environ.get(REDLOG_CAPTURES_DIR_ENV)
    if pinned:
        return Path(pinned).resolve()
    return (Path(tempfile.gettempdir()) / f"taskq-redlog-captures-{os.getuid()}").resolve()


def write_band_artifact(name: str, payload: dict[str, object]) -> Path:
    """Write a run-scoped JSON measurement artifact under ``.measurements/runs``."""
    runs = MEASUREMENTS / "runs"
    runs.mkdir(parents=True, exist_ok=True)
    stem = name.removesuffix(".json")
    path = runs / f"{stem}-{time.strftime('%Y%m%dT%H%M%S')}-{uuid4().hex[:4]}.json"
    path.write_text(json.dumps(dict(payload), indent=2, default=str))
    return path


# ── the loaded bar (the load-flake band's discipline) ────────────────

#: The bar: ambient load (1-min run-queue average) per core at or below
#: which the box counts quiet and a wall-clock band may assert honestly.
#: Above it, an absolute wall-clock bound measures the neighbors, not the
#: code under test — a pin that greened solo while the box sat at 61/72
#: is the shape this bar refuses.
LOADED_BAR_PER_CORE: Final[float] = 0.5

#: The loaded run's honesty scale: a deadline polled under load stretches
#: by at most this factor (the box at 2x saturation gets 2x the bound —
#: condition-not-clock: the condition scales the clock, never a fixed
#: number pretending the machine is quiet).
LOADED_SCALE_MAX: Final[float] = 4.0


def load_bar() -> float:
    """The box's ambient load, normalized per core (the loaded bar's
    reading). Condition-not-clock: an absolute wall-clock band asserts
    only when THIS reading is quiet."""
    import os

    return os.getloadavg()[0] / (os.cpu_count() or 1)


def loaded_scale() -> float:
    """The polling scale the current load earns: 1.0 on a quiet box,
    growing linearly to :data:`LOADED_SCALE_MAX` at 4x saturation. A
    poll's deadline multiplies by this — the poll waits on STATE
    (condition-not-clock), and the wait's BOUND acknowledges the box it
    runs on (state-not-sleep: the poll reacts to the observed state each
    tick, never a fixed sleep pretending to know when the state lands)."""
    bar = load_bar()
    if bar <= LOADED_BAR_PER_CORE:
        return 1.0
    return min(1.0 + (bar - LOADED_BAR_PER_CORE), LOADED_SCALE_MAX)


def band_assertion_allowed() -> bool:
    """Whether an ABSOLUTE wall-clock band may assert on this box, now:
    the loaded-bar gate. A loaded box waives the absolute bound honestly
    (the artifact records the waiver and the reading) — the RELATIVE
    scenarios (red vs. green) assert unconditionally, load-invariantly."""
    return load_bar() <= LOADED_BAR_PER_CORE


#: The terminal-status SQL set — the statement-side literal the engine's
#: guards spell (the twin of statemachine.TERMINAL_STATUSES); the pins'
#: rejected variants re-spell it.
TERMINAL_SQL = "('succeeded','failed','cancelled','crashed','abandoned')"


class RedLog:
    """Run-scoped scratch-capture recorder for workflow test diagnostics."""

    def __init__(self) -> None:
        self._run_id = f"{time.strftime('%Y%m%dT%H%M%S')}-{os.getpid()}-{uuid4().hex[:8]}"
        self._captures_root = redlog_captures_root()

    def red(self, pin: str, mutation: str, observed: Any) -> None:
        """Record one rejected variant and write its scratch capture."""
        self._captures_root.mkdir(mode=0o700, parents=True, exist_ok=True)
        capture_dir = self._captures_root / self._run_id
        capture_dir.mkdir(parents=True, exist_ok=True)
        sanitized = "".join(c if c.isalnum() or c in "-_" else "_" for c in pin) or "pin"
        capture = capture_dir / f"{sanitized}.json"
        payload = {
            "pin": pin,
            "mutation": mutation,
            "observed": observed,
            "run": self._run_id,
            "ts": time.strftime("%Y-%m-%dT%H:%M:%S"),
        }
        capture.write_text(json.dumps(payload, indent=2, default=str, sort_keys=True))


@pytest.fixture
def engine_redlog() -> RedLog:
    """The scratch recorder for the engine pins."""
    return RedLog()


@pytest.fixture
def ledger_redlog() -> RedLog:
    """The scratch recorder for the ledger pins."""
    return RedLog()


@pytest.fixture
def hitl_redlog() -> RedLog:
    """The scratch recorder for the hold machinery's rejected variants."""
    return RedLog()


@pytest.fixture
def loop_redlog() -> RedLog:
    """The scratch recorder for the loop-drive bound's rejected variants."""
    return RedLog()


@pytest.fixture
def propagation_redlog() -> RedLog:
    """The scratch recorder for the failed-parent propagation pins."""
    return RedLog()


@pytest.fixture
def redlog() -> RedLog:
    """The scratch recorder for the streaming source's rejected variants."""
    return RedLog()


@pytest.fixture
def progress_redlog() -> RedLog:
    """The scratch recorder for the progress reporting's rejected variants."""
    return RedLog()


@pytest.fixture
def createseam_redlog() -> RedLog:
    """The scratch recorder for the create-seam pins (the create's atomicity,
    the run-key claim's honesty, the root-marker fence, the reap belt, the
    packaged run)."""
    return RedLog()


@pytest.fixture
def wedge_redlog() -> RedLog:
    """The scratch recorder for the crashed-terminal wedge pins (the
    corpse-green shapes: the reconstruction's running, the maintenance
    pass's non-heal, the status-truth blind spot)."""
    return RedLog()


@pytest.fixture
def timer_redlog() -> RedLog:
    """The scratch recorder for the child flows' durable-timer pins."""
    return RedLog()


@pytest.fixture
def versioning_redlog() -> RedLog:
    """The scratch recorder for the versioning-contract pins."""
    return RedLog()


@pytest.fixture
def timer_cures_redlog() -> RedLog:
    """The scratch recorder for the timer-fixes pins (the trojan prefix,
    the broadcast leak, the explorer's template, the 10k tail, the
    versioning wedge's surface, the naive-datetime doc)."""
    return RedLog()


#: Always-on status-truth assertion mapping: derived workflow status to the
#: flow root row's job_status (the root's legal vocabulary). The mapping is
#: the terminal states' expectation; the invariant is stated in
#: :func:`g7_check` (the root row is a cache, and each terminal root has
#: exactly one writer whose semantics decide what it may claim).
G7_DERIVED_TO_ROOT: dict[str, str] = {
    "complete": "succeeded",
    "failed": "failed",
    "cancelled": "cancelled",
    "blocked": "running",
    "running": "running",
    "pending": "pending",
}


@pytest.fixture
async def wf_g7_status_truth(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_sql: WorkflowSql
) -> AsyncIterator[None]:
    """Always-on metamorphic status-truth assertion: at test end, the
    REPORTED workflow status (the flow root row's own status, the
    linearization point the engine's maintenance leg writes) equals the
    status RECONSTRUCTED FROM THE COMMITTED NODE ROWS ALONE (derived over
    the jobs rows; the reconstruction reads no ledger —
    wf_step_ledger is claim/attempt history and replay data, never a
    current-status source). Registered for every
    workflow integration test via the collection hook (tests/conftest.py
    adds it to the wf-family files); catches status-drift continuously,
    not just in the dedicated pin's scenarios. A deliberately-lying
    fixture status (a root hand-written to a state the rows cannot
    derive) reds the suite (the scenario pin proves the teeth)."""
    yield
    await g7_check(wf_conn, wf_schema, wf_sql)


async def g7_check(wf_conn: asyncpg.Connection, wf_schema: str, wf_sql: WorkflowSql) -> None:
    """Always-on status-truth check (one home — the fixture and the teeth-scenario
    pin both run THIS, never a re-spelled copy).

    Cache semantics stated from each terminal root's writer (always-on
    across workflow integration tests, so it catches drift without
    flagging valid transition windows):

    * the root row is a CACHE of the derivation;
    * a root claiming 'succeeded' is written by one writer only — the
      maintenance leg's complete branch (all rows terminal, none failed,
      none cancelled) — so the rows MUST derive 'complete'. A
      prematurely-complete root over rows that derive anything else is
      the status-cache lie this check exists to catch (the teeth pin's
      own lie is this shape);
    * a root claiming 'failed' may never contradict a COMPLETED run (the
      cascade and the maintenance leg both write it from a non-absorbed
      failure on the rows; the rows cannot un-fail);
    * a root claiming 'cancelled' is the cancel arm's linearization
      point — the rows may lag it in every direction (a straggler child
      terminal-failing after the flip derives 'failed'; the flip
      stands) — nothing to assert against;
    * a LIVE root ('running'/'pending') may lag the rows' terminal
      verdict by one sweep pass — the maintenance leg's lag window (the
      fix heals it in one pass; the maintenance-liveness pin carries
      that teeth).

    The WEDGE leg (the crashed-terminal wedge regression check): a live root
    whose rows reconstruct a TERMINAL verdict contradicts the rows.
    The lag window is one pass, so the check RUNS the maintenance leg
    itself (the same statement the sweep drives) and re-reads: the
    reported state must now equal the rows' terminal verdict. A root
    that still disagrees is the WEDGE — a run the reported state claims
    is live while the rows say it terminalized and nothing will ever
    change either side (the corpse that reports 'running' forever). The
    scenario pin (tests/test_wf_crashed_terminal_wedge.py) reds this
    leg against a no-op maintenance mutant — the assertion can fail on
    a wedge, it is not a decoration."""
    from taskq.workflows._status import reconstruct_workflow_status

    flows = await wf_conn.fetch(
        f"SELECT id, status FROM \"{wf_schema}\".jobs WHERE step_key = '__flow__'"
    )
    for flow in flows:
        reconstructed = await reconstruct_workflow_status(wf_conn, wf_sql, JobId(flow["id"]))
        status = flow["status"]
        if status == "succeeded":
            assert reconstructed == "complete", (
                f"the reported status drifted from the rows: flow {flow['id']} "
                f"reports 'succeeded' but the rows reconstruct "
                f"{reconstructed!r} — a prematurely-complete root is written "
                "by nothing but a stale status cache"
            )
        elif status == "failed":
            assert reconstructed != "complete", (
                f"the reported status drifted from the rows: flow {flow['id']} "
                f"reports 'failed' but the rows reconstruct 'complete' — "
                "the wrong verdict on a completed run"
            )
        elif status in ("running", "pending") and reconstructed in (
            "failed",
            "cancelled",
            "complete",
        ):
            # the rows have spoken a terminal verdict; the lag window is one
            # sweep pass — run it, re-read, and the root must agree. (The
            # maintain statement's own derivation re-derives the root from the
            # node rows — a disagreement after the pass is the two derivations'
            # drift or a wedging sweep.) One honest lag survives the leg:
            # cancelled/failed precedence derives a terminal verdict over
            # live rows (a fired-but-unclaimed join row is claimable work the
            # derivation's cancelled row outranks) — the root legitimately
            # waits for it. The wedge is the all-terminal corpse: no live-class
            # row exists anywhere and the root still reports live — nothing
            # will ever change either side.
            await wf_conn.execute(wf_sql.workflow_root_maintain, 200)
            healed = await wf_conn.fetchval(
                f'SELECT status FROM "{wf_schema}".jobs WHERE id = $1', flow["id"]
            )
            expected = G7_DERIVED_TO_ROOT[reconstructed]
            if healed == expected:
                continue
            remaining = await wf_conn.fetchval(
                f"""SELECT count(*) FROM "{wf_schema}".jobs
                    WHERE (metadata->>'flow_id')::uuid = $1
                      AND metadata ? 'flow_id'
                      AND step_key <> '__flow__'
                      AND status IN ('pending', 'scheduled', 'running')""",
                flow["id"],
            )
            if remaining:
                # the terminal verdict derives over live rows (the
                # fired-but-unclaimed join is claimable work) — the root waits
                # for them, the law's lag window covers it.
                continue
            assert healed == expected, (
                f"THE WEDGE (terminal-contradiction leg): flow "
                f"{flow['id']} reports {healed!r} while the rows "
                f"reconstruct {reconstructed!r} with NO live-class row "
                f"left on the run — a TERMINAL verdict the one-pass heal "
                f"(the maintenance leg) did not land. The run's reported "
                "state contradicts its own rows AND the heal: a wedged "
                "run — the operator must notice forever (the "
                "crashed-terminal wedge's signature: the corpse reports "
                "'running' over a deterministic death)"
            )


@pytest.fixture
async def wf_conn(clean_pg_conn: asyncpg.Connection) -> asyncpg.Connection:
    """The per-test clean connection on the module's migrated schema."""
    return clean_pg_conn


@pytest.fixture
def wf_schema(module_pg_schema: Any) -> str:
    return module_pg_schema.schema_name


@pytest_asyncio.fixture(scope="module")
async def wf_pool(module_pg_schema: Any) -> AsyncIterator[asyncpg.Pool]:
    """Module-scoped asyncpg pool for workflow runners and clients.

    Shared across tests in the module; per-test table isolation is handled by
    ``wf_conn`` / ``clean_pg_conn``. Callers outside ``test_wf_*`` /
    ``test_workflows_*`` (where ``wf_g7_status_truth`` does not auto-attach
    ``wf_conn``) must also request ``wf_conn`` or ``clean_pg_conn`` if they
    require per-test table truncation. ``min_size=1, max_size=10`` avoids
    opening 10 idle connections per test while preserving concurrency headroom
    for fan-out and worker tests.
    """
    pool = await asyncpg.create_pool(
        module_pg_schema.pg_dsn,
        min_size=1,
        max_size=10,
        statement_cache_size=DEFAULT_STATEMENT_CACHE_SIZE,
        max_cached_statement_lifetime=DEFAULT_MAX_CACHED_STATEMENT_LIFETIME,
    )
    try:
        yield pool
    finally:
        try:
            await asyncio.wait_for(pool.close(), timeout=5.0)
        except TimeoutError:
            pool.terminate()


@pytest.fixture
def wf_sql(module_pg_schema: Any) -> WorkflowSql:
    """The workflow statement bundle rendered for the module's schema."""
    return render_workflow_sql(module_pg_schema.schema_name)


class FlowStandIn:
    """The registered-definition stand-in (the typed API's API formalizes it; the
    run-key claim needs the placement fields only)."""

    def __init__(self, name: str = "ledger-flow") -> None:
        self.name = name
        self.actor = "wf"
        self.queue = "default"
        self.max_attempts = 3
        self.retry_kind = "transient"
        self.payload: dict[str, object] = {"flow": name}
        self.trace_id: str | None = None


async def seed_flow(
    conn: asyncpg.Connection, schema: str, *, status: str = "running", workflow: str | None = None
) -> JobId:
    """The flow-run row: a jobs row, step_key = the entry marker, the run
    scope. Its status IS the run's status (the linearization point).
    ``workflow`` stamps the root's metadata with the workflow's registered
    name — the sweep's fire arm checks a healed join's step body against that
    REGISTERED DEFINITION (the durable, cross-process leg). The stamp is what
    ``insert_flow_run`` writes for a named flow; the seed passes it through so
    the pins drive the shipped shape."""
    flow_id = new_uuid()
    metadata: dict[str, object] = {"flow_id": str(flow_id)}
    if workflow:
        metadata["workflow"] = workflow
    await conn.execute(
        f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, max_attempts, '
        "retry_kind, status, step_key, metadata, idempotency_scope, idempotency_key) "
        "VALUES ($1, 'flow', 'default', '{}', 3, 'transient', $2, "
        "'__flow__', $4::jsonb, 'workflow-run', $3)",
        flow_id,
        status,
        f"flow:{flow_id}",
        json.dumps(metadata),
    )
    return JobId(flow_id)


async def seed_join(
    conn: asyncpg.Connection,
    schema: str,
    flow_id: JobId,
    *,
    step_key: str = "join",
    deps: int = 1,
    scheduled_in: float | None = None,
    consumers: list[dict[str, object]] | None = None,
) -> JobId:
    """A join-wait row: pending + deps_pending = deps + blocking_reason
    join. ``scheduled_in`` seconds in the future makes it a HELD row (where
    the signal deadline is the only live timer)."""
    join_id = new_uuid()
    # VALUES expressions cannot reference the row's own columns -- the due
    # case is now() minus an hour, not the column minus an hour.
    scheduled_sql = (
        "now() - interval '1 hour'"
        if scheduled_in is None
        else f"now() + interval '{scheduled_in} seconds'"
    )
    meta: dict[str, object] = {"flow_id": str(flow_id), "blocking_reason": "join"}
    if consumers:
        meta["consumers"] = consumers
    await conn.execute(
        f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, max_attempts, '
        "retry_kind, status, step_key, deps_pending, metadata, fairness_key, scheduled_at) "
        f"VALUES ($1, 'wf', 'default', '{{}}', 3, 'transient', 'pending', $2, $3, "
        f"$4::jsonb, $5, {scheduled_sql})",
        join_id,
        step_key,
        deps,
        json.dumps(meta),
        # the run's cohort (the shipped shape the engine's own inserts
        # stamp — jobs_wf_fairness_cohort_check enforces it).
        str(flow_id),
    )
    return JobId(join_id)


async def seed_edge(
    conn: asyncpg.Connection, schema: str, child_id: JobId, parent_id: JobId, flow_id: JobId
) -> None:
    """One edge-ledger row (the join counter's only truth source)."""
    await conn.execute(
        f'INSERT INTO "{schema}".wf_edge (child_id, parent_id, flow_id) VALUES ($1, $2, $3)',
        child_id,
        parent_id,
        flow_id,
    )


async def seed_fork_join_reservation(
    conn: asyncpg.Connection, schema: str, consumer: JobId, parent_key: str
) -> None:
    """The durable state a static consumer of a fork-spawned join is born with:
    one reserved dep plus the parent key the sweep reconciles against. Seeded
    directly for crash-window and rederive scenarios that start from rows rather
    than from a create."""
    await conn.execute(
        f'UPDATE "{schema}".jobs SET deps_pending = deps_pending + 1, '  # Why: the schema is a test-fixture identifier; every value is $-bound.
        "metadata = metadata || jsonb_build_object("
        "'blocking_reason', 'join', 'reserved_parents', jsonb_build_array($2::text)) "
        "WHERE id = $1",
        consumer,
        parent_key,
    )


async def seed_running_node(
    conn: asyncpg.Connection, schema: str, flow_id: JobId, *, step_key: str = "a"
) -> JobId:
    """A running node: the finalize fence's admitted shape (its claim view:
    a fresh worker, attempt 1, epoch 0)."""
    node_id = new_uuid()
    worker_id = new_uuid()
    await conn.execute(
        f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, max_attempts, '
        "retry_kind, status, attempt, locked_by_worker, lock_expires_at, "
        "claim_epoch, step_key, metadata, fairness_key) "
        "VALUES ($1, 'wf', 'default', '{}', 3, 'transient', 'running', 1, $2, "
        "now() + interval '90 seconds', 0, $3, $4, $5)",
        node_id,
        worker_id,
        step_key,
        json.dumps({"flow_id": str(flow_id)}),
        # the run's cohort (the shipped shape — the check backstop
        # enforces it on every wf row).
        str(flow_id),
    )
    return JobId(node_id)


async def seed_running_claim(
    conn: asyncpg.Connection,
    schema: str,
    flow_id: JobId,
    *,
    step_key: str,
    claim_epoch: int = 1,
) -> JobId:
    """A running node at the epoch a real claim grants (at least 1): the
    hold mint's park admits only the claim holding the row at its own epoch,
    and :func:`seed_running_node` writes the finalize pin's epoch 0."""
    node_id = await seed_running_node(conn, schema, flow_id, step_key=step_key)
    await conn.execute(
        f'UPDATE "{schema}".jobs SET claim_epoch = $2 WHERE id = $1',
        node_id,
        claim_epoch,
    )
    return node_id


async def claim_view(
    conn: asyncpg.Connection, schema: str, node_id: JobId
) -> tuple[JobId, int, int]:
    """The node's CURRENT claim view (worker, attempt, epoch) — what its
    own finalize presents to the fence."""
    rec = await conn.fetchrow(
        f'SELECT locked_by_worker, attempt, claim_epoch FROM "{schema}".jobs WHERE id = $1',
        node_id,
    )
    assert rec is not None and rec["locked_by_worker"] is not None
    return JobId(rec["locked_by_worker"]), rec["attempt"], rec["claim_epoch"]


async def seed_ledger_claim(
    conn: asyncpg.Connection,
    schema: str,
    *,
    flow_id: JobId,
    job_id: JobId,
    step_key: str,
    attempt: int,
    epoch: int,
    map_index: int | None = None,
) -> tuple[JobId, datetime]:
    """The claim arbiter's own row — ``_sql_ledger.LEDGER_CLAIM_SQL``'s
    exact shape — returning ``(ledger_id, claimed_at)``: the claim's own
    RETURNING identity (id + instant) every applied finalize threads.

    ``finalize_node`` refuses an APPLIED terminal without it (the
    ledger-truth law: a terminal applied beside the claim's still-
    'running' history row is the split state the ledger-terminal-atomic
    rule forbids), so a synthetic caller driving an applied finalize
    seeds the claim row and threads what ``claim_step_ledger`` would
    have RETURNed."""
    row_id = new_uuid()
    await conn.execute(
        f'INSERT INTO "{schema}".wf_step_ledger '
        "(id, flow_id, job_id, step_key, map_index, attempt, claim_epoch, status) "
        "VALUES ($1, $2, $3, $4, $5, $6, $7, 'running')",
        row_id,
        flow_id,
        job_id,
        step_key,
        map_index,
        attempt,
        epoch,
    )
    claimed = await conn.fetchval(
        f'SELECT updated_at FROM "{schema}".wf_step_ledger WHERE id = $1', row_id
    )
    return JobId(row_id), claimed


async def node_state(conn: asyncpg.Connection, schema: str, node_id: JobId) -> dict[str, Any]:
    """The node row's engine-relevant columns (metadata jsonb arrives as
    str on un-coded connections — decoded here)."""
    rec = await conn.fetchrow(
        f'SELECT status, deps_pending, metadata, result FROM "{schema}".jobs WHERE id = $1',
        node_id,
    )
    assert rec is not None
    return {
        "status": rec["status"],
        "deps_pending": rec["deps_pending"],
        "metadata": rec["metadata"]
        if isinstance(rec["metadata"], dict)
        else json.loads(rec["metadata"] or "{}"),
        "result": rec["result"],
    }


async def fire_count(conn: asyncpg.Connection, schema: str, join_id: JobId) -> int:
    """How many fire rows the join has (exactly one = exactly-once)."""
    return int(
        await conn.fetchval(
            f'SELECT count(*) FROM "{schema}".wf_join_fire WHERE join_job_id = $1',
            join_id,
        )
    )


async def outbox_count(conn: asyncpg.Connection, schema: str, join_id: JobId) -> int:
    """How many outbox rows the join's fire delivered (one per declared consumer)."""
    return int(
        await conn.fetchval(
            f'SELECT count(*) FROM "{schema}".wf_outbox WHERE join_job_id = $1',
            join_id,
        )
    )


class _ObservedConn:
    """Transparent asyncpg connection proxy shared by recording and faulting pools.

    Covers all five statement methods so every round trip passes through
    :meth:`StatementRecordingPool._before_statement`, while forwarding
    ``transaction()`` and all remaining attributes directly to the real
    connection so asyncpg transaction semantics (including rollback on fault)
    stay unchanged.
    """

    def __init__(self, conn: asyncpg.Connection, scope: int, owner: StatementRecordingPool) -> None:
        self._conn = conn
        self._scope = scope
        self._owner = owner

    async def execute(self, sql: str, *args: object, **kwargs: object) -> Any:
        self._owner._before_statement(self._scope, sql, args)
        result = await self._conn.execute(sql, *args, **kwargs)  # type: ignore[arg-type]  # Why: the forwarded args are the caller's own verbatim.
        self._owner._after_statement(sql)
        return result

    async def executemany(self, sql: str, args: Any, **kwargs: object) -> Any:
        batch = tuple(args)
        self._owner._before_statement(self._scope, sql, batch)
        result = await self._conn.executemany(sql, batch, **kwargs)  # type: ignore[arg-type]  # Why: the forwarded args are the caller's own verbatim.
        self._owner._after_statement(sql)
        return result

    async def fetch(self, sql: str, *args: object, **kwargs: object) -> Any:
        self._owner._before_statement(self._scope, sql, args)
        result = await self._conn.fetch(sql, *args, **kwargs)  # type: ignore[arg-type]  # Why: the forwarded args are the caller's own verbatim.
        self._owner._after_statement(sql)
        return result

    async def fetchrow(self, sql: str, *args: object, **kwargs: object) -> Any:
        self._owner._before_statement(self._scope, sql, args)
        result = await self._conn.fetchrow(sql, *args, **kwargs)  # type: ignore[arg-type]  # Why: the forwarded args are the caller's own verbatim.
        self._owner._after_statement(sql)
        return result

    async def fetchval(self, sql: str, *args: object, **kwargs: object) -> Any:
        self._owner._before_statement(self._scope, sql, args)
        result = await self._conn.fetchval(sql, *args, **kwargs)  # type: ignore[arg-type]  # Why: the forwarded args are the caller's own verbatim.
        self._owner._after_statement(sql)
        return result

    def transaction(self, *args: object, **kwargs: object) -> Any:
        return self._conn.transaction(*args, **kwargs)  # type: ignore[arg-type]  # Why: asyncpg.Connection.transaction kwargs forwarded verbatim.

    def __getattr__(self, name: str) -> object:
        return getattr(self._conn, name)


class StatementRecordingPool:
    """A recording proxy over a REAL pool (count, never answer).

    Every ``acquire`` delegates to the real pool and every statement the
    connection runs is captured with its positional binds (the real connection
    executes it). Surfaces driven through this proxy therefore observe their
    own round trips and parameters without answering for the database.
    """

    def __init__(
        self,
        pool: asyncpg.Pool,
        *,
        fault_statement: str | None = None,
        fault: BaseException | None = None,
        fault_after: bool = False,
    ) -> None:
        self._pool = pool
        self.scoped_statements: list[tuple[int, str]] = []
        self.statements: list[tuple[str, tuple[object, ...]]] = []
        #: The statements forwarded so far, in execution order.
        self.observed: list[str] = []
        #: The checkout bound every acquisition asked for (``None`` = unbounded).
        self.timeouts: list[float | None] = []
        self.fault_statement: str | None = fault_statement
        self.fault: BaseException = fault or asyncpg.InterfaceError(
            "the connection dropped mid-pass"
        )
        #: True when the fault must fire AFTER the real statement runs (the
        #: statement executes, then the connection drops) instead of
        #: preventing it.
        self.fault_after: bool = fault_after
        #: True once the fault has fired (the pass under test saw it).
        self.faulted = False

    def _before_statement(self, scope: int, sql: str, args: tuple[object, ...]) -> None:
        self.scoped_statements.append((scope, sql))
        self.statements.append((sql, args))
        self.observed.append(sql)
        if (
            self.fault_statement is not None
            and not self.fault_after
            and not self.faulted
            and sql == self.fault_statement
        ):
            self.faulted = True
            raise self.fault

    def _after_statement(self, sql: str) -> None:
        if (
            self.fault_statement is not None
            and self.fault_after
            and not self.faulted
            and sql == self.fault_statement
        ):
            self.faulted = True
            raise self.fault

    @asynccontextmanager
    async def acquire(self, **kwargs: object) -> AsyncGenerator[Any]:
        self.timeouts.append(cast("float | None", kwargs.get("timeout")))
        async with self._pool.acquire(**kwargs) as conn:  # type: ignore[arg-type]  # Why: asyncpg.Pool.acquire's kwargs forwarded verbatim.
            # The public backend PID identifies the physical connection across
            # pool acquisitions; proxy/object identity would not.
            yield _ObservedConn(conn, conn.get_server_pid(), self)


class StatementFaultPool(StatementRecordingPool):
    """A fault-injecting proxy over a REAL pool: one chosen statement fails at
    the asyncpg boundary instead of a test-only hook inside production code.

    The fault fires on the FIRST execution of ``fault_statement`` and never
    again, so a caller's transaction observes a connection failure mid-pass and
    the retry through the same pool sees the real database. By default the
    fault raises BEFORE the statement runs; ``fault_after=True`` lets the real
    statement execute first and drops the connection right after it, the
    shape that proves an in-transaction write (an audit row) still rolls back
    with everything else when the commit path dies. ``observed`` names the
    statements forwarded, the evidence of where the fault landed.
    """

    def __init__(
        self,
        pool: asyncpg.Pool,
        *,
        fault_statement: str,
        fault: BaseException | None = None,
        fault_after: bool = False,
    ) -> None:
        super().__init__(
            pool, fault_statement=fault_statement, fault=fault, fault_after=fault_after
        )


class _InTransactionPauseConn:
    """Connection proxy that pauses at its pool's chosen statements.

    Every statement is forwarded to the real connection; a chosen one first
    observes the transaction-local GUCs the fork armed, then runs one real
    server-side ``pg_sleep``, so the bound under test fires exactly where
    production fires it: PostgreSQL's own ``statement_timeout`` /
    ``lock_timeout`` GUCs, or the pool's client ``command_timeout``.
    """

    def __init__(self, conn: asyncpg.Connection, pool: InTransactionPausePool) -> None:
        self._conn = conn
        self._pool = pool

    async def execute(self, sql: str, *args: object, **kwargs: object) -> Any:
        self._pool.record(sql)
        await self._pool.maybe_pause(sql, self._conn)
        return await self._conn.execute(sql, *args, **kwargs)  # type: ignore[arg-type]  # Why: the forwarded args are the caller's own verbatim.

    async def fetch(self, sql: str, *args: object, **kwargs: object) -> Any:
        self._pool.record(sql)
        await self._pool.maybe_pause(sql, self._conn)
        return await self._conn.fetch(sql, *args, **kwargs)  # type: ignore[arg-type]  # Why: the forwarded args are the caller's own verbatim.

    async def fetchrow(self, sql: str, *args: object, **kwargs: object) -> Any:
        self._pool.record(sql)
        await self._pool.maybe_pause(sql, self._conn)
        return await self._conn.fetchrow(sql, *args, **kwargs)  # type: ignore[arg-type]  # Why: the forwarded args are the caller's own verbatim.

    async def fetchval(self, sql: str, *args: object, **kwargs: object) -> Any:
        self._pool.record(sql)
        await self._pool.maybe_pause(sql, self._conn)
        return await self._conn.fetchval(sql, *args, **kwargs)  # type: ignore[arg-type]  # Why: the forwarded args are the caller's own verbatim.

    def transaction(self, *args: object, **kwargs: object) -> Any:
        return self._conn.transaction(*args, **kwargs)  # type: ignore[arg-type]  # Why: asyncpg.Connection.transaction kwargs forwarded verbatim.

    def __getattr__(self, name: str) -> object:
        return getattr(self._conn, name)


class InTransactionPausePool:
    """Real-pool proxy whose connection pauses at chosen fork statements.

    ``pauses`` maps one statement's SQL to the seconds its real server-side
    ``pg_sleep`` should last (``0`` observes the armed GUCs without
    sleeping). The recorded ``observed_gucs`` pairs are the transaction-local
    ``(statement_timeout, lock_timeout)`` the fork actually set, and
    ``observed_read_only`` records ``SHOW transaction_read_only`` for each
    paused statement.
    """

    def __init__(self, pool: asyncpg.Pool, *, pauses: Mapping[str, float]) -> None:
        self._pool = pool
        self._pauses = dict(pauses)
        self.observed: list[str] = []
        self.observed_gucs: list[tuple[str, str]] = []
        self.observed_read_only: list[str] = []

    def record(self, sql: str) -> None:
        self.observed.append(sql)

    async def maybe_pause(self, sql: str, conn: asyncpg.Connection) -> None:
        if sql not in self._pauses:
            return
        self.observed_gucs.append(
            (
                str(await conn.fetchval("SHOW statement_timeout")),
                str(await conn.fetchval("SHOW lock_timeout")),
            )
        )
        self.observed_read_only.append(str(await conn.fetchval("SHOW transaction_read_only")))
        seconds = self._pauses[sql]
        if seconds > 0:
            await conn.execute("SELECT pg_sleep($1)", seconds)

    @asynccontextmanager
    async def acquire(self, **kwargs: object) -> AsyncGenerator[Any]:
        async with self._pool.acquire(**kwargs) as conn:  # type: ignore[arg-type]  # Why: asyncpg.Pool.acquire's kwargs forwarded verbatim.
            yield _InTransactionPauseConn(conn, self)


@asynccontextmanager
async def hold_advisory_lock(pool: asyncpg.Pool, lock_key: str) -> AsyncGenerator[None]:
    """Hold one transaction-scoped advisory lock from another transaction —
    the contention a bounded acquire exists to survive. The holder holds a
    real pool connection for the whole block, so it must not be nested behind
    the producers it blocks on the same pool."""
    async with pool.acquire() as holder, holder.transaction():
        await holder.execute(
            "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
            lock_key,
        )
        yield


async def expire_holds(
    conn: asyncpg.Connection, schema: str, flow_id: JobId, *, timer_only: bool = True
) -> None:
    """The injected clock for the hold pins: every held hold's expiry
    stamp is written PAST — due-ness becomes a row fact the test sets,
    never a wall-clock race. The declared deadlines stay generous (no
    loaded tick can outlive them), so the dev drive's own tail sweep —
    the tick's timer/expiry arms — can never fire the wake the pin's
    own arm must fire; the write makes the hold due exactly when the
    pin says so. ``timer_only`` scopes to the clock's reserved prefix;
    the human gates' expiry face passes ``False``."""
    scope = "AND starts_with(signal_name, '__timer__') " if timer_only else ""
    await (
        conn.execute(  # Why: the schema is a fixture-derived test identifier; the value is $-bound.
            f"UPDATE \"{schema}\".wf_signals SET expires_at = now() - interval '1 second' "
            f"WHERE workflow_id = $1 AND status = 'held' {scope}-- the injected expiry\n",
            flow_id,
        )
    )


def unique_wf_suffix() -> str:
    """Return a short unique suffix for workflow names (avoids global registry collisions)."""
    return new_uuid().hex[-12:]


def decode_json_metadata(raw: object) -> dict[str, Any]:
    """Decode one asyncpg jsonb metadata column (string or dict) into a dict."""
    decoded = json.loads(raw) if isinstance(raw, str) else raw
    assert isinstance(decoded, dict)
    return cast("dict[str, Any]", decoded)


async def snapshot_workflow_run(
    conn: asyncpg.Connection, schema: str, flow_id: JobId
) -> list[tuple[object, ...]]:
    """Return a deterministic row snapshot of every job row belonging to *flow_id*."""
    columns = (
        "id",
        "step_key",
        "map_index",
        "status_text",
        "attempt",
        "started_at",
        "finished_at",
        "result_text",
        "metadata_text",
        "error_class",
    )
    rows = await conn.fetch(  # Why: schema is a fixture identifier; flow_id is $1-bound.
        f"SELECT id, step_key, map_index, status::text AS status_text, attempt, "
        f"started_at, finished_at, result::text AS result_text, "
        f"metadata::text AS metadata_text, error_class "
        f'FROM "{schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 ORDER BY id",
        flow_id,
    )
    return [tuple(row[column] for column in columns) for row in rows]


JSONB_POOL_MODES: Final[tuple[str, ...]] = ("uncoded", "full", "decode_only")

JSONB_ROUND_TRIP_VALUES: Final[tuple[tuple[str, object], ...]] = (
    ("string-hello", "hello"),
    ("string-numeric", "42"),
    ("string-true", "true"),
    ("string-false", "false"),
    ("string-null", "null"),
    ("string-object", "{}"),
    ("string-array", "[1, 2]"),
    ("string-empty", ""),
    ("object", {"nested": [1, True, None]}),
    ("array", [1, 2.5, "x", False]),
    ("int", 7),
    ("float", 1.25),
    ("bool", True),
    ("none", None),
)

JSONB_DECODED_VALUES: Final[tuple[tuple[str, object], ...]] = (
    ("bare-string", "hello"),
    ("object", {"nested": [1, True, None]}),
    ("array", [1, 2.5, "x", False]),
    ("int", 7),
    ("float", 1.25),
    ("bool", True),
    ("none", None),
)


async def _register_full_jsonb_codec(conn: asyncpg.Connection) -> None:
    await conn.set_type_codec(
        "jsonb",
        schema="pg_catalog",
        encoder=json.dumps,
        decoder=json.loads,
        format="text",
    )


async def _register_decode_only_jsonb_codec(conn: asyncpg.Connection) -> None:
    await conn.set_type_codec(
        "jsonb",
        schema="pg_catalog",
        encoder=lambda value: value,
        decoder=json.loads,
        format="text",
    )


_JSONB_CODEC_INITS = {
    "full": _register_full_jsonb_codec,
    "decode_only": _register_decode_only_jsonb_codec,
}


@asynccontextmanager
async def jsonb_pool(pg_dsn: str, mode: str) -> AsyncGenerator[asyncpg.Pool]:
    """A scratch pool exercising one ``jsonb`` codec shape, closed on every exit."""
    if mode not in JSONB_POOL_MODES:
        raise ValueError(f"unknown jsonb pool mode: {mode!r}")
    pool = await asyncpg.create_pool(
        pg_dsn, min_size=1, max_size=2, init=_JSONB_CODEC_INITS.get(mode)
    )
    try:
        yield pool
    finally:
        try:
            await asyncio.wait_for(pool.close(), timeout=5.0)
        except TimeoutError:
            pool.terminate()


def assert_json_value_equal(actual: object, expected: object) -> None:
    """Compare decoded JSON values with Python type fidelity (``True`` != ``1``)."""
    assert type(actual) is type(expected), (
        f"expected {expected!r} ({type(expected).__name__}), "
        f"got {actual!r} ({type(actual).__name__})"
    )
    if isinstance(expected, dict):
        assert isinstance(actual, dict)
        assert actual.keys() == expected.keys(), (actual, expected)
        for key, expected_value in expected.items():
            assert_json_value_equal(actual[key], expected_value)
    elif isinstance(expected, list):
        assert isinstance(actual, list)
        assert len(actual) == len(expected), (actual, expected)
        for actual_item, expected_item in zip(actual, expected, strict=True):
            assert_json_value_equal(actual_item, expected_item)
    else:
        assert actual == expected, (actual, expected)


async def workflow_rows_by_step(
    conn: asyncpg.Connection, schema: str, flow_id: JobId
) -> dict[str, asyncpg.Record]:
    """Return static (non-root, non-map-child) step rows keyed by ``step_key``."""
    rows = await conn.fetch(  # Why: schema is a fixture identifier; flow_id is $1-bound.
        f"SELECT id, parent_id, step_key, status::text AS status, attempt, started_at, "
        f"finished_at, result, metadata, result_expires_at, priority, deps_pending "
        f'FROM "{schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key <> '__flow__' "
        "AND map_index IS NULL ORDER BY step_key",
        flow_id,
    )
    return {str(row["step_key"]): row for row in rows}
