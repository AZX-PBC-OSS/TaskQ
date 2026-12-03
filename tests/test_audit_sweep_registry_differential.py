"""Differential audit: the ``_SweepSpec`` registry vs the hand-unrolled blocks.

The refactor claim (b56a0f39) is that the spec-driven runner in
``taskq.worker._leader_sweeps`` is behavior-identical to the eight
hand-unrolled try/except/finally blocks it replaced — tolerances, tick
order, metric emissions, and drain discipline carried verbatim. This
module does not re-read the claim, it EXECUTES both shapes against the
same scripted faults and diffs the observable event streams:

* the vendored pre-refactor module (``tests/_audit_vendor/``, extracted
  verbatim from ``origin/main``) — the OLD implementation;
* the working-tree module — the NEW implementation.

Each scenario runs one tick of each under identical instrumentation
(backend call order, ``record_sweep_*``, ``_metric_duration``/
``_metric_rows``, ``_dbg``/``_err``, and every log event) and asserts
the two event streams are EQUAL. A tolerance the old block had that the
spec dropped, a reordered sweep, a moved metric, or a changed drain
discipline shows up as a stream diff here, red.

The same loop harness carries the gates that are not differentials: the
elapsed-time cadence of the arms whose ``period_setting`` names how OFTEN they
run rather than a row-age window (the step-cache prune), and the row-age arms'
untouched per-tick cadence beside it.
"""

import asyncio
import contextlib
import importlib.util
import time
from collections import deque
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, cast
from uuid import (
    uuid4,  # noqa: TID251  # Why: never persisted — a loop-harness worker_id for log fields only.
)

import asyncpg
import pytest

from taskq.settings import WorkerSettings
from taskq.testing.assertions import wait_for_condition
from taskq.testing.clock import FakeClock
from taskq.worker import _leader_sweeps as new_sweeps
from taskq.worker._leader_shared import SweepContext
from taskq.worker.deps import LeaderTerm, WorkerDeps

pytestmark = pytest.mark.asyncio

_VENDOR_DIR = Path(__file__).parent / "_audit_vendor"


def _load_old_module() -> Any:
    """The verbatim pre-refactor ``_leader_sweeps`` (vendored from main)."""
    spec = importlib.util.spec_from_file_location(
        "taskq_audit_old_leader_sweeps", _VENDOR_DIR / "_old_leader_sweeps.py"
    )
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


# ── Instrumentation ───────────────────────────────────────────────────────

_TIMING_KEYS = frozenset({"sweep_duration_ms", "duration_ms"})


def _clean_kwargs(kwargs: dict[str, Any]) -> dict[str, Any]:
    """Drop wall-clock-derived fields and the run's random worker_id; keep
    every structural field."""
    return {
        k: ("<worker_id>" if k == "worker_id" else v)
        for k, v in kwargs.items()
        if k not in _TIMING_KEYS
    }


class _LogCap:
    """Stand-in for the module logger recording every structured event."""

    def __init__(self, sink: Callable[[Any], None]) -> None:
        self._sink = sink

    def debug(self, event: str, **kw: Any) -> None:
        self._sink(("debug", event, _clean_kwargs(kw)))

    def info(self, event: str, **kw: Any) -> None:
        self._sink(("info", event, _clean_kwargs(kw)))

    def warning(self, event: str, **kw: Any) -> None:
        self._sink(("warn", event, _clean_kwargs(kw)))

    def error(self, event: str, **kw: Any) -> None:
        self._sink(("error", event, _clean_kwargs(kw)))


class ScriptedBackend:
    """Backend double whose per-sweep scripts are popped per call.

    A script entry is an ``int`` (the batch's row count) or a
    ``BaseException`` instance to raise. The last entry repeats, so a
    drained sweep's ``[7, 0]`` script yields 7 rows to the first call
    and 0 to the drain's single follow-up.
    """

    def __init__(
        self,
        scripts: dict[str, deque[int | BaseException]],
        stream: list[Any] | None = None,
    ) -> None:
        self.scripts = scripts
        self.stream = stream if stream is not None else []

    def _next(self, name: str) -> int:
        self.stream.append(("call", name))
        script = self.scripts[name]
        item = script[0] if len(script) == 1 else script.popleft()
        if isinstance(item, BaseException):
            raise item
        return item

    async def reclaim_expired_locks(self, cg: timedelta, ug: timedelta) -> int:
        return self._next("expired_locks")

    async def deadline_sweep(self) -> int:
        return self._next("deadline_exceeded")

    async def sweep_leaked_reservation_slots(
        self, conn: Any, *, schema: str, batch_size: int
    ) -> int:
        return self._next("leaked_slots")

    async def sweep_expired_results(self, conn: Any, *, schema: str, batch_size: int) -> int:
        return self._next("expired_results")

    async def sweep_expired_events(
        self, conn: Any, *, schema: str, retention: timedelta, batch_size: int
    ) -> int:
        return self._next("job_events_retention")

    async def sweep_idle_keyed_rows(
        self, conn: Any, *, schema: str, horizon: timedelta, batch_size: int
    ) -> int:
        return self._next("keyed_row_reclaim")


class ScriptConn:
    """Conn double: scripted ``execute`` tags and ``fetchval`` verdicts.

    ``stale_workers`` and ``stale_batches`` ride the shared SQL helpers
    on a pool conn (not backend methods), so their row counts — and
    their faults — are scripted here: the ``execute`` tag drives
    stale_workers, the ``fetchval`` int drives stale_batches.
    """

    def __init__(
        self,
        execute_script: deque[str | BaseException] | None = None,
        fetchval_script: deque[int | BaseException] | None = None,
        stream: list[Any] | None = None,
    ) -> None:
        self._execute = execute_script
        self._fetchval = fetchval_script
        self.stream = stream if stream is not None else []

    async def execute(self, sql: str, *args: object) -> str:
        # The workflow statements' calls carry the wf_ prefix (the
        # composition pin strips them with the wf events; a legacy call
        # never matches — the strip stays conservative). The jobs-table
        # workflow statements (the nodeless-root reap) carry no wf_ table
        # — the flow-root marker they filter on is the classifier.
        if "wf_" in sql or "__flow__" in sql:
            self.stream.append(("call", "wf_stmt"))
            return "UPDATE 0"
        self.stream.append(("call", "stale_workers"))
        if self._execute is None:
            return "DELETE 0"
        item = self._execute[0] if len(self._execute) == 1 else self._execute.popleft()
        if isinstance(item, BaseException):
            raise item
        return item

    async def fetchval(self, sql: str, *args: object) -> int:
        # The same wf_ classification the execute path carries (the ring
        # prune's owner count is the first wf statement on this channel —
        # an unclassified fetchval would ride the stale_batches script's
        # deque and shift a 7 into the wrong arm's verdict). The
        # jobs-table workflow statements (the nodeless-root reap) carry
        # no wf_ table — the flow-root marker is the classifier.
        if "wf_" in sql or "__flow__" in sql:
            self.stream.append(("call", "wf_stmt"))
            return 0
        self.stream.append(("call", "stale_batches"))
        if self._fetchval is None:
            return 0
        item = self._fetchval[0] if len(self._fetchval) == 1 else self._fetchval.popleft()
        if isinstance(item, BaseException):
            raise item
        return item

    def transaction(self) -> "_PoolCtx":
        """The workflow arms' transaction context (asyncpg's
        ``conn.transaction()`` is called UNAWAITED — it returns the
        context manager; the arms ``async with`` it). No legacy sweep
        enters a transaction on the conn — adding the context manager
        cannot disturb the legacy scenarios."""
        return _PoolCtx(self)

    async def fetchrow(self, sql: str, *args: object) -> dict[str, object] | None:
        """The workflow rederive arm's summary read. The ZERO summary: no
        join-wait rows in the double's world — the fire arm never engages,
        the pass is one benign read per tick. No legacy sweep calls
        ``fetchrow`` — this cannot disturb the legacy scenarios. The
        #718 intent/rotation reads are the EMPTY estate: no rotation
        cursor row content and no pending intent row (nothing to drain)."""
        if "wf_emit_intent_rotation" in sql or "wf_emit_capacity" in sql:
            self.stream.append(("call", "wf_stmt"))
            # The flows-side RETENTION pass (the run's own retention: the
            # ledger's doomed flows + the run's own capacity record, D10):
            # the zero summary — the double's world retains nothing.
            if "doomed_flows" in sql:
                return {"deleted": 0, "null_observed": 0, "capacity_gone": 0}
            return None
        if "roots_updated" in sql:
            # The root-maintenance statement's own shape: zero roots
            # maintained, zero §5.4 fences (the double's world is empty).
            self.stream.append(("call", "wf_stmt"))
            return {"roots_updated": 0, "not_draining_fenced": 0}
        if "AS reconciled" in sql:
            # The rederive arm's summary read: the ZERO summary.
            return {
                "blocked": 0,
                "blocked_required": 0,
                "cancelled_parent": 0,
                "flow_fenced": 0,
                "reconciled": 0,
                "firable": 0,
            }
        raise AssertionError(f"unexpected SQL: {sql[:120]}")

    async def fetch(self, sql: str, *args: object) -> list[dict[str, object]]:
        return []


class _PoolCtx:
    def __init__(self, conn: Any) -> None:
        self._conn = conn

    async def __aenter__(self) -> Any:
        return self._conn

    async def __aexit__(self, *args: object) -> None:
        return None


class ConnPool:
    def __init__(self, conn: Any) -> None:
        self._conn = conn

    def acquire(self, *, timeout: float | None = None) -> _PoolCtx:
        return _PoolCtx(self._conn)


class _NoKeyedRL:
    """Rate-limit registry stand-in with nothing keyed and nothing pending."""

    has_keyed_reservations = False
    has_keyed_rate_limits = False
    has_pending_reservation_reclaims = False


# ── The tick table both implementations must walk identically ─────────────

SWEEPS = (
    "expired_locks",
    "deadline_exceeded",
    "leaked_slots",
    "expired_results",
    "job_events_retention",
    "keyed_row_reclaim",
    "stale_workers",
    "stale_batches",
)
# Sweeps whose drain is a backend-method repeat. stale_workers /
# stale_batches also drain, but their repeat rides the conn (below).
DRAINED_BACKEND = frozenset(
    {"expired_locks", "deadline_exceeded", "leaked_slots", "expired_results"}
)


def _worker_settings(sweep_interval: str, **overrides: str) -> WorkerSettings:
    data: dict[str, str] = {"TASKQ_PG_DSN": "postgresql://x:x@localhost/x"}
    for key, value in {"SWEEP_INTERVAL": sweep_interval, **overrides}.items():
        data[f"TASKQ_{key}"] = value
    return WorkerSettings.load_from_dict(data, validate=False)


def _make_deps(pool: Any, sweep_interval: str = "5.0", **overrides: str) -> WorkerDeps:
    settings = _worker_settings(
        sweep_interval,
        HEARTBEAT_INTERVAL="0.5",
        HEARTBEAT_COMMAND_TIMEOUT="0.1",
        LOCK_LEASE="3.0",
        WATCHDOG_LOOP_LAG_BUDGET="1.2",
        WATCHDOG_LOOP_LAG_WARN_BUDGET="0.5",
        WATCHDOG_CHECK_INTERVAL="0.25",  # the lag lattice: check < warn (the F6 storm refusal)
        MAX_HEARTBEAT_FAILURES="3",
        CANCELLATION_GRACE_PERIOD="0.0",
        CLEANUP_GRACE_PERIOD="0.0",
        **overrides,
    )
    deps = WorkerDeps(
        settings=settings,
        dispatcher_pool=pool,
        heartbeat_pool=pool,
        worker_pool=pool,
        notify_conn=None,
        leader_conn=None,
    )
    deps.is_leader.set()  # the sweeps are leader-gated
    return deps


def _success_scripts() -> dict[str, deque[int | BaseException]]:
    """Every sweep returns rows once; drained sweeps' drains see 0."""
    scripts: dict[str, deque[int | BaseException]] = {}
    for name in SWEEPS:
        scripts[name] = deque([7, 0]) if name in DRAINED_BACKEND else deque([7])
    return scripts


def _fault_scripts(faulted: str, exc: BaseException) -> dict[str, deque[int | BaseException]]:
    """The faulted sweep raises on its first call; every sibling is benign.

    Benign siblings return 0, so no drain engages in fault scenarios:
    every sweep — drained or not — makes exactly one call per tick.
    """
    scripts: dict[str, deque[int | BaseException]] = {name: deque([0]) for name in SWEEPS}
    scripts[faulted] = deque([exc])
    return scripts


def _success_conn() -> ScriptConn:
    """A conn whose stale_workers/stale_batches batches return 7 then 0."""
    return ScriptConn(
        execute_script=deque(["DELETE 7", "DELETE 0"]),
        fetchval_script=deque([7, 0]),
    )


def _all_success_calls() -> int:
    """Calls a full benign tick issues: 2 per drained backend sweep, 1 per
    single-batch backend sweep, 2 per conn-driven sweep."""
    return 2 * len(DRAINED_BACKEND) + 2 + 4


def _start_sweep_loop(
    mod: Any,
    monkeypatch: pytest.MonkeyPatch,
    *,
    backend: Any,
    conn: ScriptConn,
    sweep_interval: str = "5.0",
    events: list[Any] | None = None,
    **period_overrides: str,
) -> tuple[list[Any], asyncio.Event, asyncio.Task[None]]:
    """Start one ``_sweep_loop`` under the shared instrumentation.

    Both implementations are instrumented identically (module-global
    rebinding: the sweep code resolves these names in its own module
    namespace at call time), so the observed streams are comparable. The
    caller stops the loop with :func:`_stop_sweep_loop`; the returned event
    stream stays readable afterwards (call events, ``record_sweep_*``,
    metrics, and every log line). A caller-supplied *events* list lets a
    stub read the stream while the loop runs.
    """
    events = [] if events is None else events

    def sink(entry: Any) -> None:
        events.append(entry)

    # Backend/conn call events land in the same stream, in call order.
    if isinstance(backend, ScriptedBackend):
        backend.stream = events
    conn.stream = events

    monkeypatch.setattr(mod, "record_sweep_success", lambda n, **_: sink(("success", n)))
    monkeypatch.setattr(mod, "record_sweep_timeout", lambda n: sink(("timeout", n)))
    monkeypatch.setattr(mod, "_metric_duration", lambda n, s: sink(("metric_duration", n)))
    monkeypatch.setattr(mod, "_metric_rows", lambda n, c: sink(("metric_rows", n, c)))
    monkeypatch.setattr(mod, "_dbg", lambda ev, ki, co, st: sink(("dbg", ev, ki, co)))
    monkeypatch.setattr(mod, "_err", lambda ev, ki, wi, ex: sink(("err", ev, ki)))
    monkeypatch.setattr(mod, "log", _LogCap(sink))

    deps = _make_deps(ConnPool(conn), sweep_interval=sweep_interval, **period_overrides)
    ctx = SweepContext(
        deps=deps,
        backend=cast(Any, backend),
        clock=cast(Any, FakeClock(datetime(2025, 1, 1, tzinfo=UTC))),
        worker_id=uuid4(),
        rate_limit_registry=cast(Any, _NoKeyedRL()),
    )
    shutdown = asyncio.Event()
    task = asyncio.create_task(mod._sweep_loop(ctx, shutdown))
    return events, shutdown, task


async def _stop_sweep_loop(shutdown: asyncio.Event, task: asyncio.Task[None]) -> None:
    """The shutdown cut both helpers share: the loop's own flag, then its
    cancellation (absorbed — the loop's cancellation IS the stop)."""
    shutdown.set()
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task


async def _run_one_tick(
    mod: Any,
    monkeypatch: pytest.MonkeyPatch,
    *,
    backend: Any,
    conn: ScriptConn,
    until: Callable[[list[Any]], bool],
    sweep_interval: str = "5.0",
    **period_overrides: str,
) -> list[Any]:
    """Run one tick (at least) of *mod*'s ``_sweep_loop`` and return the
    event stream observed so far."""
    events, shutdown, task = _start_sweep_loop(
        mod,
        monkeypatch,
        backend=backend,
        conn=conn,
        sweep_interval=sweep_interval,
        **period_overrides,
    )
    try:
        await wait_for_condition(
            lambda: until(events),
            description="the tick must reach its scripted observable",
        )
        # Let the tick's tail (finally-metrics, drain bookkeeping) flush
        # before the shutdown cut, identically for both implementations.
        await asyncio.sleep(0.05)
    finally:
        await _stop_sweep_loop(shutdown, task)
    return events


def _calls(events: list[Any]) -> list[str]:
    return [e[1] for e in events if e[0] == "call"]


def _after_calls(n: int) -> Callable[[list[Any]], bool]:
    return lambda events: len(_calls(events)) >= n


# ── Scenarios ─────────────────────────────────────────────────────────────


async def test_audit_success_tick_event_streams_identical(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The all-success tick: call order, metrics, dbg events, drains."""
    old_events = await _run_one_tick(
        _load_old_module(),
        monkeypatch,
        backend=ScriptedBackend(_success_scripts()),
        conn=_success_conn(),
        until=_after_calls(_all_success_calls()),
    )
    new_events = await _run_one_tick(
        new_sweeps,
        monkeypatch,
        backend=ScriptedBackend(_success_scripts()),
        conn=_success_conn(),
        until=_after_calls(_all_success_calls()),
    )
    assert old_events == new_events
    # Non-vacuity: the tick really swept everything, in order, and the
    # drains engaged (a second call per drained sweep).
    assert _calls(new_events) == [
        "expired_locks",
        "expired_locks",
        "deadline_exceeded",
        "deadline_exceeded",
        "leaked_slots",
        "leaked_slots",
        "expired_results",
        "expired_results",
        "job_events_retention",
        "keyed_row_reclaim",
        "stale_workers",
        "stale_workers",
        "stale_batches",
        "stale_batches",
    ]
    # The sample discipline is in the stream: duration always; rows +
    # success only when the call returned (non-empty on this path).
    for name in SWEEPS:
        assert ("metric_duration", name) in new_events
        assert ("metric_rows", name, 7) in new_events
        assert ("success", name) in new_events


@pytest.mark.parametrize(
    ("faulted", "exc", "tolerated"),
    [
        # The deadline family: timeout record + warn, tick continues.
        ("expired_locks", TimeoutError(), True),
        ("deadline_exceeded", asyncpg.QueryCanceledError("q"), True),
        ("leaked_slots", TimeoutError(), True),
        ("expired_results", asyncpg.QueryCanceledError("q"), True),
        ("job_events_retention", TimeoutError(), True),
        ("keyed_row_reclaim", asyncpg.QueryCanceledError("q"), True),
        ("stale_workers", asyncpg.DeadlockDetectedError("d"), True),
        ("stale_batches", asyncpg.DeadlockDetectedError("d"), True),
        # The pre-migration tolerances are per-sweep: the spec's
        # extra_except must cover exactly the old blocks' extras ...
        ("keyed_row_reclaim", asyncpg.exceptions.UndefinedColumnError("col"), True),
        ("stale_batches", asyncpg.exceptions.UndefinedTableError("tbl"), True),
        # ... and must not leak into the sibling sweeps: these propagate
        # into the unexpected-error backstop, aborting the tick.
        ("expired_locks", asyncpg.exceptions.UndefinedColumnError("col"), False),
        ("leaked_slots", asyncpg.exceptions.UndefinedTableError("tbl"), False),
        ("expired_results", asyncpg.exceptions.UndefinedColumnError("col"), False),
        ("job_events_retention", asyncpg.exceptions.UndefinedTableError("tbl"), False),
        ("stale_workers", asyncpg.exceptions.UndefinedColumnError("col"), False),
        # NotImplementedError: the warn-once arm for sweeps 1/2 only.
        ("expired_locks", NotImplementedError("ni"), True),
        ("deadline_exceeded", NotImplementedError("ni"), True),
        ("leaked_slots", NotImplementedError("ni"), False),
        # A raw bug: never tolerated, by old blocks or specs alike.
        ("expired_results", ValueError("bug"), False),
        ("stale_batches", ValueError("bug"), False),
    ],
)
async def test_audit_fault_event_streams_identical(
    monkeypatch: pytest.MonkeyPatch,
    faulted: str,
    exc: BaseException,
    tolerated: bool,
) -> None:
    """Each scripted fault produces the IDENTICAL old-vs-new stream.

    ``tolerated=False`` scenarios are the mutation hunt's teeth: if the
    runner had NORMALIZED the tolerance sets (swallowing a fault the old
    block let propagate, or propagating one it tolerated), the streams'
    call prefixes diverge — the aborted tick stops issuing calls.
    """
    if faulted == "stale_workers":
        conn_factory: Callable[[], ScriptConn] = lambda: ScriptConn(  # noqa: E731
            execute_script=deque([exc])
        )
    elif faulted == "stale_batches":
        conn_factory = lambda: ScriptConn(fetchval_script=deque([exc]))  # noqa: E731
    else:
        conn_factory = ScriptConn

    def backend_factory() -> ScriptedBackend:
        return ScriptedBackend(_fault_scripts(faulted, exc))

    until = _after_calls(len(SWEEPS)) if tolerated else _after_calls(SWEEPS.index(faulted) + 1)

    old_events = await _run_one_tick(
        _load_old_module(),
        monkeypatch,
        backend=backend_factory(),
        conn=conn_factory(),
        until=until,
    )
    new_events = await _run_one_tick(
        new_sweeps,
        monkeypatch,
        backend=backend_factory(),
        conn=conn_factory(),
        until=until,
    )
    assert old_events == new_events
    # Non-vacuity: the fault really surfaced (tolerated arms warn
    # in-stream) or really aborted the tick (the faulted call is last).
    if tolerated:
        is_deadline_family = isinstance(exc, (TimeoutError, asyncpg.QueryCanceledError))
        if isinstance(exc, NotImplementedError):
            errs = [e for e in new_events if e[0] == "err"]
            assert errs, f"the unimplemented {faulted} arm never surfaced in the stream"
        else:
            warns = [e for e in new_events if e[0] == "warn" and e[2].get("error") == repr(exc)]
            assert warns, f"the tolerated {faulted} fault never surfaced in the stream"
            if is_deadline_family:
                assert ("timeout", faulted) in new_events
            else:
                assert ("timeout", faulted) not in new_events
    else:
        assert _calls(new_events)[-1] == faulted


async def test_audit_warn_once_unimplemented_arm_holds_across_ticks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Sweeps 1/2's NotImplementedError arm warns once per loop, both."""

    def scripts() -> dict[str, deque[int | BaseException]]:
        out: dict[str, deque[int | BaseException]] = {name: deque([0]) for name in SWEEPS}
        out["expired_locks"] = deque([NotImplementedError("ni")])
        out["deadline_exceeded"] = deque([NotImplementedError("ni")])
        return out

    errs: dict[str, list[Any]] = {}
    for side, mod in (("old", _load_old_module()), ("new", new_sweeps)):
        # A small interval so the loop ticks repeatedly inside the wait
        # window; the err cap (one per sweep per loop) is what's compared.
        events = await _run_one_tick(
            mod,
            monkeypatch,
            backend=ScriptedBackend(scripts()),
            conn=ScriptConn(),
            until=_after_calls(2 * len(SWEEPS)),
            sweep_interval="0.05",
        )
        errs[side] = [e for e in events if e[0] == "err"]
    assert errs["old"] == errs["new"]
    assert len(errs["new"]) == 2, "the unimplemented arm must warn exactly once per sweep"


async def test_audit_period_gate_zero_disables_identically(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The timedelta(0) sentinel keeps retention/keyed off in both."""
    old_events = await _run_one_tick(
        _load_old_module(),
        monkeypatch,
        backend=ScriptedBackend(_success_scripts()),
        conn=_success_conn(),
        until=_after_calls(_all_success_calls() - 2),
        EVENT_RETENTION_PERIOD="0",
        KEYED_ROW_RECLAIM_PERIOD="0",
    )
    new_events = await _run_one_tick(
        new_sweeps,
        monkeypatch,
        backend=ScriptedBackend(_success_scripts()),
        conn=_success_conn(),
        until=_after_calls(_all_success_calls() - 2),
        EVENT_RETENTION_PERIOD="0",
        KEYED_ROW_RECLAIM_PERIOD="0",
    )
    assert old_events == new_events
    calls = _calls(new_events)
    assert "job_events_retention" not in calls
    assert "keyed_row_reclaim" not in calls


async def test_audit_hasattr_gate_keeps_sweeps_off_in_memory_backend(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A backend without the maintenance sweeps: only sweeps 1/2 run."""

    class MemLikeBackend:
        async def reclaim_expired_locks(self, cg: timedelta, ug: timedelta) -> int:
            return 0

        async def deadline_sweep(self) -> int:
            return 0

    def until(events: list[Any]) -> bool:
        return len([e for e in events if e[0] == "metric_duration"]) >= 2

    old_events = await _run_one_tick(
        _load_old_module(),
        monkeypatch,
        backend=MemLikeBackend(),
        conn=ScriptConn(),
        until=until,
    )
    new_events = await _run_one_tick(
        new_sweeps,
        monkeypatch,
        backend=MemLikeBackend(),
        conn=ScriptConn(),
        until=until,
    )
    assert old_events == new_events
    names = [e[1] for e in new_events if e[0] == "metric_duration"]
    assert set(names) == {"expired_locks", "deadline_exceeded"}


# ── The workflow arms' own expectations (the capability-gated appends) ────
#
# The differential above audits the refactor equivalence: the vendored
# eight-sweep module vs the spec-driven one, on doubles that implement the
# legacy maintenance surface. The workflow arms (the dispatch-claim band  are not part of that
# claim — they registered later, admitted through the same hasattr seam on
# their own capability marker (``workflow_sweeps_capable`` — the
# backend's declaration; the arms never borrow another sweep's method
# name). These pins hold the registration's composition shape, so the
# arms are load-bearing here too: without the capability the arms
# contribute NOTHING (the legacy loop the differential audits is
# unchanged); with it, the arms are pure appends after the legacy block —
# never a reorder, a rename, or a legacy-event mutation.

_WF_ARMS = (
    "wf_join_rederive",
    "wf_outbox_drain",
    "wf_signal_sweep",
    # the child flows's child-join wake: the child flow's terminal is the join
    # hold's resolver (the CAS delivery + the resume + the expiry-as-value knock).
    # Pure append, same as the arms before it.
    "wf_child_join_wake",
    # The D2 soak's fixes: the hold-stamp reconcile (the SIGKILL-during-
    # hold wedge's fleet arm — the hold's state decides) and the outbox
    # TTL (delivered rows are narration, never forever). Pure appends,
    # same as the arms before them.
    "wf_hold_stamp_reconcile",
    # The #718 bounded recovery arms: the pending-intent drain (the §6
    # global selection over the durable intents) and the bounded
    # exact-marker sweep (the omitted terminal seat's completeness
    # authority). Pure appends, same as every arm before them — the
    # estate-wake arm they replace is deleted with the shape it served.
    "wf_emit_intent_drain",
    "wf_emit_marker_sweep",
    "wf_outbox_retention",
    "wf_loop_budget",
    "wf_phantom_reap",
    "wf_cancelled_claims",
    # Run-scoped strict exclusion's third leak-defense layer: a run that died
    # holding its run_reservations seats is reclaimed from a bounded window,
    # behind the same cooperative-cancel barrier the release doors obey. Pure
    # append, same as every arm before it.
    "wf_run_reservation_reclaim",
    "wf_nodeless_root_reap",
    "wf_progress_ring_prune",
    # the cross-run cache's step-cache expiry arm: pure append, same as every arm before.
    "wf_step_cache_retention",
)


def _is_wf_event(entry: Any) -> bool:
    return (
        isinstance(entry, tuple)
        and len(entry) > 1
        and isinstance(entry[1], str)
        and entry[1].startswith("wf_")
    )


def _until_wf_arms_sampled(legacy_calls: int) -> Callable[[list[Any]], bool]:
    """The legacy block's calls are in and EVERY arm in the tick table has
    sampled its duration (the tick reached the table's tail)."""
    return lambda events: (
        len(_calls(events)) >= legacy_calls
        and (
            len([e for e in events if e[0] == "metric_duration" and e[1].startswith("wf_")])
            >= len(_WF_ARMS)
        )
    )


async def test_audit_wf_arms_stay_off_without_the_capability_marker(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The admission gate: a backend implementing the LEGACY maintenance
    surface only (every differential double above is exactly that) runs
    no wf arm — the legacy loop's observable behavior is unchanged by the
    arms' registration."""
    events = await _run_one_tick(
        new_sweeps,
        monkeypatch,
        backend=ScriptedBackend(_success_scripts()),
        conn=_success_conn(),
        until=_after_calls(_all_success_calls()),
    )
    assert not [e for e in events if _is_wf_event(e)], (
        "the workflow arms ran on a backend that does not declare the "
        "workflow capability — the arms must be admitted through their own "
        "marker (the same hasattr seam the legacy sweeps use), never by "
        "borrowing another sweep's"
    )


async def test_audit_wf_arms_are_pure_appends_after_the_legacy_block(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """On a capability-declaring backend the arms run IN TABLE ORDER after
    the legacy block — and stripping the wf events yields the
    legacy-only stream byte-for-byte (composition, not mutation: the
    differential's legacy contract holds on the capable backend too)."""
    legacy_events = await _run_one_tick(
        new_sweeps,
        monkeypatch,
        backend=ScriptedBackend(_success_scripts()),
        conn=_success_conn(),
        until=_after_calls(_all_success_calls()),
    )
    capable_backend = ScriptedBackend(_success_scripts())
    capable_backend.workflow_sweeps_capable = True  # type: ignore[reportAttributeAccessIssue]  # Why: the capability probe is a plain hasattr — the double declares the marker the real backend's class carries.
    capable_events = await _run_one_tick(
        new_sweeps,
        monkeypatch,
        backend=capable_backend,
        conn=_success_conn(),
        until=_until_wf_arms_sampled(_all_success_calls()),
    )
    assert [e for e in capable_events if not _is_wf_event(e)] == legacy_events
    # The arms really ran, in table order, under the same sample
    # discipline as every legacy sweep (duration always; rows + success
    # when the call returned — 0 rows here, the double's world is empty).
    wf_names = [
        e[1] for e in capable_events if e[0] == "metric_duration" and e[1].startswith("wf_")
    ]
    assert wf_names == list(_WF_ARMS), wf_names
    for name in _WF_ARMS:
        assert ("metric_rows", name, 0) in capable_events
        assert ("success", name) in capable_events


async def test_run_reservation_reclaim_drains_bounded_batches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A reclaim backlog larger than one window drains within the tick, with
    each call bounded by the configured batch size and pool-checkout timeout."""
    import taskq.workflows._run_reservations as run_reservations

    calls: list[tuple[object, object]] = []
    results = deque([1, 0])

    async def scripted_reclaim(*_args: object, **kwargs: object) -> int:
        calls.append((kwargs.get("batch_size"), kwargs.get("acquire_timeout")))
        return results.popleft()

    monkeypatch.setattr(run_reservations, "reclaim_dead_run_slots", scripted_reclaim)
    capable_backend = ScriptedBackend(_success_scripts())
    capable_backend.workflow_sweeps_capable = True  # type: ignore[reportAttributeAccessIssue]  # Why: the production gate is a capability-attribute probe.
    await _run_one_tick(
        new_sweeps,
        monkeypatch,
        backend=capable_backend,
        conn=_success_conn(),
        until=lambda _events: len(calls) >= 2,
        EVENT_WRITER_BATCH_SIZE="3",
        DISPATCHER_COMMAND_TIMEOUT="2.5",
    )

    assert calls == [(3, 2.5), (3, 2.5)]


async def test_run_reservation_reclaim_timeout_has_no_false_row_sample(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The reclaim arm's failed batch emits duration and its loop-named timeout,
    never a zero-row/success sample for a statement that did not commit."""
    import taskq.workflows._run_reservations as run_reservations

    async def timed_out_reclaim(*_args: object, **_kwargs: object) -> int:
        raise TimeoutError("reclaim checkout timed out")

    monkeypatch.setattr(run_reservations, "reclaim_dead_run_slots", timed_out_reclaim)
    capable_backend = ScriptedBackend(_success_scripts())
    capable_backend.workflow_sweeps_capable = True  # type: ignore[reportAttributeAccessIssue]  # Why: the production gate is a capability-attribute probe.
    events = await _run_one_tick(
        new_sweeps,
        monkeypatch,
        backend=capable_backend,
        conn=_success_conn(),
        until=lambda entries: ("metric_duration", "wf_run_reservation_reclaim") in entries,
    )

    name = "wf_run_reservation_reclaim"
    assert ("metric_duration", name) in events
    assert ("timeout", name) in events
    assert not [entry for entry in events if entry[0] == "metric_rows" and entry[1] == name]
    assert ("success", name) not in events
    assert any(
        entry[0] == "warn" and entry[1] == "sweep-wf-run-reservation-reclaim-failed"
        for entry in events
    )


async def test_audit_the_hold_stamp_reconcile_drains_within_its_tick(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Issue #748: the fleet's dispatch fence never claims a stamped row, so
    the hold-stamp reconcile is the only repair for a dead stamp. A burst
    wider than one batch clears within the tick (the bounded drain), never
    one batch per ``sweep_interval``.

    The batch size at the wiring is pinned too: the arm passes
    ``settings.event_writer_batch_size`` (100 at the defaults) rather than
    ``sweep_hold_stamps``' own signature default (200), so the production
    per-tick ceiling is ``event_writer_batch_size * sweep_drain_batches`` =
    800 — the number both the arm's docstring and the runbook publish."""
    import taskq.workflows._sweep as wf_sweep

    script = deque([3, 0])
    seen: list[int] = []
    batch_sizes: list[object] = []

    async def scripted(*_args: object, **kwargs: object) -> int:
        rows = script.popleft() if script else 0
        seen.append(rows)
        batch_sizes.append(kwargs.get("batch_size"))
        return rows

    monkeypatch.setattr(wf_sweep, "sweep_hold_stamps", scripted)
    capable_backend = ScriptedBackend(_success_scripts())
    capable_backend.workflow_sweeps_capable = True  # type: ignore[reportAttributeAccessIssue]  # Why: the capability probe is a plain hasattr — the double declares the marker the real backend's class carries.
    events = await _run_one_tick(
        new_sweeps,
        monkeypatch,
        backend=capable_backend,
        conn=_success_conn(),
        until=_until_wf_arms_sampled(_all_success_calls()),
    )
    assert seen == [3, 0], (
        f"the reconcile ran {seen} in one tick: a non-empty batch must engage the "
        "in-tick drain until a pass clears nothing"
    )
    assert ("metric_rows", "wf_hold_stamp_reconcile", 3) in events
    assert set(batch_sizes) == {100}, (
        f"the reconcile's batches were {batch_sizes}, not the production "
        "event_writer_batch_size (100): an arm whose only repair path this is "
        "must run the knob production runs, not the function's own default"
    )


# ── The cadence gate: a period that names HOW OFTEN, not a row age ────────


def _wf_passes(events: list[Any]) -> int:
    """Leader passes observed in the stream. The ring-prune arm runs on every
    tick and its zero-batch script never engages a drain, so its duration
    sample is exactly one per pass — the pass marker the cadence pins count."""
    return sum(1 for e in events if e == ("metric_duration", "wf_progress_ring_prune"))


async def test_step_cache_retention_honors_its_sweep_period_as_a_cadence(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``workflow_step_cache_sweep_period`` is documented as how often the
    prune RUNS, but the loop read it only as a zero-means-off sentinel: the
    arm ran on every ``sweep_interval`` tick (30 s at the defaults) instead
    of hourly. The elapsed-time gate runs it on the first eligible tick, then
    skips until the period has passed — and a row-age retention window
    (``workflow_edge_retention_period``) is still read as a window, so its
    arm keeps its per-tick cadence instead of being throttled to the window's
    length (an hourly prune once a day)."""
    import taskq.workflows._sweep as wf_sweep

    events: list[Any] = []
    step_cache_runs: list[float] = []
    passes_at_run: list[int] = []
    edge_runs: list[float] = []

    async def _step_cache(*_args: object, **_kwargs: object) -> int:
        step_cache_runs.append(time.monotonic())
        passes_at_run.append(_wf_passes(events))
        return 0

    async def _edge(*_args: object, **_kwargs: object) -> int:
        edge_runs.append(time.monotonic())
        return 0

    monkeypatch.setattr(wf_sweep, "prune_expired_step_cache", _step_cache)
    monkeypatch.setattr(wf_sweep, "prune_wf_edge", _edge)
    monkeypatch.setattr(wf_sweep, "prune_wf_edge_rootless", _edge)
    capable_backend = ScriptedBackend(_success_scripts())
    capable_backend.workflow_sweeps_capable = True  # type: ignore[reportAttributeAccessIssue]  # Why: the capability probe is a plain hasattr — the double declares the marker the real backend's class carries.
    events, shutdown, task = _start_sweep_loop(
        new_sweeps,
        monkeypatch,
        backend=capable_backend,
        conn=_success_conn(),
        sweep_interval="0.02",
        events=events,
        WORKFLOW_STEP_CACHE_SWEEP_PERIOD="1.0",
        WORKFLOW_EDGE_RETENTION_PERIOD="3600",
    )
    try:
        await wait_for_condition(
            lambda: bool(step_cache_runs),
            description="the step-cache arm's first run (the first eligible pass)",
        )
        await wait_for_condition(
            lambda: _wf_passes(events) >= 6,
            description="six leader passes",
        )
        assert passes_at_run[0] == 1, (
            f"the arm first ran on pass {passes_at_run[0]} — a fresh leader owes its "
            "first eligible pass, never a period of waiting on a predecessor's clock"
        )
        assert len(step_cache_runs) == 1, (
            f"the arm ran {len(step_cache_runs)} times inside its "
            "workflow_step_cache_sweep_period — it is riding the sweep_interval "
            "tick, not the period"
        )
        assert len(edge_runs) >= 5, (
            f"the flow-history retention arm ran {len(edge_runs)} times across six "
            "passes — a row-age window was misread as an execution cadence"
        )
        await wait_for_condition(
            lambda: len(step_cache_runs) >= 2,
            description="the arm's second run once its period has passed",
            timeout=10.0,
        )
        assert step_cache_runs[1] - step_cache_runs[0] >= 1.0, (
            f"the arm's second run came {step_cache_runs[1] - step_cache_runs[0]:.2f}s "
            "after the first — the period is a cadence, not a per-tick pass"
        )
    finally:
        await _stop_sweep_loop(shutdown, task)


async def test_step_cache_retention_stays_off_at_a_zero_period(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``timedelta(0)`` disables the arm outright: four leader passes run
    whose cadence gate admits nothing, and the prune is never called (the
    deletion-sweep family's zero-means-off sentinel)."""
    import taskq.workflows._sweep as wf_sweep

    step_cache_runs: list[int] = []

    async def _step_cache(*_args: object, **_kwargs: object) -> int:
        step_cache_runs.append(1)
        return 0

    monkeypatch.setattr(wf_sweep, "prune_expired_step_cache", _step_cache)
    capable_backend = ScriptedBackend(_success_scripts())
    capable_backend.workflow_sweeps_capable = True  # type: ignore[reportAttributeAccessIssue]  # Why: the capability probe is a plain hasattr — the double declares the marker the real backend's class carries.
    events, shutdown, task = _start_sweep_loop(
        new_sweeps,
        monkeypatch,
        backend=capable_backend,
        conn=_success_conn(),
        sweep_interval="0.02",
        WORKFLOW_STEP_CACHE_SWEEP_PERIOD="0",
    )
    try:
        await wait_for_condition(
            lambda: _wf_passes(events) >= 4,
            description="four leader passes with the arm disabled",
        )
        assert step_cache_runs == [], (
            "the arm ran with workflow_step_cache_sweep_period = 0 — the "
            "zero-means-off sentinel is broken"
        )
    finally:
        await _stop_sweep_loop(shutdown, task)


async def test_step_cache_retention_runs_on_the_first_tick_of_a_regained_leadership_term(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A demote/re-elect cycle starts a fresh cadence term in the SAME loop task.

    The first leadership term runs once and then honors its long period. After
    an observed non-leader pass, the next leader pass owes the prune again rather
    than inheriting the predecessor term's monotonic stamp.
    """
    import taskq.workflows._sweep as wf_sweep

    leadership = [True]
    leading_reads: list[bool] = []
    step_cache_runs: list[int] = []
    outer_sleeps: list[float] = []

    def _leading(_deps: WorkerDeps) -> bool:
        leading_reads.append(leadership[0])
        return leadership[0]

    async def _step_cache(*_args: object, **_kwargs: object) -> int:
        step_cache_runs.append(1)
        return 0

    real_sleep_interruptible = new_sweeps._sleep_interruptible  # pyright: ignore[reportPrivateUsage]  # Why: the loop's one sleep per outer pass is the clock boundary that distinguishes it from drain-internal leading() reads.

    async def _record_outer_sleep(shutdown: asyncio.Event, interval: float) -> None:
        outer_sleeps.append(interval)
        await real_sleep_interruptible(shutdown, interval)

    monkeypatch.setattr(WorkerDeps, "leading", _leading)
    monkeypatch.setattr(new_sweeps, "_sleep_interruptible", _record_outer_sleep)
    monkeypatch.setattr(wf_sweep, "prune_expired_step_cache", _step_cache)
    capable_backend = ScriptedBackend(_success_scripts())
    capable_backend.workflow_sweeps_capable = True  # type: ignore[reportAttributeAccessIssue]  # Why: the capability probe is a plain hasattr — the double declares the marker the real backend's class carries.
    events, shutdown, task = _start_sweep_loop(
        new_sweeps,
        monkeypatch,
        backend=capable_backend,
        conn=_success_conn(),
        sweep_interval="0.02",
        WORKFLOW_STEP_CACHE_SWEEP_PERIOD="3600",
    )
    try:
        await wait_for_condition(
            lambda: bool(step_cache_runs) and _wf_passes(events) >= 3,
            description="the first term's run and two gated leader passes",
        )
        passes_before_demotion = _wf_passes(events)
        sleeps_before_demotion = len(outer_sleeps)
        leadership[0] = False
        await wait_for_condition(
            lambda: len(outer_sleeps) >= sleeps_before_demotion + 2 and not leading_reads[-1],
            description="the sweep loop's completed non-leader outer pass",
        )
        assert len(step_cache_runs) == 1, "a non-leader pass ran the leader-gated prune"
        leadership[0] = True
        await wait_for_condition(
            lambda: _wf_passes(events) >= passes_before_demotion + 2,
            description="two leader passes after re-election",
        )
        assert len(step_cache_runs) == 2, (
            "the regained leader inherited the prior term's cadence stamp and skipped "
            "the first eligible pass of its new leadership term"
        )
    finally:
        await _stop_sweep_loop(shutdown, task)


async def test_step_cache_retention_detects_a_new_term_without_an_observed_follower_pass(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A demote/re-elect between leader reads still starts a fresh cadence term.

    The loop can be asleep or inside another arm while the election machinery
    drops and regains leadership. No follower pass is observable in that
    interleaving; the election timestamp, which renewals preserve, distinguishes
    the new term without re-arming the prune on every renewal.
    """
    import taskq.workflows._sweep as wf_sweep

    step_cache_runs: list[int] = []
    deps_seen: list[WorkerDeps] = []
    leading_verdicts: list[bool] = []
    initial_term = LeaderTerm(
        elected_at=datetime(2025, 1, 1, tzinfo=UTC),
        trusted_until=float("inf"),
    )
    real_leading = WorkerDeps.leading

    def _leading(deps: WorkerDeps) -> bool:
        if not deps_seen:
            deps.lead(initial_term)
            deps_seen.append(deps)
        verdict = real_leading(deps)
        leading_verdicts.append(verdict)
        return verdict

    async def _step_cache(*_args: object, **_kwargs: object) -> int:
        step_cache_runs.append(1)
        return 0

    monkeypatch.setattr(WorkerDeps, "leading", _leading)
    monkeypatch.setattr(wf_sweep, "prune_expired_step_cache", _step_cache)
    capable_backend = ScriptedBackend(_success_scripts())
    capable_backend.workflow_sweeps_capable = True  # type: ignore[reportAttributeAccessIssue]  # Why: the capability probe is a plain hasattr — the double declares the marker the real backend's class carries.
    events, shutdown, task = _start_sweep_loop(
        new_sweeps,
        monkeypatch,
        backend=capable_backend,
        conn=_success_conn(),
        sweep_interval="0.02",
        WORKFLOW_STEP_CACHE_SWEEP_PERIOD="3600",
    )
    try:
        await wait_for_condition(
            lambda: bool(step_cache_runs) and _wf_passes(events) >= 3,
            description="the initial term's run and two gated leader passes",
        )
        # A renewal replaces the term object but preserves its election fence;
        # it must not be mistaken for a fresh leadership term.
        deps_seen[0].lead(
            LeaderTerm(
                elected_at=initial_term.elected_at,
                trusted_until=float("inf"),
            )
        )
        passes_before_reelection = _wf_passes(events)
        await wait_for_condition(
            lambda: _wf_passes(events) >= passes_before_reelection + 2,
            description="two leader passes after a renewal",
        )
        assert len(step_cache_runs) == 1, "a lease renewal re-armed the hourly prune"
        passes_before_reelection = _wf_passes(events)

        # No await between the transitions: the sweep loop cannot observe a
        # follower pass, exactly the election-between-reads boundary.
        deps_seen[0].stop_leading()
        deps_seen[0].lead(
            LeaderTerm(
                elected_at=datetime(2025, 1, 1, 0, 0, 1, tzinfo=UTC),
                trusted_until=float("inf"),
            )
        )

        await wait_for_condition(
            lambda: _wf_passes(events) >= passes_before_reelection + 2,
            description="two leader passes in the regained term",
        )
        assert all(leading_verdicts), "the probe accidentally observed a follower pass"
        assert len(step_cache_runs) == 2, (
            "the new leadership term inherited the old term's cadence stamp because "
            "no follower pass happened to be observed"
        )
    finally:
        await _stop_sweep_loop(shutdown, task)
