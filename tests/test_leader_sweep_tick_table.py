"""``_sweep_loop``'s tick table: row order, gates, and per-row tolerance.

The maintenance tick is one table of ``_SweepSpec`` rows run by one runner.
These tests drive the production table through its real construction point and
observe the runner: each row's awaited ``call`` is doubled (or sibling rows
gated off) at that seam, so the order, the per-row tolerance fields, the
hasattr and period gates, and the sample discipline under test are the shipped
ones. No test here matches SQL text.

The rest of the loop's behaviour — the NotImplementedError paths, the
unexpected-error backstop, the PG-only block, and the sampler, archive, and
cron loops — stays in ``test_leader_sweeps_coverage.py``.
"""

import asyncio
import time
from collections import deque
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping, Sequence
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any, cast

import asyncpg
import pytest

from taskq._ids import new_uuid
from taskq.backend.postgres import PostgresBackend
from taskq.connections import CheckoutPool
from taskq.testing.assertions import wait_for_condition
from taskq.testing.clock import FakeClock
from taskq.worker import _leader_sweeps
from taskq.worker._leader_shared import SweepContext
from taskq.worker.deps import LeaderTerm, WorkerDeps
from taskq.workflows._effects import deliver_settled_terminal_intents, settle_terminal_hooks
from taskq.workflows._emit import (
    drain_pending_emit_intents,
    sweep_emit_markers,
    wake_emit_backpressure,
)
from taskq.workflows._run_reservations import reclaim_dead_run_slots
from taskq.workflows._sweep import (
    drain_outbox,
    prune_delivered_outbox,
    prune_expired_step_cache,
    prune_wf_edge,
    prune_wf_edge_rootless,
    prune_wf_join_fire,
    prune_wf_join_fire_rootless,
    prune_wf_node_progress,
    prune_wf_node_progress_rootless,
    prune_wf_signals,
    prune_wf_signals_rootless,
    prune_wf_step_ledger,
    prune_wf_step_ledger_rootless,
    reap_nodeless_roots,
    reap_phantom_ledger,
    reclaim_cancelled_claims,
    sweep_hold_stamps,
    sweep_join_rederive,
    sweep_loop_budget,
    sweep_progress_ring_prune,
)
from taskq.workflows.api._hitl import sweep_child_joins, sweep_due_timers, sweep_expired_signals
from taskq.workflows.engine import render_workflow_sql
from tests._leader_sweep_fixtures import (
    FakeConn,
    FakePool,
    _make_deps,
    _mem_backend,
    _stop_loop,
    _WorkflowCapableBackend,
)
from tests._ns_patch import module_ns_proxy

#: The legacy (non-workflow) rows, in execution order.
_LEGACY_SWEEPS: tuple[str, ...] = (
    "expired_locks",
    "deadline_exceeded",
    "leaked_slots",
    "expired_results",
    "job_events_retention",
    "keyed_row_reclaim",
    "dlq_prune",
    "stale_workers",
    "stale_batches",
)

#: The rows whose non-empty batch re-invokes them within the same tick.
_DRAINED_SWEEPS = frozenset(
    {
        "expired_locks",
        "deadline_exceeded",
        "leaked_slots",
        "expired_results",
        "dlq_prune",
        "stale_workers",
        "stale_batches",
    }
)

#: The flow-history retention arms the runner gates on a non-zero period
#: (a `timedelta(0)` default means off). Together with
#: `_WORKFLOW_SWEEP_ARMS` they are the full workflow row set the tick
#: table can carry.
_FLOW_HISTORY_RETENTION_ARMS: tuple[str, ...] = (
    "wf_edge_retention",
    "wf_join_fire_retention",
    "wf_step_ledger_retention",
    "wf_signals_retention",
    "wf_node_progress_retention",
)

#: The workflow rows admitted at the default settings, in table order. The
#: five flow-history retention arms named above default to a
#: `timedelta(0)` period, so the runner's zero-means-off gate skips them.
#: Keep this list in the production table's execution order.
_WORKFLOW_SWEEP_ARMS: tuple[str, ...] = (
    "wf_join_rederive",
    "wf_terminal_hook_settle",
    "wf_outbox_drain",
    "wf_signal_sweep",
    "wf_child_join_wake",
    "wf_hold_stamp_reconcile",
    "wf_emit_intent_drain",
    "wf_emit_marker_sweep",
    "wf_outbox_retention",
    "wf_loop_budget",
    "wf_phantom_reap",
    "wf_cancelled_claims",
    "wf_run_reservation_reclaim",
    "wf_nodeless_root_reap",
    "wf_progress_ring_prune",
    "wf_step_cache_retention",
)

#: Each row's transient-failure warning event (what an operator alerts on).
_FAULT_WARN_EVENTS: Mapping[str, str] = {
    "expired_locks": "sweep-expired-locks-failed",
    "deadline_exceeded": "sweep-deadline-exceeded-failed",
    "leaked_slots": "sweep-leaked-slots-failed",
    "expired_results": "sweep-expired-results-failed",
    "job_events_retention": "sweep-job-events-retention-failed",
    "keyed_row_reclaim": "sweep-keyed-row-reclaim-failed",
    "dlq_prune": "sweep-dlq-prune-failed",
    "stale_workers": "cleanup-stale-workers-failed",
    "stale_batches": "stale-batches-sweep-failed",
}

#: The structured kind beside each warning event.
_FAULT_WARN_KINDS: Mapping[str, str] = {
    "expired_locks": "sweep_expired_locks_failed",
    "deadline_exceeded": "sweep_deadline_exceeded_failed",
    "leaked_slots": "sweep_leaked_slots_failed",
    "expired_results": "sweep_expired_results_failed",
    "job_events_retention": "sweep_job_events_retention_failed",
    "keyed_row_reclaim": "sweep_keyed_row_reclaim_failed",
    "dlq_prune": "sweep_dlq_prune_failed",
    "stale_workers": "cleanup_stale_workers_failed",
    "stale_batches": "batch",
}

#: The two rows whose absence a backend signals with NotImplementedError.
_UNIMPLEMENTED_EVENTS: Mapping[str, str] = {
    "expired_locks": "sweep_expired_locks_unimplemented",
    "deadline_exceeded": "sweep_deadline_exceeded_unimplemented",
}
_UNIMPLEMENTED_KINDS: Mapping[str, str] = {
    "expired_locks": "sweep_expired_locks_backend_unimplemented",
    "deadline_exceeded": "sweep_deadline_exceeded_backend_unimplemented",
}

#: Each row's success-path debug line (the schema an operator reads at 3am).
#: ``stale_batches`` has none: its success-path record is the completion info
#: line instead (pinned beside the tick order).
_TICK_EVENTS: Mapping[str, str] = {
    "expired_locks": "sweep_expired_locks_tick",
    "deadline_exceeded": "sweep_deadline_exceeded_tick",
    "leaked_slots": "sweep_leaked_slots_tick",
    "expired_results": "sweep_expired_results_tick",
    "job_events_retention": "job_events_retention_tick",
    "keyed_row_reclaim": "keyed_row_reclaim_tick",
    "dlq_prune": "dlq_prune_tick",
    "stale_workers": "cleanup_stale_workers_tick",
}


class _GatedBackend:
    """Declares exactly the capability attributes the legacy rows' hasattr
    gates probe. Every row's call is doubled in the table tests, so reaching
    one of these methods means a gate admitted a row it should not have."""

    async def sweep_leaked_reservation_slots(self, *args: object, **kwargs: object) -> int:
        raise AssertionError("the sweep's call is doubled in this test")

    async def sweep_expired_events(self, *args: object, **kwargs: object) -> int:
        raise AssertionError("the sweep's call is doubled in this test")

    async def sweep_idle_keyed_rows(self, *args: object, **kwargs: object) -> int:
        raise AssertionError("the sweep's call is doubled in this test")


class _WorkflowCapableGatedBackend(_GatedBackend):
    """The same double declaring the workflow rows' own admission marker."""

    workflow_sweeps_capable = True


def _record_sweep_stream(monkeypatch: pytest.MonkeyPatch) -> list[tuple[object, ...]]:
    """Record the sweep runner's observable events.

    The stream carries each row call, its duration/rows metric samples, its
    success/timeout stamps, and the one-shot error events — the sample
    discipline and fault handling a test reads, without any connection or
    SQL in the way.
    """
    events: list[tuple[object, ...]] = []
    monkeypatch.setattr(
        _leader_sweeps,
        "_metric_duration",
        lambda name, _start: events.append(("metric_duration", name)),
    )
    monkeypatch.setattr(
        _leader_sweeps,
        "_metric_rows",
        lambda name, count: events.append(("metric_rows", name, count)),
    )
    monkeypatch.setattr(
        _leader_sweeps,
        "record_sweep_success",
        lambda name, **_kwargs: events.append(("success", name)),
    )
    monkeypatch.setattr(
        _leader_sweeps,
        "record_sweep_timeout",
        lambda name: events.append(("timeout", name)),
    )
    monkeypatch.setattr(
        _leader_sweeps,
        "_err",
        lambda event, kind, _worker, _exc: events.append(("err", event, kind)),
    )
    return events


def _calls(events: list[tuple[object, ...]]) -> list[str]:
    return [str(event[1]) for event in events if event[0] == "call"]


def _scripted_specs(
    monkeypatch: pytest.MonkeyPatch,
    scripts: Mapping[str, Sequence[int | BaseException]],
    events: list[tuple[object, ...]],
) -> list[str]:
    """Double every sweep row's awaited call, keeping the row's own contract.

    The production table is built as usual (order, hasattr gates, period
    gates, tolerance fields, drain discipline); only the callable that
    performs a row's work is replaced by a scripted stub, so a test drives a
    chosen fault or row count per sweep and observes the runner's response.
    Each script is consumed per call and repeats its last entry. Returns the
    list the table's construction order is recorded into (populated when the
    loop starts, before its first tick).
    """
    real_spec = _leader_sweeps._SweepSpec  # pyright: ignore[reportPrivateUsage]  # Why: the production table's row type is module-private; this test observes its construction.
    table_order: list[str] = []

    def _scripted(*args: object, **kwargs: object) -> Any:
        spec: Any = real_spec(*args, **kwargs)  # pyright: ignore[reportCallIssue]  # Why: forwards the production dataclass's own signature unchanged.
        table_order.append(spec.name)
        script = deque[int | BaseException](scripts.get(spec.name, (0,)))

        async def call() -> int:
            events.append(("call", spec.name))
            item = script[0] if len(script) == 1 else script.popleft()
            if isinstance(item, BaseException):
                raise item
            return item

        return replace(spec, call=call)

    monkeypatch.setattr(_leader_sweeps, "_SweepSpec", _scripted)
    return table_order


def _isolate_specs(monkeypatch: pytest.MonkeyPatch, *names: str) -> None:
    """Gate every sweep row except *names* off, so a loop test drives exactly
    those rows through their real call closures."""
    real_spec = _leader_sweeps._SweepSpec  # pyright: ignore[reportPrivateUsage]  # Why: the production table's row type is module-private.

    def _isolated(*args: object, **kwargs: object) -> Any:
        spec: Any = real_spec(*args, **kwargs)  # pyright: ignore[reportCallIssue]  # Why: forwards the production dataclass's own signature unchanged.
        if spec.name not in names:
            return replace(spec, gated_on=("_not_the_swept_arm",))
        return spec

    monkeypatch.setattr(_leader_sweeps, "_SweepSpec", _isolated)


def _sweep_context(deps: WorkerDeps, backend: object) -> SweepContext:
    return SweepContext(
        deps=deps,
        backend=backend,  # type: ignore[arg-type]  # Why: the doubles declare only the capability attributes the gates probe.
        clock=FakeClock(datetime(2025, 1, 1, tzinfo=UTC)),
        worker_id=new_uuid(),
    )


def _leader_passes(events: list[tuple[object, ...]]) -> int:
    """Leader passes observed in the stream.

    The ring-prune row runs on every pass and its zero-row stub never engages
    a drain, so its duration sample is exactly one per pass — the pass marker
    the cadence pins count.
    """
    return sum(1 for event in events if event == ("metric_duration", "wf_progress_ring_prune"))


def _expected_legacy_calls() -> list[str]:
    """The legacy tick's call sequence when every row reports one batch."""
    return [name for name in _LEGACY_SWEEPS for _ in range(2 if name in _DRAINED_SWEEPS else 1)]


async def test_sweep_loop_runs_the_legacy_tick_table_in_order(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The legacy rows run in table order, each drain row re-invoked once.

    A non-empty batch re-invokes a drain row within the tick (until an empty
    batch), so the observed sequence is the table order with each drain row
    repeated — the order the hand-unrolled blocks ran, which a row reorder
    would silently change. Every row also samples duration AND (because its
    call returned) rows + success.
    """
    events = _record_sweep_stream(monkeypatch)
    _scripted_specs(monkeypatch, dict.fromkeys(_LEGACY_SWEEPS, (7, 0)), events)
    deps = _make_deps(is_leader=True, sweep_interval=60.0)
    ctx = _sweep_context(deps, _GatedBackend())
    shutdown = asyncio.Event()
    expected = _expected_legacy_calls()
    import structlog.testing

    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(_leader_sweeps._sweep_loop(ctx, shutdown))
        try:
            await wait_for_condition(
                lambda: len(_calls(events)) >= len(expected),
                description="the legacy tick table must run every row",
            )
        finally:
            await _stop_loop(task, shutdown, delay=0.0)

    assert _calls(events) == expected
    for name in _LEGACY_SWEEPS:
        call_count = 2 if name in _DRAINED_SWEEPS else 1
        assert events.count(("metric_duration", name)) == call_count
        # stale_batches drains inside its try, so its drain's zero-row
        # sample precedes the initial batch's finally sample.
        if name == "stale_batches":
            row_counts = (0, 7)
        elif name in _DRAINED_SWEEPS:
            row_counts = (7, 0)
        else:
            row_counts = (7,)
        assert [event for event in events if event[:2] == ("metric_rows", name)] == [
            ("metric_rows", name, rows) for rows in row_counts
        ]
        assert events.count(("success", name)) == call_count
    # The one row carrying an `on_rows` callback logs its completion — the
    # operator's evidence that lost batch completions were recovered.
    assert any(
        entry.get("event") == "stale-batches-completed"
        and entry.get("kind") == "batch"
        and entry.get("count") == 7
        for entry in captured
    )
    # Every row's success path publishes its own debug line with its own kind
    # (the deadline row predates the shared shape and spells its kind out).
    logged = {entry.get("event"): entry for entry in captured}
    for name, event in _TICK_EVENTS.items():
        assert event in logged, f"{name}'s success path must publish its {event!r} line"
        expected_kind = "deadline_exceeded_sweep" if name == "deadline_exceeded" else event
        assert logged[event].get("kind") == expected_kind
        count_field = "count" if name == "deadline_exceeded" else "rows_affected"
        assert logged[event].get(count_field) == 7


async def test_sweep_loop_appends_the_workflow_arms_after_the_legacy_block(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With the capability marker the workflow rows run after the legacy block.

    They are pure appends: the legacy sequence is unchanged, every workflow
    row follows it in table order, and each samples the same discipline
    (duration always; rows + success when the call returned).
    """
    events = _record_sweep_stream(monkeypatch)
    table_order = _scripted_specs(monkeypatch, dict.fromkeys(_LEGACY_SWEEPS, (7, 0)), events)
    deps = _make_deps(is_leader=True, sweep_interval=60.0)
    ctx = _sweep_context(deps, _WorkflowCapableGatedBackend())
    shutdown = asyncio.Event()
    legacy_calls = _expected_legacy_calls()
    total = len(legacy_calls) + len(_WORKFLOW_SWEEP_ARMS)
    task = asyncio.create_task(_leader_sweeps._sweep_loop(ctx, shutdown))
    try:
        await wait_for_condition(
            lambda: len(_calls(events)) >= total,
            description="the workflow rows must run after the legacy block",
        )
    finally:
        await _stop_loop(task, shutdown, delay=0.0)

    # The table itself is the legacy block followed by nothing but workflow
    # rows — the arms are appended entries, never interleaved.
    assert table_order[: len(_LEGACY_SWEEPS)] == list(_LEGACY_SWEEPS)
    assert all(name.startswith("wf_") for name in table_order[len(_LEGACY_SWEEPS) :])
    calls = _calls(events)
    assert calls[: len(legacy_calls)] == legacy_calls
    assert calls[len(legacy_calls) :] == list(_WORKFLOW_SWEEP_ARMS), (
        "the workflow rows must follow the legacy block in table order with no "
        "duplicates; got "
        f"{calls[len(legacy_calls) :]}"
    )
    for name in _WORKFLOW_SWEEP_ARMS:
        assert events.count(("metric_duration", name)) == 1
        assert events.count(("metric_rows", name, 0)) == 1
        assert events.count(("success", name)) == 1


async def test_sweep_loop_keeps_the_workflow_arms_off_without_the_capability_marker(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A backend without the workflow marker runs no workflow row.

    The rows are admitted through their own capability attribute — the same
    hasattr seam the legacy rows use — so a legacy-only backend's observable
    tick is exactly the legacy table, unchanged by the arms' registration.
    """
    events = _record_sweep_stream(monkeypatch)
    _scripted_specs(monkeypatch, dict.fromkeys(_LEGACY_SWEEPS, (0,)), events)
    deps = _make_deps(is_leader=True, sweep_interval=60.0)
    ctx = _sweep_context(deps, _GatedBackend())
    shutdown = asyncio.Event()
    task = asyncio.create_task(_leader_sweeps._sweep_loop(ctx, shutdown))
    try:
        await wait_for_condition(
            lambda: len(_calls(events)) >= len(_LEGACY_SWEEPS),
            description="the legacy tick table must run every row",
        )
    finally:
        await _stop_loop(task, shutdown, delay=0.0)

    assert [name for name in _calls(events) if name.startswith("wf_")] == []
    assert ("metric_duration", "wf_join_rederive") not in events


async def test_sweep_loop_keeps_the_pg_only_rows_off_an_in_memory_backend(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The hasattr gate keeps the PG-only rows off an in-memory backend.

    ``InMemoryBackend`` implements the two base sweeps and the dead-letter
    prune (the episodes are in-process state there too); the remaining
    maintenance rows must be skipped rather than attempted (an attempt would
    raise into the unexpected-error backstop and kill the loop).
    """
    events = _record_sweep_stream(monkeypatch)
    deps = _make_deps(is_leader=True, sweep_interval=60.0)
    ctx = _sweep_context(deps, _mem_backend())
    shutdown = asyncio.Event()
    task = asyncio.create_task(_leader_sweeps._sweep_loop(ctx, shutdown))
    try:
        await wait_for_condition(
            lambda: len([e for e in events if e[0] == "metric_duration"]) >= 3,
            description="the backend-implemented sweeps must run against the in-memory backend",
        )
    finally:
        await _stop_loop(task, shutdown, delay=0.0)

    assert [e[1] for e in events if e[0] == "metric_duration"] == [
        "expired_locks",
        "deadline_exceeded",
        "dlq_prune",
    ]


async def test_sweep_loop_admits_each_row_from_the_real_backends_own_markers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The capability gates read the shipped backend classes, not a stand-in.

    Every other test here declares the markers on a double, so a marker that
    vanishes from ``PostgresBackend`` (or appears on ``InMemoryBackend``)
    silently moves a whole arm: ``_sweep_loop``'s ``hasattr`` gate skips the
    row with no log, no metric, and no failure. Driving the production table
    against both real classes makes each backend's own declarations the
    assertion - the real Postgres backend admits every gated maintenance arm,
    and the in-memory backend admits none of them.
    """
    deps = _make_deps(is_leader=True, sweep_interval=60.0)
    # The five flow-history arms default to a zero period (off); enable them
    # so the only admission decision left is the capability gate under test.
    for period_setting in (
        "workflow_edge_retention_period",
        "workflow_join_fire_retention_period",
        "workflow_step_ledger_retention_period",
        "workflow_signals_retention_period",
        "workflow_node_progress_retention_period",
    ):
        setattr(deps.settings, period_setting, timedelta(days=1))

    postgres_events = _record_sweep_stream(monkeypatch)
    _scripted_specs(monkeypatch, dict.fromkeys(_LEGACY_SWEEPS, (0,)), postgres_events)
    postgres_backend = PostgresBackend(
        deps, FakeClock(datetime(2025, 1, 1, tzinfo=UTC)), timedelta(0), timedelta(0)
    )
    expected = [*_LEGACY_SWEEPS, *_WORKFLOW_SWEEP_ARMS, *_FLOW_HISTORY_RETENTION_ARMS]
    # The loop's own sleep is the deterministic end-of-tick marker: waiting for
    # it means a missing arm is caught by the equality assertion below with its
    # diagnosis, not by a condition timeout.
    outer_sleeps: list[float] = []
    real_sleep_interruptible = _leader_sweeps._sleep_interruptible  # pyright: ignore[reportPrivateUsage]  # Why: the loop's one sleep per outer pass is the boundary that distinguishes a finished tick from a partial one.

    async def _record_outer_sleep(stop: asyncio.Event, interval: float) -> None:
        outer_sleeps.append(interval)
        await real_sleep_interruptible(stop, interval)

    monkeypatch.setattr(_leader_sweeps, "_sleep_interruptible", _record_outer_sleep)
    shutdown = asyncio.Event()
    task = asyncio.create_task(
        _leader_sweeps._sweep_loop(_sweep_context(deps, postgres_backend), shutdown)
    )
    try:
        await wait_for_condition(
            lambda: bool(outer_sleeps),
            description="the Postgres backend's sweep tick must complete",
        )
    finally:
        await _stop_loop(task, shutdown, delay=0.0)

    assert _calls(postgres_events) == expected, (
        "PostgresBackend no longer satisfies a capability marker the sweep table "
        "gates on: the rows missing above are skipped silently by the hasattr gate "
        f"(no log, no metric, no failure); observed {_calls(postgres_events)}"
    )

    in_memory_events = _record_sweep_stream(monkeypatch)
    _scripted_specs(monkeypatch, dict.fromkeys(_LEGACY_SWEEPS, (0,)), in_memory_events)
    shutdown = asyncio.Event()
    task = asyncio.create_task(
        _leader_sweeps._sweep_loop(_sweep_context(deps, _mem_backend()), shutdown)
    )
    try:
        await wait_for_condition(
            lambda: len(outer_sleeps) >= 2,
            description="the in-memory backend's sweep tick must complete",
        )
    finally:
        await _stop_loop(task, shutdown, delay=0.0)

    assert _calls(in_memory_events) == ["expired_locks", "deadline_exceeded", "dlq_prune"], (
        "InMemoryBackend now carries a capability marker the sweep table gates on, "
        "so those maintenance arms would run against the in-memory twin; "
        f"observed {_calls(in_memory_events)}"
    )


async def test_sweep_loop_zero_period_disables_the_period_gated_rows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``timedelta(0)`` turns a period-gated row off outright.

    The retention rows' setting is a window whose zero means "disabled" (a
    brand-new deletion loop's safe misconfiguration): the row is skipped by
    the runner's period gate, so it runs no call and samples no metric.
    """
    events = _record_sweep_stream(monkeypatch)
    _scripted_specs(monkeypatch, dict.fromkeys(_LEGACY_SWEEPS, (0,)), events)
    deps = _make_deps(is_leader=True, sweep_interval=60.0)
    deps.settings.event_retention_period = timedelta(0)
    deps.settings.keyed_row_reclaim_period = timedelta(0)
    deps.settings.dlq_closed_retention_period = timedelta(0)
    ctx = _sweep_context(deps, _GatedBackend())
    shutdown = asyncio.Event()
    enabled = [
        name
        for name in _LEGACY_SWEEPS
        if name not in {"job_events_retention", "keyed_row_reclaim", "dlq_prune"}
    ]
    task = asyncio.create_task(_leader_sweeps._sweep_loop(ctx, shutdown))
    try:
        await wait_for_condition(
            lambda: len(_calls(events)) >= len(enabled),
            description="the untimed tick table must run its remaining rows",
        )
    finally:
        await _stop_loop(task, shutdown, delay=0.0)

    assert _calls(events) == enabled
    assert ("metric_duration", "job_events_retention") not in events
    assert ("metric_duration", "keyed_row_reclaim") not in events
    assert ("metric_duration", "dlq_prune") not in events


@pytest.mark.parametrize(
    ("faulted", "exc", "tolerated"),
    [
        # The deadline family: a timeout stamp + warn, the tick continues.
        ("expired_locks", TimeoutError(), True),
        ("deadline_exceeded", asyncpg.QueryCanceledError("q"), True),
        ("leaked_slots", TimeoutError(), True),
        ("expired_results", asyncpg.QueryCanceledError("q"), True),
        ("job_events_retention", TimeoutError(), True),
        ("keyed_row_reclaim", asyncpg.QueryCanceledError("q"), True),
        ("stale_workers", asyncpg.DeadlockDetectedError("d"), True),
        ("stale_batches", asyncpg.DeadlockDetectedError("d"), True),
        # The pre-migration tolerance is per-row: only the rows that declare
        # an extra exception tolerate it ...
        ("keyed_row_reclaim", asyncpg.exceptions.UndefinedColumnError("col"), True),
        ("stale_batches", asyncpg.exceptions.UndefinedTableError("tbl"), True),
        # ... and it does not leak into a sibling: these escape into the
        # unexpected-error backstop, aborting the tick.
        ("expired_locks", asyncpg.exceptions.UndefinedColumnError("col"), False),
        ("leaked_slots", asyncpg.exceptions.UndefinedTableError("tbl"), False),
        ("expired_results", asyncpg.exceptions.UndefinedColumnError("col"), False),
        ("job_events_retention", asyncpg.exceptions.UndefinedTableError("tbl"), False),
        ("stale_workers", asyncpg.exceptions.UndefinedColumnError("col"), False),
        # NotImplementedError is the one-shot warn for the two base rows only.
        ("expired_locks", NotImplementedError("ni"), True),
        ("deadline_exceeded", NotImplementedError("ni"), True),
        ("leaked_slots", NotImplementedError("ni"), False),
        # A raw bug is never tolerated, by any row.
        ("expired_results", ValueError("bug"), False),
        ("stale_batches", ValueError("bug"), False),
    ],
)
async def test_sweep_loop_tolerates_or_fails_each_rows_fault_as_declared(
    monkeypatch: pytest.MonkeyPatch,
    faulted: str,
    exc: BaseException,
    tolerated: bool,
) -> None:
    """Each row's fault handling is its own, not one generic catch.

    A tolerated fault is warned (with the row's own event), stamped as a
    timeout when it is the deadline family, and the tick carries on; a fault
    outside the row's tolerance reaches the unexpected-error backstop and
    aborts the tick. Either way the failed call records duration only — never
    a rows sample or success stamp for work that did not complete.
    """
    import structlog.testing

    from taskq.worker import _transient as transient_mod

    events = _record_sweep_stream(monkeypatch)
    scripts: dict[str, Sequence[int | BaseException]] = dict.fromkeys(_LEGACY_SWEEPS, (0,))
    scripts[faulted] = (exc,)
    _scripted_specs(monkeypatch, scripts, events)
    if not tolerated:
        # One strike: the guard's fatal arm is the first unexpected fault, so
        # the aborting tick is the only tick this case needs.
        monkeypatch.setattr(transient_mod, "DEFAULT_MAX_CONSECUTIVE_UNEXPECTED", 1)
    deps = _make_deps(is_leader=True, sweep_interval=60.0)
    ctx = _sweep_context(deps, _GatedBackend())
    shutdown = asyncio.Event()
    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(_leader_sweeps._sweep_loop(ctx, shutdown))
        try:
            if tolerated:
                await wait_for_condition(
                    lambda: len(_calls(events)) >= len(_LEGACY_SWEEPS),
                    description=f"a tolerated {faulted} fault must not abort the tick",
                )
            else:
                with pytest.raises(type(exc)):
                    await asyncio.wait_for(task, timeout=5.0)
        finally:
            shutdown.set()
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    assert ("metric_duration", faulted) in events
    assert not [e for e in events if e[0] == "metric_rows" and e[1] == faulted]
    assert ("success", faulted) not in events
    if not tolerated:
        assert _calls(events)[-1] == faulted, (
            f"the untolerated {faulted} fault must abort the tick at that row"
        )
        assert ("timeout", faulted) not in events
        assert not any(
            entry.get("event") == _FAULT_WARN_EVENTS[faulted] and entry.get("error") == repr(exc)
            for entry in captured
        ), "a fatal bug must not also masquerade as a tolerated sweep fault"
        return

    assert _calls(events) == list(_LEGACY_SWEEPS)
    if isinstance(exc, NotImplementedError):
        assert (
            "err",
            _UNIMPLEMENTED_EVENTS[faulted],
            _UNIMPLEMENTED_KINDS[faulted],
        ) in events
    else:
        warn_entry = next(
            (
                entry
                for entry in captured
                if entry.get("event") == _FAULT_WARN_EVENTS[faulted]
                and entry.get("error") == repr(exc)
            ),
            None,
        )
        assert warn_entry is not None, (
            f"the tolerated {faulted} fault must warn with {_FAULT_WARN_EVENTS[faulted]!r}"
        )
        assert warn_entry.get("kind") == _FAULT_WARN_KINDS[faulted]
        # One row's warning predates the worker_id convention and omits the
        # field; every other row's names the worker.
        if faulted == "stale_batches":
            assert "worker_id" not in warn_entry
        else:
            assert warn_entry.get("worker_id")
    if isinstance(exc, (TimeoutError, asyncpg.QueryCanceledError)):
        assert ("timeout", faulted) in events
    else:
        assert ("timeout", faulted) not in events


async def test_stale_batches_tolerates_undefined_table_during_drain(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The stale-batch pre-migration tolerance covers its drain, not just batch one.

    This is the unique ``drain_in_try`` contract: a rolling deploy can remove
    the old table between committed batches, and that fault is a warned,
    tolerated tick rather than an unexpected-error strike.
    """
    events = _record_sweep_stream(monkeypatch)
    scripts: dict[str, Sequence[int | BaseException]] = dict.fromkeys(_LEGACY_SWEEPS, (0,))
    scripts["stale_batches"] = (1, asyncpg.exceptions.UndefinedTableError("tbl"))
    _scripted_specs(monkeypatch, scripts, events)
    deps = _make_deps(is_leader=True, sweep_interval=60.0)
    ctx = _sweep_context(deps, _GatedBackend())
    shutdown = asyncio.Event()
    import structlog.testing

    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(_leader_sweeps._sweep_loop(ctx, shutdown))
        try:
            await wait_for_condition(
                lambda: _calls(events).count("stale_batches") >= 2,
                description="the stale-batch drain must reach its second batch",
            )
        finally:
            await _stop_loop(task, shutdown)

    assert _calls(events) == [*list(_LEGACY_SWEEPS), "stale_batches"]
    warning = next(
        (entry for entry in captured if entry.get("event") == "stale-batches-sweep-failed"),
        None,
    )
    assert warning is not None, "the drain's UndefinedTableError must be tolerated and warned"
    assert warning.get("kind") == "batch"
    assert "worker_id" not in warning
    assert ("metric_rows", "stale_batches", 1) in events
    assert ("timeout", "stale_batches") not in events


async def test_wf_run_reservation_reclaim_drains_bounded_batches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A reclaim backlog larger than one window drains within the tick, each
    call bounded by the configured batch size and pool-checkout timeout."""
    import taskq.workflows._run_reservations as run_reservations

    calls: list[tuple[object, object]] = []
    results = deque([1, 0])

    async def scripted_reclaim(*_args: object, **kwargs: object) -> int:
        calls.append((kwargs.get("batch_size"), kwargs.get("acquire_timeout")))
        return results.popleft()

    monkeypatch.setattr(run_reservations, "reclaim_dead_run_slots", scripted_reclaim)
    _isolate_specs(monkeypatch, "wf_run_reservation_reclaim")
    deps = _make_deps(is_leader=True, sweep_interval=60.0)
    deps.settings.event_writer_batch_size = 3
    deps.settings.dispatcher_command_timeout = 2.5
    ctx = _sweep_context(deps, _WorkflowCapableBackend())
    shutdown = asyncio.Event()
    task = asyncio.create_task(_leader_sweeps._sweep_loop(ctx, shutdown))
    try:
        await wait_for_condition(
            lambda: len(calls) >= 2,
            description="a non-empty reclaim batch must engage the in-tick drain",
        )
    finally:
        await _stop_loop(task, shutdown, delay=0.0)

    assert calls == [(3, 2.5), (3, 2.5)]


async def test_wf_run_reservation_reclaim_timeout_has_no_false_row_sample(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed reclaim batch emits duration and its timeout, never a zero-row
    or success sample for a statement that did not commit."""
    import structlog.testing

    import taskq.workflows._run_reservations as run_reservations

    async def timed_out_reclaim(*_args: object, **_kwargs: object) -> int:
        raise TimeoutError("reclaim checkout timed out")

    monkeypatch.setattr(run_reservations, "reclaim_dead_run_slots", timed_out_reclaim)
    _isolate_specs(monkeypatch, "wf_run_reservation_reclaim")
    events = _record_sweep_stream(monkeypatch)
    deps = _make_deps(is_leader=True, sweep_interval=60.0)
    ctx = _sweep_context(deps, _WorkflowCapableBackend())
    shutdown = asyncio.Event()
    name = "wf_run_reservation_reclaim"
    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(_leader_sweeps._sweep_loop(ctx, shutdown))
        try:
            await wait_for_condition(
                lambda: ("metric_duration", name) in events,
                description="the failed reclaim batch must still sample its duration",
            )
        finally:
            await _stop_loop(task, shutdown, delay=0.0)

    assert ("timeout", name) in events
    assert not [e for e in events if e[0] == "metric_rows" and e[1] == name]
    assert ("success", name) not in events
    assert any(
        entry.get("event") == "sweep-wf-run-reservation-reclaim-failed" for entry in captured
    )


async def test_wf_terminal_hook_settle_drains_bounded_batches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The isolated hook backstop drains with the production batch bounds."""
    import taskq.workflows._effects as effects

    calls: list[tuple[object, object]] = []
    results = deque([1, 0])

    async def scripted_settlement(*_args: object, **kwargs: object) -> int:
        calls.append((kwargs.get("batch_size"), kwargs.get("acquire_timeout")))
        return results.popleft()

    monkeypatch.setattr(effects, "settle_terminal_hooks", scripted_settlement)
    _isolate_specs(monkeypatch, "wf_terminal_hook_settle")
    deps = _make_deps(is_leader=True, sweep_interval=60.0)
    deps.settings.event_writer_batch_size = 3
    deps.settings.dispatcher_command_timeout = 2.5
    ctx = _sweep_context(deps, _WorkflowCapableBackend())
    shutdown = asyncio.Event()
    task = asyncio.create_task(_leader_sweeps._sweep_loop(ctx, shutdown))
    try:
        await wait_for_condition(
            lambda: len(calls) >= 2,
            description="a non-empty terminal-hook batch must engage the in-tick drain",
        )
    finally:
        await _stop_loop(task, shutdown, delay=0.0)

    assert calls == [(3, 2.5), (3, 2.5)]


async def test_wf_terminal_hook_settle_timeout_has_no_false_row_sample(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed hook batch emits duration and timeout, never false success."""
    import structlog.testing

    import taskq.workflows._effects as effects

    async def timed_out_settlement(*_args: object, **_kwargs: object) -> int:
        raise TimeoutError("settlement checkout timed out")

    monkeypatch.setattr(effects, "settle_terminal_hooks", timed_out_settlement)
    _isolate_specs(monkeypatch, "wf_terminal_hook_settle")
    events = _record_sweep_stream(monkeypatch)
    deps = _make_deps(is_leader=True, sweep_interval=60.0)
    ctx = _sweep_context(deps, _WorkflowCapableBackend())
    shutdown = asyncio.Event()
    name = "wf_terminal_hook_settle"
    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(_leader_sweeps._sweep_loop(ctx, shutdown))
        try:
            await wait_for_condition(
                lambda: ("metric_duration", name) in events,
                description="the failed terminal-hook batch must sample its duration",
            )
        finally:
            await _stop_loop(task, shutdown, delay=0.0)

    assert ("timeout", name) in events
    assert not [e for e in events if e[0] == "metric_rows" and e[1] == name]
    assert ("success", name) not in events
    assert any(entry.get("event") == "sweep-wf-terminal-hook-settle-failed" for entry in captured)


async def test_wf_hold_stamp_reconcile_drains_within_its_tick(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The hold-stamp reconcile clears a burst wider than one batch in a tick.

    A dead hold stamp is the only thing the fleet's dispatch fence never
    claims, so this arm is its only repair: a backlog clears through the
    bounded drain inside the tick, never one batch per ``sweep_interval``.

    The batch size at the wiring is pinned too: the arm passes
    ``event_writer_batch_size`` (100 at the defaults) rather than
    ``sweep_hold_stamps``' own signature default (200), so the production
    per-tick ceiling is ``event_writer_batch_size * sweep_drain_batches`` =
    800 — the number both the arm's docstring and the runbook publish.
    """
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
    _isolate_specs(monkeypatch, "wf_hold_stamp_reconcile")
    events = _record_sweep_stream(monkeypatch)
    deps = _make_deps(is_leader=True, sweep_interval=60.0)
    ctx = _sweep_context(deps, _WorkflowCapableBackend())
    shutdown = asyncio.Event()
    task = asyncio.create_task(_leader_sweeps._sweep_loop(ctx, shutdown))
    try:
        await wait_for_condition(
            lambda: len(seen) >= 2,
            description="a non-empty reconcile batch must engage the in-tick drain",
        )
    finally:
        await _stop_loop(task, shutdown, delay=0.0)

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


async def test_wf_step_cache_retention_honors_its_period_as_a_cadence(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``workflow_step_cache_sweep_period`` is how often the prune RUNS.

    Read as a zero-means-off sentinel alone, the arm would ride every
    ``sweep_interval`` tick (30 s at the defaults) instead of hourly. The
    elapsed-time gate runs it on the first eligible pass, then skips until the
    period has passed — while a row-age window
    (``workflow_edge_retention_period``) is still read as a window, so its arm
    keeps its per-pass cadence rather than being throttled to the window.
    """
    import taskq.workflows._sweep as wf_sweep

    events = _record_sweep_stream(monkeypatch)
    fake_clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    monkeypatch.setattr(
        _leader_sweeps,
        "time",
        module_ns_proxy(time, monotonic=fake_clock.monotonic),
    )
    step_cache_runs: list[float] = []
    passes_at_run: list[int] = []
    edge_runs: list[int] = []

    async def _step_cache(*_args: object, **_kwargs: object) -> int:
        step_cache_runs.append(fake_clock.monotonic())
        passes_at_run.append(_leader_passes(events))
        return 0

    async def _edge(*_args: object, **_kwargs: object) -> int:
        edge_runs.append(1)
        return 0

    async def _ring(*_args: object, **_kwargs: object) -> int:
        return 0

    monkeypatch.setattr(wf_sweep, "prune_expired_step_cache", _step_cache)
    monkeypatch.setattr(wf_sweep, "prune_wf_edge", _edge)
    monkeypatch.setattr(wf_sweep, "prune_wf_edge_rootless", _edge)
    monkeypatch.setattr(wf_sweep, "sweep_progress_ring_prune", _ring)
    _isolate_specs(
        monkeypatch, "wf_step_cache_retention", "wf_progress_ring_prune", "wf_edge_retention"
    )
    deps = _make_deps(is_leader=True, sweep_interval=0.02)
    deps.settings.workflow_step_cache_sweep_period = timedelta(seconds=1)
    deps.settings.workflow_edge_retention_period = timedelta(hours=1)
    ctx = _sweep_context(deps, _WorkflowCapableBackend())
    shutdown = asyncio.Event()
    task = asyncio.create_task(_leader_sweeps._sweep_loop(ctx, shutdown))
    try:
        await wait_for_condition(
            lambda: bool(step_cache_runs),
            description="the step-cache arm's first run (the first eligible pass)",
        )
        # Advance just shy of the 1 s period and wait for five further passes:
        # no matter how many passes run under scheduler load, the fake clock
        # stays below the period until the test explicitly crosses it.
        fake_clock.advance(timedelta(milliseconds=900))
        passes_before_cadence_hold = _leader_passes(events)
        await wait_for_condition(
            lambda: _leader_passes(events) >= passes_before_cadence_hold + 5,
            description="five leader passes inside the step-cache cadence period",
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
            f"the flow-history retention arm ran {len(edge_runs)} times across the "
            "passes — a row-age window was misread as an execution cadence"
        )
        fake_clock.advance(timedelta(milliseconds=100))
        await wait_for_condition(
            lambda: len(step_cache_runs) >= 2,
            description="the arm's second run once its period has passed",
            timeout=10.0,
        )
        assert step_cache_runs[1] - step_cache_runs[0] >= 1.0, (
            f"the arm's second run came {step_cache_runs[1] - step_cache_runs[0]:.2f}s "
            "after the first — the period is a cadence, not a per-pass recurrence"
        )
    finally:
        await _stop_loop(task, shutdown, delay=0.0)


async def test_wf_step_cache_retention_stays_off_at_a_zero_period(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``timedelta(0)`` disables the arm outright.

    The deletion-sweep family's zero-means-off sentinel: passes run whose
    cadence gate admits nothing, and the prune is never called.
    """
    import taskq.workflows._sweep as wf_sweep

    step_cache_runs: list[int] = []

    async def _step_cache(*_args: object, **_kwargs: object) -> int:
        step_cache_runs.append(1)
        return 0

    async def _ring(*_args: object, **_kwargs: object) -> int:
        return 0

    monkeypatch.setattr(wf_sweep, "prune_expired_step_cache", _step_cache)
    monkeypatch.setattr(wf_sweep, "sweep_progress_ring_prune", _ring)
    _isolate_specs(monkeypatch, "wf_step_cache_retention", "wf_progress_ring_prune")
    events = _record_sweep_stream(monkeypatch)
    deps = _make_deps(is_leader=True, sweep_interval=0.02)
    deps.settings.workflow_step_cache_sweep_period = timedelta(0)
    ctx = _sweep_context(deps, _WorkflowCapableBackend())
    shutdown = asyncio.Event()
    task = asyncio.create_task(_leader_sweeps._sweep_loop(ctx, shutdown))
    try:
        await wait_for_condition(
            lambda: _leader_passes(events) >= 4,
            description="four leader passes with the arm disabled",
        )
    finally:
        await _stop_loop(task, shutdown, delay=0.0)

    assert step_cache_runs == [], (
        "the arm ran with workflow_step_cache_sweep_period = 0 — the "
        "zero-means-off sentinel is broken"
    )


async def test_wf_step_cache_retention_reruns_on_a_regained_leadership_term(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A demote/re-elect cycle starts a fresh cadence term in the same loop.

    The first term runs once and then honours its long period; after an
    observed non-leader pass the next leader pass owes the prune again rather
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

    async def _ring(*_args: object, **_kwargs: object) -> int:
        return 0

    real_sleep_interruptible = _leader_sweeps._sleep_interruptible  # pyright: ignore[reportPrivateUsage]  # Why: the loop's one sleep per outer pass is the boundary that distinguishes it from drain-internal leading() reads.

    async def _record_outer_sleep(shutdown: asyncio.Event, interval: float) -> None:
        outer_sleeps.append(interval)
        await real_sleep_interruptible(shutdown, interval)

    monkeypatch.setattr(WorkerDeps, "leading", _leading)
    monkeypatch.setattr(_leader_sweeps, "_sleep_interruptible", _record_outer_sleep)
    monkeypatch.setattr(wf_sweep, "prune_expired_step_cache", _step_cache)
    monkeypatch.setattr(wf_sweep, "sweep_progress_ring_prune", _ring)
    _isolate_specs(monkeypatch, "wf_step_cache_retention", "wf_progress_ring_prune")
    events = _record_sweep_stream(monkeypatch)
    deps = _make_deps(is_leader=True, sweep_interval=0.02)
    deps.settings.workflow_step_cache_sweep_period = timedelta(hours=1)
    ctx = _sweep_context(deps, _WorkflowCapableBackend())
    shutdown = asyncio.Event()
    task = asyncio.create_task(_leader_sweeps._sweep_loop(ctx, shutdown))
    try:
        await wait_for_condition(
            lambda: bool(step_cache_runs) and _leader_passes(events) >= 3,
            description="the first term's run and two gated leader passes",
        )
        passes_before_demotion = _leader_passes(events)
        sleeps_before_demotion = len(outer_sleeps)
        leadership[0] = False
        await wait_for_condition(
            lambda: len(outer_sleeps) >= sleeps_before_demotion + 2 and not leading_reads[-1],
            description="the sweep loop's completed non-leader outer pass",
        )
        assert len(step_cache_runs) == 1, "a non-leader pass ran the leader-gated prune"
        leadership[0] = True
        await wait_for_condition(
            lambda: _leader_passes(events) >= passes_before_demotion + 2,
            description="two leader passes after re-election",
        )
    finally:
        await _stop_loop(task, shutdown, delay=0.0)

    assert len(step_cache_runs) == 2, (
        "the regained leader inherited the prior term's cadence stamp and skipped "
        "the first eligible pass of its new leadership term"
    )


@pytest.mark.parametrize("with_leader_term", [True, False], ids=["lease-term", "flag-only"])
async def test_wf_step_cache_retention_detects_a_new_term_without_a_follower_pass(
    monkeypatch: pytest.MonkeyPatch,
    with_leader_term: bool,
) -> None:
    """A demote/re-elect between leader reads still starts a fresh term.

    The loop can be asleep or inside another arm while the election machinery
    drops and regains leadership. No follower pass is observable in that
    interleaving; the election timestamp, which renewals preserve, distinguishes
    a lease-backed new term without re-arming the prune on every renewal. An
    embedder driving the flag directly has no timestamp, so its demotion count
    must provide the same fresh-term boundary.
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
            if with_leader_term:
                deps.lead(initial_term)
            deps_seen.append(deps)
        verdict = real_leading(deps)
        leading_verdicts.append(verdict)
        return verdict

    async def _step_cache(*_args: object, **_kwargs: object) -> int:
        step_cache_runs.append(1)
        return 0

    async def _ring(*_args: object, **_kwargs: object) -> int:
        return 0

    monkeypatch.setattr(WorkerDeps, "leading", _leading)
    monkeypatch.setattr(wf_sweep, "prune_expired_step_cache", _step_cache)
    monkeypatch.setattr(wf_sweep, "sweep_progress_ring_prune", _ring)
    _isolate_specs(monkeypatch, "wf_step_cache_retention", "wf_progress_ring_prune")
    events = _record_sweep_stream(monkeypatch)
    deps = _make_deps(is_leader=True, sweep_interval=0.02)
    deps.settings.workflow_step_cache_sweep_period = timedelta(hours=1)
    ctx = _sweep_context(deps, _WorkflowCapableBackend())
    shutdown = asyncio.Event()
    task = asyncio.create_task(_leader_sweeps._sweep_loop(ctx, shutdown))
    try:
        await wait_for_condition(
            lambda: bool(step_cache_runs) and _leader_passes(events) >= 3,
            description="the initial term's run and two gated leader passes",
        )
        # A renewal replaces the term object but preserves its election fence;
        # it must not be mistaken for a fresh leadership term.
        if with_leader_term:
            deps_seen[0].lead(
                LeaderTerm(
                    elected_at=initial_term.elected_at,
                    trusted_until=float("inf"),
                )
            )
        else:
            deps_seen[0].is_leader.set()
        passes_before_reelection = _leader_passes(events)
        await wait_for_condition(
            lambda: _leader_passes(events) >= passes_before_reelection + 2,
            description="two leader passes after a renewal",
        )
        assert len(step_cache_runs) == 1, "a lease renewal re-armed the hourly prune"
        passes_before_reelection = _leader_passes(events)

        # No await between the transitions: the sweep loop cannot observe a
        # follower pass, exactly the election-between-reads boundary.
        deps_seen[0].stop_leading()
        if with_leader_term:
            deps_seen[0].lead(
                LeaderTerm(
                    elected_at=datetime(2025, 1, 1, 0, 0, 1, tzinfo=UTC),
                    trusted_until=float("inf"),
                )
            )
        else:
            deps_seen[0].is_leader.set()

        await wait_for_condition(
            lambda: _leader_passes(events) >= passes_before_reelection + 2,
            description="two leader passes in the regained term",
        )
    finally:
        await _stop_loop(task, shutdown, delay=0.0)

    assert all(leading_verdicts), "the probe accidentally observed a follower pass"
    assert len(step_cache_runs) == 2, (
        "the new leadership term inherited the old term's cadence stamp because "
        "no follower pass happened to be observed"
    )


async def test_sweep_loop_skips_all_workflow_arms_when_workflows_disabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``workflows_enabled=False`` skips every workflow arm (the ungated
    sweep arms plus the five flow-history retention arms) while running
    core sweeps."""
    events = _record_sweep_stream(monkeypatch)
    table_order = _scripted_specs(monkeypatch, dict.fromkeys(_LEGACY_SWEEPS, (0,)), events)
    deps = _make_deps(is_leader=True, sweep_interval=60.0)
    deps.settings.workflows_enabled = False
    # Enable every flow-history retention arm so none are skipped by zero-period gates;
    # the workflows_enabled switch alone must suppress every workflow row.
    deps.settings.workflow_edge_retention_period = timedelta(days=1)
    deps.settings.workflow_join_fire_retention_period = timedelta(days=1)
    deps.settings.workflow_step_ledger_retention_period = timedelta(days=1)
    deps.settings.workflow_signals_retention_period = timedelta(days=1)
    deps.settings.workflow_node_progress_retention_period = timedelta(days=1)
    ctx = _sweep_context(deps, _WorkflowCapableGatedBackend())
    shutdown = asyncio.Event()
    outer_sleeps: list[float] = []
    real_sleep_interruptible = _leader_sweeps._sleep_interruptible  # pyright: ignore[reportPrivateUsage]  # Why: deterministic signal that the sweep loop finished its full tick and entered its outer sleep.

    async def _record_outer_sleep(stop: asyncio.Event, interval: float) -> None:
        outer_sleeps.append(interval)
        await real_sleep_interruptible(stop, interval)

    monkeypatch.setattr(_leader_sweeps, "_sleep_interruptible", _record_outer_sleep)
    task = asyncio.create_task(_leader_sweeps._sweep_loop(ctx, shutdown))
    try:
        await wait_for_condition(
            lambda: bool(outer_sleeps),
            description="sweep loop must finish its tick and reach its outer sleep",
        )
    finally:
        await _stop_loop(task, shutdown, delay=0.0)

    wf_rows_in_table = [name for name in table_order if name.startswith("wf_")]
    assert len(wf_rows_in_table) == len(_WORKFLOW_SWEEP_ARMS) + len(_FLOW_HISTORY_RETENTION_ARMS)
    assert _calls(events) == list(_LEGACY_SWEEPS)
    assert [e for e in events if e[0] == "metric_duration" and str(e[1]).startswith("wf_")] == []


async def test_sweep_loop_propagates_insufficient_privilege_when_workflows_enabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``InsufficientPrivilegeError`` is never swallowed; it trips UnexpectedLoopErrorGuard."""
    import structlog.testing

    from taskq.worker import _transient as transient_mod

    monkeypatch.setattr(transient_mod, "DEFAULT_MAX_CONSECUTIVE_UNEXPECTED", 1)
    events = _record_sweep_stream(monkeypatch)
    scripts: dict[str, Sequence[int | BaseException]] = dict.fromkeys(_LEGACY_SWEEPS, (0,))
    scripts["wf_join_rederive"] = (
        asyncpg.InsufficientPrivilegeError("permission denied for table wf_edge"),
    )
    _scripted_specs(monkeypatch, scripts, events)
    deps = _make_deps(is_leader=True, sweep_interval=60.0)
    deps.settings.workflows_enabled = True
    ctx = _sweep_context(deps, _WorkflowCapableGatedBackend())
    shutdown = asyncio.Event()
    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(_leader_sweeps._sweep_loop(ctx, shutdown))
        try:
            with pytest.raises(asyncpg.InsufficientPrivilegeError, match="wf_edge"):
                await asyncio.wait_for(task, timeout=5.0)
        finally:
            shutdown.set()
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    assert _calls(events)[-1] == "wf_join_rederive"
    assert not any(entry.get("event") == "sweep-wf-join-rederive-failed" for entry in captured), (
        "privilege error must not be logged as a tolerated sweep failure"
    )


async def test_queue_depth_loop_skips_workflow_progress_when_workflows_disabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``_queue_depth_loop`` skips ``WORKFLOW_PROGRESS_SQL`` when ``workflows_enabled=False``."""
    from tests._leader_sweep_fixtures import FakeConn, FakePool

    seen_sql: list[str] = []
    depth_updates: list[dict[str, int]] = []
    wf_progress_updates: list[object] = []

    class _RecordingConn(FakeConn):
        async def fetch(self, sql: str, *args: object) -> list[dict[str, object]]:
            seen_sql.append(sql)
            if "dead_letter" in sql:
                return [{"depth": 0, "oldest_age_seconds": None, "ready": 0, "unverified": 0}]
            return []

    monkeypatch.setattr(
        _leader_sweeps,
        "update_queue_depth_cache",
        lambda data: depth_updates.append(dict(data)),
    )
    monkeypatch.setattr(
        _leader_sweeps,
        "update_wf_progress_cache",
        lambda data: wf_progress_updates.append(data),
    )

    pool = FakePool(conn=_RecordingConn())
    deps = _make_deps(dispatcher_pool=pool, is_leader=True)
    deps.settings.workflows_enabled = False
    deps.settings.queue_depth_interval = 60.0
    ctx = _sweep_context(deps, _WorkflowCapableBackend())
    shutdown = asyncio.Event()
    task = asyncio.create_task(_leader_sweeps._queue_depth_loop(ctx, shutdown))
    try:
        await wait_for_condition(
            lambda: bool(depth_updates),
            description="queue depth sampler must publish core queue depth",
        )
    finally:
        await _stop_loop(task, shutdown, delay=0.0)

    assert wf_progress_updates == []
    assert not any("wf_" in sql or "__flow__" in sql for sql in seen_sql), (
        f"workflow progress SQL ran with workflows disabled: {seen_sql}"
    )


async def test_reservation_slots_loop_skips_run_holds_when_workflows_disabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``_reservation_slots_loop`` skips ``_read_run_hold_sample`` when ``workflows_enabled=False``."""
    from tests._leader_sweep_fixtures import FakeConn, FakePool

    slot_updates: list[dict[str, int]] = []
    run_hold_calls: list[int] = []

    async def _fail_run_hold(*_args: object, **_kwargs: object) -> tuple[int, int, float]:
        run_hold_calls.append(1)
        raise AssertionError("_read_run_hold_sample must not run when workflows are disabled")

    monkeypatch.setattr(_leader_sweeps, "_read_run_hold_sample", _fail_run_hold)
    monkeypatch.setattr(
        _leader_sweeps,
        "update_reservation_slots_cache",
        lambda data: slot_updates.append(dict(data)),
    )

    pool = FakePool(conn=FakeConn(fetch_rows=[]))
    deps = _make_deps(dispatcher_pool=pool, is_leader=True)
    deps.settings.workflows_enabled = False
    deps.settings.reservation_slots_interval = 60.0
    ctx = _sweep_context(deps, _WorkflowCapableBackend())
    shutdown = asyncio.Event()
    task = asyncio.create_task(_leader_sweeps._reservation_slots_loop(ctx, shutdown))
    try:
        await wait_for_condition(
            lambda: bool(slot_updates),
            description="reservation slots sampler must publish core slot counts",
        )
    finally:
        await _stop_loop(task, shutdown, delay=0.0)

    assert run_hold_calls == []


async def test_leader_run_with_leader_disabled_runs_only_worker_local_loops() -> None:
    """``leader_enabled=False`` never elects, never subscribes wake, and preserves keyed eviction."""
    import contextlib

    import structlog.testing

    from taskq.ratelimit.registry import RateLimitRegistry
    from taskq.ratelimit.reservation import ConcurrencyReservation
    from taskq.worker.leader import MaintenanceLeader
    from tests._leader_sweep_fixtures import FakeConn, FakePool

    wake_subscribed = False

    class _NoWakeBackend(_WorkflowCapableBackend):
        @contextlib.asynccontextmanager
        async def subscribe_leader_wake(self) -> AsyncGenerator[asyncio.Event, None]:
            nonlocal wake_subscribed
            wake_subscribed = True
            yield asyncio.Event()

    conn = FakeConn(fetch_rows=[], fetchval_result=0)
    pool = FakePool(conn=conn)
    deps = _make_deps(dispatcher_pool=pool, is_leader=False, sweep_interval=0.02)
    deps.settings.leader_enabled = False
    deps.settings.queue_depth_interval = 0.02
    deps.leader_conn = None
    deps.leader_conn_factory = None
    deps.owns_leader_conn = False

    rl = RateLimitRegistry()
    rl.register(
        ConcurrencyReservation(name="tenant_res:tenant-a", slots=1, lease=timedelta(minutes=5))
    )
    # Age the keyed entry past _KEYED_IDLE_THRESHOLD so _sweep_loop evicts it.
    rl._keyed_reservation_last_used["tenant_res:tenant-a"] = time.monotonic() - 7200.0  # pyright: ignore[reportPrivateUsage]  # Why: simulates an idle keyed entry to prove non-leader sweep eviction still runs.

    worker_id = new_uuid()
    leader = MaintenanceLeader(
        deps,
        worker_id,
        _NoWakeBackend(),  # type: ignore[arg-type]  # Why: test double for MaintenanceLeader.run.
        clock=FakeClock(datetime(2025, 1, 1, tzinfo=UTC)),
        rate_limit_registry=rl,
    )
    shutdown = asyncio.Event()
    observed_leader_tasks: set[str] = set()

    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(leader.run(shutdown))
        try:
            await wait_for_condition(
                lambda: (
                    "leader.sweep" in deps.liveness._ticks  # pyright: ignore[reportPrivateUsage]  # Why: asserts the two non-leader loops ticked.
                    and "leader.backlog_detection" in deps.liveness._ticks  # pyright: ignore[reportPrivateUsage]
                    and not rl.has_reservation("tenant_res:tenant-a")
                ),
                description="leader.sweep and leader.backlog_detection must run and evict idle keyed entries",
            )
            observed_leader_tasks = {
                t.get_name() for t in asyncio.all_tasks() if t.get_name().startswith("leader.")
            }
        finally:
            shutdown.set()
            await asyncio.wait_for(task, timeout=5.0)

    assert observed_leader_tasks == {"leader.sweep", "leader.backlog_detection"}
    assert deps.is_leader.is_set() is False
    assert deps.leader_term is None
    assert wake_subscribed is False
    all_sql = [
        sql
        for sql, _args in (
            conn.fetch_calls + conn.fetchval_calls + conn.fetchrow_calls + conn.execute_calls
        )
    ]
    assert not any("maintenance_leader" in sql for sql in all_sql)
    disabled_events = [e for e in captured if e.get("event") == "leader-election-disabled"]
    assert len(disabled_events) == 1
    assert disabled_events[0].get("kind") == "leader_election_disabled"
    assert disabled_events[0].get("worker_id") == str(worker_id)
    assert disabled_events[0].get("workflows_enabled") is True


async def test_leader_run_with_workflows_disabled_omits_emit_capacity_drain_loop() -> None:
    """``leader_enabled=True, workflows_enabled=False`` logs ``workflows-disabled`` and skips ``wf_emit_capacity``."""
    import contextlib

    import structlog.testing

    from taskq.worker.leader import MaintenanceLeader
    from tests._leader_sweep_fixtures import FakeConn, FakePool

    emit_subscribed = False

    class _NoEmitBackend(_WorkflowCapableBackend):
        @contextlib.asynccontextmanager
        async def subscribe_wf_emit_capacity(self) -> AsyncGenerator[asyncio.Event, None]:
            nonlocal emit_subscribed
            emit_subscribed = True
            yield asyncio.Event()

    deps = _make_deps(dispatcher_pool=FakePool(conn=FakeConn()), is_leader=False)
    deps.settings.leader_enabled = True
    deps.settings.workflows_enabled = False
    worker_id = new_uuid()
    leader = MaintenanceLeader(
        deps,
        worker_id,
        _NoEmitBackend(),  # type: ignore[arg-type]  # Why: test double for MaintenanceLeader.run.
        clock=FakeClock(datetime(2025, 1, 1, tzinfo=UTC)),
    )
    shutdown = asyncio.Event()
    observed_leader_tasks: set[str] = set()

    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(leader.run(shutdown))
        try:
            await wait_for_condition(
                lambda: "leader.election" in {t.get_name() for t in asyncio.all_tasks()},
                description="leader loops must spawn when leader_enabled=True",
            )
            observed_leader_tasks = {
                t.get_name() for t in asyncio.all_tasks() if t.get_name().startswith("leader.")
            }
        finally:
            shutdown.set()
            await asyncio.wait_for(task, timeout=5.0)

    assert "leader.wf_emit_capacity" not in observed_leader_tasks
    assert "leader.election" in observed_leader_tasks
    assert emit_subscribed is False
    disabled_events = [e for e in captured if e.get("event") == "workflows-disabled"]
    assert len(disabled_events) == 1
    assert disabled_events[0].get("kind") == "workflows_disabled"
    assert disabled_events[0].get("worker_id") == str(worker_id)


async def test_open_worker_deps_skips_leader_conn_when_leader_disabled() -> None:
    """``open_worker_deps`` with ``leader_enabled=False`` never opens ``leader_conn``,
    skips the rebuild-path check, still closes shared providers, and reload no-ops."""
    from taskq.auth import PgCredential, _declare_provider
    from taskq.connections import WorkerConnections
    from taskq.worker.deps import _needs_pg_dsn, open_worker_deps, reload_credentials
    from tests._leader_sweep_fixtures import _worker_settings
    from tests._pg_capability_stub import pg_capability_checkout

    class _StubPool:
        def acquire(self, timeout: float | None = None) -> Any:
            return pg_capability_checkout()

        async def close(self) -> None:
            return None

    class _StubConn:
        def is_closed(self) -> bool:
            return False

        async def execute(self, *_args: object) -> str:
            return "OK"

        async def close(self) -> None:
            return None

    class _Provider:
        def __init__(self) -> None:
            self.closed = 0

        async def get_pg_credential(self) -> PgCredential:
            return PgCredential(password="token")

        async def aclose(self) -> None:
            self.closed += 1

    provider = _Provider()
    leader_factory_calls = 0

    async def _leader_factory() -> Any:
        nonlocal leader_factory_calls
        leader_factory_calls += 1
        return _StubConn()

    _declare_provider(_leader_factory, provider)

    # _needs_pg_dsn does not demand pg_dsn_direct solely for leader_conn when disabled.
    conns_without_leader = WorkerConnections(
        dispatcher_pool=_StubPool(),  # type: ignore[arg-type]
        heartbeat_pool=_StubPool(),  # type: ignore[arg-type]
        worker_pool=_StubPool(),  # type: ignore[arg-type]
        notify_conn=_StubConn(),  # type: ignore[arg-type]
    )
    assert _needs_pg_dsn(conns_without_leader, for_direct=True) is True
    assert _needs_pg_dsn(conns_without_leader, for_direct=True, include_leader=False) is False

    # Caller-owned leader_conn with pg_dsn_direct=None must not raise when leader_enabled=False.
    settings_no_dsn = _worker_settings(LEADER_ENABLED="false")
    settings_no_dsn.pg_dsn_direct = None
    caller_leader_conns = WorkerConnections(
        dispatcher_pool=_StubPool(),  # type: ignore[arg-type]
        heartbeat_pool=_StubPool(),  # type: ignore[arg-type]
        worker_pool=_StubPool(),  # type: ignore[arg-type]
        notify_conn=_StubConn(),  # type: ignore[arg-type]
        leader_conn=_StubConn(),  # type: ignore[arg-type]
    )
    async with open_worker_deps(settings_no_dsn, connections=caller_leader_conns) as deps_caller:
        assert deps_caller.leader_conn is None
        assert deps_caller.leader_conn_factory is None
        assert deps_caller.owns_leader_conn is False

    # Factory-backed leader_conn is never invoked, yet its provider still closes on exit.
    settings = _worker_settings(LEADER_ENABLED="false")
    factory_conns = WorkerConnections(
        dispatcher_pool=_StubPool(),  # type: ignore[arg-type]
        heartbeat_pool=_StubPool(),  # type: ignore[arg-type]
        worker_pool=_StubPool(),  # type: ignore[arg-type]
        notify_conn=_StubConn(),  # type: ignore[arg-type]
        leader_conn_factory=_leader_factory,
    )
    async with open_worker_deps(settings, connections=factory_conns) as deps:
        assert deps.leader_conn is None
        assert deps.leader_conn_factory is None
        assert deps.owns_leader_conn is False
        assert leader_factory_calls == 0
        reloaded, failed = await reload_credentials(deps)
        assert "leader_conn" not in reloaded
        assert "leader_conn" not in failed

    assert leader_factory_calls == 0
    assert provider.closed == 1


# ── The workflow arms' bounded pool checkouts ────────────────────────────
#
# Every helper a workflow sweep arm calls takes the caller's acquire bound and
# hands it to its pool checkout, and the leader's table passes each arm the
# dispatcher's command timeout. A saturated pool then expires one arm on
# ``TimeoutError`` - duration sampled, timeout stamped, warning logged, no
# false row or success sample - leaving the rest of the tick running.

#: The bound the arms under test are wired with.
_LEADER_ACQUIRE_TIMEOUT: float = 2.5

#: A schema render the helpers can build. Nothing here reaches a database:
#: every checkout the sweeps below drive expires before yielding a connection.
_SWEEP_TEST_SQL = render_workflow_sql("taskq")

_SWEEP_TEST_RETENTION = timedelta(days=30)


class _ExpiredCheckout:
    """The checkout a saturated pool refuses, without a clock."""

    def __init__(self, timeout: float | None) -> None:
        self._timeout = timeout

    async def __aenter__(self) -> object:
        if self._timeout is None:
            raise AssertionError(
                "the checkout carried no bound: a saturated pool would park the caller forever"
            )
        raise TimeoutError

    async def __aexit__(self, *_exc: object) -> None:
        return None


class _ExpiringCheckoutPool:
    """A pool whose every checkout expires; each requested bound is recorded."""

    def __init__(self) -> None:
        self.timeouts: list[float | None] = []

    def acquire(self, *, timeout: float | None = None) -> _ExpiredCheckout:
        self.timeouts.append(timeout)
        return _ExpiredCheckout(timeout)


#: Every workflow sweep helper's first checkout, with the arguments its arm
#: passes it. Later checkouts have focused coverage below and in the emit
#: integration suites.
_WORKFLOW_SWEEP_CHECKOUTS: tuple[
    tuple[str, Callable[..., Awaitable[object]], tuple[object, ...], Mapping[str, object]], ...
] = (
    ("sweep_join_rederive", sweep_join_rederive, (_SWEEP_TEST_SQL,), {}),
    ("settle_terminal_hooks", settle_terminal_hooks, (_SWEEP_TEST_SQL,), {}),
    ("drain_outbox", drain_outbox, (_SWEEP_TEST_SQL,), {}),
    ("sweep_progress_ring_prune", sweep_progress_ring_prune, (_SWEEP_TEST_SQL,), {}),
    ("reap_nodeless_roots", reap_nodeless_roots, (_SWEEP_TEST_SQL,), {}),
    ("reap_phantom_ledger", reap_phantom_ledger, (_SWEEP_TEST_SQL,), {}),
    (
        "reclaim_cancelled_claims",
        reclaim_cancelled_claims,
        (_SWEEP_TEST_SQL,),
        {
            "cancellation_grace": timedelta(seconds=30),
            "cleanup_grace": timedelta(seconds=10),
        },
    ),
    (
        "reclaim_dead_run_slots",
        reclaim_dead_run_slots,
        (_SWEEP_TEST_SQL,),
        {"batch_size": 100},
    ),
    ("sweep_hold_stamps", sweep_hold_stamps, (_SWEEP_TEST_SQL,), {}),
    ("sweep_loop_budget", sweep_loop_budget, (_SWEEP_TEST_SQL,), {}),
    (
        "prune_delivered_outbox",
        prune_delivered_outbox,
        (_SWEEP_TEST_SQL,),
        {"retention": _SWEEP_TEST_RETENTION},
    ),
    ("prune_expired_step_cache", prune_expired_step_cache, (_SWEEP_TEST_SQL,), {}),
    ("prune_wf_edge", prune_wf_edge, (_SWEEP_TEST_SQL,), {"retention": _SWEEP_TEST_RETENTION}),
    ("prune_wf_edge_rootless", prune_wf_edge_rootless, (_SWEEP_TEST_SQL,), {}),
    (
        "prune_wf_join_fire",
        prune_wf_join_fire,
        (_SWEEP_TEST_SQL,),
        {"retention": _SWEEP_TEST_RETENTION},
    ),
    (
        "prune_wf_join_fire_rootless",
        prune_wf_join_fire_rootless,
        (_SWEEP_TEST_SQL,),
        {"retention": _SWEEP_TEST_RETENTION},
    ),
    (
        "prune_wf_step_ledger",
        prune_wf_step_ledger,
        (_SWEEP_TEST_SQL,),
        {"retention": _SWEEP_TEST_RETENTION},
    ),
    (
        "prune_wf_step_ledger_rootless",
        prune_wf_step_ledger_rootless,
        (_SWEEP_TEST_SQL,),
        {"retention": _SWEEP_TEST_RETENTION},
    ),
    (
        "prune_wf_signals",
        prune_wf_signals,
        (_SWEEP_TEST_SQL,),
        {"retention": _SWEEP_TEST_RETENTION},
    ),
    (
        "prune_wf_signals_rootless",
        prune_wf_signals_rootless,
        (_SWEEP_TEST_SQL,),
        {"retention": _SWEEP_TEST_RETENTION},
    ),
    (
        "prune_wf_node_progress",
        prune_wf_node_progress,
        (_SWEEP_TEST_SQL,),
        {"retention": _SWEEP_TEST_RETENTION},
    ),
    (
        "prune_wf_node_progress_rootless",
        prune_wf_node_progress_rootless,
        (_SWEEP_TEST_SQL,),
        {"retention": _SWEEP_TEST_RETENTION},
    ),
    ("wake_emit_backpressure", wake_emit_backpressure, (_SWEEP_TEST_SQL,), {"flow_id": new_uuid()}),
    ("drain_pending_emit_intents", drain_pending_emit_intents, (_SWEEP_TEST_SQL,), {}),
    ("sweep_emit_markers", sweep_emit_markers, (_SWEEP_TEST_SQL,), {}),
    ("sweep_expired_signals", sweep_expired_signals, (), {"schema": "taskq"}),
    ("sweep_due_timers", sweep_due_timers, (), {"schema": "taskq"}),
    ("sweep_child_joins", sweep_child_joins, (_SWEEP_TEST_SQL,), {}),
)


@pytest.mark.parametrize(
    ("helper", "call", "args", "kwargs"),
    _WORKFLOW_SWEEP_CHECKOUTS,
    ids=[helper for helper, *_rest in _WORKFLOW_SWEEP_CHECKOUTS],
)
async def test_every_workflow_sweep_helper_bounds_its_checkout(
    helper: str,
    call: Callable[..., Awaitable[object]],
    args: tuple[object, ...],
    kwargs: Mapping[str, object],
) -> None:
    """Each helper hands the caller's bound to its pool checkout.

    A bound the helper drops (or never accepts) leaves that arm parked on a
    saturated pool for as long as the pool stays empty, and nothing in the
    leader's sample discipline can report a call that never returned. The
    helper's own number of checkouts is not asserted: what must hold is that
    every checkout it makes carries the caller's bound.
    """
    pool = _ExpiringCheckoutPool()
    with pytest.raises(TimeoutError):
        await call(
            cast("asyncpg.Pool", pool), *args, acquire_timeout=_LEADER_ACQUIRE_TIMEOUT, **kwargs
        )
    assert pool.timeouts, f"{helper} reached no pool checkout at all"
    assert set(pool.timeouts) == {_LEADER_ACQUIRE_TIMEOUT}, (
        f"{helper} did not bound every pool checkout with the caller's acquire_timeout: "
        f"{pool.timeouts}"
    )


async def test_the_post_commit_terminal_delivery_bounds_its_drain_checkout() -> None:
    """The delivery's own deadline is the drain's acquire bound, and a
    saturated pool costs the delivery (reported) rather than the caller."""
    import structlog.testing

    pool = _ExpiringCheckoutPool()
    with structlog.testing.capture_logs() as logs:
        await deliver_settled_terminal_intents(
            cast("CheckoutPool", pool), _SWEEP_TEST_SQL, timeout=_LEADER_ACQUIRE_TIMEOUT
        )

    assert pool.timeouts == [_LEADER_ACQUIRE_TIMEOUT]
    assert any(entry.get("event") == "wf-terminal-hook-delivery-failed" for entry in logs)


async def test_the_nodeless_root_reap_hands_its_bound_to_the_post_commit_delivery(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The reap's committed hook settlement is delivered under the arm's own
    bound: the delivery runs after the arm's transaction, on its own checkout."""
    import taskq.workflows._effects as effects

    reaped_flow = new_uuid()
    pool = FakePool(FakeConn(fetchrow_result={"reaped": 1, "reaped_ids": [reaped_flow]}))
    deliveries: list[float | None] = []

    async def _settled(*_args: object, **_kwargs: object) -> int:
        return 1

    async def _delivered(
        _pool: object,
        _wsql: object,
        *,
        timeout: float | None = None,  # noqa: ASYNC109  # Why: the double mirrors the delivery's own deadline parameter.
    ) -> None:
        deliveries.append(timeout)

    monkeypatch.setattr(effects, "settle_terminal_hooks_of", _settled)
    monkeypatch.setattr(effects, "deliver_settled_terminal_intents", _delivered)

    assert (
        await reap_nodeless_roots(
            cast("asyncpg.Pool", pool), _SWEEP_TEST_SQL, acquire_timeout=_LEADER_ACQUIRE_TIMEOUT
        )
        == 1
    )
    assert pool.acquire_timeouts == [_LEADER_ACQUIRE_TIMEOUT]
    assert deliveries == [_LEADER_ACQUIRE_TIMEOUT]


def _isolate_workflow_specs(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Gate non-workflow rows off while admitting every ``wf_*`` row in the
    production table, returning the workflow arm names constructed."""
    real_spec = _leader_sweeps._SweepSpec  # pyright: ignore[reportPrivateUsage]  # Why: the production table's row type is module-private.
    observed_wf_arms: list[str] = []

    def _only_workflow(*args: object, **kwargs: object) -> Any:
        spec: Any = real_spec(*args, **kwargs)  # pyright: ignore[reportCallIssue]  # Why: forwards the production dataclass's own signature unchanged.
        if spec.name.startswith("wf_"):
            observed_wf_arms.append(spec.name)
            return spec
        return replace(spec, gated_on=("_not_the_swept_arm",))

    monkeypatch.setattr(_leader_sweeps, "_SweepSpec", _only_workflow)
    return observed_wf_arms


async def test_a_saturated_pool_expires_workflow_arms_without_stalling_the_tick(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Every default-on workflow arm expires cleanly on a saturated pool
    without stalling the tick or issuing an unbounded checkout.

    Because every ``wf_*`` row in the production table runs unpatched against
    ``_ExpiringCheckoutPool``, any arm (including a newly added one) that
    omits ``acquire_timeout`` or whose helper drops ``timeout=`` trips the
    refusing checkout's ``AssertionError`` and aborts the tick immediately.
    """
    import structlog.testing

    from taskq.worker import _transient as transient_mod

    monkeypatch.setattr(transient_mod, "DEFAULT_MAX_CONSECUTIVE_UNEXPECTED", 1)
    _isolate_workflow_specs(monkeypatch)
    events = _record_sweep_stream(monkeypatch)
    outer_sleeps: list[float] = []
    real_sleep_interruptible = _leader_sweeps._sleep_interruptible  # pyright: ignore[reportPrivateUsage]  # Why: the loop's outer sleep marks the deterministic end of one complete tick.

    async def _record_outer_sleep(stop: asyncio.Event, interval: float) -> None:
        outer_sleeps.append(interval)
        await real_sleep_interruptible(stop, interval)

    monkeypatch.setattr(_leader_sweeps, "_sleep_interruptible", _record_outer_sleep)
    pool = _ExpiringCheckoutPool()
    deps = _make_deps(is_leader=True, sweep_interval=60.0)
    # Why: the expiring double stands in for asyncpg.Pool; every workflow arm
    # meets it, and none of them gets past the checkout.
    deps.dispatcher_pool = cast("asyncpg.Pool", pool)
    deps.settings.dispatcher_command_timeout = _LEADER_ACQUIRE_TIMEOUT
    ctx = _sweep_context(deps, _WorkflowCapableBackend())
    shutdown = asyncio.Event()
    with structlog.testing.capture_logs() as logs:
        task = asyncio.create_task(_leader_sweeps._sweep_loop(ctx, shutdown))
        try:
            await wait_for_condition(
                lambda: bool(outer_sleeps),
                description="the full default-on workflow tick must finish despite checkout timeouts",
            )
        finally:
            await _stop_loop(task, shutdown, delay=0.0)

    for arm in _WORKFLOW_SWEEP_ARMS:
        assert ("metric_duration", arm) in events, f"{arm} did not run in the saturated tick"
        assert ("timeout", arm) in events, f"{arm} did not record its checkout timeout"
        assert ("success", arm) not in events, f"{arm} reported success for a checkout that expired"
        assert not [e for e in events if e[0] == "metric_rows" and e[1] == arm], (
            f"{arm} sampled rows for a statement that never committed"
        )
        warn_event = f"sweep-{arm.replace('_', '-')}-failed"
        assert any(entry.get("event") == warn_event for entry in logs), (
            f"{arm} did not log its transient-failure warning ({warn_event!r})"
        )

    assert not any(entry.get("event") == "loop-unexpected-error" for entry in logs), (
        f"a workflow arm raised past its tolerance: {logs}"
    )
    assert len(pool.timeouts) >= len(_WORKFLOW_SWEEP_ARMS), (
        f"fewer pool checkouts ran than default-on workflow arms: {pool.timeouts}"
    )
    assert set(pool.timeouts) == {_LEADER_ACQUIRE_TIMEOUT}, (
        f"an arm's checkout was unbounded or used another bound: {pool.timeouts}"
    )


async def test_every_workflow_arm_hands_its_helper_the_dispatchers_command_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The leader's table wires the dispatcher's command timeout into every
    workflow arm and helper, including the rootless retention passes.

    All ``wf_*`` rows in the production table are admitted and wired to
    ``_ExpiringCheckoutPool`` so any unlisted arm or unpatched helper that
    touches the pool fails immediately instead of passing unnoticed.
    """
    from types import ModuleType

    import structlog.testing

    from taskq.worker import _transient as transient_mod
    from taskq.workflows import _effects, _emit, _run_reservations, _sweep
    from taskq.workflows._sweep import SweepResult
    from taskq.workflows.api import _hitl

    # Every arm of the leader's workflow block with each helper its closure
    # calls, in table order.
    arm_helpers: tuple[tuple[ModuleType, str, object], ...] = (
        (_sweep, "sweep_join_rederive", SweepResult(blocked=0, reconciled=0, firable=0)),
        (_effects, "settle_terminal_hooks", 0),
        (_sweep, "drain_outbox", 0),
        (_hitl, "sweep_expired_signals", 0),
        (_hitl, "sweep_due_timers", 0),
        (_hitl, "sweep_child_joins", 0),
        (_sweep, "sweep_hold_stamps", 0),
        (_emit, "drain_pending_emit_intents", 0),
        (_emit, "sweep_emit_markers", 0),
        (_sweep, "prune_delivered_outbox", 0),
        (_sweep, "sweep_loop_budget", 0),
        (_sweep, "reap_phantom_ledger", 0),
        (_sweep, "reclaim_cancelled_claims", 0),
        (_run_reservations, "reclaim_dead_run_slots", 0),
        (_sweep, "reap_nodeless_roots", 0),
        (_sweep, "sweep_progress_ring_prune", 0),
        (_sweep, "prune_expired_step_cache", 0),
        (_sweep, "prune_wf_edge", 0),
        (_sweep, "prune_wf_edge_rootless", 0),
        (_sweep, "prune_wf_join_fire", 0),
        (_sweep, "prune_wf_join_fire_rootless", 0),
        (_sweep, "prune_wf_step_ledger", 0),
        (_sweep, "prune_wf_step_ledger_rootless", 0),
        (_sweep, "prune_wf_signals", 0),
        (_sweep, "prune_wf_signals_rootless", 0),
        (_sweep, "prune_wf_node_progress", 0),
        (_sweep, "prune_wf_node_progress_rootless", 0),
    )
    arm_names: tuple[str, ...] = (*_WORKFLOW_SWEEP_ARMS, *_FLOW_HISTORY_RETENTION_ARMS)
    calls: list[tuple[str, float | None]] = []
    for module, helper, result in arm_helpers:
        # The defaults freeze this row's names: every arm resolves its helper
        # off the module attribute at call time, so the patch is the seam.
        async def _record(
            *_args: object,
            _helper: str = helper,
            _result: object = result,
            acquire_timeout: float | None = None,
            **_kwargs: object,
        ) -> object:
            calls.append((_helper, acquire_timeout))
            return _result

        monkeypatch.setattr(module, helper, _record)

    monkeypatch.setattr(transient_mod, "DEFAULT_MAX_CONSECUTIVE_UNEXPECTED", 1)
    observed_wf_arms = _isolate_workflow_specs(monkeypatch)
    refusing_pool = _ExpiringCheckoutPool()
    deps = _make_deps(is_leader=True, sweep_interval=0.01)
    deps.dispatcher_pool = cast("asyncpg.Pool", refusing_pool)
    deps.settings.dispatcher_command_timeout = _LEADER_ACQUIRE_TIMEOUT
    # The flow-history arms are period-gated off at their zero defaults.
    deps.settings.workflow_edge_retention_period = _SWEEP_TEST_RETENTION
    deps.settings.workflow_join_fire_retention_period = _SWEEP_TEST_RETENTION
    deps.settings.workflow_step_ledger_retention_period = _SWEEP_TEST_RETENTION
    deps.settings.workflow_signals_retention_period = _SWEEP_TEST_RETENTION
    deps.settings.workflow_node_progress_retention_period = _SWEEP_TEST_RETENTION
    ctx = _sweep_context(deps, _WorkflowCapableBackend())
    expected = {helper for _module, helper, _result in arm_helpers}
    shutdown = asyncio.Event()
    with structlog.testing.capture_logs() as logs:
        task = asyncio.create_task(_leader_sweeps._sweep_loop(ctx, shutdown))
        try:
            await wait_for_condition(
                lambda: expected <= {name for name, _timeout in calls},
                description="every workflow arm, the rootless passes included, must run",
                timeout=10.0,
            )
        finally:
            await _stop_loop(task, shutdown, delay=0.0)

    assert set(observed_wf_arms) == set(arm_names), (
        "the production workflow sweep table drifted from the listed arms: "
        f"observed={observed_wf_arms}, expected={list(arm_names)}"
    )
    assert refusing_pool.timeouts == [], (
        "an unpatched workflow helper reached the pool directly; add it to arm_helpers "
        f"and _WORKFLOW_SWEEP_CHECKOUTS: {refusing_pool.timeouts}"
    )
    assert {name for name, _timeout in calls} == expected, (
        "every listed workflow sweep helper must be invoked during the tick"
    )
    unexpected = [entry for entry in logs if entry.get("event") == "loop-unexpected-error"]
    assert unexpected == [], f"an arm raised past its tolerance: {unexpected}"
    sweep_failures = [
        entry
        for entry in logs
        if isinstance(entry.get("event"), str)
        and entry["event"].startswith("sweep-wf-")
        and entry["event"].endswith("-failed")
    ]
    assert sweep_failures == [], f"a workflow arm logged a tolerated failure: {sweep_failures}"
    unbounded = [call for call in calls if call[1] != _LEADER_ACQUIRE_TIMEOUT]
    assert unbounded == [], f"these helpers were wired with no bound or another one: {unbounded}"


# ── Sweep tick stop/demotion fences and deadline budget ───────────────────


@pytest.mark.parametrize(
    "stop_mode",
    ["demoted", "demoted_and_reelected", "shutdown", "shutdown_started"],
    ids=["demoted", "demoted-and-reelected", "shutdown", "shutdown-started"],
)
async def test_sweep_loop_stops_remaining_specs_when_leadership_ends_mid_tick(
    monkeypatch: pytest.MonkeyPatch,
    stop_mode: str,
) -> None:
    """Demotion, re-election, or either shutdown signal stops later specs.

    The first spec's work ends the tick's authority before its sibling runs;
    the remaining leader-only spec must not start in that tick even when the
    role is already back by the time the next check runs.
    """
    first_calls: list[int] = []
    sibling_calls: list[int] = []
    outer_sleeps: list[float] = []
    deps = _make_deps(is_leader=True, sweep_interval=0.02)
    deps.lead(LeaderTerm(elected_at=datetime(2025, 1, 1, tzinfo=UTC), trusted_until=float("inf")))

    def _end_authority() -> None:
        if stop_mode == "shutdown":
            shutdown.set()
            return
        if stop_mode == "shutdown_started":
            deps.shutdown_start_event.set()
            return
        deps.stop_leading()
        if stop_mode == "demoted_and_reelected":
            deps.lead(
                LeaderTerm(
                    elected_at=datetime(2025, 1, 1, 0, 0, 1, tzinfo=UTC),
                    trusted_until=float("inf"),
                )
            )

    class _EndingBackend:
        async def reclaim_expired_locks(self, _cg: timedelta, _ug: timedelta) -> int:
            first_calls.append(1)
            _end_authority()
            return 0

        async def deadline_sweep(self) -> int:
            sibling_calls.append(1)
            return 0

    real_sleep = _leader_sweeps._sleep_interruptible  # pyright: ignore[reportPrivateUsage]  # Why: the outer sleep is the observable boundary that the first tick finished.

    async def _record_sleep(shutdown: asyncio.Event, interval: float) -> None:
        outer_sleeps.append(interval)
        await real_sleep(shutdown, interval)

    _isolate_specs(monkeypatch, "expired_locks", "deadline_exceeded")
    monkeypatch.setattr(_leader_sweeps, "_sleep_interruptible", _record_sleep)
    ctx = _sweep_context(deps, _EndingBackend())
    shutdown = asyncio.Event()
    task = asyncio.create_task(_leader_sweeps._sweep_loop(ctx, shutdown))
    try:
        await wait_for_condition(
            lambda: bool(first_calls) and bool(outer_sleeps),
            description="the first spec must end the tick's authority and finish the tick",
        )
    finally:
        await _stop_loop(task, shutdown, delay=0.0)

    assert first_calls, "the first spec should have run before authority ended"
    assert sibling_calls == [], (
        f"a {stop_mode} mid-tick cut let the next leader-only spec run in the same tick"
    )


async def test_sweep_loop_last_spec_leadership_cut_does_not_reset_error_streak(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A demote-then-re-elect on the last spec leaves the iteration unclean."""
    import structlog.testing

    import taskq.workflows._sweep as wf_sweep

    reclaim_calls: list[int] = []
    deps = _make_deps(is_leader=True, sweep_interval=0.01)
    deps.settings.workflow_node_progress_retention_period = timedelta(days=1)
    deps.lead(LeaderTerm(elected_at=datetime(2025, 1, 1, tzinfo=UTC), trusted_until=float("inf")))

    class _FaultAroundLeadershipCutBackend:
        workflow_sweeps_capable = True

        async def reclaim_expired_locks(self, _cg: timedelta, _ug: timedelta) -> int:
            reclaim_calls.append(1)
            if len(reclaim_calls) in (1, 3):
                raise ValueError(f"bug-{len(reclaim_calls)}")
            return 0

    async def _cut_leadership_on_last_spec(*_args: object, **_kwargs: object) -> int:
        deps.stop_leading()
        deps.lead(
            LeaderTerm(
                elected_at=datetime(2025, 1, 1, 0, 0, 1, tzinfo=UTC),
                trusted_until=float("inf"),
            )
        )
        return 0

    monkeypatch.setattr(wf_sweep, "prune_wf_node_progress", _cut_leadership_on_last_spec)
    _isolate_specs(monkeypatch, "expired_locks", "wf_node_progress_retention")
    ctx = _sweep_context(deps, _FaultAroundLeadershipCutBackend())
    shutdown = asyncio.Event()
    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(_leader_sweeps._sweep_loop(ctx, shutdown))
        try:
            await wait_for_condition(
                lambda: (
                    sum(event.get("event") == "loop-unexpected-error" for event in captured) >= 2
                ),
                description="unexpected, last-spec leadership cut, then unexpected ticks",
                timeout=2.0,
            )
        finally:
            await _stop_loop(task, shutdown, delay=0.0)

    unexpected = [e for e in captured if e.get("event") == "loop-unexpected-error"]
    assert [e.get("consecutive") for e in unexpected] == [1, 2], (
        "a leadership cut on the last spec reset the unexpected-error streak"
    )


async def test_sweep_loop_tick_deadline_aborts_hung_spec_and_continues(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A hanging spec is cut by the tick deadline, counted, and retried next tick."""
    import structlog.testing

    calls: list[int] = []
    timeouts: list[str] = []
    deps = _make_deps(is_leader=True, sweep_interval=0.05)
    deps.settings.dispatcher_command_timeout = 0.05
    deps.settings.watchdog_tick_grace_factor = 2.0
    deps.settings.watchdog_stale_floor = 0.5
    deps.liveness.grace_factor = 2.0
    deps.liveness.stale_floor = 0.5
    budget = deps.settings.leader_sweep_tick_timeout()
    assert budget == pytest.approx(0.05)

    class _HangingThenHealthyBackend:
        async def reclaim_expired_locks(self, _cg: timedelta, _ug: timedelta) -> int:
            calls.append(1)
            if len(calls) == 1:
                await asyncio.Event().wait()
            return 0

    _isolate_specs(monkeypatch, "expired_locks")
    monkeypatch.setattr(
        _leader_sweeps,
        "record_sweep_timeout",
        lambda name: timeouts.append(name),
    )
    ctx = _sweep_context(deps, _HangingThenHealthyBackend())
    shutdown = asyncio.Event()
    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(_leader_sweeps._sweep_loop(ctx, shutdown))
        try:
            await wait_for_condition(
                lambda: len(calls) >= 2,
                description="the deadline-cut tick must continue to a later tick",
                timeout=2.0,
            )
            assert not task.done(), "the tick deadline must not kill the sweep loop"
            stale = deps.liveness.stale()
        finally:
            await _stop_loop(task, shutdown, delay=0.0)

    assert timeouts == ["expired_locks"], "the aborted sweep must be counted on the timeout metric"
    deadline_logs = [e for e in captured if e.get("event") == "leader-sweep-tick-timeout"]
    assert len(deadline_logs) >= 1
    assert deadline_logs[0].get("kind") == "leader_sweep_tick_timeout"
    assert deadline_logs[0].get("sweep_name") == "expired_locks"
    assert float(deadline_logs[0]["tick_budget"]) == pytest.approx(budget)
    assert stale == [], "the bounded tick must retire before LoopLiveness reports stale"


async def test_sweep_tick_timeout_after_spec_error_has_loop_wide_attribution(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A tolerated spec bug must not lend its name to a process-local timeout."""
    import structlog.testing

    timeouts: list[str] = []
    tail_calls: list[int] = []
    deps = _make_deps(is_leader=True, sweep_interval=0.05)
    deps.settings.dispatcher_command_timeout = 0.05
    deps.settings.watchdog_tick_grace_factor = 2.0
    deps.settings.watchdog_stale_floor = 0.5

    class _UnexpectedFaultBackend:
        async def reclaim_expired_locks(self, _cg: timedelta, _ug: timedelta) -> int:
            raise ValueError("bug")

    async def _hang_once(_ctx: SweepContext) -> None:
        tail_calls.append(1)
        if len(tail_calls) == 1:
            await asyncio.Event().wait()

    _isolate_specs(monkeypatch, "expired_locks")
    monkeypatch.setattr(_leader_sweeps, "record_sweep_timeout", lambda name: timeouts.append(name))
    monkeypatch.setattr(_leader_sweeps, "_evict_and_drain_process_local_state", _hang_once)
    ctx = _sweep_context(deps, _UnexpectedFaultBackend())
    shutdown = asyncio.Event()
    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(_leader_sweeps._sweep_loop(ctx, shutdown))
        try:
            await wait_for_condition(
                lambda: any(
                    event.get("event") == "leader-sweep-tick-timeout" for event in captured
                ),
                description="the process-local tail must hit the tick deadline",
                timeout=2.0,
            )
        finally:
            await _stop_loop(task, shutdown, delay=0.0)

    deadline = next(
        event for event in captured if event.get("event") == "leader-sweep-tick-timeout"
    )
    assert deadline.get("sweep_name") == "process_local_cleanup", (
        "the process-local tail is its own named phase, not the finished spec's name"
    )
    assert timeouts == ["process_local_cleanup"]


async def test_sweep_tick_process_local_timeout_on_follower_names_the_phase(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A follower's process-local eviction tail times out under its own phase
    name, never a misleading leader.sweep attribution (the tail runs on every
    worker, so the label names the phase, not the role)."""
    import structlog.testing

    timeouts: list[str] = []
    tail_calls: list[int] = []
    deps = _make_deps(is_leader=False, sweep_interval=0.05)
    deps.settings.dispatcher_command_timeout = 0.05
    deps.settings.watchdog_tick_grace_factor = 2.0
    deps.settings.watchdog_stale_floor = 0.5

    class _UnusedBackend:
        pass

    async def _hang_once(_ctx: SweepContext) -> None:
        tail_calls.append(1)
        if len(tail_calls) == 1:
            await asyncio.Event().wait()

    _isolate_specs(monkeypatch, "expired_locks")
    monkeypatch.setattr(_leader_sweeps, "record_sweep_timeout", lambda name: timeouts.append(name))
    monkeypatch.setattr(_leader_sweeps, "_evict_and_drain_process_local_state", _hang_once)
    ctx = _sweep_context(deps, _UnusedBackend())
    shutdown = asyncio.Event()
    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(_leader_sweeps._sweep_loop(ctx, shutdown))
        try:
            await wait_for_condition(
                lambda: any(
                    event.get("event") == "leader-sweep-tick-timeout" for event in captured
                ),
                description="the follower's process-local tail must hit the tick deadline",
                timeout=2.0,
            )
        finally:
            await _stop_loop(task, shutdown, delay=0.0)

    deadline = next(
        event for event in captured if event.get("event") == "leader-sweep-tick-timeout"
    )
    assert deadline.get("sweep_name") == "process_local_cleanup"
    assert timeouts == ["process_local_cleanup"], (
        "a follower's process-local timeout was attributed to leader.sweep"
    )


async def test_sweep_loop_tick_timeout_does_not_reset_unexpected_error_streak(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A deadline fault marks its iteration unclean for the backstop guard."""
    import structlog.testing

    calls: list[int] = []
    deps = _make_deps(is_leader=True, sweep_interval=0.03)
    deps.settings.dispatcher_command_timeout = 0.05
    deps.settings.watchdog_tick_grace_factor = 2.0
    deps.settings.watchdog_stale_floor = 0.2

    class _SequenceBackend:
        async def reclaim_expired_locks(self, _cg: timedelta, _ug: timedelta) -> int:
            calls.append(1)
            if len(calls) in (1, 3):
                raise ValueError(f"bug-{len(calls)}")
            await asyncio.Event().wait()
            return 0

    _isolate_specs(monkeypatch, "expired_locks")
    ctx = _sweep_context(deps, _SequenceBackend())
    shutdown = asyncio.Event()
    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(_leader_sweeps._sweep_loop(ctx, shutdown))
        try:
            await wait_for_condition(
                lambda: len(calls) >= 3,
                description="unexpected, deadline-cut, then unexpected ticks must all run",
                timeout=2.0,
            )
        finally:
            await _stop_loop(task, shutdown, delay=0.0)

    unexpected = [e for e in captured if e.get("event") == "loop-unexpected-error"]
    assert [e.get("consecutive") for e in unexpected] == [1, 2], (
        "the deadline-cut iteration reset the unexpected-error streak: "
        f"{[e.get('consecutive') for e in unexpected]}"
    )


async def test_sweep_loop_refreshes_liveness_between_specs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A later spec sees a fresh leader.sweep stamp after an earlier slow spec."""
    from taskq.worker._watchdog import LoopLiveness

    now = [0.0]
    stale_in_second: list[list[str]] = []
    calls: list[str] = []
    liveness = LoopLiveness(grace_factor=5.0, stale_floor=0.5, clock=lambda: now[0])
    deps = _make_deps(is_leader=True, sweep_interval=0.1)
    deps.liveness = liveness
    deps.settings.watchdog_stale_floor = 0.5
    deps.settings.watchdog_tick_grace_factor = 5.0
    shutdown = asyncio.Event()

    class _SlowThenCheckBackend:
        async def reclaim_expired_locks(self, _cg: timedelta, _ug: timedelta) -> int:
            calls.append("first")
            now[0] = 0.6  # past the 0.5s staleness budget
            return 0

        async def deadline_sweep(self) -> int:
            calls.append("second")
            stale_in_second.append(liveness.stale())
            shutdown.set()
            return 0

    _isolate_specs(monkeypatch, "expired_locks", "deadline_exceeded")
    ctx = _sweep_context(deps, _SlowThenCheckBackend())
    await asyncio.wait_for(_leader_sweeps._sweep_loop(ctx, shutdown), timeout=2.0)

    assert calls == ["first", "second"]
    assert stale_in_second == [[]], (
        "the second spec ran with an aged leader.sweep stamp: liveness was not "
        "refreshed inside the tick between specs"
    )


async def test_sweep_tick_deadline_is_sized_by_the_liveness_budget_not_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A healthy spec may outlive the per-query timeout inside the tick budget."""
    completed = asyncio.Event()
    timeouts: list[str] = []
    deps = _make_deps(is_leader=True, sweep_interval=1.0)
    deps.settings.dispatcher_command_timeout = 0.01
    deps.settings.watchdog_tick_grace_factor = 5.0
    deps.settings.watchdog_stale_floor = 0.5
    # budget = max(1.0 x 5, 0.5) = 5.0; the deadline reserves the trailing
    # sleep, the cancellation unwind (dispatcher_command_timeout), and the
    # margin: 5.0 - 1.0 - 0.01 - 0.5 = 3.49.
    assert deps.settings.leader_sweep_tick_timeout() == pytest.approx(3.49)

    class _SlowButHealthyBackend:
        async def reclaim_expired_locks(self, _cg: timedelta, _ug: timedelta) -> int:
            await asyncio.sleep(0.05)
            completed.set()
            return 0

    _isolate_specs(monkeypatch, "expired_locks")
    monkeypatch.setattr(
        _leader_sweeps,
        "record_sweep_timeout",
        lambda name: timeouts.append(name),
    )
    ctx = _sweep_context(deps, _SlowButHealthyBackend())
    shutdown = asyncio.Event()
    task = asyncio.create_task(_leader_sweeps._sweep_loop(ctx, shutdown))
    try:
        await asyncio.wait_for(completed.wait(), timeout=2.0)
    finally:
        await _stop_loop(task, shutdown, delay=0.0)

    assert timeouts == [], (
        "the sweep tick deadline was clamped to the small per-query timeout and "
        "starved a healthy multi-spec tick"
    )


@pytest.mark.load_sensitive
async def test_sweep_loop_cancellation_unwind_stays_inside_staleness_budget(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A spec whose cancellation cleanup (mirroring asyncpg's awaited pool
    release) awaits after the tick deadline must not age ``leader.sweep``
    past its detector-2 staleness budget: the outer unwind scope cuts the
    cleanup, so the work phase's stamp-to-stamp gap is ``deadline + unwind
    bound`` and the trailing sleep starts at liveness age zero.

    The cleanup would outrun the whole budget on its own, so the outer scope
    is the only thing keeping the gap inside it: deleting that scope makes
    this test fail deterministically instead of passing vacuously."""
    from contextlib import suppress

    from taskq.worker._watchdog import LoopLiveness

    grace, floor, interval, command_timeout = 5.0, 2.0, 0.4, 0.5
    unwind = 2.5  # past the whole staleness budget: the outer scope must cut it
    liveness = LoopLiveness(grace_factor=grace, stale_floor=floor)
    deps = _make_deps(is_leader=True, sweep_interval=interval)
    deps.settings.dispatcher_command_timeout = command_timeout
    deps.settings.watchdog_tick_grace_factor = grace
    deps.settings.watchdog_stale_floor = floor
    deps.liveness = liveness
    budget = max(interval * grace, floor)  # 2.0s
    tick_budget = deps.settings.leader_sweep_tick_timeout()
    unwind_bound = deps.settings.cancellation_unwind_bound(deadline=tick_budget, period=interval)
    # headroom = budget - (deadline + interval) = 1.0s, so the settings keep
    # the full 0.5s margin and the gap's slack is interval + margin = 0.9s.
    assert tick_budget == pytest.approx(0.6)
    assert unwind_bound == pytest.approx(0.5)

    timeout_recorded = asyncio.Event()
    recorded: list[str] = []

    def _record_timeout(name: str) -> None:
        recorded.append(name)
        timeout_recorded.set()

    monkeypatch.setattr(_leader_sweeps, "record_sweep_timeout", _record_timeout)

    shutdown = asyncio.Event()

    class _CancelCleanupBackend:
        async def reclaim_expired_locks(self, _cg: timedelta, _ug: timedelta) -> int:
            try:
                await asyncio.Event().wait()
            finally:
                # Mirror an awaited pool release on cancellation that would
                # outrun the budget alone; shutdown cuts the mirror short so
                # teardown never waits it out.
                with suppress(TimeoutError):
                    await asyncio.wait_for(shutdown.wait(), timeout=unwind)
            return 0  # pragma: no cover

    _isolate_specs(monkeypatch, "expired_locks")
    ctx = _sweep_context(deps, _CancelCleanupBackend())
    task = asyncio.create_task(_leader_sweeps._sweep_loop(ctx, shutdown))
    stale_seen = False
    try:
        # Stop at the first completed timeout-and-unwind cycle: the record
        # lands immediately before the handler's liveness refresh, so
        # sampling ends the moment that cycle's stamp-to-stamp gap is known.
        # No fixed wall-clock window races scheduler contention; the 15s
        # bound only guards a hang.
        async with asyncio.timeout(15.0):
            while not timeout_recorded.is_set():
                if "leader.sweep" in liveness.stale():
                    stale_seen = True
                    break
                await asyncio.sleep(0.02)
    except TimeoutError:
        pytest.fail("the sweep loop never completed a timeout-and-unwind cycle")
    finally:
        await _stop_loop(task, shutdown, delay=0.0)

    assert not stale_seen, (
        f"leader.sweep aged past its {budget}s staleness budget during a "
        f"{tick_budget}s tick deadline + {unwind_bound}s cancellation unwind "
        f"work phase (the outer unwind scope did not cut the cleanup)"
    )
    assert recorded[:1] == ["expired_locks"], (
        f"the cycle's timeout did not land in the isolated spec: {recorded}"
    )


@pytest.mark.load_sensitive
async def test_stranded_jobs_read_unwind_stays_inside_staleness_budget(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A stranded-jobs read whose cancellation cleanup (mirroring asyncpg's
    awaited pool release) awaits after the read deadline must not age
    ``leader.stranded_jobs`` past its detector-2 staleness budget: the outer
    unwind scope cuts the cleanup, so the read phase's stamp-to-stamp gap is
    ``deadline + unwind bound`` and the following sleep starts at liveness
    age zero.

    The cleanup would outrun the whole budget on its own, so the outer scope
    is the only thing keeping the gap inside it: deleting that scope makes
    this test fail deterministically instead of passing vacuously."""
    from collections.abc import AsyncGenerator
    from contextlib import asynccontextmanager, suppress

    from taskq.worker._watchdog import LoopLiveness

    grace, floor, interval, command_timeout = 5.0, 2.0, 0.4, 0.6
    unwind = 2.5  # past the whole staleness budget: the outer scope must cut it
    liveness = LoopLiveness(grace_factor=grace, stale_floor=floor)
    deps = _make_deps(is_leader=True)
    deps.settings.dispatcher_command_timeout = command_timeout
    deps.settings.watchdog_tick_grace_factor = grace
    deps.settings.watchdog_stale_floor = floor
    deps.settings.stranded_jobs_interval = interval
    deps.liveness = liveness
    budget = max(interval * grace, floor)  # 2.0s
    unwind_bound = deps.settings.cancellation_unwind_bound(
        deadline=command_timeout, period=interval
    )
    # headroom = budget - (deadline + interval) = 1.0s, so the settings keep
    # the full 0.5s margin and the gap's slack is interval + margin = 0.9s.
    assert unwind_bound == pytest.approx(0.5)

    timeout_recorded = asyncio.Event()
    recorded: list[str] = []

    def _record_timeout(name: str) -> None:
        recorded.append(name)
        timeout_recorded.set()

    monkeypatch.setattr(_leader_sweeps, "record_sweep_timeout", _record_timeout)

    shutdown = asyncio.Event()

    class _SlowReleasePool:
        """Worker-pool double whose checkout hangs and whose awaited release
        (the cleanup a cancellation runs) would outrun the staleness budget
        on its own; shutdown cuts the mirror short so teardown never waits
        it out."""

        @asynccontextmanager
        async def acquire(
            self,
            *,
            timeout: float | None = None,  # noqa: ASYNC109  # Why: mirrors asyncpg.Pool.acquire signature.
        ) -> AsyncGenerator[object]:
            del timeout
            try:
                await asyncio.Event().wait()
            finally:
                with suppress(TimeoutError):
                    await asyncio.wait_for(shutdown.wait(), timeout=unwind)
            yield None  # pragma: no cover

    deps.worker_pool = _SlowReleasePool()  # pyright: ignore[reportAttributeAccessIssue]  # Why: pool double standing in for asyncpg.Pool at the loop's only worker-pool touchpoint.
    ctx = _sweep_context(deps, _WorkflowCapableBackend())
    task = asyncio.create_task(_leader_sweeps._stranded_jobs_loop(ctx, shutdown))
    stale_seen = False
    try:
        # Stop at the first completed read-and-unwind cycle: the record
        # lands immediately before the loop-top liveness refresh, so
        # sampling ends the moment that cycle's stamp-to-stamp gap is known.
        async with asyncio.timeout(15.0):
            while not timeout_recorded.is_set():
                if "leader.stranded_jobs" in liveness.stale():
                    stale_seen = True
                    break
                await asyncio.sleep(0.02)
    except TimeoutError:
        pytest.fail("the stranded-jobs loop never completed a read-and-unwind cycle")
    finally:
        await _stop_loop(task, shutdown, delay=0.0)

    assert not stale_seen, (
        f"leader.stranded_jobs aged past its {budget}s staleness budget "
        f"during a {command_timeout}s read deadline + {unwind_bound}s "
        f"cancellation unwind (the outer unwind scope did not cut the cleanup)"
    )
    assert recorded[:1] == ["stranded_jobs"], (
        f"the cycle's timeout did not land in the stranded-jobs read: {recorded}"
    )
