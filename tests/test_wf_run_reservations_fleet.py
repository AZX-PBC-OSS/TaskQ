"""Run-scoped strict exclusion, proven on real multi-worker fleets.

Every slice of ``run_reservations`` has a pin where it lives: the authoring
surface, the SQL primitives, the gate, the release doors. This file assembles
the system an operator actually runs — real worker processes started from the
production ``taskq worker`` entry point on a real migrated schema, the real
dispatch claim, the real admission gate, real heartbeats, the real leader
sweeps, the real ``SIGTERM`` drain orchestration and real ``SIGKILL`` — and
proves the strict-exclusion contract where it can only hold as a whole.

Bodies report what they did to an append-only ledger and park on files the test
creates, so every interleaving is decided by the test rather than by a sleep.
"""

# ruff: noqa: S608  # Why: every query's schema identifier is the fixture-validated schema name and every value is $-bound; only the schema interpolation is flagged.

from __future__ import annotations

import asyncio
import importlib
import json
import os
import subprocess
import sys
from collections.abc import AsyncGenerator, Callable, Sequence
from contextlib import asynccontextmanager, suppress
from datetime import timedelta
from pathlib import Path
from typing import Any, cast

import asyncpg
import pytest

from taskq._ids import new_uuid
from taskq.backend._protocol import JobId
from taskq.testing.assertions import wait_for_condition
from taskq.testing.fixtures import ModulePgSchema
from taskq.testing.health import unique_health_sock_path
from taskq.workflows import (
    DEFAULT_SPAWN_MAX_DEPTH,
    FlowRunner,
    HitlClient,
    cancel_workflow_run,
    retry_workflow_node,
)
from taskq.workflows._capability import WORKFLOW_EXECUTION_SCHEMA, WorkflowWorkerCapabilityError
from tests import _wf_run_reservations_probe as probe_module

pytestmark = pytest.mark.integration

# ── the watch bounds ─────────────────────────────────────────────────────
#
# Every wait in this file is a bounded poll of a durable observable or of the
# bodies' own ledger. None is a sleep.

#: A node's terminal, a seat's release, a root's terminal: the ledger tick plus
#: a dispatch poll. Sized well past the shipped intervals so a loaded host fails
#: the assertion it names rather than a wait.
_SETTLE_S = 90.0

#: How long a scenario waits for a pod it is TESTING the exit of. A worker that
#: has to be killed at this bound is a hung drain, not a slow one.
_EXIT_S = 90.0

#: How long teardown gives a pod's SIGTERM before killing it — nothing reads the
#: exit code after a scenario's own assertions are done.
_TEARDOWN_S = 1.5

#: The timings this file's fleets run at. Every one of them is a WAIT a scenario
#: must outlive — a claim's lease before the fleet re-runs an interrupted node,
#: the leader lease before a survivor takes the sweeps over, and the sweep tick
#: before a re-pend or a root terminal lands — so they are sized to the smallest
#: values the settings' own invariants allow, and no smaller. The coherent
#: failed-beat cascade floor is ``max(heartbeat, command timeout) +
#: (failures + 1) * (heartbeat + command timeout) = 2.5s``, and both cancellation
#: graces must sum below the lock lease.
_LOCK_LEASE_S = 4.0
_LEADER_LEASE_S = 4.0
_HEARTBEAT_S = 0.5
_MAX_HEARTBEAT_FAILURES = "1"
_CANCEL_GRACE_S = 2.5
_CLEANUP_GRACE_S = 0.5
_SWEEP_INTERVAL_S = 1.0


# ── the probe app ────────────────────────────────────────────────────────
#
# One checked-in probe module, reloaded per test with a fresh tag: the workflow
# registry is process-global and refuses a second registration of one name, so
# every test's module carries its own names and its own buckets. The bodies ARE
# the real bodies the fleet executes — the tagging is naming, never a double.


class Probe:
    """One scenario's view of the probe app: its module, names, buckets, ledger."""

    def __init__(self, module: Any, schema: str, tmp_path: Path) -> None:
        self.actors = f"{module.__name__}:ACTORS"
        self.schema_name = schema
        self.tmp_path = tmp_path
        self.names: dict[str, str] = module.NAMES
        self.buckets: dict[str, str] = module.BUCKETS
        self.chain: list[str] = module.CHAIN
        self.events = tmp_path / "events.jsonl"
        self.gates = tmp_path / "gates"
        self.gates.mkdir(exist_ok=True)
        self._app = module.app
        self._compiled: dict[str, Any] = {}

    def compiled(self, name_key: str) -> Any:
        """The compiled workflow, resolved once (``get`` re-registers bodies)."""
        return self.workflow(self.names[name_key])

    def workflow(self, name: str) -> Any:
        cached = self._compiled.get(name)
        if cached is None:
            cached = self._app.get(name)
            self._compiled[name] = cached
        return cached

    def release(self, flow: JobId | str, key: str) -> None:
        """Set a body's gate: the file its own asyncio.Event waits on."""
        (self.gates / f"{key.replace(':', '_')}-{flow}.release").touch()

    def unwind(self, flow: JobId | str) -> None:
        """Let a cancelled body finish unwinding."""
        (self.tmp_path / f"{flow}.unwind").touch()


def _load_probe(tmp_path: Path, schema: str, monkeypatch: pytest.MonkeyPatch) -> Probe:
    """Register this scenario's probe app under its own tag.

    The definitions registry is process-global, so the tag is what makes two
    scenarios' names distinct; the module is the checked-in probe every worker
    process imports under the same tag.
    """
    monkeypatch.setenv("TASKQ_PROBE_TAG", new_uuid().hex[-10:])
    module = importlib.reload(probe_module)
    return Probe(module, schema, tmp_path)


# ── real worker processes ────────────────────────────────────────────────


class Worker:
    """One real worker process from the production CLI.

    Its two output streams are kept so a failed scenario reports what the
    worker said instead of only what the test expected.
    """

    def __init__(self, proc: subprocess.Popen[bytes], stdout: Path, stderr: Path) -> None:
        self.proc = proc
        self.stdout = stdout
        self.stderr = stderr
        #: Set when the scenario itself ends this pod, so a deliberate SIGKILL
        #: is not read as an unexpected death by the watch helpers.
        self.expected_exit = False

    @property
    def returncode(self) -> int | None:
        return self.proc.poll()

    async def wait(self, *, budget_s: float = _EXIT_S) -> int:
        """Await the exit, failing with the worker's own output on a hang."""
        if self.proc.poll() is None:
            try:
                return await asyncio.to_thread(self.proc.wait, budget_s)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                await asyncio.to_thread(self.proc.wait, 10)
                raise AssertionError(
                    f"the worker did not exit within {budget_s}s:\n{self.output}"
                ) from None
        code = self.proc.returncode
        assert code is not None
        return code

    async def terminate(self) -> int:
        """The supervisor's SIGTERM: a real drain, bounded, killed as a last resort."""
        self.expected_exit = True
        with suppress(ProcessLookupError):
            self.proc.terminate()
        return await self.wait()

    async def kill(self) -> int:
        """A real SIGKILL: no hand-back, nothing but an expiring lease."""
        self.expected_exit = True
        with suppress(ProcessLookupError):
            self.proc.kill()
        return await self.wait(budget_s=30.0)

    @property
    def output(self) -> str:
        parts = []
        for label, path in (("stdout", self.stdout), ("stderr", self.stderr)):
            with suppress(FileNotFoundError):
                parts.append(
                    f"--- {label} ---\n{path.read_text(encoding='utf-8', errors='replace')[-6000:]}"
                )
        return "\n".join(parts)


class Fleet:
    """The worker processes a scenario runs against one probe app."""

    def __init__(self, probe: Probe, dsn: str) -> None:
        self.probe = probe
        self.dsn = dsn
        self.workers: list[Worker] = []
        self.env: dict[str, str] = {}

    def settings(self, **overrides: str) -> None:
        """The knobs this fleet's bodies read; applied to every later worker."""
        self.env.update(overrides)

    def start(self, tag: str, *, max_concurrency: int = 4, **env: str) -> Worker:
        """Bring up one worker; *env* is that pod's own environment."""
        worker = _spawn_worker(
            self.probe,
            self.dsn,
            tag=tag,
            max_concurrency=max_concurrency,
            extra_env={**self.env, **env},
        )
        self.workers.append(worker)
        return worker

    def unexpected_deaths(self) -> list[Worker]:
        return [
            worker
            for worker in self.workers
            if worker.returncode is not None and not worker.expected_exit
        ]

    async def stop_all(self) -> None:
        """Take the fleet down.

        Scenarios that assert the drain semantics stop their pod themselves
        (and assert its exit code); teardown only has to leave no process
        behind. A worker whose SIGTERM is still unwinding its pool closes is
        SIGKILLed after ``_TEARDOWN_S``: the test's evidence is already read,
        and waiting out a teardown tail that nothing asserts is pure cost.
        """
        for worker in list(self.workers):
            if worker.returncode is not None:
                continue
            with suppress(ProcessLookupError):
                worker.proc.terminate()
            try:
                await worker.wait(budget_s=_TEARDOWN_S)
            except AssertionError:
                with suppress(ProcessLookupError):
                    worker.proc.kill()
                with suppress(AssertionError):
                    await worker.wait(budget_s=10.0)
        self.workers.clear()


@asynccontextmanager
async def fleet(probe: Probe, dsn: str, **overrides: str) -> AsyncGenerator[Fleet]:
    running = Fleet(probe, dsn)
    running.settings(**overrides)
    try:
        yield running
    finally:
        await running.stop_all()


def _worker_environment(
    probe: Probe, dsn: str, *, tag: str, max_concurrency: int, extra_env: dict[str, str]
) -> dict[str, str]:
    """The child's environment: the test's DSN/schema, its ledger and gates.

    Every inherited ``TASKQ_*`` is dropped so a developer's shell can never
    change what the acceptance proof means.
    """
    env = {key: value for key, value in os.environ.items() if not key.startswith("TASKQ_")}
    env.update(
        {
            "TASKQ_PG_DSN": dsn,
            "TASKQ_SCHEMA_NAME": probe.schema_name,
            "TASKQ_QUEUES": "default",
            "TASKQ_MAX_CONCURRENCY": str(max_concurrency),
            "TASKQ_POLL_INTERVAL": "0.05",
            "TASKQ_HEARTBEAT_INTERVAL": str(_HEARTBEAT_S),
            "TASKQ_MAX_HEARTBEAT_FAILURES": _MAX_HEARTBEAT_FAILURES,
            "TASKQ_HEARTBEAT_COMMAND_TIMEOUT": "0.5",
            "TASKQ_LOCK_LEASE": str(_LOCK_LEASE_S),
            "TASKQ_LEADER_LEASE": str(_LEADER_LEASE_S),
            "TASKQ_SWEEP_INTERVAL": str(_SWEEP_INTERVAL_S),
            "TASKQ_CANCELLATION_GRACE_PERIOD": str(_CANCEL_GRACE_S),
            "TASKQ_CLEANUP_GRACE_PERIOD": str(_CLEANUP_GRACE_S),
            "TASKQ_HEALTH_ENABLED": "false",
            "TASKQ_HEALTH_SOCKET_PATH": unique_health_sock_path(tag),
            "TASKQ_WATCHDOG_ENABLED": "false",
            "TASKQ_LOOP_LAG_WARN_BUDGET": "9999",
            "TASKQ_LOOP_LAG_BUDGET": "9999",
            "TASKQ_PROBE_EVENTS": os.fspath(probe.events),
            "TASKQ_PROBE_GATES": os.fspath(probe.gates),
            "TASKQ_PROBE_TAG": os.environ["TASKQ_PROBE_TAG"],
        }
    )
    env.update(extra_env)
    return env


def _spawn_worker(
    probe: Probe,
    dsn: str,
    *,
    tag: str,
    max_concurrency: int,
    extra_env: dict[str, str],
) -> Worker:
    """One real worker from the ``taskq worker`` CLI entry an operator runs."""
    command = [
        sys.executable,
        "-m",
        "taskq",
        "worker",
        "--actors",
        probe.actors,
        "--queues",
        "default",
        "--poll-interval",
        "0.05",
        "--max-concurrency",
        str(max_concurrency),
        "--worker-label",
        tag,
        "--health-socket-path",
        unique_health_sock_path(tag),
    ]
    child_env = _worker_environment(
        probe, dsn, tag=tag, max_concurrency=max_concurrency, extra_env=extra_env
    )
    stdout = probe.tmp_path / f"{tag}.stdout"
    stderr = probe.tmp_path / f"{tag}.stderr"
    with stdout.open("wb") as out_fh, stderr.open("wb") as err_fh:
        proc = subprocess.Popen(  # noqa: S603  # Why: fixed argv, this repository's own module entry point.
            command, env=child_env, stdout=out_fh, stderr=err_fh
        )
    return Worker(proc, stdout, stderr)


# ── reading the bodies' ledger and the schema ────────────────────────────


def _events(probe: Probe) -> list[dict[str, Any]]:
    if not probe.events.exists():
        return []
    entries: list[dict[str, Any]] = []
    for line in probe.events.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        try:
            entries.append(cast("dict[str, Any]", json.loads(line)))
        except json.JSONDecodeError as exc:
            raise AssertionError(f"corrupt ledger line ({len(line)}B): {line!r}") from exc
    return entries


def _of(
    entries: Sequence[dict[str, Any]],
    event: str,
    *,
    flow: JobId | str | None = None,
    key: str | None = None,
) -> list[dict[str, Any]]:
    return [
        entry
        for entry in entries
        if entry["event"] == event
        and (flow is None or entry.get("flow") == str(flow))
        and (key is None or entry.get("key") == key)
    ]


async def _wait_events(
    probe: Probe,
    predicate: Callable[[list[dict[str, Any]]], bool],
    *,
    description: str,
    fleet_: Fleet | None = None,
    budget_s: float = _SETTLE_S,
) -> list[dict[str, Any]]:
    """Wait for the ledger to satisfy *predicate*, failing at once if a worker
    died first — a crashed worker must never read as a slow one."""

    def _ready() -> bool:
        if fleet_ is not None:
            for dead in fleet_.unexpected_deaths():
                raise AssertionError(
                    f"a worker exited rc={dead.returncode} before {description}:\n{dead.output}"
                )
        return bool(predicate(_events(probe)))

    try:
        await wait_for_condition(
            _ready, description=description, timeout=budget_s, poll_interval=0.02
        )
    except AssertionError as exc:
        outputs = "\n".join(worker.output for worker in (fleet_.workers if fleet_ else ()))
        raise AssertionError(f"{exc}\n{outputs}") from None
    return _events(probe)


async def _create_run(
    pool: asyncpg.Pool,
    schema: str,
    compiled: Any,
    *,
    tenant: str | None = None,
    mode: str = "plain",
) -> JobId:
    """The run's rows through the runner's own ``create_flow`` — the production
    producer the fleet's dispatch claims."""
    inputs = {"tenant": tenant or "acme", "mode": mode}
    async with FlowRunner(compiled, pool, schema) as runner:
        return (await runner.create_flow(input=inputs)).flow_id


async def _seats(pool: asyncpg.Pool, schema: str, flow_id: JobId) -> list[tuple[str, int]]:
    """The run-coupled seats this run currently holds."""
    rows = await pool.fetch(
        f'SELECT bucket_name, slot_index FROM "{schema}".reservation_slots '
        "WHERE job_id = $1 AND held_by_worker_id IS NULL "
        "ORDER BY bucket_name, slot_index",
        flow_id,
    )
    return [(str(row["bucket_name"]), int(row["slot_index"])) for row in rows]


async def _row(pool: asyncpg.Pool, schema: str, job_id: JobId) -> asyncpg.Record:
    record = await pool.fetchrow(
        f"SELECT status::text AS status, attempt, snooze_count, rate_limit_blocked_count, "
        f"lock_expires_at, metadata, step_key, required_worker_schema, locked_by_worker "
        f'FROM "{schema}".jobs WHERE id = $1',
        job_id,
    )
    assert record is not None, f"no row {job_id}"
    return record


async def _root_status(pool: asyncpg.Pool, schema: str, flow_id: JobId) -> str:
    return str(await pool.fetchval(f'SELECT status FROM "{schema}".jobs WHERE id = $1', flow_id))


async def _maybe_node_row(
    pool: asyncpg.Pool, schema: str, flow_id: JobId, key: str
) -> asyncpg.Record | None:
    """The run's node row for *key*, or ``None`` before it materialises (a
    chain/fork child appears only once its emitter ran)."""
    return await pool.fetchrow(
        f"SELECT id, status::text AS status, attempt, snooze_count, rate_limit_blocked_count, "
        f'lock_expires_at, error_class FROM "{schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = $2",
        flow_id,
        key,
    )


async def _node_row(pool: asyncpg.Pool, schema: str, flow_id: JobId, key: str) -> asyncpg.Record:
    record = await _maybe_node_row(pool, schema, flow_id, key)
    assert record is not None, f"run {flow_id} has no node {key!r}"
    return record


async def _nodes(pool: asyncpg.Pool, schema: str, flow_id: JobId) -> list[asyncpg.Record]:
    return await pool.fetch(
        f'SELECT step_key, status::text AS status, attempt, error_class FROM "{schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key <> '__flow__' "
        "ORDER BY step_key",
        flow_id,
    )


async def _child_roots(pool: asyncpg.Pool, schema: str, flow_id: JobId) -> list[JobId]:
    rows = await pool.fetch(
        f"SELECT id FROM \"{schema}\".jobs WHERE step_key = '__flow__' "
        "AND metadata->>'parent_flow_id' = $1::text",
        str(flow_id),
    )
    return [JobId(row["id"]) for row in rows]


async def _wait(
    condition: Callable[[], Any],
    *,
    description: str,
    fleet_: Fleet | None = None,
    budget_s: float = _SETTLE_S,
) -> None:
    """Bounded poll of a durable observable, failing on a dead worker first."""

    async def _ready() -> bool:
        for worker in fleet_.unexpected_deaths() if fleet_ is not None else ():
            raise AssertionError(
                f"the worker exited rc={worker.returncode} before {description}:\n{worker.output}"
            )
        value = condition()
        return bool(await value) if asyncio.iscoroutine(value) else bool(value)

    try:
        await wait_for_condition(
            _ready, description=description, timeout=budget_s, poll_interval=0.05
        )
    except AssertionError as exc:
        outputs = "\n".join(worker.output for worker in (fleet_.workers if fleet_ else ()))
        raise AssertionError(f"{exc}\n{outputs}") from None


async def _wait_root(
    pool: asyncpg.Pool, schema: str, flow_id: JobId, status: str, *, fleet_: Fleet | None = None
) -> None:
    async def _reached() -> bool:
        return await _root_status(pool, schema, flow_id) == status

    try:
        await _wait(_reached, description=f"run {flow_id} reached {status!r}", fleet_=fleet_)
    except AssertionError as exc:
        raise AssertionError(
            f"{exc}\nroot={await _root_status(pool, schema, flow_id)!r} "
            f"nodes={[dict(row) for row in await _nodes(pool, schema, flow_id)]}"
        ) from None


async def _wait_no_seat(
    pool: asyncpg.Pool, schema: str, flow_id: JobId, *, fleet_: Fleet | None = None
) -> None:
    async def _free() -> bool:
        return not await _seats(pool, schema, flow_id)

    await _wait(_free, description=f"run {flow_id} released its run seats", fleet_=fleet_)


async def _wait_seat_held(
    pool: asyncpg.Pool, schema: str, flow_id: JobId, *, fleet_: Fleet | None = None
) -> None:
    async def _held() -> bool:
        return bool(await _seats(pool, schema, flow_id))

    await _wait(_held, description=f"run {flow_id} holds a run seat", fleet_=fleet_)


@pytest.fixture
def probe(
    module_pg_schema: ModulePgSchema, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> Probe:
    return _load_probe(tmp_path, module_pg_schema.schema_name, monkeypatch)


# ── the ledger's ordering assertions ─────────────────────────────────────


def _times(
    entries: Sequence[dict[str, Any]],
    event: str,
    *,
    flow: JobId | str | None = None,
    key: str | None = None,
) -> list[float]:
    return [float(entry["t"]) for entry in _of(entries, event, flow=flow, key=key)]


def _graph_span(entries: Sequence[dict[str, Any]], flow: JobId | str) -> tuple[float, float]:
    """The run's observed execution: its first body start to its last body end.

    A crashed attempt leaves a start with no end, so the span is the union —
    what matters here is that every observed body execution of one run sits
    inside it.
    """
    starts = _times(entries, "step_start", flow=flow)
    ends = _times(entries, "step_end", flow=flow)
    assert starts, f"run {flow} never executed a body: {_of(entries, 'step_start')}"
    assert ends, f"run {flow} never finished a body: {_of(entries, 'step_end')}"
    return min(starts), max(ends)


def _assert_serialised(
    entries: Sequence[dict[str, Any]],
    first: JobId,
    second: JobId,
    *,
    why: str,
) -> None:
    """Exactly one of the two runs' whole graph precedes the other's."""
    first_start, first_end = _graph_span(entries, first)
    second_start, second_end = _graph_span(entries, second)
    one_way = first_end <= second_start
    other_way = second_end <= first_start
    assert one_way or other_way, (
        f"runs {first} and {second} interleaved their graphs "
        f"({first_start:.3f}-{first_end:.3f} vs {second_start:.3f}-{second_end:.3f}) — "
        f"{why}"
    )


# ── serialization: one run owns its bucket from first node to root ───────


@pytest.mark.parametrize("max_concurrency", [4, 1], ids=["wide", "narrow"])
async def test_two_runs_of_one_static_bucket_never_interleave_their_graphs(
    probe: Probe,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    module_pg_schema: ModulePgSchema,
    max_concurrency: int,
) -> None:
    """Two runs of one ``run_reservations`` workflow on a ``slots=1`` static
    bucket execute strictly one after the other — at ``max_concurrency`` 4 (so
    the order cannot come from the worker's own slot count) and 1."""
    async with fleet(probe, module_pg_schema.pg_dsn) as running:
        running.start("serial", max_concurrency=max_concurrency)
        running.start("serial-peer", max_concurrency=max_concurrency)
        first = await _create_run(wf_pool, wf_schema, probe.compiled("serial"), mode="gate:first")
        await _wait_events(
            probe,
            lambda entries: bool(_of(entries, "gated", flow=first, key="first")),
            description="the first run holds the static bucket mid-body",
            fleet_=running,
        )
        second = await _create_run(wf_pool, wf_schema, probe.compiled("serial"))

        async def _second_denied() -> bool:
            row = await _maybe_node_row(wf_pool, wf_schema, second, "first")
            return row is not None and int(row["rate_limit_blocked_count"]) >= 1

        await _wait(
            _second_denied,
            description="the second run was claimed and denied by the first run's seat",
            fleet_=running,
        )
        probe.release(first, "first")
        await _wait_root(wf_pool, wf_schema, first, "succeeded", fleet_=running)
        await _wait_root(wf_pool, wf_schema, second, "succeeded", fleet_=running)
        await _wait_no_seat(wf_pool, wf_schema, first)
        await _wait_no_seat(wf_pool, wf_schema, second)

    entries = _events(probe)
    _assert_serialised(
        entries,
        first,
        second,
        why="run A's graph did not finish before run B's first node began",
    )
    # The witness: both runs really ran both steps, so the ordering means
    # something.
    for run in (first, second):
        assert len(_times(entries, "step_end", flow=run, key="second")) == 1


async def test_a_keyed_bucket_serialises_its_own_key_only(
    probe: Probe,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    module_pg_schema: ModulePgSchema,
) -> None:
    """One key's runs serialise; another key's run executes to completion while
    the first key is held — the per-tenant exclusion, never a global lock."""
    async with fleet(probe, module_pg_schema.pg_dsn) as running:
        running.start("keyed")
        running.start("keyed-peer")
        held = await _create_run(
            wf_pool, wf_schema, probe.compiled("keyed"), tenant="acme", mode="gate:first"
        )
        await _wait_events(
            probe,
            lambda entries: bool(_of(entries, "gated", flow=held, key="first")),
            description="the acme run holds its keyed bucket mid-body",
            fleet_=running,
        )
        same_key = await _create_run(
            wf_pool, wf_schema, probe.compiled("keyed"), tenant="acme", mode="gate:first"
        )
        other_key = await _create_run(
            wf_pool, wf_schema, probe.compiled("keyed"), tenant="globex", mode="gate:first"
        )
        await _wait_events(
            probe,
            lambda entries: bool(_of(entries, "gated", flow=other_key, key="first")),
            description="the globex run is admitted while acme is held",
            fleet_=running,
        )
        probe.release(other_key, "first")
        await _wait_root(wf_pool, wf_schema, other_key, "succeeded", fleet_=running)

        async def _same_key_denied() -> bool:
            row = await _maybe_node_row(wf_pool, wf_schema, same_key, "first")
            return row is not None and int(row["rate_limit_blocked_count"]) >= 1

        await _wait(
            _same_key_denied,
            description="the same-key waiter was claimed and denied by the held seat",
            fleet_=running,
        )
        held_gated = _times(_events(probe), "gated", flow=held, key="first")[0]
        other_span = _graph_span(_events(probe), other_key)
        assert other_span[0] > held_gated, (
            "the globex run only started after the acme run's body was released — "
            "the second key was blocked by the first"
        )
        probe.release(held, "first")
        await _wait_root(wf_pool, wf_schema, held, "succeeded", fleet_=running)
        await _wait_events(
            probe,
            lambda entries: bool(_of(entries, "gated", flow=same_key, key="first")),
            description="the second acme run is admitted after the first released",
            fleet_=running,
        )
        probe.release(same_key, "first")
        await _wait_root(wf_pool, wf_schema, same_key, "succeeded", fleet_=running)
        await _wait_no_seat(wf_pool, wf_schema, held)
        await _wait_no_seat(wf_pool, wf_schema, same_key)

    entries = _events(probe)
    _assert_serialised(entries, held, same_key, why="the acme bucket admitted a second acme run")
    same_key_gated = min(_times(entries, "gated", flow=same_key, key="first"))
    held_end = _graph_span(entries, held)[1]
    assert same_key_gated >= held_end, (
        "the second acme run was admitted before the first run's graph finished"
    )


async def test_a_keyed_bucket_serialises_even_on_a_single_slot_worker(
    probe: Probe,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The exclusion is the bucket's, not the worker's: with ONE consumer slot
    the same key's two runs still never interleave their graphs (a seat the
    single slot could not explain as an accident of occupancy)."""
    async with fleet(probe, module_pg_schema.pg_dsn) as running:
        running.start("keyed-narrow", max_concurrency=1)
        running.start("keyed-narrow-peer", max_concurrency=1)
        first = await _create_run(wf_pool, wf_schema, probe.compiled("keyed"), tenant="acme")
        second = await _create_run(wf_pool, wf_schema, probe.compiled("keyed"), tenant="acme")
        await _wait_root(wf_pool, wf_schema, first, "succeeded", fleet_=running)
        await _wait_root(wf_pool, wf_schema, second, "succeeded", fleet_=running)
        await _wait_no_seat(wf_pool, wf_schema, first)
        await _wait_no_seat(wf_pool, wf_schema, second)

    _assert_serialised(
        _events(probe),
        first,
        second,
        why="a single consumer slot let two runs of one key overlap",
    )


# ── crash: the seat outlives the worker, the run does not ────────────────


async def test_a_sigkill_leaves_the_seat_with_the_run_and_the_fleet_finishes_it(
    probe: Probe,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A worker killed mid-body holds nothing the run needs: the seat stays the
    live run's across lease expiry and reclaim, the surviving fleet re-runs the
    interrupted node, and only then does the waiting run start."""
    bucket = probe.buckets["serial"]
    async with fleet(probe, module_pg_schema.pg_dsn) as running:
        victim = running.start("crash-1")
        crashed = await _create_run(wf_pool, wf_schema, probe.compiled("serial"), mode="gate:first")
        await _wait_events(
            probe,
            lambda entries: bool(_of(entries, "gated", flow=crashed, key="first")),
            description="the run holds its seat mid-body",
            fleet_=running,
        )
        blocked = await _create_run(wf_pool, wf_schema, probe.compiled("serial"))
        assert await victim.kill() != 0  # SIGKILL: no hand-back, no clean exit

        # The seat is the LIVE RUN's, not the dead worker's: it is still held,
        # and the killed body left its node row locked until the lease lapses.
        assert await _seats(wf_pool, wf_schema, crashed) == [(bucket, 0)], (
            "the crash released the run's seat — a run two could then enter the bucket"
        )
        interrupted = await _node_row(wf_pool, wf_schema, crashed, "first")
        assert interrupted["status"] == "running" and interrupted["lock_expires_at"] is not None
        assert not _times(_events(probe), "step_start", flow=blocked), (
            "the waiting run started while the crashed run still owned the bucket"
        )

        async def _blocked_by_the_seat() -> bool:
            row = await _maybe_node_row(wf_pool, wf_schema, blocked, "first")
            return row is not None and int(row["rate_limit_blocked_count"]) >= 1

        async def _lease_expired() -> bool:
            return (
                await wf_pool.fetchval(
                    "SELECT clock_timestamp() >= $1", interrupted["lock_expires_at"]
                )
                is True
            )

        async def _recovery_claimed() -> bool:
            row = await _node_row(wf_pool, wf_schema, crashed, "first")
            return row["status"] == "running" and int(row["attempt"]) >= 2

        # Hold the crashed run's root lock until its rival has contended AND the
        # interrupted claim's lease has expired. The survivor can reclaim the
        # node, but its admission cannot take the root lock and finish the run
        # early: this proves the rival stayed on the seat across expiry/reclaim
        # instead of merely happening to be claimed after the recovery finished.
        async with wf_pool.acquire() as root_gate, root_gate.transaction():
            assert (
                await root_gate.fetchval(
                    f'SELECT 1 FROM "{wf_schema}".jobs WHERE id = $1 FOR UPDATE', crashed
                )
                == 1
            )
            survivor = running.start("crash-2")
            await _wait(
                _blocked_by_the_seat,
                description="the waiting run was claimed and denied by the held seat",
                fleet_=running,
            )
            await _wait(
                _lease_expired,
                description="the interrupted claim's lease expired with the rival still blocked",
                fleet_=running,
            )
            await _wait(
                _recovery_claimed,
                description="the survivor reclaimed the interrupted node",
                fleet_=running,
            )
            denials_at_reclaim = int(
                (await _node_row(wf_pool, wf_schema, blocked, "first"))["rate_limit_blocked_count"]
            )

            async def _blocked_after_reclaim() -> bool:
                row = await _node_row(wf_pool, wf_schema, blocked, "first")
                return int(row["rate_limit_blocked_count"]) > denials_at_reclaim

            await _wait(
                _blocked_after_reclaim,
                description="the rival was denied again after the survivor's reclaim",
                fleet_=running,
            )

        await _wait_root(wf_pool, wf_schema, crashed, "succeeded", fleet_=running)
        await _wait_root(wf_pool, wf_schema, blocked, "succeeded", fleet_=running)
        await _wait_no_seat(wf_pool, wf_schema, crashed)
        await _wait_no_seat(wf_pool, wf_schema, blocked)

    entries = _events(probe)
    rerun = _of(entries, "step_end", flow=crashed, key="first")
    assert [entry["attempt"] for entry in rerun] == [2], (
        f"the interrupted node was not re-run under a fresh attempt: {rerun}"
    )
    assert rerun[0]["pid"] == survivor.proc.pid, (
        "the crashed worker's process finished the run instead of the survivor"
    )
    _assert_serialised(
        entries,
        crashed,
        blocked,
        why="the waiting run's graph overlapped the crashed run's",
    )
    crashed_end = _graph_span(entries, crashed)[1]
    blocked_start = _graph_span(entries, blocked)[0]
    assert blocked_start >= crashed_end


# ── cancel: the seat follows the graph, never the claim ──────────────────


async def test_a_cancelled_body_keeps_the_seat_until_its_unwind_finishes(
    probe: Probe,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    module_pg_schema: ModulePgSchema,
    tmp_path: Path,
) -> None:
    """An operator cancel does not free the bucket out from under a body that
    is still unwinding: the seat is released only once the last body is gone,
    and the waiting run starts after that."""
    bucket = probe.buckets["serial"]
    async with fleet(
        probe, module_pg_schema.pg_dsn, TASKQ_PROBE_UNWIND=os.fspath(tmp_path)
    ) as running:
        running.start("cancel-unwind")
        cancelled = await _create_run(
            wf_pool, wf_schema, probe.compiled("serial"), mode="park:first"
        )
        await _wait_events(
            probe,
            lambda entries: bool(_of(entries, "parked", flow=cancelled, key="first")),
            description="the run's body is running and parked on its cancellation",
            fleet_=running,
        )
        blocked = await _create_run(wf_pool, wf_schema, probe.compiled("serial"))
        assert (
            await cancel_workflow_run(
                wf_pool,
                schema=wf_schema,
                flow_id=cancelled,
                reason="acceptance: cancel while running",
                principal="pytest",
            )
            >= 1
        )
        await _wait_events(
            probe,
            lambda entries: bool(_of(entries, "cancel_observed", flow=cancelled, key="first")),
            description="the body observed the operator's cancel",
            fleet_=running,
        )

        async def _blocked_by_the_seat() -> bool:
            row = await _maybe_node_row(wf_pool, wf_schema, blocked, "first")
            return row is not None and int(row["rate_limit_blocked_count"]) >= 1

        await _wait(
            _blocked_by_the_seat,
            description="the rival contended while the cancelled body was unwinding",
            fleet_=running,
        )
        assert await _root_status(wf_pool, wf_schema, cancelled) == "cancelled"
        assert await _seats(wf_pool, wf_schema, cancelled) == [(bucket, 0)], (
            "the cancel freed the seat while the cancelled body was still unwinding"
        )
        assert not _times(_events(probe), "step_start", flow=blocked), (
            "the waiting run entered the bucket during the cancelled body's unwind"
        )

        probe.unwind(cancelled)
        await _wait_events(
            probe,
            lambda entries: bool(_of(entries, "unwound", flow=cancelled)),
            description="the cancelled body finished unwinding",
            fleet_=running,
        )
        unwound_at = max(_times(_events(probe), "unwound", flow=cancelled))
        await _wait_no_seat(wf_pool, wf_schema, cancelled, fleet_=running)
        await _wait_root(wf_pool, wf_schema, blocked, "succeeded", fleet_=running)

    blocked_start = _graph_span(_events(probe), blocked)[0]
    assert blocked_start >= unwound_at, (
        "the waiting run started before the cancelled body finished unwinding"
    )


async def test_cancelling_a_resting_run_frees_its_seat_in_the_cancel(
    probe: Probe,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A run that is only holding a bucket while a node waits on a human holds
    no body: the cancel releases the seat in its own transaction, so the waiting
    run is admitted without waiting on any lease."""
    async with fleet(probe, module_pg_schema.pg_dsn) as running:
        running.start("cancel-held")
        resting = await _create_run(wf_pool, wf_schema, probe.compiled("serial"), mode="hold:first")
        await _wait_events(
            probe,
            lambda entries: bool(_of(entries, "holding", flow=resting, key="first")),
            description="the run's node is waiting on a human",
            fleet_=running,
        )
        await _wait_seat_held(wf_pool, wf_schema, resting)

        async def _hold_is_durable() -> bool:
            row = await wf_pool.fetchrow(
                f"SELECT status::text AS status, metadata ? 'hold' AS hold_stamped "
                f'FROM "{wf_schema}".jobs '
                "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'first'",
                resting,
            )
            if row is None or row["status"] != "pending" or not row["hold_stamped"]:
                return False
            return (
                await wf_pool.fetchval(
                    f'SELECT EXISTS (SELECT 1 FROM "{wf_schema}".wf_signals '
                    "WHERE workflow_id = $1 AND status = 'held' AND resolved_at IS NULL)",
                    resting,
                )
                is True
            )

        # The body's "holding" note precedes the hold mint: until the mint's
        # own transaction has parked the node off its lease (pending,
        # hold-stamped, standing held-signal row), the node is still running
        # under a live lease and the coupled-cancel barrier withholds the
        # release by design — a hold, not a leak.
        await _wait(
            _hold_is_durable,
            description="the run's hold is durable (the node parked onto its hold)",
            fleet_=running,
        )
        blocked = await _create_run(wf_pool, wf_schema, probe.compiled("serial"))
        await cancel_workflow_run(
            wf_pool,
            schema=wf_schema,
            flow_id=resting,
            reason="acceptance: cancel a held run",
            principal="pytest",
        )
        seats = await _seats(wf_pool, wf_schema, resting)
        assert seats == [], (
            "the cancel did not release the seat of a run with no body running "
            f"(node={dict(await _node_row(wf_pool, wf_schema, resting, 'first'))})"
        )
        await _wait_root(wf_pool, wf_schema, blocked, "succeeded", fleet_=running)


async def test_a_crash_mid_unwind_frees_the_seat_at_the_lease_expiry(
    probe: Probe,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    module_pg_schema: ModulePgSchema,
    tmp_path: Path,
) -> None:
    """The drain's hand-back waits for the body to unwind, and that wait is a
    LEASE: a worker killed inside its unwind leaves the node running under a
    live lease, so the seat stays the run's until ``lock_expires_at`` — the
    barrier the cooperative cancel promises, bounded by the clock."""
    async with fleet(
        probe,
        module_pg_schema.pg_dsn,
        # The body keeps unwinding until a file no test here creates: the drain
        # can never finish its hand-back while the run still owns its seat.
        TASKQ_PROBE_UNWIND=os.fspath(tmp_path),
    ) as running:
        victim = running.start("cancel-crash")
        cancelled = await _create_run(
            wf_pool, wf_schema, probe.compiled("serial"), mode="park:first"
        )
        await _wait_events(
            probe,
            lambda entries: bool(_of(entries, "parked", flow=cancelled, key="first")),
            description="the run's body is running",
            fleet_=running,
        )
        blocked = await _create_run(wf_pool, wf_schema, probe.compiled("serial"))

        async def _blocked_by_the_seat() -> bool:
            row = await _maybe_node_row(wf_pool, wf_schema, blocked, "first")
            return row is not None and int(row["rate_limit_blocked_count"]) >= 1

        # The producer stops taking new rows as soon as SIGTERM lands, so the
        # rival must contend before the drain begins; after that point only the
        # already-claimed body can still be unwinding.
        await _wait(
            _blocked_by_the_seat,
            description="the rival contended before the drain began",
            fleet_=running,
        )
        victim.proc.terminate()  # the SIGTERM drain begins
        await _wait_events(
            probe,
            lambda entries: bool(_of(entries, "cancel_observed", flow=cancelled)),
            description="the drain cancelled the body and the body began unwinding",
            fleet_=running,
        )
        assert await victim.kill() != 0  # SIGKILL mid-unwind: the hand-back never commits

        interrupted = await _node_row(wf_pool, wf_schema, cancelled, "first")
        assert interrupted["status"] == "running", dict(interrupted)
        lease = interrupted["lock_expires_at"]
        assert lease is not None
        assert await wf_pool.fetchval("SELECT clock_timestamp() < $1", lease) is True

        assert await _seats(wf_pool, wf_schema, cancelled), (
            "the seat was freed before the dead body's lease lapsed"
        )

        running.start("cancel-crash-2")
        await _wait_no_seat(wf_pool, wf_schema, cancelled, fleet_=running)
        assert await wf_pool.fetchval("SELECT clock_timestamp() >= $1", lease) is True, (
            "the seat was freed before the lease expiry that authorises the release"
        )
        await _wait_root(wf_pool, wf_schema, blocked, "succeeded", fleet_=running)


# ── drain: SIGTERM hands the node back, the run keeps its seat ───────────


async def test_a_sigterm_drain_keeps_the_seat_across_a_zero_worker_gap(
    probe: Probe,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The drain interrupts the node without judging it: the run keeps its seat
    while no worker is running at all, the restarted worker finishes the run,
    and the waiting run starts only after it."""
    bucket = probe.buckets["serial"]
    async with fleet(probe, module_pg_schema.pg_dsn) as running:
        draining = running.start("drain-1")
        interrupted = await _create_run(
            wf_pool, wf_schema, probe.compiled("serial"), mode="gate:first"
        )
        await _wait_events(
            probe,
            lambda entries: bool(_of(entries, "gated", flow=interrupted, key="first")),
            description="the run holds its seat mid-body",
            fleet_=running,
        )
        blocked = await _create_run(wf_pool, wf_schema, probe.compiled("serial"))

        async def _blocked_by_the_seat() -> bool:
            row = await _maybe_node_row(wf_pool, wf_schema, blocked, "first")
            return row is not None and int(row["rate_limit_blocked_count"]) >= 1

        await _wait(
            _blocked_by_the_seat,
            description="the rival contended before the drain began",
            fleet_=running,
        )
        assert await draining.terminate() == 0, "the SIGTERM path did not exit cleanly"

        node = await _node_row(wf_pool, wf_schema, interrupted, "first")
        assert node["status"] == "pending", (
            f"the drain judged the interrupted node instead of handing it back: {node}"
        )
        assert node["attempt"] == 1, "the drain spent a retry budget on the interruption"
        assert await _root_status(wf_pool, wf_schema, interrupted) == "running"
        assert await _seats(wf_pool, wf_schema, interrupted) == [(bucket, 0)], (
            "the drain released the live run's seat"
        )
        # The zero-worker gap: nothing in the fleet is running or claimable.
        assert not _times(_events(probe), "step_start", flow=blocked)

        # The restarted worker carries no gate: the resume and the waiting run
        # execute their bodies outright.
        survivor = running.start("drain-2")
        await _wait_root(wf_pool, wf_schema, interrupted, "succeeded", fleet_=running)
        await _wait_root(wf_pool, wf_schema, blocked, "succeeded", fleet_=running)
        await _wait_no_seat(wf_pool, wf_schema, interrupted)

    entries = _events(probe)
    resumed = _of(entries, "step_end", flow=interrupted, key="first")
    assert [entry["attempt"] for entry in resumed] == [2]
    assert resumed[0]["pid"] == survivor.proc.pid
    _assert_serialised(entries, interrupted, blocked, why="the drain let the waiter in early")


# ── retry ladder, human hold, exhaustion and the manual resume ───────────


async def test_the_seat_survives_a_retry_ladder_and_a_human_hold(
    probe: Probe,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A node that fails twice, then waits on a human and then on the clock
    never costs its run the bucket: the seat is held across the retry backoff,
    the human hold and the pending timer, and the run completes once both waits
    resolve."""
    bucket = probe.buckets["ladder"]
    async with fleet(
        probe,
        module_pg_schema.pg_dsn,
        TASKQ_PROBE_FAIL_KEY="flaky",
        TASKQ_PROBE_FAIL_ATTEMPTS="2",
    ) as running:
        running.start("ladder")
        run = await _create_run(
            wf_pool, wf_schema, probe.compiled("ladder"), mode="hold:hold,timer:nap"
        )
        await _wait_events(
            probe,
            lambda entries: bool(_of(entries, "failing", flow=run, key="flaky")),
            description="the node's first attempt failed and the run is backing off",
            fleet_=running,
        )
        assert await _seats(wf_pool, wf_schema, run) == [(bucket, 0)], (
            "the retry backoff released the run's seat"
        )
        waiter = await _create_run(wf_pool, wf_schema, probe.compiled("ladder"))
        await _wait_events(
            probe,
            lambda entries: bool(_of(entries, "holding", flow=run, key="hold")),
            description="the run's second node is waiting on a human",
            fleet_=running,
        )
        assert await _seats(wf_pool, wf_schema, run) == [(bucket, 0)], (
            "the human hold released the run's seat"
        )
        client = HitlClient(wf_pool, wf_schema)
        holds: list[Any] = []

        async def _held() -> bool:
            nonlocal holds
            holds = await client.list(run=run)
            return bool(holds)

        await _wait(_held, description="the run's hold is a row", fleet_=running)
        assert {hold.node_key for hold in holds} == {"hold"}, holds

        async def _waiter_denied() -> bool:
            row = await _maybe_node_row(wf_pool, wf_schema, waiter, "flaky")
            return row is not None and int(row["rate_limit_blocked_count"]) >= 1

        await _wait(
            _waiter_denied,
            description="the competitor contended while the first run rested on its human hold",
            fleet_=running,
        )
        for hold in holds:
            await client.resolve(hold.hold_id, {"verdict": "approved"})
        # The clock's hold takes the node's slot exactly as the human's did; the
        # run's own seat is still the run's while the timer is pending.
        await _wait_events(
            probe,
            lambda entries: bool(_of(entries, "timing", flow=run, key="nap")),
            description="the run's third node is waiting on the clock",
            fleet_=running,
        )
        assert await _seats(wf_pool, wf_schema, run) == [(bucket, 0)], (
            "the pending timer released the run's seat"
        )
        await _wait_root(wf_pool, wf_schema, run, "succeeded", fleet_=running)
        await _wait_root(wf_pool, wf_schema, waiter, "succeeded", fleet_=running)
        await _wait_no_seat(wf_pool, wf_schema, run)
        await _wait_no_seat(wf_pool, wf_schema, waiter)

    entries = _events(probe)
    _assert_serialised(
        entries,
        run,
        waiter,
        why="a retry, human hold or timer let the competing run enter the bucket",
    )
    assert [entry["attempt"] for entry in _of(entries, "failing", flow=run)] == [1, 2]
    assert [entry["attempt"] for entry in _of(entries, "step_end", flow=run, key="flaky")] == [3]
    delivered = _of(entries, "delivered", flow=run, key="hold")
    assert [(entry["verdict"], entry["expired"]) for entry in delivered] == [("approved", False)]
    woken = _of(entries, "woken", flow=run, key="nap")
    assert [entry["fired_by"] for entry in woken] == ["timer"], (
        "the timer's own wake is what resumed the run"
    )


async def test_an_exhausted_run_hands_its_seat_over_and_a_manual_retry_waits(
    probe: Probe,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    module_pg_schema: ModulePgSchema,
) -> None:
    """An exhausted run releases the bucket to the next run, and the operator's
    ``retry_workflow_node`` re-acquires it only after that run has finished."""
    bucket = probe.buckets["exhaust"]
    async with fleet(
        probe,
        module_pg_schema.pg_dsn,
        TASKQ_PROBE_FAIL_KEY="boom",
        TASKQ_PROBE_FAIL_ATTEMPTS="3",
    ) as running:
        running.start("exhaust")
        exhausted = await _create_run(wf_pool, wf_schema, probe.compiled("exhaust"))
        await _wait_root(wf_pool, wf_schema, exhausted, "failed", fleet_=running)
        await _wait_no_seat(wf_pool, wf_schema, exhausted, fleet_=running)

        holder = await _create_run(
            wf_pool, wf_schema, probe.compiled("exhaust_retry"), mode="gate:work"
        )
        await _wait_events(
            probe,
            lambda entries: bool(_of(entries, "gated", flow=holder, key="work")),
            description="the next run took the exhausted run's bucket",
            fleet_=running,
        )
        assert await _seats(wf_pool, wf_schema, holder) == [(bucket, 0)]

        assert (
            await retry_workflow_node(
                wf_pool,
                schema=wf_schema,
                flow_id=exhausted,
                node_key="boom",
                reason="acceptance: manual resume",
                principal="pytest",
            )
            == 1
        )

        async def _denied() -> bool:
            row = await _maybe_node_row(wf_pool, wf_schema, exhausted, "boom")
            return row is not None and int(row["rate_limit_blocked_count"]) >= 1

        await _wait(
            _denied,
            description="the resumed node was claimed and denied by the occupying run",
            fleet_=running,
        )
        assert not _times(_events(probe), "step_end", flow=exhausted), (
            "the resumed node ran while the other run still owned the bucket"
        )

        probe.release(holder, "work")
        await _wait_root(wf_pool, wf_schema, holder, "succeeded", fleet_=running)
        await _wait_root(wf_pool, wf_schema, exhausted, "succeeded", fleet_=running)
        await _wait_no_seat(wf_pool, wf_schema, exhausted)

    entries = _events(probe)
    resumed = _times(entries, "step_end", flow=exhausted, key="boom")
    assert resumed, "the resumed node never ran"
    holder_end = _graph_span(entries, holder)[1]
    assert min(resumed) >= holder_end, (
        "the resumed node re-acquired the bucket before the holding run finished"
    )


# ── contention: opposite bucket orders, parallel entries, claim headroom ─


async def test_opposite_order_multi_bucket_runs_never_deadlock(
    probe: Probe,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Two workflows declaring the same two buckets in opposite order take them
    under the canonical lock order: both complete on their first attempt, and a
    second round re-acquires the released buckets cleanly."""
    async with fleet(probe, module_pg_schema.pg_dsn) as running:
        running.start("multi")
        for _round in range(2):
            ab = await _create_run(wf_pool, wf_schema, probe.compiled("multi_ab"))
            ba = await _create_run(wf_pool, wf_schema, probe.compiled("multi_ba"))
            await _wait_root(wf_pool, wf_schema, ab, "succeeded", fleet_=running)
            await _wait_root(wf_pool, wf_schema, ba, "succeeded", fleet_=running)
            await _wait_no_seat(wf_pool, wf_schema, ab)
            await _wait_no_seat(wf_pool, wf_schema, ba)
            for run in (ab, ba):
                for node in await _nodes(wf_pool, wf_schema, run):
                    assert node["attempt"] == 1 and node["error_class"] is None, (
                        f"a node of run {run} paid for a lock-order collision: {dict(node)}"
                    )


async def test_a_released_seat_is_taken_by_the_waiting_run_without_clobbering(
    probe: Probe,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A release and the next run's acquisition race on real rows: the waiter's
    fresh seat survives the finished run's release doors, and both waiters run
    strictly one after the other — a release that cleared a newer holder would
    let the second waiter in beside the first."""
    async with fleet(probe, module_pg_schema.pg_dsn) as running:
        running.start("handoff")
        holder = await _create_run(wf_pool, wf_schema, probe.compiled("serial"), mode="gate:first")
        await _wait_events(
            probe,
            lambda entries: bool(_of(entries, "gated", flow=holder, key="first")),
            description="the holder run owns the bucket",
            fleet_=running,
        )
        waiters = [
            await _create_run(wf_pool, wf_schema, probe.compiled("serial")) for _ in range(2)
        ]

        async def _both_waiters_denied() -> bool:
            for run in waiters:
                row = await _maybe_node_row(wf_pool, wf_schema, run, "first")
                if row is None or int(row["rate_limit_blocked_count"]) < 1:
                    return False
            return True

        await _wait(
            _both_waiters_denied,
            description="both rivals contended before the holder released",
            fleet_=running,
        )
        probe.release(holder, "first")
        for run in [holder, *waiters]:
            await _wait_root(wf_pool, wf_schema, run, "succeeded", fleet_=running)
        for run in [holder, *waiters]:
            await _wait_no_seat(wf_pool, wf_schema, run)

    entries = _events(probe)
    for first, second in (
        (holder, waiters[0]),
        (holder, waiters[1]),
        (waiters[0], waiters[1]),
    ):
        _assert_serialised(
            entries,
            first,
            second,
            why="a hand-off let two runs of one bucket overlap",
        )
    # The witness: three complete graphs actually ran (the ordering above would
    # be vacuous over runs that never executed).
    for run in [holder, *waiters]:
        assert len(_times(entries, "step_end", flow=run, key="second")) == 1


async def test_parallel_entry_steps_share_one_run_seat(
    probe: Probe,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A ``slots=2`` bucket still gives one run ONE seat: both entry steps run
    at the same time under the single hold, and the join finishes the graph."""
    bucket = probe.buckets["parallel"]
    async with fleet(probe, module_pg_schema.pg_dsn) as running:
        running.start("parallel")
        run = await _create_run(
            wf_pool, wf_schema, probe.compiled("parallel"), mode="gate:left+right"
        )
        await _wait_events(
            probe,
            lambda entries: bool(
                _of(entries, "gated", flow=run, key="left")
                and _of(entries, "gated", flow=run, key="right")
            ),
            description="both entry steps of the run are executing at once",
            fleet_=running,
        )
        assert await _seats(wf_pool, wf_schema, run) == [(bucket, 0)], (
            "one run took more than one seat of its own bucket"
        )
        probe.release(run, "left")
        probe.release(run, "right")
        await _wait_root(wf_pool, wf_schema, run, "succeeded", fleet_=running)
        await _wait_no_seat(wf_pool, wf_schema, run)

    entries = _events(probe)
    assert _times(entries, "step_end", flow=run, key="join"), "the join never ran"
    left_end = max(_times(entries, "step_end", flow=run, key="left"))
    join_start = min(_times(entries, "step_start", flow=run, key="join"))
    assert join_start >= left_end


async def test_a_run_coupled_hold_never_starves_the_workflow_claim_headroom(
    probe: Probe,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A run's hold is stamped with no worker lease, so it must never zero the
    claim-time ``wf`` headroom: the competing run's node is still CLAIMED and
    denied by the acquire — not starved at the dispatch gate — and runs once the
    bucket frees."""
    async with fleet(probe, module_pg_schema.pg_dsn) as running:
        running.start("headroom")
        holder = await _create_run(
            wf_pool, wf_schema, probe.compiled("headroom_holder"), mode="gate:hold"
        )
        await _wait_events(
            probe,
            lambda entries: bool(_of(entries, "gated", flow=holder, key="hold")),
            description="the holder run owns the whole bucket",
            fleet_=running,
        )
        await _wait_seat_held(wf_pool, wf_schema, holder)
        starved = await _create_run(wf_pool, wf_schema, probe.compiled("vanilla"))

        async def _claimed_and_denied() -> bool:
            row = await _node_row(wf_pool, wf_schema, starved, "work")
            return row["status"] != "pending" and int(row["rate_limit_blocked_count"]) >= 1

        await _wait(
            _claimed_and_denied,
            description="the competing run's node was claimed and denied by the acquire",
            fleet_=running,
        )
        probe.release(holder, "hold")
        await _wait_root(wf_pool, wf_schema, holder, "succeeded", fleet_=running)
        await _wait_root(wf_pool, wf_schema, starved, "succeeded", fleet_=running)


async def test_a_contended_waiter_parks_as_a_capacity_denial_on_the_ladder(
    probe: Probe,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A waiter denied the run's seat parks as a CAPACITY denial on the capped
    ladder: the wait tallies ``rate_limit_blocked_count`` (never the
    actor-requested ``snooze_count``), and the row is re-armed at a FUTURE
    instant — the ladder's rung, not an immediate re-attempt. (The absence of
    the step-level local retry spin inside one denial is vetoed deterministically
    at the gate, where that helper is a named seam.)"""
    async with fleet(probe, module_pg_schema.pg_dsn) as running:
        running.start("churn")
        holder = await _create_run(wf_pool, wf_schema, probe.compiled("serial"), mode="gate:first")
        await _wait_events(
            probe,
            lambda entries: bool(_of(entries, "gated", flow=holder, key="first")),
            description="the holder run owns the bucket",
            fleet_=running,
        )
        waiter = await _create_run(wf_pool, wf_schema, probe.compiled("serial"))

        async def _parked() -> bool:
            row = await _maybe_node_row(wf_pool, wf_schema, waiter, "first")
            return row is not None and int(row["rate_limit_blocked_count"]) >= 1

        await _wait(_parked, description="the waiter's first denial", fleet_=running)

        row = await _node_row(wf_pool, wf_schema, waiter, "first")
        assert int(row["snooze_count"]) == 0, (
            "a capacity denial was counted as an actor-requested snooze"
        )
        assert row["status"] == "scheduled", (
            f"the denied waiter was not parked for a later attempt: {dict(row)}"
        )
        # The park's instant is the LADDER's rung, ahead of the database clock —
        # an immediate re-attempt would leave the row due now.
        ahead = await wf_pool.fetchval(
            f'SELECT scheduled_at > clock_timestamp() FROM "{wf_schema}".jobs WHERE id = $1',
            row["id"],
        )
        assert ahead is True, "the denied waiter's re-attempt was not deferred"
        probe.release(holder, "first")
        await _wait_root(wf_pool, wf_schema, waiter, "succeeded", fleet_=running)


# ── nested spawn: the ancestor conflict, its bounds and its escapes ──────


async def _wait_children(
    pool: asyncpg.Pool,
    schema: str,
    flow_id: JobId,
    count: int,
    *,
    fleet_: Fleet | None = None,
) -> list[JobId]:
    async def _ready() -> bool:
        return len(await _child_roots(pool, schema, flow_id)) == count

    try:
        await _wait(
            _ready,
            description=f"run {flow_id} has {count} child run(s)",
            fleet_=fleet_,
        )
    except AssertionError as exc:
        rows = await pool.fetch(
            f"SELECT step_key, status::text AS status, error_class, error_message "
            f"FROM \"{schema}\".jobs WHERE (metadata->>'flow_id')::uuid = $1",
            flow_id,
        )
        raise AssertionError(f"{exc}\nnodes={[dict(row) for row in rows]}") from None
    return await _child_roots(pool, schema, flow_id)


async def _ancestor_depth(pool: asyncpg.Pool, schema: str, flow_id: JobId) -> int:
    """How many live ancestors this run has, walked through the parent links."""
    depth = await pool.fetchval(
        f"""
        WITH RECURSIVE chain AS (
            SELECT id, metadata->>'parent_flow_id' AS parent_text, 0 AS depth
            FROM "{schema}".jobs WHERE id = $1
            UNION ALL
            SELECT parent.id, parent.metadata->>'parent_flow_id', chain.depth + 1
            FROM chain
            JOIN "{schema}".jobs parent ON parent.id::text = chain.parent_text
            WHERE chain.depth < 64
        )
        SELECT max(depth) FROM chain
        """,
        flow_id,
    )
    return int(depth or 0)


async def test_a_spawn_refuses_a_child_that_would_acquire_the_ancestors_bucket(
    probe: Probe,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The spawn door refuses a child whose own run-level or static step
    reservation intersects the live ancestor's bucket — before the child's root
    row exists — so the self-deadlock is never created in the first place."""
    async with fleet(probe, module_pg_schema.pg_dsn, TASKQ_PROBE_SPAWN_MODE="refuse") as running:
        running.start("spawn-refuse")
        parent = await _create_run(wf_pool, wf_schema, probe.compiled("spawn_parent_static"))
        await _wait_root(wf_pool, wf_schema, parent, "succeeded", fleet_=running)

    entries = _events(probe)
    outcomes = _of(entries, "spawn_outcomes", flow=parent)
    assert outcomes, "the spawn body never reported its attempts"
    assert outcomes[0]["outcomes"] == [
        "spawn_child_static_run:conflict",
        "spawn_child_static_step:conflict",
    ], outcomes[0]
    assert await _child_roots(wf_pool, wf_schema, parent) == [], (
        "a refused spawn still minted the child run's rows"
    )


async def test_an_ancestor_held_bucket_fails_the_live_child_and_wakes_the_join(
    probe: Probe,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The runtime half: a child whose step reservation only resolves mid-run
    is claimed, denied, and proven a structural deadlock — it fails with the
    typed class instead of snooze-looping, and the parent's unbounded join is
    woken with ``ChildFailed`` rather than deadlocking with it."""
    async with fleet(
        probe,
        module_pg_schema.pg_dsn,
        TASKQ_PROBE_SPAWN_MODE="wait",
        TASKQ_PROBE_CHILD_TENANT="acme",
    ) as running:
        capable_worker = running.start("spawn-deadlock")
        parent = await _create_run(
            wf_pool, wf_schema, probe.compiled("spawn_parent_keyed"), tenant="acme"
        )
        children = await _wait_children(wf_pool, wf_schema, parent, 1, fleet_=running)
        child = children[0]

        async def _child_failed() -> bool:
            row = await _maybe_node_row(wf_pool, wf_schema, child, "record")
            return row is not None and row["status"] == "failed"

        await _wait(
            _child_failed,
            description="the child's dynamically resolved step failed deterministically",
            fleet_=running,
        )
        denied = await _node_row(wf_pool, wf_schema, child, "record")
        assert denied["error_class"] == "RunReservationAncestorConflictError", dict(denied)
        assert int(denied["snooze_count"]) == 0, (
            "the structural deadlock was parked as ordinary contention — it would loop forever"
        )

        # The descendant capability fence: the child inherits its guarded
        # ancestor's floor even though it declares no run_reservations.
        child_root = await _row(wf_pool, wf_schema, child)
        assert child_root["required_worker_schema"] == WORKFLOW_EXECUTION_SCHEMA

        await _wait_root(wf_pool, wf_schema, parent, "succeeded", fleet_=running)

        # A pre-upgrade worker cannot claim the guarded descendant's rows. Stop
        # the capable worker while the fleet is still up — teardown's own
        # SIGTERM would end it gracefully first — and reopen the failed record
        # so a PENDING guarded row — not an already-terminal one no worker
        # could claim anyway — meets the trigger.
        assert await capable_worker.kill() != 0

    entries = _events(probe)
    joined = _of(entries, "joined", flow=parent, key="spawn")
    assert [entry["outcome"] for entry in joined] == ["ChildFailed"], (
        f"the parent's join was not woken by the child's failure: {joined}"
    )

    assert (
        await retry_workflow_node(
            wf_pool,
            schema=wf_schema,
            flow_id=child,
            node_key="record",
            reason="acceptance: probe the descendant capability fence",
            principal="pytest",
        )
        == 1
    )
    schema_two = JobId(new_uuid())
    await wf_pool.execute(
        f'INSERT INTO "{wf_schema}".workers (id, hostname, pid, queues, metadata) '
        "VALUES ($1, 'pre-upgrade', 1, '{default}', $2::jsonb)",
        schema_two,
        json.dumps({"workflow_execution": True, "workflow_execution_schema": 2}),
    )
    from taskq.backend._dispatch_sql import DISPATCH_STRICT_FIFO_SQL, dispatch_batch

    with pytest.raises(asyncpg.PostgresError) as refused:
        await dispatch_batch(
            wf_pool,
            sql=DISPATCH_STRICT_FIFO_SQL.format(schema=wf_schema),
            queues=["default"],
            limit_n=10,
            worker_id=schema_two,
            lock_lease=timedelta(seconds=30),
        )
    assert refused.value.sqlstate == "WF001"
    assert (await _node_row(wf_pool, wf_schema, child, "record"))["status"] == "pending"

    # … and the in-process driver refuses the guarded run outright.
    with pytest.raises(WorkflowWorkerCapabilityError):
        await FlowRunner(probe.compiled("spawn_child_keyed"), wf_pool, wf_schema).drive(
            child, execute=True
        )


async def test_a_disjoint_child_key_under_the_same_ancestor_runs_to_completion(
    probe: Probe,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A child whose dynamically resolved key is NOT the ancestor's held key is
    ordinary work: it acquires its own bucket and the parent joins its result."""
    async with fleet(
        probe,
        module_pg_schema.pg_dsn,
        TASKQ_PROBE_SPAWN_MODE="wait",
        TASKQ_PROBE_CHILD_TENANT="globex",
    ) as running:
        running.start("spawn-disjoint")
        parent = await _create_run(
            wf_pool, wf_schema, probe.compiled("spawn_parent_keyed"), tenant="acme"
        )
        children = await _wait_children(wf_pool, wf_schema, parent, 1, fleet_=running)
        child = children[0]
        await _wait_root(wf_pool, wf_schema, parent, "succeeded", fleet_=running)
        assert await _root_status(wf_pool, wf_schema, child) == "succeeded"
        work = await _node_row(wf_pool, wf_schema, child, "record")
        assert work["error_class"] is None, dict(work)

    joined = _of(_events(probe), "joined", flow=parent, key="spawn")
    assert [entry["outcome"] for entry in joined] == ["ChildOk"], joined


async def test_the_deadlock_walk_reaches_an_ancestor_beyond_the_spawn_depth_cap(
    probe: Probe,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A chain deeper than the default spawn-depth cap still proves the
    deadlock: the conflicting ancestor sits past the cap, so a walk truncated
    there would call this ordinary contention and wait forever."""
    async with fleet(
        probe,
        module_pg_schema.pg_dsn,
        TASKQ_PROBE_SPAWN_MODE="chain",
        TASKQ_PROBE_CHILD_TENANT="acme",
    ) as running:
        running.start("spawn-chain", max_concurrency=8)
        root = await _create_run(
            wf_pool, wf_schema, probe.compiled("spawn_parent_keyed"), tenant="acme"
        )

        async def _deep_conflict() -> bool:
            found = await wf_pool.fetchval(
                f"SELECT count(*) FROM \"{wf_schema}\".jobs WHERE step_key = 'record' "
                "AND error_class = 'RunReservationAncestorConflictError'"
            )
            return bool(found)

        await _wait(
            _deep_conflict,
            description="the deep descendant failed with the ancestor conflict",
            fleet_=running,
        )
        deepest = await wf_pool.fetchval(
            f"SELECT (metadata->>'flow_id')::uuid FROM \"{wf_schema}\".jobs "
            "WHERE step_key = 'record' AND error_class = 'RunReservationAncestorConflictError'"
        )
        assert deepest is not None
        depth = await _ancestor_depth(wf_pool, wf_schema, JobId(deepest))
        assert depth > DEFAULT_SPAWN_MAX_DEPTH, (
            f"the conflicting ancestor was only {depth} hops up — the walk was never "
            "tested past the default cap"
        )
        # The chain above it unwinds one join at a time; the operator's cancel is
        # the bounded way to end a chain this deep without waiting on every hop.
        await cancel_workflow_run(
            wf_pool,
            schema=wf_schema,
            flow_id=root,
            reason="acceptance: deep chain proof complete",
            principal="pytest",
        )
        await _wait_root(wf_pool, wf_schema, root, "cancelled", fleet_=running)


async def test_a_fire_and_forget_child_waits_for_the_ancestors_release(
    probe: Probe,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A child the parent never joins is ordinary contention: it waits while the
    parent holds the bucket and runs as soon as the parent finishes."""
    async with fleet(
        probe,
        module_pg_schema.pg_dsn,
        TASKQ_PROBE_SPAWN_MODE="fire_forget",
        TASKQ_PROBE_CHILD_TENANT="acme",
        TASKQ_PROBE_HOLD_PARENT_UNTIL="released",
    ) as running:
        running.start("spawn-fire-forget")
        parent = await _create_run(
            wf_pool, wf_schema, probe.compiled("spawn_parent_keyed"), tenant="acme"
        )
        await _wait_events(
            probe,
            lambda entries: bool(_of(entries, "gated", flow=parent, key="spawn")),
            description="the parent holds its bucket with the child already spawned",
            fleet_=running,
        )
        children = await _child_roots(wf_pool, wf_schema, parent)
        assert len(children) == 1
        child = children[0]

        async def _denied() -> bool:
            row = await _maybe_node_row(wf_pool, wf_schema, child, "record")
            return row is not None and int(row["rate_limit_blocked_count"]) >= 1

        await _wait(
            _denied,
            description="the child was claimed and denied while the ancestor held the bucket",
            fleet_=running,
        )
        assert not _times(_events(probe), "step_start", flow=child, key="record")

        probe.release(parent, "spawn")
        await _wait_root(wf_pool, wf_schema, parent, "succeeded", fleet_=running)
        await _wait_root(wf_pool, wf_schema, child, "succeeded", fleet_=running)

    entries = _events(probe)
    child_start = min(_times(entries, "step_start", flow=child, key="record"))
    assert child_start >= _graph_span(entries, parent)[1]
    work = await _node_row(wf_pool, wf_schema, child, "record")
    assert work["error_class"] is None


async def test_a_bounded_parent_wait_is_contention_not_a_deadlock(
    probe: Probe,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A bounded ``wait(timeout_s=…)`` breaks the structural-deadlock proof: the
    child does not fail permanently while the wait is armed, and it acquires the
    bucket once the parent's wait expires and the run releases it."""
    async with fleet(
        probe,
        module_pg_schema.pg_dsn,
        TASKQ_PROBE_SPAWN_MODE="bounded",
        TASKQ_PROBE_CHILD_TENANT="acme",
        TASKQ_PROBE_WAIT_TIMEOUT="10",
    ) as running:
        running.start("spawn-bounded")
        parent = await _create_run(
            wf_pool, wf_schema, probe.compiled("spawn_parent_keyed"), tenant="acme"
        )
        children = await _wait_children(wf_pool, wf_schema, parent, 1, fleet_=running)
        child = children[0]

        async def _denied_under_live_bounded_wait() -> bool:
            row = await _maybe_node_row(wf_pool, wf_schema, child, "record")
            if row is None or int(row["rate_limit_blocked_count"]) < 1:
                return False
            return (
                await wf_pool.fetchval(
                    f'SELECT EXISTS (SELECT 1 FROM "{wf_schema}".wf_signals '
                    "WHERE workflow_id = $1 AND signal_name = $2 AND status = 'held' "
                    "AND expires_at IS NOT NULL AND expires_at > clock_timestamp())",
                    parent,
                    f"__child__:{child}",
                )
                is True
            )

        await _wait(
            _denied_under_live_bounded_wait,
            description="the child contended while the parent's bounded wait was active",
            fleet_=running,
        )
        assert await _root_status(wf_pool, wf_schema, parent) == "running"
        assert (await _node_row(wf_pool, wf_schema, child, "record"))["error_class"] is None

        await _wait_root(wf_pool, wf_schema, parent, "succeeded", fleet_=running)
        await _wait_root(wf_pool, wf_schema, child, "succeeded", fleet_=running)
        work = await _node_row(wf_pool, wf_schema, child, "record")
        assert work["error_class"] is None, (
            f"a bounded parent wait was misread as a structural deadlock: {dict(work)}"
        )

    entries = _events(probe)
    assert [entry["outcome"] for entry in _of(entries, "joined", flow=parent)] == ["Expired"]
    child_start = min(_times(entries, "step_start", flow=child, key="record"))
    assert child_start >= _graph_span(entries, parent)[1]


async def test_a_released_ancestor_bucket_is_reused_by_child_and_grandchild(
    probe: Probe,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A terminal ancestor's bucket is free: the child that outlived the spawn
    takes it and finishes, and the grandchild the child spawns takes the same
    bucket after that — no stale ancestor hold blocks either."""
    async with fleet(
        probe,
        module_pg_schema.pg_dsn,
        TASKQ_PROBE_SPAWN_MODE="fire_forget",
        TASKQ_PROBE_CHILD_TENANT="acme",
        TASKQ_PROBE_HOLD_PARENT_UNTIL="released",
        TASKQ_PROBE_SPAWN_GRANDCHILD_KEY="record",
    ) as running:
        running.start("spawn-release")
        parent = await _create_run(
            wf_pool, wf_schema, probe.compiled("spawn_parent_keyed"), tenant="acme"
        )
        await _wait_events(
            probe,
            lambda entries: bool(_of(entries, "gated", flow=parent, key="spawn")),
            description="the parent holds its bucket with the child already spawned",
            fleet_=running,
        )
        children = await _child_roots(wf_pool, wf_schema, parent)
        assert len(children) == 1
        child = children[0]
        probe.release(parent, "spawn")
        await _wait_root(wf_pool, wf_schema, parent, "succeeded", fleet_=running)
        await _wait_root(wf_pool, wf_schema, child, "succeeded", fleet_=running)
        grandchildren = await _wait_children(wf_pool, wf_schema, child, 1, fleet_=running)
        grandchild = grandchildren[0]
        await _wait_root(wf_pool, wf_schema, grandchild, "succeeded", fleet_=running)

    entries = _events(probe)
    child_start = min(_times(entries, "step_start", flow=child, key="record"))
    assert child_start >= _graph_span(entries, parent)[1]
    grandchild_start = min(_times(entries, "step_start", flow=grandchild, key="record"))
    assert grandchild_start >= max(_times(entries, "step_end", flow=child, key="record"))
    for run in (child, grandchild):
        assert (await _node_row(wf_pool, wf_schema, run, "record"))["error_class"] is None
