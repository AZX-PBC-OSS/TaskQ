"""The wf-progress alert path, joined end to end: real rows -> the production
leader sampler inside a real WORKER -> that worker's own
``TASKQ_METRICS_PORT`` scrape -> promtool evaluating the SHIPPED rule file.

Every other pin proves one half. ``test_wf_progress_sampler_emits_derived_node_states``
stops at the OTel observation callback; ``test_leg3_the_live_wf_gauge_scrape``
stops at the exposition text, with the sampler read and the ``_other_``
collapse re-run inside the test; ``tests/_prom_review.py``'s promtool harness
starts from series its own probes typed.

The two halves ship in one process, and only a real worker proves it: the
producer is the maintenance leader, elected among WORKER pods, and the series
is served by the Prometheus pull listener that same process binds from
``TASKQ_METRICS_PORT``. An admin-only scrape never carries it — ``taskq ui
serve`` runs no leader. So the alert pin here boots the shipped worker
bootstrap (``WorkerSettings.load`` -> ``configure_exporters`` ->
``worker._main``) against real Postgres, seeds the rows a workflow's blocked
node derives from, and reads the series back off the worker's own HTTP
endpoint — no hand-fed cache, no hand-typed label set.

The alert's other half is resolution: the blocked series must LEAVE the
scrape once the row clears, which it can only do because the sampler REBINDS
the whole cache each tick. The collapse pin keeps driving ``_queue_depth_loop``
in process for the ``_other_`` bucket, whose whole subject is a workflow name
no process registers.
"""

from __future__ import annotations

import asyncio
import json
import os
import re
import subprocess
import sys
import urllib.request
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import asyncpg
import pytest
import yaml

from taskq._ids import new_uuid
from taskq.backend._protocol import JobId
from taskq.testing.health import unique_health_sock_path
from taskq.workflows._sweep import sweep_join_rederive
from taskq.workflows.engine import render_workflow_sql
from tests._prom_review import (
    REPO_ROOT,
    docker_available,
    free_tcp_port,
    parse_exposition,
    probe_env,
    run_promtool_rule_tests,
)
from tests._wf_fixtures import seed_edge, seed_flow, seed_join

pytest.importorskip("opentelemetry.exporter.prometheus")

pytestmark = [pytest.mark.integration, pytest.mark.otel, pytest.mark.prometheus]

RULES_PATH = (
    Path(__file__).parent.parent / "src" / "taskq" / "contrib" / "prometheus" / "rules.yaml"
)

_ALERT = "TaskQWorkflowBlockedStuck"
_ALERT_QUEUE = "wf_progress_alert"


# ── the real worker, scraped over its own metrics port ─────────────


class _WorkerExitedError(AssertionError):
    """Raised when the worker subprocess exits before the expected condition."""


@dataclass(frozen=True)
class _Worker:
    """A live worker process plus the two things a failure needs: its scrape
    port and the run-log its boot wrote."""

    port: int
    log_path: Path
    proc: asyncio.subprocess.Process

    async def scrape(self) -> str:
        def _fetch() -> str:
            with urllib.request.urlopen(  # Why: the worker's own loopback metrics listener.
                f"http://127.0.0.1:{self.port}/metrics", timeout=10
            ) as response:
                return bytes(response.read()).decode()

        # Off the loop: the test's other work (seeding, curing a row) must not
        # wait behind a blocking socket read.
        return await asyncio.to_thread(_fetch)

    def died(self, what: str) -> _WorkerExitedError:
        return _WorkerExitedError(f"{what}: the worker exited before it:\n{self.log_tail()}")

    def log_tail(self) -> str:
        return self.log_path.read_text(encoding="utf-8", errors="replace")[-4000:]


async def _await_true(
    worker: _Worker,
    condition: Callable[[], Awaitable[bool]],
    description: str,
    *,
    diagnostic: Callable[[], str] | None = None,
    timeout: float = 90.0,  # noqa: ASYNC109  # Why: the repo's wait-helper shape; callers pass per-call deadlines.
) -> None:
    """Bounded wait on a worker-process observable.

    A worker that exits early fails immediately with its boot log; a timeout
    while the worker is still alive fails with both the last observed scrape
    outcome and the worker log tail so composition failures surface their root
    cause on the first run.
    """
    from taskq.testing.assertions import wait_for_condition

    async def _checked() -> bool:
        if worker.proc.returncode is not None:
            raise worker.died(description)
        return await condition()

    try:
        await wait_for_condition(
            _checked, description=description, timeout=timeout, poll_interval=0.2
        )
    except _WorkerExitedError:
        raise
    except AssertionError as exc:
        parts = [str(exc)]
        if diagnostic is not None:
            last = diagnostic()
            if last:
                parts.append(f"last scrape outcome: {last}")
        parts.append(f"worker log tail:\n{worker.log_tail()}")
        raise AssertionError("\n".join(parts)) from exc


async def _ready_file_exists(path: Path) -> bool:
    return await asyncio.to_thread(path.exists)


@asynccontextmanager
async def _running_worker(
    pg_dsn: str, schema: str, workflow: str, workdir: Path
) -> AsyncGenerator[_Worker]:
    """A real worker serving its own metrics port, torn down on every exit."""
    port = free_tcp_port()
    ready_path = workdir / "worker.ready"
    log_path = workdir / "worker.log"
    env = probe_env(
        PYTHONPATH=os.pathsep.join([str(REPO_ROOT / "src"), str(REPO_ROOT)]),
        WORKER_HARNESS_CONFIGURE_EXPORTERS="1",
        WORKER_HARNESS_WORKFLOW_NAME=workflow,
        WORKER_HARNESS_ACTOR_QUEUE=_ALERT_QUEUE,
        WORKER_HARNESS_READY_PATH=str(ready_path),
        TASKQ_PG_DSN=pg_dsn,
        TASKQ_SCHEMA_NAME=schema,
        # The seeded rows live on ``default``; serving only this queue keeps
        # the worker from dispatching them, so the row states the sampler
        # reads stay exactly what the test seeded.
        TASKQ_QUEUES=_ALERT_QUEUE,
        TASKQ_WORKFLOWS_ENABLED="true",
        TASKQ_QUEUE_DEPTH_INTERVAL="1",
        TASKQ_METRICS_HOST="127.0.0.1",
        TASKQ_METRICS_PORT=str(port),
        TASKQ_HEALTH_SOCKET_PATH=unique_health_sock_path("wf_progress_alert"),
        TASKQ_LOG_LEVEL="WARNING",
    )
    with log_path.open("w", encoding="utf-8") as log_file:
        proc = await asyncio.create_subprocess_exec(
            sys.executable,
            "-m",
            "tests._worker_harness",
            cwd=str(workdir),
            env=env,
            stdout=log_file,
            stderr=subprocess.STDOUT,
        )
        try:
            worker = _Worker(port=port, log_path=log_path, proc=proc)
            await _await_true(
                worker,
                lambda: _ready_file_exists(ready_path),
                "the worker to reach its live loop",
            )
            yield worker
        finally:
            if proc.returncode is None:
                proc.terminate()
                try:
                    await asyncio.wait_for(proc.wait(), timeout=30)
                except TimeoutError:
                    proc.kill()
                    await proc.wait()


def _node_view_counts(exposition: str, workflow: str) -> dict[str, float]:
    """The scrape's own derived node-state counts for one workflow.

    Filtering by workflow is test isolation — the schema is shared with the
    module's sibling pins — never a re-derivation of the series shape: every
    label and value promtool is fed below comes off the exposition.
    """
    return {
        sample.labels["state"]: sample.value
        for sample in parse_exposition(exposition).series("taskq_wf_progress_nodes_total")
        if sample.labels.get("workflow") == workflow
    }


def _wf_series_lines(exposition: str, workflow: str) -> list[str]:
    """The scrape's raw exposition lines for one workflow's wf-progress
    series, fed to promtool verbatim."""
    wanted = f'workflow="{workflow}"'
    return [
        line
        for line in exposition.splitlines()
        if line.startswith("taskq_wf_progress_nodes_total{") and wanted in line
    ]


# ── the in-process production loop (the collapse pin) ──────────────


async def _stream_one_tick(
    ctx: Any,
    stop_when: Any,
    description: str,
) -> None:
    """Run the real ``_queue_depth_loop`` until *stop_when()* holds, then stop
    it. The loop's first tick fires immediately; every pin stops it on that
    publication, so later ``queue_depth_interval`` waits never elapse."""
    from taskq.testing.assertions import wait_for_condition
    from taskq.worker._leader_sweeps import (  # pyright: ignore[reportPrivateUsage]  # Why: the production producer is the surface under test.
        _queue_depth_loop,
    )

    shutdown = asyncio.Event()
    task = asyncio.create_task(_queue_depth_loop(ctx, shutdown))
    try:
        await wait_for_condition(stop_when, description=description)
    finally:
        shutdown.set()
        await asyncio.wait_for(task, timeout=5.0)


def _make_sweep_ctx(pg_dsn: str, wf_schema: str, wf_pool: asyncpg.Pool) -> Any:
    """A leader ``SweepContext`` whose samplers read through the module pool
    (the same construction every production leader loop receives)."""
    from taskq.backend.clock import SystemClock
    from taskq.settings import WorkerSettings
    from taskq.worker._leader_shared import SweepContext
    from taskq.worker.deps import WorkerDeps

    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": pg_dsn,
            "TASKQ_SCHEMA_NAME": wf_schema,
        }
    )
    deps = WorkerDeps(
        settings=settings,
        dispatcher_pool=wf_pool,
        heartbeat_pool=wf_pool,
        worker_pool=wf_pool,
        notify_conn=None,
        leader_conn=None,
    )
    deps.is_leader.set()
    return SweepContext(
        deps=deps,
        backend=None,  # type: ignore[arg-type]  # Why: the queue-depth loop never touches ctx.backend.
        clock=SystemClock(),
        worker_id=new_uuid(),
    )


async def _seed_pending_parent(
    conn: asyncpg.Connection,
    schema: str,
    flow_id: JobId,
    *,
    step_key: str = "upstream",
) -> JobId:
    """Seed a live upstream node on ``default`` so a join-wait row has a real
    parent edge in ``wf_edge`` and ``wf_join_rederive`` never diagnoses it as
    an edge-less ``orphan_parent``."""
    parent_id = new_uuid()
    await conn.execute(
        f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, max_attempts, '  # noqa: S608  # Why: the only interpolation is the fixture's validated schema identifier; every value is a bind parameter.
        "retry_kind, status, step_key, deps_pending, metadata, fairness_key, scheduled_at) "
        "VALUES ($1, 'wf', 'default', '{}', 3, 'transient', 'pending', $2, 0, "
        "$3::jsonb, $4, now() - interval '1 hour')",
        parent_id,
        step_key,
        json.dumps({"flow_id": str(flow_id)}),
        str(flow_id),
    )
    return JobId(parent_id)


async def _delete_seeded_flow(wf_pool: asyncpg.Pool, wf_schema: str, flow_id: Any) -> None:
    """Remove a pin's committed rows after the producers that read them are
    gone (a committed seed has no rollback; the cleanup is the isolation)."""
    async with wf_pool.acquire() as cleanup:
        await cleanup.execute(
            f'DELETE FROM "{wf_schema}".wf_edge WHERE flow_id = $1',  # noqa: S608  # Why: the only interpolation is the fixture's validated schema identifier; the row id is a bind parameter.
            flow_id,
        )
        await cleanup.execute(
            f'DELETE FROM "{wf_schema}".jobs '  # noqa: S608  # Why: the only interpolation is the fixture's validated schema identifier; the row id is a bind parameter.
            "WHERE id = $1 OR (metadata->>'flow_id')::uuid = $1",
            flow_id,
        )


async def _clear_join_dependency(wf_pool: asyncpg.Pool, wf_schema: str, flow_id: Any) -> None:
    """Resolve the join's dependency: the row keeps its 'join' stamp and
    derives ``pending`` instead of ``blocked`` — the recovery leg."""
    async with wf_pool.acquire() as cure_conn:
        await cure_conn.execute(
            f'UPDATE "{wf_schema}".jobs SET deps_pending = 0 '  # noqa: S608  # Why: the only interpolation is the fixture's own schema identifier, which SQL cannot parameterise; the row is a bind parameter.
            "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'join_wait'",
            flow_id,
        )


# ── the promtool leg ───────────────────────────────────────────────


def _humanize(value: float) -> str:
    return str(int(value)) if float(value).is_integer() else str(value)


def _expand_annotation(text: str, labels: dict[str, str], value: float) -> str:
    text = re.sub(r"{{\s*\$labels\.(\w+)\s*}}", lambda m: labels.get(m.group(1), ""), text)
    return re.sub(r"{{\s*\$value\s*}}", _humanize(value), text)


def _input_series(series_lines: list[str]) -> list[dict[str, str]]:
    """``input_series`` entries built from the exposition's own lines.

    The series names, label sets and values are the scrape's. The only thing
    this harness contributes is the sample COUNT — the ``0x35`` window a
    duration-bound rule needs and no single scrape can supply.
    """
    entries: list[dict[str, str]] = []
    for line in series_lines:
        match = re.match(r"^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{[^}]*\})?\s+(\S+)$", line.strip())
        assert match, f"unparseable exposition line: {line!r}"
        name, labels, value = match.group(1), match.group(2) or "", match.group(3)
        # promtool drops empty-valued labels (the OTel bridge renders
        # `otel_scope_schema_url=""`), so the fed set must drop them too or
        # the expected vector carries a label the evaluator never keeps.
        kept = [
            f'{key}="{val}"' for key, val in re.findall(r'(\w+)="([^"]*)"', labels) if val != ""
        ]
        rendered = "{" + ",".join(kept) + "}" if kept else ""
        entries.append({"series": f"{name}{rendered}", "values": f"{_humanize(float(value))}+0x35"})
    return entries


def _shipped_rule() -> dict[str, Any]:
    return next(
        rule
        for rule in yaml.safe_load(RULES_PATH.read_text())["groups"][0]["rules"]
        if rule.get("alert") == _ALERT
    )


def _firing_case(series_lines: list[str], workflow: str) -> dict[str, Any]:
    """The alert FIRES at 32m on the blocked series, with the shipped rule's
    annotations template-expanded against the scrape's own labels and value."""
    inputs = _input_series(series_lines)
    matches = [
        entry
        for entry in inputs
        if 'state="blocked"' in entry["series"] and f'workflow="{workflow}"' in entry["series"]
    ]
    assert matches, (
        "the worker's own scrape carried no "
        f'state="blocked" series for {workflow}: {[e["series"] for e in inputs]} — '
        f"{_ALERT} selects exactly that series, so the alert is dead again"
    )
    blocked = matches[0]
    labels = dict(re.findall(r'(\w+)="([^"]*)"', blocked["series"]))
    value = float(blocked["values"].split("+")[0])
    shipped = _shipped_rule()
    exp_labels = {**labels, **shipped.get("labels", {})}
    return {
        "interval": "1m",
        "input_series": inputs,
        "alert_rule_test": [
            {
                "eval_time": "32m",
                "alertname": _ALERT,
                "exp_alerts": [
                    {
                        "exp_labels": exp_labels,
                        "exp_annotations": {
                            key: _expand_annotation(text, exp_labels, value)
                            for key, text in shipped.get("annotations", {}).items()
                        },
                    }
                ],
            }
        ],
    }


def _silent_case(series_lines: list[str]) -> dict[str, Any]:
    """The alert stays silent at the same 32m bound on the post-recovery
    scrape — the false-page half, fed from the same real endpoint."""
    return {
        "interval": "1m",
        "input_series": _input_series(series_lines),
        "alert_rule_test": [{"eval_time": "32m", "alertname": _ALERT, "exp_alerts": []}],
    }


# ── the pins ───────────────────────────────────────────────────────


@pytest.mark.skipif(
    not docker_available(),
    reason="promtool runs in the prom/prometheus container; Docker unreachable",
)
async def test_the_shipped_blocked_rule_fires_and_resolves_on_a_real_workers_own_scrape(
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    pg_dsn: str,
    tmp_path: Path,
) -> None:
    """``TaskQWorkflowBlockedStuck`` fires while a row is blocked and resolves
    once it clears — both read from a real worker's own metrics scrape, with
    no hand-fed cache and no hand-typed label set.

    The resolution leg is not decoration. The alert can only resolve because
    ``update_wf_progress_cache`` REBINDS the whole cache each tick, so the
    ``(workflow, "blocked")`` key disappears the moment the row stops deriving
    blocked. A merge-instead-of-rebind refactor would pin the count at its last
    non-zero value forever — the alert would hold firing over a condition that
    had cleared — and nothing else in the suite would notice.

    The surface is the other half: this is the series on the worker's own
    ``TASKQ_METRICS_PORT`` listener, the one an operator's Prometheus scrapes.
    A family served only on an admin process's bridge would be invisible to
    every deployment that scrapes workers.
    """
    workflow_name = f"wf_worker_scrape_{new_uuid().hex[:8]}"
    root: Any = None
    try:
        # The worker reads through its own connections: the seed is committed
        # on purpose, and the finally below removes it for the module's
        # sibling pins.
        async with wf_pool.acquire() as seed_conn:
            root = await seed_flow(seed_conn, wf_schema, workflow=workflow_name)
            # Production-truthful join shape: a live upstream parent connected
            # via wf_edge to the join-wait row, so wf_join_rederive leaves the
            # join waiting instead of stamping orphan_parent.
            parent_id = await _seed_pending_parent(seed_conn, wf_schema, root)
            join_id = await seed_join(seed_conn, wf_schema, root, step_key="join_wait", deps=1)
            await seed_edge(seed_conn, wf_schema, join_id, parent_id, root)

        async with _running_worker(pg_dsn, wf_schema, workflow_name, tmp_path) as worker:
            last_blocked_scrape = "no scrape attempted yet"

            async def _blocked_published() -> bool:
                nonlocal last_blocked_scrape
                try:
                    exposition = await worker.scrape()
                except OSError as exc:
                    last_blocked_scrape = f"{type(exc).__name__}: {exc}"
                    return False  # the listener may not be bound before the first tick
                counts = _node_view_counts(exposition, workflow_name)
                series = _wf_series_lines(exposition, workflow_name)
                if not series:
                    series = [
                        line
                        for line in exposition.splitlines()
                        if line.startswith("taskq_wf_progress_nodes_total{")
                    ]
                last_blocked_scrape = f"counts={counts!r}, series={series!r}"
                return counts.get("blocked") == 1.0

            await _await_true(
                worker,
                _blocked_published,
                "the worker's scrape to publish the seeded blocked node count",
                diagnostic=lambda: last_blocked_scrape,
            )
            blocked_exposition = await worker.scrape()
            blocked_counts = _node_view_counts(blocked_exposition, workflow_name)
            assert blocked_counts == {"blocked": 1.0, "pending": 1.0}, (
                f"the worker's own scrape reads {blocked_counts} for {workflow_name}; the "
                "seeded upstream + join-wait rows must derive one pending and one blocked node"
            )

            # Drive a production join-rederive pass before clearing the
            # dependency to confirm the live sweep does not stamp orphan_parent
            # and prevent recovery.
            await sweep_join_rederive(wf_pool, render_workflow_sql(wf_schema))

            await _clear_join_dependency(wf_pool, wf_schema, root)

            last_clear_scrape = "no scrape attempted yet"

            async def _blocked_cleared() -> bool:
                nonlocal last_clear_scrape
                try:
                    exposition = await worker.scrape()
                except OSError as exc:
                    last_clear_scrape = f"{type(exc).__name__}: {exc}"
                    return False
                counts = _node_view_counts(exposition, workflow_name)
                series = _wf_series_lines(exposition, workflow_name)
                last_clear_scrape = f"counts={counts!r}, series={series!r}"
                return "blocked" not in counts

            await _await_true(
                worker,
                _blocked_cleared,
                "the worker's scrape to drop the resolved row's blocked count",
                diagnostic=lambda: last_clear_scrape,
            )
            resolved_exposition = await worker.scrape()
            resolved_series = _wf_series_lines(resolved_exposition, workflow_name)
            resolved_counts = _node_view_counts(resolved_exposition, workflow_name)
            # Not vacuous: both nodes are still present, with the fired join
            # now deriving pending alongside its upstream parent. A rebind that
            # never ran would keep `blocked`.
            assert resolved_counts == {"pending": 2.0}, (
                f"after the dependency cleared the scrape reads {resolved_counts} for "
                f"{workflow_name}; the sampler is merging instead of rebinding, so the "
                "gauge pins its last non-zero count and the alert never resolves"
            )

            test_doc = {
                "rule_files": ["/work/rules.yaml"],
                "evaluation_interval": "1m",
                "tests": [
                    _firing_case(
                        _wf_series_lines(blocked_exposition, workflow_name), workflow_name
                    ),
                    _silent_case(resolved_series),
                ],
            }
            out = run_promtool_rule_tests(RULES_PATH, yaml.safe_dump(test_doc), tmp_path)
            assert "SUCCESS" in out, out
    finally:
        if root is not None:
            await _delete_seeded_flow(wf_pool, wf_schema, root)


async def test_the_sampler_collapses_an_unregistered_workflow_onto_the_other_bucket(
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    pg_dsn: str,
) -> None:
    """The sampler's other declared dimension behaviour, through the production
    loop: a run whose workflow name is NOT registered in this process
    contributes to the ``_other_`` bucket, never to a series named after
    itself.

    Nothing else crosses this on the real path. ``test_leg3_the_live_wf_gauge_scrape``
    re-implements the collapse inside the test, and the worker-scrape pin only
    seeds a REGISTERED workflow — which keeps its name under the correct
    collapse and under no collapse at all. So deleting the collapse reds
    nothing, and the cardinality law the ``_other_`` bucket exists to enforce
    (one series per workflow name is the series that cannot be stored) would be
    re-broken silently.
    """
    from taskq.obs import (
        _otel as otel_mod,  # pyright: ignore[reportPrivateUsage]  # Why: the loop's only publication surface is the cache.
    )

    # A run for a workflow this process has not registered — the shape a
    # deployment produces when a definition is not imported in every worker
    # process (the collapse's whole reason to exist).
    unregistered_name = f"wf_never_registered_{new_uuid().hex[:8]}"
    root: Any = None
    try:
        async with wf_pool.acquire() as seed_conn:
            root = await seed_flow(seed_conn, wf_schema, workflow=unregistered_name)
            await seed_join(seed_conn, wf_schema, root, step_key="join_wait", deps=1)

        ctx = _make_sweep_ctx(pg_dsn, wf_schema, wf_pool)

        await _stream_one_tick(
            ctx,
            lambda: otel_mod._wf_progress_cache.get(("_other_", "blocked"), 0) >= 1,  # pyright: ignore[reportPrivateUsage]  # Why: the loop's only publication surface is the cache.
            "the loop to fold the unregistered run into the _other_ bucket",
        )
        cache = dict(otel_mod._wf_progress_cache)  # pyright: ignore[reportPrivateUsage]

        leaked = sorted(workflow for (workflow, _state) in cache if workflow == unregistered_name)
        assert not leaked, (
            f"the sampler minted series for the unregistered workflow {unregistered_name!r}: "
            f"{leaked} — the registered-names collapse is gone, so the gauge is back to one "
            "series per workflow name (the cardinality law the _other_ bucket enforces)"
        )
        assert cache == {("_other_", "blocked"): 1}, cache
    finally:
        if root is not None:
            await _delete_seeded_flow(wf_pool, wf_schema, root)


async def test_await_true_timeout_reports_worker_log_and_last_scrape_outcome(
    tmp_path: Path,
) -> None:
    """When a live worker never exposes the expected series, ``_await_true``
    surfaces both the last scrape outcome and the worker log tail on timeout."""
    from types import SimpleNamespace
    from typing import cast

    log_path = tmp_path / "worker.log"
    log_path.write_text("boot line\nmetrics listener bind error\n", encoding="utf-8")
    live_proc = cast("asyncio.subprocess.Process", SimpleNamespace(returncode=None))
    worker = _Worker(port=0, log_path=log_path, proc=live_proc)

    async def _never_ready() -> bool:
        return False

    with pytest.raises(AssertionError) as exc_info:
        await _await_true(
            worker,
            _never_ready,
            "the worker's scrape to publish the blocked series",
            diagnostic=lambda: "ConnectionRefusedError: [Errno 61] Connection refused",
            timeout=0.05,
        )

    message = str(exc_info.value)
    assert "the worker's scrape to publish the blocked series" in message
    assert "ConnectionRefusedError: [Errno 61] Connection refused" in message
    assert "metrics listener bind error" in message
