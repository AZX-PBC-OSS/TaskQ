# ruff: noqa: S608  # Why: schema is a fixture-derived identifier and every caller value is $-bound.
"""Cross-slice durable queue override and retirement lifecycles on real PostgreSQL.

Each scenario composes the real production entry points end to end rather than
repeating a subsystem matrix: migrated schema upgrade into enqueue persistence,
persisted override into worker dispatch, retry, wake, and actor move, and CLI
retirement and retargeting into simultaneous read-model agreement.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
from collections.abc import AsyncGenerator, Sequence
from contextlib import asynccontextmanager
from typing import Any
from uuid import UUID

import asyncpg
import pytest
from typer.testing import CliRunner

pytest.importorskip("fastapi")

import httpx
from fastapi import FastAPI
from opentelemetry.sdk.metrics.export import InMemoryMetricReader, NumberDataPoint
from pydantic import BaseModel

import taskq.obs as obs_mod
from taskq import TaskQ
from taskq._ids import new_base62, new_job_id
from taskq.actor import ActorRef, actor
from taskq.actor_config_ops import move_actor_queue
from taskq.backend._protocol import JobId
from taskq.backend.clock import SystemClock
from taskq.batch import EnqueueItem
from taskq.cli import app
from taskq.constants import wake_channel
from taskq.exceptions import QueueRetiringError
from taskq.migrate import apply_pending
from taskq.settings import TaskQSettings
from taskq.testing.assertions import plain_cli_output, wait_for_condition
from taskq.testing.otel import collect_metrics, setup_meter
from taskq.testing.pg import drop_schema_bounded
from taskq.web.admin import create_router as create_admin_router
from taskq.web.admin import setup_admin_state
from taskq.web.enqueue import create_router as create_enqueue_router
from taskq.worker._leader_shared import SweepContext
from taskq.worker._leader_sweeps import (  # pyright: ignore[reportPrivateUsage]  # Why: the sampler loop is the production producer of the leader depth gauges under test.
    _queue_depth_loop,
)
from tests._fleet import Fleet, FleetPayload, fleet_actor_config, open_fleet
from tests.web_admin import queue_overview_row

pytestmark = [pytest.mark.integration, pytest.mark.fastapi]

_CLI_RUNNER = CliRunner()

_ENQUEUE_ACTOR = "override_persistence_actor"
_DECLARED_QUEUE = "override_declared_queue"
_STORED_QUEUE = "override_stored_queue"
_PRE_UPGRADE_QUEUE = "override_pre_upgrade_queue"
_EXPLICIT_DURABLE_QUEUE = "override_explicit_durable_queue"
_EXPLICIT_LEGACY_QUEUE = "override_explicit_legacy_queue"
_BATCH_OVERRIDE_QUEUE = "override_batch_queue"
_HTTP_EXPLICIT_QUEUE = "override_http_explicit_queue"

_DISPATCH_ACTOR = "override_dispatch_actor"
_OVERRIDE_QUEUE = "override_dispatch_target_queue"
_MOVED_HOME_QUEUE = "override_dispatch_moved_queue"

_RETIRE_ACTOR = "override_retirement_actor"
_RETIRE_QUEUE = "override_retiring_queue"
_ORIGIN_QUEUE = "override_placement_queue"
_ACTIVE_HOME_QUEUE = "override_active_home_queue"
_RETARGET_QUEUE = "override_retargeted_queue"


class _Payload(BaseModel):
    marker: str = ""


@actor(name=_ENQUEUE_ACTOR, queue=_DECLARED_QUEUE)
async def _enqueue_actor(_payload: _Payload) -> None:
    pass


@actor(name=_DISPATCH_ACTOR, queue=_OVERRIDE_QUEUE)
async def _dispatch_actor(_payload: _Payload) -> None:
    pass


@actor(name=_RETIRE_ACTOR, queue=_RETIRE_QUEUE)
async def _retire_actor(_payload: _Payload) -> None:
    pass


_DOCTOR_ACTORS: dict[str, ActorRef[Any, Any]] = {_retire_actor.name: _retire_actor}
_DOCTOR_ACTORS_PATH = "tests.test_queue_override_assembled_acceptance:_DOCTOR_ACTORS"


@pytest.fixture(autouse=True)
def _clear_ambient_taskq_environment(monkeypatch: pytest.MonkeyPatch) -> None:  # pyright: ignore[reportUnusedFunction]  # Why: autouse fixture consumed by pytest, not called directly.
    for name in list(os.environ):
        if name.startswith("TASKQ_"):
            monkeypatch.delenv(name, raising=False)


def _dev_settings(**overrides: str) -> TaskQSettings:
    values = {"TASKQ_ENVIRONMENT": "dev"}
    values.update(overrides)
    return TaskQSettings.load_from_dict(values)


async def _allow_all() -> str:
    return "ok"


@asynccontextmanager
async def _isolated_schema(
    pg_dsn: str, prefix: str
) -> AsyncGenerator[tuple[str, asyncpg.Connection], None]:
    schema = f"{prefix}_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        yield schema, conn
    finally:
        await conn.close()
        await drop_schema_bounded(pg_dsn, schema)


@asynccontextmanager
async def _asgi_client(app: FastAPI) -> AsyncGenerator[httpx.AsyncClient, None]:
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        yield client


def _enqueue_app(tq: TaskQ, actors: Sequence[ActorRef[Any, Any]]) -> FastAPI:
    router = create_enqueue_router(
        client=tq,
        actors=actors,
        auth_dependency=_allow_all,
        settings=_dev_settings(),
    )
    app = FastAPI()
    app.include_router(router, prefix="/v1")
    return app


def _admin_app(tq: TaskQ) -> FastAPI:
    bundle = create_admin_router(
        client=tq,
        base_path="/admin",
        auth_dependency=_allow_all,
        settings=_dev_settings(),
    )
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router, prefix="/admin")
    return app


async def _run_cli(
    monkeypatch: pytest.MonkeyPatch,
    pg_dsn: str,
    schema: str,
    argv: Sequence[str],
) -> tuple[int, str, str]:
    with monkeypatch.context() as patch:
        patch.setenv("TASKQ_PG_DSN", pg_dsn)
        patch.setenv("TASKQ_SCHEMA_NAME", schema)
        result = await asyncio.to_thread(_CLI_RUNNER.invoke, app, list(argv))
    return (
        result.exit_code,
        plain_cli_output(result.output),
        plain_cli_output(result.stderr),
    )


async def _persisted_route(tq: TaskQ, job_id: JobId) -> tuple[str, str | None]:
    row = await tq.get_row(job_id)
    assert row is not None, f"job {job_id} was not persisted"
    return row.queue, row.queue_override


def _gauge_points(reader: InMemoryMetricReader, name: str) -> list[NumberDataPoint]:
    for metric in collect_metrics(reader):
        if metric.name == name:
            return list(metric.data.data_points)  # type: ignore[union-attr]  # Why: a gauge's data is always Gauge; the SDK types data as a union.
    return []


def _depths_by_label(points: Sequence[NumberDataPoint]) -> dict[str, int]:
    return {
        str(point.attributes["queue"]): int(point.value) for point in points if point.attributes
    }


async def _published_leader_depths(monkeypatch: pytest.MonkeyPatch, fleet: Fleet) -> dict[str, int]:
    """Run one production leader depth pass and report the observable gauge."""
    reader = setup_meter(monkeypatch, extra_instruments=["taskq.queue.depth"])
    obs_mod.update_queue_depth_cache({})
    obs_mod.update_queue_depth_by_status_cache({})
    pod = fleet.pod("pod-1")
    pod.deps.is_leader.set()
    shutdown = asyncio.Event()
    ctx = SweepContext(
        deps=pod.deps,
        backend=pod.backend,
        clock=SystemClock(),
        worker_id=pod.worker_id,
    )
    task = asyncio.create_task(_queue_depth_loop(ctx, shutdown))
    try:
        await wait_for_condition(
            lambda: bool(_gauge_points(reader, "taskq.queue.depth")),
            description="the leader depth gauge published",
            timeout=10.0,
        )
        return _depths_by_label(_gauge_points(reader, "taskq.queue.depth"))
    finally:
        shutdown.set()
        pod.deps.is_leader.clear()
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(task, timeout=10.0)
        obs_mod.update_queue_depth_cache({})
        obs_mod.update_queue_depth_by_status_cache({})


async def test_upgraded_schema_enqueue_surfaces_persist_queue_and_override(
    pg_dsn: str,
) -> None:
    """A populated pre-override schema upgrades cleanly, and every real enqueue
    surface persists its placement label and durable override."""
    async with _isolated_schema(pg_dsn, "override_enqueue") as (schema, conn):
        await apply_pending(conn, schema=schema, target="01.00.60_01")
        pre_upgrade_job_id = new_job_id()
        await conn.execute(
            f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, max_attempts, retry_kind) '
            "VALUES ($1, $2, $3, $4::jsonb, 3, 'transient')",
            pre_upgrade_job_id,
            _ENQUEUE_ACTOR,
            _PRE_UPGRADE_QUEUE,
            '{"marker": "pre-upgrade"}',
        )
        await conn.execute(
            f'INSERT INTO "{schema}".actor_config (actor, queue) VALUES ($1, $2)',
            _ENQUEUE_ACTOR,
            _STORED_QUEUE,
        )

        applied_pre = await apply_pending(conn, schema=schema, phase="pre")
        assert applied_pre, "the 01.00.61 pre phase applied nothing"
        assert all(
            migration.key.startswith("01.00.61_") and migration.key.endswith(":pre")
            for migration in applied_pre
        ), f"unexpected pre-phase migrations: {[m.key for m in applied_pre]}"
        applied_post = await apply_pending(conn, schema=schema, phase="post")
        # Post-phase content is exactly the four old-index drops plus the
        # 61_12/61_13 assignment-fence pair, which must install only after
        # the previous release's workers are gone: their triggers take the
        # queue lifecycle lock for every actor_config write.
        assert [migration.key for migration in applied_post] == [
            "01.00.61_04:post",
            "01.00.61_05:post",
            "01.00.61_06:post",
            "01.00.61_07:post",
            "01.00.61_12:post",
            "01.00.61_13:post",
        ], f"the post phase applied unexpected migrations: {[m.key for m in applied_post]}"

        pre_upgraded = await conn.fetchrow(
            f'SELECT queue, queue_override FROM "{schema}".jobs WHERE id = $1',
            pre_upgrade_job_id,
        )
        assert pre_upgraded is not None, "the pre-upgrade job row disappeared during the upgrade"
        assert (pre_upgraded["queue"], pre_upgraded["queue_override"]) == (
            _PRE_UPGRADE_QUEUE,
            None,
        ), "the upgrade backfilled queue_override onto a pre-upgrade row"

        async with TaskQ(dsn=pg_dsn, schema=schema, enable_redis=False) as tq:
            app = _enqueue_app(tq, [_enqueue_actor])
            durable = await tq.enqueue(
                _enqueue_actor, _Payload(marker="durable"), queue=_EXPLICIT_DURABLE_QUEUE
            )
            legacy = await tq.enqueue(
                _enqueue_actor,
                _Payload(marker="legacy"),
                queue=_EXPLICIT_LEGACY_QUEUE,
                durable=False,
            )
            omitted = await tq.enqueue(_enqueue_actor, _Payload(marker="omitted"))
            batch = await tq.enqueue_batch(
                [
                    EnqueueItem(
                        actor_ref=_enqueue_actor,
                        payload=_Payload(marker="batch-override"),
                        queue=_BATCH_OVERRIDE_QUEUE,
                    ),
                    EnqueueItem(
                        actor_ref=_enqueue_actor,
                        payload=_Payload(marker="batch-omitted"),
                    ),
                ]
            )
            async with _asgi_client(app) as http:
                explicit_response = await http.post(
                    "/v1/jobs",
                    json={
                        "actor": _ENQUEUE_ACTOR,
                        "payload": {"marker": "http-explicit"},
                        "queue": _HTTP_EXPLICIT_QUEUE,
                    },
                )
                omitted_response = await http.post(
                    "/v1/jobs",
                    json={"actor": _ENQUEUE_ACTOR, "payload": {"marker": "http-omitted"}},
                )

            assert explicit_response.status_code == 201, explicit_response.text
            assert omitted_response.status_code == 201, omitted_response.text
            assert explicit_response.json()["queue"] == _HTTP_EXPLICIT_QUEUE
            assert omitted_response.json()["queue"] == _STORED_QUEUE

            expected = {
                "durable client enqueue": (
                    durable.job_id,
                    _EXPLICIT_DURABLE_QUEUE,
                    _EXPLICIT_DURABLE_QUEUE,
                ),
                "durable=False client enqueue": (
                    legacy.job_id,
                    _EXPLICIT_LEGACY_QUEUE,
                    None,
                ),
                "omitted client enqueue": (omitted.job_id, _DECLARED_QUEUE, None),
                "batch EnqueueItem.queue": (
                    batch.item_handles[0].job_id,
                    _BATCH_OVERRIDE_QUEUE,
                    _BATCH_OVERRIDE_QUEUE,
                ),
                "batch omitted queue": (
                    batch.item_handles[1].job_id,
                    _DECLARED_QUEUE,
                    None,
                ),
                "HTTP explicit queue": (
                    JobId(UUID(str(explicit_response.json()["job_id"]))),
                    _HTTP_EXPLICIT_QUEUE,
                    _HTTP_EXPLICIT_QUEUE,
                ),
                "HTTP omitted queue": (
                    JobId(UUID(str(omitted_response.json()["job_id"]))),
                    _STORED_QUEUE,
                    None,
                ),
            }
            for label, (job_id, expected_queue, expected_override) in expected.items():
                assert await _persisted_route(tq, job_id) == (
                    expected_queue,
                    expected_override,
                ), (
                    f"{label} persisted the wrong routing pair; expected "
                    f"({expected_queue!r}, {expected_override!r})"
                )


async def test_persisted_override_survives_dispatch_retry_wake_and_actor_move(
    pg_dsn: str,
) -> None:
    """A durable override drives real worker dispatch, survives a retry wake and
    an actor home move, and obeys the target queue's pause gate."""
    schema = f"override_dispatch_{new_base62()}".lower()
    async with open_fleet(
        pg_dsn,
        schema=schema,
        pods=("pod-1",),
        actors=((_DISPATCH_ACTOR, _OVERRIDE_QUEUE),),
    ) as fleet:
        pod = fleet.pod("pod-1")
        async with TaskQ(dsn=pg_dsn, schema=schema, enable_redis=False) as tq:
            handle = await tq.enqueue(
                _dispatch_actor, _Payload(marker="pinned"), queue=_OVERRIDE_QUEUE
            )
            job_id = handle.job_id

        claimed = await pod.claim([_OVERRIDE_QUEUE], 5)
        assert [row.id for row in claimed] == [job_id], (
            "the real worker dispatch did not claim the override row on its target queue"
        )
        assert claimed[0].queue == _OVERRIDE_QUEUE
        assert claimed[0].queue_override == _OVERRIDE_QUEUE
        assert claimed[0].claimed_routing_queue == _OVERRIDE_QUEUE

        async def _fail(_payload: FleetPayload, _ctx: Any) -> object:
            raise RuntimeError("transient failure")

        outcome = await pod.run(claimed[0], _fail, actor_config=fleet_actor_config())
        assert outcome == "scheduled", (
            f"a transient failure returned {outcome!r} instead of re-pending the job"
        )
        re_pended = await pod.backend.get(job_id)
        assert re_pended is not None
        assert re_pended.status == "scheduled"
        assert (re_pended.queue, re_pended.queue_override) == (
            _OVERRIDE_QUEUE,
            _OVERRIDE_QUEUE,
        )

        conn = await asyncpg.connect(pg_dsn)
        try:
            moved = await move_actor_queue(conn, _DISPATCH_ACTOR, _MOVED_HOME_QUEUE, schema=schema)
        finally:
            if not conn.is_closed():
                await conn.close()
        assert moved.jobs_moved == 0, "the actor move rewrote a durable override row"
        assert moved.pending_jobs_on_old_queue == 0
        assert moved.override_jobs_on_old_queue == 1, (
            "the actor move did not report the pinned override row left on the source queue"
        )
        after_move = await pod.backend.get(job_id)
        assert after_move is not None
        assert (after_move.queue, after_move.queue_override) == (
            _OVERRIDE_QUEUE,
            _OVERRIDE_QUEUE,
        ), "the actor move changed the override row's pinned target"

        listener = await asyncpg.connect(pg_dsn)
        payloads: list[str] = []
        target_wake = asyncio.Event()

        def on_notify(_conn: object, _pid: int, _channel: str, payload: str) -> None:
            payloads.append(payload)
            if payload == _OVERRIDE_QUEUE:
                target_wake.set()

        try:
            await listener.add_listener(wake_channel(schema), on_notify)
            await fleet.fetch(
                "UPDATE \"{schema}\".jobs SET scheduled_at = clock_timestamp() - interval '5 seconds' "
                "WHERE id = $1",
                job_id,
            )
            promoted = await pod.backend.scheduled_to_pending()
            assert promoted == 1, f"the scheduled wake promoted {promoted} rows instead of 1"
            await asyncio.wait_for(target_wake.wait(), timeout=5.0)
        finally:
            await listener.close()

        assert payloads.count(_OVERRIDE_QUEUE) == 1, (
            f"the scheduled promotion woke the wrong route: {payloads!r}"
        )
        assert _MOVED_HOME_QUEUE not in payloads, (
            "the scheduled promotion followed the actor's new home instead of the override target"
        )

        assert await pod.claim([_MOVED_HOME_QUEUE], 5) == [], (
            "dispatch followed the actor's moved home instead of the override target"
        )
        await pod.backend.set_queue_paused(_OVERRIDE_QUEUE, True)
        assert await pod.claim([_MOVED_HOME_QUEUE, _OVERRIDE_QUEUE], 5) == [], (
            "the override target's pause gate did not stop the claim"
        )
        await pod.backend.set_queue_paused(_OVERRIDE_QUEUE, False)
        resumed = await pod.claim([_MOVED_HOME_QUEUE, _OVERRIDE_QUEUE], 5)
        assert [row.id for row in resumed] == [job_id], (
            "the override row was not claimable on its target after the pause resumed"
        )

        async def _succeed(_payload: FleetPayload, _ctx: Any) -> object:
            return None

        assert await pod.run(resumed[0], _succeed, actor_config=fleet_actor_config()) == "succeeded"
        finished = await pod.backend.get(job_id)
        assert finished is not None
        assert (finished.status, finished.queue, finished.queue_override) == (
            "succeeded",
            _OVERRIDE_QUEUE,
            _OVERRIDE_QUEUE,
        )


async def test_retirement_lifecycle_read_models_agree_and_retarget_clears_blockers(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """CLI retirement and retargeting compose with every read model: all
    surfaces agree on the retiring queue's effective routing while the override
    row blocks, and retargeting clears the blocker without rewriting placement."""
    schema = f"override_retire_{new_base62()}".lower()
    async with (
        open_fleet(
            pg_dsn,
            schema=schema,
            pods=("pod-1",),
            actors=((_RETIRE_ACTOR, _RETIRE_QUEUE),),
        ) as fleet,
        TaskQ(dsn=pg_dsn, schema=schema, enable_redis=False) as tq,
    ):
        placed = await tq.enqueue(_retire_actor, _Payload(marker="retiring"), queue=_ORIGIN_QUEUE)
        job_id = placed.job_id
        code, out, err = await _run_cli(
            monkeypatch,
            pg_dsn,
            schema,
            ["queues", "retarget-overrides", "--from", _ORIGIN_QUEUE, "--to", _RETIRE_QUEUE],
        )
        assert code == 0, f"setup retarget failed: {out} {err}"
        pinned = await tq.get_row(job_id)
        assert pinned is not None
        assert (pinned.queue, pinned.queue_override) == (_ORIGIN_QUEUE, _RETIRE_QUEUE)

        code, out, err = await _run_cli(
            monkeypatch,
            pg_dsn,
            schema,
            ["actor-config", "move-queue", _RETIRE_ACTOR, _ACTIVE_HOME_QUEUE],
        )
        move_text = f"{out} {err}"
        assert code == 0, f"actor move failed: {move_text}"
        assert "override_jobs_on_old_queue=1" in move_text, (
            f"the operator move did not report the pinned override row: {move_text}"
        )

        code, out, err = await _run_cli(
            monkeypatch, pg_dsn, schema, ["queues", "retire", _RETIRE_QUEUE]
        )
        assert code == 0, f"queue retirement failed: {out} {err}"

        app = _enqueue_app(tq, [_retire_actor])
        async with _asgi_client(app) as http:
            refused_response = await http.post(
                "/v1/jobs",
                json={
                    "actor": _RETIRE_ACTOR,
                    "payload": {"marker": "refused"},
                    "queue": _RETIRE_QUEUE,
                },
            )
        assert refused_response.status_code == 409, refused_response.text
        assert refused_response.json() == {
            "error": "queue_retiring",
            "detail": "target queue is retiring and refuses new job placements",
        }
        with pytest.raises(QueueRetiringError) as excinfo:
            await tq.enqueue(_retire_actor, _Payload(marker="refused"), queue=_RETIRE_QUEUE)
        assert excinfo.value.queue == _RETIRE_QUEUE

        code, out, err = await _run_cli(
            monkeypatch, pg_dsn, schema, ["queues", "retirement-status", _RETIRE_QUEUE]
        )
        status_text = f"{out} {err}"
        assert code == 1, f"blocked retirement-status exited {code}: {status_text}"
        assert "retiring_at=-" not in status_text
        assert "blocking=1" in status_text, status_text
        assert "override_pending_scheduled=1" in status_text, status_text

        admin_app = _admin_app(tq)
        async with _asgi_client(admin_app) as admin_http:
            overview = await admin_http.get("/admin/queues")
            detail = await admin_http.get(f"/admin/queues/{_RETIRE_QUEUE}")
            mutations = [
                await admin_http.post(f"/admin/queues/{_RETIRE_QUEUE}/retire"),
                await admin_http.post(f"/admin/queues/{_RETIRE_QUEUE}/unretire"),
            ]
        assert overview.status_code == 200, overview.text
        for response in mutations:
            assert response.status_code == 405, (
                f"the admin UI exposed a queue retirement mutation route: {response.text}"
            )
        overview_html = overview.text
        retire_row = queue_overview_row(overview_html, _RETIRE_QUEUE)
        assert retire_row["Pending"] == "1", (
            f"the queue overview did not attribute the override row to its target: {retire_row!r}"
        )
        assert "Retiring" in retire_row["Retirement"], retire_row
        assert "1 blocker" in retire_row["Retirement"], retire_row
        assert f"/queues/{_ORIGIN_QUEUE}" not in overview_html, (
            "the queue overview attributed the override row to its placement label"
        )
        assert detail.status_code == 200, detail.text
        detail_html = detail.text
        assert "Retiring since" in detail_html
        assert "1 blocker" in detail_html
        assert "Overrides pending or scheduled" in detail_html
        assert str(job_id) in detail_html, (
            "the retiring queue detail did not list the effective-routed job"
        )
        assert f"taskq queues retirement-status {_RETIRE_QUEUE}" in detail_html

        code, out, err = await _run_cli(
            monkeypatch,
            pg_dsn,
            schema,
            ["doctor", "--actors", _DOCTOR_ACTORS_PATH],
        )
        doctor_text = f"{out} {err}"
        assert code == 0, f"doctor failed: {doctor_text}"
        assert f"queue '{_RETIRE_QUEUE}': RETIRING with 1 blocker(s) remaining" in doctor_text, (
            doctor_text
        )
        assert "1 override pending/scheduled" in doctor_text, doctor_text
        assert f"taskq queues retirement-status {_RETIRE_QUEUE}" in doctor_text

        code, out, err = await _run_cli(monkeypatch, pg_dsn, schema, ["insights", "balance"])
        insights_text = f"{out} {err}"
        assert code == 0, f"insights failed: {insights_text}"
        assert f"{_RETIRE_QUEUE} 1 0 0" in insights_text, (
            f"insights did not route the override row to its target queue: {insights_text}"
        )
        assert _ORIGIN_QUEUE not in insights_text, (
            "insights attributed the override row to its placement label"
        )

        summary = await tq.queue_summary()
        summary_counts = {
            row.queue: (row.pending, row.scheduled, row.running) for row in summary.queues
        }
        assert summary_counts[_RETIRE_QUEUE] == (1, 0, 0), summary_counts
        assert _ORIGIN_QUEUE not in summary_counts, summary_counts

        depths = await _published_leader_depths(monkeypatch, fleet)
        assert depths.get(_RETIRE_QUEUE) == 1, (
            f"the leader depth gauge did not route the override row to its target: {depths!r}"
        )
        assert _ORIGIN_QUEUE not in depths, (
            "the leader depth gauge attributed the override row to its placement label"
        )

        code, out, err = await _run_cli(
            monkeypatch,
            pg_dsn,
            schema,
            [
                "queues",
                "retarget-overrides",
                "--from",
                _RETIRE_QUEUE,
                "--to",
                _RETARGET_QUEUE,
            ],
        )
        retarget_text = f"{out} {err}"
        assert code == 0, f"retarget failed: {retarget_text}"
        assert "retargeted=1 remaining=0" in retarget_text, retarget_text
        retargeted = await tq.get_row(job_id)
        assert retargeted is not None
        assert (retargeted.queue, retargeted.queue_override) == (
            _ORIGIN_QUEUE,
            _RETARGET_QUEUE,
        ), "retargeting rewrote the placement label or left the override in place"

        code, out, err = await _run_cli(
            monkeypatch, pg_dsn, schema, ["queues", "retirement-status", _RETIRE_QUEUE]
        )
        final_text = f"{out} {err}"
        assert code == 0, f"retirement-status stayed blocked: {final_text}"
        assert "SAFE TO STOP CONSUMING" in final_text, final_text

        summary_after = await tq.queue_summary()
        after_counts = {
            row.queue: (row.pending, row.scheduled, row.running) for row in summary_after.queues
        }
        assert after_counts[_RETARGET_QUEUE] == (1, 0, 0), after_counts
        assert after_counts[_RETIRE_QUEUE] == (0, 0, 0), after_counts
