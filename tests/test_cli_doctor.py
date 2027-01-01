"""`taskq doctor`: a read-only capacity and configuration health report.

TaskQ deliberately refuses to fail boot on anything short of structural
stored-config drift - a worker that can do work must start. The cost of
that choice is that a whole family of misconfigurations produces no
error anywhere: an actor with no stored ``actor_config`` row never
dispatches, a ``queues`` row left behind by a queue move caps an actor
nobody thinks is capped, a stored ``max_concurrent=0`` drains an actor
that looks configured. `doctor` is the surface that pays that cost back:
one command an operator runs against a live deployment to see every one
of those conditions at once, named and explained.

Two properties make it usable, and both are pinned here. It is read-only
- an operator must be able to run it against production during an
incident without wondering whether it will write anything. And it never
exits non-zero on a warning: a diagnostic that fails the shell trains
people to stop running it, and `doctor` reports exactly the conditions
TaskQ has decided are workable. The non-zero-on-drift gate is a
different command (`actor-config diff`), which exists to be a CI gate.

Unit tier: the database reads are faked at the ``taskq.doctor.fetchers``
boundary, following ``tests/test_cli_actor_config_diff_exit_code.py``.
"""

# ruff: noqa: S608  # Why: every schema interpolation is a fixture-derived test
# identifier, and every value is $-bound (the tests/web_admin/test_batch_detail_pg.py
# header's own rule for the real-PG seeding this file carries).

import asyncio
import os
import re
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from typing import Any
from unittest.mock import AsyncMock

import asyncpg
import pytest
from pydantic import BaseModel
from typer.testing import CliRunner

from taskq._ids import new_job_id
from taskq.actor import ActorRef, actor
from taskq.actor_config_ops import ActorConfigRow
from taskq.cli import app
from taskq.queue_retirement import QueueRetirementStatus
from taskq.testing.assertions import plain_cli_output
from taskq.testing.fixtures import ModulePgSchema
from taskq.timescale import StorageMode
from taskq.worker.queue_ops import QueueRow

runner = CliRunner()


class _Payload(BaseModel):
    value: int


@actor(name="doctor_alpha", queue="default")
async def _doctor_alpha(payload: _Payload) -> None: ...


@actor(name="doctor_beta", queue="batch")
async def _doctor_beta(payload: _Payload) -> None: ...


_REGISTRY: Mapping[str, ActorRef[Any, Any]] = {
    "doctor_alpha": _doctor_alpha,
    "doctor_beta": _doctor_beta,
}
_REGISTRY_PATH = "tests.test_cli_doctor:_REGISTRY"


def provider_returning_none() -> None:
    """The shape of a provider factory that forgot its ``return``."""


# Writing SQL verbs: any of these appearing as a word in a statement the
# command issued means `doctor` is no longer read-only.  Word-boundary
# matched: a read selecting `updated_at` is not an UPDATE.
_WRITE_VERBS = re.compile(r"\b(insert|update|delete|truncate|drop|alter|create)\b", re.IGNORECASE)


def _row(
    actor_name: str,
    *,
    queue: str,
    max_concurrent: int | None = None,
    max_pending: int | None = None,
) -> ActorConfigRow:
    return ActorConfigRow(
        actor=actor_name,
        max_concurrent=max_concurrent,
        max_pending=max_pending,
        queue=queue,
        result_ttl=None,
        metadata={},
        updated_at="2026-01-01 00:00:00+00",
    )


def _patch_db(
    monkeypatch: pytest.MonkeyPatch,
    *,
    pg_dsn: str,
    schema: str,
    actor_rows: list[ActorConfigRow],
    queue_rows: list[QueueRow],
    storage_mode: StorageMode | None = StorageMode.VANILLA,
    downgraded_policies: Sequence[str] = (),
    imbalance_rows: list[dict[str, Any]] | None = None,
    wait_rows: list[dict[str, Any]] | None = None,
    overprovisioning_rows: list[dict[str, Any]] | None = None,
    drain_rows: list[dict[str, Any]] | None = None,
    cron_rows: list[dict[str, Any]] | None = None,
    retirement_statuses: Sequence[QueueRetirementStatus] = (),
) -> list[str]:
    """Point `doctor` at the module's real schema; fake the insight reads
    at the ``taskq.doctor.fetchers`` boundary.

    Returns the list every statement the command executes is recorded
    into, so the read-only property can be asserted rather than assumed.

    The command's reads live in ``taskq.doctor.fetchers`` and are patched
    there: the raw-connection reads (the stranded-jobs scan, the workers
    metadata read) answer from the REAL schema - the rows a test needs are
    seeded as real rows, and the connection is a recording proxy (COUNT,
    DON'T ANSWER, the house pattern of
    tests/test_cancel_where_bounded.py::_StatementRecordingPool), so the
    read-only pin scans the statements the command really issued. The
    insights reads ride the ``taskq.insights`` fetchers, faked as
    functions below like ``list_actor_configs`` is; their real-Postgres
    tier is ``tests/test_cli_doctor_insights_pg.py``.

    The ``*_rows`` insight parameters feed the four operational-insight
    families (the shapes ``fetch_queue_imbalance``, ``fetch_wait_distribution``,
    ``fetch_overprovisioning``, ``fetch_drain_estimates`` and
    ``fetch_cron_ledger`` return); empty by default, which is every
    pre-existing test's healthy fleet.

    ``storage_mode`` fakes the detected storage mode
    (``taskq.doctor.fetchers.detect_storage_mode``, patched here) - the
    rendering pins below inject each mode; the mode's DETECTION against real
    servers is pinned in ``test_storage_mode_detection.py`` and the
    three-mode lifecycle module.

    ``downgraded_policies`` fakes the license-downgrade probe
    (``taskq.doctor.fetchers._read_registered_policy_jobs``, patched here): the
    ``"proc:table"`` strings of the TimescaleDB policy jobs still
    registered on a server whose license was downgraded to apache after
    an earlier timescale-license deployment - the downgrade-drift arm's
    input. Empty (the default) on every healthy deployment.
    """
    executed: list[str] = []
    imbalance = [] if imbalance_rows is None else imbalance_rows
    wait = [] if wait_rows is None else wait_rows
    overprovisioning = [] if overprovisioning_rows is None else overprovisioning_rows
    drain = [] if drain_rows is None else drain_rows
    cron = [] if cron_rows is None else cron_rows
    retirement = list(retirement_statuses)

    real_connect = asyncpg.connect

    class _RecordingConn:
        """Recording proxy over the real connection: records every
        statement, then lets the real read answer."""

        def __init__(self, conn: Any) -> None:
            self._conn = conn

        async def execute(self, query: str, *args: Any) -> str:
            executed.append(query)
            return await self._conn.execute(query, *args)

        async def fetch(self, query: str, *args: Any) -> list[Any]:
            executed.append(query)
            return await self._conn.fetch(query, *args)

        async def fetchval(self, query: str, *args: Any) -> Any:
            executed.append(query)
            return await self._conn.fetchval(query, *args)

        async def fetchrow(self, query: str, *args: Any) -> Any:
            executed.append(query)
            return await self._conn.fetchrow(query, *args)

        async def close(self) -> None:
            await self._conn.close()

    async def fake_connect(dsn: str, **kwargs: Any) -> Any:
        # The command dials the per-module database the env pins; the
        # proxy records what it really issues. The real connect is bound
        # BEFORE the patch below replaces the ``taskq.doctor.fetchers.asyncpg.connect``
        # attribute (which IS the global asyncpg module's attr - the fake
        # must not call itself). The doctor's own budget kwargs
        # (timeout/command_timeout) are accepted and dropped: the proxy
        # records statements, not driver options.
        return _RecordingConn(await real_connect(pg_dsn))

    async def fake_detect_storage_mode(conn: Any) -> StorageMode | None:
        executed.append("fake: detect_storage_mode")
        return storage_mode

    async def fake_probe_registered_policy_jobs(conn: Any, schema: str) -> tuple[str, ...]:
        executed.append("fake: probe_registered_policy_jobs")
        return tuple(downgraded_policies)

    async def fake_list_actor_configs(conn: Any, **kwargs: Any) -> list[ActorConfigRow]:
        return actor_rows

    async def fake_list_queues(conn: Any, **kwargs: Any) -> list[QueueRow]:
        return queue_rows

    async def fake_fetch_queue_imbalance(conn: Any, **kwargs: Any) -> list[dict[str, Any]]:
        return list(imbalance)

    async def fake_fetch_wait_distribution(conn: Any, **kwargs: Any) -> list[dict[str, Any]]:
        return list(wait)

    async def fake_fetch_overprovisioning(conn: Any, **kwargs: Any) -> list[dict[str, Any]]:
        return list(overprovisioning)

    async def fake_fetch_drain_estimates(conn: Any, **kwargs: Any) -> list[dict[str, Any]]:
        return list(drain)

    async def fake_fetch_cron_ledger(conn: Any, **kwargs: Any) -> list[dict[str, Any]]:
        return list(cron)

    async def fake_queue_retirement_statuses(
        conn: Any, queues: Sequence[str] | None = None, **kwargs: Any
    ) -> dict[str, QueueRetirementStatus]:
        if queues is None:
            return {status.queue: status for status in retirement}
        wanted = set(queues)
        return {status.queue: status for status in retirement if status.queue in wanted}

    # The env-var scan reads the real process environment; the ambient
    # TASKQ_* variables must not decide what a finding test sees, and the
    # command must dial the module's own database.
    _clean_taskq_env(monkeypatch)
    monkeypatch.setenv("TASKQ_PG_DSN", pg_dsn)
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", schema)

    monkeypatch.setattr("taskq.doctor.fetchers.asyncpg.connect", fake_connect)
    monkeypatch.setattr("taskq.doctor.fetchers.list_actor_configs", fake_list_actor_configs)
    monkeypatch.setattr("taskq.doctor.fetchers.list_queues", fake_list_queues)
    monkeypatch.setattr("taskq.doctor.fetchers.fetch_queue_imbalance", fake_fetch_queue_imbalance)
    monkeypatch.setattr(
        "taskq.doctor.fetchers.fetch_wait_distribution", fake_fetch_wait_distribution
    )
    monkeypatch.setattr("taskq.doctor.fetchers.fetch_overprovisioning", fake_fetch_overprovisioning)
    monkeypatch.setattr("taskq.doctor.fetchers.fetch_drain_estimates", fake_fetch_drain_estimates)
    monkeypatch.setattr("taskq.doctor.fetchers.fetch_cron_ledger", fake_fetch_cron_ledger)
    monkeypatch.setattr(
        "taskq.doctor.fetchers.queue_retirement_statuses", fake_queue_retirement_statuses
    )
    monkeypatch.setattr("taskq.doctor.fetchers.detect_storage_mode", fake_detect_storage_mode)
    monkeypatch.setattr(
        "taskq.doctor.fetchers._read_registered_policy_jobs",
        fake_probe_registered_policy_jobs,
    )
    return executed


def _invoke(*extra: str) -> Any:
    return runner.invoke(app, ["doctor", "--actors", _REGISTRY_PATH, *extra])


async def test_doctor_stranded_scan_applies_the_worker_liveness_window(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A stale worker row does not serve its queue, as doctor reports it.

    The stranded-jobs scan filters worker rows by the admin liveness window -
    the same arm the leader sweep applies - because a worker whose heartbeat
    went stale is not dispatching: until the stale-worker sweep removes the
    row, counting it as serving would hide an unserved queue from the operator
    mid-incident, the false-green the sweep's own comment forbids.

    Driven through the command against seeded REAL rows, in both directions:
    a job routed to a queue whose only worker row is 120s stale must be
    reported as stranded, and the same job must leave the report once that
    row's heartbeat is fresh. A scan that dropped the liveness arm fails the
    first half; one that ignored the window entirely fails the second.
    """
    schema = module_pg_schema.schema_name
    ghost_queue = "ghost_q"
    _patch_db(
        monkeypatch,
        pg_dsn=module_pg_schema.pg_dsn,
        schema=schema,
        actor_rows=[_row("doctor_alpha", queue="default")],
        queue_rows=[],
    )
    # A routable-looking row: its actor HAS a config row, its queue has a
    # worker row - the only thing wrong is that the worker is dead.
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".actor_config (actor, queue) VALUES ($1, $2)',
        "doctor_alpha",
        "default",
    )
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".jobs '
        "(id, actor, queue, payload, max_attempts, retry_kind, status, scheduled_at) "
        "VALUES ($1, $2, $3, '{}'::jsonb, 3, 'transient', 'pending', clock_timestamp())",
        new_job_id(),
        "doctor_alpha",
        ghost_queue,
    )
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".workers (id, hostname, pid, queues, last_seen_at) '
        "VALUES ($1, 'h', 1, $2, clock_timestamp() - make_interval(secs => $3))",
        new_job_id(),
        [ghost_queue],
        120.0,
    )

    stale_report = await asyncio.to_thread(_invoke)

    assert stale_report.exit_code == 0, stale_report.output
    assert f"queue(s) '{ghost_queue}' that no live worker serves" in plain_cli_output(
        stale_report.output
    ), (
        "a stale worker row hid an unserved queue from doctor: the stranded scan "
        f"lost its liveness arm. Report:\n{stale_report.output}"
    )

    # The same row, now inside the liveness window (the default is 30s).
    await clean_pg_conn.execute(f'UPDATE "{schema}".workers SET last_seen_at = clock_timestamp()')

    live_report = await asyncio.to_thread(_invoke)

    assert live_report.exit_code == 0, live_report.output
    assert ghost_queue not in plain_cli_output(live_report.output), (
        "a live worker serves the queue, so nothing is stranded; doctor still "
        f"reported it:\n{live_report.output}"
    )


async def test_doctor_reports_actor_with_no_stored_config_row_as_never_dispatching(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The dispatch capacity gate joins ``actor_config``, so a registered
    actor with no row is not merely uncapped - it is never selected at
    all. Nothing fails anywhere; the jobs accumulate pending. This
    is the condition `doctor` most exists to surface, so the report must
    say what actually happens, not just note the row's absence."""
    _patch_db(
        monkeypatch,
        pg_dsn=module_pg_schema.pg_dsn,
        schema=module_pg_schema.schema_name,
        actor_rows=[_row("doctor_alpha", queue="default")],
        queue_rows=[],
    )

    result = await asyncio.to_thread(_invoke)

    assert "doctor_beta" in plain_cli_output(result.output)
    assert "never dispatches" in plain_cli_output(result.output).lower()


async def test_doctor_reports_queue_cap_staleness(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A ``queues`` row for a queue no actor is assigned to is a leftover - a
    queue move retires the assignment but the row's cap survives, and the
    next actor moved onto that queue silently inherits a cap nobody chose.
    The stale row is inert until it is not, which is exactly why it
    belongs in a health report rather than in an error."""
    _patch_db(
        monkeypatch,
        pg_dsn=module_pg_schema.pg_dsn,
        schema=module_pg_schema.schema_name,
        actor_rows=[
            _row("doctor_alpha", queue="default"),
            _row("doctor_beta", queue="batch"),
        ],
        queue_rows=[
            QueueRow(name="default", mode="strict_fifo", max_concurrent=None, paused_at=None),
            QueueRow(name="batch", mode="strict_fifo", max_concurrent=4, paused_at=None),
            QueueRow(name="retired_tier", mode="round_robin", max_concurrent=2, paused_at=None),
        ],
    )

    result = await asyncio.to_thread(_invoke)

    assert "retired_tier" in plain_cli_output(result.output)
    assert "stale" in plain_cli_output(result.output).lower()


async def test_doctor_labels_drain_mode_explicitly(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A stored ``max_concurrent=0`` is a deliberate drain, and an actor in
    drain mode is indistinguishable from a broken one by its symptoms:
    jobs enqueue and never run. The label is what separates "someone did
    this on purpose" from an incident."""
    _patch_db(
        monkeypatch,
        pg_dsn=module_pg_schema.pg_dsn,
        schema=module_pg_schema.schema_name,
        actor_rows=[
            _row("doctor_alpha", queue="default", max_concurrent=0),
            _row("doctor_beta", queue="batch", max_concurrent=4),
        ],
        queue_rows=[],
    )

    result = await asyncio.to_thread(_invoke)

    assert "drain" in plain_cli_output(result.output).lower(), (
        "a zero stored cap must be labelled drain mode, not printed as a bare 0"
    )


async def test_doctor_labels_stored_null_capacity_as_uncapped(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``NULL`` means "no actor-level cap" - a real configuration, not
    missing data. Printed as a blank it reads as a partially written row
    and sends the operator looking for a problem that is not there."""
    _patch_db(
        monkeypatch,
        pg_dsn=module_pg_schema.pg_dsn,
        schema=module_pg_schema.schema_name,
        actor_rows=[_row("doctor_alpha", queue="default", max_concurrent=None)],
        queue_rows=[],
    )

    result = await asyncio.to_thread(_invoke)

    assert "uncapped" in plain_cli_output(result.output).lower()


async def test_doctor_reports_incoherent_max_pending_below_max_concurrent(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``max_pending`` below ``max_concurrent`` cannot ever be satisfied: the
    actor is allowed fewer queued jobs than it is allowed to run at once,
    so the cap it was given is unreachable. Neither value is invalid on
    its own, which is why only a combination check can catch it."""
    _patch_db(
        monkeypatch,
        pg_dsn=module_pg_schema.pg_dsn,
        schema=module_pg_schema.schema_name,
        actor_rows=[_row("doctor_alpha", queue="default", max_concurrent=10, max_pending=2)],
        queue_rows=[],
    )

    result = await asyncio.to_thread(_invoke)

    assert "doctor_alpha" in plain_cli_output(result.output)
    assert "max_pending" in plain_cli_output(result.output)


async def test_doctor_reports_queue_cap_below_actor_cap_as_incoherent(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An actor cap above its queue's cap can never be reached - the queue
    binds first. It is the "I raised the cap and nothing happened" report
    in its stored form, and only visible by reading two tables together."""
    _patch_db(
        monkeypatch,
        pg_dsn=module_pg_schema.pg_dsn,
        schema=module_pg_schema.schema_name,
        actor_rows=[_row("doctor_alpha", queue="default", max_concurrent=20)],
        queue_rows=[QueueRow(name="default", mode="strict_fifo", max_concurrent=2, paused_at=None)],
    )

    result = await asyncio.to_thread(_invoke)

    assert "doctor_alpha" in plain_cli_output(result.output)
    assert "default" in plain_cli_output(result.output)


async def test_doctor_reports_retiring_queue_blockers_with_cli_remedies(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A retiring queue with blockers names the remaining categories and the
    exact CLI verbs that clear each one."""
    _patch_db(
        monkeypatch,
        pg_dsn=module_pg_schema.pg_dsn,
        schema=module_pg_schema.schema_name,
        actor_rows=[_row("doctor_alpha", queue="default", max_concurrent=4)],
        queue_rows=[],
        retirement_statuses=[
            QueueRetirementStatus(
                queue="retiring_q",
                retiring_at=datetime(2026, 1, 1, tzinfo=UTC),
                actor_assignments=1,
                override_pending_scheduled=2,
                override_running=1,
                override_terminal_retryable=1,
                producer_pending_scheduled=1,
                assignment_pending_scheduled=1,
                assignment_running=1,
                active_routed_rows=6,
                capped=True,
            )
        ],
    )

    result = await asyncio.to_thread(_invoke)
    output = plain_cli_output(result.output)

    assert result.exit_code == 0, output
    assert "retiring_q" in output
    assert "RETIRING with 7 blocker(s) remaining" in output
    assert "1 actor assignment(s)" in output
    assert "2 override pending/scheduled" in output
    assert "1 override running" in output
    assert "1 override terminal retryable" in output
    assert "1 non-override pending/scheduled" in output
    assert "1 assignment-routed pending/scheduled" in output
    assert "capped" in output.lower()
    assert "taskq queues retirement-status retiring_q" in output
    assert "taskq actor-config move-queue ACTOR NEW_QUEUE" in output
    assert "taskq queues retarget-overrides --from retiring_q --to NEW" in output


async def test_doctor_reports_retiring_queue_safe_to_stop_when_no_blockers(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_db(
        monkeypatch,
        pg_dsn=module_pg_schema.pg_dsn,
        schema=module_pg_schema.schema_name,
        actor_rows=[_row("doctor_alpha", queue="default", max_concurrent=4)],
        queue_rows=[],
        retirement_statuses=[
            QueueRetirementStatus(
                queue="drained_q",
                retiring_at=datetime(2026, 1, 1, tzinfo=UTC),
                actor_assignments=0,
                override_pending_scheduled=0,
                override_running=0,
                override_terminal_retryable=0,
                producer_pending_scheduled=0,
                assignment_pending_scheduled=0,
                assignment_running=0,
                active_routed_rows=0,
            )
        ],
    )

    result = await asyncio.to_thread(_invoke)
    output = plain_cli_output(result.output)

    assert result.exit_code == 0, output
    assert "drained_q" in output
    assert "no blockers remain; safe to stop consuming" in output
    assert "taskq queues retirement-status drained_q" in output


async def test_doctor_never_exits_non_zero_on_warnings(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A diagnostic that fails the shell on findings gets wrapped in
    ``|| true`` and then ignored. Every condition `doctor` reports is one
    TaskQ has decided a worker should keep running through, so reporting
    them must not be an error. Gating on drift is `actor-config diff`'s
    job, and keeping the two separate is what lets each be trusted."""
    _patch_db(
        monkeypatch,
        pg_dsn=module_pg_schema.pg_dsn,
        schema=module_pg_schema.schema_name,
        actor_rows=[
            # Every warnable condition at once: drain mode, an unreachable
            # actor cap under a smaller queue cap, and (via doctor_beta
            # having no row) the never-dispatches case.
            _row("doctor_alpha", queue="default", max_concurrent=0, max_pending=1),
        ],
        queue_rows=[
            QueueRow(name="retired_tier", mode="strict_fifo", max_concurrent=1, paused_at=None)
        ],
    )

    result = await asyncio.to_thread(_invoke)

    assert result.exit_code == 0, (
        f"doctor must exit 0 while reporting warnings; got {result.exit_code}: {result.output}"
    )


# ── The credential-provider channel ───────────────────────────────────


@pytest.mark.parametrize(
    ("argv", "env"),
    [
        (("--pg-credential-provider", "myapp.auth:make_provider"), None),
        ((), "myapp.auth:from_settings"),
    ],
    ids=["flag", "settings"],
)
async def test_doctor_authenticates_through_the_credential_provider(
    argv: tuple[str, ...],
    env: str | None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The report's connection can authenticate with a fetched credential.

    A managed-identity deployment has no static password in its DSN, so
    without this channel ``taskq doctor`` is the one command that cannot run
    on the fleet it is meant to diagnose. Both sources are honoured - the
    explicit flag and ``TASKQ_PG_CREDENTIAL_PROVIDER`` - and the resolved
    provider is what the read layer is handed.
    """
    sentinel = object()
    seen: dict[str, object] = {}
    refs: list[tuple[str, str]] = []

    def _fake_load(ref: str, *, option: str) -> object:
        refs.append((ref, option))
        return sentinel

    async def _fake_run(
        settings: Any,
        registry: Any,
        platform_grace_seconds: Any = None,
        *,
        pg_provider: Any = None,
    ) -> None:
        seen["provider"] = pg_provider

    _clean_taskq_env(monkeypatch)
    if env is not None:
        monkeypatch.setenv("TASKQ_PG_CREDENTIAL_PROVIDER", env)
    monkeypatch.setattr("taskq.cli.load_pg_credential_provider", _fake_load)
    monkeypatch.setattr("taskq.doctor.run", _fake_run)

    result = await asyncio.to_thread(_invoke, *argv)

    assert result.exit_code == 0, result.output
    assert seen["provider"] is sentinel
    assert refs == [(env or "myapp.auth:make_provider", "--pg-credential-provider")]


async def test_doctor_closes_the_credential_provider_it_loaded(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The one-shot command releases provider-owned credential sessions.

    Entra ID providers lazily own an aiohttp session. Loading one for a
    report and then abandoning it leaves that session and its connector
    alive in an in-process CLI host, and can emit unclosed-session warnings
    on interpreter teardown. The command owns the provider it resolves, so
    its bounded close belongs to the report's lifecycle, including a failed
    report.
    """

    class _Provider:
        def __init__(self) -> None:
            self.close_calls = 0

        async def aclose(self) -> None:
            self.close_calls += 1

    provider = _Provider()

    async def _fake_run(*args: Any, **kwargs: Any) -> None:
        raise RuntimeError("report failed after authentication")

    _clean_taskq_env(monkeypatch)
    monkeypatch.setattr("taskq.cli.load_pg_credential_provider", lambda *a, **kw: provider)
    monkeypatch.setattr("taskq.doctor.run", _fake_run)

    result = await asyncio.to_thread(_invoke, "--pg-credential-provider", "myapp.auth:provider")

    assert result.exit_code == 1
    assert "doctor failed:" in result.output
    assert provider.close_calls == 1, "the provider's owned session was left open"


async def test_doctor_without_a_provider_keeps_the_dsn_path(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """No provider configured means no provider handed to the reads."""
    seen: dict[str, object] = {}

    async def _fake_run(
        settings: Any,
        registry: Any,
        platform_grace_seconds: Any = None,
        *,
        pg_provider: Any = None,
    ) -> None:
        seen["provider"] = pg_provider

    _clean_taskq_env(monkeypatch)
    monkeypatch.setattr("taskq.doctor.run", _fake_run)

    result = await asyncio.to_thread(_invoke)

    assert result.exit_code == 0, result.output
    assert seen["provider"] is None


async def test_doctor_static_credentials_sentinel_keeps_the_dsn_path(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The sentinel ref is honoured here too: the report reads through the DSN."""
    seen: dict[str, object] = {}

    async def _fake_run(
        settings: Any,
        registry: Any,
        platform_grace_seconds: Any = None,
        *,
        pg_provider: Any = None,
    ) -> None:
        seen["provider"] = pg_provider

    _clean_taskq_env(monkeypatch)
    monkeypatch.setattr("taskq.doctor.run", _fake_run)

    result = await asyncio.to_thread(
        _invoke, "--pg-credential-provider", "taskq.auth:USE_STATIC_CREDENTIALS"
    )

    assert result.exit_code == 0, result.output
    assert seen["provider"] is None


async def test_doctor_fails_closed_on_a_provider_ref_that_resolves_to_none(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A factory returning ``None`` must not silently keep the DSN path: the
    shared resolver's refusal reaches doctor's stderr and exits 1."""
    _clean_taskq_env(monkeypatch)
    monkeypatch.setattr(
        "taskq.doctor.run",
        AsyncMock(side_effect=AssertionError("doctor ran despite an unusable provider")),
    )

    result = await asyncio.to_thread(
        _invoke, "--pg-credential-provider", "tests.test_cli_doctor:provider_returning_none"
    )

    assert result.exit_code == 1
    err = plain_cli_output(result.stderr)
    assert "resolved to None" in err
    assert "taskq.auth:USE_STATIC_CREDENTIALS" in err


async def test_doctor_reports_a_read_that_exceeds_its_budget_as_a_failure(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A wedged catalog must surface as the documented two-line failure, never
    as a hang and never as a report with families silently missing.

    The read set is wrapped in one wall-clock budget on top of each
    statement's ``command_timeout``; this pins the outer net: a read that
    overruns it aborts the command with the budget named, and the command's
    failure contract (``doctor failed: <cause>`` + the action line, exit 1)
    is what the operator sees.
    """
    _patch_db(
        monkeypatch,
        pg_dsn=module_pg_schema.pg_dsn,
        schema=module_pg_schema.schema_name,
        actor_rows=[_row("doctor_alpha", queue="default")],
        queue_rows=[],
    )

    async def wedged_fetch(conn: Any, **kwargs: Any) -> list[dict[str, Any]]:
        await asyncio.sleep(5)
        return []

    monkeypatch.setattr("taskq.doctor.fetchers.DOCTOR_TOTAL_TIMEOUT_S", 0.05)
    monkeypatch.setattr("taskq.doctor.fetchers.fetch_queue_imbalance", wedged_fetch)

    result = await asyncio.to_thread(_invoke)

    assert result.exit_code == 1, result.output
    assert "doctor failed: " in result.output
    assert "budget" in result.output, (
        "the failure must name the budget that tripped - 'doctor failed: TimeoutError' "
        f"alone sends the operator nowhere: {result.output}"
    )
    assert "findings (" not in result.output, (
        "a report that timed out mid-read must not render as if it had every family"
    )


async def test_a_statement_parked_behind_a_lock_reports_the_per_statement_budget(
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A catalog read blocked inside the server trips the driver's budget.

    The total-budget test above proves the outer net with a read that never
    answers from Python. This one parks a statement where a mid-incident
    production server parks it - behind a real lock - so the only thing that
    can end the read is ``command_timeout``, the per-statement bound
    ``collect()`` sets on the connection. Dropping that kwarg leaves doctor
    blocked on the lock until the outer budget, which would name 10s for a
    statement the operator's driver was told to abandon in a quarter of a
    second.
    """
    _clean_taskq_env(monkeypatch)
    monkeypatch.setenv("TASKQ_PG_DSN", module_pg_schema.pg_dsn)
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", module_pg_schema.schema_name)
    monkeypatch.setattr("taskq.doctor.fetchers.DOCTOR_COMMAND_TIMEOUT_S", 0.25)
    # The outer net is pushed far out of the way, so the only budget that can
    # end the parked read inside this test's own gate is the per-statement one
    # (which would still be 0.25s).
    monkeypatch.setattr("taskq.doctor.fetchers.DOCTOR_TOTAL_TIMEOUT_S", 60.0)

    # A pass-through that FORWARDS the doctor's driver bounds: the shared
    # _patch_db proxy drops them (it exists to record statements), and the
    # bound is exactly what this test is about.
    real_connect = asyncpg.connect

    async def forwarding_connect(dsn: str, **kwargs: Any) -> Any:
        return await real_connect(dsn, **kwargs)

    monkeypatch.setattr("taskq.doctor.fetchers.asyncpg.connect", forwarding_connect)

    # The stranded-jobs scan reads {schema}.jobs, so an ACCESS EXCLUSIVE lock
    # on it parks that statement in the server, not in the client.
    locker = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await locker.execute("BEGIN")
        await locker.execute(
            f'LOCK TABLE "{module_pg_schema.schema_name}".jobs IN ACCESS EXCLUSIVE MODE'
        )
        # 5s is far above the 0.25s statement budget and far below the 60s
        # total one: a doctor that dropped command_timeout parks here and
        # fails this gate instead of quietly reporting the wrong budget.
        async with asyncio.timeout(5):
            result = await asyncio.to_thread(_invoke)
    finally:
        await locker.execute("ROLLBACK")
        await locker.close()

    assert result.exit_code == 1, result.output
    assert "doctor failed: " in result.output
    assert "per statement" in result.output, (
        f"the failure must name the per-statement budget that tripped: {result.output}"
    )
    assert "findings (" not in result.output


async def test_doctor_is_read_only(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Operators run `doctor` mid-incident against production. It must not be
    a command anyone has to reason about before running: no statement it
    issues may write. A reporting tool that repairs what it finds also
    destroys the evidence of what went wrong."""
    executed = _patch_db(
        monkeypatch,
        pg_dsn=module_pg_schema.pg_dsn,
        schema=module_pg_schema.schema_name,
        actor_rows=[_row("doctor_alpha", queue="default", max_concurrent=0)],
        queue_rows=[
            QueueRow(name="retired_tier", mode="strict_fifo", max_concurrent=1, paused_at=None)
        ],
    )

    result = await asyncio.to_thread(_invoke)

    assert result.exit_code == 0, (
        "the read-only property is only meaningful once the command runs; "
        f"exit_code={result.exit_code} output={result.output!r}"
    )
    offenders = [statement for statement in executed if _WRITE_VERBS.search(statement)]
    assert offenders == [], f"doctor issued writing statements: {offenders}"


async def test_doctor_on_a_healthy_deployment_exits_zero_without_condition_findings(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Control: with every registered actor seeded and every queue row
    matching a live assignment, no condition family fires. The storage-mode
    and engine families still render their informational lines; this control
    rejects false condition findings rather than requiring an empty report."""
    _patch_db(
        monkeypatch,
        pg_dsn=module_pg_schema.pg_dsn,
        schema=module_pg_schema.schema_name,
        actor_rows=[
            _row("doctor_alpha", queue="default", max_concurrent=4, max_pending=100),
            _row("doctor_beta", queue="batch", max_concurrent=2, max_pending=100),
        ],
        queue_rows=[
            QueueRow(name="default", mode="strict_fifo", max_concurrent=None, paused_at=None),
            QueueRow(name="batch", mode="strict_fifo", max_concurrent=None, paused_at=None),
        ],
    )

    result = await asyncio.to_thread(_invoke)

    assert result.exit_code == 0
    lowered = plain_cli_output(result.output).lower()
    assert "never dispatches" not in lowered
    assert "drain" not in lowered
    assert "unserved" not in lowered
    assert "unknown taskq_" not in lowered


async def test_doctor_reports_pending_jobs_whose_actor_has_no_registry_or_config_row(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`doctor`'s own stated purpose is to surface "an actor with no stored
    ``actor_config`` row [that] never dispatches" (module docstring, and
    the previous test's assertion string). But the finding families only
    computes ``set(registry) - set(stored_by_actor)`` - actors the CURRENT
    process still declares. It never reads the ``jobs`` table, so a job
    already sitting ``pending``/``scheduled`` for an actor name that is in
    NEITHER the registry NOR ``actor_config`` - the shape left behind when
    an actor is renamed or removed from the codebase but old producers or
    old rows still reference the retired name - is invisible to `doctor`
    even though it can never dispatch for exactly the reason `doctor`
    exists to name.

    Confirmed live against a real worker+Postgres: a job was inserted with
    ``actor='ghost_actor_not_registered'`` (no registry entry, no
    actor_config row). `taskq doctor --actors myapp.actors:registry`
    printed "no findings - every registered actor has a stored row and
    every queue row backs a live assignment." The only place this
    surfaced was a leader-only sweep log line
    (``stranded-jobs-no-actor-config``, ``taskq/worker/_leader_sweeps.py``)
    that does not fire for 60 seconds and only when a worker happens to be
    elected leader - not something `doctor`, a read-only, on-demand,
    run-anytime command, should depend on.

    Resolving an unknown worker module is not silent in the enqueue-time
    check a Postgres queue can make: the job is claimed and fails loudly
    with a named error
    rather than sitting unclaimed forever with nothing to say why. TaskQ's
    dispatch SQL instead joins ``actor_config``, so a job like this is
    never even a dispatch candidate - no attempt, no error, nothing. If
    TaskQ keeps the "never a candidate" dispatch design (its documented,
    deliberate tradeoff - troubleshooting.md, "Stranded jobs: ... The
    detector only warns - it does not delete or reassign."), the burden
    shifts entirely onto `doctor` and the stranded-jobs sweep to be the
    loud surface instead of a dispatch-time error - and
    `doctor` is the one of those two an operator can run on demand,
    read-only, mid-incident, without waiting up to 60s for a leader tick.

    This test pins the behaviour `doctor` should have: scan pending/
    scheduled ``jobs`` rows for actor names with no stored ``actor_config``
    row (the same condition the stranded-jobs sweep already computes,
    see ``_stranded_jobs_loop``'s ``no_actor_config`` shape in
    ``taskq/worker/_leader_sweeps.py``) and report them the same way it
    reports a registered actor with no row today.
    """
    # The stranded scan reads the real schema: the ghost actor's pending
    # job is a real row (no registry entry, no actor_config row).
    schema = module_pg_schema.schema_name
    await clean_pg_conn.execute(
        f"""INSERT INTO "{schema}".jobs (
                id, actor, queue, payload, payload_schema_ver, max_attempts,
                retry_kind, status, priority, attempt, metadata,
                created_at, scheduled_at)
            VALUES ($1, 'ghost_actor_not_registered', 'default', '{{}}'::jsonb,
                1, 3, 'transient', 'pending', 0, 0, '{{}}'::jsonb, now(), now())""",
        new_job_id(),
    )
    _patch_db(
        monkeypatch,
        pg_dsn=module_pg_schema.pg_dsn,
        schema=schema,
        actor_rows=[
            _row("doctor_alpha", queue="default"),
            _row("doctor_beta", queue="batch"),
        ],
        queue_rows=[],
    )

    # The jobs scan reads the seeded row through the real schema; the
    # assertion below is on the CLI's *printed report*, not on the query
    # shape, so it stays valid across implementations that read jobs via
    # fetch, a dedicated helper, or otherwise.

    result = await asyncio.to_thread(_invoke)

    output = plain_cli_output(result.output).lower()
    # The behaviour this test pins: doctor must name an orphaned pending
    # job's actor even though that actor is in neither the registry nor
    # actor_config - the jobs-side scan is what makes the name knowable,
    # where the registry walk (set(registry) - set(stored_by_actor)) cannot
    # surface a name the current process no longer declares.
    assert "ghost_actor_not_registered" in output, (
        "doctor did not report a pending job for an actor absent from both "
        "the registry and actor_config - this is the exact 'never "
        "dispatches, no error anywhere' condition doctor's own docstring "
        "says it exists to surface. The scan must cover pending/scheduled "
        "jobs rows with no stored actor_config row, the same condition the "
        "leader's stranded-jobs sweep computes (see _stranded_jobs_loop's "
        "'stranded-jobs-no-actor-config' event in "
        "taskq/worker/_leader_sweeps.py)."
    )


# ── Attributed event-loop stalls (the workers metadata tally) ─────────


async def test_doctor_reports_attributed_stalls_from_worker_metadata(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A worker's stall tally rides the workers row metadata the heartbeat
    already rewrites, so doctor reads it without any new write surface:
    a non-empty tally becomes a finding naming the actor, the kind and
    the remedy, pointing back at the warning that carries the file:line."""
    # The tally is a real workers row's jsonb metadata.
    await clean_pg_conn.execute(
        f"""INSERT INTO "{module_pg_schema.schema_name}".workers
                (id, hostname, pid, queues, metadata, last_seen_at)
            VALUES ($1, 'doctor-stall-live', 4242, ARRAY['default']::text[], $2::jsonb,
                    clock_timestamp())""",
        "11111111-1111-1111-1111-111111111111",
        '{"loop_stalls": {"send_email": {"gil_held": 12, "blocking_call": 3}}}',
    )
    await clean_pg_conn.execute(
        f"""INSERT INTO "{module_pg_schema.schema_name}".workers
                (id, hostname, pid, queues, metadata, last_seen_at)
            VALUES ($1, 'doctor-stall-stale', 4243, ARRAY['default']::text[], $2::jsonb,
                    clock_timestamp() - make_interval(secs => $3))""",
        "22222222-2222-2222-2222-222222222222",
        '{"loop_stalls": {"send_email": {"gil_held": 99}}}',
        120.0,
    )
    _patch_db(
        monkeypatch,
        pg_dsn=module_pg_schema.pg_dsn,
        schema=module_pg_schema.schema_name,
        actor_rows=[_row("doctor_alpha", queue="default"), _row("doctor_beta", queue="batch")],
        queue_rows=[],
    )

    result = await asyncio.to_thread(_invoke)

    assert "send_email" in plain_cli_output(result.output)
    assert "gil_held" in plain_cli_output(result.output)
    assert "worker 11111111-1111-1111-1111-111111111111" in plain_cli_output(result.output)
    assert "worker 22222222-2222-2222-2222-222222222222" not in plain_cli_output(result.output)
    # gil_held dominates (12 against 3), so the finding's remedy is the
    # GIL one.
    assert "chunk" in plain_cli_output(result.output)
    assert "event-loop-stall-attributed" in plain_cli_output(result.output)


async def test_doctor_is_silent_when_no_worker_attributed_stalls(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Clean fleet: no tally in any workers row, no attribution finding
    and no actor named for one."""
    # A real workers row whose metadata carries no tally.
    await clean_pg_conn.execute(
        f"""INSERT INTO "{module_pg_schema.schema_name}".workers
                (id, hostname, pid, queues, metadata)
            VALUES ($1, 'doctor-clean-host', 4242, ARRAY['default']::text[],
                '{{"notify_enabled": true, "max_concurrency": 4}}'::jsonb)""",
        "11111111-1111-1111-1111-111111111111",
    )
    _patch_db(
        monkeypatch,
        pg_dsn=module_pg_schema.pg_dsn,
        schema=module_pg_schema.schema_name,
        actor_rows=[_row("doctor_alpha", queue="default"), _row("doctor_beta", queue="batch")],
        queue_rows=[],
    )

    result = await asyncio.to_thread(_invoke)

    assert "send_email" not in plain_cli_output(result.output)
    assert "stalled the event loop" not in plain_cli_output(result.output)


async def test_doctor_platform_grace_below_worst_case_reports_the_sigkill_risk(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The platform's stop grace is invisible to the running worker, so a
    deployment that pinned it against an older, smaller worst case gets
    SIGKILLed mid-teardown on every shutdown after the tail grew. Doctor
    names the shortfall and the fix when the operator supplies the number."""
    _patch_db(
        monkeypatch,
        pg_dsn=module_pg_schema.pg_dsn,
        schema=module_pg_schema.schema_name,
        actor_rows=[_row("doctor_alpha", queue="default")],
        queue_rows=[],
    )

    result = await asyncio.to_thread(_invoke, "--platform-grace-seconds", "30")

    assert "below the worker's modelled worst-case shutdown" in plain_cli_output(result.output)
    assert "crash reclaim" in plain_cli_output(result.output)
    assert "SIGKILL" in plain_cli_output(result.output)


async def test_doctor_platform_grace_above_worst_case_confirms_coverage(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_db(
        monkeypatch,
        pg_dsn=module_pg_schema.pg_dsn,
        schema=module_pg_schema.schema_name,
        actor_rows=[_row("doctor_alpha", queue="default")],
        queue_rows=[],
    )

    result = await asyncio.to_thread(_invoke, "--platform-grace-seconds", "600")

    assert "covers the worker's modelled worst-case shutdown" in plain_cli_output(result.output)
    assert "SIGKILL" not in plain_cli_output(result.output)


# ── Unknown TASKQ_ environment variables (the config-drift family) ────


def _clean_taskq_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Strip every ambient ``TASKQ_`` variable so the env scan under test
    starts from a known-clean process environment. The sanctioned
    monkeypatch seam - a bare ``os.environ`` write has no teardown on the
    failure path - and the same discipline conftest applies to the
    OTel trigger variables: the scan reads the REAL process environment
    at doctor runtime, so the developer's ambient ``TASKQ_*`` must not
    decide what a finding test sees."""
    for name in list(os.environ):
        if name.startswith("TASKQ_"):
            monkeypatch.delenv(name, raising=False)


async def test_doctor_reports_unknown_taskq_env_var_naming_the_closest_real_name(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    tmp_path: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The audit's real config-drift trap: a typo'd ``TASKQ_`` variable
    (``TASKQ_MAX_PENDNG_LOCK_TIMEOUT_MS``, missing the second C) loads
    noiselessly - the settings loader reads only the names it defines -
    and the intended field applies its documented default with no error
    anywhere. Doctor must name the offender and the closest real setting
    name, the one-character-drift remedy a typo almost always wants."""
    _patch_db(
        monkeypatch,
        pg_dsn=module_pg_schema.pg_dsn,
        schema=module_pg_schema.schema_name,
        actor_rows=[_row("doctor_alpha", queue="default"), _row("doctor_beta", queue="batch")],
        queue_rows=[],
    )
    monkeypatch.setenv("DOTENV_DIR", str(tmp_path))
    monkeypatch.setenv("TASKQ_MAX_PENDNG_LOCK_TIMEOUT_MS", "5000")

    result = await asyncio.to_thread(_invoke)

    assert "unknown TASKQ_ setting: TASKQ_MAX_PENDNG_LOCK_TIMEOUT_MS" in plain_cli_output(
        result.output
    )
    # The layer the operator has to go and fix: the same name means different
    # edits when it is exported in a shell than when it sits in a file.
    assert "(set in the process environment)" in plain_cli_output(result.output)
    assert "did you mean TASKQ_MAX_PENDING_LOCK_TIMEOUT_MS?" in plain_cli_output(result.output)
    # The consequence is stated, not just the name: the report must tell
    # the operator why an unknown variable is worth acting on.
    assert "a typo applies defaults silently" in plain_cli_output(result.output)


async def test_doctor_reports_no_unknown_env_finding_when_every_taskq_var_is_known(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Control: a fully legitimate ``TASKQ_`` environment - core settings,
    an SSO sub-config's variable, a deprecated no-op - produces no
    unknown-setting finding. Without this, a scan that flagged every
    prefixed name would bury real findings in false positives."""
    _clean_taskq_env(monkeypatch)
    _patch_db(
        monkeypatch,
        pg_dsn=module_pg_schema.pg_dsn,
        schema=module_pg_schema.schema_name,
        actor_rows=[_row("doctor_alpha", queue="default"), _row("doctor_beta", queue="batch")],
        queue_rows=[],
    )
    monkeypatch.setenv("TASKQ_MAX_PENDING_LOCK_TIMEOUT_MS", "5000")
    monkeypatch.setenv("TASKQ_OIDC_ISSUER", "https://login.microsoftonline.com/tenant/v2.0")
    monkeypatch.setenv("TASKQ_DISPATCH_SCOPE_BY_HOME_QUEUE", "false")

    result = await asyncio.to_thread(_invoke)

    assert "unknown TASKQ_ setting" not in plain_cli_output(result.output)


async def test_doctor_unknown_env_finding_is_actionable_for_a_name_no_setting_resembles(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A ``TASKQ_`` variable that matches no real setting's name gets the
    honest remedy - "no similar setting name exists" - not a guessed
    suggestion: a hint pointing at an unrelated setting sends the operator
    editing the wrong line."""
    _clean_taskq_env(monkeypatch)
    _patch_db(
        monkeypatch,
        pg_dsn=module_pg_schema.pg_dsn,
        schema=module_pg_schema.schema_name,
        actor_rows=[_row("doctor_alpha", queue="default"), _row("doctor_beta", queue="batch")],
        queue_rows=[],
    )
    monkeypatch.setenv("TASKQ_FLEET_ENCHILADA_MODE", "1")

    result = await asyncio.to_thread(_invoke)

    assert "unknown TASKQ_ setting: TASKQ_FLEET_ENCHILADA_MODE" in plain_cli_output(result.output)
    assert "no similar setting name exists" in plain_cli_output(result.output)
    assert "docs/guides/configuration.md" in plain_cli_output(result.output)


async def test_doctor_reports_a_typo_set_only_in_a_dotenv_file(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    tmp_path: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A typo that never reaches ``os.environ`` is still reported, and the
    finding says the file layer is where it lives: the settings loader reads
    the ``.env`` cascade, so a file-only typo applies its default just as
    silently, and pointing the operator at their shell would be wrong."""
    _patch_db(
        monkeypatch,
        pg_dsn=module_pg_schema.pg_dsn,
        schema=module_pg_schema.schema_name,
        actor_rows=[_row("doctor_alpha", queue="default")],
        queue_rows=[],
    )
    (tmp_path / ".env").write_text("TASKQ_MAX_PENDNG_LOCK_TIMEOUT_MS=5000\n", encoding="utf-8")
    monkeypatch.setenv("DOTENV_DIR", str(tmp_path))

    result = await asyncio.to_thread(_invoke)

    out = plain_cli_output(result.output)
    assert "unknown TASKQ_ setting: TASKQ_MAX_PENDNG_LOCK_TIMEOUT_MS (set in a .env file)" in out
    assert "did you mean TASKQ_MAX_PENDING_LOCK_TIMEOUT_MS?" in out


async def test_doctor_names_both_layers_when_a_typo_is_set_twice(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    tmp_path: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A typo configured in the shell and in a ``.env`` file is one finding
    naming both layers: removing only one of them leaves the drift in place."""
    _patch_db(
        monkeypatch,
        pg_dsn=module_pg_schema.pg_dsn,
        schema=module_pg_schema.schema_name,
        actor_rows=[_row("doctor_alpha", queue="default")],
        queue_rows=[],
    )
    (tmp_path / ".env").write_text("TASKQ_MAX_PENDNG_LOCK_TIMEOUT_MS=5000\n", encoding="utf-8")
    monkeypatch.setenv("DOTENV_DIR", str(tmp_path))
    monkeypatch.setenv("TASKQ_MAX_PENDNG_LOCK_TIMEOUT_MS", "5000")

    result = await asyncio.to_thread(_invoke)

    out = plain_cli_output(result.output)
    assert (
        "TASKQ_MAX_PENDNG_LOCK_TIMEOUT_MS (set in a .env file and the process environment)" in out
    )


def test_unknown_env_scan_ignores_non_taskq_names() -> None:
    """The scan is scoped to the ``TASKQ_`` namespace: the process
    environment's other variables are not TaskQ's to report."""
    from taskq.doctor import unknown_taskq_env_vars

    assert (
        unknown_taskq_env_vars(
            {
                "PATH": "/usr/bin",
                "TASKQ_PG_DSN": "postgresql://t:t@h/db",
                "OTEL_SDK_DISABLED": "true",
            }
        )
        == []
    )


def test_unknown_env_scan_includes_typos_from_the_dotenv_cascade(
    tmp_path: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A typo in ``.env`` is reported even when it is not exported.

    The settings loader and the scan must see the same file layer: a typo
    that never reaches ``os.environ`` otherwise applies the default silently
    while doctor's process-only scan reports a clean configuration.
    """
    from taskq.doctor import unknown_taskq_env_vars

    typo = "TASKQ_MAX_PENDNG_LOCK_TIMEOUT_MS"
    (tmp_path / ".env").write_text(
        f"{typo}=5000\nTASKQ_PG_DSN=postgresql://t:t@h/db\n", encoding="utf-8"
    )
    _clean_taskq_env(monkeypatch)
    monkeypatch.setenv("DOTENV_DIR", str(tmp_path))

    assert unknown_taskq_env_vars() == [typo]


@pytest.mark.parametrize("read_environ", [True, False], ids=["environ_on", "environ_off"])
def test_unknown_env_scan_reads_the_layers_the_loader_reads(
    read_environ: bool,
    tmp_path: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The scan follows ``DOTENV_READ_ENVIRON`` exactly as ``load()`` does.

    The knob decides which layers are this deployment's configuration at all, so
    the scan must agree with the loader: with it off, a typo exported into the
    process environment is not something TaskQ reads (neither for values nor for
    drift), while the same typo in a ``.env`` file still is.
    """
    from taskq.doctor import unknown_taskq_env_vars

    file_typo = "TASKQ_MAX_PENDNG_LOCK_TIMEOUT_MS"
    shell_typo = "TASKQ_MAX_CONCURENCY"
    (tmp_path / ".env").write_text(f"{file_typo}=5000\n", encoding="utf-8")
    _clean_taskq_env(monkeypatch)
    monkeypatch.delenv("DOTENV_READ_DOTFILES", raising=False)
    monkeypatch.setenv("DOTENV_DIR", str(tmp_path))
    monkeypatch.setenv("DOTENV_READ_ENVIRON", "true" if read_environ else "false")
    monkeypatch.setenv(shell_typo, "4")

    unknown = unknown_taskq_env_vars()

    assert file_typo in unknown
    assert (shell_typo in unknown) is read_environ


def test_unknown_env_scan_drops_the_dotfile_layer_when_the_loader_does(
    tmp_path: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``DOTENV_READ_DOTFILES=false`` takes the files out of the scan, not the environment.

    Same parity rule as the environment knob: a name the loader would never read
    from a file is not this deployment's configuration.
    """
    from taskq.doctor import unknown_taskq_env_vars

    (tmp_path / ".env").write_text("TASKQ_MAX_PENDNG_LOCK_TIMEOUT_MS=5000\n", encoding="utf-8")
    _clean_taskq_env(monkeypatch)
    monkeypatch.setenv("DOTENV_DIR", str(tmp_path))
    monkeypatch.setenv("DOTENV_READ_DOTFILES", "false")
    monkeypatch.setenv("TASKQ_MAX_CONCURENCY", "4")

    assert unknown_taskq_env_vars() == ["TASKQ_MAX_CONCURENCY"]


def test_unknown_env_scan_with_an_explicit_mapping_ignores_the_dotfile_cascade(
    tmp_path: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An explicit mapping is the caller's whole picture of the deployment.

    The caller passes the names it wants judged; adding a typo from the
    developer's or the deploy directory's ``.env`` file would report a name the
    caller deliberately did not supply.
    """
    from taskq.doctor import unknown_taskq_env_vars

    (tmp_path / ".env").write_text("TASKQ_MAX_PENDNG_LOCK_TIMEOUT_MS=5000\n", encoding="utf-8")
    _clean_taskq_env(monkeypatch)
    monkeypatch.setenv("DOTENV_DIR", str(tmp_path))
    # An explicit source is the caller's choice even when the ambient loader
    # knobs would disable that source for an implicit scan.
    monkeypatch.setenv("DOTENV_READ_ENVIRON", "false")

    assert unknown_taskq_env_vars({"TASKQ_MAX_CONCURENCY": "4"}) == ["TASKQ_MAX_CONCURENCY"]


def test_unknown_env_scan_reports_cascade_keys_whose_values_are_references(
    tmp_path: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A cascade key is reported by its name, whatever its value refers to.

    ``.env`` values routinely interpolate other variables; the scan answers
    "which names did the operator configure", so a value made only of a
    `${...}` reference must neither hide its own key nor invent one.
    """
    from taskq.doctor import unknown_taskq_env_vars

    typo = "TASKQ_MAX_PENDNG_LOCK_TIMEOUT_MS"
    (tmp_path / ".env").write_text(f"{typo}=${{TASKQ_PG_DSN}}\n", encoding="utf-8")
    _clean_taskq_env(monkeypatch)
    monkeypatch.setenv("DOTENV_DIR", str(tmp_path))

    assert unknown_taskq_env_vars() == [typo]


# ── The storage-mode family: the detected mode, first in every report ──


async def test_doctor_leads_with_the_detected_storage_mode_vanilla(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The vanilla mode renders its one-glance consequences: plain tables,
    no hypertables, no columnstore, retention owned by the row-level
    sweeps. It is the first finding in the report - the ground the rest
    of the report's advice stands on."""
    _patch_db(
        monkeypatch,
        pg_dsn=module_pg_schema.pg_dsn,
        schema=module_pg_schema.schema_name,
        actor_rows=[_row("doctor_alpha", queue="default")],
        queue_rows=[],
        storage_mode=StorageMode.VANILLA,
    )

    result = await asyncio.to_thread(_invoke)

    assert (
        "storage mode: vanilla - plain tables - no hypertables, no columnstore; "
        "retention is the row-level sweeps (bounded batch deletes)" in result.output
    )
    # First finding-family, literally: the first bullet under the findings
    # header is the storage-mode line, ahead of every other family.
    findings_at = result.output.index("findings (")
    tail = result.output[findings_at:]
    assert re.match(r"findings \(\d+\):\n  - storage mode: ", tail), tail.splitlines()[:3]
    # The vanilla mode with the flag off is the world's default deployment:
    # no drift arm fired.
    assert "storage mode drift" not in result.output


async def test_doctor_leads_with_the_detected_storage_mode_tsl(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The full TSL mode renders the whole consequence chain: hypertables,
    the archive columnstore, policy-driven chunk-drop retention - and the
    boundary the sweeps still own (expire_at exactness inside young
    chunks)."""
    _patch_db(
        monkeypatch,
        pg_dsn=module_pg_schema.pg_dsn,
        schema=module_pg_schema.schema_name,
        actor_rows=[_row("doctor_alpha", queue="default")],
        queue_rows=[],
        storage_mode=StorageMode.TIMESCALE_TSL,
    )

    result = await asyncio.to_thread(_invoke)

    assert (
        "storage mode: timescale-tsl - hypertables + columnstore on the archive "
        "tables + policy-driven chunk-drop retention; the row-level sweeps still "
        "expire inside young chunks and remain the only expire_at-exact mechanism" in result.output
    )
    assert "storage mode drift" not in result.output


async def test_doctor_leads_with_the_detected_storage_mode_apache(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The apache mode renders the mode's truth in one glance: hypertables
    yes, columnstore no, chunk-drop policies no (they are Timescale-license
    features the server refuses under its license), retention back with
    the row-level sweeps."""
    _patch_db(
        monkeypatch,
        pg_dsn=module_pg_schema.pg_dsn,
        schema=module_pg_schema.schema_name,
        actor_rows=[_row("doctor_alpha", queue="default")],
        queue_rows=[],
        storage_mode=StorageMode.TIMESCALE_APACHE,
    )

    result = await asyncio.to_thread(_invoke)

    assert (
        "storage mode: timescale-apache - hypertables, rowstore - the chunk-drop "
        "policies AND the columnstore are Timescale-license features this "
        "server's license disables, so retention is the row-level sweeps "
        "(bounded batch deletes)" in result.output
    )
    assert "storage mode drift" not in result.output


async def test_doctor_names_the_license_downgrade_drift_apache_with_live_policies(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The family's second red arm, measured on real 2.30.1: a server
    converted under the full TSL license and then downgraded to apache
    keeps its five policy jobs registered - and they FAIL on every
    background run under the downgraded license (measured
    ``sqlerrcode 0A000``, retried forever), while the row-level sweeps
    defer the aged end to them (the retention-policy floor). Rows older
    than the dead policies' horizon strand: nothing deletes them. A
    doctor that renders only the mode's healthy summary ("retention is
    the row-level sweeps") LIES on this server - the drift arm must name
    the stranded state, its mechanism, and the honest remedy (restore the
    license; the policies cannot be removed under apache - every removal
    API refuses too)."""
    _patch_db(
        monkeypatch,
        pg_dsn=module_pg_schema.pg_dsn,
        schema=module_pg_schema.schema_name,
        actor_rows=[_row("doctor_alpha", queue="default")],
        queue_rows=[],
        storage_mode=StorageMode.TIMESCALE_APACHE,
        downgraded_policies=(
            "policy_retention:job_events",
            "policy_retention:jobs_archive",
            "policy_retention:job_attempts_archive",
            "policy_compression:jobs_archive",
            "policy_compression:job_attempts_archive",
        ),
    )

    result = await asyncio.to_thread(_invoke)

    assert (
        "storage mode drift: this server's timescaledb.license is 'apache' but 5 "
        "TimescaleDB policy job(s) from an earlier timescale-license deployment are "
        "still registered" in result.output
    ), result.output
    # The mechanism, named so the operator believes it: the policies fail on
    # every run and the sweeps defer to them - the strand is real, not cosmetic.
    assert "fail on every" in result.output
    assert "strand" in result.output
    # The honest remedy: the license cannot be worked around - the removal
    # APIs refuse under apache too - so the way out is the license restore.
    assert "ALTER SYSTEM SET timescaledb.license = 'timescale'" in result.output


async def test_doctor_flags_the_flag_on_vanilla_drift_as_unworkable(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The family's one red arm: the environment's flag says hypertables,
    the server detects vanilla. That contradiction is not workable - the
    next ``taskq migrate up`` refuses - so the report names the refusal,
    the setting, and both remedies."""
    _patch_db(
        monkeypatch,
        pg_dsn=module_pg_schema.pg_dsn,
        schema=module_pg_schema.schema_name,
        actor_rows=[_row("doctor_alpha", queue="default")],
        queue_rows=[],
        storage_mode=StorageMode.VANILLA,
    )
    monkeypatch.setenv("TASKQ_TIMESCALEDB_HYPERTABLES", "true")

    result = await asyncio.to_thread(_invoke)

    assert (
        "storage mode drift: TASKQ_TIMESCALEDB_HYPERTABLES=true but this server "
        "detects vanilla" in result.output
    )
    assert "TimescaleDBUnavailableError" in result.output


async def test_doctor_flag_on_tsl_is_no_drift(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The aligned case - flag on, server detects the full TSL mode - is
    the family's green: the mode line, no drift arm."""
    _patch_db(
        monkeypatch,
        pg_dsn=module_pg_schema.pg_dsn,
        schema=module_pg_schema.schema_name,
        actor_rows=[_row("doctor_alpha", queue="default")],
        queue_rows=[],
        storage_mode=StorageMode.TIMESCALE_TSL,
    )
    monkeypatch.setenv("TASKQ_TIMESCALEDB_HYPERTABLES", "true")

    result = await asyncio.to_thread(_invoke)

    assert "storage mode: timescale-tsl" in result.output
    assert "storage mode drift" not in result.output


async def test_doctor_stays_read_only_with_the_storage_mode_family(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The mode detection rides the report's existing read-only connection
    and must not add a write to it: the recorded statement log carries no
    write verb (the detection's probes are catalog reads)."""
    executed = _patch_db(
        monkeypatch,
        pg_dsn=module_pg_schema.pg_dsn,
        schema=module_pg_schema.schema_name,
        actor_rows=[_row("doctor_alpha", queue="default")],
        queue_rows=[],
        storage_mode=StorageMode.TIMESCALE_TSL,
    )

    result = await asyncio.to_thread(_invoke)

    assert result.exit_code == 0
    for statement in executed:
        assert not _WRITE_VERBS.search(statement), statement


# ── Operational-insight families (the insights.py reads) ───────────────
#
# The rows below are the shapes taskq.insights' fetchers return (the PG
# tier for these families lives in tests/test_cli_doctor_insights_pg.py,
# which seeds the pathological shapes in a real container).


def _imbalance_row(**over: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "queue": "batch",
        "depth": 12,
        "oldest_due_at": None,
        "oldest_due_age_s": 30.0,
        "scheduled_depth": 0,
        "wave_min_scheduled_at": None,
        "wave_max_scheduled_at": None,
        "live_workers": 3,
        "actor_capacity": 4,
        "effective_capacity": 12,
        "utilization": 1.0,
    }
    row.update(over)
    return row


def _wait_row(**over: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "queue": "batch",
        "segment": "clean",
        "count": 40,
        "p50_wait_s": 3.0,
        "p95_wait_s": 5.0,
        "max_wait_s": 9.0,
    }
    row.update(over)
    return row


def _overprovisioning_row(**over: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "queue": "over_q",
        "live_workers": 3,
        "depth": 0,
        "terminalisations": 1,
        "overprovisioned": False,
    }
    row.update(over)
    return row


def _drain_row(**over: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "queue": "bulk_q",
        "depth": 200,
        "terminalisations": 50,
        "completions_per_second": 50 / 86400,
        "has_traffic": True,
        "eta_seconds": 200 * 86400 / 50,
        "scheduled_depth": 0,
        "wave_min_scheduled_at": None,
        "wave_max_scheduled_at": None,
    }
    row.update(over)
    return row


def _cron_row(**over: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "schedule_id": "9e1e1e1e-1111-1111-1111-111111111111",
        "actor": "send_email",
        "cron_expr": "*/5 * * * *",
        "timezone": "UTC",
        "dst_strategy": "skip",
        "enabled": True,
        "fires_window": 10,
        "cleared_window": 2,
        "fires_prior": 10,
        "cleared_prior": 2,
        "outstanding": 20,
        "runaway_trending": True,
    }
    row.update(over)
    return row


async def test_doctor_reports_starved_queue_and_names_the_capacity_levers(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A queue whose utilization (depth / effective capacity) blows past the
    2x threshold and whose oldest due job has outlived the persistence
    floor holds a full second claim-wave of due work after the first
    drains - a fleet too small for its arrival rate, not a transient
    burst. The remedy must name the levers the product actually has:
    another worker on the queue, or a raised max_concurrent."""
    _patch_db(
        monkeypatch,
        pg_dsn=module_pg_schema.pg_dsn,
        schema=module_pg_schema.schema_name,
        actor_rows=[_row("doctor_beta", queue="batch", max_concurrent=4)],
        queue_rows=[],
        imbalance_rows=[
            _imbalance_row(
                depth=12,
                live_workers=3,
                actor_capacity=4,
                utilization=6.0,
                oldest_due_age_s=600.0,
            )
        ],
    )

    result = await asyncio.to_thread(_invoke)

    assert "batch" in result.output
    assert "STARVED" in result.output
    assert "6.0x" in result.output
    # The remedy names the real levers, not a fantasy knob.
    assert "worker" in result.output
    assert "max_concurrent" in result.output
    assert "doctor_beta" in result.output


async def test_doctor_reports_paused_queue_as_paused_not_starved(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A deliberately paused queue accumulates depth and age by design.
    ``doctor`` must report it as paused rather than misdiagnosing it as
    STARVED or STRANDED WORK with bogus scale-up remedies."""
    _patch_db(
        monkeypatch,
        pg_dsn=module_pg_schema.pg_dsn,
        schema=module_pg_schema.schema_name,
        actor_rows=[_row("doctor_beta", queue="batch", max_concurrent=4)],
        queue_rows=[
            QueueRow(
                name="batch",
                mode="strict_fifo",
                max_concurrent=None,
                paused_at=datetime(2025, 1, 1, tzinfo=UTC),
            )
        ],
        imbalance_rows=[
            _imbalance_row(
                queue="batch",
                depth=12,
                live_workers=3,
                actor_capacity=4,
                utilization=6.0,
                oldest_due_age_s=600.0,
            )
        ],
        wait_rows=[_wait_row(queue="batch", p95_wait_s=5.0)],
        drain_rows=[_drain_row(queue="batch", depth=12)],
        overprovisioning_rows=[
            _overprovisioning_row(queue="batch", live_workers=3, overprovisioned=True)
        ],
        cron_rows=[_cron_row(actor="doctor_beta")],
    )

    result = await asyncio.to_thread(_invoke)

    assert "batch" in result.output
    assert "STARVED" not in result.output, result.output
    assert "STRANDED WORK" not in result.output, result.output
    assert "SLOW DRAIN" not in result.output, result.output
    assert "OVERPROVISIONED" not in result.output, result.output
    assert "CRON LAG" not in result.output, result.output
    assert "start another worker" not in result.output, result.output
    assert "Consolidate the workers" not in result.output, result.output
    assert "PAUSED" in result.output, result.output
    assert "taskq queues resume batch" in result.output, result.output


async def test_doctor_is_silent_on_a_burst_younger_than_the_persistence_floor(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Control (the measured false positive): a 12-deep queue at 6x
    utilization whose oldest due job is 10s old is a burst the dispatcher
    may absorb before the report is read - an arrival-rate claim cannot
    rest on a depth snapshot younger than the claim-in-flight window."""
    _patch_db(
        monkeypatch,
        pg_dsn=module_pg_schema.pg_dsn,
        schema=module_pg_schema.schema_name,
        actor_rows=[_row("doctor_beta", queue="batch", max_concurrent=4)],
        queue_rows=[],
        imbalance_rows=[
            _imbalance_row(
                depth=12,
                live_workers=3,
                actor_capacity=4,
                utilization=6.0,
                oldest_due_age_s=10.0,
            )
        ],
    )

    result = await asyncio.to_thread(_invoke)

    assert "STARVED" not in result.output


async def test_doctor_is_silent_on_a_balanced_queue(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Control: utilization at the balanced edge (1.0 - one full wave, the
    shape any enqueue burst produces transiently) renders no imbalance
    finding. A threshold at 1.0 would cry wolf on every burst."""
    _patch_db(
        monkeypatch,
        pg_dsn=module_pg_schema.pg_dsn,
        schema=module_pg_schema.schema_name,
        actor_rows=[_row("doctor_beta", queue="batch")],
        queue_rows=[],
        imbalance_rows=[_imbalance_row(utilization=1.0)],
    )

    result = await asyncio.to_thread(_invoke)

    assert "STARVED" not in result.output


async def test_doctor_reports_stranded_work_when_oldest_due_blows_past_p95(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The strand shape: a due row whose age exceeds its queue's own p95
    wait by the strand factor has outlived the entire observed wait
    distribution including its tail - a burst cannot explain it, because
    the p95 is computed over the same window the burst would inflate."""
    _patch_db(
        monkeypatch,
        pg_dsn=module_pg_schema.pg_dsn,
        schema=module_pg_schema.schema_name,
        actor_rows=[_row("doctor_beta", queue="batch")],
        queue_rows=[],
        imbalance_rows=[_imbalance_row(oldest_due_age_s=600.0)],
        wait_rows=[_wait_row(p95_wait_s=5.0)],
    )

    result = await asyncio.to_thread(_invoke)

    assert "batch" in result.output
    assert "STRANDED WORK" in result.output
    assert "600s" in result.output
    assert "worker" in result.output
    assert "max_concurrent" in result.output


async def test_doctor_is_silent_when_oldest_due_is_within_the_distribution(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Control: an oldest-due age inside the observed distribution's tail
    (under both the factor arm and the absolute floor) renders NOTHING -
    a just-enqueued job is not a strand."""
    _patch_db(
        monkeypatch,
        pg_dsn=module_pg_schema.pg_dsn,
        schema=module_pg_schema.schema_name,
        actor_rows=[_row("doctor_beta", queue="batch")],
        queue_rows=[],
        imbalance_rows=[_imbalance_row(oldest_due_age_s=10.0)],
        wait_rows=[_wait_row(p95_wait_s=5.0)],
    )

    result = await asyncio.to_thread(_invoke)

    assert "STRANDED WORK" not in result.output


async def test_doctor_reports_overprovisioned_queue_with_consolidation_remedy(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Live workers on a queue with zero due depth and near-zero
    terminalisations over the whole window: the fleet's payroll outruns
    its work. The remedy is consolidation in the workgroup config -
    never a destructive suggestion."""
    _patch_db(
        monkeypatch,
        pg_dsn=module_pg_schema.pg_dsn,
        schema=module_pg_schema.schema_name,
        actor_rows=[_row("doctor_beta", queue="over_q")],
        queue_rows=[],
        overprovisioning_rows=[
            _overprovisioning_row(live_workers=3, depth=0, terminalisations=1, overprovisioned=True)
        ],
    )

    result = await asyncio.to_thread(_invoke)

    assert "over_q" in result.output
    assert "OVERPROVISIONED" in result.output
    assert "consolidate" in result.output.lower()
    assert "workgroup" in result.output.lower()
    # The remedy must be non-destructive, and say so: no purge/drop
    # suggestion, and the explicit nothing-is-deleted disclaimer.
    assert "nothing is deleted" in result.output.lower()
    assert "purge" not in result.output.lower()
    assert "drop" not in result.output.lower()


async def test_doctor_is_silent_when_the_queue_earns_its_workers(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Control: the same worker count with real throughput (the verdict
    keys on work done, not queue emptiness) renders NOTHING."""
    _patch_db(
        monkeypatch,
        pg_dsn=module_pg_schema.pg_dsn,
        schema=module_pg_schema.schema_name,
        actor_rows=[_row("doctor_beta", queue="over_q")],
        queue_rows=[],
        overprovisioning_rows=[
            _overprovisioning_row(
                live_workers=3, depth=0, terminalisations=50, overprovisioned=False
            )
        ],
    )

    result = await asyncio.to_thread(_invoke)

    assert "OVERPROVISIONED" not in result.output


async def test_doctor_reports_slow_drain_with_eta_and_confidence_caveat(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A drain eta beyond the observation window itself, on a depth that
    has persisted past the persistence floor, means the due depth exceeds
    everything the entire window completed: the operator would not
    recognize the queue as draining by the time the extrapolation says it
    lands. The finding states the eta and the has_traffic confidence
    caveat."""
    _patch_db(
        monkeypatch,
        pg_dsn=module_pg_schema.pg_dsn,
        schema=module_pg_schema.schema_name,
        actor_rows=[_row("doctor_beta", queue="bulk_q")],
        queue_rows=[],
        imbalance_rows=[_imbalance_row(queue="bulk_q", oldest_due_age_s=600.0)],
        drain_rows=[_drain_row(eta_seconds=4 * 86400.0)],
    )

    result = await asyncio.to_thread(_invoke)

    assert "bulk_q" in result.output
    assert "SLOW DRAIN" in result.output
    assert "4.0 days" in result.output
    assert "extrapolation" in result.output.lower()
    assert "50 completion(s)" in result.output


async def test_doctor_is_silent_when_a_young_burst_reads_a_fictional_eta(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Control (the measured false positive): an idle-capacity fleet's
    51-job burst reads a ~1.0-day eta off a demand-limited rate, but the
    depth is 2s old - the idle workers absorb it before the report is
    read. No persistence, no rate claim."""
    _patch_db(
        monkeypatch,
        pg_dsn=module_pg_schema.pg_dsn,
        schema=module_pg_schema.schema_name,
        actor_rows=[_row("doctor_beta", queue="bulk_q")],
        queue_rows=[],
        imbalance_rows=[_imbalance_row(queue="bulk_q", oldest_due_age_s=2.0)],
        drain_rows=[_drain_row(eta_seconds=4 * 86400.0)],
    )

    result = await asyncio.to_thread(_invoke)

    assert "SLOW DRAIN" not in result.output


async def test_doctor_is_silent_when_drain_fits_inside_the_window(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Control: an eta inside the observation window (and the no-traffic
    shape, whose estimate is honestly undefined) renders NOTHING."""
    _patch_db(
        monkeypatch,
        pg_dsn=module_pg_schema.pg_dsn,
        schema=module_pg_schema.schema_name,
        actor_rows=[_row("doctor_beta", queue="bulk_q")],
        queue_rows=[],
        drain_rows=[
            _drain_row(eta_seconds=3600.0),
            _drain_row(queue="empty_q", has_traffic=False, eta_seconds=None),
        ],
    )

    result = await asyncio.to_thread(_invoke)

    assert "SLOW DRAIN" not in result.output


async def test_doctor_reports_cron_lag_naming_schedule_backlog_and_both_remedies(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A schedule whose fan-out outruns clearance (two consecutive windows,
    or an outstanding backlog above the catch-up window's demonstrated slot
    capacity) must be named by id, with the backlog size and both honest
    remedies: slow the cron, or add workers for the actor."""
    _patch_db(
        monkeypatch,
        pg_dsn=module_pg_schema.pg_dsn,
        schema=module_pg_schema.schema_name,
        actor_rows=[_row("send_email", queue="batch")],
        queue_rows=[],
        cron_rows=[_cron_row()],
    )

    result = await asyncio.to_thread(_invoke)

    assert "9e1e1e1e-1111-1111-1111-111111111111" in result.output
    assert "send_email" in result.output
    assert "CRON LAG" in result.output
    assert "20 fire(s) outstanding" in result.output
    assert "slow the cron" in result.output.lower()
    assert "max_concurrent" in result.output


async def test_doctor_is_silent_on_a_healthy_cron_ledger(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Control: fires fully cleared in both windows, zero outstanding -
    the ledger renders NOTHING."""
    _patch_db(
        monkeypatch,
        pg_dsn=module_pg_schema.pg_dsn,
        schema=module_pg_schema.schema_name,
        actor_rows=[_row("send_email", queue="batch")],
        queue_rows=[],
        cron_rows=[
            _cron_row(
                fires_window=5,
                cleared_window=5,
                fires_prior=5,
                cleared_prior=5,
                outstanding=0,
                runaway_trending=False,
            )
        ],
    )

    result = await asyncio.to_thread(_invoke)

    assert "CRON LAG" not in result.output


async def test_doctor_cron_lag_requires_demonstrated_clearance_history(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A schedule that fired nothing in the trend horizon has no measured
    clearance capacity to compare against: a weekly cron with one long
    running fire must not read as a lag. The outstanding arm requires the
    schedule to have actually fired within the two windows."""
    _patch_db(
        monkeypatch,
        pg_dsn=module_pg_schema.pg_dsn,
        schema=module_pg_schema.schema_name,
        actor_rows=[_row("send_email", queue="batch")],
        queue_rows=[],
        cron_rows=[
            _cron_row(
                fires_window=0,
                cleared_window=0,
                fires_prior=0,
                cleared_prior=0,
                outstanding=1,
                runaway_trending=False,
            )
        ],
    )

    result = await asyncio.to_thread(_invoke)

    assert "CRON LAG" not in result.output


async def test_doctor_is_silent_on_a_first_in_flight_fire_with_no_clearance_history(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Control (the measured false positive): a brand-new schedule's first
    fire is running right now - fires_window=1, no clearance in either
    window, outstanding=1. With a zero demonstrated capacity the backlog
    arm would read every in-flight fire as an uncatchable backlog; the
    arm requires a POSITIVE demonstrated clearance to compare against."""
    _patch_db(
        monkeypatch,
        pg_dsn=module_pg_schema.pg_dsn,
        schema=module_pg_schema.schema_name,
        actor_rows=[_row("send_email", queue="batch")],
        queue_rows=[],
        cron_rows=[
            _cron_row(
                fires_window=1,
                cleared_window=0,
                fires_prior=0,
                cleared_prior=0,
                outstanding=1,
                runaway_trending=False,
            )
        ],
    )

    result = await asyncio.to_thread(_invoke)

    assert "CRON LAG" not in result.output


@pytest.mark.parametrize(
    "env_var",
    [
        "TASKQ_TEST_PG_IMAGE",
        "TASKQ_TEST_RUN_TOKEN",
        "TASKQ_TEST_TMPFS_SIZE",
        "TASKQ_TEST_TIMESCALEDB_IMAGE",
        "TASKQ_TEST_PG_DSN",
    ],
)
def test_doctor_does_not_report_a_shipped_testing_variable_as_a_typo(env_var: str) -> None:
    from taskq.doctor.engine import unknown_taskq_env_vars

    assert unknown_taskq_env_vars({env_var: "1"}) == []
    assert unknown_taskq_env_vars({"TASKQ_TEST_TYPO_VAR": "1"}) == ["TASKQ_TEST_TYPO_VAR"]


@pytest.mark.parametrize(
    ("typo", "expected_suggestion"),
    [
        ("TASKQ_TEST_PG_DSNN", "TASKQ_TEST_PG_DSN"),
        ("TASKQ_TEST_RUN_TOKE", "TASKQ_TEST_RUN_TOKEN"),
    ],
)
def test_doctor_suggests_the_matching_shipped_testing_variable_for_a_typo(
    typo: str,
    expected_suggestion: str,
) -> None:
    """Typos of shipped testing harness variables suggest the matching
    ``TASKQ_TEST_*`` name rather than an unrelated production setting."""
    from taskq.doctor.engine import (
        _unknown_env_findings,
        scan_unknown_taskq_env_vars,
        unknown_taskq_env_vars,
    )

    scanned = scan_unknown_taskq_env_vars({typo: "1"})

    assert len(scanned) == 1
    assert scanned[0].name == typo
    assert scanned[0].suggestions
    assert scanned[0].suggestions[0] == expected_suggestion
    assert f"did you mean {expected_suggestion}?" in _unknown_env_findings(scanned)[0]
    assert unknown_taskq_env_vars({typo: "1"}) == [typo]


def test_doctor_pooled_only_exits_cleanly_without_traceback_or_secret_leak(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Pooled-only doctor refusal exits 1 with a clean stderr remedy,
    no Python/Rich traceback, and no leaked DSN password."""
    secret = "super-secret-doctor-pw"
    monkeypatch.delenv("TASKQ_PG_DSN", raising=False)
    monkeypatch.delenv("TASKQ_PG_DSN_DIRECT", raising=False)
    monkeypatch.setenv("TASKQ_PG_DSN_POOLED", f"postgresql://user:{secret}@pooler:6432/taskq")

    result = runner.invoke(app, ["doctor", "--actors", _REGISTRY_PATH])

    assert result.exit_code == 1
    assert isinstance(result.exception, SystemExit)
    combined = plain_cli_output(result.output)
    assert "Traceback" not in combined
    assert secret not in combined
    assert "TASKQ_PG_DSN_DIRECT" in plain_cli_output(result.stderr)
