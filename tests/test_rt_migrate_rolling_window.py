# ruff: noqa: S608  # Why: schema is a fixed test identifier, not user input; every value is $-bound.
"""Adversarial review: rolling-deploy windows around the 01.00.61 rollout.

Old-code/new-schema, denial counters (01.00.08): the previous release's
prune CTE names its columns explicitly and predates
``snooze_count`` / ``rate_limit_blocked_count``. The verbatim prior-release
shape is cited from git history -
``git show b23c921^:src/taskq/worker/_leader_shared.py`` (b23c921 is the
commit that shipped 01.00.08) and
``git show b23c921^:src/taskq/backend/_sql_templates.py`` for its 38-column
COPY_FROM_COLUMNS list. Against a fully-migrated HEAD schema both counters
are trailing additive columns with defaults, so the old INSERT's explicit
column list must keep working - the additive discipline the 01.00.03 header
documents ("Forward-only ADD-only contract").

New-code/old-schema, denial counters: a leader upgraded before
``migrate up`` runs the current CTE, whose COPY_FROM_COLUMNS includes the
counters, against a schema that lacks them - the sweep must fail LOUDLY and
non-destructively (the whole batch transaction rolls back; the terminal row
stays in jobs), never silently skip archiving.

Old-code/pre-phase-schema, assignment fences (01.00.61): the pre phase
ships only what the previous release tolerates, so its boot sync - which
split the actor upserts across one statement per capacity-owner face inside
a single transaction (``git show
74b7bafe1:src/taskq/worker/startup.py``) - must survive a concurrent
deregistration on a pre-phase schema, where no ``actor_config`` fence
trigger exists to interleave advisory locks between the statements. The
fences install in the post phase (``01.00.61_12_post`` /
``01.00.61_13_post``) precisely because their triggers would deadlock that
split-statement boot against a deregistration's own trigger.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Sequence
from datetime import timedelta
from typing import Final
from uuid import UUID

import asyncpg
import pytest
import structlog
from opentelemetry.sdk.metrics.export import InMemoryMetricReader

from taskq._ids import new_base62, new_job_id
from taskq._json import dumps_jsonb_str
from taskq.actor_config import (
    ACTOR_CONFIG_INSERT_SELECT_SQL,
    ActorConfig,
    Unset,
    encode_actor_tags_json,
)
from taskq.actor_config_ops import deregister_actor
from taskq.backend._sweeps import SweepBatchSizer
from taskq.exceptions import QueueRetirementSchemaError
from taskq.migrate import apply_pending
from taskq.queue_retirement import (
    ACTOR_ASSIGNMENT_SHARED_LOCK_SQL,
    actor_assignment_lock_key,
)
from taskq.testing.otel import counter_data_points, setup_meter
from taskq.worker._leader_shared import prune_terminal_jobs
from taskq.worker.queue_ops import retire_queue
from tests._pg_locks import wait_for_lock_waiter
from tests._wf_fixtures import seed_flow

pytestmark = pytest.mark.integration

_PRIOR_RELEASE_JOBS_COLUMNS: Final[tuple[str, ...]] = (
    "id",
    "actor",
    "queue",
    "identity_key",
    "fairness_key",
    "payload",
    "payload_schema_ver",
    "status",
    "priority",
    "attempt",
    "max_attempts",
    "retry_kind",
    "schedule_to_close",
    "start_to_close",
    "heartbeat_timeout",
    "created_at",
    "scheduled_at",
    "started_at",
    "finished_at",
    "last_heartbeat_at",
    "locked_by_worker",
    "lock_expires_at",
    "cancel_requested_at",
    "cancel_phase",
    "error_class",
    "error_message",
    "error_traceback",
    "progress_state",
    "progress_seq",
    "result",
    "result_size_bytes",
    "result_expires_at",
    "idempotency_scope",
    "idempotency_key",
    "trace_id",
    "span_id",
    "metadata",
    "tags",
)
_PRIOR_CSV: Final[str] = ", ".join(_PRIOR_RELEASE_JOBS_COLUMNS)
_PRIOR_QUALIFIED_CSV: Final[str] = ", ".join(f"j.{c}" for c in _PRIOR_RELEASE_JOBS_COLUMNS)
_PRIOR_ATTEMPTS_CSV: Final[str] = (
    "job_id, attempt, started_at, finished_at, outcome, error_class, "
    "error_message, error_traceback, duration_ms, worker_id, metadata"
)
_PRIOR_ATTEMPTS_QUALIFIED_CSV: Final[str] = (
    "ja.job_id, ja.attempt, ja.started_at, ja.finished_at, ja.outcome, "
    "ja.error_class, ja.error_message, ja.error_traceback, ja.duration_ms, "
    "ja.worker_id, ja.metadata"
)

# Verbatim prior-release archive CTE (git show b23c921^:.../_leader_shared.py):
# no materialized fence, 38-column list, identical CTE arms.
_PRIOR_RELEASE_ARCHIVE_CTE: Final[str] = (
    "WITH candidate_ids AS ("
    '  SELECT id FROM "{schema}".jobs'
    '  WHERE status = $1::"{schema}".job_status'
    "    AND finished_at < statement_timestamp() - $2::interval"
    "  ORDER BY finished_at"
    "  LIMIT $3"
    "), moved AS ("
    f'  INSERT INTO "{{schema}}".jobs_archive ({_PRIOR_CSV}, archived_at, expire_at)'
    f"  SELECT {_PRIOR_QUALIFIED_CSV}, clock_timestamp(), clock_timestamp() + $4"
    '  FROM "{schema}".jobs j'
    "  JOIN candidate_ids c ON j.id = c.id"
    "  RETURNING id, actor, status"
    "), moved_attempts AS ("
    f'  INSERT INTO "{{schema}}".job_attempts_archive ({_PRIOR_ATTEMPTS_CSV})'
    f"  SELECT {_PRIOR_ATTEMPTS_QUALIFIED_CSV}"
    '  FROM "{schema}".job_attempts ja'
    "  JOIN moved m ON ja.job_id = m.id"
    "), deleted AS ("
    '  DELETE FROM "{schema}".jobs'
    "  WHERE id IN (SELECT id FROM moved)"
    "  RETURNING id, actor, status"
    ") SELECT actor, status, count(*) AS cnt"
    "  FROM deleted GROUP BY actor, status"
)

_INSERT_TERMINAL_JOB_SQL: Final[str] = (
    'INSERT INTO "{schema}".jobs '
    "(id, actor, queue, payload, status, max_attempts, retry_kind, finished_at) "
    "VALUES ($1, 'rt_migrate_roll', 'q', '{{}}'::jsonb, 'succeeded', 3, 'transient', "
    "clock_timestamp() - interval '40 days')"
)

# Verbatim prior-release actor upsert tail (git show
# 74b7bafe1:src/taskq/worker/startup.py, _ACTOR_CONFIG_UPSERT_BODY_SQL): the
# shared 14-column INSERT..SELECT body is imported unchanged; each boot
# statement appended this tail with its capacity-owner face's assignments.
# The operator face assigns no capacity columns, the code-owned capacity
# face assigns max_concurrent and result_ttl; both leave queue out of
# DO UPDATE SET so an existing row's assignment survives the boot.
_PRIOR_RELEASE_UPSERT_TAIL: Final[str] = """
ON CONFLICT (actor) DO UPDATE SET
    metadata       = EXCLUDED.metadata,
{capacity_set}    default_priority = COALESCE(EXCLUDED.default_priority, actor_config.default_priority),
    actor_tags       = COALESCE(EXCLUDED.actor_tags, actor_config.actor_tags),
    max_attempts   = EXCLUDED.max_attempts,
    retry_kind     = EXCLUDED.retry_kind,
    updated_at     = clock_timestamp()
RETURNING (OLD.actor IS NULL) AS created, NEW.actor AS actor,
       OLD.default_priority AS stored_default_priority,
       NEW.default_priority AS registered_default_priority,
       OLD.actor_tags AS stored_actor_tags,
       NEW.actor_tags AS registered_actor_tags
"""
_PRIOR_OPERATOR_UPSERT_SQL: Final[str] = (
    (ACTOR_CONFIG_INSERT_SELECT_SQL + _PRIOR_RELEASE_UPSERT_TAIL)
    .replace("{capacity_set}", "")
    .strip()
)
_PRIOR_CODE_OWNED_CAPACITY_UPSERT_SQL: Final[str] = (
    (ACTOR_CONFIG_INSERT_SELECT_SQL + _PRIOR_RELEASE_UPSERT_TAIL)
    .replace(
        "{capacity_set}",
        "    max_concurrent = EXCLUDED.max_concurrent,\n    result_ttl     = EXCLUDED.result_ttl,\n",
    )
    .strip()
)


def _prior_release_upsert_args(configs: Sequence[ActorConfig]) -> list[object]:
    """The previous release's per-statement bind list (git show
    74b7bafe1:src/taskq/worker/startup.py, ``_upsert``): fourteen unnest
    position arrays, one entry per actor in the statement's group."""
    return [
        [cfg.actor for cfg in configs],
        [None if isinstance(cfg.max_concurrent, Unset) else cfg.max_concurrent for cfg in configs],
        [None if isinstance(cfg.max_pending, Unset) else cfg.max_pending for cfg in configs],
        [cfg.queue for cfg in configs],
        [cfg.result_ttl for cfg in configs],
        [dumps_jsonb_str(cfg.metadata) for cfg in configs],
        [cfg.retry_base for cfg in configs],
        [cfg.retry_cap for cfg in configs],
        [cfg.retry_backoff for cfg in configs],
        [cfg.retry_jitter for cfg in configs],
        [cfg.max_attempts for cfg in configs],
        [cfg.retry_kind for cfg in configs],
        [cfg.default_priority for cfg in configs],
        [encode_actor_tags_json(cfg.actor_tags) for cfg in configs],
    ]


async def _prior_release_mixed_owner_boot(
    conn: asyncpg.Connection, code_cfg: ActorConfig, op_cfg: ActorConfig, *, schema: str
) -> None:
    """The previous release's boot sync write: one transaction, one upsert
    statement per capacity-owner face, globally sorted by actor, so the
    code-owned statement (the earlier-sorting actor) runs first and the
    operator-owned statement (the later-sorting existing actor) second."""
    async with conn.transaction():
        await conn.fetch(
            _PRIOR_CODE_OWNED_CAPACITY_UPSERT_SQL.format(schema=schema),
            *_prior_release_upsert_args([code_cfg]),
        )
        await conn.fetch(
            _PRIOR_OPERATOR_UPSERT_SQL.format(schema=schema),
            *_prior_release_upsert_args([op_cfg]),
        )


async def _drop(conn: asyncpg.Connection, schema: str) -> None:
    with contextlib.suppress(Exception):
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')


async def test_prior_release_prune_cte_runs_clean_on_current_schema(pg_dsn: str) -> None:
    """Old pod, new schema: the prior release's archive CTE (verbatim from
    git b23c921^) must move a terminal job on a fully-migrated schema with
    the new counter columns filling from their defaults - the additive
    discipline that makes the rolling-deploy overlap safe for the OLD fleet.
    """
    schema = f"tmg_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await apply_pending(conn, schema=schema)
        job_id = new_job_id()
        await conn.execute(_INSERT_TERMINAL_JOB_SQL.format(schema=schema), job_id)

        rows = await conn.fetch(
            _PRIOR_RELEASE_ARCHIVE_CTE.format(schema=schema),
            "succeeded",
            timedelta(days=30),
            100,
            timedelta(days=365),
        )
        assert rows and rows[0]["cnt"] == 1, (
            "contract: the prior release's prune CTE must move exactly the one "
            f"terminal job on a current schema - got {rows!r}"
        )
        still_in_jobs = await conn.fetchval(
            f'SELECT count(*) FROM "{schema}".jobs WHERE id = $1', job_id
        )
        assert still_in_jobs == 0, "the job must be deleted from jobs after the move"
        archived = await conn.fetchrow(
            f"SELECT snooze_count, rate_limit_blocked_count, idempotency_scope, actor "
            f'FROM "{schema}".jobs_archive WHERE id = $1',
            job_id,
        )
        assert archived is not None, "the job must exist in jobs_archive after the move"
        assert archived["snooze_count"] == 0 and archived["rate_limit_blocked_count"] == 0, (
            "the additive counter columns must fill from their DDL defaults for a "
            "row archived by old-code SQL"
        )
        assert archived["idempotency_scope"] == "", (
            "the pre-existing scope column must round-trip through the old CTE"
        )
    finally:
        await _drop(conn, schema)
        await conn.close()


class _RecordingSizer(SweepBatchSizer):
    def __init__(self) -> None:
        super().__init__(100, 4, 3, 600.0)
        self.timeouts = 0

    def on_timeout(self) -> None:
        self.timeouts += 1
        super().on_timeout()


@pytest.fixture
def unexpected_error_reader(monkeypatch: pytest.MonkeyPatch) -> InMemoryMetricReader:
    import taskq.obs._otel as otel_mod

    reader = setup_meter(monkeypatch)
    monkeypatch.setattr(otel_mod, "_otel_enabled", True)
    return reader


def _unexpected_prune_errors(reader: InMemoryMetricReader) -> int:
    return sum(
        int(point.value)
        for point in counter_data_points(reader, "taskq.maintenance_leader.sweep_unexpected_errors")
        if point.attributes == {"sweep_name": "prune"}
    )


_ERA_OPTIONAL_SEED_SQL: Final[dict[str, str]] = {
    "budget_deadline": "clock_timestamp() + interval '1 day'",
    "budget_paused": "true",
    "budget_remaining_ms": "12345",
    "required_worker_schema": "7",
    "run_epoch": "9",
    "queue_override": "'archive_override_q'",
}
_BUDGET_COLUMNS: Final[tuple[str, ...]] = (
    "budget_deadline",
    "budget_paused",
    "budget_remaining_ms",
)


@pytest.mark.parametrize(
    ("target", "era_columns", "expected_variant"),
    [
        ("01.00.24_03", (), "pre-budget"),
        ("01.00.35_01", _BUDGET_COLUMNS, "pre-required-worker-schema"),
        (
            "01.00.38_01",
            (*_BUDGET_COLUMNS, "required_worker_schema"),
            "pre-run-epoch",
        ),
        (
            "01.00.41_01",
            (*_BUDGET_COLUMNS, "required_worker_schema", "run_epoch"),
            "pre-queue-override",
        ),
        (
            "01.00.60_01",
            (*_BUDGET_COLUMNS, "required_worker_schema", "run_epoch"),
            "pre-queue-override",
        ),
        (
            "01.00.61_01",
            (*_BUDGET_COLUMNS, "required_worker_schema", "run_epoch", "queue_override"),
            "current",
        ),
    ],
    ids=["pre-budget", "budget", "capability", "run-epoch", "pre-override", "override"],
)
async def test_prune_archives_era_columns_across_supported_schemas(
    pg_dsn: str,
    unexpected_error_reader: InMemoryMetricReader,
    target: str,
    era_columns: tuple[str, ...],
    expected_variant: str,
) -> None:
    """The catalog-selected archive write preserves every era column both
    tables carry, on healthy rolling-deploy batches without feeding the
    unexpected-error counter or the batch breaker."""
    schema = f"tmg_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await apply_pending(conn, schema=schema, target=target)

        async def _round_trip(
            actor: str,
            *,
            default_retention: timedelta = timedelta(days=30),
            actor_overrides: dict[str, timedelta] | None = None,
        ) -> None:
            job_id = new_job_id()
            columns = [
                "id",
                "actor",
                "queue",
                "payload",
                "status",
                "max_attempts",
                "retry_kind",
                "finished_at",
                "idempotency_scope",
            ]
            values = [
                "$1",
                "$2",
                "'q'",
                "'{}'::jsonb",
                "'succeeded'",
                "3",
                "'transient'",
                "clock_timestamp() - interval '40 days'",
                "'scope'",
            ]
            for column in era_columns:
                columns.append(column)
                values.append(_ERA_OPTIONAL_SEED_SQL[column])
            await conn.execute(
                f'INSERT INTO "{schema}".jobs ({", ".join(columns)}) VALUES ({", ".join(values)})',
                job_id,
                actor,
            )

            sizer = _RecordingSizer()
            unexpected_before = _unexpected_prune_errors(unexpected_error_reader)
            with structlog.testing.capture_logs() as captured:
                result = await prune_terminal_jobs(
                    conn,
                    retention_per_status={"succeeded": default_retention},
                    archive_retention=timedelta(days=365),
                    schema=schema,
                    actor_overrides=actor_overrides,
                    sizer=sizer,
                )
            assert result.archived == 1
            assert sizer.timeouts == 0, (
                "a healthy old-schema batch must not arm the breaker through an "
                "expected compatibility miss"
            )
            assert _unexpected_prune_errors(unexpected_error_reader) == unexpected_before, (
                "a healthy old-schema batch must not increment the unexpected-error counter"
            )
            variant_logs = [
                entry for entry in captured if entry.get("event") == "prune-archive-variant"
            ]
            assert len(variant_logs) == 1, (
                f"expected one selected-variant log for target {target}, got {variant_logs!r}"
            )
            assert variant_logs[0]["variant"] == expected_variant

            archived = await conn.fetchrow(
                f"SELECT id, idempotency_scope, {', '.join(era_columns)} "
                f'FROM "{schema}".jobs_archive WHERE id = $1'
                if era_columns
                else f'SELECT id, idempotency_scope FROM "{schema}".jobs_archive WHERE id = $1',
                job_id,
            )
            assert archived is not None
            assert archived["idempotency_scope"] == "scope"
            if "budget_deadline" in era_columns:
                assert archived["budget_deadline"] is not None
            if "budget_paused" in era_columns:
                assert archived["budget_paused"] is True
            if "budget_remaining_ms" in era_columns:
                assert archived["budget_remaining_ms"] == 12345
            if "required_worker_schema" in era_columns:
                assert archived["required_worker_schema"] == 7
            if "run_epoch" in era_columns:
                assert archived["run_epoch"] == 9
            if "queue_override" in era_columns:
                assert archived["queue_override"] == "archive_override_q"

        await _round_trip("rt_migrate_roll")
        await _round_trip(
            "rt_actor_override",
            default_retention=timedelta(days=60),
            actor_overrides={"rt_actor_override": timedelta(days=15)},
        )
    finally:
        await _drop(conn, schema)
        await conn.close()


@pytest.mark.parametrize("target", ["01.00.60_01", "01.00.24_03"])
async def test_pre_queue_override_archive_keeps_workflow_liveness_holds(
    pg_dsn: str,
    target: str,
) -> None:
    """Compatibility archive writes must retain workflow root holds.

    An ordinary eligible row forces the pre-queue-override write fallback on
    a schema that still has workflow relations. The fallback must not widen
    that batch to terminal roots with live children, for either the fleet or
    per-actor retention path, and must release those roots once they finish.
    """
    schema = f"tmg_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await apply_pending(conn, schema=schema, target=target)

        async def seed_held_root(actor: str, age: timedelta) -> tuple[UUID, UUID]:
            root_id = await seed_flow(conn, schema, status="failed")
            await conn.execute(
                f'UPDATE "{schema}".jobs SET actor = $2, '
                "finished_at = clock_timestamp() - $3::interval WHERE id = $1",
                root_id,
                actor,
                age,
            )
            child_id = new_job_id()
            await conn.execute(
                f'INSERT INTO "{schema}".jobs '
                "(id, actor, queue, payload, max_attempts, retry_kind, status, "
                "step_key, deps_pending, metadata, fairness_key, scheduled_at) "
                "VALUES ($1, 'wf_actor', 'default', '{}', 3, 'transient', 'pending', "
                "'held_step', 0, $2::jsonb, $3, now() - interval '1 hour')",
                child_id,
                dumps_jsonb_str({"flow_id": str(root_id)}),
                str(root_id),
            )
            return root_id, child_id

        async def seed_ordinary_terminal(actor: str, age: timedelta) -> UUID:
            job_id = new_job_id()
            await conn.execute(
                f'INSERT INTO "{schema}".jobs '
                "(id, actor, queue, payload, status, max_attempts, retry_kind, finished_at) "
                "VALUES ($1, $2, 'q', '{}', 'failed', 3, 'transient', "
                "clock_timestamp() - $3::interval)",
                job_id,
                actor,
                age,
            )
            return job_id

        fleet_root, fleet_child = await seed_held_root("flow_root", timedelta(days=40))
        override_root, override_child = await seed_held_root("override_root", timedelta(days=5))
        fleet_ordinary = await seed_ordinary_terminal("flow_root", timedelta(days=40))
        override_ordinary = await seed_ordinary_terminal("override_root", timedelta(days=5))
        held_roots = [fleet_root, override_root]
        ordinary_rows = [fleet_ordinary, override_ordinary]

        async def prune() -> None:
            await prune_terminal_jobs(
                conn,
                retention_per_status={"failed": timedelta(days=30)},
                archive_retention=timedelta(days=365),
                schema=schema,
                actor_overrides={"override_root": timedelta(days=1)},
            )

        await prune()

        assert (
            await conn.fetchval(
                f'SELECT count(*) FROM "{schema}".jobs WHERE id = ANY($1::uuid[])',
                held_roots,
            )
            == 2
        ), "the compatibility retry archived roots whose children are still live"
        assert (
            await conn.fetchval(
                f'SELECT count(*) FROM "{schema}".jobs WHERE id = ANY($1::uuid[])',
                ordinary_rows,
            )
            == 0
        ), "the ordinary rows must still drive the compatibility archive write"

        await conn.execute(
            f"UPDATE \"{schema}\".jobs SET status = 'cancelled', "
            "finished_at = clock_timestamp() WHERE id = ANY($1::uuid[])",
            [fleet_child, override_child],
        )
        await prune()

        assert (
            await conn.fetchval(
                f'SELECT count(*) FROM "{schema}".jobs WHERE id = ANY($1::uuid[])',
                held_roots,
            )
            == 0
        ), "roots must archive normally once their children are terminal"
    finally:
        await _drop(conn, schema)
        await conn.close()


async def test_prune_fails_loud_and_non_destructive_on_pre_counters_schema(
    pg_dsn: str,
) -> None:
    """New leader, old schema: the current prune sweep against a schema that
    predates 01.00.08 must fail LOUDLY (an exception, never a silent skip that
    strands terminal rows forever) and non-destructively (the batch
    transaction rolls back; nothing is partially archived or lost)."""
    schema = f"tmg_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await apply_pending(conn, schema=schema, target="01.00.07_01")
        job_id = new_job_id()
        await conn.execute(_INSERT_TERMINAL_JOB_SQL.format(schema=schema), job_id)

        with pytest.raises(asyncpg.exceptions.UndefinedColumnError) as excinfo:
            await prune_terminal_jobs(
                conn,
                retention_per_status={"succeeded": timedelta(days=30)},
                archive_retention=timedelta(days=365),
                schema=schema,
            )
        assert "snooze_count" in str(excinfo.value), (
            "the failure must name the missing column so an operator recognizes "
            "schema staleness, not data corruption"
        )
        remaining = await conn.fetchval(
            f'SELECT count(*) FROM "{schema}".jobs WHERE id = $1', job_id
        )
        assert remaining == 1, (
            "non-destructive contract: a failed prune batch must leave the terminal "
            "row in jobs for the next (post-migrate) sweep - nothing partially moved"
        )
        archived_count = await conn.fetchval(f'SELECT count(*) FROM "{schema}".jobs_archive')
        assert archived_count == 0, "a failed prune batch must archive nothing"
    finally:
        await _drop(conn, schema)
        await conn.close()


async def test_prior_release_mixed_owner_boot_survives_concurrent_deregister_on_pre_phase_schema(
    pg_dsn: str,
) -> None:
    """Old pod, pre-phase schema: the previous release's boot sync split its
    upserts across one statement per capacity-owner face inside a single
    transaction, so an actor_config fence trigger installed in the pre phase
    would let the first statement hold the new actor's queue lifecycle
    advisory lock for the whole transaction while the second waits on the
    existing actor's row lock - and a concurrent deregistration holding that
    row lock while its own trigger waits on the queue's exclusive lifecycle
    lock closes the cycle (the deadlock that puts 01.00.61_12_post and
    01.00.61_13_post in the post phase). On the pre-phase schema no fence
    trigger exists, so the previous release's boot and a concurrent purge
    deregistration - the advisory-disciplined writer a mixed window actually
    runs beside the old fleet - must serialize on row locks alone and both
    complete."""
    schema = f"tmg_{new_base62()}".lower()
    conns = [await asyncpg.connect(pg_dsn) for _ in range(5)]
    setup_conn, holder_conn, dereg_conn, boot_conn, monitor_conn = conns
    try:
        await setup_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        # The rolling-deploy window state: pre phase applied, post withheld.
        await apply_pending(setup_conn, schema=schema, phase="pre")

        suffix = new_base62().lower()
        code_cfg = ActorConfig(
            actor=f"a_code_{suffix}",
            max_concurrent=5,
            queue=f"window_q_{suffix}",
            capacity_owner="code",
        )
        op_cfg = ActorConfig(
            actor=f"b_op_{suffix}",
            max_concurrent=None,
            queue=f"window_q_{suffix}",
        )

        # The existing actor's row, seeded the way the previous release's
        # earlier boot wrote it: one committed operator-face upsert.
        await setup_conn.execute(
            _PRIOR_OPERATOR_UPSERT_SQL.format(schema=schema),
            *_prior_release_upsert_args([op_cfg]),
        )

        dereg_task: asyncio.Task[object] | None = None
        boot_task: asyncio.Task[object] | None = None
        try:
            async with holder_conn.transaction():
                # Park the purge deregistration between its actor_config row
                # lock and its actor lock: the held SHARED actor lock blocks
                # its EXCLUSIVE request, so it sits holding R_ac(op_actor)
                # for as long as this transaction stays open - exactly the
                # position a fence trigger's queue-lock request would need
                # to queue behind.
                await holder_conn.execute(
                    ACTOR_ASSIGNMENT_SHARED_LOCK_SQL,
                    actor_assignment_lock_key(schema, op_cfg.actor),
                )
                dereg_pid = int(await dereg_conn.fetchval("SELECT pg_backend_pid()"))
                dereg_task = asyncio.create_task(
                    deregister_actor(dereg_conn, op_cfg.actor, purge_queue=True, schema=schema)
                )
                await wait_for_lock_waiter(
                    monitor_conn,
                    query_fragment="pg_advisory_xact_lock",
                    pid=dereg_pid,
                    timeout_s=5.0,
                )
                # The previous release's two-statement mixed-owner boot. With
                # the fences (wrongly) installed, the first statement's
                # INSERT trigger would hold the queue's SHARED lifecycle lock
                # for the transaction and the second would deadlock against
                # the parked deregistration's exclusive request; on the
                # pre-phase schema both statements take only row locks.
                boot_task = asyncio.create_task(
                    _prior_release_mixed_owner_boot(boot_conn, code_cfg, op_cfg, schema=schema)
                )
                await wait_for_lock_waiter(
                    monitor_conn,
                    query_fragment=["INSERT INTO", schema, "actor_config"],
                    schema=schema,
                    timeout_s=5.0,
                )
            done, pending = await asyncio.wait(
                {dereg_task, boot_task}, timeout=15.0, return_when=asyncio.ALL_COMPLETED
            )
            assert not pending, "the boot and the deregistration should both complete"
            errors = [
                type(task.exception()).__name__ for task in done if task.exception() is not None
            ]
            assert errors == [], (
                "previous-release boot vs concurrent deregister deadlocked or "
                f"aborted on the pre-phase schema: {errors}"
            )
        finally:
            for task in (dereg_task, boot_task):
                if task is not None and not task.done():
                    task.cancel()
                    with contextlib.suppress(BaseException):
                        await task
    finally:
        with contextlib.suppress(Exception):
            await _drop(setup_conn, schema)
        for conn in conns:
            with contextlib.suppress(Exception):
                await conn.close()


async def test_pre_phase_retirement_refuses_rather_than_commit_behind_a_prior_release_boot(
    pg_dsn: str,
) -> None:
    """A pre-window retirement must refuse, never commit behind an old boot.

    The pre phase deliberately has no actor_config fence, so the previous
    release's boot takes no queue lifecycle lock. Its uncommitted INSERT is
    invisible to any count the pre-fence schema can offer, and neither
    writer waits for the other: a retirement that ran inside this window
    would commit a no-assignment proof the boot's commit then falsifies,
    leaving an actor assigned to a queue whose retirement proof never saw
    it. The guard refuses with the typed schema error instead, the queue
    stays open, and the old boot's assignment lands on the still-open queue.
    """
    schema = f"tmg_{new_base62()}".lower()
    boot_conn = await asyncpg.connect(pg_dsn)
    retire_conn = await asyncpg.connect(pg_dsn)
    try:
        await boot_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await apply_pending(boot_conn, schema=schema, phase="pre")
        suffix = new_base62().lower()
        queue = f"window_q_{suffix}"
        cfg = ActorConfig(actor=f"old_boot_{suffix}", max_concurrent=None, queue=queue)

        async with boot_conn.transaction():
            await boot_conn.execute(
                _PRIOR_OPERATOR_UPSERT_SQL.format(schema=schema),
                *_prior_release_upsert_args([cfg]),
            )
            # The exact window the refusal must cover: the old boot's
            # assignment INSERT is uncommitted, so no visible count can
            # see it, and a retirement that proceeded here would commit
            # behind the boot.
            with pytest.raises(QueueRetirementSchemaError) as excinfo:
                await retire_queue(retire_conn, queue, schema=schema)
        assert "post" in str(excinfo.value), (
            "the refusal must name the remedy: apply the post phase once "
            "the previous release's workers are gone"
        )

        retiring_at = await retire_conn.fetchval(
            f'SELECT retiring_at FROM "{schema}".queues WHERE name = $1',  # Why: schema is a per-run test identifier; queue is $1-bound.
            queue,
        )
        assert retiring_at is None, (
            "a pre-fence retirement attempt left the queue marked retiring: "
            "the previous release's boot would then commit an assignment "
            "behind a retirement proof that never saw it"
        )
        assigned_queue = await retire_conn.fetchval(
            f'SELECT queue FROM "{schema}".actor_config WHERE actor = $1',  # Why: schema is a per-run test identifier; actor is $1-bound.
            cfg.actor,
        )
        assert assigned_queue == queue, (
            "the previous release's boot assignment must stand on the open queue"
        )
    finally:
        with contextlib.suppress(Exception):
            await _drop(retire_conn, schema)
        await boot_conn.close()
        await retire_conn.close()
