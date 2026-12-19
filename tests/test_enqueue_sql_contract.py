"""Real-PostgreSQL behavioural tests for the packaged SQL enqueue contracts.

The canonical ``core_insert_v1.sql`` and ``lookup_idempotency_v1.sql`` files
are loaded from the ``taskq.contracts`` package via ``importlib.resources``
and executed verbatim against a schema built from the project's real
migrations. The suite proves the full contract: actor-config defaults,
ordered tag union, reserved metadata scrubbing, safe retry curve conversion,
idempotency conflict and lookup semantics, the insert wake trigger, and real
worker dispatch and completion of a raw-SQL-enqueued job.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from importlib.resources import files
from uuid import UUID

import asyncpg
import pytest
import pytest_asyncio
from pydantic import BaseModel

from taskq._json import dumps_jsonb_str, loads
from taskq._reaper import reap_cancelled_child
from taskq.actor import actor
from taskq.constants import wake_channel
from taskq.settings import WorkerSettings
from taskq.testing.assertions import wait_for_condition
from taskq.testing.fixtures import ModulePgSchema
from taskq.testing.health import unique_health_sock_path
from taskq.testing.pg import reset_schema
from taskq.testing.settings import make_integration_settings_dict
from taskq.worker.run import worker_main_async

pytestmark = pytest.mark.integration

_CORE_INSERT = "core_insert_v1.sql"
_LOOKUP_IDEMPOTENCY = "lookup_idempotency_v1.sql"
_RESERVED_METADATA_KEYS = (
    "batch_id",
    "cron_schedule_id",
    "root_job_id",
    "singleton",
    "flow_id",
    "wf_emit_reservation",
)
_NOTIFICATION_BARRIER = "contract_notification_barrier"


class _ContractPayload(BaseModel):
    marker: str


_WORKER_EXECUTIONS: list[str] = []


@actor(name="contract_worker_actor", queue="contract_worker_queue")
async def _contract_worker_actor(payload: _ContractPayload) -> None:
    _WORKER_EXECUTIONS.append(payload.marker)


def _render_asset(asset_name: str, schema: str) -> str:
    raw = files("taskq.contracts").joinpath(asset_name).read_bytes().decode("utf-8")
    return raw.replace('"{schema}"', f'"{schema}"')


class _NotificationListener:
    """Collect NOTIFY payloads delivered on one PostgreSQL channel."""

    def __init__(self, dsn: str, channel: str) -> None:
        self._dsn = dsn
        self._channel = channel
        self.payloads: list[str] = []
        self._conn: asyncpg.Connection | None = None

    async def __aenter__(self) -> _NotificationListener:
        self._conn = await asyncpg.connect(self._dsn)
        await self._conn.add_listener(self._channel, self._on_notify)  # pyright: ignore[reportArgumentType]  # Why: asyncpg stubs over-narrow the callback type.
        return self

    async def __aexit__(self, *exc: object) -> None:
        assert self._conn is not None
        await self._conn.close()

    def _on_notify(self, _conn: object, _pid: int, _channel: str, payload: str) -> None:
        self.payloads.append(payload)


@pytest_asyncio.fixture
async def contract_conn(module_pg_schema: ModulePgSchema) -> AsyncIterator[asyncpg.Connection]:
    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await reset_schema(conn, module_pg_schema.schema_name, actors=[])
        yield conn
    finally:
        await conn.close()


async def _seed_actor(
    conn: asyncpg.Connection,
    schema: str,
    actor_name: str,
    *,
    queue: str = "contract_queue",
    max_attempts: int = 3,
    retry_kind: str = "transient",
    default_priority: int | None = None,
    actor_tags: tuple[str, ...] | None = None,
    retry_base: timedelta | None = None,
    retry_cap: timedelta | None = None,
    retry_backoff: str | None = None,
    retry_jitter: float | None = None,
    result_ttl: float | None = None,
) -> None:
    await conn.execute(
        f'INSERT INTO "{schema}".actor_config '
        "(actor, queue, max_attempts, retry_kind, default_priority, actor_tags, "
        "retry_base, retry_cap, retry_backoff, retry_jitter, result_ttl) "
        "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
        actor_name,
        queue,
        max_attempts,
        retry_kind,
        default_priority,
        list(actor_tags) if actor_tags is not None else None,
        retry_base,
        retry_cap,
        retry_backoff,
        retry_jitter,
        result_ttl,
    )


async def _core_insert(
    conn: asyncpg.Connection | asyncpg.Pool,
    schema: str,
    *,
    actor_name: str,
    payload: dict[str, object] | None = None,
    priority: int | None = None,
    scheduled_at: datetime | None = None,
    identity_key: str | None = None,
    fairness_key: str | None = None,
    idempotency_key: str | None = None,
    idempotency_scope: str | None = None,
    start_to_close_seconds: float | None = None,
    heartbeat_timeout_seconds: float | None = None,
    schedule_to_close_seconds: float | None = None,
    tags: list[str] | None = None,
    metadata: dict[str, object] | None = None,
    trace_id: str | None = None,
    span_id: str | None = None,
) -> asyncpg.Record | None:
    return await conn.fetchrow(
        _render_asset(_CORE_INSERT, schema),
        actor_name,
        dumps_jsonb_str({} if payload is None else payload),
        priority,
        scheduled_at,
        identity_key,
        fairness_key,
        idempotency_key,
        idempotency_scope,
        start_to_close_seconds,
        heartbeat_timeout_seconds,
        schedule_to_close_seconds,
        tags,
        dumps_jsonb_str(metadata) if metadata is not None else None,
        trace_id,
        span_id,
    )


async def _lookup_idempotency(
    conn: asyncpg.Connection,
    schema: str,
    *,
    idempotency_key: str,
    idempotency_scope: str | None = None,
) -> asyncpg.Record | None:
    return await conn.fetchrow(
        _render_asset(_LOOKUP_IDEMPOTENCY, schema),
        idempotency_scope,
        idempotency_key,
    )


async def _fetch_job(conn: asyncpg.Connection, schema: str, job_id: UUID) -> asyncpg.Record:
    row = await conn.fetchrow(f'SELECT * FROM "{schema}".jobs WHERE id = $1', job_id)
    assert row is not None
    return row


async def _job_count(conn: asyncpg.Connection, schema: str) -> int:
    count = await conn.fetchval(f'SELECT count(*)::int FROM "{schema}".jobs')
    assert isinstance(count, int)
    return count


def test_packaged_sql_assets_resolve_from_package() -> None:
    package = files("taskq.contracts")
    for asset_name in (_CORE_INSERT, _LOOKUP_IDEMPOTENCY):
        asset = package.joinpath(asset_name)
        assert asset.is_file()
        assert asset.read_bytes().decode("utf-8").strip()


async def test_immediate_insert_lands_pending_wakes_listeners_and_mints_uuidv7(
    contract_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    await _seed_actor(contract_conn, schema, "immediate_actor", queue="immediate_queue")

    async with _NotificationListener(module_pg_schema.pg_dsn, wake_channel(schema)) as listener:
        row = await _core_insert(
            contract_conn,
            schema,
            actor_name="immediate_actor",
            payload={"kind": "immediate"},
        )
        assert row is not None
        assert set(row.keys()) == {
            "id",
            "actor",
            "queue",
            "status",
            "priority",
            "scheduled_at",
        }
        assert row["id"].version == 7
        assert row["actor"] == "immediate_actor"
        assert row["queue"] == "immediate_queue"
        assert row["status"] == "pending"
        assert row["priority"] == 0
        assert row["scheduled_at"] is not None

        await contract_conn.execute(
            "SELECT pg_notify($1, $2)",
            wake_channel(schema),
            _NOTIFICATION_BARRIER,
        )
        await wait_for_condition(
            lambda: _NOTIFICATION_BARRIER in listener.payloads,
            description="the immediate insert notification barrier",
            timeout=5.0,
        )
        assert listener.payloads == ["immediate_queue", _NOTIFICATION_BARRIER]

    stored = await _fetch_job(contract_conn, schema, row["id"])
    assert loads(stored["payload"]) == {"kind": "immediate"}
    assert loads(stored["metadata"]) == {}
    assert list(stored["tags"]) == []


async def test_future_scheduled_insert_lands_scheduled_without_wake(
    contract_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    await _seed_actor(contract_conn, schema, "scheduled_actor", queue="scheduled_queue")
    scheduled_at = datetime.now(UTC) + timedelta(hours=1)

    async with _NotificationListener(module_pg_schema.pg_dsn, wake_channel(schema)) as listener:
        row = await _core_insert(
            contract_conn,
            schema,
            actor_name="scheduled_actor",
            payload={"kind": "scheduled"},
            scheduled_at=scheduled_at,
        )
        assert row is not None
        assert row["status"] == "scheduled"
        assert row["scheduled_at"] == scheduled_at
        await contract_conn.execute(
            "SELECT pg_notify($1, $2)",
            wake_channel(schema),
            _NOTIFICATION_BARRIER,
        )
        await wait_for_condition(
            lambda: _NOTIFICATION_BARRIER in listener.payloads,
            description="the scheduled insert notification barrier",
            timeout=5.0,
        )
        assert listener.payloads == [_NOTIFICATION_BARRIER]


async def test_past_scheduled_insert_lands_pending_and_wakes_listeners(
    contract_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    await _seed_actor(contract_conn, schema, "past_actor", queue="past_queue")
    scheduled_at = datetime.now(UTC) - timedelta(minutes=1)

    async with _NotificationListener(module_pg_schema.pg_dsn, wake_channel(schema)) as listener:
        row = await _core_insert(
            contract_conn,
            schema,
            actor_name="past_actor",
            scheduled_at=scheduled_at,
        )
        assert row is not None
        assert row["status"] == "pending"
        assert row["scheduled_at"] == scheduled_at
        await contract_conn.execute(
            "SELECT pg_notify($1, $2)",
            wake_channel(schema),
            _NOTIFICATION_BARRIER,
        )
        await wait_for_condition(
            lambda: _NOTIFICATION_BARRIER in listener.payloads,
            description="the past-scheduled insert notification barrier",
            timeout=5.0,
        )
        assert listener.payloads == ["past_queue", _NOTIFICATION_BARRIER]


async def test_real_worker_dispatches_and_completes_raw_sql_job(
    contract_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    await _seed_actor(
        contract_conn,
        schema,
        "contract_worker_actor",
        queue="contract_worker_queue",
    )
    _WORKER_EXECUTIONS.clear()
    row = await _core_insert(
        contract_conn,
        schema,
        actor_name="contract_worker_actor",
        payload={"marker": "raw-sql-worker"},
        tags=["worker-case"],
        metadata={"source": "raw-sql"},
    )
    assert row is not None
    job_id = row["id"]

    settings = WorkerSettings.load_from_dict(
        make_integration_settings_dict(
            module_pg_schema.pg_dsn,
            schema_name=schema,
            queues="contract_worker_queue",
            notify_poll_interval="30.0",
            health_socket_path=unique_health_sock_path("enqueue_sql_contract"),
        )
    )
    ready = asyncio.Event()
    worker = asyncio.create_task(
        worker_main_async(
            settings,
            actor_registry={"contract_worker_actor": _contract_worker_actor},
            cron_registry=[],
            until_idle=True,
            idle_settle_window=0.5,
            idle_poll_interval=0.1,
            idle_max_runtime=60.0,
            configure_logging=False,
            ready_event=ready,
        )
    )
    try:
        await wait_for_condition(
            lambda: ready.is_set() or worker.done(),
            description="the real worker signalling readiness",
            timeout=120.0,
        )
        if worker.done():
            pytest.fail(f"the worker exited before readiness: {worker.result()!r}")

        async def _succeeded() -> bool:
            status = await contract_conn.fetchval(
                f'SELECT status FROM "{schema}".jobs WHERE id = $1', job_id
            )
            return status == "succeeded"

        await wait_for_condition(
            _succeeded,
            description=f"the raw SQL job {job_id} to succeed on a real worker",
            timeout=60.0,
            poll_interval=0.05,
        )
        await wait_for_condition(
            lambda: worker.done(),
            description="the drain-mode worker to exit after the queue emptied",
            timeout=60.0,
        )
        assert await worker == 0
    finally:
        if not worker.done():
            worker.cancel()
            await reap_cancelled_child(worker)
        else:
            with contextlib.suppress(BaseException):
                await worker

    stored = await _fetch_job(contract_conn, schema, job_id)
    assert stored["attempt"] == 1
    assert stored["finished_at"] is not None
    assert list(stored["tags"]) == ["worker-case"]
    assert loads(stored["metadata"]) == {"source": "raw-sql"}
    assert _WORKER_EXECUTIONS == ["raw-sql-worker"]


async def test_caller_options_and_actor_config_columns_persist(
    contract_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    await _seed_actor(
        contract_conn,
        schema,
        "options_actor",
        queue="options_queue",
        max_attempts=7,
        retry_kind="indefinite",
        default_priority=5,
        actor_tags=("actor_tag",),
        retry_backoff="linear",
        retry_jitter=0.5,
    )
    before = await contract_conn.fetchval("SELECT clock_timestamp()")

    row = await _core_insert(
        contract_conn,
        schema,
        actor_name="options_actor",
        payload={"value": 42},
        priority=2,
        identity_key="identity-1",
        fairness_key="fairness-1",
        idempotency_key="options-key",
        idempotency_scope="options-scope",
        start_to_close_seconds=45.5,
        heartbeat_timeout_seconds=12.25,
        schedule_to_close_seconds=120.0,
        tags=["caller_tag"],
        metadata={"tenant": "acme"},
        trace_id="trace-123",
        span_id="span-456",
    )
    after = await contract_conn.fetchval("SELECT clock_timestamp()")

    assert row is not None
    assert row["status"] == "pending"
    assert row["queue"] == "options_queue"
    assert row["priority"] == 2

    stored = await _fetch_job(contract_conn, schema, row["id"])
    assert loads(stored["payload"]) == {"value": 42}
    assert stored["identity_key"] == "identity-1"
    assert stored["fairness_key"] == "fairness-1"
    assert stored["idempotency_key"] == "options-key"
    assert stored["idempotency_scope"] == "options-scope"
    assert stored["start_to_close"] == timedelta(seconds=45.5)
    assert stored["heartbeat_timeout"] == timedelta(seconds=12.25)
    assert before + timedelta(seconds=120) <= stored["schedule_to_close"]
    assert stored["schedule_to_close"] <= after + timedelta(seconds=120)
    assert stored["max_attempts"] == 7
    assert stored["retry_kind"] == "indefinite"
    assert stored["retry_backoff"] == "linear"
    assert stored["retry_jitter"] == pytest.approx(0.5)
    assert list(stored["tags"]) == ["actor_tag", "caller_tag"]
    assert loads(stored["metadata"]) == {"tenant": "acme"}
    assert stored["trace_id"] == "trace-123"
    assert stored["span_id"] == "span-456"


async def test_idempotent_retry_returns_zero_rows_and_lookup_returns_original(
    contract_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    await _seed_actor(contract_conn, schema, "idem_actor")

    first = await _core_insert(
        contract_conn,
        schema,
        actor_name="idem_actor",
        payload={"attempt": 1},
        idempotency_key="idem-key",
    )
    assert first is not None

    retry = await _core_insert(
        contract_conn,
        schema,
        actor_name="idem_actor",
        payload={"attempt": 2},
        priority=9,
        idempotency_key="idem-key",
    )
    assert retry is None
    assert await _job_count(contract_conn, schema) == 1

    looked_up = await _lookup_idempotency(contract_conn, schema, idempotency_key="idem-key")
    assert looked_up is not None
    assert set(looked_up.keys()) == {
        "id",
        "actor",
        "queue",
        "status",
        "priority",
        "scheduled_at",
    }
    assert dict(looked_up) == dict(first)

    stored = await _fetch_job(contract_conn, schema, first["id"])
    assert loads(stored["payload"]) == {"attempt": 1}


async def test_concurrent_idempotent_inserts_return_one_job_and_one_conflict(
    contract_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    await _seed_actor(contract_conn, schema, "concurrent_idem_actor")

    async with asyncpg.create_pool(
        module_pg_schema.pg_dsn,
        min_size=2,
        max_size=2,
    ) as pool:
        rows = await asyncio.gather(
            *(
                _core_insert(
                    pool,
                    schema,
                    actor_name="concurrent_idem_actor",
                    payload={"attempt": attempt},
                    idempotency_key="concurrent-idem-key",
                )
                for attempt in range(2)
            )
        )

    inserted = [row for row in rows if row is not None]
    assert len(inserted) == 1
    assert rows.count(None) == 1
    assert await _job_count(contract_conn, schema) == 1
    looked_up = await _lookup_idempotency(
        contract_conn,
        schema,
        idempotency_key="concurrent-idem-key",
    )
    assert looked_up is not None
    assert dict(looked_up) == dict(inserted[0])


async def test_idempotency_scope_separates_keys_and_defaults_to_empty_string(
    contract_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    await _seed_actor(contract_conn, schema, "scope_actor")

    default_scope = await _core_insert(
        contract_conn,
        schema,
        actor_name="scope_actor",
        idempotency_key="shared-key",
    )
    assert default_scope is not None

    scoped = await _core_insert(
        contract_conn,
        schema,
        actor_name="scope_actor",
        idempotency_key="shared-key",
        idempotency_scope="tenant-a",
    )
    assert scoped is not None
    assert scoped["id"] != default_scope["id"]
    assert await _job_count(contract_conn, schema) == 2

    stored_default = await _fetch_job(contract_conn, schema, default_scope["id"])
    stored_scoped = await _fetch_job(contract_conn, schema, scoped["id"])
    assert stored_default["idempotency_scope"] == ""
    assert stored_scoped["idempotency_scope"] == "tenant-a"

    looked_up_scoped = await _lookup_idempotency(
        contract_conn,
        schema,
        idempotency_key="shared-key",
        idempotency_scope="tenant-a",
    )
    assert looked_up_scoped is not None
    assert looked_up_scoped["id"] == scoped["id"]

    looked_up_default = await _lookup_idempotency(
        contract_conn,
        schema,
        idempotency_key="shared-key",
    )
    assert looked_up_default is not None
    assert looked_up_default["id"] == default_scope["id"]


async def test_cross_actor_idempotency_collision_returns_zero_and_lookup_reveals_actor(
    contract_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    await _seed_actor(contract_conn, schema, "owner_actor")
    await _seed_actor(contract_conn, schema, "other_actor")

    owner = await _core_insert(
        contract_conn,
        schema,
        actor_name="owner_actor",
        idempotency_key="cross-actor-key",
    )
    assert owner is not None

    collision = await _core_insert(
        contract_conn,
        schema,
        actor_name="other_actor",
        idempotency_key="cross-actor-key",
    )
    assert collision is None
    assert await _job_count(contract_conn, schema) == 1

    looked_up = await _lookup_idempotency(contract_conn, schema, idempotency_key="cross-actor-key")
    assert looked_up is not None
    assert looked_up["actor"] == "owner_actor"
    assert looked_up["id"] == owner["id"]


async def test_unknown_actor_returns_zero_rows_and_writes_nothing(
    contract_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    row = await _core_insert(
        contract_conn,
        schema,
        actor_name="missing_actor",
        payload={"value": 1},
    )
    assert row is None
    assert await _job_count(contract_conn, schema) == 0


async def test_actor_default_priority_and_ordered_tag_union(
    contract_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    await _seed_actor(
        contract_conn,
        schema,
        "defaults_actor",
        default_priority=7,
        actor_tags=("shared", "actor_only"),
    )

    defaulted = await _core_insert(
        contract_conn,
        schema,
        actor_name="defaults_actor",
        tags=["caller_only", "shared", "caller_only"],
    )
    assert defaulted is not None
    assert defaulted["priority"] == 7
    stored_defaulted = await _fetch_job(contract_conn, schema, defaulted["id"])
    assert list(stored_defaulted["tags"]) == ["shared", "actor_only", "caller_only"]

    overridden_zero = await _core_insert(
        contract_conn,
        schema,
        actor_name="defaults_actor",
        priority=0,
        tags=["caller_only"],
    )
    assert overridden_zero is not None
    assert overridden_zero["priority"] == 0
    stored_overridden = await _fetch_job(contract_conn, schema, overridden_zero["id"])
    assert list(stored_overridden["tags"]) == ["shared", "actor_only", "caller_only"]

    overridden_negative = await _core_insert(
        contract_conn,
        schema,
        actor_name="defaults_actor",
        priority=-3,
        tags=["shared"],
    )
    assert overridden_negative is not None
    assert overridden_negative["priority"] == -3
    stored_negative = await _fetch_job(contract_conn, schema, overridden_negative["id"])
    assert list(stored_negative["tags"]) == ["shared", "actor_only"]


async def test_null_actor_defaults_fall_back_to_zero_priority_and_caller_tags(
    contract_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    await _seed_actor(contract_conn, schema, "null_defaults_actor")

    row = await _core_insert(
        contract_conn,
        schema,
        actor_name="null_defaults_actor",
        tags=["b", "a", "b"],
    )
    assert row is not None
    assert row["priority"] == 0
    stored = await _fetch_job(contract_conn, schema, row["id"])
    assert list(stored["tags"]) == ["b", "a"]


@pytest.mark.parametrize(
    ("retry_base", "retry_cap", "expected_base", "expected_cap"),
    [
        pytest.param(None, None, 5.0, 3600.0, id="both-null"),
        pytest.param(
            timedelta(seconds=10),
            timedelta(minutes=1),
            10.0,
            60.0,
            id="explicit-curve",
        ),
        pytest.param(
            timedelta(hours=2),
            timedelta(minutes=1),
            7200.0,
            7200.0,
            id="base-over-cap",
        ),
        pytest.param(
            timedelta(hours=2),
            None,
            7200.0,
            7200.0,
            id="base-over-default-cap",
        ),
        pytest.param(
            None,
            timedelta(seconds=1),
            5.0,
            5.0,
            id="default-base-over-cap",
        ),
    ],
)
async def test_retry_curve_edge_cases_satisfy_constraints(
    contract_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
    retry_base: timedelta | None,
    retry_cap: timedelta | None,
    expected_base: float,
    expected_cap: float,
) -> None:
    schema = module_pg_schema.schema_name
    await _seed_actor(
        contract_conn,
        schema,
        "curve_actor",
        retry_base=retry_base,
        retry_cap=retry_cap,
    )
    row = await _core_insert(contract_conn, schema, actor_name="curve_actor")
    assert row is not None
    stored = await _fetch_job(contract_conn, schema, row["id"])
    assert stored["retry_base_seconds"] == pytest.approx(expected_base)
    assert stored["retry_cap_seconds"] == pytest.approx(expected_cap)
    assert stored["retry_cap_seconds"] >= stored["retry_base_seconds"]
    assert stored["retry_backoff"] == "exponential"
    assert stored["retry_jitter"] == pytest.approx(0.2)


@pytest.mark.parametrize(
    ("result_ttl", "has_expiry"),
    [
        pytest.param(None, False, id="no-result-ttl"),
        pytest.param(0.0, True, id="zero-result-ttl"),
        pytest.param(30.0, True, id="thirty-second-result-ttl"),
    ],
)
async def test_result_ttl_computes_result_expires_at_or_null(
    contract_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
    result_ttl: float | None,
    has_expiry: bool,
) -> None:
    schema = module_pg_schema.schema_name
    await _seed_actor(contract_conn, schema, "ttl_actor", result_ttl=result_ttl)
    before = await contract_conn.fetchval("SELECT clock_timestamp()")
    row = await _core_insert(contract_conn, schema, actor_name="ttl_actor")
    after = await contract_conn.fetchval("SELECT clock_timestamp()")
    assert row is not None
    stored = await _fetch_job(contract_conn, schema, row["id"])
    if not has_expiry:
        assert stored["result_expires_at"] is None
    else:
        assert result_ttl is not None
        assert before + timedelta(seconds=result_ttl) <= stored["result_expires_at"]
        assert stored["result_expires_at"] <= after + timedelta(seconds=result_ttl)


async def test_reserved_metadata_keys_are_stripped_inline_while_other_keys_persist(
    contract_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    await _seed_actor(contract_conn, schema, "metadata_actor")
    metadata: dict[str, object] = {
        "batch_id": "batch-1",
        "cron_schedule_id": "cron-1",
        "root_job_id": "root-1",
        "singleton": True,
        "flow_id": "flow-1",
        "wf_emit_reservation": {"slot": 1},
        "tenant": "acme",
        "count": 3,
        "nested": {"root_job_id": "kept-nested"},
    }
    row = await _core_insert(
        contract_conn,
        schema,
        actor_name="metadata_actor",
        metadata=metadata,
    )
    assert row is not None
    stored = await _fetch_job(contract_conn, schema, row["id"])
    persisted = loads(stored["metadata"])
    assert persisted == {
        "tenant": "acme",
        "count": 3,
        "nested": {"root_job_id": "kept-nested"},
    }
    for key in _RESERVED_METADATA_KEYS:
        assert key not in persisted
