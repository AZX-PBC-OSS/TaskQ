"""Verify the module-scoped PG/Redis fixtures provide proper isolation.

Covers: module_pg_schema is module-scoped - same schema for all tests in
file; module_redis_url is module-scoped - same DB id for all tests in
file; clean_pg_conn truncates between tests - no cross-test PG state;
clean_jobs_app provides working WorkerDeps + PostgresBackend;
clean_redis_url flushdb between tests - no cross-test Redis state;
clean_redis_client provides a working Redis async client; seed_actors
with custom actors - empty/custom actors work; truncate_schema leaves
schema_migrations intact.
"""

from __future__ import annotations

import asyncio
import inspect
import threading
import warnings
from collections.abc import Sequence
from contextlib import AsyncExitStack
from datetime import UTC, datetime, timedelta, timezone, tzinfo
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import urlsplit

import asyncpg
import pytest

import taskq.testing.fixtures as fixture_helpers
from taskq._ids import new_base62, new_uuid
from taskq.testing._shared_containers import invocation_state_dir
from taskq.testing.fixtures import ModulePgSchema, pg_backend_on_throwaway_schema
from taskq.testing.jobs import make_enqueue_args
from taskq.testing.pg import (
    DEFAULT_ACTORS,
    create_worker,
    drop_schema_bounded,
    seed_actors,
    truncate_schema,
)
from taskq.testing.template import drop_scratch_db, drop_template_db
from tests.conftest import (
    _PG_TEMPLATE_SCHEMA,  # pyright: ignore[reportPrivateUsage]  # Why: the conftest's pre-migrated schema name is the contract under test; mirrors the conftest imports above.
    _PG_TEMPLATE_TOUCHED_FILENAME,  # pyright: ignore[reportPrivateUsage]  # Why: the claim/drop race test arranges an invocation that actually used its template.
    _claim_invocation_template,  # pyright: ignore[reportPrivateUsage]  # Why: shared test-infra helper under test; mirrors the conftest imports above.
    _create_module_db_from_template,  # pyright: ignore[reportPrivateUsage]  # Why: stale module-database recovery is the fixture contract under test.
    _external_pg_container,  # pyright: ignore[reportPrivateUsage]  # Why: the external-cluster container used under test; mirrors the conftest imports above.
    _invocation_template_db,  # pyright: ignore[reportPrivateUsage]  # Why: shared test-infra naming helper under test; mirrors the conftest imports above.
    _invocation_template_prefix,  # pyright: ignore[reportPrivateUsage]  # Why: shared test-infra naming helper under test; mirrors the conftest imports above.
    _release_invocation_template,  # pyright: ignore[reportPrivateUsage]  # Why: shared test-infra teardown helper under test; mirrors the conftest imports above.
    _run_on_private_loop,  # pyright: ignore[reportPrivateUsage]  # Why: the synchronous fixture bridge's active-loop and timeout contract is under test.
)
from tests.conftest import pg_dsn as pg_dsn_fixture

_MOD_SEEN: set[str] = set()
_REDIS_DB_SEEN: set[str] = set()


@pytest.fixture(scope="module")
def pg_schema_seen_at_setup(module_pg_schema: ModulePgSchema) -> str:
    """The module schema, recorded once per (worker, module) at fixture SETUP.

    The recording lives here, not in a test body, because pytest-randomly
    reshuffles order within each xdist worker: any "a previous test body ran
    first in this process" premise is an ordering dependence. Setup time is
    order-invariant - every test that depends on this recorder compares
    against the instance the module fixture actually handed out.
    """
    _MOD_SEEN.add(module_pg_schema.schema_name)
    return module_pg_schema.schema_name


@pytest.fixture(scope="module")
def redis_url_seen_at_setup(module_redis_url: str) -> str:
    """The module Redis URL, recorded once per (worker, module) at fixture
    SETUP - same order-invariant recording as :func:`pg_schema_seen_at_setup`.
    """
    _REDIS_DB_SEEN.add(module_redis_url)
    return module_redis_url


# ── module_pg_schema is module-scoped ──────────────────────────


@pytest.mark.integration
@pytest.mark.xdist_group(name="fixtures")
class TestModulePgSchema:
    """Schema name is stable across tests in the same module."""

    def test_schema_name_is_string(
        self, module_pg_schema: ModulePgSchema, pg_schema_seen_at_setup: str
    ) -> None:
        assert isinstance(module_pg_schema.schema_name, str)
        assert module_pg_schema.schema_name.startswith("tq_")
        assert module_pg_schema.schema_name == pg_schema_seen_at_setup

    def test_same_schema_name_as_previous_test(
        self, module_pg_schema: ModulePgSchema, pg_schema_seen_at_setup: str
    ) -> None:
        # The membership assert is the module-scope proof: a re-instantiated
        # fixture would hand this test a different (or re-created) schema, so
        # the URL/schema this test sees must be the one recorded at setup.
        assert module_pg_schema.schema_name == pg_schema_seen_at_setup
        assert module_pg_schema.schema_name in _MOD_SEEN

    @pytest.mark.asyncio
    async def test_schema_exists_in_pg(self, module_pg_schema: ModulePgSchema) -> None:
        conn = await asyncpg.connect(module_pg_schema.pg_dsn)
        try:
            row = await conn.fetchrow(
                "SELECT schema_name FROM information_schema.schemata WHERE schema_name = $1",
                module_pg_schema.schema_name,
            )
            assert row is not None
        finally:
            await conn.close()


@pytest.mark.integration
async def test_two_pg_workers_close_both_pods_before_schema_drop_when_one_close_fails(
    pg_dsn: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A pod teardown failure must not invert or truncate the remaining unwind."""

    class ExpectedPodCloseError(Exception):
        pass

    schema = f"tq_two_pg_{new_base62()}".lower()
    real_drop = drop_schema_bounded
    both_pods_closed_at_drop = False

    async def observing_drop(dsn: str, schema_name: str) -> None:
        nonlocal both_pods_closed_at_drop
        pools_closing = all(
            pool.is_closing()
            for deps in (deps_a, deps_b)
            for pool in (deps.dispatcher_pool, deps.heartbeat_pool, deps.worker_pool)
        )
        connections_closed = all(
            conn is None or conn.is_closed()
            for deps in (deps_a, deps_b)
            for conn in (deps.notify_conn, deps.leader_conn)
        )
        both_pods_closed_at_drop = pools_closing and connections_closed
        await real_drop(dsn, schema_name)

    async def fail_pod_b_close() -> None:
        raise ExpectedPodCloseError

    monkeypatch.setattr(fixture_helpers, "drop_schema_bounded", observing_drop)
    with pytest.raises(ExpectedPodCloseError):
        async with fixture_helpers._open_two_pg_workers(pg_dsn, schema=schema) as (
            (_stack_a, deps_a, _backend_a, _worker_id_a),
            (stack_b, deps_b, _backend_b, _worker_id_b),
        ):
            # This callback unwinds first within pod B and raises. Both pod
            # stacks must still release their resources before the drop.
            stack_b.push_async_callback(fail_pod_b_close)

    assert both_pods_closed_at_drop, (
        "schema cleanup ran before both pods closed, or pod B's failure skipped pod A"
    )


# ── module databases clone the invocation's sealed template ─────


def test_invocation_template_names_are_invocation_scoped(tmp_path: Path) -> None:
    """Template names carry an invocation-qualified prefix inside PostgreSQL's limit.

    Two invocations sharing one external cluster must never derive the same
    template name: the prefix is what keeps one invocation's teardown from
    reaching the other's template - or a persistent downstream one.
    """
    state_dir = tmp_path / "invocation"
    other_state_dir = tmp_path / "other-invocation"

    template = _invocation_template_db(state_dir)

    assert template.startswith(_invocation_template_prefix(state_dir))
    assert len(template.encode("utf-8")) <= 63
    assert _invocation_template_db(other_state_dir) != template


async def _database_mark(dsn: str, db_name: str) -> tuple[bool, bool] | None:
    """``(datistemplate, datallowconn)`` for *db_name*, or None when it is absent."""
    conn = await asyncpg.connect(dsn)
    try:
        row = await conn.fetchrow(
            "SELECT datistemplate, datallowconn FROM pg_database WHERE datname = $1", db_name
        )
    finally:
        await conn.close()
    return None if row is None else (bool(row["datistemplate"]), bool(row["datallowconn"]))


async def _create_sealed_template_database(dsn: str, db_name: str) -> None:
    """Create and seal an empty template database, as a downstream suite would."""
    conn = await asyncpg.connect(dsn)
    try:
        # Separate statements: PostgreSQL refuses CREATE DATABASE inside a transaction.
        await conn.execute(f'CREATE DATABASE "{db_name}" WITH TEMPLATE template0')
        await conn.execute(
            f'ALTER DATABASE "{db_name}" WITH IS_TEMPLATE = true ALLOW_CONNECTIONS = false'
        )
    finally:
        await conn.close()


@pytest.mark.integration
async def test_module_database_clones_the_sealed_invocation_template(
    module_pg_schema: ModulePgSchema, tmp_path_factory: pytest.TempPathFactory
) -> None:
    """``module_pg_schema`` modules read a database cloned from a sealed template.

    Sealing (``datistemplate`` with connections disallowed) is the completion
    marker: a template in that state is complete, so a clone is complete with
    it. A template left open would let a module clone a half-migrated schema.
    """
    module_dsn = module_pg_schema.pg_dsn
    tpl_db = _invocation_template_db(invocation_state_dir(tmp_path_factory))

    mark = await _database_mark(module_dsn, tpl_db)
    assert mark == (True, False), (
        f"{tpl_db!r} is not a sealed template database; module databases would be "
        "cloned from a half-built or connectable source"
    )

    conn = await asyncpg.connect(module_dsn)
    try:
        module_db = await conn.fetchval("SELECT current_database()")
        migrated = await conn.fetchval(
            f'SELECT count(*) FROM "{_PG_TEMPLATE_SCHEMA}".schema_migrations'
        )
    finally:
        await conn.close()

    assert module_db != tpl_db
    assert migrated, "the cloned module database must carry the template's migration ledger"


@pytest.mark.integration
async def test_module_database_setup_replaces_stale_scratch_database(
    pg_dsn: str, tmp_path_factory: pytest.TempPathFactory
) -> None:
    """An interrupted run's leftover module DB is cleared before cloning."""
    state_dir = invocation_state_dir(tmp_path_factory)
    scratch_name = f"tq_stale_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(f'CREATE DATABASE "{scratch_name}" WITH TEMPLATE template0')
    finally:
        await conn.close()

    try:
        module_dsn = _create_module_db_from_template(pg_dsn, scratch_name, state_dir)
        conn = await asyncpg.connect(module_dsn)
        try:
            assert await conn.fetchval("SELECT current_database()") == scratch_name
            migrated = await conn.fetchval(
                f'SELECT count(*) FROM "{_PG_TEMPLATE_SCHEMA}".schema_migrations'
            )
            assert migrated > 0
        finally:
            await conn.close()
    finally:
        await drop_scratch_db(pg_dsn, scratch_name)


@pytest.mark.integration
async def test_external_cluster_teardown_drops_only_the_invocation_template(
    pg_dsn: str, tmp_path: Path
) -> None:
    """An external cluster's teardown drops this invocation's template alone.

    The cluster belongs to the caller (``TASKQ_TEST_PG_DSN``), so an invocation
    must leave every persistent ``tq_tpl_*`` template - another suite's
    reusable one - exactly where it was, and must keep its own template while
    a sibling worker still holds it.
    """
    state_dir = tmp_path / "invocation"
    prefix = _invocation_template_prefix(state_dir)
    tpl_db = _invocation_template_db(state_dir)
    # Why unique: a persistent template is cluster-global, so a fixed name would
    # collide with a concurrent run against the same external cluster.
    downstream_tpl = f"tq_tpl_{new_base62()}"
    scratch_name = f"tq_external_{new_base62()}".lower()

    await _create_sealed_template_database(pg_dsn, downstream_tpl)
    try:
        with _external_pg_container(pg_dsn, state_dir) as container:
            assert container.get_connection_url() == pg_dsn
            _create_module_db_from_template(pg_dsn, scratch_name, state_dir)
            # A second claim stands in for a sibling xdist worker still holding
            # the invocation's template when this worker exits.
            _claim_invocation_template(state_dir)

        assert await _database_mark(pg_dsn, tpl_db) == (True, False)
        await drop_scratch_db(pg_dsn, scratch_name)

        assert _release_invocation_template(pg_dsn, state_dir, tpl_db) is True
        assert await _database_mark(pg_dsn, tpl_db) is None
        assert await _database_mark(pg_dsn, downstream_tpl) == (True, False)
    finally:
        await drop_scratch_db(pg_dsn, scratch_name)
        await drop_template_db(pg_dsn, tpl_db, expected_prefix=prefix)
        await drop_template_db(pg_dsn, downstream_tpl)


def test_external_cluster_teardown_preserves_the_primary_error_on_registry_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """An unreadable holder registry must neither drop the template nor mask the test failure."""
    state_dir = tmp_path / "invocation"
    state_dir.mkdir()
    (state_dir / _PG_TEMPLATE_TOUCHED_FILENAME).touch()
    dropped: list[str] = []

    async def record_drop(dsn: str, tpl_db: str, *, expected_prefix: str) -> None:
        del dsn, expected_prefix
        dropped.append(tpl_db)

    monkeypatch.setattr("tests.conftest.drop_template_db", record_drop)

    with (
        pytest.warns(RuntimeWarning, match=r"event=teardown-error action=release-holders"),
        pytest.raises(RuntimeError, match="test body boom"),
        _external_pg_container("postgresql://unused", state_dir),
    ):
        (state_dir / "holders.json").write_text("{not json")
        raise RuntimeError("test body boom")

    assert dropped == []
    assert (state_dir / "holders.json").read_text() == "{not json"
    assert "event=teardown-error action=release-holders" in capsys.readouterr().err


@pytest.mark.parametrize("interrupt_type", [KeyboardInterrupt, SystemExit])
def test_external_cluster_teardown_propagates_interrupts_on_normal_exit(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    interrupt_type: type[BaseException],
) -> None:
    """Normal external-cluster teardown must propagate KeyboardInterrupt and SystemExit."""
    state_dir = tmp_path / "invocation"
    state_dir.mkdir()
    (state_dir / _PG_TEMPLATE_TOUCHED_FILENAME).touch()
    dropped: list[str] = []

    async def record_drop(dsn: str, tpl_db: str, *, expected_prefix: str) -> None:
        del dsn, expected_prefix
        dropped.append(tpl_db)

    def interrupt_release(*_args: object, **_kwargs: object) -> bool:
        raise interrupt_type

    monkeypatch.setattr("tests.conftest.drop_template_db", record_drop)
    monkeypatch.setattr("tests.conftest.release_container_holders", interrupt_release)

    with (
        warnings.catch_warnings(record=True) as recorded,
        pytest.raises(interrupt_type),
        _external_pg_container("postgresql://unused", state_dir),
    ):
        pass

    assert dropped == []
    assert recorded == []


def test_external_cluster_teardown_serializes_a_concurrent_new_holder(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A new worker cannot claim its template between the last release and drop.

    Session fixtures are lazy, so one xdist worker can finish while another has
    not yet needed PostgreSQL. A late worker's claim and the first worker's drop
    must be serialised so the new holder never has its template removed mid-use.
    """
    state_dir = tmp_path / "invocation"
    state_dir.mkdir()
    (state_dir / _PG_TEMPLATE_TOUCHED_FILENAME).touch()
    claim_entered = threading.Event()
    finish_claimant = threading.Event()
    claimant_threads: list[threading.Thread] = []
    drop_overlapped_claim: list[bool] = []

    def _claimant() -> None:
        with _external_pg_container("postgresql://unused", state_dir):
            claim_entered.set()
            finish_claimant.wait(timeout=5)

    async def _drop_with_concurrent_claim(dsn: str, tpl_db: str, *, expected_prefix: str) -> None:
        del dsn, tpl_db, expected_prefix
        if claimant_threads:
            return
        claimant = threading.Thread(target=_claimant)
        claimant_threads.append(claimant)
        claimant.start()
        drop_overlapped_claim.append(await asyncio.to_thread(claim_entered.wait, 1.0))

    monkeypatch.setattr("tests.conftest.drop_template_db", _drop_with_concurrent_claim)

    with _external_pg_container("postgresql://unused", state_dir):
        pass
    finish_claimant.set()
    for claimant in claimant_threads:
        claimant.join(timeout=5)
        assert not claimant.is_alive()
    assert claim_entered.is_set(), "the concurrent worker must actually acquire its holder"

    assert drop_overlapped_claim == [False], (
        "the last-holder drop overlapped a new worker's claim; the new holder's "
        "template can be dropped while that worker is using it"
    )


async def test_sync_database_bridge_times_out_with_the_caller_loop_active() -> None:
    """The synchronous fixture bridge bounds work even inside an active loop."""

    async def _never_finishes() -> None:
        await asyncio.Event().wait()

    with pytest.raises(TimeoutError, match=r"module database setup timed out after 0\.01s"):
        _run_on_private_loop(
            _never_finishes,
            timeout_secs=0.01,
            what="module database setup",
        )


def test_raw_pg_dsn_supports_socket_setup_and_teardown(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A raw blank-database module keeps the external socket-DSN contract.

    Template clones deliberately require a network host, but a module that only
    requests ``pg_dsn`` has always used the driver directly for both creation
    and deletion; teardown must not impose the template helper's DSN policy.
    """
    socket_dsn = "postgresql://taskq:taskq@/taskq?host=/tmp/taskq-test-socket"
    statements: list[str] = []

    class _AdminConnection:
        async def execute(self, statement: str) -> None:
            statements.append(statement)

        async def close(self) -> None:
            return None

    async def _connect(*_args: object, **_kwargs: object) -> _AdminConnection:
        return _AdminConnection()

    monkeypatch.setattr(asyncpg, "connect", _connect)
    request = SimpleNamespace(
        module=SimpleNamespace(__name__="tests.test_raw_socket_database"),
        session=SimpleNamespace(items=[]),
        node=SimpleNamespace(stash={}),
    )
    fixture = inspect.unwrap(pg_dsn_fixture)
    state_dir = tmp_path / "raw-socket-invocation"
    state_dir.mkdir()
    isolated_factory = SimpleNamespace(getbasetemp=lambda: state_dir)
    with _external_pg_container(socket_dsn, state_dir) as container:
        lifecycle = fixture(container, request, isolated_factory)

        module_dsn = next(lifecycle)
        assert urlsplit(module_dsn).path != "/taskq"
        with pytest.raises(StopIteration):
            next(lifecycle)

    assert [statement.split()[0] for statement in statements] == ["DROP", "CREATE", "DROP"]


# ── module_redis_url is module-scoped ──────────────────────────


@pytest.mark.integration
@pytest.mark.xdist_group(name="fixtures")
@pytest.mark.redis
class TestModuleRedisUrl:
    """Redis DB id is stable across tests in the same module."""

    def test_url_is_string(self, module_redis_url: str, redis_url_seen_at_setup: str) -> None:
        assert isinstance(module_redis_url, str)
        assert module_redis_url.startswith("redis://")
        assert module_redis_url == redis_url_seen_at_setup

    def test_same_redis_url_as_previous_test(
        self, module_redis_url: str, redis_url_seen_at_setup: str
    ) -> None:
        # The membership assert is the module-scope proof: the fixture
        # allocates a never-reused DB id per instantiation, so a
        # re-instantiated fixture would hand this test a different URL. The
        # recorded value is captured at fixture setup (order-invariant under
        # pytest-randomly's per-worker shuffle), not by a sibling test body.
        assert module_redis_url == redis_url_seen_at_setup
        assert module_redis_url in _REDIS_DB_SEEN

    def test_redis_is_reachable(self, module_redis_url: str) -> None:
        import redis as redis_sync

        r = redis_sync.from_url(module_redis_url, decode_responses=False, socket_timeout=None)
        try:
            assert r.ping()
        finally:
            r.close()


# ── clean_pg_conn truncates between tests ──────────────────────


@pytest.mark.integration
class TestCleanPgConn:
    """clean_pg_conn ensures no cross-test PG state."""

    async def test_seed_actors_present(
        self, clean_pg_conn: object, module_pg_schema: ModulePgSchema
    ) -> None:
        conn: asyncpg.Connection = clean_pg_conn  # type: ignore[assignment]
        s = module_pg_schema.schema_name
        rows = await conn.fetch(f"SELECT actor FROM {s}.actor_config")
        actors = {r["actor"] for r in rows}
        for expected in DEFAULT_ACTORS:
            assert expected in actors

    async def test_jobs_table_empty(
        self, clean_pg_conn: object, module_pg_schema: ModulePgSchema
    ) -> None:
        conn: asyncpg.Connection = clean_pg_conn  # type: ignore[assignment]
        s = module_pg_schema.schema_name
        count = await conn.fetchval(f"SELECT count(*) FROM {s}.jobs")
        assert count == 0

    async def test_can_insert_and_next_test_sees_empty(
        self, clean_pg_conn: object, module_pg_schema: ModulePgSchema
    ) -> None:
        conn: asyncpg.Connection = clean_pg_conn  # type: ignore[assignment]
        s = module_pg_schema.schema_name
        jid = new_uuid()
        await conn.execute(
            f"""INSERT INTO {s}.jobs
            (id, actor, queue, payload, max_attempts, retry_kind, scheduled_at)
            VALUES ($1, $2, $3, $4::jsonb, $5, $6, now())""",
            jid,
            "test_actor",
            "default",
            "{}",
            3,
            "transient",
        )
        count = await conn.fetchval(f"SELECT count(*) FROM {s}.jobs WHERE id = $1", jid)
        assert count == 1
        # Let the next test also verify it gets a clean state.

    async def test_schema_migrations_intact(
        self, clean_pg_conn: object, module_pg_schema: ModulePgSchema
    ) -> None:
        conn: asyncpg.Connection = clean_pg_conn  # type: ignore[assignment]
        s = module_pg_schema.schema_name
        count = await conn.fetchval(f"SELECT count(*) FROM {s}.schema_migrations")
        assert count > 0


# ── create_worker's optional queues and last_seen_at ──────────


class _TzinfoWithoutOffset(tzinfo):
    """A tzinfo that claims awareness but yields no offset - the
    ``utcoffset() is None`` shape ``create_worker`` must treat as naive.
    """

    def utcoffset(self, dt: datetime | None) -> timedelta | None:
        return None

    def dst(self, dt: datetime | None) -> timedelta | None:
        return None

    def tzname(self, dt: datetime | None) -> str | None:
        return None


class _WorkerInsertRecorder:
    """Database boundary double that retains the arguments bound by create_worker."""

    def __init__(self) -> None:
        self.calls: list[tuple[object, ...]] = []

    async def execute(self, _query: str, *args: object) -> str:
        self.calls.append(args)
        return "INSERT 0 1"


@pytest.mark.integration
class TestCreateWorkerOptions:
    """create_worker persists the queues and last_seen_at it is given,
    and rejects naive datetimes before touching the database."""

    async def test_defaults_stamp_default_queue_and_database_now(
        self, clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
    ) -> None:
        conn = clean_pg_conn
        s = module_pg_schema.schema_name
        worker_id = new_uuid()

        async with conn.transaction():
            await create_worker(conn, s, worker_id)
            row = await conn.fetchrow(
                f"SELECT queues, last_seen_at, now() AS db_now FROM {s}.workers WHERE id = $1",
                worker_id,
            )

        assert row is not None
        assert row["queues"] == ["default"]
        # now() is transaction-stable, so exact equality proves the database
        # stamped the value without relying on a client clock or a tolerance.
        assert row["last_seen_at"] is not None
        assert row["last_seen_at"] == row["db_now"]

    @pytest.mark.parametrize(
        "queues",
        [
            ["alpha", "beta"],
            ("alpha", "beta"),
        ],
        ids=["list", "tuple"],
    )
    async def test_custom_queues_persist_exact_names_in_order(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
        queues: Sequence[str],
    ) -> None:
        conn = clean_pg_conn
        s = module_pg_schema.schema_name
        worker_id = new_uuid()

        await create_worker(conn, s, worker_id, queues=queues)

        row = await conn.fetchrow(f"SELECT queues FROM {s}.workers WHERE id = $1", worker_id)
        assert row is not None
        assert row["queues"] == ["alpha", "beta"]

    @pytest.mark.parametrize("queues", [[], ()], ids=["list", "tuple"])
    async def test_explicit_empty_queues_persist_empty_not_default(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
        queues: Sequence[str],
    ) -> None:
        conn = clean_pg_conn
        s = module_pg_schema.schema_name
        worker_id = new_uuid()

        await create_worker(conn, s, worker_id, queues=queues)

        row = await conn.fetchrow(f"SELECT queues FROM {s}.workers WHERE id = $1", worker_id)
        assert row is not None
        assert row["queues"] == []

    @pytest.mark.parametrize(
        "stamped",
        [
            datetime(2026, 1, 1, 12, 0, microsecond=123456, tzinfo=UTC),
            datetime(
                2026,
                1,
                1,
                21,
                0,
                microsecond=123456,
                tzinfo=timezone(timedelta(hours=9)),
            ),
        ],
        ids=["utc", "non-utc-offset"],
    )
    async def test_timezone_aware_last_seen_at_persists_exact_instant(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
        stamped: datetime,
    ) -> None:
        conn = clean_pg_conn
        s = module_pg_schema.schema_name
        worker_id = new_uuid()

        await create_worker(conn, s, worker_id, last_seen_at=stamped)

        row = await conn.fetchrow(f"SELECT last_seen_at FROM {s}.workers WHERE id = $1", worker_id)
        assert row is not None
        # Aware datetimes compare by instant, so a fixed non-UTC offset
        # must round-trip to the same moment, not the same wall clock.
        assert row["last_seen_at"] == stamped

    @pytest.mark.parametrize(
        "naive",
        [
            datetime(2026, 1, 1, 12, 0),  # noqa: DTZ001  # Why: the naive value IS the input the guard must refuse.
            datetime(2026, 1, 1, 12, 0, tzinfo=_TzinfoWithoutOffset()),
        ],
        ids=["tzinfo-none", "tzinfo-no-offset"],
    )
    async def test_naive_last_seen_at_raises_before_inserting(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
        naive: datetime,
    ) -> None:
        conn = clean_pg_conn
        s = module_pg_schema.schema_name
        worker_id = new_uuid()

        with pytest.raises(ValueError, match="timezone-aware"):
            await create_worker(conn, s, worker_id, last_seen_at=naive)

        count = await conn.fetchval(f"SELECT count(*) FROM {s}.workers")
        assert count == 0


class TestCreateWorkerValidation:
    """Pure-unit input validation and defensive-copy contracts for create_worker."""

    @pytest.mark.parametrize(
        ("schema", "last_seen_at", "message"),
        [
            ("not-valid", None, "invalid schema"),
            ("taskq", datetime(2026, 1, 1, 12, 0), "timezone-aware"),  # noqa: DTZ001  # Why: the naive value IS the input the guard must refuse.
        ],
        ids=["schema", "naive-last-seen"],
    )
    async def test_invalid_arguments_raise_before_database_call(
        self, schema: str, last_seen_at: datetime | None, message: str
    ) -> None:
        conn = _WorkerInsertRecorder()

        with pytest.raises(ValueError, match=message):
            await create_worker(conn, schema, new_uuid(), last_seen_at=last_seen_at)

        assert conn.calls == []

    async def test_queue_list_is_copied_before_database_binding(self) -> None:
        conn = _WorkerInsertRecorder()
        queues = ["alpha"]

        await create_worker(conn, "taskq", new_uuid(), queues=queues)
        queues.append("later")

        assert len(conn.calls) == 1
        bound_queues = conn.calls[0][3]
        assert bound_queues == ["alpha"]

    async def test_bare_string_queues_are_rejected_before_database_call(self) -> None:
        conn = _WorkerInsertRecorder()

        with pytest.raises(TypeError, match=r"queues.*not a single string"):
            await create_worker(conn, "taskq", new_uuid(), queues="default")

        assert conn.calls == []


# ── clean_jobs_app provides working backend ───────────────────


@pytest.mark.integration
class TestCleanJobsApp:
    """clean_jobs_app provides WorkerDeps + PostgresBackend."""

    async def test_enqueue_then_readback(self, clean_jobs_app: object) -> None:
        from taskq.testing.fixtures import JobsApp

        app: JobsApp = clean_jobs_app  # type: ignore[assignment]
        args = make_enqueue_args(payload={"x": 1})
        row = await app.backend.enqueue(args)
        got = await app.backend.get(row.id)
        assert got is not None
        assert got.id == row.id

    async def test_no_slop_from_previous_test(
        self, clean_jobs_app: object, module_pg_schema: ModulePgSchema
    ) -> None:
        from taskq.testing.fixtures import JobsApp

        app: JobsApp = clean_jobs_app  # type: ignore[assignment]
        s = module_pg_schema.schema_name
        async with app.deps.worker_pool.acquire() as conn:
            count = await conn.fetchval(f"SELECT count(*) FROM {s}.jobs")
        assert count == 0


# ── clean_redis_url flushdb between tests ──────────────────────


@pytest.mark.integration
@pytest.mark.redis
class TestCleanRedisUrl:
    """clean_redis_url ensures no cross-test Redis state."""

    def test_can_write_key(self, clean_redis_url: str) -> None:
        import redis as redis_sync

        r = redis_sync.from_url(clean_redis_url, decode_responses=True, socket_timeout=None)
        try:
            r.set("test_key", "hello")
            assert r.get("test_key") == "hello"
        finally:
            r.close()

    def test_no_slop_from_previous_test(self, clean_redis_url: str) -> None:
        import redis as redis_sync

        r = redis_sync.from_url(clean_redis_url, decode_responses=True, socket_timeout=None)
        try:
            assert r.get("test_key") is None
        finally:
            r.close()


# ── clean_redis_client provides working client ─────────────────


@pytest.mark.integration
@pytest.mark.redis
class TestCleanRedisClient:
    """clean_redis_client yields a working async Redis client."""

    async def test_client_pings(self, clean_redis_client: object) -> None:
        result = await clean_redis_client.ping()  # type: ignore[union-attr]
        assert result

    async def test_no_slop_from_previous_test(self, clean_redis_client: object) -> None:
        val = await clean_redis_client.get("test_async_key")  # type: ignore[union-attr]
        assert val is None


# ── seed_actors with custom actors ─────────────────────────────


@pytest.mark.integration
class TestCustomSeedActors:
    """seed_actors can produce custom actor sets."""

    async def test_empty_actors(self, module_pg_schema: ModulePgSchema) -> None:
        conn = await asyncpg.connect(module_pg_schema.pg_dsn)
        try:
            await truncate_schema(conn, module_pg_schema.schema_name)
            await seed_actors(conn, module_pg_schema.schema_name, actors=[])
            count = await conn.fetchval(
                f"SELECT count(*) FROM {module_pg_schema.schema_name}.actor_config"
            )
            assert count == 0
        finally:
            await conn.close()

    async def test_custom_actors(self, module_pg_schema: ModulePgSchema) -> None:
        conn = await asyncpg.connect(module_pg_schema.pg_dsn)
        try:
            await truncate_schema(conn, module_pg_schema.schema_name)
            await seed_actors(conn, module_pg_schema.schema_name, actors=["custom_a", "custom_b"])
            rows = await conn.fetch(
                f"SELECT actor FROM {module_pg_schema.schema_name}.actor_config ORDER BY actor"
            )
            assert [r["actor"] for r in rows] == ["custom_a", "custom_b"]
        finally:
            await conn.close()


# ── truncate_schema leaves migration metadata intact ───────────


@pytest.mark.integration
class TestTruncateSchemaMetadata:
    async def test_migrations_preserved(self, module_pg_schema: ModulePgSchema) -> None:
        conn = await asyncpg.connect(module_pg_schema.pg_dsn)
        try:
            s = module_pg_schema.schema_name
            before = await conn.fetchval(f"SELECT count(*) FROM {s}.schema_migrations")
            await truncate_schema(conn, s)
            after = await conn.fetchval(f"SELECT count(*) FROM {s}.schema_migrations")
            assert before == after
            assert before > 0
        finally:
            await conn.close()


# ── truncate_schema restores the DDL, safely ───────────────────
#
# A test that installs a trigger changes the schema's DDL, which no
# TRUNCATE undoes, so the reset drops any trigger the migrations did not
# install.  The trigger and table names come from the catalog, and the
# drop interpolates them - the project's identifier rule (validate
# against the canonical identifier regex before any interpolation)
# applies to catalog-sourced names exactly as to user-sourced ones.


@pytest.mark.integration
class TestTruncateSchemaTriggerReset:
    async def test_test_added_trigger_is_dropped(self, module_pg_schema: ModulePgSchema) -> None:
        """A trigger a test installed is gone after the reset - the DDL
        the next test meets is the migrated one."""
        conn = await asyncpg.connect(module_pg_schema.pg_dsn)
        s = module_pg_schema.schema_name
        try:
            await truncate_schema(conn, s)
            await conn.execute(
                f'CREATE OR REPLACE FUNCTION "{s}".trg_probe() '  # Why: schema is the test-fixture identifier.
                "RETURNS trigger AS $$ BEGIN RETURN NULL; END; $$ LANGUAGE plpgsql"
            )
            await conn.execute(
                f'CREATE TRIGGER trg_probe AFTER INSERT ON "{s}".jobs '  # Why: schema is the test-fixture identifier; trigger/function names are test-authored literals.
                f'FOR EACH ROW EXECUTE FUNCTION "{s}".trg_probe()'
            )

            await truncate_schema(conn, s)

            remaining = await conn.fetchval(
                "SELECT count(*) FROM pg_trigger t "
                "JOIN pg_class c ON c.oid = t.tgrelid "
                "JOIN pg_namespace n ON n.oid = c.relnamespace "
                "WHERE n.nspname = $1 AND t.tgname = 'trg_probe' AND NOT t.tgisinternal",
                s,
            )
            assert remaining == 0, (
                "a trigger the migrations did not install must not leak into the next test"
            )
        finally:
            await conn.execute(
                f'DROP TRIGGER IF EXISTS trg_probe ON "{s}".jobs'
            )  # Why: schema is the test-fixture identifier; trigger name is a test-authored literal.
            await conn.execute(
                f'DROP FUNCTION IF EXISTS "{s}".trg_probe()'
            )  # Why: schema is the test-fixture identifier; function name is a test-authored literal.
            await conn.close()

    async def test_trigger_name_failing_identifier_validation_raises(
        self, module_pg_schema: ModulePgSchema
    ) -> None:
        """A catalog-sourced trigger name the identifier rule cannot
        admit must fail the reset loudly rather than be interpolated raw
        into the DROP - an unvalidated name breaks out of the quoting."""
        conn = await asyncpg.connect(module_pg_schema.pg_dsn)
        s = module_pg_schema.schema_name
        try:
            await truncate_schema(conn, s)
            await conn.execute(
                f'CREATE OR REPLACE FUNCTION "{s}".trg_probe_unsafe() '  # Why: schema is the test-fixture identifier.
                "RETURNS trigger AS $$ BEGIN RETURN NULL; END; $$ LANGUAGE plpgsql"
            )
            # The quote in the name is the point: interpolated raw it
            # terminates the quoted identifier in the drop.
            await conn.execute(
                f'CREATE TRIGGER "trg""unsafe" AFTER INSERT ON "{s}".jobs '  # Why: schema is the test-fixture identifier; trigger/function names are test-authored literals.
                f'FOR EACH ROW EXECUTE FUNCTION "{s}".trg_probe_unsafe()'
            )

            with pytest.raises(ValueError, match="trg"):
                await truncate_schema(conn, s)
        finally:
            await conn.execute(
                f'DROP TRIGGER IF EXISTS "trg""unsafe" ON "{s}".jobs'
            )  # Why: schema is the test-fixture identifier; trigger name is a test-authored literal.
            await conn.execute(
                f'DROP FUNCTION IF EXISTS "{s}".trg_probe_unsafe()'
            )  # Why: schema is the test-fixture identifier; function name is a test-authored literal.
            await conn.close()


# ── pg_backend_on_throwaway_schema teardown contract ─────────


class TestThrowawaySchemaTeardown:
    """Teardown suppresses exactly one failure: a vanished database.

    A missing database (``InvalidCatalogNameError`` from the schema drop) is
    clean to ignore — the schema went with it. Everything else propagates:
    active exceptions from setup, the body, or pool close, and real drop
    failures.
    """

    async def test_body_exception_propagates_when_schema_drop_sees_missing_database(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        class ExpectedBodyError(Exception):
            pass

        events: list[str] = []
        opened_schema: list[str] = []
        dropped: list[tuple[str, str]] = []

        async def fake_open(
            pg_dsn: str,
            schema_name: str,
            *,
            settings_overrides: object = None,
            migration_target: object = None,
        ) -> tuple[AsyncExitStack, object, object]:
            del pg_dsn, settings_overrides, migration_target
            opened_schema.append(schema_name)
            stack = AsyncExitStack()
            stack.callback(events.append, "stack_closed")
            return stack, object(), object()

        async def fake_drop(pg_dsn: str, schema_name: str) -> None:
            events.append("drop_called")
            dropped.append((pg_dsn, schema_name))
            raise asyncpg.InvalidCatalogNameError('database "gone" does not exist')

        monkeypatch.setattr(fixture_helpers, "_open_pg_backend", fake_open)
        monkeypatch.setattr(fixture_helpers, "drop_schema_bounded", fake_drop)

        with pytest.raises(ExpectedBodyError, match="body failed"):
            async with pg_backend_on_throwaway_schema("postgresql://unused/gone", prefix="throw"):
                raise ExpectedBodyError("body failed")

        assert events == ["stack_closed", "drop_called"]
        assert dropped == [("postgresql://unused/gone", opened_schema[0])]

    async def test_setup_exception_propagates_when_schema_drop_sees_missing_database(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        class ExpectedSetupError(Exception):
            pass

        dropped: list[tuple[str, str]] = []

        async def fake_open(
            pg_dsn: str,
            schema_name: str,
            *,
            settings_overrides: object = None,
            migration_target: object = None,
        ) -> tuple[AsyncExitStack, object, object]:
            del pg_dsn, schema_name, settings_overrides, migration_target
            raise ExpectedSetupError("setup failed")

        async def fake_drop(pg_dsn: str, schema_name: str) -> None:
            dropped.append((pg_dsn, schema_name))
            raise asyncpg.InvalidCatalogNameError('database "gone" does not exist')

        monkeypatch.setattr(fixture_helpers, "_open_pg_backend", fake_open)
        monkeypatch.setattr(fixture_helpers, "drop_schema_bounded", fake_drop)

        with pytest.raises(ExpectedSetupError, match="setup failed"):
            async with pg_backend_on_throwaway_schema("postgresql://unused/gone", prefix="throw"):
                pytest.fail("setup failure must not yield")

        assert len(dropped) == 1
        assert dropped[0][0] == "postgresql://unused/gone"

    async def test_pool_close_exception_propagates_when_schema_drop_sees_missing_database(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        class ExpectedCloseError(Exception):
            pass

        dropped: list[tuple[str, str]] = []

        async def fail_close() -> None:
            raise ExpectedCloseError("pool close failed")

        async def fake_open(
            pg_dsn: str,
            schema_name: str,
            *,
            settings_overrides: object = None,
            migration_target: object = None,
        ) -> tuple[AsyncExitStack, object, object]:
            del pg_dsn, schema_name, settings_overrides, migration_target
            stack = AsyncExitStack()
            stack.push_async_callback(fail_close)
            return stack, object(), object()

        async def fake_drop(pg_dsn: str, schema_name: str) -> None:
            dropped.append((pg_dsn, schema_name))
            raise asyncpg.InvalidCatalogNameError('database "gone" does not exist')

        monkeypatch.setattr(fixture_helpers, "_open_pg_backend", fake_open)
        monkeypatch.setattr(fixture_helpers, "drop_schema_bounded", fake_drop)

        with pytest.raises(ExpectedCloseError, match="pool close failed"):
            async with pg_backend_on_throwaway_schema("postgresql://unused/gone", prefix="throw"):
                pass

        assert len(dropped) == 1
        assert dropped[0][0] == "postgresql://unused/gone"

    async def test_normal_exit_completes_when_schema_drop_sees_missing_database(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        events: list[str] = []

        async def fake_open(
            pg_dsn: str,
            schema_name: str,
            *,
            settings_overrides: object = None,
            migration_target: object = None,
        ) -> tuple[AsyncExitStack, object, object]:
            del pg_dsn, schema_name, settings_overrides, migration_target
            stack = AsyncExitStack()
            stack.callback(events.append, "stack_closed")
            return stack, object(), object()

        async def fake_drop(pg_dsn: str, schema_name: str) -> None:
            del pg_dsn, schema_name
            events.append("drop_called")
            raise asyncpg.InvalidCatalogNameError('database "gone" does not exist')

        monkeypatch.setattr(fixture_helpers, "_open_pg_backend", fake_open)
        monkeypatch.setattr(fixture_helpers, "drop_schema_bounded", fake_drop)

        async with pg_backend_on_throwaway_schema("postgresql://unused/gone", prefix="throw"):
            events.append("body_ran")

        assert events == ["body_ran", "stack_closed", "drop_called"]

    async def test_unrelated_schema_drop_error_propagates_on_normal_exit(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Only a vanished database is clean to ignore; a cancelled drop is loud."""

        events: list[str] = []

        async def fake_open(
            pg_dsn: str,
            schema_name: str,
            *,
            settings_overrides: object = None,
            migration_target: object = None,
        ) -> tuple[AsyncExitStack, object, object]:
            del pg_dsn, schema_name, settings_overrides, migration_target
            stack = AsyncExitStack()
            stack.callback(events.append, "stack_closed")
            return stack, object(), object()

        async def fake_drop(pg_dsn: str, schema_name: str) -> None:
            del pg_dsn, schema_name
            events.append("drop_called")
            raise asyncpg.QueryCanceledError("canceling statement due to statement timeout")

        monkeypatch.setattr(fixture_helpers, "_open_pg_backend", fake_open)
        monkeypatch.setattr(fixture_helpers, "drop_schema_bounded", fake_drop)

        with pytest.raises(asyncpg.QueryCanceledError, match="statement timeout"):
            async with pg_backend_on_throwaway_schema("postgresql://unused/gone", prefix="throw"):
                events.append("body_ran")

        # The events pin the path, not just the exception: a setup failure
        # whose error the teardown drop replaced would leave ``body_ran`` out.
        assert events == ["body_ran", "stack_closed", "drop_called"]
