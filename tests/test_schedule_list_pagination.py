"""Behavioural parity tests for ``list_schedules`` filtering, ordering, and
keyset pagination on the backend seam.

``InMemoryBackend`` and ``PostgresBackend`` must answer identically for
identical inputs; fixed seeded UUIDs make id order independent of insertion
timing.
"""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from datetime import UTC, datetime
from typing import Any, NoReturn, cast
from uuid import UUID

import asyncpg
import pytest

from taskq import TaskQ, TaskQSettings
from taskq._ids import new_base62
from taskq._query import InvalidQueryError
from taskq.backend import Backend
from taskq.backend._protocol import ScheduleDisabledBy, ScheduleRecord
from taskq.backend.postgres import PostgresBackend
from taskq.client import JobsClient
from taskq.exceptions import SchemaNotMigratedError
from taskq.testing import FakeBackend, FakeClock, InMemoryBackend
from taskq.testing.fixtures import JobsApp, ModulePgSchema

from ._cron_helpers import PARITY_BACKEND_PARAMS, START_TIME, make_parity_backend
from ._read_bounds import RefusingPool, postgres_backend

_NEXT_FIRE_AT = datetime(2026, 1, 1, tzinfo=UTC)


def _sid(n: int) -> UUID:
    """A fixed, canonical UUID whose integer order matches *n*."""
    return UUID(f"00000000-0000-4000-8000-{n:012x}")


def _ids(rows: Sequence[ScheduleRecord]) -> list[UUID]:
    return [row.id for row in rows]


@pytest.fixture(params=PARITY_BACKEND_PARAMS)
def parity_backend(request: pytest.FixtureRequest) -> Backend:
    return make_parity_backend(request)


async def _seed_schedule(
    backend: Backend,
    schedule_id: UUID,
    *,
    actor: str,
    name: str = "",
    enabled: bool = True,
    disabled_by: ScheduleDisabledBy | None = None,
) -> ScheduleRecord:
    record = ScheduleRecord(
        id=schedule_id,
        actor=actor,
        name=name,
        cron_expr="*/5 * * * *",
        timezone="UTC",
        dst_strategy="skip",
        overlap="allow",
        payload_factory=None,
        identity_key=None,
        enabled=enabled,
        disabled_by=disabled_by,
        last_fired_at=None,
        last_fire_error=None,
        consecutive_failures=0,
        next_fire_at=_NEXT_FIRE_AT,
        metadata={},
    )
    if isinstance(backend, InMemoryBackend):
        backend._put_schedule(record)
        return record
    assert isinstance(backend, PostgresBackend)
    async with backend._worker_pool.acquire() as conn:
        await conn.execute(
            f'INSERT INTO "{backend._schema_name}".cron_schedules '  # noqa: S608  # Why: schema is a validated test-fixture identifier; values are $-bound.
            "(id, actor, name, cron_expr, timezone, dst_strategy, overlap_policy, "
            "payload_factory, enabled, last_fired_at, last_fire_error, "
            "consecutive_failures, next_fire_at, identity_key, metadata, disabled_by) "
            "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, "
            "$15::jsonb, $16)",
            schedule_id,
            actor,
            name,
            "*/5 * * * *",
            "UTC",
            "skip",
            "allow",
            None,
            enabled,
            None,
            None,
            0,
            _NEXT_FIRE_AT,
            None,
            "{}",
            disabled_by,
        )
    return record


# ── Validation before storage ───────────────────────────────────────────


class _RefusingListSchedulesBackend:
    """Backend double whose ``list_schedules`` must never be reached."""

    async def list_schedules(self, **kwargs: object) -> list[ScheduleRecord]:
        raise AssertionError(
            "client reached the backend before validating list_schedules arguments"
        )


class _NoScheduleStorageAccess:
    """Storage stand-in that fails if ``list_schedules`` reaches it."""

    def _fail(self) -> NoReturn:
        raise AssertionError("list_schedules touched storage before validating its arguments")

    def __getitem__(self, key: object) -> NoReturn:
        self._fail()

    def __iter__(self) -> Iterator[object]:
        self._fail()

    def __len__(self) -> int:
        self._fail()

    def values(self) -> NoReturn:
        self._fail()

    def items(self) -> NoReturn:
        self._fail()

    def keys(self) -> NoReturn:
        self._fail()

    def get(self, key: object, default: object = None) -> NoReturn:
        self._fail()


@pytest.fixture(params=["in_memory", "postgres"])
def validation_backend(
    request: pytest.FixtureRequest,
    monkeypatch: pytest.MonkeyPatch,
) -> Backend:
    if request.param == "in_memory":
        backend = InMemoryBackend(clock=FakeClock(START_TIME))
        monkeypatch.setattr(backend, "_schedules", _NoScheduleStorageAccess())
        return backend
    return postgres_backend(RefusingPool("list_schedules"))


_TYPE_ERROR_CASES = [
    pytest.param({"actor": 123}, id="actor_int"),
    pytest.param({"actor": b"actor"}, id="actor_bytes"),
    pytest.param({"enabled": "true"}, id="enabled_str"),
    pytest.param({"enabled": 1}, id="enabled_int"),
    pytest.param({"disabled_by": 1}, id="disabled_by_int"),
    pytest.param({"disabled_by": b"auto"}, id="disabled_by_bytes"),
    pytest.param({"cursor": 123}, id="cursor_int"),
    pytest.param({"cursor": object()}, id="cursor_object"),
]

_VALUE_ERROR_CASES = [
    pytest.param({"actor": "bad\x00actor"}, id="actor_nul"),
    pytest.param({"disabled_by": "bogus"}, id="disabled_by_unknown"),
    pytest.param({"disabled_by": ""}, id="disabled_by_empty"),
    pytest.param({"limit": 0}, id="limit_zero"),
    pytest.param({"limit": -1}, id="limit_negative"),
    pytest.param({"limit": 10_001}, id="limit_above_maximum"),
    pytest.param({"limit": True}, id="limit_true"),
    pytest.param({"limit": False}, id="limit_false"),
    pytest.param({"limit": 1.5}, id="limit_float"),
    pytest.param({"limit": "5"}, id="limit_str"),
]

_NON_CANONICAL_CURSORS = [
    pytest.param("123E4567-E89B-12D3-A456-426614174000", id="uppercase"),
    pytest.param("123e4567e89b12d3a456426614174000", id="hyphenless"),
    pytest.param("{123e4567-e89b-12d3-a456-426614174000}", id="braced"),
    pytest.param(" 123e4567-e89b-12d3-a456-426614174000", id="leading_whitespace"),
    pytest.param("123e4567-e89b-12d3-a456-426614174000 ", id="trailing_whitespace"),
    pytest.param("not-a-uuid", id="garbage"),
    pytest.param("zzzzzzzz-zzzz-zzzz-zzzz-zzzzzzzzzzzz", id="malformed_uuid_36"),
    pytest.param("", id="empty"),
]


@pytest.mark.parametrize("kwargs", _TYPE_ERROR_CASES)
async def test_list_schedules_rejects_wrong_types_before_storage(
    validation_backend: Backend,
    kwargs: dict[str, object],
) -> None:
    with pytest.raises(TypeError):
        await validation_backend.list_schedules(**kwargs)  # type: ignore[arg-type]  # Why: the invalid arguments are the point of the case.


@pytest.mark.parametrize("kwargs", _VALUE_ERROR_CASES)
async def test_list_schedules_rejects_invalid_values_before_storage(
    validation_backend: Backend,
    kwargs: dict[str, object],
) -> None:
    with pytest.raises(ValueError):
        await validation_backend.list_schedules(**kwargs)  # type: ignore[arg-type]  # Why: the invalid arguments are the point of the case.


@pytest.mark.parametrize("cursor", _NON_CANONICAL_CURSORS)
async def test_list_schedules_rejects_non_canonical_cursor_before_storage(
    validation_backend: Backend,
    cursor: str,
) -> None:
    with pytest.raises(InvalidQueryError):
        await validation_backend.list_schedules(cursor=cursor)


@pytest.mark.parametrize("kwargs", _TYPE_ERROR_CASES)
async def test_jobs_client_list_schedules_rejects_wrong_types_before_backend(
    kwargs: dict[str, object],
) -> None:
    client = JobsClient(
        cast(
            Any, _RefusingListSchedulesBackend()
        )  # Why: the partial double stands in for the client's backend boundary; only list_schedules is reached.
    )
    with pytest.raises(TypeError):
        await client.list_schedules(**kwargs)  # type: ignore[arg-type]  # Why: the invalid arguments are the point of the case.


@pytest.mark.parametrize("kwargs", _VALUE_ERROR_CASES)
async def test_jobs_client_list_schedules_rejects_invalid_values_before_backend(
    kwargs: dict[str, object],
) -> None:
    client = JobsClient(
        cast(
            Any, _RefusingListSchedulesBackend()
        )  # Why: the partial double stands in for the client's backend boundary; only list_schedules is reached.
    )
    with pytest.raises(ValueError):
        await client.list_schedules(**kwargs)  # type: ignore[arg-type]  # Why: the invalid arguments are the point of the case.


@pytest.mark.parametrize("cursor", _NON_CANONICAL_CURSORS)
async def test_jobs_client_list_schedules_rejects_non_canonical_cursor_before_backend(
    cursor: str,
) -> None:
    client = JobsClient(
        cast(
            Any, _RefusingListSchedulesBackend()
        )  # Why: the partial double stands in for the client's backend boundary; only list_schedules is reached.
    )
    with pytest.raises(InvalidQueryError):
        await client.list_schedules(cursor=cursor)


_JOBS_CLIENT_STORAGE_VALIDATION_CASES = [
    pytest.param({"actor": 123}, TypeError, id="actor_int"),
    pytest.param({"disabled_by": "bogus"}, ValueError, id="disabled_by_unknown"),
    pytest.param({"limit": 0}, ValueError, id="limit_zero"),
    pytest.param({"cursor": "not-a-uuid"}, InvalidQueryError, id="cursor_malformed"),
]


@pytest.mark.parametrize(("kwargs", "error"), _JOBS_CLIENT_STORAGE_VALIDATION_CASES)
async def test_jobs_client_list_schedules_validates_before_storage_on_both_backends(
    validation_backend: Backend,
    kwargs: dict[str, object],
    error: type[Exception],
) -> None:
    client = JobsClient(validation_backend)
    with pytest.raises(error):
        await client.list_schedules(**kwargs)  # type: ignore[arg-type]  # Why: the invalid arguments are the point of the case.


async def test_postgres_list_schedules_validates_acquire_timeout_before_pool_checkout() -> None:
    backend = postgres_backend(
        RefusingPool("list_schedules"),
        dispatcher_command_timeout=0.0,
    )

    with pytest.raises(ValueError, match="acquire_timeout"):
        await backend.list_schedules()


# ── PostgreSQL statement shape and checkout bound ───────────────────────


class _RecordingConn:
    def __init__(self, pool: _RecordingPool) -> None:
        self._pool = pool

    async def fetch(self, statement: str, *params: object) -> list[object]:
        self._pool.fetch_calls.append((statement, params))
        return []


class _RecordingAcquire:
    def __init__(self, pool: _RecordingPool) -> None:
        self._pool = pool

    async def __aenter__(self) -> _RecordingConn:
        return _RecordingConn(self._pool)

    async def __aexit__(self, *exc_info: object) -> None:
        return None


class _RecordingPool:
    def __init__(self) -> None:
        self.acquire_timeouts: list[float | None] = []
        self.fetch_calls: list[tuple[str, tuple[object, ...]]] = []

    def acquire(self, *, timeout: float | None = None) -> _RecordingAcquire:
        self.acquire_timeouts.append(timeout)
        return _RecordingAcquire(self)


_SCHEDULE_COLUMNS = {
    "id",
    "actor",
    "name",
    "cron_expr",
    "timezone",
    "dst_strategy",
    "overlap_policy",
    "payload_factory",
    "enabled",
    "last_fired_at",
    "last_fire_error",
    "consecutive_failures",
    "next_fire_at",
    "identity_key",
    "metadata",
    "disabled_by",
}
_CURSOR = UUID("01234567-89ab-cdef-0123-456789abcdef")


@pytest.mark.parametrize(
    ("kwargs", "expected_where", "expected_limit", "expected_params"),
    [
        pytest.param({}, None, None, (), id="unfiltered"),
        pytest.param({"actor": "actor_a"}, "actor = $1", None, ("actor_a",), id="actor"),
        pytest.param({"enabled": True}, "enabled = $1", None, (True,), id="enabled"),
        pytest.param(
            {"disabled_by": "auto"}, "disabled_by = $1", None, ("auto",), id="disabled_by"
        ),
        pytest.param({"cursor": _CURSOR}, "id > $1::uuid", None, (_CURSOR,), id="cursor_uuid"),
        pytest.param(
            {"cursor": str(_CURSOR)},
            "id > $1::uuid",
            None,
            (_CURSOR,),
            id="cursor_canonical_string",
        ),
        pytest.param({"limit": 25}, None, "LIMIT $1", (25,), id="limit"),
        pytest.param(
            {"actor": "actor_a", "enabled": False},
            "actor = $1 AND enabled = $2",
            None,
            ("actor_a", False),
            id="actor_enabled",
        ),
        pytest.param(
            {
                "actor": "actor_a",
                "enabled": False,
                "disabled_by": "operator",
                "cursor": _CURSOR,
                "limit": 2,
            },
            "actor = $1 AND enabled = $2 AND disabled_by = $3 AND id > $4::uuid",
            "LIMIT $5",
            ("actor_a", False, "operator", _CURSOR, 2),
            id="all_predicates",
        ),
    ],
)
async def test_postgres_list_schedules_builds_parameterized_id_ordered_query(
    kwargs: dict[str, object],
    expected_where: str | None,
    expected_limit: str | None,
    expected_params: tuple[object, ...],
) -> None:
    pool = _RecordingPool()
    backend = postgres_backend(pool, dispatcher_command_timeout=0.25)

    assert await backend.list_schedules(**kwargs) == []  # type: ignore[arg-type]  # Why: the heterogeneous keyword matrix is the point of the case.

    assert pool.acquire_timeouts == [0.25], (
        "PostgresBackend.list_schedules must pass settings.dispatcher_command_timeout"
    )
    assert len(pool.fetch_calls) == 1
    statement, params = pool.fetch_calls[0]
    assert statement.startswith("SELECT "), statement
    select_part = statement.split("FROM ", 1)[0]
    selected = {column.strip() for column in select_part.removeprefix("SELECT ").split(",")}
    assert selected == _SCHEDULE_COLUMNS, statement
    suffix = ""
    if expected_where is not None:
        suffix += f" WHERE {expected_where}"
    suffix += " ORDER BY id ASC"
    if expected_limit is not None:
        suffix += f" {expected_limit}"
    assert statement.endswith(f'FROM "taskq".cron_schedules{suffix}'), statement
    assert params == expected_params


# ── Ordering and filters across both backends ───────────────────────────


async def test_list_schedules_orders_by_id_ascending(parity_backend: Backend) -> None:
    await _seed_schedule(parity_backend, _sid(3), actor="ordered", name="third", enabled=False)
    await _seed_schedule(parity_backend, _sid(1), actor="ordered", name="first")
    await _seed_schedule(parity_backend, _sid(4), actor="other", name="")
    await _seed_schedule(parity_backend, _sid(2), actor="ordered", name="second")

    assert _ids(await parity_backend.list_schedules()) == [
        _sid(1),
        _sid(2),
        _sid(3),
        _sid(4),
    ]
    assert _ids(await parity_backend.list_schedules(actor="ordered")) == [
        _sid(1),
        _sid(2),
        _sid(3),
    ]
    assert _ids(await parity_backend.list_schedules(enabled=True)) == [
        _sid(1),
        _sid(2),
        _sid(4),
    ]


async def test_list_schedules_filters_compose_with_and(parity_backend: Backend) -> None:
    await _seed_schedule(parity_backend, _sid(1), actor="alpha", name="")
    await _seed_schedule(
        parity_backend, _sid(2), actor="alpha", name="auto", enabled=False, disabled_by="auto"
    )
    await _seed_schedule(
        parity_backend,
        _sid(3),
        actor="alpha",
        name="operator",
        enabled=False,
        disabled_by="operator",
    )
    await _seed_schedule(
        parity_backend, _sid(4), actor="beta", name="", enabled=False, disabled_by="auto"
    )
    await _seed_schedule(
        parity_backend, _sid(5), actor="", name="", enabled=False, disabled_by="operator"
    )
    await _seed_schedule(parity_backend, _sid(6), actor="beta", name="enabled")
    await _seed_schedule(parity_backend, _sid(7), actor="gamma", name="", enabled=False)

    cases: list[tuple[dict[str, Any], list[UUID]]] = [
        ({"actor": "alpha"}, [_sid(1), _sid(2), _sid(3)]),
        ({"actor": ""}, [_sid(5)]),
        ({"enabled": True}, [_sid(1), _sid(6)]),
        ({"enabled": False}, [_sid(2), _sid(3), _sid(4), _sid(5), _sid(7)]),
        ({"disabled_by": "auto"}, [_sid(2), _sid(4)]),
        ({"disabled_by": "operator"}, [_sid(3), _sid(5)]),
        ({"disabled_by": None}, [_sid(n) for n in range(1, 8)]),
        ({"actor": "alpha", "enabled": False}, [_sid(2), _sid(3)]),
        ({"actor": "alpha", "disabled_by": "auto"}, [_sid(2)]),
        ({"enabled": False, "disabled_by": "auto"}, [_sid(2), _sid(4)]),
        ({"actor": "beta", "enabled": False, "disabled_by": "auto"}, [_sid(4)]),
        ({"actor": "alpha", "enabled": True, "disabled_by": "auto"}, []),
        ({"actor": "", "enabled": False, "disabled_by": "operator"}, [_sid(5)]),
    ]
    for kwargs, expected in cases:
        assert _ids(await parity_backend.list_schedules(**kwargs)) == expected, kwargs

    first_auto_page = await parity_backend.list_schedules(
        enabled=False, disabled_by="auto", limit=1
    )
    assert _ids(first_auto_page) == [_sid(2)]
    next_auto_page = await parity_backend.list_schedules(
        enabled=False,
        disabled_by="auto",
        limit=1,
        cursor=first_auto_page[-1].id,
    )
    assert _ids(next_auto_page) == [_sid(4)]


# ── Keyset pagination across both backends ──────────────────────────────


async def test_list_schedules_keyset_pagination_walks_pages_and_exact_multiple_empty_page(
    parity_backend: Backend,
) -> None:
    for n in (4, 1, 6, 2, 5, 3):
        await _seed_schedule(parity_backend, _sid(n), actor="paged", name=f"slot-{n}")

    pages: list[list[UUID]] = []
    cursor: UUID | None = None
    for _ in range(5):
        page = await parity_backend.list_schedules(actor="paged", limit=2, cursor=cursor)
        pages.append(_ids(page))
        if len(page) < 2:
            break
        cursor = page[-1].id
    assert pages == [
        [_sid(1), _sid(2)],
        [_sid(3), _sid(4)],
        [_sid(5), _sid(6)],
        [],
    ], "an exact multiple costs one trailing empty page"

    short_pages: list[list[UUID]] = []
    cursor = None
    for _ in range(4):
        page = await parity_backend.list_schedules(actor="paged", limit=4, cursor=cursor)
        short_pages.append(_ids(page))
        if len(page) < 4:
            break
        cursor = page[-1].id
    assert short_pages == [
        [_sid(1), _sid(2), _sid(3), _sid(4)],
        [_sid(5), _sid(6)],
    ], "a short page ends the walk"

    by_uuid = await parity_backend.list_schedules(actor="paged", limit=2, cursor=_sid(2))
    by_string = await parity_backend.list_schedules(actor="paged", limit=2, cursor=str(_sid(2)))
    assert _ids(by_uuid) == [_sid(3), _sid(4)]
    assert _ids(by_string) == [_sid(3), _sid(4)]

    cursor_only = await parity_backend.list_schedules(actor="paged", cursor=_sid(3))
    assert _ids(cursor_only) == [_sid(4), _sid(5), _sid(6)]


async def test_list_schedules_cursor_survives_cursor_row_deletion(
    parity_backend: Backend,
) -> None:
    for n in (2, 4, 6):
        await _seed_schedule(parity_backend, _sid(n), actor="delete_cursor", name=f"slot-{n}")

    first_page = await parity_backend.list_schedules(actor="delete_cursor", limit=2)
    assert _ids(first_page) == [_sid(2), _sid(4)]
    cursor = first_page[-1].id

    await parity_backend.delete_schedule(cursor)
    assert _ids(await parity_backend.list_schedules(actor="delete_cursor")) == [
        _sid(2),
        _sid(6),
    ]

    next_page = await parity_backend.list_schedules(actor="delete_cursor", limit=2, cursor=cursor)
    assert _ids(next_page) == [_sid(6)]


async def test_list_schedules_cursor_excludes_insert_below_and_includes_insert_above(
    parity_backend: Backend,
) -> None:
    await _seed_schedule(parity_backend, _sid(2), actor="concurrent", name="slot-2")
    await _seed_schedule(parity_backend, _sid(6), actor="concurrent", name="slot-6")

    first_page = await parity_backend.list_schedules(actor="concurrent", limit=1)
    assert _ids(first_page) == [_sid(2)]
    cursor = first_page[-1].id

    await _seed_schedule(parity_backend, _sid(1), actor="concurrent", name="slot-1")
    await _seed_schedule(parity_backend, _sid(4), actor="concurrent", name="slot-4")
    await _seed_schedule(parity_backend, _sid(8), actor="concurrent", name="slot-8")

    next_page = await parity_backend.list_schedules(actor="concurrent", limit=10, cursor=cursor)
    assert _ids(next_page) == [_sid(4), _sid(6), _sid(8)]


async def test_list_schedules_limit_boundaries(parity_backend: Backend) -> None:
    for n in (3, 1, 2):
        await _seed_schedule(parity_backend, _sid(n), actor="bounded", name=f"slot-{n}")

    assert _ids(await parity_backend.list_schedules(limit=1)) == [_sid(1)]
    assert _ids(await parity_backend.list_schedules(limit=10_000)) == [
        _sid(1),
        _sid(2),
        _sid(3),
    ]


# ── Test doubles and in-memory isolation ────────────────────────────────


async def test_in_memory_filtered_page_records_do_not_alias_storage() -> None:
    backend = InMemoryBackend(clock=FakeClock(START_TIME))
    await _seed_schedule(backend, _sid(1), actor="alias", name="slot-1")
    await _seed_schedule(backend, _sid(2), actor="alias", name="slot-2")

    listed = await backend.list_schedules(actor="alias", limit=1)
    assert _ids(listed) == [_sid(1)]
    listed[0].metadata["injected"] = True

    reread = await backend.list_schedules(actor="alias", limit=2)
    assert "injected" not in reread[0].metadata


async def test_fake_backend_accepts_list_schedules_pagination_keywords() -> None:
    with pytest.raises(NotImplementedError):
        await FakeBackend().list_schedules(
            actor="actor",
            enabled=False,
            disabled_by="auto",
            limit=1,
            cursor=_sid(1),
        )


# ── Client and facade entry points ──────────────────────────────────────


class _LegacyListSchedulesBackend:
    """The pre-pagination backend signature: only ``actor`` and ``enabled``."""

    async def list_schedules(
        self,
        *,
        actor: str | None = None,
        enabled: bool | None = None,
    ) -> list[ScheduleRecord]:
        raise AssertionError("the client must forward the pagination keywords unconditionally")


class _UndefinedTableListSchedulesBackend:
    """Backend double whose storage answers with a missing-schema driver error."""

    async def list_schedules(self, **kwargs: object) -> list[ScheduleRecord]:
        raise asyncpg.exceptions.UndefinedTableError(
            'relation "missing_schedule_schema.cron_schedules" does not exist'
        )


async def test_jobs_client_forwards_pagination_keywords_unconditionally_to_legacy_backend() -> None:
    client = JobsClient(
        cast(
            Any, _LegacyListSchedulesBackend()
        )  # Why: the double deliberately models the old backend signature; forwarding the new keywords must fail loudly.
    )
    with pytest.raises(TypeError, match="disabled_by"):
        await client.list_schedules()


async def test_jobs_client_translates_missing_schedules_table_to_schema_not_migrated() -> None:
    client = JobsClient(
        cast(
            Any, _UndefinedTableListSchedulesBackend()
        ),  # Why: the partial double provides only the failing list_schedules storage read.
        settings=TaskQSettings.load_from_dict({"TASKQ_SCHEMA_NAME": "missing_schedule_schema"}),
    )

    with pytest.raises(SchemaNotMigratedError) as exc_info:
        await client.list_schedules()

    assert exc_info.value.schema == "missing_schedule_schema"
    assert isinstance(exc_info.value.__cause__, asyncpg.exceptions.UndefinedTableError)


async def test_jobs_client_recovery_walk_pages_auto_disabled_schedules_in_memory() -> None:
    backend = InMemoryBackend(clock=FakeClock(START_TIME))
    client = JobsClient(backend)
    for n in (1, 2, 3, 4):
        await _seed_schedule(
            backend,
            _sid(n),
            actor="recovery",
            name=f"auto-{n}",
            enabled=False,
            disabled_by="auto",
        )
    await _seed_schedule(
        backend, _sid(5), actor="recovery", name="operator", enabled=False, disabled_by="operator"
    )
    await _seed_schedule(backend, _sid(6), actor="recovery", name="enabled")

    pages: list[list[UUID]] = []
    cursor: UUID | None = None
    while True:
        page = await client.list_schedules(
            enabled=False,
            disabled_by="auto",
            limit=2,
            cursor=cursor,
        )
        pages.append(_ids(page))
        if len(page) < 2:
            break
        cursor = page[-1].id

    assert pages == [[_sid(1), _sid(2)], [_sid(3), _sid(4)], []]
    assert _ids(await client.list_schedules(enabled=False, disabled_by="auto", cursor=_sid(2))) == [
        _sid(3),
        _sid(4),
    ]


@pytest.mark.integration
async def test_taskq_list_schedules_validates_eagerly_and_translates_missing_schema(
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = f"ttc_missing_{new_base62()}".lower()
    async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema, enable_redis=False) as tq:
        with pytest.raises(TypeError):
            await tq.list_schedules(actor=123)  # type: ignore[arg-type]  # Why: non-str/non-ActorRef actor is the invalid input under test.
        with pytest.raises(ValueError):
            await tq.list_schedules(disabled_by="bogus")  # type: ignore[arg-type]  # Why: unknown disabled_by is the invalid input under test.
        with pytest.raises(ValueError):
            await tq.list_schedules(limit=0)
        with pytest.raises(InvalidQueryError):
            await tq.list_schedules(cursor="not-a-uuid")

        with pytest.raises(SchemaNotMigratedError) as exc_info:
            await tq.list_schedules()

    assert exc_info.value.schema == schema
    assert isinstance(exc_info.value.__cause__, asyncpg.exceptions.UndefinedTableError)


@pytest.mark.integration
async def test_taskq_recovery_walk_pages_auto_disabled_schedules_postgres(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    for n in (1, 2, 3, 4):
        await _seed_schedule(
            clean_jobs_app.backend,
            _sid(n),
            actor="recovery_pg",
            name=f"auto-{n}",
            enabled=False,
            disabled_by="auto",
        )
    await _seed_schedule(
        clean_jobs_app.backend,
        _sid(5),
        actor="recovery_pg",
        name="operator",
        enabled=False,
        disabled_by="operator",
    )
    await _seed_schedule(clean_jobs_app.backend, _sid(6), actor="recovery_pg", name="enabled")

    async with TaskQ(
        dsn=module_pg_schema.pg_dsn,
        schema=module_pg_schema.schema_name,
        enable_redis=False,
    ) as tq:
        pages: list[list[UUID]] = []
        cursor: UUID | None = None
        while True:
            page = await tq.list_schedules(
                enabled=False,
                disabled_by="auto",
                limit=2,
                cursor=cursor,
            )
            pages.append(_ids(page))
            if len(page) < 2:
                break
            cursor = page[-1].id

        assert pages == [[_sid(1), _sid(2)], [_sid(3), _sid(4)], []]
        assert _ids(await tq.list_schedules(enabled=False, disabled_by="auto", cursor=_sid(2))) == [
            _sid(3),
            _sid(4),
        ]
