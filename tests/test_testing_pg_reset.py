"""Unit and integration tests for ``truncate_schema``, ``seed_actors``, and ``reset_schema``."""

from __future__ import annotations

import time
from collections.abc import Awaitable, Callable, Iterable, Sequence
from datetime import timedelta
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import asyncpg
import pytest
from asyncpg.exceptions import (
    InFailedSQLTransactionError,
    InvalidSchemaNameError,
    UndefinedTableError,
)
from pydantic import BaseModel

from taskq._ids import new_base62, new_uuid
from taskq._json import loads
from taskq.actor import ActorRef, actor
from taskq.actor_config import UNSET, actor_config_from_ref
from taskq.retry import RetryPolicy
from taskq.testing import pg as pg_helpers
from taskq.testing.fixtures import ModulePgSchema
from taskq.testing.pg import (
    DEFAULT_ACTORS,
    create_pending_job,
    drop_schema_bounded,
    reset_schema,
    seed_actors,
    truncate_schema,
)
from taskq.worker.startup import sync_actor_config


class _SeedPayload(BaseModel):
    key: str = "value"


@actor(name="billing_actor", queue="billing")
async def _billing_actor(payload: _SeedPayload) -> None:
    """Billing-queue actor used to verify ActorRef queue seeding."""
    del payload


_RICH_RETRY = RetryPolicy(
    kind="indefinite",
    max_attempts=7,
    time_budget=timedelta(minutes=30),
    backoff="linear",
    base=timedelta(seconds=3),
    cap=timedelta(minutes=20),
    jitter=0.35,
)


@actor(
    name="rich_actor",
    queue="rich_q",
    max_concurrent=4,
    max_pending=9,
    result_ttl=timedelta(minutes=15),
    metadata={"tenant": "acme", "nested": {"b": 2, "a": 1}},
    priority=6,
    tags=("tenant:acme", "team:platform"),
    retry=_RICH_RETRY,
)
async def _rich_actor(payload: _SeedPayload) -> None:
    """Actor whose whole declared configuration must reach actor_config."""
    del payload


#: The rich declaration renamed so a test can seed a row for a name it
#: pre-populated with different values.
_KEEP_ME_REF = _rich_actor.with_options(name="keep_me")

#: The same row renamed once, so conflict cases differ from it one column at a time.
_CONFLICT_BASE = _rich_actor.with_options(name="conflict_actor")

_CONFLICTING_FIELD_CASES: tuple[tuple[str, ActorRef[Any, Any]], ...] = (
    ("queue", _CONFLICT_BASE.with_options(queue="other_q")),
    ("max_concurrent", _CONFLICT_BASE.with_options(max_concurrent=5)),
    ("max_pending", _CONFLICT_BASE.with_options(max_pending=10)),
    ("result_ttl", _CONFLICT_BASE.with_options(result_ttl=timedelta(seconds=30))),
    ("metadata", _CONFLICT_BASE.with_options(metadata={"tenant": "other"})),
    ("default_priority", _CONFLICT_BASE.with_options(priority=3)),
    ("actor_tags", _CONFLICT_BASE.with_options(tags=("tenant:other",))),
    (
        "retry_base",
        _CONFLICT_BASE.with_options(
            retry=_CONFLICT_BASE.retry.model_copy(update={"base": timedelta(seconds=4)})
        ),
    ),
    (
        "retry_cap",
        _CONFLICT_BASE.with_options(
            retry=_CONFLICT_BASE.retry.model_copy(update={"cap": timedelta(minutes=30)})
        ),
    ),
    (
        "retry_backoff",
        _CONFLICT_BASE.with_options(
            retry=_CONFLICT_BASE.retry.model_copy(update={"backoff": "fixed"})
        ),
    ),
    (
        "retry_jitter",
        _CONFLICT_BASE.with_options(retry=_CONFLICT_BASE.retry.model_copy(update={"jitter": 0.5})),
    ),
    (
        "max_attempts",
        _CONFLICT_BASE.with_options(
            retry=_CONFLICT_BASE.retry.model_copy(update={"max_attempts": 8})
        ),
    ),
    (
        "retry_kind",
        _CONFLICT_BASE.with_options(
            retry=_CONFLICT_BASE.retry.model_copy(update={"kind": "transient"})
        ),
    ),
)


def _resolve_rows(actors: object) -> tuple[pg_helpers._ActorSeedRow, ...]:
    return pg_helpers._resolve_actor_seed_rows(actors)


async def _actor_config_row(
    conn: asyncpg.Connection, schema: str, actor_name: str
) -> asyncpg.Record:
    row = await conn.fetchrow(
        f'SELECT {pg_helpers._ACTOR_SEED_COLUMN_LIST} FROM "{schema}".actor_config '  # noqa: S608  # Why: validated fixture schema identifier; column list is module-owned; actor name is $1-bound.
        "WHERE actor = $1",
        actor_name,
    )
    assert row is not None
    return row


class _FailIfCalledConn:
    def __getattr__(self, name: str) -> Any:
        raise AssertionError(f"unexpected DB call: {name}")


class _CountingConnProxy:
    """Thin pass-through proxy around a real ``asyncpg.Connection`` counting DB calls."""

    def __init__(self, inner: asyncpg.Connection) -> None:
        self._inner = inner
        self.calls: int = 0
        self.executemany_calls: int = 0

    def reset_counts(self) -> None:
        self.calls = 0
        self.executemany_calls = 0

    async def execute(self, query: str, *args: object, **kwargs: Any) -> str:
        self.calls += 1
        return await self._inner.execute(query, *args, **kwargs)

    async def fetch(self, query: str, *args: object, **kwargs: Any) -> list[asyncpg.Record]:
        self.calls += 1
        return await self._inner.fetch(query, *args, **kwargs)

    async def fetchval(self, query: str, *args: object, **kwargs: Any) -> Any:
        self.calls += 1
        return await self._inner.fetchval(query, *args, **kwargs)

    async def fetchrow(self, query: str, *args: object, **kwargs: Any) -> asyncpg.Record | None:
        self.calls += 1
        return await self._inner.fetchrow(query, *args, **kwargs)

    async def executemany(
        self,
        command: str,
        args: Iterable[Sequence[object]],
        **kwargs: Any,
    ) -> None:
        self.calls += 1
        self.executemany_calls += 1
        await self._inner.executemany(command, args, **kwargs)

    def transaction(self, **kwargs: Any) -> Any:
        return self._inner.transaction(**kwargs)

    def is_in_transaction(self) -> bool:
        return self._inner.is_in_transaction()


def _dsn_for_database(dsn: str, db_name: str) -> str:
    parts = urlsplit(dsn)
    return urlunsplit((parts.scheme, parts.netloc, f"/{db_name}", parts.query, parts.fragment))


async def _setup_trigger_schema(
    conn: asyncpg.Connection,
    schema: str,
    baseline_trigger: str,
) -> None:
    await conn.execute(f'CREATE SCHEMA "{schema}"')
    await conn.execute(f'CREATE TABLE "{schema}".jobs (id int PRIMARY KEY)')
    await conn.execute(
        f'CREATE FUNCTION "{schema}".noop() RETURNS trigger '
        "AS $$ BEGIN RETURN NULL; END; $$ LANGUAGE plpgsql"
    )
    await conn.execute(
        f'CREATE TRIGGER "{baseline_trigger}" AFTER INSERT ON "{schema}".jobs '
        f'FOR EACH ROW EXECUTE FUNCTION "{schema}".noop()'
    )


async def _list_user_triggers(conn: asyncpg.Connection, schema: str) -> list[str]:
    rows = await conn.fetch(
        "SELECT t.tgname FROM pg_trigger t "
        "JOIN pg_class c ON c.oid = t.tgrelid "
        "JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = $1 AND NOT t.tgisinternal "
        "ORDER BY t.tgname",
        schema,
    )
    return [str(r["tgname"]) for r in rows]


async def _actor_config_rows(conn: asyncpg.Connection, schema: str) -> list[tuple[str, str]]:
    rows = await conn.fetch(
        f'SELECT actor, queue FROM "{schema}".actor_config ORDER BY actor'  # noqa: S608  # Why: validated fixture schema identifier; no values interpolated.
    )
    return [(str(row["actor"]), str(row["queue"])) for row in rows]


# ── Pure unit test (input validation & empty fast-path) ─────────────────


async def test_seed_actors_empty_validates_schema_and_makes_zero_db_calls() -> None:
    stub: Any = _FailIfCalledConn()
    with pytest.raises(ValueError, match="invalid schema name"):
        await seed_actors(stub, "bad;name", actors=[])
    await seed_actors(stub, "valid_schema", actors=[])


@pytest.mark.parametrize(
    "helper",
    [seed_actors, reset_schema],
    ids=["seed_actors", "reset_schema"],
)
@pytest.mark.parametrize(
    ("actors", "match"),
    [
        pytest.param("billing", r"actors=.*not a single str", id="bare-str"),
        pytest.param(b"billing", r"actors=.*not a single bytes", id="bare-bytes"),
        pytest.param(
            {"billing_actor": _billing_actor},
            r"actors=.*not a mapping \(dict\)",
            id="mapping",
        ),
        pytest.param([123], r"actors=.*got int: 123", id="int-element"),
        pytest.param([None], r"actors=.*got NoneType: None", id="none-element"),
        pytest.param([b"billing"], r"actors=.*got bytes: b'billing'", id="bytes-element"),
    ],
)
async def test_actor_seeding_helpers_reject_invalid_actor_arguments_before_any_sql(
    helper: Callable[..., Awaitable[None]],
    actors: object,
    match: str,
) -> None:
    conn: Any = _FailIfCalledConn()
    with pytest.raises(TypeError, match=match):
        await helper(conn, "valid_schema", actors=actors)


@pytest.mark.parametrize(
    "helper",
    [seed_actors, reset_schema],
    ids=["seed_actors", "reset_schema"],
)
@pytest.mark.parametrize(
    "actors",
    [
        pytest.param([_billing_actor, _billing_actor.name], id="ref-then-name"),
        pytest.param([_billing_actor.name, _billing_actor], id="name-then-ref"),
    ],
)
async def test_actor_seeding_helpers_reject_a_bare_name_that_differs_from_its_ref_before_any_sql(
    helper: Callable[..., Awaitable[None]],
    actors: list[object],
) -> None:
    conn: Any = _FailIfCalledConn()
    with pytest.raises(ValueError, match=r"billing_actor.*conflicting persisted columns.*queue"):
        await helper(conn, "valid_schema", actors=actors)


@pytest.mark.parametrize(
    ("field", "variant"),
    [pytest.param(field, variant, id=field) for field, variant in _CONFLICTING_FIELD_CASES],
)
@pytest.mark.parametrize("variant_first", [True, False], ids=["variant-first", "base-first"])
@pytest.mark.parametrize(
    "helper",
    [seed_actors, reset_schema],
    ids=["seed_actors", "reset_schema"],
)
async def test_actor_seeding_helpers_reject_duplicate_names_with_any_differing_column_before_any_sql(
    helper: Callable[..., Awaitable[None]],
    variant_first: bool,
    field: str,
    variant: ActorRef[Any, Any],
) -> None:
    actors = [variant, _CONFLICT_BASE] if variant_first else [_CONFLICT_BASE, variant]
    conn: Any = _FailIfCalledConn()
    with pytest.raises(
        ValueError, match=rf"conflict_actor.*conflicting persisted columns.*{field}"
    ):
        await helper(conn, "valid_schema", actors=actors)


def test_identical_actor_refs_collapse_to_one_persisted_row() -> None:
    assert len(_resolve_rows([_rich_actor, _rich_actor])) == 1


def test_code_only_ref_fields_do_not_split_a_persisted_row() -> None:
    """Capacity owner and retry time budget are policy, not actor_config columns."""
    code_owned = _rich_actor.with_options(capacity_owner="code")
    with_time_budget = _rich_actor.with_options(
        retry=_rich_actor.retry.model_copy(update={"time_budget": timedelta(minutes=5)})
    )
    assert len(_resolve_rows([_rich_actor, code_owned, with_time_budget])) == 1


def test_key_reordered_metadata_collapses_to_one_persisted_row() -> None:
    reordered = _rich_actor.with_options(metadata={"nested": {"a": 1, "b": 2}, "tenant": "acme"})
    assert len(_resolve_rows([_rich_actor, reordered])) == 1


def test_json_boolean_metadata_does_not_collapse_with_a_number() -> None:
    """jsonb keeps a boolean distinct from 0 and 1; Python's ``==`` does not."""
    boolean_flag = _CONFLICT_BASE.with_options(metadata={"enabled": True})
    number_flag = _CONFLICT_BASE.with_options(metadata={"enabled": 1})
    with pytest.raises(
        ValueError, match=r"conflict_actor.*conflicting persisted columns.*metadata"
    ):
        _resolve_rows([boolean_flag, number_flag])


def test_jsonb_equal_large_numbers_collapse_to_one_persisted_row() -> None:
    """JSONB compares the encoded decimal, not the float's binary integer value."""
    integer = _CONFLICT_BASE.with_options(metadata={"value": 1_000_000_000_000_000_100})
    decimal = _CONFLICT_BASE.with_options(metadata={"value": float(1_000_000_000_000_000_100)})

    assert len(_resolve_rows([integer, decimal])) == 1


def test_omitted_capacity_and_explicit_null_collapse_to_one_persisted_row() -> None:
    omitted = _rich_actor.with_options(max_concurrent=UNSET)
    explicit_null = _rich_actor.with_options(max_concurrent=None)
    assert len(_resolve_rows([omitted, explicit_null])) == 1


@pytest.mark.parametrize(
    "helper",
    [seed_actors, reset_schema],
    ids=["seed_actors", "reset_schema"],
)
async def test_actor_seeding_helpers_reject_unstorable_metadata_before_any_sql(
    helper: Callable[..., Awaitable[None]],
) -> None:
    """A NUL cannot reach jsonb, and must fail before reset_schema truncates."""
    unstorable = _rich_actor.with_options(metadata={"note": "bad\x00value"})
    conn: Any = _FailIfCalledConn()
    with pytest.raises(ValueError, match="NUL character"):
        await helper(conn, "valid_schema", actors=[unstorable])


# ── Integration tests against real PostgreSQL ───────────────────────────


@pytest.mark.integration
async def test_reset_helpers_o1_round_trip_budget_pg(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Reset helpers execute in O(1) DB round-trips without executemany and produce expected DB state."""
    s = module_pg_schema.schema_name
    proxy = _CountingConnProxy(clean_pg_conn)
    proxy_conn: Any = proxy

    # Seed dirty state via raw connection so setup does not count toward the budget.
    await clean_pg_conn.execute(
        f'INSERT INTO "{s}".jobs '  # noqa: S608  # Why: validated fixture schema identifier.
        "(id, actor, queue, payload, max_attempts, retry_kind, scheduled_at) "
        "VALUES ($1, 'test_actor', 'default', '{}'::jsonb, 3, 'transient', now())",
        new_uuid(),
    )
    await clean_pg_conn.execute(
        f'DELETE FROM "{s}".wf_emit_intent_rotation'  # noqa: S608  # Why: validated fixture schema identifier.
    )

    # 1. truncate_schema: <= 3 round-trips, zero executemany.
    proxy.reset_counts()
    await truncate_schema(proxy_conn, s)
    assert proxy.calls <= 3
    assert proxy.executemany_calls == 0

    assert (
        await clean_pg_conn.fetchval(
            f'SELECT count(*) FROM "{s}".jobs'  # noqa: S608  # Why: validated fixture schema identifier.
        )
        == 0
    )
    assert (
        await clean_pg_conn.fetchval(
            f'SELECT count(*) FROM "{s}".actor_config'  # noqa: S608  # Why: validated fixture schema identifier.
        )
        == 0
    )
    rotation_rows = await clean_pg_conn.fetch(
        f'SELECT id FROM "{s}".wf_emit_intent_rotation'  # noqa: S608  # Why: validated fixture schema identifier.
    )
    assert [r["id"] for r in rotation_rows] == [True]
    assert (
        await clean_pg_conn.fetchval(
            f'SELECT count(*) FROM "{s}".schema_migrations'  # noqa: S608  # Why: validated fixture schema identifier.
        )
        > 0
    )

    # 2. seed_actors (default actors): <= 1 round-trip, zero executemany.
    proxy.reset_counts()
    await seed_actors(proxy_conn, s)
    assert proxy.calls <= 1
    assert proxy.executemany_calls == 0

    seeded_rows = await clean_pg_conn.fetch(
        f'SELECT actor, queue FROM "{s}".actor_config ORDER BY actor'  # noqa: S608  # Why: validated fixture schema identifier.
    )
    assert [(r["actor"], r["queue"]) for r in seeded_rows] == sorted(
        (actor, "default") for actor in DEFAULT_ACTORS
    )

    # 3. seed_actors with empty list: 0 round-trips.
    proxy.reset_counts()
    await seed_actors(proxy_conn, s, actors=[])
    assert proxy.calls == 0
    assert proxy.executemany_calls == 0

    # 4. reset_schema (default actors): <= 4 round-trips, zero executemany.
    await clean_pg_conn.execute(
        f'INSERT INTO "{s}".jobs '  # noqa: S608  # Why: validated fixture schema identifier.
        "(id, actor, queue, payload, max_attempts, retry_kind, scheduled_at) "
        "VALUES ($1, 'test_actor', 'default', '{}'::jsonb, 3, 'transient', now())",
        new_uuid(),
    )
    await clean_pg_conn.execute(
        f'DELETE FROM "{s}".wf_emit_intent_rotation'  # noqa: S608  # Why: validated fixture schema identifier.
    )

    proxy.reset_counts()
    await reset_schema(proxy_conn, s)
    assert proxy.calls <= 4
    assert proxy.executemany_calls == 0

    assert (
        await clean_pg_conn.fetchval(
            f'SELECT count(*) FROM "{s}".jobs'  # noqa: S608  # Why: validated fixture schema identifier.
        )
        == 0
    )
    rotation_after = await clean_pg_conn.fetch(
        f'SELECT id FROM "{s}".wf_emit_intent_rotation'  # noqa: S608  # Why: validated fixture schema identifier.
    )
    assert [r["id"] for r in rotation_after] == [True]
    actors_after = await clean_pg_conn.fetch(
        f'SELECT actor, queue FROM "{s}".actor_config ORDER BY actor'  # noqa: S608  # Why: validated fixture schema identifier.
    )
    assert [(r["actor"], r["queue"]) for r in actors_after] == sorted(
        (actor, "default") for actor in DEFAULT_ACTORS
    )


@pytest.mark.integration
async def test_reset_schema_removes_batch_rows_pg(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A reset removes managed batch state before the next test runs."""
    schema = module_pg_schema.schema_name
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".batches (id, queue) VALUES ($1, $2)',  # noqa: S608  # Why: validated fixture schema identifier; values are bound.
        new_uuid(),
        "default",
    )

    await reset_schema(clean_pg_conn, schema)

    assert (
        await clean_pg_conn.fetchval(
            f'SELECT count(*) FROM "{schema}".batches'  # noqa: S608  # Why: validated fixture schema identifier.
        )
        == 0
    )


@pytest.mark.integration
async def test_reset_schema_full_and_inside_transaction_pg(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Full-schema truncate + re-seed succeeds cleanly inside an open transaction."""
    s = module_pg_schema.schema_name
    await clean_pg_conn.execute(
        f'INSERT INTO "{s}".jobs '  # noqa: S608  # Why: validated fixture schema identifier.
        "(id, actor, queue, payload, max_attempts, retry_kind, scheduled_at) "
        "VALUES ($1, 'test_actor', 'default', '{}'::jsonb, 3, 'transient', now())",
        new_uuid(),
    )
    await clean_pg_conn.execute(
        f'DELETE FROM "{s}".wf_emit_intent_rotation'  # noqa: S608  # Why: validated fixture schema identifier.
    )
    await clean_pg_conn.execute(
        f"INSERT INTO \"{s}\".actor_config (actor, queue) VALUES ('stale_actor', 'custom_q')"  # noqa: S608  # Why: validated fixture schema identifier.
    )

    async with clean_pg_conn.transaction():
        await reset_schema(clean_pg_conn, s)

    assert (
        await clean_pg_conn.fetchval(
            f'SELECT count(*) FROM "{s}".jobs'  # noqa: S608  # Why: validated fixture schema identifier.
        )
        == 0
    )
    rotation_rows = await clean_pg_conn.fetch(
        f'SELECT id FROM "{s}".wf_emit_intent_rotation'  # noqa: S608  # Why: validated fixture schema identifier.
    )
    assert [r["id"] for r in rotation_rows] == [True]
    actor_rows = await clean_pg_conn.fetch(
        f'SELECT actor, queue FROM "{s}".actor_config ORDER BY actor'  # noqa: S608  # Why: validated fixture schema identifier.
    )
    assert [(r["actor"], r["queue"]) for r in actor_rows] == sorted(
        (actor, "default") for actor in DEFAULT_ACTORS
    )
    assert (
        await clean_pg_conn.fetchval(
            f'SELECT count(*) FROM "{s}".schema_migrations'  # noqa: S608  # Why: validated fixture schema identifier.
        )
        > 0
    )


@pytest.mark.integration
async def test_truncate_schema_partial_empty_and_missing_schemas_pg(
    clean_pg_conn: asyncpg.Connection,
) -> None:
    """Partial schemas truncate outside a tx, surface UndefinedTableError inside a tx,
    empty schemas raise UndefinedTableError, and nonexistent schemas raise InvalidSchemaNameError.
    """
    scratch = f"tq_partial_{new_base62()}".lower()
    empty_schema = f"tq_empty_{new_base62()}".lower()
    missing = f"tq_missing_{new_base62()}".lower()
    await clean_pg_conn.execute(f'CREATE SCHEMA "{scratch}"')
    await clean_pg_conn.execute(f'CREATE SCHEMA "{empty_schema}"')
    try:
        # Pre-42_01 subset of tables (no wf_emit_intent_rotation).
        await clean_pg_conn.execute(f'CREATE TABLE "{scratch}".jobs (id int PRIMARY KEY)')
        await clean_pg_conn.execute(
            f'CREATE TABLE "{scratch}".actor_config (actor text PRIMARY KEY, queue text NOT NULL)'
        )
        await clean_pg_conn.execute(
            f'INSERT INTO "{scratch}".jobs (id) VALUES (1)'  # noqa: S608  # Why: test-local scratch schema identifier.
        )
        await clean_pg_conn.execute(
            f"INSERT INTO \"{scratch}\".actor_config (actor, queue) VALUES ('a', 'default')"  # noqa: S608  # Why: test-local scratch schema identifier.
        )

        # Outside a transaction: truncates existing tables and rotation restore is a zero-error no-op.
        await truncate_schema(clean_pg_conn, scratch)
        assert (
            await clean_pg_conn.fetchval(
                f'SELECT count(*) FROM "{scratch}".jobs'  # noqa: S608  # Why: test-local scratch schema identifier.
            )
            == 0
        )
        assert (
            await clean_pg_conn.fetchval(
                f'SELECT count(*) FROM "{scratch}".actor_config'  # noqa: S608  # Why: test-local scratch schema identifier.
            )
            == 0
        )

        # Inside a transaction: must surface UndefinedTableError directly rather than issuing
        # a fallback query on the aborted transaction (which would raise InFailedSQLTransactionError).
        with pytest.raises(UndefinedTableError) as exc_info:
            async with clean_pg_conn.transaction():
                await truncate_schema(clean_pg_conn, scratch)
        assert not isinstance(exc_info.value, InFailedSQLTransactionError)

        # An existing schema with none of the known tables must raise UndefinedTableError.
        with pytest.raises(UndefinedTableError):
            await truncate_schema(clean_pg_conn, empty_schema)

        # A nonexistent schema must fail loudly with InvalidSchemaNameError.
        with pytest.raises(InvalidSchemaNameError):
            await truncate_schema(clean_pg_conn, missing)
    finally:
        await clean_pg_conn.execute(f'DROP SCHEMA IF EXISTS "{scratch}" CASCADE')
        await clean_pg_conn.execute(f'DROP SCHEMA IF EXISTS "{empty_schema}" CASCADE')


@pytest.mark.integration
async def test_seed_actors_duplicates_and_conflict_preservation_pg(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Duplicate input names deduplicate cleanly and existing custom rows survive."""
    s = module_pg_schema.schema_name
    await truncate_schema(clean_pg_conn, s)

    await clean_pg_conn.execute(
        f'INSERT INTO "{s}".actor_config ('  # noqa: S608  # Why: validated fixture schema identifier; all values are literals.
        "actor, queue, max_concurrent, max_pending, result_ttl, metadata, "
        "retry_base, retry_cap, retry_backoff, retry_jitter, max_attempts, retry_kind"
        ") VALUES ('keep_me', 'custom_q', 2, 5, 30.0, '{\"kept\": true}'::jsonb, "
        "interval '2 seconds', interval '2 minutes', 'fixed', 0.5, 9, 'indefinite')"
    )

    await seed_actors(clean_pg_conn, s, actors=["dup", "dup", _KEEP_ME_REF, "other"])

    rows = await clean_pg_conn.fetch(
        f'SELECT actor, queue FROM "{s}".actor_config ORDER BY actor'  # noqa: S608  # Why: validated fixture schema identifier.
    )
    assert [(r["actor"], r["queue"]) for r in rows] == [
        ("dup", "default"),
        ("keep_me", "custom_q"),
        ("other", "default"),
    ]

    preserved = await _actor_config_row(clean_pg_conn, s, "keep_me")
    assert preserved["max_concurrent"] == 2
    assert preserved["max_pending"] == 5
    assert preserved["result_ttl"] == 30.0
    assert loads(preserved["metadata"]) == {"kept": True}
    assert preserved["retry_base"] == timedelta(seconds=2)
    assert preserved["retry_cap"] == timedelta(minutes=2)
    assert preserved["retry_backoff"] == "fixed"
    assert preserved["retry_jitter"] == 0.5
    assert preserved["max_attempts"] == 9
    assert preserved["retry_kind"] == "indefinite"


@pytest.mark.integration
@pytest.mark.parametrize(
    "helper",
    [seed_actors, reset_schema],
    ids=["seed_actors", "reset_schema"],
)
async def test_actor_seeding_helpers_persist_every_declared_actor_ref_column_pg(
    helper: Callable[..., Awaitable[None]],
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Both seeding entry points persist every declared ActorRef column."""
    schema = module_pg_schema.schema_name
    await truncate_schema(clean_pg_conn, schema)

    await helper(clean_pg_conn, schema, actors=[_rich_actor])

    row = await _actor_config_row(clean_pg_conn, schema, _rich_actor.name)
    (expected,) = pg_helpers._resolve_actor_seed_rows([_rich_actor])
    assert pg_helpers._ActorSeedRow.from_record(row) == expected
    assert row["queue"] == "rich_q"
    assert row["max_concurrent"] == 4
    assert row["max_pending"] == 9
    assert row["result_ttl"] == 900.0
    assert loads(row["metadata"]) == {"tenant": "acme", "nested": {"a": 1, "b": 2}}
    # The retry curve is seed-only: sync_actor_config never compares or
    # rewrites these four columns, so nothing else exercises them.
    assert row["retry_base"] == timedelta(seconds=3)
    assert row["retry_cap"] == timedelta(minutes=20)
    assert row["retry_backoff"] == "linear"
    assert row["retry_jitter"] == 0.35
    assert row["max_attempts"] == 7
    assert row["retry_kind"] == "indefinite"
    assert row["default_priority"] == 6
    assert row["actor_tags"] == ["tenant:acme", "team:platform"], (
        "a seeded ActorRef persists its declared tags in declaration order"
    )


@pytest.mark.integration
async def test_seed_actors_persists_zero_priority_and_empty_tags_pg(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Falsey declarations persist as values, distinct from a bare name's NULLs."""
    schema = module_pg_schema.schema_name
    declared = _rich_actor.with_options(name="empty_defaults_actor", priority=0, tags=())
    await truncate_schema(clean_pg_conn, schema)

    await seed_actors(clean_pg_conn, schema, actors=[declared])

    row = await _actor_config_row(clean_pg_conn, schema, declared.name)
    assert row["default_priority"] == 0
    assert row["actor_tags"] == []


@pytest.mark.integration
async def test_seed_actors_persists_the_legacy_row_for_a_bare_name_pg(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A bare name keeps the minimal default-queue row existing suites expect."""
    schema = module_pg_schema.schema_name
    await truncate_schema(clean_pg_conn, schema)

    await seed_actors(clean_pg_conn, schema, actors=["plain_actor"])

    row = await _actor_config_row(clean_pg_conn, schema, "plain_actor")
    assert row["queue"] == "default"
    assert row["max_concurrent"] is None
    assert row["max_pending"] is None
    assert row["result_ttl"] is None
    assert loads(row["metadata"]) == {}
    assert row["retry_base"] is None
    assert row["retry_cap"] is None
    assert row["retry_backoff"] is None
    assert row["retry_jitter"] is None
    assert row["max_attempts"] == 3
    assert row["retry_kind"] == "transient"
    assert row["default_priority"] is None, "a bare name declares no defaults"
    assert row["actor_tags"] is None, "a bare name declares no tags"


@pytest.mark.integration
async def test_seeded_actor_ref_needs_no_overrides_on_a_real_worker_boot_pg(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
    structlog_capture: list[dict[str, Any]],
) -> None:
    """A real sync against the seeded row reports no override and no drift."""
    schema = module_pg_schema.schema_name
    await truncate_schema(clean_pg_conn, schema)
    await seed_actors(clean_pg_conn, schema, actors=[_rich_actor])

    # Exactly what worker._bootstrap syncs: the registered ref's own carrier.
    # A metadata mismatch would raise ActorConfigDriftList here, so surviving
    # the call is the zero-drift assertion. The boot-time resolved-capacity
    # divergence line in worker/run.py is a separate surface and is not
    # emitted by this sync.
    await sync_actor_config(
        clean_pg_conn,
        [actor_config_from_ref(_rich_actor)],
        schema=schema,
    )

    override_events = [
        event
        for event in structlog_capture
        if event["event"]
        in {
            "actor-config-capacity-override",
            "actor-config-queue-override",
            "actor-config-retry-contract-change",
            "actor-config-defaults-change",
        }
    ]
    assert override_events == [], (
        "a seeded row must agree with the worker's own registration, or boot "
        f"reports an operator override: {override_events}"
    )

    row = await _actor_config_row(clean_pg_conn, schema, _rich_actor.name)
    assert row["max_concurrent"] == 4, "the boot sync must not clear a seeded capacity"
    assert row["max_pending"] == 9
    assert row["result_ttl"] == 900.0
    assert loads(row["metadata"]) == {"tenant": "acme", "nested": {"a": 1, "b": 2}}
    assert row["default_priority"] == 6, "the boot must not rewrite a seeded default"
    assert row["actor_tags"] == ["tenant:acme", "team:platform"]


@pytest.mark.integration
async def test_seeded_actor_ref_boot_compares_metadata_as_jsonb_pg(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """JSON normalization alone must not look like metadata drift on boot."""
    schema = module_pg_schema.schema_name
    declared = _rich_actor.with_options(metadata={"tags": ("critical", "billing")})
    await truncate_schema(clean_pg_conn, schema)
    await seed_actors(clean_pg_conn, schema, actors=[declared])

    await sync_actor_config(
        clean_pg_conn,
        [actor_config_from_ref(declared)],
        schema=schema,
    )

    row = await _actor_config_row(clean_pg_conn, schema, declared.name)
    assert loads(row["metadata"]) == {"tags": ["critical", "billing"]}


@pytest.mark.integration
async def test_seed_actors_seeds_actor_ref_queues_alongside_default_named_actors(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    await truncate_schema(clean_pg_conn, schema)
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".actor_config (actor, queue) VALUES ($1, $2)',  # noqa: S608  # Why: validated fixture schema identifier.
        "keep_me",
        "custom_q",
    )

    await seed_actors(
        clean_pg_conn,
        schema,
        actors=["plain_actor", _billing_actor, _billing_actor, "keep_me"],
    )

    assert await _actor_config_rows(clean_pg_conn, schema) == [
        ("billing_actor", "billing"),
        ("keep_me", "custom_q"),
        ("plain_actor", "default"),
    ]


@pytest.mark.integration
async def test_reset_schema_seeds_actor_ref_queues_after_truncating(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    await create_pending_job(clean_pg_conn, schema)
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".actor_config (actor, queue) VALUES ($1, $2)',  # noqa: S608  # Why: validated fixture schema identifier.
        "stale_actor",
        "custom_q",
    )

    await reset_schema(clean_pg_conn, schema, actors=[_billing_actor, "plain_actor"])

    jobs_remaining = await clean_pg_conn.fetchval(
        f'SELECT count(*) FROM "{schema}".jobs'  # noqa: S608  # Why: validated fixture schema identifier.
    )
    assert jobs_remaining == 0
    assert await _actor_config_rows(clean_pg_conn, schema) == [
        ("billing_actor", "billing"),
        ("plain_actor", "default"),
    ]


@pytest.mark.integration
async def test_reset_schema_with_no_actors_truncates_and_seeds_nothing(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    await seed_actors(clean_pg_conn, schema, actors=["stale_actor"])
    await create_pending_job(clean_pg_conn, schema)

    await reset_schema(clean_pg_conn, schema, actors=[])

    jobs_remaining = await clean_pg_conn.fetchval(
        f'SELECT count(*) FROM "{schema}".jobs'  # noqa: S608  # Why: validated fixture schema identifier.
    )
    assert jobs_remaining == 0
    assert await _actor_config_rows(clean_pg_conn, schema) == []


@pytest.mark.integration
async def test_reset_triggers_isolates_same_schema_across_databases_pg(
    clean_pg_conn: asyncpg.Connection,
    pg_dsn: str,
) -> None:
    """Two databases sharing an identical schema name keep independent trigger baselines."""
    shared_schema = f"tq_xiso_{new_base62()}".lower()
    scratch_db = f"tq_xiso_db_{new_base62()}".lower()
    scratch_conn: asyncpg.Connection | None = None

    await clean_pg_conn.execute(f'CREATE DATABASE "{scratch_db}"')
    try:
        scratch_conn = await asyncpg.connect(_dsn_for_database(pg_dsn, scratch_db))

        await _setup_trigger_schema(clean_pg_conn, shared_schema, "mig_db_a")
        await _setup_trigger_schema(scratch_conn, shared_schema, "mig_db_b")

        # Initial resets snapshot distinct baselines under the identical schema name.
        await truncate_schema(clean_pg_conn, shared_schema)
        await truncate_schema(scratch_conn, shared_schema)

        assert await _list_user_triggers(clean_pg_conn, shared_schema) == ["mig_db_a"]
        assert await _list_user_triggers(scratch_conn, shared_schema) == ["mig_db_b"]

        # Add a test-only trigger in each database, then reset both.
        await clean_pg_conn.execute(
            f'CREATE TRIGGER "test_extra_a" AFTER INSERT ON "{shared_schema}".jobs '
            f'FOR EACH ROW EXECUTE FUNCTION "{shared_schema}".noop()'
        )
        await scratch_conn.execute(
            f'CREATE TRIGGER "test_extra_b" AFTER INSERT ON "{shared_schema}".jobs '
            f'FOR EACH ROW EXECUTE FUNCTION "{shared_schema}".noop()'
        )

        await truncate_schema(clean_pg_conn, shared_schema)
        await truncate_schema(scratch_conn, shared_schema)

        # Each database preserves its own baseline trigger while dropping its test-added trigger.
        assert await _list_user_triggers(clean_pg_conn, shared_schema) == ["mig_db_a"]
        assert await _list_user_triggers(scratch_conn, shared_schema) == ["mig_db_b"]
    finally:
        if scratch_conn is not None:
            await scratch_conn.close()
        await clean_pg_conn.execute(f'DROP SCHEMA IF EXISTS "{shared_schema}" CASCADE')
        await clean_pg_conn.execute(f'DROP DATABASE IF EXISTS "{scratch_db}" WITH (FORCE)')


@pytest.mark.integration
async def test_reset_triggers_recreated_schema_same_name_pg(
    clean_pg_conn: asyncpg.Connection,
) -> None:
    """Dropping and recreating a schema with the same name takes a fresh trigger baseline."""
    scratch = f"tq_trg_oid_{new_base62()}".lower()
    try:
        await _setup_trigger_schema(clean_pg_conn, scratch, "mig_a")

        # First reset snapshots mig_a for the first schema OID.
        await truncate_schema(clean_pg_conn, scratch)

        # Drop and recreate under the exact same schema name with a different migrated trigger.
        await clean_pg_conn.execute(f'DROP SCHEMA "{scratch}" CASCADE')
        await _setup_trigger_schema(clean_pg_conn, scratch, "mig_b")

        # New schema OID must snapshot mig_b rather than dropping it against the old OID's baseline.
        await truncate_schema(clean_pg_conn, scratch)
        assert await _list_user_triggers(clean_pg_conn, scratch) == ["mig_b"]

        # A trigger added after the new baseline is still dropped on the next reset.
        await clean_pg_conn.execute(
            f'CREATE TRIGGER "added_later" AFTER INSERT ON "{scratch}".jobs '
            f'FOR EACH ROW EXECUTE FUNCTION "{scratch}".noop()'
        )
        await truncate_schema(clean_pg_conn, scratch)
        assert await _list_user_triggers(clean_pg_conn, scratch) == ["mig_b"]
    finally:
        await clean_pg_conn.execute(f'DROP SCHEMA IF EXISTS "{scratch}" CASCADE')


async def test_reset_triggers_isolates_concurrent_servers_with_identical_names_and_oids() -> None:
    """Two concurrent servers sharing (db_name, schema, db_oid, schema_oid) keep distinct
    trigger baselines and never adopt leaked triggers from interleaving resets."""
    from datetime import UTC, datetime

    from taskq.testing.pg import (
        _reset_triggers,  # pyright: ignore[reportPrivateUsage]  # Why: unit pin for concurrent server_start isolation in the trigger cache.
    )

    class _FakeServerConn:
        def __init__(self, server_start: datetime, triggers: set[tuple[str, str]]) -> None:
            self.server_start = server_start
            self.triggers = set(triggers)
            self.dropped: list[str] = []

        async def fetch(self, _query: str, *_args: object, **_kwargs: Any) -> list[dict[str, Any]]:
            if not self.triggers:
                return [
                    {
                        "db_name": "taskq",
                        "db_oid": 16384,
                        "schema_oid": 2200,
                        "server_start": self.server_start,
                        "table_name": None,
                        "trigger_name": None,
                    }
                ]
            return [
                {
                    "db_name": "taskq",
                    "db_oid": 16384,
                    "schema_oid": 2200,
                    "server_start": self.server_start,
                    "table_name": tbl,
                    "trigger_name": trg,
                }
                for tbl, trg in sorted(self.triggers)
            ]

        async def execute(self, query: str, *_args: object, **_kwargs: Any) -> str:
            self.dropped.append(query)
            return "DROP TRIGGER"

    schema = f"tq_conc_{new_base62()}".lower()
    server_a = _FakeServerConn(datetime(2026, 11, 27, 1, 0, tzinfo=UTC), {("jobs", "mig_a")})
    server_b = _FakeServerConn(datetime(2026, 11, 27, 2, 0, tzinfo=UTC), {("jobs", "mig_b")})

    # Snapshot both concurrent servers under identical (db_name, schema, oids).
    await _reset_triggers(server_a, schema)
    await _reset_triggers(server_b, schema)

    # Test adds an extra trigger on server A; server B resets in between.
    server_a.triggers.add(("jobs", "leaked_a"))
    await _reset_triggers(server_b, schema)
    await _reset_triggers(server_a, schema)

    assert server_b.dropped == []
    assert server_a.dropped == [f'DROP TRIGGER "leaked_a" ON "{schema}"."jobs"']


@pytest.mark.integration
async def test_drop_schema_bounded_reports_a_leaked_lock_instead_of_parking_teardown(
    pg_dsn: str,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A schema whose lock another connection still holds must fail the drop promptly.

    This is the teardown self-deadlock in miniature: a connection left holding
    an ``AccessShareLock`` on the schema's tables makes ``DROP SCHEMA ...
    CASCADE`` wait for it, so an unbounded teardown drop parks the worker until
    ``pytest-timeout``'s 300s SIGALRM corrupts its unwinding. The bounded drop
    surfaces the leaked lock instead, and the schema survives, so the failure
    is not mistaken for a completed cleanup.
    """
    # The production budget is 30s; shrink it so the test proves the bound is
    # honoured without waiting on it.
    monkeypatch.setattr(pg_helpers, "SCHEMA_DROP_TIMEOUT_SECS", 0.5)
    schema = f"tq_dropbounded_{new_base62()}".lower()
    await clean_pg_conn.execute(f'CREATE SCHEMA "{schema}"')
    await clean_pg_conn.execute(f'CREATE TABLE "{schema}".jobs (id int PRIMARY KEY)')

    holder = await asyncpg.connect(pg_dsn)
    try:
        async with holder.transaction():
            await holder.fetch(
                f'SELECT * FROM "{schema}".jobs'  # noqa: S608  # Why: validated generated schema identifier; no values interpolated.
            )
            started = time.monotonic()
            with pytest.raises(TimeoutError):
                await drop_schema_bounded(pg_dsn, schema)
            elapsed = time.monotonic() - started
        # The command bound, not an outer deadline: a drop that waited on the
        # lock instead would still be parked here.
        assert elapsed < 10.0, f"bounded drop parked for {elapsed:.1f}s on a held lock"
    finally:
        await holder.close()

    surviving = await clean_pg_conn.fetchval(
        "SELECT nspname FROM pg_namespace WHERE nspname = $1", schema
    )
    assert surviving == schema, "a failed drop must leave the schema in place"

    await drop_schema_bounded(pg_dsn, schema)
    gone = await clean_pg_conn.fetchval(
        "SELECT nspname FROM pg_namespace WHERE nspname = $1", schema
    )
    assert gone is None
