# ruff: noqa: S608
"""Integration tests for PostgresBackend schedule CRUD methods.

Covers ``create_schedule``, ``list_schedules``, ``get_schedule_by_name``,
``update_schedule``, ``delete_schedule``, and ``delete_schedule_by_name`` at
the backend level against real PG, plus the plan pins proving the by-name pair
drives the ``(actor, name)`` unique index.
"""

import json
from datetime import UTC, datetime, timedelta
from typing import Any

import asyncpg
import pytest
from asyncpg.exceptions import UniqueViolationError

from taskq._ids import new_uuid
from taskq.backend._protocol import ScheduleCreateArgs, ScheduleUpdateArgs
from taskq.backend._schedules import ScheduleSql
from taskq.testing.fixtures import JobsApp

pytestmark = pytest.mark.integration


# ── Helpers ────────────────────────────────────────────────────────────────


async def _fetch_schedule_raw(
    conn: asyncpg.Connection, schema: str, schedule_id: str
) -> asyncpg.Record | None:
    """Return the raw asyncpg Record for a cron_schedules row, or None."""
    return await conn.fetchrow(
        f'SELECT * FROM "{schema}".cron_schedules WHERE id = $1',
        schedule_id,
    )


# ── create_schedule ────────────────────────────────────────────────────────


class TestCreateSchedule:
    """``create_schedule`` inserts a row and returns a ScheduleRecord."""

    async def test_create_schedule_inserts_row(
        self, clean_jobs_app: JobsApp, clean_pg_conn: asyncpg.Connection
    ) -> None:
        backend = clean_jobs_app.backend
        schema = clean_jobs_app.deps.settings.schema_name

        fire_at = datetime.now(UTC) + timedelta(minutes=5)
        args = ScheduleCreateArgs(
            actor="actor_a",
            cron_expr="0 0 * * *",
            timezone="UTC",
            next_fire_at=fire_at,
        )
        record = await backend.create_schedule(args)

        # Verify the returned record
        assert record.actor == "actor_a"
        assert record.cron_expr == "0 0 * * *"
        assert record.timezone == "UTC"
        assert record.enabled is True
        assert record.consecutive_failures == 0
        assert record.overlap == "allow"

        # Verify the row exists in PG
        row = await _fetch_schedule_raw(clean_pg_conn, schema, record.id)
        assert row is not None
        assert row["actor"] == "actor_a"
        assert row["overlap_policy"] == "allow"
        assert row["cron_expr"] == "0 0 * * *"
        assert row["enabled"] is True

    async def test_create_schedule_with_disabled_and_payload_factory(
        self, clean_jobs_app: JobsApp, clean_pg_conn: asyncpg.Connection
    ) -> None:
        backend = clean_jobs_app.backend
        schema = clean_jobs_app.deps.settings.schema_name

        fire_at = datetime.now(UTC) + timedelta(minutes=5)
        args = ScheduleCreateArgs(
            actor="actor_b",
            cron_expr="*/15 * * * *",
            timezone="America/New_York",
            next_fire_at=fire_at,
            enabled=False,
            payload_factory="my.module:factory_func",
            dst_strategy="firstof",
            overlap="skip",
            metadata={"owner": "test"},
        )
        record = await backend.create_schedule(args)

        assert record.enabled is False
        assert record.payload_factory == "my.module:factory_func"
        assert record.dst_strategy == "firstof"
        assert record.overlap == "skip"
        assert record.metadata == {"owner": "test"}

        row = await _fetch_schedule_raw(clean_pg_conn, schema, record.id)
        assert row is not None
        assert row["enabled"] is False
        assert row["payload_factory"] == "my.module:factory_func"
        assert row["overlap_policy"] == "skip"


# ── list_schedules ─────────────────────────────────────────────────────────


class TestListSchedules:
    """``list_schedules`` returns schedules with optional filters."""

    async def test_list_all_schedules(self, clean_jobs_app: JobsApp) -> None:
        backend = clean_jobs_app.backend
        fire_at = datetime.now(UTC) + timedelta(minutes=5)

        await backend.create_schedule(
            ScheduleCreateArgs(
                actor="actor_a",
                cron_expr="0 0 * * *",
                timezone="UTC",
                next_fire_at=fire_at,
                enabled=True,
            )
        )
        await backend.create_schedule(
            ScheduleCreateArgs(
                actor="actor_b",
                cron_expr="0 12 * * *",
                timezone="UTC",
                next_fire_at=fire_at,
                enabled=True,
            )
        )
        await backend.create_schedule(
            ScheduleCreateArgs(
                actor="actor_c",
                cron_expr="*/5 * * * *",
                timezone="UTC",
                next_fire_at=fire_at,
                enabled=False,
            )
        )

        all_schedules = await backend.list_schedules()
        assert len(all_schedules) == 3

    async def test_list_schedules_filter_enabled(self, clean_jobs_app: JobsApp) -> None:
        backend = clean_jobs_app.backend
        fire_at = datetime.now(UTC) + timedelta(minutes=5)

        await backend.create_schedule(
            ScheduleCreateArgs(
                actor="actor_a",
                cron_expr="0 0 * * *",
                timezone="UTC",
                next_fire_at=fire_at,
                enabled=True,
            )
        )
        await backend.create_schedule(
            ScheduleCreateArgs(
                actor="actor_b",
                cron_expr="0 12 * * *",
                timezone="UTC",
                next_fire_at=fire_at,
                enabled=True,
            )
        )
        await backend.create_schedule(
            ScheduleCreateArgs(
                actor="actor_c",
                cron_expr="*/5 * * * *",
                timezone="UTC",
                next_fire_at=fire_at,
                enabled=False,
            )
        )

        enabled = await backend.list_schedules(enabled=True)
        assert len(enabled) == 2
        assert all(s.enabled for s in enabled)

        disabled = await backend.list_schedules(enabled=False)
        assert len(disabled) == 1
        assert all(not s.enabled for s in disabled)

    async def test_list_schedules_filter_actor(self, clean_jobs_app: JobsApp) -> None:
        backend = clean_jobs_app.backend
        fire_at = datetime.now(UTC) + timedelta(minutes=5)

        await backend.create_schedule(
            ScheduleCreateArgs(
                actor="actor_a",
                cron_expr="0 0 * * *",
                timezone="UTC",
                next_fire_at=fire_at,
            )
        )
        await backend.create_schedule(
            ScheduleCreateArgs(
                actor="actor_b",
                cron_expr="0 12 * * *",
                timezone="UTC",
                next_fire_at=fire_at,
            )
        )

        actor_a_schedules = await backend.list_schedules(actor="actor_a")
        assert len(actor_a_schedules) == 1
        assert actor_a_schedules[0].actor == "actor_a"

    async def test_list_schedules_filter_actor_and_enabled(self, clean_jobs_app: JobsApp) -> None:
        backend = clean_jobs_app.backend
        fire_at = datetime.now(UTC) + timedelta(minutes=5)

        await backend.create_schedule(
            ScheduleCreateArgs(
                actor="actor_a",
                cron_expr="0 0 * * *",
                timezone="UTC",
                next_fire_at=fire_at,
                enabled=True,
            )
        )
        # actor_b: enabled=True, actor_c: enabled=False - crossed filter
        await backend.create_schedule(
            ScheduleCreateArgs(
                actor="actor_b",
                cron_expr="0 12 * * *",
                timezone="UTC",
                next_fire_at=fire_at,
                enabled=True,
            )
        )
        await backend.create_schedule(
            ScheduleCreateArgs(
                actor="actor_c",
                cron_expr="*/5 * * * *",
                timezone="UTC",
                next_fire_at=fire_at,
                enabled=False,
            )
        )

        # actor_b + enabled=True → 1 match
        result = await backend.list_schedules(actor="actor_b", enabled=True)
        assert len(result) == 1
        assert result[0].actor == "actor_b"
        assert result[0].enabled is True

        # actor_c + enabled=True → 0 matches (it's disabled)
        result = await backend.list_schedules(actor="actor_c", enabled=True)
        assert len(result) == 0


# ── update_schedule ────────────────────────────────────────────────────────


class TestUpdateSchedule:
    """``update_schedule`` modifies a schedule row and returns the updated record."""

    async def test_update_cron_expr_and_next_fire_at(
        self, clean_jobs_app: JobsApp, clean_pg_conn: asyncpg.Connection
    ) -> None:
        backend = clean_jobs_app.backend
        schema = clean_jobs_app.deps.settings.schema_name
        fire_at = datetime.now(UTC) + timedelta(minutes=5)

        record = await backend.create_schedule(
            ScheduleCreateArgs(
                actor="actor_a",
                cron_expr="0 0 * * *",
                timezone="UTC",
                next_fire_at=fire_at,
            )
        )

        new_fire = datetime.now(UTC) + timedelta(hours=2)
        update_args = ScheduleUpdateArgs(
            cron_expr="0 6 * * *",
            next_fire_at=new_fire,
        )
        updated = await backend.update_schedule(record.id, update_args)
        assert updated.cron_expr == "0 6 * * *"
        assert updated.next_fire_at == new_fire

        row = await _fetch_schedule_raw(clean_pg_conn, schema, record.id)
        assert row is not None
        assert row["cron_expr"] == "0 6 * * *"

    async def test_update_enabled_resets_consecutive_failures(
        self, clean_jobs_app: JobsApp, clean_pg_conn: asyncpg.Connection
    ) -> None:
        backend = clean_jobs_app.backend
        schema = clean_jobs_app.deps.settings.schema_name
        fire_at = datetime.now(UTC) + timedelta(minutes=5)

        # Create disabled schedule first
        record = await backend.create_schedule(
            ScheduleCreateArgs(
                actor="actor_a",
                cron_expr="0 0 * * *",
                timezone="UTC",
                next_fire_at=fire_at,
                enabled=False,
            )
        )

        # Manually set consecutive_failures and last_fire_error via raw SQL
        await clean_pg_conn.execute(
            f'UPDATE "{schema}".cron_schedules '
            "SET consecutive_failures = 5, last_fire_error = 'some error' "
            "WHERE id = $1",
            record.id,
        )

        # Now enable - should reset failures
        updated = await backend.update_schedule(record.id, ScheduleUpdateArgs(enabled=True))
        assert updated.enabled is True
        assert updated.consecutive_failures == 0
        assert updated.last_fire_error is None

        row = await _fetch_schedule_raw(clean_pg_conn, schema, record.id)
        assert row is not None
        assert row["enabled"] is True
        assert row["consecutive_failures"] == 0
        assert row["last_fire_error"] is None

    async def test_update_payload_factory(self, clean_jobs_app: JobsApp) -> None:
        backend = clean_jobs_app.backend
        fire_at = datetime.now(UTC) + timedelta(minutes=5)

        record = await backend.create_schedule(
            ScheduleCreateArgs(
                actor="actor_a",
                cron_expr="0 0 * * *",
                timezone="UTC",
                next_fire_at=fire_at,
            )
        )
        assert record.payload_factory is None

        updated = await backend.update_schedule(
            record.id,
            ScheduleUpdateArgs(payload_factory="my.module:new_factory"),
        )
        assert updated.payload_factory == "my.module:new_factory"

    async def test_update_metadata(self, clean_jobs_app: JobsApp) -> None:
        backend = clean_jobs_app.backend
        fire_at = datetime.now(UTC) + timedelta(minutes=5)

        record = await backend.create_schedule(
            ScheduleCreateArgs(
                actor="actor_a",
                cron_expr="0 0 * * *",
                timezone="UTC",
                next_fire_at=fire_at,
                metadata={"original": True},
            )
        )

        updated = await backend.update_schedule(
            record.id,
            ScheduleUpdateArgs(metadata={"updated": True, "version": 2}),
        )
        assert updated.metadata == {"updated": True, "version": 2}

    async def test_update_no_fields_returns_current_row(self, clean_jobs_app: JobsApp) -> None:
        backend = clean_jobs_app.backend
        fire_at = datetime.now(UTC) + timedelta(minutes=5)

        record = await backend.create_schedule(
            ScheduleCreateArgs(
                actor="actor_a",
                cron_expr="0 0 * * *",
                timezone="UTC",
                next_fire_at=fire_at,
            )
        )

        # Empty update - should return current row unchanged
        updated = await backend.update_schedule(record.id, ScheduleUpdateArgs())
        assert updated.id == record.id
        assert updated.actor == record.actor
        assert updated.cron_expr == record.cron_expr

    async def test_update_overlap_policy_without_recomputing_next_fire_at(
        self, clean_jobs_app: JobsApp, clean_pg_conn: asyncpg.Connection
    ) -> None:
        backend = clean_jobs_app.backend
        schema = clean_jobs_app.deps.settings.schema_name
        fire_at = datetime.now(UTC) + timedelta(minutes=5)
        created = await backend.create_schedule(
            ScheduleCreateArgs(
                actor="overlap_update_actor",
                cron_expr="0 0 * * *",
                timezone="UTC",
                next_fire_at=fire_at,
                overlap="skip",
            )
        )
        later_fire = fire_at + timedelta(days=2)
        await backend.update_schedule(created.id, ScheduleUpdateArgs(next_fire_at=later_fire))

        unchanged = await backend.update_schedule(created.id, ScheduleUpdateArgs(overlap=None))
        assert unchanged.overlap == "skip"
        assert unchanged.next_fire_at == later_fire

        allowed = await backend.update_schedule(created.id, ScheduleUpdateArgs(overlap="allow"))
        assert allowed.overlap == "allow"
        assert allowed.next_fire_at == later_fire
        row = await _fetch_schedule_raw(clean_pg_conn, schema, created.id)
        assert row is not None and row["overlap_policy"] == "allow"

    async def test_update_nonexistent_raises_keyerror(self, clean_jobs_app: JobsApp) -> None:
        backend = clean_jobs_app.backend
        from taskq._ids import new_uuid

        with pytest.raises(KeyError, match="not found"):
            await backend.update_schedule(new_uuid(), ScheduleUpdateArgs(enabled=True))


# ── delete_schedule ────────────────────────────────────────────────────────


class TestDeleteSchedule:
    """``delete_schedule`` removes a cron schedule row."""

    async def test_delete_existing_schedule(
        self, clean_jobs_app: JobsApp, clean_pg_conn: asyncpg.Connection
    ) -> None:
        backend = clean_jobs_app.backend
        schema = clean_jobs_app.deps.settings.schema_name
        fire_at = datetime.now(UTC) + timedelta(minutes=5)

        record = await backend.create_schedule(
            ScheduleCreateArgs(
                actor="actor_a",
                cron_expr="0 0 * * *",
                timezone="UTC",
                next_fire_at=fire_at,
            )
        )

        # Verify it exists
        row = await _fetch_schedule_raw(clean_pg_conn, schema, record.id)
        assert row is not None

        await backend.delete_schedule(record.id)

        # Verify it's gone
        row = await _fetch_schedule_raw(clean_pg_conn, schema, record.id)
        assert row is None

    async def test_delete_nonexistent_schedule_is_idempotent(self, clean_jobs_app: JobsApp) -> None:
        backend = clean_jobs_app.backend
        from taskq._ids import new_uuid

        # Should not raise
        await backend.delete_schedule(new_uuid())


# ── update_schedule clear_payload_factory ──────────────────────────────────


class TestClearPayloadFactory:
    """``update_schedule`` with ``clear_payload_factory=True`` sets the
    column to NULL."""

    async def test_clear_payload_factory_sets_null(
        self, clean_jobs_app: JobsApp, clean_pg_conn: asyncpg.Connection
    ) -> None:
        backend = clean_jobs_app.backend
        schema = clean_jobs_app.deps.settings.schema_name
        fire_at = datetime.now(UTC) + timedelta(minutes=5)

        record = await backend.create_schedule(
            ScheduleCreateArgs(
                actor="actor_a",
                cron_expr="0 0 * * *",
                timezone="UTC",
                next_fire_at=fire_at,
                payload_factory="my.module:factory_func",
            )
        )
        assert record.payload_factory == "my.module:factory_func"

        updated = await backend.update_schedule(
            record.id, ScheduleUpdateArgs(clear_payload_factory=True)
        )
        assert updated.payload_factory is None

        row = await _fetch_schedule_raw(clean_pg_conn, schema, record.id)
        assert row is not None
        assert row["payload_factory"] is None


# ── get_schedule_by_name / delete_schedule_by_name ─────────────────────────


def _args(actor: str, name: str = "", **overrides: Any) -> ScheduleCreateArgs:
    base: dict[str, Any] = {
        "actor": actor,
        "name": name,
        "cron_expr": "0 0 * * *",
        "timezone": "UTC",
        "next_fire_at": datetime.now(UTC) + timedelta(minutes=5),
    }
    base.update(overrides)
    return ScheduleCreateArgs(**base)


class TestScheduleByNamePostgres:
    """The by-key read and delete against the real table."""

    async def test_get_by_name_matches_the_stored_row(
        self, clean_jobs_app: JobsApp, clean_pg_conn: asyncpg.Connection
    ) -> None:
        backend = clean_jobs_app.backend
        schema = clean_jobs_app.deps.settings.schema_name
        named = await backend.create_schedule(
            _args("actor_a", "nightly", payload_factory="my.module:factory", metadata={"k": 1})
        )
        await backend.create_schedule(_args("actor_a"))

        fetched = await backend.get_schedule_by_name("actor_a", "nightly")
        assert fetched is not None
        assert fetched.id == named.id
        assert fetched.cron_expr == "0 0 * * *"
        assert fetched.payload_factory == "my.module:factory"
        assert fetched.metadata == {"k": 1}
        assert fetched == await backend.get_schedule_by_name("actor_a", "nightly")

        row = await _fetch_schedule_raw(clean_pg_conn, schema, str(named.id))
        assert row is not None
        assert row["name"] == "nightly"

        # "" is the canonical default name, not a wildcard.
        default_named = await backend.get_schedule_by_name("actor_a")
        assert default_named is not None
        assert default_named.id != named.id
        assert await backend.get_schedule_by_name("actor_a", "hourly") is None
        assert await backend.get_schedule_by_name("actor_b") is None

    async def test_delete_by_name_removes_the_row_and_reports_whether_it_did(
        self, clean_jobs_app: JobsApp, clean_pg_conn: asyncpg.Connection
    ) -> None:
        backend = clean_jobs_app.backend
        schema = clean_jobs_app.deps.settings.schema_name
        named = await backend.create_schedule(_args("actor_a", "nightly"))
        kept = await backend.create_schedule(_args("actor_a"))

        assert await backend.delete_schedule_by_name("actor_a", "nightly") is True
        assert await _fetch_schedule_raw(clean_pg_conn, schema, str(named.id)) is None
        assert await backend.delete_schedule_by_name("actor_a", "nightly") is False

        assert await _fetch_schedule_raw(clean_pg_conn, schema, str(kept.id)) is not None

    async def test_recreating_a_deleted_key_inserts_a_new_row(
        self, clean_jobs_app: JobsApp, clean_pg_conn: asyncpg.Connection
    ) -> None:
        """The unique index frees the key on delete, so a redeclared schedule
        can be created again rather than colliding with a ghost row."""
        backend = clean_jobs_app.backend
        schema = clean_jobs_app.deps.settings.schema_name
        first = await backend.create_schedule(_args("actor_a", "tenant:acme"))
        assert await backend.delete_schedule_by_name("actor_a", "tenant:acme") is True

        recreated = await backend.create_schedule(_args("actor_a", "tenant:acme"))
        assert recreated.id != first.id
        fetched = await backend.get_schedule_by_name("actor_a", "tenant:acme")
        assert fetched is not None
        assert fetched.id == recreated.id
        assert await _fetch_schedule_raw(clean_pg_conn, schema, str(first.id)) is None


# ── Plan pins: the by-name pair drives the (actor, name) unique index ───────

_SEEDED_SCHEDULES = 2000
"""Seeded population: enough pages that a sequential scan of
``cron_schedules`` is visibly the wrong plan for a one-row key."""


async def _seed_schedules(conn: asyncpg.Connection, schema: str) -> None:
    fire = datetime.now(UTC) + timedelta(minutes=30)
    await conn.executemany(
        f'INSERT INTO "{schema}".cron_schedules (id, actor, name, cron_expr, next_fire_at) '  # Why: the schema identifier is this suite's own fixture schema; the values are $-bound.
        "VALUES ($1, $2, $3, '0 3 * * *', $4)",
        [
            (new_uuid(), f"seeded_actor_{index // 4}", f"slot_{index}", fire)
            for index in range(_SEEDED_SCHEDULES)
        ],
    )
    # Real plan statistics, the state autovacuum leaves behind in production.
    await conn.execute(f'ANALYZE "{schema}".cron_schedules')


async def _explain(conn: asyncpg.Connection, statement: str, *params: object) -> dict[str, Any]:
    rows = await conn.fetch(f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {statement}", *params)
    plan: dict[str, Any] = json.loads(rows[0][0])[0]
    return plan


def _scan_nodes(plan: dict[str, Any], relation: str) -> list[dict[str, Any]]:
    """Every scan node over *relation* in *plan*."""
    nodes: list[dict[str, Any]] = []

    def walk(node: dict[str, Any]) -> None:
        if node.get("Relation Name") == relation and str(node.get("Node Type", "")).endswith(
            "Scan"
        ):
            nodes.append(node)
        for child in node.get("Plans", []):
            walk(child)

    walk(plan["Plan"])
    return nodes


class TestScheduleByNamePlan:
    """Both by-key statements are index scans on cron_schedules_actor_name_key."""

    async def test_get_by_name_uses_the_actor_name_index(
        self, clean_jobs_app: JobsApp, clean_pg_conn: asyncpg.Connection
    ) -> None:
        schema = clean_jobs_app.deps.settings.schema_name
        await _seed_schedules(clean_pg_conn, schema)
        sql = ScheduleSql.build(schema)

        plan = await _explain(clean_pg_conn, sql.select_by_actor_name, "seeded_actor_7", "slot_29")

        scans = _scan_nodes(plan, "cron_schedules")
        assert scans, f"no scan node over cron_schedules in the by-key read plan: {plan}"
        for node in scans:
            assert node["Node Type"] in ("Index Scan", "Index Only Scan"), node
            assert node.get("Index Name") == "cron_schedules_actor_name_key", node
        assert [node.get("Actual Rows") for node in scans] == [1], plan

    async def test_delete_by_name_uses_the_actor_name_index(
        self, clean_jobs_app: JobsApp, clean_pg_conn: asyncpg.Connection
    ) -> None:
        schema = clean_jobs_app.deps.settings.schema_name
        await _seed_schedules(clean_pg_conn, schema)
        sql = ScheduleSql.build(schema)

        # EXPLAIN ANALYZE really runs the DELETE, so this both proves the plan
        # and removes exactly the seeded row it targets.
        plan = await _explain(clean_pg_conn, sql.delete_by_actor_name, "seeded_actor_7", "slot_29")

        scans = _scan_nodes(plan, "cron_schedules")
        assert scans, f"no scan node over cron_schedules in the by-key delete plan: {plan}"
        for node in scans:
            assert node["Node Type"] in ("Index Scan", "Index Only Scan"), node
            assert node.get("Index Name") == "cron_schedules_actor_name_key", node

        remaining = await clean_pg_conn.fetchval(
            f'SELECT count(*) FROM "{schema}".cron_schedules '  # Why: this suite's own fixture schema identifier.
            "WHERE actor = $1 AND name = $2",
            "seeded_actor_7",
            "slot_29",
        )
        assert remaining == 0


# ── create_schedule duplicate actor ────────────────────────────────────────


class TestCreateScheduleDuplicateActor:
    """``create_schedule`` with a duplicate actor raises UniqueViolationError."""

    async def test_duplicate_actor_raises_unique_violation(self, clean_jobs_app: JobsApp) -> None:
        backend = clean_jobs_app.backend
        fire_at = datetime.now(UTC) + timedelta(minutes=5)

        await backend.create_schedule(
            ScheduleCreateArgs(
                actor="actor_a",
                cron_expr="0 0 * * *",
                timezone="UTC",
                next_fire_at=fire_at,
            )
        )

        with pytest.raises(UniqueViolationError):
            await backend.create_schedule(
                ScheduleCreateArgs(
                    actor="actor_a",
                    cron_expr="0 12 * * *",
                    timezone="UTC",
                    next_fire_at=fire_at,
                )
            )
