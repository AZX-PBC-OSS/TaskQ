"""Behavioural tests for explicit actor-scoped orphan cron-schedule pruning.

Covers the fail-closed input contract at the backend and client boundaries,
``owned_actors`` / ``removed_actors`` scoping (including the canonical
default-named ``""`` schedule), ``InMemoryBackend`` vs ``PostgresBackend``
parity, bounded keyset draining with durable partial progress, and the
classified ``cron-orphan-schedules-pruned`` / bulk-drain timeout signals.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Any

import asyncpg
import pytest
import structlog.testing

import taskq.obs._otel as otel_mod
from taskq import CronScheduleSpec, FakeClock, TaskQ
from taskq.backend import _schedules as schedules_mod
from taskq.backend._protocol import Backend, ScheduleCreateArgs, ScheduleRecord
from taskq.backend._schedules import ScheduleSql
from taskq.backend.postgres import PostgresBackend
from taskq.client import JobsClient
from taskq.testing.fixtures import JobsApp, ModulePgSchema

from ._cron_helpers import (
    PARITY_BACKEND_PARAMS,
    START_TIME,
    counter_points,
    make_parity_backend,
    now_for_backend,
)


@pytest.fixture(params=PARITY_BACKEND_PARAMS)
def parity_backend(request: pytest.FixtureRequest) -> Backend:
    return make_parity_backend(request)


def _client_for(backend: Backend) -> JobsClient:
    return JobsClient(backend, clock=FakeClock(START_TIME))


async def _declare(backend: Backend, actor: str, name: str = "") -> ScheduleRecord:
    """Insert one stored schedule row for *actor* named *name*."""
    return await backend.create_schedule(
        ScheduleCreateArgs(
            actor=actor,
            name=name,
            cron_expr="0 * * * *",
            timezone="UTC",
            next_fire_at=now_for_backend(backend) + timedelta(hours=1),
        )
    )


async def _stored_names(backend: Backend, actor: str) -> set[str]:
    """The schedule names currently stored for *actor*."""
    return {record.name for record in await backend.list_schedules(actor=actor)}


class _NoSqlPool:
    def acquire(self, *_: object, **__: object) -> Any:
        raise AssertionError("prune validation must finish before pool checkout")


# ── Fail-closed validation ─────────────────────────────────────────────


class TestPruneValidation:
    """Every input that would widen a prune beyond the caller's scope is refused."""

    async def test_overlapping_owned_and_removed_actors_are_refused(
        self, parity_backend: Backend
    ) -> None:
        with pytest.raises(ValueError, match="must not overlap"):
            await parity_backend.prune_orphan_schedules(
                [("lane", "")], owned_actors=["lane"], removed_actors=["lane"]
            )

    async def test_blank_actor_names_are_refused(self, parity_backend: Backend) -> None:
        for blank in ("", "   ", "\t"):
            with pytest.raises(ValueError, match="owned_actors elements must be non-blank"):
                await parity_backend.prune_orphan_schedules(
                    [("lane", "")], owned_actors=["lane", blank]
                )
            with pytest.raises(ValueError, match="removed_actors elements must be non-blank"):
                await parity_backend.prune_orphan_schedules([], removed_actors=[blank])
            with pytest.raises(ValueError, match="declared actor names must be non-blank"):
                await parity_backend.prune_orphan_schedules([(blank, "")])

    @pytest.mark.parametrize(
        "bad_collection",
        ["actor_name", b"actor_name", bytearray(b"actor_name")],
        ids=["str", "bytes", "bytearray"],
    )
    async def test_bare_string_collections_are_refused(
        self, parity_backend: Backend, bad_collection: Any
    ) -> None:
        with pytest.raises(TypeError, match="bare"):
            await parity_backend.prune_orphan_schedules([("lane", "")], owned_actors=bad_collection)
        with pytest.raises(TypeError, match="bare"):
            await parity_backend.prune_orphan_schedules([], removed_actors=bad_collection)
        with pytest.raises(TypeError, match="bare"):
            await parity_backend.prune_orphan_schedules(bad_collection)

    async def test_non_string_names_are_refused(self, parity_backend: Backend) -> None:
        with pytest.raises(TypeError, match="owned_actors elements must be str"):
            await parity_backend.prune_orphan_schedules([], owned_actors=[7])  # type: ignore[list-item]  # Why: pins the runtime type guard beneath the annotation
        with pytest.raises(TypeError, match="declared actor names must be str"):
            await parity_backend.prune_orphan_schedules([(7, "")])  # type: ignore[list-item]  # Why: pins the runtime type guard beneath the annotation
        with pytest.raises(TypeError, match="declared schedule names must be str"):
            await parity_backend.prune_orphan_schedules([("lane", None)])  # type: ignore[list-item]  # Why: pins the runtime type guard beneath the annotation
        with pytest.raises(TypeError, match="2-tuples"):
            await parity_backend.prune_orphan_schedules(["lane"])  # type: ignore[list-item]  # Why: pins the per-element shape guard beneath the annotation
        with pytest.raises(TypeError, match="1-element tuple"):
            await parity_backend.prune_orphan_schedules([("lane",)])  # type: ignore[list-item]  # Why: pins the tuple-length guard beneath the annotation

    async def test_embedded_nul_bytes_are_refused(self, parity_backend: Backend) -> None:
        with pytest.raises(ValueError, match="owned_actors contains a NUL"):
            await parity_backend.prune_orphan_schedules([("lane", "")], owned_actors=["lane\x00x"])
        with pytest.raises(ValueError, match="declared actor names contains a NUL"):
            await parity_backend.prune_orphan_schedules([("lane\x00x", "")])
        with pytest.raises(ValueError, match="declared schedule names contains a NUL"):
            await parity_backend.prune_orphan_schedules([("lane", "a\x00b")], owned_actors=["lane"])

    async def test_schedule_names_allow_the_default_key_and_reject_whitespace(
        self, parity_backend: Backend
    ) -> None:
        """``""`` is the canonical default schedule name, so it is a valid match
        key; a whitespace-only name selects nothing a caller meant."""
        await _declare(parity_backend, "default_named", "")
        assert (
            await parity_backend.prune_orphan_schedules(
                [("default_named", "")], owned_actors=["default_named"]
            )
            == 0
        )
        with pytest.raises(ValueError, match="'' or a non-blank name"):
            await parity_backend.prune_orphan_schedules(
                [("default_named", "   ")], owned_actors=["default_named"]
            )

    @pytest.mark.parametrize(
        "bad_batch_size",
        [0, -1, -25, True, False],
        ids=["zero", "neg_one", "neg_25", "bool_true", "bool_false"],
    )
    async def test_invalid_batch_size_is_refused_before_any_work(
        self, parity_backend: Backend, bad_batch_size: Any
    ) -> None:
        with pytest.raises(ValueError, match="batch_size"):
            await parity_backend.prune_orphan_schedules(
                [], owned_actors=[], removed_actors=[], batch_size=bad_batch_size
            )

    async def test_owned_actor_without_declarations_is_refused(
        self, parity_backend: Backend
    ) -> None:
        """The anti-empty-registry guard: a forgotten registry must not wipe an actor."""
        await _declare(parity_backend, "live_lane", "")
        await _declare(parity_backend, "live_lane", "nightly")

        with pytest.raises(ValueError, match="must declare at least one"):
            await parity_backend.prune_orphan_schedules(
                [("other_lane", "")], owned_actors=["live_lane"]
            )
        # The refusal leaves both rows untouched.
        assert await _stored_names(parity_backend, "live_lane") == {"", "nightly"}

    async def test_removed_actor_that_is_still_declared_is_refused(
        self, parity_backend: Backend
    ) -> None:
        await _declare(parity_backend, "retiring_lane", "")

        with pytest.raises(ValueError, match="removed actors must have no declared"):
            await parity_backend.prune_orphan_schedules(
                [("retiring_lane", "")], removed_actors=["retiring_lane"]
            )
        assert await _stored_names(parity_backend, "retiring_lane") == {""}

    async def test_empty_scope_returns_zero_without_issuing_sql(self) -> None:
        """An empty scope is a no-op *before* the drain: no connection is checked out."""
        assert (
            await schedules_mod.prune_orphan_schedules(
                _NoSqlPool(),  # type: ignore[arg-type]  # Why: the pool double's only job is to fail if the drain is reached
                ScheduleSql.build("taskq"),
                [],
            )
            == 0
        )

    async def test_invalid_scope_is_refused_without_issuing_sql(self) -> None:
        """The anti-empty-registry guard also runs before any pool checkout."""
        with pytest.raises(ValueError, match="must declare at least one"):
            await schedules_mod.prune_orphan_schedules(
                _NoSqlPool(),  # type: ignore[arg-type]  # Why: the pool double's only job is to fail if the drain is reached
                ScheduleSql.build("taskq"),
                [],
                owned_actors=["forgotten_registry"],
            )

    async def test_empty_scope_on_a_real_backend_returns_zero(
        self, parity_backend: Backend
    ) -> None:
        await _declare(parity_backend, "untouched_lane", "")
        assert await parity_backend.prune_orphan_schedules([]) == 0
        assert await _stored_names(parity_backend, "untouched_lane") == {""}


# ── Actor-scoped deletion (PostgreSQL / InMemoryBackend parity) ────────


class TestPruneScoping:
    """Only undeclared rows of in-scope actors are deleted; everything else stays."""

    async def test_owned_actor_loses_only_undeclared_schedules(
        self, parity_backend: Backend
    ) -> None:
        await _declare(parity_backend, "owned_lane", "")
        await _declare(parity_backend, "owned_lane", "nightly")
        await _declare(parity_backend, "owned_lane", "renamed_away")
        await _declare(parity_backend, "owned_lane", "deleted_from_code")

        deleted = await parity_backend.prune_orphan_schedules(
            [("owned_lane", ""), ("owned_lane", "nightly")],
            owned_actors=["owned_lane"],
        )

        assert deleted == 2
        assert await _stored_names(parity_backend, "owned_lane") == {"", "nightly"}

    async def test_default_named_declaration_survives_while_sibling_orphan_is_deleted(
        self, parity_backend: Backend
    ) -> None:
        """A declared ``name=""`` schedule (``CronScheduleSpec``'s default) is a
        real declaration, not a missing name: it survives its actor's prune while
        an undeclared sibling is deleted."""
        await _declare(parity_backend, "default_lane", "")
        await _declare(parity_backend, "default_lane", "retired_sibling")
        client = _client_for(parity_backend)

        deleted = await client.prune_orphan_schedules(
            [CronScheduleSpec(actor="default_lane", cron_expr="0 * * * *")],
            owned_actors=["default_lane"],
        )

        assert deleted == 1
        assert await _stored_names(parity_backend, "default_lane") == {""}

    async def test_removed_actor_loses_every_schedule(self, parity_backend: Backend) -> None:
        await _declare(parity_backend, "retired_lane", "")
        await _declare(parity_backend, "retired_lane", "nightly")

        deleted = await parity_backend.prune_orphan_schedules([], removed_actors=["retired_lane"])

        assert deleted == 2
        assert await _stored_names(parity_backend, "retired_lane") == set()

    async def test_actors_outside_the_scope_are_untouched(self, parity_backend: Backend) -> None:
        await _declare(parity_backend, "owned_lane", "")
        await _declare(parity_backend, "owned_lane", "orphan")
        await _declare(parity_backend, "other_lane", "")
        await _declare(parity_backend, "other_lane", "orphan")

        assert (
            await parity_backend.prune_orphan_schedules(
                [("owned_lane", "")], owned_actors=["owned_lane"]
            )
            == 1
        )
        assert await _stored_names(parity_backend, "other_lane") == {"", "orphan"}

    async def test_rerun_converges_idempotently(self, parity_backend: Backend) -> None:
        await _declare(parity_backend, "owned_lane", "")
        await _declare(parity_backend, "owned_lane", "orphan")

        first = await parity_backend.prune_orphan_schedules(
            [("owned_lane", "")], owned_actors=["owned_lane"]
        )
        second = await parity_backend.prune_orphan_schedules(
            [("owned_lane", "")], owned_actors=["owned_lane"]
        )

        assert (first, second) == (1, 0)
        assert await _stored_names(parity_backend, "owned_lane") == {""}

    async def test_in_scope_operator_created_row_is_deleted_unless_in_keep_set(
        self, parity_backend: Backend
    ) -> None:
        """Keep-set membership is authoritative for ``owned_actors``: an ad-hoc
        operator-created row on an owned actor survives when its ``(actor, name)``
        pair is included in ``specs`` and is deleted when omitted."""
        client = _client_for(parity_backend)
        await parity_backend.create_schedule(
            ScheduleCreateArgs(
                actor="mixed_lane",
                name="",
                cron_expr="0 * * * *",
                timezone="UTC",
                next_fire_at=now_for_backend(parity_backend) + timedelta(hours=1),
                owner="code",
            )
        )
        await parity_backend.create_schedule(
            ScheduleCreateArgs(
                actor="mixed_lane",
                name="adhoc_operator",
                cron_expr="30 2 * * *",
                timezone="UTC",
                next_fire_at=now_for_backend(parity_backend) + timedelta(hours=1),
                owner="operator",
            )
        )
        declared_spec = CronScheduleSpec(actor="mixed_lane", cron_expr="0 * * * *")

        kept = await client.prune_orphan_schedules(
            [declared_spec, ("mixed_lane", "adhoc_operator")],
            owned_actors=["mixed_lane"],
        )
        assert kept == 0
        assert await _stored_names(parity_backend, "mixed_lane") == {"", "adhoc_operator"}

        deleted = await client.prune_orphan_schedules(
            [declared_spec],
            owned_actors=["mixed_lane"],
        )
        assert deleted == 1
        assert await _stored_names(parity_backend, "mixed_lane") == {""}

    async def test_operator_owned_schedules_of_unscoped_actors_survive(
        self, parity_backend: Backend
    ) -> None:
        """Pruning a code-owned actor never reaches an operator-created schedule
        of another actor, whatever the declared keep-set says."""
        await _declare(parity_backend, "code_lane", "")
        await _declare(parity_backend, "code_lane", "orphan")
        operator_row = await parity_backend.create_schedule(
            ScheduleCreateArgs(
                actor="operator_lane",
                cron_expr="0 * * * *",
                timezone="UTC",
                next_fire_at=now_for_backend(parity_backend) + timedelta(hours=1),
                owner="operator",
            )
        )

        assert await parity_backend.prune_orphan_schedules([], removed_actors=["code_lane"]) == 2
        survivors = {r.id for r in await parity_backend.list_schedules(actor="operator_lane")}
        assert survivors == {operator_row.id}


# ── Client boundary ───────────────────────────────────────────────────


class TestPruneClientBoundary:
    """The client extracts ``(actor, name)`` keep-set keys from specs and tuples."""

    async def test_client_accepts_default_specs_identically_to_tuples(
        self, parity_backend: Backend
    ) -> None:
        """Default ``CronScheduleSpec`` (``definition_owner='operator'``,
        ``owner='code'``) matches ``cron(...)`` / ``get_registered_crons()`` and
        preserves the declared pair identically to an ``(actor, name)`` tuple."""
        await _declare(parity_backend, "spec_lane", "")
        await _declare(parity_backend, "spec_lane", "orphan")
        await _declare(parity_backend, "tuple_lane", "")
        await _declare(parity_backend, "tuple_lane", "orphan")
        default_spec = CronScheduleSpec(actor="spec_lane", cron_expr="0 * * * *")
        assert default_spec.definition_owner == "operator"
        assert default_spec.owner == "code"

        deleted = await _client_for(parity_backend).prune_orphan_schedules(
            [default_spec, ("tuple_lane", "")],
            owned_actors=["spec_lane", "tuple_lane"],
        )

        assert deleted == 2
        assert await _stored_names(parity_backend, "spec_lane") == {""}
        assert await _stored_names(parity_backend, "tuple_lane") == {""}

    async def test_client_accepts_operator_lifecycle_and_code_definition_specs(
        self, parity_backend: Backend
    ) -> None:
        """Specs with ``owner='operator'`` and ``definition_owner='code'`` are
        likewise accepted as keep-set entries: only ``(actor, name)`` is read."""
        await _declare(parity_backend, "operator_lifecycle_lane", "nightly")
        await _declare(parity_backend, "operator_lifecycle_lane", "orphan")
        spec = CronScheduleSpec(
            actor="operator_lifecycle_lane",
            name="nightly",
            cron_expr="0 3 * * *",
            owner="operator",
            definition_owner="code",
        )

        deleted = await _client_for(parity_backend).prune_orphan_schedules(
            [spec], owned_actors=["operator_lifecycle_lane"]
        )

        assert deleted == 1
        assert await _stored_names(parity_backend, "operator_lifecycle_lane") == {"nightly"}

    async def test_client_ignores_specs_for_actors_outside_the_scope(
        self, parity_backend: Backend
    ) -> None:
        await _declare(parity_backend, "owned_lane", "")
        await _declare(parity_backend, "owned_lane", "orphan")
        out_of_scope_spec = CronScheduleSpec(actor="some_other_lane", cron_expr="0 * * * *")

        deleted = await _client_for(parity_backend).prune_orphan_schedules(
            [("owned_lane", ""), out_of_scope_spec], owned_actors=["owned_lane"]
        )

        assert deleted == 1
        assert await _stored_names(parity_backend, "owned_lane") == {""}

    async def test_client_refuses_non_spec_entries(self, parity_backend: Backend) -> None:
        client = _client_for(parity_backend)
        with pytest.raises(TypeError, match="bare"):
            await client.prune_orphan_schedules("owned_lane")  # type: ignore[arg-type]  # Why: pins the runtime guard against a bare string reaching the spec split
        with pytest.raises(TypeError, match="CronScheduleSpec or"):
            await client.prune_orphan_schedules([object()])  # type: ignore[list-item]  # Why: pins the per-element spec-shape guard
        with pytest.raises(TypeError, match="as strings"):
            await client.prune_orphan_schedules([("owned_lane", 7)])  # type: ignore[list-item]  # Why: pins the runtime element guard beneath the annotation
        with pytest.raises(TypeError, match="1-element tuple"):
            await client.prune_orphan_schedules([("owned_lane",)])  # type: ignore[list-item]  # Why: pins the client tuple-length guard beneath the annotation

    @pytest.mark.integration
    async def test_taskq_prunes_orphans_end_to_end(
        self, clean_jobs_app: JobsApp, module_pg_schema: ModulePgSchema
    ) -> None:
        """``TaskQ`` forwards the operation to the backend and returns the count."""
        async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=module_pg_schema.schema_name) as tq:
            await _declare(tq.backend, "taskq_lane", "")
            await _declare(tq.backend, "taskq_lane", "renamed_away")
            await _declare(tq.backend, "taskq_retired", "")
            await _declare(tq.backend, "taskq_other", "")

            deleted = await tq.prune_orphan_schedules(
                [CronScheduleSpec(actor="taskq_lane", cron_expr="0 * * * *")],
                owned_actors=["taskq_lane"],
                removed_actors=["taskq_retired"],
                batch_size=1,
            )

            assert deleted == 2
            assert {r.name for r in await tq.list_schedules(actor="taskq_lane")} == {""}
            assert await tq.list_schedules(actor="taskq_retired") == []
            assert {r.name for r in await tq.list_schedules(actor="taskq_other")} == {""}


# ── Bounded drain ─────────────────────────────────────────────────────


@pytest.mark.integration
class TestPruneBoundedDrain:
    """The prune drains in bounded, independently committed keyset batches."""

    async def test_multi_batch_drain_deletes_every_orphan(self, clean_jobs_app: JobsApp) -> None:
        backend = clean_jobs_app.backend
        await _declare(backend, "batch_lane", "")
        for index in range(5):
            await _declare(backend, "batch_lane", f"orphan-{index}")

        deleted = await backend.prune_orphan_schedules(
            [("batch_lane", "")], owned_actors=["batch_lane"], batch_size=2
        )

        assert deleted == 5
        assert await _stored_names(backend, "batch_lane") == {""}

    async def test_batches_commit_independently_and_report_the_abort(
        self,
        clean_jobs_app: JobsApp,
        module_pg_schema: ModulePgSchema,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A later batch blocked on a locked row aborts on the statement deadline:
        the earlier batch's deletions stay durably committed, the timeout counter
        names ``prune_orphan_schedules``, and a rerun converges."""
        backend = clean_jobs_app.backend
        assert isinstance(backend, PostgresBackend)
        schema = module_pg_schema.schema_name
        await _declare(backend, "locked_lane", "")
        orphan_ids = [(await _declare(backend, "locked_lane", f"orphan-{i}")).id for i in range(5)]
        ordered_ids = sorted(orphan_ids)
        kept_ids = {
            record.id for record in await backend.list_schedules(actor="locked_lane")
        } - set(ordered_ids)

        otel_metrics = pytest.importorskip("opentelemetry.sdk.metrics")
        otel_export = pytest.importorskip("opentelemetry.sdk.metrics.export")
        reader = otel_export.InMemoryMetricReader()
        meter = otel_metrics.MeterProvider(metric_readers=[reader]).get_meter("taskq-orphan-prune")
        monkeypatch.setattr(otel_mod, "get_meter", lambda: meter)
        monkeypatch.setattr(otel_mod, "_otel_enabled", True)
        monkeypatch.setattr(
            clean_jobs_app.deps.settings, "schedule_drain_statement_timeout_ms", 500
        )

        holder = await asyncpg.connect(module_pg_schema.pg_dsn)
        try:
            async with holder.transaction():
                await holder.fetchrow(
                    f'SELECT id FROM "{schema}".cron_schedules WHERE id = $1 FOR UPDATE',  # noqa: S608  # Why: schema is a validated test-fixture identifier; id is $-bound.
                    ordered_ids[2],
                )
                with (
                    structlog.testing.capture_logs() as logs,
                    pytest.raises(asyncpg.QueryCanceledError),
                ):
                    await backend.prune_orphan_schedules(
                        [("locked_lane", "")], owned_actors=["locked_lane"], batch_size=2
                    )
        finally:
            await holder.close()

        # The holder's lock is gone; the aborted batch never committed, the
        # completed one did.
        remaining = {r.id for r in await backend.list_schedules(actor="locked_lane")}
        assert remaining == kept_ids | {ordered_ids[2], ordered_ids[3], ordered_ids[4]}

        aborts = [event for event in logs if event.get("event") == "schedule-bulk-drain-aborted"]
        assert len(aborts) == 1
        assert aborts[0]["operation"] == "prune_orphan_schedules"
        assert aborts[0]["batch_size"] == 2
        assert aborts[0]["batches_completed"] == 1
        assert aborts[0]["committed_affected"] == 2
        assert aborts[0]["timeout"] is True
        assert counter_points(reader, "taskq.schedule.bulk_drain_timeouts") == [
            ({"operation": "prune_orphan_schedules"}, 1),
        ]

        leftover = await backend.prune_orphan_schedules(
            [("locked_lane", "")], owned_actors=["locked_lane"], batch_size=2
        )
        assert leftover == 3
        assert await _stored_names(backend, "locked_lane") == {""}


# ── Observability ─────────────────────────────────────────────────────


class TestPruneObservability:
    """The happy path emits one classified completion event carrying the scope."""

    async def test_completion_event_records_count_and_scoped_actors(
        self, parity_backend: Backend
    ) -> None:
        await _declare(parity_backend, "logged_lane", "")
        await _declare(parity_backend, "logged_lane", "orphan")
        await _declare(parity_backend, "logged_retired", "")

        with structlog.testing.capture_logs() as logs:
            deleted = await _client_for(parity_backend).prune_orphan_schedules(
                [("logged_lane", "")],
                owned_actors=["logged_lane"],
                removed_actors=["logged_retired"],
            )

        assert deleted == 2
        events = [event for event in logs if event.get("event") == "cron-orphan-schedules-pruned"]
        assert len(events) == 1
        assert events[0]["log_level"] == "info"
        assert events[0]["deleted_count"] == 2
        assert events[0]["owned_actors"] == ["logged_lane"]
        assert events[0]["removed_actors"] == ["logged_retired"]
