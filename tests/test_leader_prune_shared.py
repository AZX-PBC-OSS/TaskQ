"""Unit pins for ``worker/_leader_shared``'s prune-family batch machinery.

The prune family (archive-and-delete terminal jobs) runs every batch
through the same bounded-batch machinery the backend sweeps use, plus a
drain gate and per-status retention loops. Three behaviors were
unpinned:

* the schema-guard contract: the SQL renderers interpolate the schema
  identifier, so a non-identifier schema must raise before any SQL is
  built (WorkerSettings validates schema_name at load; the guard is the
  defense's own contract should a caller ever bypass that load);
* a deadline-family abort inside a batch counts against the
  ``SweepBatchSizer`` (the breaker that latches to smaller batches) and
  re-raises — a stopped drain is a pause, never a silent rollback;
* the drain gate ends the drain between batches, and an arm keeps draining
  while its candidate window is full or skips rows at lock time, up to a
  bounded attempt cap, the loop's exit conditions.

The fake connection answers the exact duck-typing surface the machinery
uses (``fetch`` / ``execute`` / ``transaction``), scripted per statement.
"""

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

import asyncpg
import pytest
import structlog.testing
from opentelemetry.sdk.metrics.export import InMemoryMetricReader

import taskq.worker._leader_shared as leader_shared_mod
from taskq._ids import new_uuid
from taskq.backend._retention_floor import RetentionPolicyProbe
from taskq.backend._sql_templates import COPY_FROM_COLUMNS
from taskq.backend._sweeps import SweepBatchSizer
from taskq.backend.statemachine import TERMINAL_STATUSES
from taskq.worker._leader_shared import (
    _archive_expiry_sweep_with_progress,  # pyright: ignore[reportPrivateUsage]
    _drain_orphan_archive_attempts,  # pyright: ignore[reportPrivateUsage]
    _orphan_parent_probe_bounds,  # pyright: ignore[reportPrivateUsage]  # Why: pin the production window's boundary behavior directly.
    _OrphanScanProgress,  # pyright: ignore[reportPrivateUsage]
    _run_prune_archive_batch,  # pyright: ignore[reportPrivateUsage]  # Why: the unit under test is the batch machinery; its callers are pinned end-to-end in tests/test_leader.py
    _run_prune_batch,  # pyright: ignore[reportPrivateUsage]
    archive_expiry_sweep,
    cleanup_orphan_archive_attempts,
    cleanup_stale_workers,  # pyright: ignore[reportPrivateUsage]
    complete_stale_batches_sql,  # pyright: ignore[reportPrivateUsage]
    prune_terminal_jobs,
)
from tests._leader_sweep_fixtures import _FakeConnForPrune, _FakeRecord

_CLOCK_SQL = "statement_timestamp"
_CATALOG_MARKER = "pg_catalog.pg_attribute"


def _default_catalog_rows() -> list[dict[str, Any]]:
    rows = [
        {"relname": relation, "attname": column}
        for relation in ("jobs", "jobs_archive")
        for column in COPY_FROM_COLUMNS
    ]
    rows.extend({"relname": relation, "attname": "id"} for relation in ("wf_edge", "wf_outbox"))
    return rows


def _is_catalog_probe(sql: str) -> bool:
    return _CATALOG_MARKER in sql


class _ScriptedConn:
    """asyncpg.Connection stand-in that routes by statement shape.

    The prune loop walks ``TERMINAL_STATUSES`` (a set: its iteration order
    is process-dependent), so a position-scripted response list would be
    a flake. Candidates are keyed by the bound status instead; unlisted
    statuses answer an empty window (the honest drained answer).
    """

    def __init__(
        self,
        *,
        candidate_windows: dict[str, list[list[dict[str, Any]]]] | None = None,
        write_rows: dict[str, list[dict[str, Any]]] | None = None,
        arm_batches: dict[tuple[str, str | None], list[tuple[int, int]]] | None = None,
        fail_other_fetches_with: BaseException | None = None,
        catalog_rows: list[dict[str, Any]] | None = None,
    ) -> None:
        # Consumable per status: a full batch loops for another window,
        # and the follow-up window must see the drained world, not the
        # same rows again (a stateless fake here loops forever).
        self._windows: dict[str, list[list[dict[str, Any]]]] = {
            k: list(v) for k, v in (candidate_windows or {}).items()
        }
        self._writes = write_rows or {}
        # Per-arm scripts of (candidate_count, written_count), one batch
        # each: the concise encodings for a full window with skipped rows,
        # a short window with a locked row, and a converging window.
        self._arm_batches: dict[tuple[str, str | None], list[tuple[int, int]]] | None = (
            {k: list(v) for k, v in arm_batches.items()} if arm_batches is not None else None
        )
        self._pending_arm_write: tuple[int, str, str] | None = None
        self._fail_other = fail_other_fetches_with
        self._catalog_rows = catalog_rows
        self.fetch_calls: list[tuple[str, tuple[object, ...]]] = []
        self.execute_calls: list[str] = []

    async def fetch(self, sql: str, *args: object) -> Sequence[dict[str, Any]]:
        self.fetch_calls.append((sql, args))
        if _is_catalog_probe(sql):
            return self._catalog_rows if self._catalog_rows is not None else _default_catalog_rows()
        if "current_setting(" in sql:
            return [
                {
                    "prev_statement_timeout": "5s",
                    "prev_transaction_timeout": "0",
                    "prev_transaction_timeout_ms": 0,
                    "applied_statement_timeout_ms": 0,
                    "prev_plan_cache_mode": "auto",
                }
            ]
        if self._fail_other is not None and "ORDER BY finished_at" not in sql:
            raise self._fail_other
        status = str(args[0])
        if "ORDER BY finished_at" in sql:  # the candidate window
            if self._arm_batches is not None:
                actor = str(args[3]) if len(args) > 3 else None
                script = self._arm_batches.get((status, actor), [])
                candidate_count, written = script.pop(0) if script else (0, 0)
                self._pending_arm_write = (written, actor or "fleet", status)
                return [{"id": i} for i in range(candidate_count)]
            windows = self._windows.get(status, [])
            return windows.pop(0) if windows else []
        if self._pending_arm_write is not None:  # the archive write
            written, actor, written_status = self._pending_arm_write
            self._pending_arm_write = None
            if written == 0:
                return []
            return [{"actor": actor, "status": written_status, "cnt": written}]
        return list(self._writes.get(status, []))  # the archive write

    async def fetchrow(self, sql: str, *args: object) -> dict[str, Any] | None:
        if "to_regclass($1)" in sql:
            return {"reg": args[0]}
        raise AssertionError(f"unexpected fetchrow in scripted prune conn: {sql}")

    async def execute(self, sql: str, *args: object) -> str:
        self.execute_calls.append(sql)
        return "UPDATE 1"

    async def fetchval(self, sql: str, *args: object) -> Any:
        # The prune's expiry reference instant: the DB-clock read the
        # sweep issues before its loops.
        return datetime.now(UTC)

    def transaction(self) -> "_ScriptedTransaction":
        return _ScriptedTransaction()

    def is_in_transaction(self) -> bool:
        return False

    def is_closed(self) -> bool:
        return False


class _ScriptedTransaction:
    async def __aenter__(self) -> None:
        return None

    async def __aexit__(self, *args: object) -> None:
        return None

    async def start(self) -> None:
        return None

    async def commit(self) -> None:
        return None

    async def rollback(self) -> None:
        return None


class _RecordingSizer(SweepBatchSizer):
    """Sizer that records which callbacks the batch machinery made."""

    def __init__(self) -> None:
        super().__init__(100, 4, 3, 600.0)
        self.timeouts = 0
        self.successes = 0

    def on_timeout(self) -> None:
        self.timeouts += 1
        super().on_timeout()

    def on_success(self) -> None:
        self.successes += 1
        super().on_success()


# ── The schema guards ────────────────────────────────────────────────────


def test_orphan_parent_probe_bounds_clamps_datetime_extremes() -> None:
    """The fast-path window remains bindable at timestamptz's sentinel edges."""
    low, high = _orphan_parent_probe_bounds(
        datetime.min.replace(tzinfo=UTC),
        datetime.max.replace(tzinfo=UTC),
    )

    assert low == datetime.min.replace(tzinfo=UTC)
    assert high == datetime.max.replace(tzinfo=UTC)


async def test_cleanup_stale_workers_refuses_a_non_identifier_schema() -> None:
    """The statement interpolates the schema identifier, so a non-identifier
    schema must raise before any SQL is built — the same fail-loud contract
    the other SQL renderers carry."""
    conn = _ScriptedConn()

    with pytest.raises(ValueError, match="invalid schema identifier"):
        await cleanup_stale_workers(
            conn,  # type: ignore[arg-type]
            worker_id=new_uuid(),
            staleness=timedelta(days=1),
            schema='bad"; DROP TABLE workers',
        )

    assert conn.execute_calls == [], (
        "the guard must fire before the statement, not after a malformed render reaches the driver"
    )


def test_complete_stale_batches_sql_refuses_a_non_identifier_schema() -> None:
    with pytest.raises(ValueError, match="invalid schema identifier"):
        complete_stale_batches_sql('bad"; DROP TABLE batches')


# ── The deadline breaker wiring ──────────────────────────────────────────


async def test_a_cancelled_batch_counts_against_the_sizer_and_raises() -> None:
    """The server cancelling the batch statement (statement_timeout) is the
    breaker's control signal: the batch machinery must feed it to the
    sizer and re-raise, so the caller's failure path retries at the
    latched reduced tier while everything committed before stays."""
    sizer = _RecordingSizer()
    conn = _ScriptedConn(fail_other_fetches_with=asyncpg.QueryCanceledError("statement_timeout"))

    with pytest.raises(asyncpg.QueryCanceledError):
        await _run_prune_batch(
            conn,  # type: ignore[arg-type]  # Why: the duck-typed ConnLike the machinery consumes
            "DELETE FROM jobs WHERE id = ANY($1)",
            [1],
            statement_timeout_ms=500,
            sweep_name="prune",
            sizer=sizer,
        )

    assert sizer.timeouts == 1, (
        "a cancelled batch must count against the breaker: without the "
        "signal the next batch re-runs at full size and cancels again, a "
        "drain that can never make progress"
    )
    assert sizer.successes == 0


async def test_a_cancelled_archive_write_counts_against_the_sizer_and_raises() -> None:
    """Same contract on the archive variant: the write statement's deadline
    abort is the breaker's signal too (the writer-window lock, candidate
    window, and archive write are statements of one batch)."""

    class _WriteCancels(_ScriptedConn):
        async def fetch(self, sql: str, *args: object) -> Sequence[dict[str, Any]]:
            if (
                "current_setting(" not in sql
                and "ORDER BY finished_at" not in sql
                and not _is_catalog_probe(sql)
            ):
                raise asyncpg.QueryCanceledError("statement_timeout")  # the archive write
            return await super().fetch(sql, *args)

    sizer = _RecordingSizer()
    conn = _WriteCancels(candidate_windows={"succeeded": [[{"id": 1}]]})

    with pytest.raises(asyncpg.QueryCanceledError):
        await _run_prune_archive_batch(
            conn,  # type: ignore[arg-type]
            schema="taskq",
            candidate_sql="SELECT id FROM jobs WHERE status = $1",
            write_sql="DELETE FROM jobs WHERE id = ANY($3)",
            status="succeeded",
            retention=timedelta(days=1),
            size=100,
            archive_interval=timedelta(days=30),
            actor=None,
            statement_timeout_ms=500,
            sweep_name="prune",
            sizer=sizer,
        )

    assert sizer.timeouts == 1
    assert sizer.successes == 0


# ── The drain gate and the batch loop ───────────────────────────────────


async def test_a_closed_drain_gate_ends_the_drain_before_any_batch() -> None:
    """The drain gate is checked between batches: a closed gate must end
    the drain before the first batch statement runs (a paused drain is a
    no-op, not a final full batch)."""
    conn = _ScriptedConn()

    result = await prune_terminal_jobs(
        conn,  # type: ignore[arg-type]
        retention_per_status={"succeeded": timedelta(days=1)},
        archive_retention=timedelta(days=30),
        schema="taskq",
        drain_gate=lambda: False,
    )

    assert result.total_deleted == 0
    assert result.archived == 0
    assert result.exhausted is False, (
        "a drain stopped by its gate never observed an exhausted window"
    )
    batch_fetches = [call for call in conn.fetch_calls if "current_setting(" not in call[0]]
    assert batch_fetches == [], (
        "a closed drain gate must end the drain before the first batch "
        "statement: the gate exists to stop the drain between ticks"
    )


async def test_prune_rechecks_drain_gate_after_archive_catalog_read() -> None:
    """A demotion during the catalog read must not start the delete batch."""

    class _CatalogCutConn(_ScriptedConn):
        def __init__(self) -> None:
            super().__init__(arm_batches={(status, None): [(1, 1)] for status in TERMINAL_STATUSES})
            self.catalog_read = False

        async def fetch(self, sql: str, *args: object) -> Sequence[dict[str, Any]]:
            if _is_catalog_probe(sql):
                self.catalog_read = True
            return await super().fetch(sql, *args)

    conn = _CatalogCutConn()

    result = await prune_terminal_jobs(
        conn,  # type: ignore[arg-type]
        retention_per_status={"succeeded": timedelta(days=1)},
        archive_retention=timedelta(days=30),
        schema="taskq",
        drain_gate=lambda: not conn.catalog_read,
    )

    assert result.total_deleted == 0, (
        "a candidate/delete batch committed after leadership was cut during its catalog read"
    )
    assert result.archived == 0
    assert result.by_status == {}
    assert result.exhausted is False


async def test_a_full_batch_loops_for_another() -> None:
    """A full candidate window (``candidate_count == size``) may have more
    behind it, so the arm runs another window until an empty or fully
    written short window ends it."""
    size = 2
    conn = _ScriptedConn(
        arm_batches={
            ("failed", None): [(size, size), (0, 0)],
        }
    )

    result = await prune_terminal_jobs(
        conn,  # type: ignore[arg-type]
        retention_per_status={"failed": timedelta(days=1)},
        archive_retention=timedelta(days=30),
        batch_size=size,
        schema="taskq",
    )

    failed_batches = [
        call
        for call in conn.fetch_calls
        if call[1][:1] == ("failed",) and "ORDER BY finished_at" in call[0]
    ]
    assert len(failed_batches) == 2, (
        f"a full window must loop for another; ran {len(failed_batches)} windows for the full status"
    )
    assert result.total_deleted == size
    assert result.by_actor == {"fleet": size}
    assert result.by_status == {"failed": size}
    assert result.exhausted is True


async def test_an_empty_candidate_window_is_exhausted() -> None:
    conn = _ScriptedConn()

    result = await prune_terminal_jobs(
        conn,  # type: ignore[arg-type]
        retention_per_status={"succeeded": timedelta(days=1)},
        archive_retention=timedelta(days=30),
        schema="taskq",
    )

    assert result.total_deleted == 0
    assert result.exhausted is True


async def test_a_short_fully_written_window_is_exhausted() -> None:
    conn = _ScriptedConn(arm_batches={("succeeded", None): [(1, 1)]})

    result = await prune_terminal_jobs(
        conn,  # type: ignore[arg-type]
        retention_per_status={"succeeded": timedelta(days=1)},
        archive_retention=timedelta(days=30),
        batch_size=2,
        schema="taskq",
    )

    assert result.total_deleted == 1
    assert result.exhausted is True
    assert len(_arm_candidate_calls(conn, "succeeded", None)) == 1


def _prune_arm_kwargs(actor: str | None) -> dict[str, Any]:
    """Retention arguments that exercise the fleet-wide or a per-actor arm."""
    if actor is None:
        return {"retention_per_status": {"succeeded": timedelta(days=1)}}
    return {
        "retention_per_status": {"succeeded": timedelta(days=365)},
        "actor_overrides": {actor: timedelta(days=1)},
    }


def _arm_candidate_calls(conn: _ScriptedConn, status: str, actor: str | None) -> list[object]:
    return [
        call
        for call in conn.fetch_calls
        if "ORDER BY finished_at" in call[0]
        and call[1][:1] == (status,)
        and (str(call[1][3]) if len(call[1]) > 3 else None) == actor
    ]


@pytest.mark.parametrize("actor", [None, "email"], ids=["fleet", "actor"])
@pytest.mark.parametrize(
    ("size", "batches", "expected_deleted", "expected_windows"),
    [
        pytest.param(2, [(2, 1), (1, 1)], 2, 2, id="short-write-over-full-window"),
        pytest.param(2, [(2, 0), (2, 2), (0, 0)], 2, 3, id="empty-write-over-full-window"),
        pytest.param(2, [(1, 0), (1, 1)], 1, 2, id="short-window-skipped-row"),
    ],
)
async def test_skipped_rows_keep_draining_until_a_window_is_exhausted(
    actor: str | None,
    size: int,
    batches: list[tuple[int, int]],
    expected_deleted: int,
    expected_windows: int,
) -> None:
    """A window with skipped rows is not exhaustion: the arm keeps draining
    until an empty or fully written window, for both prune arms."""
    conn = _ScriptedConn(arm_batches={("succeeded", actor): batches})

    result = await prune_terminal_jobs(
        conn,  # type: ignore[arg-type]
        archive_retention=timedelta(days=30),
        batch_size=size,
        schema="taskq",
        **_prune_arm_kwargs(actor),
    )

    assert result.total_deleted == expected_deleted
    assert result.exhausted is True
    assert len(_arm_candidate_calls(conn, "succeeded", actor)) == expected_windows, (
        "the arm must keep querying past skipped rows until the window converges"
    )


@pytest.mark.parametrize("actor", [None, "email"], ids=["fleet", "actor"])
@pytest.mark.parametrize(
    ("size", "candidate_count"),
    [pytest.param(2, 2, id="all-locked-full-window"), pytest.param(2, 1, id="locked-short-window")],
)
async def test_a_persistent_lock_stops_at_the_attempt_cap(
    monkeypatch: pytest.MonkeyPatch,
    actor: str | None,
    size: int,
    candidate_count: int,
) -> None:
    """A persistently locked candidate stops the arm at the bounded attempt
    cap, reports non-exhaustion, and names the cap in a structured warning."""
    monkeypatch.setattr(leader_shared_mod, "_PRUNE_DRAIN_MAX_ATTEMPTS", 3)
    conn = _ScriptedConn(
        arm_batches={("succeeded", actor): [(candidate_count, 0)] * 3},
    )

    with structlog.testing.capture_logs() as captured:
        result = await prune_terminal_jobs(
            conn,  # type: ignore[arg-type]
            archive_retention=timedelta(days=30),
            batch_size=size,
            schema="taskq",
            **_prune_arm_kwargs(actor),
        )

    assert result.total_deleted == 0
    assert result.exhausted is False
    assert len(_arm_candidate_calls(conn, "succeeded", actor)) == 3
    capped = [event for event in captured if event.get("event") == "prune-drain-arm-capped"]
    assert len(capped) == 1, f"the capped arm must emit one structured warning; got {captured!r}"
    assert capped[0]["log_level"] == "warning"
    assert capped[0]["kind"] == "prune"
    assert capped[0]["status"] == "succeeded"
    assert capped[0]["actor"] == actor
    assert capped[0]["attempts"] == 3
    assert capped[0]["candidates"] == candidate_count
    assert capped[0]["written"] == 0
    assert capped[0]["skipped"] == candidate_count


# ── The breaker arms on any repeated batch failure ───────────────────────
#
# The reduced tier is the safety net for the next unknown prune failure
# mode, so the sizer must hear about every batch failure, not only the
# deadline family. The incident that motivated this pin (#358's class):
# an archive UniqueViolationError failed every prune batch while the
# sizer stayed unlatched (only QueryCanceledError/TimeoutError counted),
# so the drain re-ran the same full-size batch forever at the same tier
# with nothing arming and no metric naming the stall.

_UNEXPECTED_METRIC = "taskq.maintenance_leader.sweep_unexpected_errors"


@pytest.fixture
def unexpected_error_reader(monkeypatch: pytest.MonkeyPatch) -> InMemoryMetricReader:
    """Per-test OTel meter isolation for the unexpected-sweep-error counter.

    Same shape as ``sweep_metric_reader`` in tests/test_sweep_timeout_metrics.py:
    a fresh SDK instrument replaces the module singleton so the assertion
    reads only THIS test's emissions, and ``_otel_enabled`` is forced on
    because ``record_sweep_unexpected_error`` is a no-op while it is off.
    ``raising=False`` so the suite can run against a build where the
    instrument does not exist yet (the red state: nothing emits, the
    counter assertion fails on its own).
    """
    from opentelemetry.sdk.metrics import MeterProvider

    import taskq.obs as obs_mod
    import taskq.obs._otel as otel_mod

    reader = InMemoryMetricReader()
    meter = MeterProvider(metric_readers=[reader]).get_meter(
        obs_mod.INSTRUMENTATION_NAME,
        otel_mod._version(),  # pyright: ignore[reportPrivateUsage]  # Why: same private-helper access as tests/test_sweep_timeout_metrics.py's sweep_metric_reader fixture.
    )
    monkeypatch.setattr(
        otel_mod,
        "_sweep_unexpected_errors",
        meter.create_counter(_UNEXPECTED_METRIC, unit="1"),
        raising=False,
    )
    monkeypatch.setattr(otel_mod, "_otel_enabled", True)
    return reader


def _unexpected_error_count(reader: InMemoryMetricReader, sweep_name: str) -> int:
    from taskq.testing.otel import counter_data_points

    return sum(
        int(dp.value)
        for dp in counter_data_points(reader, _UNEXPECTED_METRIC)
        if dp.attributes == {"sweep_name": sweep_name}
    )


class _WriteViolatesNTimes(_ScriptedConn):
    """Scripted conn whose archive write raises the first N attempts.

    The injected failure is ``UniqueViolationError``, the non-deadline
    shape the archive-orphan incident produced: the candidate window
    answers, the lock-bearing write raises, the batch aborts. While the
    failures last every candidate window answers one eligible row (the
    backlog an incident leaves behind), so a failed attempt does not
    drain the world; after recovery the window answers one row, then the
    honest empty drain.
    """

    def __init__(
        self,
        *,
        fail_times: int,
        write_rows: dict[str, list[dict[str, Any]]] | None = None,
    ) -> None:
        super().__init__(write_rows=write_rows)
        self._fail_times = fail_times
        self._write_attempts = 0
        self._recovery_window_used = False
        self.candidate_sizes: list[int] = []

    async def fetch(self, sql: str, *args: object) -> Sequence[dict[str, Any]]:
        if (
            "current_setting(" not in sql
            and "ORDER BY finished_at" not in sql
            and not _is_catalog_probe(sql)
        ):
            # The archive write: the batch's second statement.
            self._write_attempts += 1
            if self._write_attempts <= self._fail_times:
                raise asyncpg.exceptions.UniqueViolationError(
                    'duplicate key value violates unique constraint "jobs_archive_pkey"'
                )
            return await super().fetch(sql, *args)
        if "ORDER BY finished_at" in sql:
            # The candidate window: args are (status, retention, size[, actor]).
            self.candidate_sizes.append(int(args[2]))  # type: ignore[arg-type]
            if self._write_attempts < self._fail_times:
                return [{"id": 1}]  # a candidate waits behind every failing batch
            if str(args[0]) in self._writes and not self._recovery_window_used:
                # The recovering window: one row for a status whose write
                # is scripted to succeed, so the drain has work to land.
                self._recovery_window_used = True
                return [{"id": 1}]
            return []  # drained
        return await super().fetch(sql, *args)


async def test_a_non_deadline_batch_failure_counts_against_the_sizer_and_raises() -> None:
    """The pin: a repeated non-deadline failure arms the reduced tier.

    The breaker's control signal is an aborted batch, and a batch that
    aborts on a UniqueViolation (or any other transient error the
    deadline family does not name) aborts exactly as hard as a cancelled
    one: the drain stops making progress either way, so the same
    failure-threshold contract must count it. Unguarded the sizer never
    heard about these, the tier never armed, and the caller retried the
    same full-size batch forever.
    """
    sizer = _RecordingSizer()  # default_size 100, divisor 4, threshold 3
    conn = _ScriptedConn(
        fail_other_fetches_with=asyncpg.exceptions.UniqueViolationError("duplicate key")
    )

    for _ in range(3):
        with pytest.raises(asyncpg.exceptions.UniqueViolationError):
            await _run_prune_batch(
                conn,  # type: ignore[arg-type]  # Why: the duck-typed ConnLike the machinery consumes
                "DELETE FROM jobs WHERE id = ANY($1)",
                [1],
                statement_timeout_ms=500,
                sweep_name="prune",
                sizer=sizer,
            )

    assert sizer.timeouts == 3, (
        "every repeated batch failure must count against the breaker: with "
        "only deadline errors counted, an unknown failure mode re-runs the "
        "same full-size batch forever with the tier never arming"
    )
    assert sizer.successes == 0
    assert sizer.effective_size() == 25, (
        "after the failure threshold the reduced tier must be latched: the "
        "reduced tier is the safety net for the next unknown prune failure mode"
    )


async def test_a_non_deadline_archive_write_failure_counts_against_the_sizer() -> None:
    """Same contract on the archive variant, failing the write arm: the
    writer-window lock and candidate window answer, the lock-bearing write
    raises, and that abort is the breaker's signal too (one batch)."""

    sizer = _RecordingSizer()
    conn = _WriteViolatesNTimes(fail_times=3)

    for _ in range(3):
        with pytest.raises(asyncpg.exceptions.UniqueViolationError):
            await _run_prune_archive_batch(
                conn,  # type: ignore[arg-type]
                schema="taskq",
                candidate_sql="SELECT id FROM jobs WHERE status = $1",
                write_sql="DELETE FROM jobs WHERE id = ANY($3)",
                status="succeeded",
                retention=timedelta(days=1),
                size=100,
                archive_interval=timedelta(days=30),
                actor=None,
                statement_timeout_ms=500,
                sweep_name="prune",
                sizer=sizer,
            )

    assert sizer.timeouts == 3
    assert sizer.successes == 0
    assert sizer.effective_size() == 25, (
        "the archive variant must arm the same reduced tier on the same "
        "repeated non-deadline failure"
    )


async def test_a_transaction_timeout_abort_lands_in_the_deadline_family(
    unexpected_error_reader: InMemoryMetricReader,
) -> None:
    """A batch killed by its own cumulative ``transaction_timeout`` counts as a
    deadline, not as an infrastructure surprise.

    PostgreSQL makes 25P04 FATAL: the server closes the socket, so the batch
    sees a connection error and the timeout only as its cause. Classifying by
    raised type alone would put it on the unexpected-error counter (or nowhere,
    for the backend sweeps) and leave ``sweep_timeouts`` blind to the one event
    that says the batch outlived its own bound - so the class test follows the
    cause chain, and this abort is accounted exactly like a 57014.
    """
    sizer = _RecordingSizer()

    class _WriteTimesOut(_ScriptedConn):
        async def fetch(self, sql: str, *args: object) -> Sequence[dict[str, Any]]:
            if (
                "current_setting(" not in sql
                and "ORDER BY finished_at" not in sql
                and not _is_catalog_probe(sql)
            ):
                # The shape asyncpg raises: the socket died with the server's
                # FATAL error preserved as the cause of the connection error.
                try:
                    raise asyncpg.TransactionTimeoutError(
                        "terminating connection due to transaction timeout"
                    )
                except asyncpg.TransactionTimeoutError as timeout:
                    raise asyncpg.ConnectionDoesNotExistError(
                        "connection was closed in the middle of operation"
                    ) from timeout
            return await super().fetch(sql, *args)

    conn = _WriteTimesOut(candidate_windows={"succeeded": [[{"id": 1}]]})

    with pytest.raises(asyncpg.ConnectionDoesNotExistError):
        await prune_terminal_jobs(
            conn,  # type: ignore[arg-type]
            retention_per_status={"succeeded": timedelta(days=1)},
            archive_retention=timedelta(days=30),
            schema="taskq",
            sizer=sizer,
        )

    assert sizer.timeouts == 1, (
        "the batch's cumulative bound firing must count against the breaker "
        "like every other aborted batch"
    )
    assert _unexpected_error_count(unexpected_error_reader, "prune") == 0, (
        "a transaction-timeout abort is the deadline family; counting it as "
        "unexpected hides it from sweep_timeouts and mismeasures one event twice"
    )


async def test_a_transaction_timeout_during_commit_counts_against_the_sizer(
    unexpected_error_reader: InMemoryMetricReader,
) -> None:
    """The cumulative timer can fire after the body's last statement.

    Restore and COMMIT are inside the bounded batch too. Their 25P04 must
    reach the same breaker accounting as a body timeout; otherwise repeated
    exit-path kills never latch the reduced batch tier.
    """

    class _CommitTimesOut(_ScriptedConn):
        def __init__(self, **kwargs: Any) -> None:
            super().__init__(**kwargs)
            self.closed = False

        def is_closed(self) -> bool:
            return self.closed

        def transaction(self) -> _ScriptedTransaction:
            outer = self

            class _Tx(_ScriptedTransaction):
                async def commit(self) -> None:
                    outer.closed = True
                    try:
                        raise asyncpg.TransactionTimeoutError(
                            "terminating connection due to transaction timeout"
                        )
                    except asyncpg.TransactionTimeoutError as timeout:
                        raise asyncpg.ConnectionDoesNotExistError(
                            "connection was closed during commit"
                        ) from timeout

            return _Tx()

    conn = _CommitTimesOut(candidate_windows={"succeeded": [[{"id": 1}]]})
    sizer = _RecordingSizer()

    with pytest.raises(asyncpg.ConnectionDoesNotExistError):
        await prune_terminal_jobs(
            conn,  # type: ignore[arg-type]
            retention_per_status={"succeeded": timedelta(days=1)},
            archive_retention=timedelta(days=30),
            schema="taskq",
            sizer=sizer,
        )

    assert sizer.timeouts == 1
    assert sizer.successes == 0
    assert _unexpected_error_count(unexpected_error_reader, "prune") == 0


async def test_a_deadline_failure_stays_off_the_unexpected_error_counter(
    unexpected_error_reader: InMemoryMetricReader,
) -> None:
    """The classification control: the deadline family belongs on
    ``sweep_timeouts`` (the loops record it), not on the unexpected-error
    counter - one failure, one counter, no double counting."""
    sizer = _RecordingSizer()

    class _WriteCancels(_ScriptedConn):
        async def fetch(self, sql: str, *args: object) -> Sequence[dict[str, Any]]:
            if (
                "current_setting(" not in sql
                and "ORDER BY finished_at" not in sql
                and not _is_catalog_probe(sql)
            ):
                raise asyncpg.QueryCanceledError("statement_timeout")  # the archive write
            return await super().fetch(sql, *args)

    conn = _WriteCancels(candidate_windows={"succeeded": [[{"id": 1}]]})

    with pytest.raises(asyncpg.QueryCanceledError):
        await prune_terminal_jobs(
            conn,  # type: ignore[arg-type]
            retention_per_status={"succeeded": timedelta(days=1)},
            archive_retention=timedelta(days=30),
            schema="taskq",
            sizer=sizer,
        )

    assert sizer.timeouts == 1
    assert _unexpected_error_count(unexpected_error_reader, "prune") == 0, (
        "a deadline-family abort is already counted on sweep_timeouts; "
        "counting it again as unexpected would double-count one failure"
    )


async def test_expected_archive_compatibility_miss_retries_without_breaker_accounting(
    unexpected_error_reader: InMemoryMetricReader,
) -> None:
    """An execution-time archive compatibility miss still retries cleanly
    without arming the breaker or counting as an unexpected sweep error."""

    class _WriteMissesOnce(_ScriptedConn):
        def __init__(self) -> None:
            super().__init__(
                candidate_windows={"failed": [[{"id": 1}], [{"id": 1}]]},
                write_rows={"failed": [{"actor": "email", "status": "failed", "cnt": 1}]},
                catalog_rows=_old_shape_catalog_rows(),
            )
            self.write_attempts = 0

        async def fetch(self, sql: str, *args: object) -> Sequence[dict[str, Any]]:
            if (
                "current_setting(" not in sql
                and "ORDER BY finished_at" not in sql
                and not _is_catalog_probe(sql)
            ):
                self.write_attempts += 1
                if self.write_attempts == 1:
                    raise asyncpg.UndefinedColumnError(
                        'column "budget_paused" of relation "jobs_archive" does not exist'
                    )
            return await super().fetch(sql, *args)

    conn = _WriteMissesOnce()
    sizer = _RecordingSizer()
    result = await prune_terminal_jobs(
        conn,  # type: ignore[arg-type]
        retention_per_status={"failed": timedelta(days=1)},
        archive_retention=timedelta(days=30),
        schema="taskq",
        sizer=sizer,
    )

    assert result.total_deleted == 1
    assert conn.write_attempts == 2, "the compatibility miss must retry with a narrower shape"
    assert sizer.timeouts == 0, "an expected compatibility miss must not arm the breaker"
    assert _unexpected_error_count(unexpected_error_reader, "prune") == 0


async def test_archive_compatibility_retry_honors_a_closed_drain_gate() -> None:
    """A compatibility miss is another batch boundary: once the drain gate
    closes, the runner must not probe and commit a narrower retry shape."""

    class _WriteMissesOnce(_ScriptedConn):
        def __init__(self) -> None:
            super().__init__(
                candidate_windows={"failed": [[{"id": 1}], [{"id": 1}]]},
                write_rows={"failed": [{"actor": "email", "status": "failed", "cnt": 1}]},
                catalog_rows=_old_shape_catalog_rows(),
            )
            self.missed = False

        async def fetch(self, sql: str, *args: object) -> Sequence[dict[str, Any]]:
            if (
                "current_setting(" not in sql
                and "ORDER BY finished_at" not in sql
                and not _is_catalog_probe(sql)
                and not self.missed
            ):
                self.missed = True
                gate_open[0] = False
                raise asyncpg.UndefinedColumnError(
                    'column "budget_paused" of relation "jobs_archive" does not exist'
                )
            return await super().fetch(sql, *args)

    gate_open = [True]
    conn = _WriteMissesOnce()
    result = await prune_terminal_jobs(
        conn,  # type: ignore[arg-type]
        retention_per_status={"failed": timedelta(days=1)},
        archive_retention=timedelta(days=30),
        schema="taskq",
        drain_gate=lambda: gate_open[0],
    )

    assert result.total_deleted == 0, "a closed gate must stop the compatibility retry"
    assert result.by_status == {}
    assert result.exhausted is False


def _old_shape_catalog_rows() -> list[dict[str, Any]]:
    optional_without_budget = {"required_worker_schema", "run_epoch", "queue_override"}
    columns = [c for c in COPY_FROM_COLUMNS if c not in optional_without_budget]
    rows = [
        {"relname": relation, "attname": column}
        for relation in ("jobs", "jobs_archive")
        for column in columns
    ]
    rows.extend({"relname": relation, "attname": "id"} for relation in ("wf_edge", "wf_outbox"))
    return rows


async def test_an_unexpected_prune_batch_error_is_counted_on_the_metric_plane(
    unexpected_error_reader: InMemoryMetricReader,
) -> None:
    """A non-deadline prune batch failure must surface on a counter.

    The deadline family has ``sweep_timeouts``; an archive
    UniqueViolation-class error has its own counter - without it the prune loop
    logs, backs off, and retries, and every metric reads healthy while
    the drain silently stops. The counter names the sweep and fires
    on the failure path, so a silent stoppage can never be invisible again.
    """
    sizer = SweepBatchSizer(default_size=4, divisor=4, failure_threshold=3, window_secs=600.0)
    conn = _WriteViolatesNTimes(fail_times=10**9)

    async def one_attempt() -> None:
        await prune_terminal_jobs(
            conn,  # type: ignore[arg-type]
            retention_per_status={"failed": timedelta(days=1)},
            archive_retention=timedelta(days=30),
            schema="taskq",
            sizer=sizer,
        )

    for _ in range(3):
        with pytest.raises(asyncpg.exceptions.UniqueViolationError):
            await one_attempt()

    assert _unexpected_error_count(unexpected_error_reader, "prune") == 3, (
        "a non-deadline prune batch failure emitted no metric naming it - "
        "the loop logs and retries, so a metrics-only operator watched a "
        "stopped drain read healthy"
    )


async def test_repeated_non_deadline_failures_land_the_drain_at_the_reduced_tier() -> None:
    """The end-to-end shape #358's class of incident needed: repeated
    non-deadline write failures arm the tier, the next attempt runs
    batch_size=1, and the drain completes.

    The sizer is the caller's (the loop keeps one across attempts, the
    latch outlives a failed attempt), so this drives
    ``prune_terminal_jobs`` the way ``_prune_loop`` retries it: three
    failed attempts at the default tier, then the drain converges at the
    reduced one."""
    sizer = SweepBatchSizer(default_size=4, divisor=4, failure_threshold=3, window_secs=600.0)
    conn = _WriteViolatesNTimes(
        fail_times=3,
        write_rows={"failed": [{"actor": "email", "status": "failed", "cnt": 1}]},
    )

    async def one_attempt() -> None:
        await prune_terminal_jobs(
            conn,  # type: ignore[arg-type]
            retention_per_status={"failed": timedelta(days=1)},
            archive_retention=timedelta(days=30),
            schema="taskq",
            sizer=sizer,
        )

    for _ in range(3):
        with pytest.raises(asyncpg.exceptions.UniqueViolationError):
            await one_attempt()

    assert sizer.effective_size() == 1, (
        "three consecutive non-deadline batch failures must latch the "
        "reduced tier (4 // 4) before the next attempt"
    )

    result = await prune_terminal_jobs(
        conn,  # type: ignore[arg-type]
        retention_per_status={"failed": timedelta(days=1)},
        archive_retention=timedelta(days=30),
        schema="taskq",
        sizer=sizer,
    )

    assert conn.candidate_sizes[-1] == 1, (
        f"the completing drain must run its windows at the reduced tier 1, "
        f"ran {[int(s) for s in conn.candidate_sizes]}"
    )
    assert result.total_deleted == 1, (
        "the reduced-tier batch must actually complete: the tier is a "
        "ceiling the drain still drains under, not a stall"
    )


async def test_prune_terminal_jobs_populates_configured_tier_cache_and_canonical_metrics(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Driving prune_terminal_jobs with a latched sizer and OTel disabled
    populates both the used and configured batch-size caches so
    maintenance_health reports degraded, and emits canonical duration and
    committed-prefix row metrics under sweep_name='prune'."""
    import taskq.obs._otel as otel_mod
    from taskq.settings import WorkerSettings
    from taskq.testing.otel import counter_data_points, histogram_points, setup_meter
    from taskq.worker.health import maintenance_health

    reader = setup_meter(monkeypatch)
    monkeypatch.setattr(otel_mod, "_otel_enabled", False)
    monkeypatch.setattr(otel_mod, "_sweep_success_cache", {})
    monkeypatch.setattr(otel_mod, "_sweep_success_monotonic_cache", {})
    monkeypatch.setattr(otel_mod, "_sweep_batch_size_cache", {})
    monkeypatch.setattr(otel_mod, "_sweep_batch_size_configured_cache", {})

    sizer = SweepBatchSizer(default_size=10000, divisor=4, failure_threshold=3, window_secs=600.0)
    for _ in range(3):
        sizer.on_timeout()
    assert sizer.effective_size() == 2500

    class _PartialAbortConn(_ScriptedConn):
        """Commits one 2500-row batch, then aborts the follow-up batch."""

        def __init__(self) -> None:
            super().__init__(
                candidate_windows={
                    "succeeded": [
                        [{"id": 1}],
                        [{"id": 2}],
                    ]
                },
                write_rows={
                    "succeeded": [{"actor": "email", "status": "succeeded", "cnt": 2500}],
                },
            )
            self._write_calls = 0

        async def fetch(self, sql: str, *args: object) -> Sequence[dict[str, Any]]:
            if (
                "current_setting(" not in sql
                and "ORDER BY finished_at" not in sql
                and not _is_catalog_probe(sql)
            ):
                self._write_calls += 1
                if self._write_calls == 2:
                    raise asyncpg.QueryCanceledError("statement timeout on second batch")
            return await super().fetch(sql, *args)

    conn = _PartialAbortConn()
    with pytest.raises(asyncpg.QueryCanceledError):
        await prune_terminal_jobs(
            conn,  # type: ignore[arg-type]
            retention_per_status={"succeeded": timedelta(days=1)},
            archive_retention=timedelta(days=30),
            schema="taskq",
            sizer=sizer,
        )

    assert otel_mod._sweep_batch_size_cache["prune"] == 2500  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._sweep_batch_size_configured_cache["prune"] == 10000  # pyright: ignore[reportPrivateUsage]

    settings = WorkerSettings.load_from_dict(
        {"TASKQ_PG_DSN": "postgresql://taskq:taskq@127.0.0.1:1/taskq"},
        validate=False,
    )
    health = maintenance_health(settings)
    assert health["degraded"] is True, f"expected degraded health view, got {health!r}"
    assert any("sweep=prune" in reason for reason in health["reasons"]), (
        f"expected prune batch-size degradation reason, got {health['reasons']!r}"
    )

    durations = [
        point
        for point in histogram_points(reader, "taskq.maintenance_leader.sweep_duration_ms")
        if point.attributes == {"sweep_name": "prune"}
    ]
    assert len(durations) == 1 and durations[0].count == 1
    row_points = [
        point
        for point in counter_data_points(reader, "taskq.maintenance_leader.sweep_rows")
        if point.attributes == {"sweep_name": "prune"}
    ]
    assert len(row_points) == 1 and row_points[0].value == 2500


async def test_archive_expiry_sweep_emits_canonical_duration_and_committed_rows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """archive_expiry_sweep emits canonical sweep_duration_ms on every exit
    and sweep_rows for committed rows (omitting a fabricated zero on
    first-batch failure)."""
    from taskq.testing.otel import counter_data_points, histogram_points, setup_meter

    reader = setup_meter(monkeypatch)

    class _ExpiryConn(_ScriptedConn):
        def __init__(self, responses: list[Sequence[dict[str, Any]] | BaseException]) -> None:
            super().__init__()
            self._responses = list(responses)

        async def fetch(self, sql: str, *args: object) -> Sequence[dict[str, Any]]:
            if "current_setting(" in sql:
                return await super().fetch(sql, *args)
            if "pg_catalog.pg_constraint" in sql:
                return [
                    {
                        "has_parent_fk": True,
                        "has_triple_key": False,
                        "parent_recovery_copies": [],
                    }
                ]
            if "pg_extension" in sql:
                return []
            if "AS remaining" in sql:
                return [{"remaining": False}]
            if "DELETE FROM" not in sql:
                return []
            nxt = self._responses.pop(0)
            if isinstance(nxt, BaseException):
                raise nxt
            return nxt

    # Failure before first commit: duration recorded, no zero-row sample.
    fail_conn = _ExpiryConn([asyncpg.QueryCanceledError("statement timeout")])
    with pytest.raises(asyncpg.QueryCanceledError):
        await archive_expiry_sweep(fail_conn, batch_size=10, schema="taskq")  # type: ignore[arg-type]

    durations = [
        point
        for point in histogram_points(reader, "taskq.maintenance_leader.sweep_duration_ms")
        if point.attributes == {"sweep_name": "archive_expiry"}
    ]
    assert len(durations) == 1 and durations[0].count == 1
    assert [
        point
        for point in counter_data_points(reader, "taskq.maintenance_leader.sweep_rows")
        if point.attributes == {"sweep_name": "archive_expiry"}
    ] == []

    # Partial drain that commits 10 rows then fails: records duration and 10 rows.
    partial_conn = _ExpiryConn(
        [
            [{"status": "succeeded", "cnt": 10}],
            asyncpg.QueryCanceledError("statement timeout"),
        ]
    )
    with pytest.raises(asyncpg.QueryCanceledError):
        await archive_expiry_sweep(partial_conn, batch_size=10, schema="taskq")  # type: ignore[arg-type]

    durations_after = [
        point
        for point in histogram_points(reader, "taskq.maintenance_leader.sweep_duration_ms")
        if point.attributes == {"sweep_name": "archive_expiry"}
    ]
    assert sum(int(p.count) for p in durations_after) == 2
    row_points = [
        point
        for point in counter_data_points(reader, "taskq.maintenance_leader.sweep_rows")
        if point.attributes == {"sweep_name": "archive_expiry"}
    ]
    assert sum(int(p.value) for p in row_points) == 10


async def test_archive_expiry_retries_a_zero_row_batch_while_expired_rows_remain() -> None:
    """A zero-row compressed first batch is not treated as drained while the
    existence probe still sees expired parents; the next batch finishes the day."""
    conn = _FakeConnForPrune(
        batch_rows=[[], [_FakeRecord({"status": "succeeded", "cnt": 5})]],
        expiry_remaining_sequence=[True, False],
    )

    result = await archive_expiry_sweep(conn, batch_size=10, schema="taskq")  # type: ignore[arg-type]

    assert result.total_deleted == 5
    assert result.exhausted is True
    expiry_calls = [sql for sql, _ in conn.fetch_calls if "WITH expired AS MATERIALIZED" in sql]
    assert len(expiry_calls) == 2, "the zero-row batch must retry, not terminate"
    remaining_calls = [sql for sql, _ in conn.fetch_calls if "AS remaining" in sql]
    assert len(remaining_calls) == 2


async def test_archive_expiry_rechecks_drain_gate_before_remaining_read() -> None:
    """A short parent batch is a batch boundary: demotion or stop must close
    the gate before the separate remaining-rows transaction starts."""
    conn = _FakeConnForPrune(
        batch_rows=[[_FakeRecord({"status": "succeeded", "cnt": 1})]],
        expiry_remaining=True,
    )
    gate_answers = iter([True, False])

    result = await archive_expiry_sweep(  # type: ignore[arg-type]
        conn,
        batch_size=10,
        schema="taskq",
        drain_gate=lambda: next(gate_answers),
    )

    assert result.exhausted is False
    assert not any("AS remaining" in sql for sql, _ in conn.fetch_calls)


async def test_archive_expiry_rechecks_drain_gate_before_orphan_policy_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The remaining-rows read is also a boundary: a cut there must not start
    the no-FK orphan phase's policy probe."""

    async def _unexpected_policy_read(*args: object, **kwargs: object) -> RetentionPolicyProbe:
        raise AssertionError("the orphan policy read started after the drain gate closed")

    monkeypatch.setattr(
        leader_shared_mod, "probe_retention_policy_with_availability", _unexpected_policy_read
    )
    deleted = new_uuid()
    conn = _FakeConnForPrune(
        batch_rows=[
            # The no-FK batch's candidate window, then its guarded parent
            # delete: one parent deleted against a window of one.
            [_FakeRecord({"id": deleted})],
            [_FakeRecord({"id": deleted, "status": "succeeded"})],
        ],
        archive_attempts_fk=False,
        expiry_remaining=False,
    )
    gate_answers = iter([True, True, False])

    result = await archive_expiry_sweep(  # type: ignore[arg-type]
        conn,
        batch_size=10,
        schema="taskq",
        drain_gate=lambda: next(gate_answers),
    )

    assert result.exhausted is False
    assert any("AS remaining" in sql for sql, _ in conn.fetch_calls)


async def test_archive_expiry_no_fk_batch_drains_attempts_bounded_before_parents() -> None:
    """On a no-FK schema one bounded batch windows expired parents, drains
    their attempts row-bounded by the batch size with no started_at floor,
    and deletes only attempt-free parents - in that order, one transaction."""

    class _SequencedConn(_FakeConnForPrune):
        """Records the parent-phase statement order across fetch/execute."""

        def __init__(self, **kwargs: Any) -> None:
            super().__init__(**kwargs)
            self.parent_phase: list[str] = []

        async def fetch(self, sql: str, *args: object) -> list[Any]:
            if "ORDER BY expire_at" in sql and "WITH" not in sql:
                self.parent_phase.append("window")
            elif "remaining_attempts AS MATERIALIZED" in sql:
                self.parent_phase.append("parent_delete")
            return await super().fetch(sql, *args)

        async def execute(self, sql: str, *args: object) -> str:
            if "WITH doomed AS MATERIALIZED" in sql:
                self.parent_phase.append("attempt_drain")
            return await super().execute(sql, *args)

    parent_one = new_uuid()
    parent_two = new_uuid()
    conn = _SequencedConn(
        batch_rows=[
            # One no-FK batch consumes two scripted answers in order: the
            # candidate window's ids, then the guarded parent delete's rows.
            [_FakeRecord({"id": parent_one}), _FakeRecord({"id": parent_two})],
            [
                _FakeRecord({"id": parent_one, "status": "succeeded"}),
                _FakeRecord({"id": parent_two, "status": "failed"}),
            ],
        ],
        archive_attempts_fk=False,
    )

    result = await archive_expiry_sweep(conn, batch_size=10, schema="taskq")  # type: ignore[arg-type]

    assert result.total_deleted == 2
    assert result.by_status == {"succeeded": 1, "failed": 1}
    assert result.exhausted is True
    assert conn.parent_phase == ["window", "attempt_drain", "parent_delete"]

    window_calls = [
        (sql, args)
        for sql, args in conn.fetch_calls
        if "ORDER BY expire_at" in sql and "WITH" not in sql
    ]
    assert len(window_calls) == 1
    assert window_calls[0][1] == (10,)

    attempt_drains = [
        (sql, args) for sql, args in conn.execute_calls if "WITH doomed AS MATERIALIZED" in sql
    ]
    assert len(attempt_drains) == 1, "the batch must drain the windowed parents' attempts"
    drain_sql, drain_args = attempt_drains[0]
    assert "started_at >=" not in drain_sql, "the drain carries no started_at floor"
    assert "LIMIT $2" in drain_sql
    assert list(drain_args[0]) == [parent_one, parent_two]  # type: ignore[arg-type]
    assert drain_args[1] == 10, "the drain is row-bounded by the batch size"

    delete_calls = [
        (sql, args) for sql, args in conn.fetch_calls if "remaining_attempts AS MATERIALIZED" in sql
    ]
    assert len(delete_calls) == 1
    delete_sql, delete_args = delete_calls[0]
    assert "NOT EXISTS" in delete_sql, "the parent delete only removes attempt-free parents"
    assert "expire_at < statement_timestamp()" in delete_sql, "the delete re-verifies expiry"
    assert "CROSS JOIN LATERAL" in delete_sql, (
        "the attempt-free guard probes per windowed parent id down the "
        "leading unique key instead of scanning the attempts population"
    )
    assert list(delete_args[0]) == [parent_one, parent_two]  # type: ignore[arg-type]


async def test_archive_expiry_automatic_orphan_phase_advances_its_keyset_cursor() -> None:
    """The automatic orphan phase keyset-scans attempt slices and deletes only
    the orphan rows, advancing the cursor to each full slice's last key."""
    first_job = new_uuid()
    second_job = new_uuid()
    kept_job = new_uuid()
    conn = _FakeConnForPrune(
        batch_rows=[[]],
        archive_attempts_fk=False,
        present_parent_ids={kept_job},
        orphan_slices=[
            [
                _FakeRecord({"job_id": first_job, "attempt": 1}),
                _FakeRecord({"job_id": second_job, "attempt": 2}),
                _FakeRecord({"job_id": kept_job, "attempt": 1}),
            ],
            [_FakeRecord({"job_id": kept_job, "attempt": 1})],
        ],
    )

    result = await archive_expiry_sweep(conn, batch_size=2, schema="taskq")  # type: ignore[arg-type]

    assert result.exhausted is True
    slice_calls = [
        (sql, args)
        for sql, args in conn.fetch_calls
        if "ORDER BY job_id" in sql and "job_attempts_archive" in sql
    ]
    assert len(slice_calls) == 2
    assert list(slice_calls[0][1][:2]) == [UUID(int=0), -32768]
    assert slice_calls[0][1][2] == 3
    assert list(slice_calls[1][1][:2]) == [second_job, 2]
    assert slice_calls[1][1][2] == 3
    orphan_deletes = [args for sql, args in conn.fetch_calls if "USING unnest(" in sql]
    assert len(orphan_deletes) == 1
    assert list(orphan_deletes[0][0]) == [first_job, second_job]  # type: ignore[arg-type]


async def test_archive_expiry_automatic_orphan_phase_honors_a_policy_floor(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An armed job_attempts_archive policy bounds the automatic orphan slice
    to started_at >= horizon on the hypertable triple-key shape, while the
    parent probe keeps its own two-sided window (never clamped up to the
    floor, so a horizon-straddling live parent stays reachable) and the
    delete guard stays floor-free and exact."""
    floor = datetime(2025, 1, 1, tzinfo=UTC)

    async def _probe(*args: object, **kwargs: object) -> RetentionPolicyProbe:
        del args, kwargs
        return RetentionPolicyProbe(horizon=floor, ambiguous=False)

    monkeypatch.setattr(leader_shared_mod, "probe_retention_policy_with_availability", _probe)
    conn = _FakeConnForPrune(
        batch_rows=[[]],
        archive_attempts_fk=False,
        archive_attempts_triple_key=True,
        orphan_slices=[[_FakeRecord({"job_id": new_uuid(), "attempt": 1, "started_at": floor})]],
    )

    result = await archive_expiry_sweep(conn, batch_size=10, schema="taskq")  # type: ignore[arg-type]

    assert result.exhausted is True
    slice_calls = [
        (sql, args)
        for sql, args in conn.fetch_calls
        if "ORDER BY job_id" in sql and "job_attempts_archive" in sql
    ]
    assert len(slice_calls) == 1
    assert "started_at >= $4::timestamptz" in slice_calls[0][0]
    assert slice_calls[0][1][3] == floor
    parent_probes = [
        (sql, args)
        for sql, args in conn.fetch_calls
        if "SELECT p.id AS id FROM" in sql and "jobs_archive p WHERE p.id = ANY" in sql
    ]
    assert len(parent_probes) == 1
    probe_sql, probe_args = parent_probes[0]
    assert "p.finished_at >= $2::timestamptz AND p.finished_at <= $3::timestamptz" in probe_sql
    assert probe_args[1] == floor - leader_shared_mod._ORPHAN_PARENT_PROBE_LOW_SLACK  # pyright: ignore[reportPrivateUsage]  # Why: the probe window is the production derivation, not a restated arithmetic.
    assert probe_args[2] == floor + leader_shared_mod._ORPHAN_PARENT_PROBE_HIGH_SLACK  # pyright: ignore[reportPrivateUsage]  # Why: same.
    orphan_deletes = [(sql, args) for sql, args in conn.fetch_calls if "USING unnest(" in sql]
    assert len(orphan_deletes) == 1
    delete_sql, delete_args = orphan_deletes[0]
    assert "NOT EXISTS" in delete_sql
    assert "present_parents AS MATERIALIZED" in delete_sql
    assert "finished_at >=" not in delete_sql, (
        "the destructive guard must carry no finished_at bound: no SQL "
        "predicate can prove a candidate parentless while excluding chunks"
    )
    assert len(delete_args) == 3, (
        f"the triple-key delete binds keys only (job ids, attempts, started "
        f"at stamps), no floor: {delete_args!r}"
    )


async def test_archive_expiry_reprobes_foreign_key_before_orphan_phase() -> None:
    """A foreign key removed after the last parent batch must not suppress cleanup."""

    class _DropForeignKeyAfterParentDrain(_FakeConnForPrune):
        async def fetch(self, sql: str, *args: object) -> list[Any]:
            if "AS remaining" in sql:
                self.archive_attempts_fk = False
                self.archive_attempts_triple_key = True
            return await super().fetch(sql, *args)

    orphan_job = new_uuid()
    conn = _DropForeignKeyAfterParentDrain(
        batch_rows=[[]],
        archive_attempts_fk=True,
        orphan_slices=[
            [
                _FakeRecord(
                    {
                        "job_id": orphan_job,
                        "attempt": 1,
                        "started_at": datetime.now(UTC),
                    }
                )
            ]
        ],
    )

    result = await archive_expiry_sweep(conn, batch_size=10, schema="taskq")  # type: ignore[arg-type]

    assert result.exhausted is True
    slice_calls = [
        sql
        for sql, _ in conn.fetch_calls
        if "ORDER BY job_id" in sql and "job_attempts_archive" in sql
    ]
    assert len(slice_calls) == 1, "the current no-FK shape must start the orphan phase"


async def test_archive_expiry_reprobes_attempt_key_before_policy_bounded_cleanup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Conversion can add the hypertable key while the policy read is in flight.

    The parent batch's no-FK shape is then stale: the automatic cleanup must
    use the key that exists when it starts, not pair-key pagination with a
    policy floor (which is valid only on the triple-key shape).
    """
    floor = datetime(2025, 1, 1, tzinfo=UTC)

    class _ConversionTrackingConn(_FakeConnForPrune):
        def __init__(self) -> None:
            super().__init__(
                batch_rows=[[]],
                archive_attempts_fk=False,
                archive_attempts_triple_key=False,
                orphan_slices=[[]],
            )
            self.parent_drain_finished = False
            self.shape_lock_acquired = False

        async def execute(self, sql: str, *args: object) -> str:
            if sql.lstrip().upper().startswith("LOCK TABLE"):
                self.shape_lock_acquired = True
            return await super().execute(sql, *args)

        async def fetch(self, sql: str, *args: object) -> list[Any]:
            if "AS remaining" in sql:
                self.parent_drain_finished = True
                self.shape_lock_acquired = False
            if "pg_catalog.pg_constraint" in sql and self.parent_drain_finished:
                assert self.shape_lock_acquired, "the orphan shape read escaped its table lock"
            return await super().fetch(sql, *args)

    conn = _ConversionTrackingConn()

    async def _probe(*args: object, **kwargs: object) -> RetentionPolicyProbe:
        del args, kwargs
        assert conn.shape_lock_acquired, "the orphan policy read escaped its table lock"
        conn.archive_attempts_triple_key = True
        return RetentionPolicyProbe(horizon=floor, ambiguous=False)

    monkeypatch.setattr(leader_shared_mod, "probe_retention_policy_with_availability", _probe)

    result = await archive_expiry_sweep(conn, batch_size=10, schema="taskq")  # type: ignore[arg-type]

    assert result.exhausted is True
    slice_calls = [
        (sql, args)
        for sql, args in conn.fetch_calls
        if "ORDER BY job_id" in sql and "job_attempts_archive" in sql
    ]
    assert len(slice_calls) == 1
    assert "ORDER BY job_id, attempt, started_at" in slice_calls[0][0]
    assert slice_calls[0][1][3] == floor


async def test_archive_expiry_ambiguous_orphan_policy_executes_no_orphan_delete(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An ambiguous policy probe fails closed: zero automatic orphan DELETEs
    are issued and the archive-expiry day latch is not blocked."""

    async def _probe(*args: object, **kwargs: object) -> RetentionPolicyProbe:
        del args, kwargs
        return RetentionPolicyProbe(ambiguous=True)

    monkeypatch.setattr(leader_shared_mod, "probe_retention_policy_with_availability", _probe)
    conn = _FakeConnForPrune(
        batch_rows=[[]],
        archive_attempts_fk=False,
        orphan_slices=[[_FakeRecord({"job_id": new_uuid(), "attempt": 1})]],
    )

    with structlog.testing.capture_logs() as captured:
        result = await archive_expiry_sweep(conn, batch_size=10, schema="taskq")  # type: ignore[arg-type]

    assert result.exhausted is True
    assert not any("ORDER BY job_id" in sql for sql, _ in conn.fetch_calls)
    assert not any("USING unnest(" in sql for sql, _ in conn.fetch_calls)
    assert not any(
        "job_attempts_archive" in sql and sql.lstrip().upper().startswith("DELETE")
        for sql, _ in conn.execute_calls
    )
    assert any(event.get("event") == "archive-orphan-policy-probe-ambiguous" for event in captured)


async def test_archive_expiry_orphan_phase_cap_does_not_block_exhaustion(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(leader_shared_mod, "_ORPHAN_DRAIN_MAX_ATTEMPTS", 1)
    conn = _FakeConnForPrune(
        batch_rows=[[]],
        archive_attempts_fk=False,
        orphan_slices=[
            [
                _FakeRecord({"job_id": new_uuid(), "attempt": 1}),
                _FakeRecord({"job_id": new_uuid(), "attempt": 1}),
            ]
        ],
    )

    with structlog.testing.capture_logs() as captured:
        result = await archive_expiry_sweep(conn, batch_size=1, schema="taskq")  # type: ignore[arg-type]

    assert result.exhausted is True
    assert any(event.get("event") == "archive-orphan-cleanup-capped" for event in captured)


async def test_cleanup_orphan_archive_attempts_runs_full_range_standalone() -> None:
    """The standalone helper deletes orphan keys in bounded slices without
    consulting the retention-policy probe or applying a floor."""
    orphan_job = new_uuid()
    conn = _FakeConnForPrune(
        archive_attempts_fk=False,
        orphan_slices=[[_FakeRecord({"job_id": orphan_job, "attempt": 1})]],
    )

    deleted = await cleanup_orphan_archive_attempts(conn, batch_size=10, schema="taskq")  # type: ignore[arg-type]

    assert deleted == 1
    assert not any("pg_extension" in sql for sql, _ in conn.fetch_calls)
    assert not any("timescaledb_information" in sql for sql, _ in conn.fetch_calls)
    slice_calls = [
        (sql, args)
        for sql, args in conn.fetch_calls
        if "ORDER BY job_id" in sql and "job_attempts_archive" in sql
    ]
    assert len(slice_calls) == 1
    assert "started_at >=" not in slice_calls[0][0]


async def test_archive_expiry_orphan_cap_advances_cursor_and_next_run_resumes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A zero-orphan full-cap prefix keeps the day exhausted, advances the
    cursor, and the next run resumes strictly after the last processed key."""
    monkeypatch.setattr(leader_shared_mod, "_ORPHAN_DRAIN_MAX_ATTEMPTS", 1)
    key_one = UUID(int=1)
    key_two = UUID(int=2)
    key_three = UUID(int=3)
    conn = _FakeConnForPrune(
        batch_rows=[[]],
        archive_attempts_fk=False,
        present_parent_ids={key_one, key_two, key_three},
        orphan_slices=[
            [
                _FakeRecord({"job_id": key_one, "attempt": 1}),
                _FakeRecord({"job_id": key_two, "attempt": 1}),
                _FakeRecord({"job_id": key_three, "attempt": 1}),
            ],
            [_FakeRecord({"job_id": key_three, "attempt": 1})],
        ],
    )
    progress = _OrphanScanProgress()

    with structlog.testing.capture_logs() as captured:
        first = await _archive_expiry_sweep_with_progress(  # type: ignore[arg-type]
            conn, batch_size=2, schema="taskq", orphan_progress=progress
        )

    assert first.exhausted is True
    assert progress.cursor_job_id == key_two
    assert progress.cursor_attempt == 1
    assert any(event.get("event") == "archive-orphan-cleanup-capped" for event in captured)
    slice_calls = [
        (sql, args)
        for sql, args in conn.fetch_calls
        if "ORDER BY job_id" in sql and "job_attempts_archive" in sql
    ]
    assert len(slice_calls) == 1
    assert list(slice_calls[0][1][:2]) == [UUID(int=0), -32768]
    assert slice_calls[0][1][2] == 3

    second = await _archive_expiry_sweep_with_progress(  # type: ignore[arg-type]
        conn, batch_size=2, schema="taskq", orphan_progress=progress
    )

    assert second.exhausted is True
    slice_calls = [
        (sql, args)
        for sql, args in conn.fetch_calls
        if "ORDER BY job_id" in sql and "job_attempts_archive" in sql
    ]
    assert len(slice_calls) == 2
    assert list(slice_calls[1][1][:2]) == [key_two, 1]
    assert slice_calls[1][1][2] == 3
    assert progress.cursor_job_id == UUID(int=0)
    assert progress.cursor_attempt == -32768


async def test_archive_expiry_ambiguous_orphan_probe_preserves_cursor(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def _probe(*args: object, **kwargs: object) -> RetentionPolicyProbe:
        del args, kwargs
        return RetentionPolicyProbe(ambiguous=True)

    monkeypatch.setattr(leader_shared_mod, "probe_retention_policy_with_availability", _probe)
    progress = _OrphanScanProgress(
        cursor_job_id=UUID(int=5),
        cursor_attempt=3,
        has_triple_key=False,
    )
    conn = _FakeConnForPrune(
        batch_rows=[[]],
        archive_attempts_fk=False,
        orphan_slices=[[_FakeRecord({"job_id": new_uuid(), "attempt": 1})]],
    )

    with structlog.testing.capture_logs() as captured:
        result = await _archive_expiry_sweep_with_progress(  # type: ignore[arg-type]
            conn, batch_size=10, schema="taskq", orphan_progress=progress
        )

    assert result.exhausted is True
    assert progress.cursor_job_id == UUID(int=5)
    assert progress.cursor_attempt == 3
    assert not any("ORDER BY job_id" in sql for sql, _ in conn.fetch_calls)
    assert not any("USING unnest(" in sql for sql, _ in conn.fetch_calls)
    assert any(event.get("event") == "archive-orphan-policy-probe-ambiguous" for event in captured)


async def test_archive_expiry_orphan_lookahead_exact_boundary_resets_on_end() -> None:
    progress = _OrphanScanProgress(
        cursor_job_id=UUID(int=7),
        cursor_attempt=2,
        has_triple_key=False,
    )
    conn = _FakeConnForPrune(
        batch_rows=[[]],
        archive_attempts_fk=False,
        present_parent_ids={UUID(int=1), UUID(int=2)},
        orphan_slices=[
            [
                _FakeRecord({"job_id": UUID(int=1), "attempt": 1}),
                _FakeRecord({"job_id": UUID(int=2), "attempt": 1}),
            ]
        ],
    )

    with structlog.testing.capture_logs() as captured:
        result = await _archive_expiry_sweep_with_progress(  # type: ignore[arg-type]
            conn, batch_size=2, schema="taskq", orphan_progress=progress
        )

    assert result.exhausted is True
    assert progress.cursor_job_id == UUID(int=0)
    assert progress.cursor_attempt == -32768
    slice_calls = [
        (sql, args)
        for sql, args in conn.fetch_calls
        if "ORDER BY job_id" in sql and "job_attempts_archive" in sql
    ]
    assert len(slice_calls) == 1
    assert "archive-orphan-cleanup-capped" not in [event.get("event") for event in captured]


async def test_orphan_scan_progress_resets_on_fk_present_shape() -> None:
    progress = _OrphanScanProgress(
        cursor_job_id=UUID(int=7),
        cursor_attempt=2,
        has_triple_key=False,
    )
    conn = _FakeConnForPrune(batch_rows=[[]], archive_attempts_fk=True)

    result = await _archive_expiry_sweep_with_progress(  # type: ignore[arg-type]
        conn, batch_size=10, schema="taskq", orphan_progress=progress
    )

    assert result.exhausted is True
    assert progress.cursor_job_id == UUID(int=0)
    assert progress.cursor_attempt == -32768
    assert progress.has_triple_key is None
    assert progress.floor_horizon is None
    assert not any("ORDER BY job_id" in sql for sql, _ in conn.fetch_calls)


async def test_orphan_scan_progress_resets_on_key_shape_change() -> None:
    started_at = datetime(2025, 1, 1, tzinfo=UTC)
    progress = _OrphanScanProgress(
        cursor_job_id=UUID(int=7),
        cursor_attempt=2,
        has_triple_key=False,
    )
    conn = _FakeConnForPrune(
        batch_rows=[[]],
        archive_attempts_fk=False,
        archive_attempts_triple_key=True,
        orphan_slices=[
            [_FakeRecord({"job_id": UUID(int=9), "attempt": 1, "started_at": started_at})]
        ],
    )

    await _archive_expiry_sweep_with_progress(  # type: ignore[arg-type]
        conn, batch_size=10, schema="taskq", orphan_progress=progress
    )

    slice_calls = [
        (sql, args)
        for sql, args in conn.fetch_calls
        if "ORDER BY job_id" in sql and "job_attempts_archive" in sql
    ]
    assert len(slice_calls) == 1
    assert list(slice_calls[0][1][:2]) == [UUID(int=0), -32768]
    assert slice_calls[0][1][2] == datetime.min.replace(tzinfo=UTC)
    assert progress.has_triple_key is True


async def test_orphan_scan_progress_resets_on_short_slice() -> None:
    progress = _OrphanScanProgress(
        cursor_job_id=UUID(int=7),
        cursor_attempt=2,
        has_triple_key=False,
    )
    conn = _FakeConnForPrune(
        batch_rows=[[]],
        archive_attempts_fk=False,
        present_parent_ids={UUID(int=9)},
        orphan_slices=[[_FakeRecord({"job_id": UUID(int=9), "attempt": 1})]],
    )

    await _archive_expiry_sweep_with_progress(  # type: ignore[arg-type]
        conn, batch_size=10, schema="taskq", orphan_progress=progress
    )

    assert progress.cursor_job_id == UUID(int=0)
    assert progress.cursor_attempt == -32768


async def test_orphan_scan_progress_floor_changes_reset_and_advance_preserves() -> None:
    floor_old = datetime(2025, 1, 1, tzinfo=UTC)
    floor_new = datetime(2025, 2, 1, tzinfo=UTC)
    floor_wider = datetime(2024, 12, 1, tzinfo=UTC)

    def rows_for(base: int, started_at: datetime) -> list[_FakeRecord]:
        return [
            _FakeRecord({"job_id": UUID(int=base + offset), "attempt": 1, "started_at": started_at})
            for offset in range(3)
        ]

    progress = _OrphanScanProgress()
    conn = _FakeConnForPrune(
        archive_attempts_fk=False,
        archive_attempts_triple_key=True,
        orphan_slices=[
            rows_for(10, floor_old),
            rows_for(20, floor_old),
            rows_for(30, floor_new),
            rows_for(40, floor_wider),
            rows_for(50, floor_wider),
        ],
    )

    async def run_with(horizon: datetime | None) -> tuple[object, ...]:
        before = len(conn.fetch_calls)
        outcome = await _drain_orphan_archive_attempts(  # type: ignore[arg-type]
            conn,
            schema="taskq",
            batch_size=2,
            progress=progress,
            max_attempts=1,
            drain_gate=None,
            statement_timeout_ms=1000,
            sizer=None,
            policy_probe=lambda horizon=horizon: _resolved_probe(horizon),
        )
        assert outcome.capped is True
        slices = [
            args
            for sql, args in conn.fetch_calls[before:]
            if "ORDER BY job_id" in sql and "job_attempts_archive" in sql
        ]
        assert len(slices) == 1
        return slices[0]

    async def _resolved_probe(horizon: datetime | None) -> RetentionPolicyProbe:
        return RetentionPolicyProbe(horizon=horizon, ambiguous=False)

    # Clean no-policy run starts at the initial cursor and advances it.
    first_args = await run_with(None)
    assert list(first_args[:2]) == [UUID(int=0), -32768]
    assert first_args[3] == 3
    assert progress.cursor_job_id == UUID(int=11)

    # Floor activation resets the cursor before reading.
    activation_args = await run_with(floor_old)
    assert list(activation_args[:2]) == [UUID(int=0), -32768]
    assert activation_args[3] == floor_old
    assert activation_args[4] == 3
    assert progress.cursor_job_id == UUID(int=21)

    # Advancing the active floor horizon preserves the cursor.
    advance_args = await run_with(floor_new)
    assert list(advance_args[:2]) == [UUID(int=21), 1]
    assert advance_args[2] == floor_old
    assert advance_args[3] == floor_new
    assert progress.cursor_job_id == UUID(int=31)

    # Widening the floor resets the cursor.
    widening_args = await run_with(floor_wider)
    assert list(widening_args[:2]) == [UUID(int=0), -32768]
    assert widening_args[3] == floor_wider
    assert progress.cursor_job_id == UUID(int=41)

    # Removing the floor resets the cursor and drops the floor predicate args.
    removal_args = await run_with(None)
    assert list(removal_args[:2]) == [UUID(int=0), -32768]
    assert removal_args[3] == 3
    assert progress.floor_horizon is None
    assert progress.cursor_job_id == UUID(int=51)


async def test_archive_expiry_orphan_gate_stop_preserves_cursor_and_non_exhaustion() -> None:
    key_one = UUID(int=1)
    key_two = UUID(int=2)
    key_three = UUID(int=3)
    conn = _FakeConnForPrune(
        batch_rows=[[]],
        archive_attempts_fk=False,
        present_parent_ids={key_one, key_two, key_three},
        orphan_slices=[
            [
                _FakeRecord({"job_id": key_one, "attempt": 1}),
                _FakeRecord({"job_id": key_two, "attempt": 1}),
                _FakeRecord({"job_id": key_three, "attempt": 1}),
            ]
        ],
    )
    progress = _OrphanScanProgress()

    def gate() -> bool:
        return not any(
            "ORDER BY job_id" in sql and "job_attempts_archive" in sql
            for sql, _ in conn.fetch_calls
        )

    with structlog.testing.capture_logs() as captured:
        result = await _archive_expiry_sweep_with_progress(  # type: ignore[arg-type]
            conn, batch_size=2, schema="taskq", drain_gate=gate, orphan_progress=progress
        )

    assert result.exhausted is False
    assert progress.cursor_job_id == key_two
    assert progress.cursor_attempt == 1
    assert any(event.get("event") == "archive-orphan-cleanup-incomplete" for event in captured)


async def test_cleanup_orphan_archive_attempts_drains_past_orphan_cap(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(leader_shared_mod, "_ORPHAN_DRAIN_MAX_ATTEMPTS", 1)
    key_one = UUID(int=1)
    key_two = UUID(int=2)
    key_three = UUID(int=3)
    conn = _FakeConnForPrune(
        archive_attempts_fk=False,
        orphan_slices=[
            [
                _FakeRecord({"job_id": key_one, "attempt": 1}),
                _FakeRecord({"job_id": key_two, "attempt": 1}),
            ],
            [
                _FakeRecord({"job_id": key_two, "attempt": 1}),
                _FakeRecord({"job_id": key_three, "attempt": 1}),
            ],
            [_FakeRecord({"job_id": key_three, "attempt": 1})],
        ],
    )

    with structlog.testing.capture_logs() as captured:
        deleted = await cleanup_orphan_archive_attempts(conn, batch_size=1, schema="taskq")  # type: ignore[arg-type]

    assert deleted == 3
    slice_calls = [
        (sql, args)
        for sql, args in conn.fetch_calls
        if "ORDER BY job_id" in sql and "job_attempts_archive" in sql
    ]
    assert len(slice_calls) == 3
    assert any(
        event.get("event") == "archive-orphans-cleaned" and event.get("deleted_attempts") == 3
        for event in captured
    )


async def test_cleanup_orphan_archive_attempts_stops_on_gate_stop() -> None:
    key_one = UUID(int=1)
    key_two = UUID(int=2)
    conn = _FakeConnForPrune(
        archive_attempts_fk=False,
        orphan_slices=[
            [
                _FakeRecord({"job_id": key_one, "attempt": 1}),
                _FakeRecord({"job_id": key_two, "attempt": 1}),
            ],
            [_FakeRecord({"job_id": key_two, "attempt": 1})],
        ],
    )
    gate_answers = iter([True, False])

    with structlog.testing.capture_logs() as captured:
        deleted = await cleanup_orphan_archive_attempts(  # type: ignore[arg-type]
            conn, batch_size=1, schema="taskq", drain_gate=lambda: next(gate_answers)
        )

    assert deleted == 1
    slice_calls = [
        (sql, args)
        for sql, args in conn.fetch_calls
        if "ORDER BY job_id" in sql and "job_attempts_archive" in sql
    ]
    assert len(slice_calls) == 1
    assert any(
        event.get("event") == "archive-orphan-cleanup-incomplete"
        and event.get("deleted_attempts") == 1
        for event in captured
    )
