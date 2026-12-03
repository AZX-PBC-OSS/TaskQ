"""Tests for the counter ``taskq.jobs.reclaimed``.

Covers the per-actor, per-disposition counter increments from both
backends:
- Unit (in-memory): reclaimed rows across two distinct actors and all
  three dispositions (repended / crashed / cancelled).
- Integration (PG): the same corpus against testcontainers Postgres,
  exercising the ``j.actor`` column added to ``_SWEEP_1_SQL``'s
  ``RETURNING`` and the post-transaction aggregation the sweep records.

Also pins the disposition map's totality, a property that is critical:
an unmapped post-update status
must not kill the reclaim sweep (it is the fleet's crash-recovery path),
and map/CASE drift must fail CI loudly instead of surfacing as a
dashboard anomaly.

The counter is the per-actor crash split asks the expired-locks
sweep to carry; ``taskq.maintenance_leader.sweep_rows{sweep_name}``
stays the sweep-name total and is pinned separately
(test_rt_worker_sweep_telemetry.py).
"""

import asyncio
from collections import Counter
from dataclasses import replace as dc_replace
from datetime import UTC, datetime, timedelta
from uuid import UUID

import pytest
from opentelemetry.sdk.metrics.export import InMemoryMetricReader

from taskq._ids import new_base62, new_uuid
from taskq.backend._protocol import CancelPhase
from taskq.backend.postgres import PostgresBackend
from taskq.testing.clock import FakeClock
from taskq.testing.in_memory import InMemoryBackend
from taskq.testing.jobs import make_enqueue_args
from taskq.testing.otel import counter_data_points

_START = datetime(2026, 1, 1, tzinfo=UTC)
_GRACE = timedelta(seconds=30)
# The cancel carve-out admits a cancel-in-flight job only once the lock
# has been expired past cancel_grace + cleanup_grace + a flat 60 s, the
# same constant test_rt_sweeps_parity.py derives.
_CANCEL_LOCK_EXPIRED_AGO = timedelta(seconds=130)
_PLAIN_LOCK_EXPIRED_AGO = timedelta(seconds=10)
_STARTED_AGO = timedelta(seconds=30)

# (actor, disposition) pairs the seeded corpus produces: two actors, one
# re-pended row and one crashed row each, plus one cancelled row on the
# first actor (budget exhausted with a cancel in flight: the honest
# terminal label, not a crash).
_EXPECTED: Counter[tuple[str, str]] = Counter(
    {
        ("actor_alpha", "repended"): 1,
        ("actor_alpha", "crashed"): 1,
        ("actor_alpha", "cancelled"): 1,
        ("actor_beta", "repended"): 1,
        ("actor_beta", "crashed"): 1,
    }
)

# (actor, max_attempts, cancel_phase): attempts remain -> re-pended;
# exhausted + no cancel -> crashed; exhausted + cancel in flight ->
# cancelled.
_CORPUS: list[tuple[str, int, int]] = [
    ("actor_alpha", 3, 0),
    ("actor_beta", 3, 0),
    ("actor_alpha", 1, 0),
    ("actor_beta", 1, 0),
    ("actor_alpha", 1, 1),
]


@pytest.fixture
def metric_reader(monkeypatch: pytest.MonkeyPatch) -> InMemoryMetricReader:
    """Per-test OTel meter isolation for the reclaimed-jobs counter.

    Replaces ``taskq.obs._reclaimed_jobs`` with a fresh counter backed by
    ``InMemoryMetricReader``. monkeypatch auto-restores the original.
    """
    from opentelemetry.sdk.metrics import MeterProvider

    import taskq.obs as obs_mod
    import taskq.obs._otel as otel_mod

    reader = InMemoryMetricReader()
    new_provider = MeterProvider(metric_readers=[reader])
    new_meter = new_provider.get_meter(obs_mod.INSTRUMENTATION_NAME, otel_mod._version())

    monkeypatch.setattr(
        otel_mod,
        "_reclaimed_jobs",
        new_meter.create_counter(
            "taskq.jobs.reclaimed",
            description=(
                "Running jobs reclaimed by the expired-locks sweep (the holder broke "
                "its liveness promise - lease expiry or heartbeat timeout), labeled "
                "by actor and disposition: repended (attempts remained, the row went "
                "back to pending on its retry curve), crashed (budget exhausted, "
                "terminal), cancelled (a cancel request was in-flight when the "
                "holder died - the honest terminal label)."
            ),
            unit="1",
        ),
    )

    return reader


def _assert_reclaimed_points(reader: InMemoryMetricReader) -> None:
    """The counter carries exactly the seeded (actor, disposition) pairs."""
    dps = counter_data_points(reader, "taskq.jobs.reclaimed")
    observed: Counter[tuple[str, str]] = Counter()
    for dp in dps:
        attrs = dict(dp.attributes or {})
        observed[(str(attrs["actor"]), str(attrs["disposition"]))] += dp.value
    assert observed == _EXPECTED, (
        f"expected per-(actor, disposition) counts {_EXPECTED}, observed {observed}"
    )
    # The disposition label set is the code-fixed enum, never the raw row
    # status of some future branch: every observed value is one of the
    # three literals the map defines.
    assert {d for _, d in observed} <= {"repended", "crashed", "cancelled"}


# ── In-memory twin ───────────────────────────────────────────────────────


def _make_memory_backend() -> InMemoryBackend:
    return InMemoryBackend(
        clock=FakeClock(_START),
        cancellation_grace_period=_GRACE,
        cleanup_grace_period=_GRACE,
    )


async def _seed_memory_row(
    backend: InMemoryBackend,
    holder: UUID,
    actor: str,
    *,
    max_attempts: int,
    cancel_phase: int,
) -> None:
    """Seed one running row whose lease expired, in the twin's established
    seeding shape (test_rt_sweeps_parity.py)."""
    args = make_enqueue_args(actor=actor, scheduled_at=_START, max_attempts=max_attempts)
    row = await backend.enqueue(args)
    expired_ago = _CANCEL_LOCK_EXPIRED_AGO if cancel_phase else _PLAIN_LOCK_EXPIRED_AGO
    backend._jobs[args.id] = dc_replace(  # pyright: ignore[reportPrivateUsage]  # Why: test-only private access to set up the running-row fixture, the established seeding pattern (test_rt_sweeps_parity.py).
        row,
        status="running",
        attempt=1,
        locked_by_worker=holder,
        lock_expires_at=_START - expired_ago,
        started_at=_START - _STARTED_AGO,
        cancel_phase=CancelPhase(cancel_phase),
        cancel_requested_at=_START if cancel_phase else None,
    )


async def test_in_memory_reclaim_increments_per_actor_and_disposition(
    metric_reader: InMemoryMetricReader,
) -> None:
    """Reclaimed rows across two actors and all three dispositions; the
    twin records one aggregated increment per (actor, disposition) pair."""
    backend = _make_memory_backend()
    holder = new_uuid()
    for actor, max_attempts, cancel_phase in _CORPUS:
        await _seed_memory_row(
            backend, holder, actor, max_attempts=max_attempts, cancel_phase=cancel_phase
        )

    count = await backend.reclaim_expired_locks(_GRACE, _GRACE)
    assert count == 5

    _assert_reclaimed_points(metric_reader)


async def test_in_memory_reclaim_no_rows_no_counter(
    metric_reader: InMemoryMetricReader,
) -> None:
    """When nothing is reclaimed, the counter has no data points."""
    backend = _make_memory_backend()

    count = await backend.reclaim_expired_locks(_GRACE, _GRACE)
    assert count == 0

    dps = counter_data_points(metric_reader, "taskq.jobs.reclaimed")
    assert len(dps) == 0


# ── Postgres sweep ───────────────────────────────────────────────────────


@pytest.mark.integration
async def test_pg_reclaim_increments_per_actor_and_disposition(
    metric_reader: InMemoryMetricReader,
    pg_dsn: str,
) -> None:
    """The PG sweep records the identical (actor, disposition) split,
    exercising the ``j.actor`` column the RETURNING now carries and the
    post-transaction aggregation over it."""
    import asyncpg

    from taskq.migrate import apply_pending

    schema = f"torc_{new_base62()}".lower()

    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await apply_pending(conn, schema=schema)

        holder = new_uuid()
        await conn.execute(
            f'INSERT INTO "{schema}".workers (id, hostname, pid, queues) '  # noqa: S608  # Why: schema is a test-fixture identifier, rendered only after apply_pending created it.
            "VALUES ($1, 'test-host', 12345, ARRAY['default'])",
            holder,
        )

        ids = [new_uuid() for _ in _CORPUS]
        expires_ago = [
            (_CANCEL_LOCK_EXPIRED_AGO if phase else _PLAIN_LOCK_EXPIRED_AGO).total_seconds()
            for _, _, phase in _CORPUS
        ]
        await conn.execute(
            f'INSERT INTO "{schema}".jobs '  # noqa: S608  # Why: schema is a test-fixture identifier, rendered only after apply_pending created it.
            "(id, actor, queue, payload, status, max_attempts, retry_kind, attempt, "
            " scheduled_at, locked_by_worker, lock_expires_at, started_at, cancel_phase, "
            " cancel_requested_at) "
            "SELECT t.id, t.actor, 'default', '{}'::jsonb, 'running', "
            "t.max_attempts, 'transient', 1, clock_timestamp(), $2, "
            "clock_timestamp() - (t.expired_ago * interval '1 second'), "
            "clock_timestamp() - interval '30 seconds', t.phase, "
            "CASE WHEN t.phase = 0 THEN NULL ELSE clock_timestamp() END "
            "FROM unnest($1::uuid[], $3::text[], $4::int[], $5::int[], $6::float8[]) "
            "    AS t(id, actor, max_attempts, phase, expired_ago)",
            ids,
            holder,
            [a for a, _, _ in _CORPUS],
            [m for _, m, _ in _CORPUS],
            [p for _, _, p in _CORPUS],
            expires_ago,
        )

        count = await PostgresBackend.sweep_expired_locks(
            conn,  # type: ignore[arg-type]  # Why: asyncpg.Connection satisfies ConnLike.
            _GRACE,
            _GRACE,
            schema=schema,
        )
        assert count == 5
    finally:
        await conn.close()

    _assert_reclaimed_points(metric_reader)


# ── Map totality: the sweep must survive drift, and CI must see it ───────
#
# An unmapped post-update status driven through
# the real sweep: a bare ``_RECLAIM_DISPOSITIONS[status]`` raised KeyError
# inside the transaction -> the whole reclaim batch rolled back (no
# job_attempts, no job_events, no wake NOTIFY, no metric) -> the exception
# escaped the NotImplementedError/TRANSIENT_PG_ERRORS guards into
# UnexpectedLoopErrorGuard -> kill-streak after 5 consecutive ticks ->
# crash recovery dead fleet-wide. The twin died the same way, mid-loop,
# leaving a half-drained corpus. The map is total today; these pins keep
# the invariant enforced instead of incidental.


def test_disposition_map_is_exhaustive_over_the_sweep_case_branches() -> None:
    """The map's key set equals the reachable post-update statuses of
    ``_SWEEP_1_SQL``'s status CASE: exactly, in both directions.

    The robustness tests below keep the sweep ALIVE when this pin is
    violated; this test makes the violation itself fail CI loudly, with
    the fix named in the failure message, instead of surfacing as an
    ``unknown`` series on a dashboard. (An ELSE arm counts as a branch:
    the crashed literal is written by the CASE's ELSE, not a then.)"""
    import re

    from taskq.backend._sweeps import _RECLAIM_DISPOSITIONS, _SWEEP_1_SQL

    block = re.search(r"SET status = CASE(.*?)END,", _SWEEP_1_SQL, re.DOTALL)
    assert block is not None, (
        "the status CASE block moved in _SWEEP_1_SQL: update this pin's "
        "extraction so it keeps tying _RECLAIM_DISPOSITIONS to the CASE branches"
    )
    case_statuses = set(re.findall(r"'(\w+)'::\"\{schema\}\"\.job_status", block.group(1)))
    assert case_statuses, (
        "no job_status literals found inside the status CASE: the pin's "
        "extraction and the SQL drifted apart"
    )
    assert case_statuses == set(_RECLAIM_DISPOSITIONS), (
        "_RECLAIM_DISPOSITIONS and the sweep CASE's reachable statuses "
        f"drifted: the CASE writes {sorted(case_statuses)}, the map knows "
        f"{sorted(_RECLAIM_DISPOSITIONS)}. add the new status to the map (or "
        "drop the stale entry): an unmapped status costs the sweep its "
        'per-actor split and counts as disposition="unknown" until fixed'
    )


class _FabricatedTx:
    """The sweep transaction's recorder: COMMIT on a clean exit, ROLLBACK
    when the body raised, the verdict the real connection would get."""

    def __init__(self, conn: "_FabricatedReturningConn") -> None:
        self._conn = conn

    async def __aenter__(self) -> "_FabricatedReturningConn":
        await self.start()
        return self._conn

    async def __aexit__(self, exc_type: object, exc: object, tb: object) -> bool:
        if exc_type is None:
            await self.commit()
        else:
            await self.rollback()
        return False

    async def start(self) -> None:
        self._conn.tx_outcome = None

    async def commit(self) -> None:
        self._conn.tx_outcome = "COMMIT"

    async def rollback(self) -> None:
        self._conn.tx_outcome = "ROLLBACK"


class _FabricatedReturningConn:
    """ConnLike whose sweep fetch returns fabricated RETURNING rows.

    fail-closed-exempt: a RETURNING row carrying an UNMAPPED post-update
    status. The shape is unproducible by an honest driver deterministically:
    the claim statement's RETURNING projects ``j.status`` as written by the
    SAME statement's CASE (worker/_sweeps's _SWEEP_1_SQL), and the map
    totality pin above ties ``_RECLAIM_DISPOSITIONS`` to exactly those CASE
    branches in both directions — so a RETURNING row whose status no case
    branch writes exists only while CASE and map have drifted, a state
    reachable only by mutating production SQL, never by seeding rows. The
    arm exists to keep that drift's blast radius pinned (the sweep survives
    and counts the unknown); the twin arm below simulates the same drift at
    the map's source module.

    The adversarial review shape: everything else answers like Postgres
    would (the statement_timeout probe, set_config, the batched INSERTs,
    the wake NOTIFY), so the sweep runs its REAL Python path against rows
    the database never wrote."""

    def __init__(self, rows: list[dict[str, object]]) -> None:
        self._rows = rows
        self.tx_outcome: str | None = None
        self.executed_sql: list[str] = []

    def transaction(self) -> _FabricatedTx:
        return _FabricatedTx(self)

    def is_in_transaction(self) -> bool:
        return False

    def is_closed(self) -> bool:
        return False

    async def fetch(self, sql: str, *args: object) -> list[dict[str, object]]:
        if "current_setting" in sql:
            return [
                {
                    "prev_statement_timeout": "0",
                    "prev_transaction_timeout": "0",
                    "prev_transaction_timeout_ms": 0,
                    "applied_statement_timeout_ms": 0,
                    "prev_plan_cache_mode": "auto",
                }
            ]
        if "RETURNING" in sql:
            if "- 'wf_caller_emit_hold'" in sql:
                # The deferral grant: this harness fabricates reclaim rows only.
                return []
            # The claim statement: the sweep's row loop reads these.
            return self._rows
        raise AssertionError(f"unmatched statement: {sql}")

    async def execute(self, sql: str, *args: object) -> str:
        self.executed_sql.append(sql)
        return "OK 0"


def _fabricated_row(status: str, actor: str = "actor_alpha") -> dict[str, object]:
    """One sweep-1 RETURNING row exactly as the sweep's row loop reads it."""
    now = datetime(2026, 9, 17, tzinfo=UTC)
    return {
        "id": new_uuid(),
        "status": status,
        "attempt": 1,
        "started_at": now - _STARTED_AGO,
        "actor": actor,
        "locked_by_worker": new_uuid(),
        "reclaim_reason": "lock_expired",
        "now_ts": now,
        # The reclaim UPDATE's RETURNING carries the claim-time due time
        # (``OLD.scheduled_at AS due_at``, the attempt ledger's due stamp -
        # 01.00.20_04_pre_attempt_due_at.sql). None is the honest legacy
        # value: the column is nullable and the batched attempt INSERT
        # accepts it, a row migrated from before the stamp has no due
        # time to report.
        "due_at": None,
    }


async def test_pg_reclaim_survives_an_unmapped_returning_status(
    metric_reader: InMemoryMetricReader,
) -> None:
    """A RETURNING row carrying an unmapped post-update status (the
    current or migration-era CASE) must not kill the sweep: the
    disposition lookup is total, so the batch completes: attempts, events,
    wake NOTIFY, metric.  The unknown counts as its own series instead
    of a rolled-back transaction escaping into the leader's kill-streak."""
    from taskq.backend._sweeps import sweep_expired_locks

    # One mapped row, one fabricated-unmapped row ('scheduled', a status
    # no current case branch writes, standing in for any future one).
    conn = _FabricatedReturningConn([_fabricated_row("pending"), _fabricated_row("scheduled")])

    count = await sweep_expired_locks(
        conn,  # pyright: ignore[reportArgumentType]  # Why: test duck-type connection, the review shape drives the sweep's real Python path with fabricated RETURNING rows.
        _GRACE,
        _GRACE,
        schema="taskq",
    )

    # The sweep completed and its writes escaped the transaction.
    assert count == 2
    assert conn.tx_outcome == "COMMIT", (
        "an unmapped status must not roll the reclaim batch back: the "
        "batch is the fleet's crash-recovery path"
    )
    assert any("pg_notify" in sql for sql in conn.executed_sql), (
        "the wake NOTIFY must fire: consumers of the crash-reclaim outbox "
        "channel lose their low-latency wakeup when the batch rolls back"
    )
    assert any("job_attempts" in sql for sql in conn.executed_sql)
    # The metric counts both rows: the mapped one under its real
    # disposition, the unmapped one under the explicit unknown label.
    # Totals preserved, drift visible on the dashboard.
    observed: Counter[tuple[str, str]] = Counter()
    for dp in counter_data_points(metric_reader, "taskq.jobs.reclaimed"):
        attrs = dict(dp.attributes or {})
        observed[(str(attrs["actor"]), str(attrs["disposition"]))] += dp.value
    assert observed == Counter({("actor_alpha", "repended"): 1, ("actor_alpha", "unknown"): 1})


async def test_twin_reclaim_survives_an_unmapped_status(
    metric_reader: InMemoryMetricReader,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The in-memory twin must survive the same drift: a KeyError
    mid-loop left a half-drained corpus (some rows transitioned, the rest
    still running, nothing counted) and no exception path to clean it up.
    Patching the map at its SOURCE module is the drift simulation: the
    twin resolves dispositions through the shared
    ``backend._sweeps._reclaim_disposition`` helper, which reads the
    map where it is defined, so however a consumer binds it the drifted
    map reaches the lookup. Every seeded row must still transition and
    count."""
    import taskq.backend._sweeps as sweeps_mod

    drifted = {k: v for k, v in sweeps_mod._RECLAIM_DISPOSITIONS.items() if k != "pending"}
    monkeypatch.setattr(sweeps_mod, "_RECLAIM_DISPOSITIONS", drifted)

    backend = _make_memory_backend()
    holder = new_uuid()
    for _ in range(3):
        await _seed_memory_row(backend, holder, "actor_alpha", max_attempts=3, cancel_phase=0)

    count = await backend.reclaim_expired_locks(_GRACE, _GRACE)

    # The whole corpus drained: no half-drained rows left behind.
    assert count == 3
    statuses = {row.status for row in backend._jobs.values()}  # pyright: ignore[reportPrivateUsage]  # Why: test-only read of the twin's corpus, the established seeding/inspection pattern (test_rt_sweeps_parity.py).
    assert statuses == {"pending"}, (
        f"every row must transition; corpus left half-drained: {statuses}"
    )
    # And the count landed, under the explicit unknown label, since the
    # drifted map no longer knows 'pending'.
    observed: Counter[tuple[str, str]] = Counter()
    for dp in counter_data_points(metric_reader, "taskq.jobs.reclaimed"):
        attrs = dict(dp.attributes or {})
        observed[(str(attrs["actor"]), str(attrs["disposition"]))] += dp.value
    assert observed == Counter({("actor_alpha", "unknown"): 3})


# ── the caller-page deferral: counted, logged, and it writes nothing ─────


@pytest.fixture
def deferral_metric_reader(monkeypatch: pytest.MonkeyPatch) -> InMemoryMetricReader:
    """Per-test OTel isolation for the caller-page deferral counter."""
    from opentelemetry.sdk.metrics import MeterProvider

    import taskq.obs as obs_mod
    import taskq.obs._otel as otel_mod

    reader = InMemoryMetricReader()
    new_meter = MeterProvider(metric_readers=[reader]).get_meter(
        obs_mod.INSTRUMENTATION_NAME,
        otel_mod._version(),  # pyright: ignore[reportPrivateUsage]  # Why: the instrumentation version is the module's own, not a public surface.
    )
    monkeypatch.setattr(
        otel_mod,
        "_caller_page_deferrals",
        new_meter.create_counter("taskq.jobs.caller_page_deferrals"),
    )
    return reader


async def _seed_deferral_row(conn: object, schema: str, *, actor: str, held: bool) -> UUID:
    """Seed one expired-lease candidate; *held* sets ``wf_caller_emit_hold``."""
    job_id = new_uuid()
    metadata = (
        '{"flow_id": "018f1c7e-5a2b-7c3d-8e4f-9a0b1c2d3e4f", "wf_caller_emit_hold": true}'
        if held
        else '{"flow_id": "018f1c7e-5a2b-7c3d-8e4f-9a0b1c2d3e4f"}'
    )
    await conn.execute(  # type: ignore[attr-defined]  # Why: the helper takes the fixture's asyncpg connection.
        f'INSERT INTO "{schema}".jobs '  # noqa: S608  # Why: schema is a test-fixture identifier, rendered only after apply_pending created it.
        "(id, actor, queue, payload, status, max_attempts, retry_kind, attempt, "
        " scheduled_at, locked_by_worker, lock_expires_at, started_at, step_key, "
        " deps_pending, metadata, fairness_key) "
        "VALUES ($1, $2, 'default', '{}'::jsonb, 'running', 3, 'transient', 1, "
        " clock_timestamp(), NULL, clock_timestamp() - interval '10 seconds', "
        " clock_timestamp() - interval '30 seconds', 'source', 0, $3::jsonb, $4)",
        job_id,
        actor,
        metadata,
        "018f1c7e-5a2b-7c3d-8e4f-9a0b1c2d3e4f",
    )
    return job_id


@pytest.mark.integration
async def test_a_deferral_only_pass_counts_and_logs_and_writes_nothing(
    deferral_metric_reader: InMemoryMetricReader,
    pg_dsn: str,
) -> None:
    """A caller-held candidate is deferred, not reclaimed: returns 0, increments
    the deferral counter, logs ``recovery_reclaim_deferred``, strips the hold
    mark, and writes no attempts, events, or wake NOTIFY."""
    import asyncpg
    import structlog

    from taskq.backend._sweeps import sweep_expired_locks
    from taskq.constants import wake_channel
    from taskq.migrate import apply_pending

    schema = f"torc_def_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    listener: asyncpg.Connection | None = None
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await apply_pending(conn, schema=schema)
        job_id = await _seed_deferral_row(conn, schema, actor="builder", held=True)

        notified: list[object] = []
        listener_notice = asyncio.Event()
        listener = await asyncpg.connect(pg_dsn)
        await listener.add_listener(
            wake_channel(schema),
            lambda *args: (notified.append(args), listener_notice.set()),
        )

        with structlog.testing.capture_logs() as logs:
            swept = await sweep_expired_locks(
                conn,  # type: ignore[arg-type]  # Why: asyncpg.Connection satisfies ConnLike.
                _GRACE,
                _GRACE,
                schema=schema,
            )

        assert swept == 0, f"expected 0 reclaimed on deferral-only pass; got {swept!r}"
        points = counter_data_points(deferral_metric_reader, "taskq.jobs.caller_page_deferrals")
        assert [(p.value, dict(p.attributes or {})) for p in points] == [
            (1, {"actor": "builder"})
        ], points
        assert any(entry["event"] == "recovery_reclaim_deferred" for entry in logs), logs
        attempts = await conn.fetchval(
            f'SELECT count(*) FROM "{schema}".job_attempts WHERE job_id = $1',  # noqa: S608  # Why: schema is the fixture identifier created above.
            job_id,
        )
        events = await conn.fetchval(
            f'SELECT count(*) FROM "{schema}".job_events WHERE job_id = $1',  # noqa: S608  # Why: see above.
            job_id,
        )
        assert (int(attempts), int(events)) == (0, 0), (
            f"deferral must write no attempt or event (attempts={attempts}, events={events})"
        )
        assert (
            await conn.fetchval(
                f"SELECT metadata ? 'wf_caller_emit_hold' FROM \"{schema}\".jobs WHERE id = $1",  # noqa: S608  # Why: see above.
                job_id,
            )
            is False
        ), "deferral must spend the hold mark"
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(listener_notice.wait(), timeout=1.0)
        assert not notified, f"deferral-only pass fired a wake notify: {notified}"
    finally:
        if listener is not None:
            await listener.close()
        await conn.close()


@pytest.mark.integration
async def test_deferral_only_pass_does_not_report_zero_over_reclaimable_backlog(
    pg_dsn: str,
) -> None:
    """A deferral-filled batch window must not return 0 while leaving an expired row running."""
    import json

    import asyncpg

    from taskq.backend._sweeps import sweep_expired_locks
    from taskq.constants import DEFAULT_CLAIM_LEASE
    from taskq.migrate import apply_pending

    schema = f"torc_defwin_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await apply_pending(conn, schema=schema)

        async def _seed_expired(*, expired_s: float, marked: bool) -> UUID:
            job_id = new_uuid()
            flow_id = new_uuid()
            metadata = (
                json.dumps({"flow_id": str(flow_id), "wf_caller_emit_hold": True})
                if marked
                else "{}"
            )
            await conn.execute(
                f'INSERT INTO "{schema}".jobs '  # noqa: S608  # Why: fixture schema identifier created above.
                "(id, actor, queue, payload, status, max_attempts, retry_kind, attempt, "
                " scheduled_at, locked_by_worker, lock_expires_at, started_at, step_key, "
                " deps_pending, metadata, fairness_key) "
                "VALUES ($1, 'builder', 'default', '{}'::jsonb, 'running', 3, 'transient', 1, "
                " clock_timestamp(), NULL, "
                " clock_timestamp() - make_interval(secs => $4::double precision), "
                " clock_timestamp() - interval '30 seconds', $5, 0, $2::jsonb, $3)",
                job_id,
                metadata,
                str(flow_id) if marked else None,
                expired_s,
                "source" if marked else None,
            )
            return job_id

        marked_id = await _seed_expired(expired_s=100.0, marked=True)
        expired_id = await _seed_expired(expired_s=10.0, marked=False)

        swept = await sweep_expired_locks(
            conn,  # type: ignore[arg-type]  # Why: asyncpg.Connection satisfies ConnLike.
            _GRACE,
            _GRACE,
            schema=schema,
            batch_size=1,
        )

        marked_row = await conn.fetchrow(
            f"SELECT status::text AS status, metadata, "  # noqa: S608  # Why: fixture schema identifier created above.
            "EXTRACT(epoch FROM (lock_expires_at - clock_timestamp())) AS remaining_s "
            f'FROM "{schema}".jobs WHERE id = $1',
            marked_id,
        )
        assert marked_row is not None
        decoded = (
            json.loads(marked_row["metadata"])
            if isinstance(marked_row["metadata"], str)
            else marked_row["metadata"]
        )
        assert "wf_caller_emit_hold" not in decoded
        assert marked_row["status"] == "running"
        assert (
            DEFAULT_CLAIM_LEASE.total_seconds() - 5.0
            < float(marked_row["remaining_s"])
            <= DEFAULT_CLAIM_LEASE.total_seconds() + 1.0
        )

        behind_status = await conn.fetchval(
            f'SELECT status::text FROM "{schema}".jobs WHERE id = $1',  # noqa: S608  # Why: fixture schema identifier created above.
            expired_id,
        )
        assert swept != 0 or behind_status != "running", (
            "deferral-only pass returned 0 while leaving an expired unmarked row running"
        )
    finally:
        await conn.close()
