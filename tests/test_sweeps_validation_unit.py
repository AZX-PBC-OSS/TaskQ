"""Unit-level execution of ``backend/_sweeps.py``'s retention sweeps.

The retention sweeps (`sweep_expired_results`, `sweep_expired_events`,
`sweep_idle_keyed_rows`) executed only inside
integration-marked tests, so the SQL *rendering* and the boundary
validation were unpinned at unit level. Against a stub connection this
module runs the real function bodies and pins:

- The rendered statement is BYTE-IDENTICAL to the module constant for a
  vanilla (no-policy-floor) caller: the policy-floor parameter these
  signatures thread through must leave a default-argument caller
  rendering exactly this text, because the partial-index predicate
  matching and the measured plan shapes depend on it. Regression caught:
  a floor thread that reformats or re-literals the vanilla rendering
  would silently invalidate the pinned plans (tests/test_index_audit.py)
  and the partial-index matches.
- `sweep_expired_events`' rendered SQL carries the crash-reclaim outbox
  carve-out as a KEEP inside the windowing CTE — the
  ``not (kind = 'state_change' and COALESCE(detail->>'reason','') =
  'lock_expired')`` predicate — and the outbox age-cap arm carries the
  positive (no-COALESCE) form at ``RECLAIM_OUTBOX_RETENTION_MULTIPLIER x
  retention``. Regression caught: dropping or inverting the KEEP
  predicate makes the ordinary retention arm delete unconsumed outbox
  rows, silently losing a crashed worker's reclaim (the poll's
  EventRetentionGapError tripwire never sees the rows); flipping the
  COALESCE away re-NULLs the predicate and exempts nearly the whole
  table from retention.
- The validation raises fire before any SQL reaches the connection:
  ``timedelta(0)`` retention/horizon (the settings-level disable
  sentinel must never reach a sweep as "delete everything older than
  now"), ``batch_size < 1`` (a silent LIMIT-0 drain stall), a
  non-positive ``statement_timeout_ms`` (PostgreSQL reads 0 as "no
  timeout", so the net the batch promises would be off), and an
  invalid schema identifier (S608 injection boundary).
- `sweep_expired_events` runs its DELETE as one bounded batch transaction
  (`taskq.backend._txn_gucs.bounded_batch_gucs`) under the prune family's
  ``statement_timeout_ms``, with the policy floor on both read CTEs AND on
  the outer write arm (the conjunct that keeps TimescaleDB from locking
  policy-owned chunks), and ``plan_cache_mode = 'force_custom_plan'``
  exactly when a floor is present. The floor probe is refused inside the
  batch transaction: a probe error must never abort the delete it advises.
- The batch GUC lifecycle (`taskq.backend._txn_gucs.bounded_batch_gucs`)
  raises the fail-visible RuntimeError when the capture statement answers no
  row, and the raise propagates out of `sweep_expired_locks` before the
  sweep's own statement runs.

No real PG: the connection is a recording stub capturing the statements and
arguments that reach the wire. The integration tier (tests/test_postgres_sweeps.py,
test_rt_sweeps_*) owns execution semantics; this tier owns rendering and
boundary contracts.
"""

from collections.abc import Callable
from datetime import UTC, datetime, timedelta

import asyncpg
import pytest

from taskq.backend import _sweeps, _txn_gucs
from taskq.backend._sql import strip_sql_comments
from taskq.backend._txn_gucs import TRANSACTION_TIMEOUT_MARGIN_MS
from taskq.backend.postgres import PostgresBackend
from taskq.constants import (
    DEFAULT_EVENT_RETENTION_BATCH_SIZE,
    DEFAULT_EVENT_WRITER_BATCH_SIZE,
    DEFAULT_KEYED_ROW_RECLAIM_BATCH_SIZE,
    DEFAULT_PRUNE_STATEMENT_TIMEOUT_MS,
    RECLAIM_OUTBOX_RETENTION_MULTIPLIER,
)


@pytest.fixture
def schema_name() -> str:
    """The schema identifier the sweeps render against — test-local.

    This tier never touches real PG (the conn is a recording stub), so
    the value is an arbitrary marker string; it lives in a per-test fixture
    rather than a module-level constant so the byte-identical rendering pins
    get it from one place without re-introducing the shared/stale-constant
    anti-pattern the suite-hygiene pin bans.
    """
    return "taskq"


#: One valid answer to the batch GUC capture statement (every GUC the
#: capture reads, plus the bound it computes and applies).
_GUC_CAPTURE_ROW: dict[str, object] = {
    "prev_statement_timeout": "0",
    "prev_transaction_timeout": "0",
    "prev_transaction_timeout_ms": 0,
    "applied_statement_timeout_ms": 5_000,
    "prev_plan_cache_mode": "auto",
}


class _Tx:
    """Stand-in for asyncpg's transaction object: records the verdict."""

    def __init__(self, *, on_start: Callable[[], None] | None = None) -> None:
        self._on_start = on_start
        self.started = False
        self.finished: str | None = None

    async def start(self) -> None:
        self.started = True
        self.finished = None
        if self._on_start is not None:
            self._on_start()

    async def commit(self) -> None:
        self.finished = "commit"

    async def rollback(self) -> None:
        self.finished = "rollback"


class _SweepConn:
    """A ConnLike double for the retention sweeps.

    Records the statements that reach the wire and routes the three fetches
    one sweep issues: the TimescaleDB availability read, the retention-floor
    probe (answered by *policy_floor_rows*) and the batch GUC capture. A
    ``None`` *policy_floor_rows* is the vanilla server — the availability read
    answers no rows, so the floor probe never runs.

    Lifecycle ordering and wire-protocol violations are recorded on
    ``events`` and ``violations`` rather than raised from ``fetch``: the
    retention-floor probe fails open on any ``Exception`` (including
    ``AssertionError``), so assertions inside ``fetch`` would be silently
    swallowed instead of failing the test.
    """

    def __init__(
        self,
        *,
        tag: str = "UPDATE 0",
        policy_floor_rows: list[dict[str, object]] | None = None,
    ) -> None:
        self._tag = tag
        self._policy_floor_rows = policy_floor_rows
        self.executed: list[tuple[str, tuple[object, ...]]] = []
        self.fetched: list[tuple[str, tuple[object, ...]]] = []
        self.events: list[str] = []
        self.violations: list[str] = []
        self.txn = _Tx(on_start=lambda: self.events.append("txn.start"))
        self.closed = False

    def transaction(self) -> _Tx:
        return self.txn

    def is_in_transaction(self) -> bool:
        return False

    def is_closed(self) -> bool:
        return self.closed

    async def fetch(self, sql: str, *args: object) -> list[dict[str, object]]:
        self.fetched.append((sql, args))
        if "current_setting" in sql:
            self.events.append("guc.capture")
            return [dict(_GUC_CAPTURE_ROW)]
        if "pg_extension" in sql:
            if self.txn.started:
                self.violations.append(
                    "extension availability probe ran inside the batch transaction"
                )
            self.events.append("probe.extension")
            return [] if self._policy_floor_rows is None else [{"?column?": 1}]
        if "timescaledb_information" in sql:
            if self.txn.started:
                self.violations.append("retention-floor probe ran inside the batch transaction")
            if self._policy_floor_rows is None:
                self.violations.append(
                    "retention-floor probe reached a server without the extension"
                )
            self.events.append("probe.floor")
            return [] if self._policy_floor_rows is None else self._policy_floor_rows
        self.violations.append(f"unexpected statement reached the wire: {sql[:120]}")
        self.events.append("unexpected")
        return []

    async def execute(self, sql: str, *args: object) -> str:
        self.events.append("execute")
        self.executed.append((sql, args))
        return self._tag


class _TransactionlessConn:
    """Stub conn for ``sweep_expired_locks``: a transaction that opens,
    and a ``fetch`` whose every answer is *fetch_result*."""

    def __init__(self, fetch_result: list[object]) -> None:
        self._fetch_result = fetch_result
        self.executed: list[str] = []
        self.fetched: list[str] = []
        self.fetched_args: list[tuple[object, ...]] = []
        self.txn = _Tx()
        self.closed = False

    def transaction(self) -> _Tx:
        return self.txn

    def is_in_transaction(self) -> bool:
        return False

    def is_closed(self) -> bool:
        return self.closed

    async def fetch(self, sql: str, *args: object) -> list[object]:
        # ``sweep_expired_locks`` probes the GUCs before its own statement;
        # the probe's answer is the stub's whole script.
        self.fetched.append(sql)
        self.fetched_args.append(args)
        return self._fetch_result

    async def execute(self, sql: str, *args: object) -> str:
        self.executed.append(sql)
        return "UPDATE 0"


# ── Rendering: byte-identical pins (vanilla, no policy floor) ────────────


async def test_sweep_expired_results_renders_the_constant_byte_identically(
    schema_name: str,
) -> None:
    """The result-TTL sweep executes the module constant formatted with the
    schema and nothing else.

    Regression caught: a signature change (the retention-policy-floor
    threading) that reformats the vanilla rendering — or interpolates a
    floor bound into it — breaks the byte pin here before it can
    invalidate the partial-index predicate matches and plan pins the
    measured derivations rest on.
    """
    conn = _SweepConn(tag="UPDATE 3")

    count = await _sweeps.sweep_expired_results(
        conn,  # pyright: ignore[reportArgumentType]  # Why: the stub duck-types the ConnLike surface under test.
        schema=schema_name,
    )

    assert count == 3
    assert conn.executed == [
        (
            strip_sql_comments(
                _sweeps._SWEEP_RESULT_TTL_SQL.format(schema=schema_name)  # pyright: ignore[reportPrivateUsage]
            ),
            (DEFAULT_EVENT_WRITER_BATCH_SIZE,),
        )
    ]


async def test_sweep_expired_events_renders_the_constant_byte_identically(schema_name: str) -> None:
    """The event-TTL sweep executes the module constant with only the
    schema and the outbox multiplier interpolated.

    Regression caught: the same vanilla-rendering drift as the sibling
    pin, for the statement that additionally carries the outbox arms —
    the multiplier literal drifting to a floor-conditional form changes
    the outbox age cap the constants module derived against both pinned
    ages.
    """
    conn = _SweepConn(tag="DELETE 7")

    count = await _sweeps.sweep_expired_events(  # pyright: ignore[reportArgumentType]
        conn,
        schema=schema_name,
        retention=timedelta(days=30),
    )

    assert count == 7
    assert conn.executed == [
        (
            strip_sql_comments(
                _sweeps._SWEEP_EVENT_TTL_SQL.format(  # pyright: ignore[reportPrivateUsage]
                    schema=schema_name, outbox_multiplier=RECLAIM_OUTBOX_RETENTION_MULTIPLIER
                )
            ),
            (timedelta(days=30), DEFAULT_EVENT_RETENTION_BATCH_SIZE),
        )
    ]
    # The vanilla call runs under the batch contract too, with the prune
    # family's default bound and WITHOUT the plan pin (there is no floor
    # bound to keep out of a generic plan).
    [(capture_sql, capture_args)] = [
        (sql, args) for sql, args in conn.fetched if "current_setting" in sql
    ]
    assert capture_args == (
        DEFAULT_PRUNE_STATEMENT_TIMEOUT_MS,
        str(DEFAULT_PRUNE_STATEMENT_TIMEOUT_MS * 2 + TRANSACTION_TIMEOUT_MARGIN_MS),
    ), "statement_count=1 derives a two-statement-budget transaction_timeout"
    assert "plan_cache_mode" not in capture_sql, (
        "without a policy floor there is no parameterized chunk-exclusion bound "
        "to protect, so the batch must not pin the plan mode"
    )
    assert conn.violations == []
    assert conn.events == ["probe.extension", "txn.start", "guc.capture", "execute"], (
        "the retention-floor availability probe must run before the batch transaction opens"
    )
    assert conn.txn.finished == "commit"


@pytest.mark.parametrize(
    ("override_ms", "expected_ms"),
    [(None, DEFAULT_PRUNE_STATEMENT_TIMEOUT_MS), (2_750, 2_750)],
    ids=["default", "configured"],
)
async def test_postgres_event_ttl_sweep_uses_and_forwards_statement_timeout(
    override_ms: int | None, expected_ms: int, schema_name: str
) -> None:
    """The public backend seam supplies the prune default and preserves an override."""
    conn = _SweepConn(tag="DELETE 0")
    kwargs = {} if override_ms is None else {"statement_timeout_ms": override_ms}

    await PostgresBackend.sweep_expired_events(
        conn,  # pyright: ignore[reportArgumentType]  # Why: the stub duck-types the ConnLike surface under test.
        schema=schema_name,
        retention=timedelta(days=1),
        **kwargs,
    )

    [(_, capture_args)] = [(sql, args) for sql, args in conn.fetched if "current_setting" in sql]
    assert capture_args == (
        expected_ms,
        str(expected_ms * 2 + TRANSACTION_TIMEOUT_MARGIN_MS),
    )
    assert conn.violations == []
    assert conn.events == ["probe.extension", "txn.start", "guc.capture", "execute"]


async def test_event_ttl_sweep_bounds_the_write_arm_and_pins_the_plan_under_a_floor(
    schema_name: str,
) -> None:
    """With a policy floor the outer DELETE carries the same bound as the two
    read arms, the floor rides as ``$3``, and the batch pins
    ``plan_cache_mode = 'force_custom_plan'``.

    Regression caught: a floor composed onto the read CTEs alone leaves the
    write arm unconstrained on the partition column, so TimescaleDB expands
    the DELETE across every chunk still on disk and takes ``RowExclusiveLock``
    on the policy-owned ones - blocking or cancelling against a concurrent
    ``drop_chunks`` even when no row there is eligible. A missing
    ``force_custom_plan`` lets the prepared statement flip to a generic plan
    after five executions and lose the same chunk exclusion.
    """
    now = datetime(2026, 1, 1, tzinfo=UTC)
    conn = _SweepConn(
        tag="DELETE 2",
        policy_floor_rows=[{"drop_after": timedelta(days=3), "db_now": now}],
    )

    count = await _sweeps.sweep_expired_events(  # pyright: ignore[reportArgumentType]
        conn,
        schema=schema_name,
        retention=timedelta(days=1),
    )

    assert count == 2
    [(sql, args)] = conn.executed
    assert args == (timedelta(days=1), DEFAULT_EVENT_RETENTION_BATCH_SIZE, now - timedelta(days=3))
    assert sql.count("occurred_at >= $3::timestamptz") == 3, (
        "both read arms and the write arm carry the floor; the watermark arm reads "
        "only to_delete and needs none"
    )
    assert "WHERE e.id = to_delete.id AND e.occurred_at >= $3::timestamptz" in sql, (
        "the write arm's floor is what keeps TimescaleDB from locking policy-owned chunks"
    )
    watermark = sql[sql.index("watermark AS") : sql.index("DELETE FROM")]
    assert "$3" not in watermark, "the watermark CTE must stay floor-free"
    [(capture_sql, _)] = [(s, a) for s, a in conn.fetched if "current_setting" in s]
    assert "set_config('plan_cache_mode', 'force_custom_plan', true)" in capture_sql, (
        "the $3 chunk-exclusion bound only survives under a custom plan"
    )
    assert conn.violations == []
    assert conn.events == [
        "probe.extension",
        "probe.floor",
        "txn.start",
        "guc.capture",
        "execute",
    ], "both retention-floor probes must complete before the batch transaction opens"


async def test_sweep_idle_keyed_rows_renders_both_arms_byte_identically(schema_name: str) -> None:
    """Both arms execute their module constant with (horizon, batch_size)."""
    conn = _SweepConn(tag="DELETE 1")

    count = await _sweeps.sweep_idle_keyed_rows(
        conn,  # pyright: ignore[reportArgumentType]
        schema=schema_name,
        horizon=timedelta(days=7),
    )

    assert count == 2
    assert [sql for sql, _ in conn.executed] == [
        strip_sql_comments(
            _sweeps._SWEEP_IDLE_KEYED_BUCKETS_SQL.format(schema=schema_name)  # pyright: ignore[reportPrivateUsage]
        ),
        strip_sql_comments(
            _sweeps._SWEEP_IDLE_KEYED_SLOTS_SQL.format(schema=schema_name)  # pyright: ignore[reportPrivateUsage]
        ),
    ]
    for _sql, args in conn.executed:
        assert args == (timedelta(days=7), DEFAULT_KEYED_ROW_RECLAIM_BATCH_SIZE)


# ── Rendering: the crash-reclaim outbox carve-out ────────────────────────


async def test_event_ttl_sql_keeps_unconsumed_reclaim_outbox_rows(schema_name: str) -> None:
    """The windowing CTE's KEEP predicate excludes the crash-reclaim
    outbox slice, and the exclusion sits inside the CTE (the deletable
    set is filtered before the LIMIT).

    Regression caught: deleting the not-predicate makes the ordinary
    retention arm victimize unconsumed
    ``kind='state_change' / reason='lock_expired'`` rows — a crashed
    worker's reclaim is silently lost while the watermark advances over
    it, the exact corruption the carve-out exists to prevent. Hoisting
    the exclusion out of the CTE (so the LIMIT sees outbox rows) is the
    under-deletion stall the template comment names: a drain that scans
    LIMIT rows every call yet never deletes.
    """
    sql = strip_sql_comments(
        _sweeps._SWEEP_EVENT_TTL_SQL.format(  # pyright: ignore[reportPrivateUsage]
            schema=schema_name, outbox_multiplier=RECLAIM_OUTBOX_RETENTION_MULTIPLIER
        )
    )

    keep_predicate = (
        "NOT (kind = 'state_change' AND COALESCE(detail->>'reason', '') = 'lock_expired')"
    )
    assert keep_predicate in sql, "the outbox carve-out must stay a KEEP in the window"
    # Split at the CTE header, not the bare name: the leading comment block
    # mentions "expired_outbox arm" in prose long before the CTE starts.
    cte_body = sql.split("expired_outbox AS MATERIALIZED", 1)[0]
    assert keep_predicate in cte_body, (
        "the KEEP predicate must sit inside the windowing CTE, before the outbox arm"
    )
    # The outbox age-cap arm keeps the positive (no-COALESCE) form — it is
    # the verbatim partial-index predicate the planner must match.
    assert "WHERE kind = 'state_change' AND (detail->>'reason') = 'lock_expired'" in sql, (
        "the age-cap arm's positive form is the partial-index match contract"
    )
    # The multiplier rides the outbox arm's age bound only.
    assert f"$1::interval * {RECLAIM_OUTBOX_RETENTION_MULTIPLIER}" in sql


# ── Validation: the raises fire before any SQL ───────────────────────────


@pytest.mark.parametrize("sweep", ["results", "events", "idle_keyed"])
@pytest.mark.parametrize("batch_size", [0, -1])
async def test_batch_size_below_one_is_refused_before_any_sql(
    batch_size: int,
    sweep: str,
    schema_name: str,
) -> None:
    """``batch_size`` < 1 is a caller wiring bug (LIMIT 0 is a silent drain
    stall, a negative LIMIT a server-side data error the transient-error
    classification excludes): refused loudly, pre-SQL, on every retention
    sweep.

    Regression caught: a sweep that let 0 through would look like
    "nothing to do" to every caller and metric while the backlog grows
    unbounded.
    """
    conn = _SweepConn()

    with pytest.raises(ValueError, match="batch_size must be >= 1"):
        if sweep == "results":
            await _sweeps.sweep_expired_results(conn, schema=schema_name, batch_size=batch_size)  # pyright: ignore[reportArgumentType]
        elif sweep == "events":
            await _sweeps.sweep_expired_events(
                conn, schema=schema_name, retention=timedelta(days=30), batch_size=batch_size
            )  # pyright: ignore[reportArgumentType]
        else:
            await _sweeps.sweep_idle_keyed_rows(
                conn, schema=schema_name, horizon=timedelta(days=7), batch_size=batch_size
            )  # pyright: ignore[reportArgumentType]

    assert conn.fetched == [], "the refusal must precede every catalog probe and GUC capture"
    assert conn.executed == [], "the refusal must precede any SQL"


@pytest.mark.parametrize("sweep", ["results", "events", "idle_keyed"])
async def test_invalid_schema_identifier_is_refused_before_any_sql(sweep: str) -> None:
    """A schema that is not a bare SQL identifier (``pg; --`` is the
    injection attempt shape) never reaches ``str.format``.

    Regression caught: the interpolation boundary is the only thing
    between a settings-sourced schema string and a rendered statement.
    """
    conn = _SweepConn()

    with pytest.raises(ValueError, match="invalid schema identifier"):
        if sweep == "results":
            await _sweeps.sweep_expired_results(conn, schema="pg; --")  # pyright: ignore[reportArgumentType]
        elif sweep == "events":
            await _sweeps.sweep_expired_events(conn, schema="pg; --", retention=timedelta(days=30))  # pyright: ignore[reportArgumentType]
        else:
            await _sweeps.sweep_idle_keyed_rows(conn, schema="pg; --", horizon=timedelta(days=7))  # pyright: ignore[reportArgumentType]

    assert conn.fetched == [], "the refusal must precede every catalog probe and GUC capture"
    assert conn.executed == [], "the refusal must precede any SQL"


async def test_zero_event_retention_is_refused_the_disable_sentinel_is_not_a_sweep_argument(
    schema_name: str,
) -> None:
    """``timedelta(0)`` retention is the SETTINGS-level disable sentinel;
    at the sweep boundary it would read as "delete every event older than
    now".

    Regression caught: a WorkerSettings→sweep wiring that forwards the
    sentinel instead of skipping the sweep would erase the whole
    ``job_events`` table one batch at a time, an event-retention
    blackhole that surfaces only as missing narration.
    """
    conn = _SweepConn()

    with pytest.raises(ValueError, match="retention must be positive"):
        await _sweeps.sweep_expired_events(
            conn,  # pyright: ignore[reportArgumentType]
            schema=schema_name,
            retention=timedelta(0),
        )

    assert conn.fetched == [], "the refusal must precede every catalog probe and GUC capture"
    assert conn.executed == [], "the refusal must precede any SQL"


async def test_zero_keyed_reclaim_horizon_is_refused(schema_name: str) -> None:
    """The keyed-row sweep enforces the same positive-horizon contract as
    the event sweep — ``timedelta(0)`` there would read as "delete every
    keyed row older than now", i.e. every fleet-reclaimable bucket and
    slot whose stamp is older than this statement.
    """
    conn = _SweepConn()

    with pytest.raises(ValueError, match="horizon must be positive"):
        await _sweeps.sweep_idle_keyed_rows(
            conn,  # pyright: ignore[reportArgumentType]
            schema=schema_name,
            horizon=timedelta(0),
        )

    assert conn.fetched == [], "the refusal must precede every catalog probe and GUC capture"
    assert conn.executed == [], "the refusal must precede any SQL"


async def test_negative_event_retention_is_refused(schema_name: str) -> None:
    """Negative retention deletes rows in the future; the boundary refuses
    it with the same message contract as the zero sentinel."""
    conn = _SweepConn()

    with pytest.raises(ValueError, match="retention must be positive"):
        await _sweeps.sweep_expired_events(
            conn,  # pyright: ignore[reportArgumentType]
            schema=schema_name,
            retention=timedelta(days=-1),
        )

    assert conn.fetched == [], "the refusal must precede every catalog probe and GUC capture"
    assert conn.executed == [], "the refusal must precede any SQL"


@pytest.mark.parametrize("statement_timeout_ms", [0, -1])
async def test_non_positive_event_statement_timeout_is_refused_before_any_probe(
    statement_timeout_ms: int, schema_name: str
) -> None:
    """A non-positive ``statement_timeout_ms`` would disable the server-side
    net (0 is PostgreSQL's "no timeout") while still opening the batch
    transaction, so the bound is refused at the typed boundary - before the
    floor probe or the GUC capture reach the wire.

    Regression caught: a wiring that forwards 0 — PostgreSQL's "no timeout" —
    would switch the batch's net off while the sweep still reported a healthy
    tick, and validation ordered after the floor probe would pay a catalog
    round trip before refusing.
    """
    conn = _SweepConn()

    with pytest.raises(ValueError, match="statement_timeout_ms must be >= 1"):
        await _sweeps.sweep_expired_events(
            conn,  # pyright: ignore[reportArgumentType]
            schema=schema_name,
            retention=timedelta(days=1),
            statement_timeout_ms=statement_timeout_ms,
        )

    assert conn.fetched == [], "the refusal must precede the floor probe and the GUC capture"
    assert conn.executed == []


# ── The batch GUC lifecycle's fail-visible arm ──────────────────────────


async def test_batch_guc_capture_with_no_row_raises_runtime_error() -> None:
    """``current_setting('statement_timeout')`` is a registered GUC with a
    value in every session; an empty answer means the server replied with
    something the batch cannot restore, so the arm fails loudly instead
    of guessing a previous value.

    Regression caught: a capture that swallowed the empty row and restored
    e.g. the empty string would silently leave the batch bound applied
    (or the GUC broken) for the caller's subsequent statements in the
    same transaction - the leak test_rt_sweeps_timeout_leak.py pins the
    restore, this pins the refusal to fake one.
    """
    conn = _TransactionlessConn(fetch_result=[])

    with pytest.raises(RuntimeError, match="returned no value"):
        async with _txn_gucs.bounded_batch_gucs(  # pyright: ignore[reportArgumentType]  # Why: the stub duck-types the ConnLike surface under test.
            conn, statement_timeout_ms=5_000, statement_count=1
        ):
            raise AssertionError("the body must never run on a failed GUC capture")

    assert conn.txn.finished == "rollback", (
        "a failed capture must leave no transaction open on the connection"
    )


async def test_sweep_expired_locks_propagates_the_probe_failure_before_its_own_sql(
    schema_name: str,
) -> None:
    """In situ: a lock sweep on a conn whose GUC probe answers nothing
    raises the RuntimeError before the sweep statement runs - the batch
    is never half-bound.
    """
    conn = _TransactionlessConn(fetch_result=[])

    with pytest.raises(RuntimeError, match="returned no value"):
        await _sweeps.sweep_expired_locks(  # pyright: ignore[reportArgumentType]
            conn,  # pyright: ignore[reportArgumentType]
            timedelta(seconds=30),
            timedelta(seconds=60),
            schema=schema_name,
        )

    assert conn.executed == [], "the sweep statement must not run on a failed timeout probe"


# ── The capture's happy arm, so the refusals above are not vacuous ──────


async def test_batch_guc_capture_binds_both_bounds_and_restores_the_caller_value() -> None:
    """The capture reads both GUCs through ``fetch`` (the complete ConnLike
    duck-type surface - ``fetchval`` is not part of it) and binds both new
    values in that same statement. A batch that owns its transaction spends no
    restore: the exit reverts the ``SET LOCAL``.
    """
    conn = _TransactionlessConn(
        fetch_result=[
            {
                "prev_statement_timeout": "30s",
                "prev_transaction_timeout": "0",
                "prev_transaction_timeout_ms": 0,
                "applied_statement_timeout_ms": 0,
                "prev_plan_cache_mode": "auto",
            }
        ]
    )

    async with _txn_gucs.bounded_batch_gucs(  # pyright: ignore[reportArgumentType]  # Why: the stub duck-types the ConnLike surface under test.
        conn, statement_timeout_ms=5_000, statement_count=2
    ) as scope:
        assert scope.owns_transaction is True

    [capture_args] = conn.fetched_args
    # One round trip carrying both bounds: the per-statement value first, the
    # cumulative value second, and the cumulative one larger than the statement
    # bound it is derived from (a batch of two statements plus this GUC
    # statement, plus the module's margin).
    assert len(conn.fetched) == 1, f"the capture must be one round trip: {conn.fetched!r}"
    assert len(capture_args) == 2, capture_args
    assert capture_args[0] == 5000, capture_args
    assert int(str(capture_args[1])) > 5_000, capture_args
    assert conn.executed == [], (
        "an owned batch must not spend a restore round trip; the transaction exit "
        f"reverts the SET LOCALs: {conn.executed!r}"
    )
    assert conn.txn.finished == "commit"


async def test_batch_guc_capture_restores_the_caller_value_when_nested() -> None:
    """A batch inside the caller's transaction puts the caller's
    ``statement_timeout`` back, because its ``SET LOCAL`` outlives the
    savepoint's release."""
    conn = _TransactionlessConn(
        fetch_result=[
            {
                "prev_statement_timeout": "30s",
                "prev_transaction_timeout": "0",
                "prev_transaction_timeout_ms": 0,
                "applied_statement_timeout_ms": 0,
                "prev_plan_cache_mode": "auto",
            }
        ]
    )
    conn.is_in_transaction = lambda: True  # type: ignore[method-assign]  # Why: the nested shape is the stub's caller-owned-transaction claim.

    async with _txn_gucs.bounded_batch_gucs(  # pyright: ignore[reportArgumentType]  # Why: the stub duck-types the ConnLike surface under test.
        conn, statement_timeout_ms=5_000, statement_count=2
    ) as scope:
        assert scope.owns_transaction is False

    assert len(conn.executed) == 1, "a nested batch owes exactly one restore"


# ── The batch teardown's two verdicts on a dead socket ──────────────────


async def test_a_socket_lost_before_the_commit_makes_the_batch_fail_not_succeed() -> None:
    """A batch whose session died before its COMMIT must not report success.

    The writes went with the session; returning normally would tell a drain it
    committed rows the server rolled back (a lost prune batch counted as
    drained, a cancel counted as done). The exit raises in the
    connection-gone class the loops already treat as transient.

    Regression caught: a "tolerate the dead socket" guard that applied to the
    commit path too - the batch's error path genuinely has nothing left to do,
    the success path has everything to lose.
    """
    conn = _TransactionlessConn(
        fetch_result=[
            {
                "prev_statement_timeout": "0",
                "prev_transaction_timeout": "0",
                "prev_transaction_timeout_ms": 0,
                "applied_statement_timeout_ms": 0,
                "prev_plan_cache_mode": "auto",
            }
        ]
    )

    with pytest.raises(asyncpg.ConnectionDoesNotExistError, match="abandoned before commit"):
        async with _txn_gucs.bounded_batch_gucs(  # pyright: ignore[reportArgumentType]  # Why: the stub duck-types the ConnLike surface under test.
            conn, statement_timeout_ms=5_000, statement_count=1
        ):
            # The session dies between the batch's last statement and its exit.
            conn.closed = True

    assert conn.txn.finished is None, "nothing to commit on, and nothing was committed"


async def test_a_socket_lost_on_the_error_path_keeps_the_batchs_own_error() -> None:
    """The rollback is skipped on a dead socket, so the body's error survives.

    asyncpg's exit raises ``InterfaceError('... connection is closed')`` over
    whatever the batch raised; a failed batch must stay attributable to its
    real cause (a 25P04 timeout, a statement error) instead of a driver state
    complaint.
    """
    conn = _TransactionlessConn(
        fetch_result=[
            {
                "prev_statement_timeout": "0",
                "prev_transaction_timeout": "0",
                "prev_transaction_timeout_ms": 0,
                "applied_statement_timeout_ms": 0,
                "prev_plan_cache_mode": "auto",
            }
        ]
    )

    with pytest.raises(RuntimeError, match="the real cause"):
        async with _txn_gucs.bounded_batch_gucs(  # pyright: ignore[reportArgumentType]  # Why: the stub duck-types the ConnLike surface under test.
            conn, statement_timeout_ms=5_000, statement_count=1
        ):
            conn.closed = True
            raise RuntimeError("the real cause")

    assert conn.txn.finished is None


async def test_connection_loss_during_rollback_preserves_the_batch_error() -> None:
    """A socket that dies during rollback must not replace the body's error.

    The first closed check and the rollback are separate awaits: a network
    failure or FATAL timeout can land between them. The connection-gone error
    from that rollback is teardown evidence, not the batch's actual failure.
    """
    conn = _TransactionlessConn(
        fetch_result=[
            {
                "prev_statement_timeout": "0",
                "prev_transaction_timeout": "0",
                "prev_transaction_timeout_ms": 0,
                "applied_statement_timeout_ms": 0,
                "prev_plan_cache_mode": "auto",
            }
        ]
    )

    class _RollbackDies(_Tx):
        async def rollback(self) -> None:
            conn.closed = True
            raise asyncpg.ConnectionDoesNotExistError("socket died during rollback")

    conn.txn = _RollbackDies()

    with pytest.raises(RuntimeError, match="the statement failed"):
        async with _txn_gucs.bounded_batch_gucs(  # pyright: ignore[reportArgumentType]  # Why: the stub duck-types the ConnLike surface under test.
            conn, statement_timeout_ms=5_000, statement_count=1
        ):
            raise RuntimeError("the statement failed")


@pytest.mark.parametrize(
    ("field", "value"),
    [("statement_timeout_ms", 0), ("statement_count", 0), ("statement_count", -1)],
)
async def test_batch_guc_bounds_are_refused_before_sql(field: str, value: int) -> None:
    """A zero timeout disables the net; a non-positive statement count would
    under-provision or disable the derived cumulative bound."""
    conn = _TransactionlessConn(fetch_result=[])
    kwargs = {"statement_timeout_ms": 5_000, "statement_count": 1, field: value}

    with pytest.raises(ValueError, match=rf"{field} must be >= 1"):
        async with _txn_gucs.bounded_batch_gucs(  # pyright: ignore[reportArgumentType]  # Why: the stub duck-types the ConnLike surface under test.
            conn, **kwargs
        ):
            raise AssertionError("an invalid batch must never run")

    assert conn.fetched == []
    assert conn.executed == []


async def test_a_one_ms_operator_transaction_bound_fails_instead_of_disabling_the_statement_timer() -> (
    None
):
    """There is no positive integer-millisecond statement bound below 1 ms.

    Clamping that operator setting to 1 ms would leave it EQUAL to the
    transaction bound, the exact shape in which PostgreSQL skips arming the
    statement timer. Refuse the batch clearly rather than claiming a clamp
    that cannot exist and running without the promised per-statement net.
    """
    conn = _TransactionlessConn(
        fetch_result=[
            {
                "prev_statement_timeout": "0",
                "prev_transaction_timeout": "1ms",
                "prev_transaction_timeout_ms": 1,
                "applied_statement_timeout_ms": 0,
                "prev_plan_cache_mode": "auto",
            }
        ]
    )

    with pytest.raises(ValueError, match="strictly below"):
        async with _txn_gucs.bounded_batch_gucs(  # pyright: ignore[reportArgumentType]  # Why: the stub duck-types the ConnLike surface under test.
            conn, statement_timeout_ms=5_000, statement_count=1
        ):
            pass

    assert conn.txn.finished == "rollback"


async def test_the_derived_transaction_bound_is_clamped_to_the_int4_ceiling() -> None:
    """A wide budget times a long batch must not overflow ``int4``.

    ``transaction_timeout`` is an ``int4`` GUC; a product past its ceiling is
    refused by the server (``22023``) on every batch, so the derivation clamps
    instead of emitting a value the server rejects.
    """
    conn = _TransactionlessConn(
        fetch_result=[
            {
                "prev_statement_timeout": "0",
                "prev_transaction_timeout": "0",
                "prev_transaction_timeout_ms": 0,
                "applied_statement_timeout_ms": 0,
                "prev_plan_cache_mode": "auto",
            }
        ]
    )

    async with _txn_gucs.bounded_batch_gucs(  # pyright: ignore[reportArgumentType]  # Why: the stub duck-types the ConnLike surface under test.
        conn, statement_timeout_ms=86_400_000, statement_count=100
    ):
        pass

    assert len(conn.fetched) == 1
    # Assert the value the capture actually binds, not a separate call to the
    # derivation: a wiring regression that discards the clamp must fail here.
    assert conn.fetched_args == [(86400000, "2147483647")]
