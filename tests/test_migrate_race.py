# ruff: noqa: S608  # Why: schema is a fixed test identifier, every value is $-bound.
"""The migration concurrency campaign: migrator-vs-migrator and
migrator-vs-traffic races against the REAL ``taskq migrate`` subprocess.

``tests/test_timescaledb_hypertables.py`` pins the LOCK TABLE EXCLUSIVE
serialization for one concurrent writer; the migration advisory lock
(:func:`taskq.migrate.migration_advisory_lock`) claims to serialize the
deploy step. Nothing has PROVEN migrator-vs-migrator or
migrator-vs-traffic. This module attacks, every migration invocation a
subprocess (the deploy E2E's ``_invoke_migrate`` idiom — the real
entrypoint, env cascade, signal discipline and exit code, nothing of the
CLI imported into the test's process):

* two pods run ``migrate up`` simultaneously against one database —
  outcomes must be serialized-or-cleanly-refused: no half-applied ledger
  state, both pods agree on the final version, the loser either no-ops
  (exit 0, "no pending migrations") or exits 1 with the honest
  lock-contention error;
* the storm shape: five pods at once;
* the hardening shape: the second migrator joins MID-first-run, gated on
  the ledger's migration-row state, not merely concurrently-launched;
* migrate during live traffic: claim/commit loops running while the
  remaining migration chain applies (real ACCESS EXCLUSIVE DDL over
  ``jobs``), and while the hypertable enable/disable lifecycle runs —
  every job outcome honest (the loop knows its commit landed or not),
  no crash-loop, conservation (succeeded + pending == seeded);
* SIGKILL one migrator mid-run: a second pod converges the ledger —
  plain Postgres, not only the hypertable machinery (the crash-convergence
  matrix of ``test_atk_upgrade_kill_mid_migration.py`` extended from
  statement boundaries to the whole-runner shape);
* there is no ``migrate down`` — forward-only by design (the module
  docstring of ``taskq/migrate.py``), so the rollback-shaped operator
  path is ``migrate disable-hypertables``; it is raced against
  ``migrate up`` on the same advisory lock under the same honesty
  contract.

Residue discipline: every test drops its own schema in ``finally``;
container fixtures are module-scoped and labeled with
:func:`creator_labels`.
"""

from __future__ import annotations

import asyncio
import collections
import contextlib
import dataclasses
import os
import sys
import uuid
from collections.abc import Iterator
from pathlib import Path
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import asyncpg
import pytest

from taskq._ids import new_uuid
from taskq.migrate import (
    DEFAULT_MIGRATION_LOCK_TIMEOUT,
    checksum_drifts,
    discover,
    list_applied,
    list_invalid_indexes,
    migration_lock_name,
)
from taskq.testing._shared_containers import (
    creator_labels,
    skip_test_without_docker,
    with_ephemeral_data,
)
from taskq.testing.pg import create_pending_job
from tests._migrate_cli_fakes import clean_cli_subprocess_env
from tests.test_timescaledb_hypertables import _TIMESCALE_IMAGE_DEFAULT

pytestmark = pytest.mark.integration

_REPO_ROOT = Path(__file__).resolve().parents[1]
_REPO_SRC = _REPO_ROOT / "src"

_TIMESCALE_IMAGE = os.environ.get("TASKQ_TEST_TIMESCALEDB_IMAGE") or _TIMESCALE_IMAGE_DEFAULT

# ── Timeout arithmetic (derived, not vibes) ──────────────────────────────
# DEFAULT_MIGRATION_LOCK_TIMEOUT (imported, so a production retune of the
# lock wait re-derives every budget here instead of silently drifting):
# each pod's bounded wait for the advisory lock. A fresh-schema apply of
# the bundled chain measured single digits of seconds on CI containers;
# _APPLY_MARGIN_PER_POD = 60s is an
# order of magnitude above it. Pods queue on the lock, so a pod's total
# lifetime is bounded by its own lock wait + its own apply:
#   per-pod budget = 120 + 60 = 180s; n pods, n x 180s.
# The gates (mid-run join, ledger rows, SIGKILL lock release) wait on the
# pods' own lifecycle — a pod's cold start (interpreter + imports) and its
# apply are both inside the gated window, and both stretch with runner
# weather (a 2-core co-tenancy pin stretches the subprocess lifecycle ~4x).
# So a gate gets the pods' full budget, not a flat constant: the join gate
# watches two pods, hence _pod_budget(2) = 360s. The old flat 180s gate
# lapsed under exactly that weather while the pods were still healthy and
# slow — the gate failed, and the failure was masked by the reaper killing
# an already-exited pod (ProcessLookupError) — caught in the 3x-loaded soak
# on 2026-09-27. Traffic tests add the hypertable conversions of small
# seeded tables (the mid-life enable E2E converts 1000 rows in seconds):
# +60s flat.
_MIGRATION_LOCK_WAIT_SECS: float = DEFAULT_MIGRATION_LOCK_TIMEOUT
_APPLY_MARGIN_PER_POD_SECS: float = 60.0
_TRAFFIC_EXTRA_SECS: float = 60.0


def _pod_budget(pods: int) -> float:
    return pods * (_MIGRATION_LOCK_WAIT_SECS + _APPLY_MARGIN_PER_POD_SECS)


# Two pods: the gate's observable window spans both pods' lifecycles.
_GATE_BUDGET_SECS: float = _pod_budget(2)

#: The mid-run join pin's re-drive rounds. The join window (winner's apply
#: vs loser's arrival — see the pin's docstring) closes under hard CPU
#: compression with ~1/3 probability per round; 5 rounds put the residual
#: at ~0.4%. A lock mutant shows the queueing instant in no round, so the
#: re-drive costs it nothing: still deterministically red.
_JOIN_ATTEMPTS: int = 5


# The honest lock-contention refusal the CLI prints on SystemExit
# (taskq.migrate.migration_advisory_lock's message).
_LOCK_CONTENTION_MARKER = "migration advisory lock"


@dataclasses.dataclass
class PodOutcome:
    """One subprocess migrator's exit: code and captured streams."""

    returncode: int
    stdout: str
    stderr: str


def _dsn_with_app_name(dsn: str, app_name: str) -> str:
    parts = urlsplit(dsn)
    params = dict(parse_qsl(parts.query, keep_blank_values=True))
    params["application_name"] = app_name
    return urlunsplit(parts._replace(query=urlencode(params)))


def _migrate_subprocess_env(
    dsn: str,
    schema: str,
    *,
    flag: bool,
    app_name: str | None = None,
) -> dict[str, str]:
    """Build a hermetic subprocess environment pinned to this checkout's ``src``."""
    effective_dsn = _dsn_with_app_name(dsn, app_name) if app_name is not None else dsn
    env = {
        **clean_cli_subprocess_env(_REPO_ROOT),
        "TASKQ_PG_DSN": effective_dsn,
        "TASKQ_SCHEMA_NAME": schema,
        "TASKQ_TIMESCALEDB_HYPERTABLES": "true" if flag else "false",
    }
    assert env["PYTHONPATH"].split(os.pathsep)[0] == str(_REPO_SRC)
    return env


async def _spawn_migrate(
    dsn: str,
    schema: str,
    argv: list[str],
    *,
    flag: bool,
    app_name: str | None = None,
) -> asyncio.subprocess.Process:
    """One REAL ``taskq migrate`` subprocess — the deploy E2E's env
    cascade, asyncio-flavored so pods can be launched simultaneously."""
    env = _migrate_subprocess_env(dsn, schema, flag=flag, app_name=app_name)
    return await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "taskq",
        *argv,
        cwd=_REPO_ROOT,
        env=env,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )


async def test_migrate_race_subprocess_imports_active_checkout() -> None:
    """Child pods spawned by ``_spawn_migrate`` must import ``taskq`` from this
    checkout's ``src`` tree rather than a base worktree's editable install."""
    env = _migrate_subprocess_env(
        "postgresql://taskq:taskq@localhost:5432/taskq",
        "taskq",
        flag=False,
    )
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "-c",
        "from pathlib import Path; import taskq; print(Path(taskq.__file__).resolve())",
        cwd=_REPO_ROOT,
        env=env,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    outcome = await _collect(proc, 30.0)
    assert outcome.returncode == 0, f"stderr: {outcome.stderr!r}"
    imported_path = Path(outcome.stdout.strip())
    assert imported_path.is_relative_to(_REPO_SRC), (
        f"subprocess imported taskq from {imported_path}, expected under {_REPO_SRC}"
    )


async def _collect(proc: asyncio.subprocess.Process, budget: float) -> PodOutcome:
    stdout, stderr = await asyncio.wait_for(proc.communicate(), budget)
    assert proc.returncode is not None
    return PodOutcome(returncode=proc.returncode, stdout=stdout.decode(), stderr=stderr.decode())


async def _run_migrate(
    dsn: str, schema: str, argv: list[str], *, flag: bool, budget: float
) -> PodOutcome:
    proc = await _spawn_migrate(dsn, schema, argv, flag=flag)
    return await _collect(proc, budget)


async def _run_pods_simultaneously(
    dsn: str, schema: str, argv: list[str], *, flag: bool, pods: int
) -> list[PodOutcome]:
    """Launch ``pods`` migrators at once and wait for all of them."""
    procs = [await _spawn_migrate(dsn, schema, argv, flag=flag) for _ in range(pods)]
    budget = _pod_budget(pods)
    return list(await asyncio.gather(*(_collect(p, budget) for p in procs)))


def _assert_honest(outcomes: list[PodOutcome], context: str) -> None:
    """Every pod either exits 0 (applied or no-op) or exits 1 with the
    honest lock-contention error. A crash, a traceback, or a bare exit is
    dishonest."""
    for i, outcome in enumerate(outcomes):
        honest = outcome.returncode == 0 or (
            outcome.returncode == 1 and _LOCK_CONTENTION_MARKER in outcome.stderr
        )
        assert honest, (
            f"{context}: pod {i} exited {outcome.returncode} "
            f"stdout={outcome.stdout!r} stderr={outcome.stderr!r}"
        )


async def _drop_schema(conn: asyncpg.Connection, schema: str) -> None:
    await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')


async def _assert_ledger_converged(conn: asyncpg.Connection, schema: str) -> None:
    """No half-applied ledger state: every bundled migration recorded,
    every checksum intact, no INVALID-index debris."""
    expected = {m.key for m in discover()}
    applied = await list_applied(conn, schema)
    assert applied == expected, f"ledger {applied - expected} missing, {expected - applied} extra"
    assert await checksum_drifts(conn, schema=schema) == {}, "ledger checksums drifted"
    assert await list_invalid_indexes(conn, schema) == [], "INVALID index debris in the schema"


async def _gate_on_ledger_rows(dsn: str, schema: str, *, minimum: int) -> int:
    """Poll until the ledger records at least ``minimum`` rows (the
    mid-run gate: the first migrator is provably inside the chain), and
    return the count seen. Bounded by the same budget a queued pod gets."""
    conn = await asyncpg.connect(dsn)
    try:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + _GATE_BUDGET_SECS
        while True:
            try:
                n: int = await conn.fetchval(f'SELECT count(*) FROM "{schema}".schema_migrations')
            except asyncpg.UndefinedTableError:
                n = 0
            if n >= minimum:
                return n
            if loop.time() > deadline:
                pytest.fail(f"the first migrator never recorded {minimum} ledger row(s)")
            await asyncio.sleep(0.05)
    finally:
        await conn.close()


async def _gate_on_queued_join(
    conn: asyncpg.Connection,
    schema: str,
    *,
    pods: tuple[asyncio.subprocess.Process, ...] = (),
    app_names: tuple[str, ...] = (),
) -> None:
    """Fail-closed proof that the second pod's join landed MID-first-run.

    With non-blocking ``pg_try_advisory_lock`` polling, a waiting pod does not
    block in ``pg_locks`` (``NOT granted``); instead it sits idle between poll
    probes with no open transaction while the winner holds the granted
    advisory lock. This gate demands one sampled instant where:

    * the ledger already carries at least one row (winner is mid-chain);
    * one of the two pods holds the granted migration advisory lock in
      ``pg_locks`` (and zero sessions are blocked on ``NOT granted``);
    * the second pod's session (identified by its ``application_name``) is
      connected to PostgreSQL and waiting without holding the lock.
    """
    name = migration_lock_name(schema)
    loop = asyncio.get_running_loop()
    deadline = loop.time() + _GATE_BUDGET_SECS
    while True:
        for i, pod in enumerate(pods):
            if pod.returncode is not None:
                pytest.fail(
                    f"pod {i} exited (rc={pod.returncode}) before the join was "
                    f"proven — it can never queue; stderr: {pod.stderr!r}"
                )
        try:
            rows: int = await conn.fetchval(f'SELECT count(*) FROM "{schema}".schema_migrations')
        except asyncpg.UndefinedTableError:
            rows = 0
        if rows >= 1:
            # A single-bigint advisory key is stored in pg_locks split
            # across classid (high 32 bits) and objid (low 32 bits).
            holder_pids = [
                int(r["pid"])
                for r in await conn.fetch(
                    "SELECT pid FROM pg_locks "
                    "WHERE locktype = 'advisory' AND granted "
                    "AND classid::bigint = ((hashtextextended($1, 0) >> 32) & 4294967295) "
                    "AND objid::bigint = (hashtextextended($1, 0) & 4294967295)",
                    name,
                )
            ]
            blocked_waiters = await conn.fetchval(
                "SELECT count(*) FROM pg_locks "
                "WHERE locktype = 'advisory' AND NOT granted "
                "AND classid::bigint = ((hashtextextended($1, 0) >> 32) & 4294967295) "
                "AND objid::bigint = (hashtextextended($1, 0) & 4294967295)",
                name,
            )
            assert blocked_waiters == 0, (
                "waiting migrators must poll pg_try_advisory_lock instead of "
                f"blocking in pg_locks (found {blocked_waiters} blocked waiter(s))"
            )
            if holder_pids:
                connected_peers = await conn.fetchval(
                    "SELECT count(*) FROM pg_stat_activity "
                    "WHERE datname = current_database() "
                    "AND application_name = ANY($1::text[]) "
                    "AND pid <> ALL($2::int[])",
                    list(app_names),
                    holder_pids,
                )
                if connected_peers >= 1:
                    return
        if loop.time() > deadline:
            pytest.fail(
                f"the join was never proven mid-run: no instant showed the "
                f"ledger mid-chain ({rows} row(s)) with one pod holding the "
                "granted migration advisory lock and the second pod connected "
                "and polling — either the second pod arrived after the first "
                "finished (overlap window missed) or the advisory-lock "
                "serialization did not engage"
            )
        await asyncio.sleep(0.025)


async def _gate_on_advisory_lock_free(conn: asyncpg.Connection, schema: str) -> None:
    """Poll until the killed pod's session-level advisory lock is gone
    (SIGKILL closes the socket, the backend notices and releases)."""
    name = migration_lock_name(schema)
    loop = asyncio.get_running_loop()
    deadline = loop.time() + _GATE_BUDGET_SECS
    while True:
        got = await conn.fetchval("SELECT pg_try_advisory_lock(hashtextextended($1, 0))", name)
        if got:
            await conn.execute("SELECT pg_advisory_unlock(hashtextextended($1, 0))", name)
            return
        if loop.time() > deadline:
            pytest.fail("the SIGKILLed migrator's advisory lock never released")
        await asyncio.sleep(0.1)


async def _assert_no_pending_via_third_pod(dsn: str, schema: str) -> PodOutcome:
    """The convergence proof on the operator's own path: a fresh migrator
    reports ``no pending migrations`` and exits 0."""
    outcome = await _run_migrate(dsn, schema, ["migrate", "up"], flag=False, budget=_pod_budget(1))
    assert outcome.returncode == 0, f"stderr: {outcome.stderr}"
    assert "no pending migrations" in outcome.stdout, f"stdout: {outcome.stdout}"
    return outcome


# ── Live traffic: the claim/commit loop ──────────────────────────────────

_SEED_JOBS = 300


@dataclasses.dataclass
class TrafficCounters:
    """The traffic loop's own ledger of outcomes. Honesty contract: every
    claim either COMMITTED (the loop knows) or raised (the loop knows it
    did not land). ``claimed_without_commit`` is derived, never asserted
    to zero — a failed claim leaves the row pending, which conservation
    counts."""

    committed: int = 0
    empty_polls: int = 0
    errors: collections.Counter[str] = dataclasses.field(default_factory=collections.Counter)


async def _traffic_loop(
    dsn: str, schema: str, stop: asyncio.Event, counters: TrafficCounters
) -> None:
    """Claim-and-commit jobs one transaction at a time, until ``stop``.

    The worker's own shape: claim under FOR UPDATE SKIP LOCKED, commit,
    KNOW the commit landed (the transaction returned) or did not (the
    exception escaped the transaction block). Any driver/database error
    is classified and counted, never swallowed blindly: an error class
    outside asyncpg/OSError/ConnectionError propagates and fails the test
    — that would be a crash-loop, not an honest outcome."""
    conn = await asyncpg.connect(dsn)
    worker_id = new_uuid()
    try:
        while not stop.is_set():
            try:
                claimed: uuid.UUID | None = None
                async with conn.transaction():
                    row = await conn.fetchrow(
                        f"""
                        SELECT id FROM "{schema}".jobs
                        WHERE status = 'pending'
                        ORDER BY priority DESC, scheduled_at, id
                        LIMIT 1
                        FOR UPDATE SKIP LOCKED
                        """
                    )
                    if row is not None:
                        claimed = row["id"]
                        await conn.execute(
                            f"""
                            UPDATE "{schema}".jobs
                            SET status = 'succeeded', started_at = clock_timestamp(),
                                finished_at = clock_timestamp(), locked_by_worker = $1
                            WHERE id = $2
                            """,
                            worker_id,
                            claimed,
                        )
                if claimed is None:
                    counters.empty_polls += 1
                    with contextlib.suppress(asyncio.TimeoutError):
                        await asyncio.wait_for(stop.wait(), timeout=0.05)
                else:
                    counters.committed += 1
            except (asyncpg.PostgresError, ConnectionError, OSError) as exc:
                counters.errors[type(exc).__name__] += 1
                with contextlib.suppress(asyncio.TimeoutError):
                    await asyncio.wait_for(stop.wait(), timeout=0.05)
    finally:
        await conn.close()


async def _seed_jobs(dsn: str, schema: str, n: int) -> None:
    conn = await asyncpg.connect(dsn)
    try:
        for _ in range(n):
            await create_pending_job(conn, schema)
    finally:
        await conn.close()


async def _assert_traffic_conservation(
    conn: asyncpg.Connection, schema: str, counters: list[TrafficCounters]
) -> None:
    """Every job outcome honest: the loop's own commit ledger and the
    database agree, nothing vanished, nothing half-applied."""
    rows = await conn.fetch(f'SELECT status, count(*) AS n FROM "{schema}".jobs GROUP BY status')
    by_status = {r["status"]: r["n"] for r in rows}
    assert set(by_status) <= {"succeeded", "pending"}, (
        f"illegal intermediate states survived: {by_status} - a job whose "
        "commit did not land must read pending again"
    )
    assert sum(by_status.values()) == _SEED_JOBS, "jobs were created or lost"
    total_committed = sum(c.committed for c in counters)
    assert by_status.get("succeeded", 0) == total_committed, (
        f"the loops' commit ledger ({total_committed}) and the database "
        f"({by_status.get('succeeded', 0)}) disagree"
    )
    assert by_status.get("pending", 0) > 0 or total_committed == _SEED_JOBS
    for c in counters:
        assert sum(c.errors.values()) < _SEED_JOBS, (
            f"the traffic loop error-classified its whole run: {dict(c.errors)} - "
            "that is a crash-loop, not an honest degraded state"
        )


async def _assert_traffic_still_flows(
    dsn: str, schema: str, *, pending: int, settle_budget: float
) -> None:
    """After the migration lifecycle settles, the schema still serves
    claims: whatever is pending can actually be committed."""
    if pending == 0:
        return
    counters = TrafficCounters()
    stop = asyncio.Event()
    loop_task = asyncio.create_task(_traffic_loop(dsn, schema, stop, counters))
    try:
        await asyncio.wait_for(asyncio.sleep(2.0), timeout=settle_budget)
    finally:
        stop.set()
        with contextlib.suppress(asyncio.CancelledError, asyncio.TimeoutError):
            await asyncio.wait_for(loop_task, timeout=10.0)
    conn = await asyncpg.connect(dsn)
    try:
        left = await conn.fetchval(
            f"SELECT count(*) FROM \"{schema}\".jobs WHERE status = 'pending'"
        )
        assert left == 0, f"the settled schema must drain its {left} remaining job(s)"
    finally:
        await conn.close()


# ── Fixtures ─────────────────────────────────────────────────────────────


@pytest.fixture
def race_schema() -> str:
    return "tsrace_" + new_uuid().hex[:12]


@pytest.fixture(scope="module")
def race_ts_dsn() -> Iterator[str]:
    """One timescaledb container per module (the hypertable races); skips
    without Docker."""
    skip_test_without_docker()
    from testcontainers.community.postgres import PostgresContainer

    with with_ephemeral_data(
        PostgresContainer(
            image=_TIMESCALE_IMAGE,
            username="taskq",
            password="taskq",
            dbname="taskq",
        ).with_kwargs(labels=creator_labels())
    ) as container:
        yield container.get_connection_url().replace("postgresql+psycopg2://", "postgresql://")


async def _traffic_race(
    dsn: str, schema: str, loops: int
) -> tuple[list[TrafficCounters], asyncio.Event, list[asyncio.Task[None]]]:
    stop = asyncio.Event()
    counters = [TrafficCounters() for _ in range(loops)]
    tasks = [
        asyncio.create_task(_traffic_loop(dsn, schema, stop, c), name=f"traffic-{i}")
        for i, c in enumerate(counters)
    ]
    return counters, stop, tasks


# ── 1. Two pods, one database ────────────────────────────────────────────


@pytest.mark.timeout(360)
async def test_two_pods_migrate_up_concurrently(pg_dsn: str, race_schema: str) -> None:
    """Two pods run ``migrate up`` at the same instant against a virgin
    schema: serialized-or-cleanly-refused, both agree on the final ledger,
    and a third pod proves convergence on the operator's own path."""
    schema = race_schema
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        outcomes = await _run_pods_simultaneously(
            pg_dsn, schema, ["migrate", "up"], flag=False, pods=2
        )
        _assert_honest(outcomes, "two-pod race")
        applied_counts = [o.stdout.count(".sql") for o in outcomes]
        assert sorted(applied_counts) == [0, len(discover())], (
            f"exactly one pod may apply the chain; got {applied_counts}: "
            f"{[o.stdout for o in outcomes]}"
        )
        await _assert_ledger_converged(conn, schema)
        await _assert_no_pending_via_third_pod(pg_dsn, schema)
    finally:
        await _drop_schema(conn, schema)
        await conn.close()


# ── 2. The five-pod storm ────────────────────────────────────────────────


@pytest.mark.load_sensitive
@pytest.mark.timeout(5 * 180)
async def test_five_pods_migrate_up_storm(pg_dsn: str, race_schema: str) -> None:
    """Five pods launch at once: the chain applies exactly once, every
    pod exits honestly, the ledger converges."""
    schema = race_schema
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        outcomes = await _run_pods_simultaneously(
            pg_dsn, schema, ["migrate", "up"], flag=False, pods=5
        )
        _assert_honest(outcomes, "five-pod storm")
        applied_counts = [o.stdout.count(".sql") for o in outcomes]
        assert sum(1 for n in applied_counts if n > 0) == 1, (
            f"exactly one pod may apply the chain; got {applied_counts}"
        )
        assert max(applied_counts) == len(discover())
        await _assert_ledger_converged(conn, schema)
        await _assert_no_pending_via_third_pod(pg_dsn, schema)
    finally:
        await _drop_schema(conn, schema)
        await conn.close()


# ── 3. The mid-run join (hardening) ─────────────────────────────────────


@pytest.mark.load_sensitive
# Derived: per round, the join gate (_GATE_BUDGET_SECS = _pod_budget(2),
# both pods' loaded lifecycle) + the two collects running behind it
# (_pod_budget(2), gathered in parallel); the liveness check makes a
# window-closed round exit in seconds, so the round bound only burns when
# both pods hang — the defect the bound exists to catch. x _JOIN_ATTEMPTS
# rounds + the third convergence pod (_pod_budget(1)).
@pytest.mark.timeout(_JOIN_ATTEMPTS * (_GATE_BUDGET_SECS + _pod_budget(2)) + _pod_budget(1))
async def test_second_migrator_joins_mid_first_run(pg_dsn: str, race_schema: str) -> None:
    """Not concurrently-launched-and-hoped: the join must be PROVEN mid-run.
    Pod B launches alongside pod A and ``_gate_on_queued_join`` then demands
    one sampled instant showing the ledger mid-chain and one pod blocked
    behind the advisory lock — the loser provably queued on the lock while
    the winner's chain applied, never apply-over-it. Spawn order does not
    buy the lock: either pod may win, so the outcome contract is "exactly
    one applied the whole chain, the other no-oped", not a name. Both
    finish the story honestly.

    The join WINDOW's arithmetic — and why the proof is a re-drive: the
    queueing instant exists only while the winner is still applying when
    the loser arrives. Both costs are subprocess lifecycles measured from
    the same t=0 (the boots run in PARALLEL, so the loser's arrival costs
    one boot, not boot-plus-A's-elapsed-apply): winner's apply ~0.8-3s,
    loser's boot ~0.8-1.5s idle — an overlap of ~1-2s, sampled at 25ms.
    Both stretch under co-tenancy weather, and not proportionally: the
    apply is PG-round-trip bound (the container is not on the pinned
    cores), the boot is import-CPU bound (it is), so a hard enough CPU
    compression inverts the ordering — the loser arrives to a finished
    chain and no queueing instant exists to see. That inversion (not a
    product defect: the five-pod storm and the SIGKILL-convergence pins
    hold under the same weather) is what the 2-core-pinned soak of
    2026-09-27 caught, masked for a full autopsy by the old reaper's
    ProcessLookupError. The re-drive is the same doctrine as the TTL herd
    pin (dd4572ff): weather may eat a ROUND; the contract is proven on a
    round that lands. A lock mutant (barge / early-release / private key)
    shows the instant in no round — deterministically red — while a correct
    lock shows it with probability ~1 per round idle and ~2/3 under the
    harshest observed compression — 5 rounds: residual (1/3)^5 ≈ 0.4%
    (census on 2026-09-27: 10 rounds at 2 cores + 2 hog loops measured
    1/10 inverted with the PG container off the pinned cores and 0/10 with
    it pinned, so 1/3 is the harshest observed band and the residual is
    conservative). Each failed
    round is CHEAP since the gate's liveness check names the exiting pod
    instead of burning the budget; the round budget bounds the pathological
    both-pods-hang case, which is a real defect worth the burn."""
    schema_base = race_schema
    conn = await asyncpg.connect(pg_dsn)
    proven = False
    last_gate_error: BaseException | None = None
    try:
        for attempt in range(_JOIN_ATTEMPTS):
            schema = f"{schema_base}_join{attempt}"
            await _drop_schema(conn, schema)
            app_a = f"tq_join_a_{attempt}_{schema}"[:63]
            app_b = f"tq_join_b_{attempt}_{schema}"[:63]
            pod_a = await _spawn_migrate(
                pg_dsn, schema, ["migrate", "up"], flag=False, app_name=app_a
            )
            pod_b = await _spawn_migrate(
                pg_dsn, schema, ["migrate", "up"], flag=False, app_name=app_b
            )
            try:
                await _gate_on_queued_join(
                    conn, schema, pods=(pod_a, pod_b), app_names=(app_a, app_b)
                )
                proven = True
                budget = _pod_budget(2)
                outcome_a, outcome_b = await asyncio.gather(
                    _collect(pod_a, budget), _collect(pod_b, budget)
                )
            except BaseException as gate_error:
                # The gate failed (or the collect did) with both pods
                # possibly still alive: reap them before the drop SCHEMA,
                # which otherwise deadlocks against a live migrator's
                # schema locks. The reap must be race-safe: a pod that
                # exited between the gate's last sample and this kill has
                # a closed transport, and kill() on it raises
                # ProcessLookupError — which would replace the real
                # diagnosis (that masking is how the loaded-soak red of
                # 2026-09-27 hid its cause for the whole autopsy). Kill
                # only provably-live pods and tolerate the exited rest.
                for pod in (pod_a, pod_b):
                    if pod.returncode is None:
                        pod.kill()
                await asyncio.gather(pod_a.wait(), pod_b.wait(), return_exceptions=True)
                if not isinstance(gate_error, pytest.fail.Exception):
                    raise  # a collect timeout or a real crash: not weather, not retryable
                last_gate_error = gate_error
                continue  # the window closed this round (see the docstring); re-drive
            _assert_honest([outcome_a, outcome_b], "mid-run join")
            applied_counts = [outcome_a.stdout.count(".sql"), outcome_b.stdout.count(".sql")]
            assert sorted(applied_counts) == [0, len(discover())], (
                f"exactly one pod may apply the chain; got {applied_counts}: "
                f"{[o.stdout for o in (outcome_a, outcome_b)]}"
            )
            await _assert_ledger_converged(conn, schema)
            await _assert_no_pending_via_third_pod(pg_dsn, schema)
            break
        if not proven:
            pytest.fail(
                f"the join was never proven mid-run in {_JOIN_ATTEMPTS} rounds "
                f"(last round: {last_gate_error})"
            )
    finally:
        for attempt in range(_JOIN_ATTEMPTS):
            await _drop_schema(conn, f"{schema_base}_join{attempt}")
        await conn.close()


# ── 4. SIGKILL mid-run, second pod converges ────────────────────────────


# Derived: two gates (ledger rows, advisory-lock release — each
# _GATE_BUDGET_SECS = _pod_budget(2)) + pod B's converge (_pod_budget(2))
# + the third convergence pod (_pod_budget(1)).
@pytest.mark.timeout(2 * _GATE_BUDGET_SECS + _pod_budget(2) + _pod_budget(1))
async def test_sigkilled_migrator_second_pod_converges(pg_dsn: str, race_schema: str) -> None:
    """SIGKILL pod A once it is provably inside the chain; pod B must be
    able to converge the ledger (plain PG, no hypertables involved)."""
    schema = race_schema
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        pod_a = await _spawn_migrate(pg_dsn, schema, ["migrate", "up"], flag=False)
        await _gate_on_ledger_rows(pg_dsn, schema, minimum=1)
        # Race-safe reap: A may exit (cleanly or not) between the gate's
        # last sample and this kill; kill() on an exited transport raises
        # ProcessLookupError and would mask the real failure.
        if pod_a.returncode is None:
            pod_a.kill()
        await pod_a.wait()
        await _gate_on_advisory_lock_free(conn, schema)

        outcome_b = await _run_migrate(
            pg_dsn, schema, ["migrate", "up"], flag=False, budget=_pod_budget(2)
        )
        assert outcome_b.returncode == 0, (
            f"the second pod must converge the ledger; stderr: {outcome_b.stderr}"
        )
        await _assert_ledger_converged(conn, schema)
        await _assert_no_pending_via_third_pod(pg_dsn, schema)
    finally:
        await _drop_schema(conn, schema)
        await conn.close()


# ── 5. migrate up during live traffic (plain PG) ─────────────────────────


@pytest.mark.load_sensitive
@pytest.mark.timeout(2 * 180 + _TRAFFIC_EXTRA_SECS + 120)
async def test_migrate_up_during_live_traffic(pg_dsn: str, race_schema: str) -> None:
    """Workers claim/commit jobs while the REMAINING chain applies —
    real ACCESS EXCLUSIVE DDL over ``jobs`` (claim-epoch ALTER, reclaim
    indexes) queuing against the traffic loop's row locks. Every job
    outcome honest, no crash-loop, conservation holds, and the settled
    schema still drains."""
    schema = race_schema
    conn = await asyncpg.connect(pg_dsn)
    prefix_target = "01.00.16_01"
    try:
        await _drop_schema(conn, schema)
        first = await _run_migrate(
            pg_dsn,
            schema,
            ["migrate", "up", "--target", prefix_target],
            flag=False,
            budget=_pod_budget(1),
        )
        assert first.returncode == 0, f"stderr: {first.stderr}"
        await _seed_jobs(pg_dsn, schema, _SEED_JOBS)

        counters, stop, tasks = await _traffic_race(pg_dsn, schema, loops=2)
        try:
            outcome = await _run_migrate(
                pg_dsn, schema, ["migrate", "up"], flag=False, budget=_pod_budget(1)
            )
            assert outcome.returncode == 0, (
                f"the racing migrate must still succeed: {outcome.stderr}"
            )
        finally:
            stop.set()
            for task in tasks:
                with contextlib.suppress(asyncio.CancelledError, asyncio.TimeoutError):
                    await asyncio.wait_for(task, timeout=30.0)

        await _assert_ledger_converged(conn, schema)
        await _assert_traffic_conservation(conn, schema, counters)
        pending = await conn.fetchval(
            f"SELECT count(*) FROM \"{schema}\".jobs WHERE status = 'pending'"
        )
        await _assert_traffic_still_flows(pg_dsn, schema, pending=pending, settle_budget=120.0)
    finally:
        await _drop_schema(conn, schema)
        await conn.close()


# ── 6. Two pods with the hypertable flag on ─────────────────────────────


@pytest.mark.timeout(360)
async def test_two_pods_flag_on_race_ends_converted(race_ts_dsn: str, race_schema: str) -> None:
    """The deploy shape with the flag on: both pods run ``migrate up``
    against a virgin timescale schema; the chain applies once, the
    conversion runs once (or converges twice), the final shape is the
    converted one."""
    schema = race_schema
    dsn = race_ts_dsn
    conn = await asyncpg.connect(dsn)
    try:
        await _drop_schema(conn, schema)
        outcomes = await _run_pods_simultaneously(dsn, schema, ["migrate", "up"], flag=True, pods=2)
        _assert_honest(outcomes, "two-pod flag-on race")
        applied_counts = [o.stdout.count(".sql") for o in outcomes]
        assert sorted(applied_counts) == [0, len(discover())], (
            f"exactly one pod may apply the chain; got {applied_counts}"
        )
        rows = await conn.fetch(
            "SELECT hypertable_name FROM timescaledb_information.hypertables "
            "WHERE hypertable_schema = $1",
            schema,
        )
        assert {r["hypertable_name"] for r in rows} == {
            "job_events",
            "jobs_archive",
            "job_attempts_archive",
        }
        await _assert_ledger_converged(conn, schema)
    finally:
        await _drop_schema(conn, schema)
        await conn.close()


# ── 7. The rollback-shaped path: disable vs up on one lock ──────────────


@pytest.mark.timeout(2 * 180 + 180)
async def test_disable_hypertables_races_migrate_up(race_ts_dsn: str, race_schema: str) -> None:
    """There is no ``migrate down`` (forward-only by design), so the
    rollback-shaped operator path is ``migrate disable-hypertables``. It
    and ``migrate up`` claim the same advisory lock: run them
    concurrently — both must exit honestly and the final state must be
    internally consistent (whichever ran last owns the shape; nothing
    half-converted)."""
    schema = race_schema
    dsn = race_ts_dsn
    conn = await asyncpg.connect(dsn)
    try:
        await _drop_schema(conn, schema)
        deploy = await _run_migrate(
            dsn, schema, ["migrate", "up"], flag=True, budget=_pod_budget(1)
        )
        assert deploy.returncode == 0, f"stderr: {deploy.stderr}"

        up_proc = await _spawn_migrate(dsn, schema, ["migrate", "up"], flag=True)
        down_proc = await _spawn_migrate(
            dsn, schema, ["migrate", "disable-hypertables"], flag=False
        )
        up_outcome, down_outcome = await asyncio.gather(
            _collect(up_proc, _pod_budget(2)), _collect(down_proc, _pod_budget(2))
        )
        _assert_honest([up_outcome, down_outcome], "up vs disable race")

        rows = await conn.fetch(
            "SELECT hypertable_name FROM timescaledb_information.hypertables "
            "WHERE hypertable_schema = $1",
            schema,
        )
        hypertables = {r["hypertable_name"] for r in rows}
        if hypertables:
            assert hypertables == {
                "job_events",
                "jobs_archive",
                "job_attempts_archive",
            }, f"half-converted shape: {hypertables}"
            policies = await conn.fetchval(
                "SELECT count(*) FROM timescaledb_information.jobs "
                "WHERE hypertable_schema = $1 AND proc_name = 'policy_retention'",
                schema,
            )
            assert policies == 3, f"converted shape must carry its policies: {policies}"
        else:
            pkey = await conn.fetchval(
                "SELECT count(*) FROM pg_constraint con "
                "JOIN pg_class cl ON cl.oid = con.conrelid "
                "JOIN pg_namespace n ON n.oid = con.connamespace "
                "WHERE n.nspname = $1 AND cl.relname = 'jobs_archive' AND con.contype = 'p'",
                schema,
            )
            assert pkey == 1, "the vanilla shape must be whole after the disable"
        await _assert_ledger_converged(conn, schema)
    finally:
        await _drop_schema(conn, schema)
        await conn.close()


# ── 8. The hypertable lifecycle during live traffic ─────────────────────


@pytest.mark.load_sensitive
@pytest.mark.timeout(2 * 180 + 2 * _TRAFFIC_EXTRA_SECS + 120)
async def test_hypertable_lifecycle_during_live_traffic(race_ts_dsn: str, race_schema: str) -> None:
    """Traffic claim/commit loops run through the whole hypertable
    lifecycle: the mid-life enable (``migrate_data`` rewrites the
    populated tables under ACCESS EXCLUSIVE) and the disable. Every job
    outcome honest, no crash-loop, conservation holds across both
    conversions."""
    schema = race_schema
    dsn = race_ts_dsn
    conn = await asyncpg.connect(dsn)
    try:
        await _drop_schema(conn, schema)
        deploy = await _run_migrate(
            dsn, schema, ["migrate", "up"], flag=False, budget=_pod_budget(1)
        )
        assert deploy.returncode == 0, f"stderr: {deploy.stderr}"
        await _seed_jobs(dsn, schema, _SEED_JOBS)
        # The enable converts job_events via its FK target's live rows;
        # the archive family needs terminal rows to rewrite.
        for _i in range(50):
            await conn.fetchval(
                f'INSERT INTO "{schema}".jobs_archive '
                f"(id, actor, queue, payload, status, attempt, max_attempts, retry_kind, "
                f"expire_at, finished_at) VALUES ($1, 'a', 'q', '{{}}'::jsonb, 'succeeded', "
                f"0, 3, 'transient', clock_timestamp() + interval '365 days', clock_timestamp()) "
                f"RETURNING id",
                new_uuid(),
            )

        counters, stop, tasks = await _traffic_race(dsn, schema, loops=2)
        try:
            enable = await _run_migrate(
                dsn, schema, ["migrate", "up"], flag=True, budget=_pod_budget(1)
            )
            assert enable.returncode == 0, f"the enable must succeed under traffic: {enable.stderr}"
            disable = await _run_migrate(
                dsn,
                schema,
                ["migrate", "disable-hypertables"],
                flag=False,
                budget=_pod_budget(1),
            )
            assert disable.returncode == 0, (
                f"the disable must succeed under traffic: {disable.stderr}"
            )
        finally:
            stop.set()
            for task in tasks:
                with contextlib.suppress(asyncio.CancelledError, asyncio.TimeoutError):
                    await asyncio.wait_for(task, timeout=30.0)

        await _assert_traffic_conservation(conn, schema, counters)
        pending = await conn.fetchval(
            f"SELECT count(*) FROM \"{schema}\".jobs WHERE status = 'pending'"
        )
        await _assert_traffic_still_flows(dsn, schema, pending=pending, settle_budget=120.0)
    finally:
        await _drop_schema(conn, schema)
        await conn.close()
