"""E2E suite fixtures: real worker containers against real PG + Dragonfly.

Topology:

- Session: one Docker network, one PG container (alias ``pg``), one Dragonfly
  container (alias ``dragonfly``), one worker image built from the fresh wheel.
- Module: a unique PG schema (migrated + ``e2e_effects`` scratch table), a
  unique Dragonfly logical DB, an asyncpg pool on the host DSN, one worker
  container, and an open ``TaskQ`` client on the host DSN.
- Function: ``run_id`` correlation id and the autouse ``clean_e2e_state``
  isolation reset (idle gate → FK-safe DELETEs → FLUSHDB).

The test process is a pure client: all dispatch happens inside the worker
containers; assertions go through handles, the module pool, and effects rows.
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import os
import re
import shutil
import subprocess
from collections.abc import AsyncGenerator, AsyncIterator, Iterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import TYPE_CHECKING, NamedTuple, Protocol

import pytest
import pytest_asyncio

from taskq._ids import new_uuid
from taskq.testing._shared_containers import (
    _pg_max_wal_size,
    _validated_pg_image,
    cleanup_stale_testcontainers,
    creator_labels,
    skip_test_without_docker,
    with_ephemeral_data,
)

from ._assertions import fresh_worker_ids, poll_until, wait_for_worker_ready
from ._image_hygiene import (
    WHEEL_CACHE_DIR,
    remove_worker_image,
    sweep_stale_wheel_cache_entries,
    sweep_stale_wheel_scratch_dirs,
    sweep_stale_worker_images,
    worker_image_target,
)

if TYPE_CHECKING:
    import asyncpg
    from testcontainers.core.container import DockerContainer
    from testcontainers.core.network import Network

    from taskq import TaskQ

    from ._types import BuiltImage

_REPO_ROOT = Path(__file__).resolve().parents[2]

# The tier's own Postgres image default (the e2e lane is not the version matrix;
# that is the system-e2e tier's job). ``TASKQ_TEST_PG_IMAGE`` still wins when a
# developer or a lane sets it, so this container is never silently a different
# server from the rest of the run. Validated through the shared harness's own
# image check, so a bad override fails at collection with the same message the
# main suite gives.
_PG_IMAGE = _validated_pg_image(os.environ.get("TASKQ_TEST_PG_IMAGE", "postgres:18-alpine"))
_PG_USER = "taskq"
_PG_PASSWORD = "taskq"
_PG_DB = "taskq"
_DRAGONFLY_IMAGE = "docker.dragonflydb.io/dragonflydb/dragonfly:v2.0.0"
_DRAGONFLY_DBNUM = 128
_IN_NETWORK_PG_DSN = f"postgresql://{_PG_USER}:{_PG_PASSWORD}@pg:5432/{_PG_DB}"
_IN_NETWORK_DRAGONFLY_URL = "redis://dragonfly:6379"

_SCHEMA_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

# Scratch table asserted on as ground truth for invocation, fan-out,
# rate-limit spread, and double-execution absence. Created per module schema
# by the e2e_schema fixture - not by TaskQ migrations.
_E2E_EFFECTS_DDL = """
CREATE TABLE "{schema}".e2e_effects (
    seq      BIGSERIAL PRIMARY KEY,
    at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    actor    TEXT NOT NULL,
    job_id   UUID NOT NULL,
    attempt  INT NOT NULL,
    kind     TEXT NOT NULL,
    detail   JSONB NOT NULL DEFAULT '{{}}'
);
"""

# FK-safe DELETE order for the per-test reset, mirroring truncate_schema's
# list. DELETE (row exclusive) does not deadlock with the worker's
# FOR UPDATE SKIP LOCKED dispatch the way TRUNCATE (ACCESS EXCLUSIVE) would.
# job_events and job_attempts cascade from jobs; job_attempts_archive cascades
# from jobs_archive. workers / actor_config / queues stay - they hold worker
# registration/config, not per-test job state.
_DELETE_ORDER: tuple[str, ...] = (
    "reservation_slots",
    "rate_limit_window_entries",
    "rate_limit_buckets",
    "cron_schedules",
    "jobs_archive",
    "jobs",
    "batches",
    "e2e_effects",
)


class E2EPg(NamedTuple):
    """Session PG endpoints: host-mapped (test process) and in-network (workers)."""

    host_dsn: str
    network_dsn: str


class E2EDragonfly(NamedTuple):
    """Session Dragonfly endpoints: base URLs without a logical-DB suffix."""

    host_url: str
    network_url: str


class E2ESchema(NamedTuple):
    """Per-module isolation unit: PG schema + Dragonfly logical DB + worker env."""

    schema_name: str
    host_dsn: str
    worker_env: dict[str, str]
    redis_db: int


class WorkerSchema(Protocol):
    """What :func:`running_worker` needs of a schema: the name its
    readiness gate and network alias are keyed by. ``E2ESchema``
    satisfies it, and so do the chaos modules' schema tuples, which
    carry their own env builders instead of the fleet ``worker_env``."""

    @property
    def schema_name(self) -> str: ...


class E2EWorker(NamedTuple):
    """Running worker container bound to a module schema."""

    container: DockerContainer
    schema: str


# ── Session: network ──────────────────────────────────────────────────────


@pytest.fixture(scope="session")
def e2e_network() -> Iterator[Network]:
    """One Docker network per test process (pid-suffixed so parallel
    validations never collide), shared by the PG, Dragonfly, and worker
    containers.

    The stale sweeps run here - the first fixture in the session's container
    dependency graph - because e2e never starts the shared pair (the only
    other sweep entry point). With Ryuk disabled process-wide (see
    :mod:`taskq.testing._shared_containers`), this is what reaps a CRASHED
    run's leftovers: labeled containers whose owner pids are dead, exited
    unlabeled ones, and this suite's pid-suffixed networks. Live runs are
    safe: their containers' ownership labels and network pid suffixes prove
    liveness to the sweep. Best-effort by design - a Docker hiccup never
    blocks the session.

    The same entry point sweeps this tier's IMAGE-level strays (see
    :mod:`tests.e2e._image_hygiene`): pid-owned worker images and wheel
    scratch dirs whose owner pid is dead, and wheel cache files past the
    24 h age backstop. One ``[TaskQ]`` line records that the pass ran and
    what it removed - its absence means Docker was unreachable.
    """
    from testcontainers.core.network import Network

    cleanup_stale_testcontainers()
    swept_images = sweep_stale_worker_images()
    swept_scratch = sweep_stale_wheel_scratch_dirs()
    swept_wheels = sweep_stale_wheel_cache_entries()
    print(
        "[TaskQ] event=e2e-strays-swept "
        f"worker_images={swept_images} wheel_scratch_dirs={swept_scratch} "
        f"wheel_cache_entries={swept_wheels}"
    )
    network = Network()
    network.name = f"taskq-e2e-net-{os.getpid()}"
    with network:
        yield network


# ── Session: Postgres ─────────────────────────────────────────────────────


async def _probe_pg(dsn: str, *, attempts: int = 30, interval: float = 0.5) -> None:
    """Readiness probe: retry ``SELECT 1`` over asyncpg until PG accepts
    connections (belt-and-braces on top of the testcontainers wait strategy)."""
    import asyncpg

    last_exc: Exception | None = None
    for _ in range(attempts):
        try:
            conn = await asyncpg.connect(dsn)
        except (OSError, asyncpg.PostgresError) as exc:
            last_exc = exc
            await asyncio.sleep(interval)
            continue
        try:
            await conn.fetchval("SELECT 1")
        finally:
            await conn.close()
        return
    msg = f"PG probe failed after {attempts} attempts ({dsn})"
    raise RuntimeError(msg) from last_exc


@pytest.fixture(scope="session")
def e2e_pg(e2e_network: Network) -> Iterator[E2EPg]:
    """Session PG container on the shared network (alias ``pg`` for workers),
    probed with asyncpg before yielding both the host and in-network DSNs.

    Labeled with the ownership labels: Ryuk is disabled process-wide (see
    :mod:`taskq.testing._shared_containers`), so labeling is what lets a
    future run's sweep remove this container if the session crashes - an
    unlabeled RUNNING leftover would otherwise be kept for 24h. Skips
    with a reason (never errors) when the Docker daemon is unreachable.
    """
    skip_test_without_docker()
    from testcontainers.community.postgres import PostgresContainer

    container = with_ephemeral_data(
        PostgresContainer(
            image=_PG_IMAGE,
            username=_PG_USER,
            password=_PG_PASSWORD,
            dbname=_PG_DB,
            # Same headroom as the main suite's pg_container (tests/conftest.py):
            # per-module worker containers plus their pools and the test-side
            # asyncpg pools would otherwise approach PG's default of 100.
            # max_wal_size tracks the data directory's tmpfs size and is capped
            # at 512MB (and at an eighth of the Docker VM's RAM): a write burst
            # must not fill the mount with WAL before a checkpoint can retire it.
            command=f"-c max_connections=1000 -c max_wal_size={_pg_max_wal_size()}",
        ).with_kwargs(labels=creator_labels(), shm_size="512m")
    )
    container.with_network(e2e_network).with_network_aliases("pg")
    with container:
        host_dsn = container.get_connection_url().replace("postgresql+psycopg2://", "postgresql://")
        # Invariant: asyncio.run is only safe here because this sync session
        # fixture is resolved before any event loop exists. No async fixture
        # may lazily request this fixture via request.getfixturevalue - that
        # would execute this body inside an already-running loop and raise.
        asyncio.run(_probe_pg(host_dsn))
        yield E2EPg(host_dsn=host_dsn, network_dsn=_IN_NETWORK_PG_DSN)


# ── Session: Dragonfly ────────────────────────────────────────────────────


@pytest.fixture(scope="session")
def e2e_dragonfly(e2e_network: Network) -> Iterator[E2EDragonfly]:
    """Session Dragonfly container (Redis-compatible) on the shared network
    (alias ``dragonfly``), started with enough logical DBs for one per test
    module, PING-probed before yielding host and in-network base URLs.

    Labeled with the ownership labels for sweepability under disabled Ryuk -
    see ``e2e_pg``. Skips with a reason (never errors) when the Docker
    daemon is unreachable.
    """
    skip_test_without_docker()
    from testcontainers.community.redis import RedisContainer

    container = with_ephemeral_data(
        RedisContainer(image=_DRAGONFLY_IMAGE)
        .with_command(f"--dbnum {_DRAGONFLY_DBNUM}")
        .with_kwargs(labels=creator_labels())
    )
    container.with_network(e2e_network).with_network_aliases("dragonfly")
    with container:
        client = container.get_client()
        try:
            if not client.ping():
                msg = "Dragonfly PING probe returned falsy"
                raise RuntimeError(msg)
        finally:
            client.close()
        host = container.get_container_host_ip()
        port = container.get_exposed_port(6379)
        yield E2EDragonfly(
            host_url=f"redis://{host}:{port}",
            network_url=_IN_NETWORK_DRAGONFLY_URL,
        )


# ── Session: worker image ─────────────────────────────────────────────────


def _build_wheel() -> Path:
    """Build the taskq wheel from current source and place it at a STABLE,
    content-addressed path in ``dist-e2e-wheels/<sha16>/`` - always rebuilt,
    so the suite tests the current source as a packaged artifact.

    Why the two-step placement (scratch dir, then atomic move): the
    containerspec content hash covers the copy layer's ``src`` PATH STRING,
    not just the file bytes. The previous pid-unique ``dist-e2e-<pid>/``
    path therefore leaked the pid into that hash - every run minted a NEW
    image and paid a full pip-install rebuild even with unchanged source,
    which is what stranded one ~277 MB image per run on the machine. A
    content-addressed path is stable for identical content (repeat runs
    reuse the same hash and BuildKit's cached layers) and unique per
    content, so the placement is also concurrency-safe by construction:

    - ``uv build`` runs in a pid-unique scratch dir, so concurrent builds
      never race on a shared output file (the original reason the pid dir
      existed - one process's rebuild could otherwise swap the file under
      another's image build).
    - The finished wheel is moved into the shared cache with ``os.replace``
      - atomic on this filesystem, so a concurrent reader always sees a
      complete wheel, and identical-content sessions write identical bytes
      over each other harmlessly while different-content sessions target
      different cache entries.

    The scratch dir is removed eagerly here; a build that crashes mid-way
    leaves its dir for the next session's dead-pid sweep
    (:mod:`tests.e2e._image_hygiene`). The cached wheel entry stays for
    reuse and is age-swept (24 h) or cleared by ``make clean-e2e``.
    """
    uv_bin = shutil.which("uv")
    if uv_bin is None:
        msg = "uv executable not found on PATH (required to build the worker wheel)"
        raise RuntimeError(msg)
    scratch_dir = _REPO_ROOT / f"dist-e2e-{os.getpid()}"
    try:
        subprocess.run(  # noqa: S603  # Why: static argv, no shell, binary resolved via shutil.which; inputs are not user-controlled.
            [uv_bin, "build", "--wheel", "--out-dir", str(scratch_dir)],
            cwd=_REPO_ROOT,
            check=True,
            capture_output=True,
            text=True,
        )
    except subprocess.CalledProcessError as exc:
        msg = f"uv build --wheel failed (exit {exc.returncode}):\n{exc.stderr}"
        raise RuntimeError(msg) from exc
    wheels = sorted(
        scratch_dir.glob("taskq_py-*-py3-none-any.whl"),
        key=lambda p: p.stat().st_mtime,
    )
    if not wheels:
        msg = f"uv build --wheel succeeded but no wheel matched {scratch_dir}/taskq_py-*-py3-none-any.whl"
        raise RuntimeError(msg)
    scratch_wheel = wheels[-1]
    digest = hashlib.sha256(scratch_wheel.read_bytes()).hexdigest()[:16]
    # The digest rides in a content-addressed subdir, not in the filename:
    # pip validates wheel filenames (distribution-version-py-abi-plat)
    # against the wheel's own metadata, so the file must keep its canonical
    # name - which also keeps the image's ``pip install`` instruction
    # byte-identical across runs, preserving BuildKit layer-cache affinity.
    stable_dir = WHEEL_CACHE_DIR / digest
    stable_dir.mkdir(parents=True, exist_ok=True)
    stable_wheel = stable_dir / scratch_wheel.name
    os.replace(scratch_wheel, stable_wheel)
    shutil.rmtree(scratch_dir, ignore_errors=True)
    return stable_wheel


@pytest.fixture(scope="session")
def e2e_worker_image() -> Iterator[BuiltImage]:
    """Build the worker image once per session via containerspec, under a
    PID-OWNED repository name, and remove it in teardown.

    Wheel install validates the shipped artifact (packaging, entry points,
    dependency metadata). ``tests/e2e`` is copied last so actor edits bust
    only the cheap final layer. The stable content-addressed wheel path
    (see ``_build_wheel``) keeps the content hash - and therefore BuildKit's
    layer cache - stable across runs; the per-session repository name
    (``taskq-e2e-worker-r<pid>``, see :mod:`tests.e2e._image_hygiene`) only
    re-tags, so a repeat run re-exports in seconds instead of re-installing.

    Why pid ownership: an image tagged under the shared name
    ``taskq-e2e-worker:sha-<content hash>`` is never removed by teardown
    (which deletes only the wheel dir), stranding one ~277 MB image per unique
    source content (in practice one per run). Under a pid-owned name this
    session's tag is exclusively its own - no concurrent session can be
    using it, even one with byte-identical source - so teardown can remove
    exactly this run's image and nothing pre-existing; a crashed run's
    leftover is reclaimed by the next session's start (dead-pid sweep). The
    repository still begins with ``taskq-e2e-worker``, so worker containers
    remain sweep candidates for ``taskq.testing._shared_containers``.

    Teardown removal is best-effort (a Docker hiccup is reported on one
    ``[TaskQ]`` line, never raised); the leftover then falls to the next
    session-start sweep. The cached wheel entry is not torn down - it is the
    cross-run build cache.
    """
    from containerspec import DockerTarget, ImageSpec

    wheel = _build_wheel()
    spec = (
        # pin_digest=False is deliberate: the suite tracks the floating
        # python:3.12-slim tag so the worker runs on the minimum supported
        # Python; upstream republishes (digest drift) are accepted.
        ImageSpec.from_registry("python:3.12-slim", pin_digest=False)
        .copy(str(wheel), f"/app/dist/{wheel.name}")
        .run_commands(f"pip install --no-cache-dir '/app/dist/{wheel.name}[redis]'")
        .copy(str(_REPO_ROOT / "tests" / "e2e"), "/app/e2e")
        .env({"PYTHONPATH": "/app"})
        .workdir("/app")
        .entrypoint(["python", "-m", "e2e.worker_entry"])
    )
    # Invariant: asyncio.run is only safe here because this sync session
    # fixture is resolved before any event loop exists. No async fixture may
    # lazily request this fixture via request.getfixturevalue - that
    # would execute this body inside an already-running loop and raise.
    built: BuiltImage = asyncio.run(spec.build(DockerTarget(worker_image_target(os.getpid()))))
    yield built
    remove_worker_image(built.tag)


# ── Module: schema + Dragonfly DB ─────────────────────────────────────────

# One logical DB per test module; the container runs --dbnum 128 and DB 0 is
# reserved for ad-hoc use. Never reused within a session: sharing a DB would
# let one module's flushdb wipe another's mid-run state.
_redis_db_index = 0


def _next_redis_db() -> int:
    global _redis_db_index
    db = _redis_db_index + 1
    if db >= _DRAGONFLY_DBNUM:
        msg = f"exhausted Dragonfly logical DBs ({_DRAGONFLY_DBNUM})"
        raise RuntimeError(msg)
    _redis_db_index += 1
    return db


def _e2e_schema_name(request: pytest.FixtureRequest) -> str:
    """Unique, lowercase per-module schema name (``te_`` + 10-char hash of
    xdist worker id + module name), mirroring
    ``taskq.testing.fixtures._schema_name_from_module``."""
    worker = os.environ.get("PYTEST_XDIST_WORKER", "master")
    module = request.module.__name__.replace(".", "_").replace("/", "_").lower()
    name = "te_" + hashlib.md5(f"{worker}_{module}".encode()).hexdigest()[:10]  # noqa: S324  # Why: non-cryptographic hash for test-schema naming; mirrors the existing module-schema pattern.
    if not _SCHEMA_NAME_RE.fullmatch(name):
        msg = f"derived e2e schema name {name!r} is not a valid PG identifier"
        raise RuntimeError(msg)
    return name


def _flushdb(url: str) -> None:
    """FLUSHDB via the synchronous redis client (reliable in any context)."""
    import redis as redis_sync

    with redis_sync.from_url(url, decode_responses=False, socket_timeout=None) as client:
        client.flushdb()


@pytest_asyncio.fixture(scope="module")
async def e2e_schema(
    request: pytest.FixtureRequest,
    e2e_pg: E2EPg,
    e2e_dragonfly: E2EDragonfly,
) -> AsyncIterator[E2ESchema]:
    """Module-scoped PG schema + Dragonfly logical DB.

    Crash-safe setup: DROP SCHEMA IF EXISTS ... CASCADE before migrating, and
    FLUSHDB the module's DB, so stale state from a crashed prior run can never
    leak in. Teardown drops the schema CASCADE.
    """
    import asyncpg

    from taskq.migrate import apply_pending_locked

    schema = _e2e_schema_name(request)
    redis_db = _next_redis_db()

    conn = await asyncpg.connect(e2e_pg.host_dsn)
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
    finally:
        await conn.close()

    # All phases, deliberately: each e2e module gets a throwaway schema no
    # other process ever reads, so the rolling-deploy overlap window the
    # pre/post phase split exists to protect cannot occur here. The locked
    # default applies pre only, which would leave the post-phase migrations
    # pending and push the runtime onto its legacy-compatibility paths.
    await apply_pending_locked(e2e_pg.host_dsn, schema=schema, phase=None)

    conn = await asyncpg.connect(e2e_pg.host_dsn)
    try:
        await conn.execute(_E2E_EFFECTS_DDL.format(schema=schema))
    finally:
        await conn.close()

    await asyncio.to_thread(_flushdb, f"{e2e_dragonfly.host_url}/{redis_db}")

    # Timing knobs: shortened so tests stay fast while preserving the
    # validated invariants - lock_lease (8.0) >= 4 * heartbeat_interval
    # (2.0); cancellation (1.0) + cleanup (1.0) grace < min(lock_lease,
    # termination_grace - 5) - except the lease, widened from 3.0 for
    # stall margin (see the knob comment below).
    worker_env = {
        "TASKQ_PG_DSN": e2e_pg.network_dsn,
        "TASKQ_REDIS_URL": f"{e2e_dragonfly.network_url}/{redis_db}",
        "TASKQ_SCHEMA_NAME": schema,
        "TASKQ_QUEUES": "e2e",
        # worker_main never migrates - only the CLI consumes
        # TASKQ_MIGRATE_ON_START, so it is inert on this entry path. The
        # conftest migrates before container start (e2e_schema above); the
        # env var is set only defensively.
        "TASKQ_MIGRATE_ON_START": "false",
        "TASKQ_ENVIRONMENT": "dev",
        "TASKQ_HEARTBEAT_INTERVAL": "0.5",
        # The command budget rides at 0.5, a chosen value that keeps
        # the cascade floor satisfied for this lease: max(0.5, 0.5)
        # + 4 * (0.5 + 0.5) = 4.5 <= 8.0 (the settings validator
        # enforces lease >= max(heartbeat_interval,
        # heartbeat_command_timeout) + (max_heartbeat_failures + 1) *
        # (heartbeat_interval + heartbeat_command_timeout); the floor
        # would admit a budget up to 1.5, 0.5 is simply where this
        # fleet parks it). An earlier 0.1 budget made every
        # failed-beat cascade cheap: in the 2026-09-20 CI full-tier
        # reproduction of the drain-test flake, a replacement worker
        # booted into a loaded runner, exceeded the 0.1 s budget on 4
        # consecutive ticks (~2 s of scheduling lag across the tick's
        # begin-to-COMMIT round trips), and self-isolated: isolate_self
        # cancelled its in-flight job mid-sleep, the row at attempt ==
        # max_attempts terminalised through the isolate template's
        # MaxAttemptsExceeded arm, and no worker was left to re-run it,
        # so the finished effect never landed. 0.5 gives the tick's
        # five-statement sequence 5x the scheduling headroom before a
        # beat even counts as failed.
        "TASKQ_HEARTBEAT_COMMAND_TIMEOUT": "0.5",
        # 8 s, widened from 3.0 for the same reason test_pg_restart_chaos
        # widened its own module-local lease to 10 s: the lease is the
        # loop-stall budget for in-flight jobs. Every 0.5 s heartbeat tick
        # re-records lock_expires_at = now + lease for running jobs, and
        # the leader sweep (2 s interval) reclaims any running job whose
        # lock expired - so a transient worker-loop stall longer than the
        # lease (full-tier Docker load) reclaims the live attempt mid-run.
        # At 3.0 s that burned test_sigkill_crash_recovery to retry
        # exhaustion in a loaded full-tier run (2026-09-03, passing in
        # isolation). 8 s matches the lease the watchdog modules already
        # run (test_loop_blocker / test_shutdown_watchdog, with their own
        # coherent lag budgets) and gives a loaded-but-healthy loop 2.7x
        # the old stall budget, while shifting the one lease-sensitive
        # timeline - crash_recovery's reclaim-after-kill, which waits out
        # the lease - by only +5 s (its 120 s budget absorbs that with
        # ~1.6x margin; see its module docstring).
        "TASKQ_LOCK_LEASE": "8.0",
        # Watchdog off for the default e2e fleet: no e2e test outside
        # test_loop_blocker / test_shutdown_watchdog exercises a detector.
        # (The 8 s lease could now host a coherent lag budget - those two
        # tests prove exactly that - but arming the watchdog fleet-wide
        # would add an isolation path no default-fleet test asserts on.)
        "TASKQ_WATCHDOG_ENABLED": "false",
        "TASKQ_CANCELLATION_GRACE_PERIOD": "1.0",
        "TASKQ_CLEANUP_GRACE_PERIOD": "1.0",
        "TASKQ_TERMINATION_GRACE_PERIOD": "15.0",
        "TASKQ_SWEEP_INTERVAL": "2.0",
        "TASKQ_QUEUE_DEPTH_INTERVAL": "2.0",
        "TASKQ_RESERVATION_SLOTS_INTERVAL": "2.0",
        "TASKQ_STRANDED_JOBS_INTERVAL": "2.0",
    }

    yield E2ESchema(
        schema_name=schema,
        host_dsn=e2e_pg.host_dsn,
        worker_env=worker_env,
        redis_db=redis_db,
    )

    conn = await asyncpg.connect(e2e_pg.host_dsn)
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
    finally:
        await conn.close()


# ── Module: asyncpg pool ──────────────────────────────────────────────────


@pytest_asyncio.fixture(scope="module")
async def e2e_pg_pool(e2e_schema: E2ESchema) -> AsyncIterator[asyncpg.Pool]:
    """Module-scoped asyncpg pool on the host DSN. All direct-SQL assertions
    (jobs, job_events, progress columns, effects, workers, batch status) go
    through this pool - the TaskQ client exposes no SQL access."""
    import asyncpg

    pool = await asyncpg.create_pool(
        e2e_schema.host_dsn,
        min_size=1,
        max_size=4,
    )
    assert pool is not None  # asyncpg returns None only for record_class paths
    try:
        yield pool
    finally:
        await pool.close()


# ── Module: worker container ──────────────────────────────────────────────


def _container_logs(container: DockerContainer) -> str:
    """Best-effort stdout/stderr dump for failure messages."""
    import docker.errors
    from testcontainers.core.exceptions import ContainerStartException

    try:
        stdout, stderr = container.get_logs()
    except (ContainerStartException, docker.errors.DockerException) as exc:
        return f"<worker container logs unavailable: {exc!r}>"
    out = stdout.decode(encoding="utf-8", errors="replace")
    err = stderr.decode(encoding="utf-8", errors="replace")
    return f"--- worker stdout ---\n{out}\n--- worker stderr ---\n{err}"


def _stop_container(container: DockerContainer) -> None:
    """Stop/remove the container; tolerate an already-removed container.

    The flags are testcontainers' own defaults, spelled out because they are the
    contract this teardown needs: ``delete_volume`` is what removes the anonymous
    volume Docker created for the image's declared data directory, and a future
    default change must not turn every e2e run into a disk leak.
    """
    import docker.errors

    with contextlib.suppress(docker.errors.NotFound):
        container.stop(force=True, delete_volume=True)


def _raise_if_worker_crashed(worker: E2EWorker) -> None:
    """Best-effort liveness check backing ``clean_e2e_state``'s idle gate.

    A container that crashed mid-module makes the gate vacuous: zero
    ``running`` rows is trivially true when no consumer exists, so the reset
    would DELETE underneath the leader's unreaped orphans and the crash
    would surface as a confusing stale-row assertion in the next test. Fail
    loudly at the gate instead. Docker-API errors never block cleanup.
    """
    import docker.errors

    try:
        wrapped = worker.container.get_wrapped_container()
        wrapped.reload()
        status = str(wrapped.status)
    except docker.errors.DockerException:
        return  # best-effort: don't block cleanup on Docker API hiccups
    if status != "running":
        msg = "worker container crashed mid-module; idle gate is vacuous"
        raise RuntimeError(msg)


@asynccontextmanager
async def running_worker(
    request: pytest.FixtureRequest,
    *,
    network: Network,
    schema: WorkerSchema,
    pg_pool: asyncpg.Pool,
    image: BuiltImage,
    alias: str,
    env: dict[str, str],
    label: str = "e2e worker",
) -> AsyncGenerator[E2EWorker]:
    """One worker container on the shared network, gated on a real
    end-to-end readiness signal (fresh heartbeat row in ``schema_name.workers``),
    stopped and removed on exit even when the body fails.

    Every worker fixture - module-scoped, serial, disposable, or a test's
    in-test replacement - is this one context, so the ownership labels, the
    readiness gate and the teardown cannot drift between them. The worker
    env is the caller's (the fleet env plus whatever the module overrides);
    the schema argument only needs the name the gate and alias are keyed
    by. On readiness timeout the container logs are dumped into the failure
    message.
    """
    from testcontainers.core.container import DockerContainer

    container = DockerContainer(image=image.tag)
    # Ownership labels: Ryuk is disabled process-wide, so a crashed session's
    # worker containers must stay sweepable via the e2e sweep (the
    # ``taskq-e2e-worker`` image prefix makes them sweep candidates; the
    # labels let the sweep remove running leftovers once their owner pids
    # die, instead of keeping them for the 24h backstop).
    container.with_kwargs(labels=creator_labels())
    container.with_network(network).with_network_aliases(alias)
    for key, value in env.items():
        container.with_env(key, value)

    # Gate on this container's heartbeat: a sibling worker already beating
    # on the schema must not satisfy the gate for one that has not booted.
    known_workers = await fresh_worker_ids(pg_pool, schema.schema_name)
    await asyncio.to_thread(container.start)
    try:
        try:
            await wait_for_worker_ready(
                pg_pool, schema.schema_name, timeout=30.0, known_workers=known_workers
            )
        except TimeoutError:
            logs = _container_logs(container)
            msg = (
                f"{label} failed readiness gate: no fresh heartbeat in "
                f"{schema.schema_name}.workers within 30s\n{logs}"
            )
            raise RuntimeError(msg) from None
        yield E2EWorker(container=container, schema=schema.schema_name)
    finally:
        if request.config.option.verbose >= 2:
            print(_container_logs(container))
        await asyncio.to_thread(_stop_container, container)


@pytest_asyncio.fixture(scope="module")
async def e2e_worker(
    request: pytest.FixtureRequest,
    e2e_network: Network,
    e2e_schema: E2ESchema,
    e2e_pg_pool: asyncpg.Pool,
    e2e_worker_image: BuiltImage,
) -> AsyncIterator[E2EWorker]:
    """Module-scoped worker container (see :func:`running_worker`). A test
    that kills its worker must take :func:`e2e_disposable_worker` instead:
    this one is shared by every test of the module in whatever order they
    run."""
    async with running_worker(
        request,
        network=e2e_network,
        schema=e2e_schema,
        pg_pool=e2e_pg_pool,
        image=e2e_worker_image,
        alias=f"worker-{e2e_schema.schema_name}",
        env=e2e_schema.worker_env,
    ) as worker:
        yield worker


@pytest_asyncio.fixture
async def e2e_disposable_worker(
    request: pytest.FixtureRequest,
    e2e_network: Network,
    e2e_schema: E2ESchema,
    e2e_pg_pool: asyncpg.Pool,
    e2e_worker_image: BuiltImage,
) -> AsyncIterator[E2EWorker]:
    """Function-scoped worker container for a test that signals, stops or
    otherwise consumes its worker: each test gets a fresh one, torn down
    after it, so the module-scoped worker stays alive for its siblings
    under any test order."""
    async with running_worker(
        request,
        network=e2e_network,
        schema=e2e_schema,
        pg_pool=e2e_pg_pool,
        image=e2e_worker_image,
        alias=f"worker-disposable-{e2e_schema.schema_name}-{new_uuid().hex[:6]}",
        env=e2e_schema.worker_env,
        label="disposable e2e worker",
    ) as worker:
        yield worker


@pytest_asyncio.fixture(scope="module")
async def e2e_worker_serial(
    request: pytest.FixtureRequest,
    e2e_network: Network,
    e2e_schema: E2ESchema,
    e2e_pg_pool: asyncpg.Pool,
    e2e_worker_image: BuiltImage,
) -> AsyncIterator[E2EWorker]:
    """Module-scoped worker container with ``TASKQ_MAX_CONCURRENCY=1`` for
    serialized dispatch - needed for deterministic abort testing where the
    exact dispatch ordering must be controlled.

    Identical to :func:`e2e_worker` except the worker env is overridden with
    a single concurrency slot so jobs dispatch one at a time.
    """
    async with running_worker(
        request,
        network=e2e_network,
        schema=e2e_schema,
        pg_pool=e2e_pg_pool,
        image=e2e_worker_image,
        alias=f"worker-serial-{e2e_schema.schema_name}",
        env={**e2e_schema.worker_env, "TASKQ_MAX_CONCURRENCY": "1"},
        label="e2e serial worker",
    ) as worker:
        yield worker


@pytest_asyncio.fixture(scope="module")
async def e2e_client(e2e_schema: E2ESchema) -> AsyncIterator[TaskQ]:
    """Module-scoped open ``TaskQ`` client on the host DSN + module schema.
    Handles (``JobHandle``/``BatchHandle``) are minted per test; nothing
    module-scoped holds job state."""
    from taskq import TaskQ

    async with TaskQ(dsn=e2e_schema.host_dsn, schema=e2e_schema.schema_name) as client:
        yield client


# ── Function: run id + per-test isolation ─────────────────────────────────


@pytest.fixture
def run_id() -> str:
    """Fresh UUIDv7 hex correlation id per test. Actors copy it into
    ``e2e_effects.detail->>'run_id'`` so assertions can never
    cross-contaminate even if a reset is missed."""
    return new_uuid().hex


@pytest.fixture(autouse=True)
async def clean_e2e_state(request: pytest.FixtureRequest) -> AsyncIterator[None]:
    """Autouse per-test state reset, in strict order (spec: Isolation contract):

    1. Idle gate - wait for zero ``running`` jobs so the reset never races the
       worker's ``FOR UPDATE SKIP LOCKED`` dispatch.
    2. FK-safe DELETEs (not TRUNCATE) of per-test job state.
    3. FLUSHDB the module's Dragonfly DB - safe only after (1) and (2),
       because the worker holds no in-flight rate-limit/progress state then.
    """
    # Why: a test that requests none of the shared infra fixtures (e.g. the
    # chaos modules, which own dedicated containers - test_redis_outage.py's
    # module docstring documents relying on exactly this early yield) must
    # not boot the shared container stack through this autouse fixture -
    # skip the reset when its fixture closure is infra-free. Infra fixtures
    # are fetched lazily so the guard runs before any container work.
    if not {
        "e2e_client",
        "e2e_pg_pool",
        "e2e_worker",
        "e2e_worker_serial",
        "e2e_schema",
    }.intersection(request.fixturenames):
        yield
        return

    e2e_schema: E2ESchema = request.getfixturevalue("e2e_schema")
    e2e_pg_pool: asyncpg.Pool = request.getfixturevalue("e2e_pg_pool")
    e2e_dragonfly: E2EDragonfly = request.getfixturevalue("e2e_dragonfly")
    schema = e2e_schema.schema_name

    async def _no_running_jobs() -> bool:
        count = await e2e_pg_pool.fetchval(
            f'SELECT count(*) FROM "{schema}".jobs WHERE status = $1',
            "running",
        )
        return count == 0

    await poll_until(
        _no_running_jobs,
        timeout=10.0,
        description=f"idle gate: zero running jobs in {schema}.jobs",
    )

    # F1: the idle gate cannot distinguish "drained" from "dead worker" -
    # verify the container is still alive before the DELETEs. The lazy
    # getfixturevalue runs only when the test requested e2e_worker itself:
    # booting the module worker lazily from inside this running async
    # fixture would drive the sync e2e_worker_image body (asyncio.run)
    # inside an already-running loop and raise. Tests with their own
    # dedicated containers (cron, crash-recovery) skip this check.
    if "e2e_worker" in request.fixturenames:
        worker: E2EWorker = request.getfixturevalue("e2e_worker")
        await asyncio.to_thread(_raise_if_worker_crashed, worker)
    elif "e2e_worker_serial" in request.fixturenames:
        worker: E2EWorker = request.getfixturevalue("e2e_worker_serial")
        await asyncio.to_thread(_raise_if_worker_crashed, worker)

    async with e2e_pg_pool.acquire() as conn:
        for table in _DELETE_ORDER:
            await conn.execute(f'DELETE FROM "{schema}"."{table}"')

    await asyncio.to_thread(_flushdb, f"{e2e_dragonfly.host_url}/{e2e_schema.redis_db}")

    yield
