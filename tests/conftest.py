"""Shared test fixtures.

Container topology: one Postgres + one Dragonfly shared across ALL xdist
workers of one pytest invocation (see :mod:`taskq.testing._shared_containers`
- the first session fixture to take the invocation's state-dir file lock
starts the pair; every other worker of the invocation reuses it; it comes
down when the last LIVE holder of the invocation releases; no other
invocation, of this repo or any other, can find or reuse it).
Under the old per-worker-session design a ``-n 4`` run booted four Postgres
plus four Dragonfly containers, and that contention is what made heavy PG
tests trip internal timeouts intermittently. Per-worker isolation on the
shared containers is preserved: every module gets its own PG database
(``pg_dsn``) and every Redis consumer its own logical DB.

Tests that need PG are marked ``integration`` so non-integration runs (e.g.
``pytest -m 'not integration'``) skip them entirely.

Module-scoped fixtures (``module_pg_schema``, ``module_redis_url``) provide
per-file isolation - each test file gets its own PG schema and Redis DB.
Function-scoped cleanup fixtures (``clean_pg_conn``, ``clean_jobs_app``,
``clean_redis_url``, ``clean_redis_client``) truncate/drop state before
each test for within-file isolation.

Pytest discovers fixtures imported into a conftest.py.
The fixtures are imported from :mod:`taskq.testing.fixtures`
and re-registered here so they are available to all test modules.
The web_admin suite's fixtures are likewise imported from
:mod:`tests.web_admin._fixtures` and registered at this level rather than in
a ``tests/web_admin/conftest.py``, because pytest 9.1.1 drops a nested
conftest's fixtures for files revisited non-adjacently in the argument list
(pytest-dev/pytest#14971). Root-level registration removes the dependence
on conftest adjacency. That module's autouse fixture is path-gated
to ``tests/web_admin/``.
"""

import asyncio
import contextlib
import glob
import hashlib
import inspect
import os
import signal
import sys
import threading
import time
import types
from collections.abc import AsyncIterator, Awaitable, Callable, Generator, Iterator
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

import asyncpg
import pytest
import pytest_asyncio
from dotenvmodel.testing import DOTENV_KNOB_VARS

from taskq.settings import OIDCSettings, SAMLSettings, TaskQSettings
from taskq.testing._shared_containers import (
    _log_teardown_error,
    claim_container_holders,
    invocation_state_dir,
    release_container_holders,
    shared_service_pair,
    skip_test_without_docker,
)
from taskq.testing.actor import (
    EmptyPayload,
    FakeBackend,
    StubActorConfig,
    as_backend,
    default_actor_config,
)
from taskq.testing.assertions import (
    assert_attempt,
    assert_has_event,
    assert_has_otel_event,
    assert_has_span,
    assert_job_status,
    assert_job_terminal,
    assert_transition_sequence,
    wait_for,
    wait_for_job_status,
    wait_for_leader,
)
from taskq.testing.fixtures import (
    RUN_TOKEN_ENV_VAR,
    JobsApp,
    ModulePgSchema,
    actor_runner,
    backend_pair,
    clean_jobs_app,
    clean_pg_conn,
    clean_redis_client,
    clean_redis_url,
    jobs_app,
    killable_redis_container,
    memory_jobs,
    module_jobs_app,
    module_pg_pool,
    module_redis_url,
    private_redis_url,
    redis_container,
    redis_url,
    run_isolation_token,
    worker_with_running_job,
)
from taskq.testing.health import unique_health_sock_path
from taskq.testing.jobs import (
    error_info,
    make_enqueue_args,
    make_job_row,
)
from taskq.testing.otel import (
    _logging_configured_guard,
    _otel_enabled_guard,
    _otel_gauge_cache_guard,
)
from taskq.testing.pg import (
    DEFAULT_ACTORS,
    create_pending_job,
    create_running_job,
    create_worker,
    create_workered_running_job,
    drop_schema_bounded,
    get_job_triple,
    parse_detail,
    reset_schema,
    seed_actors,
    setup_running_job,
    truncate_schema,
)
from taskq.testing.settings import (
    make_integration_settings,
    make_integration_settings_dict,
)
from taskq.testing.template import (
    DEFAULT_TEMPLATE_PREFIX,
    create_migrated_scratch_db,
    drop_scratch_db,
    drop_template_db,
    template_db_name,
)
from taskq.worker.deps import WorkerDeps
from taskq.worker.health import HealthServer
from tests._loop_control import (
    _call_owner,  # pyright: ignore[reportPrivateUsage]  # Why: the ownership stamp the drain reads lives with the task factory that writes it.
)

# The rate-limit admission counters are module-level instruments; these
# readers isolate one per test, shared by every suite that asserts them.
from tests._ratelimit_metrics import (  # noqa: F401  # Why: fixture registration.
    acquire_dependency_failures_reader,  # pyright: ignore[reportUnusedImport]
    refund_failures_reader,  # pyright: ignore[reportUnusedImport]
)

# The template-database suites share one run-scoped harness plus the
# disposable container their role tests administer; they register here so each
# behaviour module asserts against the same harness instead of redefining it.
from tests._template_db_fixtures import (  # noqa: F401  # Why: fixture registration.
    role_admin_dsn,  # pyright: ignore[reportUnusedImport]
    role_container,  # pyright: ignore[reportUnusedImport]
    templates,  # pyright: ignore[reportUnusedImport]
)

# Fixture registration: pytest sees fixtures imported into conftest (the
# web_admin/_fixtures.py pattern — pytest 9.1.1 drops nested-conftest
# fixtures for non-adjacent argument lists). Only the fixtures register
# here; the pin files import the non-fixture helpers directly from
# tests._wf_fixtures. The per-line ignores repeat: pyright does not
# propagate the import block's first-line ignore.
from tests._wf_fixtures import (  # noqa: F401  # Why: fixture registration.
    createseam_redlog,  # pyright: ignore[reportUnusedImport]
    engine_redlog,  # pyright: ignore[reportUnusedImport]
    hitl_redlog,  # pyright: ignore[reportUnusedImport]
    ledger_redlog,  # pyright: ignore[reportUnusedImport]
    loop_redlog,  # pyright: ignore[reportUnusedImport]
    progress_redlog,  # pyright: ignore[reportUnusedImport]
    propagation_redlog,  # pyright: ignore[reportUnusedImport]
    redlog,  # pyright: ignore[reportUnusedImport]
    timer_cures_redlog,  # pyright: ignore[reportUnusedImport]
    timer_redlog,  # pyright: ignore[reportUnusedImport]
    versioning_redlog,  # pyright: ignore[reportUnusedImport]
    wedge_redlog,  # pyright: ignore[reportUnusedImport]
    wf_conn,  # pyright: ignore[reportUnusedImport]
    wf_g7_status_truth,  # pyright: ignore[reportUnusedImport]
    wf_pool,  # pyright: ignore[reportUnusedImport]
    wf_schema,  # pyright: ignore[reportUnusedImport]
    wf_sql,  # pyright: ignore[reportUnusedImport]
)
from tests.web_admin._fixtures import (
    _dev_env,
    make_app,
    make_app_with_backend,
    strict_csp_admin_app,
    strict_csp_admin_bundle,
    structlog_capture,
    stub_pool,
)

# The worker-start signal baseline for _host_signal_dispositions_restored
# (below); snapshotted on the fixture's first run in each xdist worker. A
# one-slot list, not a bare global: the fixture mutates the slot instead of
# rebinding the name. The mask slot carries the blocked-signal set the same
# snapshot took (None on a platform without pthread_sigmask).
_WORKER_BASELINE_SIGNALS: list[tuple[object, object, set[int | signal.Signals]] | None] = [None]

# ── Health-socket isolation ──────────────────────────────────────────────
# WorkerSettings.health_socket_path defaults to the shared production path
# /tmp/taskq_health.sock, and _main starts a real HealthServer. Under xdist,
# two workers inside _main concurrently race on that one filesystem path -
# the loser gets eaddrinuse (toctou window in create_unix_server's stale-file
# removal), or silently steals the socket from the live winner.
# unique_health_sock_path() mints per-test unique module-scoped paths for
# settings factories; the autouse fixture below redirects any
# HealthServer.start still targeting the shared default, so no test can ever
# bind it regardless of how its settings were built.

_SHARED_DEFAULT_HEALTH_SOCK = "/tmp/taskq_health.sock"  # noqa: S108  # Why: must match the WorkerSettings.health_socket_path default in settings.py; pinned by tests/test_health_socket_isolation.py.


def free_host_port() -> int:
    """An unused localhost TCP port, for pinning a container's host binding.

    Required by any test that stops and restarts a container and keeps
    using its host-mapped DSN: Docker does not preserve a Docker-assigned
    ephemeral host port across stop/start - it allocates a fresh one on
    start (measured on Linux: 34252 → 34253), silently invalidating every
    host DSN derived before the restart. An explicitly published port is
    part of the container's declared config and is restored verbatim.

    Bind-and-release: a port free now is almost certainly still free when
    Docker publishes it moments later.
    """
    import socket

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


# unique_health_sock_path is published as taskq.testing.health.unique_health_sock_path
# (imported above for the autouse redirect below). Test modules import it from
# the published path directly; only the redirect shim stays repo-specific.


collect_ignore_glob = [
    "probes_*.py"
]  # the adversarial probes: run-directly by explicit path, never the default collection


@pytest.fixture(autouse=True)
def _isolate_health_server_socket(  # pyright: ignore[reportUnusedFunction]  # Why: autouse fixture consumed implicitly by the test runner; pyright does not track fixture usage.
    monkeypatch: pytest.MonkeyPatch, request: pytest.FixtureRequest
) -> None:
    """Redirect HealthServer.start away from any path another server may hold.

    Rewrites the shared default path (the WorkerSettings default no test
    should bind) and any path this fixture already minted - the latter so a
    settings object reused across two start() calls (e.g. a worker-restart
    test) still yields two distinct sockets instead of the second start
    stealing the first server's live socket.
    """
    # Why: e2e runs workers in containers - no in-process HealthServer exists to isolate.
    if "e2e" in request.node.keywords:
        return
    original_start = HealthServer.start
    module = getattr(request.module, "__name__", "unknown")
    module = module.removeprefix("tests.test_").removeprefix("tests.")
    minted: set[str] = set()

    async def _start_isolated(self: HealthServer, deps: WorkerDeps) -> None:
        path = deps.settings.health_socket_path
        if path == _SHARED_DEFAULT_HEALTH_SOCK or path in minted:
            path = unique_health_sock_path(module)
            minted.add(path)
            deps.settings.health_socket_path = path
        await original_start(self, deps)

    monkeypatch.setattr(HealthServer, "start", _start_isolated)


@pytest.fixture(autouse=True)
def _isolate_workflow_app_registry() -> Iterator[None]:  # pyright: ignore[reportUnusedFunction]  # Why: autouse fixture consumed implicitly by the test runner.
    """Clear the workflow app registry around every test.

    the LEAKED-PROJECTION CLASS (named and fixed 2026-10-08): the
    boot projection (``project_workflow_actor_configs``) reads the
    process-global app registry at every in-process worker boot, so a
    WorkflowApp one module constructed keeps projecting its cohorts into
    every later test's boot on the same xdist worker. Two observed
    victims of the same mechanism, rotating with pytest-randomly's seed:

    - ``test_worker_bootstrap``: the boot synced the STRANGERS' rows
      (``wf-demo-*`` from the imported ``examples.workflows`` app) next
      to the test's own two — ``assert len(rows) == 2`` saw 9.
    - ``test_health_lifecycle``: the doc fence's app (default-named
      ``step`` actors — ``actor="wf"`` — landing on both ``classify``
      and ``cpu``) tripped the one-queue law at the boot's compile:
      ``WorkflowActorQueueConflictError`` before the test's own stubs ran.

    The registry is the src seam (``reset_app_registry_for_tests`` — the
    projection's only input); this fixture is the suite's law that a
    test's projection sees only what IT registered. Cleared at both ends:
    setup clears another module's import residue, teardown clears this
    test's own constructions. A within-test app registered after setup
    survives until teardown — the projection sees it for the test that
    made it and nobody else.
    """
    from taskq.workflows._worker_execution import reset_app_registry_for_tests

    reset_app_registry_for_tests()
    try:
        yield
    finally:
        reset_app_registry_for_tests()


@pytest.fixture(autouse=True)
def _host_signal_dispositions_restored() -> Iterator[None]:  # pyright: ignore[reportUnusedFunction]  # Why: autouse fixture consumed implicitly by the test runner.
    """Restore the worker's SIGTERM/SIGINT dispositions and signal mask.

    Defense-in-depth against the signal-leak class, of which the proven
    member is ``worker_main``'s former trailing ``SIGTERM = SIG_IGN``: an
    ignored disposition survives ``exec`` (unlike a handler, which resets
    to default), so one in-process call in an xdist worker silently
    re-armed every later subprocess of that worker to ignore SIGTERM - a
    sleeping child then ate the full 10s escalation budget of the
    shutdown-admin helper and died ``rc == -9`` (the moving-red class of
    2026-09-25/26). The leak itself is fixed at the entrypoints and pinned
    by ``test_worker_main_leaves_the_host_signal_disposition_alone``; this
    fixture is the floor that keeps any future in-process mutation from
    spilling into a subsequent test's subprocesses.

    The mask is part of the same floor: ``worker_main(...
    ignore_sigterm_on_exit=True)`` blocks SIGTERM across the loop's
    teardown, and a blocked signal is inherited across ``fork``/``exec``
    exactly like an ignored disposition is - a leaked block would leave a
    spawned child unable to receive its stop signal at all. Snapshot is
    taken once per worker (the dispositions and mask a fresh pytest worker
    starts with are the baseline) and the restore is unconditional and
    cheap. The mask half needs ``pthread_sigmask`` (POSIX); where the
    platform has none there is no mask to leak, and only the dispositions
    are held.
    """
    sigmask = getattr(signal, "pthread_sigmask", None)
    if _WORKER_BASELINE_SIGNALS[0] is None:
        _WORKER_BASELINE_SIGNALS[0] = (
            signal.getsignal(signal.SIGTERM),
            signal.getsignal(signal.SIGINT),
            sigmask(signal.SIG_BLOCK, set()) if sigmask is not None else set(),
        )
    yield
    baseline = _WORKER_BASELINE_SIGNALS[0]
    assert baseline is not None  # Why: set above on the same call's setup pass.
    sigterm_baseline, sigint_baseline, mask_baseline = baseline
    if signal.getsignal(signal.SIGTERM) is not sigterm_baseline:
        signal.signal(signal.SIGTERM, sigterm_baseline)
    if signal.getsignal(signal.SIGINT) is not sigint_baseline:
        signal.signal(signal.SIGINT, sigint_baseline)
    if sigmask is not None and sigmask(signal.SIG_BLOCK, set()) != mask_baseline:
        sigmask(signal.SIG_SETMASK, mask_baseline)


@pytest.fixture(autouse=True)
def _reset_oidc_saml_cached() -> Iterator[None]:  # pyright: ignore[reportUnusedFunction]  # Why: autouse fixture consumed implicitly by the test runner.
    """Reset dotenvmodel cached() singletons for OIDC/SAML settings after each test.

    ``settings.oidc`` and ``settings.saml`` use dotenvmodel's
    ``OIDCSettings.cached()`` / ``SAMLSettings.cached()``, which returns a process-wide
    singleton - the environment is read on first access and the same instance
    returned thereafter. Without this reset, a test that sets
    ``TASKQ_OIDC_*`` / ``TASKQ_SAML_*`` env vars and accesses the property
    would leak the cached instance into subsequent tests, silently giving them
    stale values. ``reset_cached()`` is a no-op when the cache is cold.
    """
    yield
    OIDCSettings.reset_cached()
    SAMLSettings.reset_cached()


@pytest.fixture(autouse=True)
def _reset_admin_run_now_cooldown(request: pytest.FixtureRequest) -> Iterator[None]:  # pyright: ignore[reportUnusedFunction]  # Why: autouse fixture consumed implicitly by the test runner.
    """Clear the admin run-now cooldown around every test.

    ``taskq.web.admin.ops`` keeps the run-now cooldown (``_last_schedule_run``,
    10 s, keyed on the loop clock) in a process-wide map. Fresh schedule UUIDs
    per test already keep it from colliding across tests; clearing it here
    keeps the whole class uniformly closed rather than leaning on key-space
    luck. The admin's clock-offset and Redis-health caches need no reset: they
    belong to the bundle that renders with them, so every test that builds an
    app gets fresh ones.
    """
    # Why: e2e runs the admin UI in containers - the in-process cooldown is irrelevant.
    if "e2e" in request.node.keywords:
        yield
        return
    try:
        from taskq.web.admin import ops as admin_ops
    except ImportError:
        # The fastapi extra is not installed - nothing to reset.
        yield
        return

    def _reset() -> None:
        admin_ops._last_schedule_run.clear()  # pyright: ignore[reportPrivateUsage]  # Why: test isolation seam for a module-global TTL map with no other reset surface.

    _reset()
    try:
        yield
    finally:
        _reset()


@pytest.fixture(autouse=True)
def _reset_notify_module_globals() -> Iterator[None]:  # pyright: ignore[reportUnusedFunction]  # Why: autouse fixture consumed implicitly by the test runner; pyright does not track fixture usage.
    """Reset the notify module's process-global listener bookkeeping around
    every test.

    ``taskq.worker.notify`` keeps two module-level registries - the active
    listener set and the per-backend connected lookup - that production
    code writes whenever a real notify listener runs, and that test files
    read directly. Each of those files carried an identical
    file-local copy of this reset; the copies are promoted here as one
    shared fixture (the same promotion used for the admin run-now cooldown)
    so the globals are isolated for every test -
    including any future file that drives the real listener machinery
    without knowing about the bookkeeping.

    Cleared IN PLACE, never rebound: the test files import the two
    objects by value (``from taskq.worker.notify import _active_listeners``),
    so they hold direct references - a rebind would leave their held
    objects stale while the module moved on. The clears take the module's
    registry lock so they honour the same mutation discipline production
    uses (the OTel reader thread can observe these registries mid-test).
    """
    from taskq.worker.notify import (
        _active_listeners,
        _active_listeners_lock,
        _connected_lookup,
    )

    def _clear_registries() -> None:
        with _active_listeners_lock:  # pyright: ignore[reportPrivateUsage]  # Why: test isolation seam for module-global registries with no other reset surface.
            _active_listeners.clear()  # pyright: ignore[reportPrivateUsage]  # Why: same seam as above.
            _connected_lookup.clear()  # pyright: ignore[reportPrivateUsage]  # Why: same seam as above.

    _clear_registries()
    try:
        yield
    finally:
        _clear_registries()


@pytest.fixture()
def notify_parse_failed_count(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    """Count increments of ``taskq.notify.payload_parse_failed`` for one test.

    The counter is a module-level OTel instrument; rebinding it is cheaper
    and more precise than standing up a meter reader per callback test, and
    three notify suites assert the same drop contract.
    """
    import taskq.worker.notify as notify_mod

    calls = [0]

    class _CountingCounter:
        def add(self, amount: int, **_attrs: object) -> None:
            calls[0] += amount

    monkeypatch.setattr(notify_mod, "_notify_payload_parse_failed_counter", _CountingCounter())
    return calls


@pytest.fixture(autouse=True)
def _reset_warn_once_stamps() -> Iterator[None]:  # pyright: ignore[reportUnusedFunction]  # Why: autouse fixture consumed implicitly by the test runner; pyright does not track fixture usage.
    """Reset the log-once warning stamps around every test.

    Three production modules gate a WARNING to at most once per 60s
    window through process-global monotonic stamps:
    ``worker/dispatch._reporter_defect_warned`` (the error-reporter-defect
    warning), ``worker/_consumer._dependency_failure_warned`` (the
    rate-limit-dependency-failure warning) and
    ``progress/_publish._publish_failure_warned`` (the publish-failure
    warning). A test that drives the warned path leaves a stamp; any
    LATER test in the same xdist worker that drives the same warning
    class within 60s of wall time and asserts on its emission finds it
    silently suppressed - a failure that depends on which tests ran
    before it in the same process, i.e. on pytest-randomly's shuffle.
    The red this fixture answers was observed on the publish half (the
    pins in test_progress_publish.py, fixed file-locally in 865565b1
    when the window gate shipped); the dispatch and _consumer stamps
    have the same shape and the same 60s windows but no reset and, so
    far, no second warning-existence pin to suppress - the fixture
    closes the CLASS for every current and future pin instead of each
    new pin rediscovering the file-local fix. The
    ``_publish_failure_warned`` half was fixed file-locally
    (monkeypatching a fresh dict per test); this fixture promotes the
    reset to every test, the same promotion ``_reset_notify_module_globals``
    made from five file-local copies.

    Cleared IN PLACE, never rebound: the one file-local fix rebinds the
    module attribute by monkeypatch, but importers that read the dict by
    value (``from module import _x_warned``) would be left holding a
    stale object - the same in-place discipline
    ``_reset_notify_module_globals`` documents.
    """
    _reset_warn_once_stamps_reset()
    try:
        yield
    finally:
        _reset_warn_once_stamps_reset()


def _reset_warn_once_stamps_reset() -> None:
    """The reset body of :func:`_reset_warn_once_stamps`, module-level so
    ``tests/test_harness_guards.py`` can exercise it directly (a fixture
    cannot be re-entered through the real request)."""
    import taskq.progress._publish as publish_mod
    import taskq.worker._consumer as consumer_mod
    import taskq.worker.dispatch as dispatch_mod
    import taskq.workflows._sweep as wf_sweep_mod

    dispatch_mod._reporter_defect_warned.clear()  # pyright: ignore[reportPrivateUsage]  # Why: test isolation seam for module-global log-once stamps with no other reset surface.
    consumer_mod._dependency_failure_warned.clear()  # pyright: ignore[reportPrivateUsage]  # Why: same seam as above.
    publish_mod._publish_failure_warned.clear()  # pyright: ignore[reportPrivateUsage]  # Why: same seam as above.
    wf_sweep_mod._null_stamp_last_warned.clear()  # pyright: ignore[reportPrivateUsage]  # Why: same seam as above (the retention arms' NULL-stamp re-warn stamps).


def _leaked_pending_task_report(
    before: set[asyncio.Task[object]], after: set[asyncio.Task[object]]
) -> str | None:
    """The loud failure text for tasks a test left pending on its event
    loop, or ``None`` when nothing leaked.

    Module-level (not fixture-local) so ``tests/test_harness_guards.py``
    can exercise the classification directly - the report is the guard's
    whole contract: a leak must be named, never silently tolerated.
    """
    leaked = sorted(
        (t for t in after - before if not t.done()),
        key=lambda t: t.get_name(),
    )
    if not leaked:
        return None
    lines = [
        f"  - task {t.get_name()!r} still pending; coroutine: {t.get_coro()!r}" for t in leaked
    ]
    return "\n".join(lines)


def _call_window_leak_report(window: list[asyncio.Task[object]]) -> str | None:
    """The loud failure text for tasks that were pending at CALL END - the
    instant the test's own body finished - but that are no longer pending
    by the time the guard's teardown runs.

    The guard's live diff (``_leaked_pending_task_report`` above) checks
    the loop at guard-teardown time.  Between the test's last statement
    and that check, pytest tears the test's OTHER function fixtures down -
    and every teardown await runs the loop, giving residue a chance to
    finish (or be finished by its reaper) before the guard looks.  A
    worker bootstrap left mid-drain at test end is exactly that shape:
    it kept writing shared state into the teardown window - and would
    have kept going into the next test had the drain been slower - yet
    the live diff scores it green (probed unguarded on this repo: a task
    minted by a test body and reaped by an awaiting teardown fixture
    passed the guard untouched). The call-window snapshot is the guard's
    memory of test-end state; anything captured there is named, so a
    leak fails the LEAKING TEST even when it dies before the guard's
    check instant.
    """
    if not window:
        return None
    lines = [
        f"  - task {t.get_name()!r} pending at test end (finished or reaped "
        f"during teardown without the test awaiting it); coroutine: {t.get_coro()!r}"
        if t.done()
        else f"  - task {t.get_name()!r} still pending; coroutine: {t.get_coro()!r}"
        for t in window
    ]
    return "\n".join(lines)


#: The module event loop the guard's baseline was taken on - stashed by
#: the guard fixture at setup, read by the call-phase snapshot hook below
#: (a sync hook, off the loop: the loop is idle between pytest phases, so
#: :func:`asyncio.all_tasks` with an explicit loop is the safe read).
_GUARD_LOOP_KEY: pytest.StashKey[asyncio.AbstractEventLoop] = pytest.StashKey()

#: Tasks minted during the call phase and still pending at call end - the
#: test-end residue snapshot (see ``_call_window_leak_report``).
_GUARD_CALL_WINDOW_KEY: pytest.StashKey[list[asyncio.Task[object]]] = pytest.StashKey()

#: Everything pending when the call phase started: the guard's baseline
#: plus the function fixtures' tasks. The drain's ownership set is the
#: call phase's own tasks (this snapshot minus the baseline), so a
#: function fixture's task is never drained or cancelled by the guard.
_GUARD_CALL_START_KEY: pytest.StashKey[set[asyncio.Task[object]]] = pytest.StashKey()


@pytest.hookimpl(wrapper=True)
def pytest_runtest_call(item: pytest.Item) -> object:
    """Snapshot the test-end residue: tasks minted during THIS call and
    still pending when the call phase ends (before any fixture teardown
    can reap them).

    Bounded and cheap: two :func:`asyncio.all_tasks` set diffs per async
    item, the same primitive the guard's baseline diff uses.  The window
    is read only when the guard stashed a loop for this item (async items
    on the module loop); sync tests mint no loop tasks and skip.  The
    snapshot is captured even when the call raises - a settle-assertion
    failure unwinding through ``finally`` blocks is exactly the path
    whose residue must be remembered.
    """
    loop = item.stash.get(_GUARD_LOOP_KEY, None)
    if loop is None:
        result = yield
        return result
    pending_at_call_start = asyncio.all_tasks(loop)
    item.stash[_GUARD_CALL_START_KEY] = pending_at_call_start
    try:
        result = yield
    finally:
        with contextlib.suppress(RuntimeError):  # a loop torn down mid-call cannot be snapshotted
            pending_at_call_end = asyncio.all_tasks(loop)
            # Minted during the call = pending now but not at call start.
            # Tasks that completed inside the call are absent (done tasks
            # are filtered); fixture-owned tasks pending since setup are
            # in both sets and exempt - their owner reaps them.
            item.stash[_GUARD_CALL_WINDOW_KEY] = list(pending_at_call_end - pending_at_call_start)
    return result


#: The central drain's bounds: the whole drain is bounded by the budget
#: (under the 300s per-test timeout); the natural-completion grace inside
#: it sits at the dispatcher command timeout's 5s default, so a healthy
#: release finishes naturally instead of being cancelled and detached;
#: after that each cancel step waits up to ``_DRAIN_CANCEL_STEP_SECONDS``
#: for the cancelled set before the drain re-checks for spawned children.
#:
#: Read at call time (``_drain_to_quiescence`` resolves each ``None``
#: argument from these module globals) so the guard's own tests can
#: tighten them for the duration of one test: the leak-guard pins drive
#: deliberately-leaking bodies and would otherwise pay the production
#: bounds on every case.
_DRAIN_BUDGET_SECONDS = 10.0
_DRAIN_NATURAL_GRACE_SECONDS = 5.0
_DRAIN_CANCEL_STEP_SECONDS = 1.0

#: The benign release-tail class is the real asyncpg pool release only:
#: the task's coroutine must be the installed
#: ``asyncpg.pool.PoolConnectionHolder.release`` code object itself. The
#: identity survives the coroutine's completion, and a compiled forgery
#: with the same filename and qualname does not pass it. If asyncpg
#: cannot be imported, the allowlist is empty: every drained call-end
#: task fails (loudly, never silently allowed).
_asyncpg_release_code: "types.CodeType | None" = None
_asyncpg_release_code_loaded = False


def _asyncpg_release_code_object() -> "types.CodeType | None":
    """The installed release code object, loaded once; ``None`` when
    asyncpg cannot be imported."""
    global _asyncpg_release_code, _asyncpg_release_code_loaded
    if not _asyncpg_release_code_loaded:
        _asyncpg_release_code_loaded = True
        try:
            import asyncpg.pool

            _asyncpg_release_code = asyncpg.pool.PoolConnectionHolder.release.__code__
        except Exception:  # Why: any import failure empties the allowlist; the drain then fails every drained leak loudly instead of allowing it.
            _asyncpg_release_code = None
    return _asyncpg_release_code


def _is_benign_release_tail(task: asyncio.Task[object]) -> bool:
    """Whether a drained call-end task is the known benign release-tail
    class: the task's coroutine is the installed asyncpg
    ``PoolConnectionHolder.release`` code object itself. The identity
    survives the coroutine's completion, and a compiled forgery with the
    same filename and qualname does not pass it. Without asyncpg the
    allowlist is empty and nothing is benign."""
    release_code = _asyncpg_release_code_object()
    if release_code is None:
        return False
    code = getattr(task.get_coro(), "cr_code", None)
    return code is release_code


async def _drain_to_quiescence(
    loop: asyncio.AbstractEventLoop,
    tasks: set[asyncio.Task[object]],
    *,
    budget: float | None = None,
    natural_grace: float | None = None,
    cancel_step: float | None = None,
) -> tuple[list[asyncio.Task[object]], list[asyncio.Task[object]]]:
    """Drain a leaked task tree to quiescence, bounded by *budget*.

    First a natural-completion grace (no cancel: healthy finishing work,
    like an in-flight pool release, is not interrupted), then
    cancel-and-await, repeating for tasks the drained ones spawned, until
    nothing is pending or the budget expires. Returns ``(drained,
    survivors)``: the drained completed and are the caller's to classify
    (the release tails are benign, the rest are the test's failure); the
    survivors failed the bound and always fail the test.

    The three bounds default to the module constants, resolved here rather
    than at import so the guard's tests can tighten them per test.
    """
    if budget is None:
        budget = _DRAIN_BUDGET_SECONDS
    if natural_grace is None:
        natural_grace = _DRAIN_NATURAL_GRACE_SECONDS
    if cancel_step is None:
        cancel_step = _DRAIN_CANCEL_STEP_SECONDS
    deadline = loop.time() + budget
    # The ownership seeds: the call-end window's tasks, done or pending.
    # A seed's context carries the call owner (the root test task the
    # loop's task factory stamped); every pending task whose context
    # carries one of those owners is call-owned too, including an orphan
    # whose parent finished before the guard ran, and a task created by a
    # done callback (the callback runs in the registering task's context
    # copy). A task whose context has none of the owners is not the
    # test's and is never drained.
    roots = {t.get_context().get(_call_owner) for t in tasks} - {None}
    pending = {t for t in tasks if not t.done()} | {
        t
        for t in asyncio.all_tasks(loop)
        if t not in tasks
        and not t.done()
        and t is not asyncio.current_task()
        and t.get_context().get(_call_owner) in roots
    }
    processed: set[asyncio.Task[object]] = set(tasks)
    drained: list[asyncio.Task[object]] = []

    cancelling = False
    while pending and loop.time() < deadline:
        if not cancelling:
            await asyncio.wait(pending, timeout=min(natural_grace, deadline - loop.time()))
            cancelling = True
        else:
            for t in pending:
                t.cancel()
            await asyncio.wait(pending, timeout=min(cancel_step, deadline - loop.time()))
        completed = {t for t in pending if t.done()}
        for t in completed:
            # The drain owns the tasks it completed: retrieve their
            # outcome so asyncio never reports it unretrieved.
            with contextlib.suppress(asyncio.CancelledError):
                t.exception()
        drained.extend(sorted(completed, key=lambda t: t.get_name()))
        processed |= pending
        # A task that swallowed its cancellation is still pending: it
        # stays in the drain. A pending task carrying a call owner joins
        # it; everything else (a fixture teardown's own task) is not the
        # test's and is left alone.
        pending = {t for t in pending if not t.done()} | {
            t
            for t in asyncio.all_tasks(loop)
            if t not in processed
            and not t.done()
            and t is not asyncio.current_task()
            and t.get_context().get(_call_owner) in roots
        }
    survivors = sorted(pending, key=lambda t: t.get_name())
    drained = sorted(set(drained) - set(survivors), key=lambda t: t.get_name())
    return drained, survivors


@pytest.fixture(autouse=True)
async def _fail_on_leaked_asyncio_tasks(request: pytest.FixtureRequest) -> AsyncIterator[None]:  # pyright: ignore[reportUnusedFunction]  # Why: autouse fixture consumed implicitly by the test runner; pyright does not track fixture usage.
    """Fail loudly when a test leaves an asyncio task still pending.

    The suite's event loops are MODULE-scoped (``asyncio_default_test_loop_scope
    = "module"``), so a loop task a test leaves uncancelled - or cancels
    without awaiting - stays alive on the module's loop and advances at
    every later test's await points, exactly the window in which it can
    write process-global state (the obs gauge caches, registries, caches)
    into a test that never asked for it.  The leak is a defect at the
    test that created the task, so the failure lands there, naming the
    task: cancel-and-await on every path is the suite's own loop-teardown
    doctrine (``_stop_loop`` in tests/_leader_sweep_fixtures.py, the
    leader_task finally blocks in test_otel_integration.py).

    Before failing, the guard drains the call phase's own tasks: the
    call-end residue and everything descended from it (the creator links
    the loop's task factory records), with a natural-completion grace (a
    pool release tail in flight finishes instead of being cancelled),
    then cancel-and-await, bounded by ``_DRAIN_BUDGET_SECONDS``. A
    drained leak is allowed only when it is the benign release-tail
    class (the installed asyncpg pool release); it is named in the
    report's warnings section. Nothing else is exempt: the loop task a
    real SSE drive mints (sse-starlette's per-thread shutdown watcher)
    is ended where it is minted — the SSE-driving helpers wrap their
    drives in ``tests._sse_asgi.settled_sse_shutdown_watcher`` /
    ``settle_sse_library_watcher``, the library's public
    application-exit contract — and a watcher that reaches this guard is
    a leak like any other task. Any task the test left
    pending at call end fails the test even when the drain completed it:
    a task that outlives the assertions can write shared state after
    they ran. Tasks that survive the bound fail too. The drain is the
    class-wide containment: a missed task cannot outlive its test and
    poison the next one.

    Baseline-snapshot diff, not an absolute check: tasks that were already
    pending when the test started (a module-scoped fixture's long-lived
    worker) are this test's inheritance, not its leak, and stay exempt;
    only tasks THIS test minted and left unfinished fail.  Sync tests and
    loop-less contexts are a vacuous pass (no loop to leak onto in this
    thread); the fixture runs on the module loop for async items, which
    is where every loop task in the suite lives.
    """
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        # No running loop in this thread (a sync test, or a fixture
        # evaluated outside asyncio): nothing this test could have
        # scheduled on a loop is alive to leak.
        yield
        return
    request.node.stash[_GUARD_LOOP_KEY] = loop
    from tests._loop_control import install_parent_link_factory  # the ownership factory

    install_parent_link_factory(loop)
    try:
        yield
    finally:
        # The central quiescence drain. Ownership is the call phase's own
        # tasks: minted during the call (outside the call-start snapshot) and
        # still pending at call end. A task created after the call (a fixture
        # teardown's) is not the test's and is never drained or failed here.
        call_start = request.node.stash.get(_GUARD_CALL_START_KEY, set())
        window_residue = [
            t for t in request.node.stash.get(_GUARD_CALL_WINDOW_KEY, []) if t not in call_start
        ]
        # The drain's set: the residue still pending at the guard's check.
        # A residue task already done here was reaped by the teardown
        # window, not by the drain, and keeps its own failure below. The
        # drain still runs on an all-done residue: its descendant scan is
        # how an orphan child (spawned by a finished window task) is
        # found.
        pending_at_check = {t for t in window_residue if not t.done()}
        drain_failed_report: str | None = None
        drained_warning: str | None = None
        # The rest of the residue: completed during the teardown window,
        # before the drain ran. The same predicate classifies it: a
        # benign release is allowed and named; anything else fails.
        done_residue = [
            t
            for t in request.node.stash.get(_GUARD_CALL_WINDOW_KEY, [])
            if t.done() and t not in pending_at_check and t not in call_start
        ]
        for t in done_residue:
            # The guard owns the residue: retrieve the outcome of every
            # completed task (early or drained), so a release that errored
            # on its holder is not reported as an unretrieved exception.
            with contextlib.suppress(asyncio.CancelledError):
                t.exception()
        benign = [t for t in done_residue if _is_benign_release_tail(t)]
        early_failed = [t for t in done_residue if not _is_benign_release_tail(t)]
        if window_residue:
            drained, survivors = await _drain_to_quiescence(loop, set(window_residue))
            benign += [t for t in drained if _is_benign_release_tail(t)]
            not_benign = [t for t in drained if not _is_benign_release_tail(t)]
            if benign:
                drained_warning = (
                    drained_warning + "\n" if drained_warning is not None else ""
                ) + "\n".join(
                    f"  - task {t.get_name()!r} drained (release tail); coroutine: {t.get_coro()!r}"
                    for t in benign
                )
            if not_benign:
                drain_failed_report = (
                    "test asserted before a task it left pending finished; "
                    "the drain completed it and the write outlived the "
                    "assertions:\n"
                    + "\n".join(
                        f"  - task {t.get_name()!r} drained; coroutine: {t.get_coro()!r}"
                        for t in not_benign
                    )
                )
            if survivors:
                names = _leaked_pending_task_report(set(), set(survivors)) or ""
                drain_failed_report = (
                    (drain_failed_report + "\n" if drain_failed_report else "")
                    + "the drain gave up on task(s) that ignored the bound:\n"
                    + names
                )
        if drained_warning is not None:
            request.node.add_report_section(
                "warnings", "leaked asyncio tasks (drained)", drained_warning
            )
        report = drain_failed_report
        # The test-end residue: tasks minted during the call phase and
        # still pending when the test's body finished. A task the drain
        # completed is cleaned (it was in the live pending set above and
        # is not named here); the window names the ones whose
        # teardown-window finish would otherwise hide them (see
        # ``_call_window_leak_report``). Both land on the leaking test -
        # never on the next one.
        window_report = _call_window_leak_report(early_failed)
        if window_report is not None:
            report = report + "\n" + window_report if report is not None else window_report
        if report is not None:
            pytest.fail(
                "test left asyncio task(s) still pending on the module event loop - "
                "a live loop keeps writing shared state into later tests. "
                "Cancel and await every task the test created:\n" + report,
                pytrace=False,
            )


@pytest.fixture(scope="session", autouse=True)
def _no_developer_dotfiles(  # pyright: ignore[reportUnusedFunction]  # Why: autouse fixture consumed implicitly by the test runner; pyright does not track fixture usage.
    tmp_path_factory: pytest.TempPathFactory,
) -> Iterator[None]:
    """Make the whole suite hermetic w.r.t. the developer's gitignored dotfiles.

    dotenvmodel resolves values from the ``.env`` cascade (``.env`` →
    ``.env.local`` → ``.env.{env}`` → ``.env.{env}.local``, rooted at
    ``DOTENV_DIR`` or the CWD) as well as the process environment, so a
    developer's own file is a value source for every load that does not set
    one. ``.env.example`` tells developers to create exactly such a file with
    ``TASKQ_PG_DSN=postgresql://taskq:taskq@localhost:5432/taskq`` - so on a
    dev machine the ``settings`` fixture below would silently load the
    developer's own DSN and ``pg_conn`` would then run
    ``DROP SCHEMA … CASCADE`` against the developer's database.

    Pointing ``DOTENV_DIR`` at an empty directory makes every ``.load()`` see
    zero dotfiles without touching, moving, or reading the real files. The
    directory must exist: dotenvmodel's ``load_env_files`` raises
    ``FileNotFoundError`` for a missing ``DOTENV_DIR``
    (``dotenvmodel/loading.py``). Every other variable in ``DOTENV_KNOB_VARS``
    (``DOTENV_READ_ENVIRON``, ``DOTENV_READ_DOTFILES``, ``DOTENV_OVERRIDE``,
    ``DOTENV_LOAD_LOCAL``, ``ENV``) is cleared at session start too so an
    ambient shell knob cannot flip precedence or suppress environment reads;
    per-test ``monkeypatch.setenv`` calls still override these cleanly inside
    individual tests and undo back to the isolated baseline.

    A raw ``pytest.MonkeyPatch()`` instance is used, not the function-scoped
    ``monkeypatch`` fixture (which has no session scope): ``MonkeyPatch`` is
    the sanctioned env seam with correct undo semantics. ``DOTENV_DIR`` is the
    one variable that CANNOT flow through ``TaskQSettings`` - it is the input
    that tells dotenvmodel where to look for dotfiles before any settings
    object exists. Setting it in the test process also makes subprocess
    children spawned with ``env={**os.environ, ...}`` (e.g. the
    ``taskq ui serve`` and e2e entry scripts, which call
    ``WorkerSettings.load()`` themselves) hermetic for the same reason.
    """
    empty_dir = tmp_path_factory.mktemp("no-dotfiles")
    mp = pytest.MonkeyPatch()
    for knob in DOTENV_KNOB_VARS:
        mp.delenv(knob, raising=False)
    mp.setenv("DOTENV_DIR", str(empty_dir))
    try:
        yield
    finally:
        mp.undo()


#: The variables that ask the worker CLI to install SDK exporter providers
#: (``taskq.obs.configure_exporters``). Stripped for the whole suite: the
#: process-global providers are set-once, so a developer's ambient
#: ``OTEL_EXPORTER_OTLP_ENDPOINT`` would otherwise let the first CLI test
#: install real exporters into the test process and shadow every later
#: test's meter isolation.
_OTEL_EXPORTER_TRIGGER_ENVS: tuple[str, ...] = (
    "OTEL_EXPORTER_OTLP_ENDPOINT",
    "OTEL_TRACES_EXPORTER",
    "OTEL_METRICS_EXPORTER",
    "OTEL_LOGS_EXPORTER",
    "OTEL_SDK_DISABLED",
    "TASKQ_OTEL_AUTOCONFIGURE",
    "TASKQ_METRICS_PORT",
)


@pytest.fixture(scope="session", autouse=True)
def _no_ambient_otel_exporter_env() -> Iterator[None]:  # pyright: ignore[reportUnusedFunction]  # Why: autouse fixture consumed implicitly by the test runner; pyright does not track fixture usage.
    """Make the suite hermetic w.r.t. the developer's ambient OTel exporter
    variables - see ``_OTEL_EXPORTER_TRIGGER_ENVS``. Tests that exercise
    the wiring set the variables they need explicitly (and run the
    set-once provider scenarios in subprocesses)."""
    mp = pytest.MonkeyPatch()
    for var in _OTEL_EXPORTER_TRIGGER_ENVS:
        mp.delenv(var, raising=False)
    try:
        yield
    finally:
        mp.undo()


@pytest.fixture(scope="session", autouse=True)
def _sweep_health_sock_files() -> Iterator[None]:  # pyright: ignore[reportUnusedFunction]  # Why: autouse fixture consumed implicitly by the test runner; pyright does not track fixture usage.
    """Sweep this process's own tq-*-<pid>-*.sock files after the session.

    HealthServer.stop() unlinks under normal completion; this is a backstop
    for abnormal termination. Scoped to this PID only, so it can never touch
    another worker's or session's socket files.
    """
    yield
    for path in glob.glob(f"/tmp/tq-*-{os.getpid()}-*.sock"):  # noqa: S108  # Why: matches unique_health_sock_path's own prefix.
        with contextlib.suppress(OSError):
            os.unlink(path)


@pytest.fixture(scope="session", autouse=True)
def _publish_run_isolation_token(  # pyright: ignore[reportUnusedFunction]  # Why: autouse fixture consumed implicitly by the test runner; pyright does not track fixture usage.
    tmp_path_factory: pytest.TempPathFactory,
) -> Iterator[None]:
    """Publish the per-invocation isolation token for this run, once, before
    any naming helper runs (autouse session fixtures instantiate before every
    module/function fixture of the tests they apply to).

    The token feeds every hashed per-module/per-test database and schema name
    (``_module_db_name`` here, ``_schema_name_from_test`` /
    ``_schema_name_from_module`` in :mod:`taskq.testing.fixtures`) via
    :func:`taskq.testing.fixtures.run_isolation_token`, keeping two xdist
    workers of this invocation from hashing the same module or node id to the
    same database or schema on the invocation's one shared pair.

    Invocation-uniqueness of the token is defense-in-depth, not the isolation
    mechanism: the pair itself is per-invocation
    (:func:`taskq.testing._shared_containers.invocation_state_dir`), so two
    invocations' names can never land in one cluster - if that isolation ever
    regressed, distinct tokens would keep the runs' names from colliding on
    whatever they ended up sharing.

    the TOKEN IS the FULL BASETEMP PATH (the mutual-drop class's root fix,
    2026-10-08): the invocation-unique numbered dir (``pytest-N``) PLUS the
    xdist worker's own subdirectory (``popen-gwK``) - invocation-unique and
    worker-distinct in one string, which neither candidate alone is. The
    plain worker id is not invocation-unique: ``gw7`` is identical in every
    ``-n 8`` invocation on the box, so two overlapping invocations (or a
    parent session and its own subprocess pytest - the scratch scenarios) hashing
    (worker, module) landed the same database name on one cluster, and each
    side's ``DROP DATABASE ... WITH (FORCE)`` killed the other's live
    connections mid-test - the hold round ``InvalidCatalogNameError`` at the
    fuzz pins, every victim green solo. A subprocess pytest also mints its
    own fresh ``pytest-M`` root (the lowest free number), so its basetemp
    path is distinct from its parent's by construction - the scratch child
    can never re-hash the parent's names, whatever it inherits.
    """
    token = str(tmp_path_factory.getbasetemp())
    # A raw ``MonkeyPatch`` instance, not the function-scoped fixture (this is
    # session-scoped): the sanctioned env seam with correct undo semantics -
    # a bare ``os.environ[...] =`` here would be the test tree's one direct
    # env write, with no teardown on the failure path.
    mp = pytest.MonkeyPatch()
    mp.setenv(RUN_TOKEN_ENV_VAR, token)
    try:
        yield
    finally:
        mp.undo()


class _FakePool:
    """Stub asyncpg.Pool for unit tests that need WorkerDeps without real I/O."""

    def __init__(self) -> None:
        self._conn = _FakeConn()

    def acquire(self, timeout: float | None = None) -> "_FakeConnCtx":
        return _FakeConnCtx(self._conn)


class _FakeConn:
    """Stub asyncpg.Connection with no-op execute/fetch/fetchrow/transaction."""

    async def execute(self, *args: object, **kwargs: object) -> str:
        return "OK"

    async def fetch(self, *args: object, **kwargs: object) -> list[object]:
        return []

    async def fetchrow(self, *args: object, **kwargs: object) -> None:
        return None

    async def fetchval(self, *args: object, **kwargs: object) -> object:
        # None reads as "not snapshot-isolated" to the retirement check's
        # isolation read, so a stubbed boot takes the fresh-read half.
        return None

    def transaction(self) -> "_FakeConnCtx":
        return _FakeConnCtx(self)

    def is_in_transaction(self) -> bool:
        """Model a caller-owned connection with an open transaction."""
        return True


class _FakeConnCtx:
    """Async context manager for _FakeConn."""

    def __init__(self, conn: object) -> None:
        self._conn = conn

    async def __aenter__(self) -> object:
        return self._conn

    async def __aexit__(self, *args: object) -> None:
        pass


@pytest.fixture(autouse=True)
def _clean_rate_limit_registry(request: pytest.FixtureRequest) -> Iterator[None]:  # pyright: ignore[reportUnusedFunction] # Why: autouse fixture called by pytest; pyright cannot detect autouse fixtures.
    """Isolate the global rate-limit singleton per test.

    Actor decorators register rate limits into the module-level
    ``RateLimitRegistry`` singleton as import-time side effects, and pytest
    imports every collected module before running any test - so by the
    first test, the registry already holds ALL modules' entries.

    The registry has seven module-level dicts plus two float timestamps that
    can carry state across tests: ``_rate_limits``, ``_reservations``,
    ``_keyed_reservation_last_used``, ``_keyed_rate_limit_last_used``, the
    keyed-reservation pending-reclaim set and heal-stamp dicts, and the
    heal-failure log-once stamps. The keyed dicts are populated by lazy
    keyed-ref materialization
    (``_resolve_reservation_name`` / ``_resolve_rate_limit_name``) and
    would leak across tests if not isolated - a test that materializes a
    keyed ref against the real singleton would leave tracking entries
    that a subsequent test's cap-check or eviction logic could observe.
    The two opportunistic-eviction scan timestamps
    (``_keyed_*_last_eviction_scan``) are likewise reset so a prior
    test's cap-hit can't suppress a later test's expected scan.

    * Unit tests: cleared outright via the public
      :meth:`RateLimitRegistry.clear` (which resets every state field,
      including the opportunistic-eviction scan timestamps) -
      ``sync_rate_limit_buckets`` / ``sync_slots`` (called from ``_main``)
      would otherwise attempt pool I/O on stub-pool objects.
    * Integration tests: snapshot-and-restore - entries a test adds (or
      removes) are reverted afterwards so nothing leaks FORWARD into
      later tests. The worker additionally filters the registry by its
      own schema at bootstrap (see ``worker/_bootstrap.py``), so leftover
      foreign-schema entries are inert.
    """
    # Why: rate limiting runs inside the worker container; the in-process registry is irrelevant.
    if "e2e" in request.node.keywords:
        yield
        return
    from taskq.ratelimit.registry import registry as _rl

    if "integration" in request.node.keywords:
        snapshot_limits = dict(_rl._rate_limits)  # pyright: ignore[reportPrivateUsage]
        snapshot_reservations = dict(_rl._reservations)  # pyright: ignore[reportPrivateUsage]
        snapshot_keyed_res = dict(_rl._keyed_reservation_last_used)  # pyright: ignore[reportPrivateUsage]
        snapshot_keyed_rl = dict(_rl._keyed_rate_limit_last_used)  # pyright: ignore[reportPrivateUsage]
        snapshot_scan_res = _rl._keyed_reservation_last_eviction_scan  # pyright: ignore[reportPrivateUsage]
        snapshot_scan_rl = _rl._keyed_rate_limit_last_eviction_scan  # pyright: ignore[reportPrivateUsage]
        yield
        _rl._rate_limits.clear()  # pyright: ignore[reportPrivateUsage]
        _rl._rate_limits.update(snapshot_limits)  # pyright: ignore[reportPrivateUsage]
        _rl._reservations.clear()  # pyright: ignore[reportPrivateUsage]
        _rl._reservations.update(snapshot_reservations)  # pyright: ignore[reportPrivateUsage]
        _rl._keyed_reservation_last_used.clear()  # pyright: ignore[reportPrivateUsage]
        _rl._keyed_reservation_last_used.update(snapshot_keyed_res)  # pyright: ignore[reportPrivateUsage]
        _rl._keyed_rate_limit_last_used.clear()  # pyright: ignore[reportPrivateUsage]
        _rl._keyed_rate_limit_last_used.update(snapshot_keyed_rl)  # pyright: ignore[reportPrivateUsage]
        _rl._keyed_reservation_last_eviction_scan = snapshot_scan_res  # pyright: ignore[reportPrivateUsage]
        _rl._keyed_rate_limit_last_eviction_scan = snapshot_scan_rl  # pyright: ignore[reportPrivateUsage]
    else:
        _rl.clear()
        yield


__all__ = [
    "DEFAULT_ACTORS",
    "EmptyPayload",
    "FakeBackend",
    "JobsApp",
    "ModulePgSchema",
    "StubActorConfig",
    "_FakePool",
    "_dev_env",
    "_logging_configured_guard",
    "_otel_enabled_guard",
    "_otel_gauge_cache_guard",
    "actor_runner",
    "as_backend",
    "assert_attempt",
    "assert_has_event",
    "assert_has_otel_event",
    "assert_has_span",
    "assert_job_status",
    "assert_job_terminal",
    "assert_transition_sequence",
    "backend_pair",
    "clean_jobs_app",
    "clean_pg_conn",
    "clean_redis_client",
    "clean_redis_url",
    "create_pending_job",
    "create_running_job",
    "create_worker",
    "create_workered_running_job",
    "default_actor_config",
    "error_info",
    "get_job_triple",
    "jobs_app",
    "killable_redis_container",
    "make_app",
    "make_app_with_backend",
    "make_enqueue_args",
    "make_integration_settings",
    "make_integration_settings_dict",
    "make_job_row",
    "memory_jobs",
    "module_jobs_app",
    "module_pg_pool",
    "module_pg_schema",
    "module_redis_url",
    "parse_detail",
    "private_redis_url",
    "redis_container",
    "redis_url",
    "reset_schema",
    "seed_actors",
    "setup_running_job",
    "strict_csp_admin_app",
    "strict_csp_admin_bundle",
    "structlog_capture",
    "stub_pool",
    "truncate_schema",
    "wait_for",
    "wait_for_job_status",
    "wait_for_leader",
    "worker_with_running_job",
]


@dataclass(frozen=True, slots=True)
class _PgContainerShim:
    """Minimal shim matching the ``PostgresContainer`` surface TaskQ's tests use:
    ``get_connection_url()``. Wraps the SHARED container pair's DSN so tests that
    take ``pg_container`` as a fixture parameter work without starting a
    per-worker container. The DSN is the asyncpg-friendly ``postgresql://`` form
    (the real container returns ``postgresql+psycopg2://``; every consumer
    here replaces that prefix, so the shim returns the replaced form directly).
    """

    dsn: str

    def get_connection_url(self) -> str:
        return self.dsn


@pytest.fixture(scope="session")
def pg_container(
    tmp_path_factory: pytest.TempPathFactory,
) -> Iterator[_PgContainerShim]:
    """One shared Postgres 18 container per pytest invocation - every xdist
    worker of it, and no other invocation of any repo.

    Backs onto :func:`taskq.testing._shared_containers.shared_service_pair`
    (per-invocation state-dir file lock + holder registry - see
    :func:`taskq.testing._shared_containers.invocation_state_dir`): the first
    worker to take the lock boots the tuned container (``max_connections=1000``
    serving ALL workers of the invocation on one container, plus checkpoint
    tuning - see that module for the measured rationale), later workers reuse
    it, and the last worker to finish removes it. Tests that must
    STOP/PAUSE/MUTATE a Postgres (chaos, ALTER USER) get their own disposable
    container instead - never this one. Skips with a reason (never errors)
    when the Docker daemon is unreachable, so a Docker-less machine runs the
    non-container tiers instead.

    ``TASKQ_TEST_PG_DSN`` (set): the container boot is SKIPPED and this DSN
    is used as-is - the local dev loop's own warm cluster. Per-module
    databases are still created and dropped on it (the caller owns the
    cluster's lifecycle), and this invocation's template database is dropped
    by its last live worker.
    """
    # The local dev loop's override (build-protocol §7b: the dev loop is
    # local): an externally-provisioned cluster (e.g. the phase worktree's
    # own warm container on a fixed port) is used as-is — no container boot,
    # no teardown sweep, the DSN is the whole contract. Default-inert: unset
    # (CI, the plain dev run), the shared per-invocation pair boots below.
    external_dsn = os.environ.get("TASKQ_TEST_PG_DSN")
    if external_dsn:
        with _external_pg_container(
            external_dsn, invocation_state_dir(tmp_path_factory)
        ) as container:
            yield container
        return
    skip_test_without_docker()
    with shared_service_pair(invocation_state_dir(tmp_path_factory)) as services:
        delta = _pg_clock_delta(services.pg_dsn)
        if abs(delta) > 0.25:
            print(
                f"[TaskQ] application and database clocks diverge by {delta:+.3f}s "
                "(positive = database ahead). While this persists, wall-clock comparisons "
                "across the two domains are unreliable - VM pause/resume and NTP drift "
                "are common causes. Same-statement single-domain comparisons (this "
                "suite's timing tests) are unaffected."
            )
        yield _PgContainerShim(dsn=services.pg_dsn)


def _module_db_name(request: pytest.FixtureRequest) -> str:
    """Derive a unique, lowercase database name from the test module path.

    Mirrors the schema-name hashing in ``taskq.testing.fixtures`` (the run
    isolation token from :func:`run_isolation_token` is included so the same
    module gets distinct databases across parallel xdist workers of one
    invocation - the invocation leg of the token is defense-in-depth, since
    the pair is per-invocation and other invocations' names live in other
    clusters), sized well under PostgreSQL's 63-char identifier limit.
    """
    token = run_isolation_token()
    full = request.module.__name__.replace(".", "_").replace("/", "_").lower()
    return "tq_db_" + hashlib.md5(f"{token}_{full}".encode()).hexdigest()[:12]  # noqa: S324 # Why: non-cryptographic hash for test database naming; collisions across ~100 modules are negligible.


#: Grace on top of an operation's own bound before the private thread is
#: declared wedged. The bound below cancels the work; this only catches a
#: thread that cannot even reach its own cancellation point.
_THREAD_JOIN_GRACE_SECS = 10.0

#: Bound on each admin/template operation a sync fixture runs on its private
#: loop. A hang guard, not a performance budget: a ``DROP DATABASE ... WITH
#: (FORCE)`` queued behind parallel modules' teardowns on a CPU-starved CI
#: runner has exceeded 30s, and the template helper's own lock and statement
#: bounds are 120s, so this has to sit above them for their diagnosis to win.
_PG_OPERATION_TIMEOUT_SECS = 180.0

#: Bound on the one-shot clock-divergence read at container start. A broken
#: container should report itself in seconds rather than stall session setup
#: for the length of an admin operation's budget.
_PG_CLOCK_READ_TIMEOUT_SECS = 30.0


def _run_on_private_loop[T](
    operation: Callable[[], Awaitable[T]], *, timeout_secs: float, what: str
) -> T:
    """Run one async database operation to completion on a private thread.

    Sync fixtures may be requested from inside an already-running loop
    (pytest-asyncio drives async fixtures/tests via ``asyncio.Runner`` in the
    main thread), so creating a loop in the calling thread is not safe - a
    fresh thread has no such constraint. ``timeout_secs`` bounds the
    operation; a timeout that arrives without a message of its own is named
    here with *what* ran out of time.
    """
    result: list[T] = []
    error: list[BaseException] = []

    def _target() -> None:
        async def _go() -> None:
            async with asyncio.timeout(timeout_secs):
                result.append(await operation())

        try:
            asyncio.run(_go())
        except TimeoutError as exc:
            # Why: asyncio.timeout's own TimeoutError carries no message, so an
            # anonymous expiry is named here and a deeper timeout keeps its own
            # diagnosis and traceback.
            error.append(
                exc if str(exc) else TimeoutError(f"{what} timed out after {timeout_secs:g}s")
            )
        except BaseException as exc:  # Why: re-raised in the calling thread below.
            error.append(exc)

    thread = threading.Thread(target=_target, daemon=True)
    thread.start()
    thread.join(timeout=timeout_secs + _THREAD_JOIN_GRACE_SECS)
    if thread.is_alive():
        raise TimeoutError(f"{what} timed out after {timeout_secs:g}s")
    if error:
        raise error[0]
    return result[0]


def _pg_admin(base_dsn: str, *statements: str) -> None:
    """Run admin statements (CREATE/DROP DATABASE) against the cluster."""

    async def _run() -> None:
        conn = await asyncpg.connect(base_dsn)
        try:
            for stmt in statements:
                await conn.execute(stmt)
        finally:
            await conn.close()

    _run_on_private_loop(
        _run,
        timeout_secs=_PG_OPERATION_TIMEOUT_SECS,
        what=f"database admin {statements!r}",
    )


def _pg_clock_delta(base_dsn: str) -> float:
    """Seconds between the application and database clocks (app minus DB).

    Read once at container startup so divergence is attributed loudly
    instead of silently corrupting wall-clock comparisons: the two clocks
    are independent and can diverge or step (VM pause/resume and NTP drift
    are common causes).

    One-shot diagnostic, not a guard: it cannot see divergence that begins
    after session start (a mid-run VM pause steps the clocks with no
    follow-up probe) - same-statement single-domain comparisons (this
    suite's timing tests) are unaffected either way.
    """

    async def _read() -> float:
        conn = await asyncpg.connect(base_dsn)
        try:
            pg_epoch = await conn.fetchval("SELECT EXTRACT(EPOCH FROM clock_timestamp())")
        finally:
            await conn.close()
        return float(pg_epoch) - time.time()

    return _run_on_private_loop(
        _read,
        timeout_secs=_PG_CLOCK_READ_TIMEOUT_SECS,
        what="database clock read",
    )


#: Fixed schema name pre-migrated inside the per-invocation Postgres template
#: database. Every module gets its own isolated database via ``pg_dsn``, so
#: cloning the template database gives ``module_pg_schema`` an already-migrated
#: and seeded schema in ~20ms instead of replaying all SQL migrations per
#: module. Deliberately not ``"taskq"`` (migration tests manually target
#: ``schema="taskq"`` on ``pg_dsn``), starts with ``"tq_"``, matches
#: ``_IDENT_RE``, and leaves ``schema_name[:-2] + "_b"`` (``"tq_m_b"``)
#: distinct and valid for two-schema isolation tests.
_PG_TEMPLATE_SCHEMA = "tq_mod"

#: Hex chars of the invocation digest qualifying template names. Sixteen prefix
#: bytes plus the helper's 32-char fingerprint stay well under PostgreSQL's
#: 63-byte identifier limit.
_INVOCATION_TEMPLATE_TOKEN_CHARS = 8

#: Serialises an external worker's claim with the last holder's release+drop.
#: Template builds and clone retries stay in ``taskq.testing.template``.
_PG_TEMPLATE_LOCK_FILENAME = "pg_template.lock"
_PG_TEMPLATE_TOUCHED_FILENAME = "pg_template.touched"

#: Set on the module node's stash by ``pg_dsn`` as ``(module_dsn, schema_name)``
#: when the module's database was cloned from the pre-migrated template DB.
_PG_TEMPLATE_SCHEMA_KEY: pytest.StashKey[tuple[str, str]] = pytest.StashKey()


def _replace_dsn_database(dsn: str, db_name: str) -> str:
    """Return *dsn* with its database path segment replaced by *db_name*.

    Preserves scheme, credentials, host, port, query parameters (such as
    ``?sslmode=require``), and fragment. Used for the blank per-module
    database this conftest creates itself; a template clone's DSN comes back
    from ``create_migrated_scratch_db``.
    """
    parts = urlsplit(dsn)
    return urlunsplit(parts._replace(path=f"/{db_name}"))


def _invocation_template_prefix(state_dir: Path) -> str:
    """Prefix qualifying this invocation's template database names.

    Digested from the invocation's state directory - shared by every xdist
    worker of one invocation, distinct across concurrent invocations and
    subprocess pytest runs - so an external cluster's teardown drops this
    invocation's template and never a persistent ``tq_tpl_*`` template that a
    downstream suite reuses.
    """
    token = hashlib.sha256(str(state_dir).encode()).hexdigest()[:_INVOCATION_TEMPLATE_TOKEN_CHARS]
    return f"tq_inv_{token}_"


def _invocation_template_db(state_dir: Path) -> str:
    """Name of the invocation's migrated template database for ``tq_mod``."""
    return template_db_name(
        schema=_PG_TEMPLATE_SCHEMA,
        seed_default_actors=True,
        prefix=_invocation_template_prefix(state_dir),
    )


def _template_holder_key(tpl_db: str) -> str:
    """Holder-registry key for one invocation's template database."""
    return f"pg-template:{tpl_db}"


def _claim_invocation_template(state_dir: Path) -> str:
    """Register this worker as a holder of the invocation's template database.

    Returns the template's name. The registry keeps the drop invocation-scoped:
    only the last live worker of the invocation removes what the invocation
    built on a cluster it does not own.
    """
    tpl_db = _invocation_template_db(state_dir)
    claim_container_holders((_template_holder_key(tpl_db),), state_dir=state_dir)
    return tpl_db


def _release_invocation_template(
    base_dsn: str, state_dir: Path, tpl_db: str, *, unwinding: bool = False
) -> bool:
    """Drop the invocation's template database once its last worker exits.

    Returns whether this caller was the last holder. The invocation-derived
    prefix keeps the drop inside this invocation: a persistent ``tq_tpl_*``
    template, or another invocation's, is never touched. On normal exit
    (``unwinding=False``), ``KeyboardInterrupt`` and ``SystemExit`` from the
    holder release propagate; while unwinding a primary error, secondary
    failures are logged instead of masking it.
    """
    target = _template_holder_key(tpl_db)
    last_holder = False
    try:
        last_holder = release_container_holders((target,), state_dir=state_dir)
    except BaseException as exc:
        if not unwinding and not isinstance(exc, Exception):
            raise
        _log_teardown_error(action="release-holders", target=target, exc=exc)
    if not last_holder:
        return False
    touched_path = state_dir / _PG_TEMPLATE_TOUCHED_FILENAME
    if not touched_path.exists():
        # A raw-only run never acquired a template. In particular, its supported
        # socket DSN must not reach the template helper's network-only validation.
        return True
    _run_on_private_loop(
        lambda: drop_template_db(
            base_dsn, tpl_db, expected_prefix=_invocation_template_prefix(state_dir)
        ),
        timeout_secs=_PG_OPERATION_TIMEOUT_SECS,
        what=f"template database teardown for {tpl_db!r}",
    )
    touched_path.unlink(missing_ok=True)
    return True


@contextlib.contextmanager
def _external_pg_container(dsn: str, state_dir: Path) -> Generator[_PgContainerShim, None, None]:
    """Use an externally provisioned cluster for the length of one invocation.

    The cluster's lifecycle belongs to the caller (``TASKQ_TEST_PG_DSN``), so
    this worker only registers as a holder of the invocation's template
    database; the invocation's last live worker drops that template on the way
    out, leaving every other database on the cluster alone.
    """
    from filelock import FileLock

    lock = FileLock(str(state_dir / _PG_TEMPLATE_LOCK_FILENAME))
    with lock:
        tpl_db = _claim_invocation_template(state_dir)
    unwinding = False
    try:
        yield _PgContainerShim(dsn=dsn)
    except BaseException:
        unwinding = True
        raise
    finally:
        # A claim must not land after the registry says "last holder" but before
        # its drop: that new worker would have its template removed underneath it.
        with lock:
            _release_invocation_template(dsn, state_dir, tpl_db, unwinding=unwinding)


def _module_uses_pg_schema(request: pytest.FixtureRequest) -> bool:
    """Whether any collected test in *request.module* depends on ``module_pg_schema``.

    ``item.fixturenames`` is pytest's transitive fixture closure, so tests
    taking ``clean_pg_conn``, ``clean_jobs_app``, ``module_pg_pool``,
    ``wf_conn``, ``wf_pool``, ``wf_schema``, ``wf_sql``, ``settings``, etc.
    all include ``"module_pg_schema"``. Modules taking only raw ``pg_dsn``
    (e.g. migration tests expecting a blank database) return ``False``.
    """
    mod: object = request.module
    return any(
        getattr(item, "module", None) is mod
        and "module_pg_schema" in getattr(item, "fixturenames", ())
        for item in request.session.items
    )


def _create_module_db_from_template(base_dsn: str, db_name: str, state_dir: Path) -> str:
    """Clone the invocation's sealed template database into the module database.

    The invocation's template is built once from pristine ``template0`` and
    sealed (``IS_TEMPLATE``, connections disallowed), so any clone of it is
    complete with it and costs a ``CREATE DATABASE`` instead of a full
    migration replay per module. The scratch target is cleared first: a run
    interrupted against an external cluster can leave the module's database
    behind, and the template helper never drops an existing target.
    """
    prefix = _invocation_template_prefix(state_dir)
    protected_prefixes = (DEFAULT_TEMPLATE_PREFIX, prefix)
    # Record intent before building so the last external worker cleans up even
    # if the build is interrupted; raw-only runs have no template to prune.
    (state_dir / _PG_TEMPLATE_TOUCHED_FILENAME).touch()

    async def _setup() -> str:
        await drop_scratch_db(base_dsn, db_name, protected_prefixes=protected_prefixes)
        return await create_migrated_scratch_db(
            base_dsn,
            db_name,
            schema=_PG_TEMPLATE_SCHEMA,
            seed_default_actors=True,
            template_prefix=prefix,
        )

    return _run_on_private_loop(
        _setup,
        timeout_secs=_PG_OPERATION_TIMEOUT_SECS,
        what=f"module database setup for {db_name!r}",
    )


def _drop_module_db(base_dsn: str, db_name: str, state_dir: Path) -> None:
    """Force-drop the module's database, leaving every template untouched."""
    protected_prefixes = (DEFAULT_TEMPLATE_PREFIX, _invocation_template_prefix(state_dir))
    _run_on_private_loop(
        lambda: drop_scratch_db(base_dsn, db_name, protected_prefixes=protected_prefixes),
        timeout_secs=_PG_OPERATION_TIMEOUT_SECS,
        what=f"module database teardown for {db_name!r}",
    )


@pytest.fixture(scope="module")
def pg_dsn(
    pg_container: _PgContainerShim,
    request: pytest.FixtureRequest,
    tmp_path_factory: pytest.TempPathFactory,
) -> Iterator[str]:
    """Module-scoped database on the shared container; DSN pointing at it.

    Every test module gets its own database on the invocation's one shared
    container - schema-level isolation in a shared database still shares
    cluster-wide state (advisory locks, pg_stat_activity, connection
    pressure), which let modules clobber each other. The database name is
    hashed with the run isolation token (see ``_publish_run_isolation_token``),
    so the same module gets distinct databases on parallel xdist workers of
    one invocation. Modules that consume ``module_pg_schema`` clone the
    invocation's sealed, pre-migrated template database (~20ms) instead of
    replaying all migrations per module; modules taking raw ``pg_dsn`` alone
    get a blank database. The database is dropped (FORCE) on module teardown
    (cheap on the tuned shared cluster - see
    ``taskq.testing._shared_containers``); a drop-if-exists at setup clears
    stale state from crashed runs.
    """
    base_dsn = pg_container.get_connection_url()
    db_name = _module_db_name(request)
    state_dir = invocation_state_dir(tmp_path_factory)

    use_template = _module_uses_pg_schema(request)
    if use_template:
        module_dsn = _create_module_db_from_template(base_dsn, db_name, state_dir)
        request.node.stash[_PG_TEMPLATE_SCHEMA_KEY] = (module_dsn, _PG_TEMPLATE_SCHEMA)
    else:
        _pg_admin(
            base_dsn,
            f'DROP DATABASE IF EXISTS "{db_name}" WITH (FORCE)',
            f'CREATE DATABASE "{db_name}"',
        )
        module_dsn = _replace_dsn_database(base_dsn, db_name)
    try:
        yield module_dsn
    finally:
        if _PG_TEMPLATE_SCHEMA_KEY in request.node.stash:
            del request.node.stash[_PG_TEMPLATE_SCHEMA_KEY]
        if use_template:
            _drop_module_db(base_dsn, db_name, state_dir)
        else:
            # Raw blank databases retain socket-DSN support; only the template
            # lifecycle requires the helper's network-only administrative DSN.
            _pg_admin(base_dsn, f'DROP DATABASE IF EXISTS "{db_name}" WITH (FORCE)')


def _clear_workflow_schema_caches(schema: str) -> None:
    """Clear process-global workflow caches keyed by *schema* if already imported.

    Because template-cloned modules share the schema name ``tq_mod`` within a
    single xdist worker, schema-keyed caches such as emit sweep cursors and
    emit capability verdicts must be cleared across module boundaries.

    The lazy ``sys.modules.get`` keeps non-workflow test modules from forcing
    the ``taskq.workflows`` import, but once a module is loaded its cache seam
    is accessed directly: a rename or signature drift must raise here (this
    clear runs between xdist modules) rather than silently leave the stale
    schema's caches in place for the next module.
    """
    emit_mod = sys.modules.get("taskq.workflows._emit")
    if emit_mod is not None:
        emit_mod._SWEEP_CURSORS.pop(schema, None)
    cap_mod = sys.modules.get("taskq.workflows._capability")
    if cap_mod is not None:
        cap_mod.reset_emit_capability_cache(schema)


@pytest_asyncio.fixture(scope="module")
async def module_pg_schema(
    request: pytest.FixtureRequest,
    pg_dsn: str,
) -> AsyncIterator[ModulePgSchema]:
    """Module-scoped PG schema backed by the pre-migrated template database.

    Shadows :func:`taskq.testing.fixtures.module_pg_schema` for this repo's
    test suite: when ``pg_dsn`` cloned the invocation's pre-migrated template
    database, the ``tq_mod`` schema is already migrated and seeded, so setup
    skips replaying migrations and teardown skips ``DROP SCHEMA`` (``pg_dsn``
    drops the module database ``WITH (FORCE)``). Falls back to migrating a
    fresh per-module schema when ``pg_dsn`` was not template-cloned.
    """
    pre_migrated = request.node.stash.get(_PG_TEMPLATE_SCHEMA_KEY, None)
    if pre_migrated is not None and pre_migrated[0] == pg_dsn:
        schema_name = pre_migrated[1]
        _clear_workflow_schema_caches(schema_name)
        try:
            yield ModulePgSchema(schema_name=schema_name, pg_dsn=pg_dsn)
        finally:
            _clear_workflow_schema_caches(schema_name)
        return

    from taskq.migrate import apply_pending
    from taskq.testing.fixtures import (
        _schema_name_from_module,  # pyright: ignore[reportPrivateUsage]  # Why: fallback mirrors published module_pg_schema naming when pg_dsn was not template-cloned.
    )

    schema_name = _schema_name_from_module(request)
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await apply_pending(conn, schema=schema_name)
        await seed_actors(conn, schema_name)
    finally:
        await conn.close()

    yield ModulePgSchema(schema_name=schema_name, pg_dsn=pg_dsn)

    try:
        await drop_schema_bounded(pg_dsn, schema_name)
    except asyncpg.InvalidCatalogNameError:
        return


@pytest.fixture
def settings(
    pg_dsn: str, module_pg_schema: ModulePgSchema, monkeypatch: pytest.MonkeyPatch
) -> TaskQSettings:
    """Per-test settings via :meth:`TaskQSettings.load`.

    Env vars are set with ``monkeypatch`` so they're scoped to one test, then
    ``TaskQSettings.load()`` reads them through the standard cascade. The
    schema name is derived from :func:`module_pg_schema` (a hash of the test
    module's own name) rather than the xdist worker id, so distinct test
    modules never collide on the same schema within a worker.
    """
    monkeypatch.setenv("TASKQ_PG_DSN", pg_dsn)
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", module_pg_schema.schema_name)
    return TaskQSettings.load()


@pytest_asyncio.fixture
async def pg_conn(settings: TaskQSettings) -> AsyncIterator[asyncpg.Connection]:
    """A clean asyncpg connection on the module's PG schema (see
    :func:`module_pg_schema`).  Drops the schema before each test - for
    isolation within a truncate/reseed cycle prefer ``clean_pg_conn``
    instead, which reuses the already-migrated module schema.
    """
    conn = await asyncpg.connect(str(settings.pg_dsn))
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{settings.schema_name}" CASCADE')
        yield conn
    finally:
        await conn.close()


@pytest.hookimpl(tryfirst=True)
def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    """Group ``integration`` and ``e2e`` tests by module for ``--dist=loadgroup``.

    ``--dist=loadgroup`` (set in ``pyproject.toml``) schedules every test
    that shares an ``xdist_group`` marker onto the same worker, and
    schedules everything else (ungrouped items) individually via the
    default load-balancing strategy.

    ``tryfirst=True`` is load-bearing, not a preference: xdist's worker-side
    hook only schedules groups it can see, and pluggy runs equal-priority
    hook implementations in reverse registration order, so without the
    priority this hook's injected markers land after xdist already read
    them and every injected group is silently split. Keep it first.

    Grouping the injected per-module groups is defense-in-depth and
    efficiency, not a correctness requirement for the NAMES alone: every
    module-scoped name is already worker-qualified (``module_pg_schema`` /
    ``module_pg_pool`` / ``module_jobs_app`` hash the xdist worker id into the
    schema name, ``_module_db_name`` does the same for the per-module
    database, and ``module_redis_url`` allocates from the invocation-wide,
    file-locked ``next_redis_logical_db`` counter in
    :mod:`taskq.testing.fixtures`), so a module accidentally split across
    workers would get DISTINCT schemas/databases/Redis DBs rather than
    clobbering. What grouping prevents is the waste and noise of that split:
    duplicated create/migrate/drop work per worker, doubled pool pressure
    against the session container, and e2e modules paying for a second worker
    container (``e2e_schema``, ``e2e_pg_pool``, ``e2e_worker``). This hook
    assigns ``xdist_group(name=<module basename>)`` to every ``integration``
    or ``e2e`` test that doesn't already carry an explicit ``xdist_group``
    marker, so chaos-style tests keep whatever group they already declared
    (e.g. the per-module chaos families: ``chaos_leader``, ``chaos_notify``,
    ``chaos_ratelimit``, ``chaos_livelock``, ``chaos_health``) while
    everything else gets a safe, per-file default. The e2e namespace prefix
    keeps an e2e module from ever sharing a group with a same-stem
    integration module. An explicit group can express an affinity the
    injected module group cannot: the two ``listen`` modules share one
    ``listen`` group because they hold the same fixed LISTEN channels on the
    shared database, and a per-module split would let each receive the other's
    NOTIFYs. Those declarations are load-bearing and this hook leaves them
    alone.

    Fast-tier items riding a module-scoped PG/Redis fixture join their
    module's group too. That used to be a safety rule — before the per-worker
    naming above, a split module's ``DROP DATABASE ... WITH (FORCE)`` killed
    another worker's live pools — and it is now a cost rule: one fixture
    lifecycle, one create/migrate/drop per module instead of one per worker.
    """
    # The module-scoped fixtures whose lifecycle (one create/migrate/drop per
    # module) is only shared as long as the module's tests land on one worker:
    # the PG database (``pg_dsn``), the schema/pool/jobs-app stack built on it,
    # and the per-module Redis DB. ``fixturenames`` is the transitive closure,
    # so a test requesting ``module_pg_schema`` (which requests ``pg_dsn``)
    # matches on ``pg_dsn`` alone.
    _lifecycle_fixtures = ("pg_dsn", "module_redis_url")
    for item in items:
        is_e2e = "e2e" in item.keywords
        if item.get_closest_marker("xdist_group") is not None:
            continue
        if "integration" not in item.keywords and not is_e2e:
            # A fast-tier item riding a module-scoped PG/Redis fixture joins
            # its module's group too — the lifecycle needs the single worker
            # regardless of the tier.
            # (The Function narrow: ``fixturenames`` — the transitive
            # fixture closure — is a Function attribute; non-Function
            # items request no fixtures and have no lifecycle stake.)
            if not (
                isinstance(item, pytest.Function)
                and any(f in item.fixturenames for f in _lifecycle_fixtures)
            ):
                continue
            group = item.path.stem
        else:
            group = f"e2e-{item.path.stem}" if is_e2e else item.path.stem
        item.add_marker(pytest.mark.xdist_group(name=group))

    # G7's always-on registration (the typed node view): every async workflow
    # test that uses the workflow/module PG schema ends with the
    # reported==reconstructed check (the fixture in tests/_wf_fixtures.py).
    # The wiring: a ``usefixtures`` marker added here is inert — the items'
    # fixture closures are computed before this hook runs, so the marker never
    # reached the fixture set (the demonstration: two pins ended
    # root-contradicts-rows and passed their teardowns). Appending to
    # ``fixturenames`` is the effective registration: the closure list is read
    # at setup time.
    # The scope is async items in the wf pin files whose transitive fixture
    # closure already requests the workflow/module PG schema — pure async unit
    # tests and raw ``pg_dsn``-only throwaway-schema tests are skipped so they
    # do not boot PG, clone/migrate, truncate, and query an empty schema.
    _wf_pg_fixtures = ("module_pg_schema", "wf_schema", "wf_conn", "wf_pool", "wf_sql")
    for item in items:
        if not item.path.name.startswith(("test_wf_", "test_workflows_")):
            continue
        # The Function narrow: the closure list and the test function are
        # a Function item's attributes (the hook's items list is Item).
        if not isinstance(item, pytest.Function):
            continue
        if not inspect.iscoroutinefunction(item.function):
            continue
        if not any(f in item.fixturenames for f in _wf_pg_fixtures):
            continue
        if "wf_g7_status_truth" not in item.fixturenames:
            item.fixturenames.append("wf_g7_status_truth")


def interpreter_is_traced() -> bool:
    """True when a coverage tool instruments the interpreter right now.

    The coverage lane runs the whole suite unfiltered (the coverage floor
    counts every family's lines), so timing-sensitive pins execute there
    under tracing, where a measurement's cost is the tracer's, not the
    code's. Such pins skip their measurement when this is True and hold
    it on the untraced lanes (their own serial lane and dev runs).
    """
    import sys

    if sys.gettrace() is not None:
        return True
    monitoring = getattr(sys, "monitoring", None)
    if monitoring is None:
        return False
    return any(monitoring.get_tool(i) is not None for i in range(6))
