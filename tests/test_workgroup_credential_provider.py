"""Pins for workgroup → child credential-provider propagation.

The contract these tests pin, layer by layer:

* ``WorkerSpec.pg_credential_provider`` / ``redis_credential_provider``
  (directly or via the TOML loader, at ``[defaults]`` or per worker) is
  forwarded to that worker's child command line as
  ``--pg-credential-provider module:attr`` / ``--redis-credential-provider
  module:attr`` - the flags the child CLI resolves. Environment inheritance
  (``TASKQ_PG_CREDENTIAL_PROVIDER`` / ``TASKQ_REDIS_CREDENTIAL_PROVIDER``)
  covers a single fleet-wide provider only; the per-worker fields are what let
  a workgroup mix provider-backed and provider-less workers, which is what
  unblocks the Entra/managed-identity segment from adopting workgroups.
* A load-time validator refuses a provider ref the child CLI could never
  resolve (the child would die before registering a heartbeat, and the
  supervisor restart-loops it against the burst budget with the real
  reason buried in its stderr stream).
* End to end: a child spawned by the supervisor's own ``_spawn_child``
  resolves the ref IN ITS own PROCESS and acquires its Postgres
  connections through the provider - the ref crosses the spawn envelope
  as a resolvable string, never a serialized provider object (pinned
  against the live database by the integration test at the bottom).
"""

import asyncio
import contextlib
from pathlib import Path

import pytest

from taskq.testing.fixtures import ModulePgSchema
from taskq.worker.workgroup import WorkerHealthConfig, WorkerSpec, WorkgroupConfig

_REPO_ROOT = Path(__file__).resolve().parents[1]

_PROVIDER_FIELDS = pytest.mark.parametrize(
    "field",
    [
        pytest.param("pg_credential_provider", id="postgres"),
        pytest.param("redis_credential_provider", id="redis"),
    ],
)

_FLAG_OF = {
    "pg_credential_provider": "--pg-credential-provider",
    "redis_credential_provider": "--redis-credential-provider",
}


def _provider_flag_value(args: list[str], field: str) -> str:
    flag = _FLAG_OF[field]
    assert flag in args, (
        f"cli_args() does not emit {flag}: {args}. The child command is "
        "assembled from a fixed prefix plus cli_args(), so a field "
        "cli_args() does not emit never reaches the child."
    )
    return args[args.index(flag) + 1]


@_PROVIDER_FIELDS
def test_worker_spec_forwards_credential_provider_to_cli_args(field: str) -> None:
    """A ``WorkerSpec`` credential-provider field reaches the child command line."""
    spec = WorkerSpec(name="w1", queues=["default"], **{field: "infra.identity:credentials"})

    assert _provider_flag_value(spec.cli_args(), field) == "infra.identity:credentials"


def test_worker_spec_without_provider_fields_forwards_neither_flag() -> None:
    """An unset provider field emits no flag: the child keeps its own env default."""
    args = WorkerSpec(name="w1", queues=["default"]).cli_args()

    assert "--pg-credential-provider" not in args
    assert "--redis-credential-provider" not in args


def test_worker_spec_positional_stream_limit_and_health_remain_compatible() -> None:
    """Positional stream-limit and health arguments keep their public meaning."""
    health = WorkerHealthConfig(enabled=True)

    spec = WorkerSpec(
        "w1",
        ["default"],
        0.5,
        4,
        "batch",
        True,
        "infra.identity:pg_credentials",
        2048,
        health,
    )

    assert spec.stream_limit == 2048
    assert spec.health is health
    assert spec.redis_credential_provider is None


def test_workgroup_library_import_does_not_load_the_cli() -> None:
    """The library supervisor stays usable without importing Typer or the CLI."""
    import os
    import subprocess
    import sys

    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join(
        part for part in (os.fspath(_REPO_ROOT / "src"), env.get("PYTHONPATH")) if part
    )
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            "import sys; import taskq.worker.workgroup; "
            "assert 'typer' not in sys.modules; assert 'taskq.cli' not in sys.modules",
        ],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )

    assert result.returncode == 0, result.stderr


@_PROVIDER_FIELDS
def test_workgroup_toml_propagates_per_worker_credential_provider(
    tmp_path: Path, field: str
) -> None:
    """Two workers with DIFFERENT providers must each get their own - the
    case environment inheritance (a single fleet-wide variable) cannot express."""
    config = tmp_path / "workgroup.toml"
    config.write_text(
        f"""
actors = "tests.actors:registry"

[[workers]]
name = "ingest"
queues = ["ingest"]
{field} = "infra.identity:ingest_credentials"

[[workers]]
name = "reports"
queues = ["reports"]
{field} = "infra.identity:reports_credentials"
"""
    )

    cfg = WorkgroupConfig.from_toml(config)
    by_name = {w.name: w for w in cfg.workers}

    for name, expected in (
        ("ingest", "infra.identity:ingest_credentials"),
        ("reports", "infra.identity:reports_credentials"),
    ):
        assert _provider_flag_value(by_name[name].cli_args(), field) == expected, (
            f"worker {name!r}: {field} from the TOML did not reach the child"
        )


@_PROVIDER_FIELDS
def test_workgroup_toml_defaults_apply_until_a_worker_overrides_them(
    tmp_path: Path, field: str
) -> None:
    """``[defaults]`` configures every worker; a worker key wins for that worker only."""
    config = tmp_path / "workgroup.toml"
    config.write_text(
        f"""
actors = "tests.actors:registry"

[defaults]
{field} = "infra.identity:default_credentials"

[[workers]]
name = "inherits"
queues = ["default"]

[[workers]]
name = "overrides"
queues = ["default"]
{field} = "infra.identity:override_credentials"
"""
    )

    by_name = {w.name: w for w in WorkgroupConfig.from_toml(config).workers}

    assert _provider_flag_value(by_name["inherits"].cli_args(), field) == (
        "infra.identity:default_credentials"
    )
    assert _provider_flag_value(by_name["overrides"].cli_args(), field) == (
        "infra.identity:override_credentials"
    )


@_PROVIDER_FIELDS
@pytest.mark.parametrize(
    "provider_ref",
    ["", "no_colon_here", ":", "module:", ":attribute"],
    ids=["empty", "not-module-attr", "separator-only", "missing-attribute", "missing-module"],
)
def test_workgroup_toml_rejects_an_unusable_credential_provider(
    tmp_path: Path, field: str, provider_ref: str
) -> None:
    """A ref the child CLI could never resolve must fail at LOAD time.

    Forwarded as-is, the child dies at import-ref resolution - before it can
    register a heartbeat or drain a queue - and the supervisor restart-loops it
    against the burst budget, with the only diagnostic buried in the child's
    stderr stream.
    """
    config = tmp_path / "workgroup.toml"
    config.write_text(
        f"""
actors = "tests.actors:registry"

[[workers]]
name = "ingest"
queues = ["ingest"]
{field} = "{provider_ref}"
"""
    )

    with pytest.raises(ValueError, match=rf"worker\['ingest'\]\.{field}") as excinfo:
        WorkgroupConfig.from_toml(config)

    assert "module:attr" in str(excinfo.value), (
        "the error must state what a provider ref IS (module:attr), not "
        f"only that this value is not one: {excinfo.value}"
    )


@pytest.mark.parametrize(
    "provider_ref",
    ["", "no-colon", ":", "module:", ":attribute"],
    ids=["empty", "not-module-attr", "separator-only", "missing-attribute", "missing-module"],
)
def test_workgroup_toml_rejects_an_unusable_supervisor_health_provider(
    tmp_path: Path, provider_ref: str
) -> None:
    """The supervisor's own health-pool ref is validated at load time too.

    It is resolved by the supervisor rather than a child, but an unusable one
    still fails startup - so the operator must find out while the config file
    is still open, not from a supervisor that refuses to boot.
    """
    config = tmp_path / "workgroup.toml"
    config.write_text(
        f"""
actors = "tests.actors:registry"

[supervisor]
health_pg_credential_provider = "{provider_ref}"

[[workers]]
name = "ingest"
queues = ["ingest"]

[workers.health]
enabled = true
"""
    )

    with pytest.raises(ValueError, match=r"supervisor\.health_pg_credential_provider"):
        WorkgroupConfig.from_toml(config)


# ── End-to-end: the spawned child resolves and invokes the provider ─────


@pytest.mark.integration
async def test_spawned_child_acquires_connections_through_the_provider(
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """A child spawned the workgroup's way - ``--pg-credential-provider
    module:attr`` on its command line, no ``env=`` override - must resolve
    the ref IN the CHILD and acquire its Postgres connections THROUGH the
    provider (children need the credential at connect
    time, so the Entra/managed-identity segment can adopt workgroups).

    The child's inherited ``TASKQ_PG_DSN`` is stripped of its userinfo, so
    the provider is the only route to a working credential: a child that
    silently fell back to a static DSN password could not authenticate and
    would never register. Readiness therefore proves both halves at once -
    the child booted (a fresh workers-row heartbeat) and the spy provider
    was invoked under the child's own pid (recorded to a file only the
    child process writes). The provider ref crosses the spawn envelope as
    a resolvable ``module:attr`` string, never a serialized provider
    object: the spy is constructed in the child, and every recorded call
    carries the child's pid, not this test process's.
    """
    import os
    from urllib.parse import urlparse, urlunparse

    import asyncpg

    from taskq._ids import new_uuid
    from taskq.worker.workgroup import _ChildState, _spawn_child

    schema = module_pg_schema.schema_name

    # The passwordless DSN the child inherits: same server/database, no
    # userinfo, sslmode=disable (the documented test-container opt-out of
    # the provider path's ensure_sslmode_require - the container runs no
    # TLS). The spy provider hands back exactly the userinfo this strip
    # removed, so authentication succeeds only through it.
    parsed = urlparse(module_pg_schema.pg_dsn)
    user = parsed.username or ""
    password = parsed.password or ""
    no_userinfo = parsed.netloc.split("@")[-1]
    # urlunparse adds the '?' separator itself, so the query carries bare
    # params only - a leading '?' here would yield '??sslmode=...' and the
    # first '?' would become part of the parameter name.
    query = "sslmode=disable" if not parsed.query else f"{parsed.query}&sslmode=disable"
    dsn_no_credentials = urlunparse(parsed._replace(netloc=no_userinfo, query=query))

    calls_file = tmp_path / "provider_calls.txt"
    (tmp_path / "probe_actors.py").write_text(
        "from taskq.actor import actor\n"
        "from pydantic import BaseModel\n\n\n"
        "class ProbePayload(BaseModel):\n"
        "    value: int = 0\n\n\n"
        "@actor(name='workgroup_provider_probe', queue='default')\n"
        "async def probe(payload: ProbePayload) -> None:\n"
        "    return None\n\n\n"
        "ACTORS = {probe.name: probe}\n"
    )
    (tmp_path / "spy_provider.py").write_text(
        "import os\n"
        "from pathlib import Path\n\n"
        "from taskq.auth import PgCredential\n\n\n"
        "_CALLS = Path(__file__).with_name('provider_calls.txt')\n\n\n"
        "class _SpyProvider:\n"
        "    async def get_pg_credential(self) -> PgCredential:\n"
        "        with _CALLS.open('a') as fh:\n"
        "            fh.write(f'called pid={os.getpid()}\\n')\n"
        f"        return PgCredential(username={user!r}, password={password!r})\n\n\n"
        "PROVIDER = _SpyProvider()\n"
    )

    monkeypatch.setenv("TASKQ_PG_DSN", dsn_no_credentials)
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", schema)
    monkeypatch.delenv("TASKQ_REDIS_URL", raising=False)
    monkeypatch.delenv("TASKQ_PG_CREDENTIAL_PROVIDER", raising=False)
    # The child imports the probe registry and the spy from tmp_path, and this
    # checkout's taskq ahead of whatever the shared virtualenv binds (a venv
    # installed from another checkout would run that tree's code and CLI in the
    # child - the same reason the suite sets `pythonpath` for the parent).
    repo_src = _REPO_ROOT / "src"
    monkeypatch.setenv("PYTHONPATH", os.pathsep.join([os.fspath(tmp_path), os.fspath(repo_src)]))

    child = _ChildState(
        spec=WorkerSpec(
            name="provider-probe",
            queues=["default"],
            poll_interval=0.5,
            max_concurrency=2,
            pg_credential_provider="spy_provider:PROVIDER",
        )
    )
    wg_instance = new_uuid()
    await _spawn_child(child, "probe_actors:ACTORS", wg_instance)
    proc = child.process
    stream_tasks = [t for t in (child.stdout_task, child.stderr_task) if t is not None]
    assert proc is not None, "spawn produced no process"

    deadline = asyncio.get_running_loop().time() + 45.0
    registered = False
    provider_pids: set[int] = set()
    try:
        while asyncio.get_running_loop().time() < deadline:
            if proc.returncode is not None:
                pytest.fail(
                    f"workgroup child exited rc={proc.returncode} before "
                    "registering through the credential provider - its "
                    "output is in this test's captured logs "
                    "(workgroup.child_output lines), and with a "
                    "passwordless TASKQ_PG_DSN any boot failure means a "
                    "pool did NOT authenticate through the provider."
                )
            if calls_file.exists():
                provider_pids = {
                    int(line.rsplit("=", 1)[1])
                    for line in calls_file.read_text().splitlines()
                    if line.startswith("called pid=")
                }
            conn = await asyncpg.connect(module_pg_schema.pg_dsn)
            try:
                row = await conn.fetchrow(
                    f'SELECT pid FROM "{schema}".workers '  # noqa: S608  # Why: schema is the fixture's own hashed name, validated by the migration runner's _IDENT_RE; pid is $-bound.
                    "WHERE worker_label = $1 AND last_seen_at > now() - interval '10 seconds'",
                    child.spec.name,
                )
            finally:
                await conn.close()
            if row is not None and provider_pids:
                registered = True
                break
            await asyncio.sleep(0.25)

        assert registered, (
            "the spawned child never registered a fresh heartbeat within "
            "45s - with a passwordless TASKQ_PG_DSN it cannot authenticate "
            "unless every Postgres pool is acquired through the "
            "pg_credential_provider."
        )
        child_pid = proc.pid
        assert child_pid is not None
        assert provider_pids == {child_pid}, (
            f"the credential provider must be invoked in the child's own "
            f"process (expected pid {child_pid}, saw {sorted(provider_pids)}): "
            "a provider serialized from the supervisor, or a pool that fell "
            "back to the DSN, breaks the per-worker provider contract."
        )
    finally:
        if proc.returncode is None:
            # The returncode stays None until the loop reaps the exit, so a
            # child that exited under a loaded runner reaches terminate()
            # already dead. The supervisor's own _kill_child guards the
            # same race with the same suppressions.
            with contextlib.suppress(ProcessLookupError):
                proc.terminate()
            try:
                await asyncio.wait_for(proc.wait(), timeout=10.0)
            except TimeoutError:
                with contextlib.suppress(ProcessLookupError):
                    proc.kill()
                await proc.wait()
        # Reap the stream pumps the way the supervisor's liveness monitor
        # does, so no cancelled task is left un-awaited.
        for t in stream_tasks:
            if not t.done():
                t.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await t
