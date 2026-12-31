# Advanced testing

This page covers the testing surfaces that need more setup than a plain unit test:
template databases, multi-role schemas, the DI harness, fake clocks inside a worker,
workflow runs against real Postgres, OTel capture, and chaos wrappers. Start with the
[Testing guide](../testing.md) for the tiers and the everyday recipes.

## The DI test harness

`di_test_harness` boots the `PROCESS` to `THREAD` to `LOOP` scope chain a worker boots and
hands back a resolver, so a test can call a DI-wired actor without a database, driver, or
worker process:

```python
import asyncio

from pydantic import BaseModel

from taskq.actor import actor
from taskq.di import ProviderRegistry, Scope
from taskq.testing import di_test_harness


class WelcomePayload(BaseModel):
    address: str


class Mailer:
    def __init__(self) -> None:
        self.sent: list[str] = []

    def send(self, address: str) -> None:
        self.sent.append(address)


@actor(queue="notifications")
async def send_welcome_email(payload: WelcomePayload, mailer: Mailer) -> None:
    mailer.send(payload.address)


async def main() -> None:
    registry = ProviderRegistry()
    registry.register_value(Mailer, Scope.LOOP, Mailer())

    async with di_test_harness(registry, actors=[send_welcome_email]) as di:
        kwargs = await di.resolve(send_welcome_email)
        assert set(kwargs) == {"mailer"}
        await send_welcome_email(WelcomePayload(address="ada@example.com"), **kwargs)
        assert await di.get(Mailer) is kwargs["mailer"]


asyncio.run(main())
```

`resolve` returns only the resolved dependencies: an `ActorRef`'s `payload` and `ctx` are
the caller's to supply, so they never appear in the result (an actor that names them
differently fails here for the same reason it cannot be dispatched). Anything else the
caller already holds is named in `passthrough=` and excluded the same way. `get(type_)`
looks a provider up by its registered type, for assertions on the dependency itself, and
keeps the static type.

The scope semantics are the worker's: `PROCESS`, `THREAD`, and `LOOP` providers resolve and
cache once at entry, `TRANSIENT` providers are fresh per resolution, and every registered
teardown runs in `TRANSIENT`, `LOOP`, `THREAD`, `PROCESS` order on return, on exception,
and under cancellation.

`actors=` takes a mapping or any iterable of refs and is validated at entry together with
the caller-registered provider graph: a missing provider, dependency cycle, or scope
violation fails at entry instead of surfacing later as a confusing resolution error. Your
registry is never sealed or mutated, so one module-level registry serves many tests.
Because the harness never mutates it, it does not auto-register worker-injected built-ins
(`Clock`, `WorkerSettings`, `asyncpg.Pool`); tests for actors that inject those must
register test providers explicitly. `settings=` defaults to a no-database `WorkerSettings`
used only to supply the default `factory_timeout`, and `factory_timeout=` overrides that
per-factory open bound. Using the harness after its `async with` block has exited raises
`RuntimeError`.

## Fake clocks and the worker

`FakeClock` drives the in-memory backend directly; leading a real worker with one is a DI
registration, not a settings key:

```python no-exec - fragment, names bound by an earlier fence
from taskq.backend.clock import Clock
from taskq.di import ProviderRegistry, Scope

di = ProviderRegistry()
di.register_value(Clock, Scope.PROCESS, clock)
```

Register the clock once at `Scope.PROCESS` and pass `di_registry=di` to
`worker_main_async`; the backend the worker builds, and every clock injection the
dispatcher and boss loops perform, then follow it. Bootstrap refuses a `Clock` registered
at any other scope rather than silently falling back to `SystemClock`.

## Testing workflows

The workflow engine has no `InMemoryBackend` surface: its claim, CAS, and hold machinery
is the Postgres rows' semantics, so a fake backend would fake the thing under test.
Workflow tests therefore run against real Postgres with a fresh schema, the migrations, a
`FlowRunner`, and `drive()`'s bounded loop. This fence executes under the docs-example
harness:

```python
import asyncio
import os

import asyncpg
import taskq.migrate
from pydantic import BaseModel
from taskq.workflows import (
    FlowRunner,
    Promise,
    StepContext,
    WorkflowApp,
    build,
    step,
)


class Quote(BaseModel):
    n: int
    doubled: int


async def double_body(ctx: StepContext, n: int) -> Quote:
    return Quote(n=n, doubled=n * 2)


app = WorkflowApp()


@app.workflow("t_doubler")
def doubler() -> Promise[Quote]:
    return build(step(double_body, 21, key="double"))


async def main() -> None:
    dsn = os.environ["TASKQ_PG_DSN"]
    schema = os.environ.get("TASKQ_SCHEMA_NAME", "taskq")
    await taskq.migrate.apply_pending_locked(dsn, schema=schema, phase="pre")
    await taskq.migrate.apply_pending_locked(dsn, schema=schema, phase="post")
    pool = await asyncpg.create_pool(dsn)
    runner = FlowRunner(app.get("t_doubler"), pool, schema)
    flow_id = (await runner.create_flow()).flow_id
    final = await runner.drive(flow_id)  # ticks to terminal, bounded
    print(f"{final}: {await runner.result(flow_id)}")
    await pool.close()


asyncio.run(main())
```

Verified output on a fresh schema:

```
terminal: {'n': 21, 'doubled': 42}
```

The faces a workflow test drives:

- **The tick drive.** `runner.drive(flow_id)` dispatches and sweeps until the flow's row is
  terminal, bounded by `max_ticks`; a hang is a defect with a named verdict. `drive(flow_id,
  until="held")` stops at the first hold, which is where a human-gate or timer test takes
  over.
- **The hold face.** A body parked on `wait_signal` leaves a held row, never a held worker
  slot. The test resolves it through `HitlClient(pool, schema=schema)`: `.list(run=...)` to
  find it and `.resolve(hold_id, payload)` to wake that node.
- **The timer face.** A body parked on `wait_until` fires when
  `sweep_due_timers(pool, schema=schema)` first passes its row's `expires_at`. The database
  clock decides; the test drives the sweep, never a wall-clock sleep.
- **The expiry face.** `sweep_expired_signals(pool, schema=...)` moves a wait site with a
  declared `timeout_s` to `abandoned`, and the body's resume returns the `Expired` member.
- **The rows are the assertions.** A workflow test reads `jobs`, `wf_step_ledger`, and
  `wf_signals` directly: per-step attempt counts and the hold's status vocabulary (`held`,
  `delivered`, `abandoned`).

## PostgreSQL template databases

Every module that applies the migrations from scratch pays for the whole migration set
before its first test. `taskq.testing.template` builds that schema once in a template
database, seals it, and clones it per module with `CREATE DATABASE ... TEMPLATE`; each clone
is already migrated and, when requested, seeded, and costs a database copy instead of a
migration replay.

The template's name is a fingerprint of everything that determines its contents: the
migration set with its rendered checksums, the schema name, the seeded actor set, an
`extra_fingerprint` you supply, and any non-default `phase`, `base_template`, `owner`, or
`migrate_role`. A `migrate_dsn` without an explicit `migrate_role` contributes its URI
username as the effective role, so templates built by different roles never share a name.
With the default prefix, the same inputs derive the same name in every process and every
run, so a cluster that already holds the template serves the next run. Changed inputs
derive a different name, so an existing template can never serve stale contents.

```python
from taskq.testing.template import migration_fingerprint, template_db_name

print(migration_fingerprint(schema="taskq", seed_default_actors=True))
print(template_db_name(schema="taskq", seed_default_actors=True))
```

### Seeding a custom actor set

`actors=` takes a `Sequence` of actor names or `ActorRef` instances and seeds that exact
set instead of the default names. A plain name seeds a minimal default-queue row, and an
`ActorRef` seeds its declared queue, capacity, `result_ttl`, metadata, and retry policy:

```python no-exec - fragment, names bound by an earlier fence
from pydantic import BaseModel

from taskq import actor
from taskq.testing.pg import DEFAULT_ACTORS
from taskq.testing.template import create_migrated_scratch_db


class BillingPayload(BaseModel):
    account_id: str


@actor(name="billing_actor", queue="billing", max_concurrent=4)
async def billing_actor(payload: BillingPayload) -> None:
    del payload


custom_actors = [*DEFAULT_ACTORS, billing_actor]
scratch_dsn = await create_migrated_scratch_db(
    admin_dsn,
    f"tq_sc_{RUN_TOKEN}_billing",
    actors=custom_actors,
)
```

The set is exact, not additive: `DEFAULT_ACTORS` appears only because the example includes
it. Leaving `actors=None` without `seed_default_actors=True` leaves the template unseeded,
unlike `reset_schema(actors=None)` and `seed_actors(actors=None)`, which seed
`DEFAULT_ACTORS`. Order and duplicates do not matter. The whole persisted row is part of
the fingerprint, so a plain name and an `ActorRef` for the same actor derive different
templates even on the same queue, while two declarations that persist identical rows derive
the same one. An empty sequence seeds nothing and derives the same name as omitting
`actors`. `actors` cannot be combined with `seed_default_actors=True`; pass
`actors=[*DEFAULT_ACTORS, ...]`. A bare `str`/`bytes`, a mapping, an invalid element type,
or one name declared with differing persisted columns is rejected before any connection
opens, and chaining onto a `base_template` that holds a contradicting row fails closed with
`ValueError` naming the actor and columns.

For teardown, keep the template name `ensure_migrated_template_db` returned and pass it to
`drop_template_db`. When re-deriving the name for a one-shot build, reuse the same
materialized `list` or `tuple` across both calls; never pass an exhausted iterator, which
would derive the unseeded name. When combining a custom-seeded template with per-test
resets, pass the same actor sequence to `reset_schema(..., actors=...)` so resets preserve
those rows.

### Migration phases and sealed template chaining

`phase` restricts which bundled migrations a build applies: `None` (the default) applies all
of them, `"pre"` and `"post"` apply only that phase. A suite that mirrors the rolling-deploy
posture can build a pre-only template, test against that state, and chain a post template on
top instead of replaying the whole set.

`base_template` layers the build on an existing sealed template instead of `template0`. Any
database marked `IS_TEMPLATE = true` with `ALLOW_CONNECTIONS = false` is accepted; the
site-mutable `template1` and the cluster's `postgres` database are rejected. A custom base
is cloned through the same bounded SQLSTATE 55006 retry as a scratch clone, and the child
holds its own files once sealed, so dropping the base leaves the child intact.

```python no-exec - fragment, names bound by an earlier fence
import asyncpg

from taskq.testing.template import ensure_migrated_template_db

pre_template = await ensure_migrated_template_db(admin_dsn, schema="taskq", phase="pre")
post_template = await ensure_migrated_template_db(
    admin_dsn,
    schema="taskq",
    phase="post",
    base_template=pre_template,
    seed_default_actors=True,
)
```

Two rules keep a template's name honest:

- `phase="post"` on the default `template0` is refused before any connection opens, because
  a post migration may only run after its same-version pre counterpart.
- A `phase="pre"` build on a custom base is refused when that base's
  `{schema}.schema_migrations` ledger already records a `:post` migration.

### Multi-role templates and least-privilege ownership

By default the administrative connection both manages the database lifecycle and runs the
migrations, so every migrated object is owned by the administrator. A suite that migrates as
a separate least-privilege role keeps the lifecycle on `admin_dsn` and passes a second
connection:

- `migrate_dsn` opens the migration session. `apply_pending`, actor seeding, and
  `extra_setup` run on it, so the objects they create are owned by that session's effective
  role.
- `migrate_role` names the role that session must use; when omitted, it is the DSN's
  decoded username. The build asserts `SELECT current_user` against it before any migration
  runs and removes a partial target rather than leaving it looking complete. The name is
  compared, never interpolated into SQL, and no DSN, password, or userinfo appears in an
  error or log line.
- `pre_migrate_setup(conn, schema)` runs under the administrator before the migrations and
  establishes what a fresh database does not inherit: a `GRANT ... ON DATABASE` the
  migration role needs and the `ALTER DEFAULT PRIVILEGES` that decide who may read the
  tables it creates. `extra_fingerprint` is required whenever `extra_setup` or
  `pre_migrate_setup` is supplied.
- `owner` sets the template database's owner. `create_migrated_scratch_db` spells the same
  input `template_owner`, and its `scratch_owner` sets the clone's owner. Owner names are
  plain unquoted identifiers (`[A-Za-z_][A-Za-z0-9_]*`, at most 63 bytes), because the
  build interpolates them into `OWNER` DDL.

```python no-exec - fragment, names bound by an earlier fence
import asyncpg

from taskq.testing.template import ensure_migrated_template_db


async def grant_migration_privileges(conn: asyncpg.Connection, _schema: str) -> None:
    grant = await conn.fetchval(
        "SELECT format('GRANT CREATE ON DATABASE %I TO %I', current_database(), $1::text)",
        "app_migrate",
    )
    await conn.execute(str(grant))


template = await ensure_migrated_template_db(
    admin_dsn,
    schema="taskq",
    owner="app_template_owner",
    migrate_dsn=migrate_dsn,
    migrate_role="app_migrate",
    pre_migrate_setup=grant_migration_privileges,
    extra_fingerprint="app-migrate-role-v1",
)
```

### Per-test clones, `scratch_owner`, and `post_clone_setup`

`clone_scratch_db(admin_dsn, db_name, *, template_db, ...)` is the narrow entry point for a
suite that built its templates once: pass the sealed name and nothing else
template-related. It validates the target name, prefix, source, owner, retry bound, and
timeout before connecting, requires the source to be sealed, and fails closed on an existing
target instead of dropping or reusing it. A clone that collides with a live session on the
template is retried boundedly on SQLSTATE 55006; foreign sessions are never terminated.

`owner` sets the clone's owner. `post_clone_setup(admin_conn, db_name)` runs on the
administrative connection once the clone exists, so database-level state PostgreSQL does not
copy from a template (a `GRANT ... ON DATABASE`, an `ALTER DATABASE ... SET search_path`) is
re-applied. If the hook fails or is cancelled, the new database is dropped through a fresh
bounded connection and the original error propagates. That cleanup is best effort: an
ordinary cleanup failure or its own timeout is reported once as
`scratch-db-setup-cleanup-failed` with `database`, `host`, and `error_type` only, while
external cancellation or a process-control signal during cleanup propagates and replaces the
earlier error. `create_migrated_scratch_db` accepts the same `scratch_owner` and
`post_clone_setup` for the one-shot path and delegates its cloning here, so both entry
points share one clone and cleanup contract.

```python no-exec - fragment, names bound by an earlier fence
import asyncpg

from taskq.testing.template import clone_scratch_db


async def apply_database_state(conn: asyncpg.Connection, db_name: str) -> None:
    grant = await conn.fetchval(
        "SELECT format('GRANT CONNECT ON DATABASE %I TO %I', $1::text, $2::text)",
        db_name,
        "app_test_reader",
    )
    await conn.execute(str(grant))
    setting = await conn.fetchval(
        "SELECT format('ALTER DATABASE %I SET search_path = %I, public', $1::text, $2::text)",
        db_name,
        "taskq",
    )
    await conn.execute(str(setting))


scratch_dsn = await clone_scratch_db(
    admin_dsn,
    "tq_sc_per_test_0123456789ab",
    template_db=template,
    owner="app_scratch_owner",
    post_clone_setup=apply_database_state,
)
```

### `extra_setup` and `extra_fingerprint`

`extra_setup` runs on the template connection after the migrations and before sealing, so
its effect ships inside every clone:

```python no-exec - the body of the extra_setup callback passed to module_pg_schema
async def install_extensions(conn: asyncpg.Connection, schema: str) -> None:
    await conn.execute("CREATE EXTENSION IF NOT EXISTS pg_trgm")
```

The callback must be deterministic (no wall-clock stamps, random identifiers, or
connection-specific state) and must not close or keep the connection it is handed. Its
inputs belong in `extra_fingerprint`: the helper cannot verify contents, so a changed setup
without a changed fingerprint silently reuses the older template. The callback runs as the
role in `admin_dsn`, or as the `migrate_dsn` role when a separate migration connection is
configured, so creating an extension needs a role the cluster allows. `pre_migrate_setup`
follows the same rule.

PostgreSQL copies a template's in-database objects and their ACLs, not its database-level
state:

- `ALTER DATABASE ... SET` settings and database-level grants are not copied. Re-apply them
  in the clone's setup.
- Schema ownership and in-database grants do travel with the template. A template meant for
  a second role must grant that role access inside `extra_setup`, and the grant belongs in
  the fingerprint.
- Roles and tablespaces are cluster-wide, so clones share them.

### DSN and lock scope

`admin_dsn` must be a PostgreSQL URI pointing at a direct connection. A transaction-mode
pooler may move consecutive statements onto different sessions, which breaks the session
advisory lock, `CREATE DATABASE`, and the template seal. The URI needs a network host
(`postgresql://user:pass@host:5432/postgres`); a host-less socket form is rejected, and so
is a socket path in any host of a multi-host list.

PostgreSQL scopes session advisory locks to the connected database, so every process that
shares templates must pass an `admin_dsn` for the same database on the cluster; a cluster's
`postgres` database is the natural choice.

Every entry point that takes the template build lock (`ensure_migrated_template_db`,
`create_migrated_scratch_db` through it, and `drop_template_db`) bounds its work two ways:
`lock_timeout_secs` bounds the wait for the lock, and `operation_timeout_secs` bounds every
connection and statement. `create_migrated_scratch_db` and `ensure_migrated_template_db`
expose both (default 120 s); `drop_template_db` uses teardown defaults
(`lock_timeout_secs=60.0`, `operation_timeout_secs=30.0`), and `drop_scratch_db` takes no
lock and exposes only `operation_timeout_secs`. Because the lock wait runs as a statement on
the admin connection, the effective wait is
`min(lock_timeout_secs, operation_timeout_secs)`.

### Reuse, pruning, and WAL volume

The recipes in the [Testing guide](../testing.md) are invocation-scoped: the run token
qualifies the template name, the xdist worker id gives each worker its own namespace, and
each worker's session teardown removes only what it built. That is the right default for an
ephemeral cluster or a cluster shared by several runs.

A persistent deployment instead keeps the default `tq_tpl_` prefix and omits the session
prune, so every run reuses one sealed template per fingerprint. Templates then accumulate
one database per distinct fingerprint; prune the ones you no longer need explicitly:

```python no-exec - fragment; list and prune stale templates with your own policy
from taskq.testing.template import DEFAULT_TEMPLATE_PREFIX, drop_template_db

await drop_template_db(
    admin_dsn,
    "tq_tpl_0123456789abcdef0123456789abcdef",
    expected_prefix=DEFAULT_TEMPLATE_PREFIX,
)
```

Size the disk and WAL budget on a persistent cluster. PostgreSQL 18's
`CREATE DATABASE ... TEMPLATE` defaults to `STRATEGY = WAL_LOG`, which writes the template's
blocks to the write-ahead log. That is what lets concurrent clones proceed without a
checkpoint or clone-wide serialisation, and it means each clone writes roughly the
template's size to WAL. With archiving or replication slots configured, that traffic is
part of the cluster's WAL volume, not a read-only copy.

### Process-local caches keyed by schema

Cloned databases in one pytest process usually share one schema name, so process-global
caches keyed by schema name can outlive the database they describe. The workflow engine
keeps two: the emit sweep cursor and the emit capability verdict. TaskQ's own suite clears
them at module boundaries for this reason. If your suite runs workflow code across modules,
give each cloned database its own schema name (one template per name) or clear the
schema-keyed caches between modules; reusing one schema name across clones is safe only
while nothing in the process remembers it.

### TimescaleDB

A template built with TimescaleDB and cloned by this helper works, including concurrent
clones and hypertables, with one requirement: TimescaleDB starts a background worker session
in every database that carries the extension, and a template must have no other session when
it is cloned. Keep the workers out by setting the database-level
`timescaledb.restoring` setting before `CREATE EXTENSION` in `extra_setup`:

```python no-exec - the TimescaleDB branch of an extra_setup callback
async def install_timescale(conn: asyncpg.Connection, schema: str) -> None:
    await conn.execute(
        "DO $$ BEGIN EXECUTE format("
        "'ALTER DATABASE %I SET timescaledb.restoring = on', current_database()); END $$"
    )
    await conn.execute("CREATE EXTENSION IF NOT EXISTS timescaledb")
```

The setting is not copied to clones, so they run with normal background workers. Verified
against the `timescale/timescaledb:2.32.1-pg18` image in TaskQ's own coverage.

### Blocked-drop diagnostics

`drop_scratch_db` and `drop_template_db` emit one structured warning when `DROP DATABASE` is
blocked, so a CI teardown failure names the sessions holding the database. Diagnostics run
only for the failures a held-open database produces: SQLSTATE 55006 reports
`reason="in_use"`, while `TimeoutError` and `QueryCanceledError` report `reason="timeout"`.
Any other failure, such as a permission error, opens no diagnostic connection.

The snapshot uses a fresh connection, bounded as a whole by
`min(2.0, operation_timeout_secs)`, and emits `database-drop-blocked` with `operation`,
`reason`, `database`, `host`, `sessions`, `session_count`, and `session_limit`. Each session
record carries `pid`, `usename`, `application_name`, `state`, `wait_event_type`,
`wait_event`, `backend_type`, `xact_start`, `state_change`, and `blocking_pids`.
Database-sourced strings are reduced to one 120-character line, so a hostile application
name cannot forge a multi-line log record; SQL text, query ids, and client addresses are
never selected. If the snapshot itself fails, a single `database-drop-diagnostics-failed`
warning names only the exception type and the original drop error still propagates. Before
reporting, `drop_template_db` attempts to restore the template's seal; a restoration failure
is logged without replacing the original error.

## Running-job seeds and terminal-job retention

### Running-job seeds

All three running-job helpers take `actor="test_actor"`, `queue="default"`,
`progress_state=None`, and `progress_seq=0`, so a suite that needs a running job at a known
progress point seeds it instead of writing its own insert. Use it for the poll and stream
consumers of `taskq.web.progress`:

```python no-exec - fragment, conn and schema come from the integration fixture
from taskq.testing.pg import setup_running_job

worker_id, job_id = await setup_running_job(
    conn,
    schema,
    actor="reporting_actor",
    queue="reporting",
    progress_state={"step": 3, "pct": 75},
    progress_seq=3,
)
```

- `actor` and `queue` must be `str`. An empty or whitespace-only actor, an actor with a NUL
  or lone surrogate, an actor past the 255-character bound, and a queue the canonical
  queue-name rule rejects all raise `ValueError`.
- `progress_state` must be a mapping or `None`. `None` seeds the empty JSON object the
  `jsonb NOT NULL` column defaults to, never SQL `NULL`. The mapping is copied and
  serialized before any SQL runs, so a NUL or an unencodable value is refused there and the
  caller's mapping is never mutated or aliased into the row.
- `progress_seq` must be a non-`bool` `int` in the signed `bigint` range
  `0..2**63-1`. Validation treats state and sequence independently: an empty state with a
  non-zero sequence, or a non-empty state with sequence 0, both seed fine. For SSE reconnect
  replay, `taskq.web.progress` still requires `progress_seq > Last-Event-ID`.
- `setup_running_job` and `create_workered_running_job` register the worker on `[queue]`, so
  `workers.queues` matches the job. The seed is validated before the worker row is written,
  so an invalid seed never leaves an orphan worker.
- No helper seeds `actor_config`. Call `seed_actors(...)` or
  `reset_schema(..., actors=[...])` when the test then dispatches the job through the claim
  query.

### Terminal-job retention

`prune_terminal_jobs` runs the maintenance leader's real archive-and-delete prune against a
migrated schema. Integration tests that assert retention, archiving, or actor-specific
windows use it instead of importing a private module or hand-writing SQL:

```python no-exec - fragment, conn and schema come from the integration fixture
from datetime import timedelta

from taskq.testing.pg import prune_terminal_jobs

# No retention arguments: eligible terminal rows are archived immediately.
result = await prune_terminal_jobs(conn, schema)

# Production-shaped windows for one status and one actor.
result = await prune_terminal_jobs(
    conn,
    schema,
    retention_per_status={"succeeded": timedelta(hours=1)},
    archive_retention=timedelta(days=7),
    actor_overrides={"reporting_actor": timedelta(minutes=10)},
)
assert result.by_status == {"succeeded": 1}
```

It returns `taskq.types.PruneResult` (`total_deleted`, `archived`, `by_actor`, `by_status`,
`cutoffs`, `duration_ms`, `exhausted`) and runs the leader's bounded, self-committing batches
under a server-side `statement_timeout`. `exhausted` is `True` when every arm reached an
empty candidate window, or a short window whose every candidate was written, and `False`
when the drain stopped before proving exhaustion (for example at its bounded attempt cap),
so callers can distinguish a completed drain from a capped one and retry the remainder.
Called inside an open transaction its
batches become savepoints and the caller's rollback discards them. The leader's workflow
root and liveness holds still apply.

`retention` and `retention_per_status` are mutually exclusive; with neither, every terminal
status gets `timedelta(0)`. A terminal status absent from `retention_per_status` keeps
`DEFAULT_PRUNE_RETENTION` (30 days), and omitting `archive_retention` defaults to
`DEFAULT_ARCHIVE_RETENTION` (365 days, matching `WorkerSettings.archive_retention_period`).
Negative windows, unknown statuses, and passing both retention arguments raise `ValueError`
before any SQL runs.

`PruneResult` and `ArchiveExpiryResult` live in the driver-free `taskq.types` module and
are re-exported unchanged from `taskq.testing` and `taskq.testing.pg`, so importing the
helper never loads the asyncpg driver. `ArchiveExpiryResult` carries the same
`exhausted: bool = True` flag: it is `True` when the expired-parent drain finished and
`False` when the drain stopped at its bounded attempt cap or a drain gate stopped the
run, including during the automatic no-FK orphan phase. The automatic orphan-attempt
cleanup is bounded background work whose own cap or retention-policy probe ambiguity
does not change `exhausted` or block the archive-expiry day latch.

## OTel test utilities

`taskq.testing.otel` provides a self-contained OTel stack so individual tests need no
providers, exporters, or patching. These helpers require the `[otel]` extra
(`opentelemetry-sdk`).

### Test tracer

`setup_tracer` creates an in-process `TracerProvider` backed by `ListSpanExporter` and
patches `obs.get_tracer` for the duration of the test:

```python
import pytest
from opentelemetry import trace
from taskq.testing.otel import setup_tracer, ListSpanExporter


async def test_span_emitted(monkeypatch: pytest.MonkeyPatch) -> None:
    provider, exporter = setup_tracer(monkeypatch)

    # ... run enqueue or dispatch ...

    consumer = exporter.span_named("process my_actor")
    assert consumer is not None
    assert consumer.kind == trace.SpanKind.CONSUMER
```

`ListSpanExporter` query helpers:

| Method | Returns |
|---|---|
| `span_named(name)` | First `ReadableSpan` with that name, or `None` |
| `spans_named(name)` | All `ReadableSpan` objects with that name |
| `events_on(span_name, event_name)` | All events named `event_name` on the first span named `span_name` |
| `spans_with_kind(kind)` | All spans with the given `SpanKind` |

### Test meter

`setup_meter` creates a per-test `MeterProvider` backed by `InMemoryMetricReader` and binds
every synchronous module singleton in `taskq.obs._otel` plus the two per-queue worker
capacity gauges, and patches `get_meter` for call-time instruments:

```python no-exec - fragment, names bound by an earlier fence
from taskq.testing.otel import setup_meter, counter_value, histogram_points


async def test_metrics_recorded(monkeypatch: pytest.MonkeyPatch) -> None:
    reader = setup_meter(monkeypatch)

    # ... run enqueue and dispatch ...

    assert counter_value(reader, "messaging.client.published.messages") >= 1
    assert counter_value(reader, "messaging.client.consumed.messages") >= 1
    assert len(histogram_points(reader, "messaging.process.duration")) >= 1
```

Each patched instrument keeps its production name, unit, description, and bucket
boundaries, and synchronous instruments emit nothing until recorded, so a fresh setup
collects nothing and a metric's presence is itself an assertion. The remaining observable
gauges are opted in per test with `extra_instruments=`, naming canonical metric names (a
sequence, or a `{metric_name: kind}` mapping). Sibling-module instruments defined outside
`taskq.obs._otel` (such as `taskq.notify.*` or `taskq.admin.*`) are not rebound. Unknown
names, a kind that differs from the registered one, a bare `str`/`bytes`, and private
`_module_attr` spellings all raise before anything is patched. Opting in a gauge means its
callback runs against whatever process-global its production writer fills; use
`reset_otel_gauge_caches` for that state.

Metric query helpers:

| Helper | Returns |
|---|---|
| `collect_metrics(reader)` | All `Metric` objects from the reader |
| `counter_value(reader, name)` | Summed integer value for a counter |
| `counter_data_points(reader, name)` | `list[NumberDataPoint]` for a counter |
| `histogram_points(reader, name)` | `list[HistogramDataPoint]` for a histogram |

### Autouse fixtures

`taskq.testing.otel` exports three autouse fixtures for `conftest.py`:

- `_otel_enabled_guard`: snapshots and restores `_otel_enabled` around each test.
- `_otel_gauge_cache_guard`: resets the process-global gauge caches around each test.
- `_logging_configured_guard`: resets structlog configuration, removes the
  `ProcessorFormatter` handlers, and restores the root and `"taskq"` logger levels. The
  reset and lazy-proxy sweep are the same helpers `isolated_logging_state()` drives.

They apply suite-wide only when registered through `conftest.py`. See
[Observability: testing observability](../observability.md#testing-observability) for the
trace-context propagation pattern.

## Chaos testing

`taskq.testing.asyncpg_chaos` provides `ChaosConnection` and `ChaosPool` for simulating
mid-transaction failures in integration tests. The wrapper raises `ChaosException` on the
configured call number, so a test can verify that rollback works when a failure lands
between statements inside a transaction.

### `ChaosConnection`

```python no-exec - excerpt of a larger listing (does not stand alone)
from taskq.testing.asyncpg_chaos import ChaosConnection, ChaosException

# Wrap a real connection; raise on the 3rd query call.
chaos_conn = ChaosConnection(real_conn, fail_on_call=3)

async with chaos_conn.transaction():
    await chaos_conn.execute("INSERT ...")  # call 1
    await chaos_conn.execute("UPDATE ...")  # call 2
    await chaos_conn.execute("DELETE ...")  # call 3 → ChaosException
# transaction rolls back; calls 1 and 2 are undone
```

`fail_on_call` counts query methods (`execute`, `fetchrow`, `fetch`, `fetchval`) in
execution order, and the exception is raised before the query reaches Postgres. Pass
`fail_with=` to raise a different type, such as `asyncpg.PostgresConnectionError`.
`transaction()` delegates to the real connection, so commit and rollback work when
`ChaosException` propagates through `async with conn.transaction():`.

### `ChaosPool`

`ChaosPool` yields a `ChaosConnection` from `acquire()`. Point one of the pool fields on
`WorkerDeps` at it: the backend reads `deps.worker_pool`, `deps.heartbeat_pool`, and
`deps.dispatcher_pool` dynamically on every access, so a swap takes effect without
rebuilding the backend (a credential reload on a factory-backed pool replaces the field
with a newly built pool). Choose the pool the method under test checks out:

- `deps.worker_pool`: enqueue, terminal writes, reads, sweeps, most methods
- `deps.dispatcher_pool`: `dispatch_batch` and other claim-path reads
- `deps.heartbeat_pool`: `heartbeat_jobs` and `extend_reservation_leases`

```python no-exec - fragment, names bound by an earlier fence
from taskq.testing.asyncpg_chaos import ChaosException, ChaosPool

chaos_conn = ChaosConnection(real_conn, fail_on_call=5)
saved_pool = deps.worker_pool
deps.worker_pool = ChaosPool(chaos_conn)
try:
    # ... exercise a backend method that checks out deps.worker_pool ...
    ...
except ChaosException:
    pass  # expected
finally:
    deps.worker_pool = saved_pool
```

A primitive that takes a pool directly needs no swap: pass
`pg_pool=ChaosPool(chaos_conn)` to `TokenBucket.acquire`, `SlidingWindow.acquire`, or the
rate-limit registry call. `ChaosException` carries `call_number` and does not swallow
`CancelledError`.

### Shortened timing for chaos tests

```python no-exec - fragment, names bound by an earlier fence
from taskq.testing.settings import shorten_chaos_settings

with shorten_chaos_settings(deps_a, deps_b):
    # heartbeat→1s, lock_lease→4s, grace periods→0
    ...
```

## Troubleshooting tests

- **A test hangs until the harness timeout.** A `run_until_drained` call
  with an actor that has no stub or no actor config raises instead of hanging, so a real
  hang usually means a worker fixture outlived its test or a stream never saw a terminal
  event. Check the `live_worker` teardown first.
- **`EADDRINUSE` and a `health-server-unavailable` warning.** Two in-process workers share
  the default health socket. Give each one `unique_health_sock_path(...)`.
- **`ReservationUnavailable` on every acquire in a test.** No slot rows were materialised:
  the test built a reservation directly instead of through a worker bootstrap. Call
  `sync_slots`, or declare it on an actor.
- **A cloned database leaks.** A session fixture's teardown did not run, usually because a
  child fixture raised first. Drop the `tq_sc_` and `tq_tpl_` names for the run token by
  hand, and check that `drop_scratch_db` receives the same prefix its build used.
- **`EventRetentionGapError` in a test.** The `"latest"` anchor sits behind a 2 s visibility
  margin that `FakeClock` does not advance. Advance the clock, or pass
  `visibility_delay=timedelta(0)`.
- **A slow first test, fast later ones.** That is the sealed template working: container
  boot plus one migration set happens once per session.

## See also

- [Testing](../testing.md): tiers, unit fixtures, fast integration recipes
- [Workers](../workers.md): `WorkerDeps`, readiness, shutdown
- [Observability](../observability.md#testing-observability): trace propagation in tests
- [API reference: testing](../../api-reference/testing.md): the full `taskq.testing` surface
