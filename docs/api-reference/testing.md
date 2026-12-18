# Testing

`taskq.testing` is the test-support namespace: deterministic fakes, pytest
fixtures, behavioral assertions, settings factories, and chaos tools. Every
symbol lives under `taskq.testing`, never in `taskq.backend`, so production
code never imports test doubles.

```python
from taskq.testing import FakeClock, InMemoryBackend
```

The [Testing guide](../guides/testing.md) walks these tools in context. This
page is the namespace index: every public name, the module that defines it, and
the rendered reference for the core surfaces.

## `FakeClock`: one class, four import paths

`FakeClock`'s canonical home is `taskq.clock`, a production module that imports
only `datetime`. That placement lets `import taskq` re-export `FakeClock`
without pulling in the test-double backend under `taskq.testing`.

`taskq.testing.clock` is a backcompat shim re-exporting the same class object,
and both the `taskq` package and the `taskq.testing` namespace re-export it in
turn. All four paths resolve to one class object, identical and not a copy:

```python
from taskq import FakeClock
from taskq.clock import FakeClock as canonical
from taskq.testing import FakeClock as namespaced
from taskq.testing.clock import FakeClock as shimmed

assert FakeClock is canonical is namespaced is shimmed
```

Prefer `from taskq.clock import FakeClock`, or the shorter `from taskq import
FakeClock`, in new code. `taskq.testing.clock` exists for backcompat and keeps
working.

## `JobContext`

`taskq.testing.JobContext` subclasses `taskq.context.JobContext`, so test
contexts satisfy `isinstance(..., taskq.context.JobContext)` and strict static
type checks directly.

Its constructor keeps its established positional parameter order, which differs
from `taskq.context.JobContext`, so prefer keyword arguments when constructing
one directly. Because the testing constructor intentionally omits production's
private worker-wiring parameters, `dataclasses.replace` is not supported on it.

## `make_job_context()`

`taskq.testing.make_job_context(payload, **overrides)` builds a complete testing
`JobContext` from the payload alone. It mints the job id, the cancel event, a
job-scoped logger, and the sub-job enqueuer, resolves the simulated lineage,
and defaults `actor="test_actor"`, `queue="default"`, `attempt=1`,
`claim_epoch=1`, `snooze_count=0`, `cancel_origin=CancelOrigin.NONE`, and
`span=None`. Every other job-scope field (lineage, cancel stamps, an explicit
logger, a dependency mapping) is an override:

- Omit both `backend` and `jobs` and the factory allocates an
  `InMemoryBackend` on a `FakeClock` starting at `2025-01-01 UTC`, so
  `ctx.jobs.enqueue(...)` writes through it.
- Pass `backend=` to adopt that backend's worker identity by default and
  register the context's cancel event with it. To exercise cancellation, pass
  the `job_id` of a running row in that backend: `write_cancel_request()` plus
  `tick_cancel_polling()` then reach the context exactly as they do for a
  dispatched job. An unknown job id makes `write_cancel_request()` return
  `False`.
- Pass `jobs=` to bring your own enqueuer. With no `backend=`, no backend is
  allocated and the worker id is `worker_id` or a freshly minted UUIDv7. When
  both are supplied, the backend still provides the default worker identity and
  the cancel registration.
- `parent_id` and `root_job_id` resolve through the production
  `resolve_job_lineage`, so a legacy child and a non-canonical root marker
  behave exactly as they do under a worker. The factory never mutates the
  ambient `parent_tags()` context variables. To scope `ctx.jobs.enqueue(...)`
  child rows exactly as a worker or `actor_runner` does, wrap the actor call:

  ```python no-exec - fragment; ctx comes from the surrounding test
  from taskq import parent_tags

  with parent_tags((), job_id=ctx.job_id, root_job_id=ctx.children_root_job_id):
      await my_actor(ctx, payload)
  ```

  `parent_tags` is re-exported on `taskq` and `taskq.client`.
  `ctx.children_root_job_id` is a read-only property on
  `taskq.testing.JobContext` mirroring `JobLineage.children_root_job_id`.

## Namespace surface

`taskq.testing.__all__` is the package contract: 49 names, each re-exported
from the module that defines it.

| Home module | Names |
|---|---|
| `taskq.testing.in_memory` | `InMemoryBackend` |
| `taskq.testing.clock` | `FakeClock` (shim; canonical home `taskq.clock`) |
| `taskq.testing.actor` | `EmptyPayload`, `FakeBackend`, `StubActorConfig`, `as_backend`, `default_actor_config` |
| `taskq.testing.assertions` | `assert_attempt`, `assert_has_event`, `assert_has_otel_event`, `assert_has_span`, `assert_job_status`, `assert_job_terminal`, `assert_transition_sequence`, `parse_detail`, `pg_now`, `plain_cli_output`, `wait_for`, `wait_for_condition`, `wait_for_job_status`, `wait_for_leader` |
| `taskq.testing.di` | `DITestHarness`, `di_test_harness` |
| `taskq.testing.health` | `unique_health_sock_path` |
| `taskq.testing.job_context` | `JobContext`, `make_job_context` |
| `taskq.testing.jobs` | `enqueue_and_dispatch_memory`, `enqueue_and_dispatch_pg`, `error_info`, `make_enqueue_args`, `make_job_row` |
| `taskq.testing.logging` | `isolated_logging_state` |
| `taskq.testing.pg` | `DEFAULT_ACTORS`, `JobTriple`, `create_pending_job`, `create_running_job`, `create_worker`, `create_workered_running_job`, `get_job_triple`, `prune_terminal_jobs`, `reset_schema`, `seed_actors`, `setup_running_job`, `truncate_schema` |
| `taskq.testing.settings` | `make_integration_settings`, `make_integration_settings_dict` |
| `taskq.testing.spy` | `WarningSpy` |
| `taskq.types` | `ArchiveExpiryResult`, `PruneResult` |

All 49 render under the package directive below. Four more surfaces are not in
the package `__all__` and have their own sections: the pytest fixtures
(`taskq.testing.fixtures`, which keeps `pytest` and `asyncpg` off the package
import path), the OTel test utilities (`taskq.testing.otel`, which require the
`[otel]` extra), the asyncpg chaos tools (`taskq.testing.asyncpg_chaos`), and
the PostgreSQL template-database helpers (`taskq.testing.template`, which keeps
`asyncpg` and the migration runner off its own import until they are needed).

The defining modules also carry public module-level helpers that are not
re-exported through the package; those are indexed
[below](#module-level-publics-outside-the-package-contract).

### Module-level publics outside the package contract

These names are public in their defining modules, most of them in the module's
own `__all__`, but are deliberately not re-exported from `taskq.testing`. Import
them from the defining module.

| Home module | Names |
|---|---|
| `taskq.testing.in_memory` | `BACKEND_PROTOCOL_VERSION`, `PassthroughPayload`, `StubFn`, `decode_batch_cursor`, `decode_cursor`, `encode_batch_cursor`, `encode_cursor`, `wait_for_batch` |
| `taskq.testing.pg` | `ROW_VISIT_COUNTER_ROLE` (the role the row-visit check runs as), `SCHEMA_DROP_TIMEOUT_SECS` (command budget for a teardown schema drop), `RowVisitCounter`, `drop_schema_bounded` (drop a schema with `CASCADE` on a dedicated connection under a bounded command), `install_row_visit_counter`, `read_row_visits` |
| `taskq.testing.settings` | `shorten_chaos_settings` (context manager: shorten heartbeat and lease timings for chaos tests) |
| `taskq.testing.template` | `DEFAULT_TEMPLATE_PREFIX`, `clone_scratch_db`, `create_migrated_scratch_db`, `drop_scratch_db`, `drop_template_db`, `ensure_migrated_template_db`, `migration_fingerprint`, `template_db_name` |

## Package surface (fakes, assertions, settings factories)

::: taskq.testing

## Actor seeding and one-job dispatch

`seed_actors(conn, schema, *, actors=...)` and `reset_schema(conn, schema, *,
actors=...)` accept a sequence of actor names or `ActorRef`s. An `ActorRef`
seeds every persisted column it declares: queue, `max_concurrent`,
`max_pending`, `result_ttl`, `metadata`, the retry policy (contract and
curve), and the actor's declared defaults (`priority` as `default_priority`,
`tags` as `actor_tags`). A worker booting with the default
`capacity_owner="operator"` then matches the seeded row instead of reporting
an operator override, metadata drift, or a defaults backfill. A declared
empty tag list seeds `{}` and a declared `0` priority seeds `0`; only a plain
name leaves both columns `NULL`.

A plain name seeds the minimal default-queue row (`max_concurrent=NULL`, NULL
retry curve, NULL defaults). The same name declared with any differing persisted
column in one call raises `ValueError` before any SQL runs. A bare `str` or `bytes`, a
mapping, or any element that is neither `str` nor `ActorRef` raises `TypeError`
at runtime, again before any SQL runs. `seed_actors` inserts with `ON CONFLICT
(actor) DO NOTHING`, so it never overwrites rows a test seeded itself.

The template database's fingerprint covers the same seeded rows, so changing
a seeded actor's declared priority or tags derives a different template name
and a stale template is never reused.

`enqueue_and_dispatch_memory(backend, *, actor=..., queue=..., retry_kind=...)`
and `enqueue_and_dispatch_pg(backend, worker_id=None, *, actor=..., queue=...,
retry_kind=...)` enqueue one job and claim it through each backend's real
`dispatch_batch` path, returning `(job_id, worker_id)`. The Postgres twin
creates the worker row bound to `queue`, so fleet reads report the queue its
jobs came from. Both take the `RetryKind` vocabulary (`"transient"`,
`"indefinite"`, `"non_retryable"`).

PostgreSQL's claim statement joins `actor_config` even for uncapped actors, so
`enqueue_and_dispatch_pg` needs a matching `actor_config` row before the claim.
`"test_actor"` on `"default"` is part of `DEFAULT_ACTORS`; seed custom actors or
queues first with `seed_actors(...)` or `reset_schema(..., actors=[...])`.
Neither helper executes the job: the row is left `running`, locked by the
returned worker id.

## Running-job seeding

`create_running_job(conn, schema, worker_id, *, actor="test_actor",
queue="default", progress_state=None, progress_seq=0, ...)` inserts a running
row with the actor, queue, and progress snapshot a test needs.
`setup_running_job` and `create_workered_running_job` also add the worker row
and register it on `[queue]` so `workers.queues` matches the job. These replace
hand-written `INSERT INTO ... .jobs` statements in suites that drive
`taskq.web.progress` (the poll snapshot and the SSE replay cursor).

The four seed fields are validated before the first statement, so an invalid
seed never reaches the database and never leaves an orphan worker behind:

- A non-`str` `actor` or `queue`, or a `progress_state` that is neither a
  mapping nor `None`, raises `TypeError`.
- A blank or over-long actor, an actor containing a NUL or lone surrogate, a
  queue the canonical queue-name rule rejects, and a `progress_seq` that is
  negative or above the signed `bigint` maximum raise `ValueError`.

The progress state is serialized from a copy of the mapping, so a NUL or an
unencodable value is refused there and the caller's mapping is never mutated.
`progress_state=None` seeds the empty JSON object the `jsonb NOT NULL` column
defaults to. Seed validation treats state and sequence independently; for SSE
reconnect replay, `taskq.web.progress` still requires `progress_seq >
Last-Event-ID`. These helpers do not seed `actor_config`: call
`seed_actors(...)` when the test then dispatches the job through the claim
statement.

## DI test harness: taskq.testing.di

`di_test_harness(registry, *, actors=None, settings=None, factory_timeout=None)`
boots the worker's own `PROCESS` to `THREAD` to `LOOP` scope chain over a
`ProviderRegistry` and opens a harness-owned `TRANSIENT` container on top, with
no database, driver, or worker process.

The caller-registered provider graph, and any supplied actor graph, is validated
up front without sealing or otherwise mutating the caller's registry. A missing
provider, dependency cycle, or scope violation therefore fails at entry instead
of surfacing later as a confusing resolution error. Because the harness never
mutates the registry, it does not auto-register worker-injected built-ins
(`Clock`, `WorkerSettings`, `asyncpg.Pool`): tests for actors injecting those
types must register test providers explicitly.

| Member | Contract |
|---|---|
| `async with di_test_harness(...) as di` | Boots the chain and tears it down in reverse order on every exit path (`TRANSIENT`, `LOOP`, `THREAD`, `PROCESS`): by return, by exception, and under cancellation. |
| `await di.resolve(target, *, passthrough=None)` | The DI kwargs to spread into an `ActorRef` or plain callable. An `ActorRef`'s `payload` and `ctx`, and anything named in `passthrough`, are supplied by the caller and excluded from the result. |
| `await di.get(type_)` | The provider registered for `type_`, resolved from its declared scope with the same caches and teardown registration as `resolve`. The static return type is `type_` itself. |

`settings` defaults to a no-database `WorkerSettings` used only to supply the
default `factory_timeout` (`reload_factory_timeout`), without registering a
`WorkerSettings` provider. Using the harness after its `async with` block has
exited raises `RuntimeError`. The [Testing guide's DI
section](../guides/testing.md) walks the usage in context.

::: taskq.testing.di

## Logging-state isolation: taskq.testing.logging

`isolated_logging_state()` runs a block against a clean TaskQ and structlog
logging sandbox and restores the host's exact pre-entry state on exit:

- structlog's configuration, or its unconfigured reset state, preserving a
  configured processor sequence's identity
- the root handler list and level
- the `"taskq"` logger level
- bound context variables
- `is_logging_configured()`
- the events level

The restore runs by return, by exception, and across nested blocks. The helper
imports no `pytest`, database driver, broker, or OTel SDK, and is re-exported
from `taskq.testing`. It is process-global and must not be entered concurrently
from threads or async tasks. The [Testing guide's logging-state
section](../guides/testing.md) carries the example.

The `logging_configured_guard` context manager and the
`_logging_configured_guard` autouse fixture in `taskq.testing.otel` delegate to
the same TaskQ-owned reset helpers in `taskq.obs._structlog`.

::: taskq.testing.logging

## FakeClock home: taskq.clock

::: taskq.clock

## Backcompat shim: taskq.testing.clock

::: taskq.testing.clock

## Pytest fixtures

The fixtures are not re-exported from `taskq.testing.__init__`, because
importing `pytest` and `asyncpg` at the package top level is deliberately
avoided, so they render from their defining module. The module defines 17
fixtures (sync through `pytest.fixture`, async through
`pytest_asyncio.fixture`), plus the `run_isolation_token` helper and
`RUN_TOKEN_ENV_VAR` used to isolate per-run and per-worker database and schema
names, and the `RedisContainerLike` protocol that `redis_url_for` reads a
running or killable container as:

::: taskq.testing.fixtures

## Health-socket helpers

::: taskq.testing.health

## asyncpg chaos tools

`ChaosConnection` wraps a real asyncpg connection and raises `ChaosException`,
or the exception type in `fail_with`, just before the configured call number. It
counts `execute`, `fetchrow`, `fetch`, and `fetchval` in execution order, while
`transaction()` still delegates to the real connection so asyncpg rolls the
transaction back. `ChaosPool` wraps a pool whose `acquire()` hands out chaos
connections. Import both from `taskq.testing.asyncpg_chaos` directly:

::: taskq.testing.asyncpg_chaos

## OTel test utilities

These require the `[otel]` extra (`opentelemetry-sdk`) and are not re-exported
from the package. Import them from `taskq.testing.otel`.

The public surface:

- `ListSpanExporter` records finished spans; query it with `span_named`,
  `spans_named`, and `events_on`.
- `setup_tracer`, `setup_meter`, `collect_metrics`, `counter_value`,
  `counter_data_points`, `histogram_points`, and `attribute_str`.
- `logging_configured_guard`, the context manager the
  `_logging_configured_guard` autouse fixture delegates to. Use it directly when
  a test needs the structlog and logging reset outside the fixture sweep.
- `reset_otel_gauge_caches`, `restore_otel_enabled`, and
  `restore_logging_configured`.

The module also defines three `autouse` pytest fixtures: `_otel_enabled_guard`,
`_otel_gauge_cache_guard`, and `_logging_configured_guard`. They apply
suite-wide only when imported into `conftest.py`, as TaskQ's own suite does.
Importing another helper from `taskq.testing.otel` does not register them with
pytest.

`__all__` on the module is exactly that public surface. The autouse guards are
deliberately private: the test `conftest` imports them directly rather than
through the contract.

`setup_meter` binds every synchronous module singleton in `taskq.obs._otel`
(from `taskq.obs._otel._MODULE_INSTRUMENTS`) plus both per-queue worker capacity
gauges, and patches `get_meter` for call-time instruments. Those counters,
histograms, and up-down counters then reach the returned reader under their
production metric name, unit, description, and bucket boundaries. Synchronous
instruments emit no data point until recorded, so a fresh setup still collects
nothing.

The remaining observable gauges registered in
`taskq.obs._otel._MODULE_INSTRUMENTS` are opted into per test with
`extra_instruments=`, naming canonical metric names or a `{metric_name: kind}`
mapping, never private `_module_attr` spellings. Import-time instruments defined
in sibling modules outside `taskq.obs._otel`, such as `taskq.notify.*` or
`taskq.admin.*`, are not part of that registry and are not rebound by
`setup_meter`.

::: taskq.testing.otel
    options:
      members:
        - ListSpanExporter
        - attribute_str
        - collect_metrics
        - counter_data_points
        - counter_value
        - histogram_points
        - logging_configured_guard
        - reset_otel_gauge_caches
        - restore_logging_configured
        - restore_otel_enabled
        - setup_meter
        - setup_tracer

## PostgreSQL template databases

`taskq.testing.template` builds a fingerprinted, migrated, sealed PostgreSQL
template database and clones it per test module, so a suite stops replaying the
migration set for every module.

`migration_fingerprint` and `template_db_name` derive the name from everything
that determines the contents. `ensure_migrated_template_db` builds and seals it
once per name under a PostgreSQL session advisory lock. The build can apply one
migration phase (`pre` or `post`), chain onto an existing sealed template through
`base_template`, and run migrations as a least-privilege role through
`migrate_dsn` and `migrate_role`, with `owner`, `pre_migrate_setup`, and
`extra_setup` shaping ownership and contents.

`seed_default_actors=True` seeds the package's default actor names. `actors=`
takes a `Sequence` of actor names or `ActorRef`s, such as a `list` or `tuple`,
and seeds that exact set: each plain name with the minimal default-queue row,
each `ActorRef` with every persisted column it declares (queue, capacity,
`result_ttl`, metadata, retry policy, `default_priority`, and `actor_tags`).
Leaving `actors=None` without
`seed_default_actors=True` leaves the template unseeded, unlike
`reset_schema(actors=None)` and `seed_actors(actors=None)`, which seed
`DEFAULT_ACTORS`.

Order and duplicates do not affect the derived name; any change to a persisted
row does. An empty sequence seeds nothing, the same name as omitting `actors`.
Two declarations that persist identical rows derive the same name: metadata in
another key order, an omitted versus explicitly `None` capacity, or a differing
code-only policy such as `capacity_owner`.

The two inputs are mutually exclusive, so seeding the defaults alongside extras
takes `actors=[*DEFAULT_ACTORS, ...]`. Invalid collections are rejected before
any connection opens, and a chained `base_template` carrying a requested actor
whose row differs in any persisted column fails the build closed with
`ValueError`; that guard also covers `seed_default_actors=True`.

Prefer retaining the template name returned by `ensure_migrated_template_db`
and passing it to `drop_template_db`. When `create_migrated_scratch_db`
requires re-deriving the name with `template_db_name` for teardown, reuse a
materialized `list` or `tuple`, never an exhausted iterator. Suites that reset
between tests should pass the same actor sequence to `reset_schema(...,
actors=...)` to preserve custom rows.

`clone_scratch_db` clones a sealed template into a per-module or per-test
database, applying a scratch `owner` and the `post_clone_setup` hook for the
database-level state PostgreSQL does not copy from a template.
`create_migrated_scratch_db` is the one-shot form that ensures the template
first and delegates cloning to it. `drop_scratch_db` and `drop_template_db` tear
the two down behind fail-closed guards. A drop blocked by sessions holding the
database reports one bounded, sanitized `database-drop-blocked` snapshot of
those sessions before the original error propagates.

The module is a separate opt-in surface, not re-exported from `taskq.testing`.
Import it from `taskq.testing.template` directly. The [Testing guide's
template-database section](../guides/testing.md)
carries the downstream `conftest.py` recipes and the lifecycle guidance.

::: taskq.testing.template
