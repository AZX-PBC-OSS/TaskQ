# Dependency Injection

TaskQ has a built-in async DI engine. Actors declare dependencies as type-annotated
parameters; the engine resolves them at dispatch time from a `ProviderRegistry`. The DI
graph is validated at worker startup: cycles, missing providers, and scope violations are
caught before any job runs.

---

## Scopes

Import from `taskq.di`:

```python
from taskq.di import Scope
```

| Scope | Value | Lifetime | Typical use |
|---|---|---|---|
| `Scope.PROCESS` | `0` | Worker process start to exit | Config, shared read-only singletons |
| `Scope.THREAD` | `1` | Thread spawn to thread close | Reserved; see below |
| `Scope.LOOP` | `2` | Event loop start to loop close | asyncpg pools, HTTP clients, Redis clients |
| `Scope.TRANSIENT` | `3` | Per actor invocation | Per-request context, one-shot helpers |

**`Scope.THREAD`** is reserved for a planned multi-thread worker deployment mode. It sits
between `PROCESS` and `LOOP` in the scope hierarchy. It is not used in the current
single-event-loop worker. Do not register providers at `THREAD` scope in application code.

**Scope rule:** a provider may only depend on providers of **the same or a wider (lower-value)
scope**, never on a narrower (higher-value) one. The dependency direction table:

| Provider scope | May depend on |
|---|---|
| `PROCESS` | `PROCESS` only |
| `THREAD` | `PROCESS`, `THREAD` |
| `LOOP` | `PROCESS`, `THREAD`, `LOOP` |
| `TRANSIENT` | any scope |

Violations raise `ScopeViolation` at `registry.validate()` time, not at runtime. Circular
dependencies raise `DependencyCycle` at `validate()` time.

---

## Registering providers

Create a `ProviderRegistry`, register your providers, then pass it to the
worker. The worker validates it internally as part of its bootstrap sequence
(see below).

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq.di import ProviderRegistry, Scope

registry = ProviderRegistry()

# Register a pre-built value (no teardown needed)
registry.register_value(MyConfig, Scope.PROCESS, MyConfig(debug=False))


# Register an async generator factory (yield = teardown boundary)
async def make_db_pool():
    pool = await asyncpg.create_pool(dsn)
    try:
        yield pool
    finally:
        await pool.close()


registry.register_factory(asyncpg.Pool, Scope.LOOP, make_db_pool)

# Register a class with automatic lifecycle detection
registry.register_class(MyService, Scope.LOOP)

# Pass to the worker: do NOT call validate() yourself.
# The worker calls validate() after auto-registering WorkerSettings, Clock,
# and the asyncpg pool, so pre-validating would fail on those providers.
```

Pass the registry to `worker_main(di_registry=registry)`. The worker
auto-registers `WorkerSettings` and `Clock` at `Scope.PROCESS` and the
`asyncpg.Pool` at `Scope.LOOP` if they are not already present, then calls
`registry.validate(actors=..., rate_limit_registry=...)` to seal the registry.

!!! warning "Do not pre-validate"
    Calling `registry.validate(actors=[...])` before passing the registry to
    the worker raises `MissingProvider` for worker-injected providers
    (`WorkerSettings`, `Clock`, `asyncpg.Pool`) if any actor declares them as
    dependencies. The worker registers these automatically, so let it own the
    validate call. After `validate()` the registry is sealed;
    further registrations raise `RuntimeError`.

### `register_value`

```python no-exec — not executed: fragment, names bound by an earlier fence
registry.register_value(T, Scope.PROCESS, instance)
```

Registers a pre-built singleton. No teardown is run at scope close. Use for config objects,
read-only shared state, or any value that does not require cleanup.

### `register_factory`

```python no-exec — not executed: fragment, names bound by an earlier fence
registry.register_factory(T, Scope.LOOP, factory)
```

Registers an async or sync factory. The factory is called once per scope lifetime. Factory
shape is detected automatically:

| Factory shape | Detection | Teardown |
|---|---|---|
| `async def f() -> T` | plain coroutine | none (value dropped at scope close) |
| `async def f() -> AsyncIterator[T]` | async generator | resumes after `yield` at scope close |
| `def f() -> Iterator[T]` | sync generator | resumes after `yield` (wrapped in thread) |

The async-generator pattern is the most common: put teardown code after the `yield`:

```python
async def make_http_client():
    async with httpx.AsyncClient() as client:
        yield client


# client.aclose() is called when the LOOP scope closes
```

A plain `async def` factory returns its value and never runs teardown. Use it for types with
no cleanup requirements.

### `register_class`

```python no-exec — not executed: fragment, names bound by an earlier fence
registry.register_class(MyService, Scope.LOOP)
```

Registers a class; the DI engine instantiates it and detects lifecycle methods
automatically. Priority order:

| Priority | Shape | Detection | Teardown |
|---|---|---|---|
| 1 | `AsyncContextManager` | has `__aenter__` and `__aexit__` | `await obj.__aexit__(None, None, None)` |
| 2 | `AsyncCloseable` | has `aclose` | `await obj.aclose()` |
| 3 | `SyncCloseable` | has `close` | `obj.close()` (wrapped in thread) |
| 4 | `Plain` | none of the above | no teardown |

```python no-exec — not executed: fragment, names bound by an earlier fence
# Shape 1: AsyncContextManager
class RedisClient:
    async def __aenter__(self) -> "RedisClient":
        await self._connect()
        return self

    async def __aexit__(self, *exc) -> None:
        await self._disconnect()


registry.register_class(RedisClient, Scope.LOOP)

# Shape 2: AsyncCloseable (e.g. asyncpg Pool has aclose)
registry.register_class(MyAsyncResource, Scope.LOOP)


# Shape 4: Plain (no teardown)
class ReadOnlyConfig:
    def __init__(self) -> None:
        self.value = os.environ["MY_VAR"]


registry.register_class(ReadOnlyConfig, Scope.PROCESS)
```

Teardown runs in **LIFO order** within each scope. Providers registered later are torn down
first.

---

## Declaring dependencies in an actor

Actors declare DI dependencies as keyword-only parameters. The worker resolves them from a
`ProviderRegistry` at dispatch time.

```python no-exec — not executed: fragment, names bound by an earlier fence
from typing import Annotated
from taskq import actor
from taskq.context import JobContext
from taskq.di import Scope


@actor(name="send_email", queue="email")
async def send_email(
    payload: SendEmailPayload,
    ctx: JobContext[SendEmailPayload],
    *,
    mailer: MailerClient,  # scope from registry default
    db: Annotated[asyncpg.Pool, Scope.LOOP],  # explicit scope assertion
) -> SendEmailResult:
    record = await db.fetchrow("SELECT * FROM users WHERE id = $1", payload.recipient_id)
    await mailer.send(to=record["email"], subject=payload.subject)
    return SendEmailResult(message_id="ok")
```

`payload` and `ctx` are always supplied by the worker and must not be registered as
providers. All other annotated keyword parameters are resolved from the registry. Missing
providers raise `MissingProvider` at `validate()` time, not at runtime.

`Annotated[T, Scope.X]` asserts the expected scope. When the declared scope matches the
registered default it is redundant (and emits a `LifecycleDetectionWarning`). Use it only
when you intentionally want a narrower scope than the registered default.

---

## Thread safety for sync actors

DI resolution happens in the event loop **before** the sync function is dispatched to the
thread. Resolved kwargs are passed through:

| Scope | Safe in sync actor? | Notes |
|-------|---------------------|-------|
| `PROCESS` | Depends on object | Shared across event loop and thread |
| `LOOP` | **NOT safe** | `asyncpg.Connection`, `redis.asyncio.Redis` are not thread-safe |
| `TRANSIENT` | Safe if object is thread-safe | Fresh per invocation |

The worker logs a warning at startup validation when a sync actor declares a LOOP-scoped
dependency parameter. For thread-safe database access, register a thread-safe **sync** driver
(for example a `psycopg` connection pool) through a `Scope.PROCESS` generator factory whose
teardown closes it at worker shutdown; a plain factory's return value gets no automatic close.
Alternatively, create a fresh per-invocation connection from that driver at `Scope.TRANSIENT`.
An `asyncpg` pool or connection is event-loop-bound whichever scope it is registered at, so it
cannot be used from the actor thread.

---

## Validation

`registry.validate(actors=[...])` runs five checks before sealing:

1. **Missing providers**: every DI parameter type on every actor must have a registered
   provider. Raises `MissingProvider`.
2. **Scope violations**: a provider may not depend on a narrower scope. Raises
   `ScopeViolation`.
3. **Dependency cycles**: the provider graph must be acyclic. Raises `DependencyCycle`.
4. **Factory shape**: factories must be callable and have a detectable shape.
5. **Seal**: after validation, further registrations raise `RuntimeError`.

All errors are caught at startup, before any job is dispatched.

### Who calls `validate()`?

When you pass `di_registry=` to `worker_main`, the worker calls `validate()`
for you as part of its bootstrap, after auto-registering `WorkerSettings`,
`Clock`, and `asyncpg.Pool`. **Do not call `validate()` yourself** in this
path; pre-validating would fail because the worker-injected providers are not
yet registered.

You only call `validate()` directly when you are **not** passing the registry
to a worker, e.g. in a standalone test that builds a `ProviderRegistry` and
resolves providers without a worker. `validate()` is idempotent: a second
call (including the worker's) is a no-op. Tests usually reach for
[`di_test_harness`](testing.md#the-di-test-harness) instead: it validates only
the caller-registered providers (and any supplied `actors=`) without mutating
or sealing the registry, then opens the worker's own scope chain so providers
can be resolved and torn down like production. Because the harness never
mutates the caller's registry, it does not auto-register worker-injected
built-ins (`Clock`, `WorkerSettings`, `asyncpg.Pool`); tests for actors that
inject those types must register test providers for them explicitly on the
registry.

---

## Wiring a registry through the CLI, environment, or workgroup

Passing `di_registry=` to `worker_main` is the in-process path (`worker_main`
does not auto-resolve `TASKQ_DI_REGISTRY`; pass the `ProviderRegistry` object
directly). A deployed `taskq worker` names its registry with `--di-registry`
(or `TASKQ_DI_REGISTRY`); the ref is the same `module:attr` syntax as
`--actors` and may resolve to either an unsealed `ProviderRegistry`
**instance** or a **synchronous zero-arg factory** returning one:

```python
import os

from taskq.di import NO_DI_REGISTRY, ProviderRegistry, Scope


class HttpClient:
    async def aclose(self) -> None: ...


def build_registry() -> object:
    """The factory `--di-registry myapp.di:build_registry` resolves."""
    if os.getenv("SMTP_DSN") is None:
        return NO_DI_REGISTRY
    registry = ProviderRegistry()
    registry.register_class(HttpClient, Scope.LOOP)
    return registry
```

The factory must be a plain `def` taking no arguments: resolution runs during
synchronous worker startup, where an `async def` or generator factory cannot
be awaited or iterated (those lifecycles belong on `register_factory`, which
runs inside the scope). Leave the registry **unsealed** — do not call
`validate()` in the module — because the worker registers its own providers
(`WorkerSettings`, `Clock`, the asyncpg pool, and when configured Redis and
the rate-limit registry) before validating the merged graph.

The flag's environment twin is `TASKQ_DI_REGISTRY` (resolved through the
ordinary `.env` cascade; see
[configuration.md](configuration.md#dependency-injection)). An empty
`TASKQ_DI_REGISTRY` reads as unset; the flag is stricter, so
`--di-registry "$SMTP_REGISTRY"` with the shell variable empty is refused
rather than silently dropped. Set `taskq.di:NO_DI_REGISTRY` when you mean
"no application providers":

```shell
# Explicit opt-out: the actors declare no DI dependencies, and an ambient
# TASKQ_DI_REGISTRY must not apply. Inside a workgroup the same opt-out is the
# worker's own di_registry key, which the supervisor forwards as this flag.
taskq worker --actors myapp.actors:registry --di-registry taskq.di:NO_DI_REGISTRY
```

A factory can return the same sentinel conditionally (for example when the
resources its providers need are not configured), and `NO_DI_REGISTRY` can be
the ref itself in `TASKQ_DI_REGISTRY` and a workgroup TOML. The distinction
matters where values are inherited: an unset ref falls through to the next
tier, while `NO_DI_REGISTRY` is a deliberate "none" that defeats every tier it
outranks (`--di-registry` outranks both value sources; between the process
environment and the `.env` cascade the usual precedence applies — process env
over `.env`, flipped by `DOTENV_OVERRIDE=true` — so an opt-out named in the
losing source silently loses to a registry named in the winning one; a
workgroup worker's own key over its `[defaults]`). A bad ref —
unimportable module, wrong target shape, already-sealed registry — exits `1`
before any credential provider or OTel exporter is touched. A registry that
resolves must also satisfy the worker's built-in scope rules and graph
validation, or boot exits `1`:

- **Pre-pool scope guards** (fail before worker pools open): `Clock` must be
  `Scope.PROCESS`; on multi-slot workers (`max_concurrency > 1`),
  `asyncpg.Connection` must be `Scope.LOOP` or a teardown-bearing
  `Scope.TRANSIENT` provider (an async-generator factory or closeable class
  that releases each connection on scope close); and a custom
  `RateLimitRegistry` must be a `Scope.LOOP` value provider.
- **Post-pool graph and scope validation** (runs after worker pools open,
  tearing them down cleanly on refusal): `MissingProvider`, `ScopeViolation`,
  and `DependencyCycle` across all providers and actors, `redis.asyncio.Redis`
  at `Scope.LOOP` when served actors declare Redis-backed rate limits, and
  `ErrorReporter` at `Scope.PROCESS`, `Scope.THREAD`, or `Scope.LOOP`. When no
  registry was configured and `MissingProvider` fires, the CLI appends a
  `--di-registry` / `TASKQ_DI_REGISTRY` hint.

### Workgroups and `taskq dev`

A workgroup TOML takes `di_registry` per worker or under `[defaults]`
(precedence: worker key, then `[defaults]`, then the child's ambient
`TASKQ_DI_REGISTRY`); the supervisor syntax-checks the key and each child
resolves it in its own interpreter. Every child validates the whole shared
actor mapping, so a `NO_DI_REGISTRY` opt-out is valid only when no actor in
that mapping needs application providers — it cannot make one child plain
while its siblings serve DI actors from the same mapping.
`taskq workgroup validate CONFIG` additionally resolves every effective ref
and runs the child's DI graph check without sealing or mutating the resolved registry.
`taskq dev --di-registry` is syntax-checked
in the watcher and forwarded to every spawned (and restarted) child worker.
See [workgroups.md](workgroups.md#di-registry-for-the-workers) and the [CLI
reference](cli.md#taskq-workgroup-validate).

---

## See also

- [Actors](actors.md): `@actor` decorator, `JobContext`, handler signatures
- [Workers](workers.md): `open_worker_deps`, scope bootstrapping sequence
- [Rate Limiting](rate-limiting.md): rate-limit registry wired via DI
- [API Reference: DI](../api-reference/di.md): `ProviderRegistry`, `Scope` API docs
