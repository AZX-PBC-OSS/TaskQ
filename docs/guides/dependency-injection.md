# Dependency Injection

TaskQ has a built-in async DI engine. Actors declare dependencies as type-annotated
parameters, and the engine resolves them at dispatch time from a `ProviderRegistry`.
The graph is validated at worker startup, so cycles, missing providers, and scope
violations are caught before any job runs.

## Scopes

```python
from taskq.di import Scope
```

| Scope | Value | Lifetime | Typical use |
|---|---|---|---|
| `Scope.PROCESS` | `0` | Worker process start to exit | Config, shared read-only singletons |
| `Scope.THREAD` | `1` | Thread spawn to thread close | Reserved; see below |
| `Scope.LOOP` | `2` | Event loop start to loop close | asyncpg pools, HTTP clients, Redis clients |
| `Scope.TRANSIENT` | `3` | Per actor invocation | Per-request context, one-shot helpers |

`Scope.THREAD` is reserved for a planned multi-thread worker mode and sits between
`PROCESS` and `LOOP`. The current single-loop worker does not use it, so do not
register providers at `THREAD` scope in application code.

**Scope rule:** a provider may depend only on providers of the same or a wider
(lower-value) scope.

| Provider scope | May depend on |
|---|---|
| `PROCESS` | `PROCESS` only |
| `THREAD` | `PROCESS`, `THREAD` |
| `LOOP` | `PROCESS`, `THREAD`, `LOOP` |
| `TRANSIENT` | Any scope |

A violation raises `ScopeViolation` at `registry.validate()` time, not at runtime. A
circular dependency raises `DependencyCycle` at the same point.

## Registering providers

Create a `ProviderRegistry`, register your providers, then pass it to the worker. The
worker validates it as part of bootstrap.

```python no-exec - not executed: fragment, names bound by an earlier fence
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

Pass the registry to `worker_main(di_registry=registry)`. The worker auto-registers
`WorkerSettings` and `Clock` at `Scope.PROCESS` and the `asyncpg.Pool` at
`Scope.LOOP` when they are absent, then calls
`registry.validate(actors=..., rate_limit_registry=...)` to seal the registry.

!!! warning "Do not pre-validate"
    Calling `registry.validate(actors=[...])` before handing the registry to the
    worker raises `MissingProvider` for the worker-injected providers
    (`WorkerSettings`, `Clock`, `asyncpg.Pool`) whenever an actor declares them. Let
    the worker own the call. After `validate()` the registry is sealed; further
    registrations raise `RuntimeError`.

### `register_value`

```python no-exec - not executed: fragment, names bound by an earlier fence
registry.register_value(T, Scope.PROCESS, instance)
```

Registers a pre-built singleton. No teardown runs at scope close. Use it for config
objects, read-only shared state, or anything without cleanup.

### `register_factory`

```python no-exec - not executed: fragment, names bound by an earlier fence
registry.register_factory(T, Scope.LOOP, factory)
```

Registers an async or sync factory, called once per scope lifetime. The factory kind
is detected automatically:

| Factory kind | Detection | Teardown |
|---|---|---|
| `async def f() -> T` | Plain coroutine | None; the value is dropped at scope close |
| `async def f() -> AsyncIterator[T]` | Async generator | Resumes after `yield` at scope close |
| `def f() -> Iterator[T]` | Sync generator | Resumes after `yield`, wrapped in a thread |

The async-generator pattern is the most common: put teardown after the `yield`.

```python
async def make_http_client():
    async with httpx.AsyncClient() as client:
        yield client


# client.aclose() is called when the LOOP scope closes
```

A plain `async def` factory returns its value and never runs teardown; use it for types
with no cleanup.

### `register_class`

```python no-exec - not executed: fragment, names bound by an earlier fence
registry.register_class(MyService, Scope.LOOP)
```

Registers a class the engine instantiates, detecting lifecycle methods in this order:

| Priority | Kind | Detection | Teardown |
|---|---|---|---|
| 1 | `AsyncContextManager` | has `__aenter__` and `__aexit__` | `await obj.__aexit__(None, None, None)` |
| 2 | `AsyncCloseable` | has `aclose` | `await obj.aclose()` |
| 3 | `SyncCloseable` | has `close` | `obj.close()`, wrapped in a thread |
| 4 | Plain | none of the above | None |

```python no-exec - not executed: fragment, names bound by an earlier fence
# Kind 1: AsyncContextManager
class RedisClient:
    async def __aenter__(self) -> "RedisClient":
        await self._connect()
        return self

    async def __aexit__(self, *exc) -> None:
        await self._disconnect()


registry.register_class(RedisClient, Scope.LOOP)

# Kind 2: AsyncCloseable (e.g. asyncpg Pool has aclose)
registry.register_class(MyAsyncResource, Scope.LOOP)


# Kind 4: Plain (no teardown)
class ReadOnlyConfig:
    def __init__(self) -> None:
        self.value = os.environ["MY_VAR"]


registry.register_class(ReadOnlyConfig, Scope.PROCESS)
```

Teardown runs in LIFO order within each scope: providers registered later are torn down
first.

## Declaring dependencies in an actor

Actors declare DI dependencies as keyword parameters. The worker resolves them from the
registry at dispatch time.

```python no-exec - not executed: fragment, names bound by an earlier fence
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
providers. Every other annotated parameter is resolved from the registry. A missing
provider raises `MissingProvider` at `validate()` time, not at runtime.

`Annotated[T, Scope.X]` asserts the expected scope. When it matches the registered
default it is redundant and emits a `LifecycleDetectionWarning`; use it only when you
deliberately want a narrower scope than the default.

## Thread safety for sync actors

DI resolution happens in the event loop before a sync function is dispatched to a
thread. The resolved keyword arguments are then passed through:

| Scope | Safe in a sync actor? | Notes |
|---|---|---|
| `PROCESS` | Depends on the object | Shared between the event loop and the thread |
| `LOOP` | Not safe | `asyncpg.Connection` and `redis.asyncio.Redis` are not thread-safe |
| `TRANSIENT` | Safe if the object is thread-safe | Fresh per invocation |

The worker logs a warning during startup validation when a sync actor declares a
LOOP-scoped dependency. For thread-safe database access, register a thread-safe sync
driver (for example a `psycopg` connection pool) through a `Scope.PROCESS` generator
factory whose teardown closes it at shutdown, or create a fresh per-invocation
connection at `Scope.TRANSIENT`. An `asyncpg` pool or connection is event-loop-bound
whatever scope it is registered at, so it cannot be used from the actor thread.

## Validation

`registry.validate(actors=[...])` runs five checks before sealing:

1. **Missing providers:** every DI parameter type on every actor must have a provider.
   Raises `MissingProvider`.
2. **Scope violations:** a provider may not depend on a narrower scope. Raises
   `ScopeViolation`.
3. **Dependency cycles:** the provider graph must be acyclic. Raises `DependencyCycle`.
4. **Factory kind:** factories must be callable and have a detectable kind.
5. **Seal:** after validation, further registrations raise `RuntimeError`.

All of these fail at startup, before any job is dispatched.

### Who calls `validate()`?

When you pass `di_registry=` to `worker_main`, the worker calls `validate()` after
auto-registering `WorkerSettings`, `Clock`, and `asyncpg.Pool`. Do not call it
yourself on that path: pre-validating would fail because the worker-injected providers
are not registered yet.

You call `validate()` directly only when the registry is not going to a worker, such as
a standalone test that resolves providers without one. It is idempotent, so a second
call (including the worker's) is a no-op. Tests usually reach for
[`di_test_harness`](testing.md#the-di-test-harness) instead: it validates only the
caller-registered providers and any supplied `actors=` without mutating or sealing the
registry, then opens the worker's scope chain so providers resolve and tear down like
production. Because it never mutates the caller's registry, it does not auto-register
`Clock`, `WorkerSettings`, or `asyncpg.Pool`; tests for actors that inject those must
register test providers explicitly.

## Wiring a registry through the CLI, environment, or workgroup

Passing `di_registry=` to `worker_main` is the in-process path: `worker_main` does not
read `TASKQ_DI_REGISTRY`, so pass the object itself. A deployed `taskq worker` names
its registry with `--di-registry` (or `TASKQ_DI_REGISTRY`). The ref uses the same
`module:attr` syntax as `--actors` and may resolve to either an unsealed
`ProviderRegistry` instance or a synchronous zero-arg factory returning one:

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

The factory must be a plain `def` taking no arguments, because resolution runs during
synchronous startup where an `async def` or generator factory cannot be awaited or
iterated (those lifecycles belong on `register_factory`, which runs inside the scope).
Leave the registry unsealed: the worker registers `WorkerSettings`, `Clock`, the asyncpg
pool, and, when configured, Redis and the rate-limit registry, before validating the
merged graph.

`TASKQ_DI_REGISTRY` is resolved through the ordinary `.env` cascade (see
[configuration.md](configuration.md#how-settings-resolve)). An empty value reads as
unset; the flag is stricter, so `--di-registry "$SMTP_REGISTRY"` with an empty shell
variable is refused rather than silently dropped. Set `taskq.di:NO_DI_REGISTRY` when
you mean "no application providers":

```shell
# Explicit opt-out: the actors declare no DI dependencies, and an ambient
# TASKQ_DI_REGISTRY must not apply. Inside a workgroup the same opt-out is the
# worker's own di_registry key, which the supervisor forwards as this flag.
taskq worker --actors myapp.actors:registry --di-registry taskq.di:NO_DI_REGISTRY
```

A factory can also return the sentinel conditionally, for example when the resources
its providers need are not configured. The distinction matters where values are
inherited: an unset ref falls through to the next tier, while `NO_DI_REGISTRY` is a
deliberate "none" that defeats every tier it outranks (`--di-registry` outranks both
value sources; between the process environment and the `.env` cascade the usual
precedence applies, flipped by `DOTENV_OVERRIDE=true`; a workgroup worker's own key
outranks `[defaults]`).

A bad ref (unimportable module, wrong target type, already-sealed registry) exits 1
before any credential provider or OTel exporter is touched. A ref that resolves must
also satisfy the worker's scope rules and graph validation, or boot exits 1:

- **Pre-pool scope guards** (fail before worker pools open): `Clock` must be
  `Scope.PROCESS`; on multi-slot workers (`max_concurrency > 1`), `asyncpg.Connection`
  must be `Scope.LOOP` or a teardown-bearing `Scope.TRANSIENT` provider (an
  async-generator factory or closeable class that releases each connection on scope
  close); and a custom `RateLimitRegistry` must be a `Scope.LOOP` value provider.
- **Post-pool graph and scope validation** (runs after pools open, tearing them down
  cleanly on refusal): `MissingProvider`, `ScopeViolation`, and `DependencyCycle`
  across all providers and actors, `redis.asyncio.Redis` at `Scope.LOOP` when served
  actors declare Redis-backed rate limits, and `ErrorReporter` at `Scope.PROCESS`,
  `Scope.THREAD`, or `Scope.LOOP`. When no registry was configured and
  `MissingProvider` fires, the CLI adds a `--di-registry` / `TASKQ_DI_REGISTRY` hint.

### Workgroups and `taskq dev`

A workgroup TOML takes `di_registry` per worker or under `[defaults]` (precedence:
worker key, then `[defaults]`, then the child's ambient `TASKQ_DI_REGISTRY`). The
supervisor syntax-checks the key and each child resolves it in its own interpreter.
Every child validates the whole shared actor mapping, so a `NO_DI_REGISTRY` opt-out is
valid only when no actor in that mapping needs application providers. `taskq workgroup
validate CONFIG` resolves every effective ref and runs the child's graph check without
sealing or mutating it. `taskq dev --di-registry` is syntax-checked in the watcher and
forwarded to every spawned and restarted child. See
[workgroups.md](workgroups.md#di-registry-for-the-workers) and the
[CLI reference](cli.md#workgroups).

## See also

- [Actors](actors.md): `@actor` decorator, `JobContext`, handler signatures
- [Workers](workers.md): `open_worker_deps`, scope bootstrap order
- [Rate limiting](rate-limiting.md): the rate-limit registry wired through DI
- [API reference: DI](../api-reference/di.md): `ProviderRegistry`, `Scope`
