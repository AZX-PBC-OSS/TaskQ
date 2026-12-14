# Managed Identities & Bring-Your-Own Connections

TaskQ ships DSN-first: the worker, client, admin UI, and migration helpers
all accept a `TASKQ_PG_DSN` / `TASKQ_REDIS_URL` and construct `asyncpg`
pools and `redis.asyncio` clients internally. That model breaks down when
your deployment authenticates with **rotating credentials**: managed
identities (Azure Entra ID, AWS IAM), dynamic secret managers (HashiCorp
Vault), or short-lived OAuth tokens, all of which issue credentials that
expire, so a DSN baked at process start goes stale mid-run.

This guide documents the **connection hook points** TaskQ exposes so you
can either:

1. hand TaskQ a **pre-constructed** pool / connection / Redis client that
   you own and close yourself, or
2. hand TaskQ a **zero-arg async factory** that TaskQ invokes at the
   right point in its lifecycle to build that resource, letting you fetch
   a fresh credential at construction time.

If you run the stock `taskq` console script (including under the
workgroup supervisor), you do **not** need a custom entrypoint to reach
any of this: point `TASKQ_PG_CREDENTIAL_PROVIDER` /
`TASKQ_REDIS_CREDENTIAL_PROVIDER` at your provider and TaskQ builds every
factory for you; see [From the CLI](#from-the-cli-no-custom-entrypoint).
Both are ordinary TaskQ settings, so they can equally live in a `.env`
file alongside `TASKQ_PG_DSN`; the matching CLI flag, when given, wins.

For rotating-credential deployments, TaskQ provides a vendor-neutral
**credential provider** abstraction (`taskq.auth`) with provider-specific
implementations available as extras:

| Extra | Module | Providers |
| --- | --- | --- |
| `taskq-py[aad]` | `taskq.aad` | Microsoft Entra ID (Azure AD): PG + Redis |
| `taskq-py[aws]` | `taskq.aws` | AWS IAM RDS: PG |
| `taskq-py[vault]` | `taskq.vault` | HashiCorp Vault database secrets engine: PG + Redis |
| _(none needed)_ | `taskq.auth` | Base interfaces + factory builders: implement your own provider |

---

## Why hook points (not just "pass a DSN")

| Problem with DSN-only | What hooks give you |
| --- | --- |
| Token expires → **new** connections fail auth. Established sessions survive token expiry; it is pool growth / reconnects that get rejected. | Factory is called when TaskQ builds the pool; you fetch a fresh token then. |
| A password passed as a fixed string is reused for every connection the pool opens later. | The factory builders pass `password=` as an **async callable**, which asyncpg awaits once per physical connection - pool growth and idle-recycle replacements each authenticate with a freshly fetched credential. |
| Azure Redis requires a `CredentialProvider` returning `(username, token)` per reconnect. | Pass a `CredentialProvider`: `redis_credential_provider` on `worker_main`, [`redis_provider=`](#redis-credentials-on-the-client) on `TaskQ`. The factory it collapses into re-fetches the credential on every reconnect. |
| You already run an app-wide pool (FastAPI lifespan) and want to share it. | Pass the pool directly; TaskQ will **not** close a caller-owned resource. |
| Migrations / `TaskQ.watch_reclaims()` open their own `asyncpg.connect(dsn)`. | `apply_pending_locked` accepts `conn`, `conn_factory`, or `pg_provider` (with opt-in `close_pg_provider=True`), and the client accepts `listen_conn` / `pg_conn_factory` so LISTEN/migrate work with rotating credentials or caller-owned connections. |

### Ownership rule (read this carefully)

> **Pre-constructed** objects (`pool=`, `redis_client=`, `notify_conn=`,
> …) are **caller-owned**. TaskQ never closes them. You close them in your
> own lifespan/finally.
>
> **Factory-produced** objects are **TaskQ-owned**. TaskQ closes them on
> teardown through the lifecycle owner that built them.
>
> **A credential provider** has owner-specific teardown: workers close
> providers declared on their factories, while clients and startup migrations
> require an explicit ownership opt-in.

Provider teardown is the one place where the lifecycle owners differ:

| Lifecycle owner | Who closes the credential provider |
| --- | --- |
| Worker: `worker_main`, `worker_main_async`, `open_worker_deps` | **The worker, on the covered teardown paths.** Every provider declared on a `WorkerConnections` factory closes exactly once, after every pool, connection and Redis client built through it, on normal exit or a startup failure in the bootstrap guards or `open_worker_deps`. |
| Client: `TaskQ(pg_provider=…, redis_provider=…)` | **You, by default.** The client releases a provider only when you opt in with `close_pg_provider=True` / `close_redis_provider=True`, and never infers ownership from an opaque `pool_factory`. See [Credential-provider ownership](jobs-clients.md#credential-provider-ownership). |
| Startup migration: `apply_pending_locked(dsn, pg_provider=…)` | **You, by default.** The call releases a provider only when you pass `close_pg_provider=True`, closing the connection first and the provider last in LIFO order (up to two sequential close bounds, `2 * CLOSE_TIMEOUT_SECS`, 10 s by default). Connection-source and direct-TLS rejections never close it, and an opted-in provider is single-use: the call releases it on every exit after ownership transfers. |

Because the worker's ownership is implicit, a provider wired into
`WorkerConnections` belongs to that single worker run. Do not share the
instance with a sibling `TaskQ` client, and do not reuse it across two worker
runs; [Provider teardown: one provider, one worker run](#provider-teardown-one-provider-one-worker-run)
states the exact rule and the safe embedded shape.

Three consequences:

* A **caller-owned `notify_conn`** that drops leaves TaskQ nothing to
  rebuild through: the NOTIFY listener disables itself (logged as
  `notify-listener-disabled`) and the worker falls back to poll-based
  dispatch instead of crashing.
* A **caller-owned `leader_conn`** with no `leader_conn_factory` **and**
  no `pg_dsn_direct` is a **startup `ValueError`** when
  `TASKQ_LEADER_ENABLED=true`: a dropped leader connection could never be
  rebuilt, so TaskQ fails fast instead of silently never recovering
  leadership. A leader-disabled replica opens no leader connection and does
  not need this rebuild path.
* **TaskQ-owned** dedicated connections (DSN- or factory-built
  `notify_conn` / `leader_conn`) get TCP keepalive applied automatically.

---

## Hook point inventory

| Site | Pre-constructed | Factory | Notes |
| --- | --- | --- | --- |
| Worker: dispatcher pool | `WorkerConnections.dispatcher_pool` | `dispatcher_pool_factory` | `pg_dsn_direct` role |
| Worker: heartbeat pool | `WorkerConnections.heartbeat_pool` | `heartbeat_pool_factory` | `command_timeout=2s` is your responsibility when overriding |
| Worker: worker pool | `WorkerConnections.worker_pool` | `worker_pool_factory` | `pg_dsn_pooled` role |
| Worker: per-slot transaction pool | n/a (deliberately no `WorkerConnections` slot) | n/a (worker-internal) | Opened when a LOOP-scope `asyncpg.Connection` is registered and `max_concurrency > 1`; built by TaskQ on the direct DSN, or provider-backed with the one `PgCredentialProvider` declared across the three Postgres pool-role factories (`dispatcher`, `heartbeat`, `worker`; `build_worker_connections()` wires all five roles uniformly), or an explicit `pg_credential_provider` on `worker_main` / `worker_main_async` (which wins) |
| Worker: notify conn | `WorkerConnections.notify_conn` | `notify_conn_factory` | LISTEN is issued by TaskQ; a dropped conn is rebuilt through the same factory |
| Worker: leader conn | `WorkerConnections.leader_conn` | `leader_conn_factory` | Advisory-lock conn |
| Worker: Redis | `WorkerConnections.redis_client` | `redis_client_factory` | Populates the worker's `redis.asyncio.Redis` DI binding (backing Redis rate limiters and actor injection) without creating a second URL-only client; factory-backed clients refresh the DI binding automatically on credential rotation |
| Client: main pool | `TaskQ(pool=...)` (caller-owned) | `TaskQ(pool_factory=...)` or `TaskQ(dsn=..., pg_provider=...)` | TaskQ-owned; rotated on its `ReloadSchedule` (`reload_interval=` or the granted lease), on demand with `await tq.reload_credentials()` |
| Client: Redis | `TaskQ(redis_client=...)` (caller-owned) | `TaskQ(redis_factory=...)` or `TaskQ(redis_url=..., redis_provider=...)` | TaskQ-owned; rotated on `reload_interval=` or with `await tq.reload_credentials()`. `TaskQ(enable_redis=False)` opts a client out of Redis entirely, even when its settings carry `redis_url`. |
| Client: `watch_reclaims` LISTEN conn | `TaskQ(listen_conn=...)` | `TaskQ(pg_conn_factory=...)` | Replaces the DSN-only LISTEN transport; `stream()` polls through the main pool and needs neither |
| Migrate: locked apply | `apply_pending_locked(conn=...)` | `apply_pending_locked(conn_factory=...)`, or `apply_pending_locked(dsn, pg_provider=..., close_pg_provider=True)` | `list_applied` / `apply_pending` take an open conn only; no factory. The provider door builds the connection through `make_dedicated_conn_factory`, passes the checked connection on, and closes the connection before the provider |
| Admin UI | `create_router(pg_pool=..., redis_client=...)` ✓ existing | n/a | Or `taskq ui serve --pg-credential-provider` / `--redis-credential-provider`. Beside a `TaskQ` client, `pg_pool=` is the host-owned admin primary pool: `TaskQ.reload_credentials()` rotates the client's pool and Redis handle, while that pool and a host `stream_pool` stay host-rotated (assign `app.state.taskq_pg_pool` / `app.state.taskq_stream_pool`). |
| CLI: `taskq worker` | n/a | `--pg-credential-provider` / `--redis-credential-provider` (env: `TASKQ_PG_CREDENTIAL_PROVIDER` / `TASKQ_REDIS_CREDENTIAL_PROVIDER`) | Builds **every** worker role: all four pools (dispatcher, heartbeat, worker, and the conditional per-slot transaction pool), `notify_conn`, `leader_conn`, Redis |
| CLI: `taskq workgroup start` | n/a | per-worker `pg_credential_provider` / `redis_credential_provider` in the workgroup TOML, else the same env vars; `[supervisor].health_pg_credential_provider` for the supervisor's own health-check pool | Children are `taskq worker` subprocesses and inherit the environment; the TOML fields are forwarded as the child's flags |
| CLI: `taskq migrate up` / `status` / `disable-hypertables` | n/a | `--pg-credential-provider` (env: `TASKQ_PG_CREDENTIAL_PROVIDER`) | One-shot connection through the provider |
| CLI: `taskq queues` / `actor-config` / `queue migrate` / `insights` / `job show` / `events` / `cancel-where --dry-run` | n/a | `--pg-credential-provider` (env: `TASKQ_PG_CREDENTIAL_PROVIDER`) | One-shot connection through the provider, closed before the provider at command exit |
| CLI: `taskq dlq` / `taskq job cancel` / `retry` / `cancel-where` (live) | n/a | `--pg-credential-provider` (env: `TASKQ_PG_CREDENTIAL_PROVIDER`) | Short-lived `TaskQ` client whose pool is built through the provider |
| CLI: `taskq flows` / `taskq wf cache` | n/a | `--pg-credential-provider` (env: `TASKQ_PG_CREDENTIAL_PROVIDER`) | Short-lived pool or dedicated connection built through the provider, closed before it at command exit |
| CLI: `taskq doctor` | n/a | `--pg-credential-provider` (env: `TASKQ_PG_CREDENTIAL_PROVIDER`) | One-shot direct-role connection through the provider, with the report's statement and connect budgets |

---

## The credential provider abstraction

`taskq.auth` provides two async Protocols and reusable factory builders.
Any provider implementing the Protocols gets all the factory builders for
free: no third-party dependencies required.

### Protocols

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq.auth import PgCredential, PgCredentialProvider, RedisCredential, RedisCredentialProvider


# Postgres: return a password (token) and optionally a fresh username
class PgCredentialProvider(Protocol):
    async def get_pg_credential(self) -> PgCredential: ...


# Redis: return (username, password)
class RedisCredentialProvider(Protocol):
    async def get_redis_credential(self) -> RedisCredential: ...
```

`PgCredential` carries a `password` (always required) and an optional
`username`: token providers may preserve the DSN user, while Entra UAMI uses
`static_username=True` when it supplies a stable principal with a rotating
token. `override_dsn_username` (default `True`) says whether that username
replaces the DSN's user or only fills a DSN that names none - see
[Postgres role precedence](#postgres-role-precedence). Dynamic username
providers (Vault) leave `static_username=False`, pinning each issued pair
until the pool rebuilds; the issued username always overrides the DSN's
user.
`enrich_pg_dsn` handles either case.

Both `PgCredential.password` and `RedisCredential.password` must be a
**non-empty string**: an empty, `None`, or non-`str` password - typically a
malformed provider response - raises `ValueError` at construction, and the
error never echoes the rejected value. Opaque non-empty strings, whitespace
included, are secrets and are accepted verbatim. On the factory path a
malformed password therefore fails closed before any driver call: the
Postgres builders reject it before `asyncpg` is called, and the Redis
builder validates one credential before it constructs the client, so a
provider that cannot issue a well-formed one costs no connection attempt.

### Factory builders

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq import make_pg_pool_factory, make_dedicated_conn_factory, make_redis_client_factory
# (also importable from taskq.auth)

# Any PgCredentialProvider → PoolFactory / ConnFactory
pool_factory = make_pg_pool_factory(dsn, provider, max_size=8, command_timeout=5.0)
conn_factory = make_dedicated_conn_factory(dsn, provider)

# Any RedisCredentialProvider → RedisFactory
redis_factory = make_redis_client_factory(url, provider)
```

The factories are zero-arg async callables matching the `PoolFactory` /
`ConnFactory` / `RedisFactory` type aliases in `taskq.connections`. Each
invocation fetches a fresh credential and calls `asyncpg.create_pool` /
`asyncpg.connect` / `redis.from_url`. Redis reconnects re-fetch
automatically via the redis-py `CredentialProvider` adapter, bounded by
`acquisition_timeout` (default `DEFAULT_CREDENTIAL_ACQUISITION_TIMEOUT_SECS`,
30 s) so a stalled custom provider cannot hang reconnects indefinitely.
`redis.from_url` is lazy, so `make_redis_client_factory` validates one
credential of its own before returning the client; a provider that refuses
to issue a well-formed one fails the build instead of reaching the server.
The connection still fetches its own credential, so a reconnect always
authenticates with a fresh lease.

**Preserving session state across pool releases (`init=` + `reset=`)**:
`make_pg_pool_factory` forwards `reset=` verbatim to `asyncpg.create_pool`
(omitted when `None` so asyncpg runs its default `Connection.reset()`).
Because asyncpg's default reset issues `RESET ALL`, session GUCs configured
in `init=` — such as a custom `search_path` — are cleared when a connection
returns to the pool. Pass `reset=` to combine asyncpg's standard cleanup
(`conn.get_reset_query()`) with restoring your baseline `search_path` in a
single round trip:

```python no-exec — not executed: fragment, names bound by an earlier fence
async def init_conn(conn):
    await conn.execute("SET search_path TO app, public")


async def reset_conn(conn):
    await conn.execute(f"{conn.get_reset_query()}\nSET search_path TO app, public")


pool_factory = make_pg_pool_factory(
    dsn,
    provider,
    init=init_conn,
    reset=reset_conn,
)
```

TaskQ's role-aware worker/client builders pass the raised statement-cacheable
cap and install the direct dispatcher's `force_custom_plan` protection. The
standalone `make_pg_pool_factory` deliberately retains asyncpg's 15 KiB cap by
default because it has no role or pooler-topology argument. If a standalone
factory is used for a dispatcher, do not raise that cap without installing the
same plan protection; `build_worker_connections` is the role-aware alternative.

> **Resilience defaults are shared automatically by `make_redis_client_factory`.**
> Both TaskQ's built-in `TASKQ_REDIS_URL` client construction and
> `make_redis_client_factory` apply the same shared resilience defaults:
> `health_check_interval=30`, TCP `socket_keepalive=True` (omitted on
> `unix://` URLs), 5 s `socket_timeout` and `socket_connect_timeout` (pinned to
> redis-py 8.x's asyncio defaults — the bounds the fail-closed wall stands on),
> and a fresh per-call 1-attempt exponential-backoff `Retry` (0.02 s base, 0.1 s
> cap — the retry buys the reconnect, never the outage) with
> `retry_on_error=[ConnectionError, TimeoutError]`. `make_redis_client_factory`
> also accepts `protocol=` (`2`, `3`, or `None`) and forwards any explicit
> `**client_kwargs` overrides cleanly across reloads.
>
> Only **custom hand-built** Redis clients — caller-owned `redis_client=`
> instances, or a `redis_factory=` / `redis_client_factory=` callable that is
> not `make_redis_client_factory` — bypass these defaults and must set them
> manually:
>
> ```python no-exec — not executed: fragment, names bound by an earlier fence
> import redis.asyncio as redis_async
> from redis.asyncio.retry import Retry
> from redis.backoff import ExponentialBackoff
> from redis.exceptions import ConnectionError, TimeoutError
>
> client = redis_async.from_url(
>     url,
>     decode_responses=False,
>     health_check_interval=30,
>     socket_keepalive=True,  # omit for unix:// URLs
>     socket_timeout=5,
>     socket_connect_timeout=5,
>     retry=Retry(ExponentialBackoff(cap=0.1, base=0.02), retries=1),
>     retry_on_error=[ConnectionError, TimeoutError],
> )
> ```
>
> Without them, idle-connection reaps (such as Azure's ~10-minute timeout)
> surface as raw `ConnectionError`s into `JobHandle.progress_stream` /
> `TaskQ.stream` pubsub consumers, and as `rate-limit-redis-transient-retry` /
> `progress-publish-failure` warning noise on the worker.

**How the credential reaches asyncpg**: the PG factories pass it as
`password=` (always) and `user=` (when the [role precedence](#postgres-role-precedence)
resolver must pin the effective role) **keyword arguments**.
Keyword arguments take precedence over both DSN
userinfo and DSN query parameters in asyncpg's resolver, so a stale
credential baked into the DSN can never shadow the fresh one, and the
token never appears in the DSN string.

`enrich_pg_dsn(dsn, credential)` (also exported from `taskq` top-level)
is the string-helper variant for callers that need a self-contained DSN:
the credential is written into the DSN **userinfo** (percent-encoded),
replacing any existing userinfo password, and replacing the user only
when the credential's username wins that same precedence rule - a username
that only fills a user-less DSN leaves an existing userinfo or `?user=`
principal intact. Never put the
credential in the query string instead: asyncpg applies userinfo *before*
query parameters, so a `password=` query param is silently ignored
whenever the DSN already carries userinfo (`enrich_pg_dsn` drops stale
`password=` values and any `user=` query value shadowed by userinfo).

**sslmode**: both the factories and `enrich_pg_dsn` add
`sslmode=require` **only when the DSN has no explicit sslmode**; an
explicit `verify-ca` / `verify-full` is preserved (never downgraded) and
is recommended where your server presents a verifiable certificate.
`require` encrypts the connection but does **not** verify the server
certificate.

**A verifying sslmode needs an explicit `sslrootcert`.** If you set
`verify-ca` / `verify-full`, add a CA bundle to the DSN as well, e.g.
`&sslrootcert=/etc/ssl/certs/ca-certificates.crt`, or set `PGSSLROOTCERT`
in the environment. Neither asyncpg nor libpq falls back to the system
trust store here: libpq
[documents](https://www.postgresql.org/docs/current/libpq-ssl.html) that
"one or more root certificates must be placed in the file
`~/.postgresql/root.crt` in the user's home directory", and asyncpg
[states](https://magicstack.github.io/asyncpg/current/api/index.html) that
"default system root CA certificates won't be loaded when specifying a
particular sslmode, following the same behavior in libpq". In a container
whose home directory is empty, a verifying DSN with no `sslrootcert`
therefore fails while asyncpg is *parsing connection arguments*,
any TCP connection is attempted, with:

```
asyncpg.exceptions._base.ClientConfigurationError: root certificate file "/home/<user>/.postgresql/root.crt" does not exist or cannot be accessed
```

which does not resemble a certificate-verification failure and is easy to
misdiagnose. TaskQ deliberately does not inject a CA path for you: choosing
a trust root is a security decision, and the correct bundle is
environment-specific (a private CA needs its own PEM).

## From the CLI (no custom entrypoint)

`taskq worker`, `taskq workgroup start`, `taskq ui serve`, `taskq doctor`, and
the Postgres-backed command groups (`taskq migrate`, `queues`, `actor-config`,
`queue migrate`, `insights`, `dlq`, `job`, `flows`, and `wf cache`) resolve a
credential provider from a `module:attr` reference (the same syntax `--actors` uses):

```bash
export TASKQ_PG_CREDENTIAL_PROVIDER=myapp.auth:make_provider
export TASKQ_REDIS_CREDENTIAL_PROVIDER=myapp.auth:make_provider   # optional
taskq worker --actors myapp.actors:registry
```

```python
# myapp/auth.py
from azure.identity.aio import DefaultAzureCredential
from taskq.aad import EntraIdProvider


def make_provider() -> EntraIdProvider:
    return EntraIdProvider(DefaultAzureCredential(), redis_username="<mi-object-id>")
```

The reference may point at any of:

* a **provider instance**: `myapp.auth:PROVIDER`
* a **synchronous zero-arg factory** returning one: `myapp.auth:make_provider`
  (TaskQ resolves providers during synchronous startup, before an event loop
  may exist, so an `async def` factory is refused — return the provider from a
  plain `def`)
* the **provider class**, when its constructor takes no required
  arguments: `myapp.auth:MyProvider`

Equivalent CLI flags exist for one-off runs:
`--pg-credential-provider` / `--redis-credential-provider`.

**What the worker builds.** Every Postgres role: the dispatcher,
heartbeat and worker pools, the `notify_conn` LISTEN connection and the
`leader_conn` advisory-lock connection), plus the Redis client is built
through your provider, sized and timed out exactly as the DSN path sizes
them (`TASKQ_DISPATCHER_POOL_SIZE`, `TASKQ_HEARTBEAT_COMMAND_TIMEOUT`,
`TASKQ_POOL_MAX_INACTIVE_LIFETIME`, `dispatcher_command_timeout` on the
dedicated connections). Because *every* role is factory-backed, SIGHUP and
`TASKQ_RELOAD_INTERVAL` rotate all of them: a role left on the DSN
fallback would be silently un-rotatable, since `reload_credentials`
skips roles that have no factory.

The DSN is still read: it supplies host, port, database and (for
username-stable providers) the user. The credential itself is passed to
asyncpg as keyword arguments and never appears in the DSN string.

**Workgroups.** The supervisor spawns `taskq worker` subprocesses and
does not scrub the environment, so exporting the env vars before
`taskq workgroup start` configures every child. A workgroup that mixes
provider-backed and provider-less workers sets `pg_credential_provider` /
`redis_credential_provider` per `[[workers]]` entry (or once in `[defaults]`)
instead; each is forwarded to that child as its own CLI flag. The
supervisor's own health-check pool authenticates through
`[supervisor].health_pg_credential_provider`, which defaults to the same
`TASKQ_PG_CREDENTIAL_PROVIDER`.

Send SIGHUP to the supervisor (`pkill -HUP -f 'taskq workgroup start'`):
its handler rotates the supervisor's health pool and forwards the signal to
every living child, so one signal rotates the whole workgroup. On platforms
without SIGHUP, `TASKQ_RELOAD_INTERVAL` rotates both.

**Failures are fatal, never silent.** A reference that does not import,
names a missing attribute, resolves to something without an async
`get_pg_credential()` / `get_redis_credential()` (a synchronous method is
refused at resolution rather than failing later as a `TypeError` on the
first `await`), is an `async def` factory or a factory that returns an
awaitable, resolves to `None` (a factory with a missing `return`), or names
a Redis provider with no `TASKQ_REDIS_URL` set, exits non-zero at startup.
There is no fallback to the DSN password: a worker that quietly
authenticated with a static credential would look healthy until the first
reconnect after deploy.

**Selecting static credentials deliberately.** A deployment can split its
authentication - say Postgres on a managed identity and Redis on a static
URL - by naming the sentinel for the service that should stay static:

```shell
taskq worker --actors myapp.actors:registry \
  --pg-credential-provider myapp.auth:make_provider \
  --redis-credential-provider taskq.auth:USE_STATIC_CREDENTIALS
```

`taskq.auth:USE_STATIC_CREDENTIALS` may also be the value of
`TASKQ_PG_CREDENTIAL_PROVIDER` / `TASKQ_REDIS_CREDENTIAL_PROVIDER`, be
returned by a provider factory, or be bound to a module attribute of your own
(`from taskq.auth import USE_STATIC_CREDENTIALS` then `PROVIDER =
USE_STATIC_CREDENTIALS`, referenced as `myapp.auth:PROVIDER`) so one settings
file can name your modules rather than TaskQ's. Every form is compared by
identity, so only that exact sentinel object selects the static path: a second
instance of its type, or an object whose `==` claims equality with it, never
selects static auth. Objects that do not implement the required provider
protocol are rejected; a valid provider is still used as one even when it
compares equal to the sentinel. The deliberate fallback is logged once
as `credential-provider-static-fallback` carrying the `service`
(`postgresql` or `redis`) and the `ref` - never a DSN, URL, or token. A
static Redis selection works with `TASKQ_REDIS_URL` unset, preserving the
no-Redis path; a real Redis provider without a URL is still fatal. When the
selected Postgres provider ref is the literal
`taskq.auth:USE_STATIC_CREDENTIALS` - through `TASKQ_PG_CREDENTIAL_PROVIDER`
or an overriding `--pg-credential-provider` flag - no Postgres connection
rotates, so `TASKQ_POOL_MIN_SIZE` may pin a maintained floor. That exemption is
limited to the unambiguous literal: settings still reject a nonzero floor with
a factory ref, even when that factory would return the sentinel.

**Other commands.**

```bash
# admin UI: pool and (with --migrate) the migration connection
taskq ui serve --pg-credential-provider myapp.auth:make_provider

# migrations: the one-shot connection
taskq migrate up --pg-credential-provider myapp.auth:make_provider
```

`taskq ui serve` rotates its admin pool the way the worker does: a token
credential re-authenticates per physical connection through the
`password=` callable described below, and a username-bearing pair (Vault)
is rebuilt on SIGHUP and on the same `TASKQ_RELOAD_INTERVAL` /
lease-derived cadence (see
[Token refresh for long-lived pools](#token-refresh-for-long-lived-pools)).
Every admin route resolves the live pool per request, so a rotation never
serves from a closed pool. A host that wires its own `pg_pool=` render pool
beside a `TaskQ` client (see
[FastAPI integration](fastapi.md#a-dedicated-admin-render-pool-beside-the-client))
owns that pool's rotation: the client's `reload_credentials()` moves the
client's pool and Redis handle only, and the host swaps its pool through
`app.state.taskq_pg_pool`. The migration connection (`--migrate`) is
one-shot and takes no schedule.

**Embedding.** The builder behind the worker option is public: use it
when you have a custom entrypoint and want the same full wiring:

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq.auth import ReloadSchedule, build_worker_connections

connections = build_worker_connections(
    settings,
    pg_provider=provider,
    redis_provider=provider,
    reload_schedule=ReloadSchedule(configured=3600.0, cap_by_lease=True),
)
worker_main(settings, actor_registry=ACTORS, connections=connections)
```

The per-slot transaction pool (opened when a LOOP-scope `asyncpg.Connection` is registered and
`max_concurrency > 1`) derives its implicit provider and schedule from the three Postgres
pool-role factories (`dispatcher`, `heartbeat`, `worker`; `build_worker_connections()` wires all
five Postgres roles uniformly): exactly one `PgCredentialProvider` declared across those pool
roles is what it authenticates with, and the one `ReloadSchedule` they share is what it is
rebuilt on. So the provider is named **once**, and all six Postgres factories keep one schedule
identity, letting the worker adopt the caller's cadence and any `cap_by_lease=True` ceiling
directly. A provider scoped strictly to `notify_conn_factory` or `leader_conn_factory` leaves
the per-slot pool on the direct DSN. Pass `pg_credential_provider=` to `worker_main` /
`worker_main_async` to override what `connections` declares; a fleet whose pools are built some
other way (or whose pool-role factories declare *disagreeing* providers) falls back to the direct
DSN and is warned about at boot when the per-slot path activates. See
[Worker: `WorkerConnections`](#worker-workerconnections).

---

### Token refresh for long-lived pools

**Token refresh is automatic - no external rotation schedule is
required.** The factory builders pass the token to asyncpg as a
`password=` **async callable** (never baked into the DSN string), and
asyncpg invokes and awaits it once per *physical* connection: the
connections opened at pool creation, those opened later by pool growth,
and the replacements opened after `max_inactive_connection_lifetime`
recycles an idle connection. Every new connection therefore
authenticates with a freshly fetched credential.

This matters because Postgres authenticates at connect time only. A
credential resolved once and reused as a fixed string keeps working on
already-open sessions while **new** connections fail auth - so a pool
built that way is healthy at deploy and then, roughly one token lifetime
later, degrades as idle connections are recycled. TaskQ's credential
refresh exists so no pool is built that way.

Two things per-connection refresh cannot do, for which the
**credential hot-reload** below is still the answer:

* **A username-bearing pair.** asyncpg resolves `user=` once per pool
  and accepts a callable only for `password=`, and a dynamic username is
  only valid with the password issued alongside it. Providers that issue
  a fresh username alongside each password (HashiCorp Vault dynamic
  database credentials) therefore pin one pair per pool: every physical
  connection authenticates with that pair's password, and the pair is
  replaced by the pool rebuild. The rebuild has to land before the issuer
  revokes the pair, and it does so by default: **the cadence is derived
  from the granted lease** when no interval is configured (below).
* **Forcing a full pool rebuild** - e.g. to drop sessions opened under a
  revoked credential, or after a DSN/endpoint change.

**The rebuild cadence: `ReloadSchedule`.** Every pool and dedicated
connection built by `make_pg_pool_factory` / `make_dedicated_conn_factory`
records the credential it is issued on a `taskq.auth.ReloadSchedule`, and
every consumer that rebuilds pools: the worker, `taskq ui serve`,
`TaskQ`: reads its interval from that schedule. The credential is recorded
only once the pool or connection exists, under that factory's own identity:
a build that fails on the provider, the connection, or a dedicated
connection's setup hook leaves the lease of the resource still serving in
place, and a schedule shared by several factories tracks each one
separately.

* An explicit interval (`TASKQ_RELOAD_INTERVAL`, or
  `TaskQ(reload_interval=...)`) wins by default. A programmatically supplied
  `ReloadSchedule(cap_by_lease=True)` instead treats its own `configured`
  interval as a **ceiling**. See
  [Capping the configured interval by the active lease](#capping-the-configured-interval-by-the-active-lease).
* Unset, and the provider reports a lease (`PgCredential.lease_duration`
  , `VaultDynamicDbProvider` reports the TTL Vault granted): **half the
  shortest lease seen so far** (`taskq.auth.LEASE_RELOAD_FRACTION`), so a
  rebuild that fails at `T + TTL/2` still has a full half-life of retries
  before the pair is revoked. Logged at pool build as
  `pg-lease-reload-derived` (and by the worker as
  `reload-interval-derived-from-lease`). Shortest, not latest: Vault caps a
  lease at the issuing token's remaining TTL, so a lease can come back
  shorter than the last.
* Unset, and the provider reports no lease: no timer. A dynamic
  username+password lease-pair pool built this way warns once at build (`pg-lease-pair-pinned-without-reload`,
  naming `TASKQ_RELOAD_INTERVAL`) because reconnects will fail
  authentication once the lease expires; SIGHUP / `deps.request_reload()`
  / `tq.reload_credentials()` still rotate it. Token providers never warn
  and never need a timer for ordinary per-connection refresh.

#### Capping the configured interval by the active lease

A single interval has to serve every lease a deployment is granted, and a
lease can be shorter than the cadence an operator picked: Vault caps a
lease at the issuing token's remaining TTL, so the same role can hand out
an hour one minute and two minutes the next. `ReloadSchedule(configured=...,
cap_by_lease=True)` makes the configured interval a **maximum** rather than
an override:

* The cadence is the shorter of `configured` and half the shortest lease the
  pinned pairs **currently in service** hold, so a lease granted below the
  configured interval tightens the rebuild and the pair is still replaced
  before it is revoked.
* When a later build is granted a longer lease, that factory's entry is
  replaced and the cadence relaxes back up to `min(configured, lease/2)` -
  up to `configured` once the lease is long enough.
* A factory that switches to a token credential (static username, rotating
  token) holds no lease any more and stops capping the cadence.

That is the cadence the schedule itself settles on. A consumer-level
interval that conflicts with a factory-declared capped schedule —
`reload_interval=` on `TaskQ` or `TASKQ_RELOAD_INTERVAL` on the worker —
wins instead: the declared schedule is wrapped, its
ceiling stops applying, and the consumer warns at construction or arm time
(`pg-lease-cap-overridden`) naming the discarded ceiling and the cadence in
force rather than silently rebuilding on an interval the lease may not
outlive. (`taskq ui serve` uses the default legacy
`ReloadSchedule(configured=settings.reload_interval)`.)

It is opt-in because it reads leases by what each factory currently holds
rather than by the shortest lease ever seen; the default schedule keeps the
historical minimum so existing deployments see exactly the cadence they did
before. Each tighten is logged as `pg-lease-reload-derived` with
`configured_interval`, `cap_by_lease: true`, the `lease_duration` it was
derived from and a `reason` distinguishing a lease-derived interval below the
ceiling from a schedule that has no interval configured. A lease-derived
interval at or above the ceiling logs nothing, exactly as before.

```python no-exec — not executed: fragment, `dsn` and `provider` are the deployment's own
from taskq import ReloadSchedule, make_pg_pool_factory

schedule = ReloadSchedule(configured=3600.0, cap_by_lease=True)
pool_factory = make_pg_pool_factory(dsn, provider, reload_schedule=schedule)
```

`ReloadSchedule` is importable from the top-level package as well as from
`taskq.auth`, and can be passed to either Postgres factory builder's
`reload_schedule=` so the consumer and the factories can share one instance.

Under `cap_by_lease=True`, a replacement a consumer refuses after the factory
built it - a pool or connection below the required PostgreSQL version, a rebuilt
notify connection whose `LISTEN` fails - is closed without being published, and
its active per-resource lease recording is rolled back so it does not stand in
for the resource still serving (`TaskQ.open()` and every
`TaskQ.reload_credentials()` apply the same rule; once a replacement is
published, the drain of the pool it replaced can no longer take its lease back).
In default legacy mode (`cap_by_lease=False`), rollback leaves the historical
shortest lease in place.
The worker reads the schedules its factories declare as one cadence: several
declarations use the tightest configured interval any of them carries, and an
unconfigured declaration never erases another's cadence. If any declaration is
capped, the composite still follows their active leases, so leases recorded per
factory keep bounding the rebuild of all of them, unless a conflicting
`TASKQ_RELOAD_INTERVAL` is set, which wins over every declaration and warns for
each capped one it wraps.

A factory's entry stands for the resource it built, which is what a rebuild
replaces. A consumer that keeps several resources open from one factory at
once - the maintenance leader's election, monitor and cron connections - names
each with `taskq.auth.with_lease_slot(factory, label)`, so all three leases
count toward the cadence instead of only the one built last, and a refused
rebuild rolls back that resource alone.

A consumer that closes one of those resources without building a replacement
releases its entry with `taskq.auth.release_active_lease(factory, label)`:
once the connection is gone it is no longer in service, and a lease it left
behind would hold the whole worker on a dead connection's short cadence. The
maintenance leader does this when it demotes (closing its monitor and cron
connections, which are only reopened if it is elected again) and when it
abandons a won election it cannot finish. Worker and admin-UI final teardown
each releases every factory-backed resource it opened, including the worker's
conditional slot pool, so a schedule shared with another in-process consumer
never retains a closed resource's cadence.

A lease change while the worker's reload timer is already parked - a notify
health reconnect, a leader connection open, or a lease release - wakes the
coordinator via `ReloadSchedule.on_change()` without triggering a reload: a
shorter interval pulls the parked deadline in, releasing every active lease
disarms the timer, and an already-armed deadline is never postponed (a
recovered longer cadence applies after the next reload).

All four triggers run the same `reload_credentials` path:

| Trigger | How | When to use |
| --- | --- | --- |
| `TASKQ_RELOAD_INTERVAL` (seconds; unset = derived from the lease) | `TASKQ_RELOAD_INTERVAL=720 taskq worker --actors …` | Periodic reload with no external signal: the only option on Windows (no SIGHUP) and the hands-off option everywhere else. Set it to override the lease-derived cadence, or to force periodic rebuilds for a token provider (e.g. ~720 s for AWS IAM's 15-minute tokens). |
| SIGHUP | `pkill -HUP -f 'taskq worker'` (also `taskq ui serve`) | Unix on-demand rotation (cron, k8s CronJob, config-change hooks). |
| `deps.request_reload()` | programmatic, from an embedder holding `WorkerDeps` | In-process trigger (e.g. your own secrets-watch callback). Equivalent to SIGHUP. |
| `reload_credentials(deps, ...)` | direct async call | Lower-level (e.g. tests); returns `(reloaded, failed)`. |

A reload only rotates **factory-backed** resources. On the console
script that means the provider must be configured
(`TASKQ_PG_CREDENTIAL_PROVIDER`, see [From the CLI](#from-the-cli-no-custom-entrypoint));
on a pure DSN worker a reload reconnects `notify_conn` / `leader_conn`
with the same static DSN credential and rotates nothing else. Confirm
with the `credentials-reloaded` log line; its `resources` list names
what actually rotated.

SIGHUP delivery patterns (the console script is `taskq` (there is no
`taskq-worker` process name):

```bash
# cron / k8s CronJob / operator script
pkill -HUP -f 'taskq worker'

# systemd unit
ExecReload=/bin/kill -HUP $MAINPID

# container where `taskq worker` is PID 1 (exec-form entrypoint)
kill -HUP 1
```

What a reload does:

* Every **factory-backed** pool, dedicated connection, and Redis client
  is rebuilt by re-invoking its factory (each factory call fetches a
  fresh credential). Each factory call is bounded by
  `TASKQ_RELOAD_FACTORY_TIMEOUT` (default 30 s) so a hung token endpoint
  cannot wedge the reload.
* The swap is atomic: the old pool stops serving new acquisitions
  immediately, so new work starts on the new pool. DI-injected
  `db: asyncpg.Pool` actors and `redis.asyncio.Redis` consumers (both
  Redis-backed rate limiters and DI-injected actors) also resolve the new
  instances (the LOOP-scope cache is refreshed after a successful
  worker-pool or Redis client reload unless overridden by a user-registered
  DI provider), and progress flushing follows the swap on its next tick.
* The old pool is closed in the background with a **bounded drain**
  (`drain_timeout`, default 5 s): in-flight actors holding the old pool
  get that long to finish. On timeout the old pool is **terminated**;
  an actor that outlives the drain sees its next `acquire()` fail and
  the job retries, landing on the new pool.
* A provider-backed per-slot transaction pool rotates with the rest, keeping
  its boot-time size (`TASKQ_MAX_CONCURRENCY` is boot-only). In-flight jobs
  get the drain timeout to finish; past it the old pool is terminated;
  job's transaction rolls back, the row stays `running`, and lock-lease
  expiry reclaims and retries it: a loud, retryable infrastructure failure,
  never a false success. For the drain window the worker briefly holds
  `2 × (max_concurrency + 1)` slot-pool connections (old pool draining +
  new pool warm); budget for that peak when rotations can coincide across
  the fleet.
* A SIGHUP arriving **mid-reload** (success or failure) is honored with
  exactly one follow-up reload; N signals during one reload coalesce
  into one follow-up, not N. Reloads are skipped while shutdown is in
  progress.
* Job processing continues throughout: the dispatcher/consumer/
  heartbeat loops are not stopped for a reload.

Each resource reloads independently: if one factory call fails (e.g. a
transient credential-fetch error), that resource keeps its current
pool/connection and everything else still reloads. Check the
`credentials-reloaded` log line's `failed` field after a SIGHUP: a
non-empty list means a partial reload; trigger another reload to retry
the resources that didn't rotate.

`leader_conn` reload is indirect: closing it triggers the existing leader
watchdog's reopen-and-re-acquire path (the same path a real connection
drop takes), which also rebuilds the leader's other dedicated connections
(the monitor and cron loops' connections) through the same credential
source, so a single reload rotates every leader-owned connection, not
just `leader_conn` itself. This happens within one `heartbeat_interval`
tick, not instantly.

For AWS IAM RDS (15-minute tokens), rotate every ~12 minutes:

```bash
# hands-off (recommended)
export TASKQ_PG_CREDENTIAL_PROVIDER=myapp.auth:make_provider
TASKQ_RELOAD_INTERVAL=720 taskq worker --actors myapp.actors:registry

# or via cron / k8s CronJob
pkill -HUP -f 'taskq worker'
```

For Azure Redis, refresh is also automatic: `redis-py` calls the
`CredentialProvider` on every reconnect, so a single factory-built client
rotates tokens for free between reloads.

Caller-owned resources (passed as concrete `pool=` / `redis_client=` /
`notify_conn=`) are **not** swapped by a reload; the caller owns their
lifecycle. Only factory-backed resources are hot-reloaded.

`reload_credentials` can also be called programmatically (also
re-exported from `taskq.worker`):

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq.worker.deps import reload_credentials

await reload_credentials(deps, drain_timeout=10.0, factory_timeout=30.0)
```

---

## Provider extras

### Azure Entra ID (AAD): `taskq-py[aad]`

```bash
pip install 'taskq-py[aad]'
```

The extra includes `azure-identity` **and `aiohttp`** (required by the
`azure.identity.aio` async credentials).

```python no-exec — not executed: fragment, names bound by an earlier fence
from azure.identity.aio import DefaultAzureCredential
from taskq import (
    WorkerConnections,
    make_pg_pool_factory,
    make_dedicated_conn_factory,
    make_redis_client_factory,
)
from taskq.aad import EntraIdProvider

cred = DefaultAzureCredential()
provider = EntraIdProvider(cred, redis_username="<managed-identity-object-id>")

WorkerConnections(
    dispatcher_pool_factory=make_pg_pool_factory(
        settings.pg_dsn_direct,
        provider,
        max_size=settings.dispatcher_pool_size,
    ),
    heartbeat_pool_factory=make_pg_pool_factory(
        settings.pg_dsn_direct,
        provider,
        max_size=settings.heartbeat_pool_size,
        command_timeout=settings.heartbeat_command_timeout,
    ),
    worker_pool_factory=make_pg_pool_factory(
        settings.pg_dsn_pooled,
        provider,
        max_size=settings.worker_pool_size,
    ),
    notify_conn_factory=make_dedicated_conn_factory(settings.pg_dsn_direct, provider),
    leader_conn_factory=make_dedicated_conn_factory(settings.pg_dsn_direct, provider),
    redis_client_factory=make_redis_client_factory(settings.redis_url, provider),
)
```

`EntraIdProvider` implements **both** Protocols: pass one instance to PG
and Redis factories. For PG-only or Redis-only, use `EntraIdPgProvider` /
`EntraIdRedisProvider` individually. On a `TaskQ` client the same instance
feeds both stores - `redis_provider=` builds and rotates the Redis client for
you (see [Redis credentials on the client](#redis-credentials-on-the-client)).

The providers accept either an **async** credential
(`azure.identity.aio`, as above) or a **sync** `azure.identity`
credential: sync credentials perform blocking HTTP, so both their
`get_token` and, when TaskQ releases it through a provider or fetcher,
their `close()` / `aclose()` are offloaded to a thread and never stall
the event loop. Any enclosing close timeout bounds the `await`, not the
underlying synchronous worker-thread call: a wedged sync close cannot be
cancelled mid-flight, may outlive the timeout (logged with `offloaded=True`
on `provider-teardown-close-timeout`), and can delay default-executor or
process shutdown until it returns.
The credential you pass is **caller-owned** (close it in your lifespan,
or hand that teardown to the provider with `close_credential=True`).
Pass `credential=None` (the default) and the provider lazily creates
**one** `DefaultAzureCredential` and reuses it for its lifetime.

**User-assigned identity (`managed_identity_client_id=`)**: pass a
client ID with `credential=None` and the provider's lazily created
credential is built as
`DefaultAzureCredential(managed_identity_client_id=<client-id>)`. That
selects the user-assigned managed identity **within the managed-identity
stage** of `DefaultAzureCredential`'s normal credential chain; earlier
stages (such as `EnvironmentCredential` when `AZURE_CLIENT_ID` /
`AZURE_CLIENT_SECRET` / `AZURE_TENANT_ID` are set) still run first unless
excluded. Deployments that must enforce one specific principal should
construct an explicit credential (for example
`ManagedIdentityCredential(client_id=...)` or `DefaultAzureCredential`
with `exclude_*` options) and pass it via `credential=`. Combining
`managed_identity_client_id=` with an explicit `credential=` raises
`ValueError`, because the client ID configures the provider's own
credential only.

**Credential ownership (`close_credential=`)**: an explicit credential
stays yours to close unless you pass `close_credential=True`, which
transfers its teardown to the provider. `await provider.aclose()` (or
leaving `async with provider:`) then releases it exactly once, whether it
exposes `close` or `aclose`, sync or async, and repeated or concurrent
`aclose()` calls stay harmless. An owned explicit credential is never
reset: a token fetch after `aclose()` raises `RuntimeError` rather than
silently falling back to an ambient `DefaultAzureCredential`, which could
authenticate as a different principal. A credential the provider does not
own is never closed. `close_credential=True` with `credential=None` is
accepted and changes nothing: the default credential is provider-owned
already. A provider wired into `WorkerConnections` is closed by the worker
when the run ends or startup fails after ownership transfers, so an owned
credential is released once and can back exactly one worker run: never share
that provider with a sibling `TaskQ` client or a second worker run (see
[Provider teardown: one provider, one worker run](#provider-teardown-one-provider-one-worker-run)).

**Postgres username derivation (`xms_mirid`)**: Azure user-assigned
managed identity (UAMI) tokens carry the ARM resource ID in the JWT
`xms_mirid` claim (`.../userAssignedIdentities/<name>`). By default
(`derive_username=True` on `EntraIdPgProvider`, `derive_pg_username=True`
on `EntraIdProvider`), the provider extracts that identity name and
returns it as a **fallback** username
(`PgCredential(password=token, username=name, static_username=True,
override_dsn_username=False)`). Because `static_username=True` identifies
a stable principal paired with a rotating token, the resolved `user=` stays
fixed while `password=` refreshes on every physical connection without
triggering pinned-pair reload warnings. Pass `username=` / `pg_username=`
to set the Postgres principal explicitly (a configured principal
*overrides* both the DSN's user and derivation), or set `derive_username=False` /
`derive_pg_username=False` to always preserve the DSN's user.
System-assigned identities and non-UAMI tokens have no
`/userAssignedIdentities/<name>` claim and automatically fall back to the
DSN user.

#### Postgres role precedence

A deployment may authenticate with a managed-identity token while
connecting as a **distinct PostgreSQL role** - a group role that carries
the grants, a login role mapped to the identity, or a pooler-managed
user. The credential therefore declares whether its username *replaces*
the DSN's user or only *covers for* a DSN that names none, through
`PgCredential.override_dsn_username`:

| Credential | Effective `user=` |
|---|---|
| `username` set, `override_dsn_username=True` (the default: an explicit `username=` / `pg_username=`, a Vault dynamic pair) | the credential's username; the DSN's role is replaced |
| `username` set, `override_dsn_username=False` (a name derived from the token, e.g. the `xms_mirid` identity name) | the DSN's role when the DSN names one (userinfo or `?user=`), otherwise the derived name |
| `username` unset | the DSN's role |

The rule is applied by one resolver, so the three ways a credential reaches
a connection - `make_pg_pool_factory`, `make_dedicated_conn_factory`, and
`enrich_pg_dsn` - cannot disagree, and `build_worker_connections` applies
it per role (a split direct/pooled deployment can keep a role on the
direct DSN while the user-less pooled DSN gets the derived name).

```python no-exec — not executed: fragment, names bound by an earlier fence
# Authenticate with the managed identity's token, connect as the group role
# that holds the grants: the DSN's role wins.
dsn = "postgresql://app_role@taskq-pg.postgres.database.azure.com/taskq"
WorkerConnections(
    dispatcher_pool_factory=make_pg_pool_factory(dsn, EntraIdProvider(cred)),
)
```

When a derived name yields to the DSN's role, the factory or DSN enrichment
logs `pg-credential-dsn-username-preserved` at INFO with `role` (`pool`,
`dedicated_conn`, or `dsn`) and `credential_username` (the fallback
principal), never the token or the DSN. Nothing failed, so the line is a happy-path lifecycle
record (suppressed by `TASKQ_LOG_EVENTS_LEVEL=warning`).

Only a stable principal with a rotating token may *yield* the `user=` slot:
`override_dsn_username=False` requires `static_username=True`, because a
dynamic Vault lease issues a username and password that authenticate only
together, and discarding the issued username would connect as a role that
password cannot authenticate. A dynamic pair therefore always overrides.
Refresh-time identity drift stays fail-closed in every case: if a refreshed
credential names a different principal than the one the pool was built for -
including when the DSN's role, not that name, won the `user=` slot - the
connection attempt raises `RuntimeError` rather than using the refreshed
token under the role pinned at build time.

**Acquisition deadline (`timeout=`)**: every Entra helper and provider
(`fetch_pg_access_token`, `fetch_redis_credentials`, `EntraIdPgProvider`,
`EntraIdRedisProvider`, `EntraIdProvider`) accepts `timeout=` in seconds
(default `DEFAULT_CREDENTIAL_ACQUISITION_TIMEOUT_SECS`, 30 s) to bound
IMDS / Entra token fetches. Timed-out calls log `aad-token-fetch-timed-out`
and raise `TimeoutError`; one-shot fetchers still close any lazily created
default credential in `finally`.

**Scopes**: `https://ossrdbms-aad.database.windows.net/.default` (PG),
`https://redis.azure.com/.default` (Redis).

**Prerequisites**: enable Entra authentication on Azure DB for Postgres
and Azure Cache for Redis; grant the managed identity the appropriate
roles. The factories add `sslmode=require` when the DSN has no explicit
sslmode (see *sslmode* under Factory builders); Azure requires TLS.

### AWS IAM RDS: `taskq-py[aws]`

```bash
pip install 'taskq-py[aws]'
```

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq import WorkerConnections, make_pg_pool_factory, make_dedicated_conn_factory
from taskq.aws import RdsIamProvider

provider = RdsIamProvider(settings.pg_dsn_direct, region="us-east-1")

WorkerConnections(
    dispatcher_pool_factory=make_pg_pool_factory(
        settings.pg_dsn_direct,
        provider,
        max_size=settings.dispatcher_pool_size,
    ),
    # ... heartbeat, worker, notify, leader similarly
)
```

AWS IAM RDS auth tokens are valid for **15 minutes**.
`generate_db_auth_token` itself is local SigV4 signing, but resolving the
ambient AWS credential chain can block on STS/IMDS HTTPS refreshes, so
the provider offloads the boto call to a thread rather than stalling the
event loop, and builds its `boto3.client('rds')` once on first use (pass
`client=` to supply your own). Pass `region=None` (the default) to let
botocore fall back to the ambient client region. No reload schedule is
needed for token freshness: every physical connection the pool opens
signs a fresh token through the `password=` callable (see
[Token refresh for long-lived pools](#token-refresh-for-long-lived-pools)).

**Prerequisites**: enable IAM database authentication on the RDS instance;
create an IAM-mapped DB user (`GRANT rds_iam TO myuser`); grant
`rds-db:connect` to the IAM principal. The DSN's `user` must be the
IAM-mapped DB user.

### HashiCorp Vault: `taskq-py[vault]`

```bash
pip install 'taskq-py[vault]'
```

```python no-exec — not executed: fragment, names bound by an earlier fence
import hvac
from taskq import WorkerConnections, make_pg_pool_factory, make_redis_client_factory
from taskq.vault import (
    VaultDynamicDbProvider,
    VaultDynamicProvider,
    VaultDynamicRedisProvider,
)

# Set timeout= on hvac.Client as well so the underlying socket closes promptly
# if Vault stalls while running in asyncio.to_thread.
client = hvac.Client(url="https://vault.example", token="...", timeout=10)

# Postgres-only:
pg_provider = VaultDynamicDbProvider(client, role="taskq-readonly", timeout=15.0)

# Redis-only (Vault database secrets engine Redis ACL plugin):
redis_provider = VaultDynamicRedisProvider(client, role="taskq-redis", timeout=15.0)

# Combined Postgres + Redis (use redis_mount_point= when mounted separately):
provider = VaultDynamicProvider(
    client,
    pg_role="taskq-readonly",
    redis_role="taskq-redis",
    pg_mount_point="database",
    redis_mount_point=None,  # defaults to pg_mount_point
    timeout=15.0,
)

WorkerConnections(
    dispatcher_pool_factory=make_pg_pool_factory(
        settings.pg_dsn_direct,
        provider,
        max_size=settings.dispatcher_pool_size,
    ),
    redis_client_factory=make_redis_client_factory(settings.redis_url, provider),
    # ...
)
```

Vault's database secrets engine issues a **fresh username + password** on
each `generate_credentials` call, with a configurable lease TTL, for both
PostgreSQL and Redis (via Vault's Redis database secrets plugin). For
Postgres, unlike token providers, `PgCredential.username` is always set:
the DSN's user is overridden, and the pair is only valid together, so the
factory builders pin **one lease per pool / dedicated connection**:
`user=` is the lease's username and every physical connection authenticates
with that lease's password (a pool never burns a lease per connection).
Rotation is the pool rebuild, and it is scheduled for you: the provider
reports the TTL Vault granted as `PgCredential.lease_duration`, and with no
`TASKQ_RELOAD_INTERVAL` set the worker, `taskq ui serve` and `TaskQ` rebuild
each pool at half that TTL, before Vault revokes the previous user (see
[Token refresh for long-lived pools](#token-refresh-for-long-lived-pools)).
Set `TASKQ_RELOAD_INTERVAL` to choose the cadence yourself. For Redis,
`VaultDynamicRedisProvider` (and `VaultDynamicProvider`) returns
`RedisCredential(username=..., password=..., lease_duration=...)` and plugs
into `make_redis_client_factory`, where redis-py re-fetches credentials on
reconnect - and each client build issues one further lease to validate the
provider's response before a connection is attempted (see
[Factory builders](#factory-builders)). `VaultDynamicProvider` tracks
`last_pg_lease_duration` and `last_redis_lease_duration` independently.

Each issued lease is logged as `vault-lease-issued` with `service`, `role`,
`mount_point`, `username`, `lease_id`, `lease_duration`, and `renewable`
(never the password), and the derived Postgres cadence as
`pg-lease-reload-derived`, so the rebuild schedule can be checked against
the TTL Vault actually granted. A role whose secret carries no lease
(`lease_duration` 0) derives nothing and warns at build.
`hvac` is synchronous; the providers offload `generate_credentials` to a
thread via `asyncio.to_thread` bounded by `timeout=` (default
`DEFAULT_CREDENTIAL_ACQUISITION_TIMEOUT_SECS`, 30 s). Configure `timeout=`
on `hvac.Client(...)` too so the worker thread does not remain blocked on a
stalled HTTP socket after the async deadline fires.

**Prerequisites**: enable the database secrets engine; configure connections
and roles pointing at your Postgres and/or Redis instances. The DSN / Redis
URL must point at the servers Vault provisions credentials for.

---

## Other patterns (no extra needed)

These don't warrant a dedicated extra: implement a
`PgCredentialProvider` or pass a pre-constructed pool directly.

### GCP Cloud SQL IAM

Use the official `google-cloud-sql-connector`: it handles token refresh
and mTLS automatically, so you don't need a credential provider. Build a
pool factory on the connector's async API (`create_async_connector` +
`connect_async` with the `"asyncpg"` driver and `enable_iam_auth=True`),
and pass it to `asyncpg.create_pool` via the **`connect=` keyword**. All
of these calls are already async, so the factory awaits them directly,
with no `asyncio.to_thread` offload:

```python no-exec — not executed: requires external cloud credentials/services
from contextlib import asynccontextmanager

import asyncpg
from google.cloud.sql.connector import create_async_connector
from taskq import WorkerConnections


def make_cloudsql_pool_factory(connector, instance: str, user: str, db: str):
    """Zero-arg async pool factory backed by the Cloud SQL connector."""

    async def pg_pool_factory() -> asyncpg.Pool:
        async def getconn() -> asyncpg.Connection:
            return await connector.connect_async(
                instance,  # "project:region:instance"
                "asyncpg",  # driver: asyncpg, not pg8000
                user=user,  # IAM principal, e.g. "my-mi@project.iam"
                db=db,
                enable_iam_auth=True,
            )

        return await asyncpg.create_pool(connect=getconn)  # connect= keyword

    return pg_pool_factory


@asynccontextmanager
async def lifespan(app):
    connector = await create_async_connector()
    try:
        connections = WorkerConnections(
            dispatcher_pool_factory=make_cloudsql_pool_factory(
                connector, "project:region:instance", "my-mi@project.iam", "taskq"
            ),
            # ... heartbeat, worker, notify, leader similarly
        )
        # hand connections to worker_main / open_worker_deps
        yield
    finally:
        await connector.close_async()  # caller-owned: you close the connector
```

### mTLS / client certificates

Pass an `ssl.SSLContext` via a factory: no credential provider needed:

```python no-exec — not executed: fragment, names bound by an earlier fence
import ssl

from taskq import WorkerConnections

sslctx = ssl.create_default_context(ssl.Purpose.SERVER_AUTH)
sslctx.load_cert_chain("client.crt", "client.key")


async def pg_pool_factory() -> asyncpg.Pool:
    return await asyncpg.create_pool(
        dsn=settings.pg_dsn_direct,
        ssl=sslctx,
        init_size=1,
        min_size=0,
        max_size=4,
    )


WorkerConnections(dispatcher_pool_factory=pg_pool_factory)
```

### Secrets-manager password rotation (AWS Secrets Manager, Doppler, etc.)

Implement a `PgCredentialProvider` that fetches the current password from
your secrets manager on each call:

```python
from taskq.auth import PgCredential, PgCredentialProvider


class SecretsManagerProvider:
    def __init__(self, client, secret_id: str) -> None:
        self._client = client
        self._secret_id = secret_id

    async def get_pg_credential(self) -> PgCredential:
        import asyncio, json

        def _fetch() -> str:
            resp = self._client.get_secret_value(SecretId=self._secret_id)
            return json.loads(resp["SecretString"])["password"]

        password = await asyncio.to_thread(_fetch)
        return PgCredential(password=password)
```

### Custom OAuth / token endpoint

```python
from taskq.auth import PgCredential, PgCredentialProvider
import httpx


class OAuthTokenProvider:
    def __init__(self, token_url: str, client_id: str, client_secret: str) -> None: ...

    async def get_pg_credential(self) -> PgCredential:
        async with httpx.AsyncClient() as client:
            resp = await client.post(self._token_url, data={...})
            token = resp.json()["access_token"]
        return PgCredential(password=token)
```

---

## Worker: `WorkerConnections`

`open_worker_deps` and `worker_main` accept an optional
`connections: WorkerConnections` dataclass. Any field left `None` falls
back to the existing DSN construction, so the change is purely additive.

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq import WorkerConnections
from taskq.worker import worker_main

worker_main(
    settings,
    actor_registry=ACTORS,
    connections=WorkerConnections(
        dispatcher_pool_factory=my_factory,
        # fields left None → TaskQ builds them from DSNs as before.
    ),
)
```

Mixing a pre-constructed pool **and** a factory for the same role raises
`ValueError` at startup: pick one.

Passing `WorkerConnections.redis_client` or `redis_client_factory` automatically
populates the worker's `Scope.LOOP` `redis.asyncio.Redis` DI binding (backing
both Redis-backed rate limiters and actors that inject `redis.asyncio.Redis`)
without opening a second URL-only client—even when `TASKQ_REDIS_URL` is also
set—unless you pre-registered your own `redis.asyncio.Redis` provider on
`di_registry`. When a factory-backed Redis client rotates during credential
hot-reload, the worker refreshes that DI binding automatically so rate limiters
and subsequent actor invocations resolve the live client while `open_worker_deps`
remains the sole teardown owner (closing factory-built clients once and never
closing caller-owned clients).

The worker's per-slot transaction pool (opened when a LOOP-scope `asyncpg.Connection` is
registered and `max_concurrency > 1`) has **no** `WorkerConnections` slot, by design: it is
worker-internal infrastructure. It derives its implicit credentials from the three Postgres
pool-role factories (`dispatcher`, `heartbeat`, `worker`; `build_worker_connections()` wires all
five Postgres roles uniformly). When those pool-role factories declare exactly one
`PgCredentialProvider`, the slot pool authenticates with it - so a
`build_worker_connections(...)` result needs no second `pg_credential_provider=` argument - and
when they share one `ReloadSchedule`, the slot pool is rebuilt on that same cadence, keeping a
declared `cap_by_lease` ceiling. A provider scoped strictly to `notify_conn_factory` or
`leader_conn_factory` is not adopted by the slot pool, so it cannot silently change the database
identity of job-transaction connections. An explicit `pg_credential_provider` on `worker_main` /
`worker_main_async` always wins. Embedders whose pools are built some other way, or whose
pool-role factories declare *disagreeing* providers, get the direct DSN (the worker warns
`slot_pool_own_credentials` at boot, on the per-slot path only, when nothing could be adopted).
Note that once a hand-built provider-backed pool configuration derives a provider for the slot
pool, a nonzero `TASKQ_POOL_MIN_SIZE` refuses boot through `resolve_pool_min_size` (provider-backed
pools require `0` or `auto` so idle connections rotate cleanly). The `taskq worker` CLI passes the
resolved `--pg-credential-provider` / `TASKQ_PG_CREDENTIAL_PROVIDER` automatically.

### Provider teardown: one provider, one worker run

A worker takes teardown ownership of the credential providers its
`WorkerConnections` factories declare. `open_worker_deps` collects the provider
behind each factory (the five Postgres roles plus
`redis_client_factory`), deduplicates them by instance identity, and closes
each unique provider once, after every pool, connection and Redis client built
through it has closed. One instance serving both Postgres and Redis therefore
closes once; two distinct instances close separately even when they compare
equal. `worker_main` and `worker_main_async` reach the same code, so all three
entry points behave identically.

The close covers normal shutdown, failure or cancellation once
`open_worker_deps` attempts entry, and bootstrap-guard refusal:

* a normal shutdown after the consumers drained, drain mode included;
* a startup failure inside `open_worker_deps`: the preflight checks that refuse
  to start (a missing DSN, a caller-owned `leader_conn` with no rebuild path),
  and any pool or capability-probe failure while opening;
* a startup failure in the bootstrap guards that run before `open_worker_deps`
  assumes ownership.

For `open_worker_deps`, ownership applies as soon as
`async with open_worker_deps(...)` attempts entry, including preflight refusal;
constructing the context manager without entering it closes nothing. The public
worker entry points additionally close providers when their bootstrap guards
refuse startup. Failures in public-entry-point work before `_main` runs,
including cron discovery or logging setup, leave providers caller-owned.

A credential reload never closes a provider: it rebuilds pools and connections
through the same factories and provider instance, and the single close stays at
teardown.

An explicit `pg_credential_provider=` on `worker_main` / `worker_main_async` is
narrower, because the worker builds only the per-slot transaction pool through
it. The per-slot path activates with a LOOP-scope `asyncpg.Connection`
registered and `max_concurrency > 1`. Once the worker attempts that
provider-backed open, it closes the explicit provider too: after the pool on
success, or during startup unwinding when the open or capability probe fails.
When the instance is one the `connections` factories already declare, the
single close from that set covers it and no second close is registered. When
the per-slot path never activates, the worker attempts nothing through the
provider and it stays caller-owned.

For the Entra ID providers, closing has two different consequences for later
consumers:

* **`close_credential=True` with an explicit credential**: the first worker
  exit releases the credential, and a later token fetch from the same provider
  raises `RuntimeError` ("construct a new provider instead of fetching another
  token"). A sibling consumer that needs a token after the worker stopped gets
  exactly that error.
* **Otherwise**: the provider stays usable, because `aclose()` releases only
  what the provider owns. A lazily created `DefaultAzureCredential` it had is
  rebuilt cold on the next fetch, and an explicit credential you kept stays
  open. Either way the provider outlived the worker that closed it, which is
  the state a shared or reused provider ends up in.

Build one provider per consumer. Share the *credential* where you want one
authentication session, leave `close_credential=False` so no provider owns it,
and close that credential once in the process lifespan.

### Client and worker in one process

A process that serves a `TaskQ` client and also runs a worker holds two
independent lifecycles: the client's `close()` and the worker's teardown. Give
each its own provider instance, and let the worker close its own:

```python no-exec — not executed: fragment, `settings`, `ACTORS`, `dsn` and `redis_url` are the deployment's own
import asyncio
from contextlib import AsyncExitStack

from azure.identity.aio import DefaultAzureCredential
from taskq import TaskQ
from taskq.aad import EntraIdProvider
from taskq.auth import build_worker_connections
from taskq.worker import worker_main_async


async def main() -> int:
    async with AsyncExitStack() as stack:
        # The process owns the credential: both providers keep
        # close_credential=False, so neither takes the credential's teardown.
        credential = DefaultAzureCredential()
        stack.push_async_callback(credential.close)
        client_provider = EntraIdProvider(credential)
        stack.push_async_callback(client_provider.aclose)
        worker_provider = EntraIdProvider(credential)

        tq = TaskQ(
            settings=settings,
            dsn=dsn,
            pg_provider=client_provider,
            redis_url=redis_url,
            redis_provider=client_provider,
        )
        stack.push_async_callback(tq.close)  # also covers a failed open
        await tq.open()
        # The worker closes worker_provider, and only that instance, when it
        # returns, when bootstrap guards refuse startup, or when
        # open_worker_deps fails during or after entry (including preflight).
        # The stack then closes tq, client_provider, and the shared credential.
        return await worker_main_async(
            settings,
            actor_registry=ACTORS,
            connections=build_worker_connections(
                settings,
                pg_provider=worker_provider,
                redis_provider=worker_provider,
                pg_dsn=dsn,
                redis_url=redis_url,
            ),
        )


raise SystemExit(asyncio.run(main()))
```

### `worker_main_async`: when you must own the loop

`worker_main` drives its own `asyncio.Runner`. If your actors are closures
over dependencies you have to build first. An `asyncpg.Pool` is **loop-bound**,
so it must be created on the loop the worker will run on, so await
`worker_main_async` from your own coroutine instead. Same parameters (it adds
only the async-only `ready_event` readiness signal), same exit codes;
`worker_main` is the thin sync wrapper over it.

```python no-exec — not executed: fragment, names bound by an earlier fence
import asyncio, asyncpg
from taskq.worker import worker_main_async


async def main() -> int:
    pool = await asyncpg.create_pool(dsn)  # this loop
    registry = build_actors(pool)  # actors close over it
    try:
        return await worker_main_async(
            settings,
            actor_registry=registry,
            # Only the bounded pool close below remains before process exit.
            ignore_sigterm_on_exit=True,
        )
    finally:
        await pool.close()  # yours to close


raise SystemExit(asyncio.run(main()))
```

### `build_worker_connections` with an explicit DSN

`build_worker_connections(settings, pg_provider=…)` reads its endpoints from
`TASKQ_PG_DSN`. If your application already knows where TaskQ's tables live,
pass that in rather than restating it in a second config system:

```python no-exec — not executed: fragment, names bound by an earlier fence
connections = build_worker_connections(
    worker_settings,
    pg_provider=provider,
    pg_dsn=my_settings.taskq_pg_dsn,  # or pg_dsn_direct=/pg_dsn_pooled= for a pgbouncer split
    redis_url=my_settings.taskq_redis_url,
)
```

Only the **endpoint** is overridden: every pool size and timeout still comes
from `WorkerSettings`. That is the point: hand-building one
`make_pg_pool_factory` and passing it to all three pool roles silently gives
each role a full `max_size` pool (`5 x pool_max + 3` per replica) instead of
`dispatcher_pool_size` / `heartbeat_pool_size` / `worker_pool_size`.

The rotation cadence is overridable too. By default all five Postgres roles
share one legacy `ReloadSchedule(configured=settings.reload_interval)`. To run
the worker's rebuilds on the lease-capped cadence instead
([Capping the configured interval by the active
lease](#capping-the-configured-interval-by-the-active-lease)), pass
`reload_schedule=`:

```python no-exec — not executed: fragment, names bound by an earlier fence
connections = build_worker_connections(
    worker_settings,
    pg_provider=provider,
    reload_schedule=ReloadSchedule(configured=3600.0, cap_by_lease=True),
)
```

The schedule is adopted verbatim at build time (never re-derived from
`TASKQ_RELOAD_INTERVAL`), and the same instance is handed to all five
Postgres factories so the worker's rebuild coordinator reads one cadence
off them; at worker startup, a conflicting `TASKQ_RELOAD_INTERVAL` still
overrides every declared schedule and warns (see
[Capping the configured interval by the active
lease](#capping-the-configured-interval-by-the-active-lease)). Passing a
schedule without `pg_provider` is refused (`ValueError`): a Redis-only build
has no Postgres factory to record leases on.

You only need this when you have a custom entrypoint. Running the stock
console script, set `TASKQ_PG_CREDENTIAL_PROVIDER` instead
([From the CLI](#from-the-cli-no-custom-entrypoint)); with a custom
entrypoint, `taskq.auth.build_worker_connections(settings,
pg_provider=…, redis_provider=…)` builds the same complete set of
factories in one call.

### `PoolFactory` / `ConnFactory` / `RedisFactory` signatures

```python
type PoolFactory = Callable[[], Awaitable[asyncpg.Pool]]
type ConnFactory = Callable[[], Awaitable[asyncpg.Connection]]
type RedisFactory = Callable[[], Awaitable[redis.asyncio.Redis]]
```

All three are **zero-arg async callables**: closures that capture
whatever they need (DSN, sizing, credentials). Exported from `taskq`
top-level.

---

## Client: `TaskQ`

### Rotating credentials on the client

`TaskQ` takes a `pool_factory=`: the same
[`PoolFactory`](#poolfactory-connfactory-redisfactory-signatures) the worker
takes per role. TaskQ invokes it at `open()` and **owns** the result, and
`await tq.reload_credentials()` re-invokes it to swap the pool in place: the
backend behind `enqueue`/`get`/`list`/`cancel`, the `tq.actors` client and the
`stream()` poll all move to the new pool, and the old one is closed
with a bounded drain. Nothing needs to reach into the client's internals, and
no restart is required when a token expires.

A username-bearing pair is rotated **automatically**: the client runs the
same rebuild loop as the worker for the life of the client, at
`reload_interval=` when given and otherwise at half the lease TTL the
factory was granted (a token provider's pool has no lease and is never
rebuilt by itself). A rebuild that fails leaves the live pool serving and
is retried on the next tick; `reload_credentials()` remains the on-demand
path and is serialized with the scheduled one.

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq import TaskQ
from taskq.aad import EntraIdProvider

provider = EntraIdProvider()

# Sugar: dsn + provider. Exactly make_pg_pool_factory(dsn, provider,
# init_size=min_pool_size, max_size=max_pool_size) under the hood.
tq = TaskQ(dsn=dsn, pg_provider=provider, max_pool_size=5)
await tq.open()

# ...anywhere: a scheduled task, a signal handler, your issuer's callback.
await tq.reload_credentials()
```

Use `pool_factory=` directly when you need the factory's other hooks
(`init=`, `server_settings=`, `command_timeout=`):

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq import make_pg_pool_factory

tq = TaskQ(pool_factory=make_pg_pool_factory(dsn, provider, max_size=5, init=register_vector))
```

The sugar also takes the two rotation hooks its factory builder takes, so a
deployment that needs a capped cadence or its own pool lifecycle does not have
to hand-wire `make_pg_pool_factory`:

```python no-exec — not executed: fragment, `dsn`, `provider` and `settings` are the deployment's own
from taskq import ReloadSchedule, TaskQ
from taskq.connections import pool_lifecycle_kwargs

tq = TaskQ(
    dsn=dsn,
    pg_provider=provider,
    reload_schedule=ReloadSchedule(configured=3600.0, cap_by_lease=True),
    lifecycle_kwargs=lambda: pool_lifecycle_kwargs(settings),
)
```

* `reload_schedule=` is the schedule the sugar's factory records every issued
  credential on, shared **verbatim**: the client reads that exact instance for
  its cadence, so `cap_by_lease=True` keeps capping the interval downward from
  the active lease (see
  [Capping the configured interval by the active lease](#capping-the-configured-interval-by-the-active-lease)),
  and every rebuild's lease is what the client's timer reads from then on. It
  carries its own `configured` interval, so it is mutually exclusive with
  `reload_interval=`. An opaque `pool_factory=` declares its own schedule,
  which the client adopts only while `reload_interval=` is absent or equal to
  the declared `configured` (a conflicting interval wins and discards a
  declared ceiling, with a warning), so `reload_schedule=` is accepted only
  with `pg_provider=`.
* `lifecycle_kwargs=` is the factory's per-build lifecycle hook
  (`taskq.connections.pool_lifecycle_kwargs`), called once per pool so each
  replacement redraws the idle-lifetime jitter instead of reusing the one draw
  a hand-wired factory would freeze at construction. It is accepted only with
  `pg_provider=`: a hand-wired factory closed over its own lifecycle knobs.
* Every one of those arguments fails closed at construction, before any pool
  factory is built: a non-`ReloadSchedule`, a non-callable hook,
  `reload_schedule` together with `reload_interval`, either argument without
  `pg_provider`, and a `reload_interval` that is not a finite positive number.

An explicit `await tq.reload_credentials()` that installs a pool with a
different cadence - the granted lease tightened, recovered, appeared or went
away - re-arms the background rotation immediately, so the next scheduled
rebuild is due on the new interval rather than the one the timer read before
the replacement arrived. A rotation the timer itself started needs no
re-arming: the loop re-reads `ReloadSchedule.interval` on its next wait.
`tq.close()` still stops every scheduled rebuild and releases the closed pool's
active lease from a caller-supplied schedule, so it cannot keep capping other
clients that share that schedule.

`dsn=`, `pool=` and `pool_factory=` are mutually exclusive, and `pg_provider=`
requires `dsn=`. Ownership follows the rule above: a pool TaskQ built (from a
DSN or a factory) is closed by `tq.close()`; one you passed as `pool=` never
is, and `reload_credentials()` refuses to rotate it, because rotating means
closing.

`reload_credentials()` is not needed for ordinary token refresh:
`make_pg_pool_factory` passes `password=` to asyncpg as a callable, so every
*new physical connection* already authenticates with a freshly fetched
credential. Reload is how you drop sessions opened under a **revoked**
credential, and the way a **username-bearing pair** such as a Vault lease
rotates (asyncpg resolves `user=` once per pool, so the pool stays on the
pair it was built with), scheduled for you as described above.

### Redis credentials on the client

`TaskQ` takes the same Redis credential hooks the worker does, so a client on
a rotating-credential broker no longer needs a hand-built
`redis.asyncio.Redis` outside it. **`redis_provider=`** is the sugar: give it
the provider and the endpoint, and the client owns the client it builds and
swaps on every rotation.

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq import TaskQ

tq = TaskQ(
    dsn=dsn,
    pg_provider=provider,
    redis_url=settings.redis_url,
    redis_provider=provider,
)
await tq.open()

await tq.ping_redis()  # True: the client TaskQ built reaches the broker
await tq.reload_credentials()  # both stores move to a fresh credential
```

**`redis_factory=`** is the same door one level down - the
[`RedisFactory`](#poolfactory-connfactory-redisfactory-signatures) the worker
takes per role - for a factory that needs the builders' other hooks:

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq import TaskQ, make_redis_client_factory

tq = TaskQ(
    dsn=dsn,
    pg_provider=provider,
    redis_factory=make_redis_client_factory(settings.redis_url, provider, protocol=3),
)
```

Ownership follows the rule above. A client TaskQ built from `redis_factory=`
or `redis_provider=` is **TaskQ-owned**: `tq.close()` closes it, and
`reload_credentials()` builds a fresh one and drains the one it replaced. A
`redis_client=` you pass stays yours, exactly as before, and the provider
object itself stays caller-owned unless you delegate its teardown as described
below. For a Redis-only provider, that means `close_redis_provider=True`; a
shared PG/Redis instance is released when either role opts in. Otherwise you own
its teardown (for the Entra ID providers, `await provider.aclose()`).
`redis_configured` reports
`True` from construction for either hook, and `tq.redis_client` /
`tq.ping_redis()` always observe the live rotated handle. An already-open
`stream()` / `progress_stream()` subscription follows the rotation too: the
transport resolves the live handle before every read, so the retired
generation's drain is a transparent resubscribe onto the replacement - a
long-lived progress consumer never dies with a credential rotation.
`redis_factory=` suppresses the Redis endpoint and protocol a supplied
`settings=` object carries, the same way `redis_client=` does;
`redis_provider=` instead uses that URL and protocol as the endpoint and wire
version its factory authenticates to.

**Opening without the broker round trip (`lazy_redis_open=True`)**: by default
`open()` runs `initialize()` on the Redis client it owns; when that call dials
and fails, the open fails. When the application must start first, pass
`lazy_redis_open=True` alongside either hook: the handle is published
uninitialized and the first broker command initializes it. The factory itself
still runs at `open()`, so the credential preflight
(`provider.get_redis_credential()`) still happens once per build and an
unreachable credential issuer still fails the open; TaskQ defers only the
client's eager `initialize()`, not the factory or its preflight.
`reload_credentials()` keeps initializing every replacement before publication,
so a rotation never publishes a handle nobody has verified. A pooled redis-py
client's `initialize()` is already a no-op that connects on first command, so
the deferral changes broker connection timing only for a factory shape whose
`initialize()` dials, such as a single-connection client or a cluster.

Active **HTTP** progress streams follow the rotation as well. A standalone
`create_router(client=tq)` mount and the admin UI's nested `/jobs` progress
routes re-read the client's live Redis handle before every broker read, and
re-read its live PostgreSQL pool before every tree reconciliation read, so a
long-lived browser `EventSource` moves onto the replacement resources instead
of dying with the retired ones. A stream whose client is closed ends without
`event: done`, and its reconnect gets `503 postgres_unavailable` until the host
reopens a client that supports reopening. A client with delegated provider teardown
cannot reopen; mount its replacement with a new router. See
[What follows a credential rotation](progress.md#what-follows-a-credential-rotation).

Rotation covers both stores: with only `redis_factory=` / `redis_provider=`
set, `reload_interval=` arms the same background loop the PG sugar uses
(credential-backed brokers also re-fetch per reconnect, so an unarmed client
still works). A combined PG + Redis reload is all-or-nothing - a failed or
cancelled stage leaves the previous generation serving both stores, and the
replaced resources are drained concurrently before the next rebuild.

**Delegating provider teardown (`close_pg_provider` / `close_redis_provider`)**:
a provider built solely for one `TaskQ` does not need outer teardown
scaffolding. Opting in hands its release to `tq.close()`:

```python no-exec — not executed: fragment, `dsn` and `redis_url` are the deployment's own
provider = EntraIdProvider(close_credential=True)
tq = TaskQ(
    dsn=dsn,
    pg_provider=provider,
    redis_url=redis_url,
    redis_provider=provider if redis_url else None,
    close_pg_provider=True,
    close_redis_provider=redis_url is not None,
    schema=settings.schema_name,
)
```

`close()` releases every resource built through the providers **first** - the
current pool and Redis client as well as any generation a rotation retired -
and only then releases the providers, so no connection still in use loses its
credential. Distinct providers close concurrently, each bounded by the same
close timeout as the pool and Redis drains; a failing or hung teardown is
logged (`provider-teardown-close-error` / `provider-teardown-close-timeout`,
with `offloaded=True` when an offloaded sync release outlived the `await`
bound and may still delay executor or process shutdown) and never raised, so
one wedged provider cannot stop its sibling. Repeated and concurrent `close()`
calls release each provider once, and `tq.worst_case_close_timeout` reports
the modelled total those two phases add up to (see the
[FastAPI lifespan example](#fastapi-lifespan-example) for sizing a deadline
around it).

One instance serving both stores (`pg_provider is redis_provider`, as above) is
released exactly once, under any opt-in combination of the two flags.
Deduplication is by identity, not equality: two distinct providers that compare equal own two
credential sessions and are each released.

Two fail-closed rules come with the delegation:

- An opted-in client serves **one lifecycle**: `open()` after `close()` raises
  `RuntimeError` before invoking any factory, because the provider's credential
  was already released. Build a new provider and client instead. Default
  clients (both flags `False`) keep their existing reopen behaviour.
- A failed or cancelled `open()` - a settings error, a refused pool build, a
  server below the PostgreSQL floor, a refused Redis client, cancellation
  mid-open - drains everything it acquired and then releases the opted-in
  providers before the original exception (or cancellation) propagates.

Validation happens at construction: a non-`bool` flag is a `TypeError`, an
opt-in with no provider behind it is a `ValueError` (ownership is never
inferred from an opaque `pool_factory` / `redis_factory`), and
`close_redis_provider=True` beside `enable_redis=False` is refused. Teardown
prefers a callable `aclose()` and falls back to a callable `close()`, running
coroutine functions inline and offloading non-coroutine callables to a worker
thread; a provider with neither has nothing to release and is a clean no-op.

**Opting out (`enable_redis=False`)**: an embedder that shares one
`TaskQSettings`, or runs where `TASKQ_REDIS_URL` is exported for other
processes, can refuse Redis outright. The client then carries no broker at
all - `redis_configured` is `False` and `redis_client` is `None` - without
mutating the settings object you passed. Combining the opt-out with an
explicit `redis_url`, `redis_client`, `redis_factory`, `redis_provider` or
`redis_protocol` raises `ValueError`: passing both contradicts the decision.

```python no-exec — not executed: fragment, names bound by an earlier fence
# A shared settings object carrying a Redis URL, used by a Postgres-only client.
tq = TaskQ(settings=settings, enable_redis=False)
assert tq.redis_configured is False
assert settings.redis_url is not None  # the caller's settings are untouched
```

### LISTEN transport

`TaskQ` accepts `pool=` and `redis_client=` (caller-owned). Two additions
close the remaining DSN-only gaps for the LISTEN/NOTIFY transport in
`watch_reclaims()`:

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq import make_dedicated_conn_factory

tq = TaskQ(
    pool=app_state.pg_pool,  # caller-owned
    redis_client=app_state.redis,  # caller-owned
    # LISTEN transport for tq.watch_reclaims() without a DSN:
    pg_conn_factory=make_dedicated_conn_factory(settings.pg_dsn_direct, provider),  # OR
    listen_conn=app_state.listen_conn,  # pre-constructed, caller-owned
)
```

`tq.stream()` needs neither: on Postgres alone it re-reads the job row
through the main pool every `min(poll_timeout, 0.5)` seconds (nothing
announces a job's transitions over NOTIFY), so it works in pool-only mode
and holds no connection per stream. With `redis_client=` it subscribes to
the job's progress channel instead.

---

## `ensure_sslmode_require`

Every factory in `taskq.auth` applies this before connecting (including
`apply_pending_locked` when given `pg_provider=`). Call it yourself on the
DSN paths they do not cover: a raw `asyncpg.connect`, a static-DSN
migration connection, or a DSN handed to another library:

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq import ensure_sslmode_require

conn = await asyncpg.connect(ensure_sslmode_require(dsn), password=token)
```

It adds `sslmode=require` **only when no sslmode is set**. An explicit mode is
never overridden: `verify-ca` / `verify-full` are not downgraded (`require`
skips certificate verification, which would expose the very token you are
injecting), and `sslmode=disable` stays disabled, which is how a test container
or a Unix-socket deployment opts out.

Because an explicit `verify-ca` / `verify-full` is passed straight through to
asyncpg, it must carry its own `sslrootcert` (or `PGSSLROOTCERT`); see
**sslmode** under *Factory builders* above. This helper only ever fills in a
missing `sslmode`; it does not, and should not, supply a CA bundle.

---

## Migrate

```python no-exec - not executed: fragment, settings is the deployment's own; needs a live database and a real credential provider
from azure.identity.aio import DefaultAzureCredential
from taskq.aad import EntraIdPgProvider
from taskq.migrate import apply_pending_locked

provider = EntraIdPgProvider(DefaultAzureCredential(), close_credential=True)
await apply_pending_locked(
    dsn=str(settings.pg_dsn_direct),
    schema=settings.schema_name,
    pg_provider=provider,
    close_pg_provider=True,
)
```

`apply_pending_locked` accepts four mutually exclusive connection sources:
`conn` (a pre-constructed connection you own), `conn_factory` (a zero-arg
async factory TaskQ closes), `dsn`, or `dsn` with `pg_provider`. The
`conn_factory` and `dsn` forms replace each other, and `pg_provider` is refused
beside either `conn` or `conn_factory`.

`pg_provider` builds the migration connection through the same
`make_dedicated_conn_factory` the rest of TaskQ uses, so the provider supplies
the connection password and any effective username under the standard
role-precedence rules, and the credential fetch shares the `connect_timeout`
budget with the handshake. Direct TLS applies to both `dsn` forms, and a DSN
that cannot carry it is refused with `ValueError` before any credential is
fetched.

`close_pg_provider=True` hands the provider's teardown to the call: the
connection closes first and the provider last in LIFO order, each bounded by
the same close timeout (up to two sequential close bounds,
`2 * CLOSE_TIMEOUT_SECS`, 10 s by default), on every exit after ownership
transfers (success, failure, and cancellation alike). A failing or timed-out
provider close is logged (`provider-teardown-close-error` /
`provider-teardown-close-timeout`) and never masks the migration outcome.
Ownership is opt-in because the provider may back several connections or a
client, so the same instance stays open for a second `apply_pending_locked`
unless the first call opted in. Connection-source and direct-TLS rejections
never close it; later migration validation and runtime failures release it
once ownership has transferred.

From the CLI, `taskq migrate up --pg-credential-provider
myapp.auth:make_provider` (also `migrate status`, and `ui serve
--migrate`) builds that dedicated connection for you.

---

## FastAPI lifespan example

```python
import asyncio
from contextlib import asynccontextmanager
from azure.identity.aio import DefaultAzureCredential
from taskq import TaskQ
from taskq.aad import EntraIdProvider


@asynccontextmanager
async def lifespan(app):
    # close_credential=True hands this credential's teardown to the provider,
    # and close_pg_provider / close_redis_provider hand the provider's teardown
    # to the client, so the whole credential chain closes in one place.
    provider = EntraIdProvider(DefaultAzureCredential(), close_credential=True)
    redis_url = str(settings.redis_url) if settings.redis_url else None
    # Pool, Redis client and both providers are TaskQ-owned: pg_provider /
    # redis_provider build the resources, tq.close() drains them and then
    # releases the providers, and reload_credentials() swaps both.
    tq = TaskQ(
        dsn=str(settings.pg_dsn_direct),
        pg_provider=provider,
        redis_url=redis_url,  # None on a Postgres-only deployment
        redis_provider=provider if redis_url else None,
        close_pg_provider=True,
        close_redis_provider=redis_url is not None,
        schema=settings.schema_name,
    )
    await tq.open()
    try:
        app.state.tq = tq
        yield
    finally:
        # Provider teardown is close()'s second bounded phase, so this client's
        # modelled tail is 11s, not 5s: a 5s deadline would cancel the pool
        # maintenance drain or the provider release halfway through.
        async with asyncio.timeout(tq.worst_case_close_timeout + 5.0):
            await tq.close()
```

`tq.worst_case_close_timeout` is 11 s here (6 s for a client that keeps its
providers caller-owned), and it is a model rather than a hard guarantee, so
size the outer deadline above it with headroom instead of pinning a round
number. [Sizing a host lifespan around `close()`](jobs-clients.md#sizing-a-host-lifespan-around-close)
lists the waits outside the model. A failed or cancelled `open()` runs
`close()` before re-raising, so wrapping the whole lifespan in
`try: ... finally: await tq.close()` is also safe: the second close releases
nothing twice and joins any drain the cleanup left in flight. Either way the
client serves one lifecycle, and a later `open()` raises `RuntimeError`, so
build a new provider and client after that.

A Postgres-only application can pass `enable_redis=False` instead of leaving
`redis_url=` unset: the client then ignores a `TASKQ_REDIS_URL` that its shared
settings (or the environment) happen to carry, without mutating those settings.
No scheduled reload is required for token refresh - credential-backed clients
re-fetch on every physical connection - so `reload_interval=` is only worth
setting to drop sessions opened under a revoked token on a fixed cadence.

See `examples/fastapi_app/aad.py` for a runnable end-to-end scaffold.
