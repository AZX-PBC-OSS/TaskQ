# Managed identities and connection hooks

TaskQ is DSN-first: the worker, client, admin UI, and migrations accept
`TASKQ_PG_DSN` and `TASKQ_REDIS_URL` and build pools internally. That breaks
down when credentials expire: managed identities (Entra ID, AWS IAM), dynamic
secrets (Vault), and short-lived OAuth tokens all issue credentials that go
stale while a process runs.

TaskQ exposes two hooks for these deployments:

1. Hand it a pre-built pool, connection, or Redis client that you own.
2. Hand it a zero-argument async factory that TaskQ calls when it builds the
   resource, so you can fetch a fresh credential at that moment.

For the stock CLI, neither requires a custom entrypoint: point
`TASKQ_PG_CREDENTIAL_PROVIDER` and `TASKQ_REDIS_CREDENTIAL_PROVIDER` at your
provider.

## Provider extras

| Extra | Module | Providers |
|---|---|---|
| `taskq-py[aad]` | `taskq.aad` | Entra ID for Postgres and Redis |
| `taskq-py[aws]` | `taskq.aws` | AWS IAM for RDS Postgres |
| `taskq-py[vault]` | `taskq.vault` | Vault database secrets for Postgres and Redis |
| none | `taskq.auth` | base protocols and factory builders |

## Database roles for managed identities

A credential provider authenticates a process as a database login role; it does
not grant that role any privileges. We ship the least-privilege role baseline
and the `taskq roles` command group for the grants, and the two layers meet at
the role name: the login role your provider authenticates as, which is the DSN
user or the provider's `username`, must be the migration or runtime role you
pass to `taskq roles` for identity systems whose logins are stable.

Entra ID and AWS IAM map to stable database login roles. Vault's dynamic
database secrets do not: `VaultDynamicDbProvider` issues a fresh ephemeral
username for every lease, which does not exist when `taskq roles apply` runs
and is revoked when the lease expires. Do not pass a lease username as a
`--migration-role` or `--runtime-role`. Instead configure one stable `NOLOGIN`
baseline role per purpose in `taskq roles` (for example `taskq_runtime`), and
grant it to every lease user inside Vault's PostgreSQL `creation_statements`:

```sql
GRANT "taskq_runtime" TO "{{name}}" WITH INHERIT TRUE;
```

On PostgreSQL 16 and newer, Vault's PostgreSQL connection role needs `ADMIN
OPTION` on every stable role its `creation_statements` grant
(`taskq_runtime`, and the stable migration role such as `taskq_migrate` when
migration leases grant it) or superuser; `CREATEROLE` alone no longer confers
that right.

For migration credentials, prefer a stable migration identity. If migrations
must run under Vault leases, configure a stable `NOLOGIN` migration baseline
role in `taskq roles` (for example `taskq_migrate`) that already holds database
`CREATE` from the bootstrap and membership in the shared owner role `WITH
INHERIT TRUE, SET TRUE` from `taskq roles apply`. Grant that migration role to
every lease in the creation statements (`GRANT "taskq_migrate" TO "{{name}}"
WITH INHERIT TRUE, SET TRUE;`) and make the lease session assume it: either
`ALTER ROLE "{{name}}" SET role = 'taskq_migrate';` in the same
`creation_statements`, or `options=-c%20role%3Dtaskq_migrate` in the direct
migration DSN's query string. Both make the session start as the migration
role, which can run the initial migration's `CREATE SCHEMA IF NOT EXISTS`; a
`PGOPTIONS` environment variable does not reach TaskQ's asyncpg driver, so use
the DSN parameter rather than it. Re-run `taskq roles apply` after the
migration to normalize the objects the lease created: they are owned by the
stable migration role, not the ephemeral lease user, so apply's ownership
transfer to `taskq_owner` needs no membership in that lease user. Never grant
database `CREATE` to the shared owner role or make a migration lease assume
it: the shared owner has no grants beyond ownership, so a lease running as
`taskq_owner` cannot create the schema or objects in the database.

When several services run migrations under their own managed identities, give
each identity its own migration role and pass every one of them with the
repeatable `--migration-role` option. `taskq roles apply` makes each migration
role a member of one shared NOLOGIN owner role and configures default
privileges for the shared owner and every migration identity. Post-migration
apply transfers objects created by any identity to the shared owner, so later
migrations keep working. The administrative role that runs `taskq roles apply`
needs `ADMIN OPTION` on the shared owner role, membership in the shared owner
role and in every migration role `WITH INHERIT TRUE, SET TRUE` (the bootstrap
SQL grants these to a non-superuser `CREATEROLE` session automatically), and
the privileges to create the schema or transfer existing ownership. It also
needs `ADMIN OPTION` on a migration role when apply must revoke an existing
runtime role from that migration role; on PostgreSQL 16 and newer, revoking a
direct membership that another role granted additionally requires superuser
or inheritable membership in that grantor, and apply fails loudly naming the
blocking grantor when it cannot revoke. On managed cloud services, use the
platform administrator login or grant the deployment role those memberships
and admin options.

Stable managed identity logins usually already exist as database roles, so the
bootstrap SQL only creates the roles that are missing. The bootstrap session
must own the target database or hold `CREATE WITH GRANT OPTION` on it so it can
grant database `CREATE` to the migration roles. On PostgreSQL 16 and newer, a
non-superuser `CREATEROLE` session running the bootstrap additionally needs
`ADMIN OPTION` on each of those pre-existing roles, either directly or
through an inherited membership. Its preflight refuses, naming the database or the role,
before changing anything when either right is missing; run it as the platform
administrator in that case. `taskq roles apply` and `taskq roles verify` take
the same `--pg-credential-provider` and
`TASKQ_PG_CREDENTIAL_PROVIDER` wiring as the other Postgres-backed commands,
and both use the direct DSN. `taskq roles sql` renders the SQL without
connecting. See [Database roles](database-roles.md) for the privilege matrix,
default privileges, `search_path` guidance, and executable deployment examples.

## Ownership

- **Pre-built objects** passed as `pool=`, `redis_client=`, `notify_conn=`,
  and similar are caller-owned. TaskQ never closes them.
- **Factory-produced objects** are TaskQ-owned. TaskQ closes them through the
  lifecycle owner that built them.
- **Credential providers** have owner-specific teardown. Workers close
  providers declared on their factories. Clients and startup migrations
  release a provider only when you pass `close_pg_provider=True` or
  `close_redis_provider=True`.

A provider wired into `WorkerConnections` belongs to that one worker run. Do
not share it with a sibling `TaskQ` client or reuse it across worker runs.

A caller-owned `notify_conn` that drops leaves nothing to rebuild: the listener
disables itself (`notify-listener-disabled`) and dispatch falls back to
polling. A caller-owned `leader_conn` with no factory and no direct DSN is a
startup `ValueError` when `TASKQ_LEADER_ENABLED=true`, because a dropped leader
connection could never be rebuilt.

## Hook points

| Site | Pre-built | Factory |
|---|---|---|
| worker dispatcher pool | `WorkerConnections.dispatcher_pool` | `dispatcher_pool_factory` |
| worker heartbeat pool | `WorkerConnections.heartbeat_pool` | `heartbeat_pool_factory` |
| worker pool | `WorkerConnections.worker_pool` | `worker_pool_factory` |
| worker slot pool | none | built internally; adopts the provider declared on the three Postgres pool roles |
| worker notify connection | `WorkerConnections.notify_conn` | `notify_conn_factory` |
| worker leader connection | `WorkerConnections.leader_conn` | `leader_conn_factory` |
| worker Redis | `WorkerConnections.redis_client` | `redis_client_factory` |
| client main pool | `TaskQ(pool=...)` | `TaskQ(pool_factory=...)` or `TaskQ(dsn=..., pg_provider=...)` |
| client Redis | `TaskQ(redis_client=...)` | `TaskQ(redis_factory=...)` or `TaskQ(redis_url=..., redis_provider=...)` |
| client reclaim listener | `TaskQ(listen_conn=...)` | `TaskQ(pg_conn_factory=...)` |
| migrations | `apply_pending_locked(conn=...)` | `conn_factory=` or `dsn, pg_provider=..., close_pg_provider=True` |
| admin router | `create_router(pg_pool=..., redis_client=...)` | CLI provider flags |

## The provider protocols

```python no-exec - illustrative protocols, implement them in your own module
from typing import Protocol

from taskq.auth import PgCredential, RedisCredential


class PgCredentialProvider(Protocol):
    async def get_pg_credential(self) -> PgCredential: ...


class RedisCredentialProvider(Protocol):
    async def get_redis_credential(self) -> RedisCredential: ...
```

`PgCredential` carries a required `password` and an optional `username`.
Token providers can keep the DSN user. Entra user-assigned managed identity
sets `static_username=True` because the principal is stable while the token
rotates. Vault issues a username and password pair, so it leaves
`static_username=False`; the pair stays fixed until the pool rebuilds.

Passwords must be non-empty strings. A malformed response raises `ValueError`
without echoing the value, before any driver call.

## Factory builders

```python no-exec - illustrative builders, dsn and provider are deployment values
from taskq import (
    make_dedicated_conn_factory,
    make_pg_pool_factory,
    make_redis_client_factory,
)

pool_factory = make_pg_pool_factory(dsn, provider, max_size=8, command_timeout=5.0)
conn_factory = make_dedicated_conn_factory(dsn, provider)
redis_factory = make_redis_client_factory(url, provider)
```

Each factory call fetches a fresh credential and builds the resource. The
Postgres builders pass the password to asyncpg as an async callable, so every
new physical connection authenticates with a fresh credential, including pool
growth and idle-recycle replacements. The DSN still supplies host, port,
database, and, for stable-username providers, the user.

## Configure a provider from the CLI

```bash
export TASKQ_PG_CREDENTIAL_PROVIDER=myapp.auth:make_provider
export TASKQ_REDIS_CREDENTIAL_PROVIDER=myapp.auth:make_provider
taskq worker --actors myapp.actors:registry
```

```python no-exec - illustrative provider factory, requires the aad extra and a live tenant
from azure.identity.aio import DefaultAzureCredential
from taskq.aad import EntraIdProvider


def make_provider() -> EntraIdProvider:
    return EntraIdProvider(DefaultAzureCredential(), redis_username="<mi-object-id>")
```

The reference may name:

- a provider instance: `myapp.auth:PROVIDER`
- a synchronous zero-argument factory returning one: `myapp.auth:make_provider`
- a provider class whose constructor needs no arguments: `myapp.auth:MyProvider`

An `async def` factory is refused because providers resolve during synchronous
startup, before an event loop exists.

The same values work as flags: `--pg-credential-provider` and
`--redis-credential-provider`.

What the worker builds through the provider: dispatcher, heartbeat, and worker
pools, the notify and leader connections, the slot pool, and the Redis client.
All of them rotate on SIGHUP and `TASKQ_RELOAD_INTERVAL`. A role left on the
DSN fallback would be silently un-rotatable, because reload skips roles with no
factory.

Failures are fatal, never silent. A reference that does not import, names a
missing attribute, resolves to something without the async protocol method, is
an async factory, returns `None`, or names a Redis provider without
`TASKQ_REDIS_URL` exits non-zero at startup. There is no fallback to the DSN
password.

### Keep one service static

Use the sentinel for the service that should keep its DSN credential:

```bash
taskq worker --actors myapp.actors:registry \
  --pg-credential-provider myapp.auth:make_provider \
  --redis-credential-provider taskq.auth:USE_STATIC_CREDENTIALS
```

The sentinel can also be the environment value, a factory return value, or a
module attribute of your own. It is compared by identity, so only the exact
object selects static auth. The fallback is logged once as
`credential-provider-static-fallback`, naming the service and the reference but
never a DSN, URL, or token.

A literal `taskq.auth:USE_STATIC_CREDENTIALS` for Postgres also permits a
non-zero `TASKQ_POOL_MIN_SIZE`, because nothing needs to rotate. A factory
reference gets no such exemption.

### Workgroups

The supervisor spawns `taskq worker` subprocesses and inherits its
environment, so exported provider variables configure every child. To mix
provider-backed and static workers, set `pg_credential_provider` or
`redis_credential_provider` per `[[workers]]` entry, or in `[defaults]`.

The supervisor's own health pool uses
`[supervisor].health_pg_credential_provider`, which defaults to
`TASKQ_PG_CREDENTIAL_PROVIDER`. Send SIGHUP to the supervisor to rotate its
health pool and forward the signal to every child.

## Token refresh and reload

Token refresh is automatic for new physical connections. asyncpg calls the
password callable whenever it opens one, so pool growth and replacement
connections authenticate with a fresh credential without a pool rebuild.

Per-connection refresh cannot:

- drop sessions opened under a revoked credential
- rotate a username and password pair, because asyncpg resolves `user=` once
  per pool

For those, use a reload:

| Trigger | Use |
|---|---|
| `TASKQ_RELOAD_INTERVAL=SECONDS` | periodic rebuild with no external signal; the only option where SIGHUP is unavailable |
| SIGHUP | on-demand rotation from cron, Kubernetes, or a config hook |
| `deps.request_reload()` | programmatic trigger from an embedder |
| `await tq.reload_credentials()` | client-side on-demand rotation |

```bash
pkill -HUP -f 'taskq worker'
```

In a container where `taskq worker` is PID 1, `kill -HUP 1` does the same.

The cadence comes from `taskq.auth.ReloadSchedule`. A `configured=` interval
(the `TASKQ_RELOAD_INTERVAL` value, or the client's `reload_interval=`) is an
explicit interval and wins by default. `cap_by_lease=True` turns it into a
ceiling: a dynamic username/password pair whose granted lease is shorter than
the configured interval tightens the cadence to half that lease
(`LEASE_RELOAD_FRACTION`), and a later longer grant relaxes it back up.
`build_worker_connections` shares
one schedule across every Postgres factory it builds.

What a reload does:

- Re-invokes every factory-backed pool, connection, and Redis client. Each
  factory call is bounded by `TASKQ_RELOAD_FACTORY_TIMEOUT` (30 s default).
- Swaps atomically: new acquisitions use the new pool immediately.
- The worker's reload coordinator refreshes worker-owned DI bindings for the
  worker pool and Redis client.
- Drains the old pool for `drain_timeout` (5 s default), then terminates it.
  An actor that outlives the drain sees its next acquire fail and the job
  retries on the new pool.
- Keeps the slot pool at its boot-time size. A job whose transaction is cut
  by the drain leaves its row running and is reclaimed by lease expiry.
- Coalesces SIGHUP signals during a reload into one follow-up.
- Skips reloads while shutdown is in progress.

Reservation admission follows the rotation too, for the queue's concurrency
cap and actor-declared reservations. A job that took a slot before a reload
releases it through the replacement worker pool, and an admission that starts
afterwards acquires there as well. Both reservation round trips read
`deps.worker_pool` and hold that pool under `deps.reload_gate`, so the old
pool's drain waits for them (up to `drain_timeout`) instead of closing the
connection out from under the statement. Without this, a job that completes
after its credential reload would fail to release its slot, and that bucket's
capacity would stay held until the reservation lease expired
(`TASKQ_LOCK_LEASE` for queue caps).

Each resource reloads independently. A failed factory call leaves that
resource on its current pool and the rest still rotate. The
`credentials-reloaded` log line lists `resources` and `failed`.

For AWS IAM RDS with 15-minute tokens, rotate every 12 minutes:

```bash
TASKQ_RELOAD_INTERVAL=720 taskq worker --actors myapp.actors:registry
```

Caller-owned resources passed as `pool=`, `redis_client=`, `notify_conn=`, or
`leader_conn=` are never swapped. Only factory-backed resources rotate.

A running leader rotates `leader_conn` together with its dedicated monitor and
cron connections in place on fresh credentials. Leadership is the fenced
`maintenance_leader` lease row, so the rotation keeps the role, its lease and
its leader-sampled metrics intact instead of forcing a demotion and re-election.
The retired connections drain (bounded by `drain_timeout`, terminating if an
in-flight statement outlives the bound), and the leader then makes a best-effort
attempt to reacquire the courtesy advisory lock on the replacement `leader_conn`
(logging `leader-advisory-lock-unavailable` if the lock is not immediately
available, without dropping leadership).

Programmatic reload:

```python no-exec - needs a running worker's deps object
from taskq.worker.deps import reload_credentials

await reload_credentials(deps, drain_timeout=10.0, factory_timeout=30.0)
```

A direct call swaps the resources on `deps` but does not refresh the worker's
LOOP-scope DI cache. To rotate actor-injected pool or Redis bindings as well,
use `deps.request_reload()` so the worker's coordinator performs that refresh.

## Provider examples

### Entra ID

```bash
pip install 'taskq-py[aad]'
```

The extra includes `azure-identity` and `aiohttp`.

```python no-exec - needs an Azure identity and a live deployment
from azure.identity.aio import DefaultAzureCredential

from taskq.aad import EntraIdProvider

credential = DefaultAzureCredential()
provider = EntraIdProvider(credential, redis_username="<managed-identity-object-id>")
```

`EntraIdProvider` implements both protocols, so one instance covers Postgres
and Redis. It also accepts `timeout=` in seconds for token acquisition.

### AWS IAM RDS

```bash
pip install 'taskq-py[aws]'
```

```python no-exec - needs an AWS region and a live RDS instance
from taskq.aws import RdsIamProvider

provider = RdsIamProvider(settings.pg_dsn_direct, region="us-east-1")
```

The provider generates a short-lived RDS auth token. Set
`TASKQ_RELOAD_INTERVAL` below the token lifetime.

### HashiCorp Vault

```bash
pip install 'taskq-py[vault]'
```

```python no-exec - needs a Vault client, a role, and live mounts
import hvac

from taskq.vault import VaultDynamicProvider

client = hvac.Client(url="https://vault.example.com", timeout=15)
provider = VaultDynamicProvider(client, role="taskq-app", timeout=15.0)
```

Use `VaultDynamicDbProvider` or `VaultDynamicRedisProvider` when you need only
one service. Vault leases drive the reload cadence at half the lease TTL unless
you set an explicit interval.

## Other patterns

- **GCP Cloud SQL IAM:** build a `PgCredentialProvider` that returns an OAuth
  access token and keep the DSN user for a stable principal.
- **mTLS:** pass an asyncpg `ssl` context through your own pool factory, or
  supply a pre-built pool.
- **Secrets manager rotation:** build a provider that reads the secret, or
  keep the secret in the DSN and reload on the manager's schedule.
- **Custom OAuth endpoint:** implement `get_pg_credential()` to return a fresh
  token with the DSN user.

## Worker wiring with `WorkerConnections`

Use `WorkerConnections` when you need per-role factories instead of one
provider for everything:

```python no-exec - illustrative wiring, dsn and provider are deployment values
from taskq import (
    make_dedicated_conn_factory,
    make_pg_pool_factory,
    make_redis_client_factory,
)
from taskq.worker import WorkerConnections, worker_main

connections = WorkerConnections(
    dispatcher_pool_factory=make_pg_pool_factory(dsn, provider, max_size=4),
    heartbeat_pool_factory=make_pg_pool_factory(dsn, provider, max_size=4),
    worker_pool_factory=make_pg_pool_factory(dsn, provider, max_size=12),
    notify_conn_factory=make_dedicated_conn_factory(dsn, provider),
    leader_conn_factory=make_dedicated_conn_factory(dsn, provider),
    redis_client_factory=make_redis_client_factory(redis_url, provider),
)

worker_main(settings, actor_registry=ACTORS, connections=connections)
```

Factories take no arguments and return the resource. TaskQ calls each once per
role and owns the result. Providers declared on these factories are closed by
the worker after every resource built through them, on normal exit or a failed
startup.

The builder behind the CLI option is public:

```python no-exec - illustrative, settings and provider are deployment values
from taskq.auth import ReloadSchedule, build_worker_connections
from taskq.worker import worker_main

connections = build_worker_connections(
    settings,
    pg_provider=provider,
    redis_provider=provider,
    reload_schedule=ReloadSchedule(configured=3600.0, cap_by_lease=True),
)
worker_main(settings, actor_registry=ACTORS, connections=connections)
```

`build_worker_connections` wires all five Postgres roles uniformly and gives
them one reload schedule. The slot pool adopts the single provider declared on
the three pool roles. A provider scoped only to notify or leader leaves the
slot pool on the direct DSN.

## Client wiring with `TaskQ`

```python no-exec - needs a live database and an Entra identity
from taskq import TaskQ
from taskq.aad import EntraIdProvider

provider = EntraIdProvider()
tq = TaskQ(dsn=dsn, pg_provider=provider, max_pool_size=5)
await tq.open()

# Later, on a schedule or signal:
await tq.reload_credentials()
```

`TaskQ` builds the pool at `open()` and owns it. `reload_credentials()` swaps
it and closes the old pool with a bounded drain. The backend, `tq.actors`, and
`stream()` polling all move to the new pool.

A dynamic username/password pair rotates automatically: on `reload_interval=`
(or a schedule's `configured=` interval), otherwise at half the granted lease
TTL. A
schedule with `cap_by_lease=True` takes the shorter of the two. A failure
leaves the live pool serving and retries next tick.

For more control, pass `pool_factory=`:

```python no-exec - illustrative factory, dsn and provider are deployment values
from taskq import TaskQ, make_pg_pool_factory

tq = TaskQ(pool_factory=make_pg_pool_factory(dsn, provider, max_size=5))
```

`dsn=`, `pool=`, and `pool_factory=` are mutually exclusive, and
`pg_provider=` requires `dsn=`. A caller-supplied `pool=` is never rotated,
because rotating means closing.

Redis follows the same pattern with `redis_provider=`, `redis_factory=`, or a
caller-owned `redis_client=`. A client built with `enable_redis=False` ignores
a Redis URL in its settings.

`TaskQ.listen_conn=` or `pg_conn_factory=` supplies the reclaim listener when
the main pool's DSN cannot be used for `LISTEN`.

## Migrations

`apply_pending_locked(dsn, pg_provider=provider, close_pg_provider=True)`
builds its connection through the provider and closes the connection before
the provider, both under the close timeout. Without `close_pg_provider=True`,
the provider stays yours.

The CLI equivalent is:

```bash
taskq migrate up --pg-credential-provider myapp.auth:make_provider
```

When the migration identity shares ownership of the TaskQ schema with other
identities, run `taskq roles apply` and `taskq roles verify` after the
migration. These commands accept the same `--pg-credential-provider` option and
environment fallback, with the role administrator's credentials for apply. See
[Database roles](database-roles.md#apply-and-verify).

`list_applied` and `apply_pending` take an open connection only.

## Admin UI

`taskq ui serve` accepts both provider flags and rotates its admin pool the
same way the worker does. A host that wires its own `pg_pool=` render pool
owns that pool's rotation; the client's `reload_credentials()` moves only the
client's pool and Redis handle.

## FastAPI lifespan example

```python no-exec - needs a live database, a provider, and host auth
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from taskq import TaskQ
from taskq.settings import TaskQSettings
from taskq.web.admin import create_router, setup_admin_state, teardown_admin_state


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None]:
    tq: TaskQ | None = None
    try:
        settings = TaskQSettings.load()
        tq = TaskQ(
            settings=settings,
            pg_provider=provider,
            redis_provider=provider if settings.redis_url is not None else None,
        )
        bundle = create_router(client=tq, settings=settings, auth_dependency=require_operator)
        await tq.open()
        setup_admin_state(app, bundle)
        yield
    finally:
        try:
            if tq is not None:
                await tq.close()
        finally:
            try:
                teardown_admin_state(app)
            finally:
                await provider.aclose()
```

See [FastAPI integration](fastapi.md) and [Admin UI](admin-ui.md) for the full
lifespan and pool wiring. The complete runnable AAD worker and web scaffold is
[`examples/fastapi_app/aad.py`](https://github.com/AZX-PBC-OSS/TaskQ/blob/main/examples/fastapi_app/aad.py).

## Worked examples

- [Actor patterns demo](https://github.com/AZX-PBC-OSS/TaskQ/tree/main/examples/actor_patterns_demo):
  the `reload` scenario provisions two temporary PostgreSQL roles, rotates a
  credential file, and proves in-place worker, leader, monitor, and cron
  rotation plus `TaskQ.reload_credentials()` and
  `ReloadSchedule(cap_by_lease=True)`. Run it with
  `uv run --no-sync python -m examples.actor_patterns_demo --scenario reload`
  against a reachable PostgreSQL instance.
- [FastAPI AAD scaffold](https://github.com/AZX-PBC-OSS/TaskQ/blob/main/examples/fastapi_app/aad.py):
  a complete worker and web app built on `EntraIdProvider` and lease-capped
  `ReloadSchedule` instances. The worker's `build_worker_connections` shares one
  schedule across its Postgres connection roles; the separate web client applies
  the same cadence policy.
- [FastAPI example README](https://github.com/AZX-PBC-OSS/TaskQ/blob/main/examples/fastapi_app/README.md):
  the host assembly and environment variables around that scaffold.

## Related documentation

- [Configuration](configuration.md): `TASKQ_PG_CREDENTIAL_PROVIDER`,
  `TASKQ_RELOAD_INTERVAL`, and pool settings.
- [Deployment](deployment.md): providers in containers and workgroups.
- [Database roles](database-roles.md): least-privilege role grants, shared
  ownership, and default privileges for migration identities.
- [CLI](cli.md): the provider flags on every command.
