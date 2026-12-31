# Database roles

We ship a packaged least-privilege role baseline under `taskq/roles/` and expose
it through the `taskq roles` command group. This guide shows how we set up
PostgreSQL roles for TaskQ deployments: a shared `NOLOGIN` owner role, one or
more migration identities that share ownership of the TaskQ schema, and runtime
roles that hold only the privileges TaskQ needs. The same baseline covers
objects created by later migrations, adopts existing schemas without a manual
ownership transfer script, and gives deploy jobs a fail-closed verification
command.

## Role model

We use three kinds of roles and recommend keeping them separate.

| Role | Purpose | Login |
| --- | --- | --- |
| shared owner role | Owns the TaskQ schema and every TaskQ object in it. Holds the default privileges that cover future objects. | `NOLOGIN` |
| migration role | Identity that runs `taskq migrate up`. Use one role for a single deployment identity, or several for per-service managed identities. Each is a member of the shared owner role `WITH INHERIT TRUE, SET TRUE`. | managed identity or deployment login |
| runtime role | Identity used by workers, clients, the admin UI, and read-only tools. Holds the minimal grants in the matrix below. | managed identity or application login |

`taskq roles` takes the shared owner once with `--owner-role`, every migration
identity with a repeatable `--migration-role`, and every runtime role with a
repeatable `--runtime-role`. The owner role must differ from every migration
role, and a runtime role must not also be the owner role or a migration role.
Role names may contain mixed case, hyphens, dots, and `@` characters. We validate
them as PostgreSQL identifiers and quote them with `format('%I', ...)` in SQL.
The `--schema` option defaults to `TASKQ_SCHEMA_NAME`, or `taskq` when unset.
Schema names are validated as plain SQL identifiers of at most 63 bytes —
PostgreSQL's `NAMEDATALEN` limit — so a longer name fails validation instead of
silently addressing a truncated catalog entry.

In the minimal set, the shared owner role is `NOLOGIN` and needs no grants
beyond ownership of the TaskQ schema and its objects; never grant it database
`CREATE`. A migration role needs `CONNECT` and `CREATE` on the database, plus
membership in the shared owner role `WITH INHERIT TRUE, SET TRUE`. The initial
migration uses `CREATE SCHEMA IF NOT EXISTS`, which requires database `CREATE`
even when the shared-owner schema already exists. We never grant superuser to
a TaskQ role, and runtime roles never receive ownership, schema `CREATE`, or
membership in the owner or migration roles.

## Minimal privilege matrix

The baseline grants each runtime role the following privileges on existing
objects in the TaskQ schema. We derived this set from the bundled migrations and
the runtime queries.

| Object class | Runtime privileges | Notes |
| --- | --- | --- |
| schema | `USAGE` | Never `CREATE`. |
| core tables | `SELECT`, `INSERT`, `UPDATE`, `DELETE` | Core tables include `jobs`, `jobs_archive`, `job_attempts`, `job_attempts_archive`, `job_events`, `job_events_prune_state`, `workers`, `queues`, `actor_config`, `batches`, `cron_schedules`, `dead_letter_entries`, `rate_limit_buckets`, `rate_limit_window_entries`, `reservation_slots`, `admin_audit`, and `saml_replay_store`. Never `TRUNCATE`, `REFERENCES`, `TRIGGER`, or `MAINTAIN`. |
| fence marker tables | `SELECT`, `INSERT`, `UPDATE`, `DELETE` | `queue_retirement_fences`, `queue_assignment_fences`, and `actor_assignment_fences` are core tables because the invoker-rights trigger and fence functions read and write them. |
| `schema_migrations` | `SELECT` | Runtime reads the ledger for `taskq migrate status` and schema readiness. Writes are forbidden. |
| `maintenance_leader` | `SELECT`, `INSERT`, `UPDATE`, `DELETE` | Withhold with `--exclude-leader` when `TASKQ_LEADER_ENABLED=false`. The admin UI reads `maintenance_leader` unconditionally on `/workers`, `/workers/{id}`, and `/leader`, so the admin UI and the dedicated leader must use a separate runtime role applied without `--exclude-leader`. |
| `wf_*` tables | `SELECT`, `INSERT`, `UPDATE`, `DELETE` | The `wf_*` tables are `wf_edge`, `wf_emit_capacity`, `wf_emit_intent_rotation`, `wf_join_fire`, `wf_node_progress`, `wf_node_stream`, `wf_outbox`, `wf_rootless_sweep_state`, `wf_signals`, `wf_step_cache`, and `wf_step_ledger`. Withhold with `--exclude-workflows` when workers set `TASKQ_WORKFLOWS_ENABLED=false` **and** the admin UI sets `TASKQ_ADMIN_UI_WORKFLOWS_ENABLED=false`. |
| views and materialized views | `SELECT` | TaskQ ships no views today. After the standard post-migration apply, a future view receives `SELECT` only; writes are forbidden. |
| sequences | `USAGE`, `SELECT` | The bundled migrations create `job_events_id_seq`, `admin_audit_id_seq`, and `wf_node_stream_seq_seq` with `bigserial`. Never `UPDATE`, which would permit `setval()`. |
| functions, procedures, aggregates | `EXECUTE` | Includes trigger functions and the invoker-rights fence functions such as `notify_job_insert`, `notify_queue_control`, `guard_jobs_queue_not_retiring`, and `fence_not_draining_parked`. Existing `SECURITY DEFINER` routines are refused. |
| types | `USAGE` | Includes the `job_status` enum. |
| `LISTEN`/`NOTIFY` | no separate grant | Any role may listen or notify. TaskQ's notify triggers run with invoker rights, so the runtime role needs `EXECUTE` on the trigger functions and the table write privileges that fire them. |

The runtime role also needs `CONNECT` on the database. `PUBLIC` holds `CONNECT`
by default; if your platform revokes it, grant it explicitly. A deployment that
runs workers and clients with different runtime roles lists each one with
`--runtime-role`, and the baseline grants the same minimal set to each.

The `01.00.61` post-phase migration runs
`CREATE EXTENSION IF NOT EXISTS btree_gist`. Install `btree_gist` once as the
database owner or a superuser, or let the migration identity use its database
`CREATE` privilege to install the trusted extension. We keep the pre-install
statement in `examples/database_roles/preinstall_btree_gist.sql` and embed it
below.

## Privileges runtime roles must never hold

Apply normalizes the direct object grants, ownership, memberships, and
schema-scoped default privileges it owns. Verify then enforces the complete
normalized runtime state. Forbidden privileges and delegation rights are
checked through inherited and settable roles as well as directly on the
runtime role. A runtime role must not hold:

- `CREATE` on the TaskQ schema;
- `TRUNCATE`, `REFERENCES`, `TRIGGER`, or `MAINTAIN` on any table;
- `INSERT`, `UPDATE`, `DELETE`, `TRUNCATE`, `REFERENCES`, `TRIGGER`, or
  `MAINTAIN` on `schema_migrations` or on any view or materialized view;
- `UPDATE` on any sequence;
- ownership of the schema, a relation, a function, a type, or extended
  statistics in the TaskQ schema;
- membership in the shared owner role or in a migration role, directly or
  through an intermediate role;
- superuser;
- `SECURITY DEFINER` routines in the TaskQ schema, which could execute with
  their owner's privileges rather than the runtime role's privileges;
- `GRANT OPTION` on any required existing-object or default privilege, or
  `ADMIN OPTION` on any role, either of which would let the runtime role
  delegate TaskQ access to another role;
- any privilege on `wf_*` tables or sequences when `--exclude-workflows` is
  set, or on `maintenance_leader` when `--exclude-leader` is set.

No unnamed role may reach TaskQ objects either: `taskq roles apply` revokes
every `PUBLIC` privilege on the TaskQ schema and on every non-extension
relation, sequence, function, and type inside it, and `taskq roles verify`
reports any remaining `PUBLIC` grant or default privilege under the role name
`PUBLIC`. PostgreSQL grants `PUBLIC` `EXECUTE` on functions and `USAGE` on
types by default, so the apply-time revocation is what keeps unrelated
cluster roles out; functions and types created after an apply temporarily
regain the built-in `PUBLIC` access until the next apply revokes it, and
verification fails closed in that window.

Existing objects and default privileges are enforced differently, because
PostgreSQL default privileges are class-wide. For existing objects,
`taskq roles verify` checks every object-specific rule in the list above. For
`pg_default_acl`, `taskq roles verify` checks class-wide rules only: no default
`TRUNCATE`, `REFERENCES`, `TRIGGER`, or `MAINTAIN` on `TABLES`, no default
`UPDATE` on `SEQUENCES`, and no default privileges on `TABLES` (or, with
`--exclude-workflows`, on `SEQUENCES`) for a narrowed runtime role. Forbidden
default privileges and default `GRANT OPTION`s are checked across **every**
grantor in `pg_default_acl`, not only the configured owner and migration
roles: a default granted by an unlisted role is reported with that grantor
named, because only a DBA can revoke a default TaskQ did not install. Global
default privileges (the form without `IN SCHEMA`) are outside the
schema-scoped baseline the same way. A default ACL cannot name
`schema_migrations` or a specific view, so those object-specific rules apply
to existing objects only, and `taskq roles apply` normalizes new ones after
the migration.

## Shared ownership and default privileges

We use one dedicated `NOLOGIN` shared owner role per TaskQ schema. Each
migration identity becomes a member of that role `WITH INHERIT TRUE, SET TRUE`,
which lets it create objects in the schema and lets the baseline transfer
ownership of the objects it creates to the shared owner. PostgreSQL 16 and newer
support the `WITH INHERIT TRUE, SET TRUE` membership options, and TaskQ targets
PostgreSQL 18 and 19.

For future TaskQ objects, `taskq roles apply` sets schema-scoped default
privileges with `ALTER DEFAULT PRIVILEGES IN SCHEMA <schema>` for the shared
owner role and for every migration identity, across four object classes:

- `TABLES`: `SELECT`, `INSERT`, `UPDATE`, `DELETE` for a standard runtime role;
- `SEQUENCES`: `USAGE`, `SELECT`;
- `FUNCTIONS`: `EXECUTE`;
- `TYPES`: `USAGE`.

The baseline also revokes `TRUNCATE`, `REFERENCES`, `TRIGGER`, and `MAINTAIN`
from default `TABLES`, and `UPDATE` from default `SEQUENCES`, so adopting a role
that previously ran `ALTER DEFAULT PRIVILEGES ... GRANT ALL` strips the
forbidden class-wide defaults too. It revokes schema-scoped `PUBLIC` default
privileges for the shared owner role and every migration identity, so future
objects created by a configured grantor do not carry a stored `PUBLIC` entry.
Global default privileges (the form without `IN SCHEMA`) are outside the
schema-scoped baseline: `taskq roles verify` rejects any forbidden global
default and names the grantor so a DBA can revoke it once.

The administrative role that runs `taskq roles apply` needs:

- `ADMIN OPTION` on the shared owner role to grant membership to each migration
  identity (on PostgreSQL 16 and newer, `CREATEROLE` alone does not grant that
  right);
- membership in the shared owner role and in every migration role `WITH
  INHERIT TRUE, SET TRUE`, because PostgreSQL requires membership in a target
  role to run `ALTER DEFAULT PRIVILEGES FOR ROLE` for it and to `SET ROLE` for
  ownership transfers. On PostgreSQL 16 and newer a `CREATEROLE` non-superuser
  that creates a role receives an inert membership (`ADMIN OPTION`,
  `INHERIT FALSE`, `SET FALSE`) instead, so the bootstrap SQL grants itself
  `INHERIT TRUE, SET TRUE` on the shared owner role and every migration role
  when it runs as a non-superuser;
- `ADMIN OPTION` on a migration role (or the shared owner role) when an
  existing runtime role is a member and apply must revoke that membership. On
  PostgreSQL 16 and newer, revoking a direct membership that another role
  granted also requires superuser or inheritable membership in that grantor:
  apply revokes each recorded grantor's row with `REVOKE ... GRANTED BY` and
  fails loudly naming the blocking grantor when it may not, while `taskq
  roles verify` names the direct grantors so you can revoke them yourself;
- privileges to create the schema if it is missing and to transfer ownership of
  existing objects to the shared owner, or superuser.

On managed cloud services, use the platform administrator login or grant the
deployment role those role memberships and admin options. Managed identities
from Entra ID and AWS IAM already exist as stable database login roles; list
each one with `--migration-role` or `--runtime-role`. Vault's dynamic database
secrets instead issue an ephemeral login per lease, which does not exist at
apply time — configure a stable baseline role (`taskq_runtime` for applications,
or a migration role such as `taskq_migrate` for migrations) and grant it inside
Vault's creation statements. A migration lease must assume that stable
migration role, which already holds database `CREATE` and membership in the
shared owner role, rather than the shared owner role itself, which has no
database grants; see
[Managed identities](managed-identities.md#database-roles-for-managed-identities).

### Normalization window for class-wide defaults

`ALTER DEFAULT PRIVILEGES ... ON TABLES` has no object-name filter and applies
to tables and views alike. If a migration creates `schema_migrations` on a fresh
schema where the defaults are already active, or adds a view in a later
migration, that new object temporarily inherits the class-wide `INSERT`,
`UPDATE`, and `DELETE` grants and fails `taskq roles verify` until the standard
post-migration `taskq roles apply` step transfers ownership to the shared owner
and strips the write grants down to `SELECT`. This is the documented
normalization window. On the first install, run `taskq roles apply` once after
the bootstrap and before the first migration. This creates a missing
shared-owner schema and installs default privileges before the migration
creates objects. We then recommend this order for every migration:

1. `taskq migrate up` (or `taskq migrate up --phase pre` during a rolling deploy);
2. `taskq roles apply`;
3. `taskq roles verify`.

Apply `taskq roles apply` after the post phase as well, before you treat the
deployment as finished.

### Narrowed deployments

`--exclude-workflows` corresponds to `TASKQ_WORKFLOWS_ENABLED=false` on workers
and `TASKQ_ADMIN_UI_WORKFLOWS_ENABLED=false` on the admin UI (the admin UI
setting defaults to `true` and must be turned off explicitly, or the admin UI
keeps querying `wf_*` tables the role cannot read). `--exclude-leader`
corresponds to `TASKQ_LEADER_ENABLED=false` on non-leader workers. See [Worker
options](workers.md#dedicated-leader-and-least-privilege-deployments) for the
worker flags.

An excluded role cannot serve the admin UI: it unconditionally reads
`maintenance_leader` on `/workers`, `/workers/{id}`, and `/leader` whenever
leadership is enabled, and `wf_*` tables whenever admin UI workflows stay on.
Give the admin UI and the dedicated leader their own runtime role, and apply
and verify the baseline for that role without the exclusion flags.

PostgreSQL cannot filter a default ACL by object name, so a narrowed runtime
role cannot keep a class-wide `TABLES` default without also receiving new
`wf_*` or `maintenance_leader` objects. To keep the least-privilege guarantee,
the baseline suppresses and revokes class-wide `TABLES` default privileges for
a narrowed runtime role (and, with `--exclude-workflows`, class-wide `SEQUENCES`
default privileges too) across the shared owner role and every migration
identity. `FUNCTIONS` and `TYPES` defaults stay active. Narrowed deployments
therefore run `taskq roles apply` with the same flags after every migration,
before `taskq roles verify` and rollout, so newly added `wf_*` objects never
open an over-privilege window. The deployment job workflow below shows that
order.

## search_path

TaskQ schema-qualifies its own SQL, so runtime queries do not depend on
`search_path`. We still set one safe `search_path` on every TaskQ role so
unqualified application SQL resolves the TaskQ schema first and extensions in
`public` stay visible.

- Put the TaskQ schema first, for example `ALTER ROLE <role> SET search_path = "<schema>", public`.
- Keep `public` last and make sure untrusted roles cannot create objects there.
  PostgreSQL 15 and newer revoke `CREATE` on `public` from `PUBLIC` by default;
  on older clusters, revoke it yourself.
- Never put a schema writable by other roles ahead of the TaskQ schema or
  `public`.
- Keep `pg_catalog` reachable and unshadowed. Application and SQL callers can
  always use a fully qualified name when a session overrides `search_path`.

The bootstrap example creates the roles if they are missing, grants database
`CREATE` to the migration roles, sets every role's `search_path`, and — when
run by a non-superuser `CREATEROLE` admin — grants that admin `INHERIT TRUE,
SET TRUE` membership on the shared owner role and every migration role, so
`taskq roles apply` can act through them. The session that runs it must own the
current database or hold `CREATE WITH GRANT OPTION` on it, so the `GRANT CREATE
ON DATABASE` step can grant database `CREATE` to the migration roles; a
superuser satisfies both. On PostgreSQL 16 and newer, a non-superuser
`CREATEROLE` admin also needs `ADMIN OPTION` on every pre-existing role in the
three lists — directly or through inheritable membership in a role that holds
it — because `CREATEROLE` alone no longer grants or alters those roles. The
bootstrap's read-only preflight refuses up front, naming the database when the
grant authority is missing and the role when `ADMIN OPTION` is missing, instead
of failing partway through after earlier batches committed; run it as the
platform administrator or superuser to sidestep both requirements. It creates
login roles without passwords, so authenticate them through your cluster's
managed identity, IAM, certificate, or DBA-managed password method. Run it
with the administrative role before `taskq roles apply`.

### Bootstrap roles and search_path

```sql
--8<-- "database_roles/bootstrap_roles_and_search_path.sql"
```

### Install btree_gist

```sql
--8<-- "database_roles/preinstall_btree_gist.sql"
```

## Multi-identity shared ownership

Multiple migration identities can share one TaskQ schema. Each managed identity
gets its own database login role, and you pass every one of them to
`taskq roles apply`:

- each migration role receives membership in the shared owner role
  `WITH INHERIT TRUE, SET TRUE`;
- the shared owner role owns the schema and every TaskQ object;
- default privileges are installed for the shared owner role and for each
  migration identity, so objects created by any identity immediately receive
  the runtime role's minimal grants;
- `taskq roles apply` transfers ownership of objects not already owned by the
  shared owner, so a migration run by one identity after another identity
  created the schema still converges to the same owner.

List each identity with `--migration-role` on `taskq roles apply`,
`taskq roles verify`, and `taskq roles sql`. When a new service identity is
added later, add it to the list and run `taskq roles apply` again.

## Existing-schema adoption

`taskq roles apply` adopts an existing TaskQ schema in one idempotent step,
without a per-deployment ownership transfer script:

- it creates the schema under the shared owner if it is missing, or changes the
  schema owner to the shared owner;
- it transfers ownership of existing relations (tables, partitioned tables,
  foreign tables, views, materialized views, and sequences), invoker-rights
  functions, procedures, aggregates, types, domains, and extended statistics
  objects that are not already owned by the shared owner, skipping
  extension-owned objects;
- it refuses existing `SECURITY DEFINER` routines before changing ownership,
  so a legacy runtime function cannot become shared-owner privileged code;
  remove the routine or convert it to `SECURITY INVOKER` before applying;
- it skips `ALTER ... OWNER TO` for objects already owned by the shared owner,
  so a re-run does not take unnecessary `ACCESS EXCLUSIVE` locks;
- it revokes every `PUBLIC` privilege on the schema and on each non-extension
  relation, sequence, function, and type, so no unnamed role retains access;
- it revokes each runtime role's direct grants and re-grants the minimal set,
  including stripping legacy `GRANT ALL` privileges and write grants on
  `schema_migrations` and views;
- it revokes direct shared owner and listed migration role memberships from
  runtime roles, across every grantor PostgreSQL recorded for them
  (`REVOKE ... GRANTED BY`). When the session may not revoke a row another
  role granted — on PostgreSQL 16 and newer that takes superuser or
  inheritable membership in the grantor, alongside `ADMIN OPTION` on the
  granted role — apply fails loudly naming the blocking grantor instead of
  reporting success, and `taskq roles verify` names the direct grantors in
  its findings. Memberships granted through an intermediate role are
  deliberately left alone — an intermediate role may be a cluster-wide group
  outside TaskQ's remit — and `taskq roles verify` reports them with the
  intermediate-role note so a DBA can break the chain manually;
- it normalizes schema-scoped default privileges and revokes forbidden
  class-wide defaults.

Re-running `taskq roles apply` and `taskq roles verify` is safe. Apply bounds
DDL lock waits to 30 seconds when the connection has no finite `lock_timeout`,
preserves a finite bound already set on the session, and restores the
session's prior `lock_timeout` before returning, so an enclosing transaction
or a piped `psql` script keeps its own bound. If a lock holder causes a
timeout, address that holder and re-run the idempotent apply. A legacy
runtime role may keep its login and `CONNECT`, but it loses `CREATE`, ownership,
and every forbidden object and default privilege in the normalized state.

## Apply and verify

`taskq roles` has three commands. All three accept the same role and schema
options, and `--migration-role` and `--runtime-role` are repeatable.

- `taskq roles sql` renders a self-contained, idempotent apply script, or the
  fail-closed verify script with `--mode verify`, to stdout without opening a
  database connection. Pipe it to `psql -v ON_ERROR_STOP=1` in a Terraform,
  Kubernetes, or other deployment pipeline.
- `taskq roles apply` applies the baseline against PostgreSQL, creates or adopts
  the schema, and prints a short summary.
- `taskq roles verify` runs a read-only catalog check. It exits `0` when every
  check passes and `1` with one line per finding when a required grant, default
  privilege, ownership, or membership is missing, or when any forbidden runtime
  privilege is present. Add `--json` for one machine-readable document with
  `ok`, the schema and role configuration, and per-finding `code`, `message`,
  `role`, `object_name`, and `privilege` fields.

`taskq roles apply` and `taskq roles verify` use `TASKQ_PG_DSN_DIRECT` (falling
back to `TASKQ_PG_DSN`) and the shared `--pg-credential-provider` and
`TASKQ_PG_CREDENTIAL_PROVIDER` wiring, so managed-identity authentication works
the same way as for `taskq migrate`. They close the connection and any resolved
provider on every exit path, scrub credentials from error messages, append the
server's `CONTEXT` (the PL/pgSQL statement that failed, scrubbed and bounded)
when asyncpg reports one, and exit `1` on invalid identifiers, overlapping
roles, connection failures, and privilege failures. The `taskq roles sql`
command needs no database connection.

We keep every operational command in a standalone script under
`examples/database_roles/` and embed those exact files below, so this guide
cannot drift from what a deployment job runs.

### Apply the baseline

```bash
--8<-- "database_roles/apply_roles_baseline.sh"
```

### Verify the baseline

```bash
--8<-- "database_roles/verify_roles_baseline.sh"
```

### Apply the rendered SQL with psql

```bash
--8<-- "database_roles/apply_roles_sql_with_psql.sh"
```

### Verify the rendered SQL with psql

```bash
--8<-- "database_roles/verify_roles_sql_with_psql.sh"
```

### Narrowed deployment job

```bash
--8<-- "database_roles/deploy_narrowed_roles.sh"
```

The script applies the baseline before and after the migration, then verifies
it. Set `TASKQ_ROLES_PG_DSN_DIRECT` when the role administrator uses a
different DSN from the migration identity; it defaults to the migration DSN.
Set `TASKQ_ROLES_PG_CREDENTIAL_PROVIDER` when the administrator uses a
different credential provider; it defaults to `TASKQ_PG_CREDENTIAL_PROVIDER`.
Provider-issued usernames can override DSN users, so set both role-specific
values when the identities differ. The psql examples take the connection only
from the exported shell environment: `TASKQ_PG_DSN_DIRECT` or `TASKQ_PG_DSN`
selects `psql -d`, and with neither exported psql uses its own libpq settings
(`PGSERVICE`, `PGHOST`, `PGDATABASE`, `.pgpass`) — on a shared host, prefer a
`.pgpass` or `PGSERVICE` file so the password stays out of the process list.
They never read DSNs from TaskQ's `.env` cascade: with no exported connection
target they exit non-zero before rendering or running anything, instead of
letting psql fall back to a default local database. Rely on `.env` DSNs or
`--pg-credential-provider` authentication? Run `apply_roles_baseline.sh` and
`verify_roles_baseline.sh`, which resolve the connection exactly like
`taskq roles apply`.

## Packaged baseline SQL

`taskq roles` and the `taskq.roles` Python API render these two packaged files
from `src/taskq/roles/`. The apply template reads its validated parameters from
`taskq_roles.*` session settings and quotes every identifier with
`pg_catalog.format('%I', ...)`. The verify template runs the same catalog checks
that `taskq roles verify` reports. The rendered scripts set those settings with
safely quoted literals, run the template, and clear the settings afterwards.

### `apply_baseline.sql`

```sql
--8<-- "taskq/roles/apply_baseline.sql"
```

### `verify_baseline.sql`

```sql
--8<-- "taskq/roles/verify_baseline.sql"
```

## Python API

The same baseline is available from `taskq.roles` for embedders that already own
an `asyncpg.Connection`. `apply_role_baseline` and `verify_role_baseline` accept
a connection and a `RoleBaselineConfig`; `render_role_baseline_sql` and
`render_verify_baseline_sql` return the standalone SQL scripts.

```python no-exec - illustrative API usage against a connection your app already owns
import asyncpg

from taskq.roles import (
    RoleBaselineConfig,
    RoleFinding,
    RoleVerificationReport,
    apply_role_baseline,
    verify_role_baseline,
)

config = RoleBaselineConfig(
    schema="taskq",
    owner_role="taskq_owner",
    migration_roles=["taskq_migrate"],
    runtime_roles=["taskq_runtime"],
)


async def normalise_and_check(conn: asyncpg.Connection) -> RoleVerificationReport:
    await apply_role_baseline(conn, config)
    report = await verify_role_baseline(conn, config)
    findings: list[RoleFinding] = list(report.findings)
    if findings:
        raise RuntimeError("; ".join(finding.message for finding in findings))
    return report
```

## Related documentation

- [Deployment](deployment.md): containers, migrations, rolling deploys, and security hardening.
- [Managed identities](managed-identities.md): credential providers and multi-identity authentication.
- [Workers](workers.md): `TASKQ_WORKFLOWS_ENABLED` and `TASKQ_LEADER_ENABLED` narrowings.
- [Production checklist](production-checklist.md): deploy-day verification.
- [Testing guide](testing.md) and [Advanced testing](testing/advanced-testing.md): multi-role test templates and least-privilege ownership.
- [Upgrade migrations](upgrading/migrations.md): the `01.00.61` fence marker tables and the `btree_gist` prerequisite.
