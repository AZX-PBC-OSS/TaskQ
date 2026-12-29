# Upgrading TaskQ

TaskQ's schema migrations are forward-only: there is no `down` operation, so a
recent backup or point-in-time recovery window is your only way to revert a
deploy. This page covers the upgrade order, the PostgreSQL version requirement,
what to do when a migration fails, and the repair path for runs created by older
releases. Detailed per-version notes live on the sub-pages linked below.

## Before you upgrade

Work through these steps in order. Each one's failure stops the upgrade at a
point where you can still fix it.

1. **Take a backup.** There is no automated rollback, so a recent backup or PITR
   window is the only revert path.

2. **Read the [changelog](../changelog.md) for the target version.** TaskQ is
   pre-1.0, so breaking changes, including schema changes, can land in minor
   version bumps (`0.x.0`), not only in majors.

3. **Check what is pending.** This lists every discovered migration and whether
   it has been applied, without changing anything:

   ```shell
   taskq migrate status
   ```

   A drift line here means a database applied bytes this tree no longer ships.
   Stop and reconcile before anything else.

4. **Bump the pin**, sync, and confirm your application imports.

5. **Apply the `pre` phase**, from a pre-deploy job or init container, before
   any new worker starts:

   ```shell
   taskq migrate up --phase pre
   ```

6. **Roll the workers.** The mixed fleet is safe in this window: old workers
   read the new row layout unchanged, and new workers read the old rows
   unchanged. One exception: workflow executors must not overlap across the
   `ctx.substep` scope change. See [its cutover
   rule](upgrading/breaking-changes.md). A booting worker also writes each
   actor's declared `priority` and `tags` into `actor_config`; see [rolling out
   stored actor defaults](#rolling-out-stored-actor-defaults) if producers will
   read them.

7. **Deploy producers that need a new capability callout.** When a release's
   migration notes name a producer rollout step, deploy those producers before
   `post`. For `01.00.61`, deploy producers that write durable queue overrides
   only after every worker runs the new release; see [the 01.00.61 migration
   notes](upgrading/migrations.md#durable-queue-overrides-and-retirement-fence-010061).

8. **Apply the `post` phase once, by hand, after the last worker and any named
   producers are up:**

   ```shell
   taskq migrate up --phase post
   ```

9. **Verify.** Run `taskq migrate status` again and expect zero pending, zero
   drift. Then run one smoke flow end to end: `taskq flows list` shows the run,
   and the admin run page renders its graph.

Workers never self-migrate. `TASKQ_MIGRATE_ON_START=true` is honored only by
`taskq ui serve`, which runs as a single process. A worker warns and ignores it,
and refuses to boot while a `pre`-phase migration is pending, so relying on it
there produces a crash loop rather than a migrated schema. Several replicas
racing to migrate is the concurrent-migration hazard the runner's advisory lock
exists to avoid.

## Forward-only migration policy

The migration runner (`taskq.migrate`) discovers the `*.sql` files bundled under
`taskq.migrations`, ordered by version with `pre` before `post`
(`{ver}_{nn}_{pre|post}_{description}.sql`). It applies any migration not
already recorded in `{schema}.schema_migrations` and records a SHA-256 checksum
of the rendered SQL after each successful apply.

There is no `down` operation. **To revert a migration, restore the database from
a backup taken before it was applied.**

This is a deliberate tradeoff rather than a missing feature:

- Down migrations are rarely exercised, so they rot until the one time they are
  needed, when they often do not work.
- A schema rollback that is not paired with a data rollback is not safe to run
  automatically. A dropped column has already lost its data.
- Point-in-time recovery is the operation you want for "undo a bad deploy" in a
  durable job queue, because job state has to roll back together with the
  schema. A schema migrated onto PostgreSQL 18.6 or newer, using `uuidv7()`
  defaults and PG 18 storage options, can only be restored into PostgreSQL 18 or
  newer.

The runner also serializes concurrent appliers with a non-blocking
`pg_try_advisory_lock` poll loop, so a waiting migrator sits `idle` with no open
transaction or snapshot. See [migration notes](upgrading/migrations.md) for the
non-transactional rules, the progress events, and per-version details.

## Apply migrations in phases

The `pre` and `post` phases exist to keep rolling deploys safe.

```shell
taskq migrate up --phase pre      # the pre-deploy job, before the roll
# ... roll the workers ...
taskq migrate up --phase post     # once, by hand, after the roll completes
```

A bare `taskq migrate up`, or an unphased `taskq migrate up --target <version>`,
applies both phases up through the target. If the run reaches a paired version,
its `post` phase lands immediately, which closes the rolling-deploy overlap
window while an old worker still running at that moment cannot write the
workflow rows the new schema requires. To bound a run to a version while keeping
the overlap window open, pass `--phase pre --target <version>`.

The command is idempotent: migrations already recorded in
`{schema}.schema_migrations` are skipped. The [CLI
reference](cli.md) documents the full option set (`--phase`,
`--target`, `--max-steps`, `--ddl-lock-timeout`).

## PostgreSQL 18.6 or newer is required

TaskQ refuses to run against a PostgreSQL server older than 18.6, which is the
minimum in the [support policy](ops.md).
The check runs at startup, not as advice: `taskq migrate`, worker startup, and
`TaskQ.open()` all read the server version and raise
`UnsupportedPostgresVersionError`, naming the detected version, the minimum, and
the upgrade remedy, before any migration or queue statement runs. On a direct
connection the check reads the startup metadata and costs no statement. Behind a
declared transaction-mode pooler, whose startup packet cannot be trusted, it
costs one `current_setting('server_version_num')` query.

The patch level matters, not just the major. TaskQ's cancel and terminal paths
read pre-update values from the row a write actually locked (`RETURNING OLD`),
and PostgreSQL reports that version correctly under a `BEFORE UPDATE` trigger,
which `jobs` carries, only from 18.6 on. Earlier 18.x releases would report a
stale row version, so they are refused rather than supported with quietly wrong
audit records.

A PG 18 minor upgrade is a drop-in binary replacement, so a server on 18.0 to
18.5 needs that patch, which managed clouds schedule for you, not a migration. A
server on PG 17 or older needs a major upgrade first. An existing TaskQ schema
and its jobs survive the database upgrade. Once the server is on 18.6 or newer,
run `taskq migrate up` to apply this version's pending migrations before
starting the new workers.

## If a migration fails

`taskq migrate up` diagnoses its own failures: it tells you which migration
failed, what state the schema is in, and the one action to take. You do not need
to inspect catalog state by hand.

### Transactional migration (the default)

The whole file rolled back, so the schema is exactly as it was before the
attempt. Fix the cause, then re-run `taskq migrate up`.

### The migration gave up waiting for a table lock

A transactional migration's DDL (`ALTER TABLE jobs`, a plain `CREATE INDEX`)
needs a lock that any session holding even a read on the table blocks: an
actor's open transaction mid-job, an admin snapshot, `pg_dump`. PostgreSQL
queues lock requests first come, first served, so once the DDL is queued, every
later statement on that table (dispatch, enqueue, heartbeat) queues behind it.
Left unbounded, the wait outlives the workers' heartbeat budget and the fleet
self-terminates while the migration waits.

Each transactional migration therefore waits at most
`DEFAULT_MIGRATION_DDL_LOCK_TIMEOUT` (30 seconds, set with `SET LOCAL
lock_timeout` inside its own transaction) and then fails with
`MigrationLockTimeoutError`. The report names the migration, the bound, and this
remedy. Nothing was applied. Find the holder in `pg_stat_activity` or
`pg_locks`, end it or wait for it, then re-run `taskq migrate up`.

To wait longer, pass `taskq migrate up --ddl-lock-timeout SECS`, or
`ddl_lock_timeout=` to `apply_pending` or `apply_pending_locked` from your own
deploy tooling. A value of `0` waits indefinitely, at the cost of parking every
statement on that table behind the queued DDL.

The bound governs lock waits only. Plain table-scan work is not interrupted by
`lock_timeout`, while `CREATE INDEX CONCURRENTLY` still honors it during its
internal lock acquisitions and its older-writer snapshot waits. The runner's own
upgrade of the `schema_migrations` ledger, an `ALTER TABLE` before the first
migration of a run, waits under the same bound and reports the same error naming
the ledger.

The [migration notes](upgrading/migrations.md)
cover the non-transactional case, a migration that succeeded but broke older
workers, and rolling back with live workflows.

### Rolling back with live workflows: quarantine first

A code rollback, pinning `taskq-py` back to a pre-workflows version while
workflow rows are live, has a boundary the plan must name. The v1 workers'
dispatch will claim workflow rows whose `(actor, queue)` collides with their own
registry. Workflow actors are projected into `actor_config` like any other
cohort, so a v1 worker subscribed to the same queue is a legal dispatcher for
those rows as far as its registry is concerned. Its process never imported the
workflow definitions, so the claimed row cannot execute: it parks at the snooze
cadence as actor-not-found, budget-free but unrunnable, and the run wedges for
as long as the v1 fleet keeps claiming the rows.

So a rollback is not workflow-safe unless the workflow queues are quarantined
first. Before pinning workers back, stop or move the workers that would claim
the workflow cohorts, or exclude the workflows' queues from the v1 fleet's
subscription list (`TASKQ_QUEUES`), so no v1 process is handed a workflow row.
The rows themselves are safe to leave in place, because they are ordinary `jobs`
rows and the upgraded fleet resumes them.

## Shipped migration files are immutable

A migration file's bytes are part of its contract. The runner records a SHA-256
of the file's rendered SQL, comments included, in each database's
`schema_migrations` ledger at apply time. The drift guard then refuses every
future upgrade the moment a bundled file no longer renders to what a database's
ledger recorded. The refusal is deliberate: a changed file means the schema was
built from different SQL than the tree carries, and the runner will not build on
unverified provenance.

If you contribute to TaskQ, never edit, rename, or delete a migration file that
has shipped. Ship the change as a new migration instead. Editing a shipped file
blocks every existing database from upgrading, and the deployed databases cannot
be repaired by restoring the file, because their ledgers hold the other checksum.

The operator case is narrow. A database that applied rewritten bytes carries
those checksums permanently, and no single file can render to two checksums. Two
mechanisms handle it:

- The `_variants/` directory inside `taskq.migrations` bundles the published
  bytes of each amended file, one `.sql` file per vintage. The drift guard
  accepts a ledger checksum that matches the current file or any bundled
  variant, each rendered with the checking database's own schema. A checksum
  that nothing bundled produced is still drift.
- `taskq migrate up --allow-checksum-drift` proceeds past the refusal for a
  database whose ledger refers to SQL that no longer exists anywhere. Every run
  logs the drift as a warning, which is the honest state of that database.

[Deployment](deployment.md) shows how a readiness check treats
sanctioned drift. The [migration notes](upgrading/migrations.md) list the
per-version lock and rollout details.

## Rolling out stored actor defaults

Migration `01.00.58` adds two nullable `actor_config` columns,
`default_priority` and `actor_tags`, so producers do not have to restate an
actor's declared defaults. The `pre` phase adds both columns without a table
rewrite (metadata-only on PostgreSQL 18) and validates one tags-array check;
its lock profile is in the [migration notes](upgrading/migrations.md).

On its own, the migration changes no enqueue behaviour. Both columns start
`NULL`, and `NULL` means *unsynced*: client enqueues keep applying the
`@actor(priority=..., tags=...)` declaration, which is also the default
`TASKQ_ACTOR_DEFAULTS=literal` behaviour. To switch producers to the stored
values:

1. **Roll the workers first.** Each boot syncs the declarations into the rows.
   The first boot over a `NULL` row is silent; a later code change that
   rewrites a non-NULL value logs `actor-config-defaults-change` at WARNING.
2. **Check the rows** with `taskq actor-config list` or `diff`. An unsynced
   column renders `<unsynced>`, distinct from an authoritative `0` or `()`.
3. **Set `TASKQ_ACTOR_DEFAULTS=stored` on producers**, one process at a time.
   A stored `NULL` still falls back to the declaration, so a partially synced
   table is safe while the fleet rolls. See [actor
   defaults](jobs-clients.md#actor-defaults-priority-and-tags).

Server-side fires do not consult that switch. The cron tick, its DST `allof`
twins, and Admin run-now apply a non-NULL stored value unconditionally and fall
back to the declaration when a column is `NULL` (or to `0` / `()` when the host
has no declaration for the actor either). Once a worker has synced the row,
those fires carry the stored priority and tags — including on a standalone Admin
UI host that has no actor registry to project. This is why step 1 comes before
any reliance on the new values.

The two columns are code-owned: no CLI verb writes them, and a boot converges
them from the declaration. To change a stored default, change the declaration
and roll. To back out, set producers back to `literal`. Server-side fires ignore
that switch, so for a durable backout also roll workers back to a release
without the defaults sync and then clear the columns out of band. Clearing them
while workers on this release remain in service is only temporary: a later boot
re-syncs them.

## Detailed notes

Long per-version notes are split by topic:

| Page | Covers |
|---|---|
| [Migration notes](upgrading/migrations.md) | The runner's rules, non-transactional indexes, watching a migration, recovery steps, and the lock profile of each recent migration round. |
| [Breaking changes](upgrading/breaking-changes.md) | Import path moves, API changes that refuse or raise, and configuration that no longer loads. |
| [Behaviour changes](upgrading/behavior-changes.md) | Silent behavior changes, new defaults, log and metric renames, and recent additions. |

## Repairing a run from an older release

The fix below applies to runs whose outer fork runs on the new release. A run
whose outer fork ran on an earlier release, including on an old worker during a
rolling deploy, keeps the old binding until it finishes. Check for those runs
after the roll.

### A map on another fan-out's join: the nested join has one row

A `map_source` placed on another map's or route's join used to get two
`<join>.join` rows: the nested fork's own, and a second one the outbox drain
inserted under `idempotency_key = 'wf:<step_key>'`. Depending on which landed
first, the second row stayed `pending` on a finished run (`taskq flows list`
showed `pending root=succeeded`), ran the join work a second time, or ran before
the nested fork existed. In that last case the run either wedged `running`
forever, or the step after the nested map ran on an empty join and the run
succeeded with a wrong result. The outer fork no longer lists the nested join as
a consumer, so the nested fork writes the only row.

A run whose outer fork ran on an earlier release keeps the old binding and can
still show any of those behaviours. Nothing repairs those rows automatically.
Three read-only queries find them.

The first finds second rows left `pending` on a finished or pruned run:

```sql
SELECT n.id, n.metadata->>'flow_id' AS run_id, n.step_key, r.status AS root_status
FROM jobs n
LEFT JOIN jobs r
  ON r.id = (n.metadata->>'flow_id')::uuid AND r.step_key = '__flow__'
WHERE n.metadata ? 'flow_id'
  AND n.step_key LIKE '%.join.join'
  AND n.idempotency_key = 'wf:' || n.step_key
  AND n.status = 'pending'
  AND (r.id IS NULL OR r.status NOT IN ('pending', 'scheduled', 'running'));
```

`taskq job cancel <id>` is the record-only repair, and it has a cost worth
knowing before you use it. The row goes to `cancelled`, the root keeps its
status, and the run's result does not change. Even so, every surface that
derives the run's status from its rows reports the successful run as `cancelled`
permanently: `taskq flows list`, the headline of `taskq flows status`, and the
admin run page. The maintenance path only re-derives a root that is still
`running`, so nothing reconciles a terminal root from its rows again, and the
status check that a `succeeded` root must derive `complete` keeps flagging the
run.

Remove the row instead. A second row is a pure orphan: no edge row names it as
child or parent, no step-ledger row records a claim for it, and no consumer
belongs to it. The statement below deletes a row only when all of those facts
hold, the row is still `pending` under the drain's own key, and the run it
belongs to is finished or pruned. It never touches a live run's fresh drain row.
A real join row has its source's edge and a claim history, so it can never
match:

```sql
DELETE FROM jobs n
WHERE n.metadata ? 'flow_id'
  AND n.step_key LIKE '%.join.join'
  AND n.idempotency_key = 'wf:' || n.step_key
  AND n.status = 'pending'
  AND NOT EXISTS (
    SELECT 1 FROM jobs r
    WHERE r.id = (n.metadata->>'flow_id')::uuid
      AND r.step_key = '__flow__'
      AND r.status IN ('pending', 'scheduled', 'running')
  )
  AND NOT EXISTS (
    SELECT 1 FROM wf_edge e
    WHERE e.child_id = n.id OR e.parent_id = n.id
  )
  AND NOT EXISTS (
    SELECT 1 FROM wf_step_ledger l
    WHERE l.job_id = n.id
  );
```

The run's rows then derive `complete` under its `succeeded` root, so the root's
status, the run's result, and every rows-derived surface agree. Re-run the first
query to confirm it no longer selects the run.

The second query finds second rows that ran before the nested fork and were then
adopted by it:

```sql
SELECT n.id, n.metadata->>'flow_id' AS run_id, n.step_key, n.deps_pending,
       r.status AS root_status
FROM jobs n
LEFT JOIN jobs r
  ON r.id = (n.metadata->>'flow_id')::uuid AND r.step_key = '__flow__'
WHERE n.metadata ? 'flow_id'
  AND n.step_key LIKE '%.join.join'
  AND n.idempotency_key = 'wf:' || n.step_key
  AND n.status = 'succeeded'
  AND n.deps_pending > 0;
```

The row is `succeeded` with `deps_pending > 0` because the nested fork adopted
it after it had already run, so its children's count never drains. If
`root_status` is `running`, the run is wedged: stop it with `taskq flows cancel
<run_id>`. If it is `succeeded`, the step after the nested map ran on an empty
join, so treat that run's result as suspect and re-run it. If it is `failed` or
`cancelled` (a run you stopped with `taskq flows cancel` stays on the list), the
run ended without a result, so re-run it if you still need one.

A second row that ran while the nested fork's children were still running is
harmless when the nested map is the last fan-out: the run ends with two
`succeeded` rows and the right result, and nothing needs repair. It is not
harmless when another map sits on the nested map's join, at three levels or
more. The second row forks that map again with no items, so the step after it
can run on an empty join, and the real nested join's own fork then fails on a
duplicate `wf_edge` row. The third query finds those runs:

```sql
SELECT n.id, n.metadata->>'flow_id' AS run_id, n.step_key, n.status,
       r.status AS root_status
FROM jobs n
LEFT JOIN jobs r
  ON r.id = (n.metadata->>'flow_id')::uuid AND r.step_key = '__flow__'
WHERE n.metadata ? 'flow_id'
  AND n.step_key LIKE '%.join.join'
  AND n.idempotency_key = 'wf:' || n.step_key
  AND n.status NOT IN ('pending', 'cancelled')
  AND EXISTS (
    SELECT 1 FROM jobs f
    WHERE f.metadata->>'flow_id' = n.metadata->>'flow_id'
      AND f.step_key = n.step_key
      AND f.id <> n.id
  )
  AND EXISTS (
    SELECT 1 FROM jobs m
    WHERE m.metadata->>'flow_id' = n.metadata->>'flow_id'
      AND m.step_key = n.step_key || '.join'
  );
```

If `root_status` is `running`, stop the run with `taskq flows cancel <run_id>`,
and it stays on the list. Whatever its status, treat the run's result as suspect
and re-run it.

A fourth case is not a repair case, so none of the queries selects it. If the
drain's second row had already run, or was still running, when the nested fork
reached it, the fork refuses to adopt it and writes its own row. The run then
completes with the right result, and the leftover row sits `succeeded` with
`deps_pending = 0`: stray data rather than a wrong answer, invisible to the
three queries above because a never-adopted row keeps `deps_pending = 0`. The
refusal is recorded as a `wf-fork-join-adoption-skipped` log event naming the
run, the step key, and the leftover row.
