# Migration notes

This page covers how the migration runner applies a schema change, which
migrations cannot run inside a transaction, how to watch a run, how to recover
when one fails, and the lock profile of each recent migration round.

Run `taskq migrate status` before you apply anything. It lists every discovered
migration, whether it has been applied, which ones run without a transaction, and
any invalid indexes in the schema.

`taskq migrate up` is safe to call from a shared application entrypoint: after
the normal environment and `.env` settings cascade, it prints a skip message and
exits successfully when no PostgreSQL DSN was explicitly configured, rather
than dialing the shipped localhost default. When a DSN is configured, migration
connection or authentication failures remain errors; the command does not turn
an unavailable database into a successful skip. `taskq migrate status` is a
diagnostic command and does not use this skip behavior. Configure its direct
DSN explicitly; without one, it may attempt the shipped localhost default and
reports a connection error if that target is unavailable.

## How the runner applies a migration

The runner discovers the `*.sql` files bundled under `taskq.migrations`, ordered
by version with `pre` before `post` (`{ver}_{nn}_{pre|post}_{description}.sql`),
and applies any migration not already recorded in `{schema}.schema_migrations`.
After each successful apply it records a SHA-256 checksum of the rendered SQL.

- **The ledger decides.** `taskq migrate up` is idempotent: recorded migrations
  are skipped, so re-running after a failure retries only what did not record.
- **The checksum is binding.** A recorded checksum that no longer matches the
  bundled bytes, in any variant, refuses the run. See [shipped migration files
  are immutable](../upgrading.md).
- **Phases order a rolling deploy.** `pre` migrations are additive and safe
  while old workers still run. `post` migrations are applied once, by hand,
  after the last worker is on the new release.
- **One applier at a time.** Concurrent appliers serialize on a non-blocking
  `pg_try_advisory_lock` poll loop, so a waiting migrator sits `idle` with no
  open transaction or snapshot. That avoids `WaitForOlderSnapshots` deadlocks.
- **Lock waits are bounded.** Every transactional migration runs under
  `SET LOCAL lock_timeout` of `ddl_lock_timeout`, 30 seconds by default. See
  [the lock-timeout failure](../upgrading.md).

## Non-transactional migrations

By default every migration file runs inside its own transaction, so a failure
rolls the whole file back. PostgreSQL forbids some statements inside a
transaction block, notably `CREATE INDEX CONCURRENTLY` and `DROP INDEX
CONCURRENTLY`, which are the only forms that build or drop an index without
blocking writes on the table. On hot tables such as `jobs` and `job_events`, a
plain `CREATE INDEX` takes a `SHARE` lock that blocks `INSERT`, `UPDATE`, and
`DELETE` for the duration of a full-table scan and stalls the worker fleet.

A migration file opts out of the transaction wrapper with a leading
`-- taskq:no-transaction` comment:

```sql
-- taskq:no-transaction
CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_queue_idx
    ON "{schema}".jobs (queue);
```

If a concurrent index migration may target a TimescaleDB hypertable or a native
PostgreSQL partitioned table, both of which reject `CONCURRENTLY`, opt into the
blocking fallback in the leading comment block:

```sql
-- taskq:no-transaction
-- taskq:hypertable-fallback=blocking
CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_archive_actor_idx
    ON "{schema}".jobs_archive (actor);
```

Without `-- taskq:hypertable-fallback=blocking`, targeting a hypertable or
partitioned table fails closed before any DDL runs, with
`HypertableConcurrentIndexError`. With it, a single-statement `CREATE INDEX
CONCURRENTLY IF NOT EXISTS` still runs a true non-blocking build on vanilla
PostgreSQL tables, while hypertables and partitioned tables log
`migration-concurrently-downgraded` and run a lock-bounded transactional plain
`CREATE INDEX`. That downgraded run records the identical ledger checksum and
`use_transaction = false`, and rolls back cleanly if a lock timeout aborts the
build.

For a multi-statement `DROP INDEX CONCURRENTLY` file that mixes hypertable or
partitioned-table indexes with regular-table drops, opting into
`-- taskq:hypertable-fallback=blocking` downgrades the whole file to one
lock-bounded transactional plain `DROP INDEX` block, so all drops succeed or
roll back together.

The runner executes a `-- taskq:no-transaction` file statement by statement,
each in its own implicit transaction. This matches Alembic's `autocommit_block`
and Rails' `disable_ddl_transaction!`.

Rules and protections:

- **The migration must be idempotent and re-runnable.** Nothing rolls back on
  autocommit statements. If one fails, earlier statements stay applied and the
  migration is not recorded in `schema_migrations`, so the next `migrate up`
  re-executes the file. When a hypertable or partitioned fallback downgrades to
  a transactional block, that transaction rolls back on failure and reports
  `rolled_back = true`.
- **The runner recovers invalid indexes and verifies the result.** Before running
  `CREATE [UNIQUE] INDEX CONCURRENTLY IF NOT EXISTS`, it inspects `pg_class` and
  `pg_index`:
  - For a single-statement create, an already-valid index on the target table is
    preserved untouched, with the same `pg_class.oid` and never dropped.
  - For a legacy two-statement `DROP INDEX CONCURRENTLY IF EXISTS ...; CREATE
    INDEX CONCURRENTLY IF NOT EXISTS ...` pair, an absent or invalid index is
    dropped and rebuilt cleanly, while an already-valid target index fails
    closed before any DDL runs (`ValueError`), because a combined drop and
    create cannot safely tell "preserve a pre-built index" from "redefine it".
  - For any concurrent create, an in-flight build in
    `pg_stat_progress_create_index` fails closed before any DDL, so the runner
    never drops another session's live build. An orphaned invalid index on the
    target table is logged (`migration-dropping-invalid-index`) and dropped
    before the rebuild. A same-named index on a different table, or a non-index
    relation with that name, fails loudly before anything is dropped.
  - After the build completes, the runner verifies `indisvalid AND indisready
    AND indislive` in a fresh catalog read, raising
    `InvalidIndexAfterMigrationError` if not, and records `schema_migrations` in
    the same transaction.
- **Pre-execution guards.** Transaction-control statements (`BEGIN`, `COMMIT`,
  `ROLLBACK`, `SAVEPOINT`, `SET LOCAL`, `SET TRANSACTION`) and unsafe concurrent
  index definitions are rejected before any statement executes. Unsafe means
  unnamed, missing `IF NOT EXISTS`, `ON ONLY`, the wrong schema, or more than
  one concurrent create in one file. The statement splitter assumes the server
  default `standard_conforming_strings=on`.
- **The caller-transaction check fails fast.** Calling `apply_pending` inside an
  open caller-owned transaction, when any pending migration carries
  `-- taskq:no-transaction`, raises `ValueError` before running any migration or
  writing the ledger.

**Recovering a frozen migration.** A migration can freeze when the process dies
after a concurrent build finished but before its `schema_migrations` row was
recorded, or when someone pre-built the index out of band. Inspect the index,
confirm it is safe to recreate, drop it online, and re-run:

```sql
SELECT pg_get_indexdef('"<schema>"."<index>"'::regclass);
DROP INDEX CONCURRENTLY "<schema>"."<index>";
```

Then `taskq migrate up` rebuilds the index and records the ledger row cleanly.
Do not edit a shipped migration, and do not hand-edit `schema_migrations`.

**If you author migrations**, use a single-statement `CREATE INDEX CONCURRENTLY
IF NOT EXISTS` for a new index, or replace an existing index definition through
separate migrations: a new index name in one, a separate drop in another.

**What operators can see.** `taskq migrate status` annotates non-transactional
migrations with `(no transaction)` and lists any invalid indexes in the schema.
The `{schema}.schema_migrations` ledger records each file's declared mode in its
`use_transaction` column, where `false` means the file declares
`-- taskq:no-transaction`. A hypertable or partitioned-table blocking fallback
still records `use_transaction = false`, to keep ledger and checksum parity with
regular-table runs. To tell whether a particular execution actually ran
transactionally, read the `migration-concurrently-downgraded` warning event and
the branch-aware failure state (`MigrationLockTimeoutError.rolled_back` and
`ApplyFailureDiagnosis.ran_in_transaction`). The runner adds the column when it
records the next migration, so an upgraded deployment needs no manual step, and
rows applied before the column existed read `true`.

Shipped migrations `01.00.00` through `01.00.52` stay byte-identical for ledger
checksum stability; only the four shipped `DROP INDEX CONCURRENTLY` migrations in
that history carry `-- taskq:no-transaction`. Their header comments say that no
`lock_timeout` applies to no-transaction files, and the current runner
supersedes that: regular-table `CONCURRENTLY` index statements apply
`ddl_lock_timeout` (default 30 seconds), and `--ddl-lock-timeout 0` requests an
unlimited wait. For older transactional `CREATE INDEX` migrations on large
tables, pre-building the index with `CREATE INDEX CONCURRENTLY` out of band still
works seamlessly through `IF NOT EXISTS`.

## Watching a migration run

Before the first statement of every migration it actually executes, the runner
emits a structured INFO event on the `taskq.migrate` logger:

| Field | Meaning |
|---|---|
| `key` | Ledger identity, `{version}:{phase}` |
| `filename` | The migration file now running |
| `schema` | The schema being migrated |
| `phase` | `pre` or `post` |
| `transactional` | The file's declared mode, `Migration.use_transaction`, the same value the ledger records. For the effective runtime mode of a hypertable or partitioned fallback, read `migration-concurrently-downgraded` and `ApplyFailureDiagnosis.ran_in_transaction`. |

Example stderr output with `TASKQ_LOG_FORMAT=console`, one unwrapped line per
event:

```text
2026-12-09T09:14:02.123456Z [info     ] migration-starting             [taskq.migrate] filename=01.00.53_01_pre_dead_letter_isolated_poison_classes.sql key=01.00.53_01:pre phase=pre schema=taskq transactional=True
```

The event fires for every migration that enters execution, transactional and
non-transactional alike. It never fires for a migration that is already applied
or excluded by `--phase`, `--target`, or `--max-steps`, and never for a file
refused by a pre-execution guard. Because `migration-starting` is emitted before
`on_migration_start` runs, a raising callback still leaves the start line in the
stream even though that migration's SQL never runs.

The event is deliberately unclassified for `TASKQ_LOG_EVENTS_LEVEL`, like
`migration-concurrent-index-started`, so `TASKQ_LOG_EVENTS_LEVEL=warning` and
`off` preserve it. The independent root log-level gate still applies:
`TASKQ_LOG_LEVEL=WARNING` drops INFO events, including this one. With INFO
enabled, a deploy that dies mid-migration leaves the name of the running
migration as the last line in the stream.

Programmatic callers can hook the same point synchronously by passing
`on_migration_start=` to `apply_pending` or `apply_pending_locked`. The hook
receives the `Migration` about to run, after the `migration-starting` line and
before its first statement. It must be fast and nonblocking: it is a plain
synchronous callback for recording progress or emitting a metric, not a place to
await I/O or offload work. If it raises, the run stops with
`MigrationStartCallbackError`, public on `taskq.migrate`. The error's
`.migration` identifies the affected migration, and its message states that no
SQL ran for it. Migrations applied earlier in the same run stay applied, and the
cause chain is preserved on `__cause__`. `apply_pending_locked` lets that error
escape instead of converting it to the startup `migration failed` report, and
still closes an owned connection and releases the advisory lock.

Long concurrent builds can be monitored through `pg_stat_progress_create_index`
and the runner's structured events. `taskq migrate up` configures structured
logging on stderr at `TASKQ_LOG_LEVEL`, default `INFO`, and emits
`migration-concurrent-index-started` and `migration-concurrent-index-completed`
at INFO, `migration-concurrent-index-failed` at WARNING with error context, and
`migration-advisory-lock-waiting` when contended.

## Recovering from a failed migration

### Transactional migration

The whole file rolled back automatically, so the schema is exactly as it was
before the attempt. Fix the cause of the error, then re-run `taskq migrate up`.

### The migration gave up waiting for a table lock

The migration rolled back and nothing was applied. Each transactional migration
waits at most `ddl_lock_timeout`, 30 seconds by default, and then fails with
`MigrationLockTimeoutError`, naming the migration, the bound, and the remedy.
Find the lock holder in `pg_stat_activity` and `pg_locks`, end it or wait for it,
then re-run. To wait longer, pass `--ddl-lock-timeout SECS`, or `0` to wait
indefinitely. The [upgrading guide](../upgrading.md)
covers why the wait is bounded and what the bound does and does not interrupt.

### Non-transactional migration

Nothing rolls back. Statements before the failure remain applied, and the
migration is not recorded. Re-run `taskq migrate up`: the migration is
idempotent, and both `taskq migrate status` and the failure report list any
invalid indexes an interrupted attempt left behind. On the re-run, the runner
drops invalid indexes on the target table before rebuilding and preserves any
already-valid index.

Pin `taskq-py` back to the previous version only if the migration SQL itself is
wrong and you need time to ship a correction.

### A migration applied successfully but broke older workers

This is the case a backup is for: the migration succeeded, but not-yet-upgraded
workers cannot run against the new schema. Stop the workers pointed at the
affected schema, restore the pre-migration backup, and pin `taskq-py` back until
every worker is upgraded.

### Rolling back with live workflows: the quarantine step

A code rollback, pinning `taskq-py` back to a pre-workflows version while
workflow rows are live, is not workflow-safe unless the workflow queues are
quarantined first. The v1 workers' dispatch will claim workflow rows whose
`(actor, queue)` collides with their own registry, and those processes never
imported the workflow definitions, so the claimed row parks at the snooze
cadence as actor-not-found: budget-free, unrunnable, and wedging the run for as
long as the v1 fleet keeps claiming it.

Before pinning workers back, stop or move the workers that would claim the
workflow cohorts, or exclude the workflows' queues from the v1 fleet's
subscription list (`TASKQ_QUEUES`). The rows are safe to leave in place: they are
ordinary `jobs` rows, and the upgraded fleet resumes them.

## Migration notes by version

These notes describe the lock profile and the rollout order for each recent
round. Apply `pre` migrations before rolling workers, and `post` migrations once
the fleet is uniform unless a note says otherwise.

### Verifying a pre-built index

`CREATE INDEX IF NOT EXISTS` matches by name only, so a hand-built index with a
different definition is kept and the migration believes it built what the engine
needs. Before a round that pre-builds indexes, compare each index against the
migration file, which is the source of truth:

```sql
SELECT c.relname, pg_get_indexdef(i.indexrelid) AS definition, i.indisvalid
FROM pg_index i
JOIN pg_class c ON c.oid = i.indexrelid
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = '{schema}'
  AND c.relname IN ('{index_name}', '{index_name_2}')
ORDER BY c.relname;
```

A missing index, an index with `indisvalid = false`, and an index whose definition
differs all need to be built or rebuilt, with `DROP INDEX CONCURRENTLY` then
`CREATE INDEX CONCURRENTLY`, before the migration runs.

### Workflow run-scoped strict reservations (workflow schema 3)

`run_reservations=` ships with no migration. The seats reuse `reservation_slots`
as nullable-lease rows, and the run's rows only gain a new
`required_worker_schema` minimum. What changes is the worker contract: a worker
that predates this release ignores `root.metadata.run_reservations` entirely, so
a guarded run it claimed would execute with no exclusion at all.

The minimum is physical, and the rollout is workers first:

1. Upgrade every worker that serves a guarded workflow's queues. A worker's boot
   stamps its capability into its own `workers` row
   (`metadata.workflow_execution_schema`), and the claim trigger refuses a
   workflow row whose `required_worker_schema` is above the claimant's.
2. Wait until no pre-upgrade worker claims those queues, reading each worker
   row's `metadata.workflow_execution_schema` from the database. Until then,
   guarded runs are simply not claimable: their rows stay `pending` and the
   stranded-work detectors surface them. That is the fail-closed outcome, not a
   fault.
3. Only then create guarded runs.

Do not repair a waiting run by manufacturing worker metadata or relaxing
`required_worker_schema`: both hand-edit the fence that keeps an old worker out.

Two behavior notes apply to the same upgrade. The in-process driver refuses
guarded runs: `FlowRunner.drive(execute=True)` and the packaged `run(...,
execute=True)` raise `WorkflowWorkerCapabilityError` for a run that declares
`run_reservations`, because the direct path cannot honor the fleet's admission
gate. Drive such a run with `execute=False` behind real workers. Ordinary runs
keep driving directly. Also, `ctx.spawn_flow` raises
`RunReservationAncestorConflictError` when a child would acquire a bucket a live
ancestor already holds, and the same class fails a child node at run time when
its bucket only resolves while the ancestor holds it. Check the workflow's
declarations rather than retrying the run.

### Workflow terminal effects and run incarnation (01.00.38 and 01.00.41)

Apply all three `pre` files, in this order, before deploying authors or workers
that declare `RetrySpec.on_exhaustion`:

1. `01.00.38_01_pre_wf_worker_capability.sql` adds the nullable
   `required_worker_schema` column on `jobs` and `jobs_archive` plus the claim
   trigger. Every effect-producing root's create transaction names this column,
   so it must exist before such a run is created.
2. `01.00.41_01_pre_wf_run_epoch.sql` adds nullable, legacy-compatible root
   `run_epoch` storage. New roots begin at 1, and only an explicit locked reopen
   advances it.
3. `01.00.41_02_pre_wf_terminal_effect_intents.sql` adds the stable physical
   intent arbiter.

Existing rows keep NULL epochs and requirements, and existing outbox rows are
unchanged. Applying the two `01.00.41` files without `01.00.38_01` fails at
`FlowRunner.create_flow()` with `column "required_worker_schema" of relation
"jobs" does not exist`, because the create path stamps the requirement on the
root and its rows.

Guarded effect-producing workflows stamp the worker schema requirement and
refuse direct in-process execution. Upgrade every fleet worker serving their
queues before creating such runs. A missing or insufficient boot capability
fails at the claim trigger before body execution. Do not manufacture worker
metadata or treat queue membership as an upgrade assertion.

### Slot-free emit backpressure and the per-claim ledger (01.00.42_01)

Apply `01.00.42_01_pre_wf_step_ledger_claim_epoch.sql` after the `01.00.38` and
`01.00.41` files, and before the corrected bounded-emit and executor binaries.
It installs the derived-capacity intent and rotation records, the exact-park
guard and indexes, and the claim-epoch arbiter in one migration transaction.

Storage: one `wf_emit_capacity` row per bounded run, plus one singleton rotation
row for the whole schema. The run's own retention deletes its record, and only
when the run's root is terminal-aged and no live node of the run still exists.

Operational ceilings are fixed and not caller-tunable:

- A flow drain commits at most 200 winning promotions and notifications per
  transaction, and a full chunk continues into a fresh one.
- The global pending-intent selection reads at most 100 distinct flows per pass
  under a persistent rotation cursor.
- The normal event wake target is under one second from the committing
  terminal's database commit to the woken source's next claim, on a competent
  fleet with a supported session `LISTEN` configuration. Crash and
  notification-loss recovery is bounded by the leader lease, the maintenance
  interval, and ordinary dispatch, never by a time guarantee on a stalled
  database.

The migration's lock profile is one transaction, with the cross-table order
`wf_step_ledger` before `jobs`:

- On `wf_step_ledger`: `ADD COLUMN claim_epoch` takes `ACCESS EXCLUSIVE` for a
  metadata-only change; the arbiter rebuild's `DROP INDEX` takes
  `ACCESS EXCLUSIVE` (subsumed by the lock already held); the non-concurrent
  replacement `CREATE UNIQUE INDEX` takes `SHARE`, which is the stop-accepting
  window on a populated ledger; and `COMMENT ON COLUMN` takes `SHARE UPDATE
  EXCLUSIVE`.
- On `jobs`: the non-concurrent `jobs_wf_emit_park_idx` build takes `SHARE`, so
  writes block and reads proceed. The guard trigger install, last, takes
  `SHARE ROW EXCLUSIVE`, again blocking writes while reads proceed. That grant is
  immediate against writers, because every conflicting mode also conflicts with
  the `SHARE` already held, but it can queue behind a concurrent reader holding
  `SHARE` on `jobs`. The jobs-side outage is one write-block window from `SHARE`
  acquisition through commit, and ordinary `SELECT`s proceed throughout.

Drain the producer first, which means stopping new bounded-flow production and
emission, then drain every writer role: old maintenance leaders, direct
producers and runners, executors, and cancel-serving binaries. Wait for every
in-flight `jobs` and `wf_step_ledger` application transaction to finish, then
close or prove idle the old writer pools. A residual writer using the opposite
lock order can deadlock against the file's `wf_step_ledger` to `jobs` order, and
PostgreSQL's choice of victim is nondeterministic (SQLSTATE `40P01`). Either the
migration aborts, in which case rollback is fail-closed with no migration record
and you re-apply after completing the drain, or the residual writer aborts, in
which case it rolls back and retries its whole transaction. Never reorder locks
or blindly retry a failed apply.

### Widened record identity: `map_index` as bigint (01.00.42_02)

`01.00.42_02_post_wf_map_index_bigint.sql` is a `post` file. It widens
`map_index` from `smallint` to `bigint` on all five identity columns (`jobs`,
`jobs_archive`, `wf_step_ledger`, `wf_outbox`, `wf_signals`) and recreates the
two identity arbiters in the same transaction: `wf_step_ledger_claim_uniq` on
`(flow_id, step_key, COALESCE(map_index, -1), attempt, claim_epoch)` and
`wf_signals_hold_identity_uniq` on `(workflow_id, node_key, signal_name,
COALESCE(map_index, -1), hold_epoch)` where the hold is unresolved.

Apply it only after every process that can emit, finalize, directly drive, or
lead workflow maintenance runs the release with the bigint binds and the
schema-derived identity gate. An older binary's explicit `smallint` binds cannot
finalize, memoize, count, fence, collect, or drain a high identity, and an old
elected leader's `smallint[]` outbox bind rejects the whole drain batch. Do not
assume old workers are safe above 32767. Until this `post` file applies, the new
gate still refuses identities above 32767 on the old schema, so a mixed old and
new wave is supported only inside that window.

Each `ALTER COLUMN ... TYPE bigint` takes `ACCESS EXCLUSIVE` and rewrites its
table, rebuilding every index on it, including unrelated ones. The single
migration transaction holds every acquired lock until commit, so all five tables
block reads and writes for their rewrite and for every later statement in the
file. `ddl_lock_timeout` bounds lock acquisition only. Plan an operator-approved
maintenance window sized from `jobs`, `jobs_archive`, and `wf_step_ledger`.
Existing `smallint` values and NULLs are already in range and need no backfill.

Diagnostics you may see:

- On a pre-`post` schema, a candidate identity above 32767 raises
  `MapIndexExhaustedError`.
- A candidate above 32767 against a schema whose five columns are mixed,
  missing, `NOT NULL`, or of an unsupported type raises `MapIndexSchemaError`
  before any row is written. That is a deployment error.
- An ordinary unbounded page at or below 32767 takes the no-catalog-read path,
  so it writes rather than detecting a broken column set. Inspect the five
  columns yourself before relying on low-identity writes against a schema you
  have not verified.
- Unbounded is the explicit opt-out (`max_in_flight=None`). Bounded emit is the
  default, and both of its paths re-read the five columns on every call, so a
  bounded low page refuses a broken set with `WorkflowWorkerCapabilityError`
  before any write.
- A hand-run `ALTER` that widened the column without recreating the claim
  arbiter leaves the stored `int4` coercion in place; the ledger's `ON CONFLICT`
  then fails with PostgreSQL `42P10`, and the bounded-emit preflight refuses
  with a remedy naming this file.

### Chain-barrier indexes build under a write-blocking lock (01.00.45)

`01.00.45_01` through `01.00.45_04` are `pre` files that build four partial
indexes on `jobs`: `jobs_wf_chain_barrier_idx`, `jobs_wf_chain_barrier_walk_idx`,
`jobs_wf_active_step_idx`, and `jobs_wf_static_step_idx`. Each file holds
nothing but its own build, so exactly one `CREATE INDEX` runs per migration
transaction and takes a `SHARE` lock on `jobs`. That blocks every insert, update,
and delete, which means the whole worker fleet, for one table scan and never for
the sum of four.

On a large `jobs` table, pre-build them concurrently so the migration finds them
already present:

```sql
CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_wf_chain_barrier_idx
    ON "{schema}".jobs (((metadata->>'flow_id')::uuid), id)
    WHERE status = 'pending'
      AND deps_pending > 0
      AND metadata @> '{"blocking_reason": "chain_barrier"}'::jsonb;
CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_wf_chain_barrier_walk_idx
    ON "{schema}".jobs (id) INCLUDE (created_at)
    WHERE status = 'pending'
      AND deps_pending > 0
      AND metadata @> '{"blocking_reason": "chain_barrier"}'::jsonb;
CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_wf_active_step_idx
    ON "{schema}".jobs (((metadata->>'flow_id')::uuid), step_key, id)
    WHERE status IN ('pending', 'scheduled', 'running')
      AND step_key IS NOT NULL
      AND metadata ? 'flow_id';
CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_wf_static_step_idx
    ON "{schema}".jobs (((metadata->>'flow_id')::uuid), step_key, id)
    WHERE map_index IS NULL
      AND step_key IS NOT NULL
      AND metadata ? 'flow_id';
```

`CREATE INDEX IF NOT EXISTS` matches by name only, so a pre-built index whose
definition differs, by a different expression or partial predicate, is kept
silently. Verify the definitions and validity before running `taskq migrate up
--phase pre`, as [verifying a pre-built index](#verifying-a-pre-built-index)
describes, and drop and rebuild anything invalid or different. An interrupted
`CREATE INDEX CONCURRENTLY` leaves an invalid index with the right name, which
`IF NOT EXISTS` accepts the same way.

`taskq migrate up` reports invalid indexes only for a failed non-transactional
migration, because a file that fails inside its own transaction rolls back
entirely. This inventory read, not the migrate output, is what proves a fleet
that pre-built its indexes by hand is ready.

### Workflow indexes build under a write-blocking lock (01.00.46)

`01.00.46_01` through `01.00.46_04` are `pre` files that build four partial
indexes on `jobs`, one per file, each scoped to workflow root rows only
(`step_key = '__flow__'`). Vanilla jobs and workflow step, map, and chain nodes
carry zero entries and zero write amplification.

| File | Index | What it serves |
|---|---|---|
| `01.00.46_01_pre_wf_active_roots_scope_index.sql` | `jobs_wf_active_roots_scope_idx` on `(idempotency_scope)` where the root is active | The `max_active_runs` admission count, taken under the workflow's advisory lock on the producer's hot path |
| `01.00.46_02_pre_wf_root_identity_index.sql` | `jobs_wf_root_identity_idx` on `(idempotency_scope, identity_key, created_at DESC, id)` including `(status, required_worker_schema)` | The `unique_for` window preflight, which turns the window into an index range condition |
| `01.00.46_03_pre_wf_on_terminal_pending_index.sql` | `jobs_wf_on_terminal_pending_idx` on `(finished_at, id)` where the root is terminal and its hook is unsettled | The `on_terminal` settlement backstop and the retention hold-back |
| `01.00.46_04_pre_wf_on_terminal_pending_status_index.sql` | `jobs_wf_on_terminal_pending_status_idx` on `(status, finished_at, id)` over the same unsettled population | The per-status slices of the hook-backlog gauges every worker samples |

The four are pure additions over existing columns: no `ALTER TABLE`, no row
rewrite, no backfill. Each file holds nothing but its own build, so exactly one
`CREATE INDEX` runs per migration transaction under a `SHARE` lock on `jobs`,
blocking writes for one build and never for the sum of four.

On a large `jobs` table, pre-build them concurrently so each file becomes a
no-op:

```sql
CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_wf_active_roots_scope_idx
    ON "{schema}".jobs (idempotency_scope)
    WHERE step_key = '__flow__'
      AND status IN ('pending', 'scheduled', 'running');
CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_wf_root_identity_idx
    ON "{schema}".jobs (idempotency_scope, identity_key, created_at DESC, id)
    INCLUDE (status, required_worker_schema)
    WHERE step_key = '__flow__'
      AND identity_key IS NOT NULL;
CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_wf_on_terminal_pending_idx
    ON "{schema}".jobs (finished_at, id)
    WHERE step_key = '__flow__'
      AND status IN ('succeeded', 'failed', 'cancelled', 'crashed', 'abandoned')
      AND metadata @> '{"wf_on_terminal_pending":true}'::jsonb;
CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_wf_on_terminal_pending_status_idx
    ON "{schema}".jobs (status, finished_at, id)
    WHERE step_key = '__flow__'
      AND status IN ('succeeded', 'failed', 'cancelled', 'crashed', 'abandoned')
      AND metadata @> '{"wf_on_terminal_pending":true}'::jsonb;
```

Check validity and definition before applying, as [verifying a pre-built
index](#verifying-a-pre-built-index) describes, and drop and rebuild any missing,
invalid, or definitionally different index first.

### Insert wakes fire only for claimable rows (01.00.47)

`01.00.47_01_pre_notify_job_insert_filter.sql` replaces `notify_job_insert()`, so
an insert into `jobs` notifies the schema wake channel only when the new row is
claimable right now: `status = 'pending'`, `deps_pending = 0`, and `step_key IS
DISTINCT FROM '__flow__'`. Before it, every pending insert woke its queue,
including dependency-blocked rows and the workflow run's `__flow__` root, which
no worker can claim, so creating a workflow graph woke every worker serving the
queues of its blocked steps and roots. Each of those wakes bought a claim round
that returned zero rows.

The channel and payload are unchanged. No claimability is lost, because the
trigger is `AFTER INSERT` and never saw the updates that clear `deps_pending`.
Rows that become claimable by update keep the wake sources they had before:
scheduled promotion, lock reclaim, operator retry, and chain-barrier release
notify their own queues, while workflow join decrements and re-queues were already
left to the owning worker's slot-freed loop and every worker's fallback poll.

The migration is a lock-free `CREATE OR REPLACE FUNCTION`, a catalog-only update
on `pg_proc`, so it takes no lock on `jobs` and the fleet keeps inserting while
it applies. The trigger, its `WHEN` clause, and the invoker-rights contract are
untouched. Workers refuse to boot with a pending `pre` migration, so no new
worker runs against the old function.

### Dead-letter table, triggers, and retention (01.00.48)

`01.00.48_01_pre_dead_letter_entries.sql` creates
`{schema}.dead_letter_entries`, and `01.00.48_02_pre_dead_letter_trigger.sql`
installs two row triggers on `{schema}.jobs`. Both are `pre` migrations: apply
them before the roll. The round alters nothing on `jobs` and has no `post` phase.

An entry is one row per unresolved terminal-failure episode: the source job's id
and attempt, its actor, queue, and error class, an `owner_kind` (`vanilla` or
`workflow_node`), the `flow_id` and `step_key` of a workflow node, a
`has_batch_id` flag, and the structural `dlq_reason` (`poison`, then
`deadline_exceeded`, `crashed`, `non_retryable`, `retries_exhausted`, `failed`,
first match wins). It is a reference, not a copy: the payload, traceback, and
result stay in the job row, so there is one source of truth for job data. A
partial unique index keeps one open entry per source. A failure after an
operator retry opens a fresh episode, and the retry itself closes the old one as
`source_reopened`.

Triggers exist because every terminal writer in the release, and every binary of
the previous release still running during the roll, writes `jobs` directly.
Capturing at the table is the only layer that sees all of them, and it keeps the
capture atomic with the status change it describes. So this round needs no
capability fence and no two-stage rollout: an old worker's failed job opens an
episode that the new CLI, Admin UI, and `JobsClient` can read, and the old worker
ignores the table.

The new table is a plain rowstore table, deliberately not a Timescale
hypertable, so `TASKQ_TIMESCALEDB_HYPERTABLES=true` still converts only
`job_events`, `jobs_archive`, and `job_attempts_archive`. Its six indexes are
built on that brand-new relation, so no existing row is rewritten or scanned,
and nothing locks `jobs`. Installing the two triggers is a catalog write:
`CREATE TRIGGER` takes a brief lock on `jobs` that neither scans nor rewrites it.
After commit, each captured transition into `failed` or `crashed` costs one
extra insert.

The round also brings:

- `taskq dlq list`, `show`, `redrive`, and `discard`
  ([CLI](../cli.md)), the five dead-letter methods on `JobsClient` and
  `TaskQ` ([clients](../jobs-clients.md)), and the Admin UI's
  `/dead-letters` pages ([admin UI](../admin-ui.md)).
- `TASKQ_DLQ_CLOSED_RETENTION_PERIOD`, default 90 days. The leader's `dlq_prune`
  sweep deletes closed episodes older than it in bounded committed batches. Open
  episodes are never age-deleted, and `0` disables the sweep
  ([configuration](../configuration.md)). A later round narrows
  what "closed" means; see the `01.00.52` notes below.
- `TASKQ_ADMIN_UI_ALLOW_DLQ_REDRIVE`, default `false`, the second gate the Admin
  UI's redrive routes need on top of `TASKQ_ADMIN_ACTIONS_ENABLED`. Discard stays
  on the actions gate alone because it never runs work. The audit vocabulary
  gains `dlq.redrive` and `dlq.discard` with target type `dead_letter`, and no
  existing action value changed.
- Two gauges (`taskq.jobs.dead_letter_depth` and
  `taskq.jobs.dead_letter_oldest_age_seconds`) and the bundled alerts
  `TaskQDeadLetterDepthHigh` and `TaskQDeadLetterAgeHigh`. Import the updated rule
  files. `TaskQSweepTimeouts` also gains the `dead_letter` sampler name and the
  `dlq_prune` sweep name.

If the round has not landed, the new binary degrades instead of crashing, but
one alert reports it. The leader's DLQ gauge sampler fails each tick, clears both
gauges, and counts
`taskq.maintenance_leader.sweep_timeouts{sweep_name="dead_letter"}`, so
`TaskQSweepTimeouts` fires for as long as the table is missing. The `dlq_prune`
sweep tolerates the missing table with a per-tick warning, and `/dead-letters`
renders a "not installed" notice instead of a 500. Capture cannot backfill: a
failure recorded before the trigger existed has no episode, and its `jobs` row
remains the record. Apply the round before rolling the workers to keep the alert
quiet.

### Run-level terminal hook (workflow schema 4)

`on_terminal=`, a workflow's run-level terminal hook, requires no table change.
The hook reuses `wf_outbox`, the run-epoch column, and the existing terminal
effect arbiter, and the release only adds the four `01.00.46` indexes above.
What changes is the worker and leader contract:

- A run that declares a hook stamps `required_worker_schema = 4` on its root and
  graph rows, and the claim trigger refuses those rows to any worker whose boot
  capability is below 4. A schema-3 worker, the `run_reservations` minimum,
  cannot claim them.
- The retention hold-back that protects an unsettled root, and the isolated
  `wf_terminal_hook_settle` leader sweep that recovers it, exist only in a leader
  running this release or later.

The rollout is two-stage, fleet first. Apply the `01.00.46` `pre` migrations
before either stage. They are additive, but each ordinary build blocks writes on
`jobs`, so on a large or live table use the concurrent pre-build path above
rather than treating the migration as non-blocking.

1. Deploy schema-4-capable workers and leaders everywhere: every process that can
   claim a workflow row, and every process that can be elected maintenance
   leader. The leader matters as much as the workers, because it owns the
   settlement backstop, the outbox drain, and the retention hold-back. Confirm
   each worker row's `metadata.workflow_execution_schema` reads at least 4 before
   moving on. A mixed fleet fails closed rather than executing a hook
   incorrectly: old workers cannot claim hooked rows, whose node rows stay
   `pending` and are surfaced by the stranded-work detectors. That is a safety
   fence, not a steady state.
2. Only then enable `on_terminal` declarations.

Creating hooked runs before stage 1 completes leaves their node rows pending
behind the capability fence, and an old leader provides neither the settlement
backstop nor the retention hold-back. Do not repair a waiting hooked run by
manufacturing worker metadata or lowering `required_worker_schema`. Workflows
that declare only `on_exhaustion` keep their schema-2 requirement, and workflows
that declare only `run_reservations` keep schema 3, so this upgrade changes
nothing for them.

### Per-queue pause and resume (01.00.49)

Two `pre` migrations add operator pause, both forward-only:
`01.00.49_01_pre_queue_paused_at.sql` adds the nullable `queues.paused_at`, and
`01.00.49_02_pre_queue_control_notify_trigger.sql` replaces
`notify_queue_control()` and its trigger.

`ADD COLUMN` with no default is metadata-only and takes `ACCESS EXCLUSIVE` on
`queues` for the catalog update only. `CREATE TRIGGER` takes
`SHARE ROW EXCLUSIVE` on `queues`. `queues` holds one row per declared queue and
has no hot-path writer, but the dispatch statement reads it on every admission
for the pause gate, so the column addition makes in-flight dispatch rounds wait
rather than fail. The trigger's `SHARE ROW EXCLUSIVE` blocks queue-configuration
writes but not dispatch reads, which take `ACCESS SHARE`. Both catalog
operations are brief, though they can queue behind existing holders, so apply
during a quiet moment on a very busy fleet.

Rolling deploy order:

1. Apply the migrations first. The runner refuses to boot a worker with a pending
   `pre` migration, so no new worker runs against the old schema.
2. Pause and resume take effect only on workers running this release. A pod on a
   pre-`01.00.49` build has no pause gate in its claim statement and no
   queue-control listener, so it keeps claiming from a paused queue until it is
   replaced. Treat a pause during the roll as taking effect pod by pod.
3. Rolling back is code first: revert the worker image and leave the column and
   trigger in place. They are inert for an older worker, which never reads
   `paused_at` and never listens to the control channel. Dropping them would
   also lose the pause state of any queue still held.

`taskq queues get <queue>` shows the pause instant, and `SELECT name, paused_at
FROM taskq.queues` is the raw value the dispatch gate reads.

### Live queue caps and slot draining (01.00.50)

`01.00.50_01_pre_reservation_slots_draining.sql` adds
`reservation_slots.draining boolean NOT NULL DEFAULT false`. Because the default
is a constant, PostgreSQL 11 and later stores it in the catalog instead of
rewriting rows. The `ADD COLUMN` takes `ACCESS EXCLUSIVE` on `reservation_slots`
for that catalog update only; no index is built and no table is rewritten.

The table is hot: every dispatch round folds cap headroom over it, every acquire
and release writes a row, and heartbeats extend leases. The risk is the wait to
acquire the lock, because the request queues behind in-flight holders and every
later statement queues behind it. `ddl_lock_timeout`, 30 seconds by default,
bounds that wait and fails the migration loudly with nothing applied. The abort
does not retry itself: find the lock holder in `pg_stat_activity` and `pg_locks`,
end it or wait, then re-run `taskq migrate up`, or raise the wait with
`--ddl-lock-timeout`. A worker on this release refuses to boot against a schema
missing the migration, so treat the failure as retry, not skip.

At runtime, a queue's `max_concurrent` becomes live. The operator setters, in the
CLI and Admin UI, write the `queues` row and reconcile its slot bucket in one
transaction, publish on the queue-control channel, and mark the surplus slots of
a shrink or clear as `draining`. A draining slot is never re-acquired, never
offered as capacity, and retired when its holder finishes or its lease expires.
A worker on this release that has not heard about the change still cannot serve
the retired surplus, so no rolling-restart dance is needed to make a cap change
land. Anything that told you to restart workers after `taskq queues
set-max-concurrent` no longer applies.

Persisted caps above the new ceiling keep working. The operator surfaces now
refuse a cap above 10,000, because each cap materializes one slot row per unit
and the reconcile stays inside its statement timeouts at that bound. The ceiling
is a write boundary only: a cap stored above 10,000 by an older release keeps
enforcing on every worker read, and can be lowered to any value in 1 to 10,000,
or cleared to unlimited.

Rolling deploy: apply the migration first, roll the fleet, and make cap changes
after the roll completes. The column is inert for an older worker, so a mixed
fleet keeps working, but a pre-release worker's acquire statement has no
`draining` filter and can still take a retired surplus row if that row is free.
The exact shrink and clear guarantee therefore holds once every worker serving
the queue runs this release, the same pod-by-pod pattern as the pause gate. Confirm
fleet uniformity with your rollout status: all replicas on the new image digest
and none in `CrashLoopBackOff`. The Admin UI's workers page can cross-check queue
subscriptions and heartbeat liveness, but it does not report a worker's release
version.

Rollback order is binaries first. A binary built after this release names
`draining` in its acquire, release, and sweep statements, so dropping the column
first breaks every new worker. Revert the application image, then leave the
column in place; an older worker ignores it. Do not drop the column while
`01.00.50_01:pre` is still recorded in `schema_migrations`: the ledger says the
migration is applied, so a later `taskq migrate up` sees nothing to re-add, while
the next release's binaries fail on every statement that names a column that no
longer exists. Restoring from backup is the other safe path, because it takes the
ledger with it. This is the expand phase of an expand and contract change, not
something to contract in the same deploy.

`taskq queues get <queue>` shows the stored cap, and this query is the raw
value:

```sql
SELECT bucket_name,
       count(*) FILTER (WHERE job_id IS NOT NULL) AS held,
       count(*) FILTER (WHERE job_id IS NOT NULL AND draining) AS draining
FROM taskq.reservation_slots
GROUP BY bucket_name;
```

The Admin UI's `/admin/queues` page renders the same two numbers per queue. Free
marked rows are not capacity and belong to neither count.

### Admin triage indexes (01.00.51)

Six `pre` migrations, forward-only, add the access paths behind the Admin UI's
exact-match `error_class` filters, the worker detail page, and retire the index
they supersede:

- `01.00.51_01` builds `jobs_error_class_created_idx` on `(error_class,
  created_at DESC, id DESC)` where `error_class IS NOT NULL`, for the live Jobs
  tab.
- `01.00.51_02` builds `jobs_archive_error_class_finished_idx` on `(error_class,
  finished_at DESC NULLS LAST, id DESC)` where `error_class IS NOT NULL`, for
  the Archived tab. `NULLS LAST` is spelled out because `jobs_archive.finished_at`
  is nullable and a bare `DESC` means `NULLS FIRST`, which would make every page
  sort.
- `01.00.51_03` builds `job_attempts_worker_started_idx` on `(worker_id,
  started_at DESC)` where `worker_id IS NOT NULL`, for the worker detail page's
  recent attempts.
- `01.00.51_04` drops the superseded `job_attempts_worker_id_idx`. Its leading
  `worker_id` key and partial predicate are contained in `01.00.51_03`, so the
  foreign-key check stays index-served.
- `01.00.51_05` builds `jobs_error_class_seam_idx` on `(error_class,
  (COALESCE(finished_at, '9999-12-31 23:59:59+00'::timestamptz)) DESC,
  created_at DESC, id DESC)` where `error_class IS NOT NULL`, for the history
  walk's live branch.
- `01.00.51_06` builds `jobs_archive_error_class_seam_idx`, the same key on
  `jobs_archive`, for the walk's archive branch.

The `COALESCE` literal in `01.00.51_05` and `_06` must stay byte-for-byte
identical to the one in `01.00.20_01` and to the literal `history.py` uses in its
`ORDER BY` and keyset cursor. The planner matches an index to that `ORDER BY`
only when the indexed expression is the same constant fold, so a future change to
the ceiling must change all three together.

Write cost: with this round, `jobs` carries three ordering indexes over terminal
and error-classified rows, and `jobs_archive` carries two error-class-leading
ones beside its page indexes. That means extra index entries, maintenance, and
WAL per error-classified write, all off the dispatch path, since no dispatch
statement orders by these tuples and archive rows only arrive through the archive
sweep.

Lock window: `01.00.51_01` through `_03`, `_05`, and `_06` are plain
transactional `CREATE INDEX` statements, one build per file. Each takes `SHARE`
on its table, so reads proceed and writes queue for that file's build until
commit. On a very large table, pre-build the same definition with `CREATE INDEX
CONCURRENTLY` out of band and the migration's `IF NOT EXISTS` becomes a no-op, on
vanilla PostgreSQL only. `jobs_archive` becomes a Timescale hypertable when
`TASKQ_TIMESCALEDB_HYPERTABLES=true`, and Timescale rejects `CREATE INDEX
CONCURRENTLY` on a hypertable, so the transactional form is what builds the
parent and every chunk, compressed chunks included, atomically. On a Timescale
fleet with a large `jobs_archive`, schedule the archive builds inside a
maintenance window instead.

The dispatch timeout cliff: the `SHARE` lock on `jobs` (`01.00.51_01` and `_05`)
queues writes for the build's duration. Worse, the dispatch claim runs on the
dispatcher pool under `dispatcher_command_timeout`, 5.0 seconds by default, so a
build longer than that budget makes the fleet's dispatch iterations error until
the migration commits. On a large, hot `jobs` table, apply the bundle inside a
maintenance window, or when the table is small or quiescent, for example right
after a prune sweep. `ddl_lock_timeout` bounds only the wait for the lock, never
the build's hold.

Pre-build DDL for a vanilla PostgreSQL fleet, with the schema substituted:

```sql
CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_error_class_created_idx
    ON "{schema}".jobs (error_class, created_at DESC, id DESC)
    WHERE error_class IS NOT NULL;
CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_archive_error_class_finished_idx
    ON "{schema}".jobs_archive (error_class, finished_at DESC NULLS LAST, id DESC)
    WHERE error_class IS NOT NULL;
CREATE INDEX CONCURRENTLY IF NOT EXISTS job_attempts_worker_started_idx
    ON "{schema}".job_attempts (worker_id, started_at DESC)
    WHERE worker_id IS NOT NULL;
CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_error_class_seam_idx
    ON "{schema}".jobs (
        error_class,
        (COALESCE(finished_at, '9999-12-31 23:59:59+00'::timestamptz)) DESC,
        created_at DESC,
        id DESC
    )
    WHERE error_class IS NOT NULL;
CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_archive_error_class_seam_idx
    ON "{schema}".jobs_archive (
        error_class,
        (COALESCE(finished_at, '9999-12-31 23:59:59+00'::timestamptz)) DESC,
        created_at DESC,
        id DESC
    )
    WHERE error_class IS NOT NULL;
```

`CREATE INDEX IF NOT EXISTS` matches by name only, and with the `COALESCE`
expression above, a hand-transcribed literal off by one character is exactly the
failure this hides. Verify each index against the migration file, as [verifying a
pre-built index](#verifying-a-pre-built-index) describes, and drop and rebuild
anything invalid or different. An interrupted `CREATE INDEX CONCURRENTLY` also
leaves an invalid index with the right name.

Revert DDL, one index at a time, concurrent where the table allows it and plain
for the hypertable-eligible archive:

```sql
DROP INDEX CONCURRENTLY IF EXISTS "{schema}".jobs_error_class_created_idx;
DROP INDEX IF EXISTS "{schema}".jobs_archive_error_class_finished_idx;
DROP INDEX CONCURRENTLY IF EXISTS "{schema}".job_attempts_worker_started_idx;
DROP INDEX CONCURRENTLY IF EXISTS "{schema}".jobs_error_class_seam_idx;
DROP INDEX IF EXISTS "{schema}".jobs_archive_error_class_seam_idx;
```

`01.00.51_04` runs outside a transaction, because the file carries
`-- taskq:no-transaction`. `DROP INDEX CONCURRENTLY` takes
`ShareUpdateExclusive` instead of `ACCESS EXCLUSIVE`, never blocks writers, and
waits only for transactions holding a lock on the table or index rather than on
old snapshots. That is why it does not carry the deadlock risk that rules out a
bundled concurrent create. Its wait is unbounded on the locks it needs, but it
never stalls writes and a restart re-executes the file.

Rolling deploy: all six files are additive or retire an index no code names at
runtime. Older workers name neither the new nor the dropped indexes in SQL, and
the planner can use whichever valid indexes are present, so no fleet ordering is
needed beyond applying `pre` before rolling. To revert `01.00.51_04` by hand,
recreate `job_attempts_worker_id_idx` with the definition in the file's header.

Verify with an inventory query:

```sql
SELECT indexname, indexdef
FROM pg_indexes
WHERE schemaname = '<schema>'
  AND (indexname LIKE '%error_class%' OR indexname LIKE 'job_attempts_worker%')
ORDER BY indexname;
```

It should show the five indexes this round builds, and
`job_attempts_worker_id_idx` must be absent.

### Dead-letter redrive exclusion and prune readiness (01.00.52)

A redriven dead-letter episode owns its source job's re-run. Before this round,
nothing stopped `retry_job` from re-pending the source as well, so a redrive
followed by, or racing with, an operator retry of the source executed the same
non-idempotent work twice. The round also keeps the guard alive for as long as it
is needed without letting the retention prune starve behind it. Five `pre`
migrations and one `post` migration, none altering data.

What the round installs:

- `01.00.52_01` builds `dead_letter_entries_redriven_source_idx` on
  `(source_job_id)` where `state = 'redriven'`, so the guard's redriven branch is
  served by a small partial index instead of walking the closed history.
- `01.00.52_02` installs both halves of the exclusion.
  `dead_letter_source_retry_guard` is a `BEFORE UPDATE OF status` trigger on
  `{schema}.jobs` with its function `guard_redriven_source_retry()`. It fires
  when a terminal row leaves its resting state, suppresses the update
  (`RETURN NULL`) when the row has a redriven episode, so `Backend.retry_job`
  matches no row and reports its existing `False`.
  `dead_letter_redriven_hot_delete_guard` is a `BEFORE DELETE` trigger on
  `{schema}.dead_letter_entries` with its function
  `guard_redriven_hot_delete()`, which suppresses the delete while the episode's
  source row is still in hot `jobs`. The two ship in one file because neither is
  safe alone: a retry refusal whose episode the prune may delete re-opens the
  double execution the moment it ages out. Arbitrating at the table covers every
  writer, every legacy redriven row already in an estate, and every pre-`01.00.52`
  binary still running during the roll.
- `01.00.52_03` adds the nullable `source_in_hot_jobs boolean` column, with a
  comment recording the tri-state contract: NULL unverified, TRUE source in hot
  `jobs`, FALSE source gone. Prune readiness is then recorded on the episode
  rather than checked per candidate.
- `01.00.52_04` builds the prune's two candidate indexes:
  `dead_letter_entries_closed_ready_prune_idx` on `(closed_at)` where `state IN
  ('discarded', 'source_reopened') OR (state = 'redriven' AND source_in_hot_jobs
  IS FALSE)`, and `dead_letter_entries_redriven_unverified_prune_idx` on
  `(closed_at)` where `state = 'redriven' AND source_in_hot_jobs IS NULL`.
- `01.00.52_05` (`pre`) installs two catalog-only triggers.
  `dead_letter_redriven_hot_source_stamp` stamps the verdict the moment an
  episode becomes redriven, and `dead_letter_source_deleted_unblock` flips it to
  FALSE when the source leaves hot `jobs`, by archive move or delete. It also
  narrows the delete guard from `01.00.52_02`, whose `WHEN` clause becomes
  `state = 'redriven' AND source_in_hot_jobs IS DISTINCT FROM FALSE`, so a
  verified-FALSE row is prune-ready and never reaches the guard.
- `01.00.52_05` (`post`) drops the superseded
  `dead_letter_entries_closed_prune_idx` with `DROP INDEX CONCURRENTLY`. The
  `post` file is paired at `01.00.52_05`, so `taskq migrate up --phase post` is
  refused until `01.00.52_05:pre`'s whole round has applied.

The operator-visible change is the retry contract, not a new verb. Retrying a
source that already has a redriven episode is refused: `TaskQ.retry_job` returns
`False`, `POST /admin/jobs/{id}/retry` answers 409 and records no `job.retry`
audit row, and `taskq job retry` exits 1. The redrive clone is an ordinary job,
so if it fails, retrying it succeeds. Redrive refusals (`not_open`,
`source_unavailable`, `skipped_*`) are untouched. The `dlq_prune` sweep now
deletes only prune-ready closed episodes, meaning discarded and source-reopened
rows plus redriven rows whose source has left hot `jobs`, oldest closed first, in
bounded committed batches
([maintenance sweeps](../maintenance-sweeps.md)).

Rollout: apply `--phase pre` before and during the worker roll, and `--phase
post` once after the last worker is on this release
([deployment](../deployment.md)). During `pre`, the old index stays live and the
delete guard protects the new contract. A pre-`01.00.52` leader still runs the
`01.00.48` prune statement, which fails closed against any hot-source redriven
row, including legacy rows whose verdict is still NULL, so a mixed fleet cannot
drop a guard it cannot see. That old leader's window can also fill with retained
rows, so its prune reports 0 and its drain stops until those sources leave hot
`jobs` or it is upgraded: it stays index-served and safe, but only a `01.00.52`
leader gets the starvation-free ready window. A worker on this release cannot run
against a schema that has not applied the round at all, because boot refuses to
start while any `pre` migration is pending. If schema drift or a broken
half-revert produces a missing table or column after boot, the `dlq_prune` sweep
counts it toward the deliberately fatal unexpected-error streak instead of
warning per tick with pruning silently disabled.

Lock behavior. Every object this round adds lives on `dead_letter_entries`, a
plain rowstore table that is never a Timescale hypertable, or is a catalog-only
trigger install:

- `01.00.52_01` and `01.00.52_04` are transactional `CREATE INDEX` files. Each
  takes `SHARE` on `dead_letter_entries`, so reads proceed and writes queue for
  the build until commit. `01.00.52_04` builds both of its indexes in one
  transaction, so its write-block window is the two builds summed.
- `01.00.52_03` adds a nullable column with no default, a catalog-only
  `ACCESS EXCLUSIVE` on the table: no row is rewritten, no index built, no table
  scanned.
- `01.00.52_02` and `01.00.52_05`'s `pre` file create or replace functions and
  install triggers. Both are catalog writes. Each file first runs `DROP TRIGGER
  IF EXISTS` on the triggers it reinstalls, and a `DROP TRIGGER` takes a brief
  `ACCESS EXCLUSIVE` lock on the target table, `jobs` for the retry guard and
  `dead_letter_entries` for the episode triggers, in the same transaction as the
  following `CREATE TRIGGER` (`SHARE ROW EXCLUSIVE`). The whole wait is bounded
  by `ddl_lock_timeout`, and neither table is scanned or rewritten.
- `01.00.52_05`'s `post` file carries `-- taskq:no-transaction`, because `DROP
  INDEX CONCURRENTLY` takes `ShareUpdateExclusive`, never blocks writers, and
  waits only on transactions holding a lock on the table or index. It is a single
  statement, and `IF EXISTS` makes a re-run after an interrupted drop idempotent.

One of these locks is durable rather than a one-time migration cost.
`dead_letter_source_deleted_unblock` fires on every row delete from `jobs` that
leaves a terminal status, for the lifetime of the round. Each firing runs one
bounded `BitmapOr` index read on `dead_letter_entries`, over the open and
redriven partial indexes, and stamps matching episodes. Terminal-row deletes,
including every row of an archive or prune batch, therefore carry that small
per-row cost permanently, and a row with no episode pays the read and matches
nothing. `TRUNCATE jobs` fires no row triggers and bypasses this maintenance
entirely.

Pre-build DDL for a large live `dead_letter_entries`, with the schema
substituted. Run it out of band and each migration's `IF NOT EXISTS` becomes a
no-op. Every predicate must match the file character for character, because a
partial index serves a query only when the planner can prove the query's
conditions imply its predicate.

```sql
CREATE INDEX CONCURRENTLY IF NOT EXISTS dead_letter_entries_redriven_source_idx
    ON "{schema}".dead_letter_entries (source_job_id)
    WHERE state = 'redriven';
```

The two `01.00.52_04` definitions read `01.00.52_03`'s new column, so they can
only be pre-built after it exists. On a large table, apply the round up to that
file (`taskq migrate up --phase pre --target 01.00.52_03`), pre-build both, then
apply the rest. Keep the fleet on the previous release from the `01.00.52_03`
commit until `01.00.52_05` has installed the unblock trigger, including across
that pause and the file boundary in an ordinary apply. A `01.00.52` leader
pruning in that interval parks a hot episode's verdict at TRUE, and only
`01.00.52_05`'s unblock trigger can clear it once the source leaves, so the row
would outlive its reason for being retained.

```sql
CREATE INDEX CONCURRENTLY IF NOT EXISTS dead_letter_entries_closed_ready_prune_idx
    ON "{schema}".dead_letter_entries (closed_at)
    WHERE state IN ('discarded', 'source_reopened')
       OR (state = 'redriven' AND source_in_hot_jobs IS FALSE);
CREATE INDEX CONCURRENTLY IF NOT EXISTS dead_letter_entries_redriven_unverified_prune_idx
    ON "{schema}".dead_letter_entries (closed_at)
    WHERE state = 'redriven' AND source_in_hot_jobs IS NULL;
```

An interrupted `CREATE INDEX CONCURRENTLY` leaves an invalid index that `IF NOT
EXISTS` would accept by name, so check for one before retrying.

Revert DDL, per migration; each file's header repeats it. Run these statements
individually in autocommit mode, never wrapped in `psql -1` or an explicit
`BEGIN` and `COMMIT`, because the block contains `CREATE INDEX CONCURRENTLY` and
`DROP INDEX CONCURRENTLY`, which refuse to run inside a transaction. For a
whole-round revert, use this dependency order; dropping the column before its
dependent triggers or indexes would fail:

```sql
-- 01.00.52_05:post
CREATE INDEX CONCURRENTLY IF NOT EXISTS dead_letter_entries_closed_prune_idx
    ON "{schema}".dead_letter_entries (closed_at)
    WHERE state <> 'open';

-- 01.00.52_05:pre
DROP TRIGGER IF EXISTS dead_letter_redriven_hot_source_stamp ON "{schema}".dead_letter_entries;
DROP TRIGGER IF EXISTS dead_letter_source_deleted_unblock ON "{schema}".jobs;
DROP FUNCTION IF EXISTS "{schema}".stamp_redriven_source_hot();
DROP FUNCTION IF EXISTS "{schema}".unblock_dead_letter_source_delete();
-- The delete guard stays with 01.00.52_02; this file only narrowed it.
DROP TRIGGER IF EXISTS dead_letter_redriven_hot_delete_guard ON "{schema}".dead_letter_entries;
CREATE TRIGGER dead_letter_redriven_hot_delete_guard
    BEFORE DELETE ON "{schema}".dead_letter_entries
    FOR EACH ROW
    WHEN (OLD.state OPERATOR(pg_catalog.=) 'redriven')
    EXECUTE FUNCTION "{schema}".guard_redriven_hot_delete();

-- 01.00.52_04:pre
DROP INDEX CONCURRENTLY IF EXISTS "{schema}".dead_letter_entries_closed_ready_prune_idx;
DROP INDEX CONCURRENTLY IF EXISTS "{schema}".dead_letter_entries_redriven_unverified_prune_idx;

-- 01.00.52_03:pre
ALTER TABLE "{schema}".dead_letter_entries DROP COLUMN IF EXISTS source_in_hot_jobs;

-- 01.00.52_02:pre
DROP TRIGGER IF EXISTS dead_letter_source_retry_guard ON "{schema}".jobs;
DROP TRIGGER IF EXISTS dead_letter_redriven_hot_delete_guard ON "{schema}".dead_letter_entries;
DROP FUNCTION IF EXISTS "{schema}".guard_redriven_source_retry();
DROP FUNCTION IF EXISTS "{schema}".guard_redriven_hot_delete();

-- 01.00.52_01:pre
DROP INDEX CONCURRENTLY IF EXISTS "{schema}".dead_letter_entries_redriven_source_idx;
```

Reverting `01.00.52_04` while `01.00.52_05:post` has already dropped the old
index leaves the prune with no candidate index. Recreate
`dead_letter_entries_closed_prune_idx`, the first statement above, before the
prune runs again, or revert the whole round together.

Legacy rows: an episode closed before this round has `source_in_hot_jobs IS
NULL`. Each prune call resolves at most `batch_size` of them, deleting the ones
whose source is already gone and stamping the rest TRUE, which takes them out of
both candidate indexes until the source leaves hot `jobs`. Each call is bounded.
When it deletes rows, the leader's bounded drain can classify another batch in
the same tick, while a classification-only call returns zero deleted rows and
ends that tick's drain.

Verify the indexes:

```sql
SELECT c.relname, pg_get_indexdef(i.indexrelid) AS definition, i.indisvalid
FROM pg_index i
JOIN pg_class c ON c.oid = i.indexrelid
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = '{schema}'
  AND c.relname IN (
    'dead_letter_entries_redriven_source_idx',
    'dead_letter_entries_closed_ready_prune_idx',
    'dead_letter_entries_redriven_unverified_prune_idx',
    'dead_letter_entries_closed_prune_idx'
)
ORDER BY c.relname;
```

After `--phase post`, the retired `dead_letter_entries_closed_prune_idx` must be
absent and the other three valid. This schema-scoped query shows the four
triggers:

```sql
SELECT t.tgname
FROM pg_trigger t
JOIN pg_class c ON c.oid = t.tgrelid
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = '{schema}'
  AND t.tgname IN (
    'dead_letter_source_retry_guard',
    'dead_letter_redriven_hot_source_stamp',
    'dead_letter_source_deleted_unblock',
    'dead_letter_redriven_hot_delete_guard'
)
ORDER BY t.tgname;
```

### Archived failure history index (01.00.56)

`01.00.56_01` is a `pre` migration that builds
`jobs_archive_status_finished_at_idx` on `(status, finished_at)`:

```sql
CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_archive_status_finished_at_idx
    ON "{schema}".jobs_archive (status, finished_at);
```

Why: failure counts read `jobs UNION ALL jobs_archive` over a bounded
`finished_at` window, for the current window against the prior one, so up to
twice the selected window. The live table is already served by
`jobs_finished_at_idx` on `(status, finished_at)` including `(id)` from
`01.00.17_01`. The archive's existing `jobs_archive_finished_at_idx` on
`(finished_at)` carries no status, so every windowed read walked that index over
the window and fetched each archived row it covered, succeeded rows included, to
discard them. A success-heavy archive, the normal case, paid for the whole
terminal history of the window on every refresh.

The new index gives the archive the same access form the live table has:
equality on the status with the window as the range, both columns in the key, so
vacuumed windowed counts can stay inside the index and never visit the archive's
succeeded rows. It is deliberately not a partial index over the failure class. A
predicate would embed literals of the schema's `job_status` enum, and the
hypertable disable path moves this table between schemas and retypes that column
from the staging schema's enum to this schema's. PostgreSQL rebuilds the index by
re-evaluating its predicate and finds no equality operator between the two enum
types, so the restore fails. The enum-to-text conversion is stable rather than
immutable, so it cannot be used in a predicate either. The accepted cost is size:
the index carries an entry for every archived row, so its one-time concurrent
build and its per-row write amplification scale with the whole archive rather
than the failure population.

The file is a single `CREATE INDEX CONCURRENTLY` statement, so it takes only
`ShareUpdateExclusive` on `jobs_archive`: reads, writes, and the archive sweep
proceed while it builds, and `ddl_lock_timeout` bounds the wait for that lock. An
interrupted build leaves only an invalid index, which the runner drops and
rebuilds on the next run.

`jobs_archive` is one of the tables a Timescale deployment converts to a
hypertable, and a hypertable rejects `CONCURRENTLY`, so the file declares
`-- taskq:hypertable-fallback=blocking`. On an already-converted schema the apply
builds the index on the parent and every chunk inside one transaction instead of
failing the upgrade. That build queues writes to the archive for its duration, so
schedule the `pre` phase for a quiet period if the archive is large. The run logs
`migration-concurrently-downgraded` naming the table and index, and the ledger
row keeps `use_transaction = false`.

The change is additive and no code path names the index, so no fleet ordering is
needed beyond applying `pre` before rolling. A vanilla PostgreSQL fleet that
pre-builds indexes out of band can run the definition above with `CREATE INDEX
CONCURRENTLY` before the migration, then verify the definition and `indisvalid`
rather than trusting the name.

Verify:

```sql
SELECT c.relname, pg_get_indexdef(i.indexrelid) AS definition, i.indisvalid
FROM pg_index i
JOIN pg_class c ON c.oid = i.indexrelid
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = '{schema}'
  AND c.relname = 'jobs_archive_status_finished_at_idx';
```

Revert:

```sql
DROP INDEX CONCURRENTLY IF EXISTS "{schema}".jobs_archive_status_finished_at_idx;
```

On a converted hypertable use plain `DROP INDEX` instead, because the concurrent
form is refused there.

### Completed batch prune index (01.00.57)

`01.00.57_01` is a `pre` migration that builds `batches_completed_at_idx` on
`completed_at` with `id` included, restricted to completed batches:

```sql
CREATE INDEX CONCURRENTLY IF NOT EXISTS batches_completed_at_idx
    ON "{schema}".batches (completed_at) INCLUDE (id)
    WHERE completed_at IS NOT NULL;
```

Why: the daily leader sweep calls `prune_old_batches` to delete finished
batches past retention that hold no member job. Each execution selects a
bounded window of rows where `completed_at` is older than the cutoff and no
job's metadata names the batch, then deletes those windowed rows by primary
key. The backend repeats the statement until a short window drains the eligible
set. Nothing indexed `completed_at`, so every window previously walked the
whole `batches` table, including active batches it can never delete and
completed batches still inside retention. The partial index keys only the
completed population so the candidate scan stops at the retention boundary, and
including `id` lets that scan stay inside the index once vacuum has set the
visibility map. Paired with primary-key deletion of the windowed ids, each
bounded prune execution scales with the batch window rather than the table size.

PostgreSQL derives `completed_at IS NOT NULL` from the strict cutoff comparison
(`completed_at < cutoff`), so the partial index applies as long as
`prune_old_batches` keeps a sargable, null-rejecting comparison that implies
the index predicate and the index predicate remains implied by the query.

The file is a single `CREATE INDEX CONCURRENTLY` statement, so it takes only
`ShareUpdateExclusive` on `batches`: reads, writes, and batch completion proceed
while it builds, and `ddl_lock_timeout` bounds the wait for that lock. An
interrupted build leaves only an invalid index, which the runner drops and
rebuilds on the next run. `batches` is never converted to a TimescaleDB
hypertable and is not partitioned, so the file declares no blocking fallback:
a concurrent build is always possible here.

The change is additive and no code path names the index, so no fleet ordering is
needed beyond applying `pre` before rolling. A fleet that pre-builds indexes out
of band can run the definition above with `CREATE INDEX CONCURRENTLY` before the
migration, then verify the definition and `indisvalid` rather than trusting the
name.

Verify:

```sql
SELECT c.relname, pg_get_indexdef(i.indexrelid) AS definition, i.indisvalid
FROM pg_index i
JOIN pg_class c ON c.oid = i.indexrelid
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = '{schema}'
  AND c.relname = 'batches_completed_at_idx';
```

Revert:

```sql
DROP INDEX CONCURRENTLY IF EXISTS "{schema}".batches_completed_at_idx;
```

### Actor-declared defaults (01.00.58)

`01.00.58_01_pre_actor_defaults.sql` adds two nullable columns to
`actor_config`: `default_priority smallint` and `actor_tags text[]`. Neither
carries a column default. Both are nullable because `NULL` is a state, not a
missing value: it means the actor's defaults have not been synced yet, and it is
deliberately distinct from an authoritative `default_priority` of `0` or an
empty `actor_tags` array. Every row written before this migration reads `NULL`
for both.

A nullable `ADD COLUMN` with no default is metadata-only: PostgreSQL extends the
catalog and rewrites no rows, so the cost does not scale with the table. The
`ALTER TABLE` still takes `ACCESS EXCLUSIVE` on `actor_config`; because the file
is transactional, the lock is held until commit, including the constraint
validation below. `actor_config` holds one row per declared actor rather than job
volume, so the scan is short, but dispatch reads of actor caps queue behind the
commit. `ddl_lock_timeout`, 30 seconds by default, bounds the wait to acquire the
lock and fails the migration loudly with nothing applied; the abort does not
retry itself, so find the holder in `pg_stat_activity` and `pg_locks`, end it or
wait, then re-run `taskq migrate up`, or raise the wait with
`--ddl-lock-timeout`.

The file also adds one structural constraint, `actor_config_actor_tags_1d_no_nulls`,
as `NOT VALID` and then validates it, so it guards new writes immediately and
proves the existing rows in the same apply. It pins the storage shape the readers
depend on: `actor_tags` is either `NULL` or a one-dimensional array whose
elements are never SQL `NULL`. An empty array is accepted, and
`default_priority` needs no check because `smallint` already refuses anything
outside its own range. Tag grammar — length and character rules — is the
application's concern and is deliberately not duplicated in SQL. A malformed
array is refused by the database rather than surfacing later in application code
as a nested list or a null element.

Rolling deploy: apply `pre` before rolling. The previous release omits both
columns from its `INSERT` and `ON CONFLICT DO UPDATE` statements: newly
inserted rows land as `NULL` (unsynced) like pre-migration rows, while updates
preserve existing values already written by upgraded workers, so a mixed fleet
keeps working. The release that ships this file reads and writes both columns.

Verify the columns:

```sql
SELECT column_name, data_type, is_nullable, column_default
FROM information_schema.columns
WHERE table_schema = '{schema}'
  AND table_name = 'actor_config'
  AND column_name IN ('default_priority', 'actor_tags')
ORDER BY column_name;
```

Both rows must report `is_nullable = YES` and a null `column_default`. Then
verify the constraint:

```sql
SELECT c.conname, c.convalidated, pg_get_constraintdef(c.oid) AS definition
FROM pg_constraint c
JOIN pg_class t ON t.oid = c.conrelid
JOIN pg_namespace n ON n.oid = t.relnamespace
WHERE n.nspname = '{schema}'
  AND t.relname = 'actor_config'
  AND c.conname = 'actor_config_actor_tags_1d_no_nulls';
```

It must be present with `convalidated = true`.

Revert (forward-only: restoring from backup is the only supported path once the
columns are in use):

```sql
ALTER TABLE "{schema}".actor_config
    DROP CONSTRAINT IF EXISTS actor_config_actor_tags_1d_no_nulls;
ALTER TABLE "{schema}".actor_config
    DROP COLUMN IF EXISTS default_priority,
    DROP COLUMN IF EXISTS actor_tags;
```

### Cron overlap suppression storage and index (01.00.59)

`01.00.59_01_pre_cron_overlap_policy.sql` adds a non-null `overlap_policy text
NOT NULL DEFAULT 'allow'` column to `cron_schedules`, a
`cron_schedules_overlap_policy_check` CHECK limited to `'allow'` and `'skip'`,
and a column comment. Existing rows and an old writer's inserts read `'allow'`.
The mode lives in its own column rather than in `cron_schedules.metadata`,
because `update_schedule(metadata=...)` replaces that map outright. An old
writer's `ON CONFLICT DO UPDATE` omits the column, so a value written by
upgraded code is preserved across a mixed-version deploy.

The lock profile is transactional. `ADD COLUMN` with a constant default is
metadata-only on PostgreSQL 11 and later, so no rows are rewritten. The
`ALTER TABLE` takes `ACCESS EXCLUSIVE` on `cron_schedules` for the transaction,
including the `NOT VALID` add and `VALIDATE` of the check constraint, and
`ddl_lock_timeout` bounds the wait to acquire the lock. `cron_schedules` holds
one row per schedule, so the validate scan is short. The file is idempotent
through `ADD COLUMN IF NOT EXISTS`, a `pg_constraint` guard around the check,
and an unconditional `COMMENT` and `VALIDATE` on re-apply.

`01.00.59_02_pre_jobs_active_cron_schedule_idx.sql` builds
`jobs_active_cron_schedule_idx`, a partial expression index on
`((metadata->>'cron_schedule_id'), id)` over rows whose `status` is
`'pending'`, `'scheduled'`, or `'running'`, that carry the metadata key, and
whose extracted schedule id is 36 bytes long:

```sql
CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_active_cron_schedule_idx
    ON "{schema}".jobs ((metadata->>'cron_schedule_id'), id)
    WHERE status IN ('pending', 'scheduled', 'running')
      AND metadata ? 'cron_schedule_id'
      AND octet_length(metadata->>'cron_schedule_id') = 36;
```

The overlap preflight repeats those three conjuncts so the planner can match
the partial index and the `ORDER BY id LIMIT 1` probe stops at the oldest
active blocker without a sort or a terminal-history scan. The plain-text
expression avoids a `::uuid` cast that could fail on an unparseable legacy
value, and the byte-length conjunct keeps oversized strings out of the index.

The file is a single `CREATE INDEX CONCURRENTLY` statement under
`-- taskq:no-transaction`, so it takes only `ShareUpdateExclusive` on `jobs`:
reads and writes proceed while the index builds, and `ddl_lock_timeout` bounds
the wait for that lock. An interrupted build leaves only an invalid index,
which the runner drops and rebuilds on the next run. `jobs` is converted to a
TimescaleDB hypertable in Timescale deployments, and hypertables and native
partitioned tables reject `CONCURRENTLY`, so the file declares
`-- taskq:hypertable-fallback=blocking`. On those shapes the runner downgrades
the build to one lock-bounded transactional plain `CREATE INDEX`, logs
`migration-concurrently-downgraded`, and keeps `use_transaction = false` in the
ledger row. That fallback queues writes to `jobs` for the build duration, so
apply `pre` during a quiet period if a hypertable `jobs` is large.

Apply both `pre` files before rolling workers. Upgraded workers and the admin
schedules page read `overlap_policy`; a pod on the previous release ignores the
column, and a leader still on old code keeps enqueuing every due fire until
leadership moves to an upgraded worker. The index is additive and no old code
path names it. A vanilla PostgreSQL fleet that pre-builds the index out of band
can run the definition above with `CREATE INDEX CONCURRENTLY` before the
migration, then verify its definition and `indisvalid` rather than trusting
the name.

Verify the column:

```sql
SELECT column_name, data_type, is_nullable, column_default
FROM information_schema.columns
WHERE table_schema = '{schema}'
  AND table_name = 'cron_schedules'
  AND column_name = 'overlap_policy';
```

It must report `is_nullable = NO` and a default of `'allow'`. Then verify the
constraint:

```sql
SELECT c.conname, c.convalidated, pg_get_constraintdef(c.oid) AS definition
FROM pg_constraint c
JOIN pg_class t ON t.oid = c.conrelid
JOIN pg_namespace n ON n.oid = t.relnamespace
WHERE n.nspname = '{schema}'
  AND t.relname = 'cron_schedules'
  AND c.conname = 'cron_schedules_overlap_policy_check';
```

It must be present with `convalidated = true`. Verify the index:

```sql
SELECT c.relname, pg_get_indexdef(i.indexrelid) AS definition, i.indisvalid
FROM pg_index i
JOIN pg_class c ON c.oid = i.indexrelid
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = '{schema}'
  AND c.relname = 'jobs_active_cron_schedule_idx';
```

It must be present with `indisvalid = true` and the definition above. Revert
(forward-only: restoring from backup is the only supported path once the column
is in use):

```sql
ALTER TABLE "{schema}".cron_schedules
    DROP CONSTRAINT IF EXISTS cron_schedules_overlap_policy_check;
ALTER TABLE "{schema}".cron_schedules
    DROP COLUMN IF EXISTS overlap_policy;
DROP INDEX CONCURRENTLY IF EXISTS "{schema}".jobs_active_cron_schedule_idx;
```

On a converted hypertable use plain `DROP INDEX` instead, because the
concurrent form is refused there.

### Archived batch member index (01.00.60)

`01.00.60_01_pre_jobs_archive_batch_id_index.sql` builds
`jobs_archive_batch_id_idx`, a partial expression index on
`(metadata->>'batch_id')` over archived rows whose metadata carries a 36-byte
batch id:

```sql
CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_archive_batch_id_idx
    ON "{schema}".jobs_archive ((metadata->>'batch_id'))
    WHERE metadata ? 'batch_id'
      AND octet_length(metadata->>'batch_id') = 36;
```

Why: a batch lookup reads the managed batch row first, then probes the live
`jobs` table for a retained member, and only on a miss probes `jobs_archive`.
Nothing indexed the archived `metadata.batch_id`, so the default archive probe
sequentially scanned the whole retained archive, whose size grows with the
retention window rather than with the batch being looked up. The partial index
keys only the archived rows carrying a batch id, so that probe is an index seek.
No hot `jobs` index is added: `jobs_metadata_gin_idx` already serves the live
containment probe.

The expression stays plain text and never casts `metadata->>'batch_id'` to
`uuid`, so an unparseable legacy value cannot fail the build or the read. A
B-tree entry larger than 2704 bytes would make `CREATE INDEX CONCURRENTLY` fail
on every retry, so the partial predicate admits only the 36-byte UUID text
length real batch ids use; oversized strings stay out of the index and can never
block the build. The lookup query repeats the identical extraction and both
predicate conjuncts so the planner can match the partial index byte-for-byte.

The file is a single `CREATE INDEX CONCURRENTLY` statement under
`-- taskq:no-transaction`, so it takes only `ShareUpdateExclusive` on
`jobs_archive`: reads, writes, and the archive sweep proceed while the index
builds, and `ddl_lock_timeout` bounds the wait for that lock. An interrupted
build leaves only an invalid index, which the runner drops and rebuilds on the
next run. `jobs_archive` is one of the tables a Timescale deployment converts to
a hypertable, and hypertables and native partitioned tables reject
`CONCURRENTLY`, so the file declares `-- taskq:hypertable-fallback=blocking`. On
those shapes the runner downgrades the build to one lock-bounded transactional
plain `CREATE INDEX`, logs `migration-concurrently-downgraded`, and keeps
`use_transaction = false` in the ledger row. That fallback queues writes to
`jobs_archive` for the build duration, so schedule the `pre` phase for a quiet
period if a hypertable archive is large.

The change is additive and no code path names the index, so no fleet ordering
is needed beyond applying `pre` before rolling. A vanilla PostgreSQL
fleet that pre-builds the index out of band can run the definition above with
`CREATE INDEX CONCURRENTLY` before the migration, then verify the definition and
`indisvalid` rather than trusting the name.

Verify:

```sql
SELECT c.relname, pg_get_indexdef(i.indexrelid) AS definition, i.indisvalid
FROM pg_index i
JOIN pg_class c ON c.oid = i.indexrelid
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = '{schema}'
  AND c.relname = 'jobs_archive_batch_id_idx';
```

Revert:

```sql
DROP INDEX CONCURRENTLY IF EXISTS "{schema}".jobs_archive_batch_id_idx;
```

On a converted hypertable use plain `DROP INDEX` instead, because the
concurrent form is refused there.

### Durable queue overrides and retirement fence (01.00.61)

`01.00.61_01_pre_jobs_queue_override_column.sql` adds nullable
`queue_override text` columns to `jobs` and `jobs_archive` with no default and
no backfill. Existing rows read `NULL`, which keeps the two-way routing rule,
and older writers that omit the column also land on `NULL`. Explicit
`enqueue(queue=...)` rows created before this migration therefore keep their
first-placement-only behavior at this one-time boundary; nothing is backfilled.

`01.00.61_02_pre_queues_retiring_at.sql` adds nullable
`queues.retiring_at timestamptz` with no default. A non-`NULL` value closes the
queue to new placements; existing rows continue to dispatch.

`01.00.61_03_pre_jobs_queue_not_retiring_trigger.sql` adds the internal
`queue_retirement_fences` marker table and installs two triggers. The
`queues_retirement_fence_sync` trigger on `queues` mirrors retired state into
the marker table in the same transaction as every insert, delete, and
`retiring_at` or `name` update, including raw SQL writes, and takes the
queue's exclusive lifecycle advisory lock whenever `retiring_at` is non-NULL so
raw SQL retirement serializes with placements. The
`jobs_queue_not_retiring` `BEFORE INSERT OR UPDATE OF queue, queue_override`
trigger on `jobs` refuses placements into a retiring queue with SQLSTATE
`23514`, constraint name `jobs_queue_not_retiring`, and a bounded message naming
the queue and remedy. Pinned rows and producer-placed rows - an insert or
queue update that does not follow the actor's assignment - resolve
`COALESCE(NEW.queue_override, NEW.queue)`: the label is their effective
target, so there is no selection to prove. Two assignment-following shapes
resolve the actor's *committed current assignment* instead, through
`01.00.61_13` (falling back to `NEW.queue` when no assignment exists): an
insert that stamps `assignment_routed` with no override (the DLQ redrive's
clone and any future insert of the same shape), and an update that clears
`queue_override` on an `assignment_routed` row, which returns the row to
assignment routing. Before `01.00.61_13` - which applies in the post phase,
so the whole pre window is "before" it - those callers use the
transaction-visible `actor_config.queue`.
Re-pend updates do not name `queue` or `queue_override`, so rows already placed
drain freely. The same migration replaces `notify_job_insert()` so an insert
wakes the effective routing queue: the durable override first, then the current
actor assignment for an assignment-routed unpinned row, then the placement
label. The functions
and marker table are schema-qualified and `pg_catalog`-qualified throughout.
Each `DROP TRIGGER` takes a brief `ACCESS EXCLUSIVE` lock on its table, and each
`CREATE TRIGGER` takes a brief `SHARE ROW EXCLUSIVE` one. The queue trigger is
dropped and re-created before the marker seed, so its transaction-held locks
exclude writers between the seed and trigger activation.

Under `READ COMMITTED`, the jobs trigger reads the committed
`queues.retiring_at` after taking the advisory lock. Under `REPEATABLE READ`
or `SERIALIZABLE` the transaction snapshot can predate a committed retirement,
and a locking read cannot reveal a queue row that retirement created by UPSERT.
At these isolation levels the trigger therefore probes the marker table
inside a subtransaction regardless of the snapshot-visible queue value: a
committed marker raises a unique-index conflict and is refused with the same
`jobs_queue_not_retiring` error, while a successful probe is rolled back with
the subtransaction and leaves no row behind. The committed marker also
overrides a stale snapshot that still shows retirement after the queue has
reopened.

Both fence functions run with invoker rights. Least-privilege deployments must
therefore grant access to the internal marker table as well as the existing
TaskQ tables. A producer using `REPEATABLE READ` or `SERIALIZABLE` needs
`INSERT` on `queue_retirement_fences` for the rolled-back probe. A role that
inserts, deletes, renames, or changes the retirement state of a `queues` row
needs `INSERT` and `DELETE` on the marker table so the sync trigger can
maintain it. A producer that only uses `READ COMMITTED` needs no marker-table
privilege.

`01.00.61_12_post_queue_assignment_fence.sql` adds the internal
`queue_assignment_fences` marker table and the `actor_config_assignment_fence_sync`
trigger on `actor_config`, the assignment-side twin of the `queues` fence. The file
installs in the **post** phase: its trigger makes every `actor_config` write take the
queue lifecycle advisory lock after its row locks, and the release being replaced
splits its boot sync across several upsert statements in one transaction - so a
pre-phase install would let an old worker's first statement hold a queue's shared
lifecycle lock while a later statement waits on an `actor_config` row lock a concurrent
deregistration holds, whose own trigger then waits on that queue's exclusive lifecycle
lock: a deadlock the old binary cannot shed. Until the post phase applies,
`retire_queue` refuses with `QueueRetirementSchemaError`: the previous
release's boot takes no lifecycle lock, so its uncommitted assignment insert
is invisible to any visible count, and neither writer waits for the other.
The
trigger maintains one marker row per queue that at least one `actor_config`
row still assigns an actor to, in the same transaction as every insert,
queue update, or delete, including raw SQL writes. It is
`AFTER INSERT OR UPDATE OF queue OR DELETE`, so the startup upsert's conflict
arm (whose `DO UPDATE SET` never names `queue`) and capacity-only updates
fire nothing. An assignment add takes the queue's shared lifecycle advisory
lock (an assignment is a placement of an actor onto a queue, the jobs fence's
own level); a removal takes it exclusively and deletes the marker only under
`READ COMMITTED`, and only when no other `actor_config` row still assigns the
queue, so two concurrent deregistrations of the last two actors cannot both
keep the marker, and a concurrent add can never slip past a removal decision.
Under `REPEATABLE READ` or `SERIALIZABLE` the removal arm *skips* the
queue-keyed marker DELETE unconditionally: its `NOT EXISTS` probe would read
the caller's fixed snapshot, miss an assignment committed onto the queue
after that snapshot began, and erase a still-valid marker. The skip fails
closed - a stale marker only refuses retirement - and a `READ COMMITTED`
`retire_queue` self-heals it: once its exclusive lifecycle lock proves the
queue has zero assignments, it deletes the stale marker. The move arm takes
both queues' locks in advisory-key order, giving opposite raw-SQL single-row
moves one lock order; the Python move and startup verbs pre-acquire their
queue locks in the same key order before writing.

The operator and startup guards read this marker the same way the jobs
trigger reads its own: under `READ COMMITTED` their fresh statement reads
under the lifecycle advisory lock are authoritative, while under
`REPEATABLE READ` or `SERIALIZABLE` the caller's fixed snapshot can hide a
retirement or assignment committed after it began, so those guards probe
the committed marker tables through a rolled-back savepoint insert and
refuse on the unique-index conflict. The same committed proofs override a
stale visible assignment after a move-away and a stale visible retirement
after an unretire, including the move and retarget preflights.
`retire_queue`'s `QueueRetirementBlockedError` then reports the lower bound
its snapshot can prove, and `sync_actor_config` and `move_actor_queue` refuse
the typed `QueueRetiringError` naming the committed retiring queue. A marker left
behind by a snapshot-isolated assignment removal refuses that caller fail-closed;
the `READ COMMITTED` retry (the CLI) retires, because its fresh count under
the lifecycle lock is authoritative and its self-heal removes the stale
marker. Because the
trigger runs with invoker rights, a role that inserts `actor_config` rows or
changes their queue needs `INSERT` on `queue_assignment_fences` (the add arm
runs for the startup upsert's created rows), and a role that removes
assignments (`move-queue`, deregistration) needs `DELETE` too for the removal
arm. These grants ride the post phase that installs the trigger and its
table: during the pre window the table does not exist and `retire_queue`
refuses rather than prove assignments with a visible count. Capacity-only
updates fire no trigger and need no
marker privilege. A
`READ COMMITTED` retirement role also needs `DELETE` on
`queue_assignment_fences` for the self-heal - PostgreSQL privilege-checks the
statement even when no stale row exists - in addition to `INSERT` on it for
the snapshot-isolated probe (a `REPEATABLE READ` or `SERIALIZABLE` caller of
`retire_queue` needs that `INSERT`). Snapshot-isolated move, retarget,
and worker-startup callers likewise need `INSERT` on
`queue_retirement_fences` for their rolled-back retirement probes. The same
grant applies to a snapshot-isolated DLQ redrive role, whose unpinned clone
preflight checks retirement of the actor's committed current assignment
(see `01.00.61_13` below) through that marker.

`01.00.61_13_post_actor_assignment_fence.sql` adds the internal
`actor_assignment_fences` marker table and replaces the bodies of the fence
functions, closing the last class of stale-selection races: a guard
that resolves a job's effective target through an actor's assignment
selected that queue with a snapshot-visible read, so a move committed after
the caller's snapshot began left the selection naming the wrong queue while
every probe of the old queue came back clean. The table carries one marker
row per `(actor, queue)`, with two indexes that answer
three ways from one probe: a `UNIQUE (actor, queue)` conflict proves the
committed assignment is exactly the probed queue; the
`EXCLUDE (actor WITH =, queue WITH <>)` conflict proves it is a different
queue and names it in the violation's detail - the one channel PostgreSQL
offers for committed-invisible *values*, since no read and no unique-index
conflict can report which different key holds under a fixed MVCC snapshot;
a clean insert (rolled back through the sentinel savepoint) means the actor
has no committed row at all and the guard falls back to the row's own
placement label.

This file also installs in the **post** phase, for the same reason as
`01.00.61_12`: its statement triggers impose the lock hierarchy below on
every `actor_config` write, and the release being replaced splits its boot
sync across several upsert statements in one transaction, so an insert
statement's trigger can hold a queue's shared lifecycle lock across the boot
transaction while a later statement waits on an `actor_config` row lock a
concurrent deregistration already holds - that deregistration's own trigger
waiting for the same queue's exclusive lifecycle lock closes the cycle.
Until the post phase applies, the jobs fence keeps `01.00.61_03`'s
visible-read resolution for assignment-following writes and the Python
guards keep the visible/fresh assignment resolution with its missing-marker
fallbacks - the shipped proofs of the pre-fence schema.

The `actor_config` maintenance is split across three triggers, all ordered by
one global lock hierarchy - the `actor_config` row lock first, then the
actor-scoped assignment advisory lock (key family `actor_assignment`,
EXCLUSIVE for writers), then the `queues` row lock, then the queue lifecycle
advisory lock (key family `queue_retirement`, ordered by
`hashtextextended` of the key for BOTH its exclusive and shared requests):

- `actor_config_assignment_fence_sync_insert`, an `AFTER INSERT ... FOR EACH
  STATEMENT` trigger over the `new_rows` transition table. It returns
  immediately when the statement inserted nothing (an `ON CONFLICT DO UPDATE`
  whose every row took the conflict arm), then takes each distinct inserted
  actor's exclusive assignment lock in `actor COLLATE "C"` order and each
  distinct queue's shared lifecycle lock in `hashtextextended` order - the
  same orders the sorted boot upsert and every Python batch writer
  pre-acquire - and upserts both marker tables. A statement-level arm is
  required here: a row-level arm would take its queue lock before finishing
  its actor locks, in whatever order the rows happen to be visited.
- `actor_config_assignment_fence_sync_delete`, the `AFTER DELETE` statement
  twin over `old_rows`: the same ordered actor locks, then each vacated
  queue's exclusive lifecycle lock, with the queue-keyed marker DELETE
  running only under `READ COMMITTED` (the same snapshot-safe skip
  `01.00.61_12` documents) and the per-actor mirror rows removed
  unconditionally.
- `actor_config_assignment_fence_sync`, the `AFTER UPDATE OF queue` row
  trigger (necessarily row-level: PostgreSQL forbids transition tables on an
  `UPDATE OF <column>` trigger, and dropping the column filter would fire on
  every dispatch round's capacity update). It takes the moving actor's
  exclusive assignment lock FIRST, then both endpoint queues' lifecycle
  locks in `hashtextextended` order (the vacated queue exclusively, the
  destination shared), so no multi-row writer can hold a queue lock while
  waiting for an actor lock. Raw multi-row `INSERT`, `UPDATE OF queue`, and
  `DELETE` statements remain the documented raw boundary: PostgreSQL takes
  their row locks in engine visit order, outside the global order; TaskQ's
  own writers either pre-acquire both levels in that order or write single
  rows. The boot UPSERT is one statement for the whole boot, so every boot -   mixed-owner or homogeneous - takes all its row locks before the fence
  triggers take any advisory lock.

The jobs fence is the authority at the write itself. Its
cleared-override branch - and its assignment-routed unpinned INSERT arm - takes the actor-scoped SHARED assignment lock FIRST (level 2 of the
hierarchy, before any queue lock), resolves the committed current
assignment once under it (a fresh read for `READ COMMITTED` callers, the
three-way marker probe for snapshot-isolated ones), and only then takes the
resolved queue's shared lifecycle lock and checks retirement: no
re-resolution loop is needed, because no assignment writer for that actor
can commit while the shared actor lock is held - the answer, including a
proved *absence* (which no queue-keyed lock can freeze, since a created
assignment may name any queue), is frozen through the row write and the
caller's commit. The DLQ redrive's clone is the one shipped
INSERT that stamps `assignment_routed`; producer-placed enqueues (workflow
child emits included) leave it false and route by their label, and the other
assignment-following writers are re-pend `UPDATE`s, which do not re-place
the row - their live routing is owned by the retire path's assignment
refusal - so the arm guards the clone today and any future or raw-SQL
insert of the same shape. The redrive's unpinned preflight resolves through
the same shared-lock-first helper (`stable_current_assignment`), so its
answer needs no post-insert re-resolution for the wake either: the held
actor lock froze the selection through the commit. The
refusal names the discovered queue (through a structured `DETAIL`
channel the redrive maps to its typed error, since the discovered queue
can differ from every stored label), or reports honestly that the
committed queue could not be attributed (an exotic raw-SQL queue name
the detail parse refuses) with the `READ COMMITTED` retry as the
remedy. An assignment-routed unpinned insert whose caller's snapshot
predates a move onto a retiring queue - or whose actor is registered
only after the caller's own proof - now refuses at the write instead of
publishing a row that would dispatch through a closed queue.
Producer-placed rows (fresh enqueues, which carry `assignment_routed`
false and route by their label) and pinned rows (an override) keep the
plain label check: the label is their effective target, so there is no
selection to prove.

This file has one prerequisite the earlier `01.00.61` files do not: the
exclusion constraint's gist operator classes for `text` come from the
`btree_gist` extension, which the migration installs with
`CREATE EXTENSION IF NOT EXISTS`. It is a trusted extension, so creating it
needs `CREATE` privilege on the current database - the database owner has
that; a migration role limited to the TaskQ schema needs the DBA to install
it once, the same class of prerequisite as creating the schema itself. Both
official PostgreSQL packages and the TimescaleDB images ship it. Because
the extended trigger maintains the per-actor mirror too, the
`actor_config` grants above now also cover `actor_assignment_fences`: a
role that inserts `actor_config` rows or changes their queue needs
`INSERT` on it, a role that removes assignments needs `DELETE` too, and a
snapshot-isolated DLQ redrive, override-clear, or actor queue move role needs
`INSERT` for the rolled-back probe.

Placement and retirement also serialize on a per-queue advisory lock. The
operator verbs and the `queues` sync trigger take it exclusively; the jobs
trigger takes it shared. A transactional producer whose trigger already
accepted a row holds the shared lock until commit or rollback, so retirement
cannot complete and report a zero-blocker drain while that row is still
invisible. A producer racing with retirement waits and then sees the committed
fence, through the queue read under `READ COMMITTED` or through the committed
marker probe under snapshot isolation.

The `04` through `09`, `11`, and `14` through `17` pre-phase files each contain one `CREATE INDEX
CONCURRENTLY` statement under `-- taskq:no-transaction` with `--
taskq:hypertable-fallback=blocking`. The `01.00.61_10_pre` file creates an
expression statistics object and analyzes the table:

- `01.00.61_04_pre_jobs_row_routed_actor_dispatch_idx.sql` builds
  `jobs_row_routed_actor_dispatch_idx` on `(actor, COALESCE(queue_override, queue), priority DESC, scheduled_at, id)` over pending rows where `queue_override IS NOT NULL OR NOT assignment_routed`.
- `01.00.61_05_pre_jobs_row_routed_round_robin_probe_idx.sql` builds
  `jobs_row_routed_round_robin_probe_idx` with the same key plus
  `COALESCE(fairness_key, '__null__')` and the same predicate.
- `01.00.61_06_pre_jobs_row_routed_queue_actor_dispatch_idx.sql` builds
  `jobs_row_routed_queue_actor_dispatch_idx` on `(COALESCE(queue_override, queue), actor)` with the same predicate.
- `01.00.61_07_pre_jobs_assignment_routed_unpinned_probe_idx.sql` builds
  `jobs_assignment_routed_unpinned_probe_idx` on `(actor, COALESCE(fairness_key, '__null__'), priority DESC, scheduled_at, id)` over pending `assignment_routed` rows with `queue_override IS NULL`.
- `01.00.61_08_pre_jobs_queue_override_retarget_idx.sql` builds
  `jobs_queue_override_retarget_idx` on `(queue_override, id)` over all statuses where `queue_override IS NOT NULL`.
- `01.00.61_09_pre_jobs_unpinned_actor_queue_backlog_idx.sql` builds
  `jobs_unpinned_actor_queue_backlog_idx` on `(actor, queue, id)` over pending and scheduled rows with `queue_override IS NULL`.
- `01.00.61_10_pre_jobs_row_routed_effective_queue_stats.sql` creates the
  `jobs_row_routed_effective_queue_stats` expression statistics object on
  `(COALESCE(queue_override, queue))` and analyzes `jobs`, so the planner prices
  the row-routed dispatch probes at their real range instead of the default
  expression selectivity.
- `01.00.61_11_pre_jobs_queue_running_idx.sql` builds
  `jobs_queue_running_idx` on `(queue, id)` over running rows, the running-status
  counterpart of `jobs_queue_active_idx`, so the admin queue pages' running
  listings seek their queue instead of walking the table.
- `01.00.61_14_pre_jobs_unpinned_queue_backlog_idx.sql` builds
  `jobs_unpinned_queue_backlog_idx` on `(queue, assignment_routed, id)` over
  pending and scheduled rows with `queue_override IS NULL`, so the
  producer-placed and assignment-routed status arms each seek their own
  capped population instead of filtering the other arm's backlog.
- `01.00.61_15_pre_jobs_cursor_exempt_override_dispatch_idx.sql` builds
  `jobs_cursor_exempt_override_dispatch_idx` on
  `(actor, queue_override, priority DESC, scheduled_at, id)` over pending
  rows where `queue_override IS NOT NULL AND (assignment_routed OR
  queue_override <> queue)`. The strict-FIFO claim cursor's bound hides
  below-cursor rows for one jitter-reset window; pinned re-pends and
  retargeted rows re-enter pending with ids below their target queue's live
  cursor, so the cursor-rendered claim statements union a second, disjoint
  (`id < cursor`) probe over exactly this population. The predicate
  deliberately excludes the fresh explicit-queue client shape
  (`queue_override = queue AND NOT assignment_routed`), keeping the
  cursor's MVCC dead-tuple protection on the hot producer path.
- `01.00.61_16_pre_jobs_queue_override_status_idx.sql` builds
  `jobs_queue_override_status_idx` on `(queue_override, status, id)` over rows
  where `queue_override IS NOT NULL`. The bounded retirement-status read
  counts four override categories per retiring queue, each capped at
  `cap + 1` rows; with only `jobs_queue_override_retarget_idx`'s
  `(queue_override, id)` key, a status-filtered probe walked the index or
  the primary key rejecting every row of every other status past the bound,
  so this three-column key serves each probe as a bounded index-only scan
  that stops at the cap. Every probe orders by the index's own keys, and the
  trailing `id` makes that order non-vacuous under a single-status
  equality: the queue and status keys are bound constants per probe, so
  without the residual `id` order the planner may fold the ORDER BY away
  and pick a cheap scan of the wider population (the global running rows,
  say) that filters past the cap. `61_08` keeps serving
  `retarget_queue_overrides`' all-status keyset batches; its
  `(queue_override, id)` key already provides the id order retarget needs.
- `01.00.61_17_pre_jobs_unpinned_queue_running_idx.sql` builds
  `jobs_unpinned_queue_running_idx` on
  `(queue, assignment_routed, id) INCLUDE (actor)` over running rows with
  `queue_override IS NULL` - the running-status mirror of `01.00.61_14`.
  The retirement read's producer-placed and assignment-routed running arms
  order by the index's residual keys so each probe rides its own queue's
  range; the INCLUDE keeps the orphan arm's anti-join probe index-only, so
  the probe cannot degrade into a walk of the whole running population.

The four legacy dispatch indexes stay in place in this pre phase, so old workers
keep dispatching against them. Four post-phase files drop them after the worker
rollout: `01.00.61_04_post_drop_jobs_unrouted_actor_dispatch_idx.sql`,
`01.00.61_05_post_drop_jobs_unrouted_round_robin_probe_idx.sql`,
`01.00.61_06_post_drop_jobs_queue_actor_dispatch_idx.sql`, and
`01.00.61_07_post_drop_jobs_assignment_routed_probe_idx.sql`. Each is paired
with its same-version pre-phase index build: the runner enforces same-version
`pre`-before-`post` ordering for that version's own pair (its `04` post file
cannot run until its `04` pre file has applied), which orders each drop after
its own replacement build - the guarantee these files rely on. It is not a
guarantee that the entire `01.00.61` pre phase has applied: a plain
`migrate up` interleaves same-version pre/post pairs in one run (`04:pre`,
`04:post`, then `05:pre`), so a rolling deploy that needs the whole pre window
before any post drop runs `taskq migrate up --phase pre` first and holds
`--phase post` until the rollout completes.
`jobs_actor_queue_backlog_idx` stays.

Two further post-phase files install the assignment fences after the worker
rollout: `01.00.61_12_post_queue_assignment_fence.sql` (the
`queue_assignment_fences` marker table, the committed-assignment proof
`retire_queue` probes under snapshot isolation, and its `actor_config` sync
trigger) and `01.00.61_13_post_actor_assignment_fence.sql` (the
`actor_assignment_fences` marker table, the three-trigger split whose
statement-level arms acquire their actor-scoped and queue-lifecycle locks in
the one global order, the `btree_gist` extension the exclusion constraint
needs, and the replaced `guard_jobs_queue_not_retiring` body whose
cleared-override branch and assignment-routed unpinned INSERT arm take the
actor-scoped shared assignment lock FIRST, resolve the actor's committed
current assignment once under it, and only then take the resolved queue's
shared lifecycle lock at the write itself). They are post rather than pre
because their triggers impose that lock order on every `actor_config` write,
and the release being replaced splits its boot sync across several upsert
statements in one transaction - a pre-phase install would arm the
boot-versus-deregistration deadlock cycle described above against every old
worker restarting during the window. Until the post phase applies, the jobs
fence and the Python assignment-resolution guards keep the visible-read
proofs of the pre-fence schema, while `retire_queue` refuses: its
no-assignment proof cannot stand against the previous release's unlocked
writers, so queue retirement waits for the post phase (and the fences'
arrival is itself the signal that the old fleet is gone).

Rollout: apply the pre phase before deploying code that writes or reads
`queue_override` or `retiring_at`. Deploy the new release to every worker, then
deploy producers that write durable overrides, then apply the post phase, and
retire queues only after it has applied (`taskq queues retire` refuses until
then, naming the fence). Older
workers keep dispatching unchanged during the pre window, but they do not
honor an override when routing a re-pended row, so override producers must wait
until every worker runs the new release. The pre window also leaves the
assignment fences uninstalled on purpose: an old worker restarting during the
window still runs its multi-statement boot sync, whose upsert statements the
fence triggers would serialize into the deadlock cycle the
`01.00.61_12_post` header names, so the fences apply with the post phase once
every worker runs the single-statement boot. Each concurrent index build takes
`ShareUpdateExclusive` on `jobs`, so reads and writes proceed while it builds.
On a converted hypertable the runner downgrades each build to a lock-bounded
plain `CREATE INDEX` and each post-phase drop to a lock-bounded plain
`DROP INDEX`. The blocking drop fallback queues writers for its brief lock
hold.

Verify the new columns, trigger, and indexes (the assignment-fence tables and
`actor_config` triggers appear only after the post phase has applied):

```sql
SELECT table_name, column_name, is_nullable, column_default
FROM information_schema.columns
WHERE table_schema = '{schema}'
  AND ((table_name IN ('jobs', 'jobs_archive') AND column_name = 'queue_override')
       OR (table_name = 'queues' AND column_name = 'retiring_at'));

SELECT c.relname
FROM pg_catalog.pg_class c
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = '{schema}'
  AND c.relname IN (
    'queue_retirement_fences', 'queue_assignment_fences',
    'actor_assignment_fences');

SELECT extname
FROM pg_catalog.pg_extension
WHERE extname = 'btree_gist';

SELECT tg.tgname
FROM pg_catalog.pg_trigger tg
JOIN pg_catalog.pg_class c ON c.oid = tg.tgrelid
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = '{schema}'
  AND ((c.relname = 'jobs' AND tg.tgname = 'jobs_queue_not_retiring')
       OR (c.relname = 'queues' AND tg.tgname = 'queues_retirement_fence_sync')
       OR (c.relname = 'actor_config' AND tg.tgname IN (
           'actor_config_assignment_fence_sync',
           'actor_config_assignment_fence_sync_insert',
           'actor_config_assignment_fence_sync_delete')))
  AND NOT tg.tgisinternal;

SELECT c.relname, i.indisvalid
FROM pg_index i
JOIN pg_class c ON c.oid = i.indexrelid
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = '{schema}'
  AND c.relname IN (
    'jobs_row_routed_actor_dispatch_idx',
    'jobs_row_routed_round_robin_probe_idx',
    'jobs_row_routed_queue_actor_dispatch_idx',
    'jobs_assignment_routed_unpinned_probe_idx',
    'jobs_queue_override_retarget_idx',
    'jobs_unpinned_actor_queue_backlog_idx',
    'jobs_queue_running_idx',
    'jobs_unpinned_queue_backlog_idx',
    'jobs_cursor_exempt_override_dispatch_idx',
    'jobs_queue_override_status_idx',
    'jobs_unpinned_queue_running_idx'
  );
```

Revert (forward-only, restore from backup when the data is in use). If the
post phase ran, the first four statements restore the indexes that older
workers need. Their `IF NOT EXISTS` guards also make them safe in a pre-only
revert:

```sql
CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_unrouted_actor_dispatch_idx
    ON "{schema}".jobs (actor, queue, priority DESC, scheduled_at, id)
    WHERE status = 'pending' AND NOT assignment_routed;
CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_unrouted_round_robin_probe_idx
    ON "{schema}".jobs (actor, queue, COALESCE(fairness_key, '__null__'),
                        priority DESC, scheduled_at, id)
    WHERE status = 'pending' AND NOT assignment_routed;
CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_queue_actor_dispatch_idx
    ON "{schema}".jobs (queue, actor)
    WHERE status = 'pending' AND NOT assignment_routed;
CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_assignment_routed_probe_idx
    ON "{schema}".jobs (actor, COALESCE(fairness_key, '__null__'),
                        priority DESC, scheduled_at, id)
    WHERE status = 'pending' AND assignment_routed;
DROP TRIGGER IF EXISTS actor_config_assignment_fence_sync ON "{schema}".actor_config;
DROP TRIGGER IF EXISTS actor_config_assignment_fence_sync_insert ON "{schema}".actor_config;
DROP TRIGGER IF EXISTS actor_config_assignment_fence_sync_delete ON "{schema}".actor_config;
DROP FUNCTION IF EXISTS "{schema}".sync_queue_assignment_fence();
DROP FUNCTION IF EXISTS "{schema}".sync_queue_assignment_fence_insert();
DROP FUNCTION IF EXISTS "{schema}".sync_queue_assignment_fence_delete();
DROP TABLE IF EXISTS "{schema}".queue_assignment_fences;
DROP TABLE IF EXISTS "{schema}".actor_assignment_fences;
DROP TRIGGER IF EXISTS jobs_queue_not_retiring ON "{schema}".jobs;
DROP FUNCTION IF EXISTS "{schema}".guard_jobs_queue_not_retiring();
DROP TRIGGER IF EXISTS queues_retirement_fence_sync ON "{schema}".queues;
DROP FUNCTION IF EXISTS "{schema}".sync_queue_retirement_fence();
DROP TABLE IF EXISTS "{schema}".queue_retirement_fences;
CREATE OR REPLACE FUNCTION "{schema}".notify_job_insert()
RETURNS pg_catalog.trigger
LANGUAGE plpgsql
AS $$
BEGIN
    IF NEW.status OPERATOR(pg_catalog.=) 'pending'
       AND NEW.deps_pending OPERATOR(pg_catalog.=) 0
       AND (NEW.step_key IS NULL OR NEW.step_key OPERATOR(pg_catalog.<>) '__flow__') THEN
        PERFORM pg_catalog.pg_notify(
            'taskq_wake_' OPERATOR(pg_catalog.||) pg_catalog.left(
                pg_catalog.encode(
                    pg_catalog.sha224(pg_catalog.convert_to(TG_TABLE_SCHEMA::pg_catalog.text, 'UTF8')),
                    'hex'
                ),
                10
            ),
            NEW.queue
        );
    END IF;
    RETURN NEW;
END;
$$;
DROP INDEX CONCURRENTLY IF EXISTS "{schema}".jobs_row_routed_actor_dispatch_idx;
DROP INDEX CONCURRENTLY IF EXISTS "{schema}".jobs_row_routed_round_robin_probe_idx;
DROP INDEX CONCURRENTLY IF EXISTS "{schema}".jobs_row_routed_queue_actor_dispatch_idx;
DROP INDEX CONCURRENTLY IF EXISTS "{schema}".jobs_assignment_routed_unpinned_probe_idx;
DROP INDEX CONCURRENTLY IF EXISTS "{schema}".jobs_queue_override_retarget_idx;
DROP INDEX CONCURRENTLY IF EXISTS "{schema}".jobs_unpinned_actor_queue_backlog_idx;
DROP INDEX CONCURRENTLY IF EXISTS "{schema}".jobs_queue_running_idx;
DROP INDEX CONCURRENTLY IF EXISTS "{schema}".jobs_unpinned_queue_backlog_idx;
DROP INDEX CONCURRENTLY IF EXISTS "{schema}".jobs_cursor_exempt_override_dispatch_idx;
DROP INDEX CONCURRENTLY IF EXISTS "{schema}".jobs_queue_override_status_idx;
DROP INDEX CONCURRENTLY IF EXISTS "{schema}".jobs_unpinned_queue_running_idx;
DROP STATISTICS IF EXISTS "{schema}".jobs_row_routed_effective_queue_stats;
ALTER TABLE "{schema}".queues DROP COLUMN IF EXISTS retiring_at;
ALTER TABLE "{schema}".jobs DROP COLUMN IF EXISTS queue_override;
ALTER TABLE "{schema}".jobs_archive DROP COLUMN IF EXISTS queue_override;
```

On a converted hypertable use plain `CREATE INDEX` and `DROP INDEX` for these
statements, because the concurrent forms are refused there.

### `BackendSettings.lock_lease`

The `BackendSettings` protocol gained `lock_lease`, the claim lease the reclaim
sweep grants a caller-held page and the one deferred lease the sweep's deferral
branch stamps. If you implement `BackendSettings` outside this repository's
settings classes, add the field. Until you do, the backend reads it with a
fallback to `DEFAULT_CLAIM_LEASE` (60 seconds), exactly as it does for the
enqueue lock-timeout knobs, so an older implementation keeps working and your
configured value flows through as soon as the field appears.

### Migration `01.00.17_01` holds ACCESS EXCLUSIVE for the whole index rebuild

`01.00.17_01_pre_archive_candidate_index_composite.sql` rebuilds
`jobs_finished_at_idx` as `(status, finished_at)` including `(id)`: a `DROP
INDEX` then a `CREATE INDEX`, sharing the runner's one transaction. The
migration file's header, which is frozen text because the ledger records a
SHA-256 of every bundled file, calls the rebuild instant with metadata-only lock
windows. Measured through the real runner, it is neither:

- The `DROP INDEX` takes `ACCESS EXCLUSIVE` on `jobs` within about a millisecond
  and, because it shares the transaction with the `CREATE INDEX`, holds it until
  commit, which means for the whole build. Measured: about 0.03 seconds at 100k
  rows (36 MB), 0.37 seconds at 1M (305 MB), and 3.1 seconds at 10M (2980 MB).
  For that window every enqueue, every dispatch update, and even a plain
  `count(*)` queue behind it, because the lock blocks reads and writes alike.
- `ddl_lock_timeout` bounds the wait for the lock, not the hold. Once the drop
  holds `jobs`, a build that runs long runs long inside the lock.
- A build longer than `dispatcher_command_timeout`, 5.0 seconds by default, is
  worse than a latency stall: the dispatch claim runs on the dispatcher pool
  under that per-query budget, so past it the fleet's dispatch iterations error
  until the migration commits.
- The transaction is still the right form on the abort side: a `lock_timeout`
  abort rolls back cleanly, the old index survives, the ledger stays empty, and
  no invalid index is left behind. Exactly one index changes hands, so a moment
  of concurrent prune and retry sees the old query plan rather than an error.

The scale is modest at defaults: the shipped 30-day `prune_retention_succeeded`
keeps the hot `jobs` table at roughly a month of terminal throughput, so 10M rows
and a 3-second stall is reachable without being typical. Apply during a
maintenance window, or when `jobs` is small or quiescent, for example right after
a prune sweep.

### Migration `01.00.13_03` adds the batch open-members index

`01.00.13_03_pre_jobs_batch_open_members_index.sql` adds
`jobs_batch_open_members_idx`, a partial index over the non-terminal members of
every batch keyed by `batch_id`. It serves the member check every batched job's
terminal write runs, which is `complete_batch`'s guard and the `remaining` count
the failure-counter writes return, as one index range over the members still
open. The previous `metadata @>` containment form walked the batch's whole
membership on every write.

The change is `pre`-phase and rolling-safe: the previous release's statements
never reference the index, and this release's run without it, losing only the
cost bound. Like every sibling index migration it is a plain `CREATE INDEX`, so
the build takes a write-blocking lock on `jobs`. On a large `jobs` table, build
it `CONCURRENTLY` by hand first, with the statement from the migration file, and
let the migration no-op. The wait for the lock is bounded by `ddl_lock_timeout`,
and a held `jobs` fails the migration cleanly rather than stalling the fleet. The
build itself, once it holds the lock, is not bounded.

### Migration `01.00.06_01` takes write-blocking index locks

`01.00.06_01_pre_cancel_and_cascade_indexes.sql` adds the indexes that serve the
bounded bulk-cancel and deregistration drains and the stale-worker cleanup
fan-out. It uses plain transactional `CREATE INDEX`, so each build takes a
write-blocking lock on its table for its duration, and `jobs` is the hottest
table in the system: enqueue, dispatch, and heartbeat all write it. Build time
scales with the row count, so on a large, busy production `jobs` table the apply
can stall the worker fleet's writes for a noticeable window.

- Apply during a maintenance window, or when `jobs` is small or quiescent, for
  example right after a prune sweep. Most deployments see momentary builds,
  because the bounded maintenance sweeps keep steady-state `jobs` small.
- The wait for the lock is bounded by `ddl_lock_timeout`, so a session holding
  `jobs` open fails the migration cleanly instead of parking the fleet behind
  it. The bound never interrupts a build that already holds its lock.
- It is transactional for shipped-history stability. When the file shipped, it
  predated the runner's non-blocking `pg_try_advisory_lock` poll loop, and under
  the earlier blocking `pg_advisory_lock`, `CREATE INDEX CONCURRENTLY` deadlocked
  against waiting sessions' snapshots. Shipped migrations are checksummed and
  frozen, so the file stays transactional. Pre-building the indexes
  `CONCURRENTLY` out of band still works through `IF NOT EXISTS`, and the file's
  header carries the historical derivation.

### The assignment-routed marker round (01.00.12_05, _07, _08, _09)

The marker round originally shipped as one migration whose single transaction
held `ACCESS EXCLUSIVE` on `jobs`, taken by the `ADD COLUMN`, across the re-pend
backfill and two full-table index builds. Every read, heartbeat, and claim on the
table queued behind it long enough to burn a live fleet's heartbeat budget. It is
now four single-purpose migrations, each holding the narrowest lock its work
allows:

- `01.00.12_05`: only the two metadata-only `ALTER TABLE ... ADD COLUMN`
  statements. The `ACCESS EXCLUSIVE` window is the catalog writes plus the
  commit: milliseconds, independent of table size.
- `01.00.12_07`: only the backfill `UPDATE`. An update holds `ROW EXCLUSIVE`,
  which blocks neither readers nor other writers, so a deep re-pend backlog
  backfills for as long as it needs without parking the fleet.
- `01.00.12_08` and `01.00.12_09`: only the `CREATE INDEX` builds. Each takes a
  `SHARE` lock, so writes queue while reads keep flowing. The runner wraps each
  file in one transaction, not each statement, so a file's builds share one
  write-block window whose duration is the sum of those builds.
  `01.00.12_08`'s two builds run back to back with no drain between them;
  measured, a writer insert blocked 1.04 seconds behind both versus 0.49 seconds
  behind a single-build file. PostgreSQL's first-come-first-served lock queue
  grants the writes that queued behind a file when it commits, before the next
  file asks for the table, so the fleet sees one write-block window per file and
  reads never block.

Build time is proportional to the `jobs` row count, so on a deployment where a
single build would outrun the workers' heartbeat budget, the statements to
pre-build `CONCURRENTLY` are in each migration file's operations note, and the
migration then no-ops through `IF NOT EXISTS`. The wait for each lock is bounded
by `ddl_lock_timeout`.

Two cleanups ship alongside these indexes:

- The dead pair of check indexes is gone. The unreleased stack built
  `jobs_repended_probe_idx` in `01.00.11_01` and dropped it again in
  `01.00.12_05:post`, and no shipped code ever read its predicate, so every
  upgrade paid one write-blocking full-table build for nothing. Neither file
  ships now. A database that ran a development checkout of the unreleased stack
  carries the index only if its `01.00.12_05:post` never ran. If it does, drop it
  by hand with `DROP INDEX IF EXISTS "{schema}".jobs_repended_probe_idx;`;
  nothing reads it. Released deployments never had it.
- Such a database also logs a `migration-checksum-drift` warning on every future
  `migrate up` for `01.00.12_05:pre` and `01.00.13_03:pre`. The warning means the
  ledger's recorded checksum no longer matches the bundled file. The runner
  compares them, warns, and skips the file because the ledger key is already
  recorded. It is permanent for as long as that ledger lives, and harmless but
  expected for pre-release checkouts: nothing fails, nothing re-applies, and
  every new migration applies normally. Released deployments never see it.
- `01.00.12_09` adds the producer-placed population's two check indexes,
  `jobs_unrouted_actor_dispatch_idx` and `jobs_unrouted_round_robin_probe_idx`,
  partial on `status = 'pending' AND NOT assignment_routed`. Without them, every
  claim check walked the re-pended rows ahead of the rows it could admit, so
  claim cost grew linearly in re-pend depth, exactly on the crash-reclaim tails a
  fleet-wide restart produces. The re-pended population keeps its own index,
  `jobs_assignment_routed_probe_idx`, in `01.00.12_08`, so each branch stops at
  its own population's rows.

### The 01.00.44 round

The round's twelve files change storage, defaults, and indexes, and none of them
rewrites row data. Three lock classes decide the window you run it in:

- Four `ShareUpdateExclusive` storage-parameter files (`_01`, `_04`, `_05`,
  `_06`): `ALTER TABLE ... SET (...)` touches catalog metadata only and does not
  block ordinary DML. `_04` and `_06` are separate files on purpose, because on a
  Timescale hypertable the setting propagates to every chunk, and that chunk walk
  must not hold the live tables' locks while it runs.
- Six `ACCESS EXCLUSIVE` metadata-only files: `_03` (server-side `uuidv7()`
  defaults on the child and workflow tables), `_07` through `_09` (per-column LZ4
  TOAST compression, where existing rows keep their current representation until
  the row is next rewritten), `_11` (the transactional archive-index drop), and
  `_12` (the queue's own default, isolated so the `jobs` lock is never held while
  queueing for a child table).
- Two non-transactional `DROP INDEX CONCURRENTLY` files (`_02` and `_10`, both
  carrying `-- taskq:no-transaction`), which take no `ACCESS EXCLUSIVE` lock at
  all.

Run the `ACCESS EXCLUSIVE` files in a quiet window. Each lock is brief, but a
queued `ACCESS EXCLUSIVE` request stalls every later statement on that table
behind it, so one long-running transaction turns a millisecond of DDL into a
queue-wide wait. If a transactional file fails on the lock timeout or a deadlock,
it rolled back whole: drain the holder and re-run `taskq migrate up`. The two
concurrent drops are re-run the same way, and the failure report names any
invalid index an interrupted attempt left behind.
