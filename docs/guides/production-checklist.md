# Production checklist

Use this page on deploy day. It lists the settings and checks that matter
when TaskQ runs as a fleet against a real database, with links to the guide
that explains each one.

## Database connections

- [ ] **Point session-scoped roles at Postgres directly, not at a
  transaction-mode pooler.** `LISTEN/NOTIFY` and advisory locks are
  session-scoped and break under transaction pooling. Set
  `TASKQ_PG_DSN_DIRECT` for the dispatcher pool, heartbeat pool, slot pool,
  notify connection, leader connection, migrations, the admin UI, `taskq
  doctor`, `taskq actor-config move-queue`, `taskq queue migrate`, and
  session-scoped workflow commands. Set `TASKQ_PG_DSN_POOLED`
  for the worker pool and client-side CLI commands. `TASKQ_PG_DSN` is the
  fallback for both.
- [ ] **Size `max_connections` from the pool arithmetic, not the pod count.**
  Each worker holds 4 dispatcher connections, 4 heartbeat connections, one
  notify connection, one leader connection, `int(max_concurrency * 1.5)`
  worker-pool connections, plus `max_concurrency + 1` direct slot-pool
  connections when a loop-scope `asyncpg.Connection` is registered. The
  elected leader adds two connections for the monitor and cron loops. A
  rolling deploy briefly doubles the total.
- [ ] **Keep LISTEN connections session-scoped.** A listener holds one
  connection for the life of the stream and is never handed across a process
  fork. The admin and progress routers are built this way; any listener in
  your app must be too.
- [ ] **Apply and verify the database roles on deploy day.** After migrations,
  run `taskq roles apply`, then `taskq roles verify` with the same schema,
  owner, migration, and runtime role options, plus `--exclude-workflows` when
  the deployment sets `TASKQ_WORKFLOWS_ENABLED=false` on workers **and**
  `TASKQ_ADMIN_UI_WORKFLOWS_ENABLED=false` on the admin UI, or
  `--exclude-leader` when non-leader workers set `TASKQ_LEADER_ENABLED=false`.
  Apply `--exclude-leader` only to the non-leader workers' runtime role: the
  admin UI reads `maintenance_leader` unconditionally, so it and the dedicated
  leader need their own runtime role applied without `--exclude-leader`.
  Verification is read-only and fails closed with the offending role, object,
  and privilege when a required grant, default privilege, ownership, or
  membership is missing or a forbidden privilege is present. See
  [Database roles](database-roles.md#apply-and-verify).

See [Deployment](deployment.md) for DSN setup, [Database roles](database-roles.md)
for the role baseline, and [Scaling](scaling.md) for the full connection
formula.

## Boot and configuration checks

- [ ] **Keep `TASKQ_QUEUES_STRICT` on in production.** A worker projected
  onto a queue its app cannot see then refuses to boot with a clear error.
  Set it in code (`WorkflowApp(queues_strict=True)`) or through the
  environment; the two combine, and the environment can only add strictness.
- [ ] **Choose strict boot guards for supervised workers.** Where a process
  supervisor restarts a crashed replica and the worker's registry covers its
  own queue set, set:

  ```text
  TASKQ_RATE_LIMIT_SYNC_FAILURE_POLICY=error
  TASKQ_ACTOR_QUEUE_COVERAGE_POLICY=error
  TASKQ_ACTOR_QUEUE_DRIFT_POLICY=error
  ```

  These turn three silent boot-time degradations into `WorkerBootError`
  refusals: reservation slots that can never serve their cap, actors routed
  to queues this worker never dispatches, and a code literal that disagrees
  with the stored assignment. Keep coverage at `warn` when one registry is
  intentionally shared across workers with different queue subscriptions. Do not leave `TASKQ_FORCE_UPDATE_ACTOR_CONFIG` set to work
  around a drift refusal; it owns structural `metadata` only.
- [ ] **Follow the four-step procedure for operator queue moves.** Relax
  `TASKQ_ACTOR_QUEUE_DRIFT_POLICY` and `TASKQ_ACTOR_QUEUE_COVERAGE_POLICY`
  to `warn` fleet-wide, run `taskq actor-config move-queue`, add the target
  queue to `TASKQ_QUEUES` while keeping the old queue through the drain,
  then deploy the matching `@actor(queue=...)` or workflow step queue
  declarations and restore `error`. Flipping the stored assignment while
  pods still boot with the old literal or queue set makes every restart a
  crash loop. Before retiring the old queue, retarget or clear any durable
  override rows it still pins and prove it safe with `taskq queues
  retirement-status`.
- [ ] **Check the workflow version stamp before deploying.** Renaming or
  removing a node strands in-flight runs at that node. `taskq flows status
  --app` compares a run's node inventory against the current registry and
  names stranded nodes.

## Web surfaces and tenant isolation

- [ ] **Authenticate and authorize per-job progress endpoints.** In a
  multi-tenant deployment, `taskq.web.progress.create_router` fails closed
  without `auth_dependency` outside dev, but `auth_dependency` only proves
  who is calling. Pass `authorize_job` (a `JobAuthorizer`) as well so
  `/api/job/{job_id}/progress/stream` and `/api/job/{job_id}/state` verify
  ownership before touching Redis, SSE slots, or Postgres. Live streams
  re-check authorization on the heartbeat cadence.

See [Progress](progress.md) for the progress router and its authorization
hook.

## Tuning

- [ ] **Size Postgres for durability and concurrency.** Do not use
  `fsync=off`, `synchronous_commit=off`, or `full_page_writes=off` in
  production. Size `max_wal_size` (for example `4GB`) and
  `checkpoint_timeout` (for example `3600s`) so checkpoints stay off the
  latency path under fan-out. At-least-once delivery is only as durable as
  the WAL.
- [ ] **Set the lease above real runtimes.** A lapsed lease is reclaimed and
  the job runs again, so `TASKQ_LOCK_LEASE` and the heartbeat settings must
  cover your slowest legitimate body. The loader enforces the lower bound:
  `lock_lease >= max(heartbeat_interval, heartbeat_command_timeout) +
  (max_heartbeat_failures + 1) * (heartbeat_interval +
  heartbeat_command_timeout)`.
- [ ] **Respect the fan-in bound of 1000 parents per join.** Above that,
  partition by document or use `child_driven=True`. A join with roughly 2300
  parents is refused at build with `FanInBoundExceededError`.
- [ ] **Leave the sweep cadence at its default unless you have evidence to
  change it.** The timer due-drain loop drains until empty within a tick, so
  a large timer backlog costs one tick, not one tick per timer.

See [Configuration](configuration.md) and [Maintenance sweeps](maintenance-sweeps.md).

## Migrations

- [ ] **Treat migrations as forward-only.** Every migration has a ledger
  identity `(phase, number)`; a duplicate identity is refused at apply.
  There is no down migration. To revert, restore from a backup.
- [ ] **Run migrations before workers claim work.** Apply pending migrations
  first, then start workers, then start clients. The migration runner uses a
  bounded `ddl_lock_timeout` and fails cleanly when a queued `ACCESS
  EXCLUSIVE` lock blocks the fleet; find the holder and re-run.
- [ ] **Apply workflow schema changes in the pre phase.** The
  fairness-cohort backstop is the exception: apply
  `01.00.37_01_post_wf_fairness_cohort_check` only after every worker runs
  the release that stamps the cohort.

See [Deployment](deployment.md) and [Upgrading](upgrading.md).

## What you can promise users

- Jobs are delivered at least once. The terminal write's compare-and-swap
  and the step ledger keep effects exactly once per attempt budget, provided
  your actors use a stable business key for idempotent writes.
- A workflow run's state is its rows. A worker crash, deploy, or failover
  resumes from the ledger: succeeded substeps replay for free, held waits
  re-park, and the cursor never moves backwards.
- A hold is a row. The worker's slot is released while the body waits on a
  human or a deadline, so one worker can carry thousands of parked runs.
  The hold identity is `(workflow, node_key, signal, COALESCE(map_index,
  -1), epoch)`, so per-item holds in a map are distinct rows.

See [Workflows](workflows.md) and [Jobs and clients](jobs-clients.md).
