# The production checklist

One page for deploy day: the landmines that only fire under a fleet,
the fences you must respect at wiring, the tuning contract, and the
migration rules — each rule cross-linked to the page that teaches it.
Nothing here is new law; this page collects the operational invariants.

## Connections: the DSN split and the PgBouncer wall

- [ ] **`TASKQ_PG_DSN` points at Postgres DIRECTLY** — never at a
      transaction-mode PgBouncer. Session-scoped machinery
      (`LISTEN/NOTIFY`, `pg_try_advisory_lock`) silently breaks under
      transaction pooling: the leader's advisory lock drops when the
      session is released, the listeners go deaf. The worker carries
      **up to four pools plus dedicated connections** — the dispatcher,
      heartbeat and per-slot pools are DIRECT by contract, only the
      worker_pool may traverse PgBouncer. Split DSNs per side:
      `TASKQ_PG_DSN` (direct) + `TASKQ_PG_DSN_POOLED` (pooled); both
      fall back to the direct one if unset.
      → [deployment.md — the production checklist](deployment.md#production-checklist), [workers.md — PgBouncer compatibility](workers.md#pgbouncer-compatibility)
- [ ] **Size `max_connections` for the POOL ARITHMETIC, not the pod
      count.** At the defaults a worker without the conditional slot pool
      settles at a floor of 5 sessions (7 as leader), and the per-slot path
      settles at 6 sessions (8 as leader); both peak at the pool sizes (see
      ops.md's tables): every pool maintains `TASKQ_POOL_MIN_SIZE=auto`'s floor of one
      connection (zero when a credential provider is active, so rotation
      can still refresh it), and the per-slot path adds
      `max_concurrency + 1` direct connections per worker, with a
      credential-rotation window peaking at `2 × (max_concurrency + 1)`.
      Ten workers at
      `max_concurrency=16`: ~340 connections steady, ~510 on the
      per-slot path. Your application's own pools ride on top.
      → [ops.md — Sizing](ops.md#4-sizing-workers-and-postgres-connections), [deployment.md — the two DSNs](deployment.md#worker-deployment)
- [ ] **Fork-safety landmine (the listeners):** a LISTEN connection is
      session-scoped and travels badly — one pool slot for the stream's
      life, never a direct connection handed across a process fork, and
      the run-scoped backfill bounded. The SSE/progress listeners are
      built to this shape; an app-side listener must be too.
      → [progress.md — the push transport's landmines](progress.md#the-push-transport-the-sse-streams-primary-leg), [agent-fleet.md — the approval listener](agent-fleet.md)

## The capability fences: what the boot refuses, what the fleet refuses

- [ ] **One actor, one queue.** `actor_config` is keyed by actor; a
      cohort split across two queues is refused at boot
      (`workflow-projection-skipped`). The wiring REPORTS the derived
      join's conflict at validate time (the W6 warning names the actor,
      both queues, and the distinct-actor remedy) — fix it at the wiring
      (`RouteArm(actor=..., queue=...)`), never at 3am.
      → [api-reference/workflows.md — W6](../api-reference/workflows.md), [workflows.md — the placement law](workflows.md)
- [ ] **The boot projection covers the WHOLE cohort surface** — the
      wired nodes, the map attachments, the chains, and the typed
      route's arms' effective placements. If a queue your bodies stamp
      receives no `actor_config` row, no worker listens: the rows
      strand (the strict-queue worker never claims them). A boot that
      strands silently is a defect — report it, don't provision around
      it.
      → [docshelf.md](docshelf.md)
- [ ] **`TASKQ_QUEUES_STRICT` fail-fast** — a worker projected onto a
      queue its app cannot see refuses to boot loudly. Keep it on in
      production — declare it in code on the app
      (`WorkflowApp(queues_strict=True)`) or via the env; the faces
      OR-combine and the env can only add strictness, never silence a
      declared contract.
      → [workers.md](workers.md), [configuration.md](configuration.md)
- [ ] **Choose the strict boot guards for each supervised worker.** Where a
      process supervisor retries a crashed replica and this worker's registry
      should be covered by its own queue set, set
      `TASKQ_RATE_LIMIT_SYNC_FAILURE_POLICY=error`,
      `TASKQ_ACTOR_QUEUE_COVERAGE_POLICY=error`, and
      `TASKQ_ACTOR_QUEUE_DRIFT_POLICY=error`. They turn the three silent
      boot-time degradations — reservation slot rows that can never serve
      their cap, actors routed to queues this worker never dispatches, and a
      code literal that disagrees with the stored assignment — into
      `WorkerBootError` refusals that deregister the worker row and start no
      loops, cron schedules, or probes. Keep coverage at `warn` when an
      intentional split-queue fleet shares a registry across workers with
      different subscriptions; the guard judges each worker's own set. The
      policies are orthogonal to `TASKQ_QUEUES_STRICT`; on a fixed single
      topology keep both on, they close the loop from opposite ends. Never
      leave `TASKQ_FORCE_UPDATE_ACTOR_CONFIG` set to work around a drift
      refusal — it owns structural `metadata` only.
      → [workers.md — Strict boot guards](workers.md#strict-boot-guards), [workers.md — the drift-guarded rolling move](workers.md#rolling-an-actors-queue-with-the-drift-guard-on), [api-reference/exceptions.md](../api-reference/exceptions.md)
- [ ] **Operator queue moves under the actor-queue guards follow the four-step
      procedure** — relax `TASKQ_ACTOR_QUEUE_DRIFT_POLICY` (and
      `TASKQ_ACTOR_QUEUE_COVERAGE_POLICY` when enabled) to `warn` fleet-wide,
      run `taskq actor-config move-queue`, add the target queue to
      `TASKQ_QUEUES` while retaining the old queue through drain (respecting
      `TASKQ_QUEUES_STRICT`) and deploy the matching `@actor(queue=...)` /
      workflow `step(..., queue=...)` declarations, then restore `error` once
      subscriptions and literals agree. Flipping the stored assignment while
      pods still boot `error` on the old literal or old queue set makes every
      restart during the move a crash-loop.
      → [workers.md — the drift-guarded rolling move](workers.md#rolling-an-actors-queue-with-the-drift-guard-on)
- [ ] **Versioning contract (the stamp read):** a workflow definition
      carries a content stamp; a redeploy that renames or removes a
      node strands in-flight runs at that node (they zombie) —
      `flows status --app` compares the run's node inventory against
      the CURRENT registry and NAMES the stranded nodes. Read the stamp
      before you deploy; never rename a live node's key.
      → [workflows.md — the versioning contract](workflows.md#the-in-flight-versioning-contract), [upgrading.md](upgrading.md)

## Web surfaces and multi-tenant isolation

- [ ] **Authenticate AND authorize per-job progress endpoints in multi-tenant
      deployments.** `taskq.web.progress.create_router` fails closed without
      `auth_dependency` outside dev, and `auth_dependency` proves *who* is
      calling — not whether that caller owns a specific `job_id`. When
      exposing `/api/job/{job_id}/progress/stream` or `/api/job/{job_id}/state`
      to non-admin users, pass `authorize_job` (`JobAuthorizer`) alongside
      `auth_dependency` so both endpoints verify ownership before touching
      Redis, SSE slots, or Postgres and live streams re-check authorization on
      the heartbeat cadence.
      → [progress.md — Per-job authorization (multi-tenant)](progress.md#per-job-authorization-multi-tenant)

## Tuning contract

- [ ] **Postgres:**
      size `max_connections` from the fleet arithmetic above (for example,
      `max_connections=1000` on large fleets). Never use `fsync=off`,
      `synchronous_commit=off`, or `full_page_writes=off` in production —
      leave WAL durability on and instead size `max_wal_size` (e.g., `4GB`
      to keep checkpoint cadence off the latency path under high fan-out)
      and `checkpoint_timeout` (e.g., `3600s`). The contract:
      every durably queued job must survive a crash — the queue's
      at-least-once delivery is only as durable as the WAL.
      → [scaling.md](scaling.md), [ops.md — Sizing](ops.md#4-sizing-workers-and-postgres-connections)
- [ ] **The lease and the reclaims:** a lapsed lease is reclaimed at
      ~90 s worst case; the reclaim runs the body again (at-least-once —
      the terminal write's CAS fences the lapped attempt's terminal).
      Tune `TASKQ_LOCK_LEASE` and heartbeat settings above your bodies' worst
      real runtime, not above your hopes.
      → [ops.md — the stuck-job row](ops.md), [workers.md — heartbeat and liveness](workers.md#heartbeat-and-liveness)
- [ ] **Workflow fan-in bound: 1000 parents per join.** A map past it
      partitions by document (the honest partition) or takes the
      `child_driven=True` escape (the join counts its terminal children
      from the edge ledger). A chunk-level fan of ~2300 into one join is
      refused at build — `FanInBoundExceededError` is the wall's name.
      → [workflows.md — the fan-in bound](workflows.md), [docshelf.md](docshelf.md)
- [ ] **The sweep cadence:** the leader's sweeps (the signal expiry, the
      timer due-drain, the join re-derive) run on one cadence — the
      timer's due-drain DRAINS until empty per tick (batch-bounded per
      iteration), so a 10K-timer backlog costs one tick, not
      `N × 30s`. Keep the cadence at its default unless the bands move.
      → [workflows.md — the durable timer](workflows.md#the-durable-timer-the-clock-is-a-resolver), [maintenance-sweeps.md](maintenance-sweeps.md)

## The migration law

- [ ] **Forward-only, ledger-identified.** Every migration carries a
      ledger identity `(phase, number)`; the loader REFUSES a duplicate
      identity loudly (a two-lane merge shipping the same number fails
      closed at apply — renumber the later landing, the reads decide by
      the file's committed timestamp). There is no down migration: to
      revert, restore from backup.
      → [deployment.md — migrations under a running fleet](deployment.md#migrations-under-a-running-fleet-what-rides-what-must-wait)
- [ ] **`apply_pending_locked` before the workers claim** — the
      migrate → workers → clients discipline; the runner's 30s
      `ddl_lock_timeout` gives up cleanly when a queued `ACCESS
      EXCLUSIVE` parks the fleet's queries (find the holder, re-run).
      DDL against live tables mid-deploy surfaces as a brief
      `InvalidCachedStatementError` — transient by design, the pool
      re-prepares next tick.
      → [deployment.md](deployment.md#migrations-under-a-running-fleet-what-rides-what-must-wait), [ops.md](ops.md)
- [ ] **Workflow schema DDL lands in the pre phase; the fairness-cohort
      backstop is the post-phase exception.** Each workflow DDL file
      declares its lock class in its header. Apply
      `01.00.37_01_post_wf_fairness_cohort_check` only after every worker
      runs the release that stamps the cohort.
      → [upgrading.md — the fairness-cohort deploy procedure](upgrading.md#workflow-rows-carry-a-fairness-cohort)

## The durability story (what you can promise your users)

- The queue delivers **at-least-once**; the terminal write's CAS and
  the ledger's arbiters make the EFFECTS exactly-once per attempt
  budget — the idempotency discipline is the author's (a stable
  business key per fan-out chunk).
  → [jobs-clients.md — idempotency](jobs-clients.md), [ops.md §5](ops.md)
- A workflow run's state is the ROWS — a crash anywhere (worker SIGKILL,
  deploy, failover) resumes from the ledger: succeeded substeps REPLAY
  free, held waits re-park, the cursor never rewinds (GREATEST).
  → [workflows.md — the resume law](workflows.md), [docshelf.md — the crash scenarios](docshelf.md)
- A hold is a row: the worker's slot is RELEASED while the body waits on
  a human or a deadline — one worker can carry thousands of parked
  flows. The hold identity is
  `(workflow, node_key, signal, COALESCE(map_index, -1), epoch)` —
  per-item holds in a map are distinct rows.
  → [workflows.md — HITL holds](workflows.md#hitl-humans-are-rows), [docshelf.md](docshelf.md)
