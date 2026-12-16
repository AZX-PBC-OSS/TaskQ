# Comparing TaskQ with alternatives

This guide is for an engineer deciding whether TaskQ belongs in a production system. It compares TaskQ with tools that solve overlapping problems, describes what each one is actually good at, and names the cases where TaskQ is the wrong choice.

The comparisons reflect TaskQ 0.3.x and the public documentation of the other tools as of December 2026. Check current versions before making a long-lived decision. For TaskQ itself, start with [Installation](installation.md) and [Quick start](quick-start.md).

## What TaskQ is

TaskQ is a Python 3.12+ library that stores jobs, queues, leases, retries, and workflow state in PostgreSQL. Producers insert rows; workers claim rows with a `FOR NO KEY UPDATE ... SKIP LOCKED` query; a heartbeat renews the lease; a maintenance leader reclaims work whose owner disappeared. There is no broker to deploy.

The important consequences:

- A job insert can join the same transaction as your application write when both use the same database.
- Redis is optional. It is used for real-time progress fanout and, by default, for distributed rate-limit state. Rate limits can use Postgres or an in-process store instead. Without Redis, the admin UI polls Postgres rather than streaming progress.
- Python is the only supported application language.
- PostgreSQL 18.6 or newer is required. The server version is checked at startup.
- TaskQ is pre-1.0. Use a narrow version range.

The workflow engine (`taskq.workflows`, called TaskQFlow below) is a separate import that adds DAG wiring, signals, durable timers, fan-out and reduce, child flows, and run-level admission rules. It uses the same job table and workers as plain actors.

## At a glance

| Tool | Infrastructure required | Async Python and typing | Workflows and DAGs | Rate limiting and tenant fairness | Admin UI and DLQ | Best fit |
|---|---|---|---|---|---|---|
| **TaskQ** | PostgreSQL 18.6+. Redis optional. | Async-native on `asyncio` and `asyncpg`. Pydantic payload and result models. Typed `ActorRef[P, R]` through `JobHandle[R]`. | TaskQFlow: typed steps, fan-out and reduce, child flows, signals, durable timers, loops, cross-run step cache, run keys. | Token bucket, sliding window, and concurrency reservations. Round-robin queues with `fairness_key`, queue caps, and per-key caps. Denials do not consume retry budget. | Built-in FastAPI admin UI with fleet, jobs, queues, workers, workflows, schedules, and dead letters. DLQ capture and redrive in CLI, UI, and client. | Python services that already depend on Postgres and want jobs plus durable application workflows without a second system. |
| **Celery** | A broker (RabbitMQ, Redis, SQS, and others). A result backend for results and canvas workflows. | Synchronous task model. Celery 5.5+ offers opt-in Pydantic argument validation, but enqueue and result objects are not typed end to end. | Canvas primitives: chain, group, chord. Chords need a result backend and result-backend bookkeeping. No durable signals or first-class HITL holds. | Per-task `rate_limit` is enforced per worker instance, not fleet-wide. Global limits require dedicating a queue and its workers. No tenant partition model. | Flower is a separate monitoring app. Dead-letter behavior depends on broker configuration; redrive is not an application-level workflow. | Existing Python estates, broad broker support, large ecosystems, and workloads where broker throughput is the priority. |
| **Temporal** | Temporal Server with persistence and visibility stores, or Temporal Cloud. Workers in one or more languages. | SDKs for Go, Java, TypeScript, Python, .NET, PHP, Ruby, and Rust. Async Python SDK. Payload conversion is configured by SDK converters rather than one shared Pydantic contract. | Event-sourced workflow history, deterministic replay, activities, signals, timers, child workflows, multi-year runs, reset and versioning tools. | Worker concurrency and task-queue routing are configurable. Per-tenant fairness and third-party API limits are application concerns. | Temporal UI and CLI expose workflow history. Failure handling is workflow-level; there is no queue-style dead-letter episode. | Polyglot organizations, long-running sagas, strict replay semantics, and teams prepared to run or buy a workflow platform. |
| **LangGraph** | The library plus a checkpointer (Postgres, SQLite, or memory) and optionally LangSmith or Studio. No worker queue. | Python and TypeScript. Typed graph state. Async execution and streaming. | Agent graphs with checkpointed thread state, interrupts, time travel, subgraphs, and streaming. Execution is driven by the caller or Agent Server. | Not part of the checkpoint layer. You add limiters in nodes or use external infrastructure. | LangSmith Studio for traces and graph inspection. No job queue, DLQ, or fleet console. | LLM agent loops, message and tool state, token streaming, and teams already using the LangChain ecosystem. |
| **Prefect, Dagster, Airflow** | A scheduler or orchestration server, metadata database, API and UI, plus workers or run infrastructure. Dagster adds a daemon and code locations. Airflow adds a DAG processor. | Python-first authoring in all three. Async support varies by product and execution model. Typing is not enforced end to end across every layer. | Data pipelines, assets, partitions, backfills, sensors, cross-run schedules, and lineage. Strong for batch and platform workflows. | Platform concurrency pools, queues, and work pools. Not admission control for request-path application jobs. | Rich data-platform UIs, lineage, logs, and retries. Failed runs are inspectable, but there is no application job DLQ. | Data engineering, ETL, asset lineage, backfills, and cross-team pipeline platforms. |
| **Simple pub/sub** (`LISTEN/NOTIFY`, Redis Pub/Sub, Redis Streams) | A PostgreSQL or Redis instance. | Depends on the client. No job abstraction or typed handlers. | None by itself. Redis Streams gives a durable log and consumer groups, not a workflow engine. | None built in. You build token buckets and concurrency control around the channel. | None. Redis Streams has pending-entry inspection; no job admin or dead-letter redrive. | Cache invalidation, UI updates, ephemeral notifications, and event fanout where loss is acceptable or the consumer owns durability. |
| **Hand-rolled `jobs` table** | PostgreSQL only. | Whatever you write. | None until you build it. | None until you build it. | None until you build it. | A first prototype, a very small internal tool, or a team prepared to own the queue implementation. |

## The limits of TaskQ

TaskQ does not replace every tool in this guide. These are real constraints:

- It needs a direct, session-mode Postgres connection for `LISTEN/NOTIFY` and advisory locks. Transaction-mode PgBouncer breaks those features, so plan a split direct and pooled DSN.
- The PostgreSQL 18.6 floor can rule out managed instances that have not reached that patch level.
- It is Python-only and Postgres-only. There is no broker protocol, no Go or TypeScript worker, and no managed control plane.
- It is pre-1.0. Check the changelog and constrain versions. Breaking changes may arrive in minor releases.
- PostgreSQL write throughput, vacuum, index maintenance, and connection limits become your queue's limits. Measure your workload instead of assuming a number.
- TaskQ provides at-least-once execution. A worker can die after a side effect and before the result commit, so handlers still need idempotency.
- TaskQFlow does not provide Temporal-style event history or deterministic replay. Bodies may use the clock, randomness, or threads; completed steps are memoized, but the failing step can run again.
- There is no asset catalog, data lineage, backfill UI, or cross-team pipeline platform.
- There is no LLM message graph, token streaming, or long-term memory store.
- The admin UI fails closed in non-development environments. It needs an auth dependency, or an explicit opt-out when a trusted proxy handles auth.

Those limits define the trade for a small operational footprint. Whether the trade is good depends on the workload.

## TaskQ compared with Celery and Redis-backed queues

Celery is the most common reference point for Python background jobs. RQ, Arq, and Dramatiq occupy similar ground with different amounts of machinery. They all put a broker or Redis between your application and the worker.

### Transactional enqueue is the biggest practical difference

With a broker, the application commit and the job publish are separate operations. Django projects commonly use `transaction.on_commit()` to avoid publishing jobs for rolled-back work. That fixes the rollback case, but a process crash between the commit and the publish still loses the job unless you add an outbox and a relay.

TaskQ writes the job row in the same database transaction as the domain row:

```python no-exec - illustrative, needs an actor and a database connection
import asyncpg

from taskq import TaskQ


async def create_order(tq: TaskQ, conn: asyncpg.Connection, order_id: str) -> None:
    async with conn.transaction():
        await conn.execute(
            "INSERT INTO app.orders (order_id) VALUES ($1)",
            order_id,
        )
        await tq.enqueue(
            send_receipt,
            ReceiptPayload(order_id=order_id),
            idempotency_key=f"receipt:{order_id}",
            connection=conn,
        )
```

If the transaction rolls back, neither row exists. If it commits, the worker can see the job. The wakeup is sent after commit, so a worker never sees a job that is not durable.

Two caveats matter. The connection must point at the same database as the TaskQ schema. Keep the transaction short and do not perform external network I/O while it is open. A second concurrent write on the same in-flight connection is refused with `ConcurrentConnectionError` rather than corrupting the transaction.

### Async and typing

TaskQ is built on `asyncio` and `asyncpg`, and its client, worker, and actor path are async. Sync actors are supported through an executor, but the main path does not bridge through threads.

Celery is not async-first. Its worker and task model are synchronous, and calling async code from a task generally requires a bridge or a different queue. Celery 5.5 added opt-in Pydantic argument validation with `pydantic=True`, and 5.7 can accept model instances directly in `delay()`. That is useful. It is still not the same as TaskQ's inferred chain:

```python no-exec - illustrative, needs an actor and payload model
from taskq import actor


@actor
async def send_receipt(payload: ReceiptPayload) -> ReceiptResult:
    ...


handle = await tq.enqueue(send_receipt, ReceiptPayload(order_id="ord_101"))
result: ReceiptResult = await handle.wait()
```

The payload and result types are carried by `ActorRef[P, R]`, and `JobHandle[R].wait()` returns `R`. Pydantic validates at the boundary. The project checks the library with pyright in strict mode. Celery's `AsyncResult` is dynamically typed, so the result type is a convention in your code.

### Workflows

Celery Canvas gives you `chain`, `group`, and `chord`. These are choreography primitives built from messages and, for chords, result-backend bookkeeping. The Celery documentation notes that a chord whose header outlives `result_chord_expires` can lose its bookkeeping and never run its body. Chords require a result backend and some backends are explicitly unsupported.

TaskQFlow gives you a DAG with typed edges, a step ledger, durable signals, durable timers, child flows, and exactly-once joins for completed steps. A human approval is a row that releases the worker slot, not a process waiting in memory. A timer is a row resolved by a sweep, not a sleeping coroutine.

That does not make Celery Canvas useless. For short-lived fan-out and callback chains, Canvas is compact and well understood. For a workflow that must survive a deploy, wait three days for a human, and resume with typed inputs, TaskQFlow is the stronger fit.

### Rate limits and tenant fairness

Celery's `rate_limit` is enforced per worker instance. The documentation is explicit that a global limit requires dedicating a queue and its workers. The documentation also warns that rate-limited tasks still occupy prefetch slots, so a burst of one rate-limited task can starve unrelated tasks on the same worker.

TaskQ's limits are fleet-wide when backed by Redis or Postgres. The in-memory backend is per process and is not a fleet-wide limiter. Three primitives compose:

- `TokenBucket(name, capacity, refill_per_second, backend=...)`
- `SlidingWindow(name, limit, window, backend=..., style="log" | "gcra")`
- `ConcurrencyReservation(name, slots, lease)`

Actors and workflow steps declare them by name or instance. A denial reschedules the job without consuming retry budget and without writing an attempt row. For multi-tenant queues, `round_robin` mode plus `fairness_key` interleaves tenants, the queue's `max_concurrent` setting puts a hard fleet-wide cap on the queue, and `max_concurrent_per_key` caps one tenant. The queue cap is a hard leased-slot cap, unlike the best-effort `actor_config.max_concurrent` damper.

Celery can match some of this with broker priorities, dedicated queues, and custom middleware. The difference is that this becomes application code you own, and `rate_limit` is easy to misread as global because it is per worker.

### Operations, admin UI, and dead letters

Celery deployments usually add Flower for monitoring. Flower is a separate process. TaskQ ships an admin UI in the library, including fleet overview, queues, jobs, workers, schedules, workflows, rate limits, reservations, and dead letters. Write actions are CSRF-protected and audited, and the UI fails closed outside development.

Dead letters are also different. Celery dead-letter behavior depends on the broker. RabbitMQ can use dead-letter exchanges; Redis has no equivalent built in. You own the policy, the storage, and the redrive procedure. TaskQ opens a dead-letter episode for every terminal `failed` or `crashed` job, except a workflow run root, which the workflow engine owns. `taskq dlq list`, `taskq dlq show`, `taskq dlq redrive`, and `taskq dlq discard` operate on those episodes. For an ordinary job, redrive clones the source, and the source stays terminal so the same work cannot be re-run twice.

### Where Celery wins

Celery is the better choice when:

- You need one broker shared by Python, Ruby, Go, or Java services.
- You already run a mature Celery platform with dashboards, routing, and operational knowledge.
- Your workload is dominated by raw dispatch throughput and you have measured that a broker is the right tool.
- You depend on a Celery integration or provider that has no TaskQ equivalent.
- You need a result backend that spans many storage systems.

### RQ, Arq, and Dramatiq in one paragraph

RQ is Redis-backed and sync-first, with a separate dashboard. Arq is async-native and deliberately small: Redis, retries, cron, and no workflow platform. Dramatiq is broker-backed and middleware-oriented, with retries and rate limiting assembled from middleware. None of them gives you a job insert in the same Postgres transaction as your domain row, end-to-end Pydantic typing, built-in tenant fairness, or a workflow engine with durable signals. If your application already lives in Postgres and your async code is the center of gravity, TaskQ removes a separate broker from the architecture. If you want the smallest possible Redis job runner and do not need those properties, Arq or RQ is a reasonable choice.

## TaskQ compared with Temporal

Temporal is the most complete durable execution platform in this comparison. The question is whether you need its full model.

### The architectural difference

Temporal records every workflow decision in an event history and replays that history to rebuild workflow state. Workflow code must be deterministic; activities hold the side effects. A Temporal cluster (or Temporal Cloud) provides the history service, task routing, visibility, and the UI. Workflows can run for years.

TaskQ stores each step as a job row and each wait as a hold row. There is no event-history replay service. When a body resumes, it runs from the top, and the step ledger returns recorded results for completed steps. Workflow structure is captured at create time, and a redeploy is adopted at the next node claim. Each node claim records a `code_version` hash so an operator can see which code ran which attempt. There is no per-run code snapshot; the documented escape is cancel and re-run under a new key.

TaskQ does not require deterministic workflow code. That is a real convenience for application workflows that read the clock or call an LLM. It also means TaskQ cannot offer Temporal's replay guarantees. The failing step can run again, so external side effects still need idempotency.

### What TaskQ and TaskQFlow give you

Inside your existing Postgres, TaskQFlow covers a large part of everyday durable workflow work:

- Typed steps with promise arguments as edges, validated at compile time.
- Fan-out over runtime-sized lists with an exactly-once join.
- Child flows that a step spawns and joins.
- Typed routes and loops with budgets.
- `ctx.wait_signal(...)` for human approvals, with holds listed and resolved by ID.
- `ctx.wait_until(...)` for durable timers that release the worker slot.
- `cache=True` for cross-run reuse of a deterministic step result.
- `run_key` for idempotent creates, and `unique_for` with `identity_key` for windowed deduplication.
- `max_active_runs` and `run_reservations` for admission control.
- `on_terminal` for one bounded callback per run incarnation.
- Progress events, OpenTelemetry spans, and an admin run explorer.
- In-flight revision visibility through `jobs.code_version`.

For a document pipeline that enriches files, calls an LLM, waits for a human to approve publication, and fans out over a variable list, that is most of what you need. It runs on the Postgres you already back up and monitor.

For LLM calls, a `TokenBucket` can model a provider quota, a `ConcurrencyReservation` can cap simultaneous requests, and step queue placement can isolate slow model calls from fast database steps.

### Where Temporal wins

Choose Temporal when any of these are hard requirements:

- Workflows must run for months or years with history truncation, continue-as-new, and a mature versioning story.
- Several languages must implement workflows and activities against the same service.
- Workflow determinism and replay are part of your correctness argument.
- You need Temporal's visibility, namespaces, reset, batch operations, and operational tooling.
- You want a vendor-supported control plane (Temporal Cloud) and a dedicated platform team.

TaskQ has no equivalent of Temporal's history service, multi-language SDKs, namespaces, or reset tooling. If a workflow is a core business process that must survive for years and be inspectable decision by decision, Temporal is the more defensible choice.

### The 90 percent question

The useful test is what your workflow actually needs. TaskQFlow is enough when the workflow is a DAG of application steps with waits, retries, and fan-out, and when a Postgres row is an acceptable unit of truth. Temporal is worth its operational cost when the workflow itself is a long-lived, versioned business asset, or when polyglot workers are non-negotiable.

As a rule of thumb, if about 90 percent of the workflow is application steps, waits, and fan-out, TaskQFlow handles that part. The remainder is usually platform work such as polyglot workers, long-history replay, and namespace operations, which is where Temporal earns its cost.

Running both is also legitimate. Use Temporal for the few workflows that need it, and TaskQ for the application jobs and shorter operational workflows around them. Do not run both for the same workflow.

## TaskQ compared with LangGraph

LangGraph is an agent graph runtime. TaskQFlow is an application workflow engine. They overlap at the point where both need durable state for a multi-step process with human approval.

### Different concerns

LangGraph's state is a thread-scoped graph state, persisted by a checkpointer. A `thread_id` identifies the thread. `interrupt()` pauses a node, and `Command(resume=...)` continues it. On resume, the node restarts from its beginning, and the documentation explicitly warns that side effects before an interrupt must be idempotent. LangGraph also provides long-term stores, streaming, subgraphs, time travel, and LangSmith integration. A production checkpointer such as `PostgresSaver` makes the state durable.

TaskQFlow's state is a set of job, step-ledger, and hold rows. A step is a job with typed inputs. A human wait is a hold row with an optional deadline. A timer is a hold row resolved by a sweep. A completed step is memoized, so a replay returns its recorded result. The run is visible in the admin UI as rows, not as a checkpoint blob.

### What TaskQFlow does better for workflow-oriented work

- Fleet-wide execution. Workers are separate processes, with leases, crash recovery, and queue concurrency.
- Admission control. Rate limits and reservations apply to steps, `max_active_runs` applies to runs, and queue caps and per-key caps apply to queues and tenants.
- Operational surfaces. The admin UI lists runs, holds, node failures, and dead letters; `taskq flows` commands inspect and resolve.
- Fan-out and reduce with an exactly-once join for completed items.
- Child flows with a typed join.
- Cross-run step cache and run-key deduplication.
- Retry policy per node, with terminal failure propagation.
- Queue placement per step, so a slow LLM call can run on a different worker pool from a fast database step.

### What LangGraph does better for agent-oriented work

- Message history, tool calls, and model streaming are first-class.
- Token-level streaming is built for interactive agents.
- Checkpointer and store abstractions fit conversational memory.
- The LangChain integration ecosystem is much broader for models and tools.
- LangSmith gives trace-level agent debugging that TaskQ does not attempt to replicate.
- Graph interrupts and multiple pending interrupts are designed around interactive agent turns.

TaskQFlow has no message-history reducer, no token stream, no tool-call loop, and no long-term memory store. Its progress events are workflow progress, not model tokens. If your core problem is an agent conversation, LangGraph is the better runtime.

### Using them together

The clean composition is to keep the agent loop inside one TaskQ step, or to call a LangGraph graph from that step, and let TaskQFlow own the durable work around it:

1. TaskQ receives the request and writes a job row.
2. A workflow step runs the agent loop and returns a typed result.
3. A `wait_signal` hold asks a human to approve the result.
4. A fan-out step runs downstream actions for each approved item.
5. A terminal hook records the outcome or releases a tenant reservation.

This gives you TaskQ's crash recovery, retries, approvals, rate limits, and operational visibility while LangGraph remains responsible for the conversation. The boundary is explicit: TaskQ owns durable orchestration, LangGraph owns the agent state machine inside a step.

### Replacing checkpoint-based graphs

If you use LangGraph only for a DAG with an approval interrupt, TaskQFlow can replace it. The mechanical port is covered in [Migrating graph checkpoints](../guides/migrating-graph-checkpoints.md). The short version:

- `StateGraph` nodes become typed steps.
- Edges become promise arguments.
- `interrupt()` becomes `ctx.wait_signal(...)`.
- `Command(resume=...)` becomes `HitlClient.resolve(hold_id, payload)`.
- `Send` fan-out becomes `map_source`.
- The checkpointer is deleted; the rows are the persistence.

If you use LangGraph for model streaming, tool calling, or conversational memory, do not port it. Put it inside a step instead.

## TaskQ compared with Prefect, Dagster, and Airflow

These three are data-platform orchestrators. TaskQ is an application library. The overlap is "runs Python steps with retries and schedules", and the differences are everything around that.

### Prefect

Prefect turns Python functions into flows and tasks, with a server or Prefect Cloud for state, scheduling, events, and a UI. It supports dynamic task creation, caching, pause and resume, and deployments with work pools.

Choose Prefect when you want a Python-native orchestration platform for data and analytics pipelines, with a central UI and deployment model. Choose TaskQ when the work is part of your application request path, when the job must commit with the application row, and when you do not want another server and metadata database.

### Dagster

Dagster is built around assets, asset dependencies, checks, partitions, and lineage. It is excellent for understanding what data exists, how it was produced, and whether it is fresh. It runs a daemon, webserver, and code locations.

TaskQ has no asset catalog, no lineage graph, and no partition backfill system. If your team's main question is "which tables and models are stale, and what depends on them", Dagster is the right category of tool. TaskQ is for "run this application operation reliably, soon, with retries and visibility".

### Airflow

Airflow schedules DAGs of tasks and is designed as a platform: scheduler, DAG processor, API server, metadata database, and workers. It has a large operator ecosystem, pools, sensors, backfills, and a mature UI.

Use Airflow for scheduled batch pipelines and cross-system data movement. Use TaskQ for low-latency application jobs, transactional enqueue, per-tenant fairness, and workflows that wait on a human or a timer inside a product. Running both is common and reasonable: Airflow for the nightly data platform, TaskQ for the product's background work.

### The practical split

| Need | Better fit |
|---|---|
| "Send this receipt when the order commits" | TaskQ |
| "Process this upload, then wait for approval" | TaskQFlow |
| "Run this dbt model after the upstream table lands" | Dagster or Airflow |
| "Backfill 90 days of a partitioned dataset" | Dagster or Airflow |
| "Give me lineage from source table to dashboard" | Dagster |
| "Schedule a cross-team nightly pipeline" | Airflow or Prefect |
| "Show me every running application job and retry it" | TaskQ admin UI |

## TaskQ compared with simple pub/sub

PostgreSQL `LISTEN/NOTIFY`, Redis Pub/Sub, and Redis Streams are delivery mechanisms. TaskQ is a job system built on durable rows.

| Property | `LISTEN/NOTIFY` | Redis Pub/Sub | Redis Streams | TaskQ |
|---|---|---|---|---|
| Persistence | Notification only; not stored for a disconnected listener | None | Durable log, subject to trimming | Job, attempt, and workflow rows, plus an archive tier |
| Delivery | At most once, after commit | At most once | Consumer groups with acknowledgements and pending entries | Leased rows, at-least-once execution, crash reclaim |
| Retries and DLQ | None | None | Primitives only; you build the policy | Retry policy, dead-letter episodes, redrive and discard |
| Backpressure | None | None | Trimming and consumer lag; you build admission | `max_pending`, queue caps, per-key caps, queue pause |
| Idempotency | None | None | You build the key store | Idempotency keys and scopes, `unique_for`, singleton actors |
| Observability | Database statistics only | Redis connection statistics only | `XPENDING` and `XINFO` | Admin UI, OpenTelemetry, Prometheus metrics, structured logs |

### PostgreSQL LISTEN/NOTIFY

`NOTIFY` sends a payload to sessions listening on a channel. Notifications are delivered only after the notifying transaction commits, which is useful. They are not persisted for a listener that was disconnected, there is no acknowledgement, and the payload is a string under 8,000 bytes by default. A full notification queue can make transactions fail at commit.

TaskQ uses `pg_notify` as a wakeup hint. The job row is the truth. If a notification is lost, the worker's poll interval still finds the work. That is the correct use of `NOTIFY`: latency reduction, not durability.

Use raw `LISTEN/NOTIFY` for cache invalidation, config reload signals, and "something changed, go read the table" messages. Do not use it as a job queue.

### Redis Pub/Sub

Redis Pub/Sub is fire-and-forget. A subscriber that is disconnected misses the message. There is no backlog, acknowledgement, or retry. It is a good fit for progress fanout and live UI updates, which is exactly how TaskQ uses it when Redis is configured.

### Redis Streams

Redis Streams is a durable append-only log with consumer groups, `XACK`, `XPENDING`, `XCLAIM`, and `XAUTOCLAIM`. It is a real queue substrate. You can build retries, dead letters, and delayed work on top of it.

What you do not get is a job model. There are no typed actors, no Pydantic validation, no cron scheduler, no admin UI, no workflow engine, no Postgres transaction with your domain rows, and no schema migration story. Backpressure, idempotency keys, retry policy, and dead-letter redrive are yours to design. You also inherit Redis persistence and memory planning. TaskQ is a better fit when you want those features without building them.

### When simple pub/sub is enough

Use pub/sub instead of TaskQ when:

- Losing a message is acceptable, or the consumer can rebuild state from the database.
- You only need to wake a process, not to durably own work.
- The consumer is already idempotent and can poll the source of truth.
- You are streaming UI progress, not performing business transactions.

If the message represents work that must eventually happen, persist it. That applies whether you use TaskQ or another durable queue.

## TaskQ compared with a hand-rolled jobs table

A `jobs` table with `FOR UPDATE SKIP LOCKED` is a good first version. It is also the version that tends to be underestimated.

### The first 50 lines

```python no-exec - illustrative sketch, not a complete worker
async def claim_one(conn, worker_id: str):
    return await conn.fetchrow(
        """
        UPDATE app.jobs
        SET status = 'running',
            locked_by = $1,
            lock_expires_at = clock_timestamp() + interval '60 seconds',
            attempt = attempt + 1
        WHERE id = (
            SELECT id
            FROM app.jobs
            WHERE status = 'pending'
            ORDER BY id
            FOR UPDATE SKIP LOCKED
            LIMIT 1
        )
        RETURNING id, actor, payload, attempt, max_attempts
        """,
        worker_id,
    )
```

Then a loop calls the handler, marks the row succeeded or failed, sleeps, and repeats. It works in a demo, and for a small internal tool it may be enough.

### What shows up around day 90

| Problem | What you end up building | What TaskQ already provides |
|---|---|---|
| A worker dies mid-job | Lease expiry, a reclaim sweep, attempt accounting, and a distinction between crashed and failed | Heartbeats renew a 60-second lease. The maintenance leader reclaims expired rows, records a `crashed` outcome, and applies a retry policy. |
| An operator wants to stop a running job | A cancel flag, polling in the handler, a grace period, forced task cancellation, and a terminal verdict | `cancel_phase` moves from cooperative to forced. `cancellation_grace_period` defaults to 30 seconds and `cleanup_grace_period` to 10 seconds. A vanilla job that ignores both lands `abandoned`; a workflow node is handled by the workflow engine. |
| One tenant floods the queue | Per-tenant queues, fair dispatch, and a fleet-wide cap per tenant | `round_robin` queue mode with `fairness_key`, the queue's `max_concurrent` setting for a hard queue cap, and `max_concurrent_per_key` for a per-tenant cap. |
| The same job is enqueued twice | Idempotency keys, scopes, cleanup, and a collision policy | `idempotency_key` with `idempotency_scope`, `unique_for` for single enqueue, singleton actors, and `max_pending` backpressure. |
| A bulk import needs 50,000 rows | Chunking, `COPY`, partial failure handling, and progress tracking | `enqueue_batch()` for up to 1,000 typed items with failure policies, and `enqueue_batch_fast()` for 1,000 to 50,000 rows over `COPY`. The fast path has explicit limits: no idempotency collision handling and no per-job handles. |
| A failed job disappears | A failure table, a retention policy, and an operator redrive tool | A dead-letter episode opens for terminal `failed` and `crashed` jobs. For an ordinary job, redrive clones the source; discard closes the episode. Available in CLI, admin UI, and client. |
| A schema change needs a deploy | Migration ordering, lock timeouts, online index builds, and worker compatibility | A forward-only migration runner with pre and post phases, support for `CONCURRENTLY`, bounded lock waits, and startup refusal when a required pre-phase migration is missing. Some large index builds still use write-blocking locks; read the release notes. |
| An operator cannot see what is running | A custom dashboard or a set of SQL queries | The admin UI shows fleet, queues, jobs, history, workers, actors, batches, schedules, workflows, rate limits, reservations, leader state, and dead letters. Writes are CSRF-protected and audited. |
| Nobody knows why the queue is slow | Metrics, traces, logs, and alert thresholds | OpenTelemetry spans for enqueue, dispatch, attempt, and workflow steps; Prometheus metrics and a metrics endpoint; structured logs; alert-rule examples. |
| Old rows fill the table | Archival, pruning, and retention jobs | Terminal jobs move to `jobs_archive` after a per-status retention period, then expire. Event and workflow history have their own retention settings. |
| A queue must be paused | An ad hoc flag and a dispatcher check | `taskq queues pause` and `resume`, with the pause state stored in Postgres and enforced at claim time. |

The list is not an argument that hand-rolling is foolish. It is an argument that the 50-line version is the first 5 percent of the work. If you only need the first 5 percent, keep it simple.

### What TaskQ does not remove

You still own the database. That means:

- Capacity planning for connections, writes, and vacuum.
- Index maintenance and query tuning as the job table grows.
- Backup and restore, including the TaskQ schema.
- Credential rotation and TLS.
- PostgreSQL major-version upgrades and the TaskQ version cadence.
- Alert response when workers, the leader, or the replication lag misbehaves.
- Idempotency in your own handlers.

TaskQ reduces the amount of queue code you write. It does not remove the operational responsibility of running Postgres well.

## Quick Decision Guide

Use this as a starting point, then validate with a spike.

| If this is true | Pick |
|---|---|
| Your application is Python and async, already uses Postgres, and needs jobs that commit with domain writes | TaskQ |
| You need durable application workflows with human approvals, timers, fan-out, and retries inside the same Postgres | TaskQFlow |
| You need a polyglot broker shared across services and already operate one | Celery or a broker-native queue |
| You need event-sourced, deterministic, multi-year workflows with a dedicated platform | Temporal |
| You need an LLM agent runtime with message state, tool calls, and token streaming | LangGraph |
| You need a data platform with asset lineage, partitions, and backfills | Dagster, Airflow, or Prefect |
| You need to wake a process or update a UI and losing the message is acceptable | LISTEN/NOTIFY or Redis Pub/Sub |
| You need a durable event log and are prepared to build job semantics yourself | Redis Streams |
| You need a prototype in an afternoon and the failure modes are acceptable | A hand-rolled jobs table |

Some rules of thumb:

- Choose TaskQ when the database transaction boundary matters more than broker throughput.
- Choose Temporal when the workflow itself is the product and must live for years.
- Choose LangGraph when the agent loop is the product and the surrounding workflow is simple.
- Choose a data orchestrator when lineage, partitions, and backfills are the problem.
- Choose pub/sub when the message is a hint, not a unit of work.
- Do not choose any of them because the comparison table looks good. Run a spike with your own failure cases.

## Evaluate TaskQ in an afternoon

A short, concrete evaluation is more useful than a feature checklist.

1. Install TaskQ and start the bundled Postgres 18 stack. Follow [Installation](installation.md) and run `taskq migrate up`.
2. Define one actor and enqueue a job. Confirm that `handle.wait()` returns a Pydantic result.
3. Start a worker with `taskq worker --actors your.module:registry`. Confirm the job is claimed and completed.
4. Kill the worker with `SIGKILL` during a long job. Wait for the lease and the next reclaim sweep, then confirm the job is reclaimed. Inspect the row with `taskq job show <job_id>`.
5. Raise an exception in the actor until retries are exhausted. Run `taskq dlq list`, then `taskq dlq redrive <dead_letter_id>`. Confirm the clone runs and the source stays terminal.
6. Run the admin UI with `TASKQ_ENVIRONMENT=dev taskq ui serve`. Inspect the fleet, the job, and the dead letter. Then read the [Admin UI guide](../guides/admin-ui.md) and confirm the production auth path you would use.
7. Add a workflow with `ctx.wait_signal(...)` and an approval. Resolve the hold with `taskq flows resolve <hold_id> '{"verdict": "approve"}' --app your.module:app`, or use `HitlClient`. Confirm the worker slot is released while the run waits.
8. Run a small benchmark with your payload sizes, your indexes, and your worker count. Watch Postgres write latency, table growth, and vacuum. The ceiling is the database.

If those checks match your expectations, the remaining decision is mostly about operational preference: whether a library plus Postgres is a better fit for your team than a broker or a workflow platform.

## Related reading

- [Quick start](quick-start.md)
- [Installation](installation.md)
- [Jobs and clients](../guides/jobs-clients.md)
- [Workflows](../guides/workflows.md)
- [Rate limiting](../guides/rate-limiting.md)
- [Retries](../guides/retries.md)
- [Cancellation](../guides/cancellation.md)
- [Admin UI](../guides/admin-ui.md)
- [Observability](../guides/observability.md)
- [Architecture](../architecture.md)
- [Production checklist](../guides/production-checklist.md)
- [Migrating graph checkpoints](../guides/migrating-graph-checkpoints.md)
