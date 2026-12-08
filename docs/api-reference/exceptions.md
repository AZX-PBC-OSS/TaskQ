# Exceptions

`taskq.exceptions` is the single home for the classes the library raises on
the job surface — the errors application code meets in ordinary operation
(the tables below). It also hosts the subsystem exceptions and internal
runtime helpers that share its base classes: `SystemExitCarrierError` with
`unwrap_system_exit` (the carrier that lets a `SystemExit` cross an asyncio
task boundary without killing the loop), the settlement-stage helpers, and
the worker/subsystem errors (`BatchIdExistsError`, `PgCapabilityProbeError`,
`ReservedTimerNamespaceError`, the `Signal*` family). Those render under
*Module reference* below but are not job-operation errors, so the consumer
taxonomy does not index them. Operator machinery keeps its own typed errors
beside its code, not here: `taskq.migrate`'s `MigrationLockTimeoutError` /
`ChecksumDriftError` / `InvalidIndexAfterMigrationError` /
`HypertableConcurrentIndexError` (the CLI surfaces them as `SystemExit`), the worker
health probes' bind errors, `OtelExporterConfigurationError`,
`TimescaleDBUnavailableError`. None of them is a job-operation error.

Import errors from it (or from `taskq` for the names the package re-exports;
the [Package Overview](taskq.md) shows which) and catch `TaskQError` as the
fallback in handlers that must never let a library error escape.

```python
from taskq.exceptions import TaskQError, JobFailed
```

Every error's full contract — fields, message shape, and the reasoning
behind the classification — renders under the module directive below; this
page's tables are the when/why/what-to-do index.

## Consumer-facing taxonomy

The errors application code meets in ordinary operation. Ordered roughly by
the surface that raises them: enqueue-time, then result-reading, then
infrastructure.

| Exception | Raised when | Why this class | What to do |
|---|---|---|---|
| `MaxPendingExceededError` | `enqueue()` on an actor whose `pending + scheduled` count is at its `max_pending` cap. | Capacity is exhausted; the library never blocks on it. | Retry later, shed load, or inside an actor body raise `Snooze` instead of letting this reach the retry classifier. |
| `MaxPendingLockTimeoutError` | The advisory-lock wait bounding a capped actor's exact count-then-insert expired its budget: the cap check never ran. | A `BackpressureError` sibling of `MaxPendingExceededError` — same response, but nothing was counted. | Retry later or shed load, exactly as for a cap rejection. Fields: `actor`, `timeout_ms`. |
| `UniqueForLockTimeoutError` | A `unique_for` single-flight advisory lock wait expired — either a vanilla `unique_for` enqueue or a workflow run create carrying `identity_key` + `unique_for`: the dedup answer was not determinable in time. Nothing was inserted. | Deliberately NOT a `BackpressureError` — nothing about capacity is wrong, so load-shedding handlers must not misfire. | Retry the SAME enqueue or create: by then the winner's row is typically committed and the retry dedupes against it. Fields: `actor` (the actor or workflow name), `identity_key`, `timeout_ms`. |
| `MaxActiveRunsExceededError` | A workflow run create at the workflow's `max_active_runs` cap (the workflow's declared value, or a tighter per-call override). Nothing was created. | Capacity is exhausted; the library never blocks on it. Subclasses `BackpressureError`, so an existing `except BackpressureError` handler (HTTP 503 + `Retry-After`) catches it unchanged. | Retry later or shed load; inside a workflow body raise `Snooze(delay)` so a parent adopting a child flow defers without spending retry budget. Fields: `workflow`, `active_runs`, `max_active_runs`. |
| `MaxActiveRunsLockTimeoutError` | The bounded advisory-lock wait that serialises a workflow's active-run admission expired: the cap was never observed. Nothing was created. | Sibling of `MaxActiveRunsExceededError` — same response, but nothing was counted. Counted on `taskq.backpressure.errors` as `max_active_runs_lock_timeout`. | Retry later or shed load, exactly as for a cap rejection. Fields: `workflow`, `timeout_ms`. |
| `IdempotencyKeyLockTimeoutError` | The bounded wait for an idempotency-token INSERT expired: the dedup answer for one `(idempotency_scope, idempotency_key)` pair was not determinable in time. Nothing was inserted. | Third member of the enqueue-serialization family (with the two lock timeouts above); takes `UniqueForLockTimeoutError`'s treatment. | Retry the same enqueue: once the holder's transaction resolves, the retry dedupes or inserts fresh. |
| `SingletonCollisionError` | A singleton actor already has a job in `pending`/`scheduled`/`running`. | Enqueue-time backpressure for the singleton discipline. | Fields: `blocking_job_id` (the UUID of the existing job), `retry_after` (from its `schedule_to_close`, may be `None`). |
| `BatchMaxPendingExceededError` | A bulk enqueue partitioned admission per actor and refused some: within-cap actors' items were inserted FIRST, then this raised. | The bulk-tier sibling of `PartialBatchError`: partial admission is typed so a blind whole-batch retry cannot silently duplicate. | Retry only the refused indices (`refusals`, `refused_indices`, `admitted_count`) or give items `idempotency_key`s. |
| `PartialBatchError` | The no-extras arms of `ctx.jobs.enqueue_batch()` (no `failure_policy` / `finalizer`) partially failed: the autonomous arm attempts every item independently, so every successful item is committed, including items after a failure; the caller-connection arm converts a per-actor `max_pending` partition refusal to this error (within-cap actors' items are inserted first). The managed-batch arms are all-or-nothing instead: they surface plain `MaxPendingExceededError` / `BatchIdExistsError` with nothing written — except on a backend that simulates transactions (`supports_transactional_simulation=True`), where the batch is buffered and the refusal is deferred to the post-commit `flush_buffer()`, surfacing as `SubEnqueueError` with the batch's jobs in `failed_items`. | The house shape for partial batch admission: succeeded count + failed indices + typed per-failure exceptions. | Fields: `succeeded_count`, `failed_items` (index → exception), `total`. Retry only the failed indices (or give items idempotency keys so the retry dedupes). |
| `SubEnqueueError` | `flush_buffer()` failed for one or more buffered sub-job enqueues — a scalar enqueue or a managed batch — AFTER the parent job committed and was marked succeeded: child jobs were lost. A lost managed batch reports every member plus its finalizer as individual `EnqueueArgs` entries. | The parent's success is already durable; this error must be loud, not silent. | Fields: `failed_items` (each failed `EnqueueArgs` — for a lost batch, every member's plus the finalizer's — paired with its exception). Re-enqueue the lost children. |
| `UnknownQueueError` | With `TASKQ_QUEUES_STRICT=true`: a submit whose queue is declared in neither the fleet's registered assignments nor the process's own queue set (at the submit door, nothing stored), or a worker boot whose configured `TASKQ_QUEUES` contains a queue nothing routes to. | Silent message loss is the worst queueing failure class; strict converts it into a loud refusal at the door. The asymmetry is the spine: refusals require positive two-source evidence; every ambiguous state (empty snapshot, read failure, env-vs-snapshot disagreement, the TTL window) resolves to ALLOW + advisory — over-rejection is strictly worse than over-permission. | Fix the queue name, register an actor on it, pass `allow_unregistered=True` for a genuinely dynamic name, or disable the knob. Safe deploy order for new queues: migrate → workers → clients; a client with no declared queue set judges on the snapshot alone (the message says so), so workers-first protects the first submits. |
| `PayloadValidationError` | Pydantic validation of a payload failed at enqueue ('fail at the door') or dispatch. | Non-retryable in both cases regardless of retry policy. Rejected `input_value` is always stripped from error text and tracebacks while preserving `loc`/`msg`/`type` diagnostics; see [Observability: Exception redaction](../guides/observability.md#exception-redaction). | Fix the payload. Fields: `actor`, `payload_schema_ver`, `validation_errors`, `item_index`. |
| `RateLimitCostError` | A keyed rate limit's `cost_fn` returned a `bool`, a non-number, `nan`/`inf`, or a negative value; or a cost-bearing keyed ref collided with a fixed-cost `SlidingWindow`. | Registered as a built-in non-retryable so an invalid cost or incompatible declaration cannot burn attempts or wedge in a claim/deny loop. | Fix `cost_fn`, or give the keyed ref a distinct `base_name` / a `TokenBucket`. Invalid-return messages name the ref type and `base_name` only, never a payload value. `RateLimitCostExceededError` subclasses this. |
| `RateLimitCostExceededError` | A job's evaluated cost is greater than the `capacity` of the bucket it must charge, so no amount of waiting can admit it. Fields: `bucket_name`, `requested`, `capacity`. | Non-retryable; raised at admission before any bucket state changes, with earlier buckets and reservations rolled back. | Lower the job's cost or raise the bucket's `capacity`. A user `retry_classifier` cannot override it. |
| `IdempotencyKeyActorMismatchError` | An idempotency hit resolved to a job of a DIFFERENT actor. | A cross-actor hit is not a dedup: the caller would get another actor's result, indistinguishable from success. | Namespace keys per actor or give the actors different `idempotency_scope`s. Nothing was enqueued. |
| `ConcurrentConnectionError` | A transactional single or batch enqueue on a caller-supplied `connection=` overlapped another TaskQ write still in flight on the same connection — including a workflow emit — and refuses before touching the wire. Workflow callers catching the emit's own `EmitTransactionError` keep that existing contract. | asyncpg runs one operation per connection: the overlap would surface as a raw `InterfaceError` and can strand the caller's open transaction. The refusal is deterministic caller usage, never capacity or a transient fault — nothing was inserted by the refused call. | One connection is one unit of work: give each concurrent task its own connection (acquire one per task from the pool) and await writes on a shared connection sequentially. The write already in flight is unaffected, and the refused caller's transaction stays usable. See [Transactional enqueue (`connection=`)](../guides/jobs-clients.md#transactional-enqueue-connection). |
| `JobFailed` | `JobHandle.wait()` observed a non-success terminal state. | Carries the row so callers can inspect `status`/`error_class`/`error_message`. | Inspect `exc.row`; distinct from `ResultUnavailable`. |
| `ResultUnavailable` | `JobHandle.wait()` observed a terminal state but no usable result (TTL expired, actor returned `None` for non-`None` `R`, or none stored). | Distinguishes "terminal, no result" from "failed". | Read `exc.reason` (`"result_ttl_expired"` / `"not_stored"`); re-run the work if the result matters. |
| `CorruptJobDataError` | A stored jsonb column decoded to something its boundary refuses (invalid JSON, or a non-object in a row-contract dict field). | Non-retryable by construction: the bytes on disk cannot change by re-reading them. The dispatch claim boundary fails the row terminally and moves on. | Investigate the row (field: `column`) — a hand-corrupted row, schema drift, or a foreign writer. |
| `UnencodableValue` | A value no UTF-8 JSON encoding accepts (the canonical case: a lone surrogate like `"\udcff"`, exactly what `os.fsdecode` of a non-UTF-8 filename byte yields). | Subclasses **`TypeError`** deliberately, keeping the historical orjson contract: an `except TypeError` swallows it — write handlers accordingly. | Non-retryable wherever the producer already ran; fix the value at the source. |
| `SchemaNotMigratedError` | The backend raised `UndefinedTableError`: the TaskQ schema is missing. | Translated from raw asyncpg so operators see an actionable message (the original is chained via `__cause__`). | Run `taskq migrate up` from a pre-deploy job; workers never self-migrate. |
| `StreamUnavailable` | A `TaskQ.stream()` / `progress_stream()` transport could not re-read its job row for at least its failure budget — the Postgres poll transport's fetches, and on the Redis path, the safety-net re-reads behind the subscription. | A blip shorter than the budget is retried silently; this is the END of the stream — the caller's `async for` cannot wait forever on a database that is not coming back. | Handle the stream ending; the last failure is chained as `__cause__`. |
| `EventRetentionGapError` | A durable event stream (`TaskQ.watch_events` / `TaskQ.watch_reclaims`) resumed a cursor that the event-prune watermark passed: retention deleted events that were never delivered. | The loss cannot be repaired by polling — the rows are gone — so the stream ends loudly instead of skipping to live and letting the consumer believe it saw everything. The watermark is the **highest deleted id, not a contiguous boundary** (the reclaim-outbox carve-out and terminal-job cascades can leave survivors below it): repositioning past it skips those survivors too, while replaying from `after_id=0` re-reads every surviving row. Fields: `cursor`, `pruned_through_id`, `stream_name`. | Reposition past the watermark (accepting the recorded loss and its skipped survivors) or replay from `after_id=0` (every surviving row); size `TASKQ_EVENT_RETENTION_PERIOD` against the slowest consumer's worst outage. See [Lifecycle Events: retention and loss](../guides/lifecycle-events.md#retention-and-how-loss-is-reported). |
| `RateLimitDependencyUnavailable` | A rate limiter's PG store was never wired (no pool injected) at acquire time. | Subclasses `RuntimeError` deliberately (the historical contract); the acquire boundary fails CLOSED — a non-consuming denial, never a burnt attempt. | Fix the wiring: inject the pool the limiter's fallback needs. |
| `RateLimitStoreCorrupt` | A limiter store answered, but the reply violates the reply contract (a token count outside `[0, capacity]`, a malformed `TIME` tuple, ...). | A store that LIES is failed closed exactly like a store that cannot serve, and re-runs admission against the durable PG row. | Treat as a store outage; investigate the store's integrity. |
| `ActorDeregistrationError` | Base for actor deregistration refusals. | Lets cleanup code catch every refusal shape with one clause. | See the [Actor API: Actor deregistration](../guides/actors.md#actor-deregistration). |
| `ActorHasActiveJobsError` | Non-terminal jobs reference the actor being deregistered. | Carries `active_count` and per-status `status_counts` so the caller can decide: cancel first, or `force=True` (which still refuses on RUNNING jobs). | Cancel the blocking jobs, or pass `force=True` for pending/scheduled ones and wait out the running. |
| `ActorHasEnabledSchedulesError` | Enabled cron schedules reference the actor being deregistered. | Carries `schedule_ids` so the caller can disable or delete them first. | Disable/delete the named schedules, or pass `force=True` to disable them automatically. |
| `ActorNotFoundError` | Deregistering an actor with no stored `actor_config` row. | Lets idempotent cleanup loops treat "already gone" as success. | Catch and continue. |
| `WorkflowCancellationRequiredError` | A generic cancel (`cancel`, `write_cancel_request`) aimed at a non-terminal workflow graph node or `__flow__` root. | A node's terminal is the workflow engine's to write against its `wf_step_ledger`; the generic verb would strand its dependents. | Nothing was written. Cancel the run: `cancel_workflow_run(flow_id=...)` / `taskq flows cancel <run_id>` / `POST /api/runs/<run_id>/cancel`. Fields: `job_id`, `step_key`, `flow_id`. |
| `WorkflowRetryRequiredError` | A generic retry (`retry_job`) aimed at a workflow graph node or `__flow__` root. | The generic re-pend skips the root lock, the closure reopen, the `failed_parent` clear and the run-epoch advance; the node returns pending while its run still counts it settled. | Nothing was written. For a `failed` node in a non-cancelled run, re-arm it with `retry_workflow_node(flow_id=..., node_key=...)` / `taskq flows retry <run_id> <node_key>`. Other terminal node states, cancelled runs, and a `__flow__` root require a new run. Fields: `job_id`, `step_key`, `flow_id`. |
| `ClientNotOpenError` | A `TaskQ` client method or resource accessor (`pg_pool`, `backend`, `redis_client`, `actors`, `reload_credentials`, job operations) ran before `open()` or after `close()`. | Subclasses **`RuntimeError`** deliberately so existing `except RuntimeError` callers keep working while hosts and embedders can catch *only* the client's not-open lifecycle state without swallowing unrelated `RuntimeError`s. | Call `await tq.open()` (or enter `async with TaskQ(...) as tq:`) before using the client; treat post-close calls as unavailable until reopened. |
| `IsolatedProcessCrashedError` | An isolated worker child process serving `@actor(isolate=True)` died mid-flight (`SIGKILL`/OOM, `SIGSEGV`, unexpected EOF) or violated the IPC wire contract (oversized frame, malformed JSON, fence mismatch). | Signals process-level crash rather than an application exception; bypasses custom `retry_classifier` hooks so the actor's static `RetryPolicy` governs recovery while sibling slots stay healthy. | Inspect `slot_id`, `pid`, `returncode`, `signal_name`, `reason`, and scrubbed `stderr_tail` (also logged on `isolated-worker-crashed`); check memory limits (`TASKQ_ISOLATE_MAX_MEMORY_MB`) or native-extension crashes. |
| `IsolatedActorError` | An `@actor(isolate=True)` handler raised an exception inside its child process. | Structured JSON-framed carrier (zero `pickle`) preserving the live exception's truthful `remote_error_class`, scrubbed message/traceback, and child-evaluated retry metadata. Job rows, logs, metrics, and spans record `remote_error_class`, never `"IsolatedActorError"`. | Inspect `remote_error_class`, `remote_error_message`, `remote_error_traceback`, and `is_system_exit` in terminal hooks (`on_retry_exhausted`, `ErrorReporter`). |
| `TaskQError` | — (base class). | The catch-all for every library-raised error EXCEPT the deliberate builtin-base escapees: `UnencodableValue` (a `TypeError`) and `ClientNotOpenError`, `RateLimitDependencyUnavailable`, and `RateLimitStoreCorrupt` (all `RuntimeError` subclasses). | An `except TaskQError` handler misses exactly those four; add explicit clauses if they matter to you. |

Control-flow signals `Snooze` and `RetryAfter` also live in this module but
are NOT errors — they are signals an actor raises to translate into state
transitions; see [Actors: Control-flow exceptions](../guides/actors.md#control-flow-exceptions)
and [Retries](../guides/retries.md).

!!! note "Names outside the package `__all__`"

    The six consumer errors in the table above that are public here but
    deliberately not re-exported from `taskq.__all__` — the export surface is
    frozen pending a separate decision — are `ClientNotOpenError`,
    `CorruptJobDataError`, `UnencodableValue`,
    `IdempotencyKeyLockTimeoutError`, `RateLimitDependencyUnavailable`, and
    `RateLimitStoreCorrupt`. Import them from `taskq.exceptions` (as this page
    does).

    The subsystem and runtime names rendered under *Module reference* below
    are likewise imported from `taskq.exceptions`, not from the top-level
    `taskq`: `BatchIdExistsError`, `PgCapabilityProbeError`,
    `ReservedTimerNamespaceError`, `SignalAbandonedError`,
    `SignalPayloadAmbiguousError`, `SignalPayloadError`, `SignalTimeoutError`,
    `SystemExitCarrierError`, `settlement_stage_of`, `tag_settlement_stage`,
    and `unwrap_system_exit`.

    Every other name in the table above resolves from both homes.

## Module reference

::: taskq.exceptions
