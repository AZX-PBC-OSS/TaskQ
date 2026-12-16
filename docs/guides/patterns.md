# Pattern catalog

If you are moving from another orchestrator, the first question is whether
TaskQ has the feature you rely on. This page maps each well-known pattern to
the API here, or says plainly that it is not built and names the current
answer.

## Human-in-the-loop patterns

Five patterns that other systems build as five mechanisms reduce here to one
row: a hold. It is delivered by a compare-and-set, releases the worker slot,
carries a deadline, and is idempotent.

| Pattern | How other systems name it | The API here | Where to read more |
| --- | --- | --- | --- |
| Signal and wait | Temporal signals | `ctx.wait_signal((Approval, ...), timeout_s=...)` returns the declared models plus `Expired`; delivery is one resolve by hold id, and the second resolve is a no-op | [Human approvals](workflows/hitl-and-timers.md#waiting-on-a-signal) |
| Suspend and resume | Argo's suspend | The hold is a `wf_signals` row; `HitlClient.resolve(hold_id, decision)` validates the payload against the declared models | [Waiting on a signal](workflows/hitl-and-timers.md#waiting-on-a-signal) |
| Deferrable with a free slot | Airflow deferrable operators | A held node's `locked_by_worker` is NULL, so the worker moves on; the resume consumes no retry attempt | [Human approvals](workflows/hitl-and-timers.md#human-approvals-and-external-signals) |
| Poll until true | Airflow sensors | The same row carries the deadline; the expiry sweep owns the timeout, and a notification is only an accelerator because the row is the truth | [Expiry](workflows/hitl-and-timers.md#expiry) |
| Interrupt and resume | LangGraph interrupts | The body replays from the top on wake; substeps return the recorded results, and delivered answers are consumed in epoch order | [The resume contract](workflows/hitl-and-timers.md#the-resume-contract) |

Declaring a `GateDecl` in the wiring makes a hold visible at compile time: it
renders on the graph and the admin's Resolve form knows the payload. A wait
with no deadline is a `W1` build warning, not a production surprise.

## Pipeline patterns

| Pattern | How other systems name it | The API here | Where to read more |
| --- | --- | --- | --- |
| Map and reduce | Prefect dynamic mapping | `map_source(source, body)` forks at the source's finalize; the derived `<key>.join` collects `list[R]` and fires once | [Fan-out and reduce](workflows/building-flows.md#fan-out-and-reduce) |
| Typed graph wiring | Dagster ops and jobs | `@app.workflow` plus `step(...)`: promise arguments are edges, `actor=` and `queue=` place nodes, and the type rules refuse mismatches at compile | [The wiring](task-stacks.md#the-wiring), [Typing](workflows/building-flows.md#typing-and-build-time-validation) |
| Router with a dead-letter path | Content-based routing | A chain's `Route` maps typed enum outcomes to steps or `DONE`; a missing outcome is refused at declaration and fails as `RouterNotTotal` at run time | [The typed route](event-pipeline.md#the-typed-route) |
| Per-item retries | Prefect retries | Per-node `max_attempts`, with per-item isolation: a failed map child re-runs alone, and infrastructure faults never spend the ladder | [Retries and per-item isolation](task-stacks.md#retries-and-per-item-isolation) |
| Saga and compensation | Temporal sagas | Not built as a typed surface. The ledger records every terminal outcome a compensator needs and the cancel cascade walks the reverse edges, so compensation steps are hand-rolled today | [Where the limits are](agent-fleet.md#where-the-limits-are) |
| Deterministic replay recovery | Temporal replay | Divergent by design: no orchestrator process exists to replay. Recovery re-derives status from rows, and bodies may use `random`, wall-clock time, and threads | [Auditing a run](workflows/operations.md#auditing-a-run-from-the-rows) |
| One run per slot | Temporal cron workflows | `create_flow(run_key=...)` or `run(..., key=...)` returns a typed `RunClaim`: `created`, `existing-running`, or `existing-terminal` | [Run keys and idempotency](workflows/reliability.md#run-keys-and-idempotency) |
| Exactly-once sink | Flink and Kafka exactly-once | The outbox trio: a unique join-fire row, an outbox drained with idempotent consumer inserts, and a step ledger that replays completed work | [Maintenance sweeps](workflows/operations.md#maintenance-sweeps) |
| Cursor-paged streaming | A consumer's committed offset | `ctx.emit_batch(children, cursor=...)` commits children, edges, and the cursor in one transaction, so a crash re-emits exactly the lost page | [The cursor](event-pipeline.md#the-cursor-one-page-one-transaction) |
| Stuck `running` rows | Prefect's stuck-running class | No cached status to go stale: the run status is derived from the node rows on the database clock, and a lapsed lease is reclaimed | [Execution model](workflows/reliability.md#execution-model) |
| Human approval gate in a UI | LangGraph interrupt behind a UI | The hold row, with the budget paused while held; the surfaces are the admin Resolve form, a per-user SSE board, `HitlClient`, and `taskq flows resolve` | [Agent fleets](agent-fleet.md) |
| Backpressured fan-out | Credit-based backpressure | A declared `max_in_flight` per workflow: a page wider than the bound is refused, and a page that does not fit raises `EmitBackpressure` and parks the source | [Backpressure](event-pipeline.md#backpressure) |
| Event-time windowing | Flink and Kafka windows | Declined deliberately: one clock domain (the database's). The loop, `gather`, and the read-side `aggregate=` cover the common cases, and a stream processor composes beside | [Progress and aggregates](event-pipeline.md#progress-and-aggregates) |
| Asset graph | Dagster materialized assets | Divergent: data moves as typed payloads on job rows, lineage lives in `wf_edge`, and the run key provides backfill safety. No catalog and no partitioned materializations | [Where the limits are](task-stacks.md#where-the-limits-are) |
| Subflows and cross-flow triggers | Prefect subflows | `await ctx.spawn_flow(name, input=..., result=Model)` returns a typed `ChildHandle[Model]`, and `await handle.wait()` joins the result or the failure | [Child flows](workflows/building-flows.md#child-flows) |
| Typed query handlers | Temporal queries | Not built: the rows answer everything (`taskq flows status`, the run explorer, `HitlClient`), and there is no registered typed query surface | [Auditing a run](workflows/operations.md#auditing-a-run-from-the-rows) |
| Cross-run memoization | Workflow result reuse | `step(..., cache=True)` reuses an earlier run's result for the same body source and wired input, subject to a TTL | [The cross-run step cache](workflows/reliability.md#the-cross-run-step-cache) |

## Reading the table

Every row names real API. Where the answer is "not built", the same row says
what people do instead, so an evaluation does not have to guess.

The two patterns most often assumed but absent are event-time windows and a
typed compensation verb. Both are deliberate. Event-time semantics need a clock
domain and a watermark model that a durable job queue does not have, and a
compensation surface needs an undo contract that application code owns.
