# Dead letters

A dead letter is a reference to a terminal job that cannot be retried without
operator intervention, together with the structural reason it landed there. Every
transition of a non-root job into terminal `failed` or `crashed` opens an episode
in `{schema}.dead_letter_entries`.

The episode deliberately copies no payload, traceback, or result. The single
source of truth for the job's data stays the `jobs` row, with `jobs_archive` as
the fallback tier. An episode holds only scalar references: the dead-letter id,
the source job id, attempt, finish time, actor, queue, error class, original
status, reason, owner kind, optional flow id and step key, a batch flag, entry
time, and its state and closure fields.

## What opens an episode

| Event | What happens |
| --- | --- |
| A job transitions into terminal `failed` or `crashed` | One open episode is created for the source job. A job already in a terminal state that is updated again does not open a second open episode; the partial unique index allows one open episode per source. |
| A workflow run's `__flow__` root fails | No episode. The failure belongs to the run itself. |
| A source job leaves `failed` or `crashed`, for example through `retry_job` or a workflow re-pend | Its open episode closes automatically as `source_reopened`. Capture and reopening are enforced at the table, so every terminal writer and every rolling-deploy binary is covered. |

The four episode states are:

| State | Meaning |
| --- | --- |
| `open` | The only live state. The episode needs an operator decision. |
| `redriven` | A fresh clone of the source exists and is linked through `redriven_job_id`. |
| `discarded` | An operator closed the episode without redriving it. |
| `source_reopened` | The source row left the failed or crashed state, so the episode is resolved automatically. |

On the Admin UI, a schema that predates dead-letter support renders a notice that the queue is not installed and points at `taskq migrate up`; `dead_letter_summary` reports `installed=False` for the same schema. Other client reads surface the schema error rather than treating it as an empty queue.

## Reason precedence

`dlq_reason` is a closed, ordered vocabulary. The PostgreSQL capture trigger and
the in-memory mirror evaluate the same ladder top to bottom, and the first match
wins:

| Order | Reason | Condition |
| --- | --- | --- |
| 1 | `poison` | `error_class` is `CorruptJobDataError`, `PayloadValidationError`, `ResultTooLarge`, `UnencodableValue`, `IsolatedPayloadTooLargeError`, or `IsolatedResultValidationError`. The data or schema contract must be fixed before retrying can help. |
| 2 | `deadline_exceeded` | `error_class` is `DeadlineExceeded`. The `schedule_to_close` budget elapsed. |
| 3 | `crashed` | The source's original status is `crashed`. The worker disappeared and the retry budget was exhausted. |
| 4 | `non_retryable` | The actor declared the outcome non-retryable (`retry_kind = 'non_retryable'`). |
| 5 | `retries_exhausted` | The attempt counter reached `max_attempts`. |
| 6 | `failed` | Any other terminal failure. |

A job that carries two applicable labels reports the earlier row. For example, a
payload that cannot be decoded is `poison` even if its deadline also elapsed.

## Owner kinds: `vanilla` and `workflow_node`

`owner_kind` records who owns the failed row:

- **`vanilla`**: a normal job whose `step_key` is null. Vanilla episodes can be
  redriven through the dead-letter surfaces.
- **`workflow_node`**: a workflow node whose `step_key` is present. The entry
  records the failure so an operator can see it, including the `flow_id` and
  `step_key`, but it is never redriven through the dead-letter surface. A
  workflow node is retried through the workflow engine so its ledger claim and
  run state stay coherent. Use `taskq flows retry <flow_id> <step_key>`.

Two other facts recorded on the episode also affect redrive. A batch member
carries `has_batch_id`, and is retried by re-enqueueing its batch rather than by
cloning one member. An indefinite-retry source whose deadline already elapsed
needs an explicit new time budget. Both refusals are described below.

## Triage

The three operator surfaces call the same backend operations and share the same
vocabulary.

### CLI

```sh
taskq dlq list --limit 50
taskq dlq list --reason retries_exhausted --owner-kind vanilla --limit 50
taskq dlq show <dead_letter_id>
```

`list` returns open episodes newest first, keyset paginated. It filters by
`--actor`, `--queue`, `--error-class`, `--reason`, `--owner-kind`, and `--limit`
(1 to 1000, default 50), with `--cursor` for the next page and `--json` for
machine output. `show` accepts an open or closed episode id and prints the
episode plus the source job summary, reading the source from `jobs_archive` when
it has left hot storage. A source missing from both tiers is reported as
`source_unavailable`.

```sql
-- Replace taskq with your TASKQ_SCHEMA_NAME.
SELECT dead_letter_id, actor, queue, dlq_reason, owner_kind, entered_at
FROM taskq.dead_letter_entries
WHERE state = 'open'
ORDER BY entered_at, dead_letter_id
LIMIT 50;
```

### Client methods

`JobsClient` and `TaskQ` expose `list_dead_letters`, `get_dead_letter`,
`dead_letter_summary`, `redrive_dead_letter`, `redrive_dead_letters`, and
`discard_dead_letters`. `list_dead_letters` takes a `DeadLetterFilter` with
optional `actor`, `queue`, `error_class`, `dlq_reason`, `owner_kind`, and
`source_job_id` predicates, plus `limit` and `cursor`. `dead_letter_summary`
returns a bounded `DeadLetterSummary` with open depth, an `installed` flag, a
`truncated` flag when open depth exceeds the sample cap, and the oldest open
age, without paging the queue. The returned `DeadLetterEntry` carries only
scalars; read the payload and error text with `get_row(entry.source_job_id)`,
which falls back to the archive. See [Jobs and clients](jobs-clients.md#dead-letters) for the
client signatures and example.

### Admin UI

`GET /admin/dead-letters` lists open episodes with age, reason, error class, and
a link to the source job. `GET /admin/dead-letters/{dead_letter_id}` explains one
episode. The read-only views render on every deployment.

Redrive requires both `TASKQ_ADMIN_ACTIONS_ENABLED=true` and
`TASKQ_ADMIN_UI_ALLOW_DLQ_REDRIVE=true`. Discard requires the actions flag and a
non-empty operator reason. For redrive, an unknown episode id answers `404` and
a refusal for an existing episode answers `409` with the remedy. Discard answers
`409` when its target is missing or already closed.

### Metrics and summaries

The leader publishes `taskq_jobs_dead_letter_depth`, capped by a bounded sample
(a reading of 1001 means at least 1001 open episodes),
`taskq_jobs_dead_letter_oldest_age_seconds` for the oldest open episode, and
`taskq_jobs_dead_letter_classified_total` for legacy redriven episodes whose
hot-source verdict the prune resolves (`prune_ready` or `retained`).
`taskq.insights.fetch_open_dead_letter_summary` returns a bounded open snapshot
with the same truncation rule. Alert response procedures live in
[Alert runbooks](runbooks.md).

## Redrive

Redrive queues a fresh clone of the source job and leaves the source terminal.
The source row keeps its history, attempt, and error unchanged. The episode
closes as `redriven`, with the clone in `redriven_job_id` and `close_reason`
set to `'redriven'`.

### What the clone carries

| Field | Clone value |
| --- | --- |
| `id` | A new id, `uuidv7()`. |
| `status` | `pending`. |
| `attempt` | `0`. |
| `actor`, `queue`, `queue_override`, `identity_key`, `fairness_key`, `payload`, `payload_schema_ver` | Copied from the source. A durable queue override survives redrive, so the clone stays pinned to its target queue. |
| `priority`, `tags`, and the retry timing settings (`retry_kind`, `retry_base_seconds`, `retry_cap_seconds`, `retry_backoff`, `retry_jitter`) | Copied from the source. |
| `start_to_close`, `heartbeat_timeout` | Copied from the source. |
| `max_attempts` | The explicit `--max-attempts` value when given, otherwise a non-null stored `actor_config.max_attempts` for the actor when one exists, otherwise the source's `max_attempts`. |
| `schedule_to_close` | A new `now + time_budget` when `--time-budget` is given, otherwise the source's deadline when it is still in the future, otherwise `NULL` when the source deadline has already elapsed. |
| `scheduled_at` | The current database time. |
| `idempotency_scope`, `idempotency_key` | Reset to `''` and `NULL` respectively, so the clone cannot collide with a live idempotency pair on the source row. |
| `metadata` | Episode-owned keys are stripped first: `batch_id`, `wf_emit_reservation`, `blocking_reason`, `wf_deferral`, `wf_emit_backpressure`, `wf_not_draining`, `cancel_phase`, and `peer_cancel`. The clone then records `redriven_from_job_id` and `dead_letter_id`. |
| `assignment_routed` | Set true. The clone follows its copied `queue_override` first, or the actor's current assignment when unpinned. |

The clone is the re-run, and the source is excluded from a second execution.
While an episode is `redriven`, `retry_job(source_job_id)` returns `False` and
leaves the source terminal. The reverse order is also safe: if the source leaves
`failed` or `crashed` through another path first, its open episode closes as
`source_reopened`, so a later redrive sees `not_open` and clones nothing. The
same non-idempotent work can therefore never be pending twice.

A redriven clone is an ordinary job and wakes the queue it will actually route
through: the copied `queue_override` target when set, otherwise the actor's
current assignment. The redrive's preflight proves that effective target
against committed state before cloning: a pinned target against its committed
retirement, an unpinned target against the actor's committed current
assignment (resolved through the `actor_assignment_fences` marker, so even a
`REPEATABLE READ` operator whose snapshot predates an actor move follows the
moved-to queue, and refuses only when that queue is actually retiring; the
marker and its trigger install with the `01.00.61` post phase, so during a
rolling-deploy window the resolution is the transaction-visible assignment,
the proof the pre-fence schema ships). The
preflight takes the actor-scoped shared assignment lock FIRST - the one lock
order every writer takes - resolves once under it, and the held lock freezes
the answer through the clone's commit, so no post-insert re-resolution is
needed for the wake. The preflight is advisory and refuses early, while the
insert itself is the final
authority: the database placement fence re-proves an unpinned clone's
effective target by re-entering the same shared actor lock and taking the
resolved queue's lifecycle lock at the write, holding both through the commit
(that re-proof is the post-phase fence body; during the window the insert
checks the clone's placement label). An
assignment created or moved after the preflight is discovered there (and
refuses, naming the discovered queue) rather than landing the clone on an
unproved target. The insert trigger wakes that accepted effective route; on
an older schema whose trigger names only the placement label, redrive adds the
effective-route wake, with identical notifications coalesced on the current
schema. No second assignment resolution is needed. When the target is
retiring the redrive raises `QueueRetiringError` naming it, and
the clone insert would be refused by the database placement fence regardless;
the episode stays open and the clone is rolled back. A
bulk redrive stops at that error. Earlier batches stay committed, but the
failing batch rolls back, including any clones it had already processed.

If a clone fails terminally, it opens its own episode.

### Single redrive

`redrive_dead_letter(dead_letter_id, *, request_id=None, actor_by=None, max_attempts=None, time_budget=None)`
returns a `RedriveOutcome`. `max_attempts` must be at least 1 and fit the
enqueueable range, and `time_budget` must not be negative; both are validated
before any database work. `request_id` is the idempotency token for one redrive:
replaying it against the same already-redriven entry returns `already_redriven`
with the recorded clone. Every outcome reports one of these
`RedriveOutcome.status` values:

| Status | Meaning | Operator next step |
| --- | --- | --- |
| `redriven` | A clone was created. | None. |
| `already_redriven` | A replay with the same `request_id` found the recorded clone. | None. |
| `not_found` | No episode has that id. | Check the id. |
| `not_open` | The episode is already closed. | Inspect it with `taskq dlq show`. |
| `source_unavailable` | The source is missing from both `jobs` and `jobs_archive`, or its attempt and finish time no longer match the recorded episode. | Discard the episode; it cannot be cloned. |
| `skipped_workflow_owned` | The entry is a workflow node (or the source carries a `step_key`). | Retry it with `taskq flows retry <flow_id> <step_key>`. |
| `skipped_batch_member` | The source belongs to a batch. | Re-enqueue the batch. |
| `skipped_deadline_required` | The source retries indefinitely and its deadline already elapsed, with no `time_budget` supplied. | Supply `--time-budget`, for example `30m`. |
| `skipped_singleton_active` | An active singleton job for the actor blocks the clone's unique index. | Wait for it to finish, then redrive again. |

`RedriveOutcome.ok` is true only for `redriven` and `already_redriven`.
`is_preview` is true only for the bulk dry-run's `would_redrive`, and
`is_refusal` is the complement of those two properties. A refusal never mutates
the source or the episode. The CLI prints the refusal and exits 1. The Admin UI
answers `404` for `not_found` and `409` for every other refusal, with the
remedy.

### Bulk redrive

`redrive_dead_letters(filters=None, *, limit=100, batch_size=100, request_id=None, actor_by=None, max_attempts=None, time_budget=None, dry_run=False)`
walks up to `limit` open entries matching `filters` in committed batches of
`batch_size`, one transaction per batch. A deadlock rolls its batch back and is
retried, so an outcome is never counted twice. A failure part-way leaves earlier
batches committed and raises.

A refused entry stays open and is selectable again. Because the walk is
newest-first, resolve or exclude refused entries before re-running to reach older
entries. `request_id` on a bulk run is recorded as audit provenance. The bulk
method's `dry_run=True` returns `would_redrive` outcomes and writes nothing;
single redrive has no dry-run mode. To preview one source through the client,
use `DeadLetterFilter(source_job_id=...)` with the bulk method.

```sh
taskq dlq redrive <dead_letter_id> --max-attempts 5 --time-budget 2h
taskq dlq redrive --all --reason retries_exhausted --limit 100 --dry-run
taskq dlq redrive --owner-kind vanilla --actor send_email --limit 25 --max-attempts 3
```

A single id cannot be combined with bulk targeting flags such as `--all`, `--limit`, a filter, or `--dry-run`. Omit the id to redrive a filtered set. `--limit` is bounded to 1 to 1000 and defaults to 100 for bulk runs.

## Discard

Discard closes episodes without redriving them. It is the escape hatch for an
episode that can never be redriven: the source was purged, the data is poison, or
the work is obsolete.

`discard_dead_letters(target, *, reason, actor_by=None, limit=100, batch_size=100, dry_run=False)`
accepts a `DeadLetterFilter` or a sequence of dead-letter ids. It moves open
episodes to `discarded`, setting `closed_at`, `closed_by` from `actor_by`, and
`close_reason` from `reason`. It never touches the source row and never runs
anything. For an applied call, `DiscardBatchResult.dead_letter_ids` lists only
the episodes that a write actually closed; for a dry run, it lists the episodes
that would be closed. An id that was already closed or does not exist appears
in neither form.

The CLI requires `--reason-text` with non-empty text after trimming, and reports
every explicitly named id that was not closed with a non-zero exit. A filtered
bulk discard that matches nothing succeeds and says so.

```sh
taskq dlq discard <dead_letter_id> --reason-text "provider contract retired"
taskq dlq discard --owner-kind vanilla --queue email --reason-text "obsolete work" --dry-run
```

## Pruning

Closed episodes are references, not copies, and are dead weight once resolved.
The maintenance leader runs the `dlq_prune` sweep to bound their population.
`TASKQ_DLQ_CLOSED_RETENTION_PERIOD` sets the retention age, 90 days by default;
`timedelta(0)` disables the sweep, and a negative value is rejected at settings
load.

What the sweep may delete:

| Episode state | Prune rule |
| --- | --- |
| `open` | Never age-deleted, however old. An episode nobody has worked must stay visible; the open depth and oldest-age metrics depend on it. |
| `discarded` | Eligible once `closed_at` is older than the retention period. |
| `source_reopened` | Eligible once `closed_at` is older than the retention period. |
| `redriven` | Eligible once `closed_at` is older than the retention period and the source job has left the hot `jobs` table. While the source is still in hot `jobs`, the episode is retained because it is the record that keeps `retry_job` from re-running the already-redriven source. |

A delete guard also suppresses removing a `redriven` episode while its source is
still in hot `jobs`, which protects against direct deletes and older binaries as
well as the current sweep. The sweep deletes bounded committed batches, oldest
closed first. `taskq_jobs_dead_letter_prune_backlog` and
`taskq_jobs_dead_letter_oldest_prune_eligible_age_seconds` expose the backlog;
see [Observability](observability.md) for the metric family.

## Related reading

- [Retries](retries.md): retry policies, exhaustion, and the `on_retry_exhausted` hook.
- [Jobs and clients](jobs-clients.md#dead-letters): client method signatures and a worked example.
- [Operations handbook](ops.md#the-dead-letter-queue): failure classification around the dead-letter queue.
- [CLI](cli.md#dead-letters): the full `taskq dlq` command surface.
- [Admin UI](admin-ui.md#dead-letters): the browse, inspect, redrive, and discard pages.
- [Observability](observability.md): dead-letter depth, age, and prune backlog metrics.
- [Alert runbooks](runbooks.md): response procedures for dead-letter alerts.
