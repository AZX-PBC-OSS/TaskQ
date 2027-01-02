# The Scenario Grounds: seven behaviors, run and verified

Seven runnable scripts live in
[`examples/scenario_grounds/`](https://github.com/AZX-PBC-OSS/TaskQ/tree/main/examples/scenario_grounds),
one production behavior each. Every script drives real workflows against a real Postgres
(and a real Redis when a worker joins), prints the states it exercised and the rows it
verified as one `EVIDENCE {…}` line per check, and ends green only when the rows match
what it promised. A companion test suite runs each script and asserts the printed
evidence against the rows.

Each scenario builds its own schema (`grounds_s1` to `grounds_s7`), so any of them
re-runs cleanly and none sees another's rows. To run one:

```bash
export TASKQ_PG_DSN=postgresql://taskq:taskq@localhost:5432/taskq
export TASKQ_REDIS_URL=redis://localhost:6379/0

uv run python -m examples.scenario_grounds.s1_fanout_hold
```

The scenarios, one line each; the link on each name is its script:

1. [The fan-out with the approval hold](https://github.com/AZX-PBC-OSS/TaskQ/blob/main/examples/scenario_grounds/s1_fanout_hold.py):
   a batch fans out to two queues, the flow stops at a human gate, a typed resolve answers
   it, and the flow publishes. Evidence: both lanes claimed and finished, the hold's
   lifecycle (`held` then `delivered`), and the terminal state.
2. [The three-tenant priority split](https://github.com/AZX-PBC-OSS/TaskQ/blob/main/examples/scenario_grounds/s2_priority_split.py):
   three tenants' runs (150 rows) on one actor at three priorities, created round-robin so
   the ids interleave too, with one worker claiming one row per round. A claim order that
   ignored priority would fragment across tenants, so the grouped drain can only come from
   priority ordering. Evidence: the claim order read off the rows (30x50, then 10x50, then
   0x50) and all 150 succeeded.
3. [The max_concurrent damper](https://github.com/AZX-PBC-OSS/TaskQ/blob/main/examples/scenario_grounds/s3_max_concurrent.py):
   ten flows race for one actor's two seats. Evidence: the rows' own start and finish
   instants folded into one running count, never more than two in flight, two genuinely
   reached, and all ten succeeded.
4. [The reservation guard](https://github.com/AZX-PBC-OSS/TaskQ/blob/main/examples/scenario_grounds/s4_reservation_guard.py):
   a step and a competing plain actor share a two-seat reservation, and the actor takes
   both seats first. Evidence: the step waits (parked, with the denial's stamp and bucket
   read off the row, no failure, no attempt spent) and retries on a short growing denial
   backoff capped by the denial's retry hint (derived from the seats' lease expiries).
   A five-second lease keeps the cap and the wait short.
5. [Retention, live](https://github.com/AZX-PBC-OSS/TaskQ/blob/main/examples/scenario_grounds/s5_retention_live.py):
   three terminal runs past a five-second horizon and one live run at its gate. Evidence:
   the history rows counted before the sweep and after it prunes, per table; the live run's
   rows untouched; and the sweep's own prune record from the worker's event log.
6. [The retry ladder](https://github.com/AZX-PBC-OSS/TaskQ/blob/main/examples/scenario_grounds/s6_retry_ladder.py):
   a flaky body fails twice and then succeeds. Evidence: the attempts' ledger rows (failed,
   failed, succeeded) and the curve read off the re-pend's provenance stamp. The re-pend
   statement stamps the row's metadata per attempt with the backoff it applied and its own
   due instant, so the scenario reads that stamp once after the run and reports the applied
   backoff per attempt, plus the next attempt's claim honoring the stamped due instant.
7. [The degraded faces](https://github.com/AZX-PBC-OSS/TaskQ/blob/main/examples/scenario_grounds/s7_degraded_faces.py):
   three wrong deployments and three clean refusals. An uninstalled schema gives the typed
   refusal and the page's notice, never a 500 (the page mounts under the dev label; a
   production mount wires its real auth dependency). A stale definition parks the row
   loudly with its reason stamped, and the run finishes when the definitions return. A
   misconfigured queue refuses the boot, naming the queue and the remedy.

## What each scenario's rows prove

The scripts print two kinds of line: the story in plain English, and one machine-readable
`EVIDENCE {…}` line per check. The evidence lines are the rows' own record (statuses,
counts, and orderings read back from the database), and the companion suite asserts them,
so a scenario that stops telling the truth fails its test instead of printing a
convincing story.

- **Statuses:** every run's terminal verdict comes off the root row; the hold's lifecycle
  comes off the signal row (`held`, then `delivered`); a parked row's reason comes off its
  own metadata stamp.
- **Counts:** the lanes' item rows, the 150 runs, the peak in-flight count, and the
  history tables' before and after rows.
- **Orderings:** the claim order (each row's own claim instant), the attempts' ledger
  order, and the ladder's curve read off the re-pend's provenance stamp.

## Where the behaviors are documented

Each scenario rides machinery with its own guide page:

- the hold and the resolve: [Workflows](workflows.md) (the human gate) and
  [Agent fleets](agent-fleet.md)
- priority and claim order: [Jobs & clients](jobs-clients.md) (the enqueue priority) and
  [Workflows](workflows.md) (the priority precedence law)
- `max_concurrent` and reservations: [Rate limiting](rate-limiting.md)
  (`ConcurrencyReservation`) and [Workers](workers.md) (choosing a concurrency control)
- retention: [Workflows](workflows.md#the-workflow-tables-retention-arms-the-five-periods)
  and [Maintenance sweeps](maintenance-sweeps.md). The prune record's progress count folds
  the stream channel's rows in: each pass retires eligible `wf_node_progress` and
  `wf_node_stream` rows, coordinating their order. An unrotated ring retires before its
  counter; a rotated ring is held until its counter retires, preserving conservative
  flow-scoped loss evidence. Rows held by that ordering retire on a later pass; the count
  covers both tables.
- the ladder: [Retries](retries.md) and [Workflows](workflows.md) (the ladder's backoff
  curve)
- the degraded faces: [Troubleshooting](troubleshooting.md) and [Upgrading](upgrading.md)
  (the queue-default trap)

The full scenario story, including how to run each script and what its evidence means, is
[the scenario grounds README](https://github.com/AZX-PBC-OSS/TaskQ/blob/main/examples/scenario_grounds/README.md).

## See also

- [Examples: doc ingest](../examples/doc-ingest.md): a runnable end-to-end ingest workflow
- [Tutorial](tutorial.md): a first workflow, step by step
