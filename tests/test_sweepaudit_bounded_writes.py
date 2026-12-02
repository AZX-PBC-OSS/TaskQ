"""Bounded-write audit: every module-level UPDATE/DELETE in the package is
either bounded by a ``LIMIT`` or registered here with the reason it cannot
grow with the backlog.

The class this file guards: work proportional to an unbounded backlog
inside one transaction. Past ~2 s of open transaction the reclaim event
watermark (``RECLAIM_EVENT_VISIBILITY_DELAY``) is silently corrupted; past
the iteration deadline the transaction rolls back whole and the backlog
ratchets - the failure that filed as "jobs stuck, fleet reports healthy".
Every site of that class was bounded (LIMIT inside a windowing CTE,
per-batch commit through ``_drain_bounded``, breaker-wrapped via
``PostgresBackend._run_bounded_sweep``), and each fixed site has its own
dynamic statement-count test. Those tests guard their site. This file
guards the *surface*: it walks every module in the package, so a NEW
unbounded write statement - the tenth site - fails here on arrival, and a
cleared-by-audit statement stays cleared because this registry says so,
not because someone once read it.

Scope, stated directly:

* Module-level string constants only. Function-local SQL (the
  ``_cancel_bulk.py`` batch statements, the cron tick's inline UPDATEs) is
  bounded by construction at its call site and pinned by the dynamic
  bounded tests (``tests/test_cancel_where_bounded.py``,
  ``tests/test_cron_tick_bounded.py``).
* The statement shape, not its effectiveness. That a LIMIT is fenced
  (MATERIALIZED) and actually bounds rows is pinned per site by the
  dynamic tests; this file pins that the bound *exists* or that its
  absence is deliberate - including, for the windowed write statements,
  that the MATERIALIZED fence exists: an unfenced LIMIT-ed CTE is not a
  bound on the rows the data-modifying statement touches, so the fence
  is part of "the bound exists", while that the fence actually holds
  rows stays with the per-site dynamic tests.
* This asserts implementation surface by design - the precedent is
  ``tests/test_sweepaudit_dispatch_bound.py``: pin the production
  constant, not a copy, because a copy drifts from the SQL that actually
  runs. A rename breaking this test is the guard noticing change in the
  exact surface it watches; the failure message says what to do.
"""

from __future__ import annotations

import importlib
import inspect
import pkgutil
import re
import uuid
from datetime import timedelta

import pytest

import taskq
from taskq._ids import new_uuid
from taskq.backend._batch_sql import (  # pyright: ignore[reportPrivateUsage]  # Why: pinning the exact production statement is the point; redefining it here would let the pin drift from the SQL that runs.
    _ABORT_BATCH_JOBS_SQL,
    _PRUNE_OLD_BATCHES_SQL,
)
from taskq.backend._sweeps import (  # pyright: ignore[reportPrivateUsage]  # Why: same.
    _SWEEP_4_SQL,
    _SWEEP_IDLE_KEYED_BUCKETS_SQL,
    _SWEEP_IDLE_KEYED_SLOTS_SQL,
)
from taskq.worker._leader_shared import (  # pyright: ignore[reportPrivateUsage]  # Why: same.
    _ARCHIVE_CANDIDATE_SQL,
    _ARCHIVE_CTE_SQL,
    _EXPIRY_CTE_SQL,
    _run_prune_archive_batch,
)

_WRITE_RE = re.compile(r"\b(UPDATE|DELETE)\b")

# A real LIMIT clause keyword, not a substring: ``rate_limit_buckets``
# contains "LIMIT" inside the identifier, and a plain substring test
# both waves unregistered statements on that table through as bounded
# and flags properly-registered ones as stale.
_LIMIT_CLAUSE_RE = re.compile(r"\bLIMIT\b", re.IGNORECASE)
# A bare ``LIMIT 1`` is a singleton probe (a correlated existence/scalar
# leg), never a batch window: it cannot bound a write's row set. The
# staleness check uses this stricter form so a write that composes such a
# probe (the archive write's held-set child leg) is still judged on its real
# bounding mechanism. A parameter bound (``LIMIT $n``) and every other
# literal still count.
_BOUNDING_LIMIT_RE = re.compile(r"\bLIMIT\s+(?!1\b)\S", re.IGNORECASE)

# Unbounded write statements that are deliberate: each entry is the
# constant name mapped to (scoping substring that must survive in the
# body, why the row count cannot grow with the jobs backlog). An entry is
# a claim with a tripwire: widen or remove the scoping predicate and the
# substring check fails; bound the statement properly and the staleness
# check fails until the entry is removed. Registering a new entry requires
# writing the justification - that sentence is the review.
_EXEMPT: dict[str, tuple[str, str]] = {
    # ── The D1 live-root lock (§3.1's canonical order): a single-row PK
    # probe ──
    "EMIT_ROOT_LOCK_SQL": (
        "WHERE id = $1::uuid AND step_key = '__flow__'",
        "the drain's own live-root FOR UPDATE lock (the §3.1 canonical "
        "order): a PRIMARY-KEY probe on the run's own __flow__ row — the "
        "write set is exactly one row by construction (the flow's own id "
        "is the key); it cannot grow with any backlog",
    ),
    "EMIT_ROOT_LOCKS_SQL": (
        "WHERE id = ANY($1::uuid[]) AND step_key = '__flow__'",
        "the same live-root lock over the loop budget sweep's candidate "
        "batch: its write set is the batch's own root ids (at most the "
        "sweep's batch_size, handed over as a bound array), taken in "
        "ascending id order so it cannot invert the canonical root order; "
        "it cannot grow with any backlog",
    ),
    # ── Worker-scoped refunds: the predicate names the calling worker ──
    "_RECONCILE_LOST_CLAIMS_SQL_TEMPLATE": (
        "WHERE j.locked_by_worker = $1",
        "the claim-loss reconcile's attempt refund (#458): its write set is "
        "the CALLING WORKER's own orphaned rows (locked_by_worker = $1) "
        "past the aged-start bound, re-checked inline at write time - the "
        "sweep's SELECT found exactly these; no cross-worker rows are "
        "reachable",
    ),
    # ── Batch-bounded writes whose LIMIT lives in a sibling statement ──
    "_FENCE_TEMPLATE": (
        "ANY($1::uuid[])",
        "the post-win current-claim fence (workflows/_sql_claim.py); its "
        "write set is the won ids bound as an array - the rows the caller's "
        "own winning statement just terminalised in the same transaction, "
        "so it cannot grow with any backlog beyond that statement's own "
        "winner set",
    ),
    "_CANCEL_NODES_FENCE_TEMPLATE": (
        "ANY($1::uuid[])",
        "the node-cancel render of _FENCE_TEMPLATE (workflows/api/"
        "_sql_runner.py): the same write class - the flip statement's own "
        "won node ids, bound as an array",
    ),
    "_ARCHIVE_CTE_SQL": (
        "ANY($3::uuid[])",
        "archive write; its write set is the candidate ids bound as an "
        "array, selected by the LIMIT-ed _ARCHIVE_CANDIDATE_SQL window in "
        "the same transaction (the split keeps the plancache off the "
        "generic plan; see _ARCHIVE_CANDIDATE_SQL's comment)",
    ),
    # The hold-free core the guarded write and its pre-budget render compose:
    # the same write class (the candidate ids bound as an array, the same
    # LIMIT-ed candidate window in the same transaction), stated once so
    # neither composition re-spells the lock/archive/delete arms.
    "_ARCHIVE_CTE_CORE_SQL": (
        "ANY($3::uuid[])",
        "archive write CORE (the hold-free body the guarded write and its "
        "pre-budget render compose); its write set is the candidate ids "
        "bound as an array, selected by the LIMIT-ed _ARCHIVE_CANDIDATE_SQL "
        "window in the same transaction",
    ),
    # The pre-budget variant: the same write (the same candidate ids bound
    # as an array, the same LIMIT-ed candidate window) rendered against the
    # schema the budget columns have not landed on — the mirror-divergence
    # fallback's own statement. One write class, one reason, two renders.
    "_ARCHIVE_CTE_PRE_BUDGET_SQL": (
        "ANY($3::uuid[])",
        "archive write, PRE-BUDGET schema variant; its write set is the "
        "candidate ids bound as an array, selected by the LIMIT-ed "
        "_ARCHIVE_CANDIDATE_SQL window in the same transaction (the same "
        "class _ARCHIVE_CTE_SQL registers; this render exists only for a "
        "schema behind the budget columns)",
    ),
    # ── Keyed single-row writes: the predicate names one primary key ──
    "_INCREMENT_BATCH_FAILURES_SQL": (
        "WHERE id = $1",
        "keyed single batch row",
    ),
    "_RESET_BATCH_FAILURES_SQL": (
        "WHERE id = $1",
        "keyed single batch row",
    ),
    "_ABORT_BATCH_ROW_SQL": (
        "WHERE id = $1",
        "keyed single batch row",
    ),
    "_COMPLETE_BATCH_SQL": (
        "WHERE id = $1",
        "keyed single batch row",
    ),
    "_LOCK_BATCH_ROW_SQL": (
        "WHERE id = $1",
        "keyed single batch row lock seat-take (complete_batch's handshake, "
        "see _LOCK_BATCH_ROW_SQL's comment): a SELECT ... FOR UPDATE, no write "
        "at all - it matches the UPDATE/DELETE walk only through the FOR UPDATE "
        "lock clause's own keyword",
    ),
    "_SCHEDULE_DELETE_SQL": (
        "WHERE id = $1",
        "keyed single cron_schedules row",
    ),
    "_SCHEDULE_UPDATE_SQL": (
        "cron_schedules SET",
        "prefix constant; the sole call site completes it with "
        "'WHERE id = $1 RETURNING *' - keyed single cron_schedules row",
    ),
    "_SCHEDULE_ENABLE_SQL": (
        "WHERE id = $1",
        "keyed single cron_schedules row (admin)",
    ),
    "_SCHEDULE_DISABLE_SQL": (
        "WHERE id = $1",
        "keyed single cron_schedules row (admin)",
    ),
    "_SCHEDULE_SKIP_SQL": (
        "WHERE id = $1",
        "keyed single cron_schedules row (admin)",
    ),
    "_MOVE_LOCK_ASSIGNMENT_SQL": (
        "WHERE actor = $1",
        "keyed single actor_config row (move_actor_queue's assignment lock)",
    ),
    "_MOVE_SET_ASSIGNMENT_SQL": (
        "WHERE actor = $1",
        "keyed single actor_config row (move_actor_queue's assignment flip)",
    ),
    "CANCEL_ESCALATION_SQL": (
        "WHERE id = $1",
        "keyed single running job, escalated on cancel request",
    ),
    "UPDATE_WORKER_LIVENESS_SQL_TEMPLATE": (
        "WHERE id = $1",
        "keyed single workers row (own heartbeat)",
    ),
    "_LEADER_ELECT_SQL_TEMPLATE": (
        "ON CONFLICT (singleton)",
        "keyed singleton maintenance_leader row: the table's primary key is a "
        "boolean CHECKed to true, so the insert and its conflict update each "
        "touch at most that one row",
    ),
    "_LEADER_RENEW_SQL_TEMPLATE": (
        "WHERE singleton = true AND worker_id = $1 AND elected_at = $2",
        "keyed singleton maintenance_leader row, fenced on the holder's term",
    ),
    "_LEADER_RESIGN_SQL_TEMPLATE": (
        "WHERE singleton = true AND worker_id = $1 AND elected_at = $2",
        "keyed singleton maintenance_leader row, fenced on the holder's term",
    ),
    "_ISOLATE_JOBS_SQL_TEMPLATE": (
        "WHERE j.id = ANY($1::uuid[])",
        "one worker's own running rows (the watchdog's self-isolation): the "
        "write set is the departing worker's ids bound as an array, selected by "
        "the same batch's unlocked snapshot of ITS rows (locked_by_worker = $1) "
        "- bounded by that worker's configured concurrency, never the backlog; "
        "the inline status/holder guard re-checks each row at write time",
    ),
    "_RELEASE_FENCED_SQL_TEMPLATE": (
        "WHERE bucket_name",
        "keyed single reservation_slots row (bucket + slot + holder fence)",
    ),
    "_RELEASE_SQL_TEMPLATE": (
        "WHERE bucket_name",
        "keyed single reservation_slots row (bucket + slot + holder)",
    ),
    "_SET_ACTOR_CONFIG_CAPACITY_SQL": (
        "WHERE actor = $1",
        "keyed single actor_config row",
    ),
    "_DEREGISTER_DELETE_ACTOR_CONFIG_SQL": (
        "WHERE actor = $1",
        "keyed single actor_config row",
    ),
    "_DEREGISTER_PURGE_QUEUE_SQL": (
        "WHERE name = $1",
        "keyed single queues row, deleted only when provably unused",
    ),
    "_UPSERT_ACTOR_CONFIG_SQL": (
        "ON CONFLICT",
        "INSERT ... ON CONFLICT over the registered-actor set; actor_config "
        "cardinality is configuration, not backlog",
    ),
    "_ACTOR_CONFIG_UPSERT_BODY_SQL": (
        "ON CONFLICT",
        "the two actor_config upserts' shared body (the {capacity_set} "
        "slot the operator and code-owned faces render their DO UPDATE "
        "SET clause into): INSERT ... ON CONFLICT over the "
        "registered-actor set; actor_config cardinality is configuration, "
        "not backlog",
    ),
    "_UPSERT_CODE_OWNED_CAPACITY_SQL": (
        "ON CONFLICT",
        "INSERT ... ON CONFLICT over the registered-actor set — the "
        "code-owned capacity partition, the same statement shape in the "
        "same single boot transaction as _UPSERT_ACTOR_CONFIG_SQL; each "
        "row's DO UPDATE is bounded by the conflict key, so the write is "
        "row-proportional to the registered actor set, and actor_config "
        "cardinality is configuration, not backlog",
    ),
    # ── Config-cardinality tables: the table itself cannot grow with the
    #    jobs backlog ──
    "_SYNC_SLOTS_SQL_TEMPLATE": (
        "WHERE bucket_name = $1",
        "one bucket's reservation_slots rows — the insert, delete, and "
        "snapshot arms are all keyed to that bucket, and slot count is "
        "configured capacity",
    ),
    "_ENSURE_SLOTS_SQL_TEMPLATE": (
        "ON CONFLICT (bucket_name, slot_index)",
        "one keyed-materialised bucket's reservation_slots rows; row count "
        "is the configured slots capacity, and the conflict arm writes "
        "only the keyed marker (never holder or lease state)",
    ),
    "_RECLAIM_SLICE_DELETE_SQL_TEMPLATE": (
        "bucket_name = ANY($1)",
        "a bounded slice of evicted keyed buckets, each reclaimed whole or "
        "not at all; count bounded by slice size x configured slots",
    ),
    "_RECLAIM_RATE_LIMIT_SLICE_DELETE_SQL_TEMPLATE": (
        "bucket_name = ANY($1)",
        "a bounded slice of evicted keyed buckets' published "
        "rate_limit_buckets rows; count bounded by the drain's slice "
        "size x one row per bucket",
    ),
    "_DEREGISTER_DISABLE_SCHEDULES_SQL": (
        "WHERE actor = $1",
        "one actor's cron_schedules rows; schedule count per actor is configuration",
    ),
    # ── Worker-scoped: one worker's in-flight set, bounded by its own
    #    configured concurrency ──
    "UPDATE_JOBS_LOCK_SQL_TEMPLATE": (
        "WHERE locked_by_worker = $1 AND status = 'running'",
        "one worker's running jobs (heartbeat lease renew); bounded by "
        "that worker's concurrency, not the backlog",
    ),
    "UPDATE_JOBS_LOCK_RENEWAL_SQL_TEMPLATE": (
        "WHERE locked_by_worker = $1 AND status = 'running'",
        "one worker's running jobs (the heartbeat loop's threshold-gated "
        "lease renewal - the same worker-scoped set as "
        "UPDATE_JOBS_LOCK_SQL_TEMPLATE with a narrower predicate, so the "
        "bound is at most that statement's)",
    ),
    "UPDATE_RESERVATION_LEASES_SQL_TEMPLATE": (
        "locked_by_worker = $1",
        "reservation leases for one worker's running jobs; same bound as "
        "UPDATE_JOBS_LOCK_SQL_TEMPLATE",
    ),
    # ── Batch-scoped ──
    # ── Workflow engine (taskq.workflows._sql_*): every write below is
    #    keyed to one flow-scoped entity (a parent id, an arbiter tuple, a
    #    row id) or to a caller-bound batch — the workflow code's write
    #    sets are bounded by the fork batch (the fan-out chunk, ≤ 500 rows
    #    per statement) and by one node's declared fan-out, never by the
    #    jobs backlog. The bounded-writes walk first saw these when the dispatch-claim band's
    #    package joined the audit's surface (the certification's R2-1).
    "TERMINAL_MARK_SQL": (
        "WHERE id = $1",
        "keyed single running job, the finalize's fenced terminal CAS "
        "(status + worker + attempt + claim_epoch)",
    ),
    "STEP_CACHE_RECEIPT_SQL": (
        "WHERE id = $1",
        "the cross-run cache's receipt merge: a keyed single-row "
        "UPDATE — the HIT run's own node row (jobs.id = $1), the "
        "metadata provenance write; never a scan, never the backlog",
    ),
    "COLLECT_TRUNCATION_RECEIPT_SQL": (
        "WHERE id = $1",
        "the bounded collect's truncation receipt (the F4 read-side "
        "fix): a keyed single-row UPDATE — the JOIN's own node row "
        "(jobs.id = $1), the metadata count write; never a scan, never "
        "the backlog",
    ),
    "STEP_CACHE_STORE_SQL": (
        "ON CONFLICT (content_address)",
        "the cross-run cache's store: an INSERT of exactly ONE row "
        "keyed by the content address (the table's PRIMARY KEY) — the "
        "CAS's ON CONFLICT resolves the concurrent writers; the write "
        "set is one row per terminal-succeeded body, never a scan",
    ),
    "DECREMENT_SQL": (
        "WHERE e.parent_id = $1",
        "the finalize's tx2 decrement: its write set is the joined children "
        "of ONE parent node (the edge ledger's rows for $1) — bounded by "
        "that node's declared fan-out, never the backlog",
    ),
    "DECREMENT_ABSORBED_SQL": (
        "WHERE e.parent_id = $1",
        "the failed-parent/fan-in's absorbed-side decrement — DECREMENT_SQL's shape scoped "
        "to the ABSORBING edges (collect | maybe) of one parent; the same "
        "fan-out bound",
    ),
    "FAIL_CLOSED_CASCADE_SQL": (
        "WHERE e.parent_id = $1",
        "the fail-closed peer-cascade's: every arm's write set is keyed to "
        "ONE failed parent's edges (the blocked joins counting it, their "
        "still-non-terminal peer parents, the one flow root) — bounded by "
        "the join's declared fan-in, never the backlog",
    ),
    "WORKFLOW_ROOT_MAINTAIN_ONE_SQL": (
        "WHERE f.id = $1::uuid",
        "the single-run root-maintenance door: the same derivation as the "
        "sweep's batch shape, keyed to ONE run root by its own primary key "
        "($1::uuid) instead of a LIMIT-ed window — the write set is that run's "
        "root row plus, through the CTE, that run's own run-coupled seats, so "
        "it cannot grow with any backlog",
    ),
    "_ROOT_MAINTAIN_ROOTS_ONE": (
        "WHERE f.id = $1::uuid",
        "the single-run door's roots window (a fragment of the statement "
        "registered above): one root, by primary key, never a scan",
    ),
    "RUN_RESERVATION_ROOT_LOCK_SQL": (
        "WHERE id = $1::uuid",
        "the run-reservation acquire's root seat: a PRIMARY-KEY read whose "
        "``FOR UPDATE`` locks exactly the acquiring run's own __flow__ row — "
        "one row, keyed by the run id, never a backlog scan",
    ),
    "RUN_RESERVATION_CLAIM_LOCKED_SLOT_SQL": (
        "WHERE rs.bucket_name = $1",
        "Statement 2 of the acquire-time dead-hold steal: updates the single "
        "``(bucket_name, slot_index)`` primary-key row already locked by "
        "``RUN_RESERVATION_LOCK_STEAL_CANDIDATE_SQL``",
    ),
    "RELEASE_DEAD_RUN_SLOTS_FOR_FLOW_SQL": (
        "WHERE rs.job_id = ANY($1::uuid[])",
        "the root-locked run-slot release: the caller's bound is the array it "
        "binds, and each named run holds at most the buckets its own "
        "declaration named — the row set is bounded by the caller, never by a "
        "backlog scan",
    ),
    "RELEASE_DEAD_RUN_SLOTS_LOCK_SQL": (
        "WHERE rs.job_id = ANY($1::uuid[])",
        "Statement 1 of standalone per-flow run-slot release: locks only the "
        "slots held by the caller's bounded flow_id array",
    ),
    "RECLAIM_LOCKED_DEAD_RUN_SLOTS_SQL": (
        "SELECT * FROM unnest($1::text[], $2::int[])",
        "Statement 2 of bounded run-slot reclaim and standalone release: "
        "updates only the exact ``(bucket_name, slot_index)`` pairs locked by "
        "Statement 1 (capped by ``LIMIT $1`` in ``RECLAIM_DEAD_RUN_SLOTS_LOCK_SQL`` "
        "or the caller's flow_id array in ``RELEASE_DEAD_RUN_SLOTS_LOCK_SQL``)",
    ),
    "WF_FLOW_FAILED_GATED_SQL": (
        "WHERE f.id = $1::uuid",
        "the root's own gated failure (N1): ONE row — the flow root keyed "
        "by its own primary key ($1::uuid is the root id, not a backlog "
        "scan; the row LOCK is the caller's ENTRY lock, R2/A9.2 — the old "
        "flow_locked lock CTE is gone, one root-lock owner per "
        "transaction); the unresolved-live gate only ever withholds, "
        "never widens",
    ),
    "COLLECT_FAN_IN_APPEND_SQL": (
        "WHERE j.id = $1",
        "keyed single join row (the collect fan-in appends the failed child's FailureInfo item)",
    ),
    "FORK_JOIN_CONSUMERS_SQL": (
        "WHERE id = $1",
        "keyed single join row (the fork's consumer-bind stamp)",
    ),
    "JOIN_BODY_UNAVAILABLE_SQL": (
        "WHERE id = $1",
        "keyed single join row (the body-unavailable stamp — R2-2's "
        "loudness fix rides the fire's own transaction)",
    ),
    "LEDGER_CLAIM_SQL": (
        "ON CONFLICT (flow_id, step_key, COALESCE(map_index, -1), attempt, claim_epoch)",
        "INSERT ... ON CONFLICT DO UPDATE: the write set is the ONE arbiter "
        "row the conflict target keys (the full ledger arbiter + attempt + "
        "claim epoch) — keyed, one row per claim",
    ),
    "_LEDGER_CLAIM_TAIL": (
        "ON CONFLICT (flow_id, step_key, COALESCE(map_index, -1), attempt, claim_epoch)",
        "the arbiter + RETURNING tail both claim arms are built from: the same "
        "keyed single row as LEDGER_CLAIM_SQL",
    ),
    "_LIVE_ROW": (
        "WHERE j.id = $3",
        "the attempt-entry row source locks at most ONE job by primary key; "
        "the UPDATE's own row lock is its claim-vs-terminal arbitration (not a "
        "backlog write), and the enclosing INSERT still touches only the keyed "
        "ledger arbiter row",
    ),
    "LEDGER_CLAIM_IF_LIVE_SQL": (
        "ON CONFLICT (flow_id, step_key, COALESCE(map_index, -1), attempt, claim_epoch)",
        "the attempt-entry claim: the shared claim tail with the live-claim "
        "row source — at most the ONE arbiter row the conflict target keys, "
        "and none at all once the job is no longer the caller's own claim",
    ),
    "LEDGER_SUBSTEP_CLAIM_SQL": (
        "ON CONFLICT (flow_id, step_key, COALESCE(map_index, -1), attempt, claim_epoch)",
        "the ctx.substep claim: same shape and same arbiter as "
        "LEDGER_CLAIM_SQL (ONE keyed row per claim); its conflict arm "
        "additionally re-opens the caller's own 'failed' row — still the "
        "one row the conflict target keys",
    ),
    "LEDGER_TERMINAL_BY_ID_SQL": (
        "WHERE id = $1",
        "keyed single ledger row (the claim's own RETURNING id + its own "
        "claim instant — the exact claim identity; no four-expression "
        "fallback statement exists)",
    ),
    "LEDGER_FENCE_BY_ID_SQL": (
        "WHERE id = $1",
        "keyed single ledger row (the claim's own RETURNING id + its own "
        "claim instant — the exact claim identity), status-guarded "
        "nonterminal",
    ),
    "OUTBOX_DRAIN_FLIP_SQL": (
        "WHERE o.id = ANY($1::uuid[])",
        "the drain's undelivered-flag flip; its write set is the ids the "
        "LIMIT-ed OUTBOX_FETCH_UNDELIVERED_SQL window fetched in the same "
        "transaction (the caller-discipline class of _ARCHIVE_CTE_SQL; the "
        "exactly-once drain is pin 20's). The flip also re-checks the run "
        "root, so an intent whose root vanished inside the transaction is "
        "left undelivered rather than acknowledged",
    ),
    "PHANTOM_REAP_SQL": (
        "WHERE l.status IN ('running', 'awaited', 'crashed')",
        "the phantom reaper: its write set is live-current ledger rows whose "
        "FLOW is terminal — a worker crash, cancellation, or parked-source "
        "terminal transition. Every fenced row leaves the predicate, so the "
        "statement is self-draining; a later pass returns zero. Live-root "
        "awaited rows and previously terminal ledger outcomes are untouched.",
    ),
    # ── The workflow engine's per-run writes (the failed-parent propagation..the progress reporting, the phase work):
    # every write set below is one run's own rows — the compiled graph's
    # node count (a definition-time constant, never the jobs backlog) —
    # or one keyed row (id / arbiter). The class this file guards is work
    # proportional to an unbounded backlog inside one transaction; a
    # statement whose row count is bounded by one workflow's graph cannot
    # grow with the backlog no matter how many runs exist (runs are
    # isolated rows; no statement here scans by anything broader than its
    # own flow id).
    "CANCEL_NODES_SQL_TEMPLATE": (
        "(metadata->>'flow_id')::uuid = $1",
        "the cancel cascade's node leg (the runner's and the id-addressed "
        "verbs' shared statement): its write set is ONE run's "
        "non-terminal rows — the compiled graph's node count, a "
        "definition-time constant",
    ),
    "CANCEL_ROOT_SQL_TEMPLATE": (
        "WHERE {schema}.jobs.id = $1",
        "keyed single root row (the cancel's linearization flip; the "
        "runner's and the id-addressed verbs' shared statement)",
    ),
    "INCREMENT_DEPS_SQL_TEMPLATE": (
        "WHERE id = $1",
        "keyed single child row (the static create path's dep reservation + the join-wait mark)",
    ),
    "RESERVE_FORK_JOIN_DEPS_SQL_TEMPLATE": (
        "WHERE id = $1",
        "keyed single child row (the static create path's dep reservation for a fork-spawned join the fork has not written yet)",
    ),
    "NODE_CLAIM_SQL_TEMPLATE": (
        "WHERE id = $1",
        "keyed single node row (the in-process claim's CAS)",
    ),
    "ROOT_START_SQL_TEMPLATE": (
        "WHERE id = $1",
        "keyed single root row (pending → running at create)",
    ),
    "EXIT_SKIP_SQL_TEMPLATE": (
        "AND step_key = ANY($3)",
        "the early-exit's downstream mark: its write set is the ids bound "
        "as the step-key array — the compiled graph's transitive "
        "descendants of ONE exited node, a definition-time constant",
    ),
    "RETRY_FLOW_REOPEN_SQL_TEMPLATE": (
        "WHERE id = $1",
        "keyed single root row (the manual resume's reopen)",
    ),
    "RETRY_NODE_CAS_SQL_TEMPLATE": (
        "WHERE j.step_key = $2",
        "ONE run's named step's rows (step_key + flow_id bound): a retry "
        "addresses ONE node key — the row count is that key's row count "
        "in one run (1 off-map, the map's items)",
    ),
    "RETRY_REOPEN_CLOSURE_SQL_TEMPLATE": (
        "AND step_key = ANY($2)",
        "the manual resume's closure reopen: its write set is the "
        "descendant keys bound as an array (the graph's transitive "
        "closure of the retried node), failed_parent-stamped rows only",
    ),
    "RETRY_SKIP_REARM_SQL_TEMPLATE": (
        "AND result @> '{\"skipped\": true}'::jsonb",
        "the skip envelope's re-arm (H-C4): its write set is ONE run's "
        "exit-skipped rows (flow_id-bound, the engine's own "
        "SKIPPED_RESULT containment predicate — the hold round's contract "
        'replaced bare key-existence so a foreign writer\'s {"skipped": '
        "false} is never matched or destroyed; the root excluded) — "
        "cannot grow with the backlog, only with the run's own fan-out",
    ),
    "NODE_REPEND_SQL_TEMPLATE": (
        "WHERE j.id = params.job_id",
        "keyed single node row guarded by worker, attempt and claim epoch; "
        "ledger identity is claim-owned and cancellation/exhaustion are explicit verdicts",
    ),
    "NODE_DEADLINE_REPEND_SQL": (
        "WHERE j.id = (SELECT job_id FROM params)",
        "keyed single node row (the deadline's disposition — the wf "
        "start_to_close fix's own ladder arm: the re-pend CAS + the "
        "budget gate + the cancel mark fence name the ONE claimed row; "
        "the exhausted/cancel_fenced read arms write nothing)",
    ),
    "NODE_DEFER_SQL": (
        "WHERE j.id = (SELECT job_id FROM params)",
        "keyed single node row (the deferral disposition's fenced "
        "reschedule — the wf face of the vanilla mark_snoozed / "
        "mark_retry_after_consume_* arms: the claim CAS + the cancel "
        "mark + the budget gate name the ONE claimed row; the two read "
        "CTEs that name the terminal verdicts write nothing)",
    ),
    "LOOP_ADVANCE_SQL": (
        "WHERE id = $1",
        "keyed single loop-node row (the iteration cursor's guarded "
        "advance; the budget cap bounds the iterations, not the backlog)",
    ),
    "LOOP_EXHAUST_SQL": (
        "WHERE id = $1",
        "keyed single loop-node row, its flow's root row, and that ONE "
        "flow's non-terminal ordinary graph members (the sibling settle, "
        "read through jobs_wf_flow_nodes_idx): the bound is one run's graph "
        "- the same per-run bound the fail-closed peer cascade carries - "
        "never the jobs backlog",
    ),
    "LOOP_EXHAUST_BATCH_SQL": (
        "$1::uuid[]",
        "the budget sweep's set-based exhaust (the DRIVER keeps the keyed "
        "LOOP_EXHAUST_SQL); its write set is bounded by the caller's own "
        "parallel arrays, at most batch_size (100) ids handed over from a "
        "LOOP_BUDGET_SWEEP_SQL read that deliberately takes NO row lock "
        "(no FOR UPDATE / SKIP LOCKED: a stale candidate loses the "
        "batch's locked_roots root lock and the per-row worker/attempt/"
        "claim_epoch CAS instead of serializing the sweep), identity-"
        "fenced per row, plus those winning runs' non-terminal ordinary "
        "graph members (at most batch_size runs' live graphs, never a "
        "global scan)",
    ),
    "_LOOP_SIBLING_SCAN_SQL": (
        "FOR UPDATE",
        "the loop exhaust's sibling SELECT ... FOR UPDATE (rendered into "
        "both exhaust statements): it locks exactly the rows "
        "_LOOP_SIBLING_SETTLE_SQL then writes - the winning runs' "
        "non-terminal ordinary graph members, read through "
        "jobs_wf_flow_nodes_idx, so the bound is one run's graph (or at "
        "most batch_size runs' graphs), never the jobs backlog; it locks "
        "in ascending id order for the same reason the settle does",
    ),
    "_LOOP_SIBLING_SETTLE_SQL": (
        "WHERE s.id = b.id",
        "the loop exhaust's sibling settle: its write set is the WINNING "
        "runs' non-terminal ordinary graph members, keyed through "
        "loop_row's flow ids and read through jobs_wf_flow_nodes_idx - one "
        "run's graph per winning loop row (or at most batch_size runs' "
        "graphs for the batched statement), never the jobs backlog",
    ),
    "_FLUSH_UPDATE_SQL": (
        "FROM unnest($1::uuid[]",
        "the progress flush's batched UPDATE: its write set is the "
        "tick's dirty-buffer rows, bound as parallel arrays and capped "
        "by the caller's discipline (_FLUSH_BATCH_ROWS per statement, "
        "_FLUSH_MAX_BATCHES_PER_TICK per tick - the incremental-commit "
        "shape _drain_bounded uses), fenced per row (running + this "
        "worker + this attempt); a fenced-off row neither updates nor "
        "returns, so the write set cannot grow with the jobs backlog",
    ),
    "LOOP_INIT_SQL": (
        "WHERE id = $1",
        "keyed single loop-node row (the budget deadline's stamp)",
    ),
    "LOOP_REMAINING_SQL": (
        "WHERE id = $1",
        "keyed single loop-node row (the budget read-back write)",
    ),
    # ── The hitl machinery's writes (the hold machinery : every write set is one hold
    # row or one resumed node row — the hold id is the reply handle (the
    # mint's uuid7); a run's holds are its wait sites, not backlog rows.
    "_CANCEL_RUN_SIGNALS_SQL": (
        "AND status = 'held'",
        "the cancel cascade's signal leg: ONE run's HELD holds — the "
        "run's wait sites (per wait site, one epoch-held row; the held "
        "population is the graph's wait count, a definition-time constant)",
    ),
    "_DELIVER_CAS_SQL": (
        "WHERE id = $2",
        "keyed single hold row (the deliver CAS — the reply handle)",
    ),
    "_DELIVER_RESUME_SQL": (
        "WHERE id = $1",
        "keyed single node row (the delivered hold's wake)",
    ),
    # ── The child flows' writes (the child flows : both are the spawning node's own
    # row — the body's attempt writes its own receipt, never a backlog.
    "_CHILD_RECEIPT_ENSURE_SQL": (
        "WHERE id = $1",
        "keyed single node row (the spawning node's own child_flows "
        "receipt — the dedup'd ensure-append; the write set is the ONE "
        "row the attempt claims)",
    ),
    "_SPAWN_SLOT_CLAIM_SQL": (
        "WHERE id = $1",
        "keyed single node row (the spawning node's own spawn-cursor "
        "slot claim — the ATOMIC increment-and-return; the "
        "write set is the ONE row the attempt claims)",
    ),
    "_CLAIM_MARKER_WRITE_SQL": (
        "WHERE id = $1",
        "keyed single node row (claim-scoped replay marker write, fenced forward-only on epoch)",
    ),
    "_HOLD_AWAITED_LEDGER_SQL": (
        "WHERE id = $1",
        "keyed single ledger row (the wait's awaited stamp)",
    ),
    "_HOLD_HOLD_NODE_SQL": (
        "WHERE id = $1",
        "keyed single node row (the held representation's stamp)",
    ),
    "_RESOLVE_CAS_SQL": (
        "WHERE id = $1",
        "keyed single hold row (the resolve CAS — the reply handle)",
    ),
    "_ABANDON_CAS_SQL": (
        "WHERE id = $1",
        "keyed single hold row (the operator abandon CAS: the reply handle; "
        "the status leg gates the transition)",
    ),
    # ── The progress channels (the progress reporting decision d): the two-channel write set
    # is nodes x channels — the node is the one row the attempt claims.
    "PROGRESS_STATE_UPSERT_SQL": (
        "ON CONFLICT (node_id, channel)",
        "the STATE channel's upsert: its write set is the ONE conflict "
        "row (node_id, channel) — DH1's fence, the row count is nodes x "
        "channels, never event count",
    ),
    "PROGRESS_STREAM_APPEND_TRIM_SQL": (
        "OFFSET GREATEST($6::int - 1, 0)",
        "the STREAM channel's append+trim: ONE inserted row, and the "
        "trim's DELETE is the ring's own tail beyond the declared bound "
        "(the OFFSET subquery) — the table never exceeds nodes x the ring "
        "size (DH3's fence)",
    ),
    "EMIT_CURSOR_SQL": (
        "claim_epoch = $5",
        "keyed single source row (the emit's cursor checkpoint — the "
        "full claim fence: worker, attempt, epoch)",
    ),
    # #718: capacity control and recovery are one PK row at a time; only the
    # separate candidate-selection statements are estate-wide and batched.
    "EMIT_BACKPRESSURE_PARK_SQL": (
        "AND j.attempt = (SELECT physical_attempt FROM params)",
        "one current claimed job and its exact ledger id/claim instant",
    ),
    "EMIT_BACKPRESSURE_WAKE_SQL": (
        "WHERE j.id = $1",
        "one live parked job PK, refenced by a nonterminal root",
    ),
    # ── #718's derived-capacity statements: the intent/rotation writes are
    # one PK-keyed row at a time; the fence is one indexed flow probe away
    # from the parked estate and the markers' UPDATE keys the winner PKs.
    "WF_EMIT_INTENT_GENERATION_SQL": (
        "WHERE flow_id = $1",
        "one bounded run's PK intent row: the threshold crossing bumps the "
        "generation exactly once, CAS-gated on handled (never pending)",
    ),
    "WF_EMIT_INTENT_HANDLED_SQL": (
        "WHERE flow_id = $1",
        "one bounded run's PK intent row: the completing drain marks the "
        "generation handled, CAS-gated on pending",
    ),
    "WF_EMIT_ROTATION_WRITE_SQL": (
        "ON CONFLICT (id) DO UPDATE",
        "the singleton rotation row (the CHECK pins id = true): the global "
        "fairness cursor's one owner, never growing with run cardinality. "
        "The write is an UPSERT (the D10 reset law): a schema whose "
        "singleton was truncated re-seeds it on the first write — the "
        "conflict target IS the singleton identity, the write set is "
        "exactly one row by construction",
    ),
    "WF_EMIT_INTENT_LOCK_SQL": (
        "WHERE flow_id = $1",
        "one bounded run's PK intent row locked FOR UPDATE (the canonical "
        "root -> intent order's row lock; a keyed read, no write set)",
    ),
    "WF_NOT_DRAINING_FENCE_SQL": (
        "FROM parks",
        "the §5.4 non-drainage refusal: its write set is the exact-park "
        "winner PKs captured by the parks CTE (the indexed exact-marker "
        "probe of ONE terminal flow, over every exact park still holding "
        "un-emitted work — including the first page when no cursor has "
        "committed) — a keyed family, never an estate scan",
    ),
}


def _discover_write_statements() -> dict[str, str]:
    """Walk every module under ``taskq`` and return {qualified_name: body}
    for module-level string constants containing UPDATE or DELETE.

    Re-exports (``taskq.backend.postgres`` re-exporting
    ``taskq.backend._sweeps`` constants, etc.) resolve to the same str
    object and are deduplicated by identity.

    Modules whose optional dependencies are missing (``contrib.prometheus``
    and friends) are skipped rather than failing the walk: CI legs that
    install every extra run the complete walk, so a module skipped here on
    a partial-extra leg is still audited there. An import failure is not
    silently swallowed either - the known-guarded shapes (the extras'
    documented ImportErrors) are skipped; anything else re-raises.
    """
    found: dict[str, str] = {}
    seen_ids: set[int] = set()
    modules = [taskq]
    for info in pkgutil.walk_packages(taskq.__path__, prefix="taskq."):
        try:
            modules.append(importlib.import_module(info.name))
        except ImportError as exc:
            # Optional-extra guards raise ImportError with install
            # instructions at import time (contrib.prometheus, aad, vault,
            # aws, saml). A leg without the extra cannot audit those
            # modules' constants; the --all-extras legs cover them.
            known_extras = ("taskq[",)
            if exc.args and isinstance(exc.args[0], str) and exc.args[0].startswith(known_extras):
                continue
            raise
    for mod in modules:
        for name, val in inspect.getmembers(mod, lambda v: isinstance(v, str)):
            if name.startswith("__") or not _WRITE_RE.search(val) or id(val) in seen_ids:
                continue
            seen_ids.add(id(val))
            found[f"{mod.__name__}:{name}"] = val
    return found


@pytest.mark.fastapi
def test_every_write_statement_is_bounded_or_registered() -> None:
    """The guard against the tenth site: any unbounded UPDATE/DELETE that
    is not registered in ``_EXEMPT`` fails here.

    If you arrived from that failure: a write whose row count can grow
    with the jobs backlog must go through the shared bounded machinery -
    ``PostgresBackend._run_bounded_sweep`` (breaker + SET LOCAL
    statement_timeout) and ``_drain_bounded`` (per-batch commit) - or
    carry its own LIMIT inside a windowing CTE. If the statement truly
    cannot grow with the backlog (keyed, config-cardinality, or
    worker-scoped), register it in ``_EXEMPT`` above *with the reason*;
    that reason is the review - maintenance and background
    work is bounded per transaction.
    """
    unregistered: list[str] = []
    wrong_scope: list[str] = []
    for qualified, body in _discover_write_statements().items():
        if _LIMIT_CLAUSE_RE.search(body):
            continue
        name = qualified.rsplit(":", 1)[1]
        entry = _EXEMPT.get(name)
        if entry is None:
            unregistered.append(qualified)
        elif entry[0] not in body:
            wrong_scope.append(f"{qualified} (missing scoping substring {entry[0]!r})")
    assert not unregistered, (
        "Unbounded UPDATE/DELETE with no LIMIT and no registry entry:\n  "
        + "\n  ".join(unregistered)
        + "\nBound it (LIMIT in a windowing CTE via the shared bounded-sweep "
        "machinery) or register it in _EXEMPT with the reason it cannot "
        "grow with the backlog."
    )
    assert not wrong_scope, (
        "Registered exemptions whose scoping predicate no longer matches "
        "- the statement was widened or rewritten; re-review the exemption:\n  "
        + "\n  ".join(wrong_scope)
    )


@pytest.mark.fastapi
def test_exemption_registry_has_no_stale_entries() -> None:
    """The reverse direction: every registry entry must still name a real,
    still-unbounded statement.

    Bounding an exempt statement is the goal - but then the entry is
    stale, and leaving it teaches the next reader the registry is not
    maintained. Delete the entry when you land the bound; this test is the
    reminder. A renamed or deleted constant fails here too, which is how
    the registry tracks the surface it claims to cover.
    """
    discovered = _discover_write_statements()
    by_name = {q.rsplit(":", 1)[1]: (q, v) for q, v in discovered.items()}
    stale: list[str] = []
    for name in _EXEMPT:
        found = by_name.get(name)
        if found is None:
            stale.append(f"{name}: no such statement discovered")
        elif _BOUNDING_LIMIT_RE.search(found[1]):
            stale.append(f"{name} ({found[0]}): now carries a LIMIT - remove the entry")
    assert not stale, "Stale _EXEMPT entries:\n  " + "\n  ".join(stale)


# The windowed write statements this file's LIMIT walk already covers;
# named here so the fence guard below pins the exact production constants
# (the precedent of ``tests/test_sweepaudit_dispatch_bound.py``: pin the
# constant, not a copy, because a copy drifts from the SQL that runs).
_WINDOWED_WRITE_STATEMENTS: dict[str, str] = {
    "_ARCHIVE_CTE_SQL": _ARCHIVE_CTE_SQL,
    "_EXPIRY_CTE_SQL": _EXPIRY_CTE_SQL,
    "_SWEEP_4_SQL": _SWEEP_4_SQL,
    "_SWEEP_IDLE_KEYED_BUCKETS_SQL": _SWEEP_IDLE_KEYED_BUCKETS_SQL,
    "_SWEEP_IDLE_KEYED_SLOTS_SQL": _SWEEP_IDLE_KEYED_SLOTS_SQL,
    "_PRUNE_OLD_BATCHES_SQL": _PRUNE_OLD_BATCHES_SQL,
    "_ABORT_BATCH_JOBS_SQL": _ABORT_BATCH_JOBS_SQL,
}


def test_windowed_write_ctes_carry_the_materialized_fence() -> None:
    """Every LIMIT-ed candidate window feeding a data-modifying statement
    carries ``AS MATERIALIZED``.

    Without the fence the planner may inline the LIMIT-ed CTE into the
    UPDATE/INSERT/DELETE that joins it and move more rows than the LIMIT -
    the LIMIT then bounds only the CTE's inlined appearances, not the
    written result, so the statement is unbounded in exactly the way this
    file exists to prevent while *looking* bounded (the LIMIT walk above
    passes it). The dynamic per-site tests pin that the fence actually
    holds; this pin exists so a new windowed write statement, or a rewrite
    that drops the keyword from one, fails on arrival at the same place
    the LIMIT itself does.
    """
    unfenced = {
        name: sql
        for name, sql in _WINDOWED_WRITE_STATEMENTS.items()
        if "AS MATERIALIZED" not in sql
    }
    assert not unfenced, (
        "LIMIT-ed candidate windows without the MATERIALIZED fence - the "
        "planner may inline them into the data-modifying statement and move "
        "more rows than the LIMIT:\n  " + "\n  ".join(unfenced)
    )


# ── The caller-discipline exemption's mechanical guard ───────────────


class _NoopTransaction:
    """The transaction surface ``bounded_batch_gucs`` drives: start, then a
    commit on the success path or a rollback on the error path."""

    async def start(self) -> None:
        return None

    async def commit(self) -> None:
        return None

    async def rollback(self) -> None:
        return None


class _ArchiveBatchConn:
    """Records what :func:`_run_prune_archive_batch` fetches; answers the
    candidate window with a scripted id set and the write statement with a
    scripted result (the duck-type surface is
    fetch/execute/transaction/is_in_transaction/is_closed, the same one the
    batch GUC machinery proxies)."""

    def __init__(self, candidate_ids: list[uuid.UUID]) -> None:
        self._candidate_ids = candidate_ids
        self.write_id_bindings: list[object] = []

    def transaction(self) -> _NoopTransaction:
        return _NoopTransaction()

    def is_in_transaction(self) -> bool:
        return False

    def is_closed(self) -> bool:
        return False

    async def fetch(self, sql: str, *args: object) -> list[dict[str, object]]:
        if "current_setting" in sql:
            return [
                {
                    "prev_statement_timeout": "0",
                    "prev_transaction_timeout": "0",
                    "prev_transaction_timeout_ms": 0,
                    "applied_statement_timeout_ms": 0,
                    "prev_plan_cache_mode": "auto",
                }
            ]
        if "locked AS MATERIALIZED" in sql:
            # The write statement binds (status, archive_interval, ids,
            # retention); record the bound ids. The guarded write prefixes the
            # held-root CTE, so the marker is the lock CTE itself, not the
            # statement's first WITH.
            self.write_id_bindings.append(args[2])
            return []
        if "ORDER BY finished_at" in sql:
            # The candidate window: its result is the scripted id set.
            return [{"id": i} for i in self._candidate_ids]
        raise AssertionError(f"unexpected fetch: {sql[:120]}")

    async def execute(self, sql: str, *args: object) -> str:
        return "SELECT 1"


@pytest.mark.fastapi
async def test_archive_write_binds_the_candidate_windows_returned_ids() -> None:
    """_ARCHIVE_CTE_SQL's exemption above is caller discipline: the write
    statement is bounded only if its caller binds exactly the candidate
    window's returned ids as the statement's array. This pin makes that
    discipline mechanical on the caller the exemption names: the write's
    bound ids must be the candidate window's returned id set, in its
    order, and the write must not run at all when the window returned
    nothing."""
    ids = [new_uuid() for _ in range(3)]
    conn = _ArchiveBatchConn(ids)
    rows = await _run_prune_archive_batch(
        conn,
        candidate_sql=_ARCHIVE_CANDIDATE_SQL.format(schema="taskq"),
        write_sql=_ARCHIVE_CTE_SQL.format(schema="taskq"),
        status="succeeded",
        retention=timedelta(days=30),
        size=10,
        archive_interval=timedelta(days=365),
        actor=None,
        statement_timeout_ms=1_000,
        sweep_name="prune",
        sizer=None,
    )
    assert rows == []
    assert conn.write_id_bindings == [ids], (
        "the archive write must bind exactly the candidate window's "
        f"returned ids; bound {conn.write_id_bindings!r}, "
        f"the window returned {ids!r}"
    )

    # The bound is the window's result, not a constant: an empty window
    # runs no write statement at all.
    empty = _ArchiveBatchConn([])
    rows = await _run_prune_archive_batch(
        empty,
        candidate_sql=_ARCHIVE_CANDIDATE_SQL.format(schema="taskq"),
        write_sql=_ARCHIVE_CTE_SQL.format(schema="taskq"),
        status="succeeded",
        retention=timedelta(days=30),
        size=10,
        archive_interval=timedelta(days=365),
        actor=None,
        statement_timeout_ms=1_000,
        sweep_name="prune",
        sizer=None,
    )
    assert not rows
    assert empty.write_id_bindings == [], (
        "the archive write ran against an empty candidate window - the "
        "write set is no longer fenced by the window's result"
    )
