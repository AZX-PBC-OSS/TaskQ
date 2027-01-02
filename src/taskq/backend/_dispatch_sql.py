"""Dispatch SQL constants and the asyncpg dispatch_batch helper.

Canonical home for the dispatch CTE SQL so it stays grep-able and
unit-testable independent of the PostgresBackend class.  The worker
module imports from here (worker -> backend is the correct layer
direction).

The strict-FIFO and round-robin variants share ~95% of their CTE body;
the only differences are the ``fairness_rank`` production in the
``candidates`` CTE, the ``ORDER BY`` prefixes in ``ranked`` and
``eligible_candidates``, and the round-robin-only ``rr_keys`` cohort
enumeration CTE.  A single template is rendered into both constants via
:func:`_render_dispatch_sql`.

Depth bounding: every jobs access in this statement is a per-round
bounded probe, never a scan of the pending backlog.  The
shipped shape re-examined the whole backlog twice per round (the
``locked`` CTE's ``ranked``-to-``jobs`` re-join and the terminal
UPDATE's join were planned as hash joins over a Seq Scan of every
pending row, measured 1.04 ms at a 1k backlog degrading to 55.8 ms at
200k, O(depth) in both time and buffers) and, in the round-robin
variant, a third time (the candidates lateral's ``ROW_NUMBER`` window
ran over every due row of the (actor, queue) pair before the
``fairness_rank <= residual * oversample`` filter could drop the excess
, a window function cannot short-circuit, so the WindowAgg paid full
backlog depth every tick).  The shipped bounds also rendered as
``(SELECT ... FROM params)`` subquery LIMITs, which the planner cannot
fold into row estimates in any plan (custom or generic), so the
candidate chain was estimated at the whole index range and the estimate
cascade is what made those whole-backlog hash joins look affordable.

The geometry below pins each stage to the round's own constants:

* ``per_actor_capacity`` / ``repend_capacity`` never scan the registry:
  the row-routed actor set is enumerated from jobs by the variant's
  keys walk (``pa_keys`` / ``rr_keys``, recursive loose index scans,
  one bounded seek per distinct key on the round's queues) and read
  back through actor_config by primary key, while ``repend_capacity``
  filters on the assignment-queue index. A Seq Scan of actor_config is
  a per-round cost proportional to the fleet-wide REGISTERED-actor
  count (pinned by
  tests/test_dispatch_actor_registry_scope_bound.py) and, because the
  table is usually never analyzed, a garbage estimate that cascades
  through the candidate chain's nested loops.
* ``candidates`` reads at most ``residual * oversample`` admitted rows
  per (actor, queue) probe, but the SCAN bound each probe's innermost
  LIMIT carries is the pure parameter expression ``$2 * $5`` (limit_n x
  oversample), and the exact ``residual * oversample`` admission window
  is re-imposed one level up, over the bounded probe output, by a
  rank-window cut (``probe_rank`` / ``cohort_rank``). The split exists
  for the planner, not the executor: a LIMIT the planner cannot fold to
  a constant is estimated as a fixed fraction of the scanned index
  range, so an unfoldable ``residual * oversample`` bound keeps the
  plan's ESTIMATED cost depth-proportional even though execution stops
  at the bound, and past the default ``jit_above_cost`` (100000) that
  estimate makes Postgres JIT-compile the whole statement on every
  dispatch round (~1 s of Optimization+Emission measured at a 30k due
  backlog, where the scan itself is ~1.5 ms; pinned by
  tests/test_dispatch_backlog_depth_bound.py's JIT oracle). The folded
  ``$2 * $5`` bound makes the estimate track the LIMIT that actually
  bounds execution; for an uncapped actor residual IS limit_n so the
  two bounds coincide exactly, and a capped actor with residual above
  limit_n is bound by the round's own limit first (its tail drains on
  later rounds, the depth contract's standing rule). The rank cut sits
  before identity_dedup deliberately: the shipped window counted
  identity-duplicate rows, so a post-dedup cut would silently widen it.
* the per-cohort probes keep their cohort qual as an Index Cond so the
  probe stays an ordered walk that stops at its LIMIT. That is held two
  ways, by population. The row-routed round-robin arm has a competing
  narrower index, so its shape pins the walk structurally: it matches
  the cohort with the single-key ScalarArrayOp
  ``COALESCE(fairness_key, '__null__') = ANY (ARRAY[k.fkey])`` and leads
  its ORDER BY with the cohort expression, which stops the planner from
  putting the expression and the outer key into one EquivalenceClass.
  Plain equality there collapses the cohort term out of the pathkeys and
  hands the probe to ``jobs_row_routed_actor_dispatch_idx``, which serves
  the remaining order without a sort and then discards every other
  cohort's rows as a Filter (measured at a 100:1 tenant skew: 10,000
  rows removed per round to return the same 100 per cohort probe). The
  array form keeps the exact equality selectivity, so 01.00.22_01's
  expression statistics still price the walk. The re-pended arms have no
  competing ordered index, so their ordered-walk-vs-bitmap choice is left
  as an ESTIMATE comparison, and it stays honest only while the
  cohort-key expression has statistics. Those arms constrain their probes
  with
  ``COALESCE(fairness_key, '__null__') = <key>`` (the index's own key
  expression, verbatim, or the qual stops being an Index Cond); without
  a statistics object naming that expression the planner prices its
  selectivity at the default eqsel (0.005), the bitmap+sort
  alternative's range estimate collapses (measured est=51 rows for an
  18,764-row range on the 94,010-row re-pended deep-backlog audit
  corpus), and the bounded walk loses to a plan that bitmap-visits the
  whole cohort range: 94k index entries + 28k heap blocks per round to
  claim 50 jobs, 57-75 ms, where the ordered walk costs 3.8-4.6 ms.
  Migration 01.00.22_01 ships
  ``CREATE STATISTICS ... ON (COALESCE(fairness_key, '__null__'))`` on
  jobs (and the ANALYZE that collects it); with the expression's
  selectivity measured, the bitmap alternative is priced at the
  cohort's REAL range and is chosen only where that range is genuinely
  small (where its full-range visit is bounded anyway), so the depth
  contract holds at shallow and deep backlog alike. For those arms no
  template shape arbitrates the comparison (the ordered estimate is the
  window x random_page_cost whatever the shape; evaluated and rejected:
  the COALESCE window-qual rewrite, per-arm probe splits, the two-step
  id-array shape, and the unfoldable scan bound, which re-opens the
  JIT cascade above), which is why their half of the fix ships as
  statistics rather than as SQL. Pinned by
  tests/test_dispatch_backlog_depth_bound.py's skewed-cohort and
  re-pended regime oracles.
* ``top_ids`` finalizes the LIMIT-ed id set before the statement
  touches the heap a second time, and ``locked`` then drives ``jobs``
  by primary key through a correlated LATERAL, a materialized CTE is an
  optimization fence: the planner may otherwise choose a nested loop over
  the LIMITing subquery. A bounded, locked CTE whose UPDATE joins by
  id ensures the dispatch never re-optimizes across the candidacy cut
  and respects the admission decision made by top_ids.
* every actor_config readback outside the two capacity CTEs
  (``capped_ranked``, ``sliding_locked``, ``eligible_candidates``, and
  the ``stamp`` UPDATE) is a correlated primary-key LATERAL or a
  one-shot ``any(ARRAY(SELECT ...))`` InitPlan, never a plain join the
  planner can serve as a Seq Scan + hash over the whole registry.
* the per-actor RUNNING count is
  precomputed once per round in the ``capped_running`` CTE over the
  round's own live actors and only those declaring
  ``max_concurrent`` (the driver is ``pa_actors`` plus the re-pended
  arm's ``rr_tail_keys`` actors, never a scan of actor_config), and all
  three former count sites (both capacity CTEs' residuals and
  ``eligible_candidates``' post-lock re-check) read the precomputed
  value. The gate is the CASE branch inside ``capped_running``: a
  branch subquery is evaluated only when its branch is taken, so an
  uncapped fleet materializes an empty CTE and does ZERO running-row
  work per round, and a capped fleet pays one bounded count per capped
  live actor (a scan over that actor's running-row partial index,
  ``jobs_actor_running_idx``, index-only on all-visible pages; ``wf``'s
  flow-root subtraction must heap-fetch because no running-row index
  carries ``step_key``, reading one tuple per running ``wf`` row in the
  common shape and a whole-table Seq Scan when ``jobs`` holds only the
  roots, priced and run at most once per statement as an uncorrelated
  InitPlan at ~1 % of the statement's estimate; the pre-existing
  correlated root-blind count is ~93 % and is what arms JIT, at ~19 000
  roots-only or ~32 000 beside a 100k-row backlog, while the
  subtraction's per-round price is ~2.1x at 1 000 live roots and
  ~3.1-3.5x at 10 000), never a fleet-wide
  materialization per round and never a
  per-claimed-row recount (O(oversample x cap^2) per round: measured 28/648/2550/10100
  running-index rows at caps 5/25/50/100, ~cap/2 after this CTE).
  Pinned by tests/test_dispatch_running_rows_scope_bound.py.
* the running-identity check is candidate-scoped: ``identity_dedup``'s
  anti-join is a correlated LATERAL ``LIMIT 1`` index probe on
  ``jobs_identity_status_idx`` (or the partial ``jobs_identity_active_idx``)
  per identity-keyed candidate, never a fleet-wide read of every running
  row with an identity_key. The removed ``running_identities`` CTE was a
  single-reference CTE the planner could inline; measured with 1000
  unrelated identity-keyed running rows it planned as a Seq Scan of all
  1000 rows where the candidate probe does one indexed seek per
  candidate (the partial ``jobs_identity_active_idx`` may heap-filter
  ``status='running'``). Pinned by tests/test_dispatch_running_rows_scope_bound.py.
* the terminal UPDATE re-finds its rows through
  ``j.id = any(ARRAY(SELECT id FROM eligible))``, the id array
  materializes once as an InitPlan and the ScalarArrayOp is served
  either as a Bitmap Index Scan on the primary key (deep backlogs) or
  as a scan-level filter (shallow ones); both carry at most ``limit_n``
  rows of work per node.
* every LIMIT bound is a direct ``$n`` parameter, because a parameter
  folds to a literal in custom plans, where a subquery bound never folds.  The bounds that must hold even under a generic plan do
  not rely on estimates at all: they are structural (correlated
  laterals, ORDER BY + LIMIT probes, the one-shot id array), which is
  why this CTE family must never return to subquery LIMITs: the v1
  experiment under-dispatched
  (2 rows instead of 50) under ``plan_cache_mode = force_generic_plan``
  with them.

The depth contract — every plan node's row work is independent of
backlog depth — holds a per-probe bound of ``residual * oversample``
candidates per (actor, queue) cohort probe plus ``limit_n`` locked/eligible
rows.  Deep backlogs still drain: each round takes each cohort's
top-``residual * oversample`` rows, so depth only delays a cohort's
tail across rounds, it never removes any row from consideration.
Under peer lock contention the window also bounds the slide: a round
whose whole window is row-locked expands the window geometrically
(bounded, in ``taskq.backend._dispatch``) instead of scanning deeper
without a bound, see :data:`DISPATCH_CLAIMABLE_PROBE_SQL`.

Fairness contract (cross-actor rotation): within a round, selection is
``pending_rank`` first, every actor's head job before any actor's
second, then priority. Across rounds, the remaining tie is broken by
``actor_config.last_claimed_at ASC NULLS first`` (never-claimed actors
first, then least-recently-claimed), a durable per-actor stamp the
claim statement's own ``stamp`` CTE writes for every admitted actor
(its SKIP LOCKED driver keeps the claim wait-free, a peer mid-claim
on the same actors costs the stamp, never the round). Without the
stamp the tie falls to ``scheduled_at, id``, a stable total order
that re-elects the same prefix of actors every round once more actors
hold due work than the round's limit admits, starving the rest
silently (pinned by tests/test_dispatch_actor_cohort_rotation.py and
tests/test_fleet_fairness_starvation.py). Priority still dominates the
stamp, so the operator's priority bias keeps its meaning; the stamp
removes only the accidental starvation among equal-priority peers. The
stamp rides the registry row rather than the jobs table so the
rotation read adds no per-round probe: it is carried through the
already-materialized ``ranked`` window to the cut.

Reservation-headroom contract (consumer-slot isolation): dispatch has
no in-process knowledge of an actor's declared reservations, that
mapping lives in each worker's rate-limit registry, but it can read
the only durable signal there is: which actors' claimed jobs currently
hold live reservation slots (``reservation_slots.job_id`` →
``jobs.actor``), and how many slots in those buckets remain acquirable
right now. ``reservation_holdings`` / ``reservation_headroom`` derive
that once per statement, and both capacity CTEs fold it in:
``residual = LEAST(capacity residual, headroom)``. An actor whose held
bucket is FULL is admitted nothing this round, without the gate its
pending rows are claimed into the shared ``max_concurrency`` consumer
pool, denied by the post-claim ``acquire_for_actor``, and snoozed,
spending one consumer coroutine per row per cycle on work that cannot
run (zero-claim isolation while full and immediate recovery on slot
release are pinned by
tests/test_fleet_saturated_actor_consumer_slot_isolation.py). The gate
is deliberately a damper, not an authority: the post-claim acquire
remains the decision of record (a race between the read and a peer's
acquire degrades to one bounded denial, never a wrong admission), the
first claim of a never-running actor always gets through (NULL
headroom leaves the residual untouched, that is what lets capacity
ever be taken), and a full bucket implies a holder already running
whose completion or lease expiry re-opens the gate, so a saturated
actor drains the moment capacity frees (no starvation inversion).
Headroom bounds the round's candidate window (residual * oversample);
final admission can overshoot a partially-free bucket by the
oversample factor, the same best-effort doctrine the cap-gated running
count in per_actor_capacity documents for max_concurrent, and
self-corrects on the next round when the over-claimed jobs fill the
slots. Static buckets ride the
per-actor fold directly. Queue-cap buckets ride it scoped to the routing
queue: ``queue_cap_headroom`` folds into each row-routed candidates
lateral's per-(actor, queue) admission LIMIT and into repend_capacity on
the actor's assignment queue. A fleet-wide queue cap binds per queue, so
queue X's saturation must not zero the same actor's admission on queue Y.
Keyed buckets ride NOTHING here,
deliberately: their concrete names are payload-derived per job and
resolvable only in-process, so the claim cannot know which key a
pending row needs, one saturated tenant must not block every other
tenant of the actor. Their caps stay enforced where the key is known,
in the consumer's post-claim ``acquire_for_actor`` (the authority),
which resolves ``f"{base_name}:{key}"`` from the validated payload and
denies (snooze) when that key's bucket is full: for keyed rows the
gate's damper is traded away entirely, and the bounded
claim→deny→snooze cycle is the accepted cost of not gating a whole
actor on one tenant's saturation.

Queue-PARTITION buckets are the keyed exception: their identity is the
row's own ``fairness_key`` (hashed into
``taskq:global:partition:<queue>:<digest>``), which the claim reads from
the pending row itself, so ``partition_headroom`` can fold each
partition's remaining ``max_concurrent_per_key`` budget into both
candidate arms' per-cohort admission LIMIT. Absent means full headroom
(a never-held tenant takes its first claim), and the post-claim acquire
stays the authority, exactly as for every fold above.

Routing contract: a pending row's dispatch routing queue is the durable
``jobs.queue_override`` when set, otherwise (override NULL) its origin
decides: a producer-placed row (``assignment_routed`` false) routes by
its own ``jobs.queue`` label, so a stale producer's post-move enqueue to
a retired source queue stays served by that queue's consumers, while a
re-pend that handed the row back (``assignment_routed`` true) routes by
its actor's CURRENT stored assignment (``actor_config.queue``).  Every
re-pend path
(``mark_retry``/``mark_failed_or_retry``, the leader's crash-reclaim
sweep, the operator ``retry_job``, the snooze/refund deferral arms)
returns a row to the pending pool still carrying its original queue
label, the label is the audit trail of first placement, and no path
rewrites it, so without the assignment-routed arm a move's
left-behind tails would be claimable only by consumers of the queue
the operator is retiring: stranded the moment the source queue's last
consumer goes away.  The marker is written by the re-pend paths
themselves rather than inferred: ``started_at`` answers only "was
claimed", which misses an operator retry of a job terminalized before
it was ever claimed, a deliberate hand-back that would otherwise
route by its stale label and strand permanently; ``attempt`` is
likewise unusable (the snooze/refund arms give the claim's increment
back, flooring to 0).  The two populations are probed by disjoint arms
with disjoint partial indexes (``jobs_row_routed_actor_dispatch_idx`` /
``jobs_row_routed_round_robin_probe_idx`` for row-routed rows -- durable
overrides plus producer-placed rows, keyed by
``COALESCE(queue_override, queue)`` -- and
``jobs_assignment_routed_unpinned_probe_idx`` for unpinned re-pended
rows, each partial on its own population, so neither arm's probe ever
walks the other's rows),
each arm keeping its own ORDER BY + LIMIT probe so the depth contract
holds for both; the re-pended arm's cohort enumeration
(``rr_tail_keys``) walks only the re-pended population, which is empty
in the steady never-retried state the depth oracle seeds. That walk is
the one jobs read a pause cannot scope from the row itself (a
re-pended row's queue is its actor's assignment, not a label), so it
refuses a round that polls nothing but paused queues before it scans,
and jumps an unclaimable actor's whole cohort range in one seek once
it is running: a paused queue costs no re-pended depth either way.
"""

import re
import time
from collections.abc import Sequence
from datetime import timedelta
from typing import Final
from uuid import UUID

import asyncpg
import structlog
from opentelemetry.trace import SpanKind, StatusCode

from taskq.backend._protocol import ConnLike
from taskq.backend._sql import strip_sql_comments
from taskq.backend._sql_fragments import (
    assignment_routed_unpinned_predicate_sql,
    cursor_exempt_override_predicate_sql,
    effective_routing_queue_sql,
    row_routed_predicate_sql,
    row_routed_queue_sql,
)
from taskq.backend.statemachine import TERMINAL_STATUSES
from taskq.constants import (
    QUEUE_CONCURRENCY_PREFIX,
    QUEUE_PARTITION_CONCURRENCY_PREFIX,
    WF_LOOP_ESCALATION_STEP_KEY,
)
from taskq.obs import (
    get_logger,
    record_claim_latency,
    record_dispatch_duration,
    record_dispatch_failure,
    safe_start_span,
)
from taskq.obs._redact_exc import record_exception_text, render_exception

__all__ = [
    "DISPATCH_CLAIMABLE_PROBE_CURSOR_SQL",
    "DISPATCH_CLAIMABLE_PROBE_SQL",
    "DISPATCH_ROUND_ROBIN_SQL",
    "DISPATCH_STRICT_FIFO_CURSOR_SQL",
    "DISPATCH_STRICT_FIFO_SQL",
    "dispatch_batch",
]

logger: structlog.stdlib.BoundLogger = get_logger(__name__)


_ROUTING_TOKEN_RE = re.compile(
    r"__(ROW_ROUTED_QUEUE|ROW_ROUTED_PREDICATE|ASSIGNMENT_ROUTED_UNPINNED|CURSOR_EXEMPT_OVERRIDE)__\(([A-Za-z_][A-Za-z0-9_]*)\)"
)
_ROUTING_RENDERERS = {
    "ROW_ROUTED_QUEUE": row_routed_queue_sql,
    "ROW_ROUTED_PREDICATE": row_routed_predicate_sql,
    "ASSIGNMENT_ROUTED_UNPINNED": assignment_routed_unpinned_predicate_sql,
    "CURSOR_EXEMPT_OVERRIDE": cursor_exempt_override_predicate_sql,
}


def _expand_routing_tokens(sql: str) -> str:
    """Resolve the shared routing-fragment tokens for a statement alias."""
    return _ROUTING_TOKEN_RE.sub(
        lambda match: _ROUTING_RENDERERS[match.group(1)](match.group(2)), sql
    )


_CLAIMED_ROUTING_QUEUE_SQL: Final[str] = effective_routing_queue_sql(
    "j",
    actor_queue_sql=('(SELECT ac.queue FROM "{schema}".actor_config ac WHERE ac.actor = j.actor)'),
)


# ── the dispatch fence ──────────────────────────────────────────────
# One leg of the cancel fence — the others are the fire guard's flow-status
# EXISTS and the finalize's terminal-mark CAS. Cancel is one transaction: the
# flow flip is the linearization point, and every other statement re-checks
# flow status inside its own statement, so a pending child of a cancelled flow
# (the fork's children, the not-yet-fired consumers) must never be claimed
# here; ``and deps_pending = 0`` alone fenced only the join-wait rows.
#
# Why the fence refuses instead of a cancel-time re-pend: a refused claim is
# re-derivable by the maintenance sweeps, a claimed one is not un-runnable,
# and a cancel transaction that re-pended or killed children would have to
# guess which rows a concurrent fork is about to write, widening its write
# set. Refusal is the cheap, recoverable direction.
#
# The legs, one invariant each:
#
# * TERMINAL-FLOW: a workflow row on a terminal flow is not claimable, with
#   exactly two exemptions, both after-terminal deliveries — the loop's
#   registered escalation step (__WF_ESCALATION_STEP__) and a row stamped
#   ``metadata ? 'wf_after_terminal_effect'``. The exhaust transaction commits
#   the escalation's outbox row and the flow's terminal together, so the
#   consumer row is born into a terminal flow: the operator page is the one
#   thing that must survive the flow's terminality, and the exemption — not a
#   re-ordering — is the only fenceable shape that keeps that atomicity while
#   delivering the page (the fence is evaluated at dispatch time, when the
#   flow is terminal either way). Every other workflow row on a dead flow
#   stays fenced.
# * ROOT-MARKER: the flow root's row (step_key '__flow__') is the run's
#   derived-status cache, never a job — no body exists for it. The in-process
#   driver's claimable enumeration excludes it (CLAIMABLE_NODES_SQL's
#   step_key <> '__flow__' leg); the fleet dispatch carries the same
#   exclusion — one vocabulary, the root is never work.
# * HOLD-STAMP: a row stamped ``metadata ? 'hold'`` is the held representation
#   (the in-process claim CAS's twin; the wake clears the stamp). ANDed
#   outside the terminal-flow group, so it fences a stamped escalation row
#   too while its stamp stands.
# * ROOT-EXISTENCE (fail-closed): the run's ``__flow__`` root must EXIST
#   (the shared fragment at _WF_ROOT_EXISTENCE_TEMPLATE). The negative form
#   this replaces (``NOT EXISTS (... status IN terminal)``) was equivalent
#   only while the root row existed: retention deleting the root made an
#   orphaned child of a vanished run dispatch, snooze on a body it cannot
#   resolve, and re-dispatch on every sweep.
# * EXECUTION-CAPABILITY: a workflow row's body resolves from the registered
#   workflow definition, which lives only in a worker whose process imported
#   the flow definitions (the boot's registration projection —
#   ``taskq.workflows._worker_execution``). A worker that never imported them
#   cannot resolve any body: claiming the row buys a claim-snooze-claim loop.
#   The fence therefore admits flow rows ONLY when this round's worker
#   registered itself ``workflow_execution`` capable (the workers row's metadata — stamped at
#   boot by the projection's own sync). The capability is DATA (one
#   primary-key probe per round, an InitPlan off params.worker_id), never a
#   second SQL variant: the claim statement's text is one text for every
#   worker.
#
# Plan shape (serviceable, EXPLAIN-verified): the flow-status/root legs
# short-circuit on the step_key probe — vanilla rows (step_key is NULL, the
# fleet's whole population in the depth oracles) evaluate no subplan, so the
# candidate chain's row-visit counts and the depth contract are unchanged;
# workflow rows pay one primary-key EXISTS probe each (a bounded per-row
# probe, the same cost class as the reservation-headroom fold's pkey
# laterals). THE HOLD-STAMP LEG IS THE ONE EXCEPTION: ``metadata ? 'hold'``
# is not indexable (the only GIN index on jobs.metadata is jsonb_path_ops,
# which serves @> and not ?), so it can only be a heap-level Filter — a
# Filter does not let a LIMIT stop a scan. A standing held backlog that sorts
# ahead of the routable rows is therefore visited and discarded on every
# round, and the statement's row work is proportional to that held backlog,
# not to the round's bound. That is the accepted trade this fence makes (the
# fence is what stops a stamped row being re-claimed), measured by
# tests/test_dispatch_fence_hold_backlog_depth.py; the depth contract holds
# for the population the depth oracles seed (vanilla and routable rows).
#
# Kept as one compact SQL block: the fragment expands once per lock step and
# once per candidates lateral in every dispatch render, and those bytes ride the
# wire every round (`tests/test_sql_comment_strip.py`'s hot-statement budget is
# the tripwire). Keep the prose here, not inside the literal.
#
# Rendered per alias by _wf_dispatch_fence; the tokens are substituted in
# _render_dispatch_sql (never .format — the templates keep {schema} for the
# call-site render).
_WF_DISPATCH_FENCE_TEMPLATE = """\
      AND (
        __WF_ALIAS__.step_key IS NULL
        OR (
          __WF_ALIAS__.step_key <> '__flow__'
          AND NOT __WF_ALIAS__.metadata ? 'hold'
          AND (SELECT wf_exec.capable FROM wf_exec_capable wf_exec)
          __WF_ROOT_EXISTENCE__
        )
      )
"""


# THE ROOT-EXISTENCE LEG: the shared predicate both dispatch fences carry
# verbatim (the claim fence's execution-capability leg is the only difference
# between them). Rendered per alias by the two fence renderers; the
# escalation / after-terminal exemptions ride INSIDE the EXISTS, so an
# escalation or after-terminal row stays dispatchable on a terminal root that
# is present and is refused with every other workflow row once the root is
# gone. Both kinds resolve through ``root.metadata->>'workflow'`` and carry no
# ``workflow`` on their own metadata, so a rootless claim of either can never
# reach a body. Kept as one fragment so the two fences cannot drift, and bare
# (no leading indentation) so each fence pins where it sits.
_WF_ROOT_EXISTENCE_TEMPLATE = """\
AND EXISTS (
  SELECT 1
  FROM "{schema}".jobs wf_flow
  WHERE wf_flow.id = (__WF_ALIAS__.metadata->>'flow_id')::uuid
    AND wf_flow.step_key = '__flow__'
    AND (
      wf_flow.status NOT IN __WF_TERMINAL__
      OR __WF_ALIAS__.step_key = '__WF_ESCALATION_STEP__'
      OR __WF_ALIAS__.metadata ? 'wf_after_terminal_effect'
    )
)
"""


#: The claimable probe's fence, minus the execution-capability leg: the
#: probe statement has no worker identity (its params are the queue list
#: alone), so that leg has nothing to read — the probe answers "does any
#: routable row remain"
#: for the round-expansion loop, whose bounded wasted expansions on a
#: flow row a fenced worker will not claim are the accepted transient the
#: probe's own docstring already prices (``bound_wasted_work_on_a_
#: transient_state``). The claim statement proper owns the execution
#: decision.
_WF_PROBE_FENCE_TEMPLATE = """\
      -- THE DISPATCH FENCE, minus the execution-capability leg (the probe
      -- carries no worker identity — see the derivation at
      -- _wf_dispatch_fence); the ROOT-
      -- MARKER leg rides too (the root is never work — the probe's
      -- "routable row remains" answer must not count it), and the
      -- ESCALATION-KIND exemption rides EXACTLY as the claim fence
      -- carries it (the two fences may not disagree: a probe that
      -- misses the escalation consumer would answer "nothing remains"
      -- for the one row the claim fence admits — the worker sleeps, the
      -- page never expands a round). A stamped row (the held
      -- representation) is not routable work either: the claim fence's
      -- hold-stamp leg, so the two agree on held rows.
      -- The ROOT-EXISTENCE leg is the claim fence's own (minus the
      -- execution capability the probe cannot read): a workflow row is
      -- routable only while its run's ``__flow__`` root exists, with the
      -- escalation / after-terminal exemptions INSIDE the EXISTS — they
      -- pass on a terminal root that is present and are refused with
      -- every other row once it is gone (the why is the claim fence's
      -- derivation at _wf_dispatch_fence).
      AND (
        __WF_ALIAS__.step_key IS NULL
        OR (
          __WF_ALIAS__.step_key <> '__flow__'
          AND NOT __WF_ALIAS__.metadata ? 'hold'
          __WF_ROOT_EXISTENCE__
        )
      )
"""


def _wf_dispatch_fence(alias: str) -> str:
    # The terminal-status set renders from statemachine.TERMINAL_STATUSES
    # (the same derivation the engine's TERMINAL_SQL_SET pin covers) — the
    # substituted values are the engine's own vocabulary (a table alias
    # and that set), never caller input; every user-controlled value in
    # the statement is $n-bound by the templates this composes into. The
    # escalation step key is the constants home's own (backend and
    # workflows read one constant — the exemption cannot drift from the
    # step the loop registers). The root-existence fragment is substituted
    # before the alias so its own __WF_ALIAS__ holes render too.
    terminal = "('" + "','".join(sorted(TERMINAL_STATUSES)) + "')"
    return (
        _WF_DISPATCH_FENCE_TEMPLATE.replace("__WF_ROOT_EXISTENCE__", _WF_ROOT_EXISTENCE_TEMPLATE)
        .replace("__WF_ALIAS__", alias)
        .replace("__WF_TERMINAL__", terminal)
        .replace("__WF_ESCALATION_STEP__", WF_LOOP_ESCALATION_STEP_KEY)
    )


def _wf_probe_fence(alias: str) -> str:
    # The probe variant of the claim fence (no execution-capability leg):
    # the terminal-status
    # set renders from statemachine.TERMINAL_STATUSES (the same
    # derivation _wf_dispatch_fence applies — a table alias and that
    # set, never caller input); the escalation-kind exemption renders
    # from the same constant (the two fences may not disagree). The
    # root-existence fragment is substituted before the alias so its own
    # __WF_ALIAS__ holes render too.
    terminal = "('" + "','".join(sorted(TERMINAL_STATUSES)) + "')"
    return (
        _WF_PROBE_FENCE_TEMPLATE.replace("__WF_ROOT_EXISTENCE__", _WF_ROOT_EXISTENCE_TEMPLATE)
        .replace("__WF_ALIAS__", alias)
        .replace("__WF_TERMINAL__", terminal)
        .replace("__WF_ESCALATION_STEP__", WF_LOOP_ESCALATION_STEP_KEY)
    )


# the dispatch template composes it after params (the token
# __WF_EXEC_CAPABLE_CTE__), and the EXPLAIN pins' wrappers compose the same
# constant verbatim — the pins' lateral fragments reference it, and a
# literalized stand-in in the wrapper would let the pin's plan drift from the
# production one. this round's worker's workflow-execution capability: the
# workers row's own metadata, stamped at boot by the registration projection's
# sync (``workflow_execution: true`` iff the process imported flow
# definitions). One primary-key probe per round, evaluated once as an InitPlan;
# the read is the value (::boolean), never the key-existence probe (``?``) —
# the metadata key is stamped on every worker's row (``false`` for the vanilla
# deployment), so the key's existence proves nothing; the value is the
# capability. The COALESCE answers the unregistered edge (a row the staleness
# sweep reaped mid-flight) with the safe default — a worker the fleet cannot
# vouch for is not admitted workflow rows.
_WF_EXEC_CAPABLE_CTE = """\
wf_exec_capable AS (
  SELECT COALESCE(
           (
             SELECT (w.metadata->>'workflow_execution')::boolean
             FROM "{schema}".workers w
             WHERE w.id = (SELECT worker_id FROM params)
           ),
           false
         ) AS capable
),
"""

# The queue-pause gate: one correlated anti-join against the queue's own row,
# substituted at every site that admits work from a queue. A queue is
# claimable only while its ``queues.paused_at`` is NULL.
#
# Why the column and not a worker cache: an operator's raw
# ``UPDATE queues SET paused_at = now()`` must be honoured by the very next
# round in every process, whether or not that process's listener heard the
# control notification. The cache (taskq.backend._dispatch.QueueStateCache)
# is an accelerator only -- it lets the caller hand the round a claimable-only
# list so a paused queue's index range is not entered at all -- and this gate
# is what refuses the queue when that list is stale.
#
# Why the anti-join is on the queue and not on the jobs rows: a row-level
# ``paused_at`` predicate inside a bounded probe still visits a paused queue's
# index entries to reject them. Here the refusal is one primary-key probe on
# the (tiny) queues table per polled queue, before any jobs row is read.
#
# Where the claim statement applies it: exactly once, in the top-level
# ``params`` CTE, which turns the round's polled queues into the claimable
# array every downstream CTE reads. One filter carries both roles at once:
# it is the *authority* (a stale cache or a missed notification costs a
# wasted round, never a claim from a paused queue) and the *accelerator* (no
# fan-out or cohort walk is ever offered a paused queue, so a paused
# backlog's depth and cohort count cost the round nothing). Filtering once
# there is transactionally identical to repeating the gate per site -- every
# CTE in one ``WITH ... UPDATE`` shares one READ COMMITTED snapshot, and
# PostgreSQL materializes ``params`` once -- and it leaves one anti-join
# subtree in the plan, with its one set of LLVM JIT functions, instead of one
# per site. A mixed round's per-paused-cohort cost is paid by that filter,
# measured at 507 jobs rows for 500 paused cohorts, pinned by
# tests/test_dispatch_paused_backlog_bound.py::test_mixed_round_skips_paused_label_cohorts_without_walking_them.
#
# The two ``DISPATCH_CLAIMABLE_PROBE_*SQL`` statements carry no ``params`` CTE,
# so they apply the gate directly at their fan-out and assignment sites.
_QUEUE_PAUSED_GATE_SQL = """\
NOT EXISTS (SELECT 1 FROM "{schema}".queues pz
            WHERE pz.name = {queue_expr} AND pz.paused_at IS NOT NULL)"""

# The gate's call sites, keyed by the token each fragment carries. Three
# queue expressions remain: ``cq.name`` for the ``params.queues`` filter the
# claim statements read everywhere, and ``pq.q`` / ``ac.queue`` for the two
# ``DISPATCH_CLAIMABLE_PROBE_*SQL`` statements, which have no ``params`` CTE.
# A dictionary rather than one substring replace so a missing or renamed site
# is visible in one place.
_QUEUE_PAUSED_GATE_SITES: Final[dict[str, str]] = {
    "__QUEUE_PAUSED_GATE__(ac.queue)": "ac.queue",
    "__QUEUE_PAUSED_GATE__(pq.q)": "pq.q",
    "__QUEUE_PAUSED_GATE__(cq.name)": "cq.name",
}

# "Can this actor be claimed from this round at all?" - the walk's form of the
# exact test ``repend_capacity`` applies to a re-pended actor: the actor's
# stored assignment is one of the round's polled queues, and ``p.queues`` is
# already the pause-filtered array, so that one membership test carries both
# conditions. Both sites spell the same test; keep them in step (the walk
# over-walking an actor costs bounded keys, while skipping a claimable one
# merely defers its rows to the next round, so drift is not a correctness bug
# - but it is a performance bug in one direction).
_RR_TAIL_CLAIMABLE_SQL = """\
EXISTS (SELECT 1 FROM "{schema}".actor_config rrk
        WHERE rrk.actor = {actor_expr} AND rrk.queue = ANY(p.queues))"""

# The walk's claimability probes, one per actor expression it carries (the
# seed's row and the recursive step's next row).
_RR_TAIL_CLAIMABLE_SITES: Final[tuple[str, ...]] = ("j5.actor", "nxt.actor")


def _queue_paused_gate(queue_expr: str) -> str:
    """The pause gate specialized to *queue_expr*.

    ``str.replace``, not ``str.format``: the fragment keeps its literal
    ``{schema}`` placeholder for the caller's own render.
    """
    return _QUEUE_PAUSED_GATE_SQL.replace("{queue_expr}", queue_expr)


def _substitute_queue_paused_gate(sql: str) -> str:
    """Replace every pause-gate token in *sql* with its specialized form.

    The composite fragments are expanded first (their own text carries
    pause-gate tokens): here, the re-pended walk's claimability probes. Only
    then are the gates themselves expanded.
    """
    for actor_expr in _RR_TAIL_CLAIMABLE_SITES:
        sql = sql.replace(
            f"__RR_TAIL_CLAIMABLE__({actor_expr})",
            _RR_TAIL_CLAIMABLE_SQL.replace("{actor_expr}", actor_expr),
        )
    for token, queue_expr in _QUEUE_PAUSED_GATE_SITES.items():
        sql = sql.replace(token, _queue_paused_gate(queue_expr))
    return sql


# The round's claimable queues, as a set the fan-outs join: one row per polled
# queue that is not paused, so a paused queue's (actor, queue) pair is never
# constructed and its index range is never entered.
#
# Why the SRF is over the bound parameter and not over ``unnest(p.queues)``: a
# custom plan folds ``$1`` to the round's real queue count, where the CTE column
# keeps PostgreSQL's opaque SRF default and every downstream nested loop is
# costed at ten phantom fan-out rows per queue (measured: it arms JIT at the
# 30k depth oracle).
#
# Why the pause qual is an uncorrelated scalar subquery and not ``p.queues`` off
# a ``CROSS JOIN params p``: joining the params row into an arm makes PostgreSQL
# price the whole per-actor chain far lower and the arm's estimate collapses with
# it (measured on the fleet-scope fixture: 5 estimated rows against 120 real,
# flipping the later ranked/jobs join to a filtered nested loop that moves 7,260
# rows where the hash join moves 120; this form estimates 70 and keeps the hash
# join). The cast is required: without it PostgreSQL parses ``= ANY((SELECT
# queues FROM params))`` as a quantified row comparison of text against text[]
# and fails to resolve the operator.
_ROUND_QUEUES_SQL = (
    "SELECT u.q AS queue_name FROM unnest($1::text[]) AS u(q) "
    "WHERE u.q = ANY((SELECT queues FROM params)::text[])"
)


# The claim-time per-partition damper (round-robin only). A round-robin queue
# carrying ``max_concurrent_per_key`` hands at most that many leased slots to
# one fairness-key partition (tenant), so a saturated partition's pending
# backlog must not consume the round's claim slots: every row claimed for it
# would be handed to a consumer whose post-claim partition acquire can only
# deny it, spending a shared consumer coroutine on work that cannot run while
# healthy partitions of the same queue wait. This is the per-tenant twin of
# reservation_headroom's per-actor fold.
#
# The bucket identity is the row's own ``fairness_key``, so the claim can name
# the partition a pending row belongs to. That is what distinguishes these
# keyed buckets from the payload-derived keyed reservations
# reservation_holdings deliberately skips.
def _partition_headroom_join(queue_expr: str, fairness_key_expr: str) -> str:
    """Join one cohort to its optional partition headroom row.

    The bucket name is composed exactly as
    :func:`taskq.constants.queue_partition_bucket_name` composes it: the
    reserved prefix, the queue, and the hex SHA-256 of the fairness key's
    UTF-8 bytes. *fairness_key_expr* must already carry the dispatch's
    canonical ``COALESCE(<column>, '__null__')`` normalization, so an absent
    key and an explicit ``'__null__'`` land in one partition on both sides of
    the wire, and a long or non-ASCII key hashes to the same bounded length.

    At most one ``partition_headroom`` row matches (its aggregate groups by
    bucket), and a partition holding nothing has no row at all, so the left
    join yields NULL headroom there and ``LEAST`` ignores it: a never-held
    tenant keeps its full residual and takes its first claim. An equality
    join also lets PostgreSQL hash the materialized relation once rather
    than filtering it again for every cohort.
    """
    bucket = (
        f"('{QUEUE_PARTITION_CONCURRENCY_PREFIX}' || {queue_expr} || ':' "
        "|| pg_catalog.encode(pg_catalog.sha256(pg_catalog.convert_to("
        f"{fairness_key_expr}, 'UTF8')), 'hex'))"
    )
    # Why: the interpolated pieces are this module's own SQL expressions for a
    # call site's column aliases, plus a reserved prefix validated to contain no
    # quotes or braces; every value the statement binds stays $n-bound.
    return f"LEFT JOIN partition_headroom ph ON ph.bucket_name = {bucket}"


# The round-robin render's partition CTE, substituted for
# ``__PARTITION_HEADROOM_CTE__`` (which the strict-FIFO renders leave empty, so
# their statement text stays byte-identical and they do zero partition work).
#
# Read from holder state alone, the doctrine every fold above keeps: a
# partition bucket's rows name the jobs they hold, so occupancy needs no
# declaration mapping, and the queue filter over ``params`` keeps an
# unpartitioned round free (no queue row carries a cap, the lateral is never
# entered, and no partition slot row is read). The predicate repeats the
# ``reservation_slots_partition_held_idx`` partial predicate from migration
# ``01.00.55_02_pre_partition_reservation_held_index.sql`` verbatim (the
# reserved prefix, the keyed mark, and both non-NULL holder columns): a
# partial index serves a query only when the planner can prove the query's
# quals imply its predicate, so a drift here costs the index and turns the
# read into a scan of the whole partition namespace.
#
# Expired leases and rows at or above the cap are not occupancy: an expired
# lease is acquirable capacity (the acquire hands it to the next job on the
# spot), and a row at or above the cap is the surplus a shrunken cap drains.
#
# The aggregate sits INSIDE the lateral so the queue is a correlation the
# executor supplies per polled queue, not a join condition the planner may
# satisfy by scanning the whole namespace: pulled up, the queue predicate
# becomes a merge or hash join over the index and the round pays for every
# partition in the fleet instead of its own queues' (measured: a merge join
# over an unfiltered index scan whose cost tracks the namespace). This shape
# yields a nested loop over the polled queues with
# ``Index Cond: (split_part(bucket_name, ':', 4) = q.name)``, so the read is
# the round's own index range. MATERIALIZED is the matching fence for the
# probes: the aggregate runs ONCE per round, and both candidate arms probe it
# by bucket name. Inlined, the planner may re-evaluate it per candidate
# cohort, turning one bounded read into one index pass per cohort.
_PARTITION_HEADROOM_CTE: Final[str] = """\
partition_headroom AS MATERIALIZED (
  SELECT h.bucket_name,
         GREATEST(q.max_concurrent_per_key - h.occupied, 0) AS headroom
  FROM "{schema}".queues q
  CROSS JOIN LATERAL (
    SELECT rs.bucket_name, count(*) FILTER (
             WHERE rs.slot_index < q.max_concurrent_per_key
               AND (rs.lease_expires_at IS NULL
                    OR rs.lease_expires_at >= statement_timestamp())) AS occupied
    FROM "{schema}".reservation_slots rs
    WHERE rs.keyed AND rs.job_id IS NOT NULL AND rs.held_by_worker_id IS NOT NULL
      AND left(rs.bucket_name, __QUEUE_PARTITION_PREFIX_LEN__) = '__QUEUE_PARTITION_PREFIX__'
      AND split_part(rs.bucket_name, ':', 4) = q.name
    GROUP BY rs.bucket_name) h
  WHERE q.name = ANY((SELECT queues FROM params)::text[])
    AND q.max_concurrent_per_key IS NOT NULL
),
"""


# Shared dispatch CTE template.  ``{schema}`` is left intact so callers
# (and tests) can ``.format(schema=...)`` at render time; the ``__*__``
# tokens are substituted by _render_dispatch_sql.
_DISPATCH_SQL_TEMPLATE = """\
-- WITH RECURSIVE: both variants' row-routed keys enumerations are
-- recursive loose index scans (pa_keys for strict-FIFO, rr_keys for
-- round-robin), and a RECURSIVE keyword over a list is a no-op
-- permission for the non-recursive arms, so one template serves both
-- variants.
WITH RECURSIVE params AS (
  SELECT
    -- The round's polled queues minus the paused ones, computed ONCE for
    -- the whole statement: every CTE below reads this array, so the pause
    -- filter is one anti-join subtree rather than one per admission site.
    -- Every CTE in one ``WITH ... UPDATE`` shares one READ COMMITTED
    -- snapshot, and ``params`` is read by many of them, so a single filter
    -- is transactionally identical to repeating it and keeps an operator's
    -- raw ``UPDATE queues SET paused_at = now()`` authoritative while the
    -- caller's cache is stale.
    ARRAY(SELECT cq.name FROM unnest($1::text[]) AS cq(name)
          WHERE __QUEUE_PAUSED_GATE__(cq.name)) AS queues,
    $2::int      AS limit_n,
    $3::uuid     AS worker_id,
    $4::interval AS lock_lease,
    $5::int      AS oversample
),
__WF_EXEC_CAPABLE_CTE__
__KEYS_CTE__
-- The round's row-routed actor set: DISTINCT actors holding at least
-- one pending row-routed row (durable override or producer-placed, not an
-- unpinned re-pend) on one of the round's queues. Read off the keys
-- enumeration (one bounded index seek
-- per distinct key, never a scan) so per_actor_capacity is driven by the
-- round's own population rather than by a scan of actor_config: the
-- registry is one row per REGISTERED actor fleet-wide, and a round's
-- cost must not grow with how many unrelated actors happen to be
-- registered (the registry-scope oracle,
-- tests/test_dispatch_actor_registry_scope_bound.py, pins this).
pa_actors AS (
  SELECT DISTINCT actor FROM __KEYS_SOURCE__
),
-- Re-pended cohort enumeration: the same recursive loose index scan
-- geometry as _RR_KEYS_CTE, over the unpinned re-pended population only
-- (pending AND assignment_routed AND queue_override IS NULL) and keyed on
-- (actor, COALESCE(fairness_key, '__null__')) -- the cohort identity has
-- no queue column because a re-pended row's routing queue is the actor's
-- assignment, one queue per actor, never the row's label. The walk
-- rides jobs_assignment_routed_unpinned_probe_idx: each step's
-- row-compare on the two leading key columns is an Index Cond, one
-- bounded seek per DISTINCT cohort, so the enumeration's work is
-- proportional to the re-pended cohort count, never to any cohort's
-- depth. Empty in the never-retried steady state, which is what keeps
-- the depth oracle (seeded exclusively with never-claimed rows)
-- depth-bounded through the assignment-routed arm.
-- (Defined here, ahead of capped_running and per_actor_capacity,
-- because capped_running's driver reads its DISTINCT actor set.)
rr_tail_keys AS (
  -- NO dispatch fence here, deliberately: this is a cohort ENUMERATION,
  -- never an admission site. The engine's enqueue paths never set the
  -- marker, but workflow steps DO reach the re-pended population
  -- (assignment_routed = true) via deferrals (NODE_DEFER_SQL), emit park/wake
  -- (_sql_finalize's EMIT_BACKPRESSURE_PARK_SQL and _WAKE_SQL), retries/snoozes
  -- (backend mark_snoozed), lease reclaim, drain hand-back, and the worker's
  -- root-missing release (a flow root never is, since it is never claimed) —
  -- so the walk can enumerate a cohort whose rows a door will refuse. That
  -- costs bounded, wasted cohort keys, not work: every lateral that can ADMIT
  -- a row carries the dispatch fence (the two candidates arms, the lock steps,
  -- the terminal race guard), and this probe's capacity question is answered
  -- per actor, not per row.
  --
  -- The one queue predicate this walk CAN evaluate: this is the only jobs
  -- read in the round that cannot be scoped by the round's queues from the
  -- row itself (a re-pended row's routing queue is its actor's assignment,
  -- held in actor_config, never on the row). Two rules follow, and together
  -- they keep a paused queue's re-pended backlog from costing the round its
  -- depth:
  --   * The guard below refutes a round whose polled queues are ALL paused.
  --     ``cardinality(p.queues) > 0`` reads the already-filtered params row
  --     as the seed lateral's outer relation, so the planner gates the scan
  --     before entering it: a stale process polling nothing but paused
  --     queues pays zero jobs pages at any re-pended depth.
  --   * Each emitted key carries its ACTOR's claimability (the same test
  --     repend_capacity applies: a polled, unpaused assignment queue), and
  --     an unclaimable actor's whole cohort range is jumped in ONE seek
  --     instead of being walked cohort by cohort: the recursive step's
  --     lateral holds both seeks, and the claimability flag (a per-row
  --     outer value) empties the one that does not apply before it can
  --     read. A mixed round - one paused queue among running ones - pays a
  --     constant per paused actor, never its cohorts.
  -- The claimability probe is correlated, but the CASE that refreshes it is
  -- a lazy branch, so a claimable actor's cohort walk pays ONE registry
  -- probe for the whole walk, not one per cohort.
  (
    SELECT s.actor, s.fkey, s.claimable
    FROM params p
    CROSS JOIN LATERAL (
      SELECT j5.actor, COALESCE(j5.fairness_key, '__null__') AS fkey,
             __RR_TAIL_CLAIMABLE__(j5.actor) AS claimable
      FROM "{schema}".jobs j5
      WHERE j5.status = 'pending'
        AND j5.deps_pending = 0
        AND __ASSIGNMENT_ROUTED_UNPINNED__(j5)
      ORDER BY j5.actor, COALESCE(j5.fairness_key, '__null__')
      LIMIT 1
    ) s
    WHERE cardinality(p.queues) > 0
  )
  UNION ALL
  -- One recursive term (Postgres allows exactly one recursive reference),
  -- whose lateral holds the two mutually exclusive seeks:
  --   * claimable actor: the next cohort key. The row-compare on the
  --     index's two leading columns is an Index Cond.
  --   * unclaimable actor: the actor's first key, sought on the index's
  --     LEADING column alone, so one entry leaves the actor however many
  --     cohorts it holds.
  -- The trailing LIMIT 1 is load-bearing for the ESTIMATE, not the result:
  -- both branches are LIMIT 1 and their guards are logical complements, so
  -- at most one can emit a row, but the planner cannot prove mutual
  -- exclusivity across a UNION ALL and prices the Append at 2 rows per step.
  -- That doubling propagates through the Recursive Union into every
  -- downstream CTE that reads rr_tail_keys (capped_running drives its
  -- correlated count subplan off the estimate), so the unbounded form costs
  -- ~49% of the statement's estimated cost on a populated database.
  SELECT nxt.actor, nxt.fkey,
         CASE WHEN nxt.actor = cur.actor
              THEN cur.claimable
              ELSE __RR_TAIL_CLAIMABLE__(nxt.actor) END
  FROM rr_tail_keys cur
  CROSS JOIN params p
  CROSS JOIN LATERAL (
    (
      SELECT j6.actor, COALESCE(j6.fairness_key, '__null__') AS fkey
      FROM "{schema}".jobs j6
      WHERE j6.status = 'pending'
        AND j6.deps_pending = 0
        AND __ASSIGNMENT_ROUTED_UNPINNED__(j6)
        AND (j6.actor, COALESCE(j6.fairness_key, '__null__')) > (cur.actor, cur.fkey)
        AND cur.claimable
      ORDER BY j6.actor, COALESCE(j6.fairness_key, '__null__')
      LIMIT 1
    )
    UNION ALL
    (
      SELECT j7.actor, COALESCE(j7.fairness_key, '__null__') AS fkey
      FROM "{schema}".jobs j7
      WHERE j7.status = 'pending'
        AND j7.deps_pending = 0
        AND __ASSIGNMENT_ROUTED_UNPINNED__(j7)
        AND j7.actor > cur.actor
        AND NOT cur.claimable
      ORDER BY j7.actor, COALESCE(j7.fairness_key, '__null__')
      LIMIT 1
    )
    LIMIT 1
  ) nxt
),
-- The round's precomputed per-actor RUNNING counts, CAPPED ACTORS ONLY
-- (one evaluation per capped live actor per round, read by all
-- three former count sites (both capacity CTEs' residuals and
-- eligible_candidates' post-lock re-check). The correlated-count form
-- this replaces re-evaluated the count per CLAIMED ROW in
-- eligible_candidates, so a capped fleet paid O(oversample x cap^2)
-- running-index rows per round (measured 28/648/2550/10100 rows at
-- caps 5/25/50/100, work/cap^2 ~1.0), and the fleet-wide
-- running_per_actor CTE before that paid O(fleet running rows) on every
-- round whether or not any actor declared a cap. Here the count runs
-- ONCE per capped live actor.
--
-- Compose-only-when-declared (the compose discipline): the gate is the
-- CASE branch inside this CTE, not a render-time seam, because the
-- fleet's cap declarations are runtime state the static template cannot
-- see (the same reason queue_cap_headroom is gated in SQL below). A
-- CASE branch subquery is evaluated only when its branch is taken, so
-- an uncapped fleet materializes an EMPTY CTE and pays zero
-- running-row work: no jobs scan, no count subplan, only the driver's
-- registry lookups.
--
-- The driver is the round's OWN live-actor population (pa_actors for
-- the row-routed arm, the DISTINCT actors of rr_tail_keys for the
-- re-pended arm, UNION-deduplicated because one actor can hold both
-- kinds of pending rows), never a scan of actor_config filtered by
-- max_concurrent: the registry is one row per REGISTERED actor
-- fleet-wide and usually never analyzed, so a filtered scan is both a
-- registry-proportional cost per round and a garbage estimate
-- (~440 rows even for a one-actor fleet) the planner has been measured
-- to answer with a fleet-wide running-row scan (1050 rows at a
-- thousand-row fleet where the actor-driven probe reads 50). Driving
-- from the round's own population keeps the registry read one
-- primary-key probe per live actor - the same probe per_actor_capacity
-- and repend_capacity pay - and the count subplan one bounded scan of
-- the actor's own running-row partial index (jobs_actor_running_idx,
-- index-only on all-visible pages), bounded by that actor's running
-- rows, never the fleet's.
--
-- wf's count subtracts its live flow roots, which are running but never
-- claimed, as an uncorrelated InitPlan so the planner prices that heap
-- read once per statement, not once per driver row. It MUST heap-fetch:
-- jobs_actor_running_idx carries neither step_key nor an INCLUDE, so no
-- running-row index can prove the predicate, and on a jobs table holding
-- only the roots the planner answers it with a whole-table Seq Scan.
-- Measured (jit off, all-visible pages, median of five) the
-- subtraction's per-round price is ~2.1x the pre-change text at 1 000
-- live roots and ~3.1-3.5x at 10 000; the arm itself is ~1 % of the
-- claim's estimate, and the pre-existing root-blind count (~93 %) is what
-- arms jit_above_cost, at ~19 000 roots-only or ~32 000 beside a
-- 100k-row pending backlog. The alternative index lever was considered
-- and declined on these numbers.
--
-- MATERIALIZED is the fence: referenced three times, an inlined CTE
-- would re-run the counts at every reference site, re-creating the
-- per-claimed-row multiplication this CTE exists to remove.
--
-- Best-effort under concurrent dispatchers, the same doctrine the
-- correlated counts carried: the counts are read within this
-- statement's snapshot, before the terminal UPDATE flips the claimed
-- rows to running, and are never re-checked after `locked` takes its
-- FOR UPDATE SKIP LOCKED row locks. Two dispatchers running
-- concurrently each see the same in_flight, each admit up to
-- `max_concurrent - in_flight`, and lock DISJOINT pending rows -- so
-- SKIP LOCKED does not serialize them and both succeed. The
-- over-dispatch bound is (num_producers - 1) * max_concurrent per
-- round, and those jobs genuinely run: reclaiming stale locks does not
-- undo an over-dispatch. `max_concurrent` is therefore a per-round
-- admission damper, NOT a hard fleet-wide cap. For a strict fleet-wide
-- cap use the leased-slot ConcurrencyReservation (per-queue
-- `queues.max_concurrent`), where the read and the write are the same
-- statement on the same row so no such window exists.
capped_running AS MATERIALIZED (
  SELECT live.actor,
         CASE WHEN live.max_concurrent IS NULL THEN 0
              ELSE (SELECT count(*) FROM "{schema}".jobs rj
                    WHERE rj.actor = live.actor
                      AND rj.status = 'running')
                   -- A flow ROOT is a cache, never work (the fence's
                   -- ROOT-MARKER leg), so it holds no unit of the cap. Every
                   -- root the engine writes lives on 'wf' (FlowEntryShim.actor).
                   -- Uncorrelated on purpose: an InitPlan is priced once per
                   -- statement and runs at most once, only when wf's capped
                   -- branch reaches it (~1% of the statement's estimate). It
                   -- MUST heap-fetch (no running-row index carries step_key),
                   -- and on a roots-only jobs table the planner scans the whole
                   -- table. The pre-existing correlated root-blind count is what
                   -- arms jit_above_cost: ~19k roots-only, ~32k with a 100k-row
                   -- pending backlog. Per-round price: ~2.1x at 1k roots,
                   -- ~3.1-3.5x at 10k.
                   - CASE WHEN live.actor = 'wf'
                          THEN (SELECT count(*) FROM "{schema}".jobs rf
                                WHERE rf.actor = 'wf'
                                  AND rf.status = 'running'
                                  AND rf.step_key = '__flow__')
                          ELSE 0
                     END
         END AS in_flight
  FROM (
    SELECT pa.actor, ac.max_concurrent
    FROM pa_actors pa
    CROSS JOIN LATERAL (
      SELECT ac.max_concurrent
      FROM "{schema}".actor_config ac
      WHERE ac.actor = pa.actor
      LIMIT 1
    ) ac
    UNION
    SELECT ta.actor, ac.max_concurrent
    FROM (SELECT DISTINCT actor FROM rr_tail_keys) ta
    CROSS JOIN LATERAL (
      SELECT ac.max_concurrent
      FROM "{schema}".actor_config ac
      WHERE ac.actor = ta.actor
      LIMIT 1
    ) ac
  ) live
),
-- (No running_per_actor CTE, deliberately: the fleet-wide
-- `GROUP BY actor` over every running row was materialized on every
-- claim round, referenced three times, so Postgres could not inline it
--, at a cost proportional to the fleet's TOTAL running rows, paid
-- whether or not a single actor declared a cap. The per-actor running
-- count now lives in capped_running above, gated on
-- `max_concurrent IS NOT NULL`: an uncapped fleet pays zero running-row
-- work per round, and a capped one pays only its own capped actors'
-- running rows, each a scan over the running-row partial index
-- (jobs_actor_running_idx, actor-filtered, index-only on all-visible
-- pages), never the fleet's. The best-effort
-- TOCTOU doctrine the CTE's comment carried moves with the count.)
-- (No running_identities CTE either: its unscoped
-- `WHERE status = 'running' AND identity_key IS NOT NULL` could inline
-- into a fleet-wide read when candidates carried identity keys. The
-- identity anti-join lives in identity_dedup below as a candidate-scoped
-- indexed LIMIT 1 probe.)
-- Which (actor, bucket) pairs have a live hold right now, derived from
-- holder state alone: reservation_slots.job_id points at the claimed
-- jobs row, whose actor is the holder. The derivation needs no
-- actor -> bucket declaration mapping (the DB has none, declarations
-- live in the workers' rate-limit registries), so static and queue-cap
-- buckets both ride it. KEYED buckets deliberately do not: their
-- concrete names are payload-derived per job (the base name, a colon,
-- and the per-job key, composed in-process by the consumer's
-- acquire_for_actor; the comment spells the shape out brace-free, the
-- SQL template guard refuses unregistered render placeholders), so the
-- claim
-- cannot know which key a pending row will need: folding a keyed
-- bucket's occupancy in would gate the actor on a tenant the pending
-- row may not even belong to (one saturated tenant blocking every other
-- tenant's claims). Keyed caps are still enforced where the key
-- IS known: the post-claim acquire_for_actor, the admission authority,
-- resolves the concrete name from the payload and denies (snooze) when
-- that key's bucket is full: the gate below is a damper, never the
-- enforcement. Only LIVE, WORKER-LEASED holders enter this fold: durable
-- non-worker holds take no consumer slot and must not starve an actor.
-- Lease liveness uses statement_timestamp() for one snapshot and the lease
-- index. The free-slot laterals still mirror acquire exactly, so a
-- NULL-leased sibling consumes capacity once a worker lease brings its
-- static bucket into the fold.
--
-- Best-effort under concurrent dispatchers, on the same doctrine as
-- the cap-gated running count in per_actor_capacity above: this
-- snapshot is read ONCE, before `locked`
-- takes its FOR UPDATE SKIP LOCKED row locks, and never rechecked; the
-- post-claim acquire_for_actor is the admission authority, so a stale
-- read degrades to one bounded denial round trip, never a wrong one.
--
-- Cost: the outer scan reads only live-held slot rows (the table is
-- bounded by total reservation slots fleet-wide, never by jobs
-- backlog), and each holder's actor is one primary-key probe, the
-- correlated LATERAL with LIMIT 1 defeats the subquery pull-up that
-- would flatten the lookup into a hash join over the whole jobs table
-- (the same doctrine per_actor_capacity relies on). Zero held slots ,
-- the common case, costs one scan of an empty/small table and no jobs
-- probes, so the depth oracles' row-visit counts are unchanged.
reservation_holdings AS (
  SELECT DISTINCT hj.actor, lh.bucket_name
  FROM (
    SELECT rs.bucket_name, rs.job_id
    FROM "{schema}".reservation_slots rs
    WHERE rs.job_id IS NOT NULL
      AND rs.held_by_worker_id IS NOT NULL
      AND NOT rs.keyed
      AND (rs.lease_expires_at IS NULL OR rs.lease_expires_at >= statement_timestamp())
  ) lh
  CROSS JOIN LATERAL (
    SELECT hj2.actor
    FROM "{schema}".jobs hj2
    WHERE hj2.id = lh.job_id
    LIMIT 1
  ) hj
),
-- Acquirable slots per held STATIC bucket, folded to the actor's binding
-- constraint: an actor's jobs AND-compose their declared static
-- reservations, so the least-free held static bucket caps how many more
-- of the actor's rows can actually run. Queue-cap buckets are folded
-- separately (queue_cap_headroom below) because their constraint binds
-- per QUEUE, not per actor: an actor with running jobs on two queues
-- must not have queue X's saturation close the gate on queue Y's
-- claims. The free predicate is the acquire statement's own
-- (NOT draining, and job_id IS NULL or lease expired - an expired lease
-- is the design's abandonment signal and is acquirable on the spot,
-- while a draining row is surplus to its cap and never is), again on
-- statement_timestamp(). Each probe is a primary-key-prefix range over
-- one bucket's rows, bounded by the bucket's slot count, never by
-- backlog depth. An actor holding nothing is absent here, and
-- LEAST(residual, NULL) is the residual unchanged (LEAST ignores NULL
-- arguments), the first claim of a never-running actor is never
-- gated.
reservation_headroom AS (
  SELECT h.actor, MIN(f.free_slots) AS headroom
  FROM reservation_holdings h
  CROSS JOIN LATERAL (
    SELECT count(*) AS free_slots
    FROM "{schema}".reservation_slots rs2
    WHERE rs2.bucket_name = h.bucket_name
      AND NOT rs2.draining
      AND (rs2.job_id IS NULL OR rs2.lease_expires_at < statement_timestamp())
  ) f
  WHERE left(h.bucket_name, __QUEUE_CAP_PREFIX_LEN__) <> '__QUEUE_CAP_PREFIX__'
  GROUP BY h.actor
),
-- The queue-scoped half of the headroom fold: acquirable slots of held
-- QUEUE-CAP buckets (the taskq:global:queue: reserved prefix plus the
-- queue name, registered per queue with a max_concurrent), keyed by the
-- (actor, queue) the constraint
-- actually binds. The queue is recovered from the bucket name (the
-- register() reserved-prefix guard makes the prefix an unambiguous
-- discriminator: no user or keyed declaration can produce a name
-- inside the namespace), so the fold needs no declaration mapping, the
-- same holder-state doctrine as reservation_holdings. A full queue-cap
-- bucket zeroes its holder actors' admission FOR THAT QUEUE while
-- their claims on every other queue flow untouched, and actors
-- holding nothing in it are absent here, so the first claim on the
-- queue is never gated (the damper, not authority, doctrine the static
-- fold keeps).
--
-- The count excludes draining rows, the same exclusion the acquire makes:
-- a queue whose cap an operator shrank must report zero headroom for the
-- slots the cap no longer covers, even when their current holders' leases
-- have lapsed (the crash-expiry sweep deletes them; until it does they are
-- still not capacity). Counting them would admit claims that the consumer's
-- acquire can only deny, the churn the fold exists to prevent.
--
-- A bucket with NO active rows is the different state: the cap was CLEARED,
-- so every surviving holder is draining and the registry no longer acquires
-- this reservation at all. Emitting a zero-headroom row there would keep the
-- old holders' actors wedged until every one finished, contradicting the
-- clear-to-unlimited transition. The active-row count rides the aggregate
-- already being computed; it adds no probe, join, or scan.
queue_cap_headroom AS (
  SELECT h.actor,
         substring(h.bucket_name from __QUEUE_CAP_QUEUE_START__) AS queue,
         MIN(f.free_slots) AS headroom
  FROM reservation_holdings h
  CROSS JOIN LATERAL (
    SELECT count(*) FILTER (
             WHERE NOT rs3.draining
               AND (rs3.job_id IS NULL OR rs3.lease_expires_at < statement_timestamp())
           ) AS free_slots,
           count(*) FILTER (WHERE NOT rs3.draining) AS active_slots
    FROM "{schema}".reservation_slots rs3
    WHERE rs3.bucket_name = h.bucket_name
  ) f
  WHERE left(h.bucket_name, __QUEUE_CAP_PREFIX_LEN__) = '__QUEUE_CAP_PREFIX__'
    AND f.active_slots > 0
  GROUP BY h.actor, substring(h.bucket_name from __QUEUE_CAP_QUEUE_START__)
),
__PARTITION_HEADROOM_CTE__-- Per-actor admission for the row-routed arm. The driver is pa_actors
-- (the round's own row-routed population, enumerated from jobs by the
-- keys walk), NOT a scan of actor_config: actor_config holds one row per
-- registered actor FLEET-WIDE, sits far below autovacuum's insert
-- threshold, and is therefore usually never analyzed, so a scan of it is
-- both a registry-proportional cost per round and a garbage estimate
-- (~440 rows even for a one-actor fleet) that cascades through the
-- candidate chain's nested loops. Driving from pa_actors makes the
-- registry read one primary-key probe per live actor, bounded by the
-- round's own population, independent of the registered-actor count.
-- The LATERAL correlation on pa.actor denies the planner the hash-join
-- path it would otherwise take over the unanalyzed table.
--
-- The has_pending probe is retained as a defense-in-depth re-check of
-- exactly the population pa_actors already enumerated (pending,
-- row-routed, on one of the round's queues): it is a
-- correlated per-queue LATERAL, not an EXISTS. An EXISTS is a semi-join,
-- and the planner is free to execute it as a hash semi-join over a Seq
-- Scan of the entire pending backlog whenever actor_config's row
-- estimate makes one pass over jobs look cheaper than per-actor probes.
-- The LATERAL shape removes the planner's option instead of arguing
-- with its costs: the correlation denies the unparameterized (hashable)
-- inner path, and the per-queue effective-queue equality from unnest plus
-- the ORDER BY over jobs_row_routed_actor_dispatch_idx's (actor,
-- COALESCE(queue_override, queue), priority DESC, ...) key pins the
-- probe to an index-ordered
-- first-entry read, bounded by the number of round queues per actor,
-- never by backlog depth. A
-- queue = ANY(...) array predicate cannot serve that ORDER BY (an
-- ScalarArrayOp breaks the index's single ordered stream), which is why
-- the fan-out is over unnest(queues) with one plain-equality probe per
-- queue.
--
-- The probe is scoped to the queues in the round's params, NOT the
-- actor's home queue: an enqueue(queue = ...) override that lands a
-- pending row on any subscribed queue keeps that actor probed.
per_actor_capacity AS (
  SELECT
    base.actor,
    base.max_concurrent,
    -- The reservation-headroom fold (STATIC buckets only, keyed buckets
    -- are excluded from the derivation, and queue-cap buckets are folded
    -- per queue in the candidates laterals' admission LIMIT): an actor
    -- holding a live slot in a static bucket with no acquirable slot
    -- left is admitted NOTHING this round: its pending rows could only
    -- be claimed into consumer coroutines whose acquire_for_actor must
    -- deny them, spending the worker's shared max_concurrency slots on
    -- work that cannot run (the consumer-slot churn this gate exists to
    -- remove). A partially free held static bucket admits at most its
    -- free count. An actor with no live static holdings has headroom
    -- NULL and LEAST ignores NULL, so the base residual is untouched,
    -- the gate never blocks a first claim, and a full bucket implies a
    -- holder already running whose completion (or lease expiry) re-opens
    -- admission, so saturated work drains the moment capacity frees.
    LEAST(base.residual, rh.headroom) AS residual,
    base.actor_claimed_at
  FROM (
    SELECT
      pa.actor,
      ac.max_concurrent,
      CASE WHEN ac.max_concurrent IS NULL
           THEN (SELECT limit_n FROM params)
           ELSE GREATEST(
                  ac.max_concurrent
                  -- The actor's live running count, PRECOMPUTED in the
                  -- capped_running CTE above: read here as one
                  -- in-CTE lookup per capped actor per round, never a
                  -- per-claimed-row recount (the correlated form this
                  -- replaced paid O(oversample x cap^2) running-index
                  -- rows per round through eligible_candidates' re-check)
                  -- and never a fleet-wide aggregate (the
                  -- running_per_actor CTE before that scanned and
                  -- aggregated every running row in the fleet on every
                  -- round, whether or not any actor declared a cap).
                  -- Same value as both produced, and the same statement
                  -- snapshot: one claim statement runs under one READ
                  -- COMMITTED snapshot, so this lookup, the
                  -- eligible_candidates re-check below, and the CTE's
                  -- own up-front count all read the same world.
                  --
                  -- Best-effort under concurrent dispatchers, the
                  -- doctrine capped_running's comment carries: the count is
                  -- read within this statement's snapshot, before the
                  -- terminal UPDATE flips the claimed rows to running,
                  -- and is never re-checked after `locked` takes its
                  -- FOR UPDATE SKIP LOCKED row locks. Two dispatchers
                  -- running concurrently each see the same in_flight,
                  -- each admit up to `max_concurrent - in_flight`, and
                  -- lock DISJOINT pending rows -- so SKIP LOCKED does
                  -- not serialize them and both succeed. The
                  -- over-dispatch bound is (num_producers - 1) * max_concurrent
                  -- per round, and those jobs genuinely
                  -- run: reclaiming stale locks does not undo an
                  -- over-dispatch. `max_concurrent` is therefore a
                  -- per-round admission damper, NOT a hard fleet-wide cap.
                  -- For a strict fleet-wide cap use the leased-slot
                  -- ConcurrencyReservation (per-queue
                  -- `queues.max_concurrent`), where the read and the
                  -- write are the same statement on the same row so no
                  -- such window exists.
                  - COALESCE((SELECT crc.in_flight FROM capped_running crc
                              WHERE crc.actor = pa.actor), 0),
                  0)
      END AS residual,
      -- The cross-round fairness signal, carried from the registry row to
      -- every ORDER BY that cuts a round's admitted set. NULL means "never
      -- claimed": those actors sort first (NULLS FIRST at the cut), then
      -- least-recently-claimed. Without it the cross-actor tiebreak among
      -- rank-1 rows is priority/scheduled_at/id, a STABLE total order that
      -- re-elects the same prefix of actors every round (each winner refills
      -- its own rank-1 slot from its own backlog with the same relative
      -- key), so every actor past the limit starves while the queue drains
      -- briskly. The stamp itself is the stamp CTE at the foot of this
      -- statement; its SKIP LOCKED driver is what lets the write ride the
      -- claim: a plain UPDATE would wait on any peer transaction holding a
      -- claimed actor's registry row (a concurrent dispatcher mid-round,
      -- an operator's move_actor_queue flip), coupling this round's
      -- latency, and, for a peer whose transaction is held open, its
      -- liveness, to the peer's commit. Skipping a locked row degrades
      -- the stamp bounded-ly (that actor re-competes with its older stamp
      -- next round; self-correcting), never the claim's liveness.
      ac.last_claimed_at AS actor_claimed_at
    FROM pa_actors pa
    CROSS JOIN LATERAL (
      SELECT ac.max_concurrent, ac.last_claimed_at
      FROM "{schema}".actor_config ac
      WHERE ac.actor = pa.actor
      -- The LIMIT is not decorative: a bare pkey-equality subquery is
      -- pulled up into a plain join, which the planner then serves as a
      -- Seq Scan + hash over the whole (usually unanalyzed) registry.
      -- LIMIT 1 defeats the pull-up, keeping this a nested-loop pkey
      -- probe per live actor, the same doctrine the has_pending probe
      -- below relies on. Exact because actor is the primary key.
      LIMIT 1
    ) ac
    CROSS JOIN LATERAL (
      SELECT 1 AS has_pending
      -- One fan-out step per claimable queue (see _ROUND_QUEUES_SQL): a paused
      -- queue is absent, so the probe below never enters its index range. That
      -- matters because this probe answers an admission-capacity question, not
      -- a claim, so nothing downstream would catch it reading a paused queue's
      -- rows anyway (pinned by
      -- tests/test_dispatch_paused_backlog_bound.py::test_capacity_probe_never_enters_the_paused_queues_index).
      FROM (
        __ROUND_QUEUES__
      ) pq
      CROSS JOIN LATERAL (
        (SELECT 1
           FROM "{schema}".jobs j
           WHERE j.actor = pa.actor
             AND __ROW_ROUTED_QUEUE__(j) = pq.queue_name
             AND __ROW_ROUTED_PREDICATE__(j)
             AND j.status = 'pending'
             AND j.deps_pending = 0
        -- NO dispatch fence on this capacity probe, deliberately: it
        -- answers "does the actor hold ANY due routable row" (an
        -- admission-capacity question, one row answers it), never "is
        -- THIS row admitted" — the fence's refusal happens at the
        -- candidates laterals and the lock steps, where the row itself
        -- is read.
           __CLAIM_CURSOR_BOUND_J__
           ORDER BY j.priority DESC, j.scheduled_at, j.id
           LIMIT 1)__CLAIM_CURSOR_EXEMPT_UNION_J__
      ) anyq
      LIMIT 1
    ) hp
    WHERE hp.has_pending IS NOT NULL
  ) base
  LEFT JOIN reservation_headroom rh ON rh.actor = base.actor
),
-- The assignment-routed half of the routing contract: the actors whose
-- CURRENT stored assignment is among this round's subscribed queues,
-- with the same residual arithmetic as per_actor_capacity. The
-- assignment IS the routing here: every unpinned re-pended row of such an
-- actor (any queue label, assignment_routed, queue_override NULL, pending) is a candidate
-- for this round no matter which label it carries -- the
-- move_actor_queue tail contract.
--
-- The driver is the DISTINCT actor set of rr_tail_keys (the re-pended
-- cohort enumeration), NOT a scan of actor_config filtered by
-- assignment: an actor with zero re-pended rows contributes zero
-- candidates downstream (the repended lateral's rr_tail_keys join
-- annihilates its probes), so restricting the driver to actors that
-- actually hold re-pended rows is selection-identical, and the registry
-- read collapses to one primary-key probe per such actor, bounded by
-- the re-pended population, independent of the fleet-wide
-- registered-actor count, and immune to the planner's honest
-- small-registry Seq Scan preference that a plain
-- ac.queue = ANY(queues) filter leaves open. The LIMIT 1 keeps the
-- probe correlated (a bare pkey-equality subquery is pulled up into a
-- plain join and the Seq Scan returns, same doctrine as
-- per_actor_capacity). ac.queue = ANY(p.queues) reads the CROSS JOINed
-- params column (a plain text[] value), NOT a subquery -- =
-- ANY(subquery) iterates the subquery's ROWS, and a one-row
-- array-valued subquery would compare the label against the whole
-- array; the column form is the array membership test. That membership
-- test is the whole pause gate for this arm: it drops an actor whose
-- assignment queue is paused before any of its re-pended rows is probed, and
-- it is the same test the cohort walk applies per actor before enumerating
-- (see _RR_TAIL_CLAIMABLE_SQL) - against the already pause-filtered
-- ``p.queues``, so one comparison carries both conditions.
repend_capacity AS (
  SELECT
    base.actor,
    base.max_concurrent,
__REPEND_ROUTING_QUEUE__    -- The same reservation-headroom fold as per_actor_capacity, plus the
    -- matching queue-cap fold on the actor's CURRENT assignment
    -- (``base.routing_queue`` = ``ac.queue``): every row of this arm
    -- routes through that assignment, so the cap the consumer will
    -- acquire against post-claim is the assignment queue's, never the
    -- historical label the row still carries. Folding it here keeps a
    -- holder actor's re-pended rows from churning consumer slots into
    -- denials on a saturated target queue. Both folds are dampers; the
    -- consumer's post-claim acquire on ``claimed_routing_queue`` stays
    -- the admission authority, and NULL headroom (no live holding) is
    -- ignored by LEAST, so a first claim is never gated.
    LEAST(
      base.residual,
      rh.headroom,
      (SELECT qc.headroom FROM queue_cap_headroom qc
        WHERE qc.actor = base.actor AND qc.queue = base.routing_queue)
    ) AS residual,
    base.actor_claimed_at
  FROM (
    SELECT
      ta.actor,
      ac.max_concurrent,
      ac.queue AS routing_queue,
      CASE WHEN ac.max_concurrent IS NULL
           THEN (SELECT limit_n FROM params)
           ELSE GREATEST(
                  ac.max_concurrent
                  -- Same precomputed capped_running lookup as
                  -- per_actor_capacity's residual (see its comment for
                  -- the gating doctrine and the TOCTOU bound): the
                  -- re-pended population's residual arithmetic reads the
                  -- actor's OWN running rows, never a fleet-wide
                  -- materialized count and never a per-claimed-row recount.
                  - COALESCE((SELECT crc.in_flight FROM capped_running crc
                              WHERE crc.actor = ta.actor), 0),
                  0)
      END AS residual,
      ac.last_claimed_at AS actor_claimed_at
    FROM (SELECT DISTINCT actor FROM rr_tail_keys) ta
    CROSS JOIN params p
    CROSS JOIN LATERAL (
      SELECT ac.max_concurrent, ac.queue, ac.last_claimed_at
      FROM "{schema}".actor_config ac
      WHERE ac.actor = ta.actor
      LIMIT 1
    ) ac
    WHERE ac.queue = ANY(p.queues)
  ) base
  LEFT JOIN reservation_headroom rh ON rh.actor = base.actor
),
-- Two disjoint candidate sources, one per routing population:
--   * the row-routed arm (per_actor_capacity x subscribed queues)
--     matches durable overrides plus producer-placed rows by their
--     effective COALESCE(queue_override, queue) label;
--   * the assignment-routed arm (the repended lateral below, from
--     repend_capacity) matches unpinned re-pended rows by their actor's
--     current assignment -- every system re-pend follows the assignment,
--     so a move's running-job tails drain through the target's consumers
--     and never strand on a retired source queue.
-- Override provenance plus the assignment_routed discriminator keep the
-- arms disjoint, so no row can reach identity_dedup twice.
candidates AS (
  (SELECT j.id, j.actor, j.identity_key, j.fairness_key,
          __FAIRNESS_RANK_COLUMN__,
          j.priority, j.scheduled_at, pac.residual, pac.actor_claimed_at,
          pac.max_concurrent
  FROM per_actor_capacity pac
  -- One fan-out step per claimable queue (see _ROUND_QUEUES_SQL), which keeps
  -- the arm priced at the round's real queue count and refutes a paused queue
  -- before the probe below can enter its index range.
  CROSS JOIN LATERAL (
    __ROUND_QUEUES__
  ) sq
  CROSS JOIN LATERAL (
__CANDIDATES_LATERAL__
  ) j
  WHERE pac.residual > 0)
  UNION ALL
  (
__REPENDED_LATERAL__
  )
),
identity_dedup AS (
  (
    -- Candidate-scoped identity anti-join: one indexed LIMIT 1 probe per
    -- candidate on jobs_identity_status_idx (or the partial
    -- jobs_identity_active_idx), never a fleet-wide running-identity scan.
    -- The lateral's LIMIT 1 keeps the probe correlated: the planner cannot
    -- pull it up into a hash anti-join over a scan of the fleet's running
    -- rows. The probe projects the matched identity_key and filters on its
    -- NULLability (not a constant marker) so identity_dedup's column
    -- estimate stays stable; a constant marker collapses it and flips
    -- sliding_locked into rescanning ranked once per candidate.
    -- Best-effort under concurrent dispatchers: the probe reads this
    -- statement's snapshot before `locked` takes its FOR UPDATE SKIP LOCKED
    -- row locks and is not re-checked after, so two dispatchers running
    -- concurrently can each see the same identity_key as "not yet running"
    -- and both admit one job for it (TOCTOU). The bound is ~<=
    -- num_concurrent_dispatchers admitted per identity_key per dispatch
    -- round, not a hard 1; callers that need a strict single-flight
    -- guarantee per identity_key must not rely on this check alone.
    SELECT DISTINCT ON (c.actor, c.identity_key)
      c.id, c.actor, c.fairness_key, c.fairness_rank, c.priority, c.scheduled_at, c.residual,
      c.actor_claimed_at, c.max_concurrent
    FROM candidates c
    LEFT JOIN LATERAL (
      SELECT ri_job.identity_key
      FROM "{schema}".jobs ri_job
      WHERE ri_job.actor = c.actor
        AND ri_job.identity_key = c.identity_key
        AND ri_job.status = 'running'
      LIMIT 1
    ) ri ON true
    WHERE c.identity_key IS NOT NULL
      AND ri.identity_key IS NULL
    ORDER BY c.actor, c.identity_key, c.priority DESC, c.scheduled_at, c.id
  )
  UNION ALL
  (
    SELECT c.id, c.actor, c.fairness_key, c.fairness_rank, c.priority, c.scheduled_at, c.residual,
           c.actor_claimed_at, c.max_concurrent
    FROM candidates c
    WHERE c.identity_key IS NULL
  )
),
-- MATERIALIZED is essential, not documentation: ranked is the fence
-- that finalizes the candidate ranks before top_ids cuts the round's id
-- set. Inlining it would let the planner re-optimize across the cut and
-- re-derive the whole chain per downstream reference (a materialized CTE
-- as an optimization fence prevents that), and the window over the bounded
-- candidate set is cheap to materialize once.
ranked AS MATERIALIZED (
  SELECT id.*,
    ROW_NUMBER() OVER (
      PARTITION BY id.actor
      ORDER BY __RANKED_ORDER_BY__
    ) AS pending_rank
  FROM identity_dedup id
),
-- The lock step is SPLIT by whether the actor carries a concurrency
-- cap, because the two populations need opposite things from the
-- pre-lock cut and one shape cannot serve both.
--
-- Uncapped work (sliding_locked) must NOT be cut before the lock.
-- Cutting first fixes the candidate window, and a peer
-- holding those rows leaves this dispatcher with nothing to fall back
-- to: it reports an empty round while claimable rows sit unlocked
-- behind the window. Two dispatchers compute the same window, so the
-- second adds no throughput at all and a fleet cannot be scaled out.
-- Locking straight down the ranked stream is what fixes it: Postgres
-- places LockRows BELOW Limit when both sit at the same query level,
-- and the lock node moves to its next input row when a lock would
-- block, so SKIP LOCKED slides past a peer's held rows to deeper
-- unlocked ones and the Limit still stops the scan at limit_n
-- ACQUIRED rows. The lock node here reads the MATERIALIZED candidate
-- window rather than the live index: examined rows
-- are bounded by the window itself (residual * oversample per
-- (actor, queue) cohort probe), which is what keeps the depth
-- contract intact -- but a peer holding the WHOLE window still
-- empties the round while deeper rows sit unlocked. Reaching those is
-- the caller's bounded window-expansion pass (_dispatch.py), never an
-- unbounded scan here.
--
-- Capped work (top_ids -> locked) keeps a deliberate pre-lock window,
-- because sliding is the hazard there rather than the fix: a scan free
-- to slide past locked rows would walk an actor's whole backlog
-- admitting rows its cap does not allow. The window is bounded by
-- limit_n before the lock, and `eligible` re-limits admission after it
-- to the capacity actually remaining (actor_rank <= max_concurrent -
-- in_flight), so neither failure direction is reachable: the cap is
-- never exceeded, and the window never outruns the round's bound.
--
-- The cap membership test reads the max_concurrent the capacity CTEs
-- already carried out of actor_config this same statement (one snapshot,
-- so the carried value IS the registry's), instead of re-probing the
-- registry per ranked row: ranked is bounded, but a join here serves
-- the planner a Seq Scan + hash over the whole
-- registry per round (the registry-proportional work the registry-scope
-- oracle, tests/test_dispatch_actor_registry_scope_bound.py, forbids).
capped_ranked AS (
  SELECT r.*
  FROM ranked r
  WHERE r.max_concurrent IS NOT NULL
),
-- The windowed cut, capped actors only. LIMIT is a direct $n
-- expression, never a (SELECT ... FROM params) subquery: a parameter
-- folds to its bound value in a custom plan's row estimates, where a
-- subquery bound never folds and the garbage estimate cascades
-- through the CTE chain until the terminal joins believe the round
-- carries millions of rows.
top_ids AS (
  SELECT id, actor, fairness_key, fairness_rank,
         priority, scheduled_at, pending_rank, residual, actor_claimed_at
  FROM capped_ranked
  -- The cross-actor cut rotates: after pending_rank and priority, the
  -- least-recently-claimed actor wins (never-claimed first), so a cohort
  -- beyond the round's limit is served on a later round instead of never.
  -- The stamp column is read from the ranked (already materialized)
  -- window, so the rotation key adds no per-round probe work.
  ORDER BY pending_rank, priority DESC, actor_claimed_at ASC NULLS FIRST,
           scheduled_at, id
  LIMIT $2::int
),
-- Capped lock step: FOR UPDATE on a set already bounded by top_ids'
-- LIMIT, driving jobs by primary key through a correlated LATERAL.
-- The correlation on t.id denies the planner's hash-join option --
-- the option that, at shallow depths, is genuinely cheaper than 50
-- pkey probes and is therefore chosen on honest costs -- so this step
-- is a nested loop of at most limit_n index probes at EVERY depth.
-- The pending re-check is the race guard for rows that lost a race
-- for their lock; SKIP LOCKED leaves those to the holder.
locked AS (
  SELECT j.id, j.actor, j.identity_key, j.fairness_key, t.fairness_rank,
         j.priority, j.scheduled_at, t.pending_rank, t.residual, t.actor_claimed_at
  FROM top_ids t
  CROSS JOIN LATERAL (
    SELECT j2.id, j2.actor, j2.identity_key, j2.fairness_key,
           j2.priority, j2.scheduled_at
    FROM "{schema}".jobs j2
    WHERE j2.id = t.id
      AND j2.status = 'pending'
      AND j2.deps_pending = 0
__WF_FENCE_J2__
    FOR UPDATE OF j2 SKIP LOCKED
  ) j
),
-- Uncapped lock step: the ORDER BY, the LIMIT and the row lock all sit
-- at ONE query level, which is what puts LockRows under Limit and lets
-- the skip slide. The jobs side is re-found through a one-shot id
-- array (the terminal UPDATE's own doctrine: ARRAY(SELECT ...) over the
-- already-materialized, already cap-filtered ranked window evaluates
-- once as an InitPlan, and j2.id = ANY(<that array>) is then a Bitmap
-- Index Scan on the primary key at depth or a scan-level filter in the
-- shallows, never a hash build over the whole pending backlog, which
-- an honest-cost planner picks for a plain ranked⋈jobs join exactly
-- where the table is small enough to hide the depth coupling). The
-- ranked re-join for the ordering columns hashes only the bounded
-- materialized window. Ranked is materialized, so this reads the
-- finalized candidate ranks in order and stops at limit_n acquired
-- rows.
sliding_locked AS (
  SELECT j2.id, j2.actor, j2.identity_key, j2.fairness_key, r.fairness_rank,
         j2.priority, j2.scheduled_at, r.pending_rank, r.residual, r.actor_claimed_at
  FROM "{schema}".jobs j2
  JOIN ranked r ON r.id = j2.id
  WHERE j2.id = ANY(ARRAY(
    SELECT r2.id
    FROM ranked r2
    WHERE r2.max_concurrent IS NULL
  ))
    AND j2.status = 'pending'
    AND j2.deps_pending = 0
__WF_FENCE_J2__
  -- Same rotation cut as top_ids: the SKIP LOCKED slide walks the
  -- materialized ranked stream in this order, so a peer holding the
  -- window's leading rows yields the least-recently-claimed actors
  -- behind them rather than re-deriving a static prefix.
  ORDER BY r.pending_rank, r.priority DESC, r.actor_claimed_at ASC NULLS FIRST,
           r.scheduled_at, r.id
  LIMIT $2::int
  FOR UPDATE OF j2 SKIP LOCKED
),
claimed AS (
  SELECT * FROM locked
  UNION ALL
  SELECT * FROM sliding_locked
),
eligible_candidates AS (
  SELECT l.*,
    ac.max_concurrent,
    ROW_NUMBER() OVER (
      PARTITION BY l.actor
      ORDER BY __ELIGIBLE_CANDIDATES_ORDER_BY__
    ) AS actor_rank,
    r.in_flight
  FROM claimed l
  -- Same correlated pkey LATERAL as capped_ranked: one probe per
  -- claimed row (at most limit_n + the capped window), never a hash
  -- over the whole registry; the LIMIT 1 defeats the subquery pull-up
  -- that would flatten this into a plain join. Inner-safe: every
  -- claimed actor holds an actor_config row (per_actor_capacity /
  -- repend_capacity require it).
  CROSS JOIN LATERAL (
    SELECT ac.max_concurrent
    FROM "{schema}".actor_config ac
    WHERE ac.actor = l.actor
    LIMIT 1
  ) ac
  -- The claimed row's actor running count: NOT a fleet-wide
  -- running_per_actor read, and NOT a correlated per-claimed-row recount
  -- whose per-round work is O(oversample x cap^2) -- the count
  -- runs once per CLAIMED row, each scanning that actor's running-row
  -- index entries, so a capped fleet measures 28/648/2550/10100
  -- running-index rows at caps 5/25/50/100. It is a lookup of the
  -- precomputed capped_running value (see
  -- capped_running): one in-CTE row per actor, materialized once per
  -- round, same statement snapshot as the capacity CTEs' residuals, so
  -- the post-lock re-limit below re-checks the identical in_flight the
  -- admission decision used.
  --
  -- The LIMIT 1 is the single-evaluation fence, the same pull-up
  -- doctrine the ac probe above relies on: without it a projection-only
  -- lateral can be flattened into the outer query, and the gated count
  -- would then be re-evaluated at every reference site (the in_flight
  -- column and the WHERE) instead of once per claimed row.
  CROSS JOIN LATERAL (
    SELECT CASE WHEN ac.max_concurrent IS NULL THEN 0
                ELSE COALESCE((SELECT crc.in_flight FROM capped_running crc
                               WHERE crc.actor = l.actor), 0)
           END AS in_flight
    LIMIT 1
  ) r
  WHERE ac.max_concurrent IS NULL
     OR r.in_flight < ac.max_concurrent
),
eligible AS (
  SELECT ec.id, ec.actor
  FROM eligible_candidates ec
  WHERE ec.max_concurrent IS NULL
     OR ec.actor_rank <= ec.max_concurrent - ec.in_flight
  -- The re-limit keeps the same rotation order the lock stages cut on,
  -- so the post-lock admission never re-elects a different prefix.
  ORDER BY ec.pending_rank, ec.fairness_rank NULLS LAST, ec.priority DESC,
           ec.actor_claimed_at ASC NULLS FIRST, ec.scheduled_at
  LIMIT $2::int
),
-- The rotation stamp: every actor this round admitted is stamped with
-- this statement's statement_timestamp() (one value for the whole round,
-- so same-round winners tie on the stamp and fall through to
-- scheduled_at/id, exactly the tie shape the in-memory twin's per-round
-- tick produces). The write is bounded by
-- construction (at most limit_n distinct actors, each a primary-key
-- probe) and CANNOT block: the driver's FOR UPDATE SKIP LOCKED takes
-- only registry rows no peer holds, so the stamp never waits on a
-- concurrent dispatcher or an operator's move flip mid-transaction, the
-- price is a dropped stamp for actors a peer is stamping right now, a
-- bounded, self-correcting rotation degradation rather than a coupled
-- commit. No window function rides the locking arm (PG forbids the
-- combination); the ORDER BY gives every dispatcher's driver the same
-- visit order.
stamp_rows AS (
  SELECT ac2.actor
  FROM "{schema}".actor_config ac2
  WHERE ac2.actor = ANY(ARRAY(SELECT DISTINCT e.actor FROM eligible e))
  ORDER BY ac2.actor
  FOR UPDATE SKIP LOCKED
),
-- The stamp's UPDATE re-finds its rows through the same one-shot id
-- array doctrine as the terminal UPDATE below: ARRAY(SELECT ...) over
-- the bounded stamp_rows materializes once as an InitPlan and
-- ac.actor = ANY(<that array>) is served as a Bitmap Index Scan on the
-- actor_config primary key, so the write touches at most limit_n
-- registry rows. A FROM-clause join against stamp_rows would leave the
-- strategy to the planner, which prefers a Seq Scan + hash of
-- the whole registry whenever actor_config is unanalyzed (the usual
-- production state), registry-proportional work per round.
stamp AS (
  UPDATE "{schema}".actor_config ac
  SET last_claimed_at = statement_timestamp()
  WHERE ac.actor = ANY(ARRAY(SELECT s.actor FROM stamp_rows s))
)
UPDATE "{schema}".jobs j
SET status = 'running',
    started_at = clock_timestamp(),
    finished_at = NULL,
    last_heartbeat_at = clock_timestamp(),
    locked_by_worker = (SELECT worker_id FROM params),
    lock_expires_at = clock_timestamp() + (SELECT lock_lease FROM params),
    error_class = NULL,
    error_message = NULL,
    error_traceback = NULL,
    result = NULL,
    result_size_bytes = NULL,
    -- The increment saturates at the smallint column ceiling (32767 =
    -- constants.MAX_ATTEMPTS_SMALLINT_CEILING, written as a literal here
    -- the same way _sql_templates.py's retry_job raise arm does): a
    -- pre-existing row parked at the ceiling (retry_kind='indefinite'
    -- climbs there, nothing else bounds its counter) must not turn the
    -- whole round's claim into a smallint-out-of-range driver error that
    -- also aborts every healthy job selected beside it. The clamped row
    -- still runs; its terminal write then lands through the existing
    -- budget arms (a transient row at the ceiling is already past its
    -- max_attempts and terminalises on failure; an indefinite one runs
    -- until its deadline arm terminalises it), never stranded pending.
    -- The repeat attempt number this makes possible (32767 claimed twice)
    -- is absorbed by the ON CONFLICT guard every job_attempts insert
    -- carries, so the audit trail keeps the first record of the number
    -- and no terminal path raises.
    -- The displayed counter saturates on purpose; the FENCE must not:
    -- the +1 epoch stamp below is what keeps two executions of one row
    -- from ever sharing a fence. See 01.00.18_02_pre_claim_epoch.sql
    -- for the invariant.
    attempt = LEAST(j.attempt + 1, 32767),
    claim_epoch = j.claim_epoch + 1
-- The UPDATE finds its rows through a one-shot id array, not a
-- FROM-clause join against eligible: a join's strategy is the
-- planner's choice, and at shallow depths the whole-backlog seq scan
-- plus hash is cheaper than limit_n pkey probes, so the join
-- form re-introduces depth-proportional row work exactly where the
-- backlog is small enough to hide it. ARRAY(SELECT ...) evaluates
-- once as an InitPlan; `id = ANY(<that array>)` is then either a
-- Bitmap Index Scan on jobs_pkey (deep backlogs, where probing is
-- cheaper than scanning) or a scan-level filter (shallow ones, where
-- the filter still emits only the <= limit_n matching rows). Both
-- plans carry at most limit_n rows through every node.
-- j.status = 'pending' stays as the terminal race guard: a candidate
-- that somehow left the pending set between the lock step and this
-- write must never be re-dispatched blind.
WHERE j.id = ANY(ARRAY(SELECT id FROM eligible))
  AND j.status = 'pending'
  AND j.deps_pending = 0
__WF_FENCE_J__
-- The claim-time routing queue: the queue this row is actually routed
-- through, resolved once here so the consumer's admission gate reads a
-- projection instead of re-resolving the actor's assignment (a worker
-- holds caps only for its own subscribed queues). A durable override wins
-- first; otherwise a re-pended row follows the actor's CURRENT assignment
-- while its own label stays the recorded placement label. The
-- correlated probe is a primary-key lookup, and COALESCE/CASE evaluate
-- lazily, so override rows and producer-placed rows pay none and unpinned
-- re-pended rows pay at most one per claimed row. The InitPlan UPDATE
-- shape above is untouched.
RETURNING j.*,
  __CLAIMED_ROUTING_QUEUE__ AS claimed_routing_queue;
"""

# Round-robin cohort enumeration: a recursive loose index scan over the
# (actor, effective queue, COALESCE(fairness_key, '__null__')) prefix of
# jobs_row_routed_round_robin_probe_idx (the row-routed twin of
# jobs_round_robin_probe_idx, partial on the row-routed predicate so the
# walk never reads an unpinned re-pended row). Postgres 18's B-tree Skip Scan does not
# replace this recursion: skip scan is an index-scan alternative for a
# query whose equality/range qual omits leading index columns, while
# `SELECT DISTINCT fairness_key` carries no equality/range qual on that
# trailing key, so its DISTINCT node is still computed over every pending
# row of the pair --
# exactly the depth-proportional read this CTE family must not do. The
# recursion replaces it: the seed reads the first cohort key in index
# order, and each step seeks the next strictly-greater
# (actor, queue, key) triple with a row-compare Index Cond -- one
# bounded index seek per DISTINCT cohort, so the enumeration's work is
# proportional to the number of fairness cohorts in the table, never
# to any cohort's depth.
#
# The recursive term cannot be correlated to an outer query, but it can
# reference a sibling CTE and read the round's bound parameters, so the walk
# scopes itself to the round's own queues through ``params.queues`` rather
# than enumerating the whole table's cohorts (it carries ``params`` into the
# step with a CROSS JOIN, one row either way). That scoping
# is essential, not an optimization: an unscoped walk takes one
# enumeration step per pending cohort anywhere in the fleet, so a
# round's cost grows with other teams' cohort counts and every queue's
# dispatch latency couples to fleet-wide backlog.
#
# The predicate rides the pause-filtered ``params.queues`` rather than $1
# directly: a paused queue's cohorts are enumerated by nobody, so a
# stale-cache mixed round (one paused queue among running ones) must not pay
# one cohort seek per paused cohort. Because the array is computed once in
# ``params``, every step of the walk reads one filter result -- no per-step
# cost beyond the ScalarArrayOp on the index's leading column. It also
# narrows the walk to row-routed rows (durable overrides plus producer-
# placed rows; not unpinned re-pends), because this enumeration feeds only
# the row-routed arm; unpinned re-pended cohorts are walked by
# rr_tail_keys. The candidates lateral below still
# joins the result down to each probe's own (actor, queue) pair --
# in-memory filtering over the materialized output, now bounded by the
# round's own unpaused cohort count.
#
# COALESCE(fairness_key, '__null__') is the partition identity the
# whole round-robin path shares (window PARTITION by, probe equality,
# and this walk): every unkeyed job forms one cohort with any job
# literally keyed '__null__', matching the shipped window semantics
# exactly. The expression is immutable and the index repeats it
# verbatim -- an expression index serves a query only when the query
# carries the identical expression.
_RR_KEYS_CTE = _expand_routing_tokens("""\
rr_keys AS (
  (
    SELECT s.actor, s.queue, s.fkey
    FROM params p
    CROSS JOIN LATERAL (
      SELECT j3.actor, __ROW_ROUTED_QUEUE__(j3) AS queue,
             COALESCE(j3.fairness_key, '__null__') AS fkey
      FROM "{schema}".jobs j3
      WHERE j3.status = 'pending'
        AND __ROW_ROUTED_PREDICATE__(j3)
        AND __ROW_ROUTED_QUEUE__(j3) = ANY(p.queues)
      ORDER BY j3.actor, __ROW_ROUTED_QUEUE__(j3),
               COALESCE(j3.fairness_key, '__null__')
      LIMIT 1
    ) s
    WHERE cardinality(p.queues) > 0
  )
  UNION ALL
  SELECT nxt.actor, nxt.queue, nxt.fkey
  FROM rr_keys cur
  CROSS JOIN params p
  CROSS JOIN LATERAL (
    SELECT j4.actor, __ROW_ROUTED_QUEUE__(j4) AS queue,
           COALESCE(j4.fairness_key, '__null__') AS fkey
    FROM "{schema}".jobs j4
    WHERE j4.status = 'pending'
      AND __ROW_ROUTED_PREDICATE__(j4)
      AND __ROW_ROUTED_QUEUE__(j4) = ANY(p.queues)
      AND (j4.actor, __ROW_ROUTED_QUEUE__(j4), COALESCE(j4.fairness_key, '__null__'))
          > (cur.actor, cur.queue, cur.fkey)
    ORDER BY j4.actor, __ROW_ROUTED_QUEUE__(j4),
             COALESCE(j4.fairness_key, '__null__')
    LIMIT 1
  ) nxt
),
""")

# Strict-FIFO row-routed (effective queue, actor) enumeration: the same
# recursive loose index scan geometry as rr_keys, at (effective queue,
# actor) grain instead of (actor, queue, cohort) grain, riding
# jobs_row_routed_queue_actor_dispatch_idx. The queue-leading key order is what
# makes the walk fleet-clean here: queue = any($1) is a ScalarArrayOp
# on the index's leading column, so Postgres drives one index range per
# round queue, and each step's (queue, actor) > (cur.queue, cur.actor)
# row-compare is an Index Cond within those ranges, one bounded seek
# per distinct (queue, actor) pair on the round's queues, with zero
# entries visited for queues the round does not poll. (The
# actor-leading indexes cannot do this: with actor first, the queue
# predicate degrades to a per-entry filter and the walk reads every
# fleet actor's index entries between matches.)
#
# The index is partial on the row-routed predicate, exactly this walk's
# population (the set per_actor_capacity drives from), so a queue holding
# only unpinned re-pended rows costs the walk nothing; those actors enter
# the round through repend_capacity instead.
#
# The queue predicate rides the pause-filtered ``params.queues``, not $1:
# paused queues are dropped from the ScalarArrayOp's index ranges before the
# walk starts, so a stale-cache mixed round never takes an enumeration step
# per paused (queue, actor) cohort (see _QUEUE_PAUSED_GATE_SQL).
_PA_KEYS_CTE = _expand_routing_tokens("""\
pa_keys AS (
  (
    SELECT s.queue, s.actor
    FROM params p
    CROSS JOIN LATERAL (
      SELECT __ROW_ROUTED_QUEUE__(j3) AS queue, j3.actor
      FROM "{schema}".jobs j3
      WHERE j3.status = 'pending'
        AND __ROW_ROUTED_PREDICATE__(j3)
        AND __ROW_ROUTED_QUEUE__(j3) = ANY(p.queues)
      ORDER BY __ROW_ROUTED_QUEUE__(j3), j3.actor
      LIMIT 1
    ) s
    WHERE cardinality(p.queues) > 0
  )
  UNION ALL
  SELECT nxt.queue, nxt.actor
  FROM pa_keys cur
  CROSS JOIN params p
  CROSS JOIN LATERAL (
    SELECT __ROW_ROUTED_QUEUE__(j4) AS queue, j4.actor
    FROM "{schema}".jobs j4
    WHERE j4.status = 'pending'
      AND __ROW_ROUTED_PREDICATE__(j4)
      AND __ROW_ROUTED_QUEUE__(j4) = ANY(p.queues)
      AND (__ROW_ROUTED_QUEUE__(j4), j4.actor) > (cur.queue, cur.actor)
    ORDER BY __ROW_ROUTED_QUEUE__(j4), j4.actor
    LIMIT 1
  ) nxt
),
""")

# Two-clock split (same doctrine as taskq.backend._sweeps): the
# row-selection bounds in the candidates laterals use statement_timestamp()
# (stable) so the planner can serve them as index-level conditions on
# jobs_row_routed_actor_dispatch_idx /
# jobs_row_routed_round_robin_probe_idx. A volatile
# clock_timestamp() bound is only ever a post-scan Filter, and a Filter
# walks every not-yet-due pending row at the head of the index order
# before it can collect LIMIT due rows: measured on a 20k-row
# not-yet-due pending backlog (PG 18, EXPLAIN ANALYZE BUFFERS) the
# volatile bound removed 20,000 rows by filter over 20,172 buffers
# (~5.1 ms) where the stable bound terminates at the range boundary
# (10 buffers, ~0.04 ms). statement_timestamp() is the statement-start
# wall clock, for a LIMIT-ed, sub-second snap it is semantically
# clock_timestamp() evaluated once. The written values in the UPDATE
# (started_at / last_heartbeat_at / lock_expires_at) stay
# clock_timestamp(): they must stay co-monotonic with the rows this
# statement writes.
_STRICT_FIFO_CANDIDATES_LATERAL = _expand_routing_tokens(
    """\
    SELECT w.id, w.actor, w.identity_key, w.fairness_key,
           w.priority, w.scheduled_at
    FROM (
      SELECT p.id, p.actor, p.identity_key, p.fairness_key,
             p.priority, p.scheduled_at,
             ROW_NUMBER() OVER (
               ORDER BY p.priority DESC, p.scheduled_at, p.id
             ) AS probe_rank
      FROM (
        (SELECT j2.id, j2.actor, j2.identity_key, j2.fairness_key,
                j2.priority, j2.scheduled_at
         FROM "{schema}".jobs j2
         WHERE j2.actor = pac.actor
           AND __ROW_ROUTED_QUEUE__(j2) = sq.queue_name
           -- Row-routed population only: override rows plus
           -- producer-placed rows. An unpinned re-pended row is the
           -- assignment-routed arm's candidate, never this arm's.
           AND __ROW_ROUTED_PREDICATE__(j2)
           AND j2.status = 'pending'
           AND j2.deps_pending = 0
__WF_FENCE__
           AND j2.scheduled_at <= statement_timestamp()
           AND (j2.schedule_to_close IS NULL OR j2.schedule_to_close > statement_timestamp())__CLAIM_CURSOR_BOUND_J2__
         ORDER BY j2.priority DESC, j2.scheduled_at, j2.id
         -- The scan bound is a pure parameter expression, NEVER
         -- pac.residual * $5: a LIMIT the planner cannot fold to a
         -- constant is estimated as a fixed fraction of the scanned
         -- index range, which keeps the plan's ESTIMATED cost
         -- depth-proportional even though execution stops at the bound
         --, and past jit_above_cost that estimate makes Postgres
         -- JIT-compile the plan on every dispatch round. $2 * $5 folds
         -- to its value in custom plans (the same doctrine as top_ids),
         -- so the estimate tracks the bound that actually limits
         -- execution. The window below CANNOT replace this LIMIT: a
         -- window function is logically evaluated before LIMIT, so a
         -- window on the un-bounded probe would read the whole index
         -- range per (actor, queue), the depth-proportional read the
         -- round-robin variant's own history documents.
         LIMIT $2::int * $5::int)__CLAIM_CURSOR_EXEMPT_UNION_J2__
        -- The cursor render appends one disjoint UNION ALL arm here: the
        -- same per-(actor, queue) probe over the cursor-exempt override
        -- predicate (jobs_cursor_exempt_override_dispatch_idx), bounded
        -- to j2.id < $6 so it can never overlap this arm's j2.id >= $6
        -- row-routed probe. Pinned re-pends and retargeted rows re-enter
        -- pending with ids below the target queue's live cursor; without
        -- the arm the cursor bound would strand them for a whole reset
        -- window. The plain renders resolve the hole to nothing.
      ) p
    ) w
    -- The exact per-(actor, queue) admission window, cut AFTER the
    -- folded scan bound: probe_rank is the row's position in the same
    -- (priority DESC, scheduled_at, id) order the probe reads, so the
    -- top pac.residual * $5 by probe_rank is row-for-row the set the
    -- shipped single-LIMIT probe read whenever residual <= limit_n
    -- (for an uncapped actor residual IS limit_n, so the two bounds
    -- coincide exactly; for a capped actor deeper than limit_n the
    -- round's own limit binds first and the tail drains on later
    -- rounds, the depth contract's standing rule). Cutting here,
    -- BEFORE identity_dedup, matters: the shipped bound counted
    -- identity-duplicate rows against the window, so a post-dedup cut
    -- would silently widen it.
    --
    -- The queue-cap headroom rides the LIMIT, per (actor, queue): a
    -- scalar probe of queue_cap_headroom (at most one row per pair, so
    -- the subquery is exact), NULL, ignored by LEAST, when the actor
    -- holds nothing in this queue's cap bucket, so an uncapped pair
    -- pays the bound not at all. A full queue-cap bucket admits ZERO
    -- rows of its holder actors on THIS queue while their claims on
    -- every other queue flow untouched. The bound stays an
    -- unfoldable expression like the residual it extends: only the
    -- SCAN bound above must fold.
    ORDER BY w.probe_rank
    LIMIT LEAST(
            pac.residual,
            (SELECT qc.headroom FROM queue_cap_headroom qc
              WHERE qc.actor = pac.actor AND qc.queue = sq.queue_name)
          ) * $5::int""".replace("__WF_FENCE__", _wf_dispatch_fence("j2"))
)

# The plain render's candidates lateral: the holes resolved exactly as
# DISPATCH_STRICT_FIFO_SQL resolves them (empty), by the same replace the
# render runs - never a restated resolution. The EXPLAIN pins that probe
# the standalone fragment against a live planner
# (tests/test_migration_lock_scope_dead_index.py,
# tests/test_sweepaudit_dispatch_bound.py) must measure the text
# production dispatches: sending the raw hole to Postgres is a
# PostgresSyntaxError, the exact defect class the parse-smoke guard
# exists for (the guard's own registration of this constant keeps the
# resolution honest - if the plain render and this fragment drift apart,
# that registration reds). The cursor render resolves the same holes with
# the bound and the exempt union arm instead.
_STRICT_FIFO_CANDIDATES_LATERAL_PLAIN: str = _STRICT_FIFO_CANDIDATES_LATERAL.replace(
    "__CLAIM_CURSOR_BOUND_J2__", ""
).replace("__CLAIM_CURSOR_EXEMPT_UNION_J2__", "")

#: The cursor render's second, disjoint candidates arm: the same
#: per-(actor, queue) bounded probe over the cursor-exempt override
#: population (``jobs_cursor_exempt_override_dispatch_idx``, whose
#: predicate ``__CURSOR_EXEMPT_OVERRIDE__`` spells verbatim). The bare
#: ``j2.queue_override = sq.queue_name`` equality (not the COALESCE
#: routing label) lets the planner bind BOTH leading index columns
#: directly, and the ``j2.id < $6`` bound keeps the arm disjoint from
#: the row-routed probe's ``j2.id >= $6`` so a row can never enter the
#: union twice. Same ORDER BY and the same folded scan bound, so the
#: union holds the global top rows for the window above it.
_CURSOR_EXEMPT_UNION_J2: Final[str] = (
    """
        UNION ALL
        (SELECT j2.id, j2.actor, j2.identity_key, j2.fairness_key,
                j2.priority, j2.scheduled_at
         FROM "{schema}".jobs j2
         WHERE j2.actor = pac.actor
           AND j2.queue_override = sq.queue_name
           -- Cursor-exempt overrides only: pinned re-pends and
           -- retargeted rows, never the fresh explicit-queue producer
           -- shape the row-routed arm above already serves above the
           -- cursor.
           AND __CURSOR_EXEMPT_OVERRIDE__(j2)
           AND j2.deps_pending = 0
__WF_FENCE__
           AND j2.scheduled_at <= statement_timestamp()
           AND (j2.schedule_to_close IS NULL OR j2.schedule_to_close > statement_timestamp())
           AND j2.id < $6::uuid
         ORDER BY j2.priority DESC, j2.scheduled_at, j2.id
         LIMIT $2::int * $5::int)"""
).replace("__WF_FENCE__", _wf_dispatch_fence("j2"))

#: The cursor render's second, disjoint has_pending arm: one row over the
#: cursor-exempt override index answers the same admission-capacity
#: question for an actor whose only due work sits below the cursor.
#: Existence only, so no ORDER BY; the partial index's small population
#: is the bound. No dispatch fence, matching the arm above it (an
#: admission-capacity question, not a claim).
_CURSOR_EXEMPT_UNION_J: Final[str] = """
        UNION ALL
        (SELECT 1
           FROM "{schema}".jobs j
           WHERE j.actor = pa.actor
             AND j.queue_override = pq.queue_name
             AND __CURSOR_EXEMPT_OVERRIDE__(j)
             AND j.deps_pending = 0
             AND j.id < $6::uuid
           LIMIT 1)"""

_ROUND_ROBIN_CANDIDATES_LATERAL = _expand_routing_tokens(
    """\
    SELECT w.id, w.actor, w.identity_key, w.fairness_key,
           w.fairness_rank, w.priority, w.scheduled_at
    FROM (
      -- Per-cohort bounded probes; the fairness window runs one level
      -- up, over their bounded union. The shipped shape computed
      -- ROW_NUMBER over EVERY due row of the pair and then filtered
      -- fairness_rank <= residual * oversample -- a window cannot
      -- short-circuit, so the WindowAgg (and the scan feeding it) paid
      -- full backlog depth per round even though only the top
      -- residual * oversample rows per cohort could ever survive.
      -- Probing each cohort with ORDER BY + LIMIT yields the SAME
      -- surviving rows with the SAME ranks (rank i within a cohort is
      -- the i-th row of that cohort's priority order), so selection is
      -- bit-identical to the shipped shape while the window's input is
      -- at most cohorts * limit_n * oversample rows for the pair.
      --
      -- The probes ride jobs_row_routed_round_robin_probe_idx
      -- (actor, COALESCE(queue_override, queue),
      --  COALESCE(fairness_key, '__null__'),
      --  priority DESC, scheduled_at, id) WHERE status = 'pending'
      --  AND (queue_override IS NOT NULL OR NOT assignment_routed):
      -- the three-column equality prefix is an Index Cond, the
      -- cohort-then-priority order is the index's own, and the STABLE
      -- due bounds are index-level conditions, so each probe is an
      -- ordered scan that stops at its LIMIT. The COALESCE equality is
      -- what folds the NULL cohort into one probe: a bare
      -- `fairness_key IS NULL` qual does not combine with the keyed
      -- cohorts' equality probe, and `IS NOT DISTINCT FROM` is never
      -- an Index Cond on this index (measured: a seq scan).
      --
      -- The single-key ScalarArrayOp and leading cohort ORDER BY keep
      -- plain equality from merging the cohort expression and k.fkey into
      -- one EquivalenceClass and dropping the cohort pathkey. Without
      -- that pathkey, the cohort-less priority index serves the order and
      -- filters every other cohort. k.fkey is COALESCE-normalized and
      -- non-NULL, so row selection and expression-statistics selectivity
      -- are unchanged; the module docstring carries the skewed-plan detail.
      --
      -- Two bounds per probe, in different units on purpose. The SCAN
      -- bound ($2 * $5) is a pure parameter expression: a LIMIT the
      -- planner cannot fold to a constant is estimated as a fixed
      -- fraction of the scanned index range, keeping the plan's
      -- ESTIMATED cost depth-proportional past jit_above_cost, which
      -- makes Postgres JIT-compile the plan on every dispatch round
      -- even though execution stops at the bound. The ADMISSION bound
      -- (cohort_rank <= residual * oversample, applied as the outer
      -- LIMIT after the cohort_rank window, windows are logically
      -- evaluated before LIMIT, so the cut cannot share the probe's
      -- own query level) is the shipped per-cohort window exactly:
      -- residual <= limit_n makes the two coincide, and a capped actor
      -- with residual above limit_n is bound by the round's own limit
      -- first, its tail draining on later rounds per the depth
      -- contract. The queue-cap headroom rides this admission LIMIT
      -- per (actor, queue): the same scalar queue_cap_headroom probe
      -- the strict-FIFO arm's comment above documents (NULL ignored by
      -- LEAST when the actor holds nothing in this queue's cap), so a
      -- full queue-cap bucket admits zero rows of its holder actors on
      -- THIS queue and touches their claims on no other queue.
      --
      -- The probe's LIMIT comes first, so every sort in this arm runs
      -- over probe output, never over the backlog: the probe returns
      -- rows in (cohort, priority DESC, scheduled_at, id) order while
      -- cohort_rank numbers rows in priority order, and the fairness
      -- window partitions and orders what the cohort cut admitted, so
      -- each sort sees at most cohorts * limit_n * oversample rows for
      -- the pair.
      SELECT c.id, c.actor, c.identity_key, c.fairness_key,
             c.priority, c.scheduled_at,
             ROW_NUMBER() OVER (
               PARTITION BY COALESCE(c.fairness_key, '__null__')
               ORDER BY c.priority DESC, c.scheduled_at, c.id
             ) AS fairness_rank
        FROM rr_keys k
        __PARTITION_HEADROOM_JOIN__
        CROSS JOIN LATERAL (
          SELECT ck.id, ck.actor, ck.identity_key, ck.fairness_key,
                 ck.priority, ck.scheduled_at
          FROM (
            SELECT p.id, p.actor, p.identity_key, p.fairness_key,
                   p.priority, p.scheduled_at,
                   ROW_NUMBER() OVER (
                     ORDER BY p.priority DESC, p.scheduled_at, p.id
                   ) AS cohort_rank
            FROM (
              SELECT j2.id, j2.actor, j2.identity_key, j2.fairness_key,
                     j2.priority, j2.scheduled_at
              FROM "{schema}".jobs j2
              WHERE j2.actor = pac.actor
                AND __ROW_ROUTED_QUEUE__(j2) = sq.queue_name
                -- Row-routed population only: override rows plus
                -- producer-placed rows. An unpinned re-pended row is
                -- the assignment-routed arm's candidate, never this
                -- arm's.
                AND __ROW_ROUTED_PREDICATE__(j2)
                AND j2.status = 'pending'
                AND j2.deps_pending = 0
__WF_FENCE__
                AND COALESCE(j2.fairness_key, '__null__') = ANY (ARRAY[k.fkey])
                AND j2.scheduled_at <= statement_timestamp()
                AND (j2.schedule_to_close IS NULL OR j2.schedule_to_close > statement_timestamp())
              ORDER BY COALESCE(j2.fairness_key, '__null__'),
                       j2.priority DESC, j2.scheduled_at, j2.id
              LIMIT $2::int * $5::int
            ) p
          ) ck
          ORDER BY ck.cohort_rank
          LIMIT LEAST(
                  pac.residual,
                  (SELECT qc.headroom FROM queue_cap_headroom qc
                    WHERE qc.actor = pac.actor AND qc.queue = sq.queue_name),
                  ph.headroom
                ) * $5::int
        ) c
      -- The pair restriction sits OUTSIDE the probe: rr_keys is the
      -- global cohort enumeration (the recursive term cannot be
      -- correlated), and this filter narrows it to the lateral's own
      -- (actor, queue) pair over the materialized recursion output --
      -- in-memory filter work bounded by the cohort count, never a
      -- re-walk of any cohort's rows.
      --
      -- The partition headroom rides the same admission LIMIT, per
      -- (queue, fairness key) cohort: a saturated tenant's partition
      -- admits nothing this round while its neighbours on the queue
      -- keep flowing, and a partition holding no slot row is absent
      -- (NULL headroom, ignored by LEAST), so a never-held tenant takes
      -- its first claim.  The bound stays an unfoldable expression like
      -- the residual it extends: only the SCAN bound above must fold.
      WHERE k.actor = pac.actor
        AND k.queue = sq.queue_name
    ) w""".replace("__WF_FENCE__", _wf_dispatch_fence("j2")).replace(
        "__PARTITION_HEADROOM_JOIN__", _partition_headroom_join("sq.queue_name", "k.fkey")
    )
)

# The assignment-routed candidates arm, strict-FIFO variant: unpinned
# re-pended rows (assignment_routed AND queue_override IS NULL, any queue
# label) of actors whose current assignment is subscribed this round,
# admitted per fairness cohort with the same residual * oversample bound
# as the row-routed arm's probes and carrying no fairness rank (this
# variant ranks by priority alone downstream). The per-cohort probes ride
# jobs_assignment_routed_unpinned_probe_idx: actor equality plus the
# COALESCE-normalized cohort equality is a two-column Index Cond prefix,
# the index's own (priority DESC, scheduled_at, id) order serves the
# probe's ORDER BY without a sort, and the LIMIT stops the scan -- the
# same depth contract the row-routed arm keeps on
# jobs_row_routed_actor_dispatch_idx.
# Ranks are not computed here (the strict variant orders by priority
# downstream), but the admission stays per-cohort rather than one
# queue-agnostic probe because the only index over this population is
# cohort-keyed: a single ORDER BY priority probe over it would need a
# sort over every due re-pended row of the actor -- depth-proportional
# work the depth contract forbids.
#
# The two-bound split is the row-routed arm's doctrine: the scan bound
# ($2 * $5) is a foldable parameter expression so the plan's estimated
# cost stops tracking the backlog depth (an unfoldable LIMIT is
# estimated as a fixed fraction of the scanned range, which is what
# pushed this statement past jit_above_cost at depth), and the outer
# cohort_rank cut re-imposes the exact per-cohort admission window
# (residual * oversample) over the bounded probe output, the window
# cannot share the probe's own level because a window is logically
# evaluated before LIMIT.
_REPENDED_STRICT_FIFO_LATERAL = _expand_routing_tokens(
    """\
    SELECT p.id, p.actor, p.identity_key, p.fairness_key,
           NULL::bigint AS fairness_rank,
           p.priority, p.scheduled_at, rc.residual, rc.actor_claimed_at,
           rc.max_concurrent
    FROM repend_capacity rc
    CROSS JOIN rr_tail_keys tk
    CROSS JOIN LATERAL (
      SELECT ck.id, ck.actor, ck.identity_key, ck.fairness_key,
             ck.priority, ck.scheduled_at
      FROM (
        SELECT pr.id, pr.actor, pr.identity_key, pr.fairness_key,
               pr.priority, pr.scheduled_at,
               ROW_NUMBER() OVER (
                 ORDER BY pr.priority DESC, pr.scheduled_at, pr.id
               ) AS cohort_rank
        FROM (
          SELECT j2.id, j2.actor, j2.identity_key, j2.fairness_key,
                 j2.priority, j2.scheduled_at
          FROM "{schema}".jobs j2
          WHERE j2.actor = rc.actor
            AND __ASSIGNMENT_ROUTED_UNPINNED__(j2)
            AND j2.status = 'pending'
            AND j2.deps_pending = 0
__WF_FENCE__
            AND COALESCE(j2.fairness_key, '__null__') = tk.fkey
            AND j2.scheduled_at <= statement_timestamp()
            AND (j2.schedule_to_close IS NULL OR j2.schedule_to_close > statement_timestamp())
          ORDER BY j2.priority DESC, j2.scheduled_at, j2.id
          LIMIT $2::int * $5::int
        ) pr
      ) ck
      ORDER BY ck.cohort_rank
      LIMIT rc.residual * $5::int
    ) p
    WHERE tk.actor = rc.actor
      AND rc.residual > 0""".replace("__WF_FENCE__", _wf_dispatch_fence("j2"))
)

# The assignment-routed candidates arm, round-robin variant: the same
# per-cohort bounded probes, with the fairness window running over the
# bounded probe union exactly as the row-routed arm's does -- one
# partition per cohort, ranks computed within the cohort, so an
# unpinned re-pended row gets its cohort turn beside row-routed rows
# instead of sorting behind them. A cohort carrying both populations
# produces two rank series (the row-routed arm ranks its own probe's rows, this
# arm ranks its own); ties interleave by priority in the downstream
# eligible order, and every cohort's rows from both populations are
# admitted each round, so neither series can starve the other. The
# two-bound split (foldable $2 * $5 scan bound, then the exact
# residual * oversample cohort cut over the cohort_rank window) is the
# row-routed arm's doctrine, see its comment for why the scan bound
# must fold.
_REPENDED_ROUND_ROBIN_LATERAL = _expand_routing_tokens(
    """\
    SELECT w.id, w.actor, w.identity_key, w.fairness_key,
           w.fairness_rank, w.priority, w.scheduled_at, rc.residual, rc.actor_claimed_at,
           rc.max_concurrent
    FROM repend_capacity rc
    CROSS JOIN LATERAL (
      SELECT c.id, c.actor, c.identity_key, c.fairness_key,
             c.priority, c.scheduled_at,
             ROW_NUMBER() OVER (
               PARTITION BY COALESCE(c.fairness_key, '__null__')
               ORDER BY c.priority DESC, c.scheduled_at, c.id
             ) AS fairness_rank
      FROM rr_tail_keys tk
      __PARTITION_HEADROOM_JOIN__
      CROSS JOIN LATERAL (
        SELECT ck.id, ck.actor, ck.identity_key, ck.fairness_key,
               ck.priority, ck.scheduled_at
        FROM (
          SELECT pr.id, pr.actor, pr.identity_key, pr.fairness_key,
                 pr.priority, pr.scheduled_at,
                 ROW_NUMBER() OVER (
                   ORDER BY pr.priority DESC, pr.scheduled_at, pr.id
                 ) AS cohort_rank
          FROM (
            SELECT j2.id, j2.actor, j2.identity_key, j2.fairness_key,
                   j2.priority, j2.scheduled_at
            FROM "{schema}".jobs j2
            WHERE j2.actor = rc.actor
              AND __ASSIGNMENT_ROUTED_UNPINNED__(j2)
              AND j2.status = 'pending'
              AND j2.deps_pending = 0
__WF_FENCE__
              AND COALESCE(j2.fairness_key, '__null__') = tk.fkey
              AND j2.scheduled_at <= statement_timestamp()
              AND (j2.schedule_to_close IS NULL OR j2.schedule_to_close > statement_timestamp())
            ORDER BY j2.priority DESC, j2.scheduled_at, j2.id
            LIMIT $2::int * $5::int
          ) pr
        ) ck
        ORDER BY ck.cohort_rank
        LIMIT LEAST(
                rc.residual,
                ph.headroom
              ) * $5::int
      ) c
      -- The actor restriction sits OUTSIDE the probe, same doctrine as
      -- the row-routed arm: rr_tail_keys is the global cohort
      -- enumeration (the recursive term cannot be correlated), and
      -- this filter narrows it over the materialized recursion output.
      WHERE tk.actor = rc.actor
    ) w
    WHERE rc.residual > 0""".replace("__WF_FENCE__", _wf_dispatch_fence("j2")).replace(
        "__PARTITION_HEADROOM_JOIN__",
        _partition_headroom_join("rc.routing_queue", "tk.fkey"),
    )
)


def _render_dispatch_sql(
    template: str,
    *,
    fairness_rank_column: str,
    keys_cte: str,
    keys_source: str,
    candidates_lateral: str,
    repended_lateral: str,
    ranked_order_by: str,
    eligible_candidates_order_by: str,
    partition_headroom_cte: str = "",
    repend_routing_queue: str = "",
    cursor_bound_j2: str = "",
    cursor_bound_j: str = "",
    cursor_exempt_union_j2: str = "",
    cursor_exempt_union_j: str = "",
) -> str:
    """Substitute the per-variant fragments into the shared dispatch template.

    ``{schema}`` placeholders are preserved so the returned constant can be
    rendered with ``.format(schema=...)`` at the call site.  ``keys_cte`` is
    the variant's row-routed keys enumeration (``pa_keys`` for
    strict-FIFO, ``rr_keys`` for round-robin, the round-robin candidates
    lateral joins that enumeration by name) and ``keys_source`` the CTE name
    ``pa_actors`` reads its DISTINCT actor set from.  ``rr_tail_keys`` (the
    re-pended cohort enumeration) is shared verbatim by both variants in the
    template itself; only the two candidates arms differ per variant,
    through ``candidates_lateral`` (row-routed) and ``repended_lateral``
    (assignment-routed).

    ``cursor_bound`` is the claim cursor's id lower bound fragments: "" for
    the plain renders (byte-identical to the pre-cursor statements, so
    the shipped plan shapes carry zero risk from the cursor's existence)
    and the ``and <j2|j>.id >= $6::uuid`` pair for the strict-FIFO cursor
    render (see DISPATCH_STRICT_FIFO_CURSOR_SQL). The substitutions run
    last so the tokens the fragments carry (the strict candidates
    lateral's innermost probe, the shared template's has_pending probe)
    resolve in the ASSEMBLED statement, wherever the fragment sat.

    The queue-cap and queue-partition namespace tokens
    (``__QUEUE_CAP_PREFIX__``, ``__QUEUE_PARTITION_PREFIX__``, and their
    derived lengths) are substituted from
    :data:`taskq.constants.QUEUE_CONCURRENCY_PREFIX` and
    :data:`taskq.constants.QUEUE_PARTITION_CONCURRENCY_PREFIX`
    so the headroom folds' bucket-name discriminators and the registry's
    name builders can never drift apart, the same
    single-source-of-truth rule the acquire predicate shares with the
    reservation statements. Both prefixes are fixed ASCII constants in
    :mod:`taskq.constants` containing no single quotes or braces, so the
    literal substitutions are SQL-safe and ``str.format``-safe.

    ``partition_headroom_cte`` and ``repend_routing_queue`` carry the
    round-robin render's per-partition damper: the CTE and the
    ``repend_capacity`` projection the assignment-routed arm folds against.
    Both default to empty, which is what keeps the strict-FIFO statements
    byte-identical to their pre-partition text and free of partition-slot
    work.
    """
    return _expand_routing_tokens(
        _substitute_queue_paused_gate(
            strip_sql_comments(
                template.replace("__FAIRNESS_RANK_COLUMN__", fairness_rank_column)
                # The round's claimable queues: one definition, both fan-outs (the
                # per-actor capacity probe and the row-routed candidates arm).
                .replace("__ROUND_QUEUES__", _ROUND_QUEUES_SQL)
                .replace("__KEYS_CTE__", keys_cte)
                .replace("__KEYS_SOURCE__", keys_source)
                .replace("__CANDIDATES_LATERAL__", candidates_lateral)
                .replace("__REPENDED_LATERAL__", repended_lateral)
                .replace("__RANKED_ORDER_BY__", ranked_order_by)
                .replace("__ELIGIBLE_CANDIDATES_ORDER_BY__", eligible_candidates_order_by)
                .replace("__QUEUE_CAP_PREFIX__", QUEUE_CONCURRENCY_PREFIX)
                .replace("__QUEUE_CAP_PREFIX_LEN__", str(len(QUEUE_CONCURRENCY_PREFIX)))
                .replace("__QUEUE_CAP_QUEUE_START__", str(len(QUEUE_CONCURRENCY_PREFIX) + 1))
                .replace("__PARTITION_HEADROOM_CTE__", partition_headroom_cte)
                .replace("__QUEUE_PARTITION_PREFIX__", QUEUE_PARTITION_CONCURRENCY_PREFIX)
                .replace(
                    "__QUEUE_PARTITION_PREFIX_LEN__", str(len(QUEUE_PARTITION_CONCURRENCY_PREFIX))
                )
                .replace("__REPEND_ROUTING_QUEUE__", repend_routing_queue)
                # The dispatch fence: the laterals arrive
                # pre-fenced (baked at their definitions - the index pins execute
                # the fragments raw); the template's own sites are the lock steps
                # (alias j2) and the terminal race guard (alias j).
                .replace("__WF_FENCE_J2__", _wf_dispatch_fence("j2"))
                .replace("__WF_FENCE_J__", _wf_dispatch_fence("j"))
                # The execution fence's data leg (the capability CTE): one named
                # constant composed after params (see the constant's note).
                .replace("__WF_EXEC_CAPABLE_CTE__", _WF_EXEC_CAPABLE_CTE)
                .replace("__CLAIM_CURSOR_BOUND_J2__", cursor_bound_j2)
                .replace("__CLAIM_CURSOR_BOUND_J__", cursor_bound_j)
                .replace("__CLAIM_CURSOR_EXEMPT_UNION_J2__", cursor_exempt_union_j2)
                .replace("__CLAIM_CURSOR_EXEMPT_UNION_J__", cursor_exempt_union_j)
                .replace("__CLAIMED_ROUTING_QUEUE__", _CLAIMED_ROUTING_QUEUE_SQL)
            )
        )
    )


DISPATCH_STRICT_FIFO_SQL: str = _render_dispatch_sql(
    _DISPATCH_SQL_TEMPLATE,
    fairness_rank_column="NULL::bigint AS fairness_rank",
    keys_cte=_PA_KEYS_CTE,
    keys_source="pa_keys",
    candidates_lateral=_STRICT_FIFO_CANDIDATES_LATERAL,
    repended_lateral=_REPENDED_STRICT_FIFO_LATERAL,
    ranked_order_by="id.priority DESC, id.scheduled_at, id.id",
    eligible_candidates_order_by="l.priority DESC, l.scheduled_at",
)

# The strict-FIFO claim with the claim cursor's id lower bound (the
# worker-side half of the mvcc-horizon hygiene pair). Identical to
# DISPATCH_STRICT_FIFO_SQL except the cursor's four resolutions: the
# row-routed candidates lateral's innermost probe and the has_pending
# admission probe both gain `AND j2.id >= $6::uuid` / `AND j.id >=
# $6::uuid`, where $6 is the worker's per-queue high-water mark of
# successfully-claimed ids (the oldest live cursor among the round's
# queues - one scalar, because the seek only materializes from a
# plan-constant bound; measured: a per-lateral COALESCE(var) bound stays
# an Index Cond but loses the Index Searches positioning and lands at
# naive cost), and each of those probes also gains its disjoint
# `id < $6` cursor-exempt override arm (pinned re-pends and retargeted
# rows, riding jobs_cursor_exempt_override_dispatch_idx - see
# _CURSOR_EXEMPT_UNION_J2 / _CURSOR_EXEMPT_UNION_J). Unpinned re-pended
# rows and round-robin queues are deliberately exempt: re-pended ids
# predate the cursor (bounding them would burst every snooze/retry path
# into per-window batches) and rr cohort fairness is id-order-blind by
# design. The stranding the bound can cause is bounded by the jitter
# reset (backend/_claim_cursor.py) and pinned end-to-end in
# tests/test_dispatch_claim_cursor_pg.py.
DISPATCH_STRICT_FIFO_CURSOR_SQL: str = _render_dispatch_sql(
    _DISPATCH_SQL_TEMPLATE,
    fairness_rank_column="NULL::bigint AS fairness_rank",
    keys_cte=_PA_KEYS_CTE,
    keys_source="pa_keys",
    candidates_lateral=_STRICT_FIFO_CANDIDATES_LATERAL,
    repended_lateral=_REPENDED_STRICT_FIFO_LATERAL,
    ranked_order_by="id.priority DESC, id.scheduled_at, id.id",
    eligible_candidates_order_by="l.priority DESC, l.scheduled_at",
    cursor_bound_j2="\n          AND j2.id >= $6::uuid",
    cursor_bound_j="\n          AND j.id >= $6::uuid",
    cursor_exempt_union_j2=_CURSOR_EXEMPT_UNION_J2,
    cursor_exempt_union_j=_CURSOR_EXEMPT_UNION_J,
)

DISPATCH_ROUND_ROBIN_SQL: str = _render_dispatch_sql(
    _DISPATCH_SQL_TEMPLATE,
    fairness_rank_column="j.fairness_rank",
    keys_cte=_RR_KEYS_CTE,
    keys_source="rr_keys",
    candidates_lateral=_ROUND_ROBIN_CANDIDATES_LATERAL,
    repended_lateral=_REPENDED_ROUND_ROBIN_LATERAL,
    ranked_order_by="id.fairness_rank, id.priority DESC, id.scheduled_at, id.id",
    eligible_candidates_order_by="l.fairness_rank, l.priority DESC, l.scheduled_at",
    partition_headroom_cte=_PARTITION_HEADROOM_CTE,
    repend_routing_queue="    base.routing_queue,\n",
)


# Empty-round arbiter for the window-expansion loop in
# taskq.backend._dispatch: does any pending, dispatch-routable row
# remain on the round's queues? The claim statement's candidate window
# is deliberately bounded (residual * oversample per cohort probe) and
# its skip locked slide ranges only within that materialized window, so
# a round whose whole window is row-locked by peers returns empty while
# deeper rows sit unlocked. Re-running the claim with a widened window
# is only worth its round trips when rows actually remain, and this
# probe is what tells the two empty-round causes apart: an idle queue
# (false, the round stays one statement) versus a locked-out window
# (true, expand and re-claim).
#
# The probe mirrors the candidacy routing contract exactly (the same
# two populations the candidates CTE's two arms serve: never-claimed
# rows matched by their own queue label against the round's
# subscription, re-pended rows matched by their actor's current
# assignment) and it shares per_actor_capacity's "has pending" probe
# semantics: existence of pending rows, nothing more. It deliberately
# does not re-derive admission, no residual arithmetic, no identity
# anti-join, no due-window predicate. Admission is the claim
# statement's own job; a probe that re-implemented it would be a second
# copy of the candidacy logic, and its per-row subqueries would turn
# depth-proportional exactly on the saturated shapes it ran on. The
# price of the simpler question: when pending rows exist but are all
# currently inadmissible (cap-saturated actor, identity already running)
# the probe answers true and the loop burns its bounded expansions
# before returning empty, bounded wasted work on a transient state,
# never an unbounded scan.
#
# Depth contract: actor_config is read in one pass per empty round
# (bounded by the registered-actor count, and only ever paid by a round
# that already admitted nothing, the claim statement proper does not
# scan the registry at all; see per_actor_capacity) and every inner
# probe is a LIMIT-1 index read that stops at the first matching entry,
# so the probe's work is bounded by registered actors x round queues,
# never by backlog depth, except standing held rows (pending, due when
# untimed), which the fence filters after a heap visit. The
# inner probes carry no ORDER BY: any
# single matching row answers the question, so the cheapest first match
# is the correct one.
DISPATCH_CLAIMABLE_PROBE_SQL: str = _expand_routing_tokens(
    _substitute_queue_paused_gate(
        strip_sql_comments(
            """\
SELECT 1
FROM "{schema}".actor_config ac
WHERE EXISTS (
    SELECT 1
    FROM unnest($1::text[]) AS pq(q)
    CROSS JOIN LATERAL (
        SELECT 1 AS claimable
        WHERE __QUEUE_PAUSED_GATE__(pq.q)
    ) queue_gate
    CROSS JOIN LATERAL (
        SELECT 1
        FROM "{schema}".jobs j
        WHERE j.actor = ac.actor
          AND __ROW_ROUTED_QUEUE__(j) = pq.q
          -- Row-routed population only: override rows and
          -- producer-placed rows, by their effective route.
          AND __ROW_ROUTED_PREDICATE__(j)
          AND j.status = 'pending'
          AND j.deps_pending = 0
__WF_FENCE_J__
        LIMIT 1
    ) hit
)
OR (
    ac.queue = ANY($1::text[])
    AND __QUEUE_PAUSED_GATE__(ac.queue)
    AND EXISTS (
        SELECT 1
        FROM "{schema}".jobs j
        WHERE j.actor = ac.actor
          -- The assignment-routed half: re-pended rows without a
          -- durable override, riding the unpinned partial index.
          AND __ASSIGNMENT_ROUTED_UNPINNED__(j)
          AND j.status = 'pending'
          AND j.deps_pending = 0
__WF_FENCE_J__
        LIMIT 1
    )
)
LIMIT 1
""".replace("__WF_FENCE_J__", _wf_probe_fence("j"))
        )
    )
)


# The claimable probe with the claim cursor's id lower bound: the
# window-expansion loop's arbiter must see the same world the
# cursor-bounded claim just failed to claim from, or a round whose
# candidates all sit below the cursor (the bounded-stranding state) would
# read as a locked-out window, burn its expansion budget re-claiming the
# same bounded set, and inflate the dispatch-failure counters while it
# waits out the jitter reset. The bound rides both arms ($2::uuid, the
# same scalar the cursor-bounded claim statement receives - the oldest
# live cursor among the round's queues); a queue without a cursor never
# reaches this statement (the round runs the plain renders instead).
DISPATCH_CLAIMABLE_PROBE_CURSOR_SQL: str = _expand_routing_tokens(
    _substitute_queue_paused_gate(
        strip_sql_comments(
            """\
SELECT 1
FROM "{schema}".actor_config ac
WHERE EXISTS (
    SELECT 1
    FROM unnest($1::text[]) AS pq(q)
    CROSS JOIN LATERAL (
        SELECT 1 AS claimable
        WHERE __QUEUE_PAUSED_GATE__(pq.q)
    ) queue_gate
    CROSS JOIN LATERAL (
        SELECT 1
        FROM (
            (SELECT 1
              FROM "{schema}".jobs j
              WHERE j.actor = ac.actor
                AND __ROW_ROUTED_QUEUE__(j) = pq.q
                -- Row-routed population only: override rows and
                -- producer-placed rows, by their effective route.
                AND __ROW_ROUTED_PREDICATE__(j)
                AND j.status = 'pending'
                AND j.deps_pending = 0
                AND j.id >= $2::uuid
__WF_FENCE_J__
                LIMIT 1)
            UNION ALL
            (SELECT 1
              FROM "{schema}".jobs j
              WHERE j.actor = ac.actor
                AND j.queue_override = pq.q
                -- The cursor-exempt override arm: pinned re-pends and
                -- retargeted rows below the cursor remain routable work
                -- the expansion arbiter must see (disjoint from the
                -- bounded arm by the id range).
                AND __CURSOR_EXEMPT_OVERRIDE__(j)
                AND j.deps_pending = 0
                AND j.id < $2::uuid
__WF_FENCE_J__
                LIMIT 1)
        ) hit_union
        LIMIT 1
    ) hit
)
OR (
    ac.queue = ANY($1::text[])
    AND __QUEUE_PAUSED_GATE__(ac.queue)
    AND EXISTS (
        SELECT 1
        FROM "{schema}".jobs j
        WHERE j.actor = ac.actor
          -- The assignment-routed half: re-pended rows without a
          -- durable override, riding the unpinned partial index.
          AND __ASSIGNMENT_ROUTED_UNPINNED__(j)
          AND j.status = 'pending'
          AND j.deps_pending = 0
          -- The re-pended arm stays CURSOR-UNBOUND even here, matching
          -- the claim statement's own exemption (re-pended ids predate
          -- the cursor): an unbound arm is the probe's honest answer to
          -- "is anything routable", the exact question the expansion
          -- arbiter asks.
__WF_FENCE_J__
          LIMIT 1
    )
)
LIMIT 1
""".replace("__WF_FENCE_J__", _wf_probe_fence("j"))
        )
    )
)


async def dispatch_batch(
    conn: ConnLike,
    *,
    sql: str,
    queues: Sequence[str],
    limit_n: int,
    worker_id: UUID,
    lock_lease: timedelta,
    oversample: int = 2,
    claim_cursor: "UUID | None" = None,
) -> list[asyncpg.Record]:
    """Execute the rendered dispatch CTE on a live asyncpg connection.

    Returns the raw ``asyncpg.Record`` rows.  Decoding to JobRow happens
    in the caller (PostgresBackend) so this helper stays free of
    backend-shaped types and is unit-testable in isolation.

    *claim_cursor* is the claim cursor's id lower bound for the round;
    it is only legal when *sql* is a cursor render (the statements that
    carry the ``$6::uuid`` bound), and the caller is responsible for the
    pairing - a mismatch fails fast here rather than silently claiming
    unbounded or mis-binding a statement.
    """
    if claim_cursor is not None and "$6" not in sql:
        raise ValueError(
            "claim_cursor bound passed for a non-cursor SQL render: the plain "
            "statements have no $6 parameter to bind"
        )
    queue_list = list(queues)
    queue_attr = queue_list[0] if queue_list else ""
    queues_attr = ",".join(queue_list)

    with safe_start_span(
        "dispatch",
        kind=SpanKind.INTERNAL,
        attributes={
            "taskq.queue": queue_attr,
            "taskq.queues": queues_attr,
            "taskq.batch_size": limit_n,
        },
    ) as span:
        t0 = time.monotonic()
        try:
            if claim_cursor is None:
                rows = await conn.fetch(sql, queue_list, limit_n, worker_id, lock_lease, oversample)
            else:
                rows = await conn.fetch(
                    sql, queue_list, limit_n, worker_id, lock_lease, oversample, claim_cursor
                )
        except Exception as exc:
            # A round that raised is still a round the producer spent: the
            # duration and the failure counter are recorded here because
            # every other dispatch signal is emitted only on the success
            # path, so a pod failing every round would otherwise be
            # indistinguishable, in the metric stream, from one polling an
            # empty queue.
            record_claim_latency(queue_attr, time.monotonic() - t0)
            record_dispatch_duration(queue_attr, time.monotonic() - t0)
            record_dispatch_failure(queue_attr)
            # Why redacted: this text leaves the trust boundary for whatever
            # telemetry backend is configured. str() of an asyncpg
            # PostgresError appends the server's detail line, which quotes the
            # offending row values -- idempotency_key / identity_key /
            # fairness_key are all caller-supplied.
            record_exception_text(span, render_exception(exc))
            raise
        elapsed = time.monotonic() - t0
        returned_count = len(rows)
        span.set_status(StatusCode.OK)
        # An empty round is the common case on a quiet fleet (every NOTIFY
        # wake runs at least one claim round, and the cooldown caps those at
        # ~20 per second per worker): logging it at info writes one full
        # structlog render per idle round to the same loop that runs the
        # producer and consumers, and log aggregation sees
        # N_workers x 20 lines/sec of count=0 noise under load. A round
        # that claimed something is the auditable event and stays at info.
        log_dispatch = logger.info if returned_count else logger.debug
        log_dispatch(
            "dispatch",
            kind="dispatch",
            from_state="pending",
            to_state="running",
            count=returned_count,
            worker_id=str(worker_id),
            queues=queue_list,
            limit_n=limit_n,
        )

    # The claim statement's own latency, success and failure alike: the
    # degradation-ratio gauges (obs/_claim_health.py) are the mvcc-horizon
    # predictor and must describe this statement, not the round's other
    # stages (those ride taskq.dispatch.duration's histogram).
    record_claim_latency(queue_attr, elapsed)
    record_dispatch_duration(queue_attr, elapsed)

    return list(rows)
