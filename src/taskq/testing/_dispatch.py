"""Dispatch operations for InMemoryBackend.

``dispatch_batch`` lives here as a module-level function taking
``self: InMemoryBackend`` as the first parameter.
"""

from collections import defaultdict as _dd
from collections.abc import Sequence
from dataclasses import replace
from datetime import timedelta
from typing import TYPE_CHECKING, Final
from uuid import UUID

from taskq.actor_config import ActorConfig, Unset
from taskq.backend._protocol import JobId, JobRow, QueueMode
from taskq.backend._sql_fragments import (
    claim_cursor_exempt_row,
    cursor_exempt_override_row,
    effective_routing_queue,
)
from taskq.constants import (
    QUEUE_CONCURRENCY_PREFIX,
    SMALLINT_MAX,
    queue_partition_bucket_name,
    queue_partition_queue_of,
)
from taskq.queue_capacity import (
    BudgetedDispatchState,
    BudgetedPassStage,
    QueueCapacityBudgets,
    execute_budgeted_round,
)
from taskq.testing._reads import _read_copy

if TYPE_CHECKING:
    from taskq.testing.in_memory import InMemoryBackend

__all__ = [
    "_dispatch_batch",
    "_dispatch_budgeted",
    "_set_queue_max_concurrent",
    "_set_queue_max_concurrent_per_key",
    "_set_queue_mode",
    "_set_queue_paused",
    "_set_queue_retiring",
]

# Mirrors WorkerSettings.dispatch_oversample's default (settings.py): each
# per-(actor, queue) candidate read is bounded by residual * oversample ,
# the truncation the differential must model, because a dispatchable job
# sorted behind a deep blocked cohort that fills the truncated read would
# dispatch NOTHING on PG if PG stopped at the base window.
_DISPATCH_OVERSAMPLE: Final[int] = 2

# Mirrors _MAX_DISPATCH_WINDOW_EXPANSIONS (backend/_dispatch.py), written
# as a literal rather than imported because backend._dispatch binds the
# asyncpg driver at import time and this module is part of the driver-free
# testing boundary, the same reason settings.py's lock budgets mirror
# backend/_enqueue's constants as literals. PG re-runs an empty round with
# a geometrically widened window while routable rows remain; the twin must
# reach the same rows or the differential sees past-truncation dispatches
# PG no longer makes (and vice versa).
_DISPATCH_MAX_WINDOW_EXPANSIONS: Final[int] = 3


def _headroom_folded_window(residual: int, *headrooms: int | None, oversample: int) -> int:
    """One (actor, queue) cohort's admission window under the headroom folds.

    The bound both candidate arms probe with, PG's ``LEAST(residual,
    queue_cap_headroom, partition_headroom) * oversample``: the label arm's
    per-queue laterals fold both into their admission LIMIT, ``repend_capacity``
    folds the queue cap into the residual, and the re-pended arm's cohort LIMIT
    folds the partition headroom. A ``None`` headroom means the fold has no row
    for this cohort (the actor holds nothing in that queue's cap bucket, or the
    partition holds no slot row), and PG's ``LEAST`` ignores NULL, leaving the
    residual untouched.
    """
    bound = residual
    for headroom in headrooms:
        if headroom is not None:
            bound = min(bound, headroom)
    return bound * oversample


def _stored_max_concurrent(cfg: ActorConfig) -> int | None:
    """The actor's stored concurrency cap as dispatch enforces it.

    ``UNSET`` is the undeclared declaration, which the mirrored
    ``actor_config`` row stores as SQL ``NULL`` (unbounded), so the twin
    resolves it to ``None`` at the read rather than binding a sentinel into
    the residual arithmetic.
    """
    return None if isinstance(cfg.max_concurrent, Unset) else cfg.max_concurrent


async def _dispatch_batch(
    self: "InMemoryBackend",
    worker_id: UUID,
    queues: list[str],
    limit: int,
    lock_lease: timedelta,
) -> list[JobRow]:
    now = self._clock.now()

    # The running count DIVERGES from PG's capped_running: PG subtracts
    # wf's live flow roots (status='running' AND
    # step_key='__flow__') from wf's in-flight count, because a root is a
    # cache the dispatch fence never claims. The twin cannot express that
    # distinction: JobRow carries no step_key, so this loop counts every
    # running row. No test can see the gap today (the twin has no
    # workflow-execution surface), but a future in-memory workflow runner
    # inherits PG's law, not this count.
    running_per_actor: dict[str, int] = {}
    running_identities: set[tuple[str, str]] = set()
    for row in self._jobs.values():
        if row.status == "running":
            running_per_actor[row.actor] = running_per_actor.get(row.actor, 0) + 1
            if row.identity_key is not None:
                running_identities.add((row.actor, row.identity_key))

    # ── reservation_holdings / reservation_headroom mirror ────────────
    # PG's claim folds live reservation-slot occupancy into per-actor
    # admission (backend/_dispatch_sql.py's CTEs of the same names): an
    # actor whose claimed jobs hold live slots in a bucket with no
    # acquirable slot left can run no more of its pending rows, every
    # job of an actor and-composes the same declared reservations, so
    # claiming them would only churn shared consumer slots into denied
    # acquires. The twin derives the same headroom from the same
    # holder-state signal (slot -> holding job -> actor; like the DB,
    # the in-memory store has no actor -> bucket declaration mapping),
    # with the same acquirability predicate the twin acquire uses: free
    # is job_id-None or an expired lease, held is its negation. An actor
    # holding nothing is absent from the map, leaving its residual
    # untouched, the gate never blocks a first claim (PG: least ignores
    # the NULL headroom), so capacity can always be taken and a
    # saturated actor drains the moment a slot frees.
    #
    # Four scoping rules mirror the PG gate's:
    #   * keyed buckets are excluded from the holder derivation: their
    #     concrete names are payload-derived per job, so claim time
    #     cannot know which pending row needs them; their caps stay
    #     enforced in the consumer's post-claim acquire (the authority).
    #   * non-worker-leased holds (worker_id None) are excluded from the
    #     holder derivation too: only a worker lease is what a claim
    #     competes for, so folding a durable hold in would clamp the
    #     actor's admission to a bucket it may never lease in.
    #   * queue-cap buckets (taskq:global:queue:{queue}) fold per
    #     (actor, queue), not per actor: a queue cap binds per queue,
    #     so queue X's saturation must not zero the actor's claims on
    #     queue Y. The static per-actor map below carries only
    #     non-queue-cap buckets; the per-queue map is folded into both
    #     arms' admission bounds - each queue's row-routed admission
    #     bound in the actor loop (exactly where PG's candidates laterals
    #     fold queue_cap_headroom into their LIMIT) and the re-pended
    #     arm's bound on the actor's stored assignment (PG's
    #     repend_capacity).
    #   * partition buckets (taskq:global:partition:{queue}:{digest}) fold
    #     per (queue, fairness key), never per actor and never into the
    #     holder derivation: they are keyed rows, so the per-actor fold
    #     above skips them, and their headroom rides both arms' cohort
    #     bounds exactly where PG's partition_headroom probes do. A
    #     saturated tenant suppresses only its own partition.
    reservation_headroom: dict[str, int] = {}
    queue_cap_headroom: dict[tuple[str, str], int] = {}
    # Why: `row.queue in queues` with no `not queues` escape, PG builds the
    # candidate set with ``cross JOIN lateral unnest((SELECT queues FROM
    # params))`` (backend/_dispatch_sql.py), and an empty array annihilates
    # every candidate: ``queues=[]`` means match NOTHING. The old
    # ``not queues or ...`` read the same input as "no filter" (match all),
    # so the mirror dispatched work a real worker polling the same empty
    # list never would, the mirror was greener than production.
    #
    # The round's claimable queues and its dispatch mode. Paused queues are
    # absent from the round's candidates, its mode decision and its cursor set:
    # a paused round-robin row must not disable a running strict queue's claim
    # cursor or change its ordering, and a paused label's cursor must not
    # advance through the assignment-routed arm.
    _queues_set = set(queues) - self._paused_queues
    _use_round_robin = any(self._queues.get(q) == "round_robin" for q in _queues_set)
    # Per-partition budgets this round can bind: a polled, unpaused queue with
    # a stored cap (PG: partition_headroom's own queue filter). The fold lives
    # only in the round-robin statement, which is why a strict round cannot
    # reach one.
    partitioned_caps: dict[str, int] = {}
    if _use_round_robin:
        for _queue_name in _queues_set:
            _cap = self._max_concurrent_per_key.get(_queue_name)
            if _cap is not None:
                partitioned_caps[_queue_name] = _cap
    partition_headroom: dict[str, int] = {}
    slot_table = self._slot_table
    if slot_table is not None:
        # The lock is held only for a shallow dict copy (no await, no
        # callback): the heartbeat path mutates the table from the same
        # loop, and the copy keeps the read consistent. The slot store
        # ships no read API; the twin reads the state it mirrors, the
        # same reach this module already makes into the backend's own
        # private stores (_jobs, _actor_configs_meta).
        with slot_table._lock:
            bucket_snapshot = {name: dict(bucket) for name, bucket in slot_table._buckets.items()}
        free_by_bucket: dict[str, int] = {}
        active_by_bucket: dict[str, int] = {}
        held_buckets_by_actor: dict[str, set[str]] = {}
        held_queue_caps_by_pair: dict[tuple[str, str], set[str]] = {}
        for bucket_name, bucket in bucket_snapshot.items():
            # The per-partition damper's occupancy read (PG: partition_headroom
            # over reservation_slots_partition_held_idx): live held rows INSIDE
            # the partition's budget, per bucket. A row at or above the cap is
            # the surplus a shrunken cap drains and an expired lease is
            # acquirable capacity, so neither occupies. A bucket holding no such
            # row still lands here with its full headroom, and a partition with
            # no bucket at all stays absent (the never-held shape PG admits on
            # first claim).
            partition_queue = queue_partition_queue_of(bucket_name)
            partition_cap = partitioned_caps.get(partition_queue) if partition_queue else None
            if partition_cap is not None:
                occupied_in_cap = sum(
                    1
                    for slot_index, slot in bucket.items()
                    if slot_index < partition_cap
                    and slot.job_id is not None
                    and slot.worker_id is not None
                    and slot.keyed
                    and (slot.lease_expires_at is None or slot.lease_expires_at >= now)
                )
                partition_headroom[bucket_name] = max(partition_cap - occupied_in_cap, 0)
            free = 0
            active = 0
            for slot in bucket.values():
                if not slot.draining:
                    active += 1
                if slot.job_id is None or (
                    slot.lease_expires_at is not None and slot.lease_expires_at < now
                ):
                    # A free-but-draining row is not capacity: a task would
                    # never be admitted into it (PG: NOT rs.draining in
                    # reservation_headroom / queue_cap_headroom).
                    if not slot.draining:
                        free += 1
                    continue
                # The keyed mark excludes the row from the holder
                # derivation (PG: reservation_holdings' not rs.keyed);
                # free-slot counting above still covers the whole bucket.
                # A HELD draining row stays a holding: it is not capacity,
                # but the bucket must still gate its holder actor, and the
                # free count it is gated against already excludes it.
                if slot.keyed:
                    continue
                # Durable non-worker holds take no consumer slot and stay
                # out of the fold (PG: held_by_worker_id IS NOT NULL).
                if slot.worker_id is None:
                    continue
                # The PG join keys on jobs.id = reservation_slots.job_id;
                # the store is keyed by JobId (a UUID NewType), the slot
                # carries the same UUID value.
                holder = self._jobs.get(JobId(slot.job_id))
                if holder is None:
                    continue
                if bucket_name.startswith(QUEUE_CONCURRENCY_PREFIX):
                    queue = bucket_name[len(QUEUE_CONCURRENCY_PREFIX) :]
                    held_queue_caps_by_pair.setdefault((holder.actor, queue), set()).add(
                        bucket_name
                    )
                else:
                    held_buckets_by_actor.setdefault(holder.actor, set()).add(bucket_name)
            free_by_bucket[bucket_name] = free
            active_by_bucket[bucket_name] = active
        for actor, bucket_names in held_buckets_by_actor.items():
            reservation_headroom[actor] = min(free_by_bucket[name] for name in bucket_names)
        for pair, bucket_names in held_queue_caps_by_pair.items():
            # A fully drained bucket is a CLEARED cap, not a full one: its old
            # holders must not gate new work now that no cap will be acquired.
            capped = [name for name in bucket_names if active_by_bucket[name] > 0]
            if capped:
                queue_cap_headroom[pair] = min(free_by_bucket[name] for name in capped)

    # ── claim cursor (backend/_claim_cursor.py) ────────────────────────
    # The twin mirrors the PG claim cursor: the backend's per-queue
    # high-water mark of successfully-claimed ids bounds the row-routed
    # candidates (PG: the strict-FIFO candidates lateral's innermost probe
    # and the has_pending admission probe, both ``and id >= $6::uuid``).
    # Round-robin is exempt (the id-seek contradicts cohort fairness) and
    # the knob's 0 is the off switch (the naive shape). The bound re-reads
    # per attempt: the jitter reset can expire a cursor mid-round.
    cursor = self._claim_cursor
    cursor.reset_seconds = self._claim_cursor_reset_seconds
    _cursor_active = cursor.reset_seconds > 0

    # ── per_actor_capacity + repend_capacity + candidates laterals ────
    # Candidates come FROM the actor_config registry, exactly PG's
    # per_actor_capacity and repend_capacity CTEs
    # (backend/_dispatch_sql.py): zero registered actors means zero
    # capacity rows means zero candidates, "no actors registered" must
    # never read as "no filter" (the mirror was greener than
    # production). residual = the round's limit when the actor has no
    # max_concurrent, else max(max_concurrent - in_flight, 0).
    #
    # Routing contract, mirroring PG's two candidate arms and shared
    # effective-routing helper: the row-routed arm carries durable
    # override rows plus producer-placed rows, routed by
    # COALESCE(queue_override, queue); the assignment-routed arm carries
    # unpinned re-pended rows, routed by the actor's current stored
    # assignment. The marker is written by the re-pend paths themselves
    # on both backends rather than inferred from started_at, which would
    # miss an operator retry of a job terminalized before it was ever
    # claimed.
    # ── Window-expansion mirror ─────────────────────────────────────
    # PG re-runs an empty claim with a geometrically widened candidate
    # window while routable rows remain (backend/_dispatch.py), gated by
    # its claimable-rows probe; the twin needs no probe, a re-attempt is
    # a local scan, not a round trip, but the schedule must match
    # exactly (base oversample, doubling, the same expansion cap) or the
    # differential sees one backend reach a row the other truncated away.
    # An empty attempt is side-effect free by the same invariant PG keeps
    # (zero admissions means nothing was written), so re-attempts start
    # clean.
    # One pass groups the round's dispatchable population by actor ,
    # pending, due, and inside its schedule_to_close, in table order, so
    # the per-actor sorts below see the same rows in the same order a
    # per-actor scan produced. The actor loop then reads its own group
    # instead of rescanning every job per registered actor (O(actors x
    # jobs) per round, and per expansion), which is what made the twin
    # the slow half of every differential run at fleet-sized registries.
    # The store is not written between here and the claim writes below.
    _dispatchable_by_actor: dict[str, list[JobRow]] = _dd(list)
    for row in self._jobs.values():
        if (
            row.status == "pending"
            and row.scheduled_at <= now
            and (row.schedule_to_close is None or row.schedule_to_close > now)
        ):
            _dispatchable_by_actor[row.actor].append(row)

    oversample = _DISPATCH_OVERSAMPLE
    expansions = 0
    # The paused queues this round must not claim from: the mirror of the
    # claim SQL's paused gate (_QUEUE_PAUSED_GATE_SQL), which refutes a
    # paused queue before its candidate arm can read a jobs row. Here the
    # filter rides the two arms' queue tests below - a paused row-routed
    # queue contributes no candidates, and an actor whose stored assignment
    # is a paused queue contributes no re-pended ones - so pause stops new
    # claims and never touches a running row.
    _paused = self._paused_queues
    while True:
        # The bound re-reads per attempt (the jitter reset can expire a
        # cursor mid-round): the oldest live per-queue cursor among the
        # round's queues, the scalar PG's $6 carries.
        _round_bound = None
        if _cursor_active and not _use_round_robin:
            _bounds = [b for q in _queues_set if (b := cursor.bound(q)) is not None]
            _round_bound = min(_bounds) if _bounds else None
        candidates: list[JobRow] = []
        _fairness_rank: dict[UUID, int] = {}
        for _actor, _cfg in self._actor_configs_meta.items():
            _cap = _stored_max_concurrent(_cfg)
            _residual = limit if _cap is None else max(_cap - running_per_actor.get(_actor, 0), 0)
            # The reservation-headroom fold (PG: least(base.residual,
            # rh.headroom) in per_actor_capacity / repend_capacity): a
            # live-held static bucket with fewer acquirable slots than the
            # residual clamps admission to the acquirable count, zero
            # when full, so a saturated actor's rows are not claimed
            # into consumer slots that can only deny them. Keyed and
            # non-worker-leased rows never reach this map (excluded
            # upstream, mirroring PG's reservation_holdings), and
            # queue-cap buckets fold per queue below: the scoping rules.
            _headroom = reservation_headroom.get(_actor)
            if _headroom is not None and _headroom < _residual:
                _residual = _headroom
            if _residual <= 0:
                continue
            _by_queue: dict[str, list[JobRow]] = _dd(list)
            _repended_by_fk: dict[str, list[JobRow]] = _dd(list)
            for row in _dispatchable_by_actor.get(_actor, ()):
                _effective_queue = effective_routing_queue(
                    row.queue,
                    row.queue_override,
                    assignment_routed=row.assignment_routed,
                    actor_queue=_cfg.queue,
                )
                _row_routed = row.queue_override is not None or not row.assignment_routed
                if _row_routed:
                    # Row-routed arm: PG's per_actor_capacity x
                    # unnest(queues) probes, effective queue against the
                    # subscription.
                    if _effective_queue in queues and _effective_queue not in _paused:
                        # The claim cursor's bound (strict rounds only):
                        # PG's candidates lateral probes carry
                        # ``and j2.id >= $6::uuid`` - a below-bound row
                        # is invisible to the round until the jitter
                        # reset - EXCEPT the cursor-exempt override
                        # population (pinned re-pends and retargeted or
                        # mismatched overrides), whose disjoint
                        # ``j2.id < $6`` union arm PG's cursor render
                        # probes over jobs_cursor_exempt_override_dispatch_idx.
                        if (
                            _round_bound is not None
                            and row.id < _round_bound
                            and not cursor_exempt_override_row(
                                queue=row.queue,
                                queue_override=row.queue_override,
                                assignment_routed=row.assignment_routed,
                                status=row.status,
                            )
                        ):
                            continue
                        _by_queue[_effective_queue].append(row)
                elif _effective_queue in queues and _effective_queue not in _paused:
                    # Assignment-routed arm: PG's repend_capacity gate (the
                    # actor's stored assignment against the subscription) ,
                    # the row's own label is irrelevant once claimed.
                    _fk = row.fairness_key if row.fairness_key is not None else "__null__"
                    _repended_by_fk[_fk].append(row)
            for _queue_name, _queue_rows in _by_queue.items():
                # The queue-cap fold (PG: least(pac.residual,
                # queue_cap_headroom) in each candidates lateral's LIMIT):
                # the per-(actor, queue) admission bound, least-ignoring a
                # NULL headroom exactly as PG's least does. A full
                # queue-cap bucket admits zero rows of its holder actors on
                # this queue and leaves their claims on every other queue
                # untouched.
                _q_headroom = queue_cap_headroom.get((_actor, _queue_name))
                if _use_round_robin:
                    _fk_groups: dict[str, list[JobRow]] = _dd(list)
                    for r in _queue_rows:
                        # Why: one shared "__null__" partition for every unkeyed
                        # job, exactly PG's ``PARTITION BY COALESCE(j2.fairness_key,
                        # '__null__')`` (backend/_dispatch_sql.py). The old
                        # per-row synthetic partition (f"__null__{r.id}") ranked
                        # every unkeyed job at fairness_rank 1, so a bounded batch
                        # was consumed entirely by the unkeyed cohort and the keyed
                        # cohorts starved, the exact round-robin starvation the
                        # mode exists to prevent, in the default configuration
                        # (fairness_key is None by default). Unkeyed jobs rank
                        # 1, 2, 3… and yield their surplus slots to the keyed
                        # cohorts.
                        fk = r.fairness_key if r.fairness_key is not None else "__null__"
                        _fk_groups[fk].append(r)
                    for _fk, _fk_rows in _fk_groups.items():
                        _fk_rows.sort(key=lambda r: (-r.priority, r.scheduled_at, r.id))
                        # The oversample bound is per fairness partition (a global
                        # LIMIT would truncate before partitioning, PG filters
                        # ``fairness_rank <= residual * oversample`` instead), so
                        # every cohort contributes candidates up to the
                        # headroom-folded window, mirroring the rr lateral's
                        # least(pac.residual, queue_cap_headroom,
                        # partition_headroom) cohort LIMIT. A saturated
                        # partition therefore admits nothing this round while its
                        # neighbours on the queue keep flowing, and a partition
                        # with no held row is absent from the map (NULL headroom,
                        # ignored by least), so a never-held tenant takes its
                        # first claim.
                        _cohort_bound = _headroom_folded_window(
                            _residual,
                            _q_headroom,
                            partition_headroom.get(queue_partition_bucket_name(_queue_name, _fk)),
                            oversample=oversample,
                        )
                        for _rank, _r in enumerate(_fk_rows, 1):
                            if _rank <= _cohort_bound:
                                _fairness_rank[_r.id] = _rank
                                candidates.append(_r)
                else:
                    # Strict-FIFO lateral: ORDER BY priority DESC, scheduled_at,
                    # id LIMIT residual * oversample, the truncation that can
                    # starve a dispatchable job sorting behind the bound.
                    # _strict_bound carries the queue-cap fold (the lateral's
                    # least(pac.residual, queue_cap_headroom) LIMIT, the
                    # strict statement carries no partition fold).
                    _strict_bound = _headroom_folded_window(
                        _residual, _q_headroom, oversample=oversample
                    )
                    _queue_rows.sort(key=lambda r: (-r.priority, r.scheduled_at, r.id))
                    candidates.extend(_queue_rows[:_strict_bound])
            # Assignment-routed admission, mirroring PG's rr_tail_keys
            # per-cohort probes: the same per-cohort residual * oversample
            # bound (a queue-agnostic global bound would truncate before the
            # cohort partition, exactly the preemption the row-routed arm's
            # comment above describes), one rank series per cohort. In
            # round-robin mode the ranks are real, so a re-pended row takes
            # its cohort turn beside row-routed rows; a cohort carrying
            # both populations has two rank series that interleave by
            # priority downstream, never starving either. In strict-FIFO
            # mode the rank is inert (that variant ranks by priority alone),
            # matching PG's NULL::bigint fairness_rank on its arm.
            #
            # The bound carries the queue-cap fold on the actor's stored
            # assignment (PG: repend_capacity's LEAST(residual,
            # queue_cap_headroom on ac.queue)): every row of this arm
            # routes through that assignment, so the cap the consumer
            # acquires post-claim is the assignment queue's, never the
            # historical label's. A saturated assignment queue therefore
            # admits none of its holder's re-pended rows. The re-pended
            # rows' partition headroom folds on the same assignment queue
            # (PG: the repended lateral's LEAST on rc.routing_queue): every
            # row here routes through that queue, so a saturated partition
            # of the assignment queue admits nothing of it while healthy
            # partitions keep flowing.
            for _fk, _fk_rows in _repended_by_fk.items():
                _fk_rows.sort(key=lambda r: (-r.priority, r.scheduled_at, r.id))
                _repend_bound = _headroom_folded_window(
                    _residual,
                    queue_cap_headroom.get((_actor, _cfg.queue)),
                    partition_headroom.get(queue_partition_bucket_name(_cfg.queue, _fk)),
                    oversample=oversample,
                )
                for _rank, _r in enumerate(_fk_rows[:_repend_bound], 1):
                    if _use_round_robin:
                        _fairness_rank[_r.id] = _rank
                    candidates.append(_r)

        # ── identity_dedup, before ranking ──────────────────────────────
        # PG dedupes candidates per (actor, identity_key) before pending_rank
        # is computed (the identity_dedup CTE): the best candidate per identity
        # (priority desc, scheduled_at, id), with identities a running job
        # already holds dropped entirely; identity-less rows pass through.
        _deduped: list[JobRow] = []
        _best_by_identity: dict[tuple[str, str], JobRow] = {}
        for r in candidates:
            if r.identity_key is None:
                _deduped.append(r)
                continue
            _ident = (r.actor, r.identity_key)
            if _ident in running_identities:
                continue
            _cur = _best_by_identity.get(_ident)
            if _cur is None or (-r.priority, r.scheduled_at, r.id) < (
                -_cur.priority,
                _cur.scheduled_at,
                _cur.id,
            ):
                _best_by_identity[_ident] = r
        _deduped.extend(_best_by_identity.values())

        # ── ranked + eligible ordering ──────────────────────────────────
        # pending_rank: per-actor row number over the deduped set, per mode
        # (PG's ranked CTE, strict FIFO: priority desc, scheduled_at, id;
        # round_robin: fairness_rank, priority desc, scheduled_at, id). The
        # final selection order is PG's eligible ORDER BY: pending_rank, then
        # fairness_rank (round_robin only; strict-FIFO rows carry none), then
        # priority desc, then the claim-recency stamp (never-claimed first,
        # then least-recently-claimed, the cross-round actor rotation), then
        # scheduled_at, id, never alphabetical actor order — alphabetical
        # order would substitute for the ranks whenever a round's
        # limit cut inside a rank shared by jobs of different actors.
        _ranked_by_actor: dict[str, list[JobRow]] = _dd(list)
        for c in _deduped:
            _ranked_by_actor[c.actor].append(c)
        _pending_rank: dict[UUID, int] = {}
        for _actor_rows in _ranked_by_actor.values():
            if _use_round_robin:
                _actor_rows.sort(
                    key=lambda r: (_fairness_rank[r.id], -r.priority, r.scheduled_at, r.id)
                )
            else:
                _actor_rows.sort(key=lambda r: (-r.priority, r.scheduled_at, r.id))
            for _rank, _r in enumerate(_actor_rows, 1):
                _pending_rank[_r.id] = _rank
        candidates = sorted(
            _deduped,
            key=lambda r: (
                _pending_rank[r.id],
                _fairness_rank[r.id] if _use_round_robin else 0,
                -r.priority,
                # PG's cross-round rotation cut: actor_claimed_at asc
                # nulls first (backend/_dispatch_sql.py, top_ids /
                # sliding_locked / eligible). Never-claimed actors sort
                # first, then least-recently-claimed; without it the
                # scheduled_at/id tiebreak below is a stable total order
                # that re-elects the same prefix of actors every round
                # once more actors hold due work than the limit admits.
                r.actor in self._actor_claim_ticks,
                self._actor_claim_ticks.get(r.actor, 0),
                r.scheduled_at,
                r.id,
            ),
        )

        dispatched_per_actor: dict[str, int] = {}
        newly_dispatched_identities: set[tuple[str, str]] = set()
        dispatched: list[JobRow] = []

        for row in candidates:
            if len(dispatched) >= limit:
                break

            # Every candidate's actor carries an actor_config row by
            # construction (candidates come FROM the registry), exactly as
            # PG's eligible_candidates LEFT JOIN always finds its row.
            actor_config = self._actor_configs_meta[row.actor]
            cap = _stored_max_concurrent(actor_config)

            per_dispatch_cap = cap if cap is not None else limit
            if dispatched_per_actor.get(row.actor, 0) >= per_dispatch_cap:
                continue

            if cap is not None:
                in_flight = running_per_actor.get(row.actor, 0) + dispatched_per_actor.get(
                    row.actor, 0
                )
                if in_flight >= cap:
                    continue

            if row.identity_key is not None:
                ident = (row.actor, row.identity_key)
                if ident in running_identities or ident in newly_dispatched_identities:
                    continue
                newly_dispatched_identities.add(ident)

            dispatched_per_actor[row.actor] = dispatched_per_actor.get(row.actor, 0) + 1

            updated = replace(
                row,
                status="running",
                locked_by_worker=worker_id,
                lock_expires_at=now + lock_lease,
                started_at=now,
                finished_at=None,
                last_heartbeat_at=now,
                error_class=None,
                error_message=None,
                error_traceback=None,
                result=None,
                result_size_bytes=None,
                # Mirrors the claim's least(attempt + 1, 32767) saturation
                # (backend/_dispatch_sql.py): a row parked at the smallint
                # ceiling is claimed, not crashed, and the repeat attempt
                # number is absorbed by _write_attempt's keep-the-first-
                # record guard, exactly PG's ON CONFLICT doctrine.
                attempt=min(row.attempt + 1, SMALLINT_MAX),
                # The non-saturating claim-identity fence, the twin of
                # PG's ``claim_epoch = j.claim_epoch + 1`` in the same
                # statement: the displayed counter saturates at the
                # ceiling, the epoch does not, and every terminal/ownership
                # write that fences on attempt also fences on this column
                # equalling the epoch of the writer's own claim view.
                claim_epoch=row.claim_epoch + 1,
            )
            self._jobs[row.id] = updated
            # Mirrors PG's claim (backend/_dispatch.py): no job_events row ,
            # pending→running is dispatcher bookkeeping, and a claim is the
            # one act every admission-denial cycle repeats, so a row per
            # claim is the unbounded-growth vector the row's aggregated
            # denial counters replaced. The transitions of record are the
            # terminal writes and the sweep/cancel audit entries.
            dispatched.append(
                replace(
                    _read_copy(updated),
                    # The claim-scoped routing projection, the twin of the
                    # claim SQL's RETURNING expression: the durable override
                    # first, then the actor's stored assignment for an
                    # unpinned re-pended row, then the row's own label. It
                    # rides the returned copy only, stored rows keep None,
                    # so get/list can never fabricate a routing queue.
                    claimed_routing_queue=effective_routing_queue(
                        row.queue,
                        row.queue_override,
                        assignment_routed=row.assignment_routed,
                        actor_queue=actor_config.queue,
                    ),
                )
            )

        if dispatched or expansions >= _DISPATCH_MAX_WINDOW_EXPANSIONS:
            if dispatched:
                # Mirror of the claim's stamp CTE (backend/_dispatch_sql.py):
                # PG stamps every admitted actor with the statement's
                # statement_timestamp(); the twin stamps with one tick per
                # claiming round, shared by every actor the round admitted
                # (the tie shape PG's single timestamp produces), so the
                # next round's cross-actor cut rotates to the
                # least-recently-claimed.
                self._claim_tick += 1
                for _claimed_actor in dispatched_per_actor:
                    self._actor_claim_ticks[_claimed_actor] = self._claim_tick
                # Mirror of the claim cursor's advance (PG:
                # backend/_dispatch.py advances per admitted row, only for
                # queues this round polled): the per-queue high-water mark
                # the next round's bound reads.
                if _cursor_active:
                    for _row in dispatched:
                        # Cursor-exempt rows never arm a cursor: unpinned
                        # re-pends, pinned re-pends, and retargeted or
                        # mismatched overrides (the status-free
                        # claim_cursor_exempt_row provenance rule; the
                        # claimed row is running by now).
                        if claim_cursor_exempt_row(
                            queue=_row.queue,
                            queue_override=_row.queue_override,
                            assignment_routed=_row.assignment_routed,
                        ):
                            continue
                        _routing_queue = _row.claimed_routing_queue or _row.queue
                        if _routing_queue in _queues_set:
                            cursor.advance(_routing_queue, _row.id)
            return dispatched
        expansions += 1
        oversample = _DISPATCH_OVERSAMPLE * (2**expansions)


async def _dispatch_budgeted(
    self: "InMemoryBackend",
    worker_id: UUID,
    *,
    capacity: int,
    budgets: QueueCapacityBudgets,
    state: BudgetedDispatchState,
    candidate_queues: Sequence[str] | None,
    lock_lease: timedelta,
) -> list[JobRow]:
    """In-memory parity mirror of :func:`taskq.backend._dispatch._dispatch_budgeted`.

    Delegates Pass-1 accounting, Pass-2 shortfall redistribution, and follow-up
    tracking to :func:`taskq.queue_capacity.execute_budgeted_round`, supplying
    :func:`_dispatch_batch` as the per-queue claim callback (which returns fresh
    ``_read_copy`` rows with ``claimed_routing_queue`` projected).

    Known divergences from PostgreSQL: this in-memory backend has no pooled
    checkout, no warm :class:`QueueStateCache` path, and no mid-round
    :class:`BudgetedDispatchError` partial-commit fault path; partial-commit
    preservation and warm-cache pause parity are exercised against PostgreSQL.
    """
    policy = budgets.policy
    requested_queues = state.begin_round(policy, candidate_queues)

    if (
        capacity <= 0
        or not requested_queues
        or budgets.max_claimable_for(requested_queues, capacity=capacity) <= 0
    ):
        state.idle_probed_queues.clear()
        return []

    claimable_queues: list[str] = []
    for q in requested_queues:
        if q in self._paused_queues:
            state.reset_queue(q, policy.queues)
        else:
            claimable_queues.append(q)

    async def _claim_queue(
        queue: str,
        limit: int,
        _pass_stage: BudgetedPassStage,
    ) -> list[JobRow]:
        return await _dispatch_batch(self, worker_id, [queue], limit, lock_lease)

    return await execute_budgeted_round(
        budgets=budgets,
        state=state,
        claimable_queues=claimable_queues,
        capacity=capacity,
        claim_queue=_claim_queue,
    )


def _set_queue_mode(self: "InMemoryBackend", queue_name: str, mode: QueueMode) -> None:
    from taskq.testing._runner import set_queue_mode as _set_queue_mode_impl

    _set_queue_mode_impl(self, queue_name, mode)


def _set_queue_paused(self: "InMemoryBackend", queue_name: str, paused: bool) -> None:
    from taskq.testing._runner import set_queue_paused as _set_queue_paused_impl

    _set_queue_paused_impl(self, queue_name, paused)


def _set_queue_retiring(self: "InMemoryBackend", queue_name: str, retiring: bool) -> None:
    from taskq.testing._runner import set_queue_retiring as _set_queue_retiring_impl

    _set_queue_retiring_impl(self, queue_name, retiring)


def _set_queue_max_concurrent(
    self: "InMemoryBackend", queue_name: str, max_concurrent: int | None
) -> None:
    from taskq.testing._runner import (
        set_queue_max_concurrent as _set_queue_max_concurrent_impl,
    )

    _set_queue_max_concurrent_impl(self, queue_name, max_concurrent)


def _set_queue_max_concurrent_per_key(
    self: "InMemoryBackend", queue_name: str, max_concurrent_per_key: int | None
) -> None:
    from taskq.testing._runner import (
        set_queue_max_concurrent_per_key as _set_queue_max_concurrent_per_key_impl,
    )

    _set_queue_max_concurrent_per_key_impl(self, queue_name, max_concurrent_per_key)
