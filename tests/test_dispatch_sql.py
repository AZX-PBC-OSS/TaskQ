"""Unit tests for dispatch SQL constants and the dispatch_batch helper.

Tests assert SQL shape without a live PG connection.
"""

import re
from datetime import timedelta
from uuid import UUID

import pytest

from taskq.backend._dispatch_sql import (
    DISPATCH_ROUND_ROBIN_SQL,
    DISPATCH_STRICT_FIFO_SQL,
    dispatch_batch,
)


def _cte_body(sql: str, cte_name: str) -> str:
    """Extract the body of a named CTE expression between the opening '(' and matching ')'."""
    marker = f"{cte_name} AS (\n"
    if marker not in sql:
        marker = f"{cte_name} AS MATERIALIZED (\n"
    start = sql.index(marker) + len(marker)
    depth = 1
    i = start
    while i < len(sql) and depth > 0:
        if sql[i] == "(":
            depth += 1
        elif sql[i] == ")":
            depth -= 1
        i += 1
    return sql[start : i - 1]


# ── SQL shape assertions ──


class TestDispatchStrictFifoSql:
    def test_format_returns_non_empty(self) -> None:
        rendered = DISPATCH_STRICT_FIFO_SQL.format(schema="taskq")
        assert len(rendered) > 0

    def test_cte_declaration_order(self) -> None:
        rendered = DISPATCH_STRICT_FIFO_SQL.format(schema="schema_ns")
        # with recursive is the shared template's keyword: the
        # round-robin variant defines the recursive rr_keys arm under
        # it, and a recursive list with no recursive CTE (this variant)
        # is a no-op permission, so one template serves both.
        assert "WITH RECURSIVE params AS" in rendered
        expected_ctes = [
            "per_actor_capacity AS",
            "candidates AS",
            "identity_dedup AS",
            "ranked AS",
            "top_ids AS",
            "locked AS",
            "eligible_candidates AS",
            "eligible AS",
        ]
        for arm in expected_ctes:
            assert arm in rendered, f"CTE arm {arm!r} missing from rendered SQL"
        assert "UPDATE" in rendered, "rendered SQL must contain an UPDATE clause"
        assert rendered.index("UPDATE") > rendered.index("WITH"), "UPDATE must follow CTEs"
        # The strict-FIFO variant defines no recursive arm: rr_keys is
        # the round-robin-only cohort enumeration (the template's prose
        # may mention the name; the arm must not exist - identity_dedup's
        # UNION ALL is a plain set operation, not a recursion).
        assert "rr_keys AS (" not in rendered
        assert "WITH RECURSIVE" in rendered

    def test_no_fleet_wide_running_per_actor_cte(self) -> None:
        """The per-actor running count must never return as a fleet-wide
        materialized CTE.

        ``running_per_actor`` (``SELECT actor, count(*) FROM jobs WHERE
        status='running' GROUP BY actor``) was referenced three times, so
        Postgres materialized it on every claim round: one scan and
        aggregate of the fleet's ENTIRE running population per round,
        paid whether or not any actor declared a cap - O(fleet running
        rows) on the hottest statement in the library. The count
        is now precomputed once per round over CAPPED ACTORS only (see
        test_running_counts_precomputed_in_capped_running_cte), so an
        uncapped fleet pays zero running-row work.
        """
        for variant, sql in (
            ("strict_fifo", DISPATCH_STRICT_FIFO_SQL),
            ("round_robin", DISPATCH_ROUND_ROBIN_SQL),
        ):
            rendered = sql.format(schema="taskq")
            assert "running_per_actor AS (" not in rendered, (
                f"{variant}: a fleet-wide running-count CTE is materialized "
                "on every claim round (three references) at a cost "
                "proportional to the fleet's total running rows - the "
                "count must stay scoped to the round's own capped actors"
            )

    def test_identity_anti_join_is_candidate_scoped_lateral_probe(self) -> None:
        """The running-identity check probes only the round's candidates.

        The removed fleet-wide ``running_identities`` CTE could inline into
        a read of every running identity row when the round's candidates
        carried identity keys. The anti-join is now a
        candidate-scoped LATERAL probe on ``jobs_identity_status_idx`` (or the
        partial ``jobs_identity_active_idx``); the ``LIMIT 1`` keeps the probe
        correlated so the planner cannot pull it up into a hash anti-join over
        a scan of the fleet's running rows.
        """
        for variant, sql in (
            ("strict_fifo", DISPATCH_STRICT_FIFO_SQL),
            ("round_robin", DISPATCH_ROUND_ROBIN_SQL),
        ):
            rendered = sql.format(schema="taskq")
            assert "running_identities AS (" not in rendered, (
                f"{variant}: the fleet-wide running_identities CTE is back - "
                "the identity check must stay scoped to the round's candidates"
            )
            body = _cte_body(rendered, "identity_dedup")
            assert "LEFT JOIN LATERAL (" in body, (
                f"{variant}: identity_dedup must probe running identities "
                "through a correlated LATERAL"
            )
            assert "ri_job.actor = c.actor" in body
            assert "ri_job.identity_key = c.identity_key" in body
            assert "ri_job.status = 'running'" in body
            assert "LIMIT 1" in body, (
                f"{variant}: the probe's LIMIT 1 is what keeps it a correlated "
                "per-candidate index seek instead of a pull-up"
            )
            assert "ri.identity_key IS NULL" in body

    def test_running_counts_precomputed_in_capped_running_cte(self) -> None:
        """All three per-actor running-count reads read the one
        per-round ``capped_running`` CTE, whose count subplan is
        CASE-gated on the actor's own cap, so an uncapped actor's branch
        never executes a count and an uncapped fleet materializes an
        empty CTE.

        History this shape replaces: the fleet-wide ``running_per_actor``
        CTE (#226's complaint, O(fleet running rows) per round), then the
        correlated per-read count (#282), whose per-claimed-row
        re-evaluation in ``eligible_candidates`` made a capped fleet pay
        O(oversample x cap^2) running-index rows per round (measured
        28/648/2550/10100 rows at caps 5/25/50/100). The precomputed CTE
        evaluates the count once per capped live actor per round
        (~cap/2 rows at the same caps), and every read site consumes it
        in place of a count.

        The count itself is a scan over the actor's own running-row
        partial-index entries (the planner picks
        jobs_actor_running_idx or the jobs_locked_by_worker_running_idx
        partial at its own cost discretion) - bounded by that actor's
        running rows, never the fleet's. The driver is the round's own
        live-actor population (``pa_actors`` plus the re-pended arm's
        ``rr_tail_keys`` actors), never a filtered scan of actor_config:
        the registry is usually never analyzed, and the unanalyzed
        estimate has been measured flipping the filtered-scan shape into
        a fleet-wide running-row read.
        """
        for variant, sql in (
            ("strict_fifo", DISPATCH_STRICT_FIFO_SQL),
            ("round_robin", DISPATCH_ROUND_ROBIN_SQL),
        ):
            rendered = sql.format(schema="taskq")
            # The CTE is materialized: referenced three times, an
            # inlined CTE would re-run the counts at every reference
            # site and re-create the per-claimed-row multiplication.
            assert "capped_running AS MATERIALIZED (" in rendered, (
                f"{variant}: the capped_running CTE must stay materialized "
                "- inlined, its counts re-run per reference site"
            )
            cte_body = _cte_body(rendered, "capped_running")
            assert "WHEN live.max_concurrent IS NULL THEN 0" in cte_body, (
                f"{variant}: the count must be CASE-gated on the actor's "
                "own cap - an uncapped fleet must materialize an empty "
                "CTE and pay zero running-row work"
            )
            assert "rj.actor = live.actor" in cte_body, (
                f"{variant}: the count must be correlated to the driver's "
                "own actor, not a fleet-wide aggregate"
            )
            assert "FROM pa_actors pa" in cte_body, (
                f"{variant}: the label-routed driver must be the round's "
                "own pa_actors population, not a scan of actor_config"
            )
            assert "(SELECT DISTINCT actor FROM rr_tail_keys) ta" in cte_body, (
                f"{variant}: the re-pended arm's actors must ride the same precomputed count"
            )
            # all count work routes through the CTE: exactly one jobs
            # scan under the count alias in the whole statement.
            assert rendered.count(".jobs rj") == 1, (
                f"{variant}: a running-count read escaped capped_running - "
                "a second correlated count re-opens the per-claimed-row "
                "quadratic (#283)"
            )
            capacity_body = _cte_body(rendered, "per_actor_capacity")
            assert "WHEN ac.max_concurrent IS NULL" in capacity_body, (
                f"{variant}: the residual must stay gated on the actor's own cap"
            )
            assert "(SELECT crc.in_flight FROM capped_running crc" in capacity_body, (
                f"{variant}: the residual must read the precomputed count, not re-count"
            )
            repend_body = _cte_body(rendered, "repend_capacity")
            assert "crc.actor = ta.actor" in repend_body, (
                f"{variant}: the re-pended arm's residual must read the "
                "precomputed count for its own actor"
            )
            eligible_body = _cte_body(rendered, "eligible_candidates")
            assert "WHEN ac.max_concurrent IS NULL THEN 0" in eligible_body, (
                f"{variant}: the post-lock re-check must stay cap-gated the same way"
            )
            assert "crc.actor = l.actor" in eligible_body, (
                f"{variant}: the post-lock re-check must read the "
                "precomputed count for the claimed row's actor"
            )
            # The LIMIT 1 fence is what keeps the read at one evaluation
            # per claimed row: without it the projection-only lateral can
            # be pulled up and re-evaluated at every reference site.
            assert "END AS in_flight" in eligible_body
            assert "r.in_flight < ac.max_concurrent" in eligible_body

    def test_locked_contains_for_update_of_j_skip_locked(self) -> None:
        rendered = DISPATCH_STRICT_FIFO_SQL.format(schema="taskq")
        locked_body = _cte_body(rendered, "locked")
        assert "FOR UPDATE OF j2 SKIP LOCKED" in locked_body

    def test_limit_bound_moved_from_locked_to_top_ids(self) -> None:
        """The round's id set is finalized in top_ids before the heap is
        touched again; locked takes its row locks over that bounded set.

        locked carrying its own LIMIT was the shipped shape's defect
        carrier: the LIMIT rendered as a (SELECT ... FROM params)
        subquery the planner cannot fold, so the ranked→jobs re-join was
        estimated at the whole pending index range and planned as a hash
        join over a Seq Scan of the entire backlog (O(depth) row work). The bound now lives in top_ids as a direct
        $2 parameter (folds to its value in custom-plan estimates), and
        locked drives jobs by primary key through a correlated LATERAL -
        correlation denies the hash-join path, so the lock step is
        limit_n pkey probes at every depth, shallow ones included.
        """
        rendered = DISPATCH_STRICT_FIFO_SQL.format(schema="taskq")
        locked_body = _cte_body(rendered, "locked")
        assert "FOR UPDATE" in locked_body
        assert "LIMIT" not in locked_body, (
            "locked must not carry its own LIMIT - the bound lives in "
            "top_ids; a LIMIT here re-opens the whole-backlog re-join shape"
        )
        assert "CROSS JOIN LATERAL" in locked_body, (
            "locked must drive jobs by PK through a correlated LATERAL, "
            "not a plain join the planner can hash over the backlog"
        )
        assert "j2.id = t.id" in locked_body
        top_ids_body = _cte_body(rendered, "top_ids")
        assert "LIMIT $2::int" in top_ids_body, (
            "top_ids' bound must be the direct $2 parameter - subquery "
            "LIMITs never fold into row estimates and re-open the "
            "estimate cascade"
        )

    def test_no_subquery_limit_bounds_anywhere(self) -> None:
        """The CTE family must never return to (SELECT ... FROM params)
        LIMIT bounds: the planner cannot fold a subquery bound into a row
        estimate in any plan, so the candidate chain is estimated at the
        whole index range and the terminal joins get planned as hash
        joins over a Seq Scan of the entire pending backlog - the
        measured 1.04ms→55.8ms (1k→200k) depth scaling of that
        unbounded shape.
        Direct $n parameters fold in custom-plan row estimates, unlike
        subquery bounds which never fold.
        """
        for variant, sql in (
            ("strict_fifo", DISPATCH_STRICT_FIFO_SQL),
            ("round_robin", DISPATCH_ROUND_ROBIN_SQL),
        ):
            rendered = sql.format(schema="taskq")
            assert "LIMIT (SELECT" not in rendered, (
                f"{variant}: a LIMIT bound rendered as a subquery - the "
                "planner cannot fold it; use the direct $n parameter"
            )

    def test_candidates_contains_schedule_to_close_predicate(self) -> None:
        rendered = DISPATCH_STRICT_FIFO_SQL.format(schema="taskq")
        candidates_body = _cte_body(rendered, "candidates")
        assert "schedule_to_close" in candidates_body
        assert "schedule_to_close IS NULL" in candidates_body
        # Why statement_timestamp (stable), not clock_timestamp (volatile):
        # a volatile bound is never an Index Cond, so the candidates lateral
        # post-scan-filters the pending backlog instead of terminating at
        # the range boundary on jobs_row_routed_actor_dispatch_idx, pinned
        # by plan in tests/test_sweepaudit_dispatch_bound.py.
        assert "schedule_to_close > statement_timestamp()" in candidates_body

    def test_locked_has_no_window_function(self) -> None:
        """locked CTE must not contain a window function - PG forbids
        FOR UPDATE + window functions in the same SELECT."""
        rendered = DISPATCH_STRICT_FIFO_SQL.format(schema="taskq")
        locked_body = _cte_body(rendered, "locked")
        assert "OVER (" not in locked_body

    def test_eligible_candidates_gate_is_the_where_not_a_column(self) -> None:
        """The cap gate lives only in the WHERE clause: an in_flight at or
        past the cap drops the row, the live actor_rank window re-limits
        admission in `eligible`.

        The gate must not also be projected as a boolean column: the shipped
        shape carried a dead `boolean_gate` column computing the identical
        predicate its WHERE already applied, and no downstream CTE read it
        (the pin below is red on that shape). A second copy of the gate
        invites exactly the drift JOB_FENCE_SQL's single-fragment doctrine
        exists to prevent: the column and the WHERE edited apart in one
        variant silently diverge the cap decision.
        """
        for rendered in (DISPATCH_STRICT_FIFO_SQL, DISPATCH_ROUND_ROBIN_SQL):
            body = _cte_body(rendered, "eligible_candidates")
            assert "max_concurrent IS NULL" in body
            assert "r.in_flight" in body
            assert "< ac.max_concurrent" in body
            assert "AS boolean_gate" not in body, (
                "the cap gate must be the WHERE clause alone; a projected "
                "boolean copy of the same predicate is dead weight in the "
                "hot claim statement and a drift hazard between the two"
            )

    def test_eligible_candidates_contains_actor_rank_window(self) -> None:
        rendered = DISPATCH_STRICT_FIFO_SQL.format(schema="taskq")
        body = _cte_body(rendered, "eligible_candidates")
        assert "ROW_NUMBER() OVER (" in body
        assert "PARTITION BY l.actor" in body
        assert "ORDER BY l.priority DESC, l.scheduled_at" in body
        assert "AS actor_rank" in body

    def test_eligible_contains_actor_rank_cap(self) -> None:
        rendered = DISPATCH_STRICT_FIFO_SQL.format(schema="taskq")
        body = _cte_body(rendered, "eligible")
        assert "ec.actor_rank <= ec.max_concurrent - ec.in_flight" in body

    def test_eligible_contains_limit_n(self) -> None:
        rendered = DISPATCH_STRICT_FIFO_SQL.format(schema="taskq")
        body = _cte_body(rendered, "eligible")
        # Direct $2 parameter (folds in custom-plan estimates), never the
        # subquery form - see test_no_subquery_limit_bounds_anywhere.
        assert "LIMIT $2::int" in body

    def test_final_update_contains_j_status_pending(self) -> None:
        rendered = DISPATCH_STRICT_FIFO_SQL.format(schema="taskq")
        assert "j.status = 'pending'" in rendered

    def test_final_update_contains_attempt_plus_1(self) -> None:
        # The increment is pinned through its saturating form: the claim
        # still stamps attempt + 1 on every claimed row, and the least
        # clamp at the smallint ceiling is what keeps a row parked at
        # 32767 (retry_kind='indefinite' climbs there) from turning the
        # whole round into a smallint-out-of-range driver error.
        rendered = DISPATCH_STRICT_FIFO_SQL.format(schema="taskq")
        assert "attempt = LEAST(j.attempt + 1, 32767)" in rendered

    def test_final_update_contains_returning(self) -> None:
        rendered = DISPATCH_STRICT_FIFO_SQL.format(schema="taskq")
        assert "RETURNING j.*" in rendered

    def test_contains_parameter_casts(self) -> None:
        rendered = DISPATCH_STRICT_FIFO_SQL.format(schema="taskq")
        params_body = _cte_body(rendered, "params")
        assert "$1::text[]" in params_body
        assert "$2::int" in params_body
        assert "$3::uuid" in params_body
        assert "$4::interval" in params_body
        assert "$5::int" in params_body

    def test_for_update_confined_to_locked_cte(self) -> None:
        """FOR UPDATE OF ... SKIP LOCKED must be confined to locked CTE to keep
        window functions out of the locking arm (PG forbids the combination)."""
        rendered = DISPATCH_STRICT_FIFO_SQL.format(schema="taskq")
        locked_body = _cte_body(rendered, "locked")
        assert "FOR UPDATE OF j2 SKIP LOCKED" in locked_body
        # Window functions must not be in locked
        assert "OVER (" not in locked_body
        # But they must exist in downstream CTEs (the split is mandatory)
        candidates_body = _cte_body(rendered, "candidates")
        eligible_candidates_body = _cte_body(rendered, "eligible_candidates")
        assert "OVER (" in candidates_body or "OVER (" in eligible_candidates_body

    def test_eligible_candidates_contains_actor_rank_columns(self) -> None:
        """The actor_rank window is critical for concurrency enforcement:
        it re-limits admission to the capacity remaining after the lock
        stage (`eligible`'s actor_rank <= max_concurrent - in_flight)."""
        rendered = DISPATCH_STRICT_FIFO_SQL.format(schema="taskq")
        body = _cte_body(rendered, "eligible_candidates")
        assert "AS actor_rank" in body

    def test_oversample_parameterized(self) -> None:
        """oversample is a parameterized multiplier used in the candidates
        LATERAL LIMIT - as the direct $5 parameter.

        The direct form is critical, not stylistic: a parameter folds
        to its value in custom-plan row estimates, where the subquery
        form never folds and the garbage estimate cascades through the
        CTE chain into the terminal whole-backlog hash joins.
        """
        rendered = DISPATCH_STRICT_FIFO_SQL.format(schema="taskq")
        params_body = _cte_body(rendered, "params")
        assert "oversample" in params_body
        candidates_body = _cte_body(rendered, "candidates")
        # The admission LIMIT carries the queue-cap headroom fold:
        # least(pac.residual, queue_cap_headroom) * $5, NULL
        # (no held cap bucket for the pair) leaves the residual alone.
        assert "LIMIT LEAST(" in candidates_body
        assert "SELECT qc.headroom FROM queue_cap_headroom qc" in candidates_body
        assert "pac.residual * $5::int" not in candidates_body

    def test_final_update_race_guard(self) -> None:
        """The terminal UPDATE re-finds its rows through a one-shot id
        array, with the pending re-check as the race guard.

        The any(ARRAY(SELECT ...)) shape is the depth bound for the
        terminal write: the array materializes once as an InitPlan and
        ``id = any(<array>)`` is served either as a Bitmap Index Scan on
        jobs_pkey (deep backlogs) or as a scan-level filter (shallow
        ones) - both carry at most limit_n rows per node. A FROM-clause
        join against eligible would leave the join strategy to the
        planner, which at shallow depths genuinely prefers a whole-backlog
        seq scan + hash over limit_n random pkey probes - re-introducing
        depth-proportional row work exactly where it hides.

        The race guard itself is unchanged: a candidate that left the
        pending set between the lock step and this write must never be
        re-dispatched blind.
        """
        for variant, sql in (
            ("strict_fifo", DISPATCH_STRICT_FIFO_SQL),
            ("round_robin", DISPATCH_ROUND_ROBIN_SQL),
        ):
            rendered = sql.format(schema="taskq")
            assert "j.id = ANY(ARRAY(SELECT id FROM eligible))" in rendered, (
                f"{variant}: the UPDATE must bound its row-finding through "
                "the one-shot eligible id array"
            )
            assert "AND j.status = 'pending'" in rendered, (
                f"{variant}: the terminal pending re-check (race guard) must stay"
            )

    def test_per_actor_capacity_prefilters_idle_actors(self) -> None:
        """per_actor_capacity must carry an idle-actor prefilter that drops
        actors with no pending rows on the round's queues before the
        candidates CROSS JOIN fans the per-(actor, queue) lateral seek out
        over every registered actor.

        The prefilter must be a correlated per-queue LATERAL probe, not
        the EXISTS this CTE historically used. An EXISTS is a semi-join,
        and the planner executes it as a hash semi-join over a Seq Scan
        of the entire pending backlog whenever actor_config's row
        estimate makes one pass over jobs look cheaper than per-actor
        probes - and actor_config genuinely carries that estimate in
        production (one row per actor, far below autovacuum's insert
        threshold, so usually never analyzed; the planner defaults to
        ~440 rows even for a one-actor fleet). The LATERAL shape removes
        the option: the correlation on ac.actor denies the hashable
        inner path, and the per-queue equality from the round's
        claimable-queue set (_ROUND_QUEUES_SQL) plus the ORDER BY pins the
        probe to an index-ordered first-entry read (LIMIT 1) on
        jobs_row_routed_actor_dispatch_idx (the
        override-widened twin of jobs_actor_dispatch_idx, so the probe
        never reads an unpinned re-pended row).

        Override-safety is the critical half of the shape: the
        probe must cover exactly the effective queues in the round's
        params - not the actor's actor_config home queue - so a durable
        override that lands a pending job on any subscribed queue keeps
        that actor probed. An actor filtered here contributes zero
        candidate rows either way (the lateral's effective-queue
        equality already annihilated every one of its pairs), so
        selection, fairness, and the locked/eligible stages are unchanged.
        """
        for variant, sql in (
            ("strict_fifo", DISPATCH_STRICT_FIFO_SQL),
            ("round_robin", DISPATCH_ROUND_ROBIN_SQL),
        ):
            rendered = sql.format(schema="taskq")
            body = _cte_body(rendered, "per_actor_capacity")
            assert "CROSS JOIN LATERAL" in body, (
                f"{variant}: per_actor_capacity lost the correlated LATERAL "
                "probe - an EXISTS form is a semi-join the planner can "
                "execute as a hash over a whole-backlog Seq Scan"
            )
            assert "FROM unnest($1::text[]) AS u(q)" in body, (
                f"{variant}: the probe must fan out over the round's claimable "
                "queues (the pause-filtered params array)"
            )
            assert "COALESCE(j.queue_override, j.queue) = pq.queue_name" in body, (
                f"{variant}: one plain-equality probe per round queue on the "
                "effective route - a queue = ANY(...) array predicate cannot "
                "serve the ORDER BY that pins the index-ordered read"
            )
            assert "(j.queue_override IS NOT NULL OR NOT j.assignment_routed)" in body, (
                f"{variant}: the prefilter must count the row-routed population "
                "only, matching the row-routed partial index"
            )
            assert "ORDER BY j.priority DESC, j.scheduled_at, j.id" in body, (
                f"{variant}: the ORDER BY + LIMIT 1 pair is what makes the "
                "probe an index-ordered first-entry read"
            )
            assert "LIMIT 1" in body
            assert "j.status = 'pending'" in body, (
                f"{variant}: the prefilter must count only pending rows"
            )
            assert "ac.queue" not in body, (
                f"{variant}: the prefilter must not consult the actor's "
                "home queue - an enqueue(queue=...) override onto a "
                "subscribed queue must keep the actor probed"
            )

    def test_contains_vendor_derived_structural_patterns(self) -> None:
        """Verify essential structural patterns are present:
        - FOR UPDATE OF ... SKIP LOCKED for atomic row locking
        - DISTINCT ON for per-identity dedup and serialization
        - the WHERE-side concurrency gate (max_concurrent vs in_flight)
        - LATERAL per-actor subquery for bounded subset exploration
        - the id set finalized before the heap re-join, bounded by a
          parameterized LIMIT for depth-safe execution
        """
        rendered = DISPATCH_STRICT_FIFO_SQL.format(schema="taskq")
        assert "FOR UPDATE OF j2 SKIP LOCKED" in rendered
        assert "DISTINCT ON" in rendered
        assert "r.in_flight < ac.max_concurrent" in rendered
        assert "CROSS JOIN LATERAL" in rendered
        assert "top_ids AS (" in rendered
        assert "ranked AS MATERIALIZED (" in rendered


# ── DISPATCH_ROUND_ROBIN_SQL ──


class TestDispatchRoundRobinSql:
    def test_exists_and_is_string(self) -> None:
        assert isinstance(DISPATCH_ROUND_ROBIN_SQL, str)

    def test_is_valid_sql_not_todo_stub(self) -> None:
        assert "TODO" not in DISPATCH_ROUND_ROBIN_SQL

    def test_contains_fairness_rank(self) -> None:
        assert "fairness_rank" in DISPATCH_ROUND_ROBIN_SQL

    def test_contains_fairness_key_coalesce(self) -> None:
        assert "COALESCE(" in DISPATCH_ROUND_ROBIN_SQL
        assert "fairness_key" in DISPATCH_ROUND_ROBIN_SQL
        assert "__null__" in DISPATCH_ROUND_ROBIN_SQL

    def test_eligible_orders_by_fairness_rank(self) -> None:
        # In round-robin mode, fairness_rank must appear in ORDER BY of eligible
        # to interleave fairness_key cohorts before priority tiebreaking.
        eligible_body = _cte_body(DISPATCH_ROUND_ROBIN_SQL, "eligible")
        assert "fairness_rank" in eligible_body
        assert "ORDER BY" in eligible_body

    def test_no_initiative_or_ticket_id_embedded(self) -> None:
        assert re.search(r"\bI-M[0-9]+-[0-9]+\b", DISPATCH_ROUND_ROBIN_SQL) is None
        assert re.search(r"\bT-[0-9]{4}\b", DISPATCH_ROUND_ROBIN_SQL) is None

    def test_rr_keys_is_recursive_loose_index_scan(self) -> None:
        """The cohort enumeration must be the recursive row-compare walk,
        never a DISTINCT over the pending rows.

        PostgreSQL 18's B-tree Skip Scan does not replace this recursion:
        it serves equality/range quals that omit leading index columns,
        while `SELECT DISTINCT fairness_key` carries no such qual on that
        trailing key, so its DISTINCT node still reads every pending row
        of the pair - the depth-proportional read the depth pin
        (tests/test_dispatch_backlog_depth_bound.py) forbids. The
        recursion enumerates one cohort key per bounded index seek, so
        its work is proportional to the cohort COUNT, never to any
        cohort's depth. The strict `>` row comparison guarantees
        progress (each step strictly advances the (actor, queue, key)
        triple), so the recursion terminates on a finite key space
        without a NULL-sentinel guard.
        """
        rendered = DISPATCH_ROUND_ROBIN_SQL.format(schema="taskq")
        assert "WITH RECURSIVE params AS" in rendered
        rr_body = _cte_body(rendered, "rr_keys")
        assert "UNION ALL" in rr_body
        assert "> (cur.actor, cur.queue, cur.fkey)" in rr_body, (
            "each enumeration step must seek the next strictly-greater "
            "(actor, queue, cohort) triple via a row-compare Index Cond"
        )
        assert "COALESCE(j4.fairness_key, '__null__')" in rr_body, (
            "the walk must enumerate COALESCE-normalized keys so the NULL "
            "cohort is one probe like any other"
        )

    def test_rr_candidates_are_bounded_per_cohort_probes(self) -> None:
        """The round-robin lateral must probe each cohort with
        ORDER BY + LIMIT and run the fairness window over that bounded
        union - never a window over every due row of the pair.

        A window function cannot short-circuit: the shipped shape
        computed ROW_NUMBER over every due pending row and only then
        filtered fairness_rank <= residual * oversample, so the WindowAgg
        (and the scan feeding it) paid full backlog depth every round.
        Per-cohort top-k probes yield the identical
        surviving rows with identical ranks while the window's input is
        at most cohorts * residual * oversample rows per pair.
        """
        rendered = DISPATCH_ROUND_ROBIN_SQL.format(schema="taskq")
        candidates_body = _cte_body(rendered, "candidates")
        assert "FROM rr_keys k" in candidates_body
        assert "COALESCE(j2.fairness_key, '__null__') = ANY (ARRAY[k.fkey])" in candidates_body, (
            "the per-cohort probe must match the COALESCE-normalized key through "
            "the single-key ScalarArrayOp: plain equality shares an "
            "EquivalenceClass with the outer key, so the leading ORDER BY term "
            "drops out of the pathkeys and the narrower "
            "jobs_row_routed_actor_dispatch_idx wins at the cost of a post-index "
            "Filter over every other cohort. A bare IS NULL probe cannot share "
            "the keyed cohorts' path either, and IS NOT DISTINCT FROM never "
            "indexes"
        )
        assert (
            re.search(
                r"ORDER BY COALESCE\(j2\.fairness_key, '__null__'\),\s+"
                r"j2\.priority DESC, j2\.scheduled_at, j2\.id",
                candidates_body,
            )
            is not None
        ), (
            "the probe's ORDER BY must lead with the cohort expression, the "
            "index's third key column: it is what keeps the cohort term in the "
            "pathkeys beside the ScalarArrayOp, so "
            "jobs_row_routed_round_robin_probe_idx serves the order without a sort"
        )
        # The admission LIMIT carries the queue-cap headroom fold:
        # least(pac.residual, queue_cap_headroom) * $5, NULL
        # (no held cap bucket for the pair) leaves the residual alone.
        assert "LIMIT LEAST(" in candidates_body
        assert "SELECT qc.headroom FROM queue_cap_headroom qc" in candidates_body
        assert "pac.residual * $5::int" not in candidates_body
        # The fairness window sits inside the per-pair lateral, over the
        # bounded probe union - one partition per cohort of this
        # (actor, queue) pair, never a cross-pair merge of equal keys.
        assert "PARTITION BY COALESCE(c.fairness_key, '__null__')" in candidates_body
        assert "ROW_NUMBER() OVER (" in candidates_body


# ── dispatch_batch helper (unit test with fake connection) ──


class TestDispatchBatchUnit:
    @pytest.mark.asyncio
    async def test_calls_fetch_with_expected_arguments(self) -> None:
        captured_sql: str | None = None
        captured_args: tuple[object, ...] | None = None

        class _FakeConn:
            async def fetch(self, sql: str, *args: object) -> list[object]:
                nonlocal captured_sql, captured_args
                captured_sql = sql
                captured_args = args
                return [{"id": 1}, {"id": 2}]

        conn = _FakeConn()  # type: ignore[assignment] # Why: duck-typed fake; satisfies the fetch protocol but not asyncpg.Connection's full type
        worker_id = UUID("00000000-0000-0000-0000-000000000001")
        lock_lease = timedelta(seconds=30)
        rendered_sql = DISPATCH_STRICT_FIFO_SQL.format(schema="taskq")

        result = await dispatch_batch(
            conn,  # type: ignore[arg-type] # Why: duck-typed fake as above
            sql=rendered_sql,
            queues=["default", "critical"],
            limit_n=10,
            worker_id=worker_id,
            lock_lease=lock_lease,
        )

        assert captured_sql == rendered_sql
        assert captured_args is not None
        assert captured_args[0] == ["default", "critical"]
        assert captured_args[1] == 10
        assert captured_args[2] == worker_id
        assert captured_args[3] == lock_lease
        assert captured_args[4] == 2  # default oversample
        assert result == [{"id": 1}, {"id": 2}]

    @pytest.mark.asyncio
    async def test_returns_empty_list_when_no_rows(self) -> None:
        class _FakeConn:
            async def fetch(self, sql: str, *args: object) -> list[object]:
                return []

        conn = _FakeConn()  # type: ignore[assignment] # Why: duck-typed fake; satisfies the fetch protocol but not asyncpg.Connection's full type
        worker_id = UUID("00000000-0000-0000-0000-000000000001")
        lock_lease = timedelta(seconds=30)
        rendered_sql = DISPATCH_STRICT_FIFO_SQL.format(schema="taskq")

        result = await dispatch_batch(
            conn,  # type: ignore[arg-type] # Why: duck-typed fake as above
            sql=rendered_sql,
            queues=["default"],
            limit_n=5,
            worker_id=worker_id,
            lock_lease=lock_lease,
        )

        assert result == []
