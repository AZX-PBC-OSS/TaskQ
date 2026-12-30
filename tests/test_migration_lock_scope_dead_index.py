"""The assignment-routed marker round's lock-scope split, the dead
probe index pair's removal, and the unrouted probe indexes.

Three pin families:

1. Structural (no PG): the restructured round's discovery order and
   transactional mode are pinned through the real migration runner. The
   per-file statement composition is stated in each migration's header
   and owned by review; the applied schema and planner behaviour are
   proven below rather than inferred from SQL text. The dead pair
   (01.00.11_01's create + 01.00.12_05:post's drop of
   ``jobs_repended_probe_idx``, referenced by no code at HEAD) is gone
   from the bundled set entirely.

2. Schema equivalence (PG): the consumer upgrade path (a ledger at the
   pinned-consumer baseline, the bundled set ends at 01.00.05_01,
   applying every pending migration, pre phase then post, exactly the
   gated one-shot ``apply_pending_locked`` deploy shape) reaches the
   same final ``jobs``/``jobs_archive`` inventory as a fresh full apply:
   identical index definitions, identical columns, identical
   constraints, identical ledger keys. The end state itself is pinned by
   name so the restructure cannot silently drop or reshape a structure
   the frozen files below it declare.

3. Plan oracles (PG): the measurement shape (re-pended rows ahead
   of producer-placed rows on the same (actor, queue)): the production
   candidates laterals' probes ride the widened row-routed partial
   indexes, whose predicate excludes unpinned re-pended rows instead of
   walking that tail as a post-scan Filter.
"""

# ruff: noqa: S608  # Why: every f-string SQL below interpolates only this module's own throwaway schema identifier (built from new_base62, validated by the migration runner's _IDENT_RE) or renders a module SQL constant; all values are $n-bound.

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

import asyncpg
import pytest

from taskq import migrate as migrate_mod
from taskq._ids import new_base62, new_uuid
from taskq.backend._dispatch_sql import (
    _REPENDED_ROUND_ROBIN_LATERAL,  # pyright: ignore[reportPrivateUsage]  # Why: the round-robin arm's re-pended twin keeps plain cohort equality; pinning the production constant, not a copy.
    _ROUND_ROBIN_CANDIDATES_LATERAL,  # pyright: ignore[reportPrivateUsage]  # Why: pinning the production lateral, not a copy; a copy could drift from the SQL that actually runs.
    _STRICT_FIFO_CANDIDATES_LATERAL,  # pyright: ignore[reportPrivateUsage]  # Why: same as above - the static shape pins read the template fragment.
    _STRICT_FIFO_CANDIDATES_LATERAL_PLAIN,  # pyright: ignore[reportPrivateUsage]  # Why: the live-planner pins must EXPLAIN the text production dispatches (the hole resolved as the plain render resolves it), never the template's raw hole.
    _WF_EXEC_CAPABLE_CTE,  # pyright: ignore[reportPrivateUsage]  # Why: the laterals reference the capability CTE by name — the wrapper composes the production constant verbatim (a literalized stand-in would let the pin's plan drift from the production one).
    DISPATCH_ROUND_ROBIN_SQL,
    DISPATCH_STRICT_FIFO_SQL,
)
from taskq.constants import (
    _IDENT_RE,  # pyright: ignore[reportPrivateUsage]  # Why: reusing the canonical identifier regex rather than redefining it.
)

# ── 1. Structural pins: the split, and the dead pair's removal ─────────────

_MARKER_ROUND_KEYS = (
    "01.00.12_05:pre",  # columns only
    "01.00.12_07:pre",  # backfill only
    "01.00.12_08:pre",  # assignment-routed probe indexes only
    "01.00.12_09:pre",  # unrouted probe indexes only
)


def test_dead_probe_index_pair_is_gone_from_the_bundled_set() -> None:
    """01.00.11_01's create and 01.00.12_05:post's drop of
    jobs_repended_probe_idx are removed: no code at HEAD reads that
    predicate, so the pair only made every upgrade pay one write-blocking
    full-table build for an index nothing uses."""
    keys = {m.key for m in migrate_mod.discover()}
    assert "01.00.11_01:pre" not in keys
    assert "01.00.12_05:post" not in keys, (
        "the drop file went with the create file: keeping the post alone "
        "would fail every apply with a DROP of an index that no longer exists"
    )
    filenames = {m.filename for m in migrate_mod.discover()}
    assert not any("repended" in name for name in filenames), filenames


def test_marker_round_files_apply_in_dependency_order() -> None:
    """The marker round's four files apply in dependency order (columns
    before the backfill that writes the column, backfill before the
    probe indexes that read the flag), with the pre-existing
    01.00.12_06 tag indexes untouched between them."""
    keys = [m.key for m in migrate_mod.discover()]
    positions = [keys.index(k) for k in _MARKER_ROUND_KEYS]
    assert positions == sorted(positions), f"marker-round files out of order: {keys}"
    tag_idx = keys.index("01.00.12_06:pre")
    assert positions[0] < tag_idx < positions[1], (
        "the pre-existing 01.00.12_06 must stay between the columns file "
        "and the backfill (renumbering it was deliberately avoided)"
    )


def test_row_routed_dispatch_arms_use_the_override_predicate_and_fairness_key() -> None:
    """Both production dispatch arms select the row-routed population by
    its shared predicate and effective queue, and round-robin addresses
    the cohort through the same COALESCE expression the planner exercises
    below. The live catalog and EXPLAIN pins prove the installed indexes
    serve those queries; no migration text is read."""
    for lateral in (_STRICT_FIFO_CANDIDATES_LATERAL, _ROUND_ROBIN_CANDIDATES_LATERAL):
        assert "AND (j2.queue_override IS NOT NULL OR NOT j2.assignment_routed)" in lateral
        assert "COALESCE(j2.queue_override, j2.queue) = sq.queue_name" in lateral
        assert "AND j2.status = 'pending'" in lateral
    assert (
        "COALESCE(j2.fairness_key, '__null__') = ANY (ARRAY[k.fkey])"
        in _ROUND_ROBIN_CANDIDATES_LATERAL
    )
    assert "ORDER BY COALESCE(j2.fairness_key, '__null__')," in _ROUND_ROBIN_CANDIDATES_LATERAL
    # The assignment-routed twin keeps plain equality: it has no competing
    # ordered index to collapse onto, so it stays an estimate comparison
    # priced by migration 01.00.22_01's expression statistics.
    assert "COALESCE(j2.fairness_key, '__null__') = tk.fkey" in _REPENDED_ROUND_ROBIN_LATERAL
    assert (
        "AND (j2.assignment_routed AND j2.queue_override IS NULL)" in _REPENDED_ROUND_ROBIN_LATERAL
    )


def test_marker_round_files_stay_transactional() -> None:
    """The split must not drift into the no-transaction CONCURRENTLY form:
    the runner's advisory-lock deadlock doctrine (01.00.09_01's
    derivation) keeps every bundled index build a transactional plain
    CREATE INDEX, and per-file rollback is what makes the split's
    re-run-on-failure story safe."""
    by_key = {m.key: m for m in migrate_mod.discover()}
    for key in _MARKER_ROUND_KEYS:
        assert by_key[key].use_transaction, key


# ── 2. Schema equivalence: consumer path vs fresh install ──────────────────

# The pinned end-state index inventory of ``jobs``: every index the frozen
# and unchanged migration files below the marker round declare, plus the
# marker round's own four (12_08/12_09) and every index a later round adds
# (cited per entry), plus the primary key. Derived from the files, not from a
# live apply, so agreement between this list and the database is the proof the
# restructure changed only structure.
_PINNED_JOBS_INDEXES: frozenset[str] = frozenset(
    {
        # 01.00.00_01 (jobs_idempotency_key_uniq is dropped by 01.00.03_01:post,
        # jobs_actor_fairness_dispatch_idx by 01.00.09_01:post)
        "jobs_pkey",
        "jobs_dispatch_idx",
        "jobs_actor_dispatch_idx",
        "jobs_scheduled_wake_idx",
        "jobs_running_lock_expires_idx",
        "jobs_schedule_to_close_idx",
        "jobs_identity_active_idx",
        # 01.00.15_01 (pre): the unique-preflight probe's index over every
        # status, serving caller-configured unique_states that fold
        # terminal states into the dedup answer.
        "jobs_identity_status_idx",
        "jobs_singleton_uniq",
        "jobs_actor_running_idx",
        # 01.00.00_01's jobs_actor_pending_idx is DROPPED by 01.00.44_02:
        # (actor) over the same active-status predicate as 01.00.06_01's
        # (actor, id) key was strictly redundant, and the consolidated key
        # serves every former reader (the max_pending count included) as a
        # leading-column prefix.
        "jobs_finished_at_idx",
        "jobs_metadata_gin_idx",
        "jobs_cancel_requested_idx",
        "jobs_locked_by_worker_running_idx",
        "jobs_result_expires_at_idx",
        "jobs_tags_gin_idx",
        # 01.00.03_01:pre
        "jobs_idempotency_scope_key_uniq",
        # 01.00.06_01
        "jobs_queue_active_idx",
        "jobs_actor_active_id_idx",
        # 01.00.09_01
        "jobs_round_robin_probe_idx",
        # 01.00.10_01
        "jobs_running_heartbeat_deadline_idx",
        # 01.00.12_06
        "jobs_tags_active_gin_idx",
        "jobs_tags_cancellable_running_gin_idx",
        # 01.00.12_08: the marker probe was retired by the 01.00.61_07 post
        # drop; the move-backlog drain index stays.
        "jobs_actor_queue_backlog_idx",
        # 01.00.12_09 and 01.00.13_02: the producer-placed dispatch indexes
        # were retired by the 01.00.61_04/05/06 post drops.
        # 01.00.13_03
        "jobs_batch_open_members_idx",
        # 01.00.20_01 (pre): the /history seam walk's expression index,
        # the COALESCE ceiling the page's ORDER BY and keyset cursor
        # compare; see the migration's header for the per-page full-sort
        # it removes.
        "jobs_seam_idx",
        # 01.00.23_01 (LIB-2): the fan-out ledger's partial index —
        # pending/scheduled children only, parent_id is not NULL.
        "jobs_parent_pending_idx",
        # 01.00.24 (pre): the workflow round's three jobs indexes, all
        # partial on workflow rows (the sweep's lock-first join-wait walk;
        # the fire arm's join-wait probe — deliberately without
        # deps_pending > 0: the firable row's cache was just reconciled
        # to 0 by the rederive in the same transaction; the
        # children-by-parent walk).
        "jobs_wf_join_wait_idx",
        "jobs_wf_join_fire_probe_idx",
        "jobs_wf_children_idx",
        # 01.00.26_02 (pre): the flow-link index rebuilt on the read shape —
        # the expression carries the same uuid cast every flow-scoped read
        # carries, and the partial names the index's true population
        # (workflow rows only: metadata ? 'flow_id'). Measured at the 220k-row
        # fleet (40 runs x 500 nodes, VACUUMed): the grouped rollup read one
        # 500-node run in 21.2 ms on 01.00.26_01's raw-text shape (linear in
        # the fleet table), 0.12 ms on this one — O(the run's node count).
        # The pin's update is the commit that changed the index estate;
        # the lock-scope discipline itself stays proven below (the dead
        # probe index absent, the marker predicates named, both paths).
        "jobs_wf_flow_nodes_idx",
        # 01.00.42_01 (folded PRE): the exact-park partial index — the
        # marker-keyed (flow uuid, created_at, id) probe/candidate/sweep
        # access path (the estate-waiter index it replaces was never
        # published on the binding base).
        "jobs_wf_emit_park_idx",
        # 01.00.43_01 (pre): root-only partial covering index
        # (status, finished_at) INCLUDE (id) WHERE step_key = '__flow__'
        # serving the retention prune candidate window's held-root CTE
        # without scanning the live workflow population or crossing
        # jit_above_cost.
        "jobs_wf_root_retention_idx",
        # 01.00.45_01.._04 (pre): the chain barrier's four partial indexes,
        # one build per file — the armed-barrier probe's marker-keyed
        # (flow uuid, id) lookup, the
        # crash healer's id-ordered walk of that same population (the walk
        # seeks past a persisted cursor, so id must lead), the drain-tail
        # live-step probe's (flow uuid, step_key, id) backward scan, and the
        # static-node probe that resolves a chain source (or the cursor row)
        # without walking jobs_pkey across newer estate rows. All are
        # index-only additions (no ALTER TABLE).
        "jobs_wf_chain_barrier_idx",
        "jobs_wf_chain_barrier_walk_idx",
        "jobs_wf_active_step_idx",
        "jobs_wf_static_step_idx",
        # 01.00.46_01.._04 (pre): the producer-edge indexes, one build per
        # file — the bounded active-run count's root-only
        # (idempotency_scope) walk, the windowed-dedupe preflight's
        # (idempotency_scope, identity_key, created_at DESC, id) covering
        # range scan, the unsettled terminal-hook root probe's
        # (finished_at, id) window, and that same population keyed
        # (status, finished_at, id) for the backlog sampler's per-status
        # slices. All are index-only additions (no ALTER TABLE) and are empty
        # for vanilla jobs and workflow step nodes.
        "jobs_wf_active_roots_scope_idx",
        "jobs_wf_root_identity_idx",
        "jobs_wf_on_terminal_pending_idx",
        "jobs_wf_on_terminal_pending_status_idx",
        # 01.00.51_01 (pre): the admin live tab's exact-match error_class
        # access path — (error_class, created_at DESC, id DESC) over the
        # rows that carry an error class, matching the tab's default order.
        "jobs_error_class_created_idx",
        # 01.00.51_05 (pre): the /history walk's live-branch error_class
        # seam access path — (error_class, COALESCE(finished_at, ceiling),
        # created_at, id) over the rows that carry an error class, the
        # walk's own ordering with the class leading.
        "jobs_error_class_seam_idx",
        # 01.00.54_01 (pre): the root-tree liveness read's partial index —
        # (metadata->>'root_job_id') over hot rows that carry a root marker
        # and have not finished, so an existence check is bounded by the
        # live tree instead of terminal history or the estate's live backlog.
        "jobs_active_root_descendants_idx",
        # 01.00.59_02 (pre), from
        # src/taskq/migrations/01.00.59_02_pre_jobs_active_cron_schedule_idx.sql:
        # the cron overlap preflight's active-job partial expression index on
        # ((metadata->>'cron_schedule_id'), id) over rows that are pending,
        # scheduled, or running and carry a 36-byte schedule id, so the
        # ORDER BY id LIMIT 1 probe stops at the oldest blocker without a
        # sort or a terminal-history scan.
        "jobs_active_cron_schedule_idx",
        # 01.00.61 (pre): the override-aware routing and retirement family,
        # one concurrent build per file: the three row-routed access paths
        # (override rows plus producer-placed rows keyed by
        # COALESCE(queue_override, queue)), the narrowed assignment-routed
        # unpinned probe, the all-statuses override retarget lookup, the
        # unpinned move-backlog drain, the queue-and-provenance backlog
        # access for bounded status counts, the queue-keyed running access
        # path the admin queue-detail listing's running tab seeks, the
        # cursor-exempt override probe the strict-FIFO claim cursor's
        # disjoint union arm rides, and the status-keyed override probe
        # the bounded retirement-status read rides. The four legacy
        # dispatch indexes are dropped by the 01.00.61_04/05/06/07
        # post-phase files.
        "jobs_row_routed_actor_dispatch_idx",
        "jobs_row_routed_round_robin_probe_idx",
        "jobs_row_routed_queue_actor_dispatch_idx",
        "jobs_assignment_routed_unpinned_probe_idx",
        "jobs_queue_override_retarget_idx",
        "jobs_unpinned_actor_queue_backlog_idx",
        "jobs_queue_running_idx",
        "jobs_unpinned_queue_backlog_idx",
        "jobs_cursor_exempt_override_dispatch_idx",
        "jobs_queue_override_status_idx",
        "jobs_unpinned_queue_running_idx",
    }
)
_PINNED_JOBS_ARCHIVE_INDEXES: frozenset[str] = frozenset(
    {
        "jobs_archive_pkey",
        "jobs_archive_expire_at_idx",
        "jobs_archive_finished_at_idx",
        "jobs_archive_tags_gin_idx",
        # 01.00.20_01 (pre): the archive branch's copy of the /history
        # seam index; the archive is the branch whose size the walk used
        # to sort in full on every page turn.
        "jobs_archive_seam_idx",
        # 01.00.21_01 (pre): the archive tab's own keyset page index
        # (finished_at desc nulls last, id desc) — the ordering no
        # earlier index served, the pathology benchmarks/archive_scale.py
        # red-proved (every page sorted the whole archive).
        "jobs_archive_page_idx",
        # 01.00.51_02 (pre): the archive tab's exact-match error_class
        # access path — (error_class, finished_at DESC NULLS LAST, id DESC)
        # over the rows that carry an error class, continuing in the tab's
        # page order without a Sort.
        "jobs_archive_error_class_finished_idx",
        # 01.00.51_06 (pre): the /history walk's archive-branch error_class
        # seam access path — the same COALESCE-leading key as _05, over the
        # archive's error-classified rows.
        "jobs_archive_error_class_seam_idx",
        # 01.00.56_01 (pre): the failure-history window's access path,
        # (status, finished_at), the same access shape the live table's
        # jobs_finished_at_idx gives its branch of the union, so a windowed
        # failed/crashed count is an index-only two-branch range seek.
        "jobs_archive_status_finished_at_idx",
        # 01.00.60_01 (pre): the batch lookup archive probe's partial
        # expression index on ((metadata->>'batch_id')) over rows that carry a
        # 36-byte batch id, so the default hot-miss probe seeks the retained
        # archive instead of sequentially scanning it.
        "jobs_archive_batch_id_idx",
    }
)

# The bundled set of the pinned-consumer baseline (bd30c1b): everything
# through 01.00.05_01 is already in the upgrading fleet's ledger, and the
# rest is what the one-shot migrate applies.
_CONSUMER_BASELINE_TARGET = "01.00.05_01"


async def _drop_schema(conn: asyncpg.Connection, schema: str) -> None:
    await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')


async def _index_inventory(conn: asyncpg.Connection, schema: str, table: str) -> dict[str, str]:
    """{index name: pg_get_indexdef} for every index on *table*.

    The schema's own name is normalized out of the rendered definition
    (pg_get_indexdef qualifies enum literals with it, e.g.
    ``'pending'::{schema}.job_status``), so two schemas' inventories are
    comparable.
    """
    rows = await conn.fetch(
        """
        SELECT c.relname, pg_get_indexdef(c.oid) AS def
        FROM pg_index i
        JOIN pg_class c ON c.oid = i.indexrelid
        JOIN pg_class t ON t.oid = i.indrelid
        JOIN pg_namespace n ON n.oid = t.relnamespace
        WHERE n.nspname = $1 AND t.relname = $2
        ORDER BY c.relname
        """,
        schema,
        table,
    )
    return {r["relname"]: str(r["def"]).replace(f"{schema}.", "<schema>.") for r in rows}


async def _column_names(conn: asyncpg.Connection, schema: str, table: str) -> list[str]:
    rows = await conn.fetch(
        """
        SELECT column_name FROM information_schema.columns
        WHERE table_schema = $1 AND table_name = $2
        ORDER BY ordinal_position
        """,
        schema,
        table,
    )
    return [str(r["column_name"]) for r in rows]


async def _check_constraints(conn: asyncpg.Connection, schema: str, table: str) -> list[str]:
    rows = await conn.fetch(
        """
        SELECT con.conname, pg_get_constraintdef(con.oid) AS def
        FROM pg_constraint con
        JOIN pg_class t ON t.oid = con.conrelid
        JOIN pg_namespace n ON n.oid = t.relnamespace
        WHERE n.nspname = $1 AND t.relname = $2
        ORDER BY con.conname
        """,
        schema,
        table,
    )
    return [f"{r['conname']}: {r['def']!s}".replace(f"{schema}.", "<schema>.") for r in rows]


@pytest.mark.integration
async def test_consumer_upgrade_path_reaches_the_pinned_end_state(pg_dsn: str) -> None:
    """A ledger at the pinned-consumer baseline, upgraded by the one-shot
    gated deploy shape (pre phase, then post), ends on EXACTLY the fresh
    install's schema: same index definitions, columns, constraints and
    ledger keys, the restructure is invisible to taskq_migrate state and
    to any fresh install (the adversarial review: restructuring must be
    end-state-preserving; the dead pair and new indexes are the only
    sanctioned deltas, both pinned by name here)."""
    fresh = f"mig_eq_fresh_{new_base62()}".lower()
    upgraded = f"mig_eq_up_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, fresh)
        await _drop_schema(conn, upgraded)

        # Path A: fresh install, one full apply.
        await migrate_mod.apply_pending(conn, schema=fresh)

        # Path B: the consumer path, the baseline ledger first...
        baseline = await migrate_mod.apply_pending(
            conn, schema=upgraded, target=_CONSUMER_BASELINE_TARGET
        )
        assert "01.00.03_01:post" in [m.key for m in baseline], (
            "the baseline must include the released post-phase drop, as a "
            "long-running fleet's ledger does"
        )
        # ...then the gated one-shot upgrade: pre phase, then post.
        await migrate_mod.apply_pending(conn, schema=upgraded, phase="pre")
        await migrate_mod.apply_pending(conn, schema=upgraded, phase="post")

        for table in ("jobs", "jobs_archive"):
            inv_a = await _index_inventory(conn, fresh, table)
            inv_b = await _index_inventory(conn, upgraded, table)
            assert inv_a == inv_b, (
                f"{table}: the consumer upgrade path diverged from a fresh "
                f"install:\nfresh only: {set(inv_a) - set(inv_b)}\n"
                f"upgraded only: {set(inv_b) - set(inv_a)}\n"
                + "\n".join(
                    f"{k}:\n  fresh:     {inv_a[k]}\n  upgraded: {inv_b[k]}"
                    for k in sorted(set(inv_a) & set(inv_b))
                    if inv_a[k] != inv_b[k]
                )
            )
            cols_a = await _column_names(conn, fresh, table)
            cols_b = await _column_names(conn, upgraded, table)
            assert cols_a == cols_b, f"{table} columns diverged: {cols_a} vs {cols_b}"
            cons_a = await _check_constraints(conn, fresh, table)
            cons_b = await _check_constraints(conn, upgraded, table)
            assert cons_a == cons_b, f"{table} constraints diverged"

        # The end state is pinned by name: the restructured round's own
        # indexes are here, the dead probe index is not, and nothing the
        # older files declare went missing on either path.
        for schema, pinned in (
            (fresh, _PINNED_JOBS_INDEXES),
            (upgraded, _PINNED_JOBS_INDEXES),
        ):
            names = set(await _index_inventory(conn, schema, "jobs"))
            assert names == pinned, (
                f"jobs index inventory drifted from the pinned end state "
                f"(missing: {pinned - names}, unexpected: {names - pinned})"
            )
        for schema in (fresh, upgraded):
            archive_names = set(await _index_inventory(conn, schema, "jobs_archive"))
            assert archive_names == _PINNED_JOBS_ARCHIVE_INDEXES, archive_names

        # Every index is valid (no interrupted-build debris) and the dead
        # probe index is absent by name on both paths. The 01.00.61 post
        # drops retire only the four legacy dispatch indexes, leaving the
        # move-backlog index intact.
        assert await migrate_mod.list_invalid_indexes(conn, fresh) == []
        assert await migrate_mod.list_invalid_indexes(conn, upgraded) == []
        legacy_dispatch_indexes = (
            "jobs_unrouted_actor_dispatch_idx",
            "jobs_unrouted_round_robin_probe_idx",
            "jobs_queue_actor_dispatch_idx",
            "jobs_assignment_routed_probe_idx",
        )
        for schema in (fresh, upgraded):
            inv = await _index_inventory(conn, schema, "jobs")
            assert "jobs_repended_probe_idx" not in inv
            for name in legacy_dispatch_indexes:
                assert name not in inv, f"{schema}.{name} survived the post-phase drop"
            assert "jobs_actor_queue_backlog_idx" in inv
            for name in (
                "jobs_row_routed_actor_dispatch_idx",
                "jobs_row_routed_round_robin_probe_idx",
                "jobs_row_routed_queue_actor_dispatch_idx",
            ):
                assert "COALESCE(queue_override, queue)" in inv[name], (
                    f"{schema}.{name} lost its effective queue key: {inv[name]}"
                )
                assert (
                    "queue_override IS NOT NULL" in inv[name]
                    and "NOT assignment_routed" in inv[name]
                ), f"{schema}.{name} lost its row-routed predicate: {inv[name]}"
            assert "queue_override IS NULL" in inv["jobs_assignment_routed_unpinned_probe_idx"], (
                f"{schema}: unpinned probe lost its predicate: {inv}"
            )

        # Ledger identity: both paths record the same full key set, and
        # the dead pair's keys appear on neither.
        ledger_a = set(await migrate_mod.list_applied(conn, fresh))
        ledger_b = set(await migrate_mod.list_applied(conn, upgraded))
        assert ledger_a == ledger_b, f"ledger keys diverged: {ledger_a ^ ledger_b}"
        assert "01.00.11_01:pre" not in ledger_b
        assert all(key in ledger_b for key in _MARKER_ROUND_KEYS)
        assert all(f"01.00.61_0{i}:post" in ledger_b for i in (4, 5, 6, 7))
    finally:
        await _drop_schema(conn, fresh)
        await _drop_schema(conn, upgraded)
        await conn.close()


# ── 3. Plan oracles: the label-routed probes never walk re-pended rows ─────

# The measurement shape: re-pended pending rows ahead of the
# producer-placed rows in the probes' (priority desc, ...) order on the
# same (actor, queue), so the pending-only twins' ordered scans must walk
# them all before reaching an admissible row.
_REPEND_ROWS = 20_000
_PRODUCER_ROWS = 2_000


@pytest.fixture(scope="module")
async def mixed_population_schema(pg_dsn: str) -> Any:
    """Throwaway schema, migrations applied, bulk-seeded with the mixed
    population, then ANALYZEd so the planner's partial-index size
    estimates reflect the 10:1 re-pend skew."""
    schema = f"unrouted_oracle_{new_base62()}".lower()
    assert _IDENT_RE.match(schema)
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await migrate_mod.apply_pending(conn, schema=schema)
        await conn.execute(
            f'INSERT INTO "{schema}".actor_config (actor, queue) '
            "VALUES ('unrouted_probe', 'default')"
        )
        now = datetime.now(UTC)

        def _rows(count: int, routed: bool, priority: int) -> list[tuple[Any, ...]]:
            return [
                (
                    new_uuid(),
                    "unrouted_probe",
                    "default",
                    '{"v": 1}',
                    "pending",
                    priority,
                    now - timedelta(minutes=1),
                    3,
                    "transient",
                    routed,
                )
                for _ in range(count)
            ]

        columns = [
            "id",
            "actor",
            "queue",
            "payload",
            "status",
            "priority",
            "scheduled_at",
            "max_attempts",
            "retry_kind",
            "assignment_routed",
        ]
        await conn.copy_records_to_table(
            "jobs",
            schema_name=schema,
            columns=columns,
            records=_rows(_REPEND_ROWS, True, 100),
        )
        await conn.copy_records_to_table(
            "jobs",
            schema_name=schema,
            columns=columns,
            records=_rows(_PRODUCER_ROWS, False, 1),
        )
        await conn.execute(f'ANALYZE "{schema}".jobs')
        yield schema
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


def _params_wrapper(lateral: str, schema: str, *, rr_keys: bool) -> str:
    """Wrap a production candidates lateral with literalized outer
    producers (the same doctrine as tests/test_sweepaudit_dispatch_bound.py):
    only the outer CTE names the lateral references are replaced, the
    lateral itself is rendered verbatim, and the five typed parameters are
    bound exactly as the real statement binds them. ``rr_keys`` (the
    round-robin lateral's cohort enumeration, which the recursive original
    cannot be correlated) is literalized to the one seeded cohort.
    ``queue_cap_headroom`` and ``partition_headroom`` are literalized as
    empty relations (the uncapped-pair, unheld-partition shape this pin has
    always exercised): the laterals' scalar probes and left joins yield NULL
    headroom from those empty relations, LEAST ignores it, and the residual
    bound is untouched.

    The capability CTE (``_WF_EXEC_CAPABLE_CTE``) is composed VERBATIM
    between ``params`` and the rest: the production laterals reference
    ``wf_exec_capable`` by name (the execution fence's data leg), so a
    wrapper that omitted it fails to prepare  — and one
    the wrapper literalized would let the pin's plan drift from the
    production one (the constant's own comment states the law).
    """
    ctes = [
        "params AS (SELECT $1::text[] AS queues, $2::int AS limit_n, "
        "$3::uuid AS worker_id, $4::interval AS lock_lease, $5::int AS oversample)"
    ]
    # The capability CTE's body carries the {schema} token (the
    # schema-independent render form) and a trailing comma (the production
    # template composes it between ctes) — render it, then strip the
    # trailing comma the join would double.
    ctes.append(_WF_EXEC_CAPABLE_CTE.format(schema=schema).rstrip().rstrip(","))
    if rr_keys:
        ctes.append(
            "rr_keys (actor, queue, fkey) AS (VALUES ('unrouted_probe'::text, "
            "'default'::text, '__null__'::text))"
        )
    ctes.append(
        "queue_cap_headroom AS (SELECT NULL::text AS actor, "
        "NULL::text AS queue, NULL::bigint AS headroom WHERE false)"
    )
    if rr_keys:
        ctes.append(
            "partition_headroom AS (SELECT NULL::text AS bucket_name, "
            "NULL::bigint AS headroom WHERE false)"
        )
    return (
        "WITH "
        + ", ".join(ctes)
        + " SELECT * FROM (SELECT 'unrouted_probe'::text AS actor, 10::int AS residual) pac "
        "CROSS JOIN LATERAL (VALUES ('default'::text)) AS sq(queue_name) "
        f"CROSS JOIN LATERAL ({lateral.format(schema=schema)}) j"
    )


async def _explain_analyze(conn: asyncpg.Connection, sql: str, *params: object) -> str:
    rows = await conn.fetch(f"EXPLAIN (ANALYZE, BUFFERS) {sql}", *params)
    return "\n".join(r["QUERY PLAN"] for r in rows)


async def _explain(conn: asyncpg.Connection, sql: str, *params: object) -> str:
    rows = await conn.fetch(f"EXPLAIN (BUFFERS) {sql}", *params)
    return "\n".join(r["QUERY PLAN"] for r in rows)


@pytest.mark.integration
async def test_strict_fifo_lateral_probe_rides_the_row_routed_index(
    pg_dsn: str, mixed_population_schema: str
) -> None:
    """EXPLAIN ANALYZE the production strict-FIFO candidates lateral over
    the shape: the probe must ride jobs_row_routed_actor_dispatch_idx
    (the row-routed predicate is in the index predicate), so not one
    unpinned re-pended row is visited, the unwidened index would walk all
    _REPEND_ROWS of them as "Rows Removed by Filter" before the first
    admissible row."""
    conn = await asyncpg.connect(pg_dsn)
    try:
        plan = await _explain_analyze(
            conn,
            _params_wrapper(
                # The plain render's fragment, not the raw template: the
                # fragment carries the claim-cursor hole, and a raw hole
                # in an EXPLAIN is a PostgresSyntaxError (the CI red this
                # constant exists to fix).
                _STRICT_FIFO_CANDIDATES_LATERAL_PLAIN,
                mixed_population_schema,
                rr_keys=False,
            ),
            ["default"],
            10,
            new_uuid(),
            timedelta(seconds=30),
            2,
        )
        assert "jobs_row_routed_actor_dispatch_idx" in plan, (
            f"the strict-FIFO probe must ride the row-routed partial index:\n{plan}"
        )
        assert "Rows Removed by Filter" not in plan, (
            "the probe walked rows it cannot admit: the row-routed predicate "
            "must be the index predicate, not a post-scan Filter:\n"
            f"{plan}"
        )
    finally:
        await conn.close()


@pytest.mark.integration
async def test_round_robin_lateral_probe_rides_the_row_routed_index(
    pg_dsn: str, mixed_population_schema: str
) -> None:
    """Same oracle for the round-robin candidates lateral (rr_keys
    literalized to the one seeded cohort): the probe must ride
    jobs_row_routed_round_robin_probe_idx, visit no unpinned re-pended row,
    and discard none of the cohort it seeks.

    This lateral's cohort qual is the single-key ScalarArrayOp and its
    ORDER BY leads with the cohort expression, which is what keeps the
    cohort term in the pathkeys and the narrower
    jobs_row_routed_actor_dispatch_idx (priority-descending, no cohort
    column) out of the running at every scale. The deep-backlog skew
    regime that motivates the form is pinned separately by
    tests/test_dispatch_backlog_depth_bound.py's skewed-cohort oracle."""
    conn = await asyncpg.connect(pg_dsn)
    try:
        plan = await _explain_analyze(
            conn,
            _params_wrapper(_ROUND_ROBIN_CANDIDATES_LATERAL, mixed_population_schema, rr_keys=True),
            ["default"],
            10,
            new_uuid(),
            timedelta(seconds=30),
            2,
        )
        assert "jobs_row_routed_round_robin_probe_idx" in plan, (
            f"the round-robin probe must ride the cohort-keyed row-routed index:\n{plan}"
        )
        assert "Rows Removed by Filter" not in plan, (
            "the probe walked rows it cannot admit: the row-routed predicate "
            "must be the index predicate, not a post-scan Filter:\n"
            f"{plan}"
        )
    finally:
        await conn.close()


@pytest.mark.integration
async def test_full_dispatch_statements_pick_up_the_row_routed_indexes(
    pg_dsn: str, mixed_population_schema: str
) -> None:
    """EXPLAIN (no ANALYZE: the statements are UPDATEs) both production
    dispatch statements end to end: the marker-partial indexes appear in
    the plans, so the arms the laterals feed (capped and uncapped alike)
    inherit the depth bound."""
    conn = await asyncpg.connect(pg_dsn)
    try:
        for label, sql, expected in (
            ("strict_fifo", DISPATCH_STRICT_FIFO_SQL, "jobs_row_routed_actor_dispatch_idx"),
            ("round_robin", DISPATCH_ROUND_ROBIN_SQL, "jobs_row_routed_round_robin_probe_idx"),
        ):
            plan = await _explain(
                conn,
                sql.format(schema=mixed_population_schema),
                ["default"],
                10,
                new_uuid(),
                timedelta(seconds=30),
                2,
            )
            assert expected in plan, (
                f"{label}: the production statement's label-routed arm must "
                f"ride {expected}:\n{plan}"
            )
    finally:
        await conn.close()
