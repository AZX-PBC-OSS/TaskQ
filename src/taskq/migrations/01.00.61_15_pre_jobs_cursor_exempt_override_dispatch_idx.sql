-- Cursor-exempt override dispatch access path for the strict-FIFO claim
-- cursor. Forward-only; there is no down migration. To revert, drop the
-- index. The literal "{schema}" token is substituted at apply time by the
-- migration runner.
--
-- WHY. The claim cursor bounds the strict-FIFO claim probes at the
-- worker's last successfully-claimed id, so a pending row whose id falls
-- below the cursor is invisible until the jitter reset forgets it. Two
-- override populations re-enter pending with ids that predate their
-- target queue's live cursor: pinned re-pends (a retry of an
-- assignment_routed row whose queue_override survives the re-pend) and
-- rows retargeted onto a queue by retarget_queue_overrides (or placed by
-- a low-level caller carrying a queue_override different from the
-- placement label). Both would strand for a whole reset window. The
-- cursor-rendered claim statements union a second, disjoint (id <
-- cursor) probe over exactly this population, and this partial index
-- serves that probe: the bare (actor, queue_override, priority DESC,
-- scheduled_at, id) key lets both leading columns bind as Index Conds
-- with zero heap queue filtering.
--
-- The predicate deliberately EXCLUDES the fresh explicit-queue client
-- shape (queue_override = queue AND NOT assignment_routed), the hot
-- producer path: those rows stay inside the cursor-bounded row-routed
-- arm, keeping the claim cursor's MVCC dead-tuple protection covering
-- the population that actually churns. The index therefore stays near
-- empty on a standard fleet and only fills as retries, retargets, and
-- mismatched low-level placements produce exempt rows. The predicate
-- must stay verbatim-identical to
-- taskq.backend._sql_fragments.cursor_exempt_override_predicate_sql, or
-- the planner cannot prove the partial index applies.
--
-- LOCK SCOPE. CREATE INDEX CONCURRENTLY takes only ShareUpdateExclusive
-- on "{schema}".jobs: reads and writes proceed while the index builds.
-- The no-transaction directive is required for the concurrent form; the
-- file is a single statement, so a failed build leaves only an INVALID
-- index the runner's preflight drops and rebuilds. TimescaleDB
-- hypertables and partitioned tables reject CONCURRENTLY, so the
-- blocking fallback opts a converted table into a lock-bounded
-- transactional build.
--
-- Revert DDL (vanilla PostgreSQL):
--   DROP INDEX CONCURRENTLY IF EXISTS "{schema}".jobs_cursor_exempt_override_dispatch_idx;
-- Revert DDL (converted TimescaleDB hypertable):
--   DROP INDEX IF EXISTS "{schema}".jobs_cursor_exempt_override_dispatch_idx;
-- taskq:no-transaction
-- taskq:hypertable-fallback=blocking

CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_cursor_exempt_override_dispatch_idx
    ON "{schema}".jobs (actor, queue_override, priority DESC, scheduled_at, id)
    WHERE status = 'pending'
      AND queue_override IS NOT NULL
      AND (assignment_routed OR queue_override <> queue);
