-- The root-tree progress stream's descendant-liveness access path.
-- Forward-only; there is no down migration. To revert, drop the index. The
-- literal "{schema}" token is substituted at apply time by the migration
-- runner.
--
-- WHY. Root-tree progress streaming must decide whether a root's tree still
-- owes work before it may close, and it asks that question on the initial
-- connect, on every root or child terminal transition, and on its periodic
-- reconciliation. The question is one existence check over a single tree's
-- non-terminal descendants. Neither shipped index answers it: the bare
-- metadata GIN index returns the tree's terminal history too and cannot
-- exclude it without a heap filter, while the status-partial indexes are
-- keyed by queue/actor and would walk every live job in the estate. This
-- partial B-tree keys exactly the population the read asks about - hot rows
-- carrying a root marker that have not finished - so the equality is an
-- index condition, LIMIT 1 stops at the first entry, and the cost is
-- bounded by the live tree rather than by terminal history or the live
-- backlog. jobs_archive is not in scope: archived rows are terminal.
--
-- WHY THE EXPRESSION IS PLAIN TEXT WITH A BYTE-LENGTH GUARD. The index
-- extracts (metadata->>'root_job_id') without a ::uuid cast, so an
-- unparseable legacy value cannot fail the build (or the read). But text
-- alone is not enough: the key was not reserved on older releases, so a
-- pre-lineage row can carry an arbitrary string under it, and a B-tree entry
-- larger than 2704 bytes makes CREATE INDEX CONCURRENTLY fail for every
-- retry. Real lineage values are always a 36-character UUID rendered as
-- text, so the predicate indexes only that byte length; oversized and
-- otherwise non-lineage strings stay out of the index and can never block
-- the build. The query spells the identical extraction and byte length, so
-- the planner matches the index expression byte-for-byte; a change to either
-- side must change both.
--
-- WHY THE PREDICATE IS REPEATED IN THE QUERY. A partial index serves a query
-- only when the planner can prove the query's quals imply its predicate, so
-- has_active_descendants in src/taskq/backend/_sql_templates.py repeats all
-- three conjuncts (the marker existence check, the byte length, and the same
-- active-status list). The byte-length conjunct is redundant for the read's
-- result - a value equal to a 36-byte job id is itself 36 bytes - and exists
-- so the planner can prove the partial index applies.
--
-- LOCK SCOPE. CREATE INDEX CONCURRENTLY takes only ShareUpdateExclusive on
-- "jobs": reads and writes proceed while the index builds. The
-- no-transaction directive is required for the concurrent form; the file is
-- a single statement, so a failure leaves only an INVALID index, which the
-- runner's name-keyed preflight drops and rebuilds on the next run.
-- TimescaleDB hypertables and native partitioned tables reject
-- CONCURRENTLY, so the blocking fallback opts them into a lock-bounded
-- transactional build.
--
-- Revert DDL:
--   DROP INDEX CONCURRENTLY IF EXISTS "{schema}".jobs_active_root_descendants_idx;
-- taskq:no-transaction
-- taskq:hypertable-fallback=blocking

CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_active_root_descendants_idx
    ON "{schema}".jobs ((metadata->>'root_job_id'))
    WHERE status IN ('pending', 'scheduled', 'running')
      AND metadata ? 'root_job_id'
      AND octet_length(metadata->>'root_job_id') = 36;
