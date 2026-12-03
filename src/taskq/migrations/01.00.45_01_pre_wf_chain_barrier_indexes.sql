-- The chain-barrier statements' access paths. Forward-only index-only file;
-- there is no down migration. To revert, drop the indexes. The literal
-- "{schema}" token is substituted at apply time by the migration runner.
--
-- WHY. A chain barrier arms on a pending row that waits for its streaming
-- source to finish emitting and for every emitted record's chain branch to
-- reach a terminal state. Four partial indexes serve the whole barrier life
-- cycle:
--
-- * jobs_wf_chain_barrier_idx finds a run's ARMED barriers from the jobs
--   side: the reactive probe after a chain branch finalizes. The population
--   is one pending row per run that declares a barrier, so the scan is
--   O(armed barriers), never O(live workflow rows). The metadata containment
--   predicate is the same one the create stamps
--   (blocking_reason = 'chain_barrier'), so the planner proves the partial
--   predicate from the probe's own clause and the index is the only path.
--
-- * jobs_wf_chain_barrier_walk_idx is the same population in id order, for
--   the crash healer's estate-wide walk. The walk seeks strictly past a
--   persisted cursor, so id must be the index's leading (and only) key: an
--   index led by the flow uuid cannot answer a global ORDER BY id without
--   sorting the whole armed population, which is precisely the unbounded
--   per-pass read the cursor exists to avoid. INCLUDE created_at also serves
--   the sampler's exact count and MIN(created_at) without heap fetches; UUID
--   order is not an age ordering across independently clocked workers.
--
-- * jobs_wf_active_step_idx answers "does this run still have a live row for
--   any of these chain step keys?" during the barrier's drain tail. The key
--   is (flow uuid, step_key, id) so a probe over a set of step keys is one
--   index seek per key, and the id column lets the backward
--   ORDER BY id DESC LIMIT 1 scan start at the newest row instead of
--   walking past the run's terminal (dead) history. The partial predicate
--   names the live statuses and requires the step key and flow link the
--   probe filters on, so terminal rows are never in the index at all.
--
-- * jobs_wf_static_step_idx resolves a STATIC workflow node from its run and
--   step key: the barrier's chain source (the streaming gate, whose terminal
--   verdict the settle reads) and the summary body's cursor row. Neither is
--   live-status bounded — the interesting source has SUCCEEDED, which
--   jobs_wf_active_step_idx excludes — and jobs_wf_flow_nodes_idx
--   ((flow uuid, status)) cannot order by id. Without this index the
--   backward ORDER BY id DESC LIMIT 1 falls to a backward walk of
--   jobs_pkey, discarding every newer estate row per candidate barrier. The
--   map_index IS NULL clause is an index-only access path, never a size
--   claim: a chain_source is always a static graph node, so emitted chain and
--   map children (map_index NOT NULL) are excluded by construction — but
--   every retained static workflow node of every run (roots, ordinary steps,
--   barriers) is in the index, so it grows with run history like the rest of
--   the estate.
--
-- LOCK SCOPE. Plain CREATE INDEX inside the runner's per-file transaction:
-- each build takes a SHARE lock on "jobs" (reads proceed, writes queue for
-- the build's duration) and all are held to COMMIT. The files that build a
-- transactional index must not co-transact with anything touching another
-- table, so this file holds nothing but the builds. There are no ALTER
-- TABLE statements here: the indexes are pure additions over existing
-- columns, so no row is rewritten and no column or constraint changes.
-- Re-running the file is idempotent (IF NOT EXISTS).
--
-- The reactive probe's required keys are exactly these: the armed-barrier
-- probe filters on the flow uuid plus the barrier marker, the healer's walk
-- on the marker alone in id order, the drain-tail probe on the flow uuid
-- plus the chain's step keys, and the source/cursor probes on the flow uuid
-- plus one static step key. All are read on the finalize path of a chain
-- branch (and on the source's own finalization) or by one bounded sweep arm,
-- which is why they are narrow partial indexes keyed to the armed shape or
-- the static-node shape rather than extensions of the existing flow-node
-- index.

CREATE INDEX IF NOT EXISTS jobs_wf_chain_barrier_idx
    ON "{schema}".jobs (((metadata->>'flow_id')::uuid), id)
    WHERE status = 'pending'
      AND deps_pending > 0
      AND metadata @> '{{"blocking_reason": "chain_barrier"}}'::jsonb;

CREATE INDEX IF NOT EXISTS jobs_wf_chain_barrier_walk_idx
    ON "{schema}".jobs (id) INCLUDE (created_at)
    WHERE status = 'pending'
      AND deps_pending > 0
      AND metadata @> '{{"blocking_reason": "chain_barrier"}}'::jsonb;

CREATE INDEX IF NOT EXISTS jobs_wf_active_step_idx
    ON "{schema}".jobs (((metadata->>'flow_id')::uuid), step_key, id)
    WHERE status IN ('pending', 'scheduled', 'running')
      AND step_key IS NOT NULL
      AND metadata ? 'flow_id';

CREATE INDEX IF NOT EXISTS jobs_wf_static_step_idx
    ON "{schema}".jobs (((metadata->>'flow_id')::uuid), step_key, id)
    WHERE map_index IS NULL
      AND step_key IS NOT NULL
      AND metadata ? 'flow_id';
