-- Formal dead-letter queue storage: the episode table and its partial
-- indexes. Forward-only; there is no down migration. To revert, restore from
-- backup. The literal "{schema}" token is substituted at apply time by the
-- migration runner.
--
-- WHAT AN ENTRY IS
-- ----------------
-- One row per unresolved terminal failure episode. It is a REFERENCE, not a
-- copy: the job's payload, error text, and result stay in "{schema}".jobs
-- (with jobs_archive as the fallback tier), so there is exactly one source of
-- truth for job data and no payload duplication on a busy queue.
--
-- A "second episode" is a new row: the entry trigger closes the previous one
-- as source_reopened when the source leaves failed/crashed, and the next
-- failure opens a fresh row with a fresh uuidv7 id.
--
-- WHY A PLAIN ROWSTORE TABLE
-- --------------------------
-- Deliberately NOT a Timescale hypertable: timescale.enable_hypertables
-- converts a fixed set (job_events, jobs_archive, job_attempts_archive) and
-- this table is excluded by omission. It is operator-worked state, not a
-- high-volume append stream, and the closed-episode prune deletes it in
-- bounded batches.
--
-- LOCK SCOPE
-- ----------
-- CREATE TABLE and each CREATE INDEX take their own locks on a brand-new
-- relation; nothing here touches or scans "{schema}".jobs or
-- "{schema}".jobs_archive. The whole file runs in the migration runner's
-- single transaction, so the new table and its indexes become visible
-- together.
--
-- INDEX SHAPE
-- -----------
-- Every working index is partial on state = 'open' (zero bytes once the queue
-- is healthy) and carries the exact keyset order the read uses:
-- (entered_at DESC, dead_letter_id DESC). The actor/queue/error variants lead
-- with their filter column and continue in the same order, so a filtered open
-- page is served by one index without a sort. The closed-episode prune reads
-- (closed_at) WHERE state <> 'open'.

CREATE TABLE "{schema}".dead_letter_entries (
    dead_letter_id      uuid PRIMARY KEY DEFAULT pg_catalog.uuidv7(),
    source_job_id       uuid NOT NULL,
    source_attempt      smallint NOT NULL,
    source_finished_at  timestamptz,
    actor               text NOT NULL,
    queue               text NOT NULL,
    error_class         text,
    original_status     "{schema}".job_status NOT NULL,
    dlq_reason          text NOT NULL,
    owner_kind          text NOT NULL DEFAULT 'vanilla',
    flow_id             text,
    step_key            text,
    has_batch_id        boolean NOT NULL DEFAULT false,
    entered_at          timestamptz NOT NULL DEFAULT pg_catalog.clock_timestamp(),
    state               text NOT NULL DEFAULT 'open',
    request_id          uuid,
    redriven_job_id     uuid UNIQUE,
    closed_at           timestamptz,
    closed_by           text,
    close_reason        text,
    CONSTRAINT dead_letter_entries_owner_kind_check
        CHECK (owner_kind IN ('vanilla', 'workflow_node')),
    CONSTRAINT dead_letter_entries_state_check
        CHECK (state IN ('open', 'redriven', 'discarded', 'source_reopened')),
    CONSTRAINT dead_letter_entries_reason_check
        CHECK (dlq_reason IN (
            'poison', 'deadline_exceeded', 'crashed',
            'non_retryable', 'retries_exhausted', 'failed'
        ))
);

COMMENT ON TABLE "{schema}".dead_letter_entries IS
    'Unresolved terminal-failure episodes (the formal dead-letter queue). A row references the source job by id and duplicates no payload, traceback, or result: read those from jobs with jobs_archive as the fallback tier.';

COMMENT ON COLUMN "{schema}".dead_letter_entries.state IS
    'Episode lifecycle: open (live), redriven (a fresh clone exists), discarded (operator closed it), source_reopened (the source row was retried, written automatically by the exit trigger).';

COMMENT ON COLUMN "{schema}".dead_letter_entries.owner_kind IS
    'vanilla rows may be redriven through the DLQ surface; workflow_node rows are retried through the workflow engine so their ledger claim and run state stay coherent.';

-- One open episode per source job. The inference clause on the entry
-- trigger's ON CONFLICT repeats this predicate EXACTLY.
CREATE UNIQUE INDEX dead_letter_entries_open_source_uniq
    ON "{schema}".dead_letter_entries (source_job_id)
    WHERE state = 'open';

-- The unfiltered open page: newest first, keyset-ordered.
CREATE INDEX dead_letter_entries_open_entered_idx
    ON "{schema}".dead_letter_entries (entered_at DESC, dead_letter_id DESC)
    WHERE state = 'open';

-- The actor-filtered open page, continuing in the page order.
CREATE INDEX dead_letter_entries_open_actor_idx
    ON "{schema}".dead_letter_entries (actor, entered_at DESC, dead_letter_id DESC)
    WHERE state = 'open';

-- The queue-filtered open page, continuing in the page order.
CREATE INDEX dead_letter_entries_open_queue_idx
    ON "{schema}".dead_letter_entries (queue, entered_at DESC, dead_letter_id DESC)
    WHERE state = 'open';

-- The error-class-filtered open page, continuing in the page order.
CREATE INDEX dead_letter_entries_open_error_idx
    ON "{schema}".dead_letter_entries (error_class, entered_at DESC, dead_letter_id DESC)
    WHERE state = 'open';

-- The closed-episode prune: bounded, oldest-closed first. Open entries are
-- never age-deleted, so the predicate excludes them.
CREATE INDEX dead_letter_entries_closed_prune_idx
    ON "{schema}".dead_letter_entries (closed_at)
    WHERE state <> 'open';
