"""The ONE current-claim association core (the ruling's N-8a renderer).

Every current-claim lookup — the operator cancel, the fail-closed peer
cancel, and the §5.4 non-drainage fence — resolves a job's CURRENT
ledger claim through this exact association, never a second spelling:

    ledger.job_id = job.id
    AND ledger.claim_epoch = job.claim_epoch
    AND ledger.step_key = job.step_key
    AND ledger.map_index IS NOT DISTINCT FROM job.map_index
    AND ledger.status IN (<the caller's status domain>)
    AND NOT EXISTS (        -- THE STRICT SINGLE-ROW ASSOCIATION
        SELECT 1 FROM {schema}.wf_step_ledger AS newer
        WHERE newer.job_id = job.id
          AND newer.claim_epoch = job.claim_epoch
          AND newer.step_key = job.step_key
          AND newer.map_index IS NOT DISTINCT FROM job.map_index
          AND newer.status IN (<the caller's status domain>)
          AND (newer.attempt, newer.updated_at, newer.id)
            > (ledger.attempt, ledger.updated_at, ledger.id)
    )

The core carries NO attempt comparison as an ASSOCIATION leg (a
non-consuming release refunds the job's displayed ordinal below the
recorded claim's attempt while the current epoch stands — an
attempt-equality leg resolves zero rows and unfences the current claim)
and no park-metadata test (the epoch already identifies the current
claim across every refund representation). The epoch identifies the
current physical claim generation; the step and null-safe map legs
exclude inner ``ctx.substep``/loop-iteration rows and map siblings that
share the job and epoch (a substep's key is ``<job id>[.iter<n>]/<name>``,
which no node key can equal, so the exclusion holds by construction —
#743). No ``COALESCE`` sentinel and no job-wide or
flow-wide match is permitted.

THE STRICT SINGLE-ROW ASSOCIATION (round-4 NEW-6) — the single-row
property is a property of THIS SQL, never a caller protocol: the
ledger's own unique arbiter ``(flow_id, step_key, COALESCE(map_index,
-1), attempt, claim_epoch)`` makes same-job/same-epoch/same-step/
same-map rows with DIFFERENT attempts physically distinct rows, so the
four association legs alone can admit two of them and one job winner
would write two fences and two events. The maximality probe admits
exactly one row per job: the tie-break is deterministic and total — the
HIGHEST attempt, then the LATEST ``updated_at``, then the HIGHEST ``id``
(the claim's own generation order, ending in the primary key so no tie
survives). The probe is scoped to the caller's status domain, so a
higher-attempt TERMINAL row outside the domain can never veto the live
row inside it (terminal history must not unfence a current claim).
Because ``id`` is the primary key the comparison is a strict total
order, so exactly one associated row survives per job in every estate.

The catalog cannot call Python (the migration's SQL function inlines
this core), so a parity control proves the function's inline spelling
matches this renderer's output — the shared truth, never a third policy.

WHY THE FENCE IS ITS OWN STATEMENT (`fence_current_claim_sql`). A
caller that terminalises a row reads the association in the SAME
statement and therefore in the same snapshot — but a statement's
snapshot is taken when it starts, and EPQ refreshes only the row it
locked, never another table. A claim row that commits while the caller
waits for the job row's lock is therefore INVISIBLE to that statement's
``wf_step_ledger`` read even though ``RETURNING`` reports the epoch the
wait handed it: the fence then matches nothing and a terminal job is
left beside a live claim. Substituting a fresher ledger alias cannot
fix this — no single statement can read a row that committed after its
snapshot. The law is: the association's JOB side must be a row the
transaction already owns (locked by an earlier statement), and the
LEDGER side must be read by a statement whose snapshot follows that
win. That is what this renderer emits: the caller terminalises first,
then runs this statement with the won ids, in the same transaction.
Every current-claim fence on the CLIENT side goes through it: the node
cancel (``api/_sql_runner.cancel_run_nodes``), the fail-closed peer
cascade (``engine._resolve_failed_parent``), and the §5.4
non-drainage refusal (``_emit.fence_not_draining_parked_sources``). The
in-statement association above remains the shape for reads (the
operator's audit detail) and for each disposition's FIRST fence — the
one decided from the winner's own snapshot, which is also what keeps
the audit event's ``claim_attempt`` — while this statement covers what
that snapshot could not see, exactly once per winner.

WHY THE MAINTENANCE SEAT NEEDS NO SECOND STATEMENT. The PL/pgSQL
``fence_not_draining_parked`` function (01.00.42_01) keeps its flip and
fence in one statement, but its fenceable shape is created only by
``EMIT_BACKPRESSURE_PARK_SQL``: that statement's CTEs move the job to its
exact scheduled park and its current ledger claim to ``awaited`` in one
atomic commit. A maintenance snapshot old enough to predate that commit
selects no park; a snapshot that selects the park also sees its claim.
Once parked, the attempt-entry guard refuses a new outer claim, and the
deliberately unconditional reiteration claims carry different step keys.
No production interleaving can therefore commit a newly matching claim
after the function's snapshot while it waits for the park row. The
atomic job-plus-claim park is the invariant to preserve.
"""

from __future__ import annotations

from typing import Final

__all__ = ["current_claim_join", "fence_current_claim_sql"]

# ruff: noqa: S608  # Why: the rendered fragment is module-constant text — the aliases and the fixed status vocabulary are our own call-site constants, never caller input; every value is $-bound by the caller's statement.

#: The ledger table the maximality probe re-queries. The token survives
#: the module-constant assembly and is substituted by the shared render
#: pass with the caller's validated schema (the render's own contract).
_LEDGER_TABLE: Final[str] = "{schema}.wf_step_ledger"


def _core(job_alias: str, ledger_alias: str) -> str:
    """The four association legs, no policy — the shared identity itself."""
    job, ledger = job_alias, ledger_alias
    return (
        f"{ledger}.job_id = {job}.id"
        f" AND {ledger}.claim_epoch = {job}.claim_epoch"
        f" AND {ledger}.step_key = {job}.step_key"
        f" AND {ledger}.map_index IS NOT DISTINCT FROM {job}.map_index"
    )


def current_claim_join(job_alias: str, ledger_alias: str, status_domain: tuple[str, ...]) -> str:
    """Render the current-claim association with the caller's own aliases
    and status domain. Neutral leaf SQL: no parameters, no policy — the
    caller's statement owns its capture and its fence (the exact ledger
    ``id`` + pre-update ``updated_at``); this renderer owns the identity
    legs, the domain's one spelling, and the strict single-row
    maximality."""
    if not status_domain:
        raise ValueError("the current-claim association requires a status domain")
    job, ledger = job_alias, ledger_alias
    statuses = ", ".join(f"'{status}'" for status in status_domain)
    domain = f"{ledger}.status IN ({statuses})"
    return (
        f"{_core(job, ledger)}\n"
        f"      AND {domain}\n"
        f"      AND NOT EXISTS (\n"
        f"          SELECT 1 FROM {_LEDGER_TABLE} AS newer\n"
        f"          WHERE {_core(job, 'newer')}\n"
        f"            AND newer.status IN ({statuses})\n"
        f"            AND (newer.attempt, newer.updated_at, newer.id)\n"
        f"              > ({ledger}.attempt, {ledger}.updated_at, {ledger}.id)\n"
        f"      )"
    )


#: The post-win fence's body. ``$1`` is the won terminal job ids
#: (``uuid[]``), ``$2`` the disposition's error class. The job side is
#: ``jobs`` as this transaction left it — the caller's earlier statement
#: holds those row locks, so no writer can move ``claim_epoch``/``status``
#: under the read — and the ledger side is read by THIS statement, whose
#: READ COMMITTED snapshot follows the win (see the module docstring).
_FENCE_TEMPLATE: Final[str] = """\
WITH won AS (
    -- The caller's won terminal rows.
    SELECT j.id, j.claim_epoch, j.step_key, j.map_index
    FROM {schema}.jobs AS j
    WHERE j.id = ANY($1::uuid[])
      AND j.status = '{won_status}'
), current_claim AS (
    -- THE ONE DECISION PER WINNER (the duplicate-attempt estate's law).
    -- The winner statement already fenced the current claim it could see;
    -- re-deciding over the wider post-win snapshot would fence that
    -- generation's NEXT sibling attempt, and the strict single-row
    -- maximality is a property of ONE decision.
    --
    -- The test is the maximality probe's own total order (attempt, then
    -- updated_at, then id), never a coarse "this epoch has a fence"
    -- check: a claim row that committed after the winner's snapshot is
    -- INVISIBLE to it, so it fences the highest attempt IT could see and
    -- a later, higher attempt at the same epoch is the live claim that
    -- still needs this statement. A fenced row at or above the candidate
    -- means the winner's decision already covered this generation (the
    -- candidate is an older sibling); a fenced row BELOW it means the
    -- candidate is newer than anything the winner saw, and it is fenced
    -- here.
    SELECT w.id AS job_id, l.id AS ledger_id, l.updated_at AS claimed_at
    FROM won AS w
    JOIN {schema}.wf_step_ledger AS l
      ON {current_claim_join}
    WHERE NOT EXISTS (
        SELECT 1 FROM {schema}.wf_step_ledger AS done
        WHERE done.job_id = w.id
          AND done.claim_epoch = w.claim_epoch
          AND done.step_key = w.step_key
          AND done.map_index IS NOT DISTINCT FROM w.map_index
          AND done.status = 'fenced'
          AND (done.attempt, done.updated_at, done.id)
            >= (l.attempt, l.updated_at, l.id)
    )
)
-- The exact writer fence, unchanged in what it touches: ONLY the
-- associated current row (its own id + the instant this statement read)
-- becomes 'fenced'; older epochs, sibling ctx.substep rows, map siblings,
-- and terminal history are byte-for-byte untouched. A second run of this
-- statement is a no-op: the row is no longer in the caller's status
-- domain.
UPDATE {schema}.wf_step_ledger AS l
SET status = 'fenced', error_class = $2,
    updated_at = clock_timestamp()
FROM current_claim AS c
WHERE l.id = c.ledger_id
  AND l.updated_at = c.claimed_at
RETURNING l.id
"""


def fence_current_claim_sql(
    status_domain: tuple[str, ...], *, won_status: str = "cancelled"
) -> str:
    """Render the post-win current-claim fence for one disposition.

    Run it AFTER the statement that terminalised the rows, with those
    winner ids, in the same transaction: the fence is then decided by a
    snapshot that contains every claim committed before the win.
    ``status_domain`` is the caller's own nonterminal claim vocabulary;
    ``won_status`` is the terminal state the winner statement left those
    rows in (the guard is belt-and-braces — the caller still holds their
    row locks, so the value cannot have moved under this read)."""
    if not status_domain:
        raise ValueError("the current-claim fence requires a status domain")
    return _FENCE_TEMPLATE.replace("{won_status}", won_status).replace(
        "{current_claim_join}", current_claim_join("w", "l", status_domain)
    )
