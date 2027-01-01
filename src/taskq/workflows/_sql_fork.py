"""Workflow fork statements.

Every statement renders through the shared schema-validated substitution and
binds all caller values positionally. The source snapshot feeds both the
pre-transaction plan validation and the in-transaction fingerprint re-check;
the seeded insert writes a terminal row without touching the step ledger or
attempt history, and the pending insert reuses the static-node shape.
"""

from __future__ import annotations

from dataclasses import dataclass
from functools import lru_cache
from typing import Final

from taskq._sql_render import render as shared_render
from taskq.constants import require_schema
from taskq.workflows._sql_finalize import FORK_EDGES_SQL, STATIC_NODES_INSERT_SQL

__all__ = ["ForkSql", "fork_sql"]

_SQL_CACHE_SIZE: Final[int] = 32

_SOURCE_ROOT_TEMPLATE: Final[str] = """\
SELECT id, status::text AS status, metadata, payload, required_worker_schema, finished_at,
       md5(payload::text) AS payload_md5, md5(metadata::text) AS metadata_md5
FROM {schema}.jobs
WHERE id = $1 AND step_key = '__flow__'
"""

_SOURCE_ROOT_LOCK_TEMPLATE: Final[str] = _SOURCE_ROOT_TEMPLATE + "FOR SHARE\n"

# The preflight reads metadata and size columns only, so the row/byte plan
# budget is enforced before any result is detoasted or transferred. Modern
# rows (result_size_bytes IS NOT NULL) never touch j.result; legacy NULL-size
# rows fall back to octet_length(j.result::text) (the exact uncompressed
# byte length, deliberately not pg_column_size, whose compressed TOAST
# accounting would under-report and defeat the byte budget), but ONLY for
# rows the fork will actually copy (the $2 copied keys, plus exit-skip rows
# whose skip source is already copied and which _preserve_copied_exit_skips
# can therefore promote after the preflight), so a pending or overridden
# legacy row outside that candidate set is never detoasted. The
# run-diff's targeted legacy-size resolution splices RESULT_SIZE_BYTES_SQL
# (the ungated original) so that feature keeps charging every explicit
# target; both fork reads splice this copied-gated form so the preflight and
# locked fingerprint stay byte-identical.
_FORK_RESULT_SIZE_BYTES_SQL: Final[str] = """\
CASE WHEN j.result_size_bytes IS NOT NULL THEN j.result_size_bytes
     WHEN j.result IS NULL THEN NULL
     WHEN j.step_key = ANY($2::text[])
          OR (j.metadata->'wf_skip'->>'cause' = 'exit'
              AND j.metadata->'wf_skip'->>'source' = ANY($2::text[]))
          THEN octet_length(j.result::text)
     ELSE NULL END AS result_size_bytes"""

# Exact uncompressed payload size for rows in the copied prefix (and exit-skip
# rows whose skip source is copied), matching the copied-prefix gate above so
# the preflight enforces the byte budget on copied payloads before the write
# transaction detoasts or transfers copy_payload under FOR SHARE.
_FORK_PAYLOAD_SIZE_BYTES_SQL: Final[str] = """\
CASE WHEN j.payload IS NULL THEN NULL
     WHEN j.step_key = ANY($2::text[])
          OR (j.metadata->'wf_skip'->>'cause' = 'exit'
              AND j.metadata->'wf_skip'->>'source' = ANY($2::text[]))
          THEN octet_length(j.payload::text)
     ELSE NULL END AS payload_size_bytes"""

#: Ungated effective result-size fragment shared by targeted run-diff and
#: step-I/O legacy-size reads (unlike ``_FORK_RESULT_SIZE_BYTES_SQL``, it
#: resolves every row named in the caller's targeted ID list).
RESULT_SIZE_BYTES_SQL: Final[str] = """\
CASE WHEN j.result_size_bytes IS NOT NULL THEN j.result_size_bytes
     WHEN j.result IS NULL THEN NULL
     ELSE octet_length(j.result::text) END AS result_size_bytes"""

_SOURCE_NODE_PREFLIGHT_TEMPLATE: Final[str] = """\
SELECT j.id, j.step_key, j.status::text AS status, j.attempt,
       __result_size_bytes__,
       __payload_size_bytes__,
       j.result_expires_at,
       (j.result IS NULL) AS result_missing,
       (j.result_expires_at IS NOT NULL AND j.result_expires_at <= clock_timestamp())
           AS result_expired,
       md5(j.metadata::text) AS metadata_md5,
       j.code_version,
       (j.metadata ? 'wf_collect_truncated') AS result_truncated,
       j.metadata
FROM {schema}.jobs j
WHERE (j.metadata->>'flow_id')::uuid = $1::uuid
  AND j.metadata ? 'flow_id'
  AND j.step_key = ANY($3::text[])
  AND j.map_index IS NULL
ORDER BY j.step_key
"""

# The locked snapshot runs once inside the write transaction, after preflight
# validation has passed and the finalized copied prefix is known ($2, which
# includes every preserved exit-skip row). It projects the same metadata,
# result_size_bytes/payload_size_bytes expressions, and truncation flag as the
# preflight so the two fingerprints always agree, and reads the full
# payload/result only for the copied prefix. Truncation folds two signals into
# one boolean: the best-effort wf_collect_truncated receipt (modern rows), and
# a JSONB top-level key probe for legacy rows whose receipt was lost, so no
# copied result is ever JSON-decoded in Python inside the FOR SHARE lock.
_SOURCE_NODE_SNAPSHOT_TEMPLATE: Final[str] = """\
SELECT j.id, j.step_key, j.status::text AS status, j.attempt,
       __result_size_bytes__,
       __payload_size_bytes__,
       j.result_expires_at,
       (j.result IS NULL) AS result_missing,
       (j.result_expires_at IS NOT NULL AND j.result_expires_at <= clock_timestamp())
           AS result_expired,
       md5(j.metadata::text) AS metadata_md5,
       j.code_version,
       CASE WHEN j.metadata ? 'wf_collect_truncated' THEN TRUE
            WHEN j.step_key = ANY($2::text[]) AND j.result IS NOT NULL
                 THEN (jsonb_typeof(j.result) = 'object' AND j.result ? '__truncated__')
            ELSE FALSE END AS result_truncated,
       CASE WHEN j.step_key = ANY($2::text[]) THEN j.result ELSE NULL END AS copy_result,
       CASE WHEN j.step_key = ANY($2::text[]) THEN j.payload ELSE NULL END AS copy_payload,
       j.metadata
FROM {schema}.jobs j
WHERE (j.metadata->>'flow_id')::uuid = $1::uuid
  AND j.metadata ? 'flow_id'
  AND j.step_key = ANY($3::text[])
  AND j.map_index IS NULL
ORDER BY j.step_key
"""

_EXISTING_ROOT_BY_KEY_TEMPLATE: Final[str] = """\
SELECT id, status::text AS status, required_worker_schema, metadata
FROM {schema}.jobs
WHERE idempotency_scope = $1 AND idempotency_key = $2
"""

_EXISTING_ROOT_BY_ID_TEMPLATE: Final[str] = """\
SELECT id, status::text AS status, required_worker_schema, metadata
FROM {schema}.jobs
WHERE id = $1 AND step_key = '__flow__'
"""

_EXISTING_SEEDED_STEPS_TEMPLATE: Final[str] = """\
SELECT step_key
FROM {schema}.jobs
WHERE (metadata->>'flow_id')::uuid = $1::uuid
  AND metadata ? 'flow_id'
  AND metadata ? 'wf_fork_seed'
  AND step_key = ANY($2::text[])
  AND map_index IS NULL
ORDER BY step_key
"""

# Seeded rows (copied and overridden) are terminal succeeded rows with zero
# attempts, no started instant, and provenance on metadata.wf_fork_seed. The
# result expiry is recomputed from the row's cohort TTL at fork time rather
# than copied from the source row. A copied row preserves the source's
# code_version (the result was produced by that code); an overridden row
# leaves it NULL (the value is operator-supplied, not code-produced).
_SEEDED_NODES_INSERT_TEMPLATE: Final[str] = """\
INSERT INTO {schema}.jobs
    (id, actor, queue, payload, status, attempt, max_attempts, retry_kind,
     step_key, deps_pending, started_at, finished_at, result, result_size_bytes,
     result_expires_at, parent_id, metadata, idempotency_scope, idempotency_key, priority,
     start_to_close, fairness_key, required_worker_schema, retry_base_seconds,
     retry_cap_seconds, retry_backoff, retry_jitter, code_version)
SELECT r.id, r.actor, r.queue, r.payload, 'succeeded'::"{schema}".job_status, 0,
       r.max_attempts, r.retry_kind, r.step_key, 0, NULL, clock_timestamp(),
       r.result, r.result_size_bytes,
       CASE WHEN ac.result_ttl IS NOT NULL
            THEN clock_timestamp() + ac.result_ttl * interval '1 second'
            ELSE NULL END,
       r.parent_id, r.metadata, r.idempotency_scope, r.idempotency_key, r.priority,
       r.start_to_close, r.fairness_key, r.required_worker_schema,
       r.retry_base_seconds, r.retry_cap_seconds, r.retry_backoff, r.retry_jitter,
       r.code_version
FROM unnest(
    $1::uuid[], $2::text[], $3::text[], $4::text[]::jsonb[], $5::smallint[], $6::text[],
    $7::text[], $8::text[]::jsonb[], $9::text[], $10::text[], $11::smallint[],
    $12::interval[], $13::text[], $14::integer[], $15::double precision[],
    $16::double precision[], $17::text[], $18::double precision[], $19::text[]::jsonb[],
    $20::int[], $21::uuid[], $22::text[]
) AS r(
    id, actor, queue, payload, max_attempts, retry_kind, step_key, metadata,
    idempotency_scope, idempotency_key, priority, start_to_close, fairness_key,
    required_worker_schema, retry_base_seconds, retry_cap_seconds,
    retry_backoff, retry_jitter, result, result_size_bytes, parent_id,
    code_version
)
LEFT JOIN {schema}.actor_config AS ac ON ac.actor = r.actor
"""

_ROOT_START_TEMPLATE: Final[str] = """\
UPDATE {schema}.jobs SET status = 'running' WHERE id = $1 AND status = 'pending'
"""


@dataclass(frozen=True, slots=True)
class ForkSql:
    """Rendered fork statements for one validated schema."""

    source_root: str
    source_root_lock: str
    source_node_preflight: str
    source_node_snapshot: str
    existing_root_by_key: str
    existing_root_by_id: str
    existing_seeded_steps: str
    seeded_nodes_insert: str
    pending_nodes_insert: str
    edges_insert: str
    root_start: str


_RESULT_SIZE_SUBS: Final[tuple[tuple[str, str], ...]] = (
    ("__result_size_bytes__", _FORK_RESULT_SIZE_BYTES_SQL),
    ("__payload_size_bytes__", _FORK_PAYLOAD_SIZE_BYTES_SQL),
)


def _render_fork_sql(schema: str) -> ForkSql:
    require_schema(schema)
    return ForkSql(
        source_root=shared_render(_SOURCE_ROOT_TEMPLATE, schema),
        source_root_lock=shared_render(_SOURCE_ROOT_LOCK_TEMPLATE, schema),
        source_node_preflight=shared_render(
            _SOURCE_NODE_PREFLIGHT_TEMPLATE, schema, subs=_RESULT_SIZE_SUBS
        ),
        source_node_snapshot=shared_render(
            _SOURCE_NODE_SNAPSHOT_TEMPLATE, schema, subs=_RESULT_SIZE_SUBS
        ),
        existing_root_by_key=shared_render(_EXISTING_ROOT_BY_KEY_TEMPLATE, schema),
        existing_root_by_id=shared_render(_EXISTING_ROOT_BY_ID_TEMPLATE, schema),
        existing_seeded_steps=shared_render(_EXISTING_SEEDED_STEPS_TEMPLATE, schema),
        seeded_nodes_insert=shared_render(_SEEDED_NODES_INSERT_TEMPLATE, schema),
        pending_nodes_insert=shared_render(STATIC_NODES_INSERT_SQL, schema),
        edges_insert=shared_render(FORK_EDGES_SQL, schema),
        root_start=shared_render(_ROOT_START_TEMPLATE, schema),
    )


@lru_cache(maxsize=_SQL_CACHE_SIZE)
def fork_sql(schema: str) -> ForkSql:
    """Return the rendered fork statement bundle for *schema*."""
    return _render_fork_sql(schema)
