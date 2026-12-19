-- TaskQ raw SQL enqueue contract, version 1.
--
-- Replace the literal "{schema}" token with the configured schema identifier.
--
-- Bind parameters:
--   $1  actor (text)
--   $2  payload (jsonb)
--   $3  priority override (smallint, nullable)
--   $4  scheduled_at (timestamptz, nullable)
--   $5  identity_key (text, nullable)
--   $6  fairness_key (text, nullable)
--   $7  idempotency_key (text, nullable)
--   $8  idempotency_scope (text, nullable; normalized to '' when NULL)
--   $9  start_to_close_seconds (double precision, nullable)
--   $10 heartbeat_timeout_seconds (double precision, nullable)
--   $11 schedule_to_close_seconds (double precision, nullable)
--   $12 tags (text[], nullable)
--   $13 metadata (jsonb, nullable)
--   $14 trace_id (text, nullable)
--   $15 span_id (text, nullable)
--
-- Returns the inserted row's explicit columns, or zero rows when the actor
-- has no actor_config row or the idempotency key already exists.

INSERT INTO "{schema}".jobs (
    id,
    actor,
    queue,
    identity_key,
    fairness_key,
    payload,
    status,
    priority,
    max_attempts,
    retry_kind,
    schedule_to_close,
    start_to_close,
    heartbeat_timeout,
    scheduled_at,
    idempotency_scope,
    idempotency_key,
    trace_id,
    span_id,
    metadata,
    result_expires_at,
    tags,
    retry_base_seconds,
    retry_cap_seconds,
    retry_backoff,
    retry_jitter
)
SELECT
    pg_catalog.uuidv7(),
    ac.actor,
    ac.queue,
    $5::text,
    $6::text,
    $2::jsonb,
    CASE
        WHEN COALESCE($4::timestamptz, server_clock.now) > server_clock.now
            THEN 'scheduled'::"{schema}".job_status
        ELSE 'pending'::"{schema}".job_status
    END,
    COALESCE($3::smallint, COALESCE(ac.default_priority, 0)),
    ac.max_attempts,
    ac.retry_kind,
    CASE
        WHEN $11::double precision IS NULL THEN NULL
        ELSE server_clock.now + ($11::double precision * interval '1 second')
    END,
    $9::double precision * interval '1 second',
    $10::double precision * interval '1 second',
    COALESCE($4::timestamptz, server_clock.now),
    COALESCE($8::text, ''),
    $7::text,
    $14::text,
    $15::text,
    COALESCE($13::jsonb, '{}'::jsonb)
        - 'batch_id'
        - 'cron_schedule_id'
        - 'root_job_id'
        - 'singleton'
        - 'flow_id'
        - 'wf_emit_reservation',
    CASE
        WHEN ac.result_ttl IS NULL THEN NULL
        ELSE clock_timestamp() + (ac.result_ttl * interval '1 second')
    END,
    ARRAY(
        SELECT tag
        FROM unnest(
            COALESCE(ac.actor_tags, ARRAY[]::text[])
            || COALESCE($12::text[], ARRAY[]::text[])
        ) WITH ORDINALITY AS ordered_tags(tag, ord)
        GROUP BY tag
        ORDER BY MIN(ord)
    ),
    EXTRACT(EPOCH FROM COALESCE(ac.retry_base, interval '5 seconds'))::double precision,
    GREATEST(
        EXTRACT(EPOCH FROM COALESCE(ac.retry_cap, interval '1 hour'))::double precision,
        EXTRACT(EPOCH FROM COALESCE(ac.retry_base, interval '5 seconds'))::double precision
    ),
    COALESCE(ac.retry_backoff, 'exponential'),
    COALESCE(ac.retry_jitter, 0.2)
FROM "{schema}".actor_config ac
CROSS JOIN (SELECT clock_timestamp() AS now) AS server_clock
WHERE ac.actor = $1::text
ON CONFLICT (idempotency_scope, idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
RETURNING id, actor, queue, status, priority, scheduled_at
