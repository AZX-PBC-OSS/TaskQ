-- TaskQ raw SQL idempotency lookup contract, version 1.
--
-- Replace the literal "{schema}" token with the configured schema identifier.
--
-- Bind parameters:
--   $1  idempotency_scope (text, nullable; normalized to '' when NULL)
--   $2  idempotency_key (text)
--
-- Returns the matching job's explicit columns, or zero rows.

SELECT id, actor, queue, status, priority, scheduled_at
FROM "{schema}".jobs
WHERE idempotency_scope = COALESCE($1::text, '')
  AND idempotency_key = $2::text
