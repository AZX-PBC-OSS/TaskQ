"""Versioned SQL contracts for producers writing directly to TaskQ tables.

The packaged SQL files are the canonical raw-SQL enqueue surface for
non-Python services:

- ``core_insert_v1.sql`` inserts one job row using the actor's stored
  ``actor_config`` defaults and returns explicit job columns.
- ``lookup_idempotency_v1.sql`` resolves an existing idempotency-keyed job
  after ``core_insert_v1.sql`` returns zero rows.

Both files carry the literal ``"{schema}"`` placeholder, which the caller
substitutes with the configured schema identifier. Load them with
:func:`importlib.resources.files`.
"""
