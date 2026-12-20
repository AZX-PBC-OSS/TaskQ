"""Runnable flagship demos for five actor-layer production patterns.

Scenarios:

- ``defaults``: stored actor defaults, boot sync, sub-job tag merge, and
  the ``taskq actor-config`` CLI.
- ``dlq``: dead-letter capture, listing, redrive clone semantics, source
  retry exclusion, and discard.
- ``events``: resumable event consumption with a persisted cursor,
  consumer deduplication by ``event_id``, and retention gap reporting.
- ``isolation``: cooperative ``for_each`` aborts and isolated child
  process crash containment.
- ``reload``: ephemeral PostgreSQL role rotation through a file-backed
  credential provider, a lease-capped reload schedule, SIGHUP on a live
  worker, and ``TaskQ.reload_credentials()``.

Run one scenario or all of them with
``python -m examples.actor_patterns_demo --scenario <name>``.
"""
