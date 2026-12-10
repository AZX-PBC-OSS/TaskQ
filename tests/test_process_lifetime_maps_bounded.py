"""Growth pins for the worker's process-lifetime maps.

The unbounded-growth audit (weeks-long worker, millions of jobs) enumerated
every long-lived dict/set in :mod:`taskq` and pinned each one's bound. A map
whose length grows monotonically with N iterations of its driving shape is
the slow-leak signature; these pins fix the bound so a refactor cannot
reintroduce the growth silently.

The maps with a real eviction mechanism (the ratelimit registry's keyed
idle sweep, the admin run-now cooldown map) are pinned at their own test
sites; this module pins the maps that are bounded BY CONSTRUCTION, where
the guarantee is the key's identity scope, not a sweep.
"""

import asyncio
import importlib

import pytest

# The package's ``__init__`` exports the ``cron`` decorator, which shadows
# the submodule attribute on ``taskq``; importlib reaches the module
# itself.

cron_mod = importlib.import_module("taskq.cron")

pytest.importorskip("fastapi")


# ── taskq.web._sse_limit._SEMAPHORES ─────────────────────────────────────


def test_sse_limit_reuses_one_family_and_limit_entry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """N acquire/release rounds reuse one ``(family, limit)`` map entry.

    The admin family key is fixed, while each distinct configured limit
    deliberately gets its own budget; this pin covers churn on one key, not a
    closed set of limit values. The per-job progress router no longer draws
    from the registry (each mount owns its semaphore), so the admin family key
    is the population this pin exercises.

    The count is HERMETIC, not absolute: ``_SEMAPHORES`` is process-global,
    and other test files legitimately populate it with their own (family,
    limit) keys earlier in the run, so an absolute ``len(...) == 1`` flaked
    with 2 and 3 depending on file order. The behavior asserted is that
    repeated use of one key does not grow the map: the pin snapshots
    the map's keys before the churn and asserts (a) the churn's own keys
    are exactly the one key it creates, and (b) the map grew by at most
    the churn's distinct-key count.
    """
    import taskq.obs._otel as otel_mod
    from taskq.web._sse_limit import _SEMAPHORES, ADMIN_SSE_BUDGET_KEY, SlotLease, acquire_sse_slot

    # The churn's leases carry no gauge hook, so the connections cache is
    # swapped for the test's duration (monkeypatch restores it at teardown).
    monkeypatch.setattr(otel_mod, "_sse_connections_cache", {})
    keys_before = set(_SEMAPHORES)

    async def _rounds(n: int) -> None:
        # One event loop drives every round, matching the process-local
        # budget's intended reuse.
        for _ in range(n):
            slot = await acquire_sse_slot(ADMIN_SSE_BUDGET_KEY, 4)
            SlotLease(slot).release()

    asyncio.run(_rounds(1_000))

    added = set(_SEMAPHORES) - keys_before
    # (a) The churn's own keys are bounded: at most the one (family,
    # limit) key the rounds create -- no per-round keys, no wider key
    # vocabulary than the family's closed set admits (the subset form
    # holds whether or not another test file already created the key).
    assert added <= {(ADMIN_SSE_BUDGET_KEY, 4)}
    # ... and the churn's key is present after the churn: nothing evicted
    # the entry the rounds were sharing.
    assert (ADMIN_SSE_BUDGET_KEY, 4) in _SEMAPHORES
    # (b) No unbounded growth across the churn, whatever the rest of the
    # run parked in the map before it: the growth is capped at the
    # churn's distinct-key count.
    assert len(_SEMAPHORES) - len(keys_before) <= 1


# ── taskq.cron._factory_cache ────────────────────────────────────────────


def test_factory_cache_bounded_by_distinct_dotted_paths(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """N schedule resolves over K distinct dotted paths -> map length == K.

    Cron schedule rows churn (created and deleted through the client, CLI
    and admin UI), but a row's ``payload_factory`` is a dotted path into
    the user's own code, and importable module attributes form a finite
    set: resolving a million rows that reference the same five factories
    must not grow the cache past those five. Distinct paths require
    distinct code objects, so the map is bounded by the codebase, not by
    the schedule-churn rate.
    """
    monkeypatch.setattr(cron_mod, "_factory_cache", {})
    paths = [
        "taskq._json.loads",
        "taskq.cron.compute_next_fire_after",
        "taskq.cron.resolve_payload",
        "taskq.cron.cron",
        "taskq.retry.Retry",
    ]
    for _ in range(100_000):
        for dotted_path in paths:
            cron_mod._resolve_factory(dotted_path)
    assert len(cron_mod._factory_cache) == len(paths)


def test_factory_cache_failed_resolutions_are_not_cached(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """N failed resolves of a missing path -> map length unchanged.

    The negative space matters as much as the positive one: a schedule
    row pointing at a not-yet-deployed factory fails every fire until its
    code ships, and caching the failure (or caching per failure
    count) would turn one broken row into unbounded cache growth.
    """
    monkeypatch.setattr(cron_mod, "_factory_cache", {})
    cron_mod._resolve_factory("taskq._json.loads")
    size_before = len(cron_mod._factory_cache)
    with pytest.raises((ImportError, AttributeError)):
        for _ in range(10_000):
            cron_mod._resolve_factory("taskq._json.does_not_exist")
    assert len(cron_mod._factory_cache) == size_before


def test_factory_cache_repeated_schedule_churn_over_same_paths(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """N create/delete cycles of schedules over K paths -> map length == K.

    The schedule-churn shape end to end: each cycle resolves the path a
    fresh row would carry. Identical rows resolve identical dotted paths,
    so churn in the ``cron_schedules`` table alone cannot grow the cache.
    """
    monkeypatch.setattr(cron_mod, "_factory_cache", {})
    paths = ["taskq._json.loads", "taskq.cron.resolve_payload"]
    for cycle in range(50_000):
        cron_mod._resolve_factory(paths[cycle % len(paths)])
    assert len(cron_mod._factory_cache) == len(paths)
