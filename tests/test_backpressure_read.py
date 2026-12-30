"""The backpressure read: ``await client.backpressure(queues) -> BackpressureSnapshot``.

A read-only typed read mirroring the reader-method
precedent (``get_row`` / ``list``), not an enqueue kwarg: ``enqueue`` is
generic ``JobHandle[R]`` and no flag may flip the reply type.

The pins here are the honest-verdict contract:

* DEPTH counts exactly what admission counts (pending + scheduled, the
  ``enqueue_max_pending_count`` predicate), one indexed aggregate round
  trip per call — the queue-local, ops view, reported not
  verdict-bearing.
* CAP is the BINDING routing actor's stored ``max_pending`` (the
  smallest-headroom routing actor's own all-queue count is the verdict
  basis) from the ``ActorCapacityCache`` TTL snapshot (stored operator
  cap; the ``@actor`` literal is not visible to this process).
* FAN-out: children of a parent fan-out carry an exact ``parent_id``
  stamp; the pending children OUTSIDE the queried queue are the
  parent's ``children_depth`` inflow (they are the binding actor's own
  rows, so its all-queue load already includes them).
* FAIL-OPEN: any unavailable half the verdict NEEDS (the routing
  actors' counts, the stored caps) reads as the explicit ``unknown``
  state with a reason — never a fabricated verdict (the
  ``maybe_warn_unserved_queue`` posture). ``depth`` and
  ``children_depth`` are reported fields, not verdict halves: their
  reads may fail to ``None`` (with ``backpressure-read-failed``
  logged) without altering ``state`` or ``reason``.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, cast

import pytest
import structlog

from taskq._ids import new_job_id
from taskq.backend._protocol import ActorSnapshot
from taskq.client._enqueuer import (
    SubJobEnqueuer,
    _parent_job_id_var,
    current_parent_id,
    set_parent_job_id,
)
from taskq.client._jobs import JobsClient
from taskq.testing import FakeClock, InMemoryBackend, make_enqueue_args
from taskq.types import BackpressureSnapshot
from tests._actor_defaults import stored_defaults_settings

if TYPE_CHECKING:
    from taskq.backend._protocol import JobId

_NOW = datetime(2025, 1, 1, tzinfo=UTC)


async def _seed_pending(backend: InMemoryBackend, queue: str, n: int, **kwargs: object) -> None:
    for _ in range(n):
        args = make_enqueue_args(queue=queue, scheduled_at=_NOW - timedelta(seconds=1), **kwargs)  # pyright: ignore[reportArgumentType]
        await backend.enqueue(args)


async def test_read_is_exported_snapshot_type() -> None:
    """The read returns the exported ``BackpressureSnapshot``, one entry per queue."""
    backend = InMemoryBackend(FakeClock(_NOW))
    client = JobsClient(backend)
    snapshot = await client.backpressure(["q1", "q2"])
    assert isinstance(snapshot, BackpressureSnapshot)
    assert set(snapshot.queues) == {"q1", "q2"}


async def test_depth_counts_admission_statuses_exactly() -> None:
    """depth counts pending+scheduled (what the cap counts), not running.

    The verdict predicts the next enqueue's admission: the cap
    (``enqueue_max_pending_count``) counts pending+scheduled only, so a
    queue of RUNNING jobs (holding no pending slot) is not "over".
    """
    backend = InMemoryBackend(FakeClock(_NOW))
    backend.register_actor_config(actor="test_actor", queue="q", max_pending=10)
    await _seed_pending(backend, "q", 3)
    # A scheduled (future) job also holds a pending slot.
    args = make_enqueue_args(queue="q", scheduled_at=_NOW + timedelta(hours=1))
    await backend.enqueue(args)
    # A running job does not hold a pending slot: dispatch one.
    await backend.enqueue(make_enqueue_args(queue="q"))
    await backend.dispatch_batch(
        backend._worker_id, ["q"], limit=1, lock_lease=timedelta(seconds=60)
    )

    client = JobsClient(backend)
    entry = (await client.backpressure(["q"])).queues["q"]
    assert entry.depth == 4  # 3 pending + 1 scheduled; the running row is not counted


async def test_over_and_ok_boundary_is_admission_load_lt_cap() -> None:
    """admission_load >= cap reads 'over'; admission_load < cap reads 'ok'.

    The verdict basis is the BINDING actor's own all-queue count against
    its stored cap — never the queue-local depth (an actor's traffic
    split across queues would false-OK a depth-vs-cap read). The flip is
    driven from the CAP side (a stored-override raise, the
    ``taskq actor-config set`` shape, cache invalidated): the terminal
    writes fence on claimed rows, so draining a pending row is not a
    lever a test can pull.
    """
    backend = InMemoryBackend(FakeClock(_NOW))
    backend.register_actor_config(actor="test_actor", queue="q", max_pending=2)
    await _seed_pending(backend, "q", 2)

    client = JobsClient(backend)
    entry = (await client.backpressure(["q"])).queues["q"]
    assert entry.state == "over"
    assert entry.effective_max_pending == 2
    assert entry.admission_load == 2  # the binding actor's own all-queue count
    assert entry.reason is None

    # The operator raises the cap: below the boundary flips the verdict
    # (the snapshot re-reads at the next TTL window; invalidate is the
    # operator-tooling seam that makes the change visible now).
    backend.register_actor_config(actor="test_actor", queue="q", max_pending=5)
    client._capacity_cache.invalidate()
    entry = (await client.backpressure(["q"])).queues["q"]
    assert entry.state == "ok"
    assert entry.depth == 2
    assert entry.effective_max_pending == 5


async def test_tightest_cap_wins_when_multiple_actors_route() -> None:
    """Several actors route to one queue: the BINDING actor (smallest
    headroom — its own count against its own cap) is the boundary, the
    3-valent or. The seeds' rows belong to the routing actors
    themselves: a queue-local count of an UNRELATED actor's rows never
    makes a routing actor over (the corrected semantics — the cap
    governs the actor's all-queue count, not the queue's)."""
    backend = InMemoryBackend(FakeClock(_NOW))
    backend.register_actor_config(actor="a_wide", queue="q", max_pending=100)
    backend.register_actor_config(actor="b_tight", queue="q", max_pending=2)
    # b_tight's own pending rows: 2 of them, at its cap.
    for _ in range(2):
        await backend.enqueue(
            make_enqueue_args(actor="b_tight", queue="q", scheduled_at=_NOW - timedelta(seconds=1))
        )

    client = JobsClient(backend)
    entry = (await client.backpressure(["q"])).queues["q"]
    assert entry.binding_actor == "b_tight"
    assert entry.effective_max_pending == 2
    assert entry.admission_load == 2
    assert entry.state == "over"

    # a_wide is fine (0 of 100) but b_tight binds the queue's verdict.


async def test_queue_local_depth_of_an_unrelated_actor_never_falses_over() -> None:
    """The actor-scoped verdict's mirror face: the queue's depth counts rows
    whose admission is governed by a DIFFERENT actor's cap. The verdict
    must not read them against this queue's routing actor."""
    backend = InMemoryBackend(FakeClock(_NOW))
    backend.register_actor_config(actor="a_wide", queue="q", max_pending=2)
    # 3 pending rows of test_actor (no stored cap, routed nowhere) in q.
    await _seed_pending(backend, "q", 3)

    client = JobsClient(backend)
    entry = (await client.backpressure(["q"])).queues["q"]
    assert entry.depth == 3  # the queue-local ops view sees them
    assert entry.binding_actor == "a_wide"
    assert entry.admission_load == 0  # a_wide's own count: the cap governs this
    assert entry.state == "ok"


async def test_differential_actor_split_across_queues_is_seen() -> None:
    """The split-traffic differential (the false-ok the first design had): one actor's
    pending split across two queues — 9 in its assigned queue + 9 via the
    queue= override, cap 10. The cap governs the actor's ALL-QUEUE count
    (18 >= 10, the next enqueue is REFUSED); a queue-local verdict read
    9 < 10 and said ok, the exact failure the signal exists to predict."""
    backend = InMemoryBackend(FakeClock(_NOW))
    backend.register_actor_config(actor="test_actor", queue="q", max_pending=10)
    await _seed_pending(backend, "q", 9)
    await _seed_pending(backend, "c", 9)  # same actor, the queue= override

    client = JobsClient(backend)
    entry = (await client.backpressure(["q"])).queues["q"]
    assert entry.depth == 9  # the queue sees only its own 9
    assert entry.admission_load == 18  # the cap governs all of the actor's
    assert entry.effective_max_pending == 10
    assert entry.state == "over"  # 18 >= 10: the refusal the signal must predict


# ── The fail-open posture: unknown, never a fabricated verdict ──────────


class _NoDepthReadBackend(InMemoryBackend):
    """A backend built before the staged depth read existed."""

    count_pending_jobs_by_queue = None  # type: ignore[assignment]


class _NoChildrenReadBackend(InMemoryBackend):
    """A backend built before the staged children read existed."""

    count_pending_children_by_queue = None  # type: ignore[assignment]


class _SickDepthBackend(InMemoryBackend):
    async def count_pending_jobs_by_queue(self, queues: list[str]) -> dict[str, int]:
        raise RuntimeError("connection reset mid-count")


class _SickCapBackend(InMemoryBackend):
    async def get_actor_snapshots(self) -> dict[str, ActorSnapshot]:
        raise RuntimeError("sick database")


class _NoActorCountBackend(InMemoryBackend):
    """A backend without the verdict's BASIS: the actor-grouped pending
    count (count_pending_jobs) is what the admission cap actually
    governs; without it no honest verdict exists."""

    count_pending_jobs = None  # type: ignore[assignment]


class _SickActorCountBackend(InMemoryBackend):
    async def count_pending_jobs(self, actors: list[str]) -> dict[str, int]:
        raise RuntimeError("connection reset mid-count")


async def test_depth_read_is_optional_and_not_verdict_bearing() -> None:
    """A backend built before the staged depth read existed: depth reads
    None, the VERDICT still computes (it is actor-scoped — the cap
    governs the actor's all-queue count, not the queue's)."""
    backend = _NoDepthReadBackend(FakeClock(_NOW))
    backend.register_actor_config(actor="test_actor", queue="q", max_pending=5)
    await _seed_pending(backend, "q", 5)

    client = JobsClient(backend)
    entry = (await client.backpressure(["q"])).queues["q"]
    assert entry.depth is None
    assert entry.admission_load == 5  # the actor-grouped number carried the verdict
    assert entry.state == "over"
    assert entry.reason is None


async def test_unknown_when_backend_lacks_the_actor_count_read() -> None:
    """A capability-less backend for the VERDICT's basis reads unknown:
    without the actor-grouped count no honest verdict exists, and claiming
    ok would be the false-ok the signal exists to prevent."""
    backend = _NoActorCountBackend(FakeClock(_NOW))
    backend.register_actor_config(actor="test_actor", queue="q", max_pending=5)
    await _seed_pending(backend, "q", 5)

    client = JobsClient(backend)
    entry = (await client.backpressure(["q"])).queues["q"]
    assert entry.state == "unknown"
    assert entry.admission_load is None
    assert "count_pending_jobs" in (entry.reason or "")


async def test_unknown_when_actor_count_read_fails() -> None:
    """A sick database mid-actor-count: the same fail-open, the reason
    names the failed read, no fabricated verdict."""
    backend = _SickActorCountBackend(FakeClock(_NOW))
    backend.register_actor_config(actor="test_actor", queue="q", max_pending=5)
    await _seed_pending(backend, "q", 5)

    client = JobsClient(backend)
    entry = (await client.backpressure(["q"])).queues["q"]
    assert entry.state == "unknown"
    assert "count_pending_jobs" in (entry.reason or "")


class _JunkActorCountBackend(InMemoryBackend):
    """A reader that answers with malformed count values or reply shapes."""

    def __init__(self, clock: FakeClock, counts: object) -> None:
        super().__init__(clock)
        self._counts = counts

    async def count_pending_jobs(self, actors: list[str]) -> dict[str, int]:
        return cast("dict[str, int]", self._counts)  # the wrong type is the scenario


@pytest.mark.parametrize(
    "junk_counts",
    [
        pytest.param({"test_actor": "not-a-number"}, id="non-integer-string"),
        pytest.param({"test_actor": None}, id="none"),
        pytest.param({"test_actor": True}, id="bool"),
        pytest.param({"test_actor": float("inf")}, id="non-finite"),
        pytest.param({"test_actor": -1}, id="negative"),
        pytest.param(["not-a-mapping"], id="non-dict-reply"),
    ],
)
async def test_malformed_actor_counts_degrade_cleanly_with_a_warning(
    junk_counts: object,
) -> None:
    """Malformed grouped counts degrade to ``unknown`` with a warning.

    Invalid values and reply shapes must neither crash the read nor supply
    a verdict built from junk.
    """
    backend = _JunkActorCountBackend(FakeClock(_NOW), junk_counts)
    backend.register_actor_config(actor="test_actor", queue="q", max_pending=5)
    await _seed_pending(backend, "q", 1)

    client = JobsClient(backend)
    with structlog.testing.capture_logs() as logs:
        entry = (await client.backpressure(["q"])).queues["q"]
    assert entry.state == "unknown"
    assert entry.admission_load is None
    assert "count_pending_jobs" in (entry.reason or "")
    failures = [e for e in logs if e["event"] == "backpressure-read-failed"]
    assert len(failures) == 1
    assert failures[0]["read"] == "count_pending_jobs"
    if isinstance(junk_counts, dict):
        assert "test_actor" in (entry.reason or "")
        assert "test_actor" in failures[0]["error"]


class _JunkDepthBackend(InMemoryBackend):
    """One healthy grouped queue depth and one malformed value."""

    async def count_pending_jobs_by_queue(self, queues: list[str]) -> dict[str, int]:
        return cast("dict[str, int]", {"queue_one": 2, "queue_two": "junk"})


async def test_malformed_depth_count_warning_names_the_offending_queue() -> None:
    """When a grouped depth read degrades on one malformed entry, the warning
    event identifies the offending queue key while preserving the actor-scoped
    verdict."""
    backend = _JunkDepthBackend(FakeClock(_NOW))
    backend.register_actor_config(actor="test_actor", queue="queue_one", max_pending=5)
    await _seed_pending(backend, "queue_one", 1)

    client = JobsClient(backend)
    with structlog.testing.capture_logs() as logs:
        entry = (await client.backpressure(["queue_one"])).queues["queue_one"]

    assert entry.depth is None
    assert entry.state == "ok"
    assert entry.reason is None

    failures = [e for e in logs if e["event"] == "backpressure-read-failed"]
    assert len(failures) == 1
    assert failures[0]["read"] == "count_pending_jobs_by_queue"
    assert "queue_two" in failures[0]["error"], failures[0]


def _mixed_resolution_backend() -> InMemoryBackend:
    """Two actors route one queue: ``capped`` has a stored cap while
    ``literal_only`` enforces only its code-side ``@actor`` literal."""
    backend = InMemoryBackend(FakeClock(_NOW))
    backend.register_actor_config(actor="capped", queue="q", max_pending=2)
    backend.register_actor_config(actor="literal_only", queue="q", max_pending=None)
    return backend


async def test_mixed_resolution_proven_over_from_the_resolved_sibling() -> None:
    """A resolved routing actor at or above its cap proves ``over`` with its
    binding fields even when a sibling actor's cap is unresolved."""
    backend = _mixed_resolution_backend()
    await _seed_pending(backend, "q", 2, actor="capped")

    entry = (await JobsClient(backend).backpressure(["q"])).queues["q"]
    assert entry.state == "over", (entry.state, entry.reason)
    assert entry.binding_actor == "capped"
    assert entry.effective_max_pending == 2
    assert entry.admission_load == 2
    assert entry.reason is None


async def test_mixed_resolution_below_cap_withholds_ok() -> None:
    """When a resolved routing actor is below its cap but a sibling enforces
    only an unresolved ``@actor`` literal, the verdict stays ``unknown``."""
    backend = _mixed_resolution_backend()
    await _seed_pending(backend, "q", 1, actor="capped")

    entry = (await JobsClient(backend).backpressure(["q"])).queues["q"]
    assert entry.state == "unknown", (entry.state, entry.reason)
    assert entry.binding_actor == "capped"
    assert entry.effective_max_pending == 2
    assert entry.admission_load == 1
    assert entry.reason is not None
    assert "@actor literal" in entry.reason


async def test_actor_count_failure_reason_scopes_to_queues_with_resolvable_actors() -> None:
    """A failed ``count_pending_jobs`` read is the verdict's basis only
    where a routing actor with a stored cap exists: those queues carry
    the failed-read reason, while queues with no resolvable actors
    (unserved, or the cap is the ``@actor`` literal only) stay on their
    own reasons. The read could not have changed those queues' verdicts,
    so its failure is noise there."""
    backend = _SickActorCountBackend(FakeClock(_NOW))
    backend.register_actor_config(actor="served", queue="served", max_pending=5)
    backend.register_actor_config(actor="literal_only", queue="literal", max_pending=None)
    await _seed_pending(backend, "served", 1)

    client = JobsClient(backend)
    snapshot = await client.backpressure(["served", "literal", "unserved"])

    served = snapshot.queues["served"]
    assert served.state == "unknown"
    assert "count_pending_jobs" in (served.reason or "")

    literal = snapshot.queues["literal"]
    assert literal.state == "unknown"
    assert "count_pending_jobs" not in (literal.reason or "")
    assert "@actor literal" in (literal.reason or "")

    unserved = snapshot.queues["unserved"]
    assert unserved.state == "unknown"
    assert "count_pending_jobs" not in (unserved.reason or "")
    assert "assignment" in (unserved.reason or "")


async def test_depth_read_failure_leaves_depth_none_but_the_verdict_stands() -> None:
    """A sick database mid-depth-read: depth is None, the verdict still
    computes from the actor counts (the verdict never needed the queue's
    number)."""
    backend = _SickDepthBackend(FakeClock(_NOW))
    backend.register_actor_config(actor="test_actor", queue="q", max_pending=5)
    await _seed_pending(backend, "q", 5)

    client = JobsClient(backend)
    entry = (await client.backpressure(["q"])).queues["q"]
    assert entry.depth is None
    assert entry.state == "over"
    assert entry.admission_load == 5


async def test_depth_read_failure_is_informational_only_and_warns() -> None:
    """A failed depth read is reported, never verdict-bearing: ``depth``
    reads ``None`` with a ``backpressure-read-failed`` warning, and the
    verdict still computes from the actor counts. Below the cap the
    verdict stays ``ok`` with ``reason`` ``None``: the depth half does
    not touch ``state`` or ``reason``."""
    backend = _SickDepthBackend(FakeClock(_NOW))
    backend.register_actor_config(actor="test_actor", queue="q", max_pending=5)
    await _seed_pending(backend, "q", 1)

    client = JobsClient(backend)
    with structlog.testing.capture_logs() as logs:
        entry = (await client.backpressure(["q"])).queues["q"]
    assert entry.depth is None
    assert entry.state == "ok"
    assert entry.reason is None
    assert entry.admission_load == 1
    failures = [e for e in logs if e["event"] == "backpressure-read-failed"]
    assert len(failures) == 1
    assert failures[0]["read"] == "count_pending_jobs_by_queue"


async def test_unknown_when_capacity_snapshot_unavailable() -> None:
    """No successful capacity refresh -> no cap -> unknown (never a fabricated ok)."""
    backend = _SickCapBackend(FakeClock(_NOW))
    await _seed_pending(backend, "q", 1)

    client = JobsClient(backend)
    entry = (await client.backpressure(["q"])).queues["q"]
    assert entry.state == "unknown"
    assert entry.effective_max_pending is None
    assert entry.reason is not None
    assert "count_pending_jobs" not in entry.reason


async def test_unknown_when_queue_is_unserved() -> None:
    """A queue no stored assignment routes reads unknown, the unserved posture."""
    backend = InMemoryBackend(FakeClock(_NOW))
    await _seed_pending(backend, "stranded", 1)

    client = JobsClient(backend)
    entry = (await client.backpressure(["stranded"])).queues["stranded"]
    assert entry.state == "unknown"
    assert entry.effective_max_pending is None
    assert "assignment" in (entry.reason or "")


async def test_unknown_when_cap_is_the_code_literal_only() -> None:
    """No stored override: the @actor literal is code-side, this process cannot see it."""
    backend = InMemoryBackend(FakeClock(_NOW))
    backend.register_actor_config(actor="test_actor", queue="q", max_pending=None)
    await _seed_pending(backend, "q", 1)

    client = JobsClient(backend)
    entry = (await client.backpressure(["q"])).queues["q"]
    assert entry.state == "unknown"
    assert entry.effective_max_pending is None
    assert entry.reason is not None


# ── The fan-out half: exact parent_id accounting ─────────────────────────


async def test_fanout_children_outside_the_queue_count_as_children_depth() -> None:
    """Parent in queue ``p``, children pending in ``c``: querying ``p``
    reports them as the parent's ``children_depth`` inflow — they are
    the binding actor's own rows, so its all-queue admission load
    includes them (the corrected mechanism, not a queue-local
    "children join the verdict" read)."""
    backend = InMemoryBackend(FakeClock(_NOW))
    backend.register_actor_config(actor="test_actor", queue="p", max_pending=2)
    parent_id = new_job_id()
    await _seed_pending(backend, "p", 0)
    # 1 unrelated pending job in p (depth=1), 3 pending children of the
    # parent in queue c (outside p).
    await backend.enqueue(make_enqueue_args(queue="p"))
    for _ in range(3):
        args = make_enqueue_args(queue="c")
        await backend.enqueue(replace(args, parent_id=parent_id))

    client = JobsClient(backend)
    entry = (await client.backpressure(["p"], parent_id=parent_id)).queues["p"]
    assert entry.children_depth == 3  # the parent's pending children outside p
    assert entry.depth == 1
    assert entry.state == "over"  # the children are test_actor rows: load 4 >= cap 2
    assert entry.admission_load == 4
    assert entry.reason is None


async def test_children_in_the_queried_queue_are_not_double_counted() -> None:
    """Children already in the queue sit in its depth; the fan-out half adds the rest only.

    Every counted job is counted exactly once: depth is the queue's own
    admission load, children_depth is the pending-children inflow that
    could still land here. The union, never the sum-with-overlap.
    """
    backend = InMemoryBackend(FakeClock(_NOW))
    backend.register_actor_config(actor="test_actor", queue="p", max_pending=4)
    parent_id = new_job_id()
    # 3 pending children of the parent in p, plus 1 unrelated pending row.
    for _ in range(3):
        args = make_enqueue_args(queue="p")
        await backend.enqueue(replace(args, parent_id=parent_id))
    await backend.enqueue(make_enqueue_args(queue="p"))

    client = JobsClient(backend)
    entry = (await client.backpressure(["p"], parent_id=parent_id)).queues["p"]
    assert entry.depth == 4
    assert entry.children_depth == 0  # all children are in p already
    assert entry.state == "over"  # 4 >= 4, counted once

    # The operator raises the cap: the verdict steps down with it (the
    # depth itself is untouched — the union counted each job once).
    backend.register_actor_config(actor="test_actor", queue="p", max_pending=5)
    client._capacity_cache.invalidate()
    entry = (await client.backpressure(["p"], parent_id=parent_id)).queues["p"]
    assert entry.state == "ok"
    assert entry.depth == 4
    assert entry.children_depth == 0


async def test_depth_and_children_depth_follow_the_effective_route() -> None:
    """The reported fields answer for the queue that will dispatch the work:
    a child pinned to the queried queue sits in its depth (never its
    children_depth), a child pinned elsewhere stays children_depth inflow,
    and no placement label holds a row the label's queue will never serve."""
    backend = InMemoryBackend(FakeClock(_NOW))
    backend.register_actor_config(actor="test_actor", queue="target", max_pending=10)
    parent_id = new_job_id()

    # One child pinned INTO the queried queue, one pinned OUT of it, and one
    # plain row already on the queue.
    await backend.enqueue(
        replace(
            make_enqueue_args(queue="placed_in", queue_override="target"),
            parent_id=parent_id,
        )
    )
    await backend.enqueue(
        replace(
            make_enqueue_args(queue="placed_out", queue_override="elsewhere"),
            parent_id=parent_id,
        )
    )
    await backend.enqueue(make_enqueue_args(queue="target"))

    client = JobsClient(backend)
    snapshot = await client.backpressure(["target", "placed_in"], parent_id=parent_id)
    target = snapshot.queues["target"]
    assert target.depth == 2  # the pinned-in child plus the plain row
    assert target.children_depth == 1  # only the child pinned elsewhere
    assert target.state == "ok"  # all three are test_actor rows: 3 < 10
    assert snapshot.queues["placed_in"].depth == 0  # the label never serves the pinned row


async def test_no_parent_in_play_children_depth_is_none() -> None:
    """Without a parent, the fan-out half is absent (None), the verdict is depth vs cap."""
    backend = InMemoryBackend(FakeClock(_NOW))
    backend.register_actor_config(actor="test_actor", queue="q", max_pending=1)
    await _seed_pending(backend, "q", 1)

    client = JobsClient(backend)
    entry = (await client.backpressure(["q"])).queues["q"]
    assert entry.children_depth is None
    assert entry.state == "over"


async def test_ambient_parent_id_from_the_worker_context_flows() -> None:
    """A caller under the parent's context (worker entry) needs no explicit id."""
    backend = InMemoryBackend(FakeClock(_NOW))
    backend.register_actor_config(actor="test_actor", queue="p", max_pending=1)
    parent_id = new_job_id()
    args = make_enqueue_args(queue="c")
    await backend.enqueue(replace(args, parent_id=parent_id))

    client = JobsClient(backend)
    token = set_parent_job_id(parent_id)
    try:
        snapshot = await client.backpressure(["p"])
    finally:
        from taskq.client._enqueuer import _parent_job_id_var

        _parent_job_id_var.reset(token)
    assert snapshot.parent_id == parent_id
    assert snapshot.queues["p"].children_depth == 1
    assert snapshot.queues["p"].state == "over"  # 0 depth + 1 child >= cap 1


async def test_children_read_is_optional_and_not_verdict_bearing() -> None:
    """A backend built before the staged children read existed:
    children_depth reads None, the VERDICT still computes (the fan-out
    ledger is reported, not verdict-bearing — every pending child already
    counts toward its own actor's cap, the number the admission check
    enforces)."""
    backend = _NoChildrenReadBackend(FakeClock(_NOW))
    backend.register_actor_config(actor="test_actor", queue="q", max_pending=100)
    await _seed_pending(backend, "q", 1)

    client = JobsClient(backend)
    entry = (await client.backpressure(["q"], parent_id=new_job_id())).queues["q"]
    assert entry.children_depth is None
    assert entry.state == "ok"
    assert entry.admission_load == 1


class _SickChildrenBackend(InMemoryBackend):
    async def count_pending_children_by_queue(self, parent_id: JobId) -> dict[str, int]:
        raise RuntimeError("sick database")


async def test_children_read_failure_leaves_children_none_but_the_verdict_stands() -> None:
    backend = _SickChildrenBackend(FakeClock(_NOW))
    backend.register_actor_config(actor="test_actor", queue="q", max_pending=100)
    await _seed_pending(backend, "q", 1)

    client = JobsClient(backend)
    with structlog.testing.capture_logs() as logs:
        entry = (await client.backpressure(["q"], parent_id=new_job_id())).queues["q"]
    assert entry.children_depth is None
    assert entry.state == "ok"
    assert entry.reason is None
    assert entry.admission_load == 1
    failures = [e for e in logs if e["event"] == "backpressure-read-failed"]
    assert len(failures) == 1
    assert failures[0]["read"] == "count_pending_children_by_queue"


async def test_actor_body_read_via_the_sub_job_enqueuer() -> None:
    """``ctx.jobs.backpressure(...)``, the fan-out decision's home: same
    contract, the enqueuer's own backend and cache, ambient parent = THIS job."""
    from taskq.client._enqueuer import SubJobEnqueuer

    backend = InMemoryBackend(FakeClock(_NOW))
    backend.register_actor_config(actor="test_actor", queue="p", max_pending=1)
    enqueuer = SubJobEnqueuer(
        loop_scope_resolved=None,
        worker_pool=object(),
        backend=backend,
        clock=FakeClock(_NOW),
    )
    parent_id = new_job_id()
    args = make_enqueue_args(queue="c")
    await backend.enqueue(replace(args, parent_id=parent_id))

    token = _parent_job_id_var.set(parent_id)
    try:
        snapshot = await enqueuer.backpressure(["p"])
    finally:
        _parent_job_id_var.reset(token)

    assert snapshot.parent_id == parent_id
    entry = snapshot.queues["p"]
    assert entry.children_depth == 1
    assert entry.state == "over"  # 0 depth + 1 pending child >= cap 1


async def test_dangling_parent_reads_as_defined() -> None:
    """A purged / never-existed parent: the count answers 0, the verdict stays well-formed.

    parent_id is a plain column (no foreign key, the binding constraint:
    per-child key-share locks would serialize the hottest table's inserts
    and retention purges must never block on pending children). A parent
    row that is gone while children pend is a DEFINED, harmless state.
    """
    backend = InMemoryBackend(FakeClock(_NOW))
    backend.register_actor_config(actor="test_actor", queue="q", max_pending=1)
    await _seed_pending(backend, "q", 1)

    client = JobsClient(backend)
    # A parent id that never existed in this store (fabricated/stale
    # contextvar across workers — a cross-process id is just a UUID here).
    entry = (await client.backpressure(["q"], parent_id=new_job_id())).queues["q"]
    assert entry.children_depth == 0
    assert entry.state == "over"  # depth 1 >= cap 1, children contributed nothing


# ── The three dangling-parent cases (the oban-pro lesson: missing parents
#    are first-class states, never errors; we price the ambiguity instead
#    of mopping it up with constraints — nothing in the DB distinguishes
#    these three, and the snapshot deliberately does not try) ────────────


async def test_dangling_parent_never_existed_reads_well_formed() -> None:
    """Case 1 — parent never EXISTED (a fabricated/stale id): the count counts
    children by parent_id regardless; the verdict is a well-formed ok/over."""
    backend = InMemoryBackend(FakeClock(_NOW))
    backend.register_actor_config(actor="test_actor", queue="q", max_pending=100)
    phantom = new_job_id()  # no row will ever carry this id as its own
    child = make_enqueue_args(queue="c")  # the child lands in a different queue
    await backend.enqueue(replace(child, parent_id=phantom))

    client = JobsClient(backend)
    entry = (await client.backpressure(["q", "c"], parent_id=phantom)).queues["q"]
    # The child sits in queue c (outside q): q's fan-out half counts it,
    # counted by parent_id regardless of the parent's (non-)existence.
    assert entry.children_depth == 1
    assert entry.state == "ok"  # 0 + 1 < 100, well-formed, no special case
    assert (await client.backpressure(["q", "c"], parent_id=phantom)).queues["c"].depth == 1


async def test_dangling_parent_purged_by_retention_reads_well_formed() -> None:
    """Case 2 — parent PURGED by retention (dangling, children pending): same verdict.

    The count never joins to the parent row; whether the parent's row
    exists is invisible to the verdict, which is the honest answer for an
    advisory signal: admission pressure is a property of the CHILDREN.
    """
    backend = InMemoryBackend(FakeClock(_NOW))
    backend.register_actor_config(actor="test_actor", queue="q", max_pending=100)
    parent = make_enqueue_args(queue="q", scheduled_at=_NOW - timedelta(seconds=1))
    parent_row = await backend.enqueue(parent)
    child = make_enqueue_args(queue="c", scheduled_at=_NOW - timedelta(seconds=1))
    await backend.enqueue(
        replace(child, parent_id=parent_row.id)
    )  # the child lands in a different queue

    # The parent goes terminal and the retention sweep archives it,
    # children pending. The terminal write fences on a claimed row, so
    # the parent is dispatched (claimed) first.
    await backend.dispatch_batch(
        backend._worker_id, ["q"], limit=1, lock_lease=timedelta(seconds=60)
    )
    await backend.mark_succeeded(parent_row.id, backend._worker_id, attempt=1, claim_epoch=1)
    backend.advance_clock_to(_NOW + timedelta(hours=1))  # the finished_at must age past the cutoff
    backend.archive_terminal_jobs(retention=timedelta(0), archive_retention=timedelta(days=365))
    hot_row = await backend.get(parent_row.id)
    assert hot_row is not None and hot_row.archived  # moved out of jobs, read from the archive tier

    client = JobsClient(backend)
    entry = (await client.backpressure(["q", "c"], parent_id=parent_row.id)).queues["q"]
    assert entry.children_depth == 1  # the pending child: counted by parent_id, parent gone
    assert entry.state == "ok"  # 0 + 1 < 100, well-formed, no special case


async def test_dangling_parent_not_yet_inserted_reads_well_formed() -> None:
    """Case 3 — parent not YET INSERTED (children stamped before the parent's
    row commits): the count counts what is there now, honestly, as of the
    read's instant; no waiting, no error, a well-formed verdict."""
    backend = InMemoryBackend(FakeClock(_NOW))
    backend.register_actor_config(actor="test_actor", queue="q", max_pending=100)
    future_parent = new_job_id()  # its row commits after this read

    client = JobsClient(backend)
    entry = (await client.backpressure(["q"], parent_id=future_parent)).queues["q"]
    assert entry.children_depth == 0
    assert entry.depth == 0
    assert entry.state == "ok"


async def test_snapshot_carries_its_own_as_of_story() -> None:
    """The prefect lesson: a typed snapshot that does not say how old it is
    would be a lie by omission. ``as_of`` is the read instant; the cap half
    states its own age, bounded by the cache TTL."""
    from datetime import UTC, datetime

    backend = InMemoryBackend(FakeClock(_NOW))
    client = JobsClient(backend)

    before = datetime.now(UTC)
    snapshot = await client.backpressure(["q"])
    after = datetime.now(UTC)

    assert snapshot.as_of.tzinfo is UTC
    assert before <= snapshot.as_of <= after
    # No refresh has succeeded yet on this client: the cap half's age is
    # None, and the honesty travels with the snapshot.
    assert snapshot.cap_age_seconds is None or snapshot.cap_age_seconds >= 0.0


async def test_snapshot_cap_age_bounded_by_the_ttl() -> None:
    """A live snapshot's cap age is the monotonic delta since its refresh —
    small, non-negative, and the verdict carries it."""
    backend = InMemoryBackend(FakeClock(_NOW))
    backend.register_actor_config(actor="test_actor", queue="q", max_pending=1)
    client = JobsClient(backend)
    await client._capacity_cache.refresh()

    snapshot = await client.backpressure(["q"])
    assert snapshot.cap_age_seconds is not None
    assert 0.0 <= snapshot.cap_age_seconds < 5.0  # DEFAULT_CAPACITY_CACHE_TTL


async def test_retention_sweep_never_touches_pending_children() -> None:
    """The oban-pro preserve_workflows lesson: retention must be linkage-aware
    or backpressure numbers lie. TaskQ's purge is TERMINAL-only (the archive
    candidates are finished_at-bounded terminal rows), so pending children of
    any parent — purged or live — are already excluded BY CONSTRUCTION: the
    sweep cannot strand them, and the count survives the sweep unchanged."""
    backend = InMemoryBackend(FakeClock(_NOW))
    backend.register_actor_config(actor="test_actor", queue="q", max_pending=100)
    parent = make_enqueue_args(queue="q", scheduled_at=_NOW - timedelta(seconds=1))
    parent_row = await backend.enqueue(parent)
    for _ in range(3):
        child = make_enqueue_args(queue="q", scheduled_at=_NOW - timedelta(seconds=1))
        await backend.enqueue(replace(child, parent_id=parent_row.id))

    # The parent finishes and ages out; the children are still pending.
    # The terminal write fences on a claimed row, so the parent is
    # dispatched (claimed) first.
    await backend.dispatch_batch(
        backend._worker_id, ["q"], limit=1, lock_lease=timedelta(seconds=60)
    )
    await backend.mark_succeeded(parent_row.id, backend._worker_id, attempt=1, claim_epoch=1)
    backend.advance_clock_to(_NOW + timedelta(hours=1))  # the finished_at must age past the cutoff
    result = backend.archive_terminal_jobs(
        retention=timedelta(0), archive_retention=timedelta(days=365)
    )
    assert result.by_status.get("succeeded", 0) == 1  # the parent moved to the archive

    client = JobsClient(backend)
    entry = (await client.backpressure(["q"], parent_id=parent_row.id)).queues["q"]
    assert entry.depth == 3  # the pending children: untouched by the sweep
    assert entry.children_depth == 0  # all three are in q, counted once
    assert entry.state == "ok"


async def test_empty_queues_read_is_an_empty_snapshot() -> None:
    """Mirrors count_active_jobs' empty-list contract: zero input, zero output."""
    backend = InMemoryBackend(FakeClock(_NOW))
    client = JobsClient(backend)
    snapshot = await client.backpressure([])
    assert snapshot.queues == {}


def test_current_parent_id_defaults_to_none() -> None:
    """The ambient parent context is unset outside a worker entry."""
    assert current_parent_id() is None


# ── The as-of story's honesty under sustained failure ──────────────────


class _FailsAfterFirstBackend(InMemoryBackend):
    """Succeeds once, then a sustained failure regime."""

    def __init__(self, clock: FakeClock) -> None:
        super().__init__(clock)
        self._failed_yet = False

    async def get_actor_snapshots(self) -> dict[str, ActorSnapshot]:
        if self._failed_yet:
            raise RuntimeError("sustained outage")
        self._failed_yet = True
        return {"test_actor": ActorSnapshot(queue="default", max_pending=5)}


async def test_cap_age_grows_through_sustained_failures() -> None:
    """The stale-as-fresh mode is the lie the age field exists to prevent:
    _refreshed_at (the retry-bounding stamp) fires on FAILURES too, so the
    age must come from the last SUCCESS — two TTLs of failures make the
    reported age grow past the TTL instead of resetting."""
    import asyncio

    from taskq.client._capacity import ActorCapacityCache

    backend = _FailsAfterFirstBackend(FakeClock(_NOW))
    cache = ActorCapacityCache(backend, ttl=0.05, read_timeout=0.5)

    await cache.refresh()
    first_age = cache.snapshot_age()
    assert first_age is not None and first_age < 0.05

    # Two TTLs of failures: the retry stamp keeps firing (rate bounding)
    # but the data is now > 2 TTLs old and the reported age must say so.
    # asyncio.sleep, not time.sleep (ASYNC251): real time passes either
    # way, and time.monotonic (the cache's stamp) advances with it.
    await asyncio.sleep(0.12)
    await cache.refresh()  # fails, fail-open, retry stamp fires
    await cache.refresh()  # fails again
    age = cache.snapshot_age()
    assert age is not None and age >= 0.1, age  # > 2 TTLs: stale reported as stale
    # The served data is still the last good snapshot (fail-open), and the
    # snapshot's cap half carries the honest age.
    client = JobsClient(backend)
    client._capacity_cache = cache
    snapshot = await client.backpressure(["q"])
    assert snapshot.cap_age_seconds is not None and snapshot.cap_age_seconds >= 0.1


# ── A missing schema is a setup defect: the actionable translation ──────


def _undefined_table_error() -> Exception:
    """A missing-schema asyncpg error, lazily built (asyncpg may be
    absent; then no schema errors exist)."""
    import asyncpg

    return asyncpg.exceptions.UndefinedTableError("relation missing")


class _UnmigratedStagedReadBackend(InMemoryBackend):
    """The staged read named at construction meets a missing schema; the
    other staged reads answer normally (every stage of one read must be
    able to reach the defect)."""

    def __init__(self, clock: FakeClock, raising_read: str) -> None:
        super().__init__(clock)
        self._raising_read = raising_read

    async def count_pending_jobs_by_queue(self, queues: list[str]) -> dict[str, int]:
        if self._raising_read == "count_pending_jobs_by_queue":
            raise _undefined_table_error()
        return await super().count_pending_jobs_by_queue(queues)

    async def count_pending_children_by_queue(self, parent_id: JobId) -> dict[str, int]:
        if self._raising_read == "count_pending_children_by_queue":
            raise _undefined_table_error()
        return await super().count_pending_children_by_queue(parent_id)

    async def count_pending_jobs(self, actors: list[str]) -> dict[str, int]:
        if self._raising_read == "count_pending_jobs":
            raise _undefined_table_error()
        return await super().count_pending_jobs(actors)


@pytest.mark.parametrize(
    "raising_read",
    [
        pytest.param("count_pending_jobs_by_queue", id="depth-read"),
        pytest.param("count_pending_children_by_queue", id="children-read"),
        pytest.param("count_pending_jobs", id="actor-count-read"),
    ],
)
async def test_missing_schema_propagates_from_every_staged_read(raising_read: str) -> None:
    """A missing schema is a setup defect, not degraded data: whichever
    staged read meets it, the error propagates out of the read and the
    client translates it to ``SchemaNotMigratedError``."""
    from taskq.exceptions import SchemaNotMigratedError

    backend = _UnmigratedStagedReadBackend(FakeClock(_NOW), raising_read)
    backend.register_actor_config(actor="test_actor", queue="q", max_pending=5)
    await _seed_pending(backend, "q", 1)

    client = JobsClient(backend)
    with pytest.raises(SchemaNotMigratedError):
        await client.backpressure(["q"], parent_id=new_job_id())


async def test_sub_job_enqueuer_backpressure_translates_missing_schema() -> None:
    """A missing schema through ctx.jobs.backpressure() raises
    SchemaNotMigratedError (the actionable translation), not a raw
    asyncpg UndefinedTableError."""
    import asyncpg

    from taskq.exceptions import SchemaNotMigratedError

    class _UnmigratedBackend(InMemoryBackend):
        async def count_pending_jobs(self, actors: list[str]) -> dict[str, int]:
            raise asyncpg.exceptions.UndefinedTableError("relation missing")

    backend = _UnmigratedBackend(FakeClock(_NOW))
    backend.register_actor_config(actor="test_actor", queue="q", max_pending=5)
    enqueuer = SubJobEnqueuer(
        loop_scope_resolved=None,
        worker_pool=object(),
        backend=backend,
        clock=FakeClock(_NOW),
    )

    with pytest.raises(SchemaNotMigratedError):
        await enqueuer.backpressure(["q"])


# ── Advisory backpressure stays fail-open on partial custom backends ─────


class _NoActorSnapshotsBackend(InMemoryBackend):
    """A custom backend that lacks the folded ``get_actor_snapshots`` read."""

    get_actor_snapshots = None  # type: ignore[assignment]


class _MinimalNoCapacityBackend:
    """A minimal custom backend lacking both ``get_actor_snapshots`` and ``get_actor_max_pending``."""


async def test_backpressure_fails_open_without_get_actor_snapshots_under_stored_mode() -> None:
    """Advisory backpressure reads must never raise ``TypeError`` under
    ``actor_defaults="stored"`` when a custom backend lacks ``get_actor_snapshots``."""
    backend = _NoActorSnapshotsBackend(FakeClock(_NOW))
    client = JobsClient(backend, settings=stored_defaults_settings())
    client_entry = (await client.backpressure(["q"])).queues["q"]
    assert client_entry.state == "unknown"
    assert client_entry.effective_max_pending is None

    enqueuer = SubJobEnqueuer(
        loop_scope_resolved=None,
        worker_pool=object(),
        backend=backend,
        clock=FakeClock(_NOW),
        actor_defaults="stored",
    )
    enqueuer_entry = (await enqueuer.backpressure(["q"])).queues["q"]
    assert enqueuer_entry.state == "unknown"
    assert enqueuer_entry.effective_max_pending is None


async def test_backpressure_fails_open_without_get_actor_max_pending() -> None:
    """Advisory backpressure reads must never raise ``TypeError`` when a custom
    backend lacks ``get_actor_max_pending``; refresh degrades to ``unknown``."""
    from taskq.backend._protocol import Backend

    backend = cast("Backend", _MinimalNoCapacityBackend())
    client = JobsClient(backend)
    client_entry = (await client.backpressure(["q"])).queues["q"]
    assert client_entry.state == "unknown"
    assert client_entry.effective_max_pending is None

    enqueuer = SubJobEnqueuer(
        loop_scope_resolved=None,
        worker_pool=object(),
        backend=backend,
        clock=FakeClock(_NOW),
    )
    enqueuer_entry = (await enqueuer.backpressure(["q"])).queues["q"]
    assert enqueuer_entry.state == "unknown"
    assert enqueuer_entry.effective_max_pending is None
