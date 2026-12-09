"""Behavioural tests for ``Backend.has_active_descendants`` without a database.

The in-memory mirror's answer is the oracle the Postgres read is compared
against, so its own semantics are pinned here: which rows belong to a root's
tree (the descendant marker, never the root row itself), which states count as
live (pending, scheduled, running), that a terminal or archived descendant
leaves the tree at rest, that another tree's live rows never leak in, and the
bounds contract both backends share. The Postgres read, its executed plan, and
cross-backend parity live in ``tests/test_has_active_descendants_pg.py``.

Every state is reached through the backend's own write paths (enqueue,
dispatch, terminal writes), so a change to how a status is stored fails here
rather than silently re-labelling a row this read would then misread.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from uuid import UUID

import pytest

from taskq._ids import new_job_id, new_uuid
from taskq.backend._protocol import EnqueueArgs, JobId, JobRow
from taskq.backend._reads import _has_active_descendants
from taskq.backend._sql_templates import render
from taskq.client._enqueuer import resolve_job_lineage
from taskq.constants import ROOT_JOB_ID_METADATA_KEY
from taskq.testing import FakeBackend, FakeClock, InMemoryBackend, make_enqueue_args

from ._read_bounds import (
    INVALID_TIMEOUT_BOUND_IDS,
    INVALID_TIMEOUT_BOUNDS,
    AcquireTimeoutPool,
    RefusingPool,
    postgres_backend,
)

_NOW = datetime(2025, 1, 1, tzinfo=UTC)
_LEASE = timedelta(seconds=60)

#: The root whose marker the lineage-form cases stamp, in each rendering a
#: pre-lineage release could have stored under the reserved key.
_LINEAGE_ROOT = new_job_id()


def _make_backend() -> InMemoryBackend:
    backend = InMemoryBackend(clock=FakeClock(_NOW))
    # A claim's candidates come from the actor_config registry, the same gate
    # PG's per-actor capacity CTE applies.
    backend.register_actor_config(actor="test_actor")
    return backend


def _descendant_of(root_job_id: JobId, *, scheduled_at: datetime = _NOW) -> EnqueueArgs:
    """One job enqueued into *root_job_id*'s tree, pending unless
    *scheduled_at* places it in the future of the injected clock."""
    return make_enqueue_args(
        scheduled_at=scheduled_at,
        metadata={ROOT_JOB_ID_METADATA_KEY: str(root_job_id)},
    )


async def _claim(backend: InMemoryBackend, job_id: JobId) -> tuple[JobRow, UUID]:
    """Claim the one pending job in the default queue; return (row, worker id)."""
    worker_id = new_uuid()
    claimed = await backend.dispatch_batch(worker_id, ["default"], 10, _LEASE)
    row = next(row for row in claimed if row.id == job_id)
    return row, worker_id


async def test_tree_with_no_descendants_is_at_rest() -> None:
    """A root nobody fanned out from has no live descendants."""
    backend = _make_backend()

    assert await backend.has_active_descendants(new_job_id()) is False


async def test_pending_descendant_keeps_the_tree_live() -> None:
    backend = _make_backend()
    root_job_id = new_job_id()
    await backend.enqueue(_descendant_of(root_job_id))

    assert await backend.has_active_descendants(root_job_id) is True


async def test_scheduled_descendant_keeps_the_tree_live() -> None:
    """A descendant deferred into the future is still work the tree owes."""
    backend = _make_backend()
    root_job_id = new_job_id()
    await backend.enqueue(_descendant_of(root_job_id, scheduled_at=_NOW + timedelta(hours=1)))

    assert await backend.has_active_descendants(root_job_id) is True


async def test_running_descendant_keeps_the_tree_live() -> None:
    backend = _make_backend()
    root_job_id = new_job_id()
    args = _descendant_of(root_job_id)
    await backend.enqueue(args)
    await _claim(backend, args.id)

    assert await backend.has_active_descendants(root_job_id) is True


async def test_tree_goes_to_rest_when_its_last_descendant_succeeds() -> None:
    """The same row answers True while it runs and False once it is terminal,
    so the read uses stored status rather than latching on first sight."""
    backend = _make_backend()
    root_job_id = new_job_id()
    args = _descendant_of(root_job_id)
    await backend.enqueue(args)
    row, worker_id = await _claim(backend, args.id)
    assert await backend.has_active_descendants(root_job_id) is True

    assert await backend.mark_succeeded(
        args.id, worker_id, {"ok": True}, attempt=row.attempt, claim_epoch=row.claim_epoch
    )

    assert await backend.has_active_descendants(root_job_id) is False


async def test_cancelled_descendant_does_not_keep_the_tree_live() -> None:
    backend = _make_backend()
    root_job_id = new_job_id()
    args = _descendant_of(root_job_id)
    await backend.enqueue(args)
    row, worker_id = await _claim(backend, args.id)

    assert await backend.mark_cancelled(
        args.id, worker_id, attempt=row.attempt, claim_epoch=row.claim_epoch
    )

    assert await backend.has_active_descendants(root_job_id) is False


async def test_terminal_sibling_does_not_mask_a_pending_descendant() -> None:
    """One finished descendant must not make a tree with live work look at rest."""
    backend = _make_backend()
    root_job_id = new_job_id()
    terminal_args = _descendant_of(root_job_id)
    await backend.enqueue(terminal_args)
    row, worker_id = await _claim(backend, terminal_args.id)
    assert await backend.mark_succeeded(
        terminal_args.id,
        worker_id,
        {"ok": True},
        attempt=row.attempt,
        claim_epoch=row.claim_epoch,
    )
    await backend.enqueue(_descendant_of(root_job_id))

    assert await backend.has_active_descendants(root_job_id) is True


async def test_archived_descendant_does_not_keep_the_tree_live() -> None:
    """The prune moves a terminal row out of the hot table; its tree is at rest
    either side of the move, exactly as the SQL never reads ``jobs_archive``."""
    backend = _make_backend()
    root_job_id = new_job_id()
    args = _descendant_of(root_job_id)
    await backend.enqueue(args)
    row, worker_id = await _claim(backend, args.id)
    await backend.mark_succeeded(
        args.id, worker_id, {"ok": True}, attempt=row.attempt, claim_epoch=row.claim_epoch
    )

    backend.advance_clock_to(_NOW + timedelta(hours=2))
    backend.archive_terminal_jobs(retention=timedelta(hours=1), archive_retention=timedelta(days=7))
    assert await backend.get_archived(args.id) is not None

    assert await backend.has_active_descendants(root_job_id) is False


async def test_root_row_is_not_its_own_descendant() -> None:
    """The root carries no marker, so a live root alone is not a live
    descendant: streaming a root's tree depends on this exclusion."""
    backend = _make_backend()
    root_args = make_enqueue_args(scheduled_at=_NOW)

    await backend.enqueue(root_args)

    assert await backend.has_active_descendants(root_args.id) is False


async def test_another_trees_live_rows_are_not_descendants() -> None:
    backend = _make_backend()
    tree_a, tree_b = new_job_id(), new_job_id()
    await backend.enqueue(_descendant_of(tree_b))

    assert await backend.has_active_descendants(tree_a) is False
    assert await backend.has_active_descendants(tree_b) is True


@pytest.mark.parametrize(
    ("marker", "is_lineage"),
    [
        pytest.param(str(_LINEAGE_ROOT), True, id="canonical"),
        pytest.param(str(_LINEAGE_ROOT).upper(), False, id="uppercase"),
        pytest.param(_LINEAGE_ROOT.hex, False, id="hyphenless"),
        pytest.param("{" + str(_LINEAGE_ROOT) + "}", False, id="braced"),
    ],
)
async def test_lineage_parser_and_liveness_read_agree_on_the_marker_form(
    marker: str, is_lineage: bool
) -> None:
    """Both the running job's lineage and the descendant read accept exactly
    one marker form: the canonical lowercase UUID text every writer stores.

    A pre-lineage row can hold another UUID-parseable rendering under the
    reserved key. If the parser counted it while the read's text equality
    could not, the tree would look live to the job and at rest to the stream
    deciding whether to close. A parentless legacy row therefore starts its own
    tree instead of being stitched into one the read cannot see.
    """
    backend = _make_backend()
    args = make_enqueue_args(metadata={ROOT_JOB_ID_METADATA_KEY: marker})
    await backend.enqueue(args)
    stored = await backend.get(args.id)
    assert stored is not None

    lineage = resolve_job_lineage(stored)
    assert lineage.root_job_id == (_LINEAGE_ROOT if is_lineage else None)
    assert lineage.children_root_job_id == (_LINEAGE_ROOT if is_lineage else args.id)
    assert await backend.has_active_descendants(_LINEAGE_ROOT) is is_lineage


@pytest.mark.parametrize("bounds", INVALID_TIMEOUT_BOUNDS, ids=INVALID_TIMEOUT_BOUND_IDS)
async def test_in_memory_rejects_invalid_timeout(bounds: dict[str, object]) -> None:
    """Both backends refuse the same unusable deadline with ``ValueError``, so a
    caller sees one boundary contract whichever backend is behind the client."""
    with pytest.raises(ValueError):
        await _make_backend().has_active_descendants(new_job_id(), **bounds)  # type: ignore[arg-type]  # Why: the invalid arguments are the point of the case.


@pytest.mark.parametrize("bounds", INVALID_TIMEOUT_BOUNDS, ids=INVALID_TIMEOUT_BOUND_IDS)
async def test_postgres_rejects_invalid_timeout_before_pool_checkout(
    bounds: dict[str, object],
) -> None:
    """Postgres validation runs before the pool is touched, so a rejected
    request cannot leak or park a connection."""
    backend = postgres_backend(RefusingPool("has_active_descendants"))

    with pytest.raises(ValueError):
        await backend.has_active_descendants(new_job_id(), **bounds)  # type: ignore[arg-type]  # Why: the invalid arguments are the point of the case.


@pytest.mark.parametrize("bounds", INVALID_TIMEOUT_BOUNDS, ids=INVALID_TIMEOUT_BOUND_IDS)
async def test_shared_read_rejects_invalid_timeout_before_pool_checkout(
    bounds: dict[str, object],
) -> None:
    """The reusable read enforces the deadline contract for direct pool callers."""
    pool = RefusingPool("shared has_active_descendants read")

    with pytest.raises(ValueError):
        await _has_active_descendants(  # type: ignore[arg-type]  # Why: the refusing double deliberately proves no checkout occurs.
            pool, render("taskq"), new_job_id(), **bounds
        )


async def test_postgres_timeout_bounds_pool_acquisition() -> None:
    """A saturated pool must not park the read before its statement starts."""
    pool = AcquireTimeoutPool()
    backend = postgres_backend(pool)

    with pytest.raises(TimeoutError):
        await backend.has_active_descendants(new_job_id(), timeout=0.25)

    assert pool.seen_timeout == 0.25


async def test_fake_backend_reports_no_descendants() -> None:
    """The fake holds no jobs, so its trees are always at rest - the same
    defined-empty answer it gives for every other read."""
    assert await FakeBackend().has_active_descendants(new_job_id()) is False
