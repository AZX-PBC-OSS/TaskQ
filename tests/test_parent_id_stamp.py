"""The fan-out lineage stamps: children carry their parent's id and tree root.

The parent context flows as a contextvar family in
``client/_enqueuer.py``: ``set_parent_tags``/``parent_tags`` for tag
inheritance, the parent job id for the immediate ``parent_id`` linkage,
and the tree root for the forgery-proof ``root_job_id`` lineage. All three
are set together at worker entry (``worker/run.py`` and
``worker/_consumer.py``) and read by every child-creating enqueue arm.

Every enqueue under an ambient parent context stamps ``parent_id`` and
``metadata["root_job_id"]``: ``JobsClient.enqueue`` and all three batch
arms (regular, streaming, fast COPY), and the ``SubJobEnqueuer`` arms. No
context, no stamp. A caller-supplied ``root_job_id`` never survives the
boundary: the library strips it before stamping its own.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import replace
from datetime import UTC, datetime

import pytest
from pydantic import BaseModel, TypeAdapter

import taskq
from taskq._ids import new_job_id
from taskq.actor import ActorRef
from taskq.backend._protocol import JobId, JobRow
from taskq.batch import EnqueueItem
from taskq.batch_policy import AbortBatchAfter
from taskq.client._enqueuer import (
    JobLineage,
    SubJobEnqueuer,
    _parent_job_id_var,
    _parent_tags_var,
    _root_job_id_var,
    current_parent_id,
    current_root_job_id,
    parent_tags,
    resolve_job_lineage,
    set_parent_job_id,
    set_parent_tags,
)
from taskq.client._jobs import JobsClient
from taskq.constants import ROOT_JOB_ID_METADATA_KEY
from taskq.retry import RetryPolicy
from taskq.testing import FakeClock, InMemoryBackend
from taskq.testing.jobs import make_job_row

_NOW = datetime(2025, 1, 1, tzinfo=UTC)


class _Payload(BaseModel):
    value: str = "test"


class _Result(BaseModel):
    ok: bool = True


def _make_actor_ref(name: str = "child", queue: str = "default") -> ActorRef[_Payload, _Result]:
    async def _handler(payload: _Payload) -> _Result:
        return _Result()

    return ActorRef(
        name=name,
        queue=queue,
        fn=_handler,
        wants_ctx=False,
        dependencies={},
        payload_type=_Payload,
        result_adapter=TypeAdapter(_Result),
        retry=RetryPolicy(),
        result_ttl=None,
        singleton=False,
        unique_for=None,
        max_pending=None,
    )


def _make_client(backend: InMemoryBackend) -> JobsClient:
    return JobsClient(backend, clock=FakeClock(_NOW))


def _make_enqueuer(backend: InMemoryBackend) -> SubJobEnqueuer:
    """The autonomous sub-job enqueuer: no LOOP-scope connection, no real pool."""
    return SubJobEnqueuer(
        loop_scope_resolved=None,
        worker_pool=object(),
        backend=backend,
        clock=FakeClock(_NOW),
    )


async def test_single_enqueue_stamps_the_ambient_parent() -> None:
    backend = InMemoryBackend(FakeClock(_NOW))
    client = _make_client(backend)
    parent_id = new_job_id()

    token = _parent_job_id_var.set(parent_id)
    try:
        handle = await client.enqueue(_make_actor_ref(), _Payload())
    finally:
        _parent_job_id_var.reset(token)

    row = await backend.get(handle.job_id)
    assert row is not None
    assert row.parent_id == parent_id


async def test_single_enqueue_without_context_stamps_nothing() -> None:
    backend = InMemoryBackend(FakeClock(_NOW))
    client = _make_client(backend)

    handle = await client.enqueue(_make_actor_ref(), _Payload())
    row = await backend.get(handle.job_id)
    assert row is not None
    assert row.parent_id is None


async def test_public_parent_tags_scopes_jobs_client_parent_id_not_tag_inheritance() -> None:
    """The public context stamps client parentage without inventing tag inheritance."""
    backend = InMemoryBackend(FakeClock(_NOW))
    client = _make_client(backend)
    parent_id = new_job_id()

    with taskq.parent_tags(("tenant-acme",), job_id=parent_id):
        handle = await client.enqueue(_make_actor_ref(), _Payload())

    row = await backend.get(handle.job_id)
    assert row is not None
    assert row.parent_id == parent_id
    assert row.tags == ()


async def test_batch_arm_stamps_every_item() -> None:
    backend = InMemoryBackend(FakeClock(_NOW))
    client = _make_client(backend)
    parent_id = new_job_id()
    items = [EnqueueItem(actor_ref=_make_actor_ref(), payload=_Payload()) for _ in range(3)]

    token = _parent_job_id_var.set(parent_id)
    try:
        batch_handle = await client.enqueue_batch(items)
    finally:
        _parent_job_id_var.reset(token)

    for handle in batch_handle.job_handles:
        row = await backend.get(handle.job_id)
        assert row is not None
        assert row.parent_id == parent_id


async def test_batch_streaming_arm_stamps_items() -> None:
    """The streaming generator builds args lazily; the stamp must survive laziness."""
    from collections.abc import Iterator

    backend = InMemoryBackend(FakeClock(_NOW))
    client = _make_client(backend)
    parent_id = new_job_id()

    def _stream() -> Iterator[EnqueueItem[_Result]]:
        for _ in range(3):
            yield EnqueueItem(actor_ref=_make_actor_ref(), payload=_Payload())

    token = _parent_job_id_var.set(parent_id)
    try:
        batch_handle = await client.enqueue_batch_streaming(_stream())
    finally:
        _parent_job_id_var.reset(token)

    handles = batch_handle.job_handles
    assert len(handles) == 3
    for handle in handles:
        row = await backend.get(handle.job_id)
        assert row is not None
        assert row.parent_id == parent_id


async def test_sub_job_enqueuer_stamps_the_parent() -> None:
    """The worker-side child-creating path: SubJobEnqueuer under the parent context."""
    backend = InMemoryBackend(FakeClock(_NOW))
    enqueuer = _make_enqueuer(backend)
    parent_id = new_job_id()

    token = _parent_job_id_var.set(parent_id)
    try:
        handle = await enqueuer.enqueue(_make_actor_ref(), _Payload())
    finally:
        _parent_job_id_var.reset(token)

    row = await backend.get(handle.job_id)
    assert row is not None
    assert row.parent_id == parent_id


async def test_sub_job_enqueuer_without_context_stamps_nothing() -> None:
    backend = InMemoryBackend(FakeClock(_NOW))
    enqueuer = _make_enqueuer(backend)
    handle = await enqueuer.enqueue(_make_actor_ref(), _Payload())
    row = await backend.get(handle.job_id)
    assert row is not None
    assert row.parent_id is None


async def test_sub_job_managed_batch_stamps_members_and_finalizer() -> None:
    """The managed-batch arm preserves the fan-out ledger on every job,
    including the finalizer that deliberately carries no batch metadata."""
    backend = InMemoryBackend(FakeClock(_NOW))
    enqueuer = _make_enqueuer(backend)
    parent_id = new_job_id()

    token = _parent_job_id_var.set(parent_id)
    try:
        batch = await enqueuer.enqueue_batch(
            [EnqueueItem(actor_ref=_make_actor_ref(), payload=_Payload())],
            failure_policy=AbortBatchAfter(1),
            finalizer=EnqueueItem(actor_ref=_make_actor_ref(name="finalizer"), payload=_Payload()),
        )
    finally:
        _parent_job_id_var.reset(token)

    assert batch.finalizer_handle is not None
    for handle in batch.job_handles:
        row = await backend.get(handle.job_id)
        assert row is not None
        assert row.parent_id == parent_id


async def test_stamp_is_independent_of_tag_inheritance() -> None:
    """inherit_tags=False suppresses tag inheritance, not the ledger stamp.

    The ledger is exact accounting; tags are decoration. A child that
    suppresses its parent's tags is still the parent's child.
    """
    backend = InMemoryBackend(FakeClock(_NOW))
    enqueuer = _make_enqueuer(backend)
    parent_id = new_job_id()

    token = _parent_job_id_var.set(parent_id)
    tags_token = set_parent_tags(("t",))
    try:
        handle = await enqueuer.enqueue(_make_actor_ref(), _Payload(), inherit_tags=False)
    finally:
        _parent_tags_var.reset(tags_token)
        _parent_job_id_var.reset(token)

    row = await backend.get(handle.job_id)
    assert row is not None
    assert row.parent_id == parent_id
    assert row.tags == ()


def test_set_parent_job_id_scopes_to_the_task_not_the_worker() -> None:
    """The stamp's contextvar hygiene: default None, set returns a token, reset restores.

    A worker entry that forgets its reset would leak one job's parent id
    into every later enqueue on the loop. The contract the entry sites
    (run.py, _consumer.py) rely on: the token reset is the only way the
    context unwinds, and the unset default is None.
    """
    assert current_parent_id() is None
    parent_id = new_job_id()
    token = set_parent_job_id(parent_id)
    try:
        assert current_parent_id() == parent_id
    finally:
        _parent_job_id_var.reset(token)
    assert current_parent_id() is None


async def test_concurrent_fan_outs_stamp_in_isolation() -> None:
    """Concurrent fan-outs under contention: the contextvar is TASK-scoped,
    so two parents fanning out on one loop never cross-stamp their children."""
    import asyncio

    backend = InMemoryBackend(FakeClock(_NOW))
    client = _make_client(backend)
    parent_a, parent_b = new_job_id(), new_job_id()

    async def fan_out(parent: JobId, n: int) -> list[JobId]:
        token = set_parent_job_id(parent)
        try:
            handles = []
            for _ in range(n):
                handle = await client.enqueue(_make_actor_ref(), _Payload())
                handles.append(handle.job_id)
            return handles
        finally:
            _parent_job_id_var.reset(token)

    ids_a, ids_b = await asyncio.gather(fan_out(parent_a, 5), fan_out(parent_b, 5))

    for job_id in ids_a:
        row = await backend.get(job_id)
        assert row is not None
        assert row.parent_id == parent_a
    for job_id in ids_b:
        row = await backend.get(job_id)
        assert row is not None
        assert row.parent_id == parent_b


async def test_concurrent_fan_outs_stamp_their_own_root_in_isolation() -> None:
    """Two attempts fanning out on one loop never cross-stamp their roots.

    The root var is task-scoped exactly as the parent id is: a sibling
    attempt's root must not reach a child enqueued under another attempt,
    or that child lands in the wrong tree's progress channel.
    """
    import asyncio

    backend = InMemoryBackend(FakeClock(_NOW))
    client = _make_client(backend)
    root_a, root_b = new_job_id(), new_job_id()

    async def fan_out(root_id: JobId, n: int) -> list[JobId]:
        parent_token = _parent_job_id_var.set(new_job_id())
        root_token = _root_job_id_var.set(root_id)
        try:
            handles = []
            for _ in range(n):
                handle = await client.enqueue(_make_actor_ref(), _Payload())
                handles.append(handle.job_id)
            return handles
        finally:
            _root_job_id_var.reset(root_token)
            _parent_job_id_var.reset(parent_token)

    ids_a, ids_b = await asyncio.gather(fan_out(root_a, 5), fan_out(root_b, 5))

    for job_id in ids_a:
        row = await backend.get(job_id)
        assert row is not None
        assert row.metadata[ROOT_JOB_ID_METADATA_KEY] == str(root_a)
    for job_id in ids_b:
        row = await backend.get(job_id)
        assert row is not None
        assert row.metadata[ROOT_JOB_ID_METADATA_KEY] == str(root_b)


def test_parent_tags_cm_sets_and_resets_both_contextvars() -> None:
    """The worker entry's one context manager: tags and the parent id, reset on all exits."""
    parent_id = new_job_id()

    with pytest.raises(RuntimeError, match="boom"), parent_tags(("t",), job_id=parent_id):
        assert _parent_tags_var.get() == ("t",)
        assert current_parent_id() == parent_id
        raise RuntimeError("boom")

    # Both unwound on the exception path — no stale parent context.
    assert _parent_tags_var.get() == ()
    assert current_parent_id() is None


async def test_nested_public_parent_tags_restores_the_outer_parent_context() -> None:
    """A nested tag scope restores the outer tags and parent id, then clears both on exit."""
    backend = InMemoryBackend(FakeClock(_NOW))
    enqueuer = _make_enqueuer(backend)
    outer_id, inner_id = new_job_id(), new_job_id()

    with taskq.parent_tags(("outer",), job_id=outer_id):
        with taskq.parent_tags(("inner",), job_id=inner_id):
            inner_handle = await enqueuer.enqueue(_make_actor_ref(), _Payload())
        outer_handle = await enqueuer.enqueue(_make_actor_ref(), _Payload())
    after_handle = await enqueuer.enqueue(_make_actor_ref(), _Payload())

    for handle, expected_tags, expected_parent_id in (
        (inner_handle, ("inner",), inner_id),
        (outer_handle, ("outer",), outer_id),
        (after_handle, (), None),
    ):
        row = await backend.get(handle.job_id)
        assert row is not None
        assert row.tags == expected_tags
        assert row.parent_id == expected_parent_id


async def test_public_parent_tags_accepts_plain_uuid_from_job_context() -> None:
    """``parent_tags(..., job_id=ctx.job_id)`` accepts plain ``UUID`` without a cast."""
    import asyncio

    import structlog

    from taskq._ids import new_uuid
    from taskq.context import JobContext

    backend = InMemoryBackend(FakeClock(_NOW))
    enqueuer = _make_enqueuer(backend)
    ctx = JobContext(
        job_id=new_uuid(),
        actor="dispatch_tagged_orders",
        queue="default",
        attempt=1,
        claim_epoch=1,
        worker_id=new_uuid(),
        payload=_Payload(),
        cancel_event=asyncio.Event(),
        jobs=enqueuer,
        log=structlog.get_logger("taskq.test"),
    )

    with taskq.parent_tags(("tenant:acme", "priority:high"), job_id=ctx.job_id):
        handle = await ctx.jobs.enqueue(_make_actor_ref(), _Payload())

    row = await backend.get(handle.job_id)
    assert row is not None
    assert row.tags == ("tenant:acme", "priority:high")
    assert row.parent_id == ctx.job_id
    assert _parent_tags_var.get() == ()
    assert current_parent_id() is None


async def test_nested_public_parent_tags_omitting_job_id_preserves_outer_parent() -> None:
    """An inner ``parent_tags`` omitting ``job_id`` keeps the ambient parent id
    and restores outer tags and parent id cleanly on exit."""
    backend = InMemoryBackend(FakeClock(_NOW))
    enqueuer = _make_enqueuer(backend)
    outer_id = new_job_id()

    with taskq.parent_tags(("outer",), job_id=outer_id):
        with taskq.parent_tags(("inner",)):
            inner_handle = await enqueuer.enqueue(_make_actor_ref(), _Payload())
        outer_handle = await enqueuer.enqueue(_make_actor_ref(), _Payload())
    after_handle = await enqueuer.enqueue(_make_actor_ref(), _Payload())

    for handle, expected_tags, expected_parent_id in (
        (inner_handle, ("inner",), outer_id),
        (outer_handle, ("outer",), outer_id),
        (after_handle, (), None),
    ):
        row = await backend.get(handle.job_id)
        assert row is not None
        assert row.tags == expected_tags
        assert row.parent_id == expected_parent_id


def test_parent_tags_cm_sets_and_resets_the_root_context() -> None:
    """The root sibling is installed and unwound with the other two."""
    root_id = new_job_id()

    with (
        pytest.raises(RuntimeError, match="boom"),
        parent_tags(("t",), job_id=new_job_id(), root_job_id=root_id),
    ):
        assert current_root_job_id() == root_id
        raise RuntimeError("boom")

    assert current_root_job_id() is None


def test_parent_tags_clears_an_enclosing_root_context_when_the_root_is_unknown() -> None:
    """A legacy child's block must not inherit whatever root encloses it.

    ``None`` is a real value here, not "leave it alone": the block always
    sets the root var, so an enclosing attempt's root cannot leak into a
    job whose own root the library cannot prove.
    """
    enclosing_root = new_job_id()
    token = _root_job_id_var.set(enclosing_root)
    try:
        with parent_tags(("t",), job_id=new_job_id(), root_job_id=None):
            assert current_root_job_id() is None
        assert current_root_job_id() == enclosing_root
    finally:
        _root_job_id_var.reset(token)
    assert current_root_job_id() is None


def test_parent_tags_tags_only_nested_scope_preserves_enclosing_lineage() -> None:
    """Omitting both ``job_id`` and ``root_job_id`` leaves enclosing parent and root intact."""
    outer_parent = new_job_id()
    outer_root = new_job_id()
    with parent_tags(("outer",), job_id=outer_parent, root_job_id=outer_root):
        with parent_tags(("inner",)):
            assert current_parent_id() == outer_parent
            assert current_root_job_id() == outer_root
        assert current_parent_id() == outer_parent
        assert current_root_job_id() == outer_root


_LINEAGE_JOB_ID = new_job_id()
_LINEAGE_PARENT_ID = new_job_id()
_LINEAGE_ROOT_ID = new_job_id()


@pytest.mark.parametrize(
    ("parent_id", "metadata", "expected"),
    [
        pytest.param(None, {}, JobLineage(None, _LINEAGE_JOB_ID), id="root-job"),
        pytest.param(
            None,
            {ROOT_JOB_ID_METADATA_KEY: "malformed"},
            JobLineage(None, _LINEAGE_JOB_ID),
            id="root-job-garbage-marker",
        ),
        pytest.param(
            None,
            {ROOT_JOB_ID_METADATA_KEY: str(_LINEAGE_ROOT_ID).upper()},
            JobLineage(None, _LINEAGE_JOB_ID),
            id="root-job-non-canonical-marker",
        ),
        pytest.param(
            _LINEAGE_PARENT_ID,
            {ROOT_JOB_ID_METADATA_KEY: str(_LINEAGE_ROOT_ID)},
            JobLineage(_LINEAGE_ROOT_ID, _LINEAGE_ROOT_ID),
            id="descendant",
        ),
        pytest.param(_LINEAGE_PARENT_ID, {}, JobLineage(None, None), id="legacy-child-no-marker"),
        pytest.param(
            _LINEAGE_PARENT_ID,
            {ROOT_JOB_ID_METADATA_KEY: "not-a-uuid"},
            JobLineage(None, None),
            id="legacy-child-garbage-marker",
        ),
        pytest.param(
            _LINEAGE_PARENT_ID,
            {ROOT_JOB_ID_METADATA_KEY: 12345678901234567890123456789012},
            JobLineage(None, None),
            id="legacy-child-numeric-marker",
        ),
        pytest.param(
            _LINEAGE_PARENT_ID,
            {ROOT_JOB_ID_METADATA_KEY: str(_LINEAGE_ROOT_ID).upper()},
            JobLineage(None, None),
            id="legacy-child-uppercase-marker",
        ),
        pytest.param(
            _LINEAGE_PARENT_ID,
            {ROOT_JOB_ID_METADATA_KEY: _LINEAGE_ROOT_ID.hex},
            JobLineage(None, None),
            id="legacy-child-hyphenless-marker",
        ),
    ],
)
def test_resolve_job_lineage_never_guesses_a_root(
    parent_id: JobId | None,
    metadata: dict[str, object],
    expected: JobLineage,
) -> None:
    """The running job's lineage is the row's own stamp, or unknown.

    A root's children descend from the root itself; a ``parent_id`` alone
    never yields a root, because the immediate parent is not the tree's
    root and no legacy ancestor records one. Only the canonical lowercase
    UUID text the library stamps is a root marker: any other rendering a
    pre-lineage row may hold under the reserved key is unknown lineage, the
    same answer the root-lineage liveness read gives for it.
    """
    row = replace(
        make_job_row(payload={}),
        id=_LINEAGE_JOB_ID,
        parent_id=parent_id,
        metadata=metadata,
    )

    assert resolve_job_lineage(row) == expected


async def test_batch_fast_copy_arm_stamps_items() -> None:
    """The COPY path writes parent_id per row (its own column list member)."""
    from taskq.batch import EnqueueItem

    backend = InMemoryBackend(FakeClock(_NOW))
    client = _make_client(backend)
    parent_id = new_job_id()
    items = [EnqueueItem(actor_ref=_make_actor_ref(), payload=_Payload()) for _ in range(3)]

    token = _parent_job_id_var.set(parent_id)
    try:
        await client.enqueue_batch_fast(items)
    finally:
        _parent_job_id_var.reset(token)

    # The fast arm returns a count, not handles; every row it wrote to
    # the (empty) queue is this batch's.
    rows = [r for r in backend._jobs.values() if r.queue == "default"]
    assert len(rows) == 3
    assert all(r.parent_id == parent_id for r in rows)


async def test_stamp_is_readable_back_via_client_get() -> None:
    """The ledger must be readable, not just writable.

    A read path that drops the column (the hot row, the transactional
    display row) makes a child read back parentless.
    """
    backend = InMemoryBackend(FakeClock(_NOW))
    client = _make_client(backend)
    parent_id = new_job_id()

    token = _parent_job_id_var.set(parent_id)
    try:
        handle = await client.enqueue(_make_actor_ref(), _Payload())
    finally:
        _parent_job_id_var.reset(token)

    # The readback paths: get (hot row), get_row, and a fresh handle.
    handle2 = await client.get(handle.job_id)
    assert handle2 is not None
    assert handle2.row.parent_id == parent_id
    row = await client.get_row(handle.job_id)
    assert row is not None
    assert row.parent_id == parent_id


# ── The root lineage stamp, arm by arm ────────────────────────────────
#
# Every child-creating enqueue arm stamps the ambient root beside the
# parent id and strips any caller-supplied root first. The arms differ
# only in call shape, so one table of writers drives both properties and
# a new arm joins by adding one entry.

_LineageArm = Callable[
    [InMemoryBackend, JobsClient, ActorRef[_Payload, _Result], dict[str, object]],
    Awaitable[list[JobRow]],
]


def _make_sub_job_enqueuer(backend: InMemoryBackend) -> SubJobEnqueuer:
    # Why a plain object for worker_pool: the enqueuer only None-checks it
    # to gate its autonomous fallback arm, which writes through the backend
    # and never dereferences the pool (the in-memory backend has none).
    return SubJobEnqueuer(
        loop_scope_resolved=None,
        worker_pool=object(),  # type: ignore[arg-type]  # Why: marker for the None-check gate, never dereferenced.
        backend=backend,
        clock=FakeClock(_NOW),
    )


async def _rows_written_after(
    backend: InMemoryBackend,
    write: Callable[[], Awaitable[object]],
) -> list[JobRow]:
    """Run *write* and return every job row that appeared because of it."""
    before = set(backend._jobs)  # pyright: ignore[reportPrivateUsage]  # Why: a count-returning arm (fast COPY) hands back no ids; the fresh per-test backend's row diff is the only way to name what it wrote.
    await write()
    rows: list[JobRow] = []
    for job_id in set(backend._jobs) - before:  # pyright: ignore[reportPrivateUsage]  # Why: same row-diff read.
        row = await backend.get(job_id)
        assert row is not None
        rows.append(row)
    return rows


async def _scalar_arm(
    backend: InMemoryBackend,
    client: JobsClient,
    ref: ActorRef[_Payload, _Result],
    metadata: dict[str, object],
) -> list[JobRow]:
    async def _write() -> None:
        await client.enqueue(ref, _Payload(), metadata=dict(metadata))

    return await _rows_written_after(backend, _write)


async def _batch_arm(
    backend: InMemoryBackend,
    client: JobsClient,
    ref: ActorRef[_Payload, _Result],
    metadata: dict[str, object],
) -> list[JobRow]:
    async def _write() -> None:
        await client.enqueue_batch(
            [EnqueueItem(actor_ref=ref, payload=_Payload(), metadata=dict(metadata))],
            finalizer=EnqueueItem(actor_ref=ref, payload=_Payload(), metadata=dict(metadata)),
        )

    return await _rows_written_after(backend, _write)


async def _streaming_managed_batch_arm(
    backend: InMemoryBackend,
    client: JobsClient,
    ref: ActorRef[_Payload, _Result],
    metadata: dict[str, object],
) -> list[JobRow]:
    async def _write() -> None:
        await client.enqueue_batch_streaming(
            iter([EnqueueItem(actor_ref=ref, payload=_Payload(), metadata=dict(metadata))]),
            finalizer=EnqueueItem(actor_ref=ref, payload=_Payload(), metadata=dict(metadata)),
        )

    return await _rows_written_after(backend, _write)


async def _streaming_plain_batch_arm(
    backend: InMemoryBackend,
    client: JobsClient,
    ref: ActorRef[_Payload, _Result],
    metadata: dict[str, object],
) -> list[JobRow]:
    async def _write() -> None:
        await client.enqueue_batch_streaming(
            iter([EnqueueItem(actor_ref=ref, payload=_Payload(), metadata=dict(metadata))])
        )

    return await _rows_written_after(backend, _write)


async def _fast_arm(
    backend: InMemoryBackend,
    client: JobsClient,
    ref: ActorRef[_Payload, _Result],
    metadata: dict[str, object],
) -> list[JobRow]:
    async def _write() -> None:
        await client.enqueue_batch_fast(
            [EnqueueItem(actor_ref=ref, payload=_Payload(), metadata=dict(metadata))]
        )

    return await _rows_written_after(backend, _write)


async def _sub_job_scalar_arm(
    backend: InMemoryBackend,
    client: JobsClient,
    ref: ActorRef[_Payload, _Result],
    metadata: dict[str, object],
) -> list[JobRow]:
    async def _write() -> None:
        await _make_sub_job_enqueuer(backend).enqueue(ref, _Payload(), metadata=dict(metadata))

    return await _rows_written_after(backend, _write)


async def _sub_job_plain_batch_arm(
    backend: InMemoryBackend,
    client: JobsClient,
    ref: ActorRef[_Payload, _Result],
    metadata: dict[str, object],
) -> list[JobRow]:
    async def _write() -> None:
        await _make_sub_job_enqueuer(backend).enqueue_batch(
            [EnqueueItem(actor_ref=ref, payload=_Payload(), metadata=dict(metadata))]
        )

    return await _rows_written_after(backend, _write)


async def _sub_job_transactional_plain_batch_arm(
    backend: InMemoryBackend,
    client: JobsClient,
    ref: ActorRef[_Payload, _Result],
    metadata: dict[str, object],
) -> list[JobRow]:
    enqueuer = SubJobEnqueuer(
        loop_scope_resolved=None,
        worker_pool=None,
        backend=backend,
        clock=FakeClock(_NOW),
        # The in-memory transactional arm buffers without dereferencing the connection.
        transaction_conn=object(),  # type: ignore[arg-type]
    )

    async def _write() -> None:
        await enqueuer.enqueue_batch(
            [EnqueueItem(actor_ref=ref, payload=_Payload(), metadata=dict(metadata))]
        )
        await enqueuer.flush_buffer()

    return await _rows_written_after(backend, _write)


async def _sub_job_managed_batch_arm(
    backend: InMemoryBackend,
    client: JobsClient,
    ref: ActorRef[_Payload, _Result],
    metadata: dict[str, object],
) -> list[JobRow]:
    async def _write() -> None:
        await _make_sub_job_enqueuer(backend).enqueue_batch(
            [EnqueueItem(actor_ref=ref, payload=_Payload(), metadata=dict(metadata))],
            failure_policy=AbortBatchAfter(1),
            finalizer=EnqueueItem(actor_ref=ref, payload=_Payload(), metadata=dict(metadata)),
        )

    return await _rows_written_after(backend, _write)


_LINEAGE_ARMS: list[tuple[str, _LineageArm]] = [
    ("scalar", _scalar_arm),
    ("batch", _batch_arm),
    ("streaming-managed-batch", _streaming_managed_batch_arm),
    ("streaming-plain-batch", _streaming_plain_batch_arm),
    ("fast-batch", _fast_arm),
    ("sub-job-scalar", _sub_job_scalar_arm),
    ("sub-job-plain-batch", _sub_job_plain_batch_arm),
    ("sub-job-transactional-plain-batch", _sub_job_transactional_plain_batch_arm),
    ("sub-job-managed-batch", _sub_job_managed_batch_arm),
]


@pytest.mark.parametrize(("name", "write"), _LINEAGE_ARMS, ids=[name for name, _ in _LINEAGE_ARMS])
async def test_a_caller_cannot_forge_the_root_lineage(name: str, write: _LineageArm) -> None:
    """A caller-supplied ``root_job_id`` is stripped on every enqueue arm.

    The stamp is the tree's identity: a forged one would plant the caller's
    job in a victim's tree, where descendant progress publishing and
    root-tree streaming would treat it as family. Ordinary caller metadata
    survives, so the strip is targeted rather than a blanket drop.
    """
    backend = InMemoryBackend(FakeClock(_NOW))
    client = _make_client(backend)
    victim_root = str(new_job_id())

    rows = await write(
        backend,
        client,
        _make_actor_ref(),
        {ROOT_JOB_ID_METADATA_KEY: victim_root, "note": "user-data"},
    )

    assert rows, f"the {name} arm wrote no row for the assertion to read"
    for row in rows:
        assert ROOT_JOB_ID_METADATA_KEY not in row.metadata, (
            f"the {name} arm let a caller-supplied root_job_id through - "
            f"the job would pose as a descendant of tree {victim_root}"
        )
        assert row.metadata["note"] == "user-data"


@pytest.mark.parametrize(("name", "write"), _LINEAGE_ARMS, ids=[name for name, _ in _LINEAGE_ARMS])
async def test_the_ambient_root_is_stamped_on_every_enqueue_arm(
    name: str, write: _LineageArm
) -> None:
    """Under an ambient attempt, every arm stamps the lineage on every row.

    The root stamp arrives as jsonb text (the value's durable shape), the
    immediate parent arrives beside it, and caller metadata is preserved.
    """
    backend = InMemoryBackend(FakeClock(_NOW))
    client = _make_client(backend)
    parent_id, root_id = new_job_id(), new_job_id()

    parent_token = _parent_job_id_var.set(parent_id)
    root_token = _root_job_id_var.set(root_id)
    try:
        rows = await write(backend, client, _make_actor_ref(), {"note": "user-data"})
    finally:
        _root_job_id_var.reset(root_token)
        _parent_job_id_var.reset(parent_token)

    assert rows, f"the {name} arm wrote no row for the assertion to read"
    for row in rows:
        assert row.parent_id == parent_id
        assert row.metadata[ROOT_JOB_ID_METADATA_KEY] == str(root_id), (
            f"the {name} arm dropped the ambient tree root - its jobs would be "
            "unreachable from the root's progress stream"
        )
        assert row.metadata["note"] == "user-data"
