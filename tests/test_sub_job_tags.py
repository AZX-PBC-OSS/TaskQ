"""Unit tests for SubJobEnqueuer.enqueue tags parameter and parent-tag inheritance."""

from datetime import UTC, datetime, timedelta
from uuid import UUID

import pytest
from pydantic import BaseModel, TypeAdapter

from taskq.actor import ActorRef
from taskq.backend._protocol import JobId
from taskq.batch import EnqueueItem
from taskq.client._capacity import ActorCapacityCache
from taskq.client._enqueuer import SubJobEnqueuer, _parent_tags_var, set_parent_tags
from taskq.retry import RetryPolicy
from taskq.settings import ActorDefaultsMode
from taskq.testing.clock import FakeClock
from taskq.testing.in_memory import InMemoryBackend

_NOW = datetime(2025, 1, 1, tzinfo=UTC)


class _Payload(BaseModel):
    value: str = "test"


class _Result(BaseModel):
    ok: bool = True


def _make_actor_ref(
    name: str = "child",
    *,
    priority: int = 0,
    tags: tuple[str, ...] | None = None,
) -> ActorRef[_Payload, _Result]:
    async def _handler(payload: _Payload) -> _Result:
        return _Result()

    return ActorRef(
        name=name,
        queue="default",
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
        priority=priority,
        tags=tags,
    )


def _make_enqueuer(
    backend: InMemoryBackend | None = None,
    *,
    actor_defaults: ActorDefaultsMode | None = None,
    capacity_cache: ActorCapacityCache | None = None,
) -> SubJobEnqueuer:
    if backend is None:
        backend = InMemoryBackend(clock=FakeClock(_NOW))
    return SubJobEnqueuer(
        loop_scope_resolved=None,
        worker_pool=object(),
        backend=backend,
        clock=FakeClock(_NOW),
        actor_defaults=actor_defaults,
        capacity_cache=capacity_cache,
    )


class TestSubJobExplicitTags:
    async def test_explicit_tags_no_inheritance(self) -> None:
        """tags= with inherit_tags=False sets only explicit tags."""
        backend = InMemoryBackend(clock=FakeClock(_NOW))
        enqueuer = _make_enqueuer(backend)

        handle = await enqueuer.enqueue(
            _make_actor_ref(),
            _Payload(),
            tags=["alpha", "beta"],
            inherit_tags=False,
        )
        row = await backend.get(handle.job_id)
        assert row is not None
        assert row.tags == ("alpha", "beta")

    async def test_explicit_tags_no_parent_tags_inherit_true(self) -> None:
        """inherit_tags=True (default) with no parent tags and explicit
        tags returns only the explicit tags - no merge with empty parent."""
        backend = InMemoryBackend(clock=FakeClock(_NOW))
        enqueuer = _make_enqueuer(backend)

        handle = await enqueuer.enqueue(
            _make_actor_ref(),
            _Payload(),
            tags=["alpha"],
        )
        row = await backend.get(handle.job_id)
        assert row is not None
        assert row.tags == ("alpha",)

    async def test_tags_validated(self) -> None:
        """Invalid tags raise ValueError."""
        backend = InMemoryBackend(clock=FakeClock(_NOW))
        enqueuer = _make_enqueuer(backend)

        with pytest.raises(ValueError, match="invalid tag"):
            await enqueuer.enqueue(
                _make_actor_ref(),
                _Payload(),
                tags=["-bad"],
            )

    async def test_tags_deduplicated(self) -> None:
        """Duplicate tags are deduplicated."""
        backend = InMemoryBackend(clock=FakeClock(_NOW))
        enqueuer = _make_enqueuer(backend)

        handle = await enqueuer.enqueue(
            _make_actor_ref(),
            _Payload(),
            tags=["alpha", "alpha", "beta"],
            inherit_tags=False,
        )
        row = await backend.get(handle.job_id)
        assert row is not None
        assert row.tags == ("alpha", "beta")


class TestSubJobTagInheritance:
    async def test_inherit_parent_tags_default(self) -> None:
        """With no explicit tags and default inherit_tags=True, sub-job inherits parent tags."""
        backend = InMemoryBackend(clock=FakeClock(_NOW))
        enqueuer = _make_enqueuer(backend)

        token = set_parent_tags(("run-001", "tenant-acme"))
        try:
            handle = await enqueuer.enqueue(_make_actor_ref(), _Payload())
        finally:
            _parent_tags_var.reset(token)

        row = await backend.get(handle.job_id)
        assert row is not None
        assert row.tags == ("run-001", "tenant-acme")

    async def test_inherit_and_merge_tags(self) -> None:
        """Explicit tags merge with parent tags (parent first, deduped)."""
        backend = InMemoryBackend(clock=FakeClock(_NOW))
        enqueuer = _make_enqueuer(backend)

        token = set_parent_tags(("run-001", "tenant-acme"))
        try:
            handle = await enqueuer.enqueue(
                _make_actor_ref(),
                _Payload(),
                tags=["stage-2", "tenant-acme"],
            )
        finally:
            _parent_tags_var.reset(token)

        row = await backend.get(handle.job_id)
        assert row is not None
        assert row.tags == ("run-001", "tenant-acme", "stage-2")

    async def test_no_parent_tags_no_explicit_tags(self) -> None:
        """With no parent tags and no explicit tags, sub-job has empty tags."""
        backend = InMemoryBackend(clock=FakeClock(_NOW))
        enqueuer = _make_enqueuer(backend)

        handle = await enqueuer.enqueue(_make_actor_ref(), _Payload())
        row = await backend.get(handle.job_id)
        assert row is not None
        assert row.tags == ()

    async def test_inherit_false_no_parent_tags(self) -> None:
        """inherit_tags=False with no explicit tags -> empty tags."""
        backend = InMemoryBackend(clock=FakeClock(_NOW))
        enqueuer = _make_enqueuer(backend)

        token = set_parent_tags(("run-001",))
        try:
            handle = await enqueuer.enqueue(
                _make_actor_ref(),
                _Payload(),
                inherit_tags=False,
            )
        finally:
            _parent_tags_var.reset(token)

        row = await backend.get(handle.job_id)
        assert row is not None
        assert row.tags == ()

    async def test_inherit_false_with_explicit_tags(self) -> None:
        """inherit_tags=False with explicit tags -> only explicit tags."""
        backend = InMemoryBackend(clock=FakeClock(_NOW))
        enqueuer = _make_enqueuer(backend)

        token = set_parent_tags(("run-001",))
        try:
            handle = await enqueuer.enqueue(
                _make_actor_ref(),
                _Payload(),
                tags=["custom-tag"],
                inherit_tags=False,
            )
        finally:
            _parent_tags_var.reset(token)

        row = await backend.get(handle.job_id)
        assert row is not None
        assert row.tags == ("custom-tag",)

    async def test_empty_list_tags_unions_to_the_parent_tags(self) -> None:
        """tags=[] with inherit_tags=True and parent tags -> the parent's tags.

        Caller tags union with the parent's, and [] is the identity
        element, so it resolves exactly as ``None`` does. Why this and
        not "[] suppresses": every non-empty list unions, so making the
        empty one suppress puts a discontinuity mid-function - a list
        built by a comprehension that happens to filter down to empty
        would silently drop the parent's tags instead of adding nothing.
        Suppression is spelled ``inherit_tags=False``.
        """
        backend = InMemoryBackend(clock=FakeClock(_NOW))
        enqueuer = _make_enqueuer(backend)

        token = set_parent_tags(("run-001", "tenant-acme"))
        try:
            handle = await enqueuer.enqueue(
                _make_actor_ref(),
                _Payload(),
                tags=[],
            )
        finally:
            _parent_tags_var.reset(token)

        row = await backend.get(handle.job_id)
        assert row is not None
        assert row.tags == ("run-001", "tenant-acme")


class TestSubJobMissingFields:
    async def test_schedule_to_close(self) -> None:
        """schedule_to_close is accepted and stored on the row."""
        backend = InMemoryBackend(clock=FakeClock(_NOW))
        enqueuer = _make_enqueuer(backend)

        deadline = _NOW + timedelta(hours=1)
        handle = await enqueuer.enqueue(
            _make_actor_ref(),
            _Payload(),
            schedule_to_close=deadline,
        )
        row = await backend.get(handle.job_id)
        assert row is not None
        assert row.schedule_to_close == deadline

    async def test_start_to_close(self) -> None:
        """start_to_close is accepted and stored on the row."""
        backend = InMemoryBackend(clock=FakeClock(_NOW))
        enqueuer = _make_enqueuer(backend)

        handle = await enqueuer.enqueue(
            _make_actor_ref(),
            _Payload(),
            start_to_close=timedelta(minutes=30),
        )
        row = await backend.get(handle.job_id)
        assert row is not None
        assert row.start_to_close == timedelta(minutes=30)

    async def test_heartbeat_timeout(self) -> None:
        """heartbeat_timeout is accepted and stored on the row, exactly
        like its sibling per-job deadline knobs: the leader's reclaim
        sweep enforces it (a holder silent past it is crash-reclaimed
        while the global lease is still valid), so dropping it here
        would silently revert the sub-job to lease-only reclamation."""
        backend = InMemoryBackend(clock=FakeClock(_NOW))
        enqueuer = _make_enqueuer(backend)

        handle = await enqueuer.enqueue(
            _make_actor_ref(),
            _Payload(),
            heartbeat_timeout=timedelta(seconds=10),
        )
        row = await backend.get(handle.job_id)
        assert row is not None
        assert row.heartbeat_timeout == timedelta(seconds=10)

        handle = await enqueuer.enqueue(_make_actor_ref(), _Payload())
        row = await backend.get(handle.job_id)
        assert row is not None
        assert row.heartbeat_timeout is None


class TestContextVarIsolation:
    async def test_concurrent_jobs_separate_parent_tags(self) -> None:
        """ContextVar ensures concurrent consumers don't share parent tags."""
        import asyncio

        backend = InMemoryBackend(clock=FakeClock(_NOW))
        enqueuer = _make_enqueuer(backend)

        async def enqueue_with_parent(parent_tags: tuple[str, ...]) -> UUID:
            token = set_parent_tags(parent_tags)
            try:
                handle = await enqueuer.enqueue(_make_actor_ref(), _Payload())
                return handle.job_id
            finally:
                _parent_tags_var.reset(token)

        id1, id2 = await asyncio.gather(
            enqueue_with_parent(("run-a",)),
            enqueue_with_parent(("run-b",)),
        )

        row1 = await backend.get(JobId(id1))
        row2 = await backend.get(JobId(id2))
        assert row1 is not None
        assert row2 is not None
        assert row1.tags == ("run-a",)
        assert row2.tags == ("run-b",)


# ── Actor defaults and the full three-group tag composition ─────────────


class TestSubJobActorDefaults:
    """The child's tags are the union of the actor, parent, and call groups.

    The actor's own declared (or stored) tags lead, the inherited parent tags
    follow, and the per-call tags close the union, first occurrence winning.
    ``TASKQ_ACTOR_DEFAULTS=stored`` swaps only the actor group.
    """

    async def test_three_group_union_keeps_first_occurrence_order(self) -> None:
        backend = InMemoryBackend(clock=FakeClock(_NOW))
        enqueuer = _make_enqueuer(backend)
        child = _make_actor_ref(tags=("actor", "shared"))

        token = set_parent_tags(("parent", "shared"))
        try:
            handle = await enqueuer.enqueue(child, _Payload(), tags=["call", "actor"])
        finally:
            _parent_tags_var.reset(token)

        row = await backend.get(handle.job_id)
        assert row is not None
        assert row.tags == ("actor", "shared", "parent", "call")

    async def test_declared_priority_applies_without_a_per_call_value(self) -> None:
        backend = InMemoryBackend(clock=FakeClock(_NOW))
        enqueuer = _make_enqueuer(backend)

        handle = await enqueuer.enqueue(_make_actor_ref(priority=4), _Payload())
        override = await enqueuer.enqueue(_make_actor_ref(priority=4), _Payload(), priority=0)

        row = await backend.get(handle.job_id)
        assert row is not None
        assert row.priority == 4
        override_row = await backend.get(override.job_id)
        assert override_row is not None
        assert override_row.priority == 0

    async def test_empty_call_tags_do_not_strip_the_actor_defaults(self) -> None:
        """``tags=[]`` is the union identity element, so it adds nothing to the
        actor's tags rather than suppressing them."""
        backend = InMemoryBackend(clock=FakeClock(_NOW))
        enqueuer = _make_enqueuer(backend)

        handle = await enqueuer.enqueue(_make_actor_ref(tags=("actor",)), _Payload(), tags=[])

        row = await backend.get(handle.job_id)
        assert row is not None
        assert row.tags == ("actor",)

    async def test_inherit_tags_false_suppresses_only_the_parent_group(self) -> None:
        """``inherit_tags=False`` drops the parent's tags and keeps the actor's
        own, so a child stays findable by its actor's labels."""
        backend = InMemoryBackend(clock=FakeClock(_NOW))
        enqueuer = _make_enqueuer(backend)

        token = set_parent_tags(("parent",))
        try:
            handle = await enqueuer.enqueue(
                _make_actor_ref(tags=("actor",)), _Payload(), tags=["call"], inherit_tags=False
            )
        finally:
            _parent_tags_var.reset(token)

        row = await backend.get(handle.job_id)
        assert row is not None
        assert row.tags == ("actor", "call")

    async def test_stored_mode_prefers_the_stored_actor_group(self) -> None:
        """Under ``stored`` the stored columns replace the declaration for the
        actor group only: parent inheritance and per-call tags still apply."""
        backend = InMemoryBackend(clock=FakeClock(_NOW))
        backend.register_actor_config(actor="child", default_priority=0, actor_tags=("stored",))
        enqueuer = _make_enqueuer(backend, actor_defaults="stored")

        token = set_parent_tags(("parent",))
        try:
            handle = await enqueuer.enqueue(
                _make_actor_ref(tags=("declared",), priority=7), _Payload(), tags=["call"]
            )
        finally:
            _parent_tags_var.reset(token)

        row = await backend.get(handle.job_id)
        assert row is not None
        assert row.priority == 0
        assert row.tags == ("stored", "parent", "call")

    async def test_derived_enqueuer_inherits_the_shared_cache_mode(self) -> None:
        """The per-slot enqueuer the dispatch path constructs shares the
        loop-level capacity cache, so it resolves the loop's actor-defaults
        mode without declaring a second one."""
        backend = InMemoryBackend(clock=FakeClock(_NOW))
        backend.register_actor_config(actor="child", actor_tags=("stored",))
        loop_enqueuer = _make_enqueuer(backend, actor_defaults="stored")
        derived = _make_enqueuer(backend, capacity_cache=loop_enqueuer.capacity_cache)

        handle = await derived.enqueue(_make_actor_ref(tags=("declared",)), _Payload())

        row = await backend.get(handle.job_id)
        assert row is not None
        assert row.tags == ("stored",)
        assert derived.actor_defaults == "stored"

    async def test_batch_arm_applies_actor_and_item_tags_without_parent_inheritance(self) -> None:
        """``enqueue_batch`` inherits no parent tags (the documented sub-job
        batch contract): each item carries the actor group plus its own tags."""
        backend = InMemoryBackend(clock=FakeClock(_NOW))
        enqueuer = _make_enqueuer(backend)
        child = _make_actor_ref(tags=("actor",))

        token = set_parent_tags(("parent",))
        try:
            handle = await enqueuer.enqueue_batch(
                [
                    EnqueueItem(actor_ref=child, payload=_Payload(), tags=["item"]),
                    EnqueueItem(actor_ref=child, payload=_Payload()),
                ]
            )
        finally:
            _parent_tags_var.reset(token)

        assert [h.row.tags for h in handle.job_handles] == [("actor", "item"), ("actor",)]

    async def test_batch_arm_applies_stored_actor_tags(self) -> None:
        backend = InMemoryBackend(clock=FakeClock(_NOW))
        backend.register_actor_config(actor="child", default_priority=0, actor_tags=("stored",))
        enqueuer = _make_enqueuer(backend, actor_defaults="stored")

        handle = await enqueuer.enqueue_batch(
            [
                EnqueueItem(
                    actor_ref=_make_actor_ref(tags=("declared",), priority=7),
                    payload=_Payload(),
                    tags=["item"],
                )
            ]
        )

        assert handle.job_handles[0].row.priority == 0
        assert handle.job_handles[0].row.tags == ("stored", "item")

    @pytest.mark.parametrize("actor_defaults", ["literal", "stored"])
    async def test_managed_batch_applies_actor_defaults_to_the_finalizer(
        self, actor_defaults: ActorDefaultsMode
    ) -> None:
        """A sub-job managed batch resolves its finalizer by the same mode as
        its members, including an authoritative empty stored tag group."""
        backend = InMemoryBackend(clock=FakeClock(_NOW))
        child = _make_actor_ref(tags=("declared",), priority=7)
        finalizer = _make_actor_ref(
            name="batch_finalizer", tags=("finalizer-declared",), priority=6
        )
        backend.register_actor_config(actor=child.name, default_priority=2, actor_tags=("stored",))
        backend.register_actor_config(actor=finalizer.name, default_priority=0, actor_tags=())
        enqueuer = _make_enqueuer(backend, actor_defaults=actor_defaults)

        handle = await enqueuer.enqueue_batch(
            [EnqueueItem(actor_ref=child, payload=_Payload(), tags=["item"])],
            finalizer=EnqueueItem(actor_ref=finalizer, payload=_Payload(), tags=["call"]),
        )

        expected_member = (
            (2, ("stored", "item")) if actor_defaults == "stored" else (7, ("declared", "item"))
        )
        expected_finalizer = (
            (0, ("call",)) if actor_defaults == "stored" else (6, ("finalizer-declared", "call"))
        )
        assert (handle.item_handles[0].row.priority, handle.item_handles[0].row.tags) == (
            expected_member
        )
        assert handle.finalizer_handle is not None
        assert (
            handle.finalizer_handle.row.priority,
            handle.finalizer_handle.row.tags,
        ) == expected_finalizer
