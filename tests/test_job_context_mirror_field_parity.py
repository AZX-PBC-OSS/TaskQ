"""The testing JobContext IS the production JobContext, plus two harness members.

The class this file guards: an actor-facing field lands on the production
:class:`taskq.context.JobContext` and its test mirrors drift - proven
already: ``snooze_count`` reached all three production
construction sites but not the in-memory runner's ``_StubContext`` or this
testing context, so an actor written to the documented contract failed only
under the test backend. ``taskq/testing/job_context.py`` now subclasses the
production class, so inheritance *is* the field-parity guarantee and
``issubclass`` is its executable form; this file also pins the reverse
direction, that the only public fields the testing class adds are the two
documented harness members.

The behavioural half for the deferral-cycle contract already exists
(``tests/test_stub_context_snooze_count.py`` for the runner,
``tests/test_actor_runner.py::test_actor_runner_snooze_count_parameter_reaches_the_context``
for the fixture). The actor-facing method surface through ``actor_runner`` is
pinned in ``tests/test_mirror_context_actor_surface.py``; ``_StubContext`` is
not walked here - it is a declared minimal subset ("the fields they read"),
and its contract members are behaviour-pinned.
"""

import asyncio
import threading
from collections.abc import Callable
from dataclasses import fields

import pytest
import structlog
from opentelemetry.trace import NonRecordingSpan, SpanContext
from pydantic import BaseModel

from taskq._di.registry import ProviderRegistry
from taskq._di.scopes import build_actor_scope
from taskq._ids import new_uuid
from taskq.backend.clock import SystemClock
from taskq.client._enqueuer import SubJobEnqueuer
from taskq.context import CancelOrigin
from taskq.context import JobContext as ProductionJobContext
from taskq.testing.in_memory import InMemoryBackend, PassthroughPayload
from taskq.testing.job_context import JobContext as MirrorJobContext
from tests._di_scopes import bootstrap_scopes, make_scopes

#: The testing context's documented additions beyond the production field
#: shape. ``deps`` carries fixture-injected collaborators; ``progress_reports``
#: is the harness half of the documented progress contract (the fixture path
#: has no Redis/Postgres wiring, so reports are recorded on the context for the
#: test to inspect rather than published). Everything else - ``cancel_origin``
#: included - is inherited, so a new public field here is a deliberate act,
#: not drift.
_MIRROR_EXTRAS = {"deps", "progress_reports"}


def _public_field_names(cls: type) -> set[str]:
    return {f.name for f in fields(cls) if not f.name.startswith("_")}


def _make_testing_context(
    *,
    abort_requested: threading.Event | None = None,
    cancel_origin: CancelOrigin = CancelOrigin.NONE,
) -> MirrorJobContext[BaseModel]:
    """A testing context over a fresh in-memory backend, with no
    job-specific state."""
    return MirrorJobContext(
        job_id=new_uuid(),
        actor="test_actor",
        queue="default",
        attempt=1,
        claim_epoch=0,
        payload=PassthroughPayload(),
        cancel_event=asyncio.Event(),
        worker_id=new_uuid(),
        jobs=SubJobEnqueuer(
            loop_scope_resolved=None,
            worker_pool=None,
            backend=InMemoryBackend(SystemClock()),
        ),
        log=structlog.get_logger("taskq.test"),
        abort_requested=abort_requested,
        cancel_origin=cancel_origin,
    )


def test_testing_job_context_is_a_production_job_context() -> None:
    """The testing context subclasses the production contract, so an
    ``isinstance`` check, the DI passthrough gate, and a parameter annotated
    ``JobContext[P]`` all accept it. A standalone mirror cannot be passed to
    any of them, which is the defect inheritance removes."""
    assert issubclass(MirrorJobContext, ProductionJobContext)
    assert isinstance(_make_testing_context(), ProductionJobContext)


def test_testing_job_context_extras_are_the_documented_ones() -> None:
    """The public fields this class adds beyond production are exactly the
    documented ``deps`` and ``progress_reports``; anything else is drift."""
    extras = _public_field_names(MirrorJobContext) - _public_field_names(ProductionJobContext)
    assert extras == _MIRROR_EXTRAS, (
        f"testing JobContext grew undocumented extra field(s) {sorted(extras - _MIRROR_EXTRAS)}; "
        "if deliberate, document the addition in the class docstring and register it here"
    )


@pytest.mark.parametrize(
    "context_type",
    [ProductionJobContext, MirrorJobContext],
    ids=["production", "testing-mirror"],
)
def test_positional_construction_preserves_legacy_field_order(
    context_type: Callable[..., ProductionJobContext[BaseModel] | MirrorJobContext[BaseModel]],
) -> None:
    """Every positional slot keeps its established meaning, including the
    testing context's optional harness-state tail."""
    span = NonRecordingSpan(SpanContext(0, 0, is_remote=False))
    cancel_event = asyncio.Event()
    abort_requested = threading.Event()
    progress_reports: list[dict[str, object]] = []
    deps: dict[str, object] = {"collaborator": object()}
    parent_id = new_uuid()
    root_job_id = new_uuid()

    job_id = new_uuid()
    worker_id = new_uuid()
    payload = PassthroughPayload()
    jobs = SubJobEnqueuer(
        loop_scope_resolved=None,
        worker_pool=None,
        backend=InMemoryBackend(SystemClock()),
    )
    log = structlog.get_logger("taskq.test")
    if context_type is ProductionJobContext:
        args = (
            job_id,
            "test_actor",
            "default",
            1,
            0,
            worker_id,
            payload,
            jobs,
            log,
            3,
            span,
            cancel_event,
            parent_id,
            root_job_id,
        )
    else:
        args = (
            job_id,
            "test_actor",
            "default",
            1,
            0,
            payload,
            cancel_event,
            worker_id,
            jobs,
            log,
            3,
            span,
            deps,
            abort_requested,
            progress_reports,
            CancelOrigin.SHUTDOWN,
            parent_id,
            root_job_id,
        )

    ctx = context_type(*args)

    assert ctx.snooze_count == 3
    assert ctx.span is span
    assert ctx.cancel_event is cancel_event
    assert ctx.parent_id == parent_id
    assert ctx.root_job_id == root_job_id
    if isinstance(ctx, MirrorJobContext):
        assert ctx.deps is deps
        assert ctx.abort_requested is abort_requested
        assert ctx.progress_reports is progress_reports
        assert ctx.cancel_origin is CancelOrigin.SHUTDOWN


def test_abort_requested_aliases_the_inherited_sync_cancel_flag() -> None:
    """``abort_requested`` and the inherited ``should_abort()`` read one
    ``threading.Event``: the cancel controller sets the private field, so the
    public spelling cannot hold a stale second copy."""
    ctx = _make_testing_context()

    assert ctx.abort_requested is ctx._abort_requested
    assert ctx.should_abort() is False
    ctx.abort_requested.set()
    assert ctx.should_abort() is True


async def test_progress_report_sinks_are_isolated_between_contexts() -> None:
    """The explicit constructor preserves the field's default-factory
    semantics: recording progress on one job never appears on another."""
    first = _make_testing_context()
    second = _make_testing_context()

    await first.progress(step=1)

    assert len(first.progress_reports) == 1
    assert second.progress_reports == []


def test_cancel_origin_reads_the_inherited_stamp() -> None:
    """``cancel_origin`` is the inherited property over the inherited
    ``_cancel_origin`` state: the constructor value is visible, and the
    controller's post-construction stamp is observed, exactly as in
    production."""
    ctx = _make_testing_context(cancel_origin=CancelOrigin.SHUTDOWN)
    assert ctx.cancel_origin is CancelOrigin.SHUTDOWN

    ctx._set_cancel_origin(CancelOrigin.OPERATOR)
    assert ctx.cancel_origin is CancelOrigin.OPERATOR


def test_cancel_metadata_reads_the_inherited_stamps() -> None:
    """The inherited operator-cancel writer updates the metadata properties
    on the slotted testing subclass just as it does on production."""
    ctx = _make_testing_context()
    assert (ctx.cancel_reason, ctx.cancel_principal) == (None, None)

    ctx._set_cancel_metadata(reason="operator requested", principal="operator@example.com")

    assert ctx.cancel_reason == "operator requested"
    assert ctx.cancel_principal == "operator@example.com"


async def test_di_passthrough_accepts_a_testing_job_context() -> None:
    """The production DI passthrough gate (``build_actor_scope``) accepts a
    testing ``JobContext`` and hands it to the actor scope unchanged; a
    standalone mirror would raise there, so this is the reachable consumer of
    the inheritability claim."""
    ctx = _make_testing_context()

    async def actor_body(
        payload: PassthroughPayload, ctx: ProductionJobContext[PassthroughPayload]
    ) -> None:
        _ = payload, ctx

    registry = ProviderRegistry()
    registry.validate()
    process_scope, thread_scope, loop_scope = make_scopes(registry)
    await bootstrap_scopes(registry, process_scope, thread_scope, loop_scope)
    try:
        async with build_actor_scope(
            registry=registry,
            process_scope=process_scope,
            thread_scope=thread_scope,
            loop_scope=loop_scope,
            actor_func=actor_body,
            actor_name="actor_body",
            passthrough_kwargs={"ctx": ctx, "payload": ctx.payload},
        ) as resolved:
            assert resolved.ctx is ctx
    finally:
        await loop_scope.shutdown()
        await thread_scope.shutdown()
        await process_scope.shutdown()
