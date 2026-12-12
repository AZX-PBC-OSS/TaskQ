"""The ``actor_runner`` fixture's dispatch contract, and its published recipe.

The fixture mirrors production dispatch: it omits ``ctx`` for handlers that do
not declare one, injects only the DI parameters a handler declares, and
derives the simulated lineage through the production ``resolve_job_lineage``.
The tests here pin each of those decisions and the context a handler observes.

The last test runs the guide's published ``actor_runner`` recipe as an
isolated downstream pytest project, so the documented example is executed
exactly as a consumer receives it rather than copied into a private test.
"""

import asyncio
import logging
from pathlib import Path

import pytest
from pydantic import BaseModel

from taskq._ids import new_uuid
from taskq.actor import actor
from taskq.backend._protocol import JobId
from taskq.constants import ROOT_JOB_ID_METADATA_KEY
from taskq.context import (
    JobContext as CtxJobContext,  # Why: the @actor decorator detects the ctx parameter by the production JobContext annotation.
)
from taskq.obs import setup_logging
from taskq.testing.fixtures import ActorRunnerCallable
from taskq.testing.in_memory import InMemoryBackend
from taskq.testing.job_context import JobContext
from taskq.testing.logging import isolated_logging_state
from tests._docs_examples import iter_examples
from tests._downstream_pytest import (
    DOWNSTREAM_PYTEST_INI,
    assert_downstream_session,
    inherited_environment,
    write_downstream_project,
)

# ── return values ──────────────────────────────────────────────


async def test_actor_runner_simple_actor(
    actor_runner: ActorRunnerCallable,
    memory_jobs: InMemoryBackend,
) -> None:
    """A synchronous handler's return value reaches the caller."""

    def my_actor(payload: object, ctx: JobContext[BaseModel]) -> str:
        return "hello"

    result = await actor_runner(my_actor, {"key": "val"}, backend=memory_jobs)
    assert result == "hello"


async def test_actor_runner_async_actor(
    actor_runner: ActorRunnerCallable,
    memory_jobs: InMemoryBackend,
) -> None:
    """An async handler's return value reaches the caller."""

    async def my_async_actor(payload: object, ctx: JobContext[BaseModel]) -> int:
        return 42

    result = await actor_runner(my_async_actor, {"key": "val"}, backend=memory_jobs)
    assert result == 42


async def test_actor_runner_preserves_its_logger_name(
    actor_runner: ActorRunnerCallable,
    memory_jobs: InMemoryBackend,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Delegating context construction keeps the fixture's established log
    identity on records emitted by the actor."""

    def emitting_actor(payload: object, ctx: JobContext[BaseModel]) -> None:
        ctx.log.info("actor-runner-log-identity")

    with isolated_logging_state():
        setup_logging(level="INFO", log_format="json")
        with caplog.at_level(logging.INFO, logger="taskq.testing.actor_runner"):
            await actor_runner(emitting_actor, {}, backend=memory_jobs)

    records = [
        record for record in caplog.records if "actor-runner-log-identity" in record.getMessage()
    ]
    assert [record.name for record in records] == ["taskq.testing.actor_runner"]


# ── cancellation ───────────────────────────────────────────────


async def test_actor_runner_prefired_cancel_event(
    actor_runner: ActorRunnerCallable,
    memory_jobs: InMemoryBackend,
) -> None:
    """A pre-fired ``cancel_event`` makes ``ctx.cancellation_requested`` true."""
    evt = asyncio.Event()
    evt.set()

    observed = False

    def my_actor(payload: object, ctx: JobContext[BaseModel]) -> None:
        nonlocal observed
        observed = ctx.cancellation_requested

    await actor_runner(my_actor, {}, backend=memory_jobs, cancel_event=evt)
    assert observed is True


# ── dependency injection ──────────────────────────────────────────────


async def test_actor_runner_deps_forwarded(
    actor_runner: ActorRunnerCallable,
    memory_jobs: InMemoryBackend,
) -> None:
    """Declared dependency kwargs reach the actor through ``ctx.deps``."""

    class MockHttp:
        pass

    mock_http = MockHttp()
    observed_dep: object | None = None

    def my_actor(payload: object, ctx: JobContext[BaseModel]) -> None:
        nonlocal observed_dep
        assert ctx.deps is not None
        observed_dep = ctx.deps.get("http_client")

    await actor_runner(my_actor, {}, backend=memory_jobs, http_client=mock_http)
    assert observed_dep is mock_http


# ── job identity ───────────────────────────────────────────────────────


async def test_actor_runner_custom_job_id(
    actor_runner: ActorRunnerCallable,
    memory_jobs: InMemoryBackend,
) -> None:
    """A caller-chosen ``job_id`` and ``attempt`` reach the context."""
    custom_id = new_uuid()
    observed_id: object | None = None
    observed_attempt: int | None = None

    def my_actor(payload: object, ctx: JobContext[BaseModel]) -> None:
        nonlocal observed_id, observed_attempt
        observed_id = ctx.job_id
        observed_attempt = ctx.attempt

    await actor_runner(
        my_actor,
        {},
        backend=memory_jobs,
        job_id=custom_id,
        attempt=3,
    )
    assert observed_id == custom_id
    assert observed_attempt == 3


# ── deferral cycles ────────────────────────────────────────────


async def test_actor_runner_snooze_count_parameter_reaches_the_context(
    actor_runner: ActorRunnerCallable,
    memory_jobs: InMemoryBackend,
) -> None:
    """The ``snooze_count`` parameter exercises a deferral-cycled actor
    beyond first dispatch.

    The actor must observe the supplied deferral count rather than the
    fixture's default of zero.
    """
    observed: list[int] = []

    def cycler(payload: object, ctx: JobContext[BaseModel]) -> bool:
        observed.append(ctx.snooze_count)
        return ctx.snooze_count >= 2

    result = await actor_runner(
        cycler,
        {},
        backend=memory_jobs,
        snooze_count=2,
    )

    assert result is True
    assert observed == [2]


# ── ctx omission: handlers that declare no ctx parameter ───────────────


async def test_actor_runner_reports_the_simulated_lineage(
    actor_runner: ActorRunnerCallable,
    memory_jobs: InMemoryBackend,
) -> None:
    """``parent_id`` / ``root_job_id`` reach the context the actor reads.

    Without them a descendant actor could only be exercised through the
    harness as a standalone job, so an actor keyed off ``ctx.root_job_id``
    (a progress publisher, a tree-scoped filter) would look correct under
    the fixture and misbehave under a worker.
    """
    parent_id, root_id = new_uuid(), new_uuid()
    observed: dict[str, object] = {}

    def descendant(payload: object, ctx: JobContext[BaseModel]) -> None:
        observed["parent_id"] = ctx.parent_id
        observed["root_job_id"] = ctx.root_job_id

    await actor_runner(
        descendant,
        {},
        backend=memory_jobs,
        parent_id=parent_id,
        root_job_id=root_id,
    )

    assert observed["parent_id"] == parent_id
    assert observed["root_job_id"] == root_id


async def test_actor_runner_defaults_to_a_standalone_job(
    actor_runner: ActorRunnerCallable,
    memory_jobs: InMemoryBackend,
) -> None:
    """No lineage arguments means no lineage, matching a fresh enqueue."""
    observed: dict[str, object] = {}

    def standalone(payload: object, ctx: JobContext[BaseModel]) -> None:
        observed["parent_id"] = ctx.parent_id
        observed["root_job_id"] = ctx.root_job_id

    await actor_runner(standalone, {}, backend=memory_jobs)

    assert observed["parent_id"] is None
    assert observed["root_job_id"] is None


@pytest.mark.parametrize("lineage", ["root", "descendant", "legacy-child"])
async def test_actor_runner_stamps_the_simulated_lineage_on_child_jobs(
    actor_runner: ActorRunnerCallable,
    memory_jobs: InMemoryBackend,
    lineage: str,
) -> None:
    """``ctx.jobs`` observes the same attempt lineage as the context fields."""

    class _Payload(BaseModel):
        value: int = 0

    @actor(name="actor_runner_lineage_child")
    async def child(payload: _Payload) -> None:
        return None

    job_id = new_uuid()
    parent_id = new_uuid() if lineage != "root" else None
    root_id = new_uuid() if lineage == "descendant" else None
    expected_root_id = job_id if lineage == "root" else root_id
    child_ids: list[JobId] = []

    async def fan_out(payload: object, ctx: JobContext[BaseModel]) -> None:
        child_ids.append((await ctx.jobs.enqueue(child, _Payload())).job_id)

    await actor_runner(
        fan_out,
        {},
        backend=memory_jobs,
        job_id=job_id,
        parent_id=parent_id,
        root_job_id=root_id,
    )

    assert len(child_ids) == 1
    row = await memory_jobs.get(child_ids[0])
    assert row is not None
    assert (row.parent_id, row.metadata.get(ROOT_JOB_ID_METADATA_KEY)) == (
        job_id,
        str(expected_root_id) if expected_root_id is not None else None,
    )


@pytest.mark.parametrize(
    ("has_parent", "expect_child_root_is_self"),
    [(False, True), (True, False)],
    ids=["root-with-non-canonical-marker", "legacy-child-with-non-canonical-marker"],
)
async def test_actor_runner_follows_resolve_job_lineage_for_non_canonical_root_markers(
    actor_runner: ActorRunnerCallable,
    memory_jobs: InMemoryBackend,
    has_parent: bool,
    expect_child_root_is_self: bool,
) -> None:
    """``actor_runner`` delegates to ``resolve_job_lineage`` rather than trusting
    raw caller values: a non-canonical ``root_job_id`` string is rejected just as
    the worker's row parser rejects it."""

    class _Payload(BaseModel):
        value: int = 0

    @actor(name="actor_runner_non_canonical_child")
    async def child(payload: _Payload) -> None:
        return None

    job_id = new_uuid()
    parent_id = new_uuid() if has_parent else None
    non_canonical_root = "0195F0A0-0000-7000-8000-0000000000AA"
    observed_root: list[object] = []
    child_ids: list[JobId] = []

    async def fan_out(payload: object, ctx: JobContext[BaseModel]) -> None:
        observed_root.append(ctx.root_job_id)
        child_ids.append((await ctx.jobs.enqueue(child, _Payload())).job_id)

    await actor_runner(
        fan_out,
        {},
        backend=memory_jobs,
        job_id=job_id,
        parent_id=parent_id,
        root_job_id=non_canonical_root,  # type: ignore[arg-type]  # Why: runtime non-canonical string exercises resolve_job_lineage parity.
    )

    assert observed_root == [None]
    row = await memory_jobs.get(child_ids[0])
    assert row is not None
    expected_marker = str(job_id) if expect_child_root_is_self else None
    assert row.metadata.get(ROOT_JOB_ID_METADATA_KEY) == expected_marker


async def test_actor_runner_omits_ctx_for_payload_only_actor(
    actor_runner: ActorRunnerCallable,
    memory_jobs: InMemoryBackend,
) -> None:
    """A handler declaring no ``ctx`` parameter runs under actor_runner.

    The production call path omits the context for a no-ctx handler
    (calling one WITH a context raises ``TypeError``), so the fixture
    must mirror that decision instead of passing ctx unconditionally.
    """
    seen: dict[str, object] = {}

    async def payload_only(payload: object) -> str:
        seen["payload"] = payload
        return "no-ctx"

    result = await actor_runner(payload_only, {"key": "val"}, backend=memory_jobs)
    assert result == "no-ctx"
    assert seen["payload"] == {"key": "val"}


async def test_actor_runner_forwards_declared_deps_without_ctx(
    actor_runner: ActorRunnerCallable,
    memory_jobs: InMemoryBackend,
) -> None:
    """The common DI shape (deps, no ctx) works: only the dependency
    parameters the handler declared are injected as kwargs, the same
    selectivity the production DI pass applies."""
    mock_http = object()
    observed: object | None = None

    async def handler(payload: object, http_client: object) -> None:
        nonlocal observed
        observed = http_client

    await actor_runner(handler, {}, backend=memory_jobs, http_client=mock_http)
    assert observed is mock_http


async def test_actor_runner_accepts_actor_ref_without_ctx(
    actor_runner: ActorRunnerCallable,
    memory_jobs: InMemoryBackend,
) -> None:
    """An ActorRef is accepted directly and runs without a context
    (the ref's ``wants_ctx`` is False, the production dispatch decision)."""

    class RefPayload(BaseModel):
        value: int

    @actor
    async def ref_actor(payload: RefPayload) -> int:
        return payload.value + 1

    result = await actor_runner(ref_actor, RefPayload(value=1), backend=memory_jobs)
    assert result == 2


async def test_actor_runner_accepts_actor_ref_with_ctx(
    actor_runner: ActorRunnerCallable,
    memory_jobs: InMemoryBackend,
) -> None:
    """A ctx-declaring ActorRef still receives the JobContext."""

    class CtxPayload(BaseModel):
        value: int

    @actor
    async def ref_ctx_actor(payload: CtxPayload, ctx: CtxJobContext[CtxPayload]) -> str:
        return f"ctx-{ctx.job_id}"

    result = await actor_runner(ref_ctx_actor, CtxPayload(value=1), backend=memory_jobs)
    assert isinstance(result, str)
    assert result.startswith("ctx-")


# ── the published recipe, executed downstream ─────────────────


@pytest.fixture(scope="session")
def published_actor_runner_recipe() -> str:
    """The guide's complete ``actor_runner`` test module, verbatim.

    Selected by the marker the guide publishes for downstream-executed test
    modules plus the fixture the recipe consumes; a reworded or reordered
    fence fails this extraction loudly instead of silently selecting nothing.
    """
    recipes = [
        example
        for example in iter_examples()
        if example.path == "docs/guides/testing.md"
        and "extracted and run as an isolated downstream project" in example.info
        and "actor_runner" in example.code
    ]
    assert len(recipes) == 1, (
        "expected exactly one actor_runner recipe fence in docs/guides/testing.md, "
        f"found {len(recipes)}"
    )
    return recipes[0].code + "\n"


def test_published_actor_runner_recipe_passes_downstream(
    tmp_path: Path,
    published_actor_runner_recipe: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The recipe runs standalone and imports this checkout, not an ambient one."""
    root = tmp_path / "downstream"
    root.mkdir()
    write_downstream_project(
        root,
        {
            "pytest.ini": DOWNSTREAM_PYTEST_INI,
            "test_actor_runner_recipe.py": published_actor_runner_recipe,
        },
    )
    wrong_checkout = tmp_path / "wrong-checkout"
    (wrong_checkout / "taskq").mkdir(parents=True)
    (wrong_checkout / "taskq" / "__init__.py").write_text(
        'raise RuntimeError("the downstream project imported the wrong checkout")\n',
        encoding="utf-8",
    )
    monkeypatch.setenv("PYTHONPATH", str(wrong_checkout))

    assert_downstream_session(root, inherited_environment(), (), expected_tests=4)
