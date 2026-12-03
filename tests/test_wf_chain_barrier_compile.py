"""The chain barrier's authoring, arming and capacity contract.

A barrier waits on a streaming ``chain_source``: it is born armed with its own
reserved dependency, every static node behind it is stamped as post-barrier,
and the emit-capacity observation exempts only those dependency waits — an
armed barrier behind a full-capacity page must not consume the budget its own
chain needs to drain. The runtime release and the barrier's summary body are a
separately owned seam; this module pins the compile-time surface, the static
rows the create writes, and the capacity authority those rows feed.
"""

# ruff: noqa: S608  # Why: every f-string SQL below interpolates only this module's own throwaway schema identifier; all values are $n-bound.

from __future__ import annotations

import enum
import json
from typing import Any

import asyncpg
import pytest
from pydantic import BaseModel

from taskq import migrate as migrate_mod
from taskq._ids import new_base62
from taskq.migrate import split_statements
from taskq.workflows import (
    Chain,
    ChainBarrierSummary,
    FlowRunner,
    Promise,
    Step,
    StepContext,
    WorkflowApp,
    WorkflowBuildError,
    build,
    chain_barrier,
    chain_source,
    chain_start,
    gather,
    sink,
    step,
)
from taskq.workflows._cli import FlowNodeRow, stuck_lines
from taskq.workflows._emit import observe_emit_capacity
from taskq.workflows.api._graph import BuildGraph
from taskq.workflows.api._graph import Promise as GraphPromise
from taskq.workflows.api._validate import WorkflowValidationError, _run_rules
from taskq.workflows.chain import DONE, Route

BARRIER_MIGRATION = "01.00.45_01_pre_wf_chain_barrier_indexes.sql"


class _Outcome(enum.Enum):
    OK = "ok"


class _OtherReport(BaseModel):
    total: int


async def _leaf(ctx: StepContext, item: object) -> _Outcome:
    del ctx, item
    return _Outcome.OK


async def _source_body(ctx: StepContext) -> None:
    del ctx


_TWO_RECORD_CHAIN = Chain(
    name="barrier-two-record-chain",
    start="leaf",
    steps={"leaf": Step(body=_leaf, outcomes=_Outcome, route=Route({_Outcome.OK: DONE}))},
)


async def _two_record_source_body(ctx: StepContext) -> None:
    await ctx.emit_batch(
        [
            chain_start(_TWO_RECORD_CHAIN, {"record": index}, map_index=index, trace_id=str(index))
            for index in range(2)
        ],
        cursor={"page": 0},
    )


async def _commit_body(ctx: StepContext, summary: ChainBarrierSummary) -> dict[str, object]:
    del ctx
    return summary.model_dump()


async def _unrelated_body(ctx: StepContext, value: object) -> dict[str, object]:
    del ctx
    return {"value": value}


async def _incompatible_consumer(ctx: StepContext, summary: _OtherReport) -> dict[str, object]:
    del ctx, summary
    return {}


def _chain(name: str) -> Chain:
    return Chain(
        name=f"barrier-chain-{name}",
        start="leaf",
        steps={"leaf": Step(body=_leaf, outcomes=_Outcome, route=Route({_Outcome.OK: DONE}))},
    )


def _barrier_app(
    name: str,
    *,
    source_actor: str = "wf",
    source_queue: str = "default",
    actor: str | None = None,
    queue: str | None = None,
    consumer: Any = _commit_body,
) -> Any:
    """Compile the barrier shape: a chain source, its barrier, a downstream
    static consumer, and one unrelated static step (the not-behind-the-barrier
    control)."""
    app = WorkflowApp()

    @app.workflow(name, max_in_flight=2)
    def build_flow() -> Promise[dict[str, object]]:
        src = chain_source(
            _chain(name), _source_body, key="src", actor=source_actor, queue=source_queue
        )
        barrier = chain_barrier(src, actor=actor, queue=queue)
        unrelated = step(_unrelated_body, {"unrelated": True}, key="unrelated")
        sink(unrelated)
        return build(step(consumer, barrier, key="commit"))

    return app.get(name)


def _metadata(raw: object) -> dict[str, object]:
    document = json.loads(raw) if isinstance(raw, str) else raw
    assert isinstance(document, dict)
    return document


# ── the public surface and the valid compile ──────────────────────────────


def test_the_barrier_surface_is_exported_from_the_workflows_root() -> None:
    """``chain_barrier`` and ``ChainBarrierSummary`` are the documented public
    authoring names: importable from the package root, identical to their
    chain-module homes, and both in the package ``__all__``."""
    import taskq.workflows as workflows
    from taskq.workflows.chain import ChainBarrierSummary as ChainModuleSummary

    assert workflows.ChainBarrierSummary is ChainModuleSummary
    assert {"chain_barrier", "ChainBarrierSummary"} <= set(workflows.__all__)


def test_a_barrier_compiles_under_the_sources_derived_key() -> None:
    """The barrier node is ``<source.key>.barrier``, armed with its own
    reserved dependency and NO source edge; the source's resolved placement is
    inherited and the downstream consumer wires the summary."""
    compiled = _barrier_app("barrier_compiles", source_actor="chain-src", source_queue="chain-q")

    barrier = compiled.nodes["src.barrier"]
    assert barrier.kind == "chain_barrier"
    assert barrier.barrier_source == "src"
    assert barrier.parents == ()
    assert (barrier.actor, barrier.queue) == ("chain-src", "chain-q")
    assert compiled.nodes["commit"].parents == ("src.barrier",)


def test_recompiling_the_same_barrier_registers_idempotently() -> None:
    """The compile/registration door is explicitly idempotent for an unchanged
    definition. The barrier's generated summary body must not make a second
    ``app.get`` look like a conflicting workflow definition."""
    app = WorkflowApp()

    @app.workflow("barrier_recompile")
    def build_flow() -> Promise[dict[str, object]]:
        src = chain_source(_chain("recompile"), _source_body, key="src")
        return build(step(_commit_body, chain_barrier(src), key="commit"))

    first = app.get("barrier_recompile")
    second = app.get("barrier_recompile")

    assert first.nodes.keys() == second.nodes.keys()
    assert second.nodes["src.barrier"].kind == "chain_barrier"


def test_the_mermaid_emission_spells_the_barrier_and_its_wait() -> None:
    """The barrier renders as its own diamond node, the wait on the source is
    the dashed edge it truly is (there is no wf_edge), and the downstream edge
    is labelled with the summary the barrier hands over."""
    emission = _barrier_app("barrier_mermaid").mermaid()

    assert '    src.barrier{"src.barrier ⏸ waits on src"}' in emission
    assert "    src -.->|all emitted| src.barrier" in emission
    assert "    src.barrier -->|ChainBarrierSummary| commit" in emission


# ── the compile-time refusals ─────────────────────────────────────────────


def test_the_barrier_is_refused_over_a_non_chain_source() -> None:
    app = WorkflowApp()

    @app.workflow("barrier_over_step")
    def build_flow() -> Promise[ChainBarrierSummary]:
        produced = step(_unrelated_body, {"a": 1}, key="plain")
        return build(chain_barrier(produced))

    with pytest.raises(WorkflowBuildError, match="waits on a chain_source"):
        app.get("barrier_over_step")


def test_a_second_barrier_over_one_source_is_refused() -> None:
    app = WorkflowApp()

    @app.workflow("barrier_twice")
    def build_flow() -> Promise[ChainBarrierSummary]:
        src = chain_source(_chain("twice"), _source_body, key="src")
        first = chain_barrier(src)
        second = chain_barrier(src)
        return build(first, second)

    with pytest.raises(WorkflowBuildError, match="already has a barrier"):
        app.get("barrier_twice")


@pytest.mark.parametrize("field", ["actor", "queue"])
@pytest.mark.parametrize("value", ["", "   ", "\t\n"])
def test_empty_or_whitespace_placement_overrides_are_refused(field: str, value: str) -> None:
    """An explicit override must name a real placement: the inherit sentinel
    is ``None``, so an empty string is a declaration, and a blank one is
    refused before any row exists (the ``ExecutionPolicy`` rule)."""
    app = WorkflowApp()
    name = f"barrier_blank_{field}"

    @app.workflow(name)
    def build_flow() -> Promise[ChainBarrierSummary]:
        src = chain_source(_chain(name), _source_body, key="src")
        return build(chain_barrier(src, **{field: value}))

    with pytest.raises(WorkflowBuildError, match=f"explicit {field} must be a non-empty string"):
        app.get(name)


def test_a_cross_graph_barrier_source_is_convicted_by_e7() -> None:
    """A promise from another recorder is recorded by the verb and refused by
    validate — the same smuggle door every wiring verb uses."""
    app = WorkflowApp()

    @app.workflow("barrier_smuggle")
    def build_flow() -> Promise[ChainBarrierSummary]:
        foreign = GraphPromise("src", None, BuildGraph())
        return build(chain_barrier(foreign))

    rules = [diagnostic.rule for diagnostic in _run_rules(app._compile("barrier_smuggle"))]
    assert "E7-cross-graph-promise" in rules, rules


def test_a_barrier_key_that_shadows_a_chain_step_is_refused() -> None:
    """The derived ``<source.key>.barrier`` key is a node key, never a chain
    step key: the runner resolves chain rows by step key, so a chain step that
    owns the barrier's key would misroute the barrier's own finalize."""
    chain = Chain(
        name="barrier-key-shadow",
        start="leaf",
        steps={
            "leaf": Step(body=_leaf, outcomes=_Outcome, route=Route({_Outcome.OK: DONE})),
            "src.barrier": Step(body=_leaf, outcomes=_Outcome, route=Route({_Outcome.OK: DONE})),
        },
    )
    app = WorkflowApp()

    @app.workflow("barrier_key_shadow")
    def build_flow() -> Promise[ChainBarrierSummary]:
        src = chain_source(chain, _source_body, key="src")
        return build(chain_barrier(src))

    with pytest.raises(WorkflowBuildError, match="declared chain already uses as a step key"):
        app.get("barrier_key_shadow")


def test_a_static_node_wired_after_a_chain_cannot_shadow_its_step_key() -> None:
    """``chain_source``'s clash check runs BEFORE the chain is registered, so it
    can only see the nodes declared so far; the symmetric half belongs to the
    graph's one add choke point. Without it a static node wired after the chain
    takes one of the chain's step keys silently, and the runner — which resolves
    a claimed row through the chain router by step key — misroutes one of the
    two: the chain's records execute the static body, or the static node's own
    row is finalized as a chain step and its fork is discarded."""
    app = WorkflowApp()

    @app.workflow("shadow_after_chain")
    def build_flow() -> Promise[dict[str, object]]:
        src = chain_source(_chain("shadow"), _source_body, key="src")
        return build(step(_unrelated_body, src, key="leaf"))

    with pytest.raises(WorkflowBuildError, match="shadows a declared chain's step key"):
        app.get("shadow_after_chain")


def test_a_post_barrier_node_cannot_shadow_a_chain_step_key() -> None:
    """The barrier's consumer is the shape that corrupts the barrier's own
    arithmetic: ``wf_barrier_steps`` is the chain's step-key tuple, so a static
    node holding one of those keys puts rows the barrier counts as chain
    branches behind a body that is not the chain's — the all-emitted verdict
    then reads a node the chain never emitted."""
    app = WorkflowApp()

    @app.workflow("shadow_behind_barrier")
    def build_flow() -> Promise[dict[str, object]]:
        src = chain_source(_chain("shadow-barrier"), _source_body, key="src")
        barrier = chain_barrier(src)
        return build(step(_commit_body, barrier, key="leaf"))

    with pytest.raises(WorkflowBuildError, match="shadows a declared chain's step key"):
        app.get("shadow_behind_barrier")


def test_a_downstream_consumer_of_the_wrong_payload_model_is_refused_by_e5() -> None:
    """The barrier always hands ``ChainBarrierSummary`` downstream; a consumer
    declaring an unrelated model is a build refusal, not a runtime decode
    death."""
    with pytest.raises(WorkflowValidationError, match="E5-incompatible-consumer"):
        _barrier_app("barrier_bad_consumer", consumer=_incompatible_consumer)


def test_acyclicity_includes_the_barriers_wait_on_its_source() -> None:
    """The source-to-barrier wait is a real dependency even though it has no
    ``wf_edge``. A graph mutation that makes the source consume its own
    downstream commit closes src -> commit -> barrier -> src; E1 must convict
    that cycle instead of letting every row wait forever.
    """
    compiled = _barrier_app("barrier_wait_cycle")
    source = compiled.nodes["src"]
    source.parents = (*source.parents, "commit")

    rules = [diagnostic.rule for diagnostic in _run_rules(compiled)]

    assert rules == ["E1-acyclicity"], rules


# ── the CLI's operator read ───────────────────────────────────────────────


def test_the_cli_reports_an_armed_barrier_as_waiting_on_the_chain() -> None:
    """An armed row is a wait on real work, never the failed-upstream retry
    branch: the remedy must not send the operator to retry a node that did not
    fail."""
    lines = stuck_lines(
        FlowNodeRow(
            step_key="src.barrier",
            status="pending",
            deps_pending=1,
            blocking_reason="chain_barrier",
        ),
        "run-1",
    )
    text = "\n".join(lines)

    assert "BLOCKED — chain_barrier" in text
    assert "waits for its chain source to finish emitting" in text
    assert "remedy: none" in text
    assert "retry the failed upstream" not in text


# ── the create's static rows ──────────────────────────────────────────────


@pytest.mark.integration
async def test_the_create_arms_the_barrier_and_stamps_its_downstream_family(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """The persisted shape: the barrier row is pending with its reserved
    dependency and marker, no edge runs from the source to the barrier, the
    ordinary barrier -> downstream edge exists, and only the barrier family
    carries ``wf_post_barrier``."""
    compiled = _barrier_app("barrier_arming", source_actor="chain-src", source_queue="chain-q")
    claim = await FlowRunner(compiled, wf_pool, wf_schema).create_flow()

    rows = await wf_conn.fetch(
        f'SELECT id, step_key, status, deps_pending, metadata FROM "{wf_schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1",
        claim.flow_id,
    )
    by_key = {row["step_key"]: row for row in rows}
    barrier_meta = _metadata(by_key["src.barrier"]["metadata"])

    assert by_key["src.barrier"]["status"] == "pending"
    assert by_key["src.barrier"]["deps_pending"] == 1
    assert barrier_meta["blocking_reason"] == "chain_barrier"
    assert barrier_meta["wf_post_barrier"] == ["src.barrier"]
    commit_meta = _metadata(by_key["commit"]["metadata"])
    assert commit_meta["wf_post_barrier"] == ["src.barrier"]
    # the barrier -> downstream edge is an ORDINARY join arm, not another
    # barrier: the downstream row carries the standard join-wait stamp.
    assert by_key["commit"]["deps_pending"] == 1
    assert commit_meta["blocking_reason"] == "join"
    assert "wf_post_barrier" not in _metadata(by_key["src"]["metadata"])
    assert "wf_post_barrier" not in _metadata(by_key["unrelated"]["metadata"])

    edges = await wf_conn.fetch(
        f'SELECT parent_id, child_id FROM "{wf_schema}".wf_edge WHERE flow_id = $1',
        claim.flow_id,
    )
    edge_pairs = {(str(edge["parent_id"]), str(edge["child_id"])) for edge in edges}
    source_id, barrier_id, commit_id = (
        str(by_key["src"]["id"]),
        str(by_key["src.barrier"]["id"]),
        str(by_key["commit"]["id"]),
    )
    assert (source_id, barrier_id) not in edge_pairs
    assert (barrier_id, commit_id) in edge_pairs


@pytest.mark.integration
@pytest.mark.parametrize(
    ("actor", "queue", "expected"),
    [
        (None, None, ("chain-src", "chain-q")),
        ("barrier-actor", None, ("barrier-actor", "chain-q")),
        (None, "barrier-q", ("chain-src", "barrier-q")),
        ("barrier-actor", "barrier-q", ("barrier-actor", "barrier-q")),
    ],
)
async def test_the_barrier_inherits_the_sources_placement_and_honors_independent_overrides(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    actor: str | None,
    queue: str | None,
    expected: tuple[str, str],
) -> None:
    """``None`` inherits the chain source's RESOLVED placement (never the
    ``wf``/``default`` defaults); an explicit value overrides that field alone
    while the omitted one still inherits."""
    name = f"barrier_placement_{expected[0]}_{expected[1]}".replace("-", "_")
    compiled = _barrier_app(
        name, source_actor="chain-src", source_queue="chain-q", actor=actor, queue=queue
    )
    claim = await FlowRunner(compiled, wf_pool, wf_schema).create_flow()

    placement = await wf_conn.fetchrow(
        f'SELECT actor, queue FROM "{wf_schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'src.barrier'",
        claim.flow_id,
    )
    assert placement is not None
    assert (placement["actor"], placement["queue"]) == expected


# ── the emit-capacity authority ───────────────────────────────────────────


@pytest.mark.integration
async def test_a_full_width_page_drains_beside_the_barrier_and_its_transitive_family(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """The deadlock case is behavioural, not just an aggregate fixture: with
    ``page_width == max_in_flight == 2`` the source's first page must be
    admitted while the armed barrier and every descendant wait for free. The
    same run pins transitive stamping, and that the admitted page then drains
    through the barrier to completion — the armed barrier never charges the
    budget its own chain needs.
    """
    app = WorkflowApp()

    @app.workflow("barrier_full_width_page", max_in_flight=2)
    def build_flow() -> Promise[dict[str, object]]:
        src = chain_source(_TWO_RECORD_CHAIN, _two_record_source_body, key="src")
        barrier = chain_barrier(src)
        committed = step(_commit_body, barrier, key="commit")
        return build(step(_unrelated_body, committed, key="after"))

    runner = FlowRunner(app.get("barrier_full_width_page"), wf_pool, wf_schema)
    claim = await runner.create_flow()

    # The first pass admits the source's full-width page: the armed barrier and
    # its transitive family wait for free.
    await runner.tick(claim.flow_id)
    rows = await wf_conn.fetch(
        f'SELECT step_key, status, deps_pending, metadata FROM "{wf_schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1",
        claim.flow_id,
    )
    by_key = {row["step_key"]: row for row in rows}
    assert by_key["src"]["status"] == "succeeded"
    assert by_key["src.barrier"]["status"] == "pending"
    assert by_key["src.barrier"]["deps_pending"] == 1
    assert _metadata(by_key["after"]["metadata"])["wf_post_barrier"] == ["src.barrier"]

    # And the same run then drains: the records run, the barrier releases, and
    # the post-barrier consumer executes.
    outcome = await runner.drive(claim.flow_id, tick=0.0, max_ticks=400)
    assert outcome == "terminal"
    rows = await wf_conn.fetch(
        f'SELECT step_key, status FROM "{wf_schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1",
        claim.flow_id,
    )
    by_key = {row["step_key"]: row for row in rows}
    assert sum(row["status"] == "succeeded" and row["step_key"] == "leaf" for row in rows) == 2
    assert by_key["src.barrier"]["status"] == "succeeded"
    assert by_key["commit"]["status"] == "succeeded"
    assert by_key["after"]["status"] == "succeeded"
    root_status = await wf_conn.fetchval(
        f'SELECT status FROM "{wf_schema}".jobs WHERE id = $1', claim.flow_id
    )
    assert root_status == "succeeded"


@pytest.mark.integration
async def test_the_capacity_observation_exempts_only_post_barrier_dependency_waits(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_sql: Any
) -> None:
    """A pending post-barrier row waiting on ITS OWN barrier's dependency is
    not charged against the run's live capacity; an ordinary join-wait row IS
    charged, and a post-barrier row whose dependency resolved is live work and
    is charged too. The exemption is exactly ``pending AND deps_pending > 0 AND
    wf_post_barrier CONTAINS an armed barrier's step key``."""
    from taskq._ids import new_uuid

    flow = new_uuid()
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".jobs (id, actor, queue, payload, status, '
        "max_attempts, retry_kind, step_key, metadata, fairness_key) VALUES "
        "($1, 'flow', 'default', '{}', 'running', 3, 'transient', '__flow__', $2::jsonb, $3)",
        flow,
        json.dumps({"flow_id": str(flow)}),
        str(flow),
    )

    async def seed(step_key: str, deps_pending: int, metadata: dict[str, object]) -> None:
        await wf_conn.execute(
            f'INSERT INTO "{wf_schema}".jobs (id, actor, queue, payload, status, '
            "max_attempts, retry_kind, step_key, deps_pending, metadata, fairness_key) VALUES "
            "($1, 'wf', 'default', '{}', 'pending', 3, 'transient', $2, $3, $4::jsonb, $5)",
            new_uuid(),
            step_key,
            deps_pending,
            json.dumps({"flow_id": str(flow), **metadata}),
            str(flow),
        )

    await seed(
        "src.barrier",
        1,
        {"blocking_reason": "chain_barrier", "wf_post_barrier": ["src.barrier"]},
    )
    await seed("join", 1, {"blocking_reason": "join"})
    await seed("post_barrier_ready", 0, {"wf_post_barrier": ["src.barrier"]})

    observation = await observe_emit_capacity(wf_conn, wf_sql, flow_id=flow)
    # the armed barrier and the ready post-barrier row are exempt/ready; the
    # ordinary join-wait row is charged exactly as it always was.
    assert observation.live_rows == 2, observation
    assert observation.reservations == 0, observation
    assert observation.min_waiting_width is None, observation

    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET deps_pending = 0 '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'src.barrier'",
        flow,
    )
    released = await observe_emit_capacity(wf_conn, wf_sql, flow_id=flow)
    assert released.live_rows == 3, released


@pytest.mark.integration
async def test_a_fanin_behind_two_barriers_stays_exempt_until_both_release(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool, wf_sql: Any
) -> None:
    """A shared downstream wait names BOTH owning barriers.

    Releasing one sibling must not re-charge a fan-in that still cannot run:
    its owning-key list keeps it exempt through the other armed barrier. Once
    both release, the same row is ordinary live work and joins the charge.
    """
    app = WorkflowApp()
    left_chain = Chain(
        name="barrier-shared-left",
        start="left-leaf",
        steps={"left-leaf": Step(body=_leaf, outcomes=_Outcome, route=Route({_Outcome.OK: DONE}))},
    )
    right_chain = Chain(
        name="barrier-shared-right",
        start="right-leaf",
        steps={"right-leaf": Step(body=_leaf, outcomes=_Outcome, route=Route({_Outcome.OK: DONE}))},
    )

    @app.workflow("barrier_shared_fanin", max_in_flight=2)
    def build_flow() -> Promise[list[ChainBarrierSummary]]:
        left = chain_barrier(chain_source(left_chain, _source_body, key="left"))
        right = chain_barrier(chain_source(right_chain, _source_body, key="right"))
        return build(gather([left, right]))

    compiled = app.get("barrier_shared_fanin")
    flow_id = (await FlowRunner(compiled, wf_pool, wf_schema).create_flow()).flow_id
    gather_key = next(key for key, node in compiled.nodes.items() if node.kind == "gather")
    rows = await wf_conn.fetch(
        f'SELECT step_key, metadata FROM "{wf_schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1",
        flow_id,
    )
    metadata = {row["step_key"]: _metadata(row["metadata"]) for row in rows}
    owners = ["left.barrier", "right.barrier"]
    assert metadata[gather_key]["wf_post_barrier"] == owners, metadata[gather_key]

    async def release(barrier: str, *, remaining_dependencies: int) -> None:
        await wf_conn.execute(
            f'UPDATE "{wf_schema}".jobs SET deps_pending = 0, '
            "metadata = metadata - 'blocking_reason' "
            "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = $2",
            flow_id,
            barrier,
        )
        await wf_conn.execute(
            f'UPDATE "{wf_schema}".jobs SET deps_pending = $3 '
            "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = $2",
            flow_id,
            gather_key,
            remaining_dependencies,
        )

    # Two live sources are charged; both armed barriers and their shared wait
    # are exempt. Releasing only the left barrier adds exactly that barrier.
    assert (await observe_emit_capacity(wf_conn, wf_sql, flow_id=flow_id)).live_rows == 2
    await release("left.barrier", remaining_dependencies=1)
    assert (await observe_emit_capacity(wf_conn, wf_sql, flow_id=flow_id)).live_rows == 3

    # With neither owner armed, the released barriers and their now-ready
    # fan-in all count beside the sources.
    await release("right.barrier", remaining_dependencies=0)
    assert (await observe_emit_capacity(wf_conn, wf_sql, flow_id=flow_id)).live_rows == 5


# ── the migration ─────────────────────────────────────────────────────────


def _statement_bodies(sql: str) -> list[str]:
    """Each statement's SQL body with its leading ``--`` comment lines
    stripped (the migration files under test comment with ``--`` only)."""
    bodies: list[str] = []
    for statement in split_statements(sql):
        lines = statement.splitlines()
        index = 0
        while index < len(lines) and lines[index].strip().startswith("--"):
            index += 1
        bodies.append("\n".join(lines[index:]))
    return bodies


def test_the_barrier_migration_is_index_only_and_declares_its_probes() -> None:
    """The new slot carries exactly the index builds and nothing else — no
    ALTER TABLE, no data rewrite — so an upgrade is a few index builds under
    one write-block window."""
    by_name = {migration.filename: migration for migration in migrate_mod.discover()}
    migration = by_name[BARRIER_MIGRATION]
    rendered = migration.render("taskq")
    bodies = _statement_bodies(rendered)

    assert migration.key == "01.00.45_01:pre"
    assert migration.use_transaction is True
    assert len(bodies) == 4, bodies
    assert all(body.upper().lstrip().startswith("CREATE INDEX") for body in bodies), bodies
    assert all("ALTER TABLE" not in body.upper() for body in bodies), bodies

    assert "jobs_wf_chain_barrier_idx" in rendered
    assert "jobs_wf_chain_barrier_walk_idx" in rendered
    assert "jobs_wf_active_step_idx" in rendered
    assert "jobs_wf_static_step_idx" in rendered
    assert "map_index IS NULL" in rendered
    assert "deps_pending > 0" in rendered
    assert 'metadata @> \'{"blocking_reason": "chain_barrier"}\'::jsonb' in rendered
    assert "status IN ('pending', 'scheduled', 'running')" in rendered


@pytest.mark.integration
async def test_the_barrier_indexes_apply_on_top_of_the_previous_train(pg_dsn: str) -> None:
    """Upgrading a schema at the previous tail applies exactly the new file
    and leaves every index VALID with its partial predicate."""
    schema = f"barrier_idx_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        previous = await migrate_mod.apply_pending(conn, schema=schema, target="01.00.44_12")
        assert previous and previous[-1].key == "01.00.44_12:pre"

        upgraded = await migrate_mod.apply_pending(conn, schema=schema)
        assert [migration.key for migration in upgraded] == ["01.00.45_01:pre"]

        definitions = {
            row["indexname"]: str(row["indexdef"])
            for row in await conn.fetch(
                """
                SELECT indexname, indexdef FROM pg_indexes
                WHERE schemaname = $1 AND tablename = 'jobs' AND indexname = ANY($2::text[])
                """,
                schema,
                [
                    "jobs_wf_chain_barrier_idx",
                    "jobs_wf_chain_barrier_walk_idx",
                    "jobs_wf_active_step_idx",
                    "jobs_wf_static_step_idx",
                ],
            )
        }
        assert set(definitions) == {
            "jobs_wf_chain_barrier_idx",
            "jobs_wf_chain_barrier_walk_idx",
            "jobs_wf_active_step_idx",
            "jobs_wf_static_step_idx",
        }
        assert "deps_pending > 0" in definitions["jobs_wf_chain_barrier_idx"]
        assert "chain_barrier" in definitions["jobs_wf_chain_barrier_idx"]
        assert "deps_pending > 0" in definitions["jobs_wf_chain_barrier_walk_idx"]
        assert "step_key" in definitions["jobs_wf_active_step_idx"]
        assert "map_index IS NULL" in definitions["jobs_wf_static_step_idx"]
        assert await migrate_mod.list_invalid_indexes(conn, schema) == []
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


@pytest.mark.integration
async def test_released_barrier_downstream_family_is_charged_beside_armed_sibling_barrier(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
) -> None:
    """In a two-barrier workflow, releasing barrier A makes A's pending
    downstream family ordinary live capacity charge even while unrelated
    sibling barrier B remains armed."""
    from taskq.workflows.engine import render_workflow_sql

    class _Gate(BaseModel):
        verdict: str

    async def _leaf_a(ctx: StepContext, item: object) -> _Outcome:
        del ctx, item
        return _Outcome.OK

    async def _hold_b(ctx: StepContext, item: object) -> _Outcome:
        del item
        await ctx.wait_signal(_Gate, timeout_s=None)
        return _Outcome.OK

    chain_a = Chain(
        name="capacity-scope-a",
        start="leaf-a",
        steps={"leaf-a": Step(body=_leaf_a, outcomes=_Outcome, route=Route({_Outcome.OK: DONE}))},
    )
    chain_b = Chain(
        name="capacity-scope-b",
        start="hold-b",
        steps={"hold-b": Step(body=_hold_b, outcomes=_Outcome, route=Route({_Outcome.OK: DONE}))},
    )

    async def _emit_a(ctx: StepContext) -> None:
        await ctx.emit_batch(
            [chain_start(chain_a, {"index": 0}, map_index=0, trace_id="a-0")],
            cursor={"page": 0},
        )

    async def _emit_b(ctx: StepContext) -> None:
        await ctx.emit_batch(
            [chain_start(chain_b, {"index": 0}, map_index=0, trace_id="b-0")],
            cursor={"page": 0},
        )

    async def _commit_a(ctx: StepContext, summary: ChainBarrierSummary) -> dict[str, object]:
        del ctx
        return {"drained": summary.emitted_records}

    async def _after_a(ctx: StepContext, upstream: dict[str, object]) -> dict[str, object]:
        del ctx
        return {"tail": upstream}

    app = WorkflowApp()

    @app.workflow("two_barrier_scoped_capacity_flow", max_in_flight=8)
    def flow() -> Promise[dict[str, object]]:
        src_a = chain_source(chain_a, _emit_a, key="srcA")
        barrier_a = chain_barrier(src_a)
        commit_a = step(_commit_a, barrier_a, key="commitA")
        after_a = step(_after_a, commit_a, key="afterA")

        src_b = chain_source(chain_b, _emit_b, key="srcB")
        sink(chain_barrier(src_b))
        return build(after_a)

    runner = FlowRunner(app.get("two_barrier_scoped_capacity_flow"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    assert await runner.drive(flow_id, until="held", max_ticks=400) == "held"

    wsql = render_workflow_sql(wf_schema)
    rows = await wf_conn.fetch(
        f'SELECT step_key, status, deps_pending, metadata FROM "{wf_schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key <> '__flow__' ORDER BY id",
        flow_id,
    )
    by_key = {
        row["step_key"]: {**dict(row), "metadata": json.loads(row["metadata"] or "{}")}
        for row in rows
    }

    # Barrier A released (deps_pending=0, marker stripped); barrier B stays armed.
    assert by_key["srcA.barrier"]["status"] == "pending"
    assert int(by_key["srcA.barrier"]["deps_pending"]) == 0
    assert "blocking_reason" not in by_key["srcA.barrier"]["metadata"]
    assert by_key["srcB.barrier"]["status"] == "pending"
    assert int(by_key["srcB.barrier"]["deps_pending"]) == 1
    assert by_key["srcB.barrier"]["metadata"]["blocking_reason"] == "chain_barrier"
    assert by_key["commitA"]["status"] == "pending" and int(by_key["commitA"]["deps_pending"]) == 1
    assert by_key["afterA"]["status"] == "pending" and int(by_key["afterA"]["deps_pending"]) == 1

    live_non_root = sum(1 for row in rows if row["status"] in ("pending", "scheduled", "running"))
    armed = [
        key
        for key, row in by_key.items()
        if row["status"] == "pending"
        and int(row["deps_pending"]) > 0
        and (row["metadata"] or {}).get("blocking_reason") == "chain_barrier"
    ]
    assert armed == ["srcB.barrier"], armed

    observation = await observe_emit_capacity(wf_conn, wsql, flow_id=flow_id)
    assert observation.live_rows == live_non_root - len(armed), (
        "released barrier A's pending downstream family (commitA, afterA) was "
        f"exempted by sibling armed barrier B: live_rows={observation.live_rows}, "
        f"expected={live_non_root - len(armed)} "
        f"(live_non_root={live_non_root}, armed={armed})"
    )


def test_barrier_migration_header_matches_index_build_count_and_static_index_scope() -> None:
    """The barrier migration's header must state the real build count (4) and
    must not claim ``jobs_wf_static_step_idx`` is kept tiny by
    ``map_index IS NULL`` (it indexes every retained static workflow node)."""
    import re

    by_name = {migration.filename: migration for migration in migrate_mod.discover()}
    rendered = by_name[BARRIER_MIGRATION].render("taskq")
    builds = [
        statement for statement in split_statements(rendered) if "CREATE INDEX" in statement.upper()
    ]
    bullets = [line for line in rendered.splitlines() if line.lstrip().startswith("-- * jobs_wf_")]

    count_words = {"one": 1, "two": 2, "three": 3, "four": 4, "five": 5, "six": 6}
    match = re.search(
        r"\b(one|two|three|four|five|six)\b(?:\s+[a-z-]+){0,2}\s+partial indexes\b",
        rendered,
        re.IGNORECASE,
    )
    assert match is not None, (
        "the barrier migration header must state how many partial indexes the file builds"
    )
    claimed = count_words[match.group(1).lower()]
    assert claimed == len(builds) == len(bullets), (
        f"migration header claims {claimed} partial indexes, but file builds "
        f"{len(builds)} and documents {len(bullets)}"
    )
    assert "keeps it tiny" not in rendered.lower(), (
        "jobs_wf_static_step_idx indexes every retained static workflow node and "
        "must not be described as kept tiny by map_index IS NULL"
    )
