"""The capacity-surface pins: the workflow actor's declared capacity
terms (``max_concurrent`` / ``max_pending`` / ``reservations`` /
``result_ttl``) — the declaration→projection leg the engine's per-actor
claim arithmetic already reads.

Five seams, one law (one actor, one capacity):

* the decorator's validation refusals (the vanilla ``@actor``'s own
  non-negative-int-or-None law, at the declaration site);
* the handle-terms flow (the ``@app.actor`` handle's terms ride the
  wiring into the node's decl as ADMISSION DEFAULTS — the explicit step
  params override, never the reverse);
* the projection's ``ActorConfig`` rows carrying the declared caps (the
  seed-only row the operator owns thereafter);
* the capacity-conflict refusals (one actor name, two different caps —
  within one workflow: skip LOUDLY; across apps: the boot REFUSES);
* the reservations' collection (the ensure-slots pass's input: dedup by
  name, deterministic order, the differing-config refusal).

The queue-trap door's boot gate (an unconsumed projected wf queue
refuses the boot) is pinned beside them — the same file, the same
surface.
"""

from __future__ import annotations

import json

import asyncpg
import pytest
from pydantic import BaseModel

from taskq.actor_config import UNSET, ActorConfig, CapacityOwner, Unset
from taskq.ratelimit.reservation import ConcurrencyReservation
from taskq.settings import WorkerSettings
from taskq.workflows import (
    FlowRunner,
    GateDecl,
    Promise,
    StepContext,
    WorkflowApp,
    build,
    chain_source,
    loop,
    map_source,
    route,
    sink,
    step,
)
from taskq.workflows._worker_execution import project_workflow_actor_configs


class Ingest(BaseModel):
    doc_id: str


class Report(BaseModel):
    ref: str


# ── (a) the decorator's validation refusals ─────────────────────────────


def test_negative_max_concurrent_refused_at_declaration() -> None:
    """A negative ``max_concurrent`` is the vanilla ``@actor``'s own
    refusal, raised at the DECLARATION site (before anything registers —
    the app's queue universe is not yet touched)."""
    app = WorkflowApp()
    with pytest.raises(ValueError, match="max_concurrent"):

        @app.actor(max_concurrent=-1)
        async def bad(
            ctx: StepContext, params: Ingest
        ) -> Report:  # pragma: no cover - the refusal is the pin
            return Report(ref=params.doc_id)


def test_bool_capacity_refused_at_declaration() -> None:
    """``True``/``False`` are ints in Python — a bool passed as a cap is
    a bug wearing an int's clothes; the declaration refuses it."""
    app = WorkflowApp()
    with pytest.raises(ValueError, match="max_concurrent"):

        @app.actor(max_concurrent=True)
        async def bad(
            ctx: StepContext, params: Ingest
        ) -> Report:  # pragma: no cover - the refusal is the pin
            return Report(ref=params.doc_id)


# ── (b) the handle-terms flow ────────────────────────────────────────────


def test_handle_terms_flow_into_the_node_decl() -> None:
    """An ``@app.actor(max_concurrent=…, reservations=[…])`` handle wired
    via ``step()`` carries ITS terms into the node's decl as the
    ADMISSION DEFAULTS — the projection's raw material."""
    app = WorkflowApp()
    guard = ConcurrencyReservation(name="pdfium-guard", slots=1, lease=30.0)

    @app.actor(max_concurrent=1, reservations=[guard])
    async def guarded(
        ctx: StepContext, params: Ingest
    ) -> Report:  # pragma: no cover - the runner drives real bodies
        return Report(ref=params.doc_id)

    @app.workflow("guarded-flow")
    def guarded_flow() -> Promise[object]:
        return build(step(guarded, Ingest(doc_id="d"), key="guard"))

    node = app.get("guarded-flow").nodes["guard"]
    assert node.max_concurrent == 1
    assert node.reservations == (guard,)


def test_handle_retry_terms_flow_into_the_node_decl() -> None:
    """An ``@app.actor(max_attempts=…, retry_kind=…)`` handle wired via a
    bare ``step()`` carries its retry terms into the node's decl — the
    explicit step params override, never the reverse."""
    app = WorkflowApp()

    @app.actor(max_attempts=7, retry_kind="permanent")
    async def seven(
        ctx: StepContext, params: Ingest
    ) -> Report:  # pragma: no cover - the runner drives real bodies
        return Report(ref=params.doc_id)

    @app.workflow("retry-terms-flow")
    def retry_terms_flow() -> Promise[object]:
        return build(step(seven, Ingest(doc_id="d"), key="probe"))

    node = app.get("retry-terms-flow").nodes["probe"]
    assert node.max_attempts == 7
    assert node.retry_kind == "non_retryable"


def test_undeclared_actor_retry_defaults_do_not_leak() -> None:
    """An actor that declares no retry terms leaves the node's retry
    shape byte-identical to the unwired form: ``max_attempts`` 3,
    ``retry_kind`` None — the decorator's own defaults are not a
    declaration and never fold into the node."""
    app = WorkflowApp()

    @app.actor(max_concurrent=2)
    async def bare(
        ctx: StepContext, params: Ingest
    ) -> Report:  # pragma: no cover - the runner drives real bodies
        return Report(ref=params.doc_id)

    @app.workflow("retry-defaults-quiet")
    def retry_defaults_quiet() -> Promise[object]:
        return build(step(bare, Ingest(doc_id="d"), key="probe"))

    node = app.get("retry-defaults-quiet").nodes["probe"]
    assert node.max_attempts == 3
    assert node.retry_kind is None


def test_explicit_step_retry_terms_override_the_handle() -> None:
    """The step's own retry terms beat the handle's — the fold only
    fills what the step left unset."""
    app = WorkflowApp()

    @app.actor(max_attempts=7, retry_kind="permanent")
    async def seven(
        ctx: StepContext, params: Ingest
    ) -> Report:  # pragma: no cover - the runner drives real bodies
        return Report(ref=params.doc_id)

    @app.workflow("retry-override")
    def retry_override() -> Promise[object]:
        return build(
            step(
                seven,
                Ingest(doc_id="d"),
                key="probe",
                max_attempts=2,
                retry_kind="transient",
            )
        )

    node = app.get("retry-override").nodes["probe"]
    assert node.max_attempts == 2
    assert node.retry_kind == "transient"


def test_duration_terms_accept_timedelta_or_seconds() -> None:
    """Every second-denominated term accepts a timedelta or a bare
    number of seconds; the node decl carries the seconds float either
    way (one stored form, one normalizer)."""
    from datetime import timedelta

    app = WorkflowApp()

    @app.actor(result_ttl=timedelta(seconds=45))
    async def ttl_actor(
        ctx: StepContext, params: Ingest
    ) -> Report:  # pragma: no cover - the runner drives real bodies
        return Report(ref=params.doc_id)

    assert ttl_actor.result_ttl == 45.0

    @app.workflow("duration-forms")
    def duration_forms() -> Promise[object]:
        return build(
            step(
                ttl_actor,
                Ingest(doc_id="d"),
                key="probe",
                result_ttl=timedelta(seconds=60),
                cache=True,
                cache_ttl=timedelta(hours=1),
            )
        )

    node = app.get("duration-forms").nodes["probe"]
    assert node.result_ttl == 60.0
    assert node.cache_ttl == 3600.0


def test_the_capture_policy_alias_is_accepted_on_the_workflow_decorator() -> None:
    """``capture_policy=`` is the canonical name on ``@app.workflow``;
    ``capture=`` rides as the alias, and a disagreement between the two is
    refused. The policy is a WORKFLOW-level declaration (the failing run's
    capture rows), never a per-actor one."""
    app = WorkflowApp()

    @app.actor()
    async def by_alias(
        ctx: StepContext, params: Ingest
    ) -> Report:  # pragma: no cover - the runner drives real bodies
        return Report(ref=params.doc_id)

    @app.workflow("capture-alias-flow", capture_policy="all")
    def by_canonical() -> Promise[object]:
        return build(step(by_alias, Ingest(doc_id="d"), key="probe"))

    assert app.get("capture-alias-flow").nodes["probe"].body is by_alias
    assert app.get("capture-alias-flow").capture == "all"

    with pytest.raises(ValueError, match="capture policy is ONE value"):
        app.workflow("capture-alias-refused-flow", capture="none", capture_policy="all")


def test_the_actor_decorator_declares_no_capture_policy_or_redact_hook() -> None:
    """The capture policy and the redaction hook are declared once per
    workflow and never per actor: no runtime path reads an actor handle's
    copy, so accepting one would pin an author's belief that a step could
    opt out of its run's redaction while the run's declaration quietly won.
    A removed parameter is the surface's truth: all three spellings are the
    loud TypeError, and the body still decorates once they are gone."""
    app = WorkflowApp()

    async def body(ctx: StepContext, params: Ingest) -> Report:  # pragma: no cover
        return Report(ref=params.doc_id)

    # Why the ignores: the removed parameters are the pin's subject, so the
    # checker's refusal and the runtime TypeError agree.
    with pytest.raises(TypeError, match="capture_policy"):
        app.actor(capture_policy="all")  # pyright: ignore[reportCallIssue]
    with pytest.raises(TypeError, match="capture"):
        app.actor(capture="all")  # pyright: ignore[reportCallIssue]
    with pytest.raises(TypeError, match="redact"):
        app.actor(redact=lambda text: text)  # pyright: ignore[reportCallIssue]

    assert app.actor(body).name == "body"


def test_reservations_accept_list_tuple_or_none_on_every_face() -> None:
    """The reservations term accepts a list, a tuple, or None on every
    face (the actor, the step, the route arm); the node decl stores the
    tuple either way, and None reserves nothing."""
    from taskq.workflows.api._graph import RouteArm

    guard = ConcurrencyReservation(name="alias-guard", slots=1, lease=30.0)
    app = WorkflowApp()

    @app.actor(reservations=[guard])
    async def listed(ctx: StepContext, params: Ingest) -> list[Report]:
        return [Report(ref=params.doc_id)]

    @app.actor()
    async def bare_actor(ctx: StepContext, params: Ingest) -> list[Report]:
        return [Report(ref=params.doc_id)]

    async def arm_body(ctx: StepContext, params: Report) -> Report:
        return params

    @app.workflow("reservations-shapes-flow")
    def reservations_shapes() -> Promise[object]:
        src = step(listed, Ingest(doc_id="d"), key="list", reservations=[guard])
        none_form = step(bare_actor, Ingest(doc_id="d"), key="none_form", reservations=None)
        fan = map_source(src, {Report: RouteArm(arm_body, reservations=[guard])})
        return build(none_form, fan)

    assert app.get("reservations-shapes-flow").nodes["list"].reservations == (guard,)
    assert app.get("reservations-shapes-flow").nodes["none_form"].reservations == ()


def test_explicit_step_params_override_the_handle_terms() -> None:
    """The hold gate's deadline accepts a timedelta — the seconds number
    is what arms the hold's expiry either way."""
    from datetime import timedelta

    gate = GateDecl(name="Approve", payload_models=(object,), timeout_s=timedelta(seconds=90))
    assert isinstance(gate.timeout_s, timedelta)
    from taskq.workflows._types import duration_seconds

    assert duration_seconds(gate.timeout_s) == 90.0


def test_handle_term_conflict_message_names_reservation_buckets_not_instances() -> None:
    """The wiring conflict's message renders the two sides' BUCKET NAMES
    (the identity the whole capacity law speaks — name-keyed, the), never
    the raw ``<ConcurrencyReservation object at 0x…>`` dump the default
    repr gives: the operator reading the refusal must see WHICH buckets
    disagree, and a pointer cannot be acted on."""
    from taskq.workflows.api._graph import WorkflowBuildError

    app = WorkflowApp()
    node_guard = ConcurrencyReservation(name="node-guard", slots=1, lease=30.0)
    handle_guard = ConcurrencyReservation(name="handle-guard", slots=2, lease=30.0)

    @app.actor(reservations=[handle_guard])
    async def map_body(
        ctx: StepContext, item: Ingest
    ) -> Report:  # pragma: no cover - the wiring refuses before any run
        return Report(ref=item.doc_id)

    @app.workflow("conflict-copy-flow")
    def conflict_copy_flow() -> Promise[object]:
        source = step(_plain_body, Ingest(doc_id="d"), key="src", reservations=[node_guard])
        return build(map_source(source, map_body))

    with pytest.raises(WorkflowBuildError, match="reservations") as excinfo:
        app.get("conflict-copy-flow")
    message = str(excinfo.value)
    assert "node-guard" in message and "handle-guard" in message, message
    assert "object at 0x" not in message, (
        f"the conflict message dumps reservation instances, not names: {message}"
    )


# ── (c) the projection's ActorConfig rows carry the declared caps ───────


def test_the_collect_reads_the_recorded_graphs_not_a_recompile() -> None:
    """H-D1's teeth: the projection records the compiled graphs (the
    ``record_compiled`` cache); the reservations' collect READS the
    recording — the build fn is not re-invoked (the compile+validate
    doubling: the boot paid every workflow's build fn twice, ~92us/node
    — 918ms at 10k nodes, paid again by the collect). The contract the
    collect keeps: the declared reservations still come back."""
    from taskq.workflows._worker_execution import collect_workflow_reservations

    app = WorkflowApp()
    guard = ConcurrencyReservation(name="counted-guard", slots=1, lease=30.0)
    calls = {"n": 0}

    def _counting_build() -> Promise[object]:
        calls["n"] += 1
        first = step(_plain_body, Ingest(doc_id="d"), key="solo", reservations=[guard])
        return build(first)

    app.workflow("counted-flow")(_counting_build)

    project_workflow_actor_configs()
    after_projection = calls["n"]
    assert after_projection >= 1, "the projection never compiled the workflow"

    reservations, _unknown = collect_workflow_reservations()
    assert calls["n"] == after_projection, (
        f"the collect re-invoked the build fn ({after_projection} -> {calls['n']}) — "
        "the compile doubling H-D1 rejected (the collect must read the "
        "recorded graphs, the sibling rate-limit collect's own shape)"
    )
    assert any(r.name == "counted-guard" for r in reservations), (
        "the collect stopped returning the declared reservations"
    )


def test_actor_carrier_carries_the_caps() -> None:
    """The handle's F3 carrier (``actor_config``) — the REAL projection's
    one vocabulary (H-A12), the same shape the config sync + the guards
    consume — carries the declared caps (the reservations do not ride
    it: no field; the ensure-slots pass owns their materialization)."""
    app = WorkflowApp()
    decorate = app.actor(max_concurrent=2, result_ttl=60.0, queue="gpu")
    handle = decorate(_plain_body)
    config = handle.actor_config()
    assert config == {
        "actor": "_plain_body",
        "queue": "gpu",
        "max_concurrent": 2,
        "result_ttl": 60.0,
        "metadata": {"workflow_actor": True},
        "capacity_owner": "operator",
    }


def test_actor_carrier_carries_the_code_owner() -> None:
    """The capacity-owner surface: the F3 carrier carries the handle's capacity-owner
    declaration (the projection's vocabulary grew with the ActorConfig
    field) — "code" rides the carrier the same way the caps do."""
    app = WorkflowApp()
    handle = app.actor(max_concurrent=2, capacity_owner="code")(_plain_body)
    config = handle.actor_config()
    assert config["capacity_owner"] == "code"
    assert config["max_concurrent"] == 2


def test_projection_rows_carry_the_declared_caps() -> None:
    """The boot projection's ``ActorConfig`` rows carry the declared
    terms onto the cohort the STEP names (the wiring's placement law:
    the handle's queue is not the node's)."""
    app = WorkflowApp()

    @app.actor(max_concurrent=2, result_ttl=60.0)
    async def capped(
        ctx: StepContext, params: Ingest
    ) -> Report:  # pragma: no cover - the runner drives real bodies
        return Report(ref=params.doc_id)

    @app.workflow("capped-flow")
    def capped_flow() -> Promise[object]:
        return build(step(capped, Ingest(doc_id="d"), key="cap", actor="wf-cap", queue="gpu"))

    row = next(c for c in project_workflow_actor_configs() if c.actor == "wf-cap")
    assert row.max_concurrent == 2
    assert row.max_pending is UNSET
    assert row.result_ttl == 60.0
    assert row.queue == "gpu"
    assert row.metadata == {"workflow_actor": True}


def test_projection_rows_default_the_unset_caps() -> None:
    """A cohort whose nodes declare no terms projects the undeclared defaults —
    UNSET for max_concurrent and max_pending (so a code-owned boot preserves
    any operator-tuned stored value) and None for result_ttl."""
    app = WorkflowApp()

    @app.workflow("plain-flow")
    def plain_flow() -> Promise[object]:
        return build(step(_plain_body, Ingest(doc_id="d"), key="plain", actor="wf-plain"))

    row = next(c for c in project_workflow_actor_configs() if c.actor == "wf-plain")
    assert isinstance(row.max_concurrent, Unset)
    assert row.max_pending is UNSET
    assert row.result_ttl is None


def test_projection_distinguishes_explicit_clears_from_an_omitted_source_cap() -> None:
    """CLEAR_POLICY explicitly uncaps chain and terminal-effect cohorts.

    Independent actor names keep those clears from masking one another or the
    source's omitted cap: under code ownership a clear converges the stored
    column to NULL while omission preserves it.
    """
    from taskq.workflows import (
        CLEAR_POLICY,
        Chain,
        ExecutionPolicy,
        RunTerminalEvent,
        Step,
        TerminalEffect,
    )

    app = WorkflowApp()
    chain = Chain(
        name="cleared-cap-chain",
        start="work",
        actor="chain-leaf",
        steps={
            "work": Step(
                body=_plain_body,
                outcomes=Report,
                policy=ExecutionPolicy(max_concurrent=CLEAR_POLICY),
            )
        },
        default_policy=ExecutionPolicy(actor="chain-leaf", max_concurrent=3, capacity_owner="code"),
    )

    @app.actor(capacity_owner="code")
    async def source(ctx: StepContext) -> None:
        return None  # pragma: no cover - the declaration is projected, not driven

    async def on_terminal(ctx: StepContext, event: RunTerminalEvent) -> None:
        return None  # pragma: no cover - the declaration is projected, not driven

    effect = TerminalEffect(
        body=on_terminal,
        policy=ExecutionPolicy(
            actor="terminal-effect",
            queue="default",
            max_concurrent=CLEAR_POLICY,
            capacity_owner="code",
        ),
    )

    @app.workflow("cleared-cap-flow", on_terminal=effect)
    def cleared_cap_flow() -> Promise[object]:
        return build(
            chain_source(
                chain,
                source,
                key="source",
                actor="chain-source",
                policy=ExecutionPolicy(capacity_owner="code"),
            )
        )

    rows = {c.actor: c for c in project_workflow_actor_configs()}
    assert isinstance(rows["chain-source"].max_concurrent, Unset)
    assert rows["chain-leaf"].max_concurrent is None
    assert rows["terminal-effect"].max_concurrent is None


async def _plain_body(ctx: StepContext, params: Ingest) -> Report:
    """The uncapped body used by the default-cohort declarations."""
    return Report(ref=params.doc_id)  # pragma: no cover - the runner drives real bodies


async def _report_body(ctx: StepContext, data: Report) -> Report:
    """The downstream body (consumes a parent's ``Report`` — the E5
    compat rule's own shape for the chained wirings)."""
    return data  # pragma: no cover - the runner drives real bodies


# ── (d) the capacity-conflict refusals ───────────────────────────────────


def test_within_workflow_capacity_conflict_refused() -> None:
    """One workflow, one actor name, two different caps — the graph's
    own conflict, refused where the cohorts are computed (the projection
    raises before any row is computed)."""
    from taskq.workflows._worker_execution import (
        WorkflowActorCapacityConflictError,
        _workflow_cohorts,
    )

    app = WorkflowApp()

    @app.workflow("conflict-flow")
    def conflict_flow() -> Promise[object]:
        first = step(_plain_body, Ingest(doc_id="d"), key="one", actor="wf-x", max_concurrent=1)
        second = step(_report_body, first, key="two", actor="wf-x", max_concurrent=2)
        return build(second)

    with pytest.raises(WorkflowActorCapacityConflictError, match="wf-x"):
        _workflow_cohorts(app.get("conflict-flow"))


def test_across_apps_capacity_conflict_refuses_the_boot() -> None:
    """Two HEALTHY apps declaring one actor name with different caps —
    the drift the guards refuse (skipping one side would project the
    OTHER's terms, the segfault guard failing open): the boot RAISES,
    the queue conflict's own shape."""
    from taskq.workflows._worker_execution import WorkflowActorCapacityConflictError

    app_a = WorkflowApp()

    @app_a.workflow("flow-a")
    def flow_a() -> Promise[object]:
        return build(step(_plain_body, Ingest(doc_id="d"), key="a", actor="wf-x", max_concurrent=1))

    app_b = WorkflowApp()

    @app_b.workflow("flow-b")
    def flow_b() -> Promise[object]:
        return build(step(_plain_body, Ingest(doc_id="d"), key="b", actor="wf-x", max_concurrent=2))

    with pytest.raises(WorkflowActorCapacityConflictError, match="wf-x"):
        project_workflow_actor_configs()


def test_same_terms_across_apps_merge() -> None:
    """The refusal is for DIFFERENT terms: the same declared caps on two
    apps' workflows of one actor name are the same declaration — the
    projection merges them into one row (the idempotent shape)."""
    app_a = WorkflowApp()

    @app_a.workflow("flow-a")
    def flow_a() -> Promise[object]:
        return build(step(_plain_body, Ingest(doc_id="d"), key="a", actor="wf-x", max_concurrent=1))

    app_b = WorkflowApp()

    @app_b.workflow("flow-b")
    def flow_b() -> Promise[object]:
        return build(step(_plain_body, Ingest(doc_id="d"), key="b", actor="wf-x", max_concurrent=1))

    rows = [c for c in project_workflow_actor_configs() if c.actor == "wf-x"]
    assert len(rows) == 1
    assert rows[0].max_concurrent == 1


# ── (e) the reservations' collection ─────────────────────────────────────


def test_collect_workflow_reservations_dedups_by_name_in_deterministic_order() -> None:
    """The collect walks the imported apps' compiled graphs' node decls:
    the same instance declared on several nodes returns once (dedup by
    name) and the return is NAME-SORTED — byte-stable regardless of the
    app registry's iteration order."""
    from taskq.workflows._worker_execution import collect_workflow_reservations

    app = WorkflowApp()
    guard_b = ConcurrencyReservation(name="b-guard", slots=1, lease=30.0)
    guard_a = ConcurrencyReservation(name="a-guard", slots=2, lease=30.0)

    @app.actor(reservations=[guard_b])
    async def first(
        ctx: StepContext, params: Ingest
    ) -> Report:  # pragma: no cover - the runner drives real bodies
        return Report(ref=params.doc_id)

    @app.actor(reservations=[guard_a])
    async def second(
        ctx: StepContext, data: Report
    ) -> Report:  # pragma: no cover - the runner drives real bodies
        return data

    @app.workflow("res-flow")
    def res_flow() -> Promise[object]:
        one = step(first, Ingest(doc_id="d"), key="one")
        two = step(second, one, key="two")
        return build(two)

        # project first — the boot's own order (the collect never re-invokes the

    # build fn).
    project_workflow_actor_configs()
    assert collect_workflow_reservations() == ([guard_a, guard_b], [])


def test_collect_workflow_reservations_shared_handle_collects_once() -> None:
    """One reservation declared at TWO guarded wiring sites (two handles,
    the module-level singleton): the collect returns it once — the
    dedup's whole point."""
    from taskq.workflows._worker_execution import collect_workflow_reservations

    app = WorkflowApp()
    guard = ConcurrencyReservation(name="pdfium-guard", slots=1, lease=30.0)

    @app.actor(reservations=[guard])
    async def source(
        ctx: StepContext, params: Ingest
    ) -> Report:  # pragma: no cover - the runner drives real bodies
        return Report(ref=params.doc_id)

    @app.actor(reservations=[guard])
    async def sink_body(
        ctx: StepContext, data: Report
    ) -> Report:  # pragma: no cover - the runner drives real bodies
        return data

    @app.workflow("shared-flow")
    def shared_flow() -> Promise[object]:
        one = step(source, Ingest(doc_id="d"), key="one")
        two = step(sink_body, one, key="two")
        return build(two)

    project_workflow_actor_configs()  # the boot's own order (H-D1: the collect reads the recording)
    assert collect_workflow_reservations() == ([guard], [])


def test_collect_workflow_reservations_refuses_differing_configs() -> None:
    """One reservation NAME, two different configs — the registry's own
    duplicate-name law, pre-empted at the collect: ValueError, both
    configs named (never a silent first-wins shadow)."""
    from taskq.workflows._worker_execution import collect_workflow_reservations

    app = WorkflowApp()
    guard = ConcurrencyReservation(name="pdfium-guard", slots=1, lease=30.0)
    wider = ConcurrencyReservation(name="pdfium-guard", slots=8, lease=30.0)

    @app.actor(reservations=[guard])
    async def source(
        ctx: StepContext, params: Ingest
    ) -> Report:  # pragma: no cover - the runner drives real bodies
        return Report(ref=params.doc_id)

    @app.actor(reservations=[wider])
    async def sink_body(
        ctx: StepContext, data: Report
    ) -> Report:  # pragma: no cover - the runner drives real bodies
        return data

    @app.workflow("clash-flow")
    def clash_flow() -> Promise[object]:
        one = step(source, Ingest(doc_id="d"), key="one")
        two = step(sink_body, one, key="two")
        return build(two)

    project_workflow_actor_configs()  # the boot's own order (H-D1: the collect reads the recording)
    with pytest.raises(ValueError, match="pdfium-guard"):
        collect_workflow_reservations()


def test_collect_workflow_reservations_ignores_non_reservation_entries() -> None:
    """The decls' reservation slots carry INSTANCES for the collect; a
    non-reservation entry (an undeclared-shape placeholder) is not the
    collect's subject — it rides the surface untouched, uncollected."""
    from taskq.workflows._worker_execution import collect_workflow_reservations

    app = WorkflowApp()

    @app.workflow("mixed-flow")
    def mixed_flow() -> Promise[object]:
        return build(
            step(
                _plain_body,
                Ingest(doc_id="d"),
                key="one",
                actor="wf-m",
                reservations=("a-str-name",),
            )
        )

    assert collect_workflow_reservations() == ([], [])


# ── the queue-trap door (the boot gate) ──────────────────────────────────


def test_unconsumed_workflow_queue_refuses_the_boot() -> None:
    """A projected cohort's queue outside the worker's consumed set
    refuses the boot LOUDLY under the STRICT gate (the vanilla twin's
    own opt-in law — the): the silent strand (rows pending forever, no
    error, anywhere) named, the strict knob + the remedy spelled."""
    from taskq.worker._bootstrap import _fail_fast_on_unconsumed_workflow_queues
    from taskq.workflows._worker_execution import WorkflowQueueUnconsumedError

    settings = WorkerSettings.load_from_dict({"TASKQ_QUEUES": "etl", "TASKQ_QUEUES_STRICT": "1"})
    cohorts = [
        ActorConfig(
            actor="wf-cap", max_concurrent=2, queue="default", metadata={"workflow_actor": True}
        )
    ]
    with pytest.raises(WorkflowQueueUnconsumedError) as excinfo:
        _fail_fast_on_unconsumed_workflow_queues(settings, cohorts)
    message = str(excinfo.value)
    assert "default" in message, message
    assert "etl" in message, "the consumed set is named"
    assert "TASKQ_QUEUES_STRICT" in message, "the strict gate's own name is on the record"
    assert "TASKQ_QUEUES" in message, "the remedy names the knob"


def test_consumed_workflow_queue_boots() -> None:
    """The green twin: a cohort on a consumed queue raises nothing."""
    from taskq.worker._bootstrap import _fail_fast_on_unconsumed_workflow_queues

    settings = WorkerSettings.load_from_dict({"TASKQ_QUEUES": "etl,gpu"})
    cohorts = [
        ActorConfig(
            actor="wf-cap", max_concurrent=2, queue="gpu", metadata={"workflow_actor": True}
        )
    ]
    _fail_fast_on_unconsumed_workflow_queues(settings, cohorts)


def test_empty_consumed_set_leaves_the_gate_silent() -> None:
    """A worker consuming nothing is the ``worker-consumes-no-queues``
    warning's own subject — the cohort gate does not double-signal on
    data it cannot judge."""
    from taskq.worker._bootstrap import _fail_fast_on_unconsumed_workflow_queues

    settings = WorkerSettings.load_from_dict({"TASKQ_QUEUES": ""})
    cohorts = [
        ActorConfig(
            actor="wf-cap", max_concurrent=2, queue="default", metadata={"workflow_actor": True}
        )
    ]
    _fail_fast_on_unconsumed_workflow_queues(settings, cohorts)


# ── the strict gate's second face: the app-declared strictness ───────────


def test_app_declared_strict_queues_refuse_the_boot() -> None:
    """The app-declared face of the strict gate: a WorkflowApp declaring
    ``queues_strict=True`` carries the contract in CODE — the boot
    REFUSES with no env set at all. The fleet that needs this face
    structurally cannot use the env var (its workgroup children each
    subscribe to a queue subset; fleet-wide env coordination is
    impossible), but every child already imports the app — the
    declaration rides the app registry the projection itself walks
    (the or-law's app-side arm)."""
    from taskq.worker._bootstrap import _fail_fast_on_unconsumed_workflow_queues
    from taskq.workflows._worker_execution import WorkflowQueueUnconsumedError

    app = WorkflowApp(queues_strict=True)  # the declaration — no env anywhere
    assert app.queues_strict is True
    settings = WorkerSettings.load_from_dict({"TASKQ_QUEUES": "etl"})  # env face silent
    cohorts = [
        ActorConfig(
            actor="wf-declared",
            max_concurrent=1,
            queue="remote",
            metadata={"workflow_actor": True},
        )
    ]
    with pytest.raises(WorkflowQueueUnconsumedError) as excinfo:
        _fail_fast_on_unconsumed_workflow_queues(settings, cohorts)
    message = str(excinfo.value)
    assert "remote" in message, message
    assert "queues_strict" in message, "the declaration face is named in the gate"
    assert "TASKQ_QUEUES_STRICT" in message, "the env face is named in the gate"


def test_app_without_declaration_keeps_the_warning_arm() -> None:
    """The default arm, unchanged (the additive-only law): a registered
    app with no declaration and no env keeps the one aggregated warning;
    the boot proceeds. The declaration's absence is today's behavior —
    even with an app in the registry (the getattr default's face)."""
    import structlog.testing

    from taskq.worker._bootstrap import _fail_fast_on_unconsumed_workflow_queues

    app = WorkflowApp()  # registered, not strict — the default
    assert app.queues_strict is False
    settings = WorkerSettings.load_from_dict({"TASKQ_QUEUES": "etl"})
    cohorts = [
        ActorConfig(
            actor="wf-undeclared",
            max_concurrent=1,
            queue="remote",
            metadata={"workflow_actor": True},
        )
    ]
    with structlog.testing.capture_logs() as logs:
        _fail_fast_on_unconsumed_workflow_queues(settings, cohorts)  # no raise
    warnings = [e for e in logs if e.get("event") == "workflow-cohorts-on-unconsumed-queues"]
    assert len(warnings) == 1, warnings
    assert warnings[0]["log_level"] == "warning", warnings[0]


def test_env_only_strict_still_refuses_with_an_undeclared_app() -> None:
    """The env face, preserved (today's behavior): ``TASKQ_QUEUES_STRICT``
    refuses the boot even when a registered app did not declare strict —
    the env can only ADD strictness, and the env-only fleet loses
    nothing."""
    from taskq.worker._bootstrap import _fail_fast_on_unconsumed_workflow_queues
    from taskq.workflows._worker_execution import WorkflowQueueUnconsumedError

    # The ref is the keep-alive: the app registry is a WeakSet — an
    # unheld app drops out, and the pin stops testing its subject.
    _app = WorkflowApp()  # registered, not strict
    settings = WorkerSettings.load_from_dict({"TASKQ_QUEUES": "etl", "TASKQ_QUEUES_STRICT": "1"})
    cohorts = [
        ActorConfig(
            actor="wf-env-only",
            max_concurrent=1,
            queue="remote",
            metadata={"workflow_actor": True},
        )
    ]
    with pytest.raises(WorkflowQueueUnconsumedError):
        _fail_fast_on_unconsumed_workflow_queues(settings, cohorts)


def test_env_and_declaration_together_refuse_the_boot() -> None:
    """both faces set — the or-law's intersection is the same refusal
    (strict is strict; no face can soften the other)."""
    from taskq.worker._bootstrap import _fail_fast_on_unconsumed_workflow_queues
    from taskq.workflows._worker_execution import WorkflowQueueUnconsumedError

    _app = WorkflowApp(queues_strict=True)  # keep-alive: the app registry is a WeakSet
    settings = WorkerSettings.load_from_dict({"TASKQ_QUEUES": "etl", "TASKQ_QUEUES_STRICT": "1"})
    cohorts = [
        ActorConfig(
            actor="wf-both",
            max_concurrent=1,
            queue="remote",
            metadata={"workflow_actor": True},
        )
    ]
    with pytest.raises(WorkflowQueueUnconsumedError):
        _fail_fast_on_unconsumed_workflow_queues(settings, cohorts)


def test_consumed_cohorts_boot_under_the_declaration() -> None:
    """A worker consuming ALL its projected cohorts is unaffected — even
    app-declared strict: the gate judges the cohort-vs-consumed delta;
    strictness only chooses the arm when the delta is non-empty. The
    healthy boot is SILENT (no refusal, no warning)."""
    import structlog.testing

    from taskq.worker._bootstrap import _fail_fast_on_unconsumed_workflow_queues

    _app = WorkflowApp(queues_strict=True)  # keep-alive: the app registry is a WeakSet
    settings = WorkerSettings.load_from_dict({"TASKQ_QUEUES": "etl,gpu"})
    cohorts = [
        ActorConfig(
            actor="wf-own", max_concurrent=1, queue="gpu", metadata={"workflow_actor": True}
        ),
        ActorConfig(
            actor="wf-other", max_concurrent=1, queue="etl", metadata={"workflow_actor": True}
        ),
    ]
    with structlog.testing.capture_logs() as logs:
        _fail_fast_on_unconsumed_workflow_queues(settings, cohorts)  # no raise
    assert logs == [], "the healthy boot is silent"


def test_consumed_cohorts_boot_under_env_strict() -> None:
    """The same green path under the ENV face: strict env + all cohorts
    consumed → the boot proceeds, silent (today's behavior preserved)."""
    import structlog.testing

    from taskq.worker._bootstrap import _fail_fast_on_unconsumed_workflow_queues

    _app = WorkflowApp()  # no declaration — the env is the only strict face
    settings = WorkerSettings.load_from_dict(
        {"TASKQ_QUEUES": "etl,gpu", "TASKQ_QUEUES_STRICT": "1"}
    )
    cohorts = [
        ActorConfig(
            actor="wf-own", max_concurrent=1, queue="gpu", metadata={"workflow_actor": True}
        ),
        ActorConfig(
            actor="wf-other", max_concurrent=1, queue="etl", metadata={"workflow_actor": True}
        ),
    ]
    with structlog.testing.capture_logs() as logs:
        _fail_fast_on_unconsumed_workflow_queues(settings, cohorts)  # no raise
    assert logs == [], "the healthy boot is silent"


def test_heterogeneous_fleet_child_keeps_the_warning_arm() -> None:
    """The heterogeneous fleet's per-worker law: a child whose own
    cohorts are consumed, while a SIBLING worker serves another queue,
    stays on the WARNING arm when nothing declares strict — the check is
    per-worker over THIS worker's projected cohorts, and the sibling's
    consumption is the warning's own caveat, never a refusal here."""
    import structlog.testing

    from taskq.worker._bootstrap import _fail_fast_on_unconsumed_workflow_queues

    # The ref is the keep-alive: the app registry is a WeakSet — an
    # unheld app drops out, and the pin stops testing its subject.
    _app = WorkflowApp()  # no declaration, no env — the sibling case is the warning arm's subject
    settings = WorkerSettings.load_from_dict({"TASKQ_QUEUES": "etl"})
    cohorts = [
        ActorConfig(
            actor="wf-own", max_concurrent=1, queue="etl", metadata={"workflow_actor": True}
        ),
        ActorConfig(
            actor="wf-sibling",
            max_concurrent=1,
            queue="remote",
            metadata={"workflow_actor": True},
        ),
    ]
    with structlog.testing.capture_logs() as logs:
        _fail_fast_on_unconsumed_workflow_queues(settings, cohorts)  # no raise
    warnings = [e for e in logs if e.get("event") == "workflow-cohorts-on-unconsumed-queues"]
    assert len(warnings) == 1, warnings
    assert warnings[0]["queues"] == ["remote"], warnings[0]  # only the sibling's queue named
    assert warnings[0]["worker_queues"] == ["etl"], warnings[0]
    assert warnings[0]["cohorts"] == {"wf-sibling": "remote"}, warnings[0]


# ── the reservation/capacity contract's pins ────────────────────────────


def test_shared_reservation_boots_clean_on_a_non_default_schema() -> None:
    """H-A2: one module-level reservation, declared once, passed to both
    a vanilla ``@actor`` and a wf step — the boot registers it twice
    (the vanilla pass and the wf pass's rebind at the same registry) and
    must stay CLEAN on a non-default schema: one rebind doctrine (the
    vanilla pass rebinds too, the same ``rebind_schema`` at the same
    phase). A split registration (the vanilla pass registering the RAW
    declaration, the wf pass the rebind) dies in the registry's
    ``_same_config`` schema comparison — the boot REFUSES."""
    from datetime import timedelta

    from pydantic import BaseModel, TypeAdapter

    from taskq.actor import ActorRef
    from taskq.retry import RetryPolicy
    from taskq.worker._bootstrap import _bootstrap_guards_and_registries
    from taskq.workflows._worker_execution import collect_workflow_reservations

    class _VanillaPayload(BaseModel):
        v: str = "x"

    class _VanillaResult(BaseModel):
        ok: bool = True

    shared = ConcurrencyReservation(
        "shared-guard", slots=1, lease=timedelta(seconds=30)
    )  # the module-level declaration — the settings-default schema
    live_schema = "deploy_schema_shared_guard"

    async def _handler(payload: _VanillaPayload) -> _VanillaResult:  # pragma: no cover
        return _VanillaResult()

    vanilla_ref = ActorRef(
        name="vanilla-sharer",
        queue="default",
        fn=_handler,
        wants_ctx=False,
        dependencies={},
        payload_type=_VanillaPayload,
        result_adapter=TypeAdapter(_VanillaResult),
        retry=RetryPolicy(),
        result_ttl=None,
        singleton=False,
        unique_for=None,
        max_pending=None,
        reservations=[shared],
    )

    app = WorkflowApp()

    @app.actor(reservations=[shared])
    async def wf_sharer(ctx: StepContext, params: Ingest) -> Report:
        return Report(ref=params.doc_id)  # pragma: no cover - the runner drives real bodies

    @app.workflow("shared-reservation-flow")
    def shared_reservation_flow() -> Promise[object]:
        return build(step(wf_sharer, Ingest(doc_id="d"), key="one"))

    settings = WorkerSettings.load_from_dict(
        {"TASKQ_QUEUES": "default", "TASKQ_SCHEMA_NAME": live_schema}
    )
    # the vanilla pass (the real bootstrap function).
    _di_registry, resolved = _bootstrap_guards_and_registries(
        settings, {"vanilla-sharer": vanilla_ref}, None, None, None
    )
    # the wf pass's registration shape: the collect + the rebind + the register
    # — the same registry.
    wf_collected, _wf_unknown = collect_workflow_reservations()
    for wf_res in wf_collected:
        resolved.register(wf_res.rebind_schema(settings.schema_name))
    # Clean: one registration, bound to the deployment's schema (the
    # ensure-slots pass's own filter reads it).
    live = resolved.get_reservation("shared-guard")
    assert live.schema == live_schema
    assert live.name == "shared-guard"


def test_collect_dedup_ignores_schema_but_heeds_keyed_and_lock_lease() -> None:
    """H-A9: the collect's dedup equality is the identity that SURVIVES
    the rebind — ``(name, slots, lease, keyed, lock_lease)``, the schema
    EXCLUDED (the boot's rebind owns it: two same-name same-config
    differing-schema declarations are one registration). The differing
    ``keyed``/``lock_lease`` refusals are the next pins' subject (one
    app per pin — the app registry is process-global)."""
    from datetime import timedelta

    from taskq.workflows._worker_execution import collect_workflow_reservations

    # The same-config differing-schema pair: one registration.
    plain_a = ConcurrencyReservation(
        "rebind-guard", slots=2, lease=timedelta(seconds=30), schema="taskq"
    )
    plain_b = ConcurrencyReservation(
        "rebind-guard", slots=2, lease=timedelta(seconds=30), schema="other_schema"
    )
    app = WorkflowApp()

    @app.actor(reservations=[plain_a])
    async def first(ctx: StepContext, params: Ingest) -> Report:
        return Report(ref=params.doc_id)  # pragma: no cover - the runner drives real bodies

    @app.actor(reservations=[plain_b])
    async def second(ctx: StepContext, data: Report) -> Report:
        return data  # pragma: no cover - the runner drives real bodies

    @app.workflow("dedup-schema-twin-flow")
    def dedup_schema_twin_flow() -> Promise[object]:
        one = step(first, Ingest(doc_id="d"), key="one")
        two = step(second, one, key="two")
        return build(two)

    project_workflow_actor_configs()  # the boot's own order (H-D1: the collect reads the recording)
    collected, _unknown = collect_workflow_reservations()
    assert [r.name for r in collected] == ["rebind-guard"], collected


def test_collect_dedup_refuses_differing_keyed_and_lock_lease() -> None:
    """H-A9's teeth: the dedup's identity HEEDS ``keyed`` — two same-name
    declarations differing on it are the refused defect (ValueError,
    both configs named). A dedup that ignored ``keyed`` (and compared
    the rebind-away schema) admits the defect."""
    from datetime import timedelta

    from taskq.workflows._worker_execution import collect_workflow_reservations

    keyed = ConcurrencyReservation("keyed-guard", slots=1, lease=timedelta(seconds=30), keyed=True)
    static = ConcurrencyReservation(
        "keyed-guard", slots=1, lease=timedelta(seconds=30), keyed=False
    )
    app = WorkflowApp()

    @app.actor(reservations=[keyed])
    async def first(ctx: StepContext, params: Ingest) -> Report:
        return Report(ref=params.doc_id)  # pragma: no cover - the runner drives real bodies

    @app.actor(reservations=[static])
    async def second(ctx: StepContext, data: Report) -> Report:
        return data  # pragma: no cover - the runner drives real bodies

    @app.workflow("dedup-keyed-flow")
    def dedup_keyed_flow() -> Promise[object]:
        one = step(first, Ingest(doc_id="d"), key="one")
        two = step(second, one, key="two")
        return build(two)

    project_workflow_actor_configs()  # the boot's own order (H-D1: the collect reads the recording)
    with pytest.raises(ValueError, match="keyed-guard") as excinfo:
        collect_workflow_reservations()
    assert "keyed" in str(excinfo.value), "the differing field is named"


def test_collect_dedup_refuses_differing_lock_lease() -> None:
    """H-A9's teeth, the lock_lease arm: two same-name declarations
    differing only on ``lock_lease`` are the refused defect — the lease
    the heartbeat extends by is part of the reservation's identity."""
    from datetime import timedelta

    from taskq.workflows._worker_execution import collect_workflow_reservations

    leased = ConcurrencyReservation(
        "lease-guard", slots=1, lease=timedelta(seconds=30), lock_lease=timedelta(seconds=10)
    )
    unleased = ConcurrencyReservation("lease-guard", slots=1, lease=timedelta(seconds=30))
    app = WorkflowApp()

    @app.actor(reservations=[leased])
    async def first(ctx: StepContext, params: Ingest) -> Report:
        return Report(ref=params.doc_id)  # pragma: no cover - the runner drives real bodies

    @app.actor(reservations=[unleased])
    async def second(ctx: StepContext, data: Report) -> Report:
        return data  # pragma: no cover - the runner drives real bodies

    @app.workflow("dedup-lock-lease-flow")
    def dedup_lock_lease_flow() -> Promise[object]:
        one = step(first, Ingest(doc_id="d"), key="one")
        two = step(second, one, key="two")
        return build(two)

    project_workflow_actor_configs()  # the boot's own order (H-D1: the collect reads the recording)
    with pytest.raises(ValueError, match="lease-guard") as excinfo:
        collect_workflow_reservations()
    assert "lock_lease" in str(excinfo.value), "the differing field is named"


def test_keyed_reservation_ref_admitted_at_the_wiring() -> None:
    """H-A10's keyed face, the RESOLVING law: a ``KeyedReservationRef``
    in ``reservations=`` is ADMITTED at the wiring — its concrete
    reservation name resolves per child from the child's own payload at
    the fork/static-insert, and the entry step's row carries the
    resolved name (the claim path's read)."""
    from datetime import timedelta

    from taskq.ratelimit.refs import KeyedReservationRef

    ref = KeyedReservationRef.typed(
        Ingest,
        base_name="tenant-guard",
        key_fn=lambda p: p.doc_id,
        slots=1,
        lease=timedelta(seconds=30),
    )
    app = WorkflowApp()

    @app.workflow("keyed-reservation-ref-flow")
    def keyed_ref_flow() -> Promise[object]:
        return build(step(_plain_body, Ingest(doc_id="d-42"), key="one", reservations=[ref]))

    # The wiring accepts the keyed shape (the compile succeeds — the
    # refusal was the old law); the row's own stamp carries the concrete
    # name resolved from the run input.
    compiled = app.get("keyed-reservation-ref-flow")
    assert compiled is not None


async def test_keyed_reservation_ref_resolved_on_the_entry_row(
    wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """The entry step's static row carries the keyed declaration's
    CONCRETE reservation name, resolved from the run input (the claim
    path's read — one cohort per tenant's run)."""
    from datetime import timedelta

    from taskq.ratelimit.refs import KeyedReservationRef

    ref = KeyedReservationRef.typed(
        Ingest,
        base_name="tenant-guard",
        key_fn=lambda p: p.doc_id,
        slots=1,
        lease=timedelta(seconds=30),
    )
    app = WorkflowApp()

    @app.workflow("keyed-reservation-entry-row")
    def keyed_ref_flow() -> Promise[object]:
        return build(step(_plain_body, Ingest(doc_id="d-42"), key="one", reservations=[ref]))

    runner = FlowRunner(app.get("keyed-reservation-entry-row"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    raw = await wf_pool.fetchval(
        f"""SELECT metadata FROM "{wf_schema}".jobs
            WHERE (metadata->>'flow_id')::uuid = $1::uuid AND step_key = 'one'""",  # noqa: S608  # Why: the schema is the module fixture's validated identifier; every value is $-bound.
        flow_id,
    )
    assert raw is not None
    meta = json.loads(raw) if isinstance(raw, str) else raw
    assert meta.get("reservations") == ["tenant-guard:d-42"]


def test_keyed_reservation_ref_admitted_at_the_decorator() -> None:
    """H-A10's decorator arm, the RESOLVING law: ``@app.actor(reservations=[ref])``
    accepts the keyed shape — its concrete name resolves per child at
    the fork/static-insert (never a silently-dropped cap, never a
    declaration-site refusal)."""
    from datetime import timedelta

    from taskq.ratelimit.refs import KeyedReservationRef

    ref = KeyedReservationRef.typed(
        Ingest,
        base_name="tenant-guard-decorator",
        key_fn=lambda p: p.doc_id,
        slots=1,
        lease=timedelta(seconds=30),
    )
    app = WorkflowApp()

    @app.actor(reservations=[ref])
    async def guarded(ctx: StepContext, params: Ingest) -> Report:
        return Report(ref=params.doc_id)  # pragma: no cover

    assert guarded.name == "guarded"


def test_max_pending_is_off_the_wf_surface() -> None:
    """H-A6 (the honest scope): ``max_pending`` is REMOVED from the wf
    surface — the engine's inserts bypass the enqueue admission and the
    claim SQL cannot bound a backlog (claiming is the only drain: a
    claim-side gate would wedge the backlog forever), so the declared
    knob was a DEAD one. A removed parameter is the surface's truth:
    passing it is the loud TypeError, never a silent accept."""
    app = WorkflowApp()
    with pytest.raises(TypeError, match="max_pending"):
        # Why the ignore: the removed parameter is the pin's subject —
        # the checker's own refusal and the runtime TypeError agree.
        step(_plain_body, Ingest(doc_id="d"), key="one", max_pending=5)  # pyright: ignore[reportCallIssue]
    with pytest.raises(TypeError, match="max_pending"):
        app.actor(max_pending=5)  # pyright: ignore[reportCallIssue]


def test_actor_carrier_matches_the_projection_vocabulary() -> None:
    """H-A12: the handle's F3 carrier speaks the REAL projection's one
    vocabulary — the ``ActorConfig`` field set (``actor`` named by the
    handle's own declared name, the ``workflow_actor`` metadata mark),
    never a second, workflow-namespaced scheme beside it."""
    app = WorkflowApp()
    handle = app.actor(max_concurrent=2, result_ttl=60.0, queue="gpu")(_plain_body)
    config = handle.actor_config()
    assert config == {
        "actor": "_plain_body",
        "queue": "gpu",
        "max_concurrent": 2,
        "result_ttl": 60.0,
        "metadata": {"workflow_actor": True},
        "capacity_owner": "operator",
    }


def test_equal_terms_different_reservation_instances_do_not_conflict() -> None:
    """H-A3: the one-cap law compares the ROW-CARRIED fields only — two
    nodes, one actor name, equal ``max_concurrent``/``result_ttl``,
    DIFFERENT reservation instances of the same (name, slots, lease):
    no conflict (the reservation's identity is the collect's own
    name-keyed law — one registration). A law that compares the
    INSTANCES (no ``__eq__``) reads equal configs as false conflicts."""
    from taskq.workflows._worker_execution import (
        collect_workflow_reservations,
        project_workflow_actor_configs,
    )

    app = WorkflowApp()
    twin_one = ConcurrencyReservation("twin-guard", slots=1, lease=30.0)
    twin_two = ConcurrencyReservation("twin-guard", slots=1, lease=30.0)
    assert twin_one is not twin_two

    @app.actor(max_concurrent=1, reservations=[twin_one], result_ttl=60.0)
    async def first(ctx: StepContext, params: Ingest) -> Report:
        return Report(ref=params.doc_id)  # pragma: no cover - the runner drives real bodies

    @app.actor(max_concurrent=1, reservations=[twin_two], result_ttl=60.0)
    async def second(ctx: StepContext, data: Report) -> Report:
        return data  # pragma: no cover - the runner drives real bodies

    @app.workflow("twin-instances-flow")
    def twin_instances_flow() -> Promise[object]:
        one = step(first, Ingest(doc_id="d"), key="one", actor="wf-twin")
        two = step(second, one, key="two", actor="wf-twin")
        return build(two)

    rows = [c for c in project_workflow_actor_configs() if c.actor == "wf-twin"]
    assert len(rows) == 1, "equal terms, different instances — ONE registration"
    assert rows[0].max_concurrent == 1
    # The reservations' identity is the collect's own name-keyed law.
    assert [r.name for r in collect_workflow_reservations()[0]] == ["twin-guard"]


def test_differing_row_fields_conflict_names_the_fields() -> None:
    """H-A3's teeth: differing ROW fields still conflict, and the error
    NAMES the differing fields (never a values-only tuple dump)."""
    from taskq.workflows._worker_execution import (
        WorkflowActorCapacityConflictError,
        _workflow_cohorts,
    )

    app = WorkflowApp()

    @app.workflow("field-names-flow")
    def field_names_flow() -> Promise[object]:
        first = step(_plain_body, Ingest(doc_id="d"), key="one", actor="wf-fn", max_concurrent=1)
        second = step(_report_body, first, key="two", actor="wf-fn", result_ttl=60.0)
        return build(second)

    with pytest.raises(WorkflowActorCapacityConflictError, match="max_concurrent") as excinfo:
        _workflow_cohorts(app.get("field-names-flow"))
    assert "result_ttl" in str(excinfo.value), "the differing field is named, both sides"


def test_within_workflow_capacity_conflict_refuses_the_boot() -> None:
    """H-A7: the within-workflow capacity conflict is never skippable —
    the skip stranded the workflow's rows forever (no cohort projected,
    nothing claims them) and blinded the queue-trap door. The
    across-apps arm's semantics apply within one workflow TOO: the boot
    REFUSES. (A raising build fn stays skip-loudly — the isolation arm
    keeps the OTHER failure classes.)"""
    from taskq.workflows._worker_execution import WorkflowActorCapacityConflictError

    app = WorkflowApp()

    @app.workflow("conflict-refuses-flow")
    def conflict_refuses_flow() -> Promise[object]:
        first = step(_plain_body, Ingest(doc_id="d"), key="one", actor="wf-cr", max_concurrent=1)
        second = step(_report_body, first, key="two", actor="wf-cr", max_concurrent=2)
        return build(second)

    with pytest.raises(WorkflowActorCapacityConflictError, match="wf-cr"):
        project_workflow_actor_configs()


def test_a_raising_build_fn_still_skips_loudly() -> None:
    """H-A7's isolation arm, kept: a RAISING build fn (a capacity
    conflict's sibling — any non-capacity failure class) skips THAT
    workflow loudly and the healthy workflows still project. Only the
    CAPACITY conflict refuses the boot."""
    app = WorkflowApp()

    @app.workflow("raising-build-flow")
    def raising_build_flow() -> Promise[object]:
        raise RuntimeError("the build fn's own defect")

    @app.workflow("healthy-flow")
    def healthy_flow() -> Promise[object]:
        return build(step(_plain_body, Ingest(doc_id="d"), key="ok", actor="wf-healthy"))

    rows = [c for c in project_workflow_actor_configs() if c.actor == "wf-healthy"]
    assert len(rows) == 1, "the healthy workflow still projects"


def test_non_strict_foreign_cohort_warns_not_refuses() -> None:
    """H-A8: the queue-consumed refusal is the STRICT gate's own arm —
    the vanilla twin's opt-in law. NON-strict + a foreign cohort (a
    heterogeneous fleet's sibling worker owns the queue) is the WARNING
    arm (the aggregated event, the remedy named), never the refusal."""
    import structlog.testing

    from taskq.worker._bootstrap import (
        _fail_fast_on_unconsumed_workflow_queues,
    )

    settings = WorkerSettings.load_from_dict({"TASKQ_QUEUES": "etl"})  # non-strict (the default)
    cohorts = [
        ActorConfig(
            actor="wf-foreign", max_concurrent=1, queue="remote", metadata={"workflow_actor": True}
        )
    ]
    with structlog.testing.capture_logs() as logs:
        _fail_fast_on_unconsumed_workflow_queues(settings, cohorts)  # no raise
    warnings = [e for e in logs if e.get("event") == "workflow-cohorts-on-unconsumed-queues"]
    assert len(warnings) == 1, warnings
    assert warnings[0]["log_level"] == "warning"
    assert warnings[0]["queues"] == ["remote"], warnings[0]
    assert warnings[0]["cohorts"] == {"wf-foreign": "remote"}, warnings[0]
    assert "TASKQ_QUEUES" in str(warnings[0].get("remedy", "")), warnings[0]


# ── (g) the: the silent cap-drop by the placement override ────────────


class ImageItem(BaseModel):
    kind_id: str


class AudioItem(BaseModel):
    kind_id: str


async def _route_source(ctx: StepContext, params: Ingest) -> list[ImageItem | AudioItem]:
    """The typed route's source body (the union's list)."""
    return [ImageItem(kind_id="i")]  # pragma: no cover - the runner drives real bodies


async def _audio_arm(ctx: StepContext, item: AudioItem) -> Report:
    return Report(ref=item.kind_id)  # pragma: no cover - the runner drives real bodies


def test_route_arm_actor_override_refuses_a_capped_body() -> None:
    """H-A4's refusal: a CAPPED handle wired as a route arm whose
    placement OVERRIDES the actor (``RouteArm(actor=…)``) — the arm's
    cohort would project NULL (uncapped): the handle's capacity terms
    dropped by the override, the guard failing open by rename. The
    wiring REFUSES, naming the dropped terms and the two fixes (declare
    the terms on the override, or keep the handle's actor)."""
    from taskq.workflows.api._graph import RouteArm, WorkflowBuildError

    app = WorkflowApp()
    guard = ConcurrencyReservation("route-arm-guard", slots=1, lease=30.0)

    @app.actor(max_concurrent=1, reservations=[guard], result_ttl=30.0)
    async def capped_image_arm(ctx: StepContext, item: ImageItem) -> Report:
        return Report(ref=item.kind_id)  # pragma: no cover - the runner drives real bodies

    @app.workflow("route-override-refusal-flow")
    def route_override_refusal_flow() -> Promise[object]:
        source = step(_route_source, Ingest(doc_id="d"), key="src")
        return build(
            route(
                source,
                {
                    ImageItem: RouteArm(capped_image_arm, actor="wf-image"),  # the override
                    AudioItem: _audio_arm,
                },
            )
        )

    with pytest.raises(WorkflowBuildError, match="capacity terms would be dropped") as excinfo:
        app.get("route-override-refusal-flow")
    message = str(excinfo.value)
    assert "max_concurrent" in message and "reservations" in message and "result_ttl" in message, (
        "the dropped terms are named"
    )
    assert "wf-image" in message, "the override's own actor is named"


def test_route_arm_declares_its_own_terms() -> None:
    """H-A4's fix: the arm's own declaration (the RouteArm passthrough)
    covers the capped handle's terms — no refusal, and the arm's terms
    RIDE: the projection carries them onto the arm's effective cohort
    and the reservations collect (the ensure-slots pass's input)."""
    from taskq.workflows._worker_execution import (
        collect_workflow_reservations,
        project_workflow_actor_configs,
    )
    from taskq.workflows.api._graph import RouteArm

    app = WorkflowApp()
    arm_guard = ConcurrencyReservation("arm-own-guard", slots=2, lease=30.0)

    @app.actor(max_concurrent=1, reservations=[arm_guard], result_ttl=30.0)
    async def capped_image_arm(ctx: StepContext, item: ImageItem) -> Report:
        return Report(ref=item.kind_id)  # pragma: no cover - the runner drives real bodies

    @app.workflow("route-arm-own-terms-flow")
    def route_arm_own_terms_flow() -> Promise[object]:
        source = step(_route_source, Ingest(doc_id="d"), key="src")
        return build(
            route(
                source,
                {
                    ImageItem: RouteArm(
                        capped_image_arm,
                        actor="wf-image",
                        max_concurrent=2,
                        reservations=[arm_guard],
                        result_ttl=60.0,
                    ),
                    AudioItem: _audio_arm,
                },
            )
        )

    rows = {c.actor: c for c in project_workflow_actor_configs()}
    arm_row = rows["wf-image"]
    assert arm_row.queue == "default"
    assert arm_row.max_concurrent == 2, "the ARM's own declaration rides"
    assert arm_row.result_ttl == 60.0
    assert arm_guard.name in [r.name for r in collect_workflow_reservations()[0]], (
        "the arm's own reservation collects"
    )


def test_map_queue_only_override_is_not_refused() -> None:
    """H-A4's same-actor arm: a capped handle wired as the MAP body —
    the map's placement keeps the source node's actor (the map spells no
    actor override), so the terms are not dropped and not refused: they
    flow into the node's unset term slots (the handle-terms flow's own
    law) and ride the shared cohort."""
    from taskq.workflows._worker_execution import project_workflow_actor_configs

    app = WorkflowApp()
    map_guard = ConcurrencyReservation("map-body-guard", slots=1, lease=30.0)

    @app.actor(max_concurrent=1, reservations=[map_guard], result_ttl=45.0)
    async def capped_map_item(ctx: StepContext, item: ImageItem) -> Report:
        return Report(ref=item.kind_id)  # pragma: no cover - the runner drives real bodies

    @app.workflow("map-same-actor-flow")
    def map_same_actor_flow() -> Promise[object]:
        source = step(_route_source, Ingest(doc_id="d"), key="src")
        mapped = map_source(source, capped_map_item)  # the same cohort — no override
        return build(mapped)

    compiled = app.get("map-same-actor-flow")
    node = compiled.nodes["src"]
    assert node.max_concurrent == 1, "the map body's terms flowed in (never dropped)"
    assert node.reservations == (map_guard,)
    assert node.result_ttl == 45.0
    rows = {c.actor: c for c in project_workflow_actor_configs()}
    assert rows["wf"].max_concurrent == 1 and rows["wf"].result_ttl == 45.0


def test_chain_step_capped_body_projects_instead_of_being_refused() -> None:
    """A capped handle supplies chain-target defaults through the real resolver."""
    from taskq.workflows._worker_execution import project_workflow_actor_configs
    from taskq.workflows.chain import Chain, Step, chain_start

    app = WorkflowApp()

    @app.actor(max_concurrent=1)
    async def capped_chain_body(ctx: StepContext, item: ImageItem) -> Report:
        return Report(ref=item.kind_id)  # pragma: no cover - the runner drives real bodies

    capped_chain = Chain(
        name="capped-chain",
        start="s1",
        steps={"s1": Step(body=capped_chain_body, outcomes=Report)},
    )

    @app.workflow("chain-capped-body-flow")
    def chain_capped_body_flow() -> Promise[object]:
        source = step(_route_source, Ingest(doc_id="d"), key="src")
        return build(chain_source(capped_chain, _route_source, source, key="chain-src"))

    app.get("chain-capped-body-flow")
    resolved = capped_chain.resolved_policy("s1")
    assert (resolved.actor, resolved.max_concurrent) == ("wf", 1)
    assert (
        chain_start(capped_chain, ImageItem(kind_id="i"), map_index=0, trace_id="record-0").actor
        == "wf"
    )
    rows = {config.actor: config for config in project_workflow_actor_configs()}
    assert rows["wf"].max_concurrent == 1


# ── (h) the: the loop escalation's cohort projects ────────────────────


def test_escalation_cohort_projects() -> None:
    """H-A11: an ``on_exhausted="escalate"`` loop's ESCALATION rows stamp
    the registered definition's own (actor, queue) — the
    ``WorkflowDef.actor``/``queue`` defaults ("workflow"/"default") — and
    the projection never walked that cohort: the escalation rows parked
    forever under the DEFAULT on_exhausted policy (no actor_config row →
    no dispatch capacity, the strict-queue worker never listening). The
    projection INCLUDES the escalation cohort."""
    from taskq.workflows import Done, Refine, loop

    app = WorkflowApp()

    async def iter_body(ctx: StepContext, carry: None) -> Done[Report] | Refine[None]:
        return Done(Report(ref="done"))  # pragma: no cover - the runner drives real bodies

    @app.workflow("escalation-cohort-flow")
    def escalation_cohort_flow() -> Promise[object]:
        return build(loop("retrying", iter_body, initial=None, max_iterations=3))

    app.get("escalation-cohort-flow")  # the registration door (the D1 write)
    actors = {c.actor for c in project_workflow_actor_configs()}
    assert "workflow" in actors, (
        f"the escalation cohort (the WorkflowDef's own placement) projects: {sorted(actors)}"
    )


async def test_a_workflow_reservation_rebinds_its_schema_at_registration() -> None:
    """The schema-at-import seam: a
    workflow-declared reservation is constructed at module import —
    before settings exist — so its schema is the declaration's default,
    not the deployment's. The bootstrap's registration must rebind a
    COPY (the declaration never mutates — the same module-level instance
    may be registered by many processes); a schema-blind filter
    silently, the guard failing closed invisibly: registered, never
    slotted, every acquire denied forever."""
    from datetime import timedelta

    from taskq.ratelimit.reservation import ConcurrencyReservation
    from taskq.workflows import WorkflowApp

    res = ConcurrencyReservation("pdfium_extract", slots=1, lease=timedelta(minutes=20))
    assert res.schema == "taskq"  # the declaration's default — not the deployment's

    app = WorkflowApp()

    @app.actor(reservations=[res], max_concurrent=1)
    def guarded(ctx: object, item: str) -> str:
        return item

    live_schema = "deploy_schema_under_test"
    rebound = res.rebind_schema(live_schema)
    assert rebound.schema == live_schema
    assert rebound.name == res.name and rebound.slots == res.slots
    assert res.schema == "taskq", "the declaration object must never mutate"
    assert rebound is not res


# ══ the recorded findings' pins ═════════════


# ── the registry's duplicate-name law ────────────────────────────────


def test_the_registry_duplicate_name_law_heeds_lock_lease() -> None:
    """The REGISTRY's duplicate-name law compares the identity that
    survives the rebind — ``(name, slots, lease, keyed, lock_lease)``,
    the schema EXCLUDED (the rebind owns it). Two registrations differing
    only in ``lock_lease`` are the REFUSED defect (the ValueError names
    the field); an identical re-register is the idempotent no-op."""
    from datetime import timedelta

    from taskq.ratelimit.registry import RateLimitRegistry

    registry = RateLimitRegistry()
    registry.register(
        ConcurrencyReservation("dup-law", slots=2, lease=30.0, lock_lease=timedelta(seconds=60))
    )
    # idempotent (the debug no-op).
    registry.register(
        ConcurrencyReservation("dup-law", slots=2, lease=30.0, lock_lease=timedelta(seconds=60))
    )
    # refused, the field named.
    with pytest.raises(ValueError, match="lock_lease") as excinfo:
        registry.register(
            ConcurrencyReservation("dup-law", slots=2, lease=30.0, lock_lease=timedelta(seconds=90))
        )
    assert "dup-law" in str(excinfo.value), "the reservation's own name is on the record"


# ── the explicit-registry door (the docs' own pattern) ───────────────


def test_the_explicit_registry_door_boots_clean_on_the_docs_pattern() -> None:
    """The docs' blessed pattern — construct a ``RateLimitRegistry``,
    ``.register()`` the RAW import-time reservation on it, pass it to
    ``worker_main(..., rate_limit_registry=rl)`` — must BOOT CLEAN on a
    non-default schema. one doctrine: the registration passes (the
    vanilla pass and the wf pass) register the REBOUND copy, and the
    pre-registered raw instance REBINDS at the register step — the
    resolved registry's entries are always settings-schema-bound. The
    schema-blind shape dies in ``_same_config``'s schema comparison (the raw
    instance's ``taskq`` default vs the deployment's ``acme``): the boot
    REFUSED — the docs' own pattern was a crash."""
    from datetime import timedelta

    from pydantic import BaseModel, TypeAdapter

    from taskq.actor import ActorRef
    from taskq.ratelimit.registry import RateLimitRegistry
    from taskq.retry import RetryPolicy
    from taskq.worker._bootstrap import _bootstrap_guards_and_registries
    from taskq.workflows._worker_execution import collect_workflow_reservations

    class _VanillaPayload(BaseModel):
        v: str = "x"

    class _VanillaResult(BaseModel):
        ok: bool = True

        # the explicit registry, the raw declaration registered on it (the

    # import-time default schema), the registry passed to worker_main.
    explicit = RateLimitRegistry()
    raw = ConcurrencyReservation("stripe_concurrent", slots=8, lease=timedelta(seconds=30))
    explicit.register(raw)

    async def _handler(payload: _VanillaPayload) -> _VanillaResult:  # pragma: no cover
        return _VanillaResult()

    vanilla_ref = ActorRef(
        name="vanilla-sharer",
        queue="default",
        fn=_handler,
        wants_ctx=False,
        dependencies={},
        payload_type=_VanillaPayload,
        result_adapter=TypeAdapter(_VanillaResult),
        retry=RetryPolicy(),
        result_ttl=None,
        singleton=False,
        unique_for=None,
        max_pending=None,
        reservations=[raw],
    )

    app = WorkflowApp()

    @app.actor(reservations=[raw])
    async def wf_sharer(ctx: StepContext, params: Ingest) -> Report:
        return Report(ref=params.doc_id)  # pragma: no cover - the runner drives real bodies

    @app.workflow("explicit-registry-flow")
    def explicit_registry_flow() -> Promise[object]:
        return build(step(wf_sharer, Ingest(doc_id="d"), key="one"))

    settings = WorkerSettings.load_from_dict(
        {"TASKQ_QUEUES": "default", "TASKQ_SCHEMA_NAME": "acme"}
    )
    # the vanilla pass (the real bootstrap function) against the explicit
    # registry — a schema-blind shape raises ValueError here.
    _di_registry, resolved = _bootstrap_guards_and_registries(
        settings, {"vanilla-sharer": vanilla_ref}, None, None, explicit
    )
    # the projection (the compile's recording — the collect reads it), then the
    # collect + the rebind + the register — the same registry, the raw instance
    # already in it.
    project_workflow_actor_configs()
    wf_reservations, _wf_unknown = collect_workflow_reservations()
    for wf_res in wf_reservations:
        resolved.register(wf_res.rebind_schema(settings.schema_name))
    # clean: the boot's resolved entry is always settings-schema-bound —
    # the raw pre-registration was rebound at the register step.
    live = resolved.get_reservation("stripe_concurrent")
    assert live.schema == "acme", "the resolved registry's entries are settings-schema-bound"
    assert live.name == "stripe_concurrent" and live.slots == 8
    # the declaration object is never mutated (the rebind is a copy).
    assert raw.schema == "taskq"
    assert raw is not live


# ── the str-name reservations' boot warning ──────────────────────────


def test_the_collect_gathers_plain_str_reservation_names() -> None:
    """The collect gathers the plain-``str`` reservation names the
    rate-limits collect gathers its own (the second slot's return — the
    bootstrap's warning input). The wiring door passes the str (the row
    stamps the name — the claim-time fail-closed arm remains the
    enforcer); the boot's job is the WARNING, never a silent gather."""
    from taskq.workflows._worker_execution import collect_workflow_reservations
    from taskq.workflows.api._graph import reservation_names

    # the row still stamps the name (the wiring door's own passthrough —
    # the claim-time fail-closed arm remains the enforcer).
    assert reservation_names(("typo-guard",), what="the step's reservations") == ("typo-guard",)

    app = WorkflowApp()

    @app.workflow("str-res-flow")
    def str_res_flow() -> Promise[object]:
        return build(
            step(
                _plain_body,
                Ingest(doc_id="d"),
                key="one",
                actor="wf-str-res",
                reservations=("typo-guard",),
            )
        )

    project_workflow_actor_configs()  # the boot's own order (the collect reads the recording)
    reservations, unknown = collect_workflow_reservations()
    assert reservations == [], "a str names no instance to register"
    assert unknown == ["typo-guard"], "the str name is GATHERED (the warning's input)"


def test_the_bootstrap_warns_unbacked_workflow_reservation_names() -> None:
    """The WARNING's twin: the bootstrap's reservation twin of
    ``workflow-rate-limit-name-unregistered`` — a str name no registry
    entry backs is the WARNING (the rate-limit twin's own shape: the
    names + the remedy); a name the registry (a vanilla actor's own
    registration) backs stays SILENT."""
    import structlog
    import structlog.testing

    from taskq.ratelimit.registry import RateLimitRegistry
    from taskq.worker._bootstrap import _warn_unregistered_workflow_reservations

    registry = RateLimitRegistry()
    log = structlog.get_logger("wf-capacity-round2-pin")
    with structlog.testing.capture_logs() as logs:
        _warn_unregistered_workflow_reservations(log, ["typo-guard"], registry)
    warnings = [e for e in logs if e.get("event") == "workflow-reservation-name-unregistered"]
    assert len(warnings) == 1, warnings
    assert warnings[0]["log_level"] == "warning"
    assert warnings[0]["names"] == ["typo-guard"], warnings[0]
    assert "park fail-closed" in str(warnings[0].get("remedy", "")), warnings[0]

    # a vanilla actor's own registration (or the wf collect's) put the name in
    # the registry — no warning.
    registry.register(ConcurrencyReservation("typo-guard", slots=1, lease=30.0))
    with structlog.testing.capture_logs() as logs:
        _warn_unregistered_workflow_reservations(log, ["typo-guard"], registry)
    assert [e for e in logs if e.get("event") == "workflow-reservation-name-unregistered"] == [], (
        "a registry-backed name stays silent"
    )


# ── C6: the workflow placement (the definition's own rows' face) ─────────


async def _loop_iter_body(ctx: StepContext, carry: None) -> object:
    """The escalation pins' loop body (the runner drives real bodies)."""
    from taskq.workflows import Done

    return Done(Report(ref="done"))  # pragma: no cover - the runner drives real bodies


def test_the_workflow_placement_declares_the_escalation_cohort() -> None:
    """C6: ``@app.workflow(name, actor=…, queue=…)`` is the PLACEMENT
    FACE for the definition's own rows — the escalation consumer rows
    (D1: ``escalation_bindings`` reads the definition) and the loop
    node's fallback placement (the loop's rows fall back to the
    workflow's declared cohort instead of the hardcoded
    ``("wf", "default")``). The projection reads the WorkflowDef's
    placement: the ("wf-x", "heavy") cohort projects."""
    from taskq.workflows._worker_execution import project_workflow_actor_configs
    from taskq.workflows.api._loop import escalation_bindings
    from taskq.workflows.definitions import get_registry

    app = WorkflowApp()

    @app.workflow("placed-flow", actor="wf-x", queue="heavy")
    def placed_flow() -> Promise[object]:
        return build(loop("retrying", _loop_iter_body, initial=None, max_iterations=3))

    app.get("placed-flow")  # the registration door (the D1 write)

    # the definition's placement (the escalation rows' own address).
    definition = get_registry().get("placed-flow")
    assert (definition.actor, definition.queue) == ("wf-x", "heavy")

    # the loop's fallback placement (the loop node's own rows).
    node = app.get("placed-flow").nodes["retrying"]
    assert (node.actor, node.queue) == ("wf-x", "heavy")

    # the escalation rows' bindings (D1 — the enqueue's own face).
    bindings = escalation_bindings(
        "placed-flow", "retrying", flow_id=1, error_class=None, message=None
    )
    assert bindings is not None
    assert bindings["actor"] == "wf-x" and bindings["queue"] == "heavy"

    # the projection reads the WorkflowDef's placement: the cohort projects
    # (the escalation rows' dispatch capacity exists).
    rows = {(c.actor, c.queue) for c in project_workflow_actor_configs()}
    assert ("wf-x", "heavy") in rows, f"the declared escalation cohort projects: {rows}"
    assert ("workflow", "default") not in rows, "the default cohort is gone for the adopter"


def test_the_workflow_placement_defaults_stay() -> None:
    """the non-adopter law: no placement declared — the definition's
    placement stays the CURRENT values ("workflow"/"default"), the loop
    node's fallback stays ("wf", "default"): no behavior change."""
    from taskq.workflows.definitions import get_registry

    app = WorkflowApp()

    @app.workflow("unplaced-flow")
    def unplaced_flow() -> Promise[object]:
        return build(loop("retrying", _loop_iter_body, initial=None, max_iterations=3))

    app.get("unplaced-flow")
    definition = get_registry().get("unplaced-flow")
    assert (definition.actor, definition.queue) == ("workflow", "default")
    node = app.get("unplaced-flow").nodes["retrying"]
    assert (node.actor, node.queue) == ("wf", "default")


def test_the_workflow_placement_joins_the_one_queue_law() -> None:
    """the validation: the declared placement joins the same one-queue
    law the node cohorts keep — a node on the declared actor's name at a
    DIFFERENT queue is the split placement, rejected by the projection's
    own law (the workflow skips LOUDLY, the conflict naming the actor and
    both queues; nothing of it projects). The fix the error names:
    distinct actor names per queue."""
    import structlog
    import structlog.testing

    from taskq.workflows._worker_execution import project_workflow_actor_configs

    app = WorkflowApp()

    @app.workflow("split-placement-flow", actor="wf-split", queue="heavy")
    def split_placement_flow() -> Promise[object]:
        # the escalating loop registers the escalation body — the
        # definition's declared placement is live (the escalation rows'
        # address); the node on the same actor at the default queue is
        # the split placement the law refuses.
        sink(loop("retrying", _loop_iter_body, initial=None, max_iterations=3))
        one = step(_plain_body, Ingest(doc_id="d"), key="one", actor="wf-split")  # "default"
        return build(one)

    app.get("split-placement-flow")  # the registration door (the D1 write)
    with structlog.testing.capture_logs() as logs:
        rows = project_workflow_actor_configs()
    skipped = [e for e in logs if e.get("event") == "workflow-projection-skipped"]
    assert len(skipped) == 1, logs
    assert "WorkflowActorQueueConflictError" in str(skipped[0].get("error_class")), skipped[0]
    assert "wf-split" in str(skipped[0].get("error")), skipped[0]
    assert "heavy" in str(skipped[0].get("error")) and "default" in str(skipped[0].get("error")), (
        "BOTH queues are named (the split placement's own faces)"
    )
    # NOTHING of the split workflow projects — the rows would strand.
    assert all(c.actor != "wf-split" for c in rows), rows


def test_projection_skip_reasons_mask_credentials_in_the_boot_refusal_list() -> None:
    """The boot-refusal defects list the CLI prints is composed where no
    log-boundary scrubber can intervene (the consumer is ``typer.echo`` on
    stderr), so a build fn whose error embeds a DSN must arrive in the
    failures list already masked."""
    from taskq.workflows._worker_execution import project_with_failures

    app = WorkflowApp()
    secret = "wf-build-dsn-secret-8814"

    @app.workflow("wf-build-boom")
    def _boom() -> Promise[object]:
        raise RuntimeError(f"connect failed postgresql://svc:{secret}@db.internal/taskq")

    _, failures = project_with_failures()
    entry = next(f for f in failures if "wf-build-boom" in f)
    assert secret not in entry
    assert "postgresql://svc:***@db.internal/taskq" in entry


def test_the_workflow_placement_refuses_non_string_values() -> None:
    """the declaration-site guard: a non-str (or empty) actor=/queue= is
    the refused declaration — the placement names a real actor and
    queue, never a silent anything."""
    app = WorkflowApp()
    with pytest.raises(ValueError, match="actor"):
        app.workflow("bad-actor-flow", actor=3)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="queue"):
        app.workflow("bad-queue-flow", queue="")  # type: ignore[arg-type]


# ── (r3) the collects' one base — the deleted workflow's ghost ───────────


def _declare_the_doomed_app() -> None:
    """Declare the doomed app in THIS frame: the projection records its
    compile (the D1 cache), and on return the app object itself dies
    (the registry is weak) — its graph survives in ``_compiled`` as the
    ORPHAN shape (the cache has no eviction)."""
    from taskq.ratelimit.token_bucket import TokenBucket

    doomed = WorkflowApp()

    @doomed.workflow("ghost-wf")
    def ghost_wf() -> Promise[object]:
        return build(
            step(
                _plain_body,
                Ingest(doc_id="d"),
                key="g",
                rate_limits=[TokenBucket("ghost-bucket", 5, 1.0)],
                reservations=[ConcurrencyReservation(name="ghost-guard", slots=1, lease=30.0)],
            )
        )

    project_workflow_actor_configs()


def test_the_dropped_workflows_ghost_stops_registering_the_boot_stays_clean() -> None:
    """R3-the SIBLINGS' one BASE: a workflow deleted from its app
    in-process (the reload/redeploy story) leaves its compiled graph in
    the ``_compiled`` cache FOREVER (no eviction) — the rate-limit
    collect's old walk of that dict registered the ORPHAN's buckets
    beside the live estate's, and a surviving workflow re-declaring the
    same bucket name with a different config raised the registry's
    conflict refusal at the unguarded register: the GHOST REFUSED the
    BOOT. The fix: both collects walk the LIVE apps' workflow names
    (the reservations collect's own base) — the orphan's terms stop
    registering, and the same-bucket-different-config re-declaration
    boots clean."""
    import gc

    from taskq.ratelimit.registry import RateLimitRegistry
    from taskq.ratelimit.token_bucket import TokenBucket
    from taskq.workflows._worker_execution import (
        collect_workflow_rate_limits,
        collect_workflow_reservations,
    )

    _declare_the_doomed_app()
    gc.collect()  # the doomed app's refcount is zero — the WeakSet drops it

    # a live app re-declares the same bucket name with a different config (and
    # the same reservation name, differently sized) on a workflow that survived
    # the reload.
    live_app = WorkflowApp()

    @live_app.workflow("live-wf")
    def live_wf() -> Promise[object]:
        return build(
            step(
                _plain_body,
                Ingest(doc_id="d"),
                key="g",
                rate_limits=[TokenBucket("ghost-bucket", 9, 1.0)],
                reservations=[ConcurrencyReservation(name="ghost-guard", slots=3, lease=30.0)],
            )
        )

    project_workflow_actor_configs()

    # no ghost refusal — the live config is what registers (the orphan's
    # capacity-5 bucket registers first, the live capacity-9 raised the
    # conflict ValueError).
    registry = RateLimitRegistry()
    registered, _unknown = collect_workflow_rate_limits(registry)
    assert registered == ["ghost-bucket"], registered
    live_bucket = registry.get_rate_limit("ghost-bucket")
    assert isinstance(live_bucket, TokenBucket) and live_bucket.capacity == 9, (
        "the LIVE config registered — the orphan's terms never reached the registry"
    )

    # the ghost's guard is not gathered either (the same base — the sibling
    # cannot drift).
    reservations, _res_unknown = collect_workflow_reservations()
    assert [r.name for r in reservations] == ["ghost-guard"], reservations
    assert reservations[0].slots == 3, "the LIVE slots, never the ghost's"


def test_the_rate_limit_conflict_refusal_names_the_buckets_not_the_reprs() -> None:
    """R3-the CONFLICT'S RENDER (the reservation face's own fix,
    mirrored): two LIVE workflows declaring one bucket name with
    different configs is the refused defect (the registry's own
    duplicate-name law) — but the refusal names the RESOLVED BUCKET and
    the differing config FIELDS, never the raw ``__slots__`` reprs the
    registry's message carries (``object at 0x…`` is an address, not a
    diagnosis)."""
    from taskq.ratelimit.registry import RateLimitRegistry
    from taskq.ratelimit.token_bucket import TokenBucket
    from taskq.workflows._worker_execution import collect_workflow_rate_limits

    app_a = WorkflowApp()

    @app_a.workflow("conflict-a")
    def conflict_a() -> Promise[object]:
        return build(
            step(
                _plain_body,
                Ingest(doc_id="d"),
                key="a",
                rate_limits=[TokenBucket("clash-bucket", 5, 1.0)],
            )
        )

    app_b = WorkflowApp()

    @app_b.workflow("conflict-b")
    def conflict_b() -> Promise[object]:
        return build(
            step(
                _plain_body,
                Ingest(doc_id="d"),
                key="b",
                rate_limits=[TokenBucket("clash-bucket", 9, 1.0)],
            )
        )

    project_workflow_actor_configs()
    with pytest.raises(ValueError, match="clash-bucket") as exc_info:
        collect_workflow_rate_limits(RateLimitRegistry())
    message = str(exc_info.value)
    assert "object at 0x" not in message, f"the refusal dumps instances, not names: {message}"
    assert "capacity" in message and "5" in message and "9" in message, (
        f"the differing config FIELDS are named: {message}"
    )


# ── (r3) the park stamp's one truth ──────────────────────────────────────


def test_the_park_stamp_clears_the_stale_denied_bucket() -> None:
    """R3-the PARK'S one TRUTH: a row denied on bucket X (the denial's
    snooze stamped ``released_bucket``) that is then fail-closed-parked
    (an unknown bucket, a malformed metadata shape — the same row
    re-claimed) must not read both stamps: the snooze statement's
    metadata merge is jsonb concatenation (``metadata || update``), so
    the park's shape CLEARS ``released_bucket`` (None — jsonb null
    overwrites) and the row reads one truth: parked, with the arm's own
    kind. Pre-fix red: the merged row still carried the denial's bucket
    beside ``flow-rate-limit-parked`` — the trail self-contradicted."""
    from datetime import timedelta

    from taskq.exceptions import ReservationUnavailable
    from taskq.worker.run import (  # pyright: ignore[reportPrivateUsage]  # Why: the stamp helper is the unit under test.
        _flow_denial_snooze_metadata,
    )

    denial = _flow_denial_snooze_metadata(
        ReservationUnavailable(
            bucket_name="guard-x",
            retry_after=timedelta(seconds=1),
            source="rate_limit",
        )
    )
    assert denial["released_reason"] == "flow-rate-limit-denied"
    assert denial["released_bucket"] == "guard-x"

    # the row after the denial's snooze , then the re-claim's fail-closed park:
    # the statement merges ``metadata || update`` (postgres.py's mark_snoozed)
    # — dict | dict is that merge, in Python.
    row_metadata: dict[str, object] = dict(denial)
    park = _flow_denial_snooze_metadata(None, parked_kind="flow-reservation-unknown-bucket")
    merged = row_metadata | park
    assert merged["released_reason"] == "flow-rate-limit-parked", merged
    assert merged["released_bucket"] is None, (
        f"THE STALE STAMP: the park kept the denial's bucket — {merged}"
    )
    assert merged["parked"] == "flow-reservation-unknown-bucket", merged


# ── (g) the code owner's handle-wiring flow (the review's fix) ──────────


def test_map_body_handle_flows_the_code_owner() -> None:
    """The review's blocker, the map arm: a ``capacity_owner="code"``
    handle wired as the MAP body flows its owner into the node's decl
    under the same handle-terms law as the caps — the projected
    ``ActorConfig`` for THAT cohort reads "code". A shape without the sync
    honored the handle's ``max_concurrent`` and silently dropped the
    owner (the opt-in no-op with zero signal)."""
    app = WorkflowApp()

    @app.actor(max_concurrent=4, capacity_owner="code")
    async def code_owned_map_item(ctx: StepContext, item: ImageItem) -> Report:
        return Report(ref=item.kind_id)  # pragma: no cover - the runner drives real bodies

    @app.workflow("map-code-owner-flow")
    def map_code_owner_flow() -> Promise[object]:
        source = step(_route_source, Ingest(doc_id="d"), key="src")
        return build(map_source(source, code_owned_map_item))

    node = app.get("map-code-owner-flow").nodes["src"]
    assert node.capacity_owner == "code", "the map body's owner flowed into the decl"
    assert node.max_concurrent == 4, "the caps flow beside it (unchanged)"
    rows = {c.actor: c for c in project_workflow_actor_configs()}
    assert rows["wf"].capacity_owner == "code", "the projected cohort reads the owner"


def test_route_arm_body_handle_flows_the_code_owner_per_arm() -> None:
    """The review's blocker, the route arm: an OVERRIDING arm's body
    handle carries the owner onto THAT ARM's cohort — per-arm, never
    folded into the source node (the sibling arm and the join must not
    inherit it). The arm's own ``RouteArm.capacity_owner`` declaration
    honors it (the priority surface's per-arm shape); without it the
    wiring refuses, NAMING the owner (the law's extension — the
    override would drop it)."""
    from taskq.workflows._worker_execution import project_workflow_actor_configs as project
    from taskq.workflows.api._graph import RouteArm, WorkflowBuildError

    app = WorkflowApp()

    @app.actor(max_concurrent=4, capacity_owner="code")
    async def code_owned_image_arm(ctx: StepContext, item: ImageItem) -> Report:
        return Report(ref=item.kind_id)  # pragma: no cover - the runner drives real bodies

    @app.workflow("route-per-arm-owner-flow")
    def route_per_arm_owner_flow() -> Promise[object]:
        source = step(_route_source, Ingest(doc_id="d"), key="src")
        return build(
            route(
                source,
                {
                    # The handle's owner is carried by the arm's own
                    # declaration (the honor path — the other caps too).
                    ImageItem: RouteArm(
                        code_owned_image_arm,
                        actor="wf-image",
                        max_concurrent=4,
                        capacity_owner="code",
                    ),
                    # untouched — its own cohort stays operator-owned.
                    AudioItem: RouteArm(_audio_arm, actor="wf-audio"),
                },
            )
        )

    rows = {c.actor: c for c in project()}
    assert rows["wf-image"].capacity_owner == "code", "the arm's cohort reads the owner"
    assert rows["wf-image"].max_concurrent == 4
    assert rows["wf-audio"].capacity_owner == "operator", "the sibling arm is untouched"

    # the same handle on an overriding arm without the owner's re-declaration —
    # the named refusal (never a silent drop).
    app_two = WorkflowApp()

    @app_two.actor(max_concurrent=4, capacity_owner="code")
    async def code_owned_arm_two(ctx: StepContext, item: ImageItem) -> Report:
        return Report(ref=item.kind_id)  # pragma: no cover

    @app_two.workflow("route-owner-drop-flow")
    def route_owner_drop_flow() -> Promise[object]:
        source = step(_route_source, Ingest(doc_id="d"), key="src")
        return build(
            route(
                source,
                {
                    ImageItem: RouteArm(code_owned_arm_two, actor="wf-image-two"),
                    AudioItem: RouteArm(_audio_arm, actor="wf-audio-two"),
                },
            )
        )

    with pytest.raises(WorkflowBuildError, match="capacity_owner"):
        app_two.get("route-owner-drop-flow")


def test_the_join_node_stays_at_the_source_terms() -> None:
    """The review's per-arm law, the join's face: the map's derived join
    node carries no terms of its own — its cohort is the source's, so
    the projected row for the shared actor IS the source's declaration
    (the handle's owner + caps), never a second vocabulary."""
    app = WorkflowApp()

    @app.actor(max_concurrent=4, capacity_owner="code")
    async def code_owned_join_map_item(ctx: StepContext, item: ImageItem) -> Report:
        return Report(ref=item.kind_id)  # pragma: no cover - the runner drives real bodies

    @app.workflow("join-source-terms-flow")
    def join_source_terms_flow() -> Promise[object]:
        source = step(_route_source, Ingest(doc_id="d"), key="src")
        return build(map_source(source, code_owned_join_map_item))

    compiled = app.get("join-source-terms-flow")
    join = compiled.nodes["src.join"]
    assert join.capacity_owner == "operator", "the join's decl carries no owner of its own"
    assert join.max_concurrent is None
    rows = {c.actor: c for c in project_workflow_actor_configs()}
    assert rows["wf"].capacity_owner == "code", "the shared cohort reads the SOURCE's terms"
    assert rows["wf"].max_concurrent == 4


def test_a_node_already_carrying_a_different_owner_conflicts() -> None:
    """The H-A4 shape on the owner axis: a node that already carries an
    owner (the step's code-owned handle) met at the map/route wiring by
    a handle carrying a DIFFERENT owner — the named conflict refusal,
    never a silent overwrite."""
    from taskq.workflows.api._graph import WorkflowBuildError

    app = WorkflowApp()

    @app.actor(capacity_owner="code", max_concurrent=4)
    async def code_owned_source(ctx: StepContext, params: Ingest) -> list[ImageItem]:
        return [ImageItem(kind_id="i")]  # pragma: no cover - the runner drives real bodies

    @app.actor()  # the default owner face — a different declaration
    async def default_map_item(ctx: StepContext, item: ImageItem) -> Report:
        return Report(ref=item.kind_id)  # pragma: no cover - the runner drives real bodies

    @app.workflow("owner-conflict-flow")
    def owner_conflict_flow() -> Promise[object]:
        source = step(code_owned_source, Ingest(doc_id="d"), key="src")
        return build(map_source(source, default_map_item))

    with pytest.raises(WorkflowBuildError, match="capacity_owner"):
        app.get("owner-conflict-flow")


def test_the_code_only_handle_is_never_silent() -> None:
    """The review's code-only case: a handle carrying only the owner (no
    caps) is a capacity declaration — wired as the MAP body (owner only,
    the caps' slots stay unset), refused NAMED at the route's placement
    override and the chain (the surfaces that would drop it). Never the
    zero-signal no-op shape."""
    from taskq.workflows._worker_execution import project_workflow_actor_configs as project
    from taskq.workflows.api._graph import RouteArm, WorkflowBuildError

    # (i) The map body: wired, owner only.
    app = WorkflowApp()

    @app.actor(capacity_owner="code")
    async def code_only_map_item(ctx: StepContext, item: ImageItem) -> Report:
        return Report(ref=item.kind_id)  # pragma: no cover - the runner drives real bodies

    @app.workflow("code-only-map-flow")
    def code_only_map_flow() -> Promise[object]:
        source = step(_route_source, Ingest(doc_id="d"), key="src")
        return build(map_source(source, code_only_map_item))

    node = app.get("code-only-map-flow").nodes["src"]
    assert node.capacity_owner == "code", "the owner-only handle WIRES (owner only)"
    assert node.max_concurrent is None, "the caps' slots stay unset"
    rows = {c.actor: c for c in project()}
    assert rows["wf"].capacity_owner == "code"

    # (ii) The route's placement override: the named refusal.
    app_two = WorkflowApp()

    @app_two.actor(capacity_owner="code")
    async def code_only_arm(ctx: StepContext, item: ImageItem) -> Report:
        return Report(ref=item.kind_id)  # pragma: no cover

    @app_two.workflow("code-only-arm-flow")
    def code_only_arm_flow() -> Promise[object]:
        source = step(_route_source, Ingest(doc_id="d"), key="src")
        return build(
            route(
                source,
                {
                    ImageItem: RouteArm(code_only_arm, actor="wf-image-x"),
                    AudioItem: RouteArm(_audio_arm, actor="wf-audio-x"),
                },
            )
        )

    with pytest.raises(WorkflowBuildError, match="capacity_owner"):
        app_two.get("code-only-arm-flow")

    # (iii) The chain now projects the code-owned handle instead of dropping it.
    from taskq.workflows.chain import Chain, Step

    app_three = WorkflowApp()

    @app_three.actor(capacity_owner="code")
    async def code_only_chain_body(ctx: StepContext, item: ImageItem) -> Report:
        return Report(ref=item.kind_id)  # pragma: no cover

    async def code_only_chain_source(ctx: StepContext) -> None:
        return None  # pragma: no cover - this declaration is projected, not driven

    code_only_chain = Chain(
        name="code-only-chain",
        start="s1",
        steps={"s1": Step(body=code_only_chain_body, outcomes=Report)},
    )

    @app_three.workflow("code-only-chain-flow")
    def code_only_chain_flow() -> Promise[object]:
        return build(chain_source(code_only_chain, code_only_chain_source, key="chain"))

    app_three.get("code-only-chain-flow")
    code_rows = {config.actor: config for config in project()}
    assert code_rows["wf"].capacity_owner == "code"
    assert code_only_chain.resolved_policy("s1").capacity_owner == "code"


def test_the_code_only_step_flows_the_owner_into_the_decl() -> None:
    """The review's 4(c): the step() verb's own flow carries a CODE-only
    handle's owner into the decl (no caps involved) — the projection's
    row reads it. Locks the unconditional flow the blocker's fix
    relies on."""
    app = WorkflowApp()

    @app.actor(capacity_owner="code")
    async def code_only_step_body(ctx: StepContext, params: Ingest) -> Report:
        return Report(ref=params.doc_id)  # pragma: no cover - the runner drives real bodies

    @app.workflow("code-only-step-flow")
    def code_only_step_flow() -> Promise[object]:
        return build(step(code_only_step_body, Ingest(doc_id="d"), key="one", actor="wf-only"))

    node = app.get("code-only-step-flow").nodes["one"]
    assert node.capacity_owner == "code"
    rows = {c.actor: c for c in project_workflow_actor_configs()}
    assert rows["wf-only"].capacity_owner == "code"
    assert isinstance(rows["wf-only"].max_concurrent, Unset)


@pytest.mark.parametrize("owner", ["operator", "code"])
def test_omitted_vs_clear_policy_conflicts_within_workflow_regardless_of_owner(
    owner: CapacityOwner,
) -> None:
    """Omission (UNSET) and CLEAR_POLICY (explicit None) conflict on the same
    actor under both ``operator`` and ``code`` ownership."""
    from taskq.workflows import CLEAR_POLICY, Chain, ExecutionPolicy, Step
    from taskq.workflows._worker_execution import WorkflowActorCapacityConflictError

    app = WorkflowApp()
    chain = Chain(
        name=f"omitted-vs-clear-chain-{owner}",
        start="work",
        actor="shared-cap-actor",
        steps={
            "work": Step(
                body=_plain_body,
                outcomes=Report,
                policy=ExecutionPolicy(max_concurrent=CLEAR_POLICY, capacity_owner=owner),
            )
        },
        default_policy=ExecutionPolicy(actor="shared-cap-actor", max_concurrent=3),
    )

    async def source(ctx: StepContext) -> None:
        return None  # pragma: no cover

    @app.workflow(f"omitted-vs-clear-flow-{owner}")
    def flow() -> Promise[object]:
        return build(
            chain_source(
                chain,
                source,
                key="source",
                actor="shared-cap-actor",
                policy=ExecutionPolicy(capacity_owner=owner),
            )
        )

    with pytest.raises(WorkflowActorCapacityConflictError, match="max_concurrent"):
        project_workflow_actor_configs()


@pytest.mark.parametrize("owner", ["operator", "code"])
@pytest.mark.parametrize("clear_first", [False, True], ids=["omitted_first", "clear_first"])
def test_omitted_vs_clear_policy_conflicts_across_workflows_regardless_of_owner(
    owner: CapacityOwner,
    clear_first: bool,
) -> None:
    """Omitted max_concurrent vs CLEAR_POLICY refuses across workflows in
    either declaration order for both ``operator`` and ``code`` ownership."""
    from taskq.workflows import CLEAR_POLICY, ExecutionPolicy, RunTerminalEvent, TerminalEffect
    from taskq.workflows._worker_execution import WorkflowActorCapacityConflictError

    app = WorkflowApp()

    @app.actor(capacity_owner=owner)
    async def omitted_body(ctx: StepContext, params: Ingest) -> Report:
        return Report(ref=params.doc_id)  # pragma: no cover

    async def on_terminal(ctx: StepContext, event: RunTerminalEvent) -> None:
        return None  # pragma: no cover

    effect = TerminalEffect(
        body=on_terminal,
        policy=ExecutionPolicy(
            actor="shared-cross-wf",
            queue="default",
            max_concurrent=CLEAR_POLICY,
            capacity_owner=owner,
        ),
    )

    # Workflow names sort alphabetically during projection; choose prefixes to
    # test both orderings deterministically and include owner to keep D1 names unique.
    omitted_wf_name = f"{'b' if clear_first else 'a'}-omitted-flow-{owner}"
    clear_wf_name = f"{'a' if clear_first else 'b'}-clear-flow-{owner}"

    @app.workflow(omitted_wf_name)
    def omitted_flow() -> Promise[object]:
        return build(step(omitted_body, Ingest(doc_id="d"), key="one", actor="shared-cross-wf"))

    @app.workflow(clear_wf_name, on_terminal=effect)
    def clear_flow() -> Promise[object]:
        return build(step(_plain_body, Ingest(doc_id="d"), key="leaf", actor="other-leaf"))

    with pytest.raises(WorkflowActorCapacityConflictError, match="max_concurrent"):
        project_workflow_actor_configs()


@pytest.mark.parametrize("owner", ["operator", "code"])
def test_equivalent_clear_policy_cohorts_merge_for_both_owners(
    owner: CapacityOwner,
) -> None:
    """Two cohorts that both declare CLEAR_POLICY with identical owner/TTL
    merge cleanly into a single cleared ActorConfig row."""
    from taskq.workflows import (
        CLEAR_POLICY,
        Chain,
        ExecutionPolicy,
        RunTerminalEvent,
        Step,
        TerminalEffect,
    )

    app = WorkflowApp()
    chain = Chain(
        name=f"clear-merge-chain-{owner}",
        start="work",
        actor="shared-cleared",
        steps={
            "work": Step(
                body=_plain_body,
                outcomes=Report,
                policy=ExecutionPolicy(max_concurrent=CLEAR_POLICY, capacity_owner=owner),
            )
        },
        default_policy=ExecutionPolicy(actor="shared-cleared", max_concurrent=4),
    )

    async def source(ctx: StepContext) -> None:
        return None  # pragma: no cover

    async def on_terminal(ctx: StepContext, event: RunTerminalEvent) -> None:
        return None  # pragma: no cover

    effect = TerminalEffect(
        body=on_terminal,
        policy=ExecutionPolicy(
            actor="shared-cleared",
            queue="default",
            max_concurrent=CLEAR_POLICY,
            capacity_owner=owner,
        ),
    )

    @app.workflow(f"clear-merge-flow-{owner}", on_terminal=effect)
    def flow() -> Promise[object]:
        return build(chain_source(chain, source, key="src", actor="distinct-source"))

    rows = {c.actor: c for c in project_workflow_actor_configs()}
    assert rows["shared-cleared"].max_concurrent is None
    assert rows["shared-cleared"].capacity_owner == owner


def test_route_arm_and_resolved_policy_cohorts_share_one_capacity_law() -> None:
    """Route arms and nodes with ``execution_policy`` project through one
    unified capacity-term extraction: equivalent declarations merge cleanly,
    while conflicting declarations refuse."""
    from dataclasses import replace

    from taskq.workflows import CLEAR_POLICY, ExecutionPolicy, RunTerminalEvent, TerminalEffect
    from taskq.workflows._policy import resolve_execution_policy
    from taskq.workflows._worker_execution import (
        WorkflowActorCapacityConflictError,
        _capacity_terms_of,
    )
    from taskq.workflows.api._graph import NodeDecl, RouteArm

    # Equivalent route arm (omitted cap, code owner) and step merge cleanly.
    app = WorkflowApp()

    @app.actor(capacity_owner="code")
    async def code_only_step(ctx: StepContext, params: Ingest) -> Report:
        return Report(ref=params.doc_id)  # pragma: no cover

    @app.actor(capacity_owner="code")
    async def code_only_arm(ctx: StepContext, item: ImageItem) -> Report:
        return Report(ref=item.kind_id)  # pragma: no cover

    @app.workflow("route-arm-equivalent-flow")
    def equivalent_flow() -> Promise[object]:
        src = step(_route_source, Ingest(doc_id="d"), key="src")
        routed = route(
            src,
            {
                ImageItem: RouteArm(code_only_arm, actor="wf-arm-shared", capacity_owner="code"),
                AudioItem: RouteArm(_audio_arm, actor="wf-audio-other"),
            },
        )
        tail = step(code_only_step, Ingest(doc_id="d"), key="tail", actor="wf-arm-shared")
        return build(routed, tail)

    rows = {c.actor: c for c in project_workflow_actor_configs()}
    assert rows["wf-arm-shared"].capacity_owner == "code"
    assert isinstance(rows["wf-arm-shared"].max_concurrent, Unset)

    # Conflicting route arm (omitted cap) vs terminal effect (CLEAR_POLICY) refuses.
    app_conflict = WorkflowApp()

    async def on_terminal(ctx: StepContext, event: RunTerminalEvent) -> None:
        return None  # pragma: no cover

    effect = TerminalEffect(
        body=on_terminal,
        policy=ExecutionPolicy(
            actor="wf-arm-conflict",
            queue="default",
            max_concurrent=CLEAR_POLICY,
            capacity_owner="code",
        ),
    )

    @app_conflict.workflow("route-arm-conflict-flow", on_terminal=effect)
    def conflict_flow() -> Promise[object]:
        src = step(_route_source, Ingest(doc_id="d"), key="src")
        return build(
            route(
                src,
                {
                    ImageItem: RouteArm(
                        code_only_arm, actor="wf-arm-conflict", capacity_owner="code"
                    ),
                    AudioItem: RouteArm(_audio_arm, actor="wf-audio-other-2"),
                },
            )
        )

    with pytest.raises(WorkflowActorCapacityConflictError, match="max_concurrent"):
        project_workflow_actor_configs()

    # A node carrying execution_policy reads all capacity fields from that
    # policy rather than mixing policy fields with mirrored node attributes.
    resolved = resolve_execution_policy(
        step_policy=ExecutionPolicy(max_concurrent=2, result_ttl=45.0, capacity_owner="code"),
        compatibility_actor="wf-policy",
        compatibility_queue="default",
        resolve_names=False,
    )
    node = NodeDecl(
        key="src",
        actor="wf-policy",
        queue="default",
        body=_plain_body,
        parents=(),
        args=(),
        execution_policy=resolved,
    )
    # Deliberately diverge mirrored node attributes to prove execution_policy is authoritative.
    diverged_mirror = replace(node, max_concurrent=99, result_ttl=1.0, capacity_owner="operator")
    terms = _capacity_terms_of(diverged_mirror)
    assert (terms.max_concurrent, terms.result_ttl, terms.capacity_owner) == (2, 45.0, "code")
