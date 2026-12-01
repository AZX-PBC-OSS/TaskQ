"""The ``run_reservations`` authoring surface: the declaration itself, the
compile-time overlap refusal (``E23-run-reservation-overlap``) and the boot
collection.

A run-level reservation is held for the whole run, so a graph whose own nodes
acquire the same bucket deadlocks against itself — nothing about retries,
sweeps or operator action can break it, and it only shows up under contention.
The refusal therefore has to be provable at compile from the same declaration
walk the boot collect reads, over every site that acquires buckets: nodes,
route arms, chain steps and terminal effects.
"""

from __future__ import annotations

import asyncio
from datetime import timedelta

import pytest
from pydantic import BaseModel

from taskq._ids import new_uuid
from taskq.ratelimit.refs import KeyedReservationRef
from taskq.ratelimit.registry import RateLimitRegistry
from taskq.ratelimit.reservation import ConcurrencyReservation
from taskq.retry import RetryPolicy
from taskq.workflows import (
    Chain,
    ExecutionPolicy,
    FiniteReservationCohort,
    Promise,
    RetrySpec,
    RouteArm,
    Step,
    StepContext,
    TerminalEffect,
    WorkflowApp,
    WorkflowPolicyError,
    build,
    chain_source,
    route,
    step,
)
from taskq.workflows._worker_execution import (
    collect_workflow_reservations,
    record_compiled,
)
from taskq.workflows.api._validate import WorkflowValidationError, validate_compiled


class _Doc(BaseModel):
    body: str


class _Tenant(BaseModel):
    tenant: str


class _Outcome(BaseModel):
    ok: bool = True


async def _produce(ctx: StepContext) -> _Doc:
    return _Doc(body="one")


async def _produce_for_tenant(ctx: StepContext, params: _Tenant) -> _Doc:
    return _Doc(body=params.tenant)


async def _produce_docs(ctx: StepContext) -> list[_Doc]:
    return [_Doc(body="one")]


async def _process(ctx: StepContext, doc: _Doc) -> _Outcome:
    return _Outcome()


async def _effect(ctx: StepContext, event: object) -> None:
    return None


def _suffix() -> str:
    return new_uuid().hex[:12]


def _keyed_ref(base_name: str) -> KeyedReservationRef:
    return KeyedReservationRef.typed(
        _Tenant,
        base_name=base_name,
        key_fn=lambda payload: payload.tenant,
        slots=1,
        lease=timedelta(seconds=30),
    )


def _single_step_app(
    name: str,
    *,
    run_reservations: object,
    node_reservations: tuple[object, ...] = (),
) -> WorkflowApp:
    app = WorkflowApp()

    @app.workflow(name, run_reservations=run_reservations)  # pyright: ignore[reportArgumentType]  # Why: the negative pins pass shapes the declaration door is supposed to refuse.
    def flow() -> Promise[object]:
        return build(step(_produce, key="produce", reservations=node_reservations))

    return app


async def test_the_declaration_is_exposed_on_the_compiled_workflow() -> None:
    """A workflow declaring all four accepted forms compiles cleanly and
    carries exactly what it declared — the compiled graph is the one place
    later readers (create, boot, spawn) resolve the run's buckets from."""
    suffix = _suffix()
    static = f"run-static-{suffix}"
    instance = ConcurrencyReservation(
        f"run-instance-{suffix}", slots=2, lease=timedelta(seconds=30)
    )
    keyed = _keyed_ref(f"run-keyed-{suffix}")
    cohort = FiniteReservationCohort(ref=_keyed_ref(f"run-cohort-{suffix}"), keys=("a", "b"))
    app = _single_step_app(
        f"run_reservation_decl_{suffix}",
        run_reservations=(static, instance, keyed, cohort),
    )

    compiled = app.get(f"run_reservation_decl_{suffix}")

    assert compiled.run_reservations == (static, instance, keyed, cohort)


def test_a_stray_run_reservation_entry_is_refused_at_the_declaration() -> None:
    """Anything outside the four accepted declarations is refused where it is
    written — a stray value silently dropped here would read as a cap the
    author believes in and the engine never takes."""
    suffix = _suffix()

    with pytest.raises(WorkflowPolicyError, match="run_reservations"):
        _single_step_app(
            f"run_reservation_stray_{suffix}",
            run_reservations=(object(),),
        )


def test_a_second_app_cannot_change_registered_run_reservations() -> None:
    """The compile registry's one-name-one-graph law covers the run's reservation
    contract too: equal bodies and terminal wiring must not let a second app
    silently change the buckets a spawn target declares."""
    suffix = _suffix()
    name = f"run_reservation_registry_shadow_{suffix}"
    bucket = f"run-shadow-{suffix}"

    def declaring_app(declarations: tuple[object, ...]) -> WorkflowApp:
        app = WorkflowApp()

        @app.workflow(name, run_reservations=declarations)  # pyright: ignore[reportArgumentType]  # Why: the object-typed helper carries real declarations at both call sites.
        def flow() -> Promise[object]:
            return build(step(_produce, key="produce"))

        return app

    declaring_app(()).get(name)
    from taskq.workflows.definitions import DuplicateWorkflowError

    with pytest.raises(DuplicateWorkflowError, match=name):
        declaring_app((bucket,)).get(name)

    from taskq.workflows._worker_execution import get_compiled_workflow

    recorded = get_compiled_workflow(name)
    assert getattr(recorded, "run_reservations", None) == ()


def test_a_run_bucket_the_graph_also_acquires_is_refused() -> None:
    """E23's exact-name face: the same static bucket on the run and on a node."""
    suffix = _suffix()
    bucket = f"tenant-lock-{suffix}"
    app = _single_step_app(
        f"run_reservation_exact_{suffix}",
        run_reservations=(bucket,),
        node_reservations=(bucket,),
    )

    with pytest.raises(WorkflowValidationError) as caught:
        app.get(f"run_reservation_exact_{suffix}")

    message = str(caught.value)
    assert "E23-run-reservation-overlap" in message, message
    assert bucket in message, message
    assert "'produce'" in message, f"the refusal must name the node site: {message!r}"


def test_a_run_bucket_inside_a_step_keyed_base_is_refused() -> None:
    """A static run bucket under a keyed step base: the step can mint
    ``tenant:<key>``, so a run holding ``tenant:foo`` may be waiting on its own
    node's bucket."""
    suffix = _suffix()
    base = f"tenant-{suffix}"
    app = WorkflowApp()

    @app.workflow(f"run_reservation_keyed_step_{suffix}", run_reservations=(f"{base}:foo",))
    def flow() -> Promise[object]:
        return build(
            step(
                _produce_for_tenant,
                _Tenant(tenant="foo"),
                key="produce",
                reservations=(_keyed_ref(base),),
            )
        )

    with pytest.raises(WorkflowValidationError) as caught:
        app.get(f"run_reservation_keyed_step_{suffix}")

    message = str(caught.value)
    assert "E23-run-reservation-overlap" in message, message
    assert f"{base}:foo" in message, message


def test_a_keyed_run_base_covering_a_step_bucket_is_refused() -> None:
    """The other direction: the run's own keyed declaration can mint the
    bucket a node declares statically."""
    suffix = _suffix()
    base = f"tenant-{suffix}"
    app = _single_step_app(
        f"run_reservation_keyed_run_{suffix}",
        run_reservations=(_keyed_ref(base),),
        node_reservations=(f"{base}:foo",),
    )

    with pytest.raises(WorkflowValidationError) as caught:
        app.get(f"run_reservation_keyed_run_{suffix}")

    message = str(caught.value)
    assert "E23-run-reservation-overlap" in message, message
    assert f"{base}:foo" in message, message


def test_a_finite_cohort_bucket_the_graph_also_acquires_is_refused() -> None:
    """A finite cohort can only ever mint its own declared keys, and those are
    concrete buckets the run holds — a node taking one deadlocks identically."""
    suffix = _suffix()
    base = f"pool-{suffix}"
    cohort = FiniteReservationCohort(ref=_keyed_ref(base), keys=("a",))
    app = _single_step_app(
        f"run_reservation_cohort_{suffix}",
        run_reservations=(cohort,),
        node_reservations=(f"{base}:a",),
    )

    with pytest.raises(WorkflowValidationError) as caught:
        app.get(f"run_reservation_cohort_{suffix}")

    message = str(caught.value)
    assert "E23-run-reservation-overlap" in message, message
    assert f"{base}:a" in message, message


def test_a_route_arm_bucket_the_run_also_acquires_is_refused() -> None:
    """Route arms are their own acquiring site: an arm's reservation is the
    child row's bucket, not the source's."""
    suffix = _suffix()
    bucket = f"arm-lock-{suffix}"
    app = WorkflowApp()

    @app.workflow(f"run_reservation_arm_{suffix}", run_reservations=(bucket,))
    def flow() -> Promise[object]:
        produced = step(_produce_docs, key="produce")
        routed = route(produced, {_Doc: RouteArm(body=_process, reservations=(bucket,))})
        return build(routed)

    with pytest.raises(WorkflowValidationError) as caught:
        app.get(f"run_reservation_arm_{suffix}")

    message = str(caught.value)
    assert "E23-run-reservation-overlap" in message, message
    assert "route arm" in message, message
    assert bucket in message, message


def test_a_chain_step_bucket_the_run_also_acquires_is_refused() -> None:
    """Chain steps acquire through their own resolved policy — a run holding
    the same bucket waits on them forever."""
    suffix = _suffix()
    bucket = f"chain-lock-{suffix}"
    chain = Chain(
        name=f"run_reservation_chain_{suffix}",
        start="work",
        steps={
            "work": Step(
                body=_process,
                outcomes=_Outcome,
                policy=ExecutionPolicy(reservations=(bucket,)),
            )
        },
    )

    async def source(ctx: StepContext) -> None:
        return None

    app = WorkflowApp()

    @app.workflow(f"run_reservation_chain_{suffix}", run_reservations=(bucket,))
    def flow() -> Promise[object]:
        return build(chain_source(chain, source, key="source"))

    with pytest.raises(WorkflowValidationError) as caught:
        app.get(f"run_reservation_chain_{suffix}")

    message = str(caught.value)
    assert "E23-run-reservation-overlap" in message, message
    assert "chain" in message and "work" in message, message


def test_a_terminal_effect_bucket_the_run_also_acquires_is_refused() -> None:
    """A terminal effect is an ordinary job with its own admission terms: it
    would wait on the run's own hold exactly like a node would."""
    suffix = _suffix()
    bucket = f"effect-lock-{suffix}"
    effect = TerminalEffect(
        body=_effect,
        policy=ExecutionPolicy(actor=f"effect-{suffix}", queue="default", reservations=(bucket,)),
    )
    chain = Chain(
        name=f"run_reservation_effect_{suffix}",
        start="work",
        steps={
            "work": Step(
                body=_process,
                outcomes=_Outcome,
                policy=ExecutionPolicy(
                    retry=RetrySpec(
                        policy=RetryPolicy(max_attempts=2, jitter=0),
                        on_exhaustion=effect,
                    )
                ),
            )
        },
    )

    async def source(ctx: StepContext) -> None:
        return None

    app = WorkflowApp()

    @app.workflow(f"run_reservation_effect_{suffix}", run_reservations=(bucket,))
    def flow() -> Promise[object]:
        return build(chain_source(chain, source, key="source"))

    with pytest.raises(WorkflowValidationError) as caught:
        app.get(f"run_reservation_effect_{suffix}")

    message = str(caught.value)
    assert "E23-run-reservation-overlap" in message, message
    assert "terminal effect" in message, message


@pytest.mark.parametrize("keyed_on_run", [False, True], ids=["static-run", "static-node"])
@pytest.mark.parametrize("static_suffix", ["", ":"], ids=["bare-base", "empty-key"])
def test_a_bare_keyed_base_is_not_a_concrete_overlap(
    keyed_on_run: bool, static_suffix: str
) -> None:
    """A keyed ref mints only ``base:<non-empty-key>``. Neither bare ``base``
    nor ``base:`` (which would require an empty key) can intersect its buckets.
    """
    suffix = _suffix()
    base = f"tenant-{suffix}"
    static_name = f"{base}{static_suffix}"
    name = f"run_reservation_bare_base_{suffix}"
    run_declarations = (_keyed_ref(base),) if keyed_on_run else (static_name,)
    node_declarations = (static_name,) if keyed_on_run else (_keyed_ref(base),)
    app = _single_step_app(
        name,
        run_reservations=run_declarations,
        node_reservations=node_declarations,
    )

    compiled = app.get(name)

    assert compiled.run_reservations == run_declarations
    assert not [d for d in validate_compiled(compiled) if d.rule.startswith("E23")]


@pytest.mark.parametrize(
    "node_base_suffix",
    ["", ":nested", ":"],
    ids=["same-base", "nested-base", "trailing-colon-base"],
)
def test_keyed_run_and_node_families_overlap(node_base_suffix: str) -> None:
    """Two keyed declarations can mint the same concrete bucket when their
    bases match or nest, because ``:`` is valid inside both bases and keys.
    """
    suffix = _suffix()
    base = f"tenant-{suffix}"
    name = f"run_reservation_keyed_families_{suffix}"
    app = _single_step_app(
        name,
        run_reservations=(_keyed_ref(base),),
        node_reservations=(_keyed_ref(f"{base}{node_base_suffix}"),),
    )

    with pytest.raises(WorkflowValidationError) as caught:
        app.get(name)

    message = str(caught.value)
    assert "E23-run-reservation-overlap" in message, message
    assert base in message, message


def test_disjoint_run_reservations_compile_clean() -> None:
    """The zero-false-positive face: a run bucket a node's bucket merely
    RESEMBLES is not an overlap. ``wf:global`` and ``wf:globals`` are distinct
    buckets, and a keyed base the run declares does not cover a sibling name
    that is not under it."""
    suffix = _suffix()
    app = _single_step_app(
        f"run_reservation_disjoint_{suffix}",
        run_reservations=(f"wf:global-{suffix}", _keyed_ref(f"tenant-{suffix}")),
        node_reservations=(f"wf:global-{suffix}s", f"tenants-{suffix}:foo"),
    )

    compiled = app.get(f"run_reservation_disjoint_{suffix}")

    assert compiled.run_reservations
    assert not [d for d in validate_compiled(compiled) if d.rule.startswith("E23")]


def test_boot_collects_run_reservations_beside_node_declarations() -> None:
    """Worker boot materializes the slots every declaration names. A run-level
    declaration the collect never walks is a cap whose slots never exist — the
    run could never acquire the exclusion it declared."""
    suffix = _suffix()
    static = f"run-static-{suffix}"
    named = f"run-named-{suffix}"
    base = f"run-keyed-{suffix}"
    cohort_base = f"run-cohort-{suffix}"
    cohort = FiniteReservationCohort(ref=_keyed_ref(cohort_base), keys=("a", "b"))
    node_bucket = f"node-static-{suffix}"
    name = f"run_reservation_boot_{suffix}"
    app = _single_step_app(
        name,
        run_reservations=(
            ConcurrencyReservation(static, slots=1, lease=timedelta(seconds=30)),
            named,
            _keyed_ref(base),
            cohort,
        ),
        node_reservations=(
            ConcurrencyReservation(node_bucket, slots=1, lease=timedelta(seconds=30)),
        ),
    )
    record_compiled(name, app.get(name))

    reservations, unknown = collect_workflow_reservations(RateLimitRegistry())

    collected = {reservation.name for reservation in reservations}
    assert {static, node_bucket, f"{cohort_base}:a", f"{cohort_base}:b"} <= collected
    # A plain-name declaration carries no config to materialize; the collect
    # gathers it for the boot warning (the claim-time fail-closed arm stays the
    # enforcer) rather than dropping the declaration on the floor.
    assert named in unknown


def test_boot_registers_the_run_keyed_ref_for_materialization() -> None:
    """A keyed run declaration registers by base name, so the concrete bucket
    ``create_flow`` resolves from the run's input can be materialized at claim
    time instead of failing closed as unknown."""
    suffix = _suffix()
    base = f"run-keyed-registry-{suffix}"
    name = f"run_reservation_registry_{suffix}"
    app = _single_step_app(name, run_reservations=(_keyed_ref(base),))
    record_compiled(name, app.get(name))
    registry = RateLimitRegistry()

    _, _unknown = collect_workflow_reservations(registry)
    unresolved = asyncio.run(
        registry.materialize_keyed_reservations([f"{base}:tenant-a"], settings=None)
    )

    assert unresolved == [], "the keyed run ref must resolve the concrete bucket"
    assert registry.get_reservation(f"{base}:tenant-a").slots == 1
