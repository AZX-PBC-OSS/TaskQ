"""The loop machinery: ``wf.loop`` — PROMOTED TO V1 by the
maintainer's ruling (*"you do not cut must haves"*).

``wf.loop(name, body, carry, until, max_iterations, budget,
on_exhausted)``. Each iteration = FRESH jobs — the iteration-scoped step
keys ``(workflow, loop_key, iteration, step)`` keep the idempotency
ledger per-iteration (the ledger's contract unchanged; the keys are TEXT
business keys). The control union ``Done[DoneT] | Refine[FooT]`` is the
body's return: ``Done`` stops the loop (its payload is the loop's
result); ``Refine`` threads the carry.

the CARRY IS FROZEN AT SPAWN and advanced EXACTLY once per iteration —
in the ADVANCE STATEMENT, one atomic write shared with the CAP GUARD
(``iteration < max_iterations`` is the same statement's WHERE leg): a
carry advanced at hold/retry time is the optimistic-apply dragon (the
double-apply/lost-apply variants) — the advance runs in the owning
iteration's terminal tx, never earlier.

The ITERATION CAP
bounds total spawns regardless of time; the BUDGET (``budget_s``) is
the TIME wall — and it is BLIND while the loop holds on a human
(``budget_paused`` — the budget sweep's arm carries ``and not
budget_paused``; the CONSUME-BUDGET dragon — the consume variant that
killed a held loop and refused the operator's later approval — is the
rejected alternative, kept RED forever by the mutation test).

EXHAUSTION IS NAMED, never SILENT: the cap or the budget wall terminates
the loop into the ``iteration_cap_exhausted`` state (the metadata's
``iteration_state`` + the node's typed failure) — and the FLOW
TERMINALIZES in the same transaction (STRANDED-FLOW: a wedged
``running`` flow that ticks forever is the rejected variant).

**infra fault ≠ body failure.**
Connection-loss/reclaim-eligible faults route to RECLAIM (the ledger
records ``crashed``; the ladder does not burn — the vanilla lease
machinery re-claims from the ledger); the retry ladder burns for BODY
failures only (the ledger's ``failed`` rows are the ladder's count).

NAIVE-MEMO IS AUTHOR GUIDANCE, PINNED: the durable memo (one model
invocation per iteration, never one per resume) is the one-TX shape —
read + write inside one transaction (the estate's claim statements ARE
that shape; the loop's ledger claim is its loop face). The engine gives
the carry + the TX boundary; the memo shape is author work (the don't-
pay law — the guide carries the pattern + the negative example).
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import timedelta
from typing import (
    Any,
    Concatenate,
    Final,
    Generic,
    Literal,
    TypeVar,
    cast,
    overload,
)

from pydantic import BaseModel

from taskq.constants import WF_LOOP_ESCALATION_STEP_KEY
from taskq.workflows._types import ConsumerBinding, _consumer_binding_doc, duration_seconds

# Public annotation names live at module scope so typing.get_type_hints
# resolves loop's implementation and overload signatures at runtime.
from taskq.workflows.api._app import WorkflowActor
from taskq.workflows.api._ctx import StepContext
from taskq.workflows.api._graph import (
    BodyFn,
    GateDecl,
    Promise,
    WorkflowBuildError,
    active_graph,
    alias_visit_key,
    is_workflow_actor,
    resolve_type_alias,
    union_types,
)
from taskq.workflows.api._hints import body_hint_namespaces, body_hints, inner_fn

__all__ = [
    "Done",
    "Refine",
    "UntilPredicate",
    "default_escalation_body",
    "escalation_bindings",
    "loop",
    "registered_loop_policy",
]

#: The on-exhausted vocabulary (the named states, never a silent stop).
ExhaustionPolicy = Literal["escalate", "fail"]

#: The escalation step key: the workflow's registered
#: escalation step — the outbox's ``consumer_step_key`` for every
#: ``on_exhausted="escalate"`` loop. The step's body resolves from the
#: registered definition (``_register_bodies`` puts it there at
#: compile; the runner's ``_resolve_body`` reads it back at claim), so the
#: drained consumer job always resolves a body — never a dead letter.
#:
#: the constant's home is ``taskq.constants`` (backend and workflows read
#: one constant): the dispatch fence's terminal-flow leg carries the
#: escalation-kind exemption for this step key (a flow's death must not
#: orphan its pages-a-human duty), so the loop's registration face and
#: the fence's admission face cannot drift.
ESCALATION_STEP_KEY: Final[str] = WF_LOOP_ESCALATION_STEP_KEY


_DoneResult = TypeVar("_DoneResult", covariant=True)


class Done(Generic[_DoneResult]):  # noqa: UP046  # Why: explicit covariance lets loop infer branch-specific Done payload unions on both pinned checkers; PEP 695 variance markers are stub-only.
    """The typed EXIT: the body's ``Done(payload)`` stops the loop; the
    payload is the loop node's result."""

    __slots__ = ("payload",)

    def __init__(self, payload: _DoneResult) -> None:
        self.payload: Final[_DoneResult] = payload


class Refine[T]:
    """The typed CONTINUE: the body's ``Refine(feedback)`` threads the
    carry into the next iteration (advanced once, in the terminal tx)."""

    __slots__ = ("feedback",)

    def __init__(self, feedback: T) -> None:
        self.feedback = feedback


#: The ``until=`` predicate's type: ``Callable[[], Awaitable[bool]]``,
#: awaited by the driver on each iteration. A synchronous wrapper that
#: returns an awaitable (such as a coroutine object) is valid because the
#: driver awaits the returned awaitable; a bare synchronous predicate that
#: returns a non-awaitable value such as ``lambda: True`` is invalid and
#: raises ``TypeError`` when awaited.
UntilPredicate = Callable[[], Awaitable[bool]]


@dataclass(frozen=True, slots=True)
class LoopSpec:
    """The loop node's declaration (the compile-visible face — the
    validate warnings and the runner's driver read it)."""

    loop_key: str
    max_iterations: int | None
    budget_s: float | None
    on_exhausted: ExhaustionPolicy
    carry_type: type[BaseModel] | None = None
    #: The carry's typed split: the declared
    #: carrier-type (the model the body's ``Refine[Feedback]`` must
    #: match — the W-rules' subject); ``None`` = no model declared (the
    #: type check is skipped, never guessed). derived from ``initial``
    #: when it is a model instance and this is left unset.
    initial_carry: object = None
    #: The registered escalation step's body: the
    #: author's ``escalates_to=`` when declared; the framework default
    #: otherwise. Registered under :data:`ESCALATION_STEP_KEY` at compile
    #: (the registry is the only body source), so the outbox's
    #: consumer job always resolves a body — the escalation is never a
    #: dead letter.
    escalation_body: BodyFn | None = None


async def default_escalation_body(ctx: Any, escalation: dict[str, object]) -> dict[str, object]:
    """The DEFAULT escalation step's body (the operator-facing arm of
    ``on_exhausted="escalate"``): the loop's exhaustion context lands as
    the consumer job's own result — the job terminal-succeeds with the
    escalation record on it (the observable consequence: the outbox row
    drains, the consumer job runs, the record is readable from rows
    alone — no dead letter), and the structured WARNING names it for the
    live log. An author replaces it with ``loop(..., escalates_to=fn)``
    (page a human, open a ticket); the default makes the POLICY real
    without one."""
    from taskq.obs import get_logger

    get_logger(__name__).warning(
        "loop.escalation",
        loop=escalation.get("loop"),
        flow_id=escalation.get("flow_id"),
        error_class=escalation.get("error_class"),
        message=escalation.get("message"),
    )
    return escalation


def registered_loop_policy(workflow_name: str | None, loop_key: str) -> str:
    """The REGISTERED DEFINITION's ``on_exhausted`` policy for one loop
    (the sweep's arm reads the policy from here, never from the
    node row's metadata: a hand-crafted row has no policy face). A loop
    key the definition cannot resolve defaults to ``escalate`` only when
    the workflow registers an escalation body — the refusal of the
    dead-letter ghost is structural: no registered body, no enqueue."""
    if not workflow_name:
        return "fail"
    from taskq.workflows.definitions import get_registry

    try:
        definition = get_registry().get(workflow_name)
    except KeyError:
        return "fail"
    declared = definition.loop_policies.get(loop_key)
    if declared is not None:
        return declared
    return "escalate" if ESCALATION_STEP_KEY in definition.bodies else "fail"


def escalation_bindings(
    workflow_name: str | None,
    loop_key: str,
    *,
    flow_id: object,
    error_class: str | None,
    message: str | None,
) -> dict[str, object] | None:
    """The ESCALATION OUTBOX ROW's bindings (the driver's and the sweep's
    one enqueue shape): the consumer step key is
    :data:`ESCALATION_STEP_KEY`, the actor/queue resolve from the
    REGISTERED DEFINITION (the definition is the placement's
    source), and the payload carries the exhaustion context as the
    consumer body's data args. The bindings are the canonical serialized
    consumer (:func:`_consumer_binding_doc`), producing the same wire shape
    as every other outbox writer rather than a hand-built dict. ``None``
    means the workflow registers no escalation body, so the enqueue is
    skipped (the named state is still the record; a ghost row whose body
    never resolves is the rejected dead letter, never written)."""
    if not workflow_name:
        return None
    from taskq.workflows.definitions import get_registry

    try:
        definition = get_registry().get(workflow_name)
    except KeyError:
        return None
    if ESCALATION_STEP_KEY not in definition.bodies:
        return None
    info: dict[str, object] = {
        "loop": loop_key,
        "flow_id": str(flow_id),
        "error_class": error_class,
        "message": message,
    }
    return _consumer_binding_doc(
        ConsumerBinding(
            step_key=ESCALATION_STEP_KEY,
            actor=definition.actor,
            queue=definition.queue,
            payload={"wf_args": [info]},
        )
    )


def _loop_done_types(
    annotation: object,
    seen: frozenset[tuple[object, ...]] = frozenset(),
    *,
    globalns: Mapping[str, object] | None = None,
    localns: Mapping[str, object] | None = None,
) -> list[object]:
    """Collect ``Done`` payload types from a loop body's return annotation.

    Non-``Done`` members (``Refine``, plain data) contribute nothing.
    ``Annotated`` validation metadata (Field constraints, discriminators)
    rides on the payloads extracted beneath it, so a constrained payload
    stays constrained for whole-node override validation. A recursive alias
    reference contributes nothing on revisit, so the walk terminates instead
    of overflowing the recursion stack.
    """
    from types import UnionType
    from typing import Annotated, Union, get_args, get_origin

    key = alias_visit_key(annotation)
    if key is not None:
        if key in seen:
            return []
        seen = seen | {key}
    resolved = resolve_type_alias(annotation, globalns=globalns, localns=localns)
    origin = get_origin(resolved)
    if resolved is Done or origin is Done:
        args = get_args(resolved)
        return [args[0] if args else object]
    if origin is Annotated:
        args = get_args(resolved)
        if not args:
            return [resolved]
        return [
            Annotated[payload, *args[1:]]
            for payload in _loop_done_types(args[0], seen, globalns=globalns, localns=localns)
        ]
    if origin is Union or origin is UnionType or origin is list:
        collected: list[object] = []
        for member in get_args(resolved):
            collected.extend(_loop_done_types(member, seen, globalns=globalns, localns=localns))
        return collected
    return []


def _loop_result_type(body: BodyFn) -> object:
    """The loop's result type: the payload type of its ``Done[...]`` return.

    A loop body returns ``Done[Payload] | Refine[Carry]``; the loop node's
    persisted result is the ``Done`` payload, so a whole-node fork override
    validates against that payload type.
    """
    try:
        inner = inner_fn(body)
        if not callable(inner):
            return object
        # The lossless projection: Annotated validation metadata must
        # survive to the TypeAdapter that validates whole-node overrides.
        hints = body_hints(inner, include_extras=True)
        if "return" not in hints:
            return object
        globalns, localns = body_hint_namespaces(inner)
        return union_types(_loop_done_types(hints["return"], globalns=globalns, localns=localns))
    except Exception:
        # An unexpected alias-resolution failure degrades to the documented
        # unknown type; compilation never crashes on an annotation.
        return object


# A Refine-only body also satisfies the Done[R] overloads' ``Refine[Any]``
# arm while leaving R unsolved, so it is claimed here first: no Done payload
# is declared, and the honest result type is Any.
@overload
def loop(
    name: str,
    body: WorkflowActor[..., Refine[Any]] | Callable[..., Awaitable[Refine[Any]]],
    *,
    initial: object | None = None,
    carry_type: type[BaseModel] | None = None,
    until: UntilPredicate | None = None,
    max_iterations: int | None = None,
    budget_s: timedelta | float | None = None,
    on_exhausted: ExhaustionPolicy = "escalate",
    escalates_to: BodyFn | None = None,
    gates: tuple[GateDecl, ...] = (),
) -> Promise[Any]: ...


@overload
def loop[**P, R](
    name: str,
    body: WorkflowActor[P, Done[R] | Refine[Any]],
    *,
    initial: object | None = None,
    carry_type: type[BaseModel] | None = None,
    until: UntilPredicate | None = None,
    max_iterations: int | None = None,
    budget_s: timedelta | float | None = None,
    on_exhausted: ExhaustionPolicy = "escalate",
    escalates_to: BodyFn | None = None,
    gates: tuple[GateDecl, ...] = (),
) -> Promise[R]: ...


@overload
def loop[R](
    name: str,
    body: Callable[Concatenate[StepContext, ...], Awaitable[Done[R] | Refine[Any]]],
    *,
    initial: object | None = None,
    carry_type: type[BaseModel] | None = None,
    until: UntilPredicate | None = None,
    max_iterations: int | None = None,
    budget_s: timedelta | float | None = None,
    on_exhausted: ExhaustionPolicy = "escalate",
    escalates_to: BodyFn | None = None,
    gates: tuple[GateDecl, ...] = (),
) -> Promise[R]: ...


@overload
def loop(
    name: str,
    body: BodyFn,
    *,
    initial: object | None = None,
    carry_type: type[BaseModel] | None = None,
    until: UntilPredicate | None = None,
    max_iterations: int | None = None,
    budget_s: timedelta | float | None = None,
    on_exhausted: ExhaustionPolicy = "escalate",
    escalates_to: BodyFn | None = None,
    gates: tuple[GateDecl, ...] = (),
) -> Promise[Any]: ...


def loop(
    name: str,
    body: BodyFn | WorkflowActor[..., object],
    *,
    initial: object | None = None,
    carry_type: type[BaseModel] | None = None,
    until: UntilPredicate | None = None,
    max_iterations: int | None = None,
    budget_s: timedelta | float | None = None,
    on_exhausted: ExhaustionPolicy = "escalate",
    escalates_to: BodyFn | None = None,
    gates: tuple[GateDecl, ...] = (),
) -> Promise[Any]:
    """Wire a loop node: fresh jobs per iteration, the carry advanced exactly
    once per iteration (in the atomic advance and cap statement), and the
    control union consumed with the residual machinery. The returned promise
    preserves the payload type of a ``Done[R]`` body as ``Promise[R]``,
    whether that body is a plain callable or an ``@app.actor`` handle. A
    ``Refine``-only, unresolved, or otherwise unshaped body still wires clean
    through the permissive ``Promise[Any]`` fallback.

    *body* receives ``(ctx, carry)`` and returns ``Done(payload)`` or
    ``Refine(feedback)``. A body whose union has an unconsumed member fails the
    API's E-rules, and a body returning anything else is the shape error at run
    time.

    The carry has a typed split. ``initial=`` is the initial carry value (a
    JSON scalar or a model instance), which is the first iteration's
    ``(ctx, carry)``. ``carry_type=`` is the declared carrier type, the model
    the body's ``Refine[Feedback]`` must match (the W-rules' subject). When
    ``initial`` is a model instance the type is derived from it, so there is no
    double declaration. An explicit ``carry_type=`` is for the type-only
    declaration: the initial carry is ``None`` and the body receives ``None``
    until its first ``Refine`` commits a carry. The pre-first-carry seed passes
    the contract unvalidated, while every committed carry is validated at each
    boundary (the advance, a resume, and the memo replay), and a committed
    ``None`` against a declared model or dict is the loud
    ``LoopCarryContractError``, never a silent pass. A dict or list carry
    declares no model, so the type check is skipped rather than guessed.

    ``until=`` is awaited per iteration (``Callable[[], Awaitable[bool]]``). A
    synchronous wrapper returning an awaitable is valid and awaited; a bare
    synchronous predicate returning a non-awaitable (such as ``lambda: True``)
    is invalid and fails the loop with ``TypeError``. ``max_iterations`` and
    ``budget_s`` are two different walls; an unset ``until`` with both unset
    triggers the validation warning.

    ``gates=`` declares the body's hold gates, making them compile-visible: a
    mid-loop ``wait_signal`` the body makes is invisible to the admin's resolve
    and deliver doors unless the gate is declared on the node, the same rule
    the step wiring's ``gates=`` keeps.

    ``on_exhausted="escalate"`` (the default) enqueues the escalation through
    the same outbox the fired joins use, addressed to this workflow's
    registered escalation step. The step's body is *escalates_to* when
    declared, or the framework's :func:`default_escalation_body` otherwise,
    registered under ``loop.escalation`` at compile so the drained consumer job
    always resolves a body. ``on_exhausted="fail"`` terminal-fails the flow and
    enqueues nothing; both policies are read by the driver and the sweep. The
    escalation consumer is dispatchable after the flow's terminal, because a
    flow's death must not orphan its duty to page a human; this is the one
    workflow row a terminal flow's claim still admits. When ``escalates_to`` is
    omitted, the framework default warns and records the escalation.

    Each iteration uses fresh jobs, and the iteration-scoped step keys
    ``<loop>.iter<i>`` keep the idempotency ledger per iteration. A body return
    that is neither ``Done`` nor ``Refine`` is the typed body error
    ``LoopBodyShapeError``. The iteration's ledger terminal records it as
    failed, because a wrong-format return is never laundered into a succeeded
    row that the memo replay would re-thread as a ``Refine``; the loop then
    exhausts with the named class and the flow terminalizes.

    Every committed carry is revalidated at each boundary: the advance, a
    resume, and the memo replay. Because the jsonb round trip is typeless, the
    driver re-hydrates through the declared type's validator, which may be a
    pydantic model, a dict subclass, or a JSON-native type. A declared type the
    jsonb boundary cannot honor raises ``LoopCarryContractError``, and so does a
    committed ``None`` against a declared model or dict; the pre-first-carry
    seed is the only ``None`` the contract passes, while a JSON-native declared
    type keeps the untyped ``None``. The compile-side check is ``E8``.

    ``max_iterations`` bounds total spawns, while ``budget_s`` is the time wall
    and is paused while the loop holds on a human. Holds are free. Exhaustion
    is named, never silent: the cap or budget wall terminates the loop into the
    ``iteration_cap_exhausted`` or ``budget_exhausted`` state, recorded in the
    metadata's ``iteration_state`` and the typed failure class
    ``IterationLimitExhausted`` or ``LoopBudgetExhausted``, and the flow
    terminalizes in the same transaction. The advance and exhaust statements
    carry the claim identity's fence (worker, attempt, and ``claim_epoch``), so
    a zombie driver's stale advance or exhaust is refused and a healthy loop is
    never killed."""
    from taskq.workflows._policy import declared_retry_kind
    from taskq.workflows.api._graph import NodeDecl

    # Loop-row retry terms belong to the loop driver, but a wired actor handle
    # still crosses this declaration door and must carry a finite kind.
    if is_workflow_actor(body):
        declared_retry_kind(body.retry_kind, what="loop body actor retry_kind")

    # the loop's derived keys (``<key>.iter<i>``) own the dot.
    if "." in name:
        raise WorkflowBuildError(
            f"loop key {name!r} carries a dot — the dot is the engine's "
            "derived namespace (the loop's <key>.iter<i>); a wiring key "
            "may not collide with it"
        )
    graph = active_graph()
    spec = LoopSpec(
        loop_key=name,
        max_iterations=max_iterations,
        budget_s=duration_seconds(budget_s),
        on_exhausted=on_exhausted,
        carry_type=carry_type
        if carry_type is not None
        else (type(initial) if isinstance(initial, BaseModel) else None),
        initial_carry=initial,
        escalation_body=escalates_to,
    )
    node = NodeDecl(
        key=name,
        # the @app.workflow decorator's declared (actor, queue) when the
        # workflow declares its own placement — the loop's rows ride the same
        # cohort the definition's own rows (the escalation consumer rows)
        # stamp; the hardcoded ("wf", "default") otherwise (the non-adopter
        # default, byte-identical).
        actor=graph.declared_actor or "wf",
        queue=graph.declared_queue or "default",
        body=None,  # the runner's loop driver is the engine-side body
        kind="loop",
        gates=gates,
        loop_spec=spec,
        loop_body=body,
        loop_until=until,
        result_type=_loop_result_type(body),
    )
    graph.add(node)
    return cast("Promise[Any]", Promise(name, object, graph))
