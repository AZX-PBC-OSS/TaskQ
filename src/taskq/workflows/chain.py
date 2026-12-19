"""TYPED-OUTCOME CHAIN SURFACE — the router: conditional edges
over a step's own typed outcomes, total or refused.


    CHAIN = Chain(
        name="application-enrichment",
        start="screen",
        steps={
            "screen": Step(body=screen_app, outcomes=ScreenOutcome,
                           route=Route({ScreenOutcome.CLEAN: "enrich",
                                        ScreenOutcome.FLAGGED: "manual_review"})),
            "enrich": Step(body=enrich_app, outcomes=EnrichOutcome,
                           route=Route({EnrichOutcome.OK: "score",
                                        EnrichOutcome.SPARSE: DONE})),
        },
    )

A chain step's body is an ordinary typed-outcome coroutine (its return IS
the route's decision); the conditional edge is a dict keyed by the body's
own outcome enum; the terminal is ``DONE``; the totality fence is
invisible until violated.

TOTALITY IS the FENCE, at TWO doors (the asymmetry doctrine — refuse
loudly, never silently drop):

1. DECLARATION TIME: :class:`Chain` refuses a route that is not total
   over its step's outcome enum — the outcome a route drops would
   silently strand a record's chain (a coding error, rejected before
   any row exists; the same shape as ``validate_fork``'s refusals).
2. RUN TIME: :class:`RouterNotTotal` — an outcome with no arm (a body
   that returned a foreign value) fails the step LOUDLY with
   ``error_class='RouterNotTotal'``: the record names the defect; the
   record's chain visibly dies, never vanishes.

A chain step's finalize forks AT MOST
one child (the route's next step — no fan-in, no join); the record's
identity (``map_index``) and trace ride forward on the child, and the
chain instantiates per record through the certified fork-at-finalize
machinery. The run completes from the rows (the shipped root-finalize
derivation) — never a join.

:class:`ChainBarrierSummary` is the ALL-EMITTED barrier's report: the
barrier node (``api/_graph.chain_barrier``) waits until the streaming
source has finished emitting and every emitted record's chain branch has
reached a terminal state, then hands this summary downstream.
"""

from __future__ import annotations

import enum
import types
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, get_args

from pydantic import BaseModel

from taskq.workflows._policy import (
    ExecutionPolicy,
    ResolvedExecutionPolicy,
    WorkflowPolicyError,
    declared_retry_kind,
    handle_policy,
    resolve_execution_policy,
)
from taskq.workflows._types import ChildSpec, EmitChild, FiniteRetryKind, ForkSpec

if TYPE_CHECKING:
    from taskq.workflows.api._app import WorkflowActor
    from taskq.workflows.api._ctx import StepContext

__all__ = [
    "DONE",
    "Chain",
    "ChainBarrierSummary",
    "Route",
    "RouterNotTotal",
    "Step",
    "chain_fork",
    "chain_start",
    "outcome_tag",
    "type_tag",
]

#: The chain's terminal route: a body outcome that ends the record's
#: chain (the step's finalize carries no fork — the chain ends here).
DONE = "__done__"


class ChainBarrierSummary(BaseModel):
    """One chain barrier's drained account: the source's key, the final
    cursor checkpoint, and the per-record verdicts of every record the
    source emitted.

    The counts partition ``emitted_records`` exactly
    (``emitted == succeeded + failed + cancelled``); a caller that receives
    a summary may rely on that conservation, which the barrier's own body
    cross-checks against the records' rows before it returns. The barrier is
    fail-closed: every emitted record is counted in exactly one bucket, and a
    live record makes the barrier wait rather than reporting a verdict.
    """

    source_key: str
    emitted_records: int
    succeeded_records: int
    failed_records: int
    cancelled_records: int
    cursor: dict[str, object]


def type_tag(cls: type) -> str:
    """The TYPE-TAGGED route's dispatch key for one payload class: the
    canonical ``module.qualname`` — the tag the router matches a body's
    returned ELEMENT against (``type(element)``), and the tag the
    declaration's totality check compares the route's keys to. PUBLIC
    since the graph-level typed route landed: the graph-level typed route (``api/_graph.route``) shares
    the tag — the dispatch key is one vocabulary at both levels (the
    chain's steps and the graph's arms route the same union the same
    way)."""
    return f"{cls.__module__}.{cls.__qualname__}"


def outcome_tag(outcome: object) -> str:
    """The chain route's dispatch tag for one body outcome.

    An enum member dispatches on its literal value, a bare string is its own
    tag, and a union element dispatches on its runtime type's tag.
    """
    if isinstance(outcome, enum.Enum):
        return str(outcome.value)
    if isinstance(outcome, str):
        return outcome
    return type_tag(type(outcome))


class RouterNotTotal(Exception):
    """An outcome arrived at a route with no arm for it. the LOUD REFUSAL:
    the runner converts this to a terminal-FAILED finalize carrying
    ``error_class='RouterNotTotal'`` — the record names the defect; the
    record's chain visibly dies instead of silently dropping. (With a
    total route declared over the body's outcome enum this is
    unreachable unless the body lied about its type — exactly the defect
    the door exists to name.)

    The GRAPH route (``route(source, arms)``) raises the same class for
    both of its runtime shape lies: a source return that is not the
    declared ``list[...]`` at all (``None`` from a forgotten ``return``,
    a bare model instead of ``[model]``), and an element whose type has
    no arm. Either is a deterministic authoring failure — the source
    terminal-fails on the first attempt with the retry ladder unburned,
    and nothing routes."""


class _EngineRouterNotTotal(RouterNotTotal):
    """The ENGINE's own route refusal (engine-private).

    The public :class:`RouterNotTotal` is the class a caller catches and the
    docs teach. The engine's own runtime doors — the chain's
    :meth:`Route.next_step` and the graph route's fork — raise THIS subclass,
    so only the engine's throws enter the deterministic authoring-failure
    classification. A body that raises or chains the public class keeps its
    own retry budget and its own recorded ``error_class``; the durable row
    still names the class ``RouterNotTotal`` (the terminal's record helper
    maps this subclass back to the public name)."""


class Route:
    """The conditional edge map for one chain step: outcome → next step
    (a step key of the chain, or :data:`DONE`).

    TWO dispatch vocabularies (the type-tagged route — the routing
    proof's fix — beside the original enum face):

    * the ENUM FACE: the keys are the members of the step body's outcome
      enum — the LITERAL TAG (the member's ``.value`` string) is the
      dispatch key; the record rides the row's payload VERBATIM.
    * the TYPE-TAGGED FACE: the keys are the member TYPES of the step
      body's payload UNION (``Step.outcomes=Summary | Unreadable``) —
      the body returns the union ELEMENT itself and the router
      dispatches on the element's runtime TYPE; on a type-tagged arm the
      ELEMENT IS the RECORD (the arm's body declares its arm's type —
      the narrowed arms in the editor — and the typed boundary
      re-validates the round-trip, so a mis-routed element dies LOUDLY
      in the coercion).

    Both faces are declared total — validated by :class:`Chain` at
    declaration (over the enum's members, or the union's member types);
    the runtime door (:meth:`next_step`) raises the loud refusal for an
    outcome with no arm, never a silent ``None``."""

    __slots__ = ("_routes",)

    def __init__(self, routes: dict[enum.Enum | type, str | None]) -> None:
        # The keys normalize: an enum member through its enum value (the
        # literal tag); a payload class through its type-tag. A non-enum,
        # non-type key — a raw string — is the declaration-time refusal's
        # other face: bind() names it 'unknown' below.
        normalized: dict[str, str | None] = {}
        for k, v in routes.items():
            tag = type_tag(k) if isinstance(k, type) else str(getattr(k, "value", k))
            normalized[tag] = v
        self._routes = normalized

    def bind(
        self, outcomes: type[enum.Enum] | types.UnionType | type[object], step_key: str
    ) -> None:
        """The declaration-time totality check (the Chain's door): the
        route's keys must be EXACTLY the outcome vocabulary's members —
        the enum's members on the enum face, the union's member TYPES on
        the type-tagged face. A route that drops an outcome would
        silently strand the record's chain."""
        if isinstance(outcomes, types.UnionType):
            arms = get_args(outcomes)
            members = {type_tag(m) for m in arms}
            vocab = " | ".join(m.__name__ for m in arms)
        elif issubclass(outcomes, enum.Enum):  # pyright: ignore[reportArgumentType]  # Why: the union arm above narrowed the UnionType away; what remains is a class object, enum or not.
            members = {str(m.value) for m in outcomes}
            vocab = outcomes.__name__
        else:
            members = {type_tag(outcomes)}
            vocab = outcomes.__name__
        declared = set(self._routes)
        if declared != members:
            raise ValueError(
                f"chain step {step_key!r}: route is not total over "
                f"{vocab} — missing "
                f"{sorted(members - declared)}, unknown {sorted(declared - members)}. "
                "A non-total route is refused at declaration: the outcome it "
                "drops would silently strand a record's chain."
            )

    def targets(self) -> set[str | None]:
        """The route's arms' VALUES (the Chain's declaration check reads
        them — never the private map)."""
        return set(self._routes.values())

    def arm_tags(self) -> tuple[str, ...]:
        """The route's declared outcome tags, in declaration order."""
        return tuple(self._routes)

    def next_step(self, outcome: str) -> str | None:
        """The runtime door — the route's arm for *outcome*, or ``None``
        for DONE. Raises the LOUD refusal (never a silent drop) when the
        outcome has no arm."""
        try:
            return self._routes[outcome]
        except KeyError:
            # The remedy precedes the unbounded outcome: terminal messages
            # truncate at 500 chars, and a long foreign outcome (a text tag, a
            # payload blob) must not erase "has no route".
            raise _EngineRouterNotTotal(
                "an outcome has no route — the chain's route is total over the "
                "step's outcome vocabulary (the enum's members, or the payload "
                "union's member types); the arrived value was "
                f"{outcome!r}; this is a defect, not a dead end"
            ) from None


@dataclass(frozen=True, slots=True)
class Step[RecordT, OutcomeT]:
    """One chain step: the body, the body's typed outcome vocabulary, the
    route over it. The body signature: ``body(ctx, item) -> Outcome`` —
    the item is the record riding the row (the chain's steps share the
    record's identity through it); the route is ``None`` for a step the
    author declared terminal.

    The outcome vocabulary (``outcomes``) is EITHER the body's outcome
    ENUM (the literal-tag face: the body returns the enum member, the
    record rides verbatim) or the body's payload UNION — the member
    TYPES key the type-tagged route (the body returns the union ELEMENT
    itself; on a type-tagged arm the element IS the record)."""

    body: Callable[[StepContext, RecordT], Awaitable[OutcomeT]] | WorkflowActor
    outcomes: type[enum.Enum] | types.UnionType | type[object]
    route: Route | None = None  # None = the chain's terminal step
    policy: ExecutionPolicy | None = None


@dataclass(frozen=True, slots=True)
class Chain:
    """The chain declared once, instantiated per record (each emit inserts
    the start step's row; each step's finalize forks the route's next
    step). ``start`` names the entry step key."""

    name: str
    start: str
    # A chain is heterogeneous by design. Individual Step values retain their
    # record/outcome types; only this routing container erases those parameters.
    steps: dict[str, Step[Any, Any]]
    #: The chain steps' placement (every row of the chain — the fork's
    #: children and the emit's starts alike — lands here).
    actor: str = "wf"
    queue: str = "default"
    default_policy: ExecutionPolicy | None = None

    def __post_init__(self) -> None:
        if self.default_policy is not None:
            default_actor = self.default_policy.actor
            default_queue = self.default_policy.queue
            from taskq.workflows._policy import CLEAR_POLICY

            if (
                self.actor != "wf"
                and default_actor is not CLEAR_POLICY
                and default_actor is not None
                and default_actor != self.actor
            ):
                raise WorkflowPolicyError(
                    f"chain {self.name!r} actor={self.actor!r} contradicts "
                    f"default_policy.actor={default_actor!r}"
                )
            if (
                self.queue != "default"
                and default_queue is not CLEAR_POLICY
                and default_queue is not None
                and default_queue != self.queue
            ):
                raise WorkflowPolicyError(
                    f"chain {self.name!r} queue={self.queue!r} contradicts "
                    f"default_policy.queue={default_queue!r}"
                )
        for key in self.steps:
            if key == "__flow__":
                raise ValueError(
                    f"chain {self.name!r} uses the engine's reserved run-root "
                    "marker '__flow__' as a step key: a node sharing it is never "
                    "claimed and is invisible to the nodeless-root reap, so the "
                    "record wedges and then fails under a false cause; rename "
                    "the step"
                )
        if self.start not in self.steps:
            raise ValueError(f"chain {self.name!r}: start {self.start!r} is not a step")
        for key, step in self.steps.items():
            handle_policy(step.body)
            if step.route is not None:
                step.route.bind(step.outcomes, key)
                for nxt in step.route.targets():
                    if nxt is not None and nxt != DONE and nxt not in self.steps:
                        raise ValueError(
                            f"chain {self.name!r}: step {key!r} routes to "
                            f"{nxt!r}, which is not a step"
                        )

    def resolved_policy(
        self,
        step_key: str,
        *,
        payload_values: Sequence[object] = (),
        run_priority: int | None = None,
        resolve_names: bool = True,
    ) -> ResolvedExecutionPolicy:
        """The sole target resolver used by starts, forks, boot and the ladder."""
        try:
            step = self.steps[step_key]
        except KeyError:
            raise KeyError(f"chain {self.name!r} has no step {step_key!r}") from None
        return resolve_execution_policy(
            step_policy=step.policy,
            default_policy=self.default_policy,
            body=step.body,
            compatibility_actor=self.actor,
            compatibility_queue=self.queue,
            payload_values=payload_values,
            run_priority=run_priority,
            resolve_names=resolve_names,
        )

    def next_child(
        self,
        step_key: str,
        outcome: object,
        *,
        payload: dict[str, object] | None,
        map_index: int | None,
        run_priority: int | None = None,
    ) -> ChildSpec | None:
        """The router's decision for one step's outcome — the fork's child
        spec (or ``None`` = the chain ends here). Raises
        :class:`RouterNotTotal` loudly when the outcome has no arm.

        A non-enum, non-str outcome is a union
        ELEMENT — its runtime type is the dispatch key, and on its arm
        the ELEMENT IS the RECORD (the child's ``wf_item`` is the
        element, jsonb-encoded; the arm's body declares its arm's type
        and the typed boundary re-validates).

        the PER-RECORD IDENTITY RIDES map_index (the refuted-claim
        discipline): the certified fork's idempotency key and the
        step-ledger's arbiter both discriminate siblings by it — the
        record's index rides every row of its chain, and the child
        carries it forward. Without it, two records' children of one step
        collide onto one row (the measured 198 UniqueViolations).

        the TRACE IS the FORK'S own DOOR (the accept-and-ignore hunt's
        fix): ``next_child`` once accepted ``trace_id=`` and consumed
        nothing — the trace actually propagates through
        :func:`chain_fork`'s ``trace_id=`` (the caller passes both legs
        the same row value). The decorative kwarg is GONE; the fork's
        door is the trace's only home."""
        step = self.steps[step_key]
        if step.route is None:
            return None
        outcome_str = outcome_tag(outcome)
        nxt = step.route.next_step(outcome_str)
        if nxt is DONE or nxt is None:
            return None
        if not isinstance(outcome, (enum.Enum, str)):
            # the body's returned union element rides the fork as the child's
            # wf_item — the arm's body declares its arm's type and the typed
            # boundary re-validates the round-trip (a mis-routed element dies
            # loudly in the coercion). The enum face's verbatim-payload law is
            # untouched.
            element: object = (
                outcome.model_dump(mode="json") if isinstance(outcome, BaseModel) else outcome
            )
            payload = {"wf_item": element}
        record_value: object = (
            outcome if not isinstance(outcome, (enum.Enum, str)) else (payload or {}).get("wf_item")
        )
        target = self.resolved_policy(
            nxt,
            payload_values=(record_value,),
            run_priority=run_priority,
        )
        return ChildSpec(
            step_key=nxt,
            actor=target.actor,
            queue=target.queue,
            payload=payload,
            map_index=map_index,
            rate_limits=target.rate_limits,
            reservations=target.reservations,
            priority=target.priority,
            start_to_close=target.start_to_close,
            retry=target.retry,
        )


def chain_start(
    chain: Chain,
    item: object,
    *,
    map_index: int,
    trace_id: str,
    run_priority: int | None = None,
) -> EmitChild:
    """One record's chain START (the emit's child spec): the chain's entry
    step, the record riding the row's payload under the item key (every
    chain step's body receives it — the fork carries the payload
    verbatim), the record's identity stamped at emit (the refuted-claim
    discipline — map_index + trace_id are REQUIRED here)."""
    target = chain.resolved_policy(
        chain.start,
        payload_values=(item,),
        run_priority=run_priority,
    )
    return EmitChild(
        step_key=chain.start,
        actor=target.actor,
        queue=target.queue,
        payload={"wf_item": item},
        trace_id=trace_id,
        map_index=map_index,
        rate_limits=target.rate_limits,
        reservations=target.reservations,
        priority=target.priority,
        start_to_close=target.start_to_close,
        retry=target.retry,
    )


def chain_fork(
    child: ChildSpec | None,
    *,
    trace_id: str | None,
    max_attempts: int = 3,
    retry_kind: FiniteRetryKind = "transient",
) -> ForkSpec | None:
    """The fork a chain step's finalize carries: AT MOST one child (no
    fan-in, no join — the route rides the certified fork-at-finalize
    machinery), the record's trace riding to it. ``None`` = the chain
    ends here (the finalize carries no fork).

    The kind is validated before the ``child is None`` early return: the
    chain's terminal fork still declares a kind, and a declaration door that
    accepts an unrepresentable one only when it writes nothing teaches the
    caller the wrong contract."""
    kind = declared_retry_kind(retry_kind, what="chain_fork retry_kind")
    if child is None:
        return None
    return ForkSpec(
        children=(child,),
        join=None,
        trace_id=trace_id,
        max_attempts=child.resolved_max_attempts or max_attempts,
        retry_kind=child.resolved_retry_kind or kind,
    )
