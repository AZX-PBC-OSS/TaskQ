"""Fork-spec builders shared by the runner and the fork engine.

A map or route source's ``ForkSpec`` is the same shape whether the source is
finishing a normal attempt or materializing an overridden run's new items.
Keeping the builder here gives both execution paths one definition of the
children, join, consumer bindings, placement inheritance, and fan-in bounds.
"""

from __future__ import annotations

from datetime import timedelta
from typing import TYPE_CHECKING, Any, cast

from taskq._json import loads as _json_loads
from taskq.retry import RetryPolicy
from taskq.workflows._policy import RetrySpec, declared_retry_kind
from taskq.workflows._types import (
    MAP_INDEX_CEILING,
    ChildSpec,
    ConsumerBinding,
    ForkSpec,
    JoinSpec,
)
from taskq.workflows.api._graph import (
    keyed_rate_limit_names,
    rate_limit_names,
    reservation_names,
    route_child_key,
)
from taskq.workflows.api._runner_codec import encode_data_arg
from taskq.workflows.api._sql_runner import ITEM_KEY
from taskq.workflows.chain import (
    _EngineRouterNotTotal,  # pyright: ignore[reportPrivateUsage]  # Why: the engine's own route refusal subclass is the class its finalize boundaries must catch.
    type_tag,
)
from taskq.workflows.definitions import validate_fork

if TYPE_CHECKING:
    from taskq.workflows.api._app import CompiledWorkflow

__all__ = [
    "build_map_fork",
    "build_route_fork",
    "node_retry_spec",
    "resolve_priority",
]


def node_retry_spec(node: Any) -> RetrySpec | None:
    """Lower an ordinary static node's compatibility retry row for consumers."""
    resolved = getattr(node, "execution_policy", None)
    if resolved is not None and resolved.retry is not None:
        return resolved.retry
    kind = declared_retry_kind(node.retry_kind or "transient")
    if node.max_attempts == 3 and kind == "transient":
        return None
    return RetrySpec(policy=RetryPolicy(max_attempts=node.max_attempts, kind=kind))


def resolve_priority(*levels: int | None) -> int:
    """The first non-``None`` priority level, or the column default (0)."""
    for value in levels:
        if value is not None:
            return value
    return 0


def first_declared(*levels: timedelta | None) -> timedelta | None:
    """The first non-``None`` deadline level, or ``None``."""
    for value in levels:
        if value is not None:
            return value
    return None


def source_row_reservations(row: dict[str, Any]) -> tuple[str, ...]:
    """The source row's already-resolved reservation names.

    The static insert resolved the run's cohort from the run input and the
    declared args (keyed refs included), so a fan-out's children ride those
    names verbatim rather than re-deriving per item.
    """
    raw: object = row.get("metadata")
    meta: object = _json_loads(raw) if isinstance(raw, str) else raw
    if not isinstance(meta, dict):
        return ()
    names: object = meta.get("reservations")  # pyright: ignore[reportUnknownMemberType,reportUnknownVariableType,reportAny]  # Why: the Any-contract walk; the jsonb round-trip's dict is Unknown by construction and the isinstance guards below assert the shape.
    if not isinstance(names, list):
        return ()
    return tuple(str(n) for n in names if isinstance(n, str))  # pyright: ignore[reportUnknownVariableType]  # Why: the same walk; the list's members are Unknown and the isinstance is the boundary.


def _consumer_bindings(compiled: CompiledWorkflow, join_key: str) -> tuple[ConsumerBinding, ...]:
    return tuple(
        ConsumerBinding(
            step_key=downstream,
            actor=compiled.nodes[downstream].actor,
            queue=compiled.nodes[downstream].queue,
            payload={},
            failure_policy=compiled.nodes[downstream].on_failure,
            start_to_close=compiled.nodes[downstream].start_to_close,
            rate_limits=rate_limit_names(
                compiled.nodes[downstream].rate_limits,
                what=f"consumer {downstream!r}'s rate_limits",
            ),
            reservations=reservation_names(
                compiled.nodes[downstream].reservations,
                what=f"consumer {downstream!r}'s reservations",
            ),
            priority=compiled.nodes[downstream].priority,
            retry=node_retry_spec(compiled.nodes[downstream]),
        )
        for downstream in sorted(compiled.nodes)
        if join_key in compiled.nodes[downstream].parents
        # A map on this join writes its own nested join's consumer edge.
        and not compiled.nodes[downstream].is_fork_spawned_join
    )


def build_map_fork(
    compiled: CompiledWorkflow,
    row: dict[str, Any],
    node: Any,
    result: dict[str, object] | None,
    *,
    run_priority: int | None = None,
    map_index_ceiling: int | None = None,
) -> ForkSpec:
    """Build the map source's fork: one child per list item plus its join.

    A body return that is not a list forks zero children (the map over
    nothing; the join fires empty, the collect states it). The children and
    join share the source's cohort; a map body wired as a ``WorkflowActor``
    handle contributes its own priority/deadline to the children only.
    """
    from taskq.workflows._emit import MapIndexExhaustedError
    from taskq.workflows.api._app import WorkflowActor

    ceiling = MAP_INDEX_CEILING if map_index_ceiling is None else map_index_ceiling
    raw_items = result.get("value") if result is not None else None
    items: list[object] = (
        list(raw_items) if isinstance(raw_items, list) else []  # pyright: ignore[reportUnknownArgumentType]  # Why: the Any-contract walk; the envelope's value is the body's own return, jsonb-round-tripped.
    )
    if len(items) > ceiling + 1:
        raise MapIndexExhaustedError(
            f"the map source {row['step_key']!r} returned "
            f"{len(items)} items; record #{ceiling + 1} is "
            f"past the map_index identity ceiling "
            f"({ceiling}); the fork refuses BEFORE the "
            "finalize tx (split the source's page)"
        )
    join_key = f"{row['step_key']}.join"
    map_body_priority = node.map_item.priority if isinstance(node.map_item, WorkflowActor) else None
    child_priority = resolve_priority(run_priority, map_body_priority, node.priority)
    source_priority = resolve_priority(run_priority, node.priority)
    map_body_start_to_close = (
        node.map_item.start_to_close if isinstance(node.map_item, WorkflowActor) else None
    )
    child_start_to_close = first_declared(map_body_start_to_close, node.start_to_close)
    source_start_to_close = node.start_to_close
    source_reservations = source_row_reservations(row)
    static_rate_limits = rate_limit_names(node.map_rate_limits, what="map_source's rate_limits")
    bindings = _consumer_bindings(compiled, join_key)
    return ForkSpec(
        children=tuple(
            ChildSpec(
                step_key=f"{row['step_key']}.item",
                actor=node.actor,
                queue=node.map_queue,
                payload={ITEM_KEY: encode_data_arg(item)},
                map_index=i,
                rate_limits=(
                    static_rate_limits
                    + keyed_rate_limit_names(
                        node.map_rate_limits,
                        (item,),
                        what=f"map {row['step_key']!r}'s child {i}",
                    )
                ),
                reservations=source_reservations,
                priority=child_priority,
                start_to_close=child_start_to_close,
            )
            for i, item in enumerate(items)
        ),
        join=JoinSpec(
            step_key=join_key,
            actor=node.actor,
            queue=node.map_queue,
            consumers=bindings,
            reservations=source_reservations,
            failure_policy=node.map_on_failure,  # type: ignore[arg-type]  # Why: the policy vocabulary is the compile's own, validated by the engine's validators.
            child_driven=node.map_child_driven,
        ),
        max_attempts=node.map_max_attempts,
        priority=source_priority,
        start_to_close=source_start_to_close,
    )


def build_route_fork(
    compiled: CompiledWorkflow,
    row: dict[str, Any],
    node: Any,
    outcome_value: object,
    *,
    run_priority: int | None = None,
) -> ForkSpec:
    """Build the typed route's fork: one arm-typed child per element plus its join.

    An empty list is the empty-join precedent: the join is born
    ``deps_pending=0`` and fires immediately. A non-list or an element whose
    runtime type tag has no declared arm raises :class:`RouterNotTotal`.
    """
    from taskq.workflows.api._app import WorkflowActor

    if not isinstance(outcome_value, list):
        raise _EngineRouterNotTotal(
            f"route source returned {type(outcome_value).__name__!r}; the route "
            "is a MAP face and requires the declared ``list[...]`` shape "
            "(``[]`` for an empty corpus). "
            f"Step {row['step_key']!r} lied about its return; NOTHING routes: "
            "the run fails loudly (the skip-silent shape is dead)."
        )
    items: list[object] = cast(
        "list[object]", outcome_value
    )  # Why: the isinstance narrowed the object-typed body return to list[Unknown]; the cast is the declared laundering (the element walk below re-narrows per element; the codec's own seam shape).
    source_priority = resolve_priority(run_priority, node.priority)
    source_reservations = source_row_reservations(row)
    source_rate_limits = rate_limit_names(
        tuple(node.rate_limits), what="the source node's rate_limits"
    )
    arms_typed = cast(
        "dict[str, Any]", node.map_arms or {}
    )  # Why: the compiled NodeDecl is Any-typed here; the cast names the arms' dict shape the walk reads.
    arm_handle_priorities: dict[str, int | None] = {
        arm_tag: arm.body.priority if isinstance(arm.body, WorkflowActor) else None
        for arm_tag, arm in arms_typed.items()
    }
    arm_handle_deadlines: dict[str, timedelta | None] = {
        arm_tag: arm.body.start_to_close if isinstance(arm.body, WorkflowActor) else None
        for arm_tag, arm in arms_typed.items()
    }
    arm_rate_limits = {
        arm_tag: rate_limit_names(arm.rate_limits, what="route arm's rate_limits")
        for arm_tag, arm in arms_typed.items()
    }
    arm_reservations = {
        arm_tag: reservation_names(tuple(arm.reservations), what="route arm's reservations")
        for arm_tag, arm in arms_typed.items()
    }
    join_key = f"{row['step_key']}.join"
    bindings = _consumer_bindings(compiled, join_key)
    children: list[ChildSpec] = []
    for i, element in enumerate(items):
        tag = type_tag(type(element))
        arm = node.map_arms.get(tag) if node.map_arms is not None else None
        if arm is None:
            raise _EngineRouterNotTotal(
                f"element #{i} is {tag!r}; no route arm "
                "for it (the route is total over the source's declared "
                "union members): this is a defect, not a dead end; the body "
                "lied about its union, or the union drifted from the "
                "route. NOTHING routes: the run fails loudly (the "
                f"skip-silent shape is dead). Step {row['step_key']!r}."
            )
        children.append(
            ChildSpec(
                step_key=route_child_key(str(row["step_key"]), tag),
                actor=arm.actor or node.actor,
                queue=arm.queue or node.map_queue,
                payload={ITEM_KEY: encode_data_arg(element)},
                map_index=i,
                rate_limits=(
                    (
                        arm_rate_limits[tag]
                        + keyed_rate_limit_names(
                            arm.rate_limits, (element,), what=f"route arm {tag!r}'s child {i}"
                        )
                    )
                    or (
                        ()
                        if (arm.actor is not None and arm.actor != node.actor)
                        else source_rate_limits
                        + keyed_rate_limit_names(
                            tuple(node.rate_limits),
                            (element,),
                            what=f"route arm {tag!r}'s child {i}",
                        )
                    )
                ),
                reservations=(
                    arm_reservations[tag]
                    or (
                        ()
                        if (arm.actor is not None and arm.actor != node.actor)
                        else source_reservations
                    )
                ),
                priority=resolve_priority(
                    run_priority,
                    arm.priority,
                    arm_handle_priorities.get(tag),
                    node.priority,
                ),
                start_to_close=first_declared(
                    arm.start_to_close,
                    arm_handle_deadlines.get(tag),
                    node.start_to_close,
                ),
            )
        )
    spec = ForkSpec(
        children=tuple(children),
        join=JoinSpec(
            step_key=join_key,
            actor=node.actor,
            queue=node.map_queue,
            consumers=bindings,
            reservations=source_reservations,
            failure_policy=node.map_on_failure,  # type: ignore[arg-type]  # Why: the policy vocabulary is the compile's own, validated by the engine's validators (the map fork's own declaration, the same seam).
            child_driven=node.map_child_driven,
        ),
        max_attempts=node.map_max_attempts,
        priority=source_priority,
        start_to_close=node.start_to_close,
    )
    validate_fork(spec)
    return spec
