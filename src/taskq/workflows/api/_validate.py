"""``wf.validate()`` — the checker-independent validator.

Checker-INDEPENDENT: pyright/ty are not present at runtime — the validator
re-proves the wiring's totality from the compiled graph itself, in pytest,
CI, and at worker boot. ~6 rules, each classified ERROR (the graph cannot
be right if this fires) or WARNING (probably wrong, never a refusal —
following the zero-false-positive principle so valid graphs are never
over-rejected).


* E1 acyclicity — checked unconditionally here (type checkers do not reject
  self-referential wirings at runtime).
* E2 produced-never-consumed — a promise nobody consumes, nobody sunk, and
  nobody named terminal is the unconsumed residual (the Never-residual
  red): work that will never be acknowledged.
* E3 edge-less join / empty fork — a gather over zero upstreams (refused
  at the verb) or a join node whose parents never materialize.
* E4 unannotated step — ``@wf.actor`` REQUIRES a return annotation: it IS
  the wiring (the fan-in's decoded args and the promise's data type come
  from it).
* E5 incompatible consumer — the producer's declared data type and the
  consumer's declared param type are both pydantic models and unrelated:
  the wiring promises data the consumer cannot accept. An UNANNOTATED or
  duck-typed consumer param (``Any`` / a plain dict) consumes a model
  producer unseen — the totality claim's duck-shaped hole (the paired-guard defect),
  rejected by the same rule.
* E6 fan-in bound — a join over more parents than
  ``MAX_FAN_IN_PER_JOIN`` is refused (the fan-in bound; the error names the
  child-driven escape).
* E7 cross-graph promise — a promise wired from ANOTHER app's recorder
  (the smuggle defect): under a colliding key it builds a silently
  WRONG edge to this app's own same-named node; the verbs record the
  smuggle, this rule rejects it.
* E9 ctx-annotation — the body's ``ctx`` annotation must BE
  StepContext (or a subclass), or the declared-unchecked Any/object: the
  fabricated stand-in is the build refusal (the annotation is
  verification, not documentation).
* E10 arity — the body's params (beyond ctx) must match the
  wired sources' count: the mismatch is a build refusal, never a
  mid-flow ladder discovery. one param beyond the wiring is the DEPS
  shape — E12's contract, not an arity mismatch.
* E12 deps-contract — the DI capability's rule: a body declaring the
  deps shape (one param beyond ctx + the wired sources) receives the
  app's bound deps instance; the app binding NONE (or an instance that
  does not SATISFY the body's declared deps type) is the build refusal,
  the message naming the fix.
* E13 gate-door — a node's ``gates=`` must carry ``GateDecl``
  declarations: any other object wired into the declaration seat refuses
  by name, never a raw AttributeError.
* E14 gate-wiring — the gate seat and
  the bodies' waits are walked against each other, both provable
  directions: a DECLARED gate whose body carries no ``wait_signal``
  reference at all (the hold seat with no waiter), and a body's
  ``wait_signal`` with no declared gate (the hold the compile's
  surfaces cannot see). The conditional-interior wait is not statically
  provable — that face is the documented W-rule (the loop-kind
  mis-index, W5).
* E15 route-totality (the TOTALITY FENCE AT the GRAPH LEVEL) — a
  typed route (``route(promise, arms)`` / ``map_source``'s dict form)
  is walked against its source's declared union, both provable
  directions: the arms' keys must cover the union's members EXACTLY
  (the missing member would route NOTHING — the silent drop the route
  exists to refuse; the unknown member would never fire), and every
  arm body satisfies the typed-param contract (a duck-typed arm —
  ``dict``/unannotated/``Any`` — consumes the element UNVALIDATED; an
  unrelated model is the wiring promising data the arm cannot accept).
  The wiring verbs refuse the same breaches at the wiring site; this
  rule re-proves the fence from the compiled graph itself (public,
  mutable data — E3's precedent). The runtime door for the body that
  LIED about its union is :class:`taskq.workflows.RouterNotTotal`.
* E8 carrier-type — the loop's declared ``carry_type=`` model vs the body's
  ``Refine[...]`` feedback model (the carrier-type rule, enforced): unrelated
  carriers refuse at compile; undeclarable shapes are never rejected
  on a guess.
* E17 cache-route-source (the cache hardening round) — ``cache=``
  on a typed-route source is the run that wedges FOREVER at the first
  cache hit (the hit path cannot rebuild the route fork — the arm
  dispatch reads the element's runtime type, the cached envelope cannot
  carry it). Refused at the wiring attachment; re-proved here.
* E18 cache-ctx-input (the ctx-input fix) — ``cache=True`` on a body
  reading ``ctx.input`` is the cross-tenant leak (the flow input never
  enters the address). Refused at the wiring verb on the static
  source-scan; re-proved here.
* E19 cache-exit-body (the exit-store fix) — ``cache=True`` on an
  Exit-returning body silently no-ops (the exit finalize is not the
  success-only store's seam). Refused at the wiring verb; re-proved
  here.
* E20 cache-unverifiable-source — ``cache=True`` on a body whose own source
  is not verifiable would silently never cache. Refused at the wiring verb
  on the same ``own_source`` read the stamper shares; re-proved here.
* E22 skip-fan-out-source — ``skip=`` on a fan-out source (a node
  carrying ``map_item`` or ``map_arms``) is the run that wedges forever
  the first time the predicate returns true: the skip path never spawns
  the fork, so the derived ``<source>.join`` never exists. Refused at
  the map/route attachment; re-proved here.
* E23 run-reservation-overlap — a workflow's ``run_reservations`` bucket
  that overlaps one its own nodes, route arms, chain steps or terminal
  effects acquire is the run waiting on a bucket it holds itself: a
  self-deadlock no retry or sweep can break. Checked by exact bucket
  name and by keyed base namespace (``tenant`` covers ``tenant:foo``, in
  either direction), plus finite-cohort buckets.
* E24 chain-barrier-source — ``kind == 'chain_barrier'`` exactly when
  ``barrier_source`` names a ``chain_source``: a step carrying a source
  would consume it without arming a wait, and a barrier without one arms a
  wait no settle seat can resolve.
* E25 run-terminal-effect — a workflow's ``on_terminal`` effect resolves its
  own placement from the declaration alone (the run's stamped binding carries
  no payload), so a payload-keyed rate limit or reservation could never name
  its bucket and the effect job would be admitted under nothing.
* W1 the-eternal-wait — a node whose gate declares no timeout: a workflow
  that waits forever on a human is a support ticket (the explicitness
  warning, the hold's ``timeout=None`` rule).
* W2 unknown-queue — a node projected onto a queue this app cannot see
  (no workflow actor declares it and ``TASKQ_QUEUES`` does not name it):
  probably a typo — the job dispatches onto a queue no worker listens on
  (the build-side face of the invisible-queue defect; the worker-boot fail-fast remains the
  runtime door). The warning class: the queue may be declared on ANOTHER
  app the same fleet serves (probably wrong, never a refusal).
* W4 gate-timeout-split — the double-sourced timeout cross-checked
  where it is cross-checkable: a ``GateDecl.timeout_s`` and the body's
  statically-readable literal wait ``timeout_s=`` that DISAGREE are the
  drift, named (both values in the message; the precedence — the wait
  site arms the runtime, the declaration feeds the compile surfaces —
  is the declaration's own docstring).
* W5 loop-wait-shape — the LOOP'S SHAPE LAW, NAMED (never prose): a
  LOOP body whose ``wait_signal`` sits in a CONDITIONAL interior
  mis-indexes the answer cursor (the iteration counter IS the cursor —
  an iteration that does not wait drifts the sequence; the
  the same question). The unconditional wait is the shape kept.
"""

from __future__ import annotations

import ast
import inspect
import weakref
from collections.abc import Callable, Sequence
from dataclasses import dataclass, fields, is_dataclass
from itertools import count
from typing import TYPE_CHECKING, Any, Union, cast, get_args, get_origin

from pydantic import BaseModel

from taskq.ratelimit.refs import KeyedReservationRef
from taskq.ratelimit.reservation import ConcurrencyReservation
from taskq.workflows._policy import (
    FiniteReservationCohort,
    iter_reservation_declaration_sites,
)
from taskq.workflows._types import duration_seconds
from taskq.workflows.api._graph import (
    GateDecl,
    declared_exit_return,
    route_child_key,
)
from taskq.workflows.api._hints import body_hints, ctx_input_reads, inner_fn, own_source
from taskq.workflows.api._reflect import CallableMemo
from taskq.workflows.definitions import MAX_FAN_IN_PER_JOIN

if TYPE_CHECKING:
    from taskq.workflows.api._app import CompiledWorkflow
    from taskq.workflows.api._deps_factory import DepsFactory

__all__ = ["WorkflowValidationError", "validate_compiled"]


class WorkflowValidationError(Exception):
    """The validation refusal (the tsc-style one-pass report's item — the
    report carries every rule's verdict, not the first failure alone).
    The diagnostics tuple is the report; raising THIS is the ERROR class's
    enforcement."""

    def __init__(self, rule: str, severity: str, message: str) -> None:
        super().__init__(f"[{severity}] {rule}: {message}")
        self.rule = rule
        self.severity = severity
        self.message = message


def validate_compiled(compiled: CompiledWorkflow) -> tuple[WorkflowValidationError, ...]:
    """Run every rule, return the diagnostics (the one-pass report). The
    ERRORs also raise — a graph with an error must not run; the tuple is
    what the API's report format spells (rule → severity → message).

    Memoized on the compiled graph's IDENTITY plus its current shape:
    validation is a pure function of the compile (the seed wrote the shape),
    so re-proving an unchanged graph — on every ``FlowRunner`` construction,
    every child-flow spawn — reads the verdict back instead of walking every
    rule. The compile is only SHALLOWLY frozen (``nodes`` and every
    ``NodeDecl`` stay mutable), so the verdict is reused only while the shape
    still compares equal: a post-validation mutation re-validates, and is
    refused exactly as it was before."""
    shape = _graph_shape(compiled)
    verdict = _remembered_verdict(compiled)
    if verdict is not None and _shape_unchanged(verdict.shape, shape):
        return verdict.diagnostics
    diagnostics = _run_rules(compiled)
    errors = [d for d in diagnostics if d.severity == "error"]
    if errors:
        report = "; ".join(f"{d.rule}: {d.message}" for d in errors)
        raise WorkflowValidationError("validate", "error", f"{len(errors)} error(s) — {report}")
    resolved = tuple(diagnostics)
    _remember_verdict(compiled, _ValidatedGraph(shape=shape, diagnostics=resolved))
    return resolved


@dataclass(frozen=True, slots=True)
class _ValidatedGraph:
    """A compile's frozen shape and the verdict that shape earned."""

    shape: tuple[object, ...]
    diagnostics: tuple[WorkflowValidationError, ...]


@dataclass(frozen=True, slots=True)
class _IdentityValue:
    """An object's stable identity token, never a strong object reference."""

    token: int


_identity_tokens: CallableMemo[int] = CallableMemo()
_identity_token_counter = count()


def _identity_token(value: object) -> int:
    """One token per object identity; non-weakrefable values revalidate."""
    return _identity_tokens.get(value, lambda: next(_identity_token_counter))


#: The verdict memo, keyed by the compile's IDENTITY (a ``CompiledWorkflow``
#: carries unhashable declarations, so no weak KEY map will take it). The id
#: is unique while the graph lives, and the weak reference proves it still
#: names the same object — a collected graph's id can be reused. The
#: finalizer drops the entry with its graph, so a per-request compile leaves
#: no verdict behind.
_verdicts: dict[int, tuple[weakref.ref[CompiledWorkflow], _ValidatedGraph]] = {}


def _remembered_verdict(compiled: CompiledWorkflow) -> _ValidatedGraph | None:
    """The verdict recorded for this exact graph object, if any."""
    entry = _verdicts.get(id(compiled))
    if entry is None or entry[0]() is not compiled:
        return None
    return entry[1]


def _remember_verdict(compiled: CompiledWorkflow, verdict: _ValidatedGraph) -> None:
    """Record *verdict* against *compiled*, released with the graph."""
    key = id(compiled)

    def forget(reference: weakref.ref[CompiledWorkflow]) -> None:
        current = _verdicts.get(key)
        if current is not None and current[0] is reference:
            _verdicts.pop(key, None)

    _verdicts[key] = (weakref.ref(compiled, forget), verdict)


def _graph_shape(compiled: CompiledWorkflow) -> tuple[object, ...]:
    """The facts validation reads, frozen into comparable values: every
    workflow field and every node declaration field, with the containers a
    declaration holds flattened so an in-place edit changes the shape as
    surely as a field reassignment does."""
    nodes = tuple(
        (key, tuple(_freeze(getattr(node, field.name)) for field in fields(node)))
        for key, node in compiled.nodes.items()
    )
    workflow_fields: list[object] = []
    for field in fields(compiled):
        if field.name == "nodes":
            continue
        value: object = getattr(compiled, field.name)
        if field.name == "deps" and value is not None:
            # Validation checks the bound dependency's type, not its value.
            # Retaining or walking it can root/recurse through a graph cycle.
            dependency_type: type[object] = type(value)
            value = _IdentityValue(_identity_token(dependency_type))
        elif field.name == "deps_factory" and value is not None:
            # E12 reads only the factory's product type. Identity tokens keep
            # the declaration and that type from rooting their closures/graphs.
            factory = cast("DepsFactory", value)
            product_type = factory.product_type
            value = (
                _IdentityValue(_identity_token(factory)),
                None if product_type is None else _IdentityValue(_identity_token(product_type)),
            )
        else:
            value = _freeze(value)
        workflow_fields.append(value)
    return (*workflow_fields, nodes)


class _UncomparableCycle:
    """Sentinel returned when freezing cyclic plain data so validation always re-runs."""

    def __eq__(self, _other: object) -> bool:
        return False

    def __hash__(self) -> int:
        return id(self)


_CYCLE_SENTINEL = _UncomparableCycle()


def _freeze(value: object, seen: set[int] | None = None) -> object:
    """Flatten the containers and value objects a declaration may carry,
    recursively. Leaves (bodies and scalar data values) compare as they are."""
    obj_id = id(value)
    if isinstance(value, (dict, list, tuple, set, frozenset, BaseModel)) or (
        is_dataclass(value) and not isinstance(value, type)
    ):
        active: set[int] = set() if seen is None else seen
        if obj_id in active:
            return _CYCLE_SENTINEL
        active.add(obj_id)
        try:
            if isinstance(value, dict):
                mapping = cast("dict[object, object]", value)
                return tuple(
                    (_freeze(key, active), _freeze(item, active)) for key, item in mapping.items()
                )
            if isinstance(value, (list, tuple)):
                sequence = cast("list[object] | tuple[object, ...]", value)
                return tuple(_freeze(item, active) for item in sequence)
            if isinstance(value, (set, frozenset)):
                members = cast("set[object] | frozenset[object]", value)
                return frozenset(_freeze(item, active) for item in members)
            if isinstance(value, BaseModel):
                return (
                    _IdentityValue(_identity_token(type(value))),
                    _freeze(value.__dict__, active),
                )
            return (
                _IdentityValue(_identity_token(type(value))),
                tuple(_freeze(getattr(value, field.name), active) for field in fields(value)),
            )
        finally:
            active.discard(obj_id)
    if callable(value):
        return _IdentityValue(_identity_token(value))
    return value


def _shape_unchanged(validated: tuple[object, ...], current: tuple[object, ...]) -> bool:
    """Whether the graph still matches the shape the verdict was earned on.
    A value whose own comparison cannot answer (it raises, or returns a
    non-bool) means UNKNOWN, and unknown re-validates rather than trusting
    a stale verdict."""
    try:
        return validated == current
    except Exception:  # Why: a wired author value whose __eq__ raises or returns a non-bool leaves the comparison unanswerable.
        return False


def _run_rules(compiled: CompiledWorkflow) -> list[WorkflowValidationError]:
    diagnostics: list[WorkflowValidationError] = []
    diagnostics += _rule_acyclicity(compiled)
    diagnostics += _rule_residuals(compiled)
    diagnostics += _rule_edgeless_join(compiled)
    diagnostics += _rule_annotations(compiled)
    diagnostics += _rule_consumer_compat(compiled)
    diagnostics += _rule_ctx_annotation(compiled)
    diagnostics += _rule_arity(compiled)
    diagnostics += _rule_deps_contract(compiled)
    diagnostics += _rule_route_totality(compiled)
    diagnostics += _rule_union_discriminator(compiled)
    diagnostics += _rule_cache_route_source(compiled)
    diagnostics += _rule_cache_ctx_input(compiled)
    diagnostics += _rule_cache_exit_body(compiled)
    diagnostics += _rule_cache_unverifiable_source(compiled)
    diagnostics += _rule_skip_fan_out_source(compiled)
    diagnostics += _rule_run_reservation_overlap(compiled)
    diagnostics += _rule_run_terminal_effect(compiled)
    diagnostics += _rule_chain_barrier_source(compiled)
    diagnostics += _rule_gate_door(compiled)
    diagnostics += _rule_gate_wiring(compiled)
    diagnostics += _rule_fan_in_bound(compiled)
    diagnostics += _rule_eternal_wait(compiled)
    diagnostics += _rule_gate_timeout_split(compiled)
    diagnostics += _rule_loop_wait_shape(compiled)
    diagnostics += _rule_cross_graph(compiled)
    diagnostics += _rule_unknown_queue(compiled)
    diagnostics += _rule_actor_queue_cohort(compiled)
    diagnostics += _rule_carrier_type(compiled)
    diagnostics += _rule_loop_promise_carry(compiled)
    diagnostics += _rule_eternal_loop(compiled)
    diagnostics += _rule_join_for_progress(compiled)
    return diagnostics


def _rule_acyclicity(compiled: CompiledWorkflow) -> list[WorkflowValidationError]:
    """E1: a cycle in the wiring (the unconditional owner — a cycle makes
    every join wait forever; no sweep can heal a topological lie)."""
    white, gray, black = 0, 1, 2
    color = dict.fromkeys(compiled.nodes, white)

    def visit(key: str, path: tuple[str, ...]) -> WorkflowValidationError | None:
        color[key] = gray
        node = compiled.nodes[key]
        # A chain barrier's wait is a dependency even though it deliberately
        # has no wf_edge: omitting it here would let a source/downstream/
        # barrier cycle compile into rows that can never release one another.
        for parent in node.waits_on:
            if color.get(parent, white) == gray:
                cycle = (*path, key, parent)
                return WorkflowValidationError(
                    "E1-acyclicity",
                    "error",
                    "the wiring is cyclic: "
                    + " → ".join(cycle)
                    + " — a cycle makes every join in it wait forever",
                )
            if color.get(parent, white) == white and parent in compiled.nodes:
                found = visit(parent, (*path, key))
                if found is not None:
                    return found
        color[key] = black
        return None

    for key in compiled.nodes:
        if color[key] == white:
            found = visit(key, ())
            if found is not None:
                return [found]
    return []


def _rule_residuals(compiled: CompiledWorkflow) -> list[WorkflowValidationError]:
    """E2: every promise is consumed by a downstream edge, sunk
    explicitly, or named the terminal — anything else is the unconsumed
    residual (work that will never be acknowledged)."""
    consumed = {parent for node in compiled.nodes.values() for parent in node.waits_on}
    diagnostics: list[WorkflowValidationError] = []
    for key in compiled.nodes:
        if key in consumed or key in compiled.sunk or key == compiled.terminal:
            continue
        # A map's JOIN node is consumed through its source's promise (the
        # flat shape — the map's promise is the join).
        if key.endswith(".join"):
            continue
        diagnostics.append(
            WorkflowValidationError(
                "E2-produced-never-consumed",
                "error",
                f"node {key!r} produces a result nobody consumes — sink it "
                "explicitly (wf.sink(p)), consume it downstream, or name it "
                "the terminal (wf.build(p)); an unconsumed promise is work "
                "that will never be acknowledged",
            )
        )
    return diagnostics


def _rule_edgeless_join(compiled: CompiledWorkflow) -> list[WorkflowValidationError]:
    """E3: a join-shaped node (the fan-in) whose parents never exist —
    the stranded invisible join, rejected before any row is written.
    (the diagnostic-order fix: the diagnostic sat after the loop's ``continue``
    — dead code whose only pin tested the gather([]) verb, not the rule;
    the compiled graph is public, mutable data and the rule owns the
    shape injected into it.)"""
    diagnostics: list[WorkflowValidationError] = []
    for node in compiled.nodes.values():
        if node.parents or not (node.kind == "gather" or node.key.endswith(".join")):
            continue
        diagnostics.append(
            WorkflowValidationError(
                "E3-edgeless-join",
                "error",
                f"node {node.key!r} is a join with zero incoming edges — "
                "it can never fire (the stranded invisible join)",
            )
        )
    return diagnostics


def _rule_annotations(compiled: CompiledWorkflow) -> list[WorkflowValidationError]:
    """E4: a step body without a return annotation — the annotation IS
    the wiring (the promise's data type and the fan-in's decoded args
    come from it).

    the rule reads ``body.__annotations__`` — does a return annotation
    EXIST — never the RESOLVED hints. Under ``from __future__ import
    annotations`` an annotation is a STRING; a return type that is not
    module-level (a function-scope model the body's code never names)
    resolves to NOTHING (annotation strings create no closure cells) —
    body_hints returns {} and the RESOLVED view cannot distinguish
    "unannotated" from "unresolvable". A false finding is worse than
    a missed lint (the zero-false-positive doctrine), so the type-
    dependent rules (E5/E8, the runner's codec) keep the resolved view —
    an unresolvable type SKIPS there — while E4, whose question is
    presence and not type, reads the raw signature."""
    diagnostics: list[WorkflowValidationError] = []
    for node in compiled.nodes.values():
        if node.body is None:
            continue
        if "return" not in getattr(node.body, "__annotations__", {}):
            diagnostics.append(
                WorkflowValidationError(
                    "E4-unannotated-step",
                    "error",
                    f"node {node.key!r}'s body ({getattr(node.body, '__name__', '<anon>')!r}) "
                    "has no return annotation — @wf.actor requires one: it IS "
                    "the wiring (the promise's data type comes from it)",
                )
            )
    for chain in compiled.chains:
        for step_key, chain_step in chain.steps.items():
            if "return" not in getattr(chain_step.body, "__annotations__", {}):
                diagnostics.append(
                    WorkflowValidationError(
                        "E4-unannotated-step",
                        "error",
                        f"chain step {step_key!r}'s body has no return annotation",
                    )
                )
    return diagnostics


def _join_produced_shape(compiled: CompiledWorkflow, join_node: object) -> type[BaseModel] | None:
    """The BODYLESS join's produced ELEMENT shape (the gather's
    ``Promise[list[R]]``): the model every one of its sources declares
    as its return — ``None`` when the sources disagree, produce
    non-models, or the join stands alone (no shape to enforce; the skip
    is honest). The union-of-models case returns ``None`` too: the
    element contract is one model or nothing (the runtime codec owns
    unions)."""
    shapes: set[type[BaseModel]] = set()
    parents: list[str] = getattr(join_node, "parents", []) or []
    for source_key in parents:
        source = compiled.nodes.get(source_key)
        if source is None:
            continue
        produced = body_hints(source.body).get("return") if source.body is not None else None
        if isinstance(produced, type) and issubclass(produced, BaseModel):
            shapes.add(produced)
    if len(shapes) == 1:
        return shapes.pop()
    return None


def _rule_consumer_compat(compiled: CompiledWorkflow) -> list[WorkflowValidationError]:
    """E5: a producer's declared data type and a consumer's param type —
    both pydantic models, unrelated — refuse at compile (the checker-
    independent half of the wiring's typing story; the checker half is
    the typeprobe corpus)."""
    diagnostics: list[WorkflowValidationError] = []
    for node in compiled.nodes.values():
        if node.body is None:
            continue
        hints = body_hints(node.body)
        params = [v for k, v in hints.items() if k not in ("return", "ctx")]
        # Map body parameters to wired promise sources in signature order
        # (matching node.args) so mixed signatures like
        # step(body, p, 3) -> body(ctx, item: Report, page: int) are not
        # falsely rejected by cross-product comparison; literal data args are
        # coerced at runtime.
        wired = [a for a in node.args if a[0] == "p"]
        # strict=True: a wiring with more promise sources than the
        # body's params is E10's own refusal (the rule below); the zip
        # never silently truncates.
        for (_kind, parent_key), param in zip(wired, params, strict=False):
            parent = compiled.nodes.get(str(parent_key))
            if parent is None:
                continue
            # the join/collect node has no body — its produced shape is the
            # element model its own sources declare (the gather's
            # ``Promise[list[R]]`` shape). E5 skipping the bodyless parent both
            # directions was the probed hole: a consumer's ``list[Other]``
            # param under a join of ``Report`` sources crossed unvalidated. The
            # shape is derived here; no sources → no shape → the skip is
            # honest. A ``chain_barrier`` is not bodyless: its body is typed
            # ``-> ChainBarrierSummary``, so the ordinary body-hints arm below
            # covers it.
            if parent.body is None:
                produced = _join_produced_shape(compiled, parent)
            else:
                produced = body_hints(parent.body).get("return")
            # a body producing ``list[pe]`` wired into a consumer's param is
            # the element-level compatibility — the same totality discipline
            # E1-E16 apply at the node level. The pre-fix walk skipped every
            # list-producing parent (the generic alias is not a ``type``): the
            # recorded failure's ``list[Word]`` → ``list[str]`` wiring passed
            # build-time validation and the run died at runtime with a pydantic
            # ValidationError on every attempt. the law is absolute: a wiring
            # that dies at runtime with a type error is a build-time finding.
            # (The checker half is the typed single-promise list seam on the
            # wiring verb — the typeprobe corpus's element probes; this is the
            # checker-independent half.)
            if get_origin(produced) is list:
                (p_elem,) = get_args(cast("type[object]", produced))
                diagnostics += _element_compat(
                    node.key,
                    str(parent_key),
                    p_elem,
                    param,
                )
                continue
            if not (isinstance(produced, type) and issubclass(produced, BaseModel)):
                continue
            # a ``list[Model]`` param under a bodyless join is the gather's own
            # shape — the element model is the comparison. Under a
            # model-producing body parent it is a real mismatch (one model
            # cannot feed a list param — the runtime codec's TypeAdapter reds
            # it there; the compile names it here).
            if get_origin(param) is list:
                (elem,) = get_args(param)
                if not (isinstance(elem, type) and issubclass(elem, BaseModel)):
                    continue  # list[non-model] — the codec's TypeAdapter owns it
                if parent.body is not None:
                    diagnostics.append(
                        WorkflowValidationError(
                            "E5-incompatible-consumer",
                            "error",
                            f"{node.key!r} consumes {parent_key!r}'s "
                            f"{produced.__name__} as {param!r} — a "
                            "single-model producer cannot feed a list "
                            "param (the gather's shape is the join's: "
                            "wire the consumer under the bodyless "
                            "collect, or take the model bare)",
                        )
                    )
                    continue
                if produced is not elem and not issubclass(produced, elem):
                    diagnostics.append(
                        WorkflowValidationError(
                            "E5-incompatible-consumer",
                            "error",
                            f"{node.key!r} consumes {parent_key!r}'s "
                            f"list[{produced.__name__}] as {param!r} — "
                            "unrelated payload models: the join's "
                            "element and the consumer's element are "
                            "different models",
                        )
                    )
                continue
            if not (isinstance(param, type) and issubclass(param, BaseModel)):
                # the paired param carries no model annotation (``Any``, a
                # plain dict, a duck) — the payload crosses unvalidated and
                # unchecked. The signature-ordered map's own caveat: a mixed
                # signature's non-model params (the ``page: int`` arm) sit at
                # the data sources' positions — never paired here.
                diagnostics.append(
                    WorkflowValidationError(
                        "E5-incompatible-consumer",
                        "error",
                        f"{node.key!r} consumes {parent_key!r}'s "
                        f"{produced.__name__} through a param the "
                        "compile cannot see a model on — annotate "
                        "the param with the payload's model (the "
                        "annotation IS the wiring; a duck-typed "
                        "param consumes any producer unseen)",
                    )
                )
                continue
            if produced is not param and not issubclass(produced, param):
                diagnostics.append(
                    WorkflowValidationError(
                        "E5-incompatible-consumer",
                        "error",
                        f"{node.key!r} consumes {parent_key!r}'s "
                        f"{produced.__name__} as {param.__name__} — "
                        "unrelated payload models: the wiring promises "
                        "data the consumer cannot accept",
                    )
                )
    return diagnostics


def _element_compat(
    consumer_key: str,
    parent_key: str,
    p_elem: object,
    param: object,
) -> list[WorkflowValidationError]:
    """ELEMENT LAW's comparison: the producer's
    ELEMENT type vs the consumer's wired element type — the pydantic
    models' compatibility at the element level. The zero-false-positive
    doctrine governs the skips (a guess is never rejected):

    * the consumer's element unresolved / ``Any`` / ``object`` — the
      duck-shaped element consumes anything the codec delivers: SKIP;
    * both elements models — the issubclass door (the producer's element
      must BE or SUBCLASS the consumer's; an unrelated model is the
      wiring promising data the consumer cannot accept) — REJECT;
    * the producer's element a model, the consumer's a RESOLVED
      non-model type (``list[str]`` under a ``list[Word]`` producer —
      the recorded failure): the decode's TypeAdapter reds it on every attempt —
      REJECT;
    * both non-models — the codec's TypeAdapter owns the scalar
      coercions: SKIP (the list[non-model] convention, kept).
    """
    p_m: type[BaseModel] | None = (
        p_elem if isinstance(p_elem, type) and issubclass(p_elem, BaseModel) else None
    )
    if get_origin(param) is list:
        (c_elem,) = get_args(cast("type[object]", param))
        c_m: type[BaseModel] | None = (
            c_elem if isinstance(c_elem, type) and issubclass(c_elem, BaseModel) else None
        )
        if c_elem is Any or c_elem is object or (c_m is None and not isinstance(c_elem, type)):
            return []  # the duck-shaped element — the codec's contract, unguessable
        if p_m is not None and c_m is not None:
            if p_m is not c_m and not issubclass(p_m, c_m):
                return [
                    WorkflowValidationError(
                        "E5-incompatible-consumer",
                        "error",
                        f"{consumer_key!r} consumes {parent_key!r}'s "
                        f"list[{p_m.__name__}] as {param!r} — unrelated "
                        "ELEMENT models: the join's element and the "
                        "consumer's element are different models (a "
                        "wiring that dies at runtime with a type error "
                        "is a BUILD-TIME finding)",
                    )
                ]
            return []
        if p_m is not None:
            return [
                WorkflowValidationError(
                    "E5-incompatible-consumer",
                    "error",
                    f"{consumer_key!r} consumes {parent_key!r}'s "
                    f"list[{p_m.__name__}] as {param!r} — the consumer's "
                    "ELEMENT is not the producer's model: the decode's "
                    "TypeAdapter reds the payload at runtime (a pydantic "
                    "ValidationError on every attempt). Annotate the "
                    f"param list[{p_m.__name__}] — the annotation IS "
                    "the wiring",
                )
            ]
        return []  # both non-models — the codec's TypeAdapter owns it
    if p_m is not None and isinstance(param, type) and issubclass(param, BaseModel):
        # A list producer wired into a single-model param: the decode
        # feeds a list payload to a model expecting fields — the
        # ValidationError is certain. A RootModel[list[...]] consumer
        # takes the list — the skip is its door.
        from pydantic import RootModel

        if issubclass(param, RootModel):
            return []
        return [
            WorkflowValidationError(
                "E5-incompatible-consumer",
                "error",
                f"{consumer_key!r} consumes {parent_key!r}'s "
                f"list[{p_m.__name__}] as the single model "
                f"{param.__name__} — a list payload cannot decode into "
                "one model (declare the param list["
                f"{p_m.__name__}]; the element law's the same "
                "totality discipline E1-E16 apply at the node level)",
            )
        ]
    return []  # the duck-shaped param under a list producer — unguessable


def _rule_ctx_annotation(compiled: CompiledWorkflow) -> list[WorkflowValidationError]:
    """E9: the body's ``ctx`` annotation must be :class:`StepContext` (or a
    subclass), or explicitly unchecked ``Any``/``object``. Rejects fabricated
    stand-in context annotations at build time."""
    from taskq.workflows.api._ctx import StepContext

    diagnostics: list[WorkflowValidationError] = []
    for node in compiled.nodes.values():
        if node.body is None:
            continue
        hints = body_hints(node.body)
        ctx_ann = hints.get("ctx")
        if ctx_ann is None:
            continue  # the annotation's absence is honest (E4 owns the return's law)
        if ctx_ann is Any or ctx_ann is object:
            continue  # the declared-unchecked: Any/object honestly declare
            # the absence of verification — never a lie.
        if ctx_ann is not StepContext and not (
            isinstance(ctx_ann, type) and issubclass(ctx_ann, StepContext)
        ):
            diagnostics.append(
                WorkflowValidationError(
                    "E9-ctx-annotation",
                    "error",
                    f"{node.key!r}'s body declares its context as {ctx_ann!r} — "
                    "the ctx annotation must BE StepContext (or a subclass), "
                    "or the declared-unchecked Any/object: the checker "
                    "verifies the body's ctx.* reads against the REAL "
                    "surface; a fabricated stand-in verifies a lie",
                )
            )
            continue
    from taskq.workflows._effects import collect_terminal_effects

    for step_key, registered in collect_terminal_effects(compiled).items():
        hints = body_hints(registered.effect.body)
        ctx_ann = hints.get("ctx")
        if ctx_ann not in (None, Any, object, StepContext):
            diagnostics.append(
                WorkflowValidationError(
                    "E9-ctx-annotation",
                    "error",
                    f"{_terminal_effect_subject(step_key, registered.kind)} has a "
                    f"non-StepContext ctx: {ctx_ann!r}",
                )
            )
        event_params = [key for key in hints if key not in ("return", "ctx")]
        if event_params:
            event_ann = hints[event_params[0]]
            expected = _terminal_effect_event_type(registered.kind)
            if event_ann is not expected:
                diagnostics.append(
                    WorkflowValidationError(
                        "E4-unannotated-step",
                        "error",
                        f"{_terminal_effect_subject(step_key, registered.kind)} must accept "
                        f"{expected.__name__}; got {event_ann!r}",
                    )
                )
    for chain in compiled.chains:
        for step_key, chain_step in chain.steps.items():
            ctx_ann = body_hints(chain_step.body).get("ctx")
            if ctx_ann in (None, Any, object) or ctx_ann is StepContext:
                continue
            if isinstance(ctx_ann, type) and issubclass(ctx_ann, StepContext):
                continue
            diagnostics.append(
                WorkflowValidationError(
                    "E9-ctx-annotation",
                    "error",
                    f"chain step {step_key!r} declares a non-StepContext ctx: {ctx_ann!r}",
                )
            )
    return diagnostics


def _rule_arity(compiled: CompiledWorkflow) -> list[WorkflowValidationError]:
    """E10: the body's parameter count (beyond ``ctx``) must match the wired
    source count so arity mismatches fail at build time rather than raising
    ``TypeError`` on the retry ladder mid-flow.

    The
    declared count reads the body's ACTUAL signature
    (``inspect.signature``), never the resolved-hints dict — hints list
    only the ANNOTATED params, so a partially-annotated body's message
    under-counted (``def body(ctx, params: Ingest, page)`` reported
    ``takes 1 param(s)`` while the signature declares 2) and, worse, an
    UNANNOTATED extra param slipped the rule entirely (hints omit it)
    and rode the ladder as the very TypeError this rule exists to refuse.
    Arity is STRUCTURAL — the mismatch needs names, not annotations; the
    resolvable-hints guard stays only as the zero-false-positive skip
    (a function-scope model the compile cannot resolve is never
    rejected on a guess)."""
    diagnostics: list[WorkflowValidationError] = []
    for node in compiled.nodes.values():
        # every body the runner can inject into — the node's own body and the
        # typed route's arm bodies (each arm runs as its own fork-spawned
        # child, wired one arg — the element). The pre-fix walk read node.body
        # only: a zero-param/two-param arm built clean and the raw TypeError
        # died mid-flow (the ladder's discovery of a wiring-time lie — the
        # exact shape E10 exists to refuse), while E15's own comment claimed
        # "E10/E12's faces own the arity" of arms those rules never walked.
        checks: list[tuple[str, Callable[..., object], int]] = []
        if node.body is not None:
            checks.append((node.key, node.body, len(node.args)))
        if node.map_arms is not None:
            for tag, arm in node.map_arms.items():
                checks.append((route_child_key(node.key, tag), arm.body, 1))
        for owner, body, wired in checks:
            hints = body_hints(body)
            if not hints:
                # the arity is a guess on an unresolvable signature — skip (a
                # guess is never rejected; E4's own pin spells the doctrine).
                continue
            sig = inspect.signature(body)
            params = [
                name
                for name, p in sig.parameters.items()
                if name not in ("ctx", "return")
                and p.kind not in (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD)
            ]
            if len(params) == wired + 1:
                # one param beyond the wiring is the deps contract's opt-in —
                # E12 owns the extra parameter's contract (the bound instance,
                # the declared type); E10's count is satisfied by the shape
                # itself.
                continue
            if len(params) != wired:
                diagnostics.append(
                    WorkflowValidationError(
                        "E10-arity",
                        "error",
                        f"{owner!r}'s body takes {len(params)} param(s) "
                        f"({', '.join(params)}) but the wiring wired "
                        f"{wired} argument(s) — the arity is the "
                        "wiring's own promise: a body param with no wired "
                        "source is a TypeError mid-flow (the ladder's "
                        "discovery of a wiring-time lie)",
                    )
                )
    diagnostics.extend(_chain_arity_diagnostics(compiled))
    return diagnostics


def _chain_arity_diagnostics(compiled: CompiledWorkflow) -> list[WorkflowValidationError]:
    """Chain leaf bodies wire one record, plus an optional dependency tail."""
    diagnostics: list[WorkflowValidationError] = []
    for chain in compiled.chains:
        for step_key, chain_step in chain.steps.items():
            body = chain_step.body
            if not callable(body) or not body_hints(body):
                continue
            params = [
                name
                for name, parameter in inspect.signature(body).parameters.items()
                if name != "ctx"
                and parameter.kind
                not in (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD)
            ]
            if len(params) not in (1, 2):
                diagnostics.append(
                    WorkflowValidationError(
                        "E10-arity",
                        "error",
                        f"{step_key!r}'s chain body takes {len(params)} parameter(s) "
                        "but a chain leaf wires exactly one record (plus an optional "
                        f"deps tail); params={params!r}",
                    )
                )
    from taskq.workflows._effects import collect_terminal_effects

    for step_key, registered in collect_terminal_effects(compiled).items():
        body = registered.effect.body
        if not callable(body) or not body_hints(body):
            continue
        effect_params = [
            name
            for name, parameter in inspect.signature(body).parameters.items()
            if name != "ctx"
            and parameter.kind
            not in (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD)
        ]
        if len(effect_params) not in (1, 2):
            diagnostics.append(
                WorkflowValidationError(
                    "E10-arity",
                    "error",
                    f"{_terminal_effect_subject(step_key, registered.kind)} takes "
                    f"{len(effect_params)} parameter(s); it wires exactly one "
                    f"{_terminal_effect_event_type(registered.kind).__name__} plus an "
                    "optional deps tail",
                )
            )
    return diagnostics


def _rule_deps_contract(compiled: CompiledWorkflow) -> list[WorkflowValidationError]:
    """E12 (the DEPS SEAM'S CONTRACT — the DI capability's build-time
    finding): a body that declares one parameter beyond ``ctx`` + its
    wired sources is the DEPS opt-in — the extra parameter receives the
    app's bound deps instance at every invocation. The contract, checked
    at build against the binding the compile carries:

    * a body declaring the deps shape where the app binds no deps
      (``compiled.deps`` and ``compiled.deps_factory`` both ``None``) is
      refused — the message names the fix (bind one instance at the door,
      or drop the parameter);
    * a body whose deps annotation the bound instance does not SATISFY
      is refused — both type names in the message;
    * a body whose deps annotation the FACTORY's product type does not
      satisfy is refused the same way, against the product type read from
      the factory's return annotation (never by invoking it).

    The walk covers every body invocation the runner can inject into:
    the step bodies, the map's item children, and the loop driver's
    bodies (the escalation body rides the same shape — wired 1). An
    unresolvable-annotations body (``body_hints`` → ``{}``) is SKIPPED —
    the zero-false-positive doctrine (a guess is never rejected); the
    same doctrine skips a factory whose product type the annotation
    cannot prove. The runner's positional read is the shape's runtime
    face, and E10's own arithmetic owns the true mismatches."""
    from taskq.workflows.api._deps import deps_satisfied, deps_type_satisfied

    diagnostics: list[WorkflowValidationError] = []
    deps = compiled.deps
    factory = compiled.deps_factory
    checks: list[tuple[str, Callable[..., object], int]] = []
    for node in compiled.nodes.values():
        if node.body is not None:
            checks.append((node.key, node.body, len(node.args)))
        if node.map_arms is not None:
            # each arm runs as its own fork-spawned child, wired one arg — the
            # deps shape reads one param beyond it, the same contract the step
            # bodies own. (The pre-fix walk skipped the arms — E15's comment
            # claimed this walk covered them.)
            for tag, arm in node.map_arms.items():
                checks.append((route_child_key(node.key, tag), arm.body, 1))
        if node.map_item is not None:
            checks.append((f"{node.key}.item", node.map_item, 1))
        if node.loop_body is not None:
            checks.append((node.key, node.loop_body, 1))
        if node.loop_spec is not None and node.loop_spec.escalation_body is not None:
            escalation: Callable[..., object] = cast(
                "Callable[..., object]", node.loop_spec.escalation_body
            )  # Why: the escalation body's declared shape is the StepBody contract (the same cast the registration walk keeps).
            checks.append((f"{node.key}.escalation", escalation, 1))
    # Chain steps' bodies and terminal-effect handlers ride the same deps
    # contract (one param beyond ctx — wired 1); the chain container itself
    # is the routing container, never a second registration.
    for chain_decl in compiled.chains:
        for step_key, chain_step in chain_decl.steps.items():
            body = chain_step.body
            if callable(body):
                checks.append((step_key, body, 1))
    from taskq.workflows._effects import collect_terminal_effects

    for step_key, registered in collect_terminal_effects(compiled).items():
        checks.append((step_key, registered.effect.body, 1))
    for owner, body, wired in checks:
        hints = body_hints(body)
        if not hints:
            continue  # the unresolvable annotations: a guess is never rejected
        params = [k for k in hints if k not in ("return", "ctx")]
        if len(params) != wired + 1:
            continue  # not the deps shape — E10 owns the arity
        deps_param = params[-1]
        declared = hints[deps_param]
        if deps is None and factory is None:
            diagnostics.append(
                WorkflowValidationError(
                    "E12-deps-contract",
                    "error",
                    f"{owner!r}'s body declares a deps parameter "
                    f"({deps_param!r}) but this workflow's app binds no "
                    "deps — bind ONE instance at the door "
                    "(WorkflowApp(deps=…), or deps_factory= for a resource "
                    "created lazily on the running loop; FlowRunner(…, "
                    "deps=…) / run(…, deps=…) for the direct doors), or drop "
                    "the parameter: one param beyond ctx + the wired sources "
                    "IS the deps contract, never a fourth data source",
                )
            )
            continue
        if factory is not None and deps is None:
            # The factory arm: E12 reads the PRODUCT TYPE the return annotation
            # proves. A hand-built compile carrying BOTH validates the static
            # instance (the one the runner hands the body — the doors refuse the
            # pairing at every declaration site).
            verdict = deps_type_satisfied(factory.product_type, declared)
            if verdict is False:
                declared_name = getattr(declared, "__name__", declared)
                produced_name = getattr(factory.product_type, "__name__", factory.product_type)
                diagnostics.append(
                    WorkflowValidationError(
                        "E12-deps-contract",
                        "error",
                        f"{owner!r}'s body declares its deps as "
                        f"{declared_name!r} but the workflow's deps_factory "
                        f"produces {produced_name!r} — the factory's product "
                        "must SATISFY the body's declared deps type: return "
                        "the declared type (or a subtype) from the factory, "
                        "or fix the body's annotation",
                    )
                )
            continue
        verdict = deps_satisfied(deps, declared)
        if verdict is False:
            diagnostics.append(
                WorkflowValidationError(
                    "E12-deps-contract",
                    "error",
                    f"{owner!r}'s body declares its deps as "
                    f"{getattr(declared, '__name__', declared)!r} but the "
                    "app's bound instance is "
                    f"{type(deps).__name__!r} — the bound instance must "
                    "SATISFY the body's declared deps type: bind the "
                    "declared type (or a subtype) on the app's deps=, or "
                    "fix the body's annotation",
                )
            )
    return diagnostics


def _rule_route_totality(compiled: CompiledWorkflow) -> list[WorkflowValidationError]:
    """E15 (the TOTALITY FENCE AT the GRAPH LEVEL): the typed
    route's arms walked against the source's declared union — the
    checker-independent re-proof of the fence the wiring verbs raise
    (the compiled graph is public, mutable data; the rule owns the shape
    injected into it — E3's precedent). both provable directions:

    * the arms' keys must be EXACTLY the union's member types — a
      MISSING member would route NOTHING (the silent drop the route
      exists to refuse: a "video" tag
      that skipped both arms and terminalized succeeded-having-routed-
      nothing), an UNKNOWN member would never fire;
    * every arm body declares its arm's MODEL on the item param — the
      decode's target: a DUCK-typed arm (``dict``/unannotated/
      ``Any``) consumes the element UNVALIDATED (the E5 defect class
      at the consumer face), and the declared model must be the
      EXACT union member: a SUPERCLASS builds clean but the runtime
      decode drops the subclass's own fields (pydantic's
      ``extra='ignore'`` default — the silent data loss the sum's
      reader cannot see), and an UNRELATED model is the wiring
      promising data the arm cannot accept. An issubclass fence in
      either direction is too loose: a ``item: DocBase`` arm for a
      ``DocItem`` member would pass it and die the silent-field
      drop at runtime.

    An unresolvable source or arm annotation SKIPS (the zero-false-
    positive doctrine — a guess is never rejected). The runtime door
    for the body that LIED about its union is ``RouterNotTotal``."""
    from taskq.workflows.chain import type_tag

    diagnostics: list[WorkflowValidationError] = []
    for node in compiled.nodes.values():
        if node.map_arms is None:
            continue
        # the source's declared union (the resolved-hints seam — the
        # actor handle unwrapped first, the same resolution E5 reads).
        source_hints = body_hints(inner_fn(node.body)) if node.body is not None else {}
        returned = source_hints.get("return")
        member_types: dict[str, type[BaseModel]] = {}  # the type-tag → the member type
        if get_origin(returned) is list:
            (element_type,) = get_args(cast("type[object]", returned))
            union_members = (
                get_args(element_type) if get_origin(element_type) is not None else (element_type,)
            )
            for m in union_members:
                if isinstance(m, type) and issubclass(m, BaseModel):
                    member_types[type_tag(m)] = m
        if not member_types:
            continue  # the unresolvable/non-model return — the zero-false-positive skip
        declared = set(node.map_arms)
        if declared != set(member_types):
            missing = sorted(member_types[t].__name__ for t in set(member_types) - declared)
            diagnostics.append(
                WorkflowValidationError(
                    "E15-route-totality",
                    "error",
                    f"the route over {node.key!r} is not total — missing "
                    f"{missing}, declared {sorted(declared)}. A non-total "
                    "route is refused: the element it drops would route "
                    "NOTHING (the silent drop the route exists to refuse — "
                    "the skipped-both-arms run that terminalized SUCCEEDED). "
                    "Declare one arm per union member.",
                )
            )
            continue
        # the arms' typed-param contract (R3's compile face).
        for tag, arm in node.map_arms.items():
            hints = body_hints(inner_fn(arm.body))
            if not hints:
                continue  # the unresolvable arm — a guess is never rejected
            params = [k for k in hints if k not in ("return", "ctx")]
            if not params:
                continue  # E10/E12's faces own the arity; the item contract needs a param to read
            item_param = hints[params[0]]
            member_type = member_types[tag]
            member_name = member_type.__name__
            if item_param is Any or item_param is object:
                duck, related = True, False
            elif isinstance(item_param, type) and issubclass(item_param, BaseModel):
                duck = False
                # The exact-member rule: the declared type must be the
                # member — a superclass passes an issubclass fence and the
                # runtime decode drops the subclass's fields
                # (extra='ignore'), an unrelated model the arm cannot
                # accept at all.
                related = member_type is item_param
            else:
                duck, related = True, False
            if duck or not related:
                shape = (
                    "duck-typed (dict/unannotated/Any)"
                    if duck
                    else (
                        "a NON-EXACT model (a superclass or an unrelated "
                        f"type — the decode drops every field {member_name} "
                        "adds beyond it, extra='ignore')"
                    )
                )
                diagnostics.append(
                    WorkflowValidationError(
                        "E15-route-totality",
                        "error",
                        f"the route arm {route_child_key(node.key, tag)!r} "
                        f"({getattr(arm.body, '__name__', '<anon>')!r}) "
                        f"declares its item as {item_param!r} — {shape}: "
                        "the arm's param IS the decode's target (the typed "
                        f"boundary) and it must be the EXACT member "
                        f"{member_name} — the union member's fields are the "
                        "contract the decode enforces.",
                    )
                )
    return diagnostics


def _rule_cache_route_source(compiled: CompiledWorkflow) -> list[WorkflowValidationError]:
    """E17 (the CACHE-ROUTE WEDGE'S REFUSAL): ``cache=True`` on a typed-route source is
    the run that wedges FOREVER at its first cache hit. The hit path
    terminalizes the source from the cached envelope and never rebuilds
    the route fork — the arm dispatch reads the element's RUNTIME type
    and the cached envelope carries only encoded dicts, so the fork
    CANNOT be rebuilt from the envelope by construction (this is the
    reads' own evidence: the map face rebuilds from the envelope, the
    route face mechanically cannot). The route's children never spawn,
    the join never fires, and the run stands wedged with the source row
    reading ``succeeded`` wearing a ``wf_cache_hit`` receipt — the
    operator's first look says healthy. The wiring verbs refuse the
    combination (``route()`` / ``map_source``'s dict form at the
    attachment); this rule re-proves the fence from the compiled graph
    itself (public, mutable data — E3's precedent). The alternative the
    message names: cache the route's ARMS' work, never the fork-spawning
    source."""
    diagnostics: list[WorkflowValidationError] = []
    for node in compiled.nodes.values():
        if node.map_arms is None or not node.cache:
            continue
        diagnostics.append(
            WorkflowValidationError(
                "E17-cache-route-source",
                "error",
                f"node {node.key!r} declares cache=True and carries a "
                "typed route — the combination wedges the run FOREVER at "
                "the first cache hit: the hit path never rebuilds the "
                "route fork (the arm dispatch reads the element's runtime "
                "type; the cached envelope carries only encoded dicts), "
                "the route's children and join never spawn, and the run "
                "stands wedged with the source reading succeeded wearing "
                "a wf_cache_hit receipt. Cache the route's ARMS' work, "
                "not the fork: leave the source uncached and let each "
                "arm's own downstream cacheable step carry the cache=True",
            )
        )
    return diagnostics


def _rule_cache_ctx_input(compiled: CompiledWorkflow) -> list[WorkflowValidationError]:
    """E18 (the ctx.input CROSS-TENANT LEAK'S REFUSAL — the cache-fixes
    round's the ctx-input fix): ``cache=True`` on a body whose source reads
    ``ctx.input`` is the leak the address cannot see. The address covers
    the WIRED args only — the FLOW input never enters it — so a cached
    answer produced under one flow input serves a LATER run whose flow
    input differs: tenant A's answer delivered to tenant B,
    terminal-success, audits clean (the live repro:
    reproduced live). The wiring
    verb refuses on the same static source-scan
    (:func:`taskq.workflows.api._hints.ctx_input_reads` — the one walk
    both faces read); this rule re-proves the fence from the compiled
    graph (checker-independently). The scan is CRUDE, on purpose: a
    helper the body calls may read ``ctx.input`` unseen — the same
    closure boundary the address's helper-closure law states (the
    guide's determinism section); the fix it names regardless: lift the
    flow input into the dataflow with an UNcached upstream step and wire
    its result as a PARAM (the param enters the address). An unreadable
    body source SKIPS (the zero-false-positive doctrine — a guess is
    never rejected)."""
    diagnostics: list[WorkflowValidationError] = []
    for node in compiled.nodes.values():
        if not node.cache or node.body is None:
            continue
        reads = ctx_input_reads(node.body)
        if reads is None or not reads:
            continue  # the unreadable source — a guess is never rejected
        diagnostics.append(
            WorkflowValidationError(
                "E18-cache-ctx-input",
                "error",
                f"node {node.key!r} declares cache=True but its body "
                "reads ctx.input — the flow input never enters the cache "
                "address (the wired args do): the cached answer produced "
                "under one flow input would serve a LATER run whose "
                "input differs (the cross-tenant leak — A's answer "
                "delivered to B, terminal-success, audits clean). Lift "
                "the flow input into the dataflow with an UNcached "
                "upstream step and wire its result as this body's PARAM "
                "(the param enters the address), or drop cache=True",
            )
        )
    return diagnostics


def _rule_cache_exit_body(compiled: CompiledWorkflow) -> list[WorkflowValidationError]:
    """E19 (the Exit no-OP'S REFUSAL — the cache hardening round's the exit-store fix):
    ``cache=True`` on an Exit-returning body SILENTLY no-OPS. The
    sentinel terminalizes through the exit finalize
    (``_finalize_exit``), which the success-only store never sees —
    every run re-executes the body while the operator believes it
    caches (the store's seam is the succeeded finalize's tail; the exit
    path returns before it). The wiring verb refuses on the same static
    read (:func:`taskq.workflows.api._graph.declared_exit_return` — the
    one walk both faces read, unions and list elements included); this
    rule re-proves the fence from the compiled graph. The fix the
    message names: return the DATA result and let the cache hold it, or
    drop cache=True. An unresolvable annotation SKIPS (the
    zero-false-positive doctrine)."""
    diagnostics: list[WorkflowValidationError] = []
    for node in compiled.nodes.values():
        if not node.cache or node.body is None:
            continue
        if not declared_exit_return(node.body):
            continue
        diagnostics.append(
            WorkflowValidationError(
                "E19-cache-exit-body",
                "error",
                f"node {node.key!r} declares cache=True but its body "
                "declares the Exit sentinel as (or inside) its return — "
                "an Exit terminalizes through the exit finalize, which "
                "the success-only store never sees: the cache would "
                "silently no-op (every run re-executes the body while "
                "the operator believes it caches). Return the DATA "
                "result (the declared R) and let the cache hold it, or "
                "drop cache=True",
            )
        )
    return diagnostics


def _rule_cache_unverifiable_source(compiled: CompiledWorkflow) -> list[WorkflowValidationError]:
    """E20: ``cache=True`` on a body whose own source cannot be verified
    (a builtin, a partial, or an ``exec`` fragment) would silently never
    cache. The cache address requires module + qualname + source via
    :func:`taskq.workflows.api._hints.own_source`, so an unreadable source
    is refused at build time instead of logging ``step-cache-unaddressable``
    at runtime and re-executing on every run. The
    wiring verb refuses on the same read (deterministic — the claim
    path's hash reads the same source through the same seam, so no
    false-positive risk); this rule re-proves the fence from the
    compiled graph. The fix the message names: a module-level def the
    source reader can read, or drop cache=True."""
    diagnostics: list[WorkflowValidationError] = []
    for node in compiled.nodes.values():
        if not node.cache or node.body is None:
            continue
        if own_source(node.body) is not None:
            continue
        diagnostics.append(
            WorkflowValidationError(
                "E20-cache-unverifiable-source",
                "error",
                f"node {node.key!r} declares cache=True but its body's "
                "source is not verifiable (a builtin, a partial, or an "
                "exec'd fragment — the cache cannot hash what it cannot "
                "read): the address requires the code-version canon "
                "(module + qualname + the body's own source), and an "
                "unverifiable source made this step SILENTLY uncached — "
                "every run re-executes the body while the cache machinery "
                "looks armed. Define the body as a module-level def its "
                "source can be read from, or drop cache=True",
            )
        )
    return diagnostics


def _rule_skip_fan_out_source(compiled: CompiledWorkflow) -> list[WorkflowValidationError]:
    """E22 (the SKIPPED-FAN-OUT WEDGE'S REFUSAL): a ``skip=`` predicate
    on a fan-out SOURCE (a node carrying ``map_item``/``map_arms`` OR the
    parent of a derived ``map_join`` node — the graph-aware question
    :meth:`CompiledWorkflow.is_fan_out_source` asks) is the run that
    wedges FOREVER the first time the predicate returns ``True``. The skip
    path finalizes the source ``succeeded`` with ``{"skipped": true}`` and
    never spawns the derived ``<source>.join`` the fork owns, so the
    reserved downstream consumer waits on a join that cannot come and the
    root stays ``running`` with no error row; a TERMINAL map
    (``build(mapped)``) instead reads ``succeeded`` over a ``result()`` of
    ``None``. The wiring verbs refuse the combination at the attachment
    (``map_source`` and the route's ``_attach_route``); this rule re-proves
    the fence from the compiled graph itself (public, mutable data — E3's
    precedent), and the runner's fail-closed guard covers a graph mutated
    after construction. Asking the graph-aware question matters: clearing
    ``map_item``/``map_arms`` while leaving the derived join decl in
    ``nodes`` must not blind this rule. The alternative the message names:
    return ``[]`` from the source body (the born-zero join fires
    immediately with the honest empty list)."""
    diagnostics: list[WorkflowValidationError] = []
    for node in compiled.nodes.values():
        if node.skip is None or not compiled.is_fan_out_source(node.key):
            continue
        diagnostics.append(
            WorkflowValidationError(
                "E22-skip-fan-out-source",
                "error",
                f"node {node.key!r} declares skip= and is a fan-out source "
                "(map_source / route) — the combination wedges the run "
                "FOREVER the first time the predicate returns true: the "
                "dispatch-time skip finalizes the source succeeded WITHOUT "
                "spawning the fork, the derived '<source>.join' row never "
                "exists, the downstream consumer reserved on it waits "
                "forever (the root stands 'running' with no error row "
                "anywhere), and a terminal map reads succeeded over a "
                "result of None. Return [] from the source body when there "
                "is nothing to fan out (the empty join fires immediately "
                "with the honest []), or move skip= onto a step that does "
                "not fork",
            )
        )
    return diagnostics


def _reservation_coverage(
    declarations: Sequence[object],
) -> tuple[frozenset[str], frozenset[str]]:
    """The (concrete bucket names, keyed base-name families) one declaration
    list covers. A name is a bucket the run or node actually takes; a family is
    the whole ``base:<key>`` namespace a keyed ref can mint. The bare base is
    not a concrete member: keyed keys are non-empty. A finite cohort covers
    exactly its own declared keys — it can never mint an
    arbitrary per-record bucket, so it is never a family."""
    concrete: set[str] = set()
    families: set[str] = set()
    for entry in declarations:
        if isinstance(entry, str):
            concrete.add(entry)
        elif isinstance(entry, ConcurrencyReservation):
            concrete.add(entry.name)
        elif isinstance(entry, KeyedReservationRef):
            families.add(entry.base_name)
        elif isinstance(entry, FiniteReservationCohort):
            concrete.update(reservation.name for reservation in entry.reservations())
    return frozenset(concrete), frozenset(families)


def _under_family(name: str, family: str) -> bool:
    """Whether *name* is a concrete bucket the keyed family can mint.

    Keys are non-empty and may contain ``:``, so every member is strictly below
    ``family:``; the bare family name is not itself an acquirable bucket.
    """
    prefix = f"{family}:"
    return name.startswith(prefix) and name != prefix


def _reservation_collision(
    left: tuple[frozenset[str], frozenset[str]],
    right: tuple[frozenset[str], frozenset[str]],
) -> str | None:
    """The first bucket the two coverages can both hold, or ``None`` when they
    are provably disjoint. Two keyed families collide when either one's base
    lives inside the other's namespace (a key may carry ``:``, so ``tenant``
    can mint ``tenant:foo`` and ``tenant:foo`` can mint ``tenant:foo:x``)."""
    left_names, left_families = left
    right_names, right_families = right
    for name in sorted(left_names):
        if name in right_names:
            return name
        for family in sorted(right_families):
            if _under_family(name, family):
                return name
    for name in sorted(right_names):
        for family in sorted(left_families):
            if _under_family(name, family):
                return name
    for family in sorted(left_families):
        for other in sorted(right_families):
            # Namespace overlap is lexical, including a trailing-colon base:
            # ``tenant`` (key ``:x``) and ``tenant:`` (key ``x``) both mint
            # ``tenant::x``. Concrete-name matching above additionally excludes
            # the empty-key spelling, which no keyed ref can mint.
            if family == other or family.startswith(f"{other}:") or other.startswith(f"{family}:"):
                return family
    return None


def _terminal_effect_event_type(kind: str) -> type[object]:
    """The event model one terminal-effect kind's body must declare."""
    from taskq.workflows._policy import ExhaustionEvent, RunTerminalEvent

    return RunTerminalEvent if kind == "run_terminal" else ExhaustionEvent


def _terminal_effect_subject(step_key: str, kind: str) -> str:
    """How diagnostics name one terminal-effect handler."""
    if kind == "run_terminal":
        return f"the run-level terminal hook ({step_key!r})"
    return f"terminal effect {step_key!r}"


def _rule_run_terminal_effect(compiled: CompiledWorkflow) -> list[WorkflowValidationError]:
    """E25 (the run-level hook's DECLARATION REFUSAL): a workflow's
    ``on_terminal`` effect is resolved once at ``create_flow`` from the
    declaration alone — the run's stamped binding carries no payload — so a
    payload-keyed rate limit or reservation could never name its bucket and the
    effect job would be admitted under nothing. The declaration door refuses the
    same shape with ``WorkflowPolicyError``; this rule re-proves it from the
    compiled graph, which is publicly mutable."""
    effect = getattr(compiled, "on_terminal", None)
    if effect is None:
        return []
    from taskq.workflows._policy import validate_run_terminal_effect

    try:
        validate_run_terminal_effect(effect, where=f"workflow {compiled.name!r}'s on_terminal")
    except ValueError as exc:
        return [WorkflowValidationError("E25-run-terminal-effect", "error", str(exc))]
    return []


def _rule_run_reservation_overlap(compiled: CompiledWorkflow) -> list[WorkflowValidationError]:
    """E23 (the run-scoped SELF-DEADLOCK'S REFUSAL): a workflow's
    ``run_reservations`` must not overlap the reservations any of its own
    nodes, route arms, chain steps or terminal effects acquire. The run holds
    its run-level buckets for as long as it lives, so an overlapping node
    declaration makes the run wait on a bucket it holds itself — a deadlock no
    retry, sweep or operator action can break, and one that only appears under
    contention in production. The check is both ways and both shapes: an exact
    bucket-name collision, and a keyed base name against a concrete bucket
    under it (static ``"tenant:foo"`` vs keyed ``"tenant"``), plus a finite
    cohort's own buckets and two keyed families whose namespaces nest."""
    declarations = tuple(getattr(compiled, "run_reservations", ()))
    if not declarations:
        return []
    run_coverage = _reservation_coverage(declarations)
    diagnostics: list[WorkflowValidationError] = []
    for site in iter_reservation_declaration_sites(compiled):
        if not site.declarations:
            continue
        bucket = _reservation_collision(run_coverage, _reservation_coverage(site.declarations))
        if bucket is None:
            continue
        diagnostics.append(
            WorkflowValidationError(
                "E23-run-reservation-overlap",
                "error",
                f"workflow {compiled.name!r} declares run_reservations overlapping "
                f"{site.label}: both cover the bucket {bucket!r}. A run holds its "
                "run-level reservations for as long as it lives, so the node would "
                "wait on a bucket its own run holds — a deadlock no retry, sweep or "
                "operator action can break. Give the node its own bucket, or drop "
                "the run-level declaration and rely on the node's own reservation",
            )
        )
    return diagnostics


def _rule_chain_barrier_source(compiled: CompiledWorkflow) -> list[WorkflowValidationError]:
    """E24: ``kind == 'chain_barrier'`` exactly when ``barrier_source`` is set.

    ``NodeDecl`` is publicly mutable and ``validate_compiled`` re-proves
    mutated graphs, so both halves are reachable: a non-barrier would consume
    its source's promise (silencing E2) without arming a wait, and a barrier
    with no source arms a wait nothing resolves. A source smuggled from
    another app is skipped — :func:`_rule_cross_graph` already reports it.
    """
    smuggled_parents = {parent for _consumer, parent in compiled.smuggled}
    diagnostics: list[WorkflowValidationError] = []
    for key, node in compiled.nodes.items():
        is_barrier = node.kind == "chain_barrier"
        if is_barrier and node.barrier_source is None:
            diagnostics.append(
                WorkflowValidationError(
                    "E24-chain-barrier-source",
                    "error",
                    f"node {key!r} is a chain_barrier with no barrier_source: it "
                    "would arm a barrier that drains nothing, and no settle seat "
                    "can ever resolve it. Build it with chain_barrier(source)",
                )
            )
            continue
        if not is_barrier and node.barrier_source is not None:
            diagnostics.append(
                WorkflowValidationError(
                    "E24-chain-barrier-source",
                    "error",
                    f"node {key!r} carries barrier_source={node.barrier_source!r} but "
                    f"its kind is {node.kind!r}: it would consume that source without "
                    "arming a barrier wait. Only a chain_barrier may name a "
                    "barrier_source, and only chain_barrier(source) builds one",
                )
            )
            continue
        source_key = node.barrier_source
        if source_key is None or source_key in smuggled_parents:
            continue
        source_node = compiled.nodes.get(source_key)
        if source_node is None or source_node.kind != "chain_source" or source_node.chain is None:
            diagnostics.append(
                WorkflowValidationError(
                    "E24-chain-barrier-source",
                    "error",
                    f"node {key!r} is a chain_barrier over {source_key!r}, which is "
                    "not a chain_source node of this workflow: the barrier would "
                    "wait on a chain nothing emits",
                )
            )
    return diagnostics


def _required_fields_of(model: type[BaseModel]) -> set[tuple[str, object]]:
    """The model's REQUIRED fields as (name, annotation) pairs — the
    decode's minimum contract (a payload missing any of them fails the
    member's validation; a payload carrying all of them may pass)."""
    return {
        (name, field.annotation)
        for name, field in model.model_fields.items()
        if field.is_required()
    }


def _union_members_of(annotation: object) -> tuple[type[BaseModel], ...] | None:
    """The annotation's model-union members, when the annotation IS one —
    a bare union (``A | B``, ``Union[A, B]``) or a LIST of one
    (``list[A | B]`` — the typed sum's flat shape the join consumer
    declares). ``None`` when the annotation is not a model union (a
    single model, a non-model union, a scalar) — nothing to reject."""
    from types import UnionType

    inner: object = annotation
    if get_origin(inner) is list:
        args = get_args(cast("type[object]", inner))
        if not args:
            return None
        inner = args[0]
    origin = get_origin(inner)
    if origin is not Union and not isinstance(inner, UnionType):
        return None
    members = [
        m
        for m in get_args(cast("type[object]", inner))
        if isinstance(m, type) and issubclass(m, BaseModel)
    ]
    models = tuple(dict.fromkeys(members))  # dedupe, order-preserving
    return models if len(models) >= 2 else None


def _rule_union_discriminator(compiled: CompiledWorkflow) -> list[WorkflowValidationError]:
    """E16 (the consumer discriminator rule): every body
    param decoded as a UNION of models (the typed sum's consumer face —
    the join's downstream reads ``list[ImageResult | AudioResult]``) is
    decoded by the codec's left-to-right smart union: the first member
    whose required fields the payload satisfies WINS. When two members'
    required fields stand in the subset relation, the payload of the
    RICHER member satisfies the THINNER member's contract — the decode
    picks the first-annotated member and the richer member's own fields
    silently never surface (the mispick: field-identical members are the
    guaranteed face — every payload decodes as the first member).

    the LAW, picked by the reads (the members' declared fields are the
    only evidence the compile has):

    * field-identical required faces (each member's required fields the
      other's too) — the mispick is GUARANTEED and SILENT: the hard
      refusal. The fix is a Literal discriminator field on each member
      (``kind: Literal["image"]``) — the discriminated union decodes by
      the tag, never by the field-count luck;
    * one-directional subset (the richer member's payloads decode as
      the thinner) — the mispick risk NAMED: the warning. The fix is
      the same Literal discriminator;
    * distinct (each member requires a field the other lacks) — clean:
      the thinner member's validation FAILS on the missing required
      field, the union falls through to the true member.

    The walk covers every body the runner injects into (the steps, the
    map's item children, the route's arms, the loop bodies). An
    unresolvable-annotations body SKIPS (the zero-false-positive
    doctrine — a guess is never rejected)."""
    diagnostics: list[WorkflowValidationError] = []
    for node in compiled.nodes.values():
        checks: list[tuple[str, Callable[..., object]]] = []
        if node.body is not None:
            checks.append((node.key, node.body))
        if node.map_item is not None:
            checks.append((f"{node.key}.item", node.map_item))
        if node.map_arms is not None:
            for tag, arm in node.map_arms.items():
                checks.append((route_child_key(node.key, tag), arm.body))
        if node.loop_body is not None:
            checks.append((node.key, node.loop_body))
        for owner, body in checks:
            hints = body_hints(body)
            if not hints:
                continue  # the unresolvable annotations — a guess is never rejected
            for pname, annotation in hints.items():
                if pname in ("return", "ctx"):
                    continue
                members = _union_members_of(annotation)
                if members is None:
                    continue
                for i, thinner in enumerate(members):
                    for richer in members[i + 1 :]:
                        thin_req = _required_fields_of(thinner)
                        rich_req = _required_fields_of(richer)
                        thin_in_rich = thin_req <= rich_req
                        rich_in_thin = rich_req <= thin_req
                        if thin_in_rich and rich_in_thin:
                            diagnostics.append(
                                WorkflowValidationError(
                                    "E16-union-discriminator",
                                    "error",
                                    f"{owner!r}'s param {pname!r} decodes the "
                                    f"union {thinner.__name__} | "
                                    f"{richer.__name__} whose members are "
                                    "FIELD-IDENTICAL in their required "
                                    "fields — the decode picks the FIRST "
                                    f"member ({thinner.__name__}) for EVERY "
                                    f"payload (the {richer.__name__} "
                                    "payloads decode as "
                                    f"{thinner.__name__} and its own fields "
                                    "silently never surface — the mispick "
                                    "is guaranteed, never probabilistic). "
                                    "Add a Literal discriminator field to "
                                    "each member (e.g. kind: "
                                    "Literal['image'] / Literal['audio']) "
                                    "so the union decodes by the tag",
                                )
                            )
                        elif thin_in_rich or rich_in_thin:
                            first, second = (thinner, richer) if thin_in_rich else (richer, thinner)
                            diagnostics.append(
                                WorkflowValidationError(
                                    "E16-union-discriminator",
                                    "warning",
                                    f"{owner!r}'s param {pname!r} decodes the "
                                    f"union {thinner.__name__} | "
                                    f"{richer.__name__} whose required fields "
                                    f"stand in the subset relation ({first.__name__}'s "
                                    f"are a subset of {second.__name__}'s) — "
                                    "the left-to-right decode picks "
                                    f"{first.__name__} for a "
                                    f"{second.__name__} payload whenever the "
                                    "payload satisfies the thinner contract "
                                    "(the mispick risk: the richer fields "
                                    "silently never surface). Add a Literal "
                                    "discriminator field to each member "
                                    "(e.g. kind: Literal['image'] / "
                                    "Literal['audio']) so the union decodes "
                                    "by the tag",
                                )
                            )
    return diagnostics


def _rule_gate_door(compiled: CompiledWorkflow) -> list[WorkflowValidationError]:
    """E13 (the gate door): a node's ``gates=``
    must carry DECLARATIONS (``GateDecl`` — the compile-visible shape the
    Mermaid render, the W1 timeout warning and the hold machinery read).
    Any other object wired into the declaration seat refuses by NAME (the
    message names the intruder and the fix), never a raw
    ``AttributeError`` out of W1's ``gate.timeout_s`` read."""
    diagnostics: list[WorkflowValidationError] = []
    for node in compiled.nodes.values():
        for gate in node.gates:
            if isinstance(gate, GateDecl):  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: a non-declaration object can ride the tuple at runtime (the graph is public, mutable data), so the isinstance is the check; statically the tuple claims GateDecl.
                continue
            # The natural intruder is the payload model CLASS itself; name
            # what the author wrote, never its metaclass.
            intruder = gate.__name__ if isinstance(gate, type) else type(gate).__name__  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: same public-mutable-graph lie as the check above; at runtime a class or any object rides the tuple.
            diagnostics.append(
                WorkflowValidationError(
                    "E13-gate-door",
                    "error",
                    f"node {node.key!r} holds {intruder} in its "
                    "gates= — that is not a gate declaration. "
                    "Declare the hold with GateDecl(name=…, payload_models=(…), "
                    "timeout_s=…) — the declaration is what the compile's hold "
                    "nodes, the timeout warning and the delivery runtime read.",
                )
            )
    return diagnostics


#: The AST containers whose interior makes a wait conditional — the
#: static walk cannot prove a call inside one never fires (the
#: zero-false-positive bound E14's rule text spells).
_CONDITIONAL_CONTAINERS = (
    ast.If,
    ast.Try,
    ast.For,
    ast.AsyncFor,
    ast.While,
    ast.With,
    ast.AsyncWith,
    ast.Match,
    ast.ExceptHandler,
)


class _WaitSite:
    """one statically-readable ``ctx.wait_signal`` call (the E14/W4/W5
    walk's facts): the payload models' SOURCE names (``None`` = the
    argument is not a statically-resolvable tuple/name — the dynamic
    dispatch the compile never guesses at), the literal ``timeout_s=``
    kwarg when the call declares one, and whether the call sits in a
    conditional interior."""

    __slots__ = ("conditional", "names", "timeout_s")

    def __init__(
        self, names: tuple[str, ...] | None, timeout_s: float | None, conditional: bool
    ) -> None:
        self.names = names
        self.timeout_s = timeout_s
        self.conditional = conditional


def _wait_signal_sites(body: object) -> list[_WaitSite] | None:
    """The body's wait sites, STATICALLY read (the E4/E9 signature-read
    machinery's source-level extension): an AST walk over the body's own
    source, collecting every ``.wait_signal`` attribute call.

    Returns ``None`` when the body's source is not readable (a builtin,
    a partial, a syntax the walk cannot parse) — the caller SKIPS (the
    zero-false-positive doctrine: a guess is never rejected). The
    wrapper forms are unwrapped first (:func:`inner_fn` — the
    ``@app.actor`` handle's source is the INNER function's)."""
    # own_source — the unwrap + the slice-identity guard + the parse-family
    # skip. the fence's exec'd bodies, the builtins, the partials, the wrapper
    # — every unreadable or unprovable source skips (a guess is never
    # rejected).
    source = own_source(body)
    if source is None:
        return None
    tree = ast.parse(source)

    sites: list[_WaitSite] = []

    def walk(node: ast.AST, conditional: bool) -> None:
        if isinstance(node, ast.Call):
            func = node.func
            if isinstance(func, ast.Attribute) and func.attr == "wait_signal":
                names: tuple[str, ...] | None
                first = node.args[0] if node.args else None
                if isinstance(first, ast.Tuple):
                    names = tuple(elt.id for elt in first.elts if isinstance(elt, ast.Name))
                    if len(names) != len(first.elts):
                        names = None  # a non-name element — the dispatch is not statically readable
                elif isinstance(first, ast.Name):
                    names = (first.id,)
                else:
                    names = None
                timeout: float | None = None
                for kw in node.keywords:
                    if (
                        kw.arg == "timeout_s"
                        and isinstance(kw.value, ast.Constant)
                        and isinstance(kw.value.value, (int, float))
                    ):
                        timeout = float(kw.value.value)
                sites.append(_WaitSite(names, timeout, conditional))
        for child in ast.iter_child_nodes(node):
            walk(child, conditional or isinstance(node, _CONDITIONAL_CONTAINERS))

    walk(tree, False)
    return sites


def _node_bodies(node: object) -> list[Callable[..., object]]:
    """The node's own bodies (the walks' candidate set): the step body,
    the loop driver's body, the map's item child, and the typed route's
    arm bodies — each arm runs
    as its own fork-spawned child, so an arm body's ``ctx.wait_signal``
    is a HOLD the compile surfaces must see (a walk that skipped the
    arms leaves an arm's hold row-real but compile-invisible: no
    Mermaid hold node, no W1 timeout read)."""
    bodies: list[Callable[..., object]] = []
    for candidate in (
        getattr(node, "body", None),
        getattr(node, "loop_body", None),
        getattr(node, "map_item", None),
    ):
        if candidate is not None:
            bodies.append(candidate)
    arms = getattr(node, "map_arms", None)
    if arms is not None:
        for arm in arms.values():
            body = getattr(arm, "body", None)
            if body is not None:
                bodies.append(body)
    return bodies


def _rule_gate_wiring(compiled: CompiledWorkflow) -> list[WorkflowValidationError]:
    """E14 (the gate-wiring walk): the gate seat and the bodies' waits,
    walked against each other in
    both provable directions. E2 walks the promise wiring (every
    produced promise is consumed); the gate wiring needs its own walk — a
    DECLARED gate the body never waits on, and a body's
    ``ctx.wait_signal`` with no declared gate, must both fail here, not
    validate clean.

    Two provable faces:

    * declared-never-waited — a node's ``gates=`` carries a ``GateDecl``
      and no body of the node references ``wait_signal`` AT ALL: the
      declared hold seat has no waiter. Provable, because the finding
      needs the ABSENCE of any reference (not the absence of a firing).
    * waited-never-declared — a body calls ``ctx.wait_signal`` and the
      node declares no gate: the hold is invisible to every compile
      surface (the Mermaid hold nodes, W1's timeout read, the admin's
      resolve/deliver doors — the loop declaration's own docstring names
      the invisibility).

    The conditional-interior bound: a wait inside a branch cannot be
    proven never-to-fire — that face is the documented question, the
    loop-kind mis-index W5 names (a conditional wait in a LOOP body
    mis-indexes the answer cursor). The static walk never guesses: an
    unreadable body (a builtin, a partial, an unparseable source) SKIPS
    the node — a guess is never rejected."""
    diagnostics: list[WorkflowValidationError] = []
    for node in compiled.nodes.values():
        # The bodies' owners: the waits are read per body and the warning
        # names the body's
        # own address — the arm child's derived key
        # (``<source>.item:<tag>``) for an arm body, the node's key for
        # its own (the address, never a bare "node X's body", whatever
        # body waited).
        owned: list[tuple[str, Callable[..., object]]] = []
        for candidate, owner in (
            (node.body, node.key),
            (node.loop_body, node.key),
            (node.map_item, f"{node.key}.item"),
        ):
            if candidate is not None:
                owned.append((owner, candidate))
        if node.map_arms is not None:
            for tag, arm in node.map_arms.items():
                owned.append((route_child_key(node.key, tag), arm.body))
        if not owned:
            continue
        waiting_owners: list[str] = []
        any_wait = False
        any_unreadable = False
        for owner, body in owned:
            sites = _wait_signal_sites(body)
            if sites is None:
                any_unreadable = True
                continue
            if sites:
                any_wait = True
                waiting_owners.append(owner)
        if node.gates:
            if any_wait or any_unreadable:
                continue  # a reference exists (or the walk cannot prove the absence) — not the provable case
            declared = [
                gate
                for gate in node.gates
                if isinstance(gate, GateDecl)  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: the public mutable graph can carry a foreign object past its annotation.
            ]
            if not declared:
                continue  # E13 owns the foreign object; E14 reads declarations only.
            names = ", ".join(repr(gate.name) for gate in declared)
            diagnostics.append(
                WorkflowValidationError(
                    "E14-gate-wiring",
                    "error",
                    f"node {node.key!r} declares gate(s) {names} but its "
                    "body NEVER waits — no wait_signal reference anywhere "
                    "in the body: the declared hold seat has no waiter "
                    "(work that waits for nobody). Wire the body's "
                    "ctx.wait_signal to the declared payload models, or "
                    "drop the gate declaration",
                )
            )
        elif any_wait:
            # the dangerous face is declared-never-waited (the error above —
            # "we have an approval step" shipping with no approval in it). A
            # wait with no declared gate is not a lie: the wait site is
            # self-describing (the payload models + the timeout ride the call;
            # the hold row is real; the listener, the resolve door and the
            # broadcast all work). What is lost is the compile visibility — the
            # Mermaid hold node, W1's timeout read — so this face is the
            # warning, never the refusal.
            for owner in waiting_owners:
                diagnostics.append(
                    WorkflowValidationError(
                        "E14-gate-wiring",
                        "warning",
                        f"{owner!r}'s body calls ctx.wait_signal but "
                        "declares NO gate — the hold is ROW-real (the wait "
                        "site carries the payload models and the timeout) "
                        "but COMPILE-invisible: no Mermaid hold node, no W1 "
                        "timeout read. Declare it for the compile surfaces: "
                        "step(body, …, gates=(GateDecl(name=…, "
                        "payload_models=(…), timeout_s=…),))",
                    )
                )
    return diagnostics


def _rule_fan_in_bound(compiled: CompiledWorkflow) -> list[WorkflowValidationError]:
    """E6: the fan-in bound (the error names the child-driven escape
    — the same vocabulary the engine's validators use).

    the MESSAGE NAMES the REMEDY (the refusal's own
    text must reach it): the bound (MAX_FAN_IN_PER_JOIN) and the
    remedies. the PUBLIC FACE first: at the graph wiring the remedy is
    PARTITION the MAP (batch the source's items so each join's fan-in
    stays under the bound — the smaller batches are fresh jobs, the
    data lands exact). The child-driven escape is the ENGINE's fork
    door (``ForkSpec``'s ``JoinSpec(child_driven=True)`` — the fire
    counts terminal children from the edge ledger, never a
    per-joined-row edge list); it is not a parameter on the public
    ``route``/``map_source`` wiring verbs, so the refusal must not
    teach it as one."""
    diagnostics: list[WorkflowValidationError] = []
    for node in compiled.nodes.values():
        if len(node.parents) > MAX_FAN_IN_PER_JOIN:
            diagnostics.append(
                WorkflowValidationError(
                    "E6-fan-in-bound",
                    "error",
                    f"join {node.key!r} fans in {len(node.parents)} parents — "
                    f"above the declared maximum fan-in per join "
                    f"({MAX_FAN_IN_PER_JOIN}). At the graph wiring, partition "
                    "the map (batch the source's items so each join stays "
                    "under the bound). The child-driven escape is the ENGINE's "
                    "fork door (ForkSpec's JoinSpec(child_driven=True) — the "
                    "fire counts terminal children from the edge ledger, "
                    "never a per-joined-row edge list), not a graph-verb "
                    "parameter.",
                )
            )
    return diagnostics


def _rule_eternal_wait(compiled: CompiledWorkflow) -> list[WorkflowValidationError]:
    """W1: a gate with no declared timeout — probably wrong, never a
    refusal (the warning class; the timer-policy matrix is the hold machinery's). The
    walk reads only ``GateDecl`` declarations: a foreign object in
    ``gates=`` (the door-confusion E13 rejects) is SKIPPED here — the
    rule walk never crashes on a declaration lie (the raw
    ``AttributeError`` out of this walk was the finding's own
    finding)."""
    diagnostics: list[WorkflowValidationError] = []
    for node in compiled.nodes.values():
        for gate in node.gates:
            if not isinstance(gate, GateDecl):  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: the declaration's type is a lie E13 rejects (see _rule_gate_door) — the walk's defense is the runtime check.
                continue
            if gate.timeout_s is None:
                diagnostics.append(
                    WorkflowValidationError(
                        "W1-eternal-wait",
                        "warning",
                        f"node {node.key!r} holds on gate {gate.name!r} with no "
                        "timeout — a workflow that waits forever on a human is "
                        "a support ticket; declare the deadline explicitly",
                    )
                )
    return diagnostics


def _rule_gate_timeout_split(compiled: CompiledWorkflow) -> list[WorkflowValidationError]:
    """W4 (the GATE-TIMEOUT SPLIT, cross-checked — the teardown round's
    fix): the timeout is declared in TWO places — the ``GateDecl`` (the
    compile surfaces' face) and the wait site (the runtime's arm). Where
    both are statically readable and they disagree, the drift is NAMED —
    the two sources must agree or the operator reads which side is
    which. The precedence lives on the declaration's own docstring (the
    union face): the wait site's value arms the runtime; the
    declaration feeds the compile surfaces and never arms the runtime.
    A non-literal wait timeout (a variable the compile cannot read) is
    SKIPPED — a guess is never rejected (the zero-false-positive
    doctrine)."""
    diagnostics: list[WorkflowValidationError] = []
    for node in compiled.nodes.values():
        if not node.gates:
            continue
        timeout_by_name: dict[str, float] = {}
        for gate in node.gates:
            if not isinstance(gate, GateDecl) or gate.timeout_s is None:  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: the declaration's type is a lie a runtime object can break (E13's subject, a non-declaration riding the tuple); the isinstance is the check, statically it reads unnecessary.
                continue
            # the match key is the payload model's name (the runtime's
            # own identity — the wait site's tuple names the models;
            # the Decl's name= is the free-form label the Mermaid face
            # reads).
            for model in gate.payload_models:
                timeout_by_name[getattr(model, "__name__", "")] = duration_seconds(gate.timeout_s)  # pyright: ignore[reportArgumentType]  # Why: the dict's value face is the seconds float; the None arm never reaches the read below (the truthiness guard on the dict).
        if not timeout_by_name:
            continue
        for body in _node_bodies(node):
            sites = _wait_signal_sites(body)
            if sites is None:
                continue
            for site in sites:
                if site.names is None or site.timeout_s is None:
                    continue  # the dispatch or the bound is not statically readable — skip
                for name in site.names:
                    declared = timeout_by_name.get(name)
                    if declared is not None and declared != site.timeout_s:
                        diagnostics.append(
                            WorkflowValidationError(
                                "W4-gate-timeout-split",
                                "warning",
                                f"node {node.key!r}'s gate for {name!r} declares "
                                f"timeout_s={declared:g} but its body waits with "
                                f"timeout_s={site.timeout_s:g} — the timeout is "
                                "DOUBLE-SOURCED and the sources disagree: the "
                                "WAIT SITE's value arms the runtime (the hold's "
                                "expiry), the DECLARATION feeds the compile "
                                "surfaces (the Mermaid face, W1) — align them "
                                "(the operator reads both; a silent drift is a "
                                "deadline lie on one of the two faces)",
                            )
                        )
    return diagnostics


def _rule_loop_wait_shape(compiled: CompiledWorkflow) -> list[WorkflowValidationError]:
    """W5 (the LOOP'S SHAPE LAW): the loop's answer cursor IS the row's
    iteration
    counter — iteration k's wait consumes the k-th answer. A LOOP body
    whose ``wait_signal`` sits in a CONDITIONAL interior (an ``if``, a
    ``try``, a nested loop) can SKIP a wait on some iterations: the
    counter and the answer sequence drift apart — the mis-index (the
    operator's later decision lands on the wrong iteration's consume).
    The shape law was DOCSTRING-ENFORCED ("a loop body declares one wait
    per iteration"); the conditional-wait shape is now the NAMED
    warning. The unconditional wait is the shape kept — the
    zero-false-positive bound (the plain STEP's conditional wait is
    fine: the claim-scoped cursor replays it honestly)."""
    diagnostics: list[WorkflowValidationError] = []
    for node in compiled.nodes.values():
        if node.loop_spec is None:
            continue  # the shape law is the loop's — the claim-scoped cursor owns the plain steps
        for body in _node_bodies(node):
            sites = _wait_signal_sites(body)
            if sites is None:
                continue
            for site in sites:
                if not site.conditional:
                    continue
                diagnostics.append(
                    WorkflowValidationError(
                        "W5-loop-wait-shape",
                        "warning",
                        f"loop {node.key!r}'s body waits CONDITIONALLY (the "
                        "wait_signal sits inside a branch) — the loop's "
                        "shape law is ONE wait per iteration, unconditional: "
                        "the row's iteration counter IS the answer cursor, "
                        "so an iteration that does not wait drifts the "
                        "sequence (the operator's answer consumed by the "
                        "wrong iteration). "
                        "Make the wait unconditional (a no-op refinement "
                        "arm for the skip case), or move the gate to a "
                        "plain step the loop calls",
                    )
                )
    return diagnostics


def _rule_eternal_loop(compiled: CompiledWorkflow) -> list[WorkflowValidationError]:
    """W3: the loop's "waits forever" class — the docstring's own
    promise: a loop with no ``until=``
    and NEITHER wall set can never stop on its own; the refiner runs
    until the fleet dies under it. Probably wrong, never a refusal (the
    warning class — an unbounded refiner may be exactly what a
    daemon-loop author means; the explicitness is the point)."""
    diagnostics: list[WorkflowValidationError] = []
    for node in compiled.nodes.values():
        spec = node.loop_spec
        if spec is None:
            continue
        if node.loop_until is None and spec.max_iterations is None and spec.budget_s is None:
            diagnostics.append(
                WorkflowValidationError(
                    "W3-eternal-loop",
                    "warning",
                    f"loop {node.key!r} has no until= predicate and neither "
                    "wall set (no max_iterations, no budget_s) — a loop that "
                    "waits forever: it can never stop on its own; declare "
                    "until=, max_iterations=, or budget_s= explicitly",
                )
            )
    return diagnostics


def _rule_cross_graph(compiled: CompiledWorkflow) -> list[WorkflowValidationError]:
    """E7: a promise wired from ANOTHER app's recorder (the smuggle defect's
    smuggle — recorded by the verbs at wiring time, rejected here before
    any row is written)."""
    return [
        WorkflowValidationError(
            "E7-cross-graph-promise",
            "error",
            f"node {consumer_key!r} consumes promise {parent_key!r} from a "
            "DIFFERENT workflow's recorder — a cross-graph smuggle: under a "
            "colliding key it builds a silently WRONG edge to this app's own "
            "same-named node; wire the promise from the workflow that owns it",
        )
        for consumer_key, parent_key in compiled.smuggled
    ]


def _rule_unknown_queue(compiled: CompiledWorkflow) -> list[WorkflowValidationError]:
    """W2: a node projected onto a queue this app cannot see (the
    M5's build-side face — the worker-boot fail-fast stays the runtime
    door). The warning class: the queue may be served by another app the
    same fleet hosts (probably wrong, never a refusal)."""
    if compiled.known_queues is None:
        return []  # no declared queue universe — nothing to reject
    diagnostics: list[WorkflowValidationError] = []
    for node in compiled.nodes.values():
        # The walk's faces: the
        # node's own queue and every fork child's effective queue — the
        # typed route's arms (arm.queue or the map queue) and the map's
        # own map_queue. A walk that read node.queue only would let a
        # RouteArm(queue="gp") typo build clean and the arm's children
        # would dispatch onto a queue no worker may listen on.
        projections: list[tuple[str, str]] = [(node.key, node.queue)]
        projections.append((f"{node.key}.join", node.map_queue))
        if node.map_arms is not None:
            for tag, arm in node.map_arms.items():
                effective = arm.queue or node.map_queue or node.queue
                projections.append((route_child_key(node.key, tag), effective))
        for owner, queue in projections:
            if queue in compiled.known_queues:
                continue
            diagnostics.append(
                WorkflowValidationError(
                    "W2-unknown-queue",
                    "warning",
                    f"node {owner!r} projects onto queue {queue!r} — no "
                    "workflow actor on this app declares it and TASKQ_QUEUES "
                    "does not name it: the job dispatches onto a queue no "
                    "worker may listen on (declare the queue on an "
                    "@app.actor, or add it to TASKQ_QUEUES); the worker-boot "
                    "fail-fast remains the runtime door",
                )
            )
    return diagnostics


def _rule_actor_queue_cohort(compiled: CompiledWorkflow) -> list[WorkflowValidationError]:
    """W6: the DERIVED JOIN's implicit cohort conflict, rejected at
    validate (the docshelf adoption team's F3): ``route()``'s derived
    join inherits the source's ACTOR and takes the verb's ``queue=``
    (default ``default``) — a source placed on a NON-DEFAULT queue made
    the derived join split its actor over two queues, the conflict
    discovered only at the worker's boot (the projection's
    ``WorkflowActorQueueConflictError``), ``validate()`` clean. the
    AMBUSH IS the DERIVED, UN-SPELLED COHORT: the join (and the fork's
    children) ride the map attachment's queue — when that queue differs
    from the SOURCE NODE's own queue under the same actor, the author
    never spelled the split (the verb's default ambushed them). the
    SEVERITY IS the W2 PRECEDENT'S (the same law's shape: "probably
    wrong, never a refusal — the worker-boot fail-fast stays the
    runtime door"): the wiring REPORTS the cohort conflict with the
    actor, both queues, and the remedy, and the boot projection's
    one-queue law remains the refusal door — because the SPLIT
    placement under one actor is also the estate's taught heterogeneous
    shape (the doc-ingest guide's own wiring), a graph the dev-loop
    door honors. the REMEDY for the fleet deployment: DISTINCT actor
    names per queue (e.g. ``actor='wf-gpu', queue='gpu'``), or wire
    the map/route's ``queue=`` to the source's own."""
    diagnostics: list[WorkflowValidationError] = []
    for node in compiled.nodes.values():
        # the route's join inherits the source's actor and takes the verb's
        # ``queue=`` (default ``default``) — a source on a non-default queue
        # made the derived join split the actor without the author ever placing
        # it. The plain map's ``queue=`` is the taught Shape-4 knob (the item
        # placement the doc-ingest guide wires — an explicit author choice):
        # its split stays silent here, the boot projection's one-queue law
        # remains its door.
        if node.map_arms is None:
            continue
        if node.map_queue == node.queue:
            continue
        diagnostics.append(
            WorkflowValidationError(
                "W6-actor-queue-cohort",
                "warning",
                f"the route on {node.key!r} derives its join on queue "
                f"{node.map_queue!r} (the verb's queue=, its default "
                f"'default' included) while the source node itself rides "
                f"{node.queue!r} — both under actor {node.actor!r}, and "
                "actor_config is keyed by actor (one queue per actor, the "
                "estate's own law): the worker boot's cohort projection "
                "will refuse this graph (or strand its rows) — the "
                "conflict surfaced here at the wiring instead of at the "
                "worker's 3am. For a fleet deployment, express the split "
                "placement with DISTINCT actor names per queue (the "
                "arm's RouteArm(actor=..., queue=...)), or wire the "
                "route's queue= to the source's own.",
            )
        )
    return diagnostics


def _rule_carrier_type(compiled: CompiledWorkflow) -> list[WorkflowValidationError]:
    """E8: enforce the loop's carrier-type declaration — compare the declared
    ``carry_type=`` (or the model instance passed as ``initial=``) against
    the body's ``Refine[...]`` feedback type. When both are unrelated Pydantic
    models, fail validation; when either is undeclared or unresolvable, allow
    it without false positives."""
    from types import UnionType
    from typing import get_args, get_origin

    from taskq.workflows.api._loop import Refine

    diagnostics: list[WorkflowValidationError] = []
    for node in compiled.nodes.values():
        spec = node.loop_spec
        if spec is None or node.loop_body is None:
            continue
        # The carry's typed split: the
        # carrier-type is its own declared field — the model the body's
        # Refine[Feedback] must match. It is derived from the initial
        # carry when the author passed a model instance (the instance
        # carries its own type); a dict/list/scalar carry declares no
        # model — the check is skipped, never guessed (a silent
        # no-check would conflate the two).
        carry_model = spec.carry_type
        if carry_model is None:
            continue  # no declared model — nothing to enforce against
        hints = body_hints(node.loop_body)
        returned = hints.get("return")
        if returned is None:
            continue
        origin = get_origin(returned)
        members = list(get_args(returned)) if origin is Union or origin is UnionType else [returned]
        for member in members:
            if get_origin(member) is not Refine:
                continue
            (feedback,) = get_args(member)
            if (
                isinstance(feedback, type)
                and issubclass(feedback, BaseModel)
                and feedback is not carry_model
                and not issubclass(feedback, carry_model)
            ):
                diagnostics.append(
                    WorkflowValidationError(
                        "E8-carrier-type",
                        "error",
                        f"loop {node.key!r} declares carry "
                        f"{carry_model.__name__} but its body refines with "
                        f"{feedback.__name__} — unrelated carrier models: "
                        "the thread promises data the next iteration "
                        "cannot receive",
                    )
                )
    return diagnostics


def _rule_loop_promise_carry(compiled: CompiledWorkflow) -> list[WorkflowValidationError]:
    """E11: the loop's initial carry is a VALUE, never a promise handle.

    LOOP-PARENTS GAP (probe-rejected at this head): ``loop()``'s
    signature takes no ``*args`` — a parent's result cannot be wired as
    an edge — so an author who passes a ``Promise`` as ``initial=`` (the
    natural reading of "the loop starts from the parent's result")
    threaded the HANDLE itself into the carry: ``jsonable(Promise)``
    raises ``UnencodableValue`` at the first CLAIM — mid-flow, untyped
    by any compile rule, after the rows exist. The refusal belongs at
    the construction door: the promise handle is refused here, with the
    named fix (await-shape: wire the parent's result into a first STEP
    whose body returns the initial carry, and start the loop from THAT
    value — or read the parent's result in the loop body via
    ``ctx.substep``). The rule reads the handle's own identity (a
    ``Promise`` instance), never its static type — the smuggle-check's
    shape."""
    from taskq.workflows.api._graph import Promise

    diagnostics: list[WorkflowValidationError] = []
    for node in compiled.nodes.values():
        spec = node.loop_spec
        if spec is None:
            continue
        if isinstance(spec.initial_carry, Promise):
            diagnostics.append(
                WorkflowValidationError(
                    "E11-loop-promise-carry",
                    "error",
                    f"loop {node.key!r}'s initial= is a promise handle "
                    f"(wired from {spec.initial_carry.key!r}) — the loop's "
                    "initial carry is a VALUE, never a handle: the handle "
                    "cannot ride the row (the first claim died "
                    "UnencodableValue mid-flow), and the loop takes no "
                    "promise args. Wire the parent's result through a "
                    "first step whose body returns the initial carry and "
                    "start the loop from that step's promise, or read the "
                    "parent's result inside the body (ctx.substep).",
                )
            )
            continue
        # a promise handle nested inside the carry — a dict's value, a list
        # element, a model's field — dies the same death the bare handle does
        # (the rehydration's own walk — ``encode_data_arg`` — walks dicts,
        # lists, and models, and the nested handle passes through it unchanged
        # into the jsonb write, where the first claim of the resume loop dies
        # untyped). The validator walks the same structure the rehydration
        # walks, so the construction door refuses every shape the runtime
        # cannot encode.
        nested = _nested_promise(spec.initial_carry)
        if nested is not None:
            diagnostics.append(
                WorkflowValidationError(
                    "E11-loop-promise-carry",
                    "error",
                    f"loop {node.key!r}'s initial= carries a promise "
                    f"handle NESTED in its structure (wired from "
                    f"{nested!r}) — the loop's initial carry is a "
                    "VALUE, never a handle, at ANY depth: the nested "
                    "handle cannot ride the row (the first claim after "
                    "the crash died UnencodableValue mid-reclaim), and "
                    "the loop takes no promise args. Wire the parent's "
                    "result through a first step whose body returns the "
                    "carry VALUE and start the loop from that step's "
                    "promise, or read the parent's result inside the "
                    "body (ctx.substep).",
                )
            )
    return diagnostics


_NESTED_WALK_DEPTH = 8


def _nested_promise(value: object, depth: int = 0) -> object | None:
    """The carry's STRUCTURE walk: the promise handle at any depth the
    rehydration's codec can reach — dict values (and keys' faces aside,
    only the values ride the walk the codec does), list/tuple elements,
    and pydantic model FIELDS (``model_dump`` walks them the same way).
    Depth-bounded (the carry is a value, not a graph); a cycle is the
    author's own recursion and the bound ends the walk honestly. Returns
    the FOUND HANDLE's KEY (the message names it) or None."""
    from taskq.workflows.api._graph import Promise

    if depth > _NESTED_WALK_DEPTH:
        return None
    if isinstance(value, Promise):
        return str(value.key)
    if isinstance(value, dict):
        # The narrowing lands `dict[Unknown, Unknown]` (the carry is a
        # value of declared `object`); the cast pins the walk's element
        # type — the walk reads VALUES only.
        mapping = cast("dict[object, object]", value)
        for v in mapping.values():
            found = _nested_promise(v, depth + 1)
            if found is not None:
                return found
        return None
    if isinstance(value, (list, tuple, set, frozenset)):
        members = cast(
            "tuple[object, ...]", value if isinstance(value, tuple) else tuple(cast("Any", value))
        )
        for v in members:
            found = _nested_promise(v, depth + 1)
            if found is not None:
                return found
        return None
    if isinstance(value, BaseModel):
        fields: dict[str, object] = dict(value.__dict__)
        for v in fields.values():
            found = _nested_promise(v, depth + 1)
            if found is not None:
                return found
    return None


def _rule_join_for_progress(compiled: CompiledWorkflow) -> list[WorkflowValidationError]:
    """W7 (the display-only warning class): a join whose only reader is the explorer's display —
    the JOIN-FOR-PROGRESS anti-pattern — warns at validate. The
    detectable shape: a join node (a gather, or the map's auto-join)
    whose promise the wiring SUNK (``sink(...)`` — the declared
    no-dataflow-consumer marker). The blocking join's rows-only semantics
    (the progress-read warning's) make the DAG wait on a display question; the read-side
    ``aggregate=`` fn (the map declaration) answers the same question
    mid-flight, unblocked. Advisory — the aggregate may be dataflow in
    spirit and sunk for wiring economy; the warning names the door."""
    diagnostics: list[WorkflowValidationError] = []
    for node in compiled.nodes.values():
        if node.kind not in ("gather", "map_join"):
            continue
        if node.key in compiled.sunk:
            diagnostics.append(
                WorkflowValidationError(
                    "W7-join-for-progress",
                    "warning",
                    f"join {node.key!r} is sunk — its only reader is the "
                    "explorer's display, and the DAG still blocks on it (a "
                    "join is for DATAFLOW): declare the map's "
                    "``aggregate=`` fn (the read-side aggregate — "
                    "mid-flight, unblocked) instead",
                )
            )
    return diagnostics
