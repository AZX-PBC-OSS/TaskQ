"""Plan-node walker shared by the dispatch scaling oracles.

Every dispatch scaling oracle asserts deterministic ``EXPLAIN (ANALYZE,
FORMAT JSON)`` row work rather than wall time, and each needs the same
flattening of PostgreSQL's plan tree (``Actual Rows`` is per loop and
``Actual Loops`` is the node's execution count, so their product is the
node's row work). This module owns that traversal (``plan_tree``) and the
one projection every backlog oracle shares; the accounting axes specific to
a single oracle (only ``jobs`` rows, only one relation, only one alias) stay
in their own modules as one-line projections over it rather than as
divergent copies of the walk. Oracles that need a node's own keys (``Index
Name``, ``Index Cond``, ``Filter``, ``Subplan Name``) walk ``plan_tree``
directly.
"""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any, NamedTuple


class PlanNodeWork(NamedTuple):
    """One plan node's accounting inputs.

    ``rows`` is the node's per-loop output; ``rows_removed`` is the rows it
    read and discarded (a rejected row is work too); ``loops`` is how many
    times the node ran. ``relation`` and ``alias`` are ``None`` for nodes
    that read no relation, and ``label`` is the human-readable name the
    oracles quote in their failure messages.
    """

    rows: float
    loops: int
    label: str
    relation: str | None
    alias: str | None
    rows_removed: float


def plan_tree(plan: dict[str, Any]) -> Iterator[dict[str, Any]]:
    """Walk *plan* depth-first, yielding each raw plan node.

    The traversal every oracle shares; a node's own keys (``Index Name``,
    ``Index Cond``, ``Filter``, ``Subplan Name``) are only available here.
    """
    stack: list[dict[str, Any]] = [plan]
    while stack:
        node = stack.pop()
        yield node
        stack.extend(node.get("Plans") or [])


def plan_nodes(plan: dict[str, Any]) -> Iterator[PlanNodeWork]:
    """Walk *plan* depth-first, yielding one :class:`PlanNodeWork` per node."""
    for node in plan_tree(plan):
        relation = node.get("Relation Name")
        alias = node.get("Alias")
        node_type = str(node.get("Node Type", "unknown node"))
        yield PlanNodeWork(
            rows=float(node.get("Actual Rows", 0) or 0),
            loops=int(node.get("Actual Loops", 1) or 1),
            label=node_type if relation is None else f"{node_type} on {relation}",
            relation=relation,
            alias=alias if isinstance(alias, str) else None,
            rows_removed=float(node.get("Rows Removed by Filter", 0) or 0)
            + float(node.get("Rows Removed by Join Filter", 0) or 0),
        )


def plan_node_row_counts(plan: dict[str, Any]) -> list[tuple[float, str]]:
    """``(rows * loops, node label)`` for every plan node, widest first.

    ``Actual Rows`` is per loop and ``Actual Loops`` is the node's execution
    count, so the product is the node's total row work - exact for a fixed
    seed. Every row is counted as it came out of the node; a node's filtered
    or joined-away rows are NOT part of this axis (the paused-backlog oracle,
    which needs them, projects its own ``jobs``-only sum).
    """
    counted = [(node.rows * node.loops, node.label) for node in plan_nodes(plan)]
    counted.sort(reverse=True)
    return counted
