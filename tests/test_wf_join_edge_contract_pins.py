"""Structural pins for the join parent-edge contract's single spelling.

``_sql_status.join_parent_unresolved_predicate`` is shared by three statements
(``REDERIVE_SWEEP_SQL`` / ``SWEEP_FIRE_SQL`` counts CTEs and
``_DECREMENT_ZERO_GUARD_SQL``) so the sweep and the direct finalize path cannot
disagree about when a join parent-edge counts as resolved. That guarantee is a
property of the STATEMENT TEXT, so it cannot be pinned behaviourally: a site
that re-inlined an equivalent literal would keep every behavioural test green
and only drift once someone edited one copy. These pins read the emitted text.

Same for the vocabulary the predicates are built from: ``TERMINAL_STATUS_SQL``
and ``FAILURE_TERMINAL_STATUSES_SQL`` are both derived from
``statemachine.TERMINAL_STATUSES`` — pinned here against the state machine so a
status added there cannot leave the SQL behind.
"""

from __future__ import annotations

import pytest

from taskq.backend.statemachine import TERMINAL_STATUSES
from taskq.workflows._sql_finalize import _DECREMENT_ZERO_GUARD_SQL
from taskq.workflows._sql_status import (
    FAILURE_TERMINAL_STATUSES_SQL,
    join_parent_failed_required_predicate,
    join_parent_unresolved_predicate,
)
from taskq.workflows._sql_sweep import REDERIVE_SWEEP_SQL, SWEEP_FIRE_SQL

#: The non-absorbing-non-success terminals: the failure class the join
#: contract folds together. Everything else in TERMINAL_STATUSES either
#: resolves (succeeded) or resolves nothing (cancelled).
_EXPECTED_FAILURE_CLASS = {"failed", "crashed", "abandoned"}


def _members(sql_set: str) -> set[str]:
    return {
        member.strip().strip("'") for member in sql_set.strip("()").split(",") if member.strip()
    }


def test_failure_class_vocabulary_is_the_state_machines() -> None:
    assert _members(FAILURE_TERMINAL_STATUSES_SQL) == _EXPECTED_FAILURE_CLASS
    assert set(TERMINAL_STATUSES) - {"succeeded", "cancelled"} == _EXPECTED_FAILURE_CLASS, (
        "the join contract's failure class no longer covers the state machine's "
        f"terminals: {sorted(set(TERMINAL_STATUSES) - _EXPECTED_FAILURE_CLASS)}"
    )


@pytest.mark.parametrize(
    ("parent_alias", "edge_alias"),
    [("p", "e"), ("p2", "e2"), ("parent", "edge")],
)
def test_the_predicates_are_self_contained_groups(parent_alias: str, edge_alias: str) -> None:
    """A caller ANDs or ORs the predicate without re-grouping it — the group is
    what stops an OR-chain from dropping a site's own ``AND`` legs."""
    for predicate in (
        join_parent_unresolved_predicate(parent_alias, edge_alias),
        join_parent_failed_required_predicate(parent_alias, edge_alias),
    ):
        rendered = predicate.strip()
        assert rendered.startswith("("), rendered
        assert rendered.endswith(")"), rendered
        # every alias the caller passed is used, and no alias is hard-wired
        assert f"{parent_alias}.status" in rendered, rendered
        assert f"{edge_alias}.failure_policy" in rendered, rendered
        # render-token free: the shared text must survive the plain path that
        # substitutes nothing but the schema
        assert "{" not in rendered and "}" not in rendered, rendered


def test_both_sweep_count_ctes_splice_the_shared_predicates() -> None:
    unresolved = join_parent_unresolved_predicate("p", "e")
    failed_required = join_parent_failed_required_predicate("p", "e")
    # REDERIVE_SWEEP_SQL spells the failed-required contract twice, both from the
    # shared predicate: the ``counts`` CTE's trigger and the ``blocked_required``
    # arm's causal-parent probe (the stamp names the parent the trigger counted).
    # SWEEP_FIRE_SQL has no heal arm, so it carries the trigger only.
    for name, statement, failed_required_sites in (
        ("REDERIVE_SWEEP_SQL", REDERIVE_SWEEP_SQL, 2),
        ("SWEEP_FIRE_SQL", SWEEP_FIRE_SQL, 1),
    ):
        assert statement.count(unresolved) == 1, (
            f"{name} no longer builds its `unterminal` filter from "
            "join_parent_unresolved_predicate — a re-inlined spelling has "
            "reintroduced the drift the shared predicate exists to close"
        )
        assert statement.count(failed_required) == failed_required_sites, (
            f"{name} no longer builds every failed-required filter from "
            "join_parent_failed_required_predicate"
        )
        # the site's own edge legs stay at the site
        assert "e.child_id IS NOT NULL" in statement, name
        assert "p.id IS NOT NULL" in statement, name


def test_zero_guard_keeps_its_edge_existence_leg_and_splices_the_shared_predicate() -> None:
    unresolved = join_parent_unresolved_predicate("p2", "e2")
    assert _DECREMENT_ZERO_GUARD_SQL.count(unresolved) == 1, (
        "_DECREMENT_ZERO_GUARD_SQL no longer splices the shared unresolved-edge "
        "predicate — the direct path's zero transition has its own spelling again"
    )
    # ``p2.id IS NULL`` is the guard's own leg (a dangling sibling edge), and it
    # must stay OUTSIDE the shared predicate
    assert "p2.id IS NULL" in _DECREMENT_ZERO_GUARD_SQL
    assert "p2.id IS NULL" not in unresolved
    # the guard's sibling exclusion leg is untouched
    assert "AND e2.parent_id <> $1" in _DECREMENT_ZERO_GUARD_SQL
