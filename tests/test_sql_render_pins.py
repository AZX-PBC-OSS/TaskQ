"""The shared SQL render's pins (``taskq._sql_render``).

Every statement family renders its named constant templates through one
substitution pass now — the workflows bundle, the loop and runner
families, the rootless sweep, the hitl holds, the cron tick and the
progress flush. The pins hold the contracts the unification owes:

* BYTE-EQUALITY: each family's delegate renders its template to the
  same SQL the direct substitution produced (the schema identifier
  validated, then the family's tokens, then — where the family does it
  — the doubled braces un-doubled).
* EQUAL INPUTS, EQUAL SQL: the same (template, schema) renders to the
  same SQL on every call — the memoised render's behavior contract
  (the render is keyed on the template string's value, so a module
  constant re-renders to itself and never to a stale sibling).
* VALIDATION: an invalid schema identifier raises the same ValueError
  on every call — the cache never serves an unvalidated render.
"""

import re
from collections import Counter

import pytest

from taskq._sql_render import render
from taskq.backend._dispatch_sql import (
    DISPATCH_CLAIMABLE_PROBE_CURSOR_SQL,
    DISPATCH_CLAIMABLE_PROBE_SQL,
    DISPATCH_ROUND_ROBIN_SQL,
    DISPATCH_STRICT_FIFO_CURSOR_SQL,
    DISPATCH_STRICT_FIFO_SQL,
)
from taskq.progress._flush import _FLUSH_UPDATE_SQL, _flush_update_sql
from taskq.worker.cron_loop import (
    CRON_DUE_SQL_TEMPLATE,
    CRON_LOCK_SQL_TEMPLATE,
    CRON_OVERLAP_PREFLIGHT_SQL_TEMPLATE,
    cron_due_sql,
    cron_lock_sql,
    cron_overlap_preflight_sql,
)
from taskq.workflows._sql import TERMINAL_SQL_SET, WorkflowSql
from taskq.workflows._sql_ledger import LEDGER_TERMINAL_BY_ID_SQL
from taskq.workflows._sql_sweep import (
    EDGE_ROOTLESS_RETENTION_SQL,
    render_rootless_retention_sql,
)
from taskq.workflows.api._hitl import _HOLD_AWAITED_LEDGER_SQL
from taskq.workflows.api._hitl import _render as render_hold_sql
from taskq.workflows.api._sql_loop import LOOP_ADVANCE_SQL, render_loop_sql
from taskq.workflows.api._sql_runner import (
    CLAIMABLE_NODES_SQL_TEMPLATE,
    NODE_CLAIM_SQL_TEMPLATE,
)
from taskq.workflows.api._sql_runner import (
    render_sql as render_runner_sql,
)

SCHEMAS = ["taskq", "tq_render_pin", "s"]

#: The runner exclusion's rendered marker core, pinned as a WRITTEN
#: literal — never read back from the shared renderer. This is the exact
#: text ``_SQL_TOKEN_SUBS`` substitutes for ``{wf_emit_park_core}``: the
#: renderer's marker-core projection ``C("")`` (the complete predicate
#: minus its first status leg, unqualified), single-brace canonical text.
#: A leg, order, alias, or alias-removal mutation in
#: ``backend/_sql_fragments.py`` reds this pin — the delegation claim
#: (every runner spelling renders the shared leaf) is only as strong as
#: an expected value that cannot mutate with the thing it pins.
_WF_EMIT_PARK_CORE_RENDERED = (
    'metadata @> \'{"blocking_reason":"backpressure"}\'::jsonb\n'
    '  AND metadata @> \'{"wf_deferral":'
    '{"signal":"EmitBackpressure","consume_budget":false,"attempt":0}}\'::jsonb\n'
    '  AND metadata @> \'{"wf_emit_backpressure":{"version":1}}\'::jsonb\n'
    "  AND step_key IS NOT NULL\n"
    "  AND step_key <> '__flow__'\n"
    "  AND metadata ? 'flow_id'"
)


def test_terminal_sql_set_is_the_statemachine_frozenset() -> None:
    """``TERMINAL_SQL_SET``'s docstring claims the equivalence to
    :data:`taskq.backend.statemachine.TERMINAL_STATUSES` is pinned; this is
    that pin. A terminal-status addition edits the frozenset, and the SQL
    literal must move with it or the statements that consume
    ``{terminal}`` silently keep the old vocabulary."""
    from taskq.backend.statemachine import TERMINAL_STATUSES

    members = {
        member.strip().strip("'") for member in TERMINAL_SQL_SET.strip("()").split(",") if member
    }
    assert members == set(TERMINAL_STATUSES), (
        "TERMINAL_SQL_SET has drifted from statemachine.TERMINAL_STATUSES: "
        f"SQL-only={sorted(members - set(TERMINAL_STATUSES))}, "
        f"Python-only={sorted(set(TERMINAL_STATUSES) - members)}"
    )


def test_loop_render_is_the_direct_substitution() -> None:
    for schema in SCHEMAS:
        expected = (
            LOOP_ADVANCE_SQL.replace("{schema}", schema)
            .replace("{terminal}", TERMINAL_SQL_SET)
            .replace("{{", "{")
            .replace("}}", "}")
        )
        assert render_loop_sql(LOOP_ADVANCE_SQL, schema) == expected


def test_runner_render_is_the_direct_substitution() -> None:
    """The runner family's direct substitution, BOTH templates: the
    validated schema, then the exclusion's marker core — the family's
    two substitutions, in the render's own order. The expected value is
    built from the written literal above (never the renderer), so the
    byte-equality claim pins the delegation to a text that cannot drift
    with the code it pins."""
    for template in (NODE_CLAIM_SQL_TEMPLATE, CLAIMABLE_NODES_SQL_TEMPLATE):
        for schema in SCHEMAS:
            expected = template.replace("{schema}", schema).replace(
                "{wf_emit_park_core}", _WF_EMIT_PARK_CORE_RENDERED
            )
            assert render_runner_sql(template, schema) == expected


def test_rootless_render_is_the_direct_substitution() -> None:
    for schema in SCHEMAS:
        expected = (
            EDGE_ROOTLESS_RETENTION_SQL.replace("{schema}", schema)
            .replace("{{", "{")
            .replace("}}", "}")
        )
        assert render_rootless_retention_sql(EDGE_ROOTLESS_RETENTION_SQL, schema) == expected


def test_hold_render_is_the_direct_substitution() -> None:
    for schema in SCHEMAS:
        expected = _HOLD_AWAITED_LEDGER_SQL.replace("{schema}", schema)
        assert render_hold_sql(_HOLD_AWAITED_LEDGER_SQL, schema) == expected


def test_cron_renders_are_the_direct_substitution() -> None:
    for schema in SCHEMAS:
        assert cron_lock_sql(schema) == CRON_LOCK_SQL_TEMPLATE.replace("{schema}", schema)
        assert cron_due_sql(schema) == CRON_DUE_SQL_TEMPLATE.replace("{schema}", schema)
        assert cron_overlap_preflight_sql(schema) == CRON_OVERLAP_PREFLIGHT_SQL_TEMPLATE.replace(
            "{schema}", schema
        )


def test_flush_render_is_the_direct_substitution() -> None:
    for schema in SCHEMAS:
        expected = _FLUSH_UPDATE_SQL.replace("{schema}", schema)
        assert _flush_update_sql(schema) == expected


def test_bundle_render_is_the_direct_substitution() -> None:
    for schema in SCHEMAS:
        expected = (
            LEDGER_TERMINAL_BY_ID_SQL.replace("{schema}", schema)
            .replace("{{", "{")
            .replace("}}", "}")
        )
        assert WorkflowSql.build(schema).ledger_terminal_by_id == expected


#: The dispatch claim renders' SEAT INVENTORY (issue #748's review, W2): the
#: admission seats carrying the fence - candidate/lock laterals aliased
#: ``j2`` and the terminal UPDATE's race guard aliased ``j``. A seat added
#: with the fence raises the count; a seat (and its capability InitPlan and
#: hold leg) silently dropped lowers it. The per-alias split is what makes a
#: dropped PAIR visible even if another seat is added in the same change: a
#: net-zero swap still moves the split.
#:
#: The plain and round-robin renders carry five seats; the strict-FIFO
#: CURSOR render carries six - its row-routed candidates arm is a disjoint
#: union whose second arm (the cursor-exempt override probe over
#: ``jobs_cursor_exempt_override_dispatch_idx``) is itself an admission seat
#: and carries its own hold leg.
_CLAIM_FENCE_SEATS: dict[str, dict[str, int]] = {
    "strict_fifo": {"j2": 4, "j": 1},
    "strict_fifo_cursor": {"j2": 5, "j": 1},
    "round_robin": {"j2": 4, "j": 1},
}
#: The claimable probe renders' seat inventory: two seats, both aliased
#: ``j`` (the producer-placed and assignment-routed arms). The CURSOR
#: render's row-routed arm becomes a disjoint union with a third seat (the
#: cursor-exempt override probe).
_PROBE_FENCE_SEATS: dict[str, dict[str, int]] = {
    "probe": {"j": 2},
    "probe_cursor": {"j": 3},
}


@pytest.mark.parametrize(
    "sql,variant",
    [
        (DISPATCH_STRICT_FIFO_SQL, "strict_fifo"),
        (DISPATCH_STRICT_FIFO_CURSOR_SQL, "strict_fifo_cursor"),
        (DISPATCH_ROUND_ROBIN_SQL, "round_robin"),
    ],
    ids=["strict_fifo", "strict_fifo_cursor", "round_robin"],
)
def test_every_dispatch_fence_render_refuses_a_stamped_row(sql: str, variant: str) -> None:
    """Issue #748: every rendered dispatch fence (the candidates and
    re-pended laterals, the lock steps, the terminal UPDATE's race guard)
    carries the hold-stamp leg, the in-process claim CAS's twin. The
    capability InitPlan line is rendered once per fence, so it counts them.

    The SEAT INVENTORY is exact, per render variant: five seats (four
    ``j2`` + one ``j``) on the plain and round-robin renders, six (five
    ``j2`` + one ``j``) on the strict-FIFO cursor render, whose
    cursor-exempt override union arm is itself an admission seat. A new
    seat must state its own count here (and its hold leg), and a seat that
    loses its leg — or is dropped whole with its leg and capability probe —
    fails this check instead of passing a self-referential
    ``len(legs) == fences``. The escalation row's placement guarantee is
    pinned behaviourally by
    ``tests/test_dispatch_fence_hold_backlog_depth.py::
    test_claim_fence_and_probe_fence_agree_on_a_row_shape`` (the held
    escalation-on-terminal-flow shape)."""
    expected_seats = _CLAIM_FENCE_SEATS[variant]
    fences = sql.count("(SELECT wf_exec.capable FROM wf_exec_capable wf_exec)")
    legs = re.findall(r"AND NOT (\w+)\.metadata \? 'hold'", sql)
    seats = sql.count(".step_key IS NULL")
    by_alias = dict(Counter(legs))
    assert by_alias == expected_seats, (
        f"the {variant} claim render's hold-stamp seats moved: {by_alias} (expected "
        f"{expected_seats}). Every admission seat must carry the leg; a "
        "new seat is a deliberate inventory update, never a silent append"
    )
    expected_total = sum(expected_seats.values())
    assert (fences, seats, len(legs)) == (
        expected_total,
        expected_total,
        expected_total,
    ), (fences, seats, legs)
    assert set(legs) == {"j", "j2"}  # the race guard (j) and the lateral/lock sites (j2)


@pytest.mark.parametrize(
    "sql,variant",
    [
        (DISPATCH_CLAIMABLE_PROBE_SQL, "probe"),
        (DISPATCH_CLAIMABLE_PROBE_CURSOR_SQL, "probe_cursor"),
    ],
    ids=["probe", "probe_cursor"],
)
def test_every_claimable_probe_render_refuses_a_stamped_row(sql: str, variant: str) -> None:
    """The probe fence agrees with the claim fence on held rows: a stamped
    row is never counted as routable work. An exact inventory, not a
    self-referential count - two seats on the plain probe, three on the
    cursor probe (whose row-routed arm unions the cursor-exempt override
    probe as a third seat)."""
    # Count the fence's own executable leg, not its rationale comment:
    # comments are stripped at render time (they never reach the wire).
    fences = sql.count(".step_key <> '__flow__'")
    legs = re.findall(r"AND NOT (\w+)\.metadata \? 'hold'", sql)
    by_alias = dict(Counter(legs))
    expected_seats = _PROBE_FENCE_SEATS[variant]
    assert by_alias == expected_seats, (
        f"the {variant} render's hold-stamp seats moved: {by_alias} (expected {expected_seats})"
    )
    expected_total = sum(expected_seats.values())
    assert (fences, len(legs)) == (expected_total, expected_total), (fences, legs)


def test_same_inputs_render_the_same_sql() -> None:
    """Equal (template, schema) → equal SQL, every call — the shared
    render's behavior contract (the memoised render never drifts from
    its own first answer for the same inputs). The comparison rides the
    PRODUCT renderer's exact substitutions (``{terminal}`` is the
    terminal-status set the loop statements spell) — the canonical
    renderer is ``render_loop_sql``; the shared render is its one
    mechanism, called here with the same substitution map."""
    subs: tuple[tuple[str, str], ...] = (("{terminal}", TERMINAL_SQL_SET),)
    first = render(LOOP_ADVANCE_SQL, "tq_render_pin", subs=subs, collapse_braces=True)
    second = render(LOOP_ADVANCE_SQL, "tq_render_pin", subs=subs, collapse_braces=True)
    assert first == second
    assert render_loop_sql(LOOP_ADVANCE_SQL, "tq_render_pin") == first


def test_different_schemas_render_their_own_sql() -> None:
    """A schema-carrying template renders each schema's own statement
    (the schema is the key's second half, never a global)."""
    left = render(LOOP_ADVANCE_SQL, "tq_render_a", collapse_braces=True)
    right = render(LOOP_ADVANCE_SQL, "tq_render_b", collapse_braces=True)
    assert left != right
    assert "tq_render_a" in left and "tq_render_b" not in left
    assert "tq_render_b" in right and "tq_render_a" not in right


def test_bundle_builds_equal_for_the_same_schema() -> None:
    """The hot path (the leader's sweep arms re-build per arm) renders
    the same bundle twice to the same statements."""
    assert WorkflowSql.build("tq_render_pin") == WorkflowSql.build("tq_render_pin")


def test_bundle_build_always_validates_the_schema() -> None:
    """An invalid identifier raises the same ``ValueError`` on every call,
    uninterpolated (``build`` is deliberately uncached so the suite's
    mutation pins - patch a statement constant, rebuild, prove the mutated
    arm reds - keep observing the constants as they stand)."""
    for _ in range(2):
        with pytest.raises(ValueError, match=r"invalid schema identifier"):
            WorkflowSql.build('bad"; DROP_SCHEMA taskq')


@pytest.mark.parametrize(
    "bad",
    ['bad"; DROP SCHEMA taskq', "", "has space", "up/per", "quote'schema"],
)
def test_invalid_schema_still_raises_per_call(bad: str) -> None:
    """The cache never masks validation: every call with an invalid
    identifier raises the exact ValueError, uninterpolated."""
    with pytest.raises(ValueError, match=r"invalid schema identifier"):
        render(LOOP_ADVANCE_SQL, bad, collapse_braces=True)
    with pytest.raises(ValueError, match=r"invalid schema identifier"):
        render(LOOP_ADVANCE_SQL, bad, collapse_braces=True)
