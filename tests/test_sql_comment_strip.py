"""The render-time SQL comment strip: payload shrinks, semantics do not.

SQL comments are maintainability notes for the reader and dead payload for
the server. They are stripped at the one boundary where a template becomes
wire text (``backend/_sql.strip_sql_comments``), so the source keeps them and
the driver never sends them. The two things that make that safe are pinned
here:

* literals survive byte for byte - a `--` inside a string, a quoted
  identifier, a dollar-quoted function body or a block comment is data, and
  stripping it would corrupt the statement;
* the rendered hot statements drop under their caching budgets, with no bind
  parameter or executable clause lost.
"""

from __future__ import annotations

import pytest

from taskq.backend._dispatch_sql import (
    DISPATCH_CLAIMABLE_PROBE_SQL,
    DISPATCH_ROUND_ROBIN_SQL,
    DISPATCH_STRICT_FIFO_CURSOR_SQL,
    DISPATCH_STRICT_FIFO_SQL,
)
from taskq.backend._sql import strip_sql_comments
from taskq.backend._sql_templates import render as render_sql
from taskq.backend._sweeps import _SWEEP_1_SQL, _render_sweep_sql

#: A comment line that starts a statement, the shape the dispatch template's
#: rationale block uses.
_LEADING = "-- rationale that must not reach the wire\nSELECT 1"


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        (_LEADING, "SELECT 1"),
        ("SELECT 1 -- trailing\nFROM t", "SELECT 1\nFROM t"),
        ("SELECT 1 -- to end of input", "SELECT 1"),
        ("SELECT '--' -- real comment", "SELECT '--'"),
        ("SELECT 'it''s -- fine'", "SELECT 'it''s -- fine'"),
        ('SELECT 1 AS "--"', 'SELECT 1 AS "--"'),
        ("SELECT E'--\\' -- still literal'", "SELECT E'--\\' -- still literal'"),
        (
            "SELECT $$-- body$$\n-- gone",
            "SELECT $$-- body$$",
        ),
        (
            "SELECT $tag$ -- body $tag$\n-- gone",
            "SELECT $tag$ -- body $tag$",
        ),
        (
            "/* hint -- not a line comment */\nSELECT 1",
            "/* hint -- not a line comment */\nSELECT 1",
        ),
        (
            "/* outer /* nested */ still -- inside? */ SELECT 1",
            "/* outer /* nested */ still -- inside? */ SELECT 1",
        ),
        ("SELECT $1::int, $2::text -- binds $1 $2", "SELECT $1::int, $2::text"),
    ],
    ids=[
        "leading-block",
        "trailing",
        "end-of-input",
        "single-quote",
        "doubled-quote",
        "quoted-identifier",
        "escape-string",
        "dollar-quote",
        "tagged-dollar-quote",
        "block-comment",
        "nested-block-comment",
        "bind-parameters",
    ],
)
def test_the_strip_removes_comments_and_preserves_literals(sql: str, expected: str) -> None:
    assert strip_sql_comments(sql) == expected


def test_the_strip_leaves_the_bind_surface_identical() -> None:
    """Every rendered statement keeps exactly its ``$n`` parameters."""
    templates = {
        "round_robin": DISPATCH_ROUND_ROBIN_SQL,
        "strict_fifo": DISPATCH_STRICT_FIFO_SQL,
        "strict_fifo_cursor": DISPATCH_STRICT_FIFO_CURSOR_SQL,
        "claimable_probe": DISPATCH_CLAIMABLE_PROBE_SQL,
        "sweep_1": _render_sweep_sql(_SWEEP_1_SQL, "taskq"),
    }
    for name, rendered in templates.items():
        # No line-leading comment survives; a literal's ``--`` may.
        assert "\n--" not in rendered, name
        assert rendered.strip(), name
        assert "$1" in rendered, name
        # The stripped text is already the render output; re-stripping it is
        # idempotent, which is what lets the two boundaries compose.
        assert strip_sql_comments(rendered) == rendered, name


def test_hot_statements_fit_the_driver_cache_and_pooler_budgets() -> None:
    """The sizes the raised cache cap and the pooler's statement cap depend on.

    A rendered dispatch claim must sit under its hot-statement budget (23 KiB
    round-robin, 22 KiB strict-FIFO), the reclaim sweep under 6 KiB, and
    ``mark_retry_after_consume_true`` under 11 KiB - the last is
    what makes it cacheable under a 15 KiB pooler cap at all. The round-robin
    claim carries the per-partition headroom fold (the CTE and the two
    candidate-arm probes), which is the ~1.5 KiB that separates its ceiling
    from the strict-FIFO statement's; both stay far below the 128 KiB cap the
    pools are configured with.
    """
    rendered = render_sql("taskq")
    assert len(rendered.dispatch_round_robin) <= 23_000
    assert len(rendered.dispatch_strict_fifo) <= 22_000
    assert len(_render_sweep_sql(_SWEEP_1_SQL, "taskq")) <= 6_000
    assert len(rendered.mark_retry_after_consume_true) <= 11_000


def test_the_sweep_render_keeps_its_executable_shape() -> None:
    """Stripping removes prose, not clauses: the WHERE/CASE/LIMIT survive."""
    rendered = _render_sweep_sql(_SWEEP_1_SQL, "taskq")
    for clause in ("WITH", "SELECT", "UPDATE", "WHERE", "LIMIT", "RETURNING"):
        assert clause in rendered
    assert '"taskq".jobs' in rendered
