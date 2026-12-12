# ruff: noqa: S608  # Why: every query's schema identifier comes from the fixture-validated schema name and every value is $-bound; only the f-string interpolation of the schema is flagged.
"""The exact-park predicate's renderer and behavioural parity controls.

Python surfaces render one ordered seven-leg list in
``backend/_sql_fragments.py``, projected as the complete ``P(a)`` and the
marker core ``C(a)``. Written literals anchor both projections, and the
Python exclusion statements must carry the marker-core projection without
the complete output's status leg.

The real-PostgreSQL negative control places every exact marker leg on a
``pending`` node and proves it unclaimable through both doors; the
opposite-direction complete-``P`` mutant proves the control's teeth. The
installed fence, trigger, and partial-index behaviour is owned by the
real-PG fence, capability-preflight, and planner suites rather than by
reading migration source text.
"""

from __future__ import annotations

import re
from typing import Any

import asyncpg
import pytest

from taskq.testing.fixtures import ModulePgSchema

pytestmark = pytest.mark.integration

# ── The written expected spans, canonicalised for whitespace only. They are
#    independent literals, never generated from the renderer on both sides. ──

_EXPECTED_COMPLETE_J = (
    "j.status = 'scheduled' "
    'AND j.metadata @> \'{"blocking_reason":"backpressure"}\'::jsonb '
    "AND j.metadata @> "
    '\'{"wf_deferral":{"signal":"EmitBackpressure","consume_budget":false,"attempt":0}}\'::jsonb '
    'AND j.metadata @> \'{"wf_emit_backpressure":{"version":1}}\'::jsonb '
    "AND j.step_key IS NOT NULL "
    "AND j.step_key <> '__flow__' "
    "AND j.metadata ? 'flow_id'"
)

_EXPECTED_COMPLETE_UNQUALIFIED = (
    "status = 'scheduled' "
    'AND metadata @> \'{"blocking_reason":"backpressure"}\'::jsonb '
    "AND metadata @> "
    '\'{"wf_deferral":{"signal":"EmitBackpressure","consume_budget":false,"attempt":0}}\'::jsonb '
    'AND metadata @> \'{"wf_emit_backpressure":{"version":1}}\'::jsonb '
    "AND step_key IS NOT NULL "
    "AND step_key <> '__flow__' "
    "AND metadata ? 'flow_id'"
)

_EXPECTED_CORE = (
    'metadata @> \'{"blocking_reason":"backpressure"}\'::jsonb '
    "AND metadata @> "
    '\'{"wf_deferral":{"signal":"EmitBackpressure","consume_budget":false,"attempt":0}}\'::jsonb '
    'AND metadata @> \'{"wf_emit_backpressure":{"version":1}}\'::jsonb '
    "AND step_key IS NOT NULL "
    "AND step_key <> '__flow__' "
    "AND metadata ? 'flow_id'"
)

_EXPECTED_CORE_OLD = (
    'OLD.metadata @> \'{"blocking_reason":"backpressure"}\'::jsonb '
    "AND OLD.metadata @> "
    '\'{"wf_deferral":{"signal":"EmitBackpressure","consume_budget":false,"attempt":0}}\'::jsonb '
    'AND OLD.metadata @> \'{"wf_emit_backpressure":{"version":1}}\'::jsonb '
    "AND OLD.step_key IS NOT NULL "
    "AND OLD.step_key <> '__flow__' "
    "AND OLD.metadata ? 'flow_id'"
)

#: Written literal for the ``pg_catalog``-qualified park predicate used on
#: caller-owned connections whose ``search_path`` may shadow operators.
_EXPECTED_COMPLETE_J_CALLER_SAFE = (
    "j.status OPERATOR(pg_catalog.=) 'scheduled' "
    'AND j.metadata OPERATOR(pg_catalog.@>) \'{"blocking_reason":"backpressure"}\'::pg_catalog.jsonb '
    "AND j.metadata OPERATOR(pg_catalog.@>) "
    '\'{"wf_deferral":{"signal":"EmitBackpressure","consume_budget":false,"attempt":0}}\'::pg_catalog.jsonb '
    'AND j.metadata OPERATOR(pg_catalog.@>) \'{"wf_emit_backpressure":{"version":1}}\'::pg_catalog.jsonb '
    "AND j.step_key IS NOT NULL "
    "AND j.step_key OPERATOR(pg_catalog.<>) '__flow__' "
    "AND j.metadata OPERATOR(pg_catalog.?) 'flow_id'"
)

_CALLER_SAFE_OPERATOR_INVERSE = (
    (" OPERATOR(pg_catalog.=) ", " = "),
    (" OPERATOR(pg_catalog.@>) ", " @> "),
    (" OPERATOR(pg_catalog.<>) ", " <> "),
    (" OPERATOR(pg_catalog.?) ", " ? "),
    ("::pg_catalog.jsonb", "::jsonb"),
)


def _canon(text: str) -> str:
    """Whitespace canonicalisation ONLY (for single-brace true text: the
    written expected literals and the rendered Python statements)."""
    return " ".join(text.split())


def _one_span(text: str, pattern: str, what: str) -> str:
    matches = re.findall(pattern, text, re.S)
    assert len(matches) == 1, f"expected exactly one {what} span, got {len(matches)}"
    return matches[0]


class TestParkPredicateParity:
    def test_renderer_matches_the_written_literals(self) -> None:
        """The shared renderer's two projections are exactly the control's
        written literals (a mutation of any shared leg reds every
        comparison in this module — the renderer is the Python truth)."""
        from taskq.backend._sql_fragments import (
            emit_park_marker_core,
            emit_park_predicate,
        )

        assert _canon(emit_park_predicate("j")) == _canon(_EXPECTED_COMPLETE_J)
        assert _canon(emit_park_predicate("")) == _canon(_EXPECTED_COMPLETE_UNQUALIFIED)
        assert _canon(emit_park_marker_core("")) == _canon(_EXPECTED_CORE)
        assert _canon(emit_park_marker_core("OLD")) == _canon(_EXPECTED_CORE_OLD)
        # The core is the complete output minus its first leg — a
        # projection of the same list, never a second hand-written list.
        assert emit_park_marker_core("j") == emit_park_predicate("j").split("\n  AND ", 1)[1]

    def test_python_exclusions_are_the_marker_core_projection(self) -> None:
        """The three Python NOT-(…) exclusions contain the renderer's own
        marker-core output under their declared brace conventions — and
        never the complete predicate's status leg."""
        from taskq.workflows.api._sql_runner import (
            CLAIMABLE_NODES_SQL_TEMPLATE,
            NODE_CLAIM_SQL_TEMPLATE,
            render_sql,
        )

        schema = "parity_schema_probe"
        for name, template in (
            ("NODE_CLAIM_SQL_TEMPLATE", NODE_CLAIM_SQL_TEMPLATE),
            ("CLAIMABLE_NODES_SQL_TEMPLATE", CLAIMABLE_NODES_SQL_TEMPLATE),
        ):
            rendered = render_sql(template, schema)
            span = _one_span(rendered, r"AND NOT \((.*?)\)\s*AND deps_pending", name)
            assert _canon(span) == _canon(_EXPECTED_CORE), (name, span)
            assert "status = 'scheduled'" not in span, (
                name,
                "the complete predicate's status leg is forbidden in a NOT(...) exclusion",
            )
        from taskq.backend import _sweeps

        rendered = _sweeps._render_sweep_sql(_sweeps._SWEEP_3_SQL, schema)
        span = _one_span(
            rendered, r"AND NOT \((.*?)\)\s*ORDER BY scheduled_at", "sweep_scheduled_to_pending"
        )
        assert _canon(span) == _canon(_EXPECTED_CORE), span
        assert "status = 'scheduled'" not in span, (
            "the complete predicate's status leg is forbidden in the sweep's exclusion"
        )


class TestCallerSafeRendering:
    """Verify ``pg_catalog``-qualified park predicates and caller-run emit admission SQL."""

    def test_caller_safe_predicate_is_the_written_qualified_literal(self) -> None:
        from taskq.backend._sql_fragments import emit_park_predicate_qualified

        rendered = emit_park_predicate_qualified("j")
        assert _canon(rendered) == _canon(_EXPECTED_COMPLETE_J_CALLER_SAFE), rendered

    def test_caller_safe_predicate_inverts_to_the_shared_renderer(self) -> None:
        """De-qualifying the caller-safe predicate matches ``emit_park_predicate`` exactly."""
        from taskq.backend._sql_fragments import (
            emit_park_predicate,
            emit_park_predicate_qualified,
        )

        unqualified = emit_park_predicate_qualified("j")
        for qualified, plain in _CALLER_SAFE_OPERATOR_INVERSE:
            assert qualified in unqualified, (qualified, unqualified)
            unqualified = unqualified.replace(qualified, plain)
        assert _canon(unqualified) == _canon(emit_park_predicate("j")), unqualified


class TestMarkerCarryingPendingRowUnclaimable:
    """The negative real-PostgreSQL control: a `pending` node
    carrying EVERY exact marker leg is unclaimable through BOTH direct
    doors, and the complete-`P` mutant (the forbidden injection) makes it
    claimable — the opposite-direction proof the exclusion's teeth are the
    marker core, not the trigger."""

    async def _seed_marker_pending_node(
        self, conn: asyncpg.Connection, schema: str
    ) -> tuple[str, str]:
        from taskq._ids import new_uuid

        flow = str(new_uuid())
        node = str(new_uuid())
        # A live root (the terminal-flow fence must pass) and the node.
        await conn.execute(
            f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, max_attempts, '
            "retry_kind, status, step_key, metadata, fairness_key, idempotency_scope, "
            "idempotency_key) VALUES ($1, 'r17', 'default', '{}', 3, 'transient', "
            "'running', '__flow__', $2::jsonb, $3, 'workflow-run', $4)",
            flow,
            _json_dumps({"flow_id": flow}),
            flow,
            f"flow:{flow}",
        )
        marker_meta = {
            "flow_id": flow,
            "blocking_reason": "backpressure",
            "wf_deferral": {
                "signal": "EmitBackpressure",
                "consume_budget": False,
                "attempt": 0,
            },
            "wf_emit_backpressure": {
                "version": 1,
                "page_width": 2,
                "bound": 10,
                "outstanding": 10,
                "deferrals": 1,
                "wakes": 0,
                "deferred_at": "2026-11-18T09:30:00.123456+00:00",
            },
            "wf_source_logical_attempt": 1,
        }
        await conn.execute(
            f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, status, attempt, '
            "max_attempts, retry_kind, step_key, map_index, metadata, scheduled_at, "
            "created_at, fairness_key, assignment_routed, idempotency_scope, "
            "idempotency_key) VALUES ($1, 'r17', 'default', '{}', 'pending', 0, 3, "
            f"'transient', 'source', NULL, $2::jsonb, clock_timestamp(), "
            "clock_timestamp(), $3, true, 'workflow-run', $4)",
            node,
            _json_dumps(marker_meta),
            flow,
            f"wf:{flow}:source:{node}",
        )
        return flow, node

    async def test_pending_marker_row_is_unclaimable_through_both_doors(
        self,
        module_pg_schema: ModulePgSchema,
        module_pg_pool: asyncpg.Pool,
    ) -> None:
        """Both doors refuse the marker-carrying pending row; the
        complete-P mutant (the forbidden projection) reds this by making
        the row claimable — the negative control's own teeth."""
        from taskq.backend._sql_fragments import emit_park_predicate
        from taskq.workflows.api._sql_runner import (
            CLAIMABLE_NODES_SQL_TEMPLATE,
            NODE_CLAIM_SQL_TEMPLATE,
            render_sql,
        )

        schema = module_pg_schema.schema_name
        from taskq._ids import new_uuid

        worker_id = str(new_uuid())
        async with module_pg_pool.acquire() as conn:
            flow, node = await self._seed_marker_pending_node(conn, schema)
            claimable = render_sql(CLAIMABLE_NODES_SQL_TEMPLATE, schema)
            cas = render_sql(NODE_CLAIM_SQL_TEMPLATE, schema)
            # DOOR 1: the claimable read returns nothing for this flow.
            rows = await conn.fetch(claimable, flow)
            assert list(rows) == [], [dict(r) for r in rows]
            # DOOR 2: the claim CAS moves nothing.
            result = await conn.execute(cas, node, worker_id)
            assert result == "UPDATE 0", result
            # THE OPPOSITE DIRECTION (the complete-P mutant): injecting the
            # status leg into the exclusions makes the SAME row claimable
            # through both doors — the forbidden injection the parity
            # mechanism exists to prevent (and the migration's trigger
            # cannot rescue it: its WHEN covers only scheduled -> pending).
            complete_unqualified = emit_park_predicate("")
            mutant_claimable = claimable.replace(_core_span(claimable), complete_unqualified, 1)
            rows = await conn.fetch(mutant_claimable, flow)
            assert len(rows) == 1 and str(rows[0]["id"]) == node, [dict(r) for r in rows]
            mutant_cas = cas.replace(_core_span(cas), complete_unqualified, 1)
            result = await conn.execute(mutant_cas, node, worker_id)
            assert result == "UPDATE 1", result
            moved = await conn.fetchval(
                f'SELECT status::text FROM "{schema}".jobs WHERE id = $1::uuid', node
            )
            assert moved == "running", moved


def _json_dumps(obj: Any) -> str:
    import json

    return json.dumps(obj)


def _core_span(rendered: str) -> str:
    """The rendered exclusion's current core span (the mutant's splice
    point — the exact bytes the renderer produced into the template)."""
    from taskq.backend._sql_fragments import emit_park_marker_core

    core = emit_park_marker_core("")
    assert core in rendered, "the rendered statement no longer contains the shared marker core"
    return core
