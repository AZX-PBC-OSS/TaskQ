"""Parse-and-plan smoke guard over every SQL statement the package ships.

The defect class: a hard PostgreSQL syntax error committed into a shipped
statement. The stranded-jobs detector's query went out with a duplicated
``SELECT r.actor,`` line in its inner select - a ``PostgresSyntaxError``
on every tick against a real database - while the loop's mocked-connection
coverage passed in full and could never see it: a mock answers whatever
the test supplies, and parse validity is exactly what a mock cannot
supply. A guard that cannot catch that class is theatre; this file exists
so the whole class fails at authoring time.

Mechanism: ``asyncpg.Connection.prepare`` against a real, fully migrated
schema (the suite's ``module_pg_schema`` fixture). Prepare parses and
plans against the catalog with ``$n`` parameter types inferred and
executes nothing - the parse-and-validate semantics an ``EXPLAIN``
wrapper would give, without fabricating parameter values and without
running writes. A duplicated line, an unbalanced CTE, or a reference to a
renamed column all fail here, naming the statement.

Scope, stated directly:

* Every ``SqlTemplates`` dataclass field, rendered per schema through the
  module's own ``render()`` (``taskq.backend._sql_templates``). The two
  column-list tuple fields are not statements and drop out by type.
* Capability-PROBE statements whose PLAN depends on a catalog only some
  deployments answer are carved out of the PLAN demand only - keyed on
  the statement's own text (``_PLAN_ON_VANILLA_BY_DESIGN`` below), never
  a count. The carve-out's subject, the retention-policy floor probe,
  still parses here; its failure to plan on vanilla IS the designed
  fail-open input, and the syntax teeth stay on (a syntax error in the
  probe reds exactly like any other statement).
* Every module-level string constant under ``taskq.backend``,
  ``taskq.worker`` and ``taskq.ratelimit`` whose text carries a SQL
  statement keyword - walked, not listed, so a new statement fails here
  on arrival.
  Constants that are not self-contained statements are never skipped
  silently: interpolation fragments and the ``__TOKEN__`` dispatch
  template are registered in ``_COVERED_BY`` with the rendered product
  whose prepare validates them (interpolation is verbatim, so the
  product's parse covers the fragment's syntax, and a containment
  tripwire keeps the registration honest), the one prefix constant is
  prepared through the completion shape its sole call site appends, and
  the non-PostgreSQL strings (the Redis Lua sources, an operator-facing
  validation message) are registered in ``_NOT_PG_SQL`` with a marker
  tripwire.
* ``worker/leader.py``'s lease constants are module-level and walked like
  everything else. ``worker/_leader_sweeps.py``'s stranded-jobs query is no
  longer function-local: it lives in :mod:`taskq.insights`
  (``_STRANDED_JOBS_SQL``, the statement doctor and the leader's detector
  both run), outside the walk's roots, so it is registered here explicitly
  and prepared through its own ``{schema}`` render.

Deliberately out of scope: ``taskq.migrations`` (applied for real by the
migration suites and the schema fixtures), function-local SQL other than
the detector query (assembled at call sites from walked constants and
parameters - the bounded-writes audit's scope statement covers that
discipline), and top-level modules such as ``taskq.actor_config_ops`` -
the walk's roots are the three shipped subpackages above; widening them
is a one-line change when that surface wants the same guard.
"""

from __future__ import annotations

import importlib
import inspect
import pkgutil
import re
from collections.abc import Callable
from dataclasses import fields
from typing import Final

import asyncpg
import pytest

import taskq.backend
import taskq.doctor.fetchers as doctor_fetchers  # pyright: ignore[reportPrivateUsage]  # Why: the doctor package's statements are module constants outside the walk's roots; the guard prepares the production text, never a copy.
import taskq.insights
import taskq.ratelimit
import taskq.worker
from taskq.backend._batch_sql import (  # pyright: ignore[reportPrivateUsage]  # Why: the batch statements' {open_member} probe is rendered by this module's own helper and bundle; the guard renders through them so its text is the production text, never a copy.
    BatchSql,
    render_batch_sql,
)
from taskq.backend._sql import strip_sql_comments
from taskq.backend._sql_fragments import (  # pyright: ignore[reportPrivateUsage]  # Why: the sweep's {wf_park_core} probe is rendered by this module's own substitution pair; the guard renders through them so its text is the production text, never a copy.
    emit_park_marker_core,
)
from taskq.backend._sql_templates import (  # pyright: ignore[reportPrivateUsage]  # Why: rendering the production bundle through its own render() is the point of the guard; a re-derived copy would drift from the SQL that actually runs.
    SqlTemplates,
    render,
)
from taskq.constants import RECLAIM_OUTBOX_RETENTION_MULTIPLIER
from taskq.testing.fixtures import ModulePgSchema
from taskq.worker._leader_shared import complete_stale_batches_sql

pytestmark = pytest.mark.integration

_WALK_ROOTS: Final = (taskq.backend, taskq.worker, taskq.ratelimit)

# The discovery net: any module-level string carrying a statement keyword.
# The completeness test below then forces every discovered constant to be
# either prepared or explicitly registered - nothing drops out silently.
# A constant the net cannot see (a pure expression fragment with no
# statement keyword, e.g. the reclaim budget predicate) is only ever
# interpolated into a discovered statement and is validated through that
# product's prepare.
_SQL_KEYWORD_RE: Final = re.compile(
    r"\b(SELECT|INSERT|UPDATE|DELETE|WITH|VALUES|CREATE|ALTER|DROP|LISTEN|NOTIFY|COPY)\b",
    re.IGNORECASE,
)
_PLACEHOLDER_RE: Final = re.compile(r"\{(\w+)\}")
_STATEMENT_KEYWORDS: Final = frozenset({"SELECT", "INSERT", "UPDATE", "DELETE", "WITH", "VALUES"})
_DISPATCH_TOKEN_RE: Final = re.compile(r"__[A-Z_]+__")


def _leading_keyword(sql: str) -> str | None:
    """First meaningful word of *sql*, upper-cased, after stripping leading
    whitespace and ``--``/``/* */`` comments (several shipped statements open
    with a rationale banner). ``None`` when nothing but trivia remains."""
    text = sql
    while True:
        text = text.lstrip()
        if text.startswith("--"):
            text = text.partition("\n")[2]
        elif text.startswith("/*"):
            text = text.partition("*/")[2]
        else:
            break
    match = re.match(r"[A-Za-z]+", text)
    return match.group(0).upper() if match else None


def _discover_sql_constants() -> dict[str, str]:
    """Walk every module under the three in-scope packages and return
    {qualified_name: body} for module-level string constants carrying a SQL
    statement keyword.

    Re-exports resolve to the same str object and are deduplicated by
    identity. Modules whose optional dependencies are missing are skipped
    rather than failing the walk - the known-guarded shapes (the extras'
    documented ImportErrors) only; anything else re-raises.
    """
    found: dict[str, str] = {}
    seen_ids: set[int] = set()
    modules = list(_WALK_ROOTS)
    for root in _WALK_ROOTS:
        for info in pkgutil.walk_packages(root.__path__, prefix=f"{root.__name__}."):
            try:
                modules.append(importlib.import_module(info.name))
            except ImportError as exc:
                known_extras = ("taskq[",)
                if (
                    exc.args
                    and isinstance(exc.args[0], str)
                    and exc.args[0].startswith(known_extras)
                ):
                    continue
                raise
    for mod in modules:
        for name, val in inspect.getmembers(mod, lambda v: isinstance(v, str)):
            if name.startswith("__") or not _SQL_KEYWORD_RE.search(val) or id(val) in seen_ids:
                continue
            seen_ids.add(id(val))
            found[f"{mod.__name__}:{name}"] = val
    return found


# ── Render extras: placeholders production fills from sibling constants ──
#
# Every placeholder other than ``schema`` must resolve here through the
# owning module's own render inputs. A new placeholder that arrives without
# a registered source fails the render loudly - the failure says where to
# register it.


_POSITIONAL_PARAM_RE: Final = re.compile(r"\$(\d+)")


def _render_extra(placeholder: str, owning_module: str, body: str) -> object:
    if placeholder == "open_member":
        # taskq.backend._batch_sql renders {open_member} through its own
        # open_member_where("$N"), binding the batch id as the next
        # positional parameter after the ones the statement already
        # carries ($2 for the counter and completion writes, $1 for the bare
        # count). The rendered text is pinned to the production bundle by
        # the gaps test's _batch_open_member_render_matches_bundle tripwire.
        helper = getattr(importlib.import_module(owning_module), "open_member_where", None)
        if not callable(helper):
            raise AssertionError(
                f"{owning_module}.open_member_where is gone; the open-member "
                "probe's render path changed - re-review this resolver"
            )
        next_param = max((int(n) for n in _POSITIONAL_PARAM_RE.findall(body)), default=0) + 1
        return helper(f"${next_param}")
    if placeholder == "terminal_not_in":
        # Each module carrying {terminal_not_in} templates defines its own
        # _TERMINAL_NOT_IN over TERMINAL_STATUSES; rendering with the owning
        # module's constant is that module's own render path.
        value: object = getattr(importlib.import_module(owning_module), "_TERMINAL_NOT_IN", None)
        if not isinstance(value, str):
            raise AssertionError(
                f"{owning_module}._TERMINAL_NOT_IN is no longer a string; "
                "the terminal-status fragment's shape changed - re-review this resolver"
            )
        return value
    if placeholder == "outbox_multiplier":
        return RECLAIM_OUTBOX_RETENTION_MULTIPLIER
    if placeholder == "capacity_set":
        # taskq.worker.startup renders its shared actor_config upsert
        # body's {capacity_set} slot by token replacement with one of five
        # static face constants (empty for operator-owned, plus the four
        # code-owned tri-state faces, each also prepared directly via
        # constant discovery); _CODE_OWNED_CAPACITY_SET fills the raw body
        # template from the module's own render path.
        value = getattr(importlib.import_module(owning_module), "_CODE_OWNED_CAPACITY_SET", None)
        if not isinstance(value, str):
            raise AssertionError(
                f"{owning_module}._CODE_OWNED_CAPACITY_SET is no longer a string; "
                "the actor-config upsert's slot render changed - re-review this resolver"
            )
        return value
    if placeholder == "wf_park_core":
        # taskq.backend._sweeps renders _SWEEP_3_BODY's {wf_park_core}
        # slot in two steps: token replacement with the shared renderer's
        # marker core (backend/_sql_fragments.py's emit_park_marker_core)
        # encoded through double_braces, then its own .format collapse —
        # the collapse pass is what un-doubles the core's jsonb braces.
        # The harness's one-step .format inserts VALUES verbatim (never
        # re-scanned for escapes), so the value supplied here is exactly
        # what production's own collapse produces: the renderer's
        # single-brace canonical text. Rendering through it is the
        # module's own render path, never a copy; the marker core's
        # leg/order spelling is pinned independently by
        # tests/test_wf_park_predicate_parity.py.
        return emit_park_marker_core("")
    raise AssertionError(
        f"unregistered render placeholder {{{placeholder}}} on a constant in "
        f"{owning_module} - register the value production substitutes in "
        "_render_extra (from the module's own render path, never a copy)"
    )


# Constants whose owning module ships its own renderer: the guard prepares
# exactly what production executes by calling it, so no per-placeholder
# resolution can drift from the module's render path. The completeness
# test fails a stale entry (the constant renamed or gone).
_OWN_RENDERERS: Final[dict[str, Callable[[str], str]]] = {
    "taskq.worker._leader_shared:_COMPLETE_STALE_BATCHES_SQL": complete_stale_batches_sql,
}


def _render_constant(qualified: str, body: str, schema: str) -> str:
    """Render one discovered constant the way its owning module does: the
    module's own renderer when it ships one, else ``.format(schema=...)``
    plus the registered extras for any further placeholders."""
    own_renderer = _OWN_RENDERERS.get(qualified)
    if own_renderer is not None:
        return own_renderer(schema)
    placeholders = set(_PLACEHOLDER_RE.findall(body)) - {"schema"}
    if not placeholders:
        return body.format(schema=schema)
    owning_module = qualified.rsplit(":", 1)[0]
    extras = {ph: _render_extra(ph, owning_module, body) for ph in placeholders}
    return body.format(schema=schema, **extras)


# ── Registries: the discovered constants this guard does not prepare raw ──
#
# Every entry is a claim with a tripwire, same doctrine as the bounded-writes
# audit's _EXEMPT: the reason is the review, and the completeness test below
# fails a stale entry (the constant renamed, the wiring changed, the marker
# gone) as loudly as an unregistered arrival.

# Interpolation fragments and token templates, validated through the rendered
# product(s) that carry them: qualified name -> (products, marker, reason).
# A None marker pins verbatim containment - the product's text must contain
# the fragment's whole current body, which is how str.replace interpolation
# works; a str marker is a distinctive line that must survive the product's
# token substitution.
_COVERED_BY: Final[dict[str, tuple[tuple[str, ...], str | None, str]]] = {
    "taskq.backend._dispatch_sql:_DISPATCH_SQL_TEMPLATE": (
        (
            "taskq.backend._dispatch_sql:DISPATCH_STRICT_FIFO_SQL",
            "taskq.backend._dispatch_sql:DISPATCH_ROUND_ROBIN_SQL",
            "taskq.backend._dispatch_sql:DISPATCH_STRICT_FIFO_CURSOR_SQL",
        ),
        "WITH RECURSIVE params AS (",
        "the shared dispatch template still carries __TOKEN__ fragment holes; "
        "its three rendered variants are the statements production sends "
        "(plain strict-FIFO, round-robin, and the strict-FIFO cursor render)",
    ),
    "taskq.worker._leader_shared:_ROUTED_ACTOR_JOIN_SQL": (
        (
            "taskq.worker._leader_shared:_QUERY_QUEUE_DEPTH_SQL_TEMPLATE",
            "taskq.worker._leader_shared:_QUERY_QUEUE_DUE_DEPTH_SQL_TEMPLATE",
            "taskq.worker._leader_shared:_QUERY_QUEUE_DEPTH_BY_STATUS_SQL_TEMPLATE",
        ),
        "LEFT JOIN LATERAL (SELECT ac.queue",
        "the actor-assignment LATERAL join shared by the leader's three "
        "queue-depth gauges so each can project the effective routing queue; "
        "a join fragment, never a standalone statement, contained verbatim "
        "by every gauge template that splices it",
    ),
    "taskq.backend._sweeps:_SWEEP_3_BODY": (
        ("taskq.backend._sweeps:_SWEEP_3_SQL",),
        "WITH snap AS MATERIALIZED (",
        "the scheduled-wake template before its park-marker core and "
        "routing-queue token substitutions; its rendered product is the "
        "statement production sends",
    ),
    "taskq.backend._sweeps:_SWEEP_3_EFFECTIVE_QUEUE_SQL": (
        ("taskq.backend._sweeps:_SWEEP_3_SQL",),
        "COALESCE(j.queue_override, CASE WHEN j.assignment_routed",
        "the shared effective-routing expression projected on the scheduled "
        "wake RETURNING clause; a fragment, never a standalone statement, "
        "and the containment pin keeps the wake naming the dispatch route",
    ),
    "taskq.backend._dispatch_sql:_CLAIMED_ROUTING_QUEUE_SQL": (
        (
            "taskq.backend._dispatch_sql:DISPATCH_STRICT_FIFO_SQL",
            "taskq.backend._dispatch_sql:DISPATCH_ROUND_ROBIN_SQL",
            "taskq.backend._dispatch_sql:DISPATCH_STRICT_FIFO_CURSOR_SQL",
        ),
        "COALESCE(j.queue_override, CASE WHEN j.assignment_routed",
        "the shared effective-routing expression projected as each dispatch "
        "claim's claimed_routing_queue; a fragment, never a standalone "
        "statement, and the containment pin keeps every dispatch render "
        "carrying the same routing precedence",
    ),
    "taskq.backend._dispatch_sql:_RR_KEYS_CTE": (
        ("taskq.backend._dispatch_sql:DISPATCH_ROUND_ROBIN_SQL",),
        "SELECT nxt.actor, nxt.queue, nxt.fkey",
        "a CTE fragment, never a statement; interpolated verbatim into the "
        "round-robin dispatch variant. The marker pins the walk's recursive "
        "step (the seed reads the pause-filtered params array); the fragment's "
        "scan behaviour is pinned by "
        "tests/test_dispatch_paused_backlog_bound.py's EXPLAIN oracle",
    ),
    "taskq.backend._dispatch_sql:_PARTITION_HEADROOM_CTE": (
        ("taskq.backend._dispatch_sql:DISPATCH_ROUND_ROBIN_SQL",),
        "partition_headroom AS MATERIALIZED (",
        "the round-robin render's per-partition damper CTE (each polled queue's "
        "held slots inside its tenants' budgets), never a statement; the "
        "strict-FIFO renders substitute the hole with nothing, which is what "
        "keeps their text byte-identical. The access path and depth contract "
        "are pinned by tests/test_dispatch_partition_headroom_plan.py's EXPLAIN "
        "oracle",
    ),
    "taskq.backend._dispatch_sql:_PA_KEYS_CTE": (
        ("taskq.backend._dispatch_sql:DISPATCH_STRICT_FIFO_SQL",),
        "SELECT nxt.queue, nxt.actor",
        "a CTE fragment, never a statement; interpolated verbatim into the "
        "strict-FIFO dispatch variant. The marker pins the walk's recursive "
        "step (see the _RR_KEYS_CTE note); the scan behaviour is pinned by "
        "tests/test_dispatch_paused_backlog_bound.py's EXPLAIN oracle",
    ),
    "taskq.backend._dispatch_sql:_QUEUE_PAUSED_GATE_SQL": (
        (
            "taskq.backend._dispatch_sql:DISPATCH_STRICT_FIFO_SQL",
            "taskq.backend._dispatch_sql:DISPATCH_ROUND_ROBIN_SQL",
            "taskq.backend._dispatch_sql:DISPATCH_STRICT_FIFO_CURSOR_SQL",
        ),
        "AND pz.paused_at IS NOT NULL",
        "a pause-gate fragment, never a statement; _queue_paused_gate specializes "
        "its {queue_expr} slot, and the dispatch render expands it once in the "
        "params CTE whose filtered array every downstream CTE reads (the two "
        "claimable probes apply it directly, having no params CTE)",
    ),
    "taskq.backend._dispatch_sql:_ROUND_QUEUES_SQL": (
        (
            "taskq.backend._dispatch_sql:DISPATCH_STRICT_FIFO_SQL",
            "taskq.backend._dispatch_sql:DISPATCH_ROUND_ROBIN_SQL",
            "taskq.backend._dispatch_sql:DISPATCH_STRICT_FIFO_CURSOR_SQL",
        ),
        "WHERE u.q = ANY((SELECT queues FROM params)::text[])",
        "the round's pause-filtered queue set, never a statement; the dispatch "
        "render expands __ROUND_QUEUES__ at both fan-outs (the per-actor "
        "capacity probe and the label-routed candidates arm)",
    ),
    "taskq.backend._dispatch_sql:_RR_TAIL_CLAIMABLE_SQL": (
        (
            "taskq.backend._dispatch_sql:DISPATCH_STRICT_FIFO_SQL",
            "taskq.backend._dispatch_sql:DISPATCH_ROUND_ROBIN_SQL",
            "taskq.backend._dispatch_sql:DISPATCH_STRICT_FIFO_CURSOR_SQL",
        ),
        "AND rrk.queue = ANY(p.queues)",
        "the re-pended walk's claimability predicate, never a statement; "
        "__RR_TAIL_CLAIMABLE__(...) specializes its {actor_expr} slot into "
        "both dispatch variants' cohort walks",
    ),
    "taskq.backend._dispatch_sql:_STRICT_FIFO_CANDIDATES_LATERAL": (
        (
            "taskq.backend._dispatch_sql:DISPATCH_STRICT_FIFO_SQL",
            "taskq.backend._dispatch_sql:DISPATCH_STRICT_FIFO_CURSOR_SQL",
        ),
        "LIMIT $2::int * $5::int",
        "a correlated lateral fragment, never a standalone statement; "
        "interpolated into the strict-FIFO dispatch variants - the plain "
        "render substitutes its __CLAIM_CURSOR_BOUND_J2__ hole with nothing, "
        "the cursor render with the id lower bound (backend/_claim_cursor.py)",
    ),
    "taskq.backend._dispatch_sql:_STRICT_FIFO_CANDIDATES_LATERAL_PLAIN": (
        ("taskq.backend._dispatch_sql:DISPATCH_STRICT_FIFO_SQL",),
        None,
        "the candidates lateral with the claim-cursor holes resolved as the "
        "plain render resolves them (empty); a fragment, never a standalone "
        "statement - the live-planner EXPLAIN pins consume exactly this text, "
        "so the containment demand below keeps the resolution honest: if the "
        "plain render stops carrying the resolved fragment verbatim, this "
        "registration reds",
    ),
    "taskq.backend._dispatch_sql:_CURSOR_EXEMPT_UNION_J2": (
        ("taskq.backend._dispatch_sql:DISPATCH_STRICT_FIFO_CURSOR_SQL",),
        "UNION ALL",
        "the cursor render's second, disjoint candidates arm over the "
        "cursor-exempt override population; a fragment spliced into the "
        "strict-FIFO candidates lateral's exempt-union hole, validated by "
        "the cursor render that carries it",
    ),
    "taskq.backend._dispatch_sql:_CURSOR_EXEMPT_UNION_J": (
        ("taskq.backend._dispatch_sql:DISPATCH_STRICT_FIFO_CURSOR_SQL",),
        "UNION ALL",
        "the cursor render's second, disjoint has_pending arm over the "
        "cursor-exempt override population; a fragment spliced into the "
        "shared dispatch template's exempt-union hole, validated by the "
        "cursor render that carries it",
    ),
    "taskq.backend._dispatch_sql:_ROUND_ROBIN_CANDIDATES_LATERAL": (
        ("taskq.backend._dispatch_sql:DISPATCH_ROUND_ROBIN_SQL",),
        None,
        "a correlated lateral fragment, never a standalone statement; "
        "interpolated verbatim into the round-robin dispatch variant",
    ),
    "taskq.backend._dispatch_sql:_REPENDED_STRICT_FIFO_LATERAL": (
        ("taskq.backend._dispatch_sql:DISPATCH_STRICT_FIFO_SQL",),
        None,
        "a correlated lateral fragment, never a standalone statement; "
        "interpolated verbatim into the strict-FIFO dispatch variant",
    ),
    "taskq.backend._dispatch_sql:_REPENDED_ROUND_ROBIN_LATERAL": (
        ("taskq.backend._dispatch_sql:DISPATCH_ROUND_ROBIN_SQL",),
        None,
        "a correlated lateral fragment, never a standalone statement; "
        "interpolated verbatim into the round-robin dispatch variant",
    ),
    "taskq.backend._dispatch_sql:_WF_DISPATCH_FENCE_TEMPLATE": (
        (
            "taskq.backend._dispatch_sql:DISPATCH_STRICT_FIFO_SQL",
            "taskq.backend._dispatch_sql:DISPATCH_ROUND_ROBIN_SQL",
        ),
        "metadata ? 'hold'",
        "a token template (the __WF_ALIAS__/__WF_TERMINAL__ holes are "
        "substituted by _wf_dispatch_fence per alias, never .format), never "
        "a standalone statement; its rendered text rides the two dispatch "
        "variants' laterals/lock steps — B2's own fence + the execution "
        "fence's capability leg, so the guard must see it (a guard that "
        "doesn't see the fence is a window with no bars)",
    ),
    "taskq.backend._dispatch_sql:_WF_PROBE_FENCE_TEMPLATE": (
        (
            "taskq.backend._dispatch_sql:DISPATCH_CLAIMABLE_PROBE_SQL",
            "taskq.backend._dispatch_sql:DISPATCH_CLAIMABLE_PROBE_CURSOR_SQL",
        ),
        "metadata ? 'hold'",
        "the claimable probe's P3-only fence (the probe statement carries "
        "no worker identity, so the execution leg has nothing to read), a "
        "token template substituted by _wf_probe_fence per alias, never a "
        "standalone statement; its rendered text rides BOTH probes' "
        "EXISTS arms — the plain render AND the cursor-bounded arbiter "
        "(the window-expansion loop's probe): the two fences may not "
        "disagree, a cursor probe that misses the fence would answer "
        "'routable row remains' for rows the claim fence refuses — the "
        "bounded-stranding inflation the arbiter exists to bound",
    ),
    "taskq.backend._sweeps:_SWEEP_1_BODY": (
        ("taskq.backend._sweeps:_SWEEP_1_SQL",),
        "WITH lease_arm AS MATERIALIZED (",
        "an intermediate carrying the {has_budget}/{reclaim_delay} and "
        "{worker_crashed_class} holes; _SWEEP_1_SQL is the rendered statement "
        "production sends",
    ),
    "taskq.backend._sweeps:_RECLAIM_ATTEMPTS_BATCH_SQL": (
        (
            "taskq.backend._sweeps:_SWEEP_1_ATTEMPTS_BATCH_SQL",
            "taskq.worker.heartbeat:_ISOLATE_ATTEMPTS_BATCH_SQL",
        ),
        "FROM unnest($1::uuid[], $2::smallint[]",
        "the crashed-reclaim attempt batch, shared by the two paths that "
        "reclaim a running row from a dead or partitioned holder: an "
        "intermediate carrying the {error_class} hole, bound once for the "
        "sweep ('WorkerCrashed') and once for isolate_self "
        "('HeartbeatLost') - those two renders are the statements production "
        "sends, and the marker keeps both reading the same seven bound "
        "arrays",
    ),
    "taskq.backend._sweeps:_SWEEP_RESULT_TTL_GUARD_SQL": (
        ("taskq.backend._sweeps:_SWEEP_RESULT_TTL_SQL",),
        None,
        "the expiry-eats-children guard fragment (a NOT-EXISTS conjunct "
        "carrying {schema} holes), never a standalone statement; spliced at "
        "the window's LIMIT into _SWEEP_RESULT_TTL_BASE_SQL to make "
        "_SWEEP_RESULT_TTL_SQL — the rolling-deploy tolerance's fallback runs "
        "the unguarded base — so the composed product's prepare validates the "
        "guard's text (the containment needle is the fragment body itself: "
        "marker None, the strongest tripwire this table has)",
    ),
    "taskq.worker._leader_shared:_WORKFLOW_LIVENESS_GUARD_SQL": (
        (
            "taskq.worker._leader_shared:_ARCHIVE_CANDIDATE_SQL",
            "taskq.worker._leader_shared:_ARCHIVE_CANDIDATE_ACTOR_SQL",
        ),
        'JOIN "{schema}".jobs fl ON fl.id = e.flow_id',
        "a NOT-EXISTS guard fragment, never a standalone statement; "
        "composed onto the archive candidate windows (the prune + the "
        "per-actor variant) — the parent-prune hold and the held-root "
        "exclusion; the guard's rendered text is validated through the "
        "products' prepare",
    ),
    "taskq.worker._leader_shared:_EXPIRY_DELETE_ANCHOR": (
        ("taskq.worker._leader_shared:_EXPIRY_CTE_SQL",),
        None,
        "substring anchor inside _EXPIRY_CTE_SQL where _compose_expiry_sql appends "
        "the policy-floor write-arm predicate; marker None enforces that the "
        "anchor text remains verbatim inside _EXPIRY_CTE_SQL",
    ),
    "taskq.backend._dispatch_sql:_WF_ROOT_EXISTENCE_TEMPLATE": (
        (
            "taskq.backend._dispatch_sql:DISPATCH_STRICT_FIFO_SQL",
            "taskq.backend._dispatch_sql:DISPATCH_STRICT_FIFO_CURSOR_SQL",
            "taskq.backend._dispatch_sql:DISPATCH_ROUND_ROBIN_SQL",
            "taskq.backend._dispatch_sql:DISPATCH_CLAIMABLE_PROBE_SQL",
            "taskq.backend._dispatch_sql:DISPATCH_CLAIMABLE_PROBE_CURSOR_SQL",
        ),
        "wf_flow.step_key = '__flow__'",
        "the root-existence predicate shared by both dispatch fences (the "
        "claim fence and the P3-only probe), substituted per alias before the "
        "terminal/escalation tokens render; every rendered variant's prepare "
        "validates it",
    ),
    "taskq.backend._sweeps:_SWEEP_IDLE_KEYED_BUCKETS_BODY": (
        ("taskq.backend._sweeps:_SWEEP_IDLE_KEYED_BUCKETS_SQL",),
        "WITH expired AS MATERIALIZED (",
        "an intermediate carrying the quota-predicate holes; "
        "_SWEEP_IDLE_KEYED_BUCKETS_SQL is the rendered statement production sends",
    ),
    "taskq.backend._sql_fragments:JOB_FENCE_SQL": (
        (
            "taskq.backend._sql_templates:SqlTemplates.mark_retry",
            "taskq.backend._sql_templates:SqlTemplates.mark_snoozed",
            "taskq.backend._sql_templates:SqlTemplates.mark_retry_after_consume_true",
            "taskq.backend._sql_templates:SqlTemplates.mark_retry_after_consume_false",
            "taskq.backend._sql_templates:SqlTemplates.mark_interrupted",
        ),
        None,
        "a fence-conjunct fragment, never a standalone statement; interpolated "
        "verbatim into the five multi-arm terminal arbiters, so their rendered "
        "bundle fields (resolved through the prepared inventory, the arbiters "
        "are built inside render()) carry and validate its text",
    ),
    "taskq.backend._dispatch_sql:_WF_EXEC_CAPABLE_CTE": (
        (
            "taskq.backend._dispatch_sql:DISPATCH_STRICT_FIFO_SQL",
            "taskq.backend._dispatch_sql:DISPATCH_ROUND_ROBIN_SQL",
        ),
        None,
        "the execution fence's capability CTE (a WITH-list fragment keyed on "
        "params.worker_id), never a standalone statement; composed verbatim "
        "into both dispatch variants after params (the token "
        "__WF_EXEC_CAPABLE_CTE__ in _render_dispatch_sql) and into the EXPLAIN "
        "pins' wrappers verbatim (test_sweepaudit_dispatch_bound), so the "
        "rendered products validate its text",
    ),
    "taskq.backend._sql_fragments:PROGRESS_MERGE_SQL": (
        (
            "taskq.backend._sql_templates:SqlTemplates.mark_snoozed",
            "taskq.backend._sql_templates:SqlTemplates.mark_retry_after_consume_true",
            "taskq.backend._sql_templates:SqlTemplates.mark_retry_after_consume_false",
            "taskq.backend._sql_templates:SqlTemplates.mark_interrupted",
        ),
        None,
        "a SET-clause fragment (the docstring's two-line progress-merge "
        "discipline), never a standalone statement; interpolated verbatim "
        "into the four non-terminal arbiters that bind progress through the "
        "params CTE, so their rendered bundle fields (resolved through the "
        "prepared inventory, the arbiters are built inside render()) carry "
        "and validate its text",
    ),
    "taskq.backend._retention_floor:_DECISION_CHUNK_COVERAGE_SELECT": (
        ("taskq.backend._retention_floor:_DECISION_RETENTION_PROBE_SQL",),
        None,
        "TimescaleDB chunk-coverage SELECT fragment, never a standalone "
        "statement; interpolated verbatim into _DECISION_RETENTION_PROBE_SQL, "
        "which carries and validates its text",
    ),
    "taskq.backend._retention_floor:_RETENTION_PROBE_FROM": (
        (
            "taskq.backend._retention_floor:_RETENTION_POLICY_FLOOR_PROBE_SQL",
            "taskq.backend._retention_floor:_DECISION_RETENTION_PROBE_SQL",
        ),
        None,
        "shared TimescaleDB retention-probe FROM/WHERE fragment, never a "
        "standalone statement; interpolated verbatim into both retention probe "
        "queries, which carry and validate its text",
    ),
    "taskq.backend._retention_floor:_RETENTION_PROBE_SELECT": (
        (
            "taskq.backend._retention_floor:_RETENTION_POLICY_FLOOR_PROBE_SQL",
            "taskq.backend._retention_floor:_DECISION_RETENTION_PROBE_SQL",
        ),
        None,
        "shared TimescaleDB retention-probe SELECT-list fragment without FROM, "
        "never a standalone statement; interpolated verbatim into both "
        "retention probe queries, which carry and validate its text",
    ),
}

# Prefix constants completed at their sole call site: qualified name ->
# (completion suffix, reason). The suffix is the exact shape the call site
# appends; the tripwire asserts the constant stays a prefix.
_PREFIX_COMPLETIONS: Final[dict[str, tuple[str, str]]] = {
    "taskq.backend._schedules:_SCHEDULE_UPDATE_SQL": (
        " enabled = $2 WHERE id = $1 RETURNING *",
        "prefix constant; update_schedule completes it with "
        "'<col> = $n ... WHERE id = $1 RETURNING *' - validated through that "
        "completion shape",
    ),
}

# Fragments the keyword net cannot see: their bodies carry no statement
# keyword, so _discover_sql_constants never picks them up and _COVERED_BY's
# stale-check (which demands its entries stay discovered) cannot hold them.
# They are interpolated verbatim (or through their own .format binds) into
# rendered SqlTemplates fields, whose prepare validates them - but unlike a
# _COVERED_BY registration, nothing asserted the interpolation still happens.
# A refactor that hand-maintains a copy instead of interpolating one of these
# breaks the single-source contract backend/_sql_fragments.py documents ("the
# two backends cannot drift") with nothing failing. Each entry: qualified
# fragment name -> (list of (rendered-field name, format binds or None),
# reason). The tripwire below renders the fragment exactly as its consumer
# does and asserts the rendered text still appears in every named field -
# _COVERED_BY's containment demand, extended to the shapes the net is blind
# to. mark_interrupted is deliberately absent from ATTEMPT_REFUND_SQL's
# products: the interruption charges the attempt it ran (the fragment's own
# comment), so its statement must not carry the refund.
_FRAGMENTS_PASSED_INTO_PRODUCTS: Final[
    dict[str, tuple[list[tuple[str, dict[str, int] | None]], str]]
] = {
    "taskq.backend._sql_fragments:LEASE_CLEAR_SQL": (
        [
            ("mark_retry", None),
            ("mark_snoozed", None),
            ("mark_retry_after_consume_true", None),
            ("mark_retry_after_consume_false", None),
            ("mark_interrupted", None),
        ],
        "the lease-clear SET trio, interpolated verbatim into every "
        "deferral/release arm's rendered field",
    ),
    "taskq.backend._sql_fragments:ATTEMPT_REFUND_SQL": (
        [("mark_snoozed", None), ("mark_retry_after_consume_false", None)],
        "the non-consuming release's attempt refund, interpolated verbatim "
        "into the two refund arms' rendered fields",
    ),
    "taskq.backend._sql_fragments:MIN_DEFERRAL_INTERVAL_SQL": (
        [
            ("mark_retry", None),
            ("mark_snoozed", None),
            ("mark_retry_after_consume_false", None),
            ("mark_interrupted", None),
        ],
        "the non-consuming deferral floor, interpolated verbatim into the "
        "four floored arms' rendered fields",
    ),
    "taskq.backend._sql_fragments:JOB_FENCE_BOUND_SQL": (
        [
            ("mark_succeeded", {"attempt_bind": 8, "epoch_bind": 9}),
            ("mark_failed", {"attempt_bind": 8, "epoch_bind": 9}),
            ("mark_cancelled", {"attempt_bind": 5, "epoch_bind": 6}),
        ],
        "the bound fence spelling, rendered through its own .format binds "
        "(the per-statement bind positions the fragment's comment pins: "
        "$8/$9 on the succeeded/failed pair, $5/$6 on cancelled) into the "
        "three single-row terminal UPDATEs",
    ),
}

# Strings the net catches that are not PostgreSQL at all: qualified name ->
# (marker that must survive in the body, reason).
_NOT_PG_SQL: Final[dict[str, tuple[str, str]]] = {
    "taskq.backend._protocol:_QUEUE_NAME_RULE": (
        "queue name must start with",
        "an operator-facing validation message; no statement is sent",
    ),
    "taskq.ratelimit._scripts:_LUA_SRC": (
        "redis.call",
        "Lua source for Redis EVALSHA; PostgreSQL parse validation does not apply",
    ),
    "taskq.ratelimit._scripts:_REFUND_SRC": (
        "redis.call",
        "Lua source for Redis EVALSHA; PostgreSQL parse validation does not apply",
    ),
    "taskq.ratelimit._scripts:_SLIDING_WINDOW_GCRA_SRC": (
        "redis.call",
        "Lua source for Redis EVALSHA; PostgreSQL parse validation does not apply",
    ),
}

# ── The plan-on-vanilla carve-out: capability probes ──────────────────
#
# Statements keyed by a distinctive substring of the statement's own text
# (never a count, never a name that can drift silently - the completeness
# test below fails a marker nothing renders to) that are exempted from the
# plan demand only.  A capability probe's whole job is to ask the catalog
# a question some deployments cannot answer: the entry below,
# ``_RETENTION_POLICY_FLOOR_PROBE_SQL``, references
# ``timescaledb_information.hypertables`` - a view that exists only on
# TimescaleDB - so its prepare on a fully migrated vanilla schema raises
# ``UndefinedTableError``.  That is the probe's shape, not a defect: the
# UndefinedTable is the runtime's designed fail-open input, caught by the
# probe's own try in ``taskq.backend._retention_floor.retention_policy_floor``
# (the asyncpg-free module the floor moved into out of ``taskq.timescale``)
# - ``except Exception`` → debug log → None → the caller's sweep runs
# full-range, byte-identical to vanilla behavior.  That runtime contract is
# pinned where it lives: ``tests/test_timescale_retention_interplay.py``'s
# H10a (real vanilla engine: UndefinedTable → None → full-range sweeps) and
# the parse-layer fail-open pin (a row without the probe's keys reads as
# "no answer").
#
# The smoke guard keeps its parse teeth on the probe: asyncpg's ``prepare``
# fuses parse and plan, and PostgreSQL reports a syntax error before it
# ever resolves a missing relation - so on vanilla the probe's very
# ``UndefinedTableError`` is proof its parse succeeded, and any other
# error (a ``PostgresSyntaxError`` above all, but also a permission gap or
# anything not the designed catalog-missing input) reds below exactly like
# an ordinary statement's failure.  What the probe is excused from is only
# the demand that it plan against a catalog it exists to discover is
# absent.
_PLAN_ON_VANILLA_BY_DESIGN: Final[tuple[tuple[str, str], ...]] = (
    (
        "LEFT JOIN timescaledb_information.chunks",
        "taskq.doctor.fetchers:_HYPERTABLE_STATS_SQL - the hot-table statistics "
        "aggregate over a hypertable's chunks; the catalog exists only on a server "
        "with the extension, and the read is gated on the detected storage mode, so "
        "its UndefinedTable on vanilla is the designed input (the read is skipped "
        "there, and the fetcher's fail-open arm keeps the report rendered if the "
        "catalog vanishes between detection and the read)",
    ),
    (
        "timescaledb_information.hypertables",
        "taskq.backend._retention_floor:_RETENTION_POLICY_FLOOR_PROBE_SQL - "
        "the retention-policy floor capability probe; its UndefinedTable on "
        "vanilla is the runtime's designed fail-open INPUT (retention_policy_floor's "
        "except Exception → debug log → None), pinned by "
        "test_timescale_retention_interplay.py's H10a and the parse-layer pin",
    ),
)


def _plan_carve_out_reason(sql: str) -> str | None:
    """The carve-out entry whose marker *sql* carries, or ``None`` when the
    statement owes the ordinary plan guarantee."""
    for marker, reason in _PLAN_ON_VANILLA_BY_DESIGN:
        if marker in sql:
            return reason
    return None


#: The marker of a render only a PostgreSQL 19+ server can parse: the
#: capability-gated ``ON CONFLICT ... DO SELECT`` get-or-create. It is not a
#: carve-out — the parse demand is exactly as strong, on the server that has
#: the syntax. Below 19 the server cannot parse the statement AT ALL, so the
#: demand moves to the PG 19 capability lane (``tests/test_pg19_capabilities.py``
#: executes both renders there), and this guard skips them only on an older
#: server, by version rather than by allowance.
_PG19_ONLY_SQL_MARKER: Final = "DO SELECT\n"
_PG19_CAPABILITY_VERSION_NUM: Final = 190000


def _needs_pg19(sql: str) -> bool:
    """Whether *sql* uses syntax that first appeared in PostgreSQL 19."""
    return _PG19_ONLY_SQL_MARKER in sql


_STRANDED_SOURCE: Final = "taskq.insights:_STRANDED_JOBS_SQL"


def _build_inventory(schema: str) -> dict[str, list[str]]:
    """{rendered statement: [qualified source names]} for every statement the
    guard prepares. Rendered-text dedup: a module constant and the
    SqlTemplates field rendered from it are one statement with two names."""
    inventory: dict[str, list[str]] = {}

    def add(source: str, sql: str) -> None:
        inventory.setdefault(sql, []).append(source)

    for qualified, body in sorted(_discover_sql_constants().items()):
        if qualified in _NOT_PG_SQL or qualified in _COVERED_BY:
            continue
        if qualified in _PREFIX_COMPLETIONS:
            suffix = _PREFIX_COMPLETIONS[qualified][0]
            add(qualified, _render_constant(qualified, body, schema) + suffix)
            continue
        if _leading_keyword(body) in _STATEMENT_KEYWORDS:
            add(qualified, _render_constant(qualified, body, schema))
            continue
        raise AssertionError(
            f"{qualified} carries SQL keywords but is not a self-contained "
            "statement and is not registered - register it in _COVERED_BY "
            "(with the rendered product that validates it), "
            "_PREFIX_COMPLETIONS (with its call-site completion), or "
            "_NOT_PG_SQL (with the reason PostgreSQL validation does not apply)"
        )

    bundle = render(schema)
    for field in fields(SqlTemplates):
        value: object = getattr(bundle, field.name)
        if isinstance(value, str):
            add(f"taskq.backend._sql_templates:SqlTemplates.{field.name}", value)

    add(_STRANDED_SOURCE, taskq.insights._STRANDED_JOBS_SQL.format(schema=schema))  # pyright: ignore[reportPrivateUsage]  # Why: the shared stranded-jobs statement is the production text both doctor and the leader's detector run; importing it keeps the guard on the real statement instead of a restated copy.
    add(
        "taskq.insights:_STRANDED_JOBS_CORE_SQL",
        taskq.insights._STRANDED_JOBS_CORE_SQL.format(schema=schema),  # pyright: ignore[reportPrivateUsage]  # Why: also validate the core-only stranded-jobs variant used when workflows_enabled=False.
    )
    # The doctor package's own statements: none carries a ``{schema}``
    # placeholder (they bind the schema as a parameter), and the package is
    # outside the walk's roots, so they are registered here explicitly — the
    # same guard, one level of pointer away.
    # Workflow fork, review, and diff statements live under taskq.workflows,
    # which is outside the walk roots, so their rendered bundles are
    # registered explicitly.
    from taskq.workflows._sql_diff import DiffSql, diff_sql
    from taskq.workflows._sql_fork import ForkSql, fork_sql
    from taskq.workflows._sql_review import ReviewSql, review_sql

    for module_name, bundle_type, bundle in (
        ("taskq.workflows._sql_fork", ForkSql, fork_sql(schema)),
        ("taskq.workflows._sql_review", ReviewSql, review_sql(schema)),
        ("taskq.workflows._sql_diff", DiffSql, diff_sql(schema)),
    ):
        for field in fields(bundle_type):
            value: object = getattr(bundle, field.name)
            if isinstance(value, str):
                add(f"{module_name}:{bundle_type.__name__}.{field.name}", value)
    for name, body in (
        ("taskq.doctor.fetchers:_ENGINE_SETTINGS_SQL", doctor_fetchers._ENGINE_SETTINGS_SQL),  # pyright: ignore[reportPrivateUsage]  # Why: the production text the doctor runs, never a restated copy.
        (
            "taskq.doctor.fetchers:_HOT_TABLE_STATS_SQL",
            doctor_fetchers._HOT_TABLE_STATS_SQL,  # pyright: ignore[reportPrivateUsage]  # Why: the production text the doctor runs, never a restated copy.
        ),
        (
            "taskq.doctor.fetchers:_HYPERTABLE_STATS_SQL",
            doctor_fetchers._HYPERTABLE_STATS_SQL,  # pyright: ignore[reportPrivateUsage]  # Why: the production text the doctor runs, never a restated copy.
        ),
        (
            "taskq.doctor.fetchers:_MVCC_HORIZON_SQL",
            doctor_fetchers._MVCC_HORIZON_SQL,  # pyright: ignore[reportPrivateUsage]  # Why: the production text the doctor runs, never a restated copy.
        ),
    ):
        add(name, body)
    return inventory


async def test_every_shipped_statement_parses_and_plans_against_a_live_schema(
    module_pg_schema: ModulePgSchema,
) -> None:
    """Every statement the package ships parses and plans against a real,
    fully migrated schema.

    ``conn.prepare`` infers ``$n`` parameter types from the statement's own
    casts and contexts, plans against the catalog, and executes nothing - a
    syntax error (the class the mocked-connection suites cannot see) fails
    here at authoring time, naming the statement and every source constant
    that renders to it.

    The one carve-out, keyed on the statement's own text
    (``_PLAN_ON_VANILLA_BY_DESIGN``): a capability PROBE is exempt from the
    PLAN demand only, because failing to plan against a catalog it exists to
    discover is absent is the probe's designed input to the runtime's
    fail-open.  Its parse is still demanded - on vanilla the probe's
    ``UndefinedTableError`` is itself that proof (PostgreSQL reports a
    syntax error before it resolves a missing relation), and any other
    error reds like an ordinary statement's.
    """
    inventory = _build_inventory(module_pg_schema.schema_name)
    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    failures: list[str] = []
    skipped_for_version: list[str] = []
    try:
        server_version_num = await conn.fetchval(
            "SELECT current_setting('server_version_num')::int"
        )
        for sql, sources in sorted(inventory.items()):
            if _needs_pg19(sql) and server_version_num < _PG19_CAPABILITY_VERSION_NUM:
                # A PG 18 server cannot parse PG 19 syntax at all; the demand
                # moves to the PG 19 capability lane, which executes both
                # renders against a real 19 server.
                skipped_for_version.extend(sources)
                continue
            carve_out = _plan_carve_out_reason(sql)
            try:
                await conn.prepare(sql)
            except asyncpg.exceptions.UndefinedTableError as exc:
                if carve_out is None:
                    failures.append(
                        f"  {type(exc).__name__}: {str(exc).splitlines()[0]}\n"
                        f"    rendered by: {', '.join(sources)}"
                    )
                # The carved-out probe's designed vanilla input: the missing
                # catalog is the fail-open's own question, and reaching name
                # resolution proves the parse succeeded.
                continue
            except asyncpg.exceptions.PostgresError as exc:
                first_line = str(exc).splitlines()[0]
                failures.append(
                    f"  {type(exc).__name__}: {first_line}\n    rendered by: {', '.join(sources)}"
                    + (f"\n    plan carve-out: {carve_out}" if carve_out else "")
                )
    finally:
        await conn.close()
    assert not failures, (
        f"{len(failures)} shipped statement(s) failed parse/plan against a "
        "live, fully migrated schema - the defect class mocked-connection "
        "coverage cannot see:\n" + "\n".join(failures)
    )
    if server_version_num < _PG19_CAPABILITY_VERSION_NUM:
        # The skip cannot grow silently: an older server skips exactly the
        # statements that exist for PostgreSQL 19, and a new one fails here
        # until this registry is reviewed.
        assert set(skipped_for_version) == {
            "taskq.backend._sql_templates:SqlTemplates.enqueue_do_select",
            "taskq.backend._sql_templates:SqlTemplates.enqueue_batch_do_select",
        }, skipped_for_version


def test_the_guard_has_no_silent_gaps() -> None:
    """The reverse direction, same doctrine as the bounded-writes audit's
    second test: every discovered constant is prepared or registered, every
    registration is still live, and every tripwire holds.

    A standard that nothing enforces erodes - this is what enforces the
    guard's coverage claim: a new statement that is not parseable raw fails
    here until it is registered with its reason, and a registration whose
    constant, product, or marker went away fails here until it is
    re-reviewed.
    """
    schema = "sql_smoke_guard"
    discovered = _discover_sql_constants()
    inventory = _build_inventory(schema)
    prepared_sources = {name for names in inventory.values() for name in names}
    # name -> rendered body for every source that reached the inventory,
    # rendered bundle fields included: a fragment's registered products may
    # name either a discovered constant or a rendered SqlTemplates field.
    rendered_by_name = {name: sql for sql, names in inventory.items() for name in names}

    unhandled = [
        name
        for name in discovered
        if name not in prepared_sources and name not in _COVERED_BY and name not in _NOT_PG_SQL
    ]
    assert not unhandled, (
        "Discovered constants neither prepared nor registered - the guard "
        "must account for every one:\n  " + "\n  ".join(unhandled)
    )

    stale = [
        name
        for name in (*_COVERED_BY, *_PREFIX_COMPLETIONS, *_NOT_PG_SQL)
        if name not in discovered
    ]
    assert not stale, (
        "Registry entries naming constants no longer discovered - the "
        "statement was renamed or removed; delete or re-point the entry:\n  " + "\n  ".join(stale)
    )

    broken_cover: list[str] = []
    for name, (products, marker, _reason) in _COVERED_BY.items():
        # A marker is a stable code fragment inside both the template and its
        # rendered products (comments are stripped at render time, so a comment
        # marker would read as a broken registration). No marker means the
        # whole fragment body must appear, compared after the same strip the
        # render applies.
        needle = strip_sql_comments(discovered[name]) if marker is None else marker
        for product in products:
            product_body = discovered.get(product) or rendered_by_name.get(product)
            if product_body is None:
                broken_cover.append(f"{name}: product {product} is no longer discovered")
                continue
            if product not in prepared_sources:
                broken_cover.append(
                    f"{name}: product {product} is not itself prepared - the "
                    "fragment's coverage is gone"
                )
            if needle not in product_body:
                broken_cover.append(
                    f"{name}: its marker no longer appears in {product} - the "
                    "interpolation wiring changed; re-review the registration"
                )
    assert not broken_cover, "Broken covered-by registrations:\n  " + "\n  ".join(broken_cover)

    # The dispatch template's tripwire is the reverse marker direction: the
    # rendered variants must carry no fragment holes.
    token_leaks = [
        product
        for product in _COVERED_BY["taskq.backend._dispatch_sql:_DISPATCH_SQL_TEMPLATE"][0]
        if product in discovered and _DISPATCH_TOKEN_RE.search(discovered[product])
    ]
    assert not token_leaks, (
        "Rendered dispatch variants still carry __TOKEN__ holes - the "
        "template's fragments are no longer fully interpolated:\n  " + "\n  ".join(token_leaks)
    )

    # The open-member probe tripwire: every _batch_sql constant the guard
    # rendered with {open_member} must be, text for text, a field of the
    # bundle render_batch_sql ships - the guard's parameter numbering is
    # the module's own, not a drifting copy.
    bundle_statements = {
        getattr(render_batch_sql(schema), field.name) for field in fields(BatchSql)
    }
    open_member_drift = [
        name
        for name, body in discovered.items()
        if "{open_member}" in body
        and name not in _OWN_RENDERERS
        and _render_constant(name, body, schema) not in bundle_statements
    ]
    assert not open_member_drift, (
        "Open-member statements whose guard render is not a render_batch_sql "
        "field - the guard's {open_member} substitution drifted from "
        "_batch_sql's own render path:\n  " + "\n  ".join(open_member_drift)
    )
    assert any("{open_member}" in body for body in discovered.values()), (
        "No discovered constant carries {open_member} any more - the batch "
        "probe render changed shape; drop this tripwire and the resolver branch"
    )

    stale_renderers = [name for name in _OWN_RENDERERS if name not in discovered]
    assert not stale_renderers, (
        "_OWN_RENDERERS names constants the discovery no longer finds - the "
        "constant was renamed or removed; update the registry:\n  " + "\n  ".join(stale_renderers)
    )

    marker_drift = [
        name for name, (marker, _reason) in _NOT_PG_SQL.items() if marker not in discovered[name]
    ]
    assert not marker_drift, (
        "Non-PG registrations whose marker no longer matches - the string "
        "changed kind; re-review whether PostgreSQL validation now applies:\n  "
        + "\n  ".join(marker_drift)
    )

    # The plan carve-out is keyed on the statement's own text, so its
    # liveness is checkable the same way: every marker must still render
    # to at least one inventory statement.  A marker nothing renders to
    # any more (the probe renamed, its SQL rewritten to name different
    # views) is a carve-out with no subject - delete it, or re-point it at
    # the new probe.
    unmatched_carveouts = [
        marker
        for marker, _reason in _PLAN_ON_VANILLA_BY_DESIGN
        if not any(marker in sql for sql in inventory)
    ]
    assert not unmatched_carveouts, (
        "Plan-on-vanilla carve-out markers that no longer match any "
        "prepared statement - the probe was renamed or its SQL changed; "
        "delete the entry or re-point the marker:\n  " + "\n  ".join(unmatched_carveouts)
    )

    no_longer_prefix = [
        name for name in _PREFIX_COMPLETIONS if not discovered[name].rstrip().endswith("SET")
    ]
    assert not no_longer_prefix, (
        "Prefix completions whose constant is no longer a bare SET prefix - "
        "the constant became a full statement; drop the completion and let "
        "it prepare directly:\n  " + "\n  ".join(no_longer_prefix)
    )

    # Every string-valued SqlTemplates field reached the inventory - a new
    # field the build loop cannot see would be a silent hole.
    bundle = render(schema)
    missing_fields = [
        field.name
        for field in fields(SqlTemplates)
        if isinstance(getattr(bundle, field.name), str)
        and f"taskq.backend._sql_templates:SqlTemplates.{field.name}" not in prepared_sources
    ]
    assert not missing_fields, (
        "SqlTemplates fields absent from the prepared inventory:\n  " + "\n  ".join(missing_fields)
    )

    # The detector-query site: the extraction tripwire fires inside
    # _build_inventory; here the rendered statement must be among the
    # prepared.
    assert any(_STRANDED_SOURCE in names for names in inventory.values()), (
        "the stranded-jobs detector query did not reach the prepared inventory"
    )

    # Erosion floors: a walk that silently discovers nothing, or an
    # inventory that quietly stops rendering, fails here. Floors only fail
    # downward - new statements raise the count, never break the pin.
    assert len(discovered) >= 85, (
        f"the walk found only {len(discovered)} constants (floor 85) - "
        "discovery is broken or statements were removed"
    )
    assert len(inventory) >= 100, (
        f"only {len(inventory)} distinct rendered statements (floor 100) - "
        "the render path is dropping statements"
    )


def test_the_net_invisible_fragments_still_reach_their_products() -> None:
    """Every fragment the keyword net cannot see is still interpolated into
    the rendered products that validate it.

    The four ``backend/_sql_fragments`` constants carry no statement
    keyword, so the walk never discovers them and the ``stale`` check above
    cannot demand their liveness. This is the demand, made directly: each
    fragment is rendered the way its consumer renders it (verbatim, or
    through its own ``.format`` binds for the bound fence spelling) and must
    appear, text for text, in every rendered ``SqlTemplates`` field it is
    registered against. A fragment decoupled from a product - a hand-maintained
    copy taking its place - fails here instead of eroding the single-source
    contract silently.
    """
    import dataclasses

    bundle = render("fragment_containment_guard")
    rendered = {
        field.name: getattr(bundle, field.name)
        for field in dataclasses.fields(SqlTemplates)
        if isinstance(getattr(bundle, field.name), str)
    }

    broken: list[str] = []
    for qualified, (products, _reason) in _FRAGMENTS_PASSED_INTO_PRODUCTS.items():
        module_name, attr = qualified.split(":")
        fragment = getattr(importlib.import_module(module_name), attr)
        for field_name, binds in products:
            body = fragment.format(**binds) if binds is not None else fragment
            if field_name not in rendered:
                broken.append(f"{qualified}: product field {field_name} no longer renders")
            elif body not in rendered[field_name]:
                broken.append(
                    f"{qualified}: no longer interpolated into {field_name} - "
                    "the field hand-maintains its copy or the wiring changed; "
                    "re-review the registration"
                )
    assert not broken, (
        "Net-invisible SQL fragments decoupled from the products that "
        "validate them:\n  " + "\n  ".join(broken)
    )
