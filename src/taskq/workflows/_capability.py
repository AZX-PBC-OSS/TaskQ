"""Internal workflow execution-schema capability primitives.

Each level adds semantics an older worker would silently ignore, so a run's
rows stamp the highest level their declared features need:

* level 1 — the physical claim trigger and the direct-driver refusal;
* level 2 — guarded durable per-node terminal effects (``on_exhaustion``);
* level 3 — workflow run-scoped strict reservations
  (``run_reservations``);
* level 4 — the application-owned run-level terminal hook (``on_terminal``),
  covering eager settlement, the isolated backstop sweep and the retention
  hold-back that keeps an unsettled run's evidence alive.

The levels are cumulative and monotonic: a schema-3 worker implements
``run_reservations`` but knows nothing of ``on_terminal``, so an
``on_terminal`` run must never be claimable by it during a rolling deploy.
The boot stamp below is the level this build actually implements, never an
operator override.
"""

from __future__ import annotations

import re
import weakref
from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Final

import asyncpg

from taskq import _json
from taskq.backend._protocol import JobId
from taskq.connections import unwrap_physical_conn
from taskq.constants import SMALLINT_MAX
from taskq.workflows.api._runner_errors import WorkflowRunError

if TYPE_CHECKING:
    from taskq.backend._protocol import ConnLike
    from taskq.workflows.api._runner import FlowRunner
    from taskq.workflows.ledger import RunClaim

#: The level a run declaring per-node terminal effects (``on_exhaustion``)
#: requires.
TERMINAL_EFFECTS_SCHEMA: Final[int] = 2
#: The level a run declaring run-scoped strict reservations
#: (``run_reservations``) requires.
RUN_RESERVATIONS_SCHEMA: Final[int] = 3
#: The level a run declaring a run-level terminal hook (``on_terminal``)
#: requires.
RUN_TERMINAL_HOOK_SCHEMA: Final[int] = 4
#: The highest level this build implements — kept as the exported crate-level
#: name existing capability readers assert against.
WORKFLOW_EXECUTION_SCHEMA: Final[int] = RUN_TERMINAL_HOOK_SCHEMA
#: The workflow execution-schema level THIS build implements. Worker boot
#: stamps exactly this value; it is raised only by the package that genuinely
#: implements the level's semantics, never by configuration.
WORKER_BOOT_WORKFLOW_SCHEMA: Final[int] = WORKFLOW_EXECUTION_SCHEMA
WORKER_CAPABILITY_SQLSTATE: Final[str] = "WF001"
REQUIRED_WORKER_SCHEMA_MAX: Final[int] = 2_147_483_647
#: The root metadata key recording that a run's LINEAGE — the run itself or one
#: of its ancestors — declares run-scoped strict reservations.
#:
#: ``required_worker_schema`` is a maximum, so a schema-4 floor cannot say
#: whether reservations are part of the lineage: an ``on_terminal`` run that
#: inherited schema 3 and one that inherited nothing both read 4. The spawn
#: pointer is the lineage seam, so the descendant needs a durable fact it can
#: still read once retention archives the declaring ancestor — this stamp. It is
#: engine-owned, monotone (a run stamps it when it declares ``run_reservations``
#: or when its parent carries it), and never the bucket list itself (a copied
#: list goes stale the moment the declaring run releases its hold).
WF_RUN_RESERVATION_LINEAGE_KEY: Final[str] = "wf_run_reservation_lineage"


def required_workflow_schema(
    *, on_exhaustion: bool, run_reservations: bool, on_terminal: bool
) -> int | None:
    """The immutable capability floor one run's rows require.

    The maximum of the levels the run's declared features need, or ``None`` for
    an unguarded run. Deriving the floor from the declarations (rather than
    stamping the crate's own maximum) is what keeps an ``on_exhaustion``-only
    run claimable by a schema-2 worker and a ``run_reservations``-only run by a
    schema-3 one.
    """
    levels = [
        level
        for level, enabled in (
            (TERMINAL_EFFECTS_SCHEMA, on_exhaustion),
            (RUN_RESERVATIONS_SCHEMA, run_reservations),
            (RUN_TERMINAL_HOOK_SCHEMA, on_terminal),
        )
        if enabled
    ]
    return max(levels) if levels else None


def validate_required_worker_schema(value: object) -> int:
    """Validate the internal write door: a positive, exact, in-range integer.

    ``bool`` and integer-looking strings/floats are not coerced. ``None`` is
    intentionally not accepted here: it is the ordinary unguarded column value
    supplied by existing models, not an opted capability declaration.
    """
    if type(value) is not int:
        raise ValueError(
            "required_worker_schema must be an exact int; bool, strings, floats, "
            f"and other coercible values are refused (got {type(value).__name__})"
        )
    if not 1 <= value <= REQUIRED_WORKER_SCHEMA_MAX:
        raise ValueError(
            f"required_worker_schema must be between 1 and {REQUIRED_WORKER_SCHEMA_MAX}, "
            f"got {value}"
        )
    return value


class WorkflowWorkerCapabilityError(WorkflowRunError):
    """A guarded workflow body was not started behind an incapable driver.

    The persisted claim is unchanged when PostgreSQL raises WF001. The error
    carries identities as typed fields for worker/runner handling; its message
    gives the operator the actionable fleet remedy rather than suggesting a
    queue move or a hand-written worker metadata bypass.
    """

    def __init__(
        self,
        message: str,
        *,
        required_worker_schema: int | None,
        flow_id: JobId | None = None,
        job_id: JobId | None = None,
        worker_id: JobId | None = None,
    ) -> None:
        self.required_worker_schema = required_worker_schema
        self.flow_id = flow_id
        self.job_id = job_id
        self.worker_id = worker_id
        super().__init__(message)


def direct_capability_refusal(
    required_worker_schema: object,
    *,
    flow_id: JobId,
    job_id: JobId | None = None,
) -> WorkflowWorkerCapabilityError:
    required = validate_required_worker_schema(required_worker_schema)
    subject = f"workflow run {flow_id}" if job_id is None else f"workflow node {job_id}"
    return WorkflowWorkerCapabilityError(
        f"{subject} requires worker workflow_execution_schema >= {required}; "
        "the in-process FlowRunner deliberately refuses guarded execution. Apply "
        "the PRE capability migration and run the run's queues on upgraded TaskQ "
        "fleet workers whose actual boot metadata stamps that schema. Ordinary "
        "unguarded direct runs remain supported. No workflow body was started.",
        required_worker_schema=required,
        flow_id=flow_id,
        job_id=job_id,
    )


def postgres_capability_error(
    exc: asyncpg.PostgresError,
    *,
    flow_id: JobId | None = None,
    job_id: JobId | None = None,
) -> WorkflowWorkerCapabilityError | None:
    """Map only the trigger's stable SQLSTATE; preserve every other SQL error."""
    if exc.sqlstate != WORKER_CAPABILITY_SQLSTATE:
        return None
    return WorkflowWorkerCapabilityError(
        "PostgreSQL refused a workflow claim at the physical worker-capability "
        f"guard (SQLSTATE {WORKER_CAPABILITY_SQLSTATE}). Upgrade every worker "
        "serving the guarded run's queues, and keep worker registration owned by "
        "worker boot rather than editing metadata. No workflow body was started. "
        f"Server diagnostic: {exc}",
        required_worker_schema=None,
        flow_id=flow_id,
        job_id=job_id,
    )


async def create_guarded_flow(
    runner: FlowRunner,
    *,
    required_worker_schema: object,
    input: object = None,
    key: str | None = None,
    run_key: str | None = None,
    root_metadata_extra: dict[str, object] | None = None,
    priority: int | None = None,
) -> RunClaim:
    """Internal guarded-create door used by DDL tests and future producers.

    This is intentionally not a public workflow declaration or a new feature
    policy. The requirement is validated before opening the create transaction;
    root and initial body rows receive the same immutable value.

    It states a FLOOR, not a lineage: the value says which worker may claim this
    run, never why. Only the workflow's own declarations (and ``ctx.spawn_flow``'s
    inherited lineage stamp) make a run's descendants inherit a floor.
    """
    required = validate_required_worker_schema(required_worker_schema)
    return await runner.create_flow(
        input=input,
        key=key,
        run_key=run_key,
        root_metadata_extra=root_metadata_extra,
        priority=priority,
        _required_worker_schema=required,
    )


#: The irreversible terminal ``map_index`` width: once the five carriers are
#: all ``bigint``, no further widening exists, so the verified object-set
#: verdict may be served without re-reading them.
_TERMINAL_CARRIER_WIDTH: Final[str] = "bigint"

#: The post-fold `01.00.42_01` object set's cached verdict, keyed by connection
#: scope then schema: the ``map_index`` width the verdict was verified against
#: (``"smallint"`` or ``"bigint"``). Steps 2-8 are cached; the entry of
#: :func:`verify_emit_capacity_objects` still revalidates the five-carrier width
#: with one catalog read on a schema in the transitional pre-POST ``smallint``
#: state, so a low-only bounded worker cannot keep serving a stale pre-POST
#: verdict past a widening or partial widening. Only the irreversible terminal
#: ``bigint`` width short-circuits before that read.
#:
#: The scope is the physical connection behind a pool checkout: asyncpg mints a
#: fresh proxy per acquire, two pools or databases may share one schema name,
#: and an entry must die with its pool. Weak keys give all three. A bounded
#: run's feature use refuses before any body, child, cursor, or park write when
#: ANY part of the object set is missing (whole-object-set verification — never
#: a single-key or to_regclass-only check).
_EMIT_OBJECTS_OK: Final[weakref.WeakKeyDictionary[object, dict[str, str]]] = (
    weakref.WeakKeyDictionary()
)


def _scope_verdicts(conn: object) -> dict[str, str] | None:
    """The verdict table for *conn*'s connection scope, or ``None`` when that
    scope cannot be weak-referenced (a bare pool, say) and so is never cached.

    ``asyncpg`` exposes no public handle on the connection a pool proxy wraps,
    and the proxy itself is minted per checkout and not weak-referenceable. If
    a future version stops exposing that connection, the proxy is simply not
    cached: every call re-verifies, which is slower and never wrong.
    """
    scope = unwrap_physical_conn(conn)
    try:
        return _EMIT_OBJECTS_OK.setdefault(scope, {})
    except TypeError:  # a non-weak-referenceable scope is recomputed, never stored
        return None


def reset_emit_capability_cache(schema: str | None = None) -> None:
    """Invalidate the capability verdict across every connection scope (used by
    capability negative tests and maintenance/migration re-checks): the cached OK
    is a fact about the catalog's shape, and a schema whose objects were replaced
    after the first check must be re-verified rather than served the stale OK.
    ``None`` clears every schema."""
    if schema is None:
        _EMIT_OBJECTS_OK.clear()
        return
    for verdicts in _EMIT_OBJECTS_OK.values():
        verdicts.pop(schema, None)


def note_emit_carrier_width(schema: str, width: str) -> None:
    """Drop every cached preflight verdict that was verified at another width.

    A live five-carrier read is the authority on the schema's current
    ``map_index`` domain. A worker that verified the pre-POST (``smallint``)
    object set must re-verify once the POST widening lands, or it would serve
    the stale OK and bypass the recreated-arbiter check (the botched-widening
    ``42P10`` state)."""
    for verdicts in _EMIT_OBJECTS_OK.values():
        cached = verdicts.get(schema)
        if cached is not None and cached != width:
            verdicts.pop(schema, None)


# ── Structured pg_catalog inspection for 01.00.42_01 emit-capacity objects ─────
#
# Preflight validates indexes and constraints structurally via pg_catalog
# (pg_index, pg_class, pg_am, pg_attribute, pg_constraint, pg_namespace) and
# quote-/cast-agnostic expression checks rather than exact pg_get_indexdef() /
# pg_get_constraintdef() string equality, so PostgreSQL ruleutils.c formatting
# differences across versions or search_path states cannot break preflight.

_SQL_STRING_LITERAL_RE: Final[re.Pattern[str]] = re.compile(r"'(?:''|[^'])*'")
_SQL_TYPE_CAST_RE: Final[re.Pattern[str]] = re.compile(
    r'::(?:(?:"[^"]+"|[a-zA-Z_][a-zA-Z0-9_]*)\.)?(?:"[^"]+"|[a-zA-Z_][a-zA-Z0-9_]*)'
)
_COALESCE_MAP_INDEX_RE: Final[re.Pattern[str]] = re.compile(r"coalesce\s+map_index\s*,\s*'?-\s*1'?")
_JSONB_CONTAINS_RE: Final[re.Pattern[str]] = re.compile(r"^metadata\s+@>\s+'((?:''|[^'])*)'$")
#: The ``WHEN`` body as ``pg_get_triggerdef`` deparses it — the same extraction
#: PostgreSQL's own ``information_schema.triggers`` view performs, because
#: ``pg_get_expr(tgqual, tgrelid)`` refuses a ``tgqual`` that names both the OLD
#: and NEW relations ("expression contains variables of more than one relation").
_TRIGGER_WHEN_RE: Final[re.Pattern[str]] = re.compile(
    r"WHEN \((.+)\) EXECUTE (?:FUNCTION|PROCEDURE)\b"
)


_PG_CATALOG_OP_RE: Final[re.Pattern[str]] = re.compile(
    r"OPERATOR\(pg_catalog\.([^()]+)\)", re.IGNORECASE
)


def _normalize_sql_expr(expr: str) -> str:
    """Normalize a ``pg_get_expr`` fragment outside single-quoted string literals.

    Unwraps ``OPERATOR(pg_catalog.<op>)`` deparses, strips PostgreSQL type casts
    (``::text``, ``::"schema".job_status``, ``::integer``, ``::bigint``,
    ``::jsonb``, ``::uuid``), identifier double quotes, and grouping parentheses
    outside string literals, lowercases SQL tokens outside string literals, and
    collapses whitespace.
    """
    parts: list[str] = []
    pos = 0
    for match in _SQL_STRING_LITERAL_RE.finditer(expr):
        if match.start() > pos:
            parts.append(_normalize_sql_non_literal(expr[pos : match.start()]))
        parts.append(match.group(0))
        pos = match.end()
    if pos < len(expr):
        parts.append(_normalize_sql_non_literal(expr[pos:]))
    collapsed = " ".join("".join(parts).split())
    return collapsed.replace(" ,", ",")


def _normalize_sql_non_literal(chunk: str) -> str:
    cleaned = _PG_CATALOG_OP_RE.sub(r"\1", chunk)
    cleaned = _SQL_TYPE_CAST_RE.sub("", cleaned)
    cleaned = cleaned.replace('"', "").replace("(", " ").replace(")", " ")
    return cleaned.lower()


def _split_and_clauses(expr: str) -> list[str]:
    """Split a normalized conjunction on ``AND`` outside single-quoted literals."""
    clauses: list[str] = []
    buf: list[str] = []
    pos = 0
    and_re = re.compile(r"\band\b", re.IGNORECASE)
    for match in _SQL_STRING_LITERAL_RE.finditer(expr):
        seg = expr[pos : match.start()]
        pieces = and_re.split(seg)
        if len(pieces) > 1:
            buf.append(pieces[0])
            clauses.append("".join(buf).strip())
            for mid in pieces[1:-1]:
                clauses.append(mid.strip())
            buf = [pieces[-1]]
        else:
            buf.append(seg)
        buf.append(match.group(0))
        pos = match.end()
    tail = expr[pos:]
    pieces = and_re.split(tail)
    if len(pieces) > 1:
        buf.append(pieces[0])
        clauses.append("".join(buf).strip())
        for mid in pieces[1:-1]:
            clauses.append(mid.strip())
        buf = [pieces[-1]]
    else:
        buf.append(tail)
    final = "".join(buf).strip()
    if final:
        clauses.append(final)
    return clauses


def _canonical_park_clause(raw_clause: str) -> str:
    norm = _normalize_sql_expr(raw_clause)
    if norm == "step_key != '__flow__'":
        return "step_key <> '__flow__'"
    m = _JSONB_CONTAINS_RE.match(norm)
    if m is not None:
        raw_json = m.group(1).replace("''", "'")
        try:
            parsed: object = _json.loads(raw_json)
        except ValueError:
            return norm
        return "metadata @> " + _json.dumps_str(parsed, sort_keys=True)
    return norm


_EXPECTED_PARK_PREDICATE_CLAUSES: Final[frozenset[str]] = frozenset(
    _canonical_park_clause(clause)
    for clause in (
        "status = 'scheduled'",
        'metadata @> \'{"blocking_reason": "backpressure"}\'',
        'metadata @> \'{"wf_deferral": {"signal": "EmitBackpressure", '
        '"attempt": 0, "consume_budget": false}}\'',
        'metadata @> \'{"wf_emit_backpressure": {"version": 1}}\'',
        "step_key IS NOT NULL",
        "step_key <> '__flow__'",
        "metadata ? 'flow_id'",
    )
)


@dataclass(frozen=True, slots=True)
class _IndexSpec:
    table_name: str
    access_method: str
    is_unique: bool
    is_valid: bool
    num_atts: int
    num_key_atts: int
    is_partial: bool
    key_cols: tuple[str | None, ...]
    key_types: tuple[str, ...]
    expr_sql: str | None
    pred_sql: str | None


@dataclass(frozen=True, slots=True)
class _ConstraintSpec:
    contype: str
    is_validated: bool
    is_deferrable: bool
    cols: tuple[str, ...]
    expr_sql: str | None


@dataclass(frozen=True, slots=True)
class _TriggerSpec:
    """One ``pg_trigger`` row plus the ``pg_proc`` function it is bound to."""

    tgenabled: str
    tgtype: int
    cols: tuple[str, ...]
    triggerdef: str
    fn_schema: str
    fn_name: str
    fn_nargs: int
    fn_rettype: str


@dataclass(frozen=True, slots=True)
class _RequiredCheck:
    name: str
    cols: frozenset[str]
    label: str
    matches: Callable[[str], bool]


_CAPACITY_CHECKS: Final[tuple[_RequiredCheck, ...]] = (
    _RequiredCheck(
        name="wf_emit_capacity_bound_positive",
        cols=frozenset({"bound"}),
        label="CHECK (bound > 0)",
        matches=lambda norm: norm in {"bound > 0", "0 < bound"},
    ),
    _RequiredCheck(
        name="wf_emit_capacity_generations_monotonic",
        cols=frozenset({"wake_generation", "handled_generation"}),
        label="CHECK (wake_generation >= handled_generation)",
        matches=lambda norm: (
            norm
            in {
                "wake_generation >= handled_generation",
                "handled_generation <= wake_generation",
            }
        ),
    ),
)

_ROTATION_CHECKS: Final[tuple[_RequiredCheck, ...]] = (
    _RequiredCheck(
        name="wf_emit_intent_rotation_singleton",
        cols=frozenset({"id"}),
        label="CHECK (id)",
        matches=lambda norm: norm in {"id", "id = true", "true = id", "id is true"},
    ),
)


def _contype(raw: object) -> str:
    """asyncpg decodes PostgreSQL's one-byte internal ``"char"`` type as
    ``bytes`` (``b'c'`` CHECK, ``b'p'`` PRIMARY KEY, ``b'u'`` UNIQUE);
    the comparisons want the letter."""
    if isinstance(raw, bytes):
        return raw.decode("ascii", errors="replace")
    return str(raw)


async def _fetch_index_spec(conn: ConnLike, schema: str, index_name: str) -> _IndexSpec | None:
    row = await conn.fetchrow(
        """SELECT t.relname AS table_name,
                  am.amname AS access_method,
                  i.indisunique AS is_unique,
                  i.indisvalid AS is_valid,
                  i.indnatts AS num_atts,
                  i.indnkeyatts AS num_key_atts,
                  i.indpred IS NOT NULL AS is_partial,
                  pg_catalog.pg_get_expr(i.indexprs, i.indrelid) AS expr_sql,
                  pg_catalog.pg_get_expr(i.indpred, i.indrelid) AS pred_sql,
                  (
                      SELECT pg_catalog.array_agg(ta.attname ORDER BY k.ord)
                      FROM pg_catalog.unnest(i.indkey::pg_catalog.int2[]) WITH ORDINALITY AS k(attnum, ord)
                      LEFT JOIN pg_catalog.pg_attribute ta
                          ON ta.attrelid OPERATOR(pg_catalog.=) i.indrelid
                         AND ta.attnum OPERATOR(pg_catalog.=) k.attnum
                  ) AS key_cols,
                  (
                      SELECT pg_catalog.array_agg(ty.typname ORDER BY k.ord)
                      FROM pg_catalog.unnest(i.indkey::pg_catalog.int2[]) WITH ORDINALITY AS k(attnum, ord)
                      JOIN pg_catalog.pg_attribute ia
                          ON ia.attrelid OPERATOR(pg_catalog.=) i.indexrelid
                         AND ia.attnum OPERATOR(pg_catalog.=) k.ord
                      LEFT JOIN pg_catalog.pg_type ty
                          ON ty.oid OPERATOR(pg_catalog.=) ia.atttypid
                         AND ty.typnamespace OPERATOR(pg_catalog.=) 'pg_catalog'::pg_catalog.regnamespace
                  ) AS key_types
           FROM pg_catalog.pg_index i
           JOIN pg_catalog.pg_class c ON c.oid OPERATOR(pg_catalog.=) i.indexrelid
           JOIN pg_catalog.pg_class t ON t.oid OPERATOR(pg_catalog.=) i.indrelid
           JOIN pg_catalog.pg_namespace n ON n.oid OPERATOR(pg_catalog.=) c.relnamespace
           JOIN pg_catalog.pg_am am ON am.oid OPERATOR(pg_catalog.=) c.relam
           WHERE n.nspname OPERATOR(pg_catalog.=) $1
             AND c.relname OPERATOR(pg_catalog.=) $2""",
        schema,
        index_name,
    )
    if row is None:
        return None
    raw_cols = row["key_cols"] or ()
    raw_types = row["key_types"] or ()
    return _IndexSpec(
        table_name=str(row["table_name"]),
        access_method=str(row["access_method"]),
        is_unique=bool(row["is_unique"]),
        is_valid=bool(row["is_valid"]),
        num_atts=int(row["num_atts"]),
        num_key_atts=int(row["num_key_atts"]),
        is_partial=bool(row["is_partial"]),
        key_cols=tuple(None if col is None else str(col) for col in raw_cols),
        key_types=tuple("" if t is None else str(t) for t in raw_types),
        expr_sql=None if row["expr_sql"] is None else str(row["expr_sql"]),
        pred_sql=None if row["pred_sql"] is None else str(row["pred_sql"]),
    )


async def _fetch_table_constraints(
    conn: ConnLike, schema: str, table_name: str
) -> dict[str, _ConstraintSpec]:
    rows = await conn.fetch(
        """SELECT c.conname AS name,
                  c.contype::pg_catalog.text AS contype,
                  c.convalidated AS is_validated,
                  c.condeferrable AS is_deferrable,
                  (
                      SELECT pg_catalog.array_agg(a.attname ORDER BY k.ord)
                      FROM pg_catalog.unnest(c.conkey) WITH ORDINALITY AS k(attnum, ord)
                      JOIN pg_catalog.pg_attribute a
                          ON a.attrelid OPERATOR(pg_catalog.=) c.conrelid
                         AND a.attnum OPERATOR(pg_catalog.=) k.attnum
                  ) AS cols,
                  pg_catalog.pg_get_expr(c.conbin, c.conrelid) AS expr_sql
           FROM pg_catalog.pg_constraint c
           JOIN pg_catalog.pg_class t ON t.oid OPERATOR(pg_catalog.=) c.conrelid
           JOIN pg_catalog.pg_namespace n ON n.oid OPERATOR(pg_catalog.=) t.relnamespace
           WHERE n.nspname OPERATOR(pg_catalog.=) $1
             AND t.relname OPERATOR(pg_catalog.=) $2""",
        schema,
        table_name,
    )
    return {
        str(r["name"]): _ConstraintSpec(
            contype=_contype(r["contype"]),
            is_validated=bool(r["is_validated"]),
            is_deferrable=bool(r["is_deferrable"]),
            cols=tuple(str(col) for col in (r["cols"] or ())),
            expr_sql=None if r["expr_sql"] is None else str(r["expr_sql"]),
        )
        for r in rows
    }


def _missing_check_constraint(
    present: dict[str, _ConstraintSpec],
    required: tuple[_RequiredCheck, ...],
    table: str,
) -> str | None:
    """Return the first missing/invalid CHECK constraint detail, or ``None``."""
    for check in required:
        spec = present.get(check.name)
        if spec is None:
            return f"{table} lacks its {check.name} CHECK constraint"
        if spec.contype != "c":
            return f"{table}.{check.name} is not a CHECK constraint (contype {spec.contype!r})"
        if not spec.is_validated:
            return f"{table}.{check.name} is not validated"
        if spec.expr_sql is None or not spec.expr_sql.strip():
            return f"{table}.{check.name}'s definition is unparseable (NULL or empty)"
        if frozenset(spec.cols) != check.cols or not check.matches(
            _normalize_sql_expr(spec.expr_sql)
        ):
            return (
                f"{table}.{check.name} is not the required {check.label} "
                f"— the catalog carries {spec.expr_sql!r}"
            )
    return None


def _missing_primary_key(
    present: dict[str, _ConstraintSpec],
    columns: tuple[str, ...],
    table: str,
) -> str | None:
    """Return the PRIMARY KEY refusal detail, or ``None`` when the PK matches *columns*."""
    for spec in present.values():
        if spec.contype != "p":
            continue
        if spec.is_deferrable:
            return f"{table}'s PRIMARY KEY is deferrable, not the migration's immediate key"
        if spec.cols == columns:
            return None
        return (
            f"{table}'s PRIMARY KEY is not ({', '.join(columns)}) "
            f"(the catalog carries ({', '.join(spec.cols)}))"
        )
    return f"{table} lacks its PRIMARY KEY over ({', '.join(columns)})"


def _is_valid_arbiter_index(spec: _IndexSpec | None, *, width: str) -> bool:
    """Verify ``wf_step_ledger_claim_uniq`` structure and carrier-width expression type."""
    if spec is None:
        return False
    expected_expr_type = "int4" if width == "smallint" else "int8"
    if (
        spec.table_name != "wf_step_ledger"
        or spec.access_method != "btree"
        or not spec.is_unique
        or not spec.is_valid
        or spec.is_partial
        or spec.num_atts != 5
        or spec.num_key_atts != 5
        or spec.key_cols != ("flow_id", "step_key", None, "attempt", "claim_epoch")
        or len(spec.key_types) != 5
        or spec.key_types[2] != expected_expr_type
        or spec.expr_sql is None
    ):
        return False
    return _COALESCE_MAP_INDEX_RE.fullmatch(_normalize_sql_expr(spec.expr_sql)) is not None


def _is_valid_pending_index(spec: _IndexSpec | None) -> bool:
    """Verify ``wf_emit_capacity_pending_idx`` structure and partial predicate."""
    if (
        spec is None
        or spec.table_name != "wf_emit_capacity"
        or spec.access_method != "btree"
        or spec.is_unique
        or not spec.is_valid
        or not spec.is_partial
        or spec.num_atts != 1
        or spec.num_key_atts != 1
        or spec.key_cols != ("flow_id",)
        or spec.pred_sql is None
    ):
        return False
    return _normalize_sql_expr(spec.pred_sql) in {
        "wake_generation > handled_generation",
        "handled_generation < wake_generation",
    }


def _is_valid_park_index(spec: _IndexSpec | None) -> bool:
    """Verify ``jobs_wf_emit_park_idx`` structure, key expression, and partial predicate."""
    if (
        spec is None
        or spec.table_name != "jobs"
        or spec.access_method != "btree"
        or spec.is_unique
        or not spec.is_valid
        or not spec.is_partial
        or spec.num_atts != 3
        or spec.num_key_atts != 3
        or spec.key_cols != (None, "created_at", "id")
        or len(spec.key_types) != 3
        or spec.key_types[0] != "uuid"
        or spec.expr_sql is None
        or spec.pred_sql is None
    ):
        return False
    if _normalize_sql_expr(spec.expr_sql) != "metadata ->> 'flow_id'":
        return False
    clauses = _split_and_clauses(spec.pred_sql)
    if len(clauses) != len(_EXPECTED_PARK_PREDICATE_CLAUSES):
        return False
    return frozenset(_canonical_park_clause(c) for c in clauses) == _EXPECTED_PARK_PREDICATE_CLAUSES


def _capability_refusal(detail: str, *, remedy: str | None = None) -> WorkflowWorkerCapabilityError:
    """The typed refusal for a schema that lacks part of the ``01.00.42_01``
    emit-capability object set. *remedy* replaces the default "apply the
    migration" guidance when the observed cause is something else."""
    return WorkflowWorkerCapabilityError(
        "the schema lacks part of the 01.00.42_01 emit-capability object "
        f"set ({detail}); "
        + (
            remedy
            if remedy is not None
            else "apply 01.00.42_01_pre_wf_step_ledger_claim_epoch.sql "
            "(the one folded PRE migration) before running bounded emit "
            "workflows. No body, child, cursor, or park write was made."
        ),
        required_worker_schema=None,
    )


async def _fetch_trigger_spec(
    conn: ConnLike, schema: str, table_name: str, trigger_name: str
) -> _TriggerSpec | None:
    """One ``pg_trigger`` row and the ``pg_proc`` function its ``tgfoid`` binds.

    The ``WHERE`` clause matches the trigger's identity only, never the bound
    function's name or schema: a trigger rebound to another function still
    returns its row for the validator to diagnose instead of collapsing into a
    false "trigger missing" refusal.
    """
    row = await conn.fetchrow(
        """SELECT tg.tgenabled::pg_catalog.text AS tgenabled,
                  tg.tgtype AS tgtype,
                  pg_catalog.pg_get_triggerdef(tg.oid) AS triggerdef,
                  (
                      SELECT pg_catalog.array_agg(a.attname ORDER BY k.ord)
                      FROM pg_catalog.unnest(tg.tgattr::pg_catalog.int2[]) WITH ORDINALITY AS k(attnum, ord)
                      JOIN pg_catalog.pg_attribute a
                          ON a.attrelid OPERATOR(pg_catalog.=) tg.tgrelid
                         AND a.attnum OPERATOR(pg_catalog.=) k.attnum
                  ) AS cols,
                  pn.nspname AS fn_schema,
                  p.proname AS fn_name,
                  p.pronargs AS fn_nargs,
                  rt.typname AS fn_rettype
           FROM pg_catalog.pg_trigger tg
           JOIN pg_catalog.pg_class t ON t.oid OPERATOR(pg_catalog.=) tg.tgrelid
           JOIN pg_catalog.pg_namespace n ON n.oid OPERATOR(pg_catalog.=) t.relnamespace
           JOIN pg_catalog.pg_proc p ON p.oid OPERATOR(pg_catalog.=) tg.tgfoid
           JOIN pg_catalog.pg_namespace pn ON pn.oid OPERATOR(pg_catalog.=) p.pronamespace
           LEFT JOIN pg_catalog.pg_type rt
               ON rt.oid OPERATOR(pg_catalog.=) p.prorettype
              AND rt.typnamespace OPERATOR(pg_catalog.=) 'pg_catalog'::pg_catalog.regnamespace
           WHERE n.nspname OPERATOR(pg_catalog.=) $1
             AND t.relname OPERATOR(pg_catalog.=) $2
             AND tg.tgname OPERATOR(pg_catalog.=) $3
             AND NOT tg.tgisinternal""",
        schema,
        table_name,
        trigger_name,
    )
    if row is None:
        return None
    return _TriggerSpec(
        tgenabled=str(row["tgenabled"]),
        tgtype=int(row["tgtype"]),
        cols=tuple(str(col) for col in (row["cols"] or ())),
        triggerdef=str(row["triggerdef"]),
        fn_schema=str(row["fn_schema"]),
        fn_name=str(row["fn_name"]),
        fn_nargs=int(row["fn_nargs"]),
        fn_rettype="" if row["fn_rettype"] is None else str(row["fn_rettype"]),
    )


#: ``pg_trigger.tgtype`` bits (PostgreSQL's documented encoding): the low bit is
#: row granularity, the next is timing, then one bit per event.
_TRIGGER_FOR_EACH_ROW: Final[int] = 1 << 0
_TRIGGER_BEFORE: Final[int] = 1 << 1
_TRIGGER_UPDATE: Final[int] = 1 << 4
#: ``BEFORE UPDATE OF status ... FOR EACH ROW``, the frozen ``01.00.42_01`` shape.
_PARK_GUARD_TGTYPE: Final[int] = _TRIGGER_FOR_EACH_ROW | _TRIGGER_BEFORE | _TRIGGER_UPDATE

#: ``pg_trigger.tgenabled`` letters and what each means for an origin write.
_TRIGGER_ENABLEMENT: Final[dict[str, str]] = {
    "O": "origin-enabled",
    "D": "disabled",
    "R": "replica-only, so it is skipped on origin writes",
    "A": "always, which also fires when a logical-replication subscriber applies",
}

_PARK_GUARD_WHEN_OLD: Final[frozenset[str]] = frozenset(
    {"old.status = 'scheduled'", "'scheduled' = old.status"}
)
_PARK_GUARD_WHEN_NEW: Final[frozenset[str]] = frozenset(
    {"new.status = 'pending'", "'pending' = new.status"}
)


def _park_guard_when_matches(raw_qual: str) -> bool:
    """Whether *raw_qual* is exactly ``OLD.status = 'scheduled' AND
    NEW.status = 'pending'`` (either operand order), cast- and quote-agnostically."""
    clauses = [_normalize_sql_expr(clause) for clause in _split_and_clauses(raw_qual)]
    if len(clauses) != 2:
        return False
    first, second = clauses
    return (first in _PARK_GUARD_WHEN_OLD and second in _PARK_GUARD_WHEN_NEW) or (
        first in _PARK_GUARD_WHEN_NEW and second in _PARK_GUARD_WHEN_OLD
    )


def _park_guard_refusal(
    spec: _TriggerSpec | None, schema: str
) -> WorkflowWorkerCapabilityError | None:
    """Refuse a ``wf_emit_park_guard`` trigger that is absent from ``jobs`` or
    does not match the frozen ``01.00.42_01`` definition, naming the concrete
    mismatch; ``None`` when the trigger guards origin writes as migrated."""
    if spec is None:
        return _capability_refusal("the wf_emit_park_guard trigger is missing on jobs")
    if spec.tgenabled != "O":
        state = _TRIGGER_ENABLEMENT.get(spec.tgenabled, "in an unrecognised state")
        return _capability_refusal(
            f"wf_emit_park_guard is {state} (pg_trigger.tgenabled = {spec.tgenabled!r}), "
            "not origin-enabled as 01.00.42_01 creates it",
            remedy=f'run ALTER TABLE "{schema}".jobs ENABLE TRIGGER wf_emit_park_guard. '
            "No body, child, cursor, or park write was made.",
        )
    if (spec.fn_schema, spec.fn_name, spec.fn_nargs, spec.fn_rettype) != (
        schema,
        "wf_emit_park_guard",
        0,
        "trigger",
    ):
        return _capability_refusal(
            "the wf_emit_park_guard trigger is bound to "
            f"{spec.fn_schema}.{spec.fn_name}({spec.fn_nargs} args), not the schema's "
            "own wf_emit_park_guard() trigger function"
        )
    if spec.tgtype != _PARK_GUARD_TGTYPE:
        return _capability_refusal(
            "wf_emit_park_guard is not a BEFORE UPDATE ... FOR EACH ROW trigger "
            f"(pg_trigger.tgtype = {spec.tgtype}, expected {_PARK_GUARD_TGTYPE})"
        )
    if spec.cols != ("status",):
        return _capability_refusal(
            "wf_emit_park_guard does not fire on its status column event alone "
            f"(pg_trigger.tgattr names {', '.join(spec.cols) if spec.cols else 'no columns'})"
        )
    when = _TRIGGER_WHEN_RE.search(spec.triggerdef)
    if when is None:
        return _capability_refusal(
            "wf_emit_park_guard carries no WHEN (OLD.status = 'scheduled' AND "
            "NEW.status = 'pending') qualifier"
        )
    if not _park_guard_when_matches(when.group(1)):
        return _capability_refusal(
            "wf_emit_park_guard's WHEN qualifier is not OLD.status = 'scheduled' AND "
            f"NEW.status = 'pending' (the catalog carries {when.group(1)!r})"
        )
    return None


async def verify_emit_capacity_objects(conn: ConnLike, schema: str) -> None:
    """Whole-object-set catalog preflight for ``01.00.42_01`` emit-capacity objects.

    Fail-closed; verified verdicts are cached per connection scope and schema.
    Inspects structured ``pg_catalog`` metadata (``pg_attribute``,
    ``pg_constraint``, ``pg_index``, ``pg_class``, ``pg_am``, ``pg_proc``,
    ``pg_trigger``) rather than relying on exact ``pg_get_indexdef`` /
    ``pg_get_constraintdef`` DDL text equality.

    A schema already verified at the irreversible terminal ``bigint`` width
    is served straight from the cache. A schema still in the transitional
    pre-POST ``smallint`` state revalidates the five-carrier width with one
    catalog read per call before its cached verdict is consulted.
    """
    verdicts = _scope_verdicts(conn)
    if verdicts is not None and verdicts.get(schema) == _TERMINAL_CARRIER_WIDTH:
        return

    from taskq.workflows._types import MapIndexSchemaError, resolve_map_index_domain

    try:
        domain = await resolve_map_index_domain(conn, schema)
    except MapIndexSchemaError as exc:
        reset_emit_capability_cache(schema)
        raise WorkflowWorkerCapabilityError(
            f"{exc}. No body, child, cursor, or park write was made.",
            required_worker_schema=None,
        ) from exc
    width = "smallint" if domain == SMALLINT_MAX else "bigint"
    if verdicts is not None and verdicts.get(schema) == width:
        return

    # 1. Carrier width already resolved above; select arbiter remedy if widened.
    arbiter_remedy = (
        None
        if width == "smallint"
        else "apply 01.00.42_02_post_wf_map_index_bigint.sql (the POST migration "
        "that recreates the bigint claim arbiter) before running bounded emit "
        "workflows. No body, child, cursor, or park write was made."
    )

    # 2. wf_step_ledger.claim_epoch column (pg_catalog.pg_attribute).
    epoch_col = await conn.fetchval(
        """SELECT 1 FROM pg_catalog.pg_attribute a
           JOIN pg_catalog.pg_class t ON t.oid OPERATOR(pg_catalog.=) a.attrelid
           JOIN pg_catalog.pg_namespace n ON n.oid OPERATOR(pg_catalog.=) t.relnamespace
           WHERE n.nspname OPERATOR(pg_catalog.=) $1
             AND t.relname OPERATOR(pg_catalog.=) 'wf_step_ledger'
             AND a.attname OPERATOR(pg_catalog.=) 'claim_epoch'
             AND NOT a.attisdropped""",
        schema,
    )
    if epoch_col is None:
        raise _capability_refusal("wf_step_ledger.claim_epoch is missing")

    # 3. Five-expression claim arbiter index (pg_index + pg_attribute).
    arbiter_spec = await _fetch_index_spec(conn, schema, "wf_step_ledger_claim_uniq")
    if not _is_valid_arbiter_index(arbiter_spec, width=width):
        raise _capability_refusal(
            "wf_step_ledger_claim_uniq is not the exact five-expression claim_epoch "
            f"arbiter for the {width} identity",
            remedy=arbiter_remedy,
        )

    # 4. wf_emit_capacity columns (via pg_type.typname so shadowed search_path
    #    types cannot alter format_type), NOT NULL flags, CHECKs, and PK.
    cols = await conn.fetch(
        """SELECT a.attname, ty.typname AS t, a.attnotnull
           FROM pg_catalog.pg_attribute a
           JOIN pg_catalog.pg_class t ON t.oid OPERATOR(pg_catalog.=) a.attrelid
           JOIN pg_catalog.pg_namespace n ON n.oid OPERATOR(pg_catalog.=) t.relnamespace
           JOIN pg_catalog.pg_type ty ON ty.oid OPERATOR(pg_catalog.=) a.atttypid
             AND ty.typnamespace OPERATOR(pg_catalog.=) 'pg_catalog'::pg_catalog.regnamespace
           WHERE n.nspname OPERATOR(pg_catalog.=) $1
             AND t.relname OPERATOR(pg_catalog.=) 'wf_emit_capacity'
             AND NOT a.attisdropped AND a.attnum OPERATOR(pg_catalog.>) 0""",
        schema,
    )
    col_types = {r["attname"]: (r["t"], r["attnotnull"]) for r in cols}
    for name, want in (
        ("flow_id", "uuid"),
        ("bound", "int4"),
        ("wake_generation", "int8"),
        ("handled_generation", "int8"),
    ):
        got = col_types.get(name)
        if got is None or got[0] != want or not got[1]:
            raise _capability_refusal(f"wf_emit_capacity.{name} is missing, mistyped, or nullable")
    capacity_constraints = await _fetch_table_constraints(conn, schema, "wf_emit_capacity")
    checks = _missing_check_constraint(capacity_constraints, _CAPACITY_CHECKS, "wf_emit_capacity")
    if checks is not None:
        raise _capability_refusal(checks)
    pk = _missing_primary_key(capacity_constraints, ("flow_id",), "wf_emit_capacity")
    if pk is not None:
        raise _capability_refusal(pk)

    # 5. wf_emit_intent_rotation columns, CHECK constraint, PRIMARY KEY, and singleton row.
    rotation_cols = await conn.fetch(
        """SELECT a.attname, ty.typname AS t, a.attnotnull
           FROM pg_catalog.pg_attribute a
           JOIN pg_catalog.pg_class t ON t.oid OPERATOR(pg_catalog.=) a.attrelid
           JOIN pg_catalog.pg_namespace n ON n.oid OPERATOR(pg_catalog.=) t.relnamespace
           JOIN pg_catalog.pg_type ty ON ty.oid OPERATOR(pg_catalog.=) a.atttypid
             AND ty.typnamespace OPERATOR(pg_catalog.=) 'pg_catalog'::pg_catalog.regnamespace
           WHERE n.nspname OPERATOR(pg_catalog.=) $1
             AND t.relname OPERATOR(pg_catalog.=) 'wf_emit_intent_rotation'
             AND NOT a.attisdropped AND a.attnum OPERATOR(pg_catalog.>) 0""",
        schema,
    )
    rotation_types = {r["attname"]: (r["t"], r["attnotnull"]) for r in rotation_cols}
    for name, want in (("id", "bool"), ("after_flow_id", "uuid")):
        got = rotation_types.get(name)
        if got is None or got[0] != want or not got[1]:
            raise _capability_refusal(
                f"wf_emit_intent_rotation.{name} is missing, mistyped, or nullable"
            )
    rotation_constraints = await _fetch_table_constraints(conn, schema, "wf_emit_intent_rotation")
    checks = _missing_check_constraint(
        rotation_constraints, _ROTATION_CHECKS, "wf_emit_intent_rotation"
    )
    if checks is not None:
        raise _capability_refusal(checks)
    pk = _missing_primary_key(rotation_constraints, ("id",), "wf_emit_intent_rotation")
    if pk is not None:
        raise _capability_refusal(pk)
    rotation = await conn.fetchval(
        "SELECT after_flow_id FROM " + f'"{schema}".wf_emit_intent_rotation WHERE id'
    )
    if rotation is None:
        raise _capability_refusal("wf_emit_intent_rotation's singleton row is missing")

    # 6. Pending-generation partial index (pg_index + pg_attribute).
    pending_spec = await _fetch_index_spec(conn, schema, "wf_emit_capacity_pending_idx")
    if not _is_valid_pending_index(pending_spec):
        raise _capability_refusal(
            "wf_emit_capacity_pending_idx is not the exact pending-generation index"
        )

    # 7. Guard function (pg_proc) bound by the jobs trigger (pg_trigger).
    guard_refusal = _park_guard_refusal(
        await _fetch_trigger_spec(conn, schema, "jobs", "wf_emit_park_guard"), schema
    )
    if guard_refusal is not None:
        raise guard_refusal

    # 8. Exact-park partial index (pg_index + pg_attribute).
    park_spec = await _fetch_index_spec(conn, schema, "jobs_wf_emit_park_idx")
    if not _is_valid_park_index(park_spec):
        raise _capability_refusal(
            "jobs_wf_emit_park_idx is not the exact-park partial index definition"
        )

    if verdicts is not None:
        verdicts[schema] = width
