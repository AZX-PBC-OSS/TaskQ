"""The workflow progress READ surfaces: the faces + the aggregation
— every face a VIEW over the same rows, no face owns state (decision f).

FACES (decision f)
* :func:`progress_sse_face` — the SSE face: the seq-cursor replay over
  the one stream, with the NAMED partial mode (the reconnect-after-prune)
  + the state channel's re-sync payload. the CONNECT SHAPE (the degraded-mode law
  applied at every connect, not only after prune): the consumer loads the
  display from the STATE channel + the LEDGER first, then applies the
  replayed tail — latest-wins needs no history.
* :func:`rebuild_display` — the run explorer's display model, the PURE
  function over (ledger rows, state rows, replayed events). the
  PROGRESS-LIE FENCE (the progress-lie fence): the node's STATUS renders from the LEDGER
  rows — the user progress renders inside the terminal state, never over
  it; the progress row is ADVISORY. the LEDGER WINS: the fold's last word
  on status is the ledger row's, so a projection that missed it cannot
  lie.
* :func:`map_progress_line` — the map's progress: the certified grouped
  read (the law — "417/1000 · 3 retrying · 580 blocked" IS the map's
  progress), the state channel's avg pct riding the same read.
* :func:`read_map_aggregate` — the user's DECLARED ``aggregate=`` fn: a
  pure, READ-SIDE fn evaluated AT READ TIME over the children's RESULT
  rows (decision c — the dataflow-only fence: the join node is for DATAFLOW; progress
  aggregation is OBSERVABILITY, never a blocking node). Writes nothing.

Per-child progress lives in
THESE ROWS, read on demand — it is never a metric label series (the
workflow gauge stays workflow-dimensioned; the pin rejects the
per-child-label counterfactual).
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncGenerator, Awaitable, Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, cast

import asyncpg
import structlog

from taskq._json import dumps_str as _dumps_str
from taskq._json import loads as _loads
from taskq.backend._protocol import ConnLike, JobId
from taskq.connections import CheckoutPool
from taskq.obs import get_logger
from taskq.workflows._progress import CLASS_USER, KIND_PROGRESS
from taskq.workflows._sql import WorkflowSql

if TYPE_CHECKING:
    from taskq.workflows.api._progress_listen import ProgressListener

logger: structlog.stdlib.BoundLogger = get_logger(__name__)

__all__ = [
    "AggregateRead",
    "display_key",
    "keyed_display",
    "map_progress_line",
    "progress_sse_face",
    "progress_stream_generator",
    "read_map_aggregate",
    "rebuild_display",
    "run_display",
]


# ── the SSE face (decision f) ────────────────────────────────────────────


@dataclass(frozen=True, slots=True)
class ReplayFace:
    """One replay read's outcome.

    * ``mode='full'`` — no retained ring proves that the cursor fell
      behind its history; an unrotated node whose first event is later is
      not a gap. The replay tail reconstructs the display.
    * ``mode='partial'``: NAMED conservative loss evidence from a rotated
      node's retained window starts past the cursor's successor over the
      shared ``seq`` space, so the read cannot prove that no post-cursor
      event was pruned. A run-scoped read also names partial when any
      node's ring has rotated that far, even while another node still
      retains older events. Because ``wf_node_stream.seq`` is shared by
      all nodes and flows, a complete replay at a ring boundary can
      conservatively report partial and resync; the resync is safe and
      reconciling, never a loss. A late-starting unrotated node stays
      full. The partial tail is served and the state channel's
      latest-wins rows ride along as the re-sync payload. While retained
      ring rows provide loss evidence, a pruned-past cursor NAMES the
      mode instead of returning full with zero events. Exact per-node
      drop evidence requires a persisted watermark and schema migration,
      not part of this branch's read contract.
    """

    mode: str
    cursor: int
    oldest_retained: int | None
    events: list[dict[str, Any]]
    state_sync: list[dict[str, Any]]


async def progress_sse_face(
    pool: CheckoutPool,
    wsql: WorkflowSql,
    *,
    flow_id: JobId | None = None,
    node_id: JobId | None = None,
    last_event_id: int = 0,
    limit: int = 5000,
) -> ReplayFace:
    """The SSE face's read: the seq-cursor replay, node- or run-scoped
    (exactly one scope binds). See :class:`ReplayFace` for the modes.

    The run scope's oldest-retained check takes the newest per-node
    retained bound among nodes whose ring has dropped rows, so a node
    rotated past the cursor's successor is named partial even when another
    node still retains older events. This check is conservative evidence
    over the shared schema-global ``seq`` space: unrelated flows consume
    sequence numbers between one node's events, so a rotated ring that
    dropped only pre-cursor events can still report partial and resync. A
    complete run at a ring boundary may therefore report partial; the
    resync payload is safe and reconciling, and there is no silent gap. A
    late-starting unrotated node never marks a complete run partial. Exact
    per-node drop evidence requires a persisted watermark and schema
    migration, not part of this branch."""
    assert (flow_id is None) != (node_id is None), "scope: exactly one of flow/node"
    async with pool.acquire() as conn:
        if node_id is not None:
            events = await conn.fetch(wsql.progress_replay_node, last_event_id, node_id, limit)
            oldest: int | None = await conn.fetchval(wsql.progress_ring_oldest_node, node_id)
        else:
            events = await conn.fetch(wsql.progress_replay_run, last_event_id, flow_id, limit)
            oldest = await conn.fetchval(wsql.progress_ring_oldest_run, flow_id)
    pruned_past_cursor = last_event_id > 0 and oldest is not None and oldest > last_event_id + 1
    state_sync: list[dict[str, Any]] = []
    if pruned_past_cursor:
        async with pool.acquire() as conn:
            if node_id is not None:
                rows = await conn.fetch(wsql.progress_state_read_node, node_id)
            else:
                rows = await conn.fetch(wsql.progress_state_read_run, flow_id)
        state_sync = [dict(r) for r in rows]
    return ReplayFace(
        mode="partial" if pruned_past_cursor else "full",
        cursor=last_event_id,
        oldest_retained=int(oldest) if oldest is not None else None,
        events=[dict(r) for r in events],
        state_sync=state_sync,
    )


# ── the display model (the progress-lie fence, the progress-lie fence) ─────────────────


def _empty_entry() -> dict[str, Any]:
    """One display entry's blank shape — status/pct/message/error_class
    PLUS the node's IDENTITY (``step_key`` + ``map_index``, the
    identity surface: the uuid alone cannot say which node
    the entry renders). The ghost's identity fills when the ledger row
    lands (the LEDGER-WINS pass)."""
    return {
        "status": None,
        "pct": None,
        "message": None,
        "error_class": None,
        "step_key": None,
        "map_index": None,
    }


def display_key(step_key: object, map_index: object) -> str | None:
    """One display entry's KEY in the keyed view: the step_key itself
    for a static node (``"ocr_node"``), the step_key + the map index for
    a map child (``"fetch.item[3]"`` — the siblings SHARE the step_key;
    keying bare would collapse them last-wins), and ``None`` for an
    entry no ledger row has named yet (a ghost cannot be keyed — it is
    omitted from the keyed view, still present in the uuid view)."""
    if not isinstance(step_key, str) or not step_key:
        return None
    if map_index is None:
        return step_key
    return f"{step_key}[{map_index}]"


def keyed_display(display: dict[str, dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """The keyed view over a display (:func:`run_display` /
    :func:`rebuild_display`'s product): the step_key'd dict,
    ``{"ocr_node": {"pct": 45, ...}}``, for the consumer's render without
    the out-of-band ledger join. The values are the same entry dicts the
    uuid view holds (one display, two keyings, never a second model).
    Entries the ledger has not named (``display_key`` returns ``None``) are
    omitted, never invented."""
    keyed: dict[str, dict[str, Any]] = {}
    for entry in display.values():
        key = display_key(entry.get("step_key"), entry.get("map_index"))
        if key is not None:
            keyed[key] = entry
    return keyed


def rebuild_display(
    ledger_rows: list[dict[str, Any]],
    state_rows: list[dict[str, Any]],
    events: list[dict[str, Any]],
) -> dict[str, dict[str, Any]]:
    """The run explorer's display model, reconstructed FROM the ROWS — the
    PURE function (the connect shape and the replay fold are THIS).

    The node's STATUS renders from the LEDGER rows —
    the user progress renders inside whatever the state is; it can never
    flip a terminal state back to running. The progress row is ADVISORY.

    Every entry carries
    ``step_key`` + ``map_index`` — the LEDGER ROW'S own fields, stamped
    at the first pass and again at the LEDGER-WINS pass (a ghost the
    first pass missed still gets named when the ledger lands). The
    keyed view (:func:`keyed_display`) is the consumer's render over
    these.

    * ``ledger_rows`` — the LEDGER read (the authority: the jobs rows).
    * ``state_rows`` — the STATE channel's latest-wins backfill (the
      pruned window's fix — latest-wins needs no history).
    * ``events`` — the replayed stream (the freshness), folded in SEQ
      ORDER (the seq-cursor law); the LEDGER WINS last: where a ledger
      row exists its status is the final word, so a projection that
      missed it cannot lie.
    """
    disp: dict[str, dict[str, Any]] = {}
    for r in ledger_rows:
        disp[str(r["id"])] = {
            "status": r["status"],
            "pct": None,
            "message": None,
            "error_class": r.get("error_class"),
            "step_key": r.get("step_key"),
            "map_index": r.get("map_index"),
        }
    # The state channel's latest-wins backfill (the pruned-window fix).
    for s in state_rows:
        if s["channel"] != "progress":
            continue
        d = disp.setdefault(str(s["node_id"]), _empty_entry())
        if d["pct"] is None:
            d["pct"] = s["pct"]
            d["message"] = s["message"]
    # The replay, in seq ORDER — the seq-cursor law.
    for e in sorted(events, key=lambda e: int(e["seq"])):
        d = disp.setdefault(str(e["node_id"]), _empty_entry())
        p = e["payload"]
        if isinstance(p, str):
            p = _loads(p)
        if e["class"] == CLASS_USER and e["kind"] == KIND_PROGRESS:
            # Progress renders inside whatever the state is — the lie's
            # fence: an emission can never flip a terminal state back to
            # running (the fold writes pct/message only).
            d["pct"] = p.get("pct", d["pct"])
            d["message"] = p.get("message", d["message"])
        elif e["class"] == "auto" and e["kind"] == "wf.node.terminal":
            d["status"] = p.get("outcome", d["status"])
    # where a ledger row exists its status is the final word — a projection
    # that missed it cannot lie. The identity rides the same pass: a ghost
    # named here carries the row's own step_key/map_index (the named view never
    # renders an unnamed lie).
    for r in ledger_rows:
        if str(r["id"]) in disp:
            d = disp[str(r["id"])]
            d["status"] = r["status"]
            d["step_key"] = r.get("step_key")
            d["map_index"] = r.get("map_index")
    return disp


async def run_display(
    pool: CheckoutPool, wsql: WorkflowSql, flow_id: JobId
) -> dict[str, dict[str, Any]]:
    """The run explorer's display read (the connect shape): the ledger and
    the state channel, with the replayed tail applied on top via
    :func:`rebuild_display` as the SSE delivers it. The display's state is
    ledger-derived at every connect (the ledger-wins law), so a stale
    progress row costs freshness, never the state. The display's identity is
    the row's own: every entry carries ``step_key`` and ``map_index`` from
    the ledger read, and the keyed view (:func:`keyed_display`) renders it
    name-first."""
    async with pool.acquire() as conn:
        ledger_rows = await conn.fetch(wsql.workflow_nodes, flow_id)
        state_rows = await conn.fetch(wsql.progress_state_read_run, flow_id)
    return rebuild_display([dict(r) for r in ledger_rows], [dict(r) for r in state_rows], [])


# ── the aggregation (decision c — derived at read, the dataflow-only fence) ──────────


@dataclass(frozen=True, slots=True)
class AggregateRead:
    """Result returned by :func:`read_map_aggregate`.

    Attributes:
        value: Output of the declared or explicit aggregate function, or the
            list of decoded child results when neither is provided.
        children: Number of succeeded child results included in this read.
        read_ms: Elapsed time in milliseconds for the database fetch, row
            filtering, and result-envelope decoding (excluding ``fn``).
        fn_ms: Elapsed time in milliseconds spent running ``fn`` (``0.0`` when
            no aggregate function ran).
    """

    value: object
    children: int
    read_ms: float
    fn_ms: float


async def read_map_aggregate(
    pool: CheckoutPool,
    wsql: WorkflowSql,
    flow_id: JobId,
    parent_id: JobId,
    fn: Callable[[list[Any]], object] | None = None,
) -> AggregateRead:
    """Evaluate a read-only aggregate over succeeded map or route child results.

    Reads succeeded child rows for *parent_id* (the map or route source row's
    id) without writing any workflow state. Child results are ordered
    deterministically by ``id`` (matching the map join's ordered collect) and
    decoded through the canonical result-envelope decoder. When the item rows
    cannot supply the full collect (a fork materializing only its seeded
    auto-join, or per-row result retention sweeping all or part of the item
    rows before the later-finishing join), one succeeded ``.join`` row's full
    collected result supplies the same input. Whenever item detail is
    incomplete and exactly one succeeded join does not supply a valid full
    list, including when the join is still pending, failed, or more than one
    join row survives, the read fails closed with
    :class:`~taskq.workflows.api._runner_errors.WorkflowResultDetailUnavailableError`
    (never a plausible partial or empty aggregate), because its item detail
    rows do not cover the full collect. A join row whose result is missing,
    truncated, or not a list fails closed the same way.

    Whole-list memory contract: this function fetches and decodes all
    succeeded child results into a single Python list in memory before calling
    *fn*. A map can fan out up to the 32,768-child ceiling, so for large maps
    or large per-child results, check progress counts first (for example via
    :func:`map_progress_line` or :func:`run_display`, or inspect ``children``)
    before calling this on a polling dashboard.

    When *fn* is omitted, the aggregate declared on the workflow definition is
    resolved from the definition registry by the flow root's workflow name.
    When neither a declared aggregate nor an explicit *fn* is available,
    ``value`` is the list of decoded child results and ``fn_ms`` is ``0.0``.

    ``read_ms`` measures the elapsed database fetch, row filtering, and
    envelope decoding; ``fn_ms`` measures the synchronous *fn* call alone.
    ``pool`` takes the same checkout surface ``run_display`` does: a bare
    ``asyncpg.Pool`` or a bounded adapter. The read writes nothing: progress
    aggregation is observation, never a blocking node, and the join node
    exists for dataflow.
    """
    from taskq.workflows.api._runner_codec import decode_result, truncation_marker
    from taskq.workflows.api._runner_errors import WorkflowResultDetailUnavailableError

    t_read = time.perf_counter()
    async with pool.acquire() as conn:
        fetched_rows = await conn.fetch(wsql.progress_child_results, parent_id)
        if fn is None:
            fn = await _resolve_declared_aggregate(conn, wsql, flow_id, parent_id)

    # The query flags a succeeded item row with no result (swept, or not
    # representable in the item-row read) so even surviving item rows cannot
    # masquerade as the whole map. Read through ``.get`` so a caller's row
    # double omitting the column is simply complete. When no child row
    # qualifies, the query returns an evidence row carrying the flag.
    item_detail_incomplete = any(bool(r.get("item_detail_incomplete", False)) for r in fetched_rows)
    # Keep all item rows (including route arms <parent>.item:<type-tag>, even
    # if a route type is named join). A fork may instead materialize only the
    # auto-join; its full result is the same aggregate input. A swept item
    # row (result NULL) never hydrates: the join row, seeded or not, is the
    # only row retained result-less so its expiry can fail closed below.
    join_rows = [
        r
        for r in fetched_rows
        if ".item:" not in str(r["step_key"]) and str(r["step_key"]).endswith(".join")
    ]
    item_rows = [
        r
        for r in fetched_rows
        if r["result"] is not None
        and (".item:" in str(r["step_key"]) or not str(r["step_key"]).endswith(".join"))
    ]
    results: list[Any] = []
    if item_detail_incomplete and len(join_rows) != 1:
        # Incomplete item detail is only safe when one succeeded join supplies
        # the full collect. With no join row (for example the join is pending
        # or failed) or more than one join row, fail closed rather than return
        # the surviving subset or an empty aggregate.
        locator = join_rows[0] if join_rows else fetched_rows[0]
        if join_rows:
            reason = (
                "its item detail rows are incomplete and multiple succeeded joins "
                "do not supply one full collect"
            )
        else:
            reason = (
                "its item detail rows are incomplete and no succeeded join supplies the full "
                "collect"
            )
        raise WorkflowResultDetailUnavailableError(
            node_id=locator.get("id"),
            step_key=str(locator.get("step_key")),
            reason=reason,
        )
    if len(join_rows) == 1 and (not item_rows or item_detail_incomplete):
        join_row = join_rows[0]
        # A succeeded join proves the item set finished; when the item rows
        # are absent or incomplete, its full collect is the aggregate input
        # (seeded fork or per-row retention), never a partial item list. A
        # missing, truncated, or non-list result fails closed: the item detail
        # rows do not cover the full collect, so a partial would be a
        # plausible lie. ``fork_seeded`` is read through ``.get`` so a
        # caller's row double omitting the column is a non-seeded join, not a
        # KeyError.
        join_label = (
            "the seeded map join" if bool(join_row.get("fork_seeded", False)) else "the map join"
        )
        detail_state = "are absent" if not item_rows else "are incomplete"
        raw_result = join_row["result"]
        if raw_result is None:
            raise WorkflowResultDetailUnavailableError(
                node_id=join_row["id"],
                step_key=str(join_row["step_key"]),
                reason=(f"{join_label}'s result expired and its item detail rows {detail_state}"),
            )
        carries_marker, _marker = truncation_marker(raw_result)
        if carries_marker:
            raise WorkflowResultDetailUnavailableError(
                node_id=join_row["id"],
                step_key=str(join_row["step_key"]),
                reason=f"{join_label} is truncated and its item detail rows {detail_state}",
            )
        joined: object = decode_result(
            raw_result,
            node_id=join_row["id"],
            step_key=str(join_row["step_key"]),
        )
        if not isinstance(joined, list):
            raise WorkflowResultDetailUnavailableError(
                node_id=join_row["id"],
                step_key=str(join_row["step_key"]),
                reason=f"{join_label}'s result is not a list",
            )
        results = list(cast("list[Any]", joined))
    else:
        results = [
            decode_result(r["result"], node_id=r.get("id"), step_key=str(r["step_key"]))
            for r in item_rows
        ]
    read_ms = (time.perf_counter() - t_read) * 1000
    value: object = results
    fn_ms = 0.0
    if fn is not None:
        t0 = time.perf_counter()
        value = fn(results)
        fn_ms = (time.perf_counter() - t0) * 1000
    return AggregateRead(value=value, children=len(results), read_ms=read_ms, fn_ms=fn_ms)


async def _resolve_declared_aggregate(
    conn: ConnLike,
    wsql: WorkflowSql,
    flow_id: JobId,
    parent_id: JobId,
) -> Callable[[list[Any]], object] | None:
    """The declared aggregate's DURABLE resolution: the flow root's
    stamped workflow name → the REGISTERED DEFINITION's ``aggregates`` →
    the join step key. ``None`` when undeclared (the read returns the raw
    rows) or unresolvable (a cold registry — the loudness doctrine lives
    in the caller's surfaces, the value never lies: it IS the rows)."""
    root = await conn.fetchval(
        f"""SELECT metadata->>'workflow' FROM {wsql.schema}.jobs
            WHERE id = $1::uuid AND step_key = '__flow__'""",
        flow_id,
    )
    if not root:
        return None
    join_key = await conn.fetchval(
        f"SELECT step_key FROM {wsql.schema}.jobs WHERE id = $1::uuid", parent_id
    )
    from taskq.workflows.definitions import get_registry

    try:
        definition = get_registry().get(root)
    except KeyError:
        return None
    return definition.aggregates.get(join_key or "")


async def map_progress_line(
    pool: asyncpg.Pool, wsql: WorkflowSql, parent_id: JobId
) -> list[dict[str, Any]]:
    """The map's progress LINE (decision c): the certified grouped read —
    done/running/blocked IN the query — LEFT JOINed to the state channel
    (the children's avg pct). one read, never a second instrument, never
    a per-child metric series (the fence — per-child progress lives in
    the rows this serves on demand)."""
    async with pool.acquire() as conn:
        rows = await conn.fetch(wsql.workflow_map_progress, parent_id)
    return [dict(r) for r in rows]


# ── the SSE stream generator (the face's wire shape) ─────────────────────


def _pool_identity(pool: CheckoutPool) -> object:
    """The pool object whose identity names the database behind *pool*.

    A ``BoundedPool`` is a per-request (and, for a long-lived stream, a
    per-poll) wrapper around a raw ``asyncpg.Pool``: a fresh wrapper is not a
    new database, so identity decisions read the raw pool behind it. A bare
    ``asyncpg.Pool`` is its own identity.
    """
    wrapped = getattr(pool, "pool", None)
    return wrapped if wrapped is not None else pool


async def progress_stream_generator(
    pool: CheckoutPool,
    wsql: WorkflowSql,
    *,
    flow_id: JobId,
    last_event_id: int = 0,
    page_limit: int = 5000,
    poll_s: float = 1.0,
    stop: asyncio.Event | None = None,
    listener: ProgressListener | None = None,
    resolve_pool: Callable[[], CheckoutPool] | None = None,
    on_listener_closed: Callable[[], Awaitable[None]] | None = None,
    should_continue: Callable[[], Awaitable[bool]] | None = None,
) -> AsyncGenerator[dict[str, str], None]:
    """The run's progress SSE stream — the frames the HTTP face maps onto
    ``sse-starlette`` (the route is the thin mapping; this generator is
    the testable machine, the seq-cursor law applied to the progress
    stream).

    The DISPLAY frame
    first (the ledger + the state channel — the state is ledger-derived,
    never stream-derived), then the replayed tail as ``progress`` frames
    in seq order (``id:`` the seq — the SSE reconnect contract). A cursor
    the ring pruned past yields the NAMED ``resync`` frame (the partial
    mode + the state payload) before the tail — never a silent
    empty-success. Idle ticks emit nothing (the keepalive is the HTTP
    layer's).

    with *listener* wired (a started :class:`ProgressListener` — the
    same LISTEN/NOTIFY transport the HITL broadcast landed), the write's
    own knock wakes the replay IMMEDIATELY — sub-poll latency, the
    frames still the seq-cursor read's own (the read is the truth, the
    push buys latency). The poll tick stays as the FALLBACK BELT: a
    missed knock (the PgBouncer landmine, a dead session) costs one
    ``poll_s`` interval, never correctness.

    *page_limit* bounds each replay page. A page that fills it (and
    advances the cursor) is re-read immediately — the same full-batch
    drain the lifecycle event feed uses — so a consumer far behind
    catches up at query speed instead of one page per poll interval. The
    idle sleep or listener wait runs only once the replay is caught up
    (or a full page did not advance the cursor, so a non-advancing source
    cannot spin).

    *resolve_pool* makes the stream follow its pool's replacement: the
    initial display and each poll iteration re-resolve it, and when the
    resolved raw pool is a different object the display and seq cursor
    rebuild from scratch (a fresh ``display`` frame with cursor 0) before the
    tail resumes. A replacement pool may answer from another database —
    or a failover target — whose seq space and rows the old baseline says
    nothing about, and a cursor carried over would name a position that
    database never had ("the silent-gap" shape by a second route).

    *should_continue* is the caller's liveness re-check (the HTTP face binds
    its session verifier here): it runs at the top of every poll tick,
    BEFORE the pool is resolved or any row is read, so a revoked session ends
    at the next tick with no further query and no further frame even when the
    flow is idle and emits no events. The initial display is the caller's own
    pre-open check: it runs before this generator starts.
    """
    import asyncio as _asyncio

    cursor = last_event_id
    if resolve_pool is not None:
        live_pool = resolve_pool()
        if _pool_identity(live_pool) is not _pool_identity(pool):
            # The request's cursor belongs to the pool captured before this
            # first read. A replacement may be another database with its own
            # sequence space, so the initial display starts that baseline over.
            cursor = 0
        pool = live_pool
    resolved_pool = _pool_identity(pool)
    display = await run_display(pool, wsql, flow_id)
    yield {
        "event": "display",
        "id": str(cursor),
        "data": _dumps_str({"nodes": display}),
    }

    async def _drop_closed_listener() -> None:
        nonlocal listener
        if listener is None or not listener.closed:
            return
        # A listener that exhausted its reconnect budget stops being a
        # latency accelerator; drop it, let the owner stop/release its
        # LISTEN lease immediately, and continue serving on the poll belt.
        listener = None
        logger.warning(
            "progress-stream-listener-degraded-to-polling",
            flow_id=str(flow_id),
            poll_s=poll_s,
        )
        if on_listener_closed is not None:
            await on_listener_closed()

    while stop is None or not stop.is_set():
        if should_continue is not None and not await should_continue():
            return
        await _drop_closed_listener()
        read_pool = resolve_pool() if resolve_pool is not None else pool
        if _pool_identity(read_pool) is not resolved_pool:
            # The connect shape, re-applied: a replacement pool's display is
            # the only honest frame to send, and its seq space starts over.
            resolved_pool = _pool_identity(read_pool)
            cursor = 0
            display = await run_display(read_pool, wsql, flow_id)
            yield {
                "event": "display",
                "id": str(cursor),
                "data": _dumps_str({"nodes": display}),
            }
        face = await progress_sse_face(
            read_pool, wsql, flow_id=flow_id, last_event_id=cursor, limit=page_limit
        )
        if face.mode == "partial":
            # the window was pruned under the cursor — the re-sync rides before
            # the tail (the display converges from the state rows; latest-wins
            # needs no history).
            yield {
                "event": "resync",
                "id": str(cursor),
                "data": _dumps_str(
                    {
                        "mode": "partial",
                        "oldest_retained": face.oldest_retained,
                        "state_sync": face.state_sync,
                    }
                ),
            }
        cursor_before_page = cursor
        for e in face.events:
            seq = int(e["seq"])
            if seq > cursor:
                cursor = seq
            yield {
                "event": "progress",
                "id": str(seq),
                "data": _dumps_str(e),
            }
        if len(face.events) >= page_limit and cursor > cursor_before_page:
            # A full page means more rows may already be waiting: re-read
            # immediately so catch-up drains at query speed. The loop top
            # still runs stop, liveness, listener health, and pool
            # resolution before the next read.
            continue
        # the knock wakes the replay; the timeout is the poll cadence (a missed
        # knock costs freshness only).
        if listener is None:
            await _asyncio.sleep(poll_s)
        else:
            waited = False
            if not listener.closed:
                await listener.wait(poll_s)
                waited = True
            if listener.closed:
                await _drop_closed_listener()
                if not waited:
                    await _asyncio.sleep(poll_s)
