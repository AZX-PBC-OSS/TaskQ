"""The workflow progress emission surface: ``ctx.progress`` — the
emission op, the client-side coalesce, and the auto-class projection.

DECISION (a) — the EMISSION OP: typed + bounded. ``pct`` is an int in
0..100 or None (validated — a wrong shape is the TYPED refusal,
:class:`ProgressRefusedError`, never a silent coercion); ``message`` is
chars-capped (the ErrorInfo chars discipline); ``data`` is jsonb, capped
the truncation shape (truncated WITH the ``__truncated__`` marker, never
silent), optionally validated against the node's DECLARED payload schema
(the gate-declaration pattern — the declaration is what makes a separate UI
render the emission, the context-contract law applied to progress).

DECISION (d) — the PERSISTENCE the flush serves: the STATE channel (the
latest-wins upsert, one row per (node, channel) forever) + the STREAM
channel (the bounded per-node ring, drop-oldest with the dropped counter
ON the RECORD).

DECISION (e) — the ASYMMETRY, the law of this module: **observability
degrades first, never correctness.** Emissions land latest-wins in an
in-memory buffer; one flush task drains it at the cadence bound (~20
deltas/s at the 50 ms cadence); the flush is BEST-EFFORT — its failures
are counted and logged, never raised into the body; the buffer never
touches the finalize path (``aclose`` runs before the node's finalize
tx1, bounded by a timeout, and swallows its own failures). A lost
emission costs FRESHNESS; a blocked node costs CORRECTNESS. The
occurrence counter makes the coalescing HONEST: the state row's
``occurrences`` counts every emission that coalesced into it, so the
record always shows both the delivered state and the emission rate.

DECISION (b) — the AUTO PROJECTION: the engine's node-start/terminal
events project into the same stream with ``class='auto'`` — one seq
space, one class discriminator, the closed kind vocabulary the closed-vocabulary fence;
the storage domain's CHECK constraints are its teeth). The projection is
ADDITIVE writes at the claim/finalize seams (the runner's), never inside
the finalize's transactions — :func:`finalize_node` is unchanged (the
zero-finalize-changes probe is a shipped pin).
"""

from __future__ import annotations

import asyncio
from typing import Any, Final, cast

import asyncpg
import structlog

from taskq._json import dumps as _json_dumps
from taskq._json import dumps_str as _dumps_str
from taskq.backend._protocol import ConnLike, JobId
from taskq.obs import record_progress_flush_failure, safe_str
from taskq.workflows._sql import WorkflowSql
from taskq.workflows._types import _jsonb

__all__ = [
    "CLASS_AUTO",
    "CLASS_USER",
    "DATA_MAX_BYTES",
    "FLUSH_CADENCE_S",
    "KIND_NODE_STARTED",
    "KIND_NODE_TERMINAL",
    "KIND_PROGRESS",
    "KIND_VOCABULARY",
    "MESSAGE_MAX",
    "MESSAGE_TERMINAL_MAX",
    "PROGRESS_NOTIFY_CHANNEL",
    "PROGRESS_RING_BOUND",
    "STREAM_CHANNEL",
    "ProgressEmitter",
    "ProgressRefusedError",
    "knock_progress",
    "project_auto_event",
    "validate_emission",
]

# ── the closed vocabulary (decision b — the closed-vocabulary fence) ─────────────────────

#: The user class: emissions the body made (``ctx.progress``).
CLASS_USER: Final[str] = "user"
#: The auto class: the engine's projection (the node's claim/terminal
#: seams — additive writes, never second-guessing the ledger, which owns
#: the state).
CLASS_AUTO: Final[str] = "auto"

#: The user class's only kind.
KIND_PROGRESS: Final[str] = "progress"
#: The auto class: the claim seam's projection.
KIND_NODE_STARTED: Final[str] = "wf.node.started"
#: The auto class: the finalize seam's projection.
KIND_NODE_TERMINAL: Final[str] = "wf.node.terminal"

#: The closure itself: every kind the stream may carry, validated at emit
#: and enforced by the storage domain's check (01.00.29). A third
#: vocabulary cannot sprout — the fleet's SSE-fragmentation fossil is
#: structurally closed here.
KIND_VOCABULARY: Final[frozenset[str]] = frozenset(
    {KIND_PROGRESS, KIND_NODE_STARTED, KIND_NODE_TERMINAL}
)

#: The state channel's row for a node's stream counters (the dropped
#: counter's home — the honest emitted-vs-delivered pair).
STREAM_CHANNEL: Final[str] = "__stream__"

#: one global channel; the SCHEMA rides the payload (pg_notify is per-database
#: and the schema-per-module estate shares one database — the listener filters
#: by the payload's ``schema`` field, P8's law). The payload is the pointer
#: only — schema, flow, node, seq; the row is the truth, never the knock (the
#: redact law holds at the knock; a consumer that misses every knock still
#: converges by the seq-cursor read).
PROGRESS_NOTIFY_CHANNEL: Final[str] = "taskq_wf_progress"


async def knock_progress(
    conn: ConnLike, *, schema: str, flow_id: JobId, node_id: JobId, seq: int
) -> None:
    """one ``pg_notify`` on the WRITE'S own CONNECTION (the HITL
    broadcast's leg discipline): the knock rides the same connection the
    write used, after the write's statements — the pointer (schema,
    flow, node, seq) only. A knock failure is a FRESHNESS loss, never a
    correctness one — the callers count it with the write's own
    best-effort accounting (the asymmetry's law: observability degrades
    first)."""
    payload = _dumps_str(
        {"schema": schema, "flow_id": str(flow_id), "node_id": str(node_id), "seq": seq}
    )
    await conn.execute("SELECT pg_notify($1, $2)", PROGRESS_NOTIFY_CHANNEL, payload)


# ── the bounds (decision a + e) ──────────────────────────────────────────

#: The stream ring's per-node bound (decision d; the retention owns the
#: bounds — the sweep arm prunes leaked rings back to it).
PROGRESS_RING_BOUND: Final[int] = 64
#: The coalesce cadence bound — the PoC's ~20 deltas/s measured shape.
FLUSH_CADENCE_S: Final[float] = 0.05
#: The emission op's message cap (the ErrorInfo chars discipline).
MESSAGE_MAX: Final[int] = 1024
#: The finalize's terminal projection's message cap (the ledger terminal's
#: own 500-char rule — the projection carries no traceback).
MESSAGE_TERMINAL_MAX: Final[int] = 500
#: The emission op's data cap (the truncation cap shape — the tors call shape:
#: truncate with the marker, never silently).
DATA_MAX_BYTES: Final[int] = 8 * 1024

#: The flush-loss log (the asymmetry's loudness half — the PoC's
#: a systematically failing flush is invisible unless the
#: record stays loud). The first loss warns (a body whose flushes all
#: fail must not look healthy in the logs); subsequent losses ride the
#: emitter's counted record (``write_errors``) at debug.
logger: structlog.stdlib.BoundLogger = structlog.get_logger(__name__)


class ProgressRefusedError(TypeError):
    """A wrong-shaped emission — the TYPED REFUSAL (decision a's door).

    Raised for a ``pct`` that is not an int in 0..100, or ``data`` that
    violates the node's declared payload schema. never raised for
    infrastructure failures — those are the flush's counted, logged
    best-effort path (the asymmetry: the refusal is an AUTHORING error
    the body must see; a lost write is an observability degradation it
    must not)."""


def validate_emission(
    pct: int | None,
    message: str | None,
    data: dict[str, Any] | None,
    schema_decl: type[Any] | None,
) -> tuple[int | None, str | None, dict[str, Any] | None]:
    """The emission op's typed gate — validate + bound, then hand back the
    shape the flush writes. A wrong shape is :class:`ProgressRefusedError`.

    ``schema_decl`` is the node's DECLARED payload schema (the
    gate-declaration pattern): a pydantic model the ``data`` must satisfy —
    the declaration is what makes a separate UI render the emission (the
    context-contract law). A declaration the data violates is a typed
    refusal, never a silent pass.

    The return carries the VALIDATED
    MODEL'S own dump
    (``model_dump(mode="json")`` — the jsonb-shaped projection), never
    the pre-validation dict. The rejected hole: the model_validate ran
    (lax — pydantic coerces) and its answer was THROWN AWAY, the raw
    dict stored — ``{"page": "42"}`` against a declared
    ``page: int`` landed the STRING in the state row, the stream ring,
    and every downstream reader: the schema was decoration, the storage
    lied. The validated dump is also jsonb-clean by construction (the
    model's own field serializers ran)."""
    if pct is not None:
        # The isinstance checks look unnecessary to a type checker because
        # the annotations say int | None — body code is under no such
        # discipline at runtime, and the confused types are exactly what
        # this gate exists for (the jobs ctx.progress gate's own pattern).
        if isinstance(pct, bool) or not isinstance(pct, int):  # pyright: ignore[reportUnnecessaryIsInstance]
            raise ProgressRefusedError(f"pct must be int 0..100, got {type(pct).__name__}")
        if not 0 <= pct <= 100:
            raise ProgressRefusedError(f"pct must be int 0..100, got {pct}")
    if message is not None and not isinstance(message, str):  # pyright: ignore[reportUnnecessaryIsInstance]
        message = str(message)
    if message is not None:
        message = message[:MESSAGE_MAX]
    if data is not None:
        if not isinstance(data, dict):  # pyright: ignore[reportUnnecessaryIsInstance]
            raise ProgressRefusedError(f"data must be a dict, got {type(data).__name__}")
        if schema_decl is not None:
            from pydantic import ValidationError

            try:
                model = schema_decl.model_validate(data)
            except ValidationError as exc:
                raise ProgressRefusedError(
                    f"data violates the node's declared progress schema: {safe_str(exc)}"
                ) from exc
            # never the pre-validation dict — see the docstring. the coercion
            # the declared schema performed is the record.
            dumped = model.model_dump(mode="json")
            data = cast("dict[str, Any]", dumped)
        data = _cap_data(data)
    return pct, message, data


def _cap_data(data: dict[str, Any]) -> dict[str, Any]:
    """the truncation cap shape: oversize data truncated WITH the MARKER (never
    silently — the reader must know it read a truncation)."""
    raw = _json_dumps(data)
    if len(raw) <= DATA_MAX_BYTES:
        return data
    return {"__truncated__": len(raw)}


class ProgressEmitter:
    """One node attempt's emission buffer — the client-side coalesce
    (the coalesce fence) + the honest counters.

    Emissions land LATEST-WINS in the buffer; one flush
    task drains it at the cadence bound. The occurrence counter makes the
    coalescing honest — the STATE row counts every emission that
    coalesced into it, so the record shows both the delivered state and
    the emission rate.

    ASYMMETRY (decision e): :meth:`progress` never awaits the
    network; the flush task is best-effort — failures are counted
    (``write_errors``) and logged, never raised into the body;
    :meth:`aclose` is bounded and swallowing (it runs before the node's
    finalize — the buffer never touches the finalize path). A body whose
    every flush fails still terminalizes normally: the emission is
    best-effort, proven by pin.
    """

    def __init__(
        self,
        pool: asyncpg.Pool,
        wsql: WorkflowSql,
        *,
        flow_id: JobId,
        node_id: JobId,
        ring_bound: int = PROGRESS_RING_BOUND,
        cadence_s: float = FLUSH_CADENCE_S,
        schema_decl: type[Any] | None = None,
        enabled: bool = True,
        acquire_timeout: float | None = None,
    ) -> None:
        self._pool = pool
        self._wsql = wsql
        self._flow_id = flow_id
        self._node_id = node_id
        self._ring_bound = ring_bound
        self._cadence_s = cadence_s
        self._schema_decl = schema_decl
        self._enabled = enabled
        #: The flush's pool-checkout bound, threaded from the runner that owns
        #: the attempt. ``None`` is unbounded on a raw ``asyncpg.Pool`` and
        #: inherits a default bound only from a pool adapter such as
        #: ``BoundedPool``.
        self._acquire_timeout = acquire_timeout
        # the body's emission calls; the attempted non-empty flushes,
        # including attempts a rollback discarded; the stream appends
        # whose durable group committed; the ring's drop-oldest
        # casualties whose group committed; the flush failures
        # (best-effort, never raised).
        self.emitted = 0
        self.flushes = 0
        self.appended = 0
        self.dropped_total = 0
        self.write_errors = 0
        self._pending: dict[str, Any] | None = None
        self._pending_n = 0
        self._flush_task: asyncio.Task[None] | None = None
        self._lock = asyncio.Lock()
        self._closed = False

    @property
    def schema_decl(self) -> type[Any] | None:
        """The node's DECLARED payload schema (the gate-declaration pattern)
        — the validation contract ``ctx.progress``'s typed gate enforces."""
        return self._schema_decl

    # ── the op the body calls (via ctx.progress) ────────────────────────
    async def emit(
        self,
        pct: int | None,
        message: str | None,
        data: dict[str, Any] | None,
    ) -> None:
        """The validated path (``ctx.progress``'s delegate): the typed
        gate runs first (a wrong shape is :class:`ProgressRefusedError`,
        raised into the body — an authoring error is the body's problem),
        then the buffer takes it latest-wins and the cadence flush is
        armed. Never awaits the network."""
        pct_v, message_v, data_v = validate_emission(pct, message, data, self._schema_decl)
        self._submit(pct_v, message_v, data_v)

    def _submit(
        self,
        pct: int | None,
        message: str | None,
        data: dict[str, Any] | None,
    ) -> None:
        """Buffer one ALREADY-VALIDATED emission (latest-wins) and, unless the
        emitter is already closed, arm the cadence flush. Sync. PRIVATE BY LAW:
        the PUBLIC op is :meth:`emit` (``ctx.progress``'s delegate)
        and it VALIDATES — the buffer write was once a public ``submit``
        that validated nothing, and the rejected hole is exactly what a
        public unvalidated door admits: a ``pct=999`` persisted to the
        state row (the storage CHECK is the backstop, but the typed gate
        is the contract — a shape the gate never saw must never reach the
        buffer). The private name is the seam's own enforcement: an
        engine caller who needs the validated write path goes through the
        gate."""
        self.emitted += 1
        if not self._enabled:
            return
        if self._closed:
            # One close per emitter: ``aclose`` marks the emitter closed before
            # its last drain, and every production emitter is closed once by the
            # runner (ordinary body exits close in the inner ``finally`` around
            # body execution, and loop nodes close in the loop branch's
            # ``finally``). Any submission arriving after that mark has no drain
            # left (for example, a deadline-managed body outliving its attempt's
            # close, or a stale writer racing finalization), so it is dropped,
            # logged, and counted rather than buffered or allowed to arm another
            # cadence task against a released claim.
            self.write_errors += 1
            if self.write_errors == 1:
                logger.warning(
                    "progress-flush-lost",
                    kind="progress-flush-lost",
                    flow_id=str(self._flow_id),
                    node_id=str(self._node_id),
                    phase="post_close",
                    note="the emitter is closed: this emission has no drain "
                    "left, and the node's correctness is unaffected",
                )
            else:
                logger.debug(
                    "progress-flush-lost",
                    kind="progress-flush-lost",
                    flow_id=str(self._flow_id),
                    node_id=str(self._node_id),
                    phase="post_close",
                    write_errors=self.write_errors,
                )
            return
        self._pending = {"pct": pct, "message": message, "data": data}
        self._pending_n += 1
        if self._flush_task is None or self._flush_task.done():
            self._flush_task = asyncio.create_task(self._flush_at_cadence())

    async def _flush_at_cadence(self) -> None:
        """Hold the cadence, write the latest, let the
        emissions that arrived during the hold ride along (the occurrence
        counter counts them), and keep the cadence ARMED: an emission
        submitted while a flush's database write is in flight lands in the
        buffer after the arming check in :meth:`_submit` ran (the task is
        still live, so no new task arms), so the loop must pick it up on
        the next cadence cycle instead of stranding it until a later
        emission or the close."""
        await asyncio.sleep(self._cadence_s)
        while True:
            await self._flush_once()
            # Re-check under the lock with NO await between the check and a
            # return: _submit runs synchronously, so an emission can only
            # land before this check (the loop flushes it) or after the
            # task completes (the arming check sees done() and arms a new
            # task), and nothing can strand in between.
            async with self._lock:
                if self._closed or self._pending is None:
                    return
            await asyncio.sleep(self._cadence_s)

    async def _flush_once(self) -> None:
        """One drain: the STREAM append+trim (the drop count RETURNED) +
        the STATE upsert (latest-wins) + the stream counters row — the
        three durable statements are ONE transaction (a cancellation or
        failure between them rolls the whole group back; a fragment — a
        stream row the state row never counts — is not committable), one
        connection, best-effort throughout; the knock rides after the
        commit (a lost knock is a freshness loss, never a lost
        record)."""
        async with self._lock:
            if self._pending is None:
                return
            snap, n = self._pending, self._pending_n
            self._pending = None
            self._pending_n = 0
        self.flushes += 1
        try:
            async with self._pool.acquire(timeout=self._acquire_timeout) as conn:
                # ONE transaction over the three durable statements: the
                # stream append/trim, the progress-state upsert, and the
                # stream-counter upsert are one logical record; a
                # cancellation or failure between them would commit a
                # fragment (a stream row the state row never counts, or
                # a state row the counters never count) that the buffer
                # clear makes unrepairable. The transaction rolls the
                # whole group back instead.
                async with conn.transaction():
                    row = await conn.fetchrow(
                        self._wsql.progress_stream_append,
                        self._node_id,
                        self._flow_id,
                        CLASS_USER,
                        KIND_PROGRESS,
                        _jsonb(snap),
                        self._ring_bound,
                    )
                    assert row is not None  # the statement always returns its row
                    seq = int(row["seq"])
                    dropped = int(row["dropped"])
                    await conn.execute(
                        self._wsql.progress_state_upsert,
                        self._node_id,
                        "progress",
                        snap["pct"],
                        snap["message"],
                        _jsonb(snap["data"]) if snap["data"] is not None else None,
                        n,
                        0,
                        seq,
                    )
                    # The stream's own counters row (channel=STREAM_CHANNEL) —
                    # the dropped counter on the record (the honest
                    # emitted-vs-delivered pair, the coalesce fence).
                    await conn.execute(
                        self._wsql.progress_state_upsert,
                        self._node_id,
                        STREAM_CHANNEL,
                        None,
                        None,
                        None,
                        1,
                        dropped,
                        seq,
                    )
                # The emitter's counters move AFTER the durable commit:
                # the persistence is the truth, and a rolled-back group
                # (a cancellation at the boundaries) must not leave the
                # emitter's totals ahead of it.
                self.dropped_total += dropped
                self.appended += 1
                # the knock AFTER the commit, on the write's own
                # connection — the pointer only. Notification loss is a
                # freshness loss; the durable record is already whole.
                await knock_progress(
                    conn,
                    schema=self._wsql.schema,
                    flow_id=self._flow_id,
                    node_id=self._node_id,
                    seq=seq,
                )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            # Never raise flush errors into the node body: count locally,
            # increment the flush-failure counter, warn on the first failure,
            # and log subsequent failures at debug.
            self.write_errors += 1
            record_progress_flush_failure(
                stage="workflow_node",
                error_type=type(exc).__name__,
            )
            if self.write_errors == 1:
                logger.warning(
                    "progress-flush-lost",
                    kind="progress-flush-lost",
                    flow_id=str(self._flow_id),
                    node_id=str(self._node_id),
                    error=str(exc)[:200],
                    note="the emission is best-effort: the node's correctness "
                    "is unaffected; freshness degrades until the next flush",
                )
            else:
                logger.debug(
                    "progress-flush-lost",
                    kind="progress-flush-lost",
                    flow_id=str(self._flow_id),
                    node_id=str(self._node_id),
                    write_errors=self.write_errors,
                )

    async def aclose(self) -> None:
        """The attempt's last flush, best-effort: ordinary flush failures
        are logged and suppressed before finalization. Each wait allows
        1.0s, and the cancellation's completion may add unwind time past
        that bound. The caller's cancellation propagates. The caller
        runs this before the finalize tx1, never inside it.

        ONE close per emitter: every production emitter is closed exactly
        once, by the attempt that owns it. A submission arriving after the
        close started is dropped and counted there and then (see
        :meth:`_submit`), never deferred to a later close, and a second
        ``aclose`` is an idempotent no-op.
        """
        if self._closed:
            return
        self._closed = True
        if self._flush_task is not None and not self._flush_task.done():
            try:
                # No shield: the wait's timeout and the caller's
                # cancellation must reach the emitter's own cadence task
                # (a task awaiting a task delivers the cancellation into
                # the inner task and resumes only after it has finished),
                # so a blocked flush can never outlive this close and
                # write after the attempt's finalization.
                await asyncio.wait_for(self._flush_task, timeout=1.0)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.write_errors += 1
                record_progress_flush_failure(
                    stage="workflow_node",
                    error_type=type(exc).__name__,
                )
                logger.debug(
                    "progress-flush-lost",
                    kind="progress-flush-lost",
                    flow_id=str(self._flow_id),
                    node_id=str(self._node_id),
                    phase="aclose_inflight",
                    write_errors=self.write_errors,
                    error=str(exc)[:200],
                )
        try:
            await asyncio.wait_for(self._flush_once(), timeout=1.0)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.write_errors += 1
            record_progress_flush_failure(
                stage="workflow_node",
                error_type=type(exc).__name__,
            )
            logger.debug(
                "progress-flush-lost",
                kind="progress-flush-lost",
                flow_id=str(self._flow_id),
                node_id=str(self._node_id),
                phase="aclose",
                write_errors=self.write_errors,
                error=str(exc)[:200],
            )


async def project_auto_event(
    pool: asyncpg.Pool,
    wsql: WorkflowSql,
    *,
    flow_id: JobId,
    node_id: JobId,
    kind: str,
    payload: dict[str, Any],
    ring_bound: int = PROGRESS_RING_BOUND,
    acquire_timeout: float | None = None,
) -> int:
    """The engine's node-start/terminal PROJECTION (decision b): the same
    stream, the ``class='auto'`` discriminator, the one seq space. The
    kind is validated against the closed vocabulary (the closed-vocabulary fence — no
    third vocabulary can sprout; the storage CHECK is the backstop).

    Best-effort by the caller's contract (the runner's seams wrap this —
    a failed projection is a logged freshness loss, never a node
    failure). Returns the appended seq. the DROP COUNT IS ON the RECORD
    (the receipt discipline, the fence's own): the append's returned
    drop count lands in
    the node's STREAM-channel counters row in the same transaction
    (the durable pair is atomic: a cancellation rolls both back); the
    knock rides after the commit — an auto-class trim that vanished
    uncounted would be the
    honest-pair's lie (appended == retained + dropped, both classes).

    *acquire_timeout* bounds the pool checkout; ``None`` keeps the pool's own
    bound."""
    if kind not in KIND_VOCABULARY:
        raise ValueError(
            f"kind {kind!r} is outside the closed vocabulary "
            f"({sorted(KIND_VOCABULARY)}) — the stream's vocabulary is "
            "closed by design"
        )
    async with pool.acquire(timeout=acquire_timeout) as conn:
        # ONE transaction over the durable pair: the append and its
        # stream-counter upsert are one record; a cancellation between
        # them would commit a stream row the counters never count. The
        # knock rides after the commit (the pointer, not the record).
        async with conn.transaction():
            row = await conn.fetchrow(
                wsql.progress_stream_append,
                node_id,
                flow_id,
                CLASS_AUTO,
                kind,
                _jsonb(payload),
                ring_bound,
            )
            assert row is not None  # the statement always returns its row
            seq = int(row["seq"])
            dropped = int(row["dropped"])
            # the same STREAM_CHANNEL counters row the user class's flush writes,
            # occurrences 1 per projection. Unconditional — the row is the record.
            await conn.execute(
                wsql.progress_state_upsert,
                node_id,
                STREAM_CHANNEL,
                None,
                None,
                None,
                1,
                dropped,
                seq,
            )
        # the same channel the user flush knocks — the ring's every event class
        # rides one transport.
        await knock_progress(conn, schema=wsql.schema, flow_id=flow_id, node_id=node_id, seq=seq)
    return seq
