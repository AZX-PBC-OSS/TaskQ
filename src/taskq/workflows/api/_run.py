"""the PACKAGED RUN (the consumer report's ergonomic door — the
create-seam fix 4): ``taskq.workflows.run(flow, pool, schema,
input=…, key=…)`` — the one-CALL surface that packages
:meth:`FlowRunner.create_flow` + :meth:`FlowRunner.drive` (+ the decoded
result read). The docs' pre-fix text taught
``workflows.run(flow, input, key=…)`` — AN API THAT DID not EXIST (the
doc lie). This is the REAL surface the docs now teach, and the pin runs
it end to end.

The returned :class:`WorkflowRunResult`
carries the typed :class:`~taskq.workflows.ledger.RunClaim` — ``created``
/ ``existing-running`` / ``existing-terminal`` — so a caller (the demo's
trigger, a cron fire) states the 202-vs-409 distinction from the CLAIM,
never from a second query. An existing-terminal replay is the
REFUSED-TO-REUSE verdict stated loudly: the run's result is returned as
the record's answer, the claim says ``existing-terminal``, and the
caller's re-run is the documented choice of a NEW key.

S-SIZED BY LAW: create + drive + read — nothing else. A fleet worker
replaces the drive loop (:meth:`FlowRunner.tick` / the worker-hosted
execution seam); this surface is the dev loop's and the tools' door.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Literal, cast

import asyncpg
from opentelemetry import trace
from opentelemetry.trace import SpanKind

from taskq.backend._protocol import JobId, JobStatus
from taskq.exceptions import SchemaNotMigratedError
from taskq.obs import safe_start_span
from taskq.workflows._admission import DEFAULT_MAX_ACTIVE_RUNS_LOCK_TIMEOUT_MS
from taskq.workflows._obs import (
    record_run_started,
    record_run_terminal,
    run_span_attributes,
    run_span_name,
)
from taskq.workflows._unique_for import DEFAULT_UNIQUE_FOR_LOCK_TIMEOUT_MS
from taskq.workflows.api._app import CompiledWorkflow, WorkflowSymbol
from taskq.workflows.api._ctx_cancel import CancelCarrier
from taskq.workflows.api._runner import FlowRunner, WorkflowRunError
from taskq.workflows.ledger import RunClaim

__all__ = ["WorkflowRunResult", "run"]


@dataclass(frozen=True, slots=True)
class WorkflowRunResult:
    """The packaged run's outcome: the typed claim (the honest verdict),
    the drive's label, and — when the run reached a terminal verdict —
    the DECODED result (``None`` before it; ``held`` returns what the
    terminal node has, likely ``None``)."""

    claim: RunClaim
    outcome: Literal["terminal", "held", "max_ticks"]
    result: object | None

    @property
    def flow_id(self) -> JobId:
        """The run's id (the claim's own — the one-name law)."""
        return self.claim.flow_id

    @property
    def status(self) -> str:
        """The run's status AT CLAIM TIME (the row is the truth — a live
        run's status moves; the admin page and the ledger own it)."""
        return self.claim.status


async def run(
    flow: CompiledWorkflow | WorkflowSymbol[Any],
    pool: asyncpg.Pool,
    schema: str,
    *,
    input: object = None,
    key: str | None = None,
    run_key: str | None = None,
    until: Literal["terminal", "held"] = "terminal",
    max_ticks: int = 5000,
    execute: bool = True,
    deps: object | None = None,
    deps_factory: Callable[..., object] | None = None,
    deps_teardown: Callable[[object], object] | None = None,
    priority: int | None = None,
    max_active_runs: int | None = None,
    max_active_runs_lock_timeout_ms: float = DEFAULT_MAX_ACTIVE_RUNS_LOCK_TIMEOUT_MS,
    identity_key: str | None = None,
    unique_for: timedelta | None = None,
    unique_states: tuple[JobStatus, ...] | None = None,
    unique_for_lock_timeout_ms: float = DEFAULT_UNIQUE_FOR_LOCK_TIMEOUT_MS,
    cancel_state: CancelCarrier | None = None,
    prefer_sql: bool | None = None,
) -> WorkflowRunResult:
    """Create the run (the typed claim — *key* is the
    run key, the G2 arbiter's rememberer), drive it to ``until``
    (``"terminal"`` by default; ``"held"`` stops at the human gate), and
    return the claim + the drive's outcome + the decoded result.

    *flow* is the COMPILED workflow (``app.get(name)`` — the compile is
    deterministic and registers the bodies it carries) OR the builder
    ``@app.workflow`` decorated, which compiles through the app that declared
    it (the same registration door). ``execute=True``
    (the default) runs the bodies in THIS process (the dev loop's
    driver); ``execute=False`` is the orchestration-only pass — the
    fleet's workers execute the rows through the queue.

    *deps* is the DEPS SEAM'S binding (the DI capability): ``None`` (the
    default) rides the compiled's own binding — the app's one instance,
    bound at ``WorkflowApp(deps=…)``; an explicit *deps* is the direct
    door's override (the runner-side binding upgrades the validation's
    view — the E12 contract reads the effective binding). *deps_factory*
    (with its optional *deps_teardown*) is the same door's LAZY arm: the
    factory runs on this call's event loop at the first body execution and
    is torn down when this call returns — on the success and the failure
    path alike (the runner is an async context manager for exactly this).
    *deps* and *deps_factory* together are refused.

    This door is the RUN span's owner (``run {workflow}``
    — a root linked to the ambient trace, ended at the drive's stop;
    the contract and the attribute set in ``workflows/_obs.py``). The
    in-process drive's step executions are the span's children; a
    fleet-driven run's steps are the workers' own per-process roots,
    correlated by the ``taskq.flow_id`` attribute. Telemetry off → no
    spans, the run unchanged.

    *priority* is the PER-CALL OVERRIDE (the priority surface — the
    enqueue-time face the vanilla ``enqueue(priority=…)`` always had):
    the run's rows land at the value in the ``jobs.priority`` column —
    the dispatch claim's ``priority DESC`` (the same ORDER BY the
    vanilla rows obey) then serves an interactive run ahead of a deep
    default-0 backlog. The law's precedence: this override > the step's
    declaration > the actor handle's > the column default. ``None``
    (the default) = no override — the pre-fix byte-identical shape.
    The domain is the smallint column's (``check_priority_domain`` — the
    same refusal at every layer that accepts a priority).

    *cancel_state* is the DIRECT DOOR's live cancel carrier (see
    :mod:`taskq.workflows.api._ctx_cancel`): pass a ``CancelState`` to
    signal the bodies this call drives, or leave it ``None`` and every
    context carries a fresh unset event at ``CancelOrigin.NONE``.

    *max_active_runs* tightens the workflow's declared run cap for this
    one run (it can never raise it — that is a ``ValueError``), and
    *max_active_runs_lock_timeout_ms* bounds the wait for the workflow's
    admission lock. A fresh run refused at the cap raises
    :class:`~taskq.exceptions.MaxActiveRunsExceededError` before any body
    executes; see :meth:`FlowRunner.create_flow`.

    *identity_key*, *unique_for*, *unique_states* and
    *unique_for_lock_timeout_ms* are the windowed-dedupe terms, forwarded
    to :meth:`FlowRunner.create_flow` unchanged: a run of the same
    identity created inside the window is returned instead of being
    created twice, and ``claim.dedup_reason`` says which rule answered
    (``"run_key"`` outranks ``"unique_for"``). A committed ``pending``
    workflow root is never the window's answer: it is the interrupted-create
    signature (its node pass never committed), so the window skips it and the
    create proceeds.

    *prefer_sql* declares whether *pool* reaches a transaction-mode pooler.
    ``None`` (default) keeps the PG 18 floor render safe behind a pooler;
    pass ``prefer_sql=False`` on a known direct PG 19 pool to use
    ``ON CONFLICT DO SELECT``. See :class:`taskq.workflows._sql.WorkflowSql`.

    This door builds no claim lease, so it is a dev/in-process driver: a body
    that emits with ``conn=`` (``ctx.emit_batch(conn=...)``) is refused here,
    because the caller-owned cursor checkpoint re-stamps that lease. A
    ``ctx.cursor(conn=...)`` read writes nothing and remains available. Run an
    emitting workflow under a fleet worker, or drive it with an explicit
    ``FlowRunner(..., lock_lease=...)``.
    """
    from taskq.constants import check_priority_domain

    if priority is not None:
        check_priority_domain(priority, what="the run's priority override")
        # ``key=``; ``run_key=`` rides as the alias.
    if key is None:
        key = run_key
    elif run_key is not None and run_key != key:
        raise ValueError("run(): key= and run_key= are both given and disagree — pass key= only")
    runner = FlowRunner(
        flow,
        pool,
        schema,
        deps=deps,
        deps_factory=deps_factory,
        deps_teardown=deps_teardown,
        cancel_state=cancel_state,
        prefer_sql=True if prefer_sql is None else prefer_sql,
    )
    # The runner owns the resolved graph: a decorated symbol compiles through
    # the app that declared it at its door, so the span, the create and the
    # result read below all name the one compile this call drives.
    compiled = runner.compiled
    # a root (``new_root=True``, the producer-link pattern — linked, never
    # parented, to the ambient trace), created at the flow's first claim — the
    # run-key claim below rides the span — and ended at the run's terminal (the
    # drive's stop). Telemetry off → the attributes' only reader is the span,
    # so nothing is built (the vanilla's gated-allocation law) and the span is
    # the non-recording no-op.
    current_span = trace.get_current_span()
    current_ctx = current_span.get_span_context()
    links = [trace.Link(current_ctx)] if current_ctx.is_valid else None
    # the runner's scope IS the call's: a factory-created deps instance is
    # torn down when this door returns — the success path and every failure
    # path alike.
    async with runner:
        with safe_start_span(
            run_span_name(compiled.name),
            kind=SpanKind.INTERNAL,
            attributes=run_span_attributes(workflow=compiled.name, run_key=key, priority=priority),
            links=links,
            new_root=True,
        ) as run_span:
            try:
                claim = await runner.create_flow(
                    input=input,
                    run_key=key,
                    priority=priority,
                    max_active_runs=max_active_runs,
                    max_active_runs_lock_timeout_ms=max_active_runs_lock_timeout_ms,
                    identity_key=identity_key,
                    unique_for=unique_for,
                    unique_states=unique_states,
                    unique_for_lock_timeout_ms=unique_for_lock_timeout_ms,
                )
            except asyncpg.exceptions.UndefinedTableError as exc:
                # The first contact's translation: an unmigrated schema
                # raises the client arm's typed SchemaNotMigratedError, which
                # names
                # the remedy (the setup defect is actionable, not a raw
                # asyncpg face) — the original chained via __cause__.
                raise SchemaNotMigratedError(schema) from exc
            record_run_started(run_span, str(claim.flow_id))
            try:
                outcome_raw = await runner.drive(
                    claim.flow_id, until=until, max_ticks=max_ticks, execute=execute
                )
            except WorkflowRunError as exc:
                # the replay's verdict rides the error — the replay face only: a
                # terminal run's key replay re-raises the prior run's error at the
                # read face, and the claim verdict attached tells the caller this
                # raise is the refused-to-reuse face (existing-terminal), not a
                # fresh failure. A first run's failure carries no verdict (the
                # class contract: None on every raise that is not the replay face).
                if claim.kind == "existing-terminal":
                    exc.claim_verdict = claim.kind
                raise
            # The drive's label vocabulary is the Literal (terminal/held/max_ticks —
            # drive's own docstring); the cast names the boundary, never a lie.
            outcome = cast("Literal['terminal', 'held', 'max_ticks']", outcome_raw)
            # gated — its only reader is the span. the drive's label says the run
            # terminalized, not which verdict the root row carries; one bounded
            # primary-key read (the same read the drive's own loop polled every
            # tick) names it. A held or max_ticks stop is not a terminal — nothing
            # is read, the outcome attribute below is the drive's own label.
            if outcome == "terminal" and run_span.is_recording():
                terminal_state = await runner._flow_status(claim.flow_id)  # pyright: ignore[reportPrivateUsage]  # Why: the runner's own status read — the private seam is this package's, and the span's terminal verdict is the read's only consumer (the gated-allocation law).
                record_run_terminal(run_span, terminal_state)
            run_span.set_attribute("taskq.outcome", outcome)
            result: object | None = None
            if outcome == "terminal" and compiled.terminal is not None:
                try:
                    result = await runner.result(claim.flow_id)
                except WorkflowRunError as exc:
                    if claim.kind == "existing-terminal":
                        exc.claim_verdict = claim.kind
                    raise
            return WorkflowRunResult(claim=claim, outcome=outcome, result=result)
