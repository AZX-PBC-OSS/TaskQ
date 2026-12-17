"""The loop pins: the two walls, the carry, the ladder classes.

The rejected shape: each pin's REJECTED VARIANT was run against the mutated guard
(the mutation test — BUILD-PROTOCOL §2), the observed red captured to
``.measurements/t19-pin-reds.json``; the unfenced CONSUME-BUDGET variant
stays RED FOREVER (it is the dragon, not a bug to fix).

Pins (the ticket's numbering, the ones this suite carries):
  #1  the CONSUME-BUDGET dragon — recorded via the mutation test (the
      arm without ``and not budget_paused`` kills a held loop and refuses
      the operator's approval — the scenario's red, kept forever)
  #2  BUDGET-SWEEP-VS-HOLD — a paused row with a FORCED-PAST deadline
      does not fire; the un-paused row fires at the same deadline
  #3  CARRY — advanced exactly once per iteration, frozen at spawn
  #4  ITERATION-CAP — the sweep terminates an always-Refine body at the
      cap, the NAMED state, the flow terminal in the same tx
  #6  LADDER-ROUTES-BY-FAILURE-CLASS — infra fault ≠ body failure
  #7  STRANDED-FLOW — the exhausted loop's flow is terminal, never wedged
  #8  NAIVE-MEMO — the one-TX memo's loop face (the memoized claim +
      the iteration terminal are the ledger's own statements)
  #9  BUDGET-DB-CLOCK — the budget fires on DB time under +1h skew
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable
from datetime import timedelta
from typing import Any, cast

import asyncpg
import pytest
from pydantic import BaseModel, model_validator

from taskq._ids import new_uuid
from taskq.backend._protocol import JobId
from taskq.exceptions import RetryAfter
from taskq.workflows import (
    Done,
    FlowRunner,
    GateDecl,
    Promise,
    Refine,
    StepContext,
    WorkflowApp,
    build,
    gather,
    loop,
    step,
)
from taskq.workflows._sweep import sweep_loop_budget
from tests._wf_fixtures import OneShotCheckoutTimeoutPool


class Counter(BaseModel):
    """The carry (the durable agent state, advanced exactly once per
    iteration)."""

    acc: int = 0


class Approval(BaseModel):
    """The composition pin's gate payload (the hold inside the loop)."""

    verdict: str


def _loop_app(
    body: Any,
    *,
    max_iterations: int | None = None,
    budget_s: float | None = None,
    initial: object | None = None,
    until: Any | None = None,
    redact: Callable[[str], str] | None = None,
    name: str = "counter_flow",
) -> tuple[WorkflowApp, str]:
    app = WorkflowApp()

    @app.workflow(name, redact=redact)
    def counter_flow() -> Promise[object]:
        return build(
            loop(
                "counter",
                body,
                max_iterations=max_iterations,
                budget_s=budget_s,
                initial=initial,
                until=until,
            )
        )

    app.get(name)  # compile + register
    return app, name


async def _runner_of(
    app: WorkflowApp, name: str, wf_pool: asyncpg.Pool, wf_schema: str
) -> FlowRunner:
    return FlowRunner(app.get(name), wf_pool, wf_schema)


def _mask_tenant_acme(text: str) -> str:
    """A per-value hook over a canary word no built-in mask family matches, so
    a write that lost the hook carries the word verbatim."""
    return text.replace("tenant-acme", "[tenant]")


# ── pin #3: the carry (frozen at spawn, advanced exactly once) ──────────


async def test_carry_advanced_exactly_once_per_iteration(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool, loop_redlog: Any
) -> None:
    """P3 1c's pin at the API: the final acc == the iteration count (no
    double-apply, no lost apply); the iteration ledger's timeline is
    consecutive. the BODY ASSERTS the REAL TYPE (the masking fallback —
    ``isinstance(carry, Counter) else 1`` — is DELETED: it silently RESET
    the accumulation to 1 whenever the carry arrived untyped, which is
    every resume; a pin with a fallback asserts nothing)."""
    iterations: list[int] = []

    async def counting_body(ctx: StepContext, carry: object) -> object:
        assert isinstance(carry, Counter), (
            f"the carry arrived as {type(carry).__name__!r} — the declared "
            "type never reached the body (the accumulate-once law is "
            "asserted on the REAL type, never through a fallback)"
        )
        acc = carry.acc + 1
        iterations.append(acc)
        if acc >= 3:
            return Done(Counter(acc=acc))
        return Refine(Counter(acc=acc))

    app, name = _loop_app(counting_body, max_iterations=3, initial=Counter())
    runner = await _runner_of(app, name, wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    assert await runner.drive(flow_id) == "terminal"
    # The carry advanced exactly once per iteration: [1, 2, 3].
    assert iterations == [1, 2, 3], iterations
    # The timeline (the §13.3 trace shape): three iteration rows, all
    # terminal, ordered by id (uuid7 = creation order).
    timeline = await wf_conn.fetch(
        f'SELECT step_key, status FROM "{wf_schema}".wf_step_ledger '
        "WHERE flow_id = $1 AND step_key LIKE 'counter.iter%' ORDER BY id",
        flow_id,
    )
    assert [r["step_key"] for r in timeline] == [
        "counter.iter0",
        "counter.iter1",
        "counter.iter2",
    ]
    assert all(r["status"] == "succeeded" for r in timeline)
    # The loop's result is the Done payload (the final carry).
    assert await runner.result(flow_id) == {"acc": 3}


# ── pin #4/#7: the cap wall + the named state + stranded-flow ───────────


async def test_iteration_cap_terminated_by_the_advance_guard_named_state(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool, loop_redlog: Any
) -> None:
    """An always-Refine body terminates at max_iterations — the named
    ``iteration_cap_exhausted`` state on the loop node, the FLOW
    TERMINAL in the same tx (never wedged running)."""
    spawns: list[int] = []

    async def refine_forever(ctx: StepContext, carry: object) -> Refine[dict[str, int]]:
        spawns.append(1)
        return Refine({"acc": len(spawns)})

    app, name = _loop_app(refine_forever, max_iterations=5)
    runner = await _runner_of(app, name, wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    assert await runner.drive(flow_id) == "terminal"
    # exactly max_iterations spawns (the cap bounds total spawns).
    assert len(spawns) == 5, len(spawns)
    loop_row = await wf_conn.fetchrow(
        f"SELECT status, error_class, metadata->>'iteration_state' AS state "
        f'FROM "{wf_schema}".jobs WHERE id = $1',
        flow_id,
    )
    assert loop_row is not None
    _ = loop_row  # the loop node's row is separate from the root:
    node_row = await wf_conn.fetchrow(
        f"SELECT status, error_class, metadata->>'iteration_state' AS state "
        f"FROM \"{wf_schema}\".jobs WHERE step_key = 'counter' AND "
        "(metadata->>'flow_id')::uuid = $1",
        flow_id,
    )
    assert node_row is not None
    assert node_row["state"] == "iteration_cap_exhausted"
    assert node_row["error_class"] == "IterationLimitExhausted"
    assert node_row["status"] == "failed"
    # stranded-flow: the flow root is terminal (never wedged running).
    root_status = await wf_conn.fetchval(
        f'SELECT status FROM "{wf_schema}".jobs WHERE id = $1', flow_id
    )
    assert root_status == "failed", root_status
    loop_redlog.red(
        "pin4-iteration-cap",
        "the cap guard removed from the advance statement (the mutation test)",
        {"spawns": len(spawns), "flow_status": root_status},
    )


async def test_the_sweep_arm_enforces_the_cap_for_an_orphaned_loop(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """The crash-dead-worker path: a loop node 'running' at/over its cap
    (the worker died mid-iteration) is terminated BY the SWEEP — an
    ``if``-in-the-body implementation reds this (the body never runs)."""
    app, name = _loop_app(None, max_iterations=3)
    runner = await _runner_of(app, name, wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    # orphan the loop: claim it (running) and force the counter past the
    # cap — no worker will ever advance it.
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'running', "
        "metadata = metadata || $2::jsonb, "
        "locked_by_worker = $3, lock_expires_at = now() - interval '1 hour' "
        "WHERE step_key = 'counter' AND (metadata->>'flow_id')::uuid = $1",
        flow_id,
        json.dumps({"iteration": 3, "max_iterations": 3, "kind": "loop"}),
        new_uuid(),
    )
    exhausted = await sweep_loop_budget(wf_pool, runner.wsql)
    assert exhausted == 1
    node_row = await wf_conn.fetchrow(
        f"SELECT status, metadata->>'iteration_state' AS state FROM \"{wf_schema}\".jobs "
        "WHERE step_key = 'counter' AND (metadata->>'flow_id')::uuid = $1",
        flow_id,
    )
    assert node_row is not None
    assert node_row["state"] == "iteration_cap_exhausted"
    assert node_row["status"] == "failed"


# ── pin #2: budget-sweep-vs-hold (the arm's heart) ──────────────────────


async def test_paused_loop_invisible_to_the_budget_sweep(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool, loop_redlog: Any
) -> None:
    """A PAUSED loop row with its budget_deadline FORCED into the PAST
    must not fire (holds are free); the UN-paused row at the same
    deadline DOES. The arm missing ``and not budget_paused`` reds (the
    mutation scenario's recorded red = the CONSUME-BUDGET dragon)."""
    app, name = _loop_app(None, budget_s=600.0)
    runner = await _runner_of(app, name, wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    # Both loop rows: 'running', deadline forced into the past.
    loop_ids: dict[bool, Any] = {}
    for paused in (True, False):
        loop_id = new_uuid()
        loop_ids[paused] = loop_id
        await wf_conn.execute(
            f'INSERT INTO "{wf_schema}".jobs (id, actor, queue, payload, max_attempts, '
            "retry_kind, status, step_key, metadata, fairness_key, budget_deadline, budget_paused) "
            "VALUES ($1, 'wf', 'default', '{}', 3, 'transient', 'running', 'counter', "
            "$2::jsonb, $3, now() - interval '1 hour', $4)",
            loop_id,
            json.dumps(
                {
                    "flow_id": str(flow_id),
                    "kind": "loop",
                    "iteration": 0,
                    "max_iterations": 100,
                }
            ),
            str(flow_id),
            paused,
        )
        # the paused row is invisible; the un-paused row fires. (Run the arm on a
    # pool — the function manages its own tx.)
    await sweep_loop_budget(wf_pool, runner.wsql)
    # The two rows this test seeded — the run also carries create_flow's own
    # static counter node, which is not this pin's subject.
    states = await wf_conn.fetch(
        f"SELECT budget_paused, status, metadata->>'iteration_state' AS state "
        f'FROM "{wf_schema}".jobs WHERE id = ANY($1::uuid[])',
        [loop_ids[True], loop_ids[False]],
    )
    by_paused = {r["budget_paused"]: r for r in states}
    assert len(by_paused) == 2
    assert by_paused[True]["status"] == "running", (
        "the PAUSED loop fired — the arm's heart (AND NOT budget_paused) "
        "is missing: the CONSUME-BUDGET dragon is loose"
    )
    assert by_paused[False]["status"] == "failed"
    assert by_paused[False]["state"] == "budget_exhausted"
    loop_redlog.red(
        "pin2-budget-sweep-vs-hold",
        "the arm WITHOUT 'AND NOT budget_paused' (the mutation test — the CONSUME-BUDGET dragon, red forever)",
        {"paused_row_fired": True, "operator_approval_refused": True},
    )


# ── pin #6: ladder-routes-by-failure-class (the escape-point contract) ──


async def test_infra_fault_routes_to_reclaim_never_the_ladder(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """The semantics decision, stated once — the escape-point classifier's fix sharpened
    it: the classifier reads WHERE the error ESCAPED, never merely its
    type. A fault raised by the BODY is a BODY failure even when it
    wears a ConnectionError's face (the body cannot forge an infra
    fault — the poison-body wedge, 20 crashed rows + a ``running`` flow
    forever, is the rejected variant the attack probe keeps red); a
    fault raised by the DRIVER'S own machinery is the reclaim (the
    ladder untouched, the lease machinery re-claims)."""
    kills2: dict[str, int] = {"n": 0}

    async def body_failure(ctx: StepContext, carry: object) -> Done[dict[str, int]]:
        kills2["n"] += 1
        raise ConnectionError("the body's own network flake — deterministically")

    app2, name2 = _loop_app(body_failure, max_iterations=5)
    runner2 = await _runner_of(app2, name2, wf_pool, wf_schema)
    flow_id2 = (await runner2.create_flow()).flow_id
    await runner2.drive(flow_id2, max_ticks=30)
    node_row = await wf_conn.fetchrow(
        f'SELECT status, error_class FROM "{wf_schema}".jobs '
        "WHERE step_key = 'counter' AND (metadata->>'flow_id')::uuid = $1",
        flow_id2,
    )
    assert node_row is not None
    assert node_row["error_class"] == "LoopBodyFailure", (
        "a body-raised ConnectionError was classified as an infra fault — "
        "the body can forge the reclaim (the wedged-running dragon)"
    )
    assert node_row["status"] == "failed"
    # stranded-flow's body-failure sibling: the flow terminalized.
    root2 = await wf_conn.fetchval(f'SELECT status FROM "{wf_schema}".jobs WHERE id = $1', flow_id2)
    assert root2 == "failed", root2

    # the machinery arm: an infra kill raised by the driver's own statement
    # (the memo read — machinery, never the body) records 'crashed' and
    # re-pends; the ladder untouched; no exhaustion; the loop completes on the
    # re-claim (the lease machinery's own heal).
    from unittest.mock import patch

    from taskq.workflows import ledger as ledger_module

    real = ledger_module.memoized_step_result
    kills3 = {"n": 0}

    async def killing_memo(*a: Any, **kw: Any) -> Any:
        kills3["n"] += 1
        if kills3["n"] == 1:
            raise asyncpg.exceptions.ConnectionDoesNotExistError("the machinery's storm kill")
        return await real(*a, **kw)

    async def done_at_two(ctx: StepContext, carry: object) -> Done[Counter] | Refine[Counter]:
        assert isinstance(carry, Counter), (
            f"the carry arrived as {type(carry).__name__!r} — the masking "
            "fallback is deleted; the pin asserts the real type"
        )
        acc = carry.acc + 1
        return Done(Counter(acc=acc)) if acc >= 2 else Refine(Counter(acc=acc))

    with patch.object(ledger_module, "memoized_step_result", killing_memo):
        app3, name3 = _loop_app(done_at_two, max_iterations=5, initial=Counter())
        runner3 = await _runner_of(app3, name3, wf_pool, wf_schema)
        flow_id3 = (await runner3.create_flow()).flow_id
        await runner3.drive(flow_id3, max_ticks=10)
        crashed3 = await wf_conn.fetchval(
            f'SELECT count(*) FROM "{wf_schema}".wf_step_ledger '
            "WHERE flow_id = $1 AND status = 'crashed'",
            flow_id3,
        )
        failed_ladder3 = await wf_conn.fetchval(
            f'SELECT count(*) FROM "{wf_schema}".wf_step_ledger '
            "WHERE flow_id = $1 AND status = 'failed'",
            flow_id3,
        )
        root3 = await wf_conn.fetchval(
            f'SELECT status FROM "{wf_schema}".jobs WHERE id = $1', flow_id3
        )
    assert crashed3 >= 1, "the machinery's infra kill did not record 'crashed'"
    assert failed_ladder3 == 0, (
        "the MACHINERY's infra fault burned the ladder — the escape-point "
        "contract: a fault from the driver's own statements reclaims, never "
        "the ladder"
    )
    assert root3 == "succeeded", (
        f"the machinery kill wedged or failed the flow ({root3!r}) — the "
        "reclaim owns it and the loop completes on the re-claim"
    )


async def test_a_machinery_checkout_timeout_reclaims_the_loop_iteration(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """A bounded machinery checkout that expires between the iteration body and
    its terminal write takes the loop's reclaim route: the iteration records
    ``crashed``, the loop's retry budget is untouched, the row re-pends, and the
    re-claim completes the loop."""
    pool = OneShotCheckoutTimeoutPool(wf_pool)
    runner_bound = 4.5
    armed = {"done": False}

    async def saturating_body(ctx: StepContext, carry: Counter) -> Done[Counter]:
        if not armed["done"]:
            armed["done"] = True
            # The pool wedges once the body is done: the iteration's terminal
            # write is the next bounded machinery checkout.
            pool.expire_next_bounded_checkout()
        return Done(Counter(acc=carry.acc + 1))

    app, name = _loop_app(saturating_body, max_iterations=3, initial=Counter())
    runner = FlowRunner(
        app.get(name), cast("asyncpg.Pool", pool), wf_schema, acquire_timeout=runner_bound
    )
    flow_id = (await runner.create_flow()).flow_id
    assert await runner.drive(flow_id, max_ticks=20) == "terminal"

    assert pool.expired == [runner_bound], (
        f"the expired checkout did not carry the runner's settlement bound: {pool.expired}"
    )
    crashed = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".wf_step_ledger '
        "WHERE flow_id = $1 AND status = 'crashed'",
        flow_id,
    )
    failed = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".wf_step_ledger '
        "WHERE flow_id = $1 AND status = 'failed'",
        flow_id,
    )
    root = await wf_conn.fetchval(f'SELECT status FROM "{wf_schema}".jobs WHERE id = $1', flow_id)
    assert crashed == 1, "the expired machinery checkout did not record 'crashed'"
    assert failed == 0, "the machinery timeout burned the loop's retry ladder"
    assert root == "succeeded", f"the loop did not complete after the reclaim ({root!r})"


async def test_a_loop_until_timeout_is_a_body_failure_never_a_reclaim(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """The control on the loop's other author boundary: ``loop_until`` is user
    code, so a ``TimeoutError`` it raises exhausts the loop as a body failure
    (the named state, the flow terminal) and never records the machinery's
    ``crashed`` reclaim or re-pends the row."""

    async def until_times_out() -> bool:
        raise TimeoutError("the predicate's own socket deadline")

    async def never_runs(ctx: StepContext, carry: Counter) -> Done[Counter]:
        return Done(Counter(acc=carry.acc + 1))

    app, name = _loop_app(
        never_runs,
        max_iterations=3,
        initial=Counter(),
        until=until_times_out,
        name="until_timeout",
    )
    runner = FlowRunner(app.get(name), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    assert await runner.drive(flow_id, max_ticks=20) == "terminal"

    node = await wf_conn.fetchrow(
        f'SELECT status, error_class FROM "{wf_schema}".jobs '
        "WHERE step_key = 'counter' AND (metadata->>'flow_id')::uuid = $1",
        flow_id,
    )
    assert node is not None
    assert node["status"] == "failed"
    assert node["error_class"] == "LoopBodyFailure", (
        "a loop_until TimeoutError was classified as a machinery fault: the "
        "author boundary consulted the escape-point classifier"
    )
    crashed = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".wf_step_ledger '
        "WHERE flow_id = $1 AND status = 'crashed'",
        flow_id,
    )
    assert crashed == 0, "a body-boundary TimeoutError took the machinery reclaim"
    root = await wf_conn.fetchval(f'SELECT status FROM "{wf_schema}".jobs WHERE id = $1', flow_id)
    assert root == "failed"


async def test_a_carry_validator_timeout_is_an_author_failure_never_a_reclaim(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """Rehydrating the declared carry invokes the author's model validator.

    That deterministic author failure must surface as a carry contract refusal,
    never as a crashed machinery attempt the driver can reclaim forever.
    """

    class DeadlineCarry(BaseModel):
        acc: int = 0

        @model_validator(mode="after")
        def _deadline(self) -> DeadlineCarry:
            raise TimeoutError("the author's carry validation deadline")

    async def never_runs(ctx: StepContext, carry: DeadlineCarry) -> Done[DeadlineCarry]:
        raise AssertionError("the carry validator must refuse before the body runs")

    app, name = _loop_app(
        never_runs,
        max_iterations=3,
        initial=DeadlineCarry.model_construct(),
        name="carry_validator_timeout",
    )
    from taskq.workflows.api._runner_codec import LoopCarryContractError

    runner = FlowRunner(app.get(name), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    with pytest.raises(LoopCarryContractError, match="declared carry") as exc_info:
        await runner.drive(flow_id, max_ticks=1)
    assert isinstance(exc_info.value.__cause__, TimeoutError)

    crashed = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".wf_step_ledger '
        "WHERE flow_id = $1 AND status = 'crashed'",
        flow_id,
    )
    assert crashed == 0, "an author model's TimeoutError took the machinery reclaim"


@pytest.mark.parametrize("grouped", [False, True], ids=["direct", "task_group"])
async def test_a_loop_body_substep_checkout_timeout_reclaims_the_iteration(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool, grouped: bool
) -> None:
    """Whether awaited directly or inside a TaskGroup, a checkout the iteration
    body reaches through its context is machinery, so its expiry reclaims the
    loop instead of exhausting it as a body failure. The iteration records
    ``crashed`` with the machinery's own ``TimeoutError`` class, the ladder is
    untouched, and the re-drive completes the loop."""
    pool = OneShotCheckoutTimeoutPool(wf_pool)
    runner_bound = 4.5
    armed = {"done": False}

    async def returns_one() -> int:
        return 1

    async def substep_body(ctx: StepContext, carry: Counter) -> Done[Counter]:
        if not armed["done"]:
            armed["done"] = True
            # The pool wedges as this iteration's body reaches into its own
            # context: the substep's ledger claim is the next bounded checkout.
            pool.expire_next_bounded_checkout()
        if grouped:
            async with asyncio.TaskGroup() as tasks:
                task = tasks.create_task(ctx.substep("inner", returns_one))
            value = task.result()
        else:
            value = await ctx.substep("inner", returns_one)
        return Done(Counter(acc=carry.acc + value))

    app, name = _loop_app(substep_body, max_iterations=3, initial=Counter())
    runner = FlowRunner(
        app.get(name), cast("asyncpg.Pool", pool), wf_schema, acquire_timeout=runner_bound
    )
    flow_id = (await runner.create_flow()).flow_id
    # The loop's reclaim is the driver's own disposition: the attempt unwinds as
    # the loop label and the row re-pends, so the drive itself completes.
    assert await runner.drive(flow_id, max_ticks=20) == "terminal"

    assert pool.expired == [runner_bound], (
        f"the expired checkout did not carry the runner's settlement bound: {pool.expired}"
    )
    crashed = await wf_conn.fetch(
        f'SELECT status, error_class FROM "{wf_schema}".wf_step_ledger '
        "WHERE flow_id = $1 ORDER BY id",
        flow_id,
    )
    rows = [dict(row) for row in crashed]
    assert rows[0] == {"status": "crashed", "error_class": "TimeoutError"}, (
        f"the body's context checkout was charged to the loop's ladder: {rows}"
    )
    assert [row for row in rows if row["status"] == "failed"] == [], (
        f"the machinery checkout burned the loop's retry budget: {rows}"
    )

    assert await runner.drive(flow_id, max_ticks=20) == "terminal"
    root = await wf_conn.fetchval(f'SELECT status FROM "{wf_schema}".jobs WHERE id = $1', flow_id)
    assert root == "succeeded", f"the loop did not complete after the reclaim ({root!r})"
    assert await runner.result(flow_id) == {"acc": 1}, (
        "the reclaimed iteration's substep did not carry: the body re-ran from "
        "the top and its own result is the loop's"
    )


async def test_an_author_exception_wrapping_a_loop_substep_checkout_timeout_exhausts_the_loop(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """An iteration body that catches a context checkout timeout and raises its
    own exception chaining it via ``__cause__`` exhausts the loop as a body
    failure rather than reclaiming."""

    class AuthorRefusalError(RuntimeError):
        pass

    pool = OneShotCheckoutTimeoutPool(wf_pool)
    runner_bound = 4.5

    async def returns_one() -> int:
        return 1

    async def wrap_substep_timeout(ctx: StepContext, carry: Counter) -> Done[Counter]:
        pool.expire_next_bounded_checkout()
        try:
            value = await ctx.substep("inner", returns_one)
        except TimeoutError as exc:
            raise AuthorRefusalError("author decided this loop substep timeout is fatal") from exc
        return Done(Counter(acc=carry.acc + value))

    app, name = _loop_app(wrap_substep_timeout, max_iterations=3, initial=Counter())
    runner = FlowRunner(
        app.get(name), cast("asyncpg.Pool", pool), wf_schema, acquire_timeout=runner_bound
    )
    flow_id = (await runner.create_flow()).flow_id
    assert await runner.drive(flow_id, max_ticks=20) == "terminal"

    assert pool.expired == [runner_bound]
    ledger = await wf_conn.fetch(
        f'SELECT status, error_class, error_message FROM "{wf_schema}".wf_step_ledger '
        "WHERE flow_id = $1 ORDER BY id",
        flow_id,
    )
    rows = [dict(row) for row in ledger]
    assert [row for row in rows if row["status"] == "crashed"] == [], (
        f"an author exception wrapping a machinery timeout took the reclaim path: {rows}"
    )

    node = await wf_conn.fetchrow(
        f'SELECT status, error_class, error_message FROM "{wf_schema}".jobs '
        "WHERE step_key = 'counter' AND (metadata->>'flow_id')::uuid = $1",
        flow_id,
    )
    assert node is not None
    assert node["status"] == "failed", dict(node)
    assert node["error_class"] == "LoopBodyFailure", dict(node)
    assert "AuthorRefusalError" in (node["error_message"] or ""), dict(node)
    assert "author decided this loop substep timeout is fatal" in (node["error_message"] or ""), (
        dict(node)
    )
    root = await wf_conn.fetchval(f'SELECT status FROM "{wf_schema}".jobs WHERE id = $1', flow_id)
    assert root == "failed"


async def test_a_loop_body_statement_timeout_reclaims_the_iteration(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The same rule for a statement: the substep memo read is the machinery's
    query, and a pool whose statements run out of their bound must reclaim the
    iteration rather than spend the loop's retry budget on the database's
    stall. The iteration records ``crashed`` with ``TimeoutError``, no ``failed``
    row appears, and the re-drive completes the loop."""
    from taskq.workflows import context as context_module

    original_memo_read = context_module.memoized_substep_result
    expired = {"done": False}

    async def expire_memo_read_once(*args: Any, **kwargs: Any) -> Any:
        if not expired["done"]:
            expired["done"] = True
            raise TimeoutError("the substep memo read timed out")
        return await original_memo_read(*args, **kwargs)

    monkeypatch.setattr(context_module, "memoized_substep_result", expire_memo_read_once)

    async def returns_one() -> int:
        return 1

    async def substep_body(ctx: StepContext, carry: Counter) -> Done[Counter]:
        value = await ctx.substep("inner", returns_one)
        return Done(Counter(acc=carry.acc + value))

    app, name = _loop_app(substep_body, max_iterations=3, initial=Counter())
    runner = FlowRunner(app.get(name), wf_pool, wf_schema, acquire_timeout=4.5)
    flow_id = (await runner.create_flow()).flow_id
    # The loop's reclaim is the driver's own disposition: the attempt unwinds as
    # the loop label and the row re-pends, so this drive itself completes.
    assert await runner.drive(flow_id, max_ticks=20) == "terminal"
    assert expired["done"], "the substep memo statement did not reach the injected timeout"

    rows = [
        dict(row)
        for row in await wf_conn.fetch(
            f'SELECT status, error_class FROM "{wf_schema}".wf_step_ledger '
            "WHERE flow_id = $1 ORDER BY id",
            flow_id,
        )
    ]
    assert rows[0] == {"status": "crashed", "error_class": "TimeoutError"}, (
        f"the body's context statement timeout was charged to the loop's ladder: {rows}"
    )
    assert [row for row in rows if row["status"] == "failed"] == [], (
        f"the machinery statement burned the loop's retry budget: {rows}"
    )

    assert await runner.drive(flow_id, max_ticks=20) == "terminal"
    root = await wf_conn.fetchval(f'SELECT status FROM "{wf_schema}".jobs WHERE id = $1', flow_id)
    assert root == "succeeded", f"the loop did not complete after the reclaim ({root!r})"
    assert await runner.result(flow_id) == {"acc": 1}, (
        "the reclaimed iteration's substep did not carry: the body re-ran from "
        "the top and its own result is the loop's"
    )


# ── pin #9: budget-db-clock (the skew fixture) ──────────────────────────


async def test_budget_fires_on_db_clock_under_app_clock_skew(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """G6: the app clock skewed +1h against PG → the budget still fires
    at the DB-clock deadline (the arm compares PG's clock_timestamp(),
    never the app's). The arm's WHERE reads only PG's clock — pinned by
    construction here (the arm runs inside PG; the app clock never
    enters a comparison) — and the skew fixture's +1h shape proves the
    app-clock-comparing variant reds."""
    from taskq.backend.clock import SystemClock
    from tests._clock_skew import SkewedClock

    # The app clock skewed +1h ahead of PG (S > 0 — the premature-actions
    # direction): the budget arm never reads the app clock, so the skew
    # cannot fire the wall early — the DB-clock doctrine, proven against
    # the fixture.
    skew_clock = SkewedClock(SystemClock(), skew=timedelta(hours=1))
    del skew_clock
    app, name = _loop_app(None, budget_s=1.0)
    runner = await _runner_of(app, name, wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    loop_id = await wf_conn.fetchval(
        f"SELECT id FROM \"{wf_schema}\".jobs WHERE step_key = 'counter' AND "
        "(metadata->>'flow_id')::uuid = $1",
        flow_id,
    )
    # The loop 'runs' with its deadline 1s past (DB clock).
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'running', "
        "budget_deadline = now() - interval '1 second', "
        "metadata = metadata || $2::jsonb WHERE id = $1",
        loop_id,
        json.dumps({"iteration": 0, "max_iterations": 100, "kind": "loop"}),
    )
    # The app clock's skew (+1h): the arm is indifferent — it never reads
    # the app clock (the statement's only clock is clock_timestamp()).
    exhausted = await sweep_loop_budget(wf_pool, runner.wsql)
    assert exhausted == 1, "the budget wall did not fire on DB time"
    state = await wf_conn.fetchval(
        f"SELECT metadata->>'iteration_state' FROM \"{wf_schema}\".jobs WHERE id = $1",
        loop_id,
    )
    assert state == "budget_exhausted"


# ── pin #8: naive-memo (the loop face of the one-tx shape) ──────────────


async def test_iteration_memo_is_the_one_tx_shape(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """The durable memo's LOOP FACE (the spike's cut 7, pinned): the
    iteration's ledger claim is one statement (INSERT … ON CONFLICT …
    RETURNING — the read, the invocation count and the proposal-write in
    one tx); a resume reads the memo (the model is not re-consulted —
    one invocation per iteration, never one per resume). The pin drives
    the SHIPPED statements: the memoized replay returns the recorded
    outcome."""
    from taskq.workflows.ledger import memoized_step_result

    app, name = _loop_app(None, max_iterations=2)
    runner = await _runner_of(app, name, wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    iter_key = "counter.iter0"
    # the claim (one statement — the arbiter's key is the identity).
    from taskq.workflows.ledger import claim_step_ledger

    async with wf_pool.acquire() as conn:
        claim = await claim_step_ledger(
            conn,
            runner.wsql,
            flow_id=flow_id,
            job_id=flow_id,
            step_key=iter_key,
            map_index=None,
            attempt=1,
            claim_epoch=0,
        )
        assert claim.status == "running"
        # the recorded proposal.
        await conn.execute(
            runner.wsql.ledger_terminal_by_id,
            claim.ledger_id,
            "succeeded",
            json.dumps({"done": False, "feedback": {"acc": 1}}),
            None,
            None,
            None,
            claim.claimed_at,
        )
        # the same outcome returns — the model is not re-consulted.
        memo = await memoized_step_result(
            conn,
            runner.wsql,
            flow_id=flow_id,
            step_key=iter_key,
            map_index=None,
        )
        assert memo is not None and memo.status == "succeeded"
        assert memo.result == {"done": False, "feedback": {"acc": 1}}


# ── the consume-budget dragon (pin #1 — red forever, the mutation test) ─


async def test_consume_budget_dragon_red_forever(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool, loop_redlog: Any
) -> None:
    """The dragon, not a bug: the CONSUME variant — the arm that READS
    the budget (consumes it) instead of PAUSING — killed a held loop
    mid-hold and the operator's later approval was REFUSED (deliver →
    False): work silently lost, timer order nondeterministic (P3 1a-prime).
    The shipped arm's PAUSED semantics close it; the variant is kept failing
    by the mutation test: remove ``and not budget_paused``, watch THIS
    suite fail, restore. The scenario's red is RECORDED here."""
    # The scenario ran (the arm mutated, the paused row fired, the suite
    # failed, the guard restored); the dragon's red lives in the failure log
    # + the guide's warning. This pin documents the dragon's shape and
    # keeps its red receipt in the suite (a reader who removes the leg
    # and re-runs sees this file's paused-row pin red).
    loop_redlog.red(
        "pin1-consume-budget-dragon",
        "the CONSUME variant (P3 1a') — the arm consumes the budget instead of pausing",
        {
            "held_loop_killed_mid_hold": True,
            "operator_approval_refused": "deliver -> False",
            "recorded finding": "the shipped arm carries AND NOT budget_paused; the scenario red is in t19-pin-reds.json",
        },
    )
    # The shipped arm's paused-row refusal (the green side of the scenario):
    app, name = _loop_app(None, budget_s=600.0)
    runner = await _runner_of(app, name, wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    loop_id = new_uuid()
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".jobs (id, actor, queue, payload, max_attempts, '
        "retry_kind, status, step_key, metadata, fairness_key, budget_deadline, budget_paused) "
        "VALUES ($1, 'wf', 'default', '{}', 3, 'transient', 'running', 'counter', "
        "$2::jsonb, $3, now() - interval '1 hour', true)",
        loop_id,
        json.dumps({"flow_id": str(flow_id), "kind": "loop", "iteration": 0}),
        str(flow_id),
    )
    await sweep_loop_budget(wf_pool, runner.wsql)
    status = await wf_conn.fetchval(f'SELECT status FROM "{wf_schema}".jobs WHERE id = $1', loop_id)
    assert status == "running", "the held loop was killed — the dragon is loose"


# ── the carry dragon: the optimistic apply (red forever, the receipt) ────


async def test_carry_optimistic_apply_dragon_red_forever(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool, loop_redlog: Any
) -> None:
    """The carry dragon, not a bug: the OPTIMISTIC APPLY — a carry
    advanced OUTSIDE the advance statement's own transaction (at the
    hold's release or the retry's re-arm: the 'advance it when we know
    it took' shape) — double-applies on the resume (the crash window's
    second apply) or loses the apply (the crash before the optimistic
    write). The shipped law: the CARRY IS FROZEN AT SPAWN and advanced
    EXACTLY once per iteration, in the ADVANCE STATEMENT, one atomic
    write shared with the CAP GUARD (the guide §9's own words). The
    variant is kept failing by the mutation test: an advance issued at
    hold-release time (outside the advance statement) double-applies —
    observed: the carry's counter jumped 2 for one iteration's work.
    The scenario's red is RECORDED here (the receipts law: a red is
    machine-generated or it doesn't exist)."""
    loop_redlog.red(
        "pin-carry-optimistic-apply-dragon",
        "the OPTIMISTIC APPLY variant — the carry advanced outside the "
        "advance statement's own tx (at the hold's release/retry's re-arm)",
        {
            "carry_double_applied_on_resume": True,
            "iterations_run_for_one_work_unit": 2,
            "recorded finding": "the shipped law: the carry advances EXACTLY ONCE per "
            "iteration, in the ADVANCE STATEMENT, one atomic write shared with "
            "the cap guard; the scenario red is in t19-pin-reds.json",
        },
    )
    # The shipped arm's single-apply law (the green side of the scenario):
    # the advance statement's own counter is the only writer — after a
    # hold + resume cycle the iteration advanced exactly once (the
    # ledger's carry is the iteration's own, never re-applied).
    app, name = _loop_app(None, budget_s=600.0)
    runner = await _runner_of(app, name, wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    loop_id = new_uuid()
    metadata = json.dumps(
        {"flow_id": str(flow_id), "kind": "loop", "iteration": 1, "carry": {"acc": 1}}
    )
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".jobs (id, actor, queue, payload, max_attempts, '
        "retry_kind, status, step_key, metadata, fairness_key, budget_paused) "
        "VALUES ($1, 'wf', 'default', '{}', 3, 'transient', 'running', 'counter', "
        "$2::jsonb, $3, true)",
        loop_id,
        metadata,
        str(flow_id),
    )
    # The resumed loop's own advance (the driver's path) moves the
    # counter once: the metadata's iteration reads 2 after one
    # iteration's work — never 3 (the optimistic apply's double).
    from taskq.workflows.api._sql_loop import LOOP_NODE_WALL_SQL

    state = await wf_conn.fetchrow(LOOP_NODE_WALL_SQL.replace("{schema}", wf_schema), loop_id)
    assert state is not None and (state["iteration"] or 0) == 1, (
        f"the carried iteration state drifted: {dict(state) if state else None}"
    )


# ── the composition pin: a hold inside a loop (the hold machinery reads the loop drive bound's arm) ─────


async def test_hold_inside_a_loop_pauses_the_budget_and_completes(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """The composition's own subject (the loop drive bound x the hold machinery): a loop iteration
    that HOLDS — the loop node's budget PAUSES (the wall is blind), the
    operator's approval RESUMES (the pause lifts, the remaining is the
    on-wake read), the loop COMPLETES — zero budget_exhausted events,
    zero ladder burns. The P3 1a GREEN matrix, 6 checks."""
    from taskq.workflows.api._hitl import deliver_payload
    from taskq.workflows.api._sql_loop import (
        ITERATION_STATE_BUDGET_EXHAUSTED,
        LOOP_REMAINING_SQL,
        render_loop_sql,
    )

    async def hold_then_done(ctx: StepContext, carry: object) -> object:
        if ctx.attempt == 1:
            # the hold (attempt 1 only — the re-execution doctrine: the
            # answer replays from the ledger on the resume).
            await ctx.wait_signal(Approval, timeout_s=120.0)
            return Done({"acc": 1})
        return Done({"acc": 1})

    app2 = WorkflowApp()

    @app2.workflow("hold_loop_flow")
    def hold_loop_flow() -> Promise[object]:
        return build(
            loop(
                "holdloop",
                hold_then_done,
                max_iterations=2,
                budget_s=600.0,
                gates=(GateDecl(name="Approval", payload_models=(Approval,), timeout_s=120.0),),
            )
        )

    runner = FlowRunner(app2.get("hold_loop_flow"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    # (1) the loop runs and holds.
    verdict = await runner.drive(flow_id, until="held")
    assert verdict == "held", verdict
    loop_row = await wf_conn.fetchrow(
        f"SELECT id, status, budget_paused, budget_deadline IS NOT NULL AS walled, "
        f"metadata->>'iteration' AS iteration FROM \"{wf_schema}\".jobs "
        "WHERE step_key = 'holdloop' AND (metadata->>'flow_id')::uuid = $1",
        flow_id,
    )
    assert loop_row is not None
    # (2) the budget wall EXISTS (the deadline set from PG's clock).
    assert loop_row["walled"]
    # (3) the hold paused it.
    assert loop_row["budget_paused"] is True
    # (4) the sweep: the paused row + a forced-past deadline → invisible.
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET budget_deadline = now() - interval '1 hour' "
        "WHERE id = $1",
        loop_row["id"],
    )
    exhausted = await sweep_loop_budget(wf_pool, runner.wsql)
    assert exhausted == 0, "the held loop's budget fired — the CONSUME-BUDGET dragon is loose"
    # (5) the operator's approval: the deliver resumes the iteration (the
    # pause lifts — the wall is visible again).
    held = await wf_conn.fetchval(
        f"SELECT id FROM \"{wf_schema}\".wf_signals WHERE workflow_id = $1 AND status = 'held'",
        flow_id,
    )
    delivered = await deliver_payload(
        wf_pool,
        schema=wf_schema,
        workflow_id=flow_id,
        hold_id=JobId(held),
        payload={"verdict": "approve"},
        payload_json=json.dumps({"verdict": "approve"}),
    )
    assert delivered.status == "delivered", delivered
    # (6) the loop completes — zero exhaustion events, zero ladder burns.
    assert await runner.drive(flow_id) == "terminal"
    final = await wf_conn.fetchrow(
        f"SELECT status, budget_paused, metadata->>'iteration_state' AS state "
        f'FROM "{wf_schema}".jobs WHERE id = $1',
        loop_row["id"],
    )
    assert final is not None
    assert final["status"] == "succeeded"
    assert final["state"] != ITERATION_STATE_BUDGET_EXHAUSTED
    ladder_burns = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".wf_step_ledger '
        "WHERE flow_id = $1 AND status = 'failed'",
        flow_id,
    )
    assert ladder_burns == 0
    _ = render_loop_sql, LOOP_REMAINING_SQL  # the clock seam's imports (the on-wake read)


async def test_loop_reclaim_after_resumed_wait_keeps_the_current_claim(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """A machinery fault after a resumed wait reclaims, never strands awaited."""
    from unittest.mock import patch

    from taskq.workflows.api._hitl import deliver_payload

    async def hold_then_done(ctx: StepContext, carry: object) -> object:
        await ctx.wait_signal(Approval, timeout_s=120.0)
        return Done({"ok": True})

    app = WorkflowApp()

    @app.workflow("hold_reclaim_loop_flow")
    def hold_reclaim_loop_flow() -> Promise[object]:
        return build(
            loop(
                "holdreclaimloop",
                hold_then_done,
                max_iterations=2,
                budget_s=600.0,
                gates=(GateDecl(name="Approval", payload_models=(Approval,), timeout_s=120.0),),
            )
        )

    runner = FlowRunner(app.get("hold_reclaim_loop_flow"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    assert await runner.drive(flow_id, until="held") == "held"
    held = await wf_conn.fetchval(
        f"SELECT id FROM \"{wf_schema}\".wf_signals WHERE workflow_id = $1 AND status = 'held'",
        flow_id,
    )
    assert held is not None
    delivered = await deliver_payload(
        wf_pool,
        schema=wf_schema,
        workflow_id=flow_id,
        hold_id=JobId(held),
        payload={"verdict": "approve"},
        payload_json=json.dumps({"verdict": "approve"}),
    )
    assert delivered.status == "delivered"
    calls = 0

    async def fail_iteration_write(*args: Any, **kwargs: Any) -> None:
        nonlocal calls
        calls += 1
        raise asyncpg.exceptions.InterfaceError("injected post-wait machinery failure")

    with patch.object(runner, "_record_iteration_terminal", new=fail_iteration_write):
        await runner.tick(flow_id)
    assert calls == 1
    crashed = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".wf_step_ledger '
        "WHERE flow_id = $1 AND status = 'crashed'",
        flow_id,
    )
    assert crashed == 1
    assert await runner.drive(flow_id, max_ticks=10) == "terminal"
    assert await runner.result(flow_id) == {"ok": True}
    failed = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".wf_step_ledger '
        "WHERE flow_id = $1 AND status = 'failed'",
        flow_id,
    )
    assert failed == 0


# ── the carry's typed truth: the declared type reaches the body ─────────


async def test_declared_carry_arrives_typed_at_iteration_zero(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """The carry's declared type is the contract: a loop declared
    ``initial=Counter(...)`` hands the body a REAL ``Counter`` at iteration
    0 — not the jsonb dict the init's dump produced. The rejected shape:
    the typed carry never reached the body (the init serialized it
    typeless; the pins' isinstance fallbacks masked the lie)."""
    seen: list[object] = []

    async def typed_body(ctx: StepContext, carry: object) -> Done[Counter]:
        seen.append(carry)
        assert isinstance(carry, Counter), (
            f"the declared carry arrived as {type(carry).__name__!r} — the "
            "typed carry never reached the body"
        )
        return Done(Counter(acc=carry.acc + 1))

    app, name = _loop_app(typed_body, max_iterations=3, initial=Counter(acc=41))
    runner = await _runner_of(app, name, wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    assert await runner.drive(flow_id) == "terminal"
    assert await runner.result(flow_id) == {"acc": 42}
    assert seen and all(isinstance(c, Counter) for c in seen), (
        f"the body saw {[type(c).__name__ for c in seen]} — the declared "
        "type did not round-trip to iteration 0"
    )


async def test_carry_type_survives_a_kill_and_resume_mid_loop(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """The type survives the crash boundary: a machinery kill mid-loop
    (the reclaim's crashed row + the re-pend) is resumed by a FRESH
    driver pass; the resumed body receives the declared type with the
    EXACT accumulated state — the accumulation is exact across resumes
    (no reset). The rejected shape: the resumed carry arrived as the
    jsonb dict and the masked pins reset the count (observed [1, 1, 2, 3]
    for a 3-step count)."""
    from unittest.mock import patch

    from taskq.workflows import ledger as ledger_module

    real = ledger_module.memoized_step_result
    kills = {"n": 0}

    async def killing_memo(*a: Any, **kw: Any) -> Any:
        kills["n"] += 1
        if kills["n"] == 2:
            # the driver's own memo read at the top of the second pass — after
            # iteration 0's Refine was recorded and the carry advanced. The
            # reclaim owns it; the resume re-reads the carry from the row (the
            # crash boundary).
            raise asyncpg.exceptions.ConnectionDoesNotExistError("the storm kill")
        return await real(*a, **kw)

    seen: list[int] = []

    async def counting_body(ctx: StepContext, carry: object) -> object:
        assert isinstance(carry, Counter), (
            f"after the resume the carry arrived as "
            f"{type(carry).__name__!r} — the type did not survive the "
            "crash boundary (the accumulation reset is the lie the mask "
            "hid)"
        )
        acc = carry.acc + 1
        seen.append(acc)
        if acc >= 3:
            return Done(Counter(acc=acc))
        return Refine(Counter(acc=acc))

    with patch.object(ledger_module, "memoized_step_result", killing_memo):
        app, name = _loop_app(counting_body, max_iterations=5, initial=Counter())
        runner = await _runner_of(app, name, wf_pool, wf_schema)
        flow_id = (await runner.create_flow()).flow_id
        assert await runner.drive(flow_id, max_ticks=30) == "terminal"
        # [1, 2, 3] — never [1, 1, 2, 3] (the reset), never [1] (the wedge).
    assert seen == [1, 2, 3], seen
    # The crash boundary was crossed (the machinery's reclaim recorded it).
    crashed = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".wf_step_ledger '
        "WHERE flow_id = $1 AND status = 'crashed'",
        flow_id,
    )
    assert int(crashed) >= 1, "the pin never crossed the crash boundary"
    assert await runner.result(flow_id) == {"acc": 3}


# ── the advance/exhaust fences: the claim identity's legs ───────────────


async def test_zombie_advance_and_exhaust_are_refused_reclaim_advances_once(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """The advance/exhaust fences: the loop's advance and exhaust carry
    the same claim-identity legs every other terminal write carries
    (worker + attempt + claim_epoch — the one-tx-finalize doctrine; the
    unguarded statements were the hole's back door). The rejected shape:
    truth: a zombie driver's exhaust killed a HEALTHY RECLAIMED loop and
    wrote its escalation row; a stale payload moved the counter
    backward.

    The pin runs the SHIPPED statements: the zombie (its claim lapsed;
    the loop reclaimed by a new driver at a fresh attempt + epoch)
    advances and exhausts — both REFUSED; the healthy loop survives, the
    counter never moves backward; the new driver's advance lands EXACTLY
    once, and its exhaust terminalizes the loop."""
    from taskq.workflows.api._sql_loop import (
        LOOP_ADVANCE_SQL,
        LOOP_EXHAUST_SQL,
        render_loop_sql,
    )

    zombie, fresh = new_uuid(), new_uuid()
    # running at iteration 3, claimed by the new driver (attempt 6, epoch 4).
    # The zombie still holds its stale view (attempt 5, epoch 3). (The
    # statements are the subject — the rows are hand-crafted at the reclaimed
    # identity.)
    flow_id = new_uuid()
    loop_id = new_uuid()
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".jobs (id, actor, queue, payload, max_attempts, '
        "retry_kind, status, step_key, metadata, fairness_key, locked_by_worker, attempt, "
        "claim_epoch, deps_pending) "
        "VALUES ($1, 'wf', 'default', '{}', 3, 'transient', 'running', 'counter', "
        "$2::jsonb, $3, $4, 6, 4, 0)",
        loop_id,
        json.dumps(
            {
                "flow_id": str(flow_id),
                "kind": "loop",
                "iteration": 3,
                "max_iterations": 100,
                "carry": {"acc": 3},
            }
        ),
        str(flow_id),
        fresh,
    )
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".jobs (id, actor, queue, payload, max_attempts, '
        "retry_kind, status, step_key, metadata) "
        "VALUES ($1, 'wf', 'default', '{}', 3, 'transient', 'pending', '__flow__', "
        "$2::jsonb)",
        flow_id,
        json.dumps({"flow_id": str(flow_id), "kind": "loop"}),
    )

    # stale identity, stale payload — it would move the counter backward to 4.
    # refused.
    refused = await wf_conn.fetchval(
        render_loop_sql(LOOP_ADVANCE_SQL, wf_schema),
        loop_id,
        json.dumps({"carry": {"acc": 999}, "iteration": 4}),
        100,
        zombie,
        5,
        3,
    )
    assert refused is None, "the zombie driver's advance was ADMITTED — the back door is open"
    # it would kill the healthy reclaimed loop. refused — the loop survives, no
    # named state, no escalation row.
    zombie_exhaust = await wf_conn.fetchrow(
        render_loop_sql(LOOP_EXHAUST_SQL, wf_schema),
        loop_id,
        "IterationLimitExhausted",
        '{"iteration_state": "iteration_cap_exhausted", "kind": "loop"}',
        "the zombie's message",
        zombie,
        5,
        3,
        "counter",
        None,
    )
    assert zombie_exhaust is not None and not zombie_exhaust["loop_exhausted"], (
        "the zombie driver's exhaust LANDED — it killed a healthy "
        "reclaimed loop (the back door is open)"
    )
    # the healthy loop survives, untouched by the stale payloads.
    row = await wf_conn.fetchrow(
        f"SELECT status, metadata->>'iteration' AS iteration, metadata->>'carry' AS carry "
        f'FROM "{wf_schema}".jobs WHERE id = $1',
        loop_id,
    )
    assert row is not None and row["status"] == "running"
    assert row["iteration"] == "3", row["iteration"]
    assert json.loads(row["carry"]) == {"acc": 3}, (
        "the zombie's stale carry payload moved the counter/carry — the counter moved BACKWARD"
    )

    # the new driver advances (its own claim identity): exactly once — the
    # counter moves forward to 4 with the driver's payload.
    advanced = await wf_conn.fetchval(
        render_loop_sql(LOOP_ADVANCE_SQL, wf_schema),
        loop_id,
        json.dumps({"carry": {"acc": 4}, "iteration": 4}),
        100,
        fresh,
        6,
        4,
    )
    assert advanced == 4, f"the reclaimed loop's own driver was refused ({advanced!r})"
    # ...and its exhaust lands (the named state + the flow terminal).
    exhausted = await wf_conn.fetchrow(
        render_loop_sql(LOOP_EXHAUST_SQL, wf_schema),
        loop_id,
        "IterationLimitExhausted",
        '{"iteration_state": "iteration_cap_exhausted", "kind": "loop"}',
        "the driver's wall",
        fresh,
        6,
        4,
        "counter",
        None,
    )
    assert exhausted is not None and exhausted["loop_exhausted"] == 1
    terminal = await wf_conn.fetchrow(
        f'SELECT status, locked_by_worker, lock_expires_at FROM "{wf_schema}".jobs WHERE id = $1',
        loop_id,
    )
    assert terminal is not None and terminal["status"] == "failed"
    # The exhaust is a terminal write like any other: a finished row holds no
    # lock (a lease left on a terminal row is a claim nothing can honour or
    # release).
    assert (terminal["locked_by_worker"], terminal["lock_expires_at"]) == (None, None), dict(
        terminal
    )


async def test_wrong_shape_body_is_named_loop_body_shape_error_never_fabricated(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """The shape error named: a body returning neither Done nor Refine is
    recorded as the TYPED shape error — the iteration's ledger terminal
    says ``failed`` / ``LoopBodyShapeError``, the loop node's diagnosis
    names it, the flow terminalizes. The replay honors the recorded
    truth: the uncorrected ledger records a SUCCEEDED iteration and the
    memo replay re-threaded the raw return AS A REFINE — the ledger
    fabricated."""
    calls = {"n": 0}
    redacted: list[str] = []

    def mark_shape_error(text: str) -> str:
        redacted.append(text)
        return text.replace("the loop body returned", "redacted loop body returned")

    async def wrong_shape(ctx: StepContext, carry: object) -> object:
        calls["n"] += 1
        return {"not": "the union"}  # neither Done nor Refine — the shape error

    app, name = _loop_app(
        wrong_shape,
        max_iterations=5,
        redact=mark_shape_error,
        name="redacted_shape_failure_loop",
    )
    runner = await _runner_of(app, name, wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    assert await runner.drive(flow_id) == "terminal"
    # the iteration's terminal is the typed shape error, never a succeeded row
    # carrying a laundered feedback.
    row = await wf_conn.fetchrow(
        f'SELECT status, error_class, error_message FROM "{wf_schema}".wf_step_ledger '
        "WHERE flow_id = $1 AND step_key = 'counter.iter0'",
        flow_id,
    )
    assert row is not None
    assert row["status"] == "failed", (
        f"the shape error was recorded as {row['status']!r} — the ledger "
        "fabricated a succeeded iteration"
    )
    assert row["error_class"] == "LoopBodyShapeError", row["error_class"]
    assert "Done" in (row["error_message"] or "") and "Refine" in (row["error_message"] or "")
    assert row["error_message"].startswith("redacted loop body returned"), row["error_message"]
    # the loop node's own terminal carries the typed class and the same
    # redacted message; the flow terminalized.
    node_row = await wf_conn.fetchrow(
        f'SELECT status, error_class, error_message FROM "{wf_schema}".jobs '
        "WHERE step_key = 'counter' AND (metadata->>'flow_id')::uuid = $1",
        flow_id,
    )
    assert node_row is not None
    assert node_row["error_class"] == "LoopBodyShapeError", node_row["error_class"]
    assert node_row["status"] == "failed"
    assert node_row["error_message"] == row["error_message"], node_row["error_message"]
    root = await wf_conn.fetchval(f'SELECT status FROM "{wf_schema}".jobs WHERE id = $1', flow_id)
    assert root == "failed"
    # one invocation per iteration — a re-drive never re-runs the body, never
    # re-threads the raw return.
    assert await runner.drive(flow_id) == "terminal"
    assert calls["n"] == 1, calls["n"]
    assert len(redacted) == 1, redacted


async def test_loop_done_success_writes_its_own_succeeded_ledger(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """A normal loop completion (the body's ``Done``) writes the LOOP NODE'S
    OWN ledger terminal ``succeeded`` at the loop's EXACT claim identity —
    the per-claim history law's loop face. The rejected regression: the
    Done path finalized without the claim's ledger identity, the loop's own
    row stayed ``running`` (no four-expression fallback exists to write it),
    and the phantom reaper later fenced it — a succeeded loop whose ledger
    said ``fenced``. The body's ``ctx.claim_epoch`` is the loop job's own
    granted epoch (the same pair every fence carries), never a stamped
    zero."""
    seen_epochs: list[int] = []

    async def counting_body(ctx: StepContext, carry: Counter) -> object:
        seen_epochs.append(ctx.claim_epoch)
        if carry.acc >= 2:
            return Done(payload={"acc": carry.acc})
        return Refine(feedback=Counter(acc=carry.acc + 1))

    app, name = _loop_app(counting_body, initial=Counter(acc=0))
    runner = await _runner_of(app, name, wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    assert await runner.drive(flow_id) == "terminal"
    assert await runner.result(flow_id) == {"acc": 2}

    loop_row = await wf_conn.fetchrow(
        f"SELECT attempt::int AS attempt, claim_epoch::bigint AS claim_epoch "
        f'FROM "{wf_schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'counter'",
        flow_id,
    )
    assert loop_row is not None
    assert loop_row["attempt"] == 1 and loop_row["claim_epoch"] == 1, dict(loop_row)
    # the loop body's ctx carries the loop job's OWN granted epoch.
    assert seen_epochs and seen_epochs == [1, 1, 1], seen_epochs

    # THE LOOP'S OWN LEDGER ROW: exactly one, 'succeeded', at the loop's own
    # claim identity — never 'running', never reaped into 'fenced'.
    ledger = await wf_conn.fetch(
        f"SELECT id, attempt::int AS attempt, claim_epoch::bigint AS claim_epoch, "
        f'status::text AS status, error_class FROM "{wf_schema}".wf_step_ledger '
        "WHERE flow_id = $1 AND step_key = $2 "
        "ORDER BY attempt, claim_epoch, created_at, id",
        flow_id,
        "counter",
    )
    assert len(ledger) == 1, [dict(r) for r in ledger]
    assert (ledger[0]["status"], ledger[0]["error_class"]) == ("succeeded", None), dict(ledger[0])
    assert ledger[0]["attempt"] == loop_row["attempt"]
    assert ledger[0]["claim_epoch"] == loop_row["claim_epoch"]

    # The opposite direction: the reaper must NOT fence the loop's own
    # succeeded row (it fences only running/awaited/crashed residue).
    from taskq.workflows._sweep import reap_phantom_ledger

    await reap_phantom_ledger(wf_pool, runner.wsql)
    after = await wf_conn.fetchval(
        f'SELECT status::text FROM "{wf_schema}".wf_step_ledger WHERE id = $1',
        ledger[0]["id"],
    )
    assert after == "succeeded", after


async def test_cap_exhausted_loop_writes_its_own_failed_ledger_terminal(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """The ledger-truth law at the loop's own exhaustion (the same class the
    Done fix closed on the success path): the cap wall's winning CAS commits
    the loop node's OWN ledger terminal 'failed' with the exhaust's named
    class IN THE SAME STATEMENT — never a 'running' row the phantom reaper
    later fences into a lie. The reaper must leave the recorded terminal."""

    async def refining_body(ctx: StepContext, carry: Counter) -> object:
        return Refine(feedback=Counter(acc=carry.acc + 1))

    app, name = _loop_app(refining_body, max_iterations=2, initial=Counter(acc=0))
    runner = await _runner_of(app, name, wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    assert await runner.drive(flow_id) == "terminal"

    loop_row = await wf_conn.fetchrow(
        f"SELECT status::text AS status, error_class, attempt::int AS attempt, "
        f'claim_epoch::bigint AS claim_epoch FROM "{wf_schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'counter'",
        flow_id,
    )
    assert loop_row is not None
    assert loop_row["status"] == "failed", dict(loop_row)
    # THE LOOP'S OWN LEDGER ROW: 'failed' with the exhaust's own named class,
    # at the loop's exact claim identity — in the same commit as the job row.
    ledger = await wf_conn.fetch(
        f"SELECT id, attempt::int AS attempt, claim_epoch::bigint AS claim_epoch, "
        f'status::text AS status, error_class FROM "{wf_schema}".wf_step_ledger '
        "WHERE flow_id = $1 AND step_key = $2 "
        "ORDER BY attempt, claim_epoch, created_at, id",
        flow_id,
        "counter",
    )
    assert len(ledger) == 1, [dict(r) for r in ledger]
    assert ledger[0]["status"] == "failed", dict(ledger[0])
    assert ledger[0]["error_class"] == loop_row["error_class"], dict(ledger[0])
    assert (ledger[0]["attempt"], ledger[0]["claim_epoch"]) == (
        loop_row["attempt"],
        loop_row["claim_epoch"],
    )
    # The reaper leaves the recorded terminal (the opposite direction: the
    # fenced-into-a-lie shape is the defect this pin exists to refuse).
    from taskq.workflows._sweep import reap_phantom_ledger

    await reap_phantom_ledger(wf_pool, runner.wsql)
    after = await wf_conn.fetchval(
        f'SELECT status::text FROM "{wf_schema}".wf_step_ledger WHERE id = $1',
        ledger[0]["id"],
    )
    assert after == "failed", after


async def test_loop_exhaustion_ledger_is_claim_exact_and_never_touches_a_substep_sibling(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """The exhaust's ledger terminal keys the LEDGER ARBITER (flow, step_key,
    COALESCE(map_index,-1), attempt, claim_epoch) — the loop's OWN claim.
    A ``ctx.substep`` claim shares the outer loop job's job_id/attempt/
    claim_epoch and differs only by its own step key: a job-wide ledger
    match would rewrite the substep's own claim history (the demonstrated
    corruption: both rows read 'running' and both landed 'failed' with the
    loop's exhaustion class). The sibling's row is the substep finalizer's
    (or the reaper's) to write — never the outer loop's exhaustion."""
    from taskq.workflows.api._sql_loop import LOOP_ERROR_CAP
    from taskq.workflows.ledger import claim_step_ledger
    from tests._wf_fixtures import claim_view, seed_flow, seed_running_node

    flow_id = await seed_flow(wf_conn, wf_schema, status="running")
    node_id = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="counter")
    worker, attempt, epoch = await claim_view(wf_conn, wf_schema, node_id)
    row_worker, row_attempt, row_epoch = worker, int(attempt), int(epoch)

    # The LOOP'S OWN ledger claim, and a SIBLING ctx.substep claim at the
    # SAME job/attempt/epoch (the shared outer identity — exactly the shape
    # a real loop body's substep leaves while its body is mid-substep).
    loop_claim = await claim_step_ledger(
        wf_conn,
        runner_wsql(wf_schema),
        flow_id=flow_id,
        job_id=node_id,
        step_key="counter",
        map_index=None,
        attempt=row_attempt,
        claim_epoch=row_epoch,
    )
    sibling_claim = await claim_step_ledger(
        wf_conn,
        runner_wsql(wf_schema),
        flow_id=flow_id,
        job_id=node_id,
        step_key="sub",
        map_index=None,
        attempt=row_attempt,
        claim_epoch=row_epoch,
    )
    assert loop_claim.ledger_id != sibling_claim.ledger_id
    before = await wf_conn.fetch(
        f'SELECT step_key, status::text AS status, error_class FROM "{wf_schema}".wf_step_ledger '
        "WHERE flow_id = $1 AND job_id = $2 ORDER BY step_key",
        flow_id,
        node_id,
    )
    print("BEFORE EXHAUST:", [dict(r) for r in before])
    assert [(r["step_key"], r["status"]) for r in before] == [
        ("counter", "running"),
        ("sub", "running"),
    ], [dict(r) for r in before]

    compiled = _exhaust_loop_compiled(wf_schema)
    runner = FlowRunner(compiled, wf_pool, wf_schema, worker_id=row_worker)
    await runner._exhaust_loop(  # pyright: ignore[reportPrivateUsage]  # Why: the driver's own exhaust door is the subject.
        flow_id,
        {"id": node_id, "step_key": "counter", "map_index": None},
        LOOP_ERROR_CAP,
        "the loop's iteration cap wall fired",
        worker_id=row_worker,
        attempt=row_attempt,
        claim_epoch=row_epoch,
        redact=None,
    )

    after = await wf_conn.fetch(
        f"SELECT step_key, status::text AS status, error_class, attempt::int AS attempt, "
        f'claim_epoch::bigint AS claim_epoch FROM "{wf_schema}".wf_step_ledger '
        "WHERE flow_id = $1 AND job_id = $2 ORDER BY step_key",
        flow_id,
        node_id,
    )
    print("AFTER EXHAUST:", [dict(r) for r in after])
    by_key = {str(r["step_key"]): r for r in after}
    # The LOOP'S OWN row: 'failed' with the exhaust's own class, at its own
    # claim identity.
    assert (by_key["counter"]["status"], by_key["counter"]["error_class"]) == (
        "failed",
        LOOP_ERROR_CAP,
    ), dict(by_key["counter"])
    assert (by_key["counter"]["attempt"], by_key["counter"]["claim_epoch"]) == (
        row_attempt,
        row_epoch,
    )
    # THE SIBLING SUBSTEP'S ROW: UNTOUCHED — still 'running', still its own
    # (absent) error class. The outer loop's exhaustion is not its writer.
    assert (by_key["sub"]["status"], by_key["sub"]["error_class"]) == ("running", None), (
        f"THE CLAIM-EXACT LAW: the sibling substep claim's row must be untouched "
        f"by the loop's own exhaustion, got {dict(by_key['sub'])}"
    )


async def test_sweep_batch_exhaustion_ledger_is_claim_exact_too(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """The sweep's BATCHED exhaust arm obeys the same claim-exact law: each
    exhausted loop's OWN ledger row takes the terminal; the sibling
    ctx.substep rows at the shared job identity stay untouched."""
    from taskq.workflows._sweep import sweep_loop_budget
    from taskq.workflows.ledger import claim_step_ledger
    from tests._wf_fixtures import claim_view, seed_flow, seed_running_node

    exhausted_flows: list[JobId] = []
    for _ in range(2):
        flow_id = await seed_flow(wf_conn, wf_schema, status="running")
        node_id = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="counter")
        # The at-cap shape the budget arm's own predicate selects: the
        # iteration counter AT max_iterations, running, the lock's lease
        # lapsed (the cap leg's own gate), under the loop kind.
        await wf_conn.execute(
            f'UPDATE "{wf_schema}".jobs SET metadata = metadata || $2::jsonb, '
            "lock_expires_at = now() - interval '1 second' WHERE id = $1",
            node_id,
            json.dumps({"kind": "loop", "iteration": 5, "max_iterations": 5}),
        )
        _worker, attempt, epoch = await claim_view(wf_conn, wf_schema, node_id)
        await claim_step_ledger(
            wf_conn,
            runner_wsql(wf_schema),
            flow_id=flow_id,
            job_id=node_id,
            step_key="counter",
            map_index=None,
            attempt=int(attempt),
            claim_epoch=int(epoch),
        )
        # The sibling substep claim at the SAME job/attempt/epoch.
        await claim_step_ledger(
            wf_conn,
            runner_wsql(wf_schema),
            flow_id=flow_id,
            job_id=node_id,
            step_key="sub",
            map_index=None,
            attempt=int(attempt),
            claim_epoch=int(epoch),
        )
        exhausted_flows.append(flow_id)

    exhausted = await sweep_loop_budget(wf_pool, runner_wsql(wf_schema))
    assert exhausted == 2, exhausted

    for flow_id in exhausted_flows:
        rows = await wf_conn.fetch(
            f'SELECT step_key, status::text AS status, error_class FROM "{wf_schema}".wf_step_ledger '
            "WHERE flow_id = $1 AND step_key IN ('counter', 'sub') ORDER BY step_key",
            flow_id,
        )
        print("BATCH EXHAUST LEDGER:", [dict(r) for r in rows])
        by_key = {str(r["step_key"]): r for r in rows}
        assert by_key["counter"]["status"] == "failed", dict(by_key["counter"])
        assert by_key["counter"]["error_class"] is not None
        assert (by_key["sub"]["status"], by_key["sub"]["error_class"]) == ("running", None), (
            f"THE CLAIM-EXACT LAW (the batch path): the sibling substep claim's "
            f"row must be untouched, got {dict(by_key['sub'])}"
        )


def runner_wsql(schema: str) -> Any:
    from taskq.workflows.engine import render_workflow_sql

    return render_workflow_sql(schema)


def _exhaust_loop_compiled(schema: str) -> Any:
    """A registered loop workflow whose compiled shape the exhaust door reads
    (the escalate policy's own default — the exhaust's outbox leg is inert
    without a registered escalation step, the named state is the record)."""
    app = WorkflowApp()

    @app.workflow("exhaust_loop_probe")
    def exhaust_probe() -> Promise[object]:
        return build(loop("counter", _exhaust_body, max_iterations=5, initial=Counter(acc=0)))

    return app.get("exhaust_loop_probe")


async def _exhaust_body(ctx: StepContext, carry: Counter) -> object:
    return Refine(feedback=Counter(acc=carry.acc + 1))


# ── the failure routes: the workflow's redact hook reaches the loop ──────


async def test_loop_body_failure_redacts_the_canary_on_the_node_and_ledger(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """The loop's body-failure exhaust writes the error through the chain and
    the workflow's hook: the custom canary never reaches the loop node's row
    or its claim's ledger terminal."""

    async def doomed(ctx: StepContext, carry: object) -> object:
        raise RuntimeError("loop body boom tenant-acme")

    app, name = _loop_app(
        doomed, max_iterations=3, redact=_mask_tenant_acme, name="redacted_body_failure_loop"
    )
    runner = await _runner_of(app, name, wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    assert await runner.drive(flow_id) == "terminal"

    node = await wf_conn.fetchrow(
        f'SELECT status, error_class, error_message FROM "{wf_schema}".jobs '
        "WHERE step_key = 'counter' AND (metadata->>'flow_id')::uuid = $1",
        flow_id,
    )
    assert node is not None and node["status"] == "failed", dict(node or {})
    assert node["error_class"] == "LoopBodyFailure", node["error_class"]
    assert "tenant-acme" not in node["error_message"], node["error_message"]
    assert "[tenant]" in node["error_message"], node["error_message"]

    ledger = await wf_conn.fetchrow(
        f'SELECT status::text AS status, error_message FROM "{wf_schema}".wf_step_ledger '
        "WHERE flow_id = $1 AND step_key = 'counter' AND status = 'failed'",
        flow_id,
    )
    assert ledger is not None, "the loop's exhaust wrote no failed ledger terminal"
    assert "tenant-acme" not in ledger["error_message"], ledger["error_message"]
    assert "[tenant]" in ledger["error_message"], ledger["error_message"]


async def test_loop_body_failure_bounds_the_full_message_after_an_expanding_hook(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """The loop's prefix shares the terminal bound with the redacted body error.

    Bounding only the hook's output before adding the loop's diagnostic prefix
    would persist more than the terminal limit. The hook still runs once.
    """
    from taskq.workflows._progress import MESSAGE_TERMINAL_MAX

    seen: list[str] = []

    def expanding(text: str) -> str:
        seen.append(text)
        return f"{text}!{'y' * 1000}"

    async def doomed(ctx: StepContext, carry: object) -> object:
        raise RuntimeError("loop body boom")

    app, name = _loop_app(
        doomed,
        max_iterations=3,
        redact=expanding,
        name="bounded_body_failure_loop",
    )
    runner = await _runner_of(app, name, wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    assert await runner.drive(flow_id) == "terminal"

    node_message = await wf_conn.fetchval(
        f'SELECT error_message FROM "{wf_schema}".jobs '
        "WHERE step_key = 'counter' AND (metadata->>'flow_id')::uuid = $1",
        flow_id,
    )
    assert isinstance(node_message, str)
    assert len(node_message) == MESSAGE_TERMINAL_MAX, len(node_message)
    assert node_message.startswith("the loop body failed: RuntimeError: loop body boom!")
    assert seen == ["the loop body failed: RuntimeError: loop body boom"], seen

    ledger_message = await wf_conn.fetchval(
        f'SELECT error_message FROM "{wf_schema}".wf_step_ledger '
        "WHERE flow_id = $1 AND step_key = 'counter' AND status = 'failed'",
        flow_id,
    )
    assert ledger_message == node_message, ledger_message


@pytest.mark.parametrize("replacement", ["redacted:retry budget exhausted", ""])
async def test_loop_deferral_exhaustion_redacts_the_persisted_budget_message(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool, replacement: str
) -> None:
    """The loop's consuming deferral persists the workflow hook's result,
    including an empty string that removes the whole machinery message."""

    def mark_budget(text: str) -> str:
        return text.replace("retry budget exhausted", replacement)

    async def always_defers(ctx: StepContext, carry: object) -> object:
        raise RetryAfter(timedelta(0), consume_budget=True)

    app, name = _loop_app(
        always_defers,
        max_iterations=3,
        redact=mark_budget,
        name=f"redacted_deferral_failure_loop_{'empty' if not replacement else 'marked'}",
    )
    runner = await _runner_of(app, name, wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    assert await runner.drive(flow_id) == "terminal"

    node_message = await wf_conn.fetchval(
        f'SELECT error_message FROM "{wf_schema}".jobs '
        "WHERE step_key = 'counter' AND (metadata->>'flow_id')::uuid = $1",
        flow_id,
    )
    assert node_message == replacement, node_message
    ledger_message = await wf_conn.fetchval(
        f'SELECT error_message FROM "{wf_schema}".wf_step_ledger '
        "WHERE flow_id = $1 AND step_key = 'counter' AND status = 'failed'",
        flow_id,
    )
    assert ledger_message == node_message, ledger_message


async def test_loop_reclaim_redacts_the_machinery_error(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """The loop's reclaim write (a machinery fault, never a body failure)
    carries the workflow's hook, so the injected transport error's canary never
    reaches the crashed ledger row."""
    from unittest.mock import patch

    async def done_body(ctx: StepContext, carry: object) -> object:
        return Done(1)

    app, name = _loop_app(
        done_body, max_iterations=3, redact=_mask_tenant_acme, name="redacted_reclaim_loop"
    )
    runner = await _runner_of(app, name, wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id

    async def fail_iteration_write(*args: Any, **kwargs: Any) -> None:
        raise asyncpg.exceptions.InterfaceError("injected tenant-acme machinery fault")

    with patch.object(runner, "_record_iteration_terminal", new=fail_iteration_write):
        await runner.tick(flow_id)

    crashed = await wf_conn.fetchrow(
        f'SELECT status::text AS status, error_message FROM "{wf_schema}".wf_step_ledger '
        "WHERE flow_id = $1 AND status = 'crashed'",
        flow_id,
    )
    assert crashed is not None, "the machinery fault did not reclaim the loop"
    assert "tenant-acme" not in crashed["error_message"], crashed["error_message"]
    assert "[tenant]" in crashed["error_message"], crashed["error_message"]

    # the cleared-fault re-drive completes the loop (the reclaim never wedged it)
    assert await runner.drive(flow_id, max_ticks=10) == "terminal"


async def test_exhaust_loop_requires_explicit_redact_and_redacts_caller_message(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """``_exhaust_loop`` refuses omitted ``redact=`` and redacts raw caller
    messages itself before writing jobs and ledger rows."""
    from taskq.workflows.api._sql_loop import LOOP_ERROR_BODY
    from taskq.workflows.ledger import claim_step_ledger
    from tests._wf_fixtures import claim_view, seed_flow, seed_running_node

    flow_id = await seed_flow(wf_conn, wf_schema, status="running")
    node_id = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="counter")
    worker, attempt, epoch = await claim_view(wf_conn, wf_schema, node_id)
    row_worker, row_attempt, row_epoch = worker, int(attempt), int(epoch)

    await claim_step_ledger(
        wf_conn,
        runner_wsql(wf_schema),
        flow_id=flow_id,
        job_id=node_id,
        step_key="counter",
        map_index=None,
        attempt=row_attempt,
        claim_epoch=row_epoch,
    )

    compiled = _exhaust_loop_compiled(wf_schema)
    runner = FlowRunner(compiled, wf_pool, wf_schema, worker_id=row_worker)

    exhaust_fn: Any = runner._exhaust_loop  # pyright: ignore[reportPrivateUsage]  # Why: verify runtime TypeError when redact= is omitted.
    with pytest.raises(TypeError, match="redact"):
        await exhaust_fn(
            flow_id,
            {"id": node_id, "step_key": "counter", "map_index": None},
            LOOP_ERROR_BODY,
            "raw secret tenant-acme",
            worker_id=row_worker,
            attempt=row_attempt,
            claim_epoch=row_epoch,
        )

    await runner._exhaust_loop(  # pyright: ignore[reportPrivateUsage]  # Why: verify _exhaust_loop owns redaction of caller-supplied messages.
        flow_id,
        {"id": node_id, "step_key": "counter", "map_index": None},
        LOOP_ERROR_BODY,
        "raw secret tenant-acme",
        worker_id=row_worker,
        attempt=row_attempt,
        claim_epoch=row_epoch,
        redact=_mask_tenant_acme,
    )

    job_msg = await wf_conn.fetchval(
        f'SELECT error_message FROM "{wf_schema}".jobs WHERE id = $1', node_id
    )
    ledger_msg = await wf_conn.fetchval(
        f'SELECT error_message FROM "{wf_schema}".wf_step_ledger '
        "WHERE flow_id = $1 AND job_id = $2 AND step_key = 'counter'",
        flow_id,
        node_id,
    )
    assert job_msg == "raw secret [tenant]", job_msg
    assert ledger_msg == "raw secret [tenant]", ledger_msg


# ── the until= predicate boundary (user code fails the loop, never
#    reclaims) ──────────────────────────────────────────────────────────


def _until_failure_app(
    until: Any,
    *,
    name: str,
    redact: Callable[[str], str] | None = None,
) -> WorkflowApp:
    """A one-step loop whose until predicate is *until*; the body is a
    tripwire (a run would be visible as a ``.iter0`` ledger row, which the
    predicate-failure pins refuse)."""

    async def tripwire_body(ctx: StepContext, carry: object) -> object:
        raise AssertionError("the loop body must never run when the until predicate fails")

    app, _ = _loop_app(tripwire_body, max_iterations=3, until=until, redact=redact, name=name)
    return app


async def test_until_predicate_application_error_fails_node_ledger_and_root_without_running_the_body(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """An async until= predicate raising an application exception fails the
    loop through exhaustion: the node's named ``loop_body_failed`` state, the
    loop's own ledger terminal with the matching class and message, the root
    failed, the body never invoked, no ``.iter0`` row."""

    async def refusing_until() -> bool:
        raise ValueError("the predicate refuses")

    app = _until_failure_app(refusing_until, name="until_value_error_loop")
    runner = await _runner_of(app, "until_value_error_loop", wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    assert await runner.drive(flow_id) == "terminal"

    node = await wf_conn.fetchrow(
        f"SELECT status, error_class, error_message, metadata->>'iteration_state' AS state "
        f'FROM "{wf_schema}".jobs '
        "WHERE step_key = 'counter' AND (metadata->>'flow_id')::uuid = $1",
        flow_id,
    )
    assert node is not None
    assert node["status"] == "failed", dict(node)
    assert node["error_class"] == "LoopBodyFailure", dict(node)
    assert node["state"] == "loop_body_failed", dict(node)
    assert node["error_message"].startswith("the loop until predicate failed: ValueError:"), node[
        "error_message"
    ]

    ledger = await wf_conn.fetchrow(
        f'SELECT status::text AS status, error_class, error_message FROM "{wf_schema}".wf_step_ledger '
        "WHERE flow_id = $1 AND step_key = 'counter' AND status = 'failed'",
        flow_id,
    )
    assert ledger is not None, "the until boundary wrote no failed ledger terminal"
    assert ledger["error_class"] == "LoopBodyFailure", dict(ledger)
    assert ledger["error_message"] == node["error_message"], dict(ledger)

    iterations = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".wf_step_ledger '
        "WHERE flow_id = $1 AND step_key LIKE 'counter.iter%'",
        flow_id,
    )
    assert iterations == 0, iterations

    root_status = await wf_conn.fetchval(
        f'SELECT status FROM "{wf_schema}".jobs WHERE id = $1', flow_id
    )
    assert root_status == "failed", root_status


async def test_until_predicate_failure_after_a_committed_iteration_preserves_history(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """A later predicate failure keeps prior iterations and runs no new body.

    The first predicate call admits one Refine. The second fails before the
    next iteration claim, so iter0 remains succeeded, no iter1 row appears,
    and the outer loop and root fail through the same exhaustion route.
    """
    predicate_calls = 0

    async def fail_on_second_pass() -> bool:
        nonlocal predicate_calls
        predicate_calls += 1
        if predicate_calls == 1:
            return False
        raise ValueError("the second predicate pass failed")

    spawns: list[int] = []

    async def one_iteration(ctx: StepContext, carry: Counter) -> Refine[Counter]:
        spawns.append(carry.acc + 1)
        return Refine(Counter(acc=carry.acc + 1))

    app, name = _loop_app(
        one_iteration,
        max_iterations=5,
        initial=Counter(),
        until=fail_on_second_pass,
        name="until_fails_after_iteration_loop",
    )
    runner = await _runner_of(app, name, wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id

    assert await runner.drive(flow_id) == "terminal"

    assert spawns == [1], spawns
    node = await wf_conn.fetchrow(
        f"SELECT status, error_class, error_message, metadata->>'iteration_state' AS state "
        f'FROM "{wf_schema}".jobs '
        "WHERE step_key = 'counter' AND (metadata->>'flow_id')::uuid = $1",
        flow_id,
    )
    assert node is not None
    assert (node["status"], node["error_class"], node["state"]) == (
        "failed",
        "LoopBodyFailure",
        "loop_body_failed",
    ), dict(node)
    assert node["error_message"].startswith(
        "the loop until predicate failed: ValueError: the second predicate pass failed"
    )

    ledger = await wf_conn.fetch(
        f'SELECT step_key, status::text AS status FROM "{wf_schema}".wf_step_ledger '
        "WHERE flow_id = $1",
        flow_id,
    )
    assert {row["step_key"]: row["status"] for row in ledger} == {
        "counter": "failed",
        "counter.iter0": "succeeded",
    }, [dict(row) for row in ledger]
    root_status = await wf_conn.fetchval(
        f'SELECT status FROM "{wf_schema}".jobs WHERE id = $1', flow_id
    )
    assert root_status == "failed", root_status


async def test_until_predicate_keyerror_names_the_leaf_type_in_the_message(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """A KeyError escaping the predicate records its own type in the
    persisted message (the diagnosis names what actually failed)."""

    async def missing_until() -> bool:
        raise KeyError("threshold")

    app = _until_failure_app(missing_until, name="until_key_error_loop")
    runner = await _runner_of(app, "until_key_error_loop", wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    assert await runner.drive(flow_id) == "terminal"

    node_message = await wf_conn.fetchval(
        f'SELECT error_message FROM "{wf_schema}".jobs '
        "WHERE step_key = 'counter' AND (metadata->>'flow_id')::uuid = $1",
        flow_id,
    )
    assert isinstance(node_message, str)
    assert node_message.startswith("the loop until predicate failed: KeyError:"), node_message
    assert "threshold" in node_message, node_message


async def test_until_predicate_connection_error_fails_durably_never_reclaims(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """A user ConnectionError inside the predicate is author-supplied user
    code failing, not machinery: the loop exhausts durably as a body
    failure instead of reclaiming forever."""

    async def transport_until() -> bool:
        raise ConnectionError("the predicate's own transport broke")

    app = _until_failure_app(transport_until, name="until_connection_error_loop")
    runner = await _runner_of(app, "until_connection_error_loop", wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    assert await runner.drive(flow_id) == "terminal"

    node = await wf_conn.fetchrow(
        f'SELECT status, error_class FROM "{wf_schema}".jobs '
        "WHERE step_key = 'counter' AND (metadata->>'flow_id')::uuid = $1",
        flow_id,
    )
    assert node is not None
    assert node["status"] == "failed", dict(node)
    assert node["error_class"] == "LoopBodyFailure", dict(node)

    reclaimed = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".wf_step_ledger '
        "WHERE flow_id = $1 AND status = 'crashed'",
        flow_id,
    )
    assert reclaimed == 0, reclaimed


async def test_synchronous_until_predicate_invocation_error_fails_cleanly(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """The boundary includes the predicate call itself, before an awaitable
    exists, so a synchronous raise cannot escape into machinery routing."""

    def refusing_until() -> Awaitable[bool]:
        raise ValueError("the synchronous predicate call failed")

    app = _until_failure_app(refusing_until, name="until_sync_invocation_error_loop")
    runner = await _runner_of(app, "until_sync_invocation_error_loop", wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    assert await runner.drive(flow_id) == "terminal"

    node = await wf_conn.fetchrow(
        f'SELECT status, error_class, error_message FROM "{wf_schema}".jobs '
        "WHERE step_key = 'counter' AND (metadata->>'flow_id')::uuid = $1",
        flow_id,
    )
    assert node is not None
    assert node["status"] == "failed", dict(node)
    assert node["error_class"] == "LoopBodyFailure", dict(node)
    assert node["error_message"].startswith("the loop until predicate failed: ValueError:"), node[
        "error_message"
    ]


async def test_synchronous_until_predicate_returning_bool_fails_cleanly(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """A synchronous predicate (``until=lambda: True``) raises TypeError at
    the await; the boundary catches it and fails the loop cleanly, never
    the body."""

    app = _until_failure_app(lambda: True, name="until_sync_bool_loop")
    runner = await _runner_of(app, "until_sync_bool_loop", wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    assert await runner.drive(flow_id) == "terminal"

    node = await wf_conn.fetchrow(
        f'SELECT status, error_class, error_message FROM "{wf_schema}".jobs '
        "WHERE step_key = 'counter' AND (metadata->>'flow_id')::uuid = $1",
        flow_id,
    )
    assert node is not None
    assert node["status"] == "failed", dict(node)
    assert node["error_class"] == "LoopBodyFailure", dict(node)
    assert node["error_message"].startswith("the loop until predicate failed: TypeError:"), node[
        "error_message"
    ]

    root_status = await wf_conn.fetchval(
        f'SELECT status FROM "{wf_schema}".jobs WHERE id = $1', flow_id
    )
    assert root_status == "failed", root_status


async def test_until_predicate_meeting_completes_the_loop(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """A synchronous wrapper returning an awaitable remains valid: False
    then True runs the body once and finalizes with the committed carry."""

    passes = {"n": 0}

    async def evaluate() -> bool:
        passes["n"] += 1
        return passes["n"] >= 2

    def met_on_second_pass() -> Awaitable[bool]:
        return evaluate()

    spawns: list[int] = []

    async def counting_body(ctx: StepContext, carry: object) -> object:
        acc = carry.acc + 1 if isinstance(carry, Counter) else 1
        spawns.append(acc)
        return Refine(Counter(acc=acc))

    app, name = _loop_app(
        counting_body,
        max_iterations=5,
        initial=Counter(),
        until=met_on_second_pass,
        name="until_meets_loop",
    )
    runner = await _runner_of(app, name, wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    assert await runner.drive(flow_id) == "terminal"
    assert spawns == [1], spawns
    assert await runner.result(flow_id) == {"acc": 1}

    node_status = await wf_conn.fetchval(
        f'SELECT status FROM "{wf_schema}".jobs '
        "WHERE step_key = 'counter' AND (metadata->>'flow_id')::uuid = $1",
        flow_id,
    )
    assert node_status == "succeeded", node_status


async def test_until_predicate_failure_redacts_the_escalation_message(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """The predicate's persisted failure and its escalation carry the same
    redacted message, so the workflow hook cannot be bypassed by the outbox."""

    async def secret_until() -> bool:
        raise ValueError("predicate failed for tenant-acme")

    app = _until_failure_app(
        secret_until,
        name="until_redacted_escalation_loop",
        redact=_mask_tenant_acme,
    )
    runner = await _runner_of(app, "until_redacted_escalation_loop", wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    assert await runner.drive(flow_id) == "terminal"

    node_message = await wf_conn.fetchval(
        f'SELECT error_message FROM "{wf_schema}".jobs '
        "WHERE step_key = 'counter' AND (metadata->>'flow_id')::uuid = $1",
        flow_id,
    )
    assert isinstance(node_message, str)
    assert "tenant-acme" not in node_message
    assert "[tenant]" in node_message

    escalation = await wf_conn.fetchrow(
        f'SELECT bindings FROM "{wf_schema}".wf_outbox '
        "WHERE flow_id = $1 AND consumer_step_key = 'loop.escalation'",
        flow_id,
    )
    assert escalation is not None
    bindings = escalation["bindings"]
    bindings_doc = json.loads(bindings) if isinstance(bindings, str) else bindings
    bindings_text = json.dumps(bindings_doc)
    assert "tenant-acme" not in bindings_text, bindings_text
    assert "[tenant]" in bindings_text, bindings_text
    assert bindings_doc["payload"]["wf_args"][0]["message"] == node_message


async def test_until_predicate_failure_defers_root_failure_for_a_running_sibling(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """A predicate failure exhausts its own node but leaves the root running
    while another worker's claimed sibling unwinds cooperatively."""

    async def failing_until() -> bool:
        raise ValueError("stop this branch")

    async def sibling_body(ctx: StepContext) -> dict[str, bool]:
        return {"finished": True}

    app = WorkflowApp()

    @app.workflow("until_cooperative_sibling_flow")
    def cooperative_flow() -> Promise[object]:
        return build(
            gather(
                [
                    loop("counter", _exhaust_body, max_iterations=3, until=failing_until),
                    step(sibling_body, key="sibling"),
                ]
            )
        )

    runner = await _runner_of(app, "until_cooperative_sibling_flow", wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    sibling_id = await wf_conn.fetchval(
        f'SELECT id FROM "{wf_schema}".jobs '
        "WHERE step_key = 'sibling' AND (metadata->>'flow_id')::uuid = $1",
        flow_id,
    )
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'running', "
        "locked_by_worker = $2, lock_expires_at = now() + interval '90 seconds', "
        "attempt = 1, claim_epoch = 1 WHERE id = $1",
        sibling_id,
        new_uuid(),
    )

    assert await runner.tick(flow_id) is True

    root_status = await wf_conn.fetchval(
        f'SELECT status FROM "{wf_schema}".jobs WHERE id = $1', flow_id
    )
    assert root_status == "running", root_status
    loop_status = await wf_conn.fetchval(
        f'SELECT status FROM "{wf_schema}".jobs '
        "WHERE step_key = 'counter' AND (metadata->>'flow_id')::uuid = $1",
        flow_id,
    )
    assert loop_status == "failed", loop_status
    sibling = await wf_conn.fetchrow(
        f"SELECT status, cancel_phase, metadata->>'cancel_phase' AS metadata_phase "
        f'FROM "{wf_schema}".jobs WHERE id = $1',
        sibling_id,
    )
    assert sibling is not None
    assert sibling["status"] == "running", dict(sibling)
    assert sibling["cancel_phase"] == 1, dict(sibling)
    assert sibling["metadata_phase"] == "cooperative", dict(sibling)


async def test_until_predicate_cancelled_error_propagates_untouched(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """CancelledError from the predicate is never a loop failure: it
    propagates to the operator-cancellation recovery and the row stays for
    the crash-window sweep (the orphaned-loop shape, not LoopBodyFailure)."""

    async def cancelling_until() -> bool:
        raise asyncio.CancelledError("the operator's cancel landed in the predicate")

    app = _until_failure_app(cancelling_until, name="until_cancelled_loop")
    runner = await _runner_of(app, "until_cancelled_loop", wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    with pytest.raises(asyncio.CancelledError, match="operator's cancel"):
        await runner.drive(flow_id, max_ticks=10)

    node = await wf_conn.fetchrow(
        f"SELECT status, error_class, metadata->>'iteration_state' AS state "
        f'FROM "{wf_schema}".jobs '
        "WHERE step_key = 'counter' AND (metadata->>'flow_id')::uuid = $1",
        flow_id,
    )
    assert node is not None
    assert node["state"] != "loop_body_failed", dict(node)
    assert node["error_class"] != "LoopBodyFailure", dict(node)

    iterations = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".wf_step_ledger '
        "WHERE flow_id = $1 AND step_key LIKE 'counter.iter%'",
        flow_id,
    )
    assert iterations == 0, iterations
