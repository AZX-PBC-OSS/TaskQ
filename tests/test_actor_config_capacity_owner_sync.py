"""The capacity owner's sync pins (the code-deploy opt-in).

``sync_actor_config``'s UPSERT deliberately omits the capacity columns
from the ``DO UPDATE SET`` clause: an existing row's
``max_concurrent``/``max_pending``/``result_ttl`` survive every
subsequent boot (the operator-owns law). Consequence: for an actor whose
capacity terms ride the CODE — best-effort dampers riding
``max_concurrent`` — a changed literal deploys NOTHING after first
boot; editing code silently does nothing.

The opt-in is per-actor: ``@actor(capacity_owner="code")`` /
``@app.actor(capacity_owner="code")``. For code-owned actors the
upsert's SET clause INCLUDES the explicitly declared ``max_concurrent``
and ``result_ttl`` (the retry contract's own law, on the capacity axes);
``max_pending`` converges whenever it is explicitly declared, an omitted
(``UNSET``) ``max_concurrent`` or ``max_pending`` keeps the stored value,
and the queue stays operator-owned for both owners. With no code-owned
rows the statement is byte-identical to the operator's alone.

Pins here:
* a code-owned actor's capacity change deploys by code after first boot
  (real PG);
* an omitted ``max_concurrent`` preserves the operator-tuned stored cap
  instead of clearing it on every boot (real PG);
* a default actor's row is untouched by a code change (real PG);
* the seed INSERT path is unchanged (real PG);
* the declaration surface accepts and rejects the right shapes;
* the operator statement is byte-identical when code-owned rows ride
  along (the statement partition).
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from typing import Any

import asyncpg
import pytest
import structlog
import structlog.types
from pydantic import BaseModel

from taskq._ids import new_base62
from taskq._json import dumps_str, loads
from taskq.actor import actor
from taskq.actor_config import UNSET, ActorConfig, Unset, actor_config_from_ref
from taskq.actor_config_ops import set_actor_config_capacity
from taskq.exceptions import ActorConfigDriftList
from taskq.worker.startup import sync_actor_config


class _Payload(BaseModel):
    """The vanilla decorator pins' payload model (module level — the
    ref's hint resolution reads the module's namespace)."""

    doc_id: str


# ═══════════════════════════════════════════════════════════════════════════════
# The fake connection (test_actor_config_sync.py's own shape, local copy —
# cross-test-module imports of fakes are a collection-order fragility)
# ═══════════════════════════════════════════════════════════════════════════════


@dataclass
class FakeRecord:
    """A record-like object that supports dict-style key access."""

    _fields: dict[str, object] = field(default_factory=dict[str, object])

    def __getitem__(self, key: str) -> object:
        return self._fields[key]


class FakeAsyncpgConnection:
    """A test-double for ``asyncpg.Connection`` that records SELECT/UPSERT calls."""

    def __init__(self) -> None:
        self._select_rows: list[FakeRecord] = []
        self._transaction_count: int = 0
        self._fetch_calls: list[tuple[str, list[Any]]] = []
        self._execute_calls: list[tuple[str, list[Any]]] = []

    def set_select_rows(self, rows: list[FakeRecord]) -> None:
        self._select_rows = list(rows)

    async def fetch(self, query: str, *params: Any) -> list[FakeRecord]:
        self._fetch_calls.append((query, list(params)))
        if query.lstrip().startswith("INSERT"):
            # The upsert, whose RETURNING reports one row per registered
            # actor. Recorded in ``_execute_calls`` — that list is "the
            # upsert statements this boot ran". The created verdict comes
            # from the rows this fake was told already exist, the same
            # answer the real statement's ``OLD.actor IS NULL`` gives.
            self._execute_calls.append((query, list(params)))
            known = {row["actor"] for row in self._select_rows}
            return [
                FakeRecord({"created": actor not in known, "actor": actor}) for actor in params[0]
            ]
        return list(self._select_rows)

    async def execute(self, query: str, *params: Any) -> str:
        self._execute_calls.append((query, list(params)))
        return "OK"

    def transaction(self) -> FakeTransaction:
        return FakeTransaction(self)


class FakeTransaction:
    """Async context manager that records enter/exit."""

    def __init__(self, fake_conn: FakeAsyncpgConnection) -> None:
        self._conn = fake_conn
        self._entered = False

    async def __aenter__(self) -> FakeTransaction:
        self._conn._transaction_count += 1
        self._entered = True
        return self

    async def __aexit__(self, *args: object) -> None:
        if not self._entered:
            raise RuntimeError("transaction exited without entering")


def _make_record(
    actor: str,
    max_concurrent: int | None = None,
    max_pending: int | None = None,
    queue: str = "default",
    result_ttl: float | None = None,
    metadata: dict[str, object] | None = None,
    max_attempts: int = 3,
    retry_kind: str = "transient",
    default_priority: int | None = None,
    actor_tags: list[str] | None = None,
) -> FakeRecord:
    md = metadata if metadata is not None else {}
    return FakeRecord(
        {
            "actor": actor,
            "max_concurrent": max_concurrent,
            "max_pending": max_pending,
            "queue": queue,
            "result_ttl": result_ttl,
            "metadata": dumps_str(md),
            "max_attempts": max_attempts,
            "retry_kind": retry_kind,
            "default_priority": default_priority,
            "actor_tags": actor_tags,
        }
    )


def _make_config(
    actor: str,
    max_concurrent: int | Unset | None = None,
    max_pending: int | Unset | None = UNSET,
    queue: str = "default",
    result_ttl: float | None = None,
    metadata: dict[str, object] | None = None,
    capacity_owner: str = "operator",
    max_attempts: int = 3,
    retry_kind: str = "transient",
    default_priority: int | None = None,
    actor_tags: tuple[str, ...] | None = None,
) -> ActorConfig:
    return ActorConfig(
        actor=actor,
        max_concurrent=max_concurrent,
        max_pending=max_pending,
        queue=queue,
        result_ttl=result_ttl,
        metadata=metadata if metadata is not None else {},
        capacity_owner=capacity_owner,
        max_attempts=max_attempts,
        retry_kind=retry_kind,
        default_priority=default_priority,
        actor_tags=actor_tags,
    )


# ═══════════════════════════════════════════════════════════════════════════════
# Unit-tier: the statement partition (fake connection)
# ═══════════════════════════════════════════════════════════════════════════════


@pytest.mark.asyncio
async def test_omitted_max_concurrent_skips_drift_log_for_both_owners(
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """Omitting ``max_concurrent`` (``UNSET``) is not a divergence against a
    stored numeric cap: no ``actor-config-capacity-code-change`` for a
    code-owned actor and no ``actor-config-capacity-override`` for an
    operator-owned one. Declaring ``None`` explicitly IS the divergence, and
    the deploy announces itself."""
    fake_conn = FakeAsyncpgConnection()
    fake_conn.set_select_rows(
        [
            _make_record("op_actor", max_concurrent=5, queue="default"),
            _make_record("code_actor", max_concurrent=5, queue="default"),
            _make_record("op_cleared", max_concurrent=5, queue="default"),
            _make_record("code_cleared", max_concurrent=5, queue="default"),
        ]
    )

    await sync_actor_config(
        fake_conn,  # pyright: ignore[reportArgumentType]  # Why: unit-test double, see the sibling sync pins.
        [
            _make_config("op_actor", max_concurrent=UNSET, capacity_owner="operator"),
            _make_config("code_actor", max_concurrent=UNSET, capacity_owner="code"),
            _make_config("op_cleared", max_concurrent=None, capacity_owner="operator"),
            _make_config("code_cleared", max_concurrent=None, capacity_owner="code"),
        ],
    )

    change_events = {
        e["actor"] for e in structlog_capture if e["event"] == "actor-config-capacity-code-change"
    }
    override_events = {
        e["actor"] for e in structlog_capture if e["event"] == "actor-config-capacity-override"
    }
    assert change_events == {"code_cleared"}, (
        "an omitted cap preserves the stored value silently; an explicit None is the deploy"
    )
    assert override_events == {"op_cleared"}, (
        "an omitted cap never logs an override; an explicit None diverging from the stored "
        "value does"
    )


@pytest.mark.asyncio
async def test_a_mixed_code_owned_sync_runs_one_statement_per_declared_face() -> None:
    """The partition's write shape, count-shaped: the operator row and each
    distinct code-owned declaration face ride one statement apiece (five here:
    operator plus all four code-owned faces), never one statement per actor."""
    fake_conn = FakeAsyncpgConnection()
    fake_conn.set_select_rows(
        [
            _make_record(name, max_concurrent=5, queue="default")
            for name in ("op", "code_omitted", "code_mc", "code_mp", "code_both", "code_both_two")
        ]
    )

    await sync_actor_config(
        fake_conn,  # pyright: ignore[reportArgumentType]  # Why: unit-test double, see the sibling sync pins.
        [
            _make_config("op"),
            _make_config("code_omitted", max_concurrent=UNSET, capacity_owner="code"),
            _make_config("code_mc", max_concurrent=4, capacity_owner="code"),
            _make_config("code_mp", max_concurrent=UNSET, max_pending=20, capacity_owner="code"),
            _make_config("code_both", max_concurrent=4, max_pending=20, capacity_owner="code"),
            _make_config("code_both_two", max_concurrent=6, max_pending=30, capacity_owner="code"),
        ],
    )

    assert len(fake_conn._execute_calls) == 5


@pytest.mark.asyncio
async def test_the_default_sync_keeps_its_single_operator_statement() -> None:
    """The write-shape law, count-shaped: a sync with no code-owned
    rows runs EXACTLY one upsert (one statement per sync — the boot's
    write amplification stays at one). The statement's OUTCOME (the
    stored capacity and queue surviving a changed literal) is the
    real-PG pins' law below."""
    fake_conn = FakeAsyncpgConnection()
    fake_conn.set_select_rows([_make_record("X", max_concurrent=5, queue="default")])

    await sync_actor_config(
        fake_conn,  # pyright: ignore[reportArgumentType]  # Why: FakeAsyncpgConnection is a unit-test double; real asyncpg.Connection subtyping would require protocol-level mocking.
        [_make_config("X", max_concurrent=3)],
    )

    assert len(fake_conn._execute_calls) == 1


# ═══════════════════════════════════════════════════════════════════════════════
# Unit-tier: the events (the deploy is visible, never silent)
# ═══════════════════════════════════════════════════════════════════════════════


@pytest.mark.asyncio
async def test_code_owned_capacity_divergence_logs_the_code_change_event(
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """A code-owned actor's stored/registered capacity mismatch logs
    ``actor-config-capacity-code-change`` (WARNING) for every explicitly
    declared capacity field, including ``max_pending``."""
    fake_conn = FakeAsyncpgConnection()
    fake_conn.set_select_rows(
        [_make_record("X", max_concurrent=5, max_pending=100, queue="default")]
    )

    await sync_actor_config(
        fake_conn,  # pyright: ignore[reportArgumentType]  # Why: unit-test double, see the sibling sync pins.
        [
            _make_config(
                "X",
                max_concurrent=7,
                max_pending=200,
                result_ttl=120.0,
                capacity_owner="code",
            )
        ],
    )

    change_events = [
        e for e in structlog_capture if e["event"] == "actor-config-capacity-code-change"
    ]
    code_fields = {e["field"] for e in change_events}
    assert code_fields == {"max_concurrent", "max_pending", "result_ttl"}, (
        "every explicitly declared code-owned capacity field must announce its deploy"
    )
    override_events = [
        e for e in structlog_capture if e["event"] == "actor-config-capacity-override"
    ]
    assert not override_events


@pytest.mark.asyncio
async def test_omitted_max_pending_skips_drift_log_for_both_owners(
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """Omitting ``max_pending`` (``UNSET``) emits neither a code-change nor an
    override drift log against a stored numeric ``max_pending``."""
    fake_conn = FakeAsyncpgConnection()
    fake_conn.set_select_rows(
        [
            _make_record("op_actor", max_concurrent=5, max_pending=100, queue="default"),
            _make_record("code_actor", max_concurrent=5, max_pending=100, queue="default"),
        ]
    )

    await sync_actor_config(
        fake_conn,  # pyright: ignore[reportArgumentType]  # Why: unit-test double, see the sibling sync pins.
        [
            _make_config(
                "op_actor", max_concurrent=5, max_pending=UNSET, capacity_owner="operator"
            ),
            _make_config("code_actor", max_concurrent=5, max_pending=UNSET, capacity_owner="code"),
        ],
    )

    assert not [e for e in structlog_capture if e["event"] == "actor-config-capacity-code-change"]
    assert not [e for e in structlog_capture if e["event"] == "actor-config-capacity-override"]


@pytest.mark.asyncio
async def test_default_capacity_divergence_keeps_the_override_log(
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """The regression guard: a DEFAULT actor's capacity mismatch is
    exactly today's INFO override event — the code-change warning must
    never fire for it (the operator-owns law holds, byte-identically)."""
    fake_conn = FakeAsyncpgConnection()
    fake_conn.set_select_rows([_make_record("X", max_concurrent=5, queue="default")])

    await sync_actor_config(
        fake_conn,  # pyright: ignore[reportArgumentType]  # Why: unit-test double, see the sibling sync pins.
        [_make_config("X", max_concurrent=3)],
    )

    assert not [
        e for e in structlog_capture if e["event"] == "actor-config-capacity-code-change"
    ], "a default actor's divergence is never a code deploy"
    override_events = [
        e for e in structlog_capture if e["event"] == "actor-config-capacity-override"
    ]
    assert {e["field"] for e in override_events} == {"max_concurrent"}


@pytest.mark.asyncio
async def test_code_owned_drift_never_raises_and_metadata_law_unchanged() -> None:
    """The code-owned opt-in does not touch the DRIFT families: metadata
    still raises (structural), and a code-owned row's capacity mismatch
    is never an ``ActorConfigDriftList``."""
    fake_conn = FakeAsyncpgConnection()
    fake_conn.set_select_rows(
        [_make_record("X", max_concurrent=5, queue="default", metadata={"env": "prod"})]
    )

    with pytest.raises(ActorConfigDriftList):
        await sync_actor_config(
            fake_conn,  # pyright: ignore[reportArgumentType]  # Why: unit-test double, see the sibling sync pins.
            [
                _make_config(
                    "X",
                    max_concurrent=7,
                    capacity_owner="code",
                    metadata={"env": "staging"},
                )
            ],
        )


# ═══════════════════════════════════════════════════════════════════════════════
# The declaration surfaces (accepts and rejects the right shapes)
# ═══════════════════════════════════════════════════════════════════════════════


def test_the_vanilla_surface_accepts_the_owner_names() -> None:
    """``@actor(capacity_owner=...)`` accepts exactly the two owner names
    and carries them on the ref."""

    @actor(capacity_owner="code")
    async def code_owned(payload: _Payload) -> str:
        return payload.doc_id  # pragma: no cover - the pin drives the declaration

    assert code_owned.capacity_owner == "code"

    @actor()
    async def default_owned(payload: _Payload) -> str:
        return payload.doc_id  # pragma: no cover

    assert default_owned.capacity_owner == "operator"


@pytest.mark.parametrize("bad", ["fleet", "CODE", "operator ", "", None, True, 5])
def test_the_vanilla_surface_rejects_the_wrong_shapes(bad: object) -> None:
    """Anything but the two owner names is the refused declaration —
    ``ValueError`` at the decoration site, never a silent anything."""
    with pytest.raises(ValueError, match="capacity_owner"):

        @actor(capacity_owner=bad)  # type: ignore[arg-type]  # Why: the refused shapes are the pin's subject — the checker's own refusal and the runtime door agree.
        async def refused(payload: _Payload) -> str:
            return payload.doc_id  # pragma: no cover


def test_the_wf_surface_accepts_and_rejects_the_owner_shapes() -> None:
    """``@app.actor(capacity_owner=...)``: the same door, the wf face —
    the two owner names accepted, anything else refused."""
    from pydantic import BaseModel

    from taskq.workflows import StepContext, WorkflowApp

    class Ingest(BaseModel):
        doc_id: str

    app = WorkflowApp()

    @app.actor(capacity_owner="code", max_concurrent=4)
    async def code_owned(ctx: StepContext, params: Ingest) -> str:
        return params.doc_id  # pragma: no cover - the runner drives real bodies

    assert code_owned.capacity_owner == "code"


@pytest.mark.parametrize("bad", ["fleet", "CODE", "operator ", "", None, True, 5])
def test_the_wf_surface_rejects_the_wrong_shapes(bad: object) -> None:
    """The wf face's reject parametrization (the review's 4a): the same
    seven bad shapes the vanilla surface pins — every one is the refused
    declaration at the wf decorator, never a silent anything."""
    from pydantic import BaseModel

    from taskq.workflows import StepContext, WorkflowApp

    class Ingest(BaseModel):
        doc_id: str

    app = WorkflowApp()
    with pytest.raises(ValueError, match="capacity_owner"):

        @app.actor(capacity_owner=bad)  # type: ignore[arg-type]  # Why: the refused shapes are the pin's subject.
        async def refused(ctx: StepContext, params: Ingest) -> str:
            return params.doc_id  # pragma: no cover


# ═══════════════════════════════════════════════════════════════════════════════
# The projection carries the declaration (the wf face's ride)
# ═══════════════════════════════════════════════════════════════════════════════


def test_the_projection_carries_the_code_owner_without_declaring_defaults() -> None:
    """The wf face carries its capacity owner while its synthetic carrier
    leaves actor defaults undeclared, so its sync cannot erase stored values."""
    from pydantic import BaseModel

    from taskq.workflows import Promise, StepContext, WorkflowApp, build, step
    from taskq.workflows._worker_execution import project_workflow_actor_configs

    class Ingest(BaseModel):
        doc_id: str

    class Report(BaseModel):
        ref: str

    app = WorkflowApp()

    @app.actor(capacity_owner="code", max_concurrent=4, result_ttl=120.0)
    async def capped(ctx: StepContext, params: Ingest) -> Report:
        return Report(ref=params.doc_id)  # pragma: no cover - the runner drives real bodies

    @app.actor()
    async def bare(ctx: StepContext, params: Ingest) -> Report:
        return Report(ref=params.doc_id)  # pragma: no cover

    @app.workflow("code-owner-flow")
    def code_owner_flow() -> Promise[object]:
        one = step(capped, Ingest(doc_id="d"), key="one", actor="wf-code")
        two = step(bare, one, key="two", actor="wf-bare")
        return build(two)

    rows = {c.actor: c for c in project_workflow_actor_configs()}
    assert rows["wf-code"].capacity_owner == "code"
    assert rows["wf-code"].max_concurrent == 4
    assert rows["wf-code"].max_pending is UNSET
    assert rows["wf-code"].result_ttl == 120.0
    assert rows["wf-bare"].capacity_owner == "operator", (
        "a cohort with no owner declaration projects the default — the operator-owns law, unchanged"
    )
    assert rows["wf-bare"].max_pending is UNSET
    for config in rows.values():
        assert config.default_priority is None
        assert config.actor_tags is None


def test_the_code_owner_participates_in_the_one_cap_law() -> None:
    """The owner declaration is a CAPACITY TERM: two healthy declarations
    fighting over one actor's terms — differing owners included — is the
    refused drift (the across-workflows arm), never a silent skip."""
    from pydantic import BaseModel

    from taskq.workflows import Promise, StepContext, WorkflowApp, build, step
    from taskq.workflows._worker_execution import (
        WorkflowActorCapacityConflictError,
        project_workflow_actor_configs,
    )

    class Ingest(BaseModel):
        doc_id: str

    class Report(BaseModel):
        ref: str

    app_one = WorkflowApp()

    @app_one.actor(capacity_owner="code", max_concurrent=4)
    async def handle_one(ctx: StepContext, params: Ingest) -> Report:
        return Report(ref=params.doc_id)  # pragma: no cover

    @app_one.workflow("owner-flow-one")
    def owner_flow_one() -> Promise[object]:
        return build(step(handle_one, Ingest(doc_id="d"), key="one", actor="wf-shared"))

    app_two = WorkflowApp()

    @app_two.actor(max_concurrent=4)
    async def handle_two(ctx: StepContext, params: Ingest) -> Report:
        return Report(ref=params.doc_id)  # pragma: no cover

    @app_two.workflow("owner-flow-two")
    def owner_flow_two() -> Promise[object]:
        return build(step(handle_two, Ingest(doc_id="d"), key="two", actor="wf-shared"))

    with pytest.raises(WorkflowActorCapacityConflictError, match="capacity_owner"):
        project_workflow_actor_configs()


# ═══════════════════════════════════════════════════════════════════════════════
# Integration-tier (real PG via pg_conn)
# ═══════════════════════════════════════════════════════════════════════════════


async def _ensure_schema(conn: asyncpg.Connection, schema: str) -> None:
    """The schema via the SHIPPED migrations — the house pattern (a
    fresh schema + ``apply_pending``), never a hand-rolled shadow DDL:
    a second copy of the table's DDL drifts from the migrations the
    moment either side moves."""
    from taskq.migrate import apply_pending

    await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
    await apply_pending(conn, schema=schema)


async def _read_row(conn: asyncpg.Connection, schema: str, actor: str) -> dict[str, object]:
    row = await conn.fetchrow(
        f"SELECT actor, max_concurrent, max_pending, queue, result_ttl, "  # noqa: S608  # Why: the schema identifier is the fixture's own (module_pg_schema); asyncpg cannot bind identifiers.
        f"metadata, max_attempts, retry_kind, default_priority, actor_tags "
        f'FROM "{schema}".actor_config WHERE actor = $1',
        actor,
    )
    assert row is not None, f"the row for {actor!r} must exist"
    record = dict(row)
    record["metadata"] = loads(record["metadata"])
    return record


@pytest.mark.asyncio
@pytest.mark.integration
async def test_code_owned_capacity_change_deploys_after_first_boot(
    pg_conn: asyncpg.Connection,
) -> None:
    """The core pin: a code-owned actor's capacity change
    deploys by code after first boot. Boot 1 seeds the row from the
    literal; boot 2 carries a CHANGED literal — the stored row READS the
    new values. A set-clause-less upsert leaves the row at boot 1's values
    forever: editing code silently did nothing."""
    schema = f"tacs_{new_base62()}".lower()
    await _ensure_schema(pg_conn, schema)

    boot_one = [_make_config("damper", max_concurrent=2, result_ttl=60.0, capacity_owner="code")]
    await sync_actor_config(pg_conn, boot_one, schema=schema)
    seeded = await _read_row(pg_conn, schema, "damper")
    assert seeded["max_concurrent"] == 2
    assert seeded["result_ttl"] == 60.0

    boot_two = [_make_config("damper", max_concurrent=8, result_ttl=300.0, capacity_owner="code")]
    await sync_actor_config(pg_conn, boot_two, schema=schema)
    deployed = await _read_row(pg_conn, schema, "damper")
    assert deployed["max_concurrent"] == 8, (
        "the code-owned actor's max_concurrent change deploys by code — the "
        "upsert's SET clause rewrites it from the literal on every boot"
    )
    assert deployed["result_ttl"] == 300.0, "result_ttl deploys with it"


@pytest.mark.asyncio
@pytest.mark.integration
async def test_default_actor_row_is_untouched_by_a_code_change(
    pg_conn: asyncpg.Connection,
) -> None:
    """The operator-owns law (byte-identity, real PG): a DEFAULT actor's
    row survives a changed literal untouched — boot 2's upsert cannot
    flip it back, exactly the pre-opt-in behavior. An explicit
    ``max_concurrent=None`` is a declaration too, and an operator-owned row
    still ignores it."""
    schema = f"tacs_{new_base62()}".lower()
    await _ensure_schema(pg_conn, schema)

    boot_one = [_make_config("operator", max_concurrent=2, result_ttl=60.0)]
    await sync_actor_config(pg_conn, boot_one, schema=schema)

    boot_two = [_make_config("operator", max_concurrent=9, result_ttl=900.0)]
    await sync_actor_config(pg_conn, boot_two, schema=schema)
    stored = await _read_row(pg_conn, schema, "operator")
    assert stored["max_concurrent"] == 2, "the stored value wins on every conflict"
    assert stored["result_ttl"] == 60.0

    boot_three = [_make_config("operator", max_concurrent=None)]
    await sync_actor_config(pg_conn, boot_three, schema=schema)
    stored = await _read_row(pg_conn, schema, "operator")
    assert stored["max_concurrent"] == 2, (
        "an explicit max_concurrent=None neither clears nor writes an operator-owned column"
    )


@pytest.mark.asyncio
@pytest.mark.integration
async def test_the_seed_insert_path_is_unchanged(pg_conn: asyncpg.Connection) -> None:
    """A code-owned actor's first sync seeds every column from the
    literal — the same INSERT list, the same seed-only shape as the
    default actor's. And a convergence boot (same literal) leaves the
    row untouched-and-equal."""
    schema = f"tacs_{new_base62()}".lower()
    await _ensure_schema(pg_conn, schema)

    first = [
        _make_config(
            "seeded",
            max_concurrent=3,
            max_pending=50,
            queue="gpu",
            result_ttl=45.0,
            capacity_owner="code",
        )
    ]
    await sync_actor_config(pg_conn, first, schema=schema)
    row = await _read_row(pg_conn, schema, "seeded")
    assert row["max_concurrent"] == 3
    assert row["max_pending"] == 50
    assert row["queue"] == "gpu"
    assert row["result_ttl"] == 45.0

    # The seed is the default actor's seed too: a default actor's first
    # boot seeds identically (one law, one INSERT list).
    await sync_actor_config(
        pg_conn,
        [_make_config("vanilla", max_concurrent=3, max_pending=50, queue="gpu", result_ttl=45.0)],
        schema=schema,
    )
    vanilla = await _read_row(pg_conn, schema, "vanilla")
    assert {k: v for k, v in vanilla.items() if k != "actor"} == {
        k: v for k, v in row.items() if k != "actor"
    }, "the seed INSERT path is owner-blind"


@pytest.mark.asyncio
@pytest.mark.integration
async def test_code_owned_queue_stays_operator_owned_while_max_pending_converges(
    pg_conn: asyncpg.Connection,
) -> None:
    """On real PG under ``capacity_owner='code'``:

    * ``queue`` remains operator-owned (the move-queue law);
    * explicit numeric ``max_pending`` converges on boot;
    * omitted ``max_pending`` (``UNSET``) preserves the stored value;
    * explicit ``max_pending=None`` clears the stored value to SQL ``NULL``.
    """
    schema = f"tacs_{new_base62()}".lower()
    await _ensure_schema(pg_conn, schema)

    @actor(name="both", max_concurrent=2, max_pending=30, queue="default", capacity_owner="code")
    async def _boot_one(payload: _Payload) -> None:
        del payload

    await sync_actor_config(pg_conn, [actor_config_from_ref(_boot_one)], schema=schema)
    assert (await _read_row(pg_conn, schema, "both"))["max_pending"] == 30

    # Explicit numeric max_pending converges; queue change does NOT overwrite stored queue.
    @actor(name="both", max_concurrent=2, max_pending=99, queue="critical", capacity_owner="code")
    async def _boot_two(payload: _Payload) -> None:
        del payload

    await sync_actor_config(pg_conn, [actor_config_from_ref(_boot_two)], schema=schema)
    stored = await _read_row(pg_conn, schema, "both")
    assert stored["queue"] == "default", "the queue assignment is never code-owned"
    assert stored["max_pending"] == 99, "explicit max_pending converges under capacity_owner='code'"
    assert stored["max_concurrent"] == 2

    # Omitted max_pending (UNSET) preserves stored max_pending=99.
    @actor(name="both", max_concurrent=4, queue="default", capacity_owner="code")
    async def _boot_three(payload: _Payload) -> None:
        del payload

    await sync_actor_config(pg_conn, [actor_config_from_ref(_boot_three)], schema=schema)
    stored = await _read_row(pg_conn, schema, "both")
    assert stored["max_concurrent"] == 4
    assert stored["max_pending"] == 99, "omitted max_pending (UNSET) must preserve stored cap"

    # Explicit max_pending=None clears stored max_pending to SQL NULL.
    @actor(name="both", max_concurrent=4, max_pending=None, queue="default", capacity_owner="code")
    async def _boot_four(payload: _Payload) -> None:
        del payload

    await sync_actor_config(pg_conn, [actor_config_from_ref(_boot_four)], schema=schema)
    stored = await _read_row(pg_conn, schema, "both")
    assert stored["max_pending"] is None, "explicit max_pending=None must clear to SQL NULL"


@pytest.mark.asyncio
@pytest.mark.integration
async def test_the_conflict_arm_deploys_the_code_families_and_keeps_the_operators(
    pg_conn: asyncpg.Connection,
) -> None:
    """The conflict arm's OUTCOME across every family and both ownership faces:

    * the queue assignment keeps the STORED value for both owners;
    * ``max_pending`` follows the row's owner when explicitly declared (stored
      for ``operator``, rewritten for ``code``);
    * the retry contract (``max_attempts`` + ``retry_kind``) rewrites from the
      literal on every boot for both owners;
    * metadata rewrites under ``force=True``;
    * ``max_concurrent`` and ``result_ttl`` follow the row's owner.
    """
    schema = f"tacs_{new_base62()}".lower()
    await _ensure_schema(pg_conn, schema)

    boot_one = [
        _make_config(
            "operator",
            max_concurrent=2,
            max_pending=30,
            queue="default",
            result_ttl=60.0,
            metadata={"env": "prod"},
        ),
        _make_config(
            "code",
            max_concurrent=2,
            max_pending=30,
            queue="default",
            result_ttl=60.0,
            capacity_owner="code",
            metadata={"env": "prod"},
        ),
    ]
    await sync_actor_config(pg_conn, boot_one, schema=schema)

    boot_two = [
        _make_config(
            "operator",
            max_concurrent=2,
            max_pending=99,
            queue="critical",
            result_ttl=60.0,
            metadata={"env": "staging"},
            max_attempts=7,
            retry_kind="indefinite",
        ),
        _make_config(
            "code",
            max_concurrent=8,
            max_pending=99,
            queue="critical",
            result_ttl=300.0,
            capacity_owner="code",
            metadata={"env": "staging"},
            max_attempts=7,
            retry_kind="indefinite",
        ),
    ]
    await sync_actor_config(pg_conn, boot_two, schema=schema, force=True)

    for row_actor, owned_mc, owned_mp, owned_ttl in (
        ("operator", 2, 30, 60.0),
        ("code", 8, 99, 300.0),
    ):
        row = await _read_row(pg_conn, schema, row_actor)
        assert row["queue"] == "default", (
            f"{row_actor}: the stored queue survives the changed literal (the move-queue law)"
        )
        assert row["max_pending"] == owned_mp, (
            f"{row_actor}: max_pending follows the row's owner when explicitly declared"
        )
        assert row["max_attempts"] == 7, (
            f"{row_actor}: the retry contract rewrites from the literal on every boot"
        )
        assert row["retry_kind"] == "indefinite"
        assert row["metadata"] == {"env": "staging"}, (
            f"{row_actor}: force=True overwrites the stored metadata from the registered value"
        )
        assert row["max_concurrent"] == owned_mc, (
            f"{row_actor}: the capacity column follows the row's owner"
        )
        assert row["result_ttl"] == owned_ttl


# ═══════════════════════════════════════════════════════════════════════════════
# The converged boot's quiet — the deploy's outcome, read off the rows
# ═══════════════════════════════════════════════════════════════════════════════


@pytest.mark.asyncio
async def test_converged_code_owned_boot_is_quiet(
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """The review's 4(b): a CONVERGED code-owned boot (the stored row
    already reads the literal) emits no ``actor-config-capacity-code-change``
    event — the deploy warning is DIVERGENCE-GATED (it announces a change,
    and a converged boot changes nothing). A boot that warned on every
    converge would be noise about nothing."""
    fake_conn = FakeAsyncpgConnection()
    fake_conn.set_select_rows(
        [_make_record("X", max_concurrent=7, result_ttl=120.0, queue="default")]
    )

    await sync_actor_config(
        fake_conn,  # pyright: ignore[reportArgumentType]  # Why: unit-test double, see the sibling sync pins.
        [_make_config("X", max_concurrent=7, result_ttl=120.0, capacity_owner="code")],
    )

    assert not [
        e for e in structlog_capture if e["event"] == "actor-config-capacity-code-change"
    ], "a converged code-owned boot is quiet — the warning is divergence-gated"
    assert not [e for e in structlog_capture if e["event"] == "actor-config-capacity-override"], (
        "and it is not an operator override either"
    )


@pytest.mark.asyncio
@pytest.mark.integration
async def test_code_owned_uncapping_deploys_null_and_warns(
    pg_conn: asyncpg.Connection,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """The NULL-out: a code-owned actor whose literal UNCAPS (a numeric cap
    to an explicit ``None``) deploys the NULL (an explicitly declared
    ``max_concurrent`` is assigned by the code-owned SET clause), and the
    deploy announces itself: the ``actor-config-capacity-code-change``
    warning carrying ``registered=None`` against the STORED old value, one
    event per field. A cap-blind sync leaves the stored cap at its
    first-registration value forever: un-capping by code silently did
    nothing."""
    schema = f"tacs_{new_base62()}".lower()
    await _ensure_schema(pg_conn, schema)

    boot_one = [_make_config("uncap", max_concurrent=2, result_ttl=60.0, capacity_owner="code")]
    await sync_actor_config(pg_conn, boot_one, schema=schema)
    seeded = await _read_row(pg_conn, schema, "uncap")
    assert seeded["max_concurrent"] == 2
    assert seeded["result_ttl"] == 60.0

    boot_two = [_make_config("uncap", max_concurrent=None, result_ttl=None, capacity_owner="code")]
    await sync_actor_config(pg_conn, boot_two, schema=schema)
    uncapped = await _read_row(pg_conn, schema, "uncap")
    assert uncapped["max_concurrent"] is None, (
        "the code-owned un-cap deploys: an explicitly declared max_concurrent "
        "is assigned by the SET clause"
    )
    assert uncapped["result_ttl"] is None

    change_events = [
        e for e in structlog_capture if e["event"] == "actor-config-capacity-code-change"
    ]
    announcement = {e["field"]: (e["registered"], e["stored"]) for e in change_events}
    assert announcement == {
        "max_concurrent": (None, 2),
        "result_ttl": (None, 60.0),
    }, "each un-capped field's deploy announces registered=None against the stored old value"


@pytest.mark.asyncio
@pytest.mark.integration
async def test_an_omitted_max_concurrent_leaves_the_operator_tuned_cap_alone(
    pg_conn: asyncpg.Connection,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """The regression this tri-state exists for: a code-owned worker that
    does not declare ``max_concurrent`` must not clear an operator-tuned
    stored cap to SQL ``NULL`` on every boot, and must not claim a
    divergence it never declared. Re-syncing with the same omitted literal
    after the operator's ``taskq actor-config set`` keeps the tuned cap."""
    schema = f"tacs_{new_base62()}".lower()
    await _ensure_schema(pg_conn, schema)

    @actor(name="untouched", max_concurrent=2, capacity_owner="code")
    async def _boot_one(payload: _Payload) -> None:
        del payload

    await sync_actor_config(pg_conn, [actor_config_from_ref(_boot_one)], schema=schema)
    tuned = await set_actor_config_capacity(pg_conn, "untouched", max_concurrent=7, schema=schema)
    assert tuned is not None and tuned.max_concurrent == 7

    @actor(name="untouched", capacity_owner="code")
    async def _boot_two(payload: _Payload) -> None:
        del payload

    # The declaration omits the cap entirely: UNSET (not an explicit None).
    assert isinstance(_boot_two.declared_max_concurrent, Unset)
    await sync_actor_config(pg_conn, [actor_config_from_ref(_boot_two)], schema=schema)

    stored = await _read_row(pg_conn, schema, "untouched")
    assert stored["max_concurrent"] == 7, (
        "an omitted max_concurrent preserves the operator-tuned stored cap instead of "
        "clearing it to NULL on every boot"
    )
    assert not [
        e for e in structlog_capture if e["event"] == "actor-config-capacity-code-change"
    ], "an omitted cap changes nothing, so it announces nothing"
    assert not [e for e in structlog_capture if e["event"] == "actor-config-capacity-override"], (
        "an omitted cap is not a declared override either"
    )


@pytest.mark.asyncio
@pytest.mark.integration
async def test_each_declared_capacity_face_converges_only_what_it_declares(
    pg_conn: asyncpg.Connection,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """The four ``(max_concurrent, max_pending)`` declaration states under
    ``capacity_owner="code"``, each against a row an operator has since
    tuned by hand: an omitted column keeps the stored value, an explicit
    ``N`` writes ``N``, an explicit ``None`` clears the column to SQL
    ``NULL``. Only the columns a face declares announce a change."""
    schema = f"tacs_{new_base62()}".lower()
    await _ensure_schema(pg_conn, schema)

    faces: dict[str, tuple[int | Unset | None, int | Unset | None]] = {
        "both_omitted": (UNSET, UNSET),
        "mc_declared": (6, UNSET),
        "mp_declared": (UNSET, 400),
        "both_declared": (None, None),
    }
    await sync_actor_config(
        pg_conn,
        [
            _make_config(name, max_concurrent=1, max_pending=10, capacity_owner="code")
            for name in faces
        ],
        schema=schema,
    )
    for name in faces:
        tuned = await set_actor_config_capacity(
            pg_conn, name, max_concurrent=7, max_pending=99, schema=schema
        )
        assert tuned is not None

    await sync_actor_config(
        pg_conn,
        [
            _make_config(name, max_concurrent=mc, max_pending=mp, capacity_owner="code")
            for name, (mc, mp) in faces.items()
        ],
        schema=schema,
    )

    stored = {name: await _read_row(pg_conn, schema, name) for name in faces}
    observed = {name: (row["max_concurrent"], row["max_pending"]) for name, row in stored.items()}
    assert observed == {
        "both_omitted": (7, 99),
        "mc_declared": (6, 99),
        "mp_declared": (7, 400),
        "both_declared": (None, None),
    }

    announced = {
        (e["actor"], e["field"])
        for e in structlog_capture
        if e["event"] == "actor-config-capacity-code-change"
    }
    assert announced == {
        ("mc_declared", "max_concurrent"),
        ("mp_declared", "max_pending"),
        ("both_declared", "max_concurrent"),
        ("both_declared", "max_pending"),
    }, "only the columns a declaration sets may announce a deploy"


@pytest.mark.asyncio
@pytest.mark.integration
async def test_the_seed_insert_writes_null_for_an_undeclared_cap(
    pg_conn: asyncpg.Connection,
) -> None:
    """A first sync seeds SQL ``NULL`` whether the cap was omitted or
    explicitly cleared, and the declared integer otherwise. The INSERT list
    is owner-blind, so both owners seed the same way."""
    schema = f"tacs_{new_base62()}".lower()
    await _ensure_schema(pg_conn, schema)

    await sync_actor_config(
        pg_conn,
        [
            _make_config("omitted", max_concurrent=UNSET, capacity_owner="code"),
            _make_config("cleared", max_concurrent=None, capacity_owner="code"),
            _make_config("seeded", max_concurrent=4, capacity_owner="code"),
            _make_config("omitted_operator", max_concurrent=UNSET, capacity_owner="operator"),
        ],
        schema=schema,
    )

    assert (await _read_row(pg_conn, schema, "omitted"))["max_concurrent"] is None
    assert (await _read_row(pg_conn, schema, "cleared"))["max_concurrent"] is None
    assert (await _read_row(pg_conn, schema, "seeded"))["max_concurrent"] == 4
    assert (await _read_row(pg_conn, schema, "omitted_operator"))["max_concurrent"] is None


@pytest.mark.asyncio
async def test_sync_orders_statements_globally_by_actor_across_mixed_owners_and_faces() -> None:
    """Upsert runs execute in global ascending actor order (codepoint /
    ``COLLATE "C"``) while batching consecutive rows that share a statement,
    so concurrent rolling deploys lock rows in one total order and homogeneous
    runs stay batched."""
    fake_conn = FakeAsyncpgConnection()
    configs = [
        _make_config("d", max_concurrent=UNSET, capacity_owner="operator"),
        _make_config("b", max_concurrent=4, capacity_owner="code"),
        _make_config("a", max_concurrent=UNSET, max_pending=20, capacity_owner="code"),
        _make_config("c", max_concurrent=8, capacity_owner="operator"),
        _make_config("B", max_concurrent=2, capacity_owner="code"),
    ]
    fake_conn.set_select_rows([_make_record(cfg.actor) for cfg in configs])

    await sync_actor_config(
        fake_conn,  # pyright: ignore[reportArgumentType]  # Why: unit-test double, see the sibling sync pins.
        configs,
    )

    batches = [list(params[0]) for _sql, params in fake_conn._execute_calls]
    assert batches == [["B"], ["a"], ["b"], ["c", "d"]], (
        "actors must execute in strict codepoint order, with consecutive "
        "operator-owned actors batched into a single statement"
    )
    for sql, _params in fake_conn._execute_calls:
        assert 'ORDER BY actor COLLATE "C"' in sql


class _SynchronizedUpsertConn:
    """Proxy over a real ``asyncpg.Connection`` that synchronizes two concurrent
    ``sync_actor_config`` boots at their first upsert statement without
    replacing PostgreSQL execution or transaction semantics."""

    def __init__(
        self,
        conn: asyncpg.Connection,
        *,
        ready_for_upsert: asyncio.Event,
        peer_ready_for_upsert: asyncio.Event,
        first_upsert_done: asyncio.Event,
        proceed_to_second_upsert: asyncio.Event,
    ) -> None:
        self._conn = conn
        self._ready_for_upsert = ready_for_upsert
        self._peer_ready_for_upsert = peer_ready_for_upsert
        self._first_upsert_done = first_upsert_done
        self._proceed_to_second_upsert = proceed_to_second_upsert
        self._upsert_count = 0

    def transaction(self) -> Any:
        return self._conn.transaction()

    async def fetch(self, query: str, *args: object) -> list[asyncpg.Record]:
        if query.lstrip().startswith("INSERT"):
            self._upsert_count += 1
            if self._upsert_count == 1:
                self._ready_for_upsert.set()
                await self._peer_ready_for_upsert.wait()
                rows = await self._conn.fetch(query, *args)
                self._first_upsert_done.set()
                await self._proceed_to_second_upsert.wait()
                return rows
        return await self._conn.fetch(query, *args)


@pytest.mark.asyncio
@pytest.mark.integration
async def test_overlapping_boots_with_swapped_faces_commit_without_deadlock(
    pg_conn: asyncpg.Connection,
    settings: object,
) -> None:
    """Two workers booting concurrently during a mixed-version rolling deploy
    that swaps two actors across code-owned faces must acquire ``actor_config``
    row locks in one global ascending actor order, both commit cleanly without
    ``DeadlockDetectedError``, and converge both rows."""
    schema = f"tacs_{new_base62()}".lower()
    await _ensure_schema(pg_conn, schema)
    await sync_actor_config(
        pg_conn,
        [
            _make_config("x", max_concurrent=UNSET, max_pending=UNSET, capacity_owner="code"),
            _make_config("y", max_concurrent=UNSET, max_pending=UNSET, capacity_owner="code"),
        ],
        schema=schema,
    )

    dsn = str(settings.pg_dsn)  # pyright: ignore[reportAttributeAccessIssue]
    conn_old = await asyncpg.connect(dsn)
    conn_new = await asyncpg.connect(dsn)
    try:
        pid_old: int = await conn_old.fetchval("SELECT pg_backend_pid()")
        pid_new: int = await conn_new.fetchval("SELECT pg_backend_pid()")

        old_ready = asyncio.Event()
        new_ready = asyncio.Event()
        old_first_done = asyncio.Event()
        new_first_done = asyncio.Event()
        old_proceed = asyncio.Event()
        new_proceed = asyncio.Event()
        both_finished = asyncio.Event()

        old_proxy = _SynchronizedUpsertConn(
            conn_old,
            ready_for_upsert=old_ready,
            peer_ready_for_upsert=new_ready,
            first_upsert_done=old_first_done,
            proceed_to_second_upsert=old_proceed,
        )
        new_proxy = _SynchronizedUpsertConn(
            conn_new,
            ready_for_upsert=new_ready,
            peer_ready_for_upsert=old_ready,
            first_upsert_done=new_first_done,
            proceed_to_second_upsert=new_proceed,
        )

        async def _release_once_peer_progresses_or_waits(
            *,
            self_done: asyncio.Event,
            peer_done: asyncio.Event,
            peer_pid: int,
            release: asyncio.Event,
        ) -> None:
            await self_done.wait()
            while not release.is_set() and not both_finished.is_set():
                if peer_done.is_set():
                    release.set()
                    return
                waiting = await pg_conn.fetchval(
                    "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE pid = $1 AND NOT granted)",
                    peer_pid,
                )
                if waiting:
                    release.set()
                    return
                await asyncio.sleep(0.01)

        old_configs = [
            _make_config("x", max_concurrent=UNSET, max_pending=20, capacity_owner="code"),
            _make_config("y", max_concurrent=5, max_pending=UNSET, capacity_owner="code"),
        ]
        new_configs = [
            _make_config("x", max_concurrent=5, max_pending=UNSET, capacity_owner="code"),
            _make_config("y", max_concurrent=UNSET, max_pending=20, capacity_owner="code"),
        ]

        async with asyncio.timeout(20):
            watchers = [
                asyncio.create_task(
                    _release_once_peer_progresses_or_waits(
                        self_done=old_first_done,
                        peer_done=new_first_done,
                        peer_pid=pid_new,
                        release=old_proceed,
                    )
                ),
                asyncio.create_task(
                    _release_once_peer_progresses_or_waits(
                        self_done=new_first_done,
                        peer_done=old_first_done,
                        peer_pid=pid_old,
                        release=new_proceed,
                    )
                ),
            ]
            try:
                await asyncio.gather(
                    sync_actor_config(
                        old_proxy,  # pyright: ignore[reportArgumentType]  # Why: thin real-PG proxy implementing ConnLike.
                        old_configs,
                        schema=schema,
                    ),
                    sync_actor_config(
                        new_proxy,  # pyright: ignore[reportArgumentType]  # Why: thin real-PG proxy implementing ConnLike.
                        new_configs,
                        schema=schema,
                    ),
                )
            finally:
                both_finished.set()
                old_first_done.set()
                new_first_done.set()
                old_proceed.set()
                new_proceed.set()
                await asyncio.gather(*watchers, return_exceptions=True)
    finally:
        await conn_old.close()
        await conn_new.close()

    row_x = await _read_row(pg_conn, schema, "x")
    row_y = await _read_row(pg_conn, schema, "y")
    assert (row_x["max_concurrent"], row_x["max_pending"]) == (5, 20)
    assert (row_y["max_concurrent"], row_y["max_pending"]) == (5, 20)


@pytest.mark.asyncio
@pytest.mark.integration
@pytest.mark.parametrize("capacity_owner", ["operator", "code"])
async def test_declared_defaults_converge_under_either_capacity_owner(
    pg_conn: asyncpg.Connection,
    structlog_capture: list[structlog.types.EventDict],
    capacity_owner: str,
) -> None:
    """``capacity_owner`` governs the capacity columns only.

    The actor's declared priority and tags are code-owned on every boot for
    both owners: a changed literal rewrites the stored row and announces the
    change, including a change to an authoritative ``0`` or empty tag list.
    """
    schema = f"tacs_{new_base62()}".lower()
    await _ensure_schema(pg_conn, schema)

    await sync_actor_config(
        pg_conn,
        [
            _make_config(
                "defaults",
                capacity_owner=capacity_owner,
                default_priority=1,
                actor_tags=("first", "tenant:acme"),
            )
        ],
        schema=schema,
    )
    seeded = await _read_row(pg_conn, schema, "defaults")
    assert seeded["default_priority"] == 1
    assert seeded["actor_tags"] == ["first", "tenant:acme"]

    structlog_capture.clear()
    await sync_actor_config(
        pg_conn,
        [
            _make_config(
                "defaults", capacity_owner=capacity_owner, default_priority=0, actor_tags=()
            )
        ],
        schema=schema,
    )

    converged = await _read_row(pg_conn, schema, "defaults")
    assert converged["default_priority"] == 0
    assert converged["actor_tags"] == []
    changes = [
        event for event in structlog_capture if event["event"] == "actor-config-defaults-change"
    ]
    assert {event["field"] for event in changes} == {"default_priority", "actor_tags"}, (
        f"both changed defaults must be announced under capacity_owner={capacity_owner!r}; "
        f"got {changes!r}"
    )
