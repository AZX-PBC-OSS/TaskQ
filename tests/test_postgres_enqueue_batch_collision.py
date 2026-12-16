"""Integration tests for PostgresBackend ``enqueue_batch()`` collision resolution.

Tests the RETURNING + follow-up SELECT path when idempotency keys collide
during batch insertion, including the PostgreSQL 18 pop race: the holder a
member collided with is deleted and committed between the batch INSERT and the
follow-up read-back, so the read-back finds nothing for that member and the
batch re-inserts it once.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

import pytest

from taskq._ids import new_job_id, new_uuid
from taskq.backend._protocol import BatchRow, EnqueueArgs, IdempotencyKey
from taskq.backend._sql_templates import render
from taskq.exceptions import IdempotencyKeyActorMismatchError
from taskq.testing.fixtures import JobsApp

pytestmark = pytest.mark.integration


_IDEMP_KEY_1 = "idemp-key-collision-1"
_IDEMP_KEY_2 = "idemp-key-collision-2"
_IDEMP_KEY_3 = "idemp-key-collision-3"


def _make_args(
    *,
    actor: str = "test_actor",
    queue: str = "default",
    payload: dict[str, object] | None = None,
    idempotency_key: str | None = None,
) -> EnqueueArgs:
    return EnqueueArgs(
        id=new_job_id(),
        actor=actor,
        queue=queue,
        payload=payload or {"key": "value"},
        max_attempts=3,
        retry_kind="transient",
        scheduled_at=None,
        idempotency_key=IdempotencyKey(idempotency_key) if idempotency_key is not None else None,
    )


# ── First enqueue wins, second returns existing rows ───────────────────────


class TestFirstEnqueueWins:
    """When an idempotency key already exists, the second batch returns the
    the row already inserted."""

    async def test_second_batch_returns_original_row_with_existing_key(
        self, clean_jobs_app: JobsApp
    ) -> None:
        backend = clean_jobs_app.backend

        # First enqueue - inserts a new row
        args_a = _make_args(idempotency_key=_IDEMP_KEY_1)
        batch1 = await backend.enqueue_batch([args_a])
        assert len(batch1) == 1
        original = batch1[0]

        # Second enqueue with same key - should return existing row
        args_b = _make_args(idempotency_key=_IDEMP_KEY_1)
        batch2 = await backend.enqueue_batch([args_b])
        assert len(batch2) == 1
        collision = batch2[0]

        # The collision result should have the original job's id, not args_b's
        assert collision.id == original.id
        assert collision.idempotency_key == IdempotencyKey(_IDEMP_KEY_1)

    async def test_collision_row_has_original_data_not_second_requests(
        self, clean_jobs_app: JobsApp
    ) -> None:
        backend = clean_jobs_app.backend

        # First enqueue
        args_a = _make_args(
            actor="actor_a",
            idempotency_key=_IDEMP_KEY_2,
            payload={"first": True},
        )
        batch1 = await backend.enqueue_batch([args_a])
        original = batch1[0]

        # Second enqueue with a different payload, same actor and key (a
        # different actor is a refused cross-actor hit, not a dedup).
        args_b = _make_args(
            actor="actor_a",
            idempotency_key=_IDEMP_KEY_2,
            payload={"second": True},
        )
        batch2 = await backend.enqueue_batch([args_b])
        collision = batch2[0]

        # The collision should return the original data
        assert collision.id == original.id
        assert collision.payload == {"first": True}  # not {"second": True}


# ── Mixed new and collision ────────────────────────────────────────────────


class TestMixedNewAndCollision:
    """Batch with both new items and items whose keys already exist."""

    async def test_mixed_batch_returns_correct_order(self, clean_jobs_app: JobsApp) -> None:
        backend = clean_jobs_app.backend

        # Pre-populate one key
        pre_args = _make_args(
            actor="actor_a",
            idempotency_key=_IDEMP_KEY_1,
            payload={"pre": True},
        )
        pre_batch = await backend.enqueue_batch([pre_args])
        pre_row = pre_batch[0]

        # Now enqueue a batch: [collision, new, new]
        args_collision = _make_args(
            actor="actor_a",  # the stored key's actor: a same-actor hit dedups
            idempotency_key=_IDEMP_KEY_1,  # same key as pre
            payload={"should_be_ignored": True},
        )
        args_new_1 = _make_args(actor="actor_b", payload={"new_1": True})
        args_new_2 = _make_args(actor="actor_c", payload={"new_2": True})

        batch = await backend.enqueue_batch([args_collision, args_new_1, args_new_2])
        assert len(batch) == 3

        # First result: collision → original row's data
        assert batch[0].id == pre_row.id
        assert batch[0].actor == "actor_a"
        assert batch[0].payload == {"pre": True}

        # Second and third: new rows
        assert batch[1].id == args_new_1.id
        assert batch[1].actor == "actor_b"
        assert batch[1].payload == {"new_1": True}

        assert batch[2].id == args_new_2.id
        assert batch[2].actor == "actor_c"
        assert batch[2].payload == {"new_2": True}


# ── Multiple collisions in one batch ───────────────────────────────────────


class TestMultipleCollisions:
    """Batch where multiple items match existing idempotency keys."""

    async def test_two_collisions_three_new_in_original_order(
        self, clean_jobs_app: JobsApp
    ) -> None:
        backend = clean_jobs_app.backend

        # Pre-populate two keys
        pre_1 = _make_args(
            actor="pre_actor_1",
            idempotency_key=_IDEMP_KEY_1,
            payload={"pre": 1},
        )
        pre_2 = _make_args(
            actor="pre_actor_2",
            idempotency_key=_IDEMP_KEY_2,
            payload={"pre": 2},
        )
        pre_rows = await backend.enqueue_batch([pre_1, pre_2])
        pre_row_1 = pre_rows[0]
        pre_row_2 = pre_rows[1]

        # Batch of 5: [new_A, collision_1, new_B, collision_2, new_C]
        args = [
            _make_args(actor="new_A", payload={"idx": 0}),
            _make_args(
                actor="pre_actor_1",
                idempotency_key=_IDEMP_KEY_1,
                payload={"should_ignore": True},
            ),
            _make_args(actor="new_B", payload={"idx": 2}),
            _make_args(
                actor="pre_actor_2",
                idempotency_key=_IDEMP_KEY_2,
                payload={"should_ignore": True},
            ),
            _make_args(actor="new_C", payload={"idx": 4}),
        ]

        result = await backend.enqueue_batch(args)
        assert len(result) == 5

        # Index 0: new_A
        assert result[0].id == args[0].id
        assert result[0].actor == "new_A"

        # Index 1: collision_1 → returns pre_row_1 data
        assert result[1].id == pre_row_1.id
        assert result[1].actor == "pre_actor_1"
        assert result[1].payload == {"pre": 1}

        # Index 2: new_B
        assert result[2].id == args[2].id
        assert result[2].actor == "new_B"

        # Index 3: collision_2 → returns pre_row_2 data
        assert result[3].id == pre_row_2.id
        assert result[3].actor == "pre_actor_2"
        assert result[3].payload == {"pre": 2}

        # Index 4: new_C
        assert result[4].id == args[4].id
        assert result[4].actor == "new_C"

    async def test_collision_items_without_idempotency_key_not_treated_as_collision(
        self, clean_jobs_app: JobsApp
    ) -> None:
        """Items without an idempotency key should always be inserted fresh,
        even if another item in the same batch has a matching actor."""
        backend = clean_jobs_app.backend

        # First batch: create a row with an idempotency key
        args_with_key = _make_args(
            actor="actor_a",
            idempotency_key=_IDEMP_KEY_1,
            payload={"with_key": True},
        )
        pre_rows = await backend.enqueue_batch([args_with_key])
        pre_row = pre_rows[0]

        # Second batch: mixed - same key (collision) and a new item without key
        args_collision = _make_args(
            actor="actor_a",
            idempotency_key=_IDEMP_KEY_1,
        )
        args_no_key = _make_args(
            actor="actor_no_key",
            idempotency_key=None,  # explicitly no key
        )

        batch = await backend.enqueue_batch([args_collision, args_no_key])
        assert len(batch) == 2

        # Index 0: collision → original row
        assert batch[0].id == pre_row.id
        assert batch[0].payload == {"with_key": True}

        # Index 1: new row (no key, so always new)
        assert batch[1].id == args_no_key.id
        assert batch[1].actor == "actor_no_key"


# ── No collisions ──────────────────────────────────────────────────────────


class TestNoCollisions:
    """When all items have unique (or absent) idempotency keys, all get new rows."""

    async def test_all_unique_keys_all_new_rows(self, clean_jobs_app: JobsApp) -> None:
        backend = clean_jobs_app.backend

        args_list = [
            _make_args(
                actor="actor_a",
                idempotency_key="unique-key-a",
                payload={"a": 1},
            ),
            _make_args(
                actor="actor_b",
                idempotency_key="unique-key-b",
                payload={"b": 2},
            ),
            _make_args(
                actor="actor_c",
                idempotency_key="unique-key-c",
                payload={"c": 3},
            ),
        ]

        result = await backend.enqueue_batch(args_list)
        assert len(result) == 3

        # Each result should have its own args.id
        for i, (res, args) in enumerate(zip(result, args_list, strict=True)):
            assert res.id == args.id, f"item {i}: result.id {res.id} != args.id {args.id}"
            assert res.actor == args.actor
            assert res.payload == args.payload

    async def test_no_idempotency_keys_all_new_rows(self, clean_jobs_app: JobsApp) -> None:
        backend = clean_jobs_app.backend

        args_list = [
            _make_args(actor="actor_a", payload={"a": 1}),
            _make_args(actor="actor_b", payload={"b": 2}),
            _make_args(actor="actor_c", payload={"c": 3}),
        ]

        result = await backend.enqueue_batch(args_list)
        assert len(result) == 3

        for i, (res, args) in enumerate(zip(result, args_list, strict=True)):
            assert res.id == args.id, f"item {i}: result.id {res.id} != args.id {args.id}"
            assert res.actor == args.actor

    async def test_batch_repeated_actor_no_conflict(self, clean_jobs_app: JobsApp) -> None:
        """Same actor multiple times in a batch with different idempotency
        keys - each should get a new row."""
        backend = clean_jobs_app.backend

        args_list = [
            _make_args(
                actor="actor_a",
                idempotency_key="same-actor-key-1",
                payload={"idx": 0},
            ),
            _make_args(
                actor="actor_a",
                idempotency_key="same-actor-key-2",
                payload={"idx": 1},
            ),
            _make_args(
                actor="actor_a",
                idempotency_key="same-actor-key-3",
                payload={"idx": 2},
            ),
        ]

        result = await backend.enqueue_batch(args_list)
        assert len(result) == 3

        for i, (res, args) in enumerate(zip(result, args_list, strict=True)):
            assert res.id == args.id, f"item {i}"
            assert res.actor == "actor_a"
            assert res.payload == {"idx": i}


# ── Batch dedup observability (sibling of the single-enqueue contract) ─────


class TestBatchDedupIsObservable:
    """The batch result assembly logs the same ``enqueue_deduplicated``
    contract as the single-enqueue path - status on every hit, warning
    when the target is terminal - so a caller cannot learn about a
    silently deduped batch item only by diffing result ids."""

    async def test_batch_dedup_onto_live_job_is_info_with_status(
        self, clean_jobs_app: JobsApp
    ) -> None:
        import structlog

        backend = clean_jobs_app.backend
        pre = _make_args(actor="actor_a", idempotency_key=_IDEMP_KEY_1)
        (await backend.enqueue_batch([pre]))[0]

        with structlog.testing.capture_logs() as captured:
            await backend.enqueue_batch([_make_args(actor="actor_a", idempotency_key=_IDEMP_KEY_1)])

        hits = [e for e in captured if e.get("event") == "enqueue_deduplicated"]
        assert len(hits) == 1, f"batch dedup emitted no log line; captured={captured}"
        line = hits[0]
        assert line.get("log_level") == "info"
        assert line.get("status") == "pending"
        assert line.get("dedup_reason") == "idempotency_key"

    async def test_batch_dedup_onto_terminal_job_warns_with_status(
        self, clean_jobs_app: JobsApp
    ) -> None:
        import structlog

        deps = clean_jobs_app.deps
        backend = clean_jobs_app.backend
        schema: str = deps.settings.schema_name
        pre = _make_args(actor="actor_a", idempotency_key=_IDEMP_KEY_2)
        pre_row = (await backend.enqueue_batch([pre]))[0]

        async with deps.worker_pool.acquire() as conn:  # type: ignore[union-attr]  # Why: deps is object-typed in the JobsApp shim, as elsewhere in the suite.
            await conn.execute(
                f'UPDATE "{schema}".jobs '  # noqa: S608  # Why: schema is the fixture's validated identifier; the id is $-bound.
                "SET status = 'failed', finished_at = now() WHERE id = $1",
                pre_row.id,
            )

        with structlog.testing.capture_logs() as captured:
            await backend.enqueue_batch([_make_args(actor="actor_a", idempotency_key=_IDEMP_KEY_2)])

        hits = [e for e in captured if e.get("event") == "enqueue_deduplicated"]
        assert len(hits) == 1, f"batch dedup emitted no log line; captured={captured}"
        line = hits[0]
        assert line.get("log_level") == "warning", (
            "a batch item deduped onto a TERMINAL job must warn, exactly as the "
            f"single-enqueue path does; got {line!r}"
        )
        assert line.get("status") == "failed"


# ── The PostgreSQL 18 read-back pop race ───────────────────────────────


class _RecordedBatchConnection:
    """Delegating connection that records the statements a batch call runs and
    fires hooks before chosen occurrences of them.

    A hook runs its own committed statements on a second connection, which is
    the only faithful way to reproduce the pop race: the holder has to be
    deleted and committed by the time the follow-up read takes its snapshot.
    Hooks are keyed by statement text and occurrence index, so one test can
    target the initial INSERT, the one re-insert, or either read-back.
    """

    def __init__(
        self,
        inner: Any,
        hooks: dict[tuple[str, int], Callable[[], Awaitable[None]]],
    ) -> None:
        self._inner = inner
        self._hooks = dict(hooks)
        self._occurrences: Counter[str] = Counter()
        self.calls: list[tuple[str, tuple[Any, ...]]] = []

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    def calls_of(self, statement: str) -> list[tuple[Any, ...]]:
        """The bound parameters of every execution of *statement*, in order."""
        return [params for text, params in self.calls if text == statement]

    async def fetch(self, statement: str, *args: Any, **kwargs: Any) -> Any:
        occurrence = self._occurrences[statement]
        self._occurrences[statement] += 1
        self.calls.append((statement, args))
        hook = self._hooks.pop((statement, occurrence), None)
        if hook is not None:
            await hook()
        return await self._inner.fetch(statement, *args, **kwargs)


def _schema_of(app: JobsApp) -> str:
    return app.deps.settings.schema_name


def _batch_row_for(batch_id: UUID, *, expected_size: int) -> BatchRow:
    return BatchRow(
        id=batch_id,
        queue="default",
        status="active",
        expected_size=expected_size,
        consecutive_failures=0,
        failure_threshold=None,
        finalizer_job_id=None,
        originating_actor=None,
        created_at=datetime.now(UTC),
        completed_at=None,
        metadata={},
    )


async def _delete_job(app: JobsApp, job_id: UUID) -> None:
    """Delete one live row from a second connection and commit it.

    The same DELETE the prune's archive move issues when it frees a pair, and
    the pop the race describes: committed from another connection, so the
    batch's own transaction cannot see the row any more.
    """
    async with app.deps.worker_pool.acquire() as conn:
        await conn.execute(
            f'DELETE FROM "{_schema_of(app)}".jobs WHERE id = $1',  # noqa: S608  # Why: schema is the fixture's validated identifier; the id is $-bound.
            job_id,
        )


@asynccontextmanager
async def _hooked_connection(
    app: JobsApp,
    hooks: dict[tuple[str, int], Callable[[], Awaitable[None]]],
) -> AsyncGenerator[_RecordedBatchConnection]:
    async with app.deps.worker_pool.acquire() as inner:
        yield _RecordedBatchConnection(inner, hooks)


async def _uses_do_select_render(app: JobsApp) -> bool:
    """Whether this deployment answers a batch conflict inside the INSERT itself.

    Asks the backend's own decision on a live connection: it depends on the
    server's metadata and on the pooler declaration, so the server version
    alone does not settle which render a batch call issues.
    """
    async with app.deps.worker_pool.acquire() as conn:
        uses_do_select: bool = app.backend._sql.uses_on_conflict_do_select(conn)  # pyright: ignore[reportPrivateUsage]  # Why: the production decision itself, asked on a real connection, so each case runs only against the render it describes.
    return uses_do_select


class TestReadBackPopRace:
    """The holder an ``ON CONFLICT DO NOTHING`` batch member collided with is
    deleted and committed before the follow-up read-back, so the read-back
    resolves nothing for that member."""

    @pytest.fixture(autouse=True)
    async def _reading_back_render(self, clean_jobs_app: JobsApp) -> None:
        """These cases describe the render that reads a conflict back."""
        if await _uses_do_select_render(clean_jobs_app):
            pytest.skip(
                "this deployment answers a conflict inside the INSERT itself, so "
                "there is no read-back to pop"
            )

    async def test_popped_member_wins_the_freed_pair_beside_a_fresh_sibling(
        self, clean_jobs_app: JobsApp
    ) -> None:
        app = clean_jobs_app
        backend = app.backend
        schema = _schema_of(app)
        templates = render(schema)

        stored = (
            await backend.enqueue_batch(
                [
                    _make_args(
                        actor="test_actor", idempotency_key=_IDEMP_KEY_1, payload={"holder": True}
                    )
                ]
            )
        )[0]
        popped = _make_args(
            actor="test_actor", idempotency_key=_IDEMP_KEY_1, payload={"popped": True}
        )
        sibling = _make_args(actor="test_actor", payload={"sibling": True})

        async with _hooked_connection(
            app,
            {(templates.enqueue_batch_fetch_existing, 0): lambda: _delete_job(app, stored.id)},
        ) as conn:
            rows = await backend.enqueue_batch([popped, sibling], connection=conn)

        assert [row.id for row in rows] == [popped.id, sibling.id], (
            "the popped member must win the freed pair and the batch must come "
            f"back in input order; got {[row.id for row in rows]}"
        )
        assert rows[0].payload == {"popped": True}
        assert rows[1].payload == {"sibling": True}

        inserts = conn.calls_of(templates.enqueue_batch)
        assert len(inserts) == 2, (
            f"exactly one bounded re-insert; the batch ran {len(inserts)} INSERT statements"
        )
        assert len(inserts[1][0]) == 1, (
            "the re-insert carries only the unresolved member and never the "
            f"already-admitted sibling; it carried {len(inserts[1][0])} items"
        )
        async with app.deps.worker_pool.acquire() as check:
            total: int = await check.fetchval(f'SELECT count(*) FROM "{schema}".jobs')  # noqa: S608  # Why: fixture schema identifier.
            siblings: int = await check.fetchval(
                f'SELECT count(*) FROM "{schema}".jobs WHERE id = $1',  # noqa: S608  # Why: same.
                sibling.id,
            )
        assert total == 2, f"the batch leaves exactly its two members live; found {total}"
        assert siblings == 1, f"the sibling is inserted exactly once; found {siblings}"

    async def test_same_actor_racer_wins_the_retry_and_answers_the_second_read_back(
        self, clean_jobs_app: JobsApp
    ) -> None:
        app = clean_jobs_app
        backend = app.backend
        schema = _schema_of(app)
        templates = render(schema)

        stored = (
            await backend.enqueue_batch(
                [_make_args(actor="test_actor", idempotency_key=_IDEMP_KEY_1)]
            )
        )[0]
        member = _make_args(actor="test_actor", idempotency_key=_IDEMP_KEY_1)
        sibling = _make_args(actor="test_actor")
        racer = _make_args(
            actor="test_actor",
            idempotency_key=_IDEMP_KEY_1,
            payload={"racer": True},
        )

        async def _register_racer() -> None:
            await backend.enqueue(racer)

        async with _hooked_connection(
            app,
            {
                (templates.enqueue_batch_fetch_existing, 0): lambda: _delete_job(app, stored.id),
                (templates.enqueue_batch, 1): _register_racer,
            },
        ) as conn:
            rows = await backend.enqueue_batch([member, sibling], connection=conn)

        assert [row.id for row in rows] == [racer.id, sibling.id]
        assert rows[0].payload == {"racer": True}
        inserts = conn.calls_of(templates.enqueue_batch)
        assert len(inserts) == 2
        assert inserts[1][0] == [member.id]
        assert len(conn.calls_of(templates.enqueue_batch_fetch_existing)) == 2, (
            "the retry lost the pair, so the second assembly must read back "
            "the racer rather than fail or insert another row"
        )
        async with app.deps.worker_pool.acquire() as check:
            live: int = await check.fetchval(f'SELECT count(*) FROM "{schema}".jobs')  # noqa: S608  # Why: fixture schema identifier.
        assert live == 2

    async def test_one_retry_recovers_every_popped_pair_without_reinserting_resolved_members(
        self, clean_jobs_app: JobsApp
    ) -> None:
        app = clean_jobs_app
        backend = app.backend
        schema = _schema_of(app)
        templates = render(schema)

        stored_first, stored_second, stored_stable = await backend.enqueue_batch(
            [
                _make_args(actor="test_actor", idempotency_key=_IDEMP_KEY_1),
                _make_args(actor="test_actor", idempotency_key=_IDEMP_KEY_2),
                _make_args(
                    actor="test_actor",
                    idempotency_key=_IDEMP_KEY_3,
                    payload={"stable": True},
                ),
            ]
        )
        first = _make_args(actor="test_actor", idempotency_key=_IDEMP_KEY_1)
        stable_hit = _make_args(actor="test_actor", idempotency_key=_IDEMP_KEY_3)
        sibling = _make_args(actor="test_actor")
        second = _make_args(actor="test_actor", idempotency_key=_IDEMP_KEY_2)

        async def _delete_popped_holders() -> None:
            await _delete_job(app, stored_first.id)
            await _delete_job(app, stored_second.id)

        async with _hooked_connection(
            app,
            {(templates.enqueue_batch_fetch_existing, 0): _delete_popped_holders},
        ) as conn:
            rows = await backend.enqueue_batch(
                [first, stable_hit, sibling, second], connection=conn
            )

        assert [row.id for row in rows] == [
            first.id,
            stored_stable.id,
            sibling.id,
            second.id,
        ]
        assert rows[1].payload == {"stable": True}
        inserts = conn.calls_of(templates.enqueue_batch)
        assert len(inserts) == 2
        assert inserts[1][0] == [first.id, second.id], (
            "the one re-insert carries every popped position and neither the "
            "fresh sibling nor the member resolved by the first read-back"
        )
        async with app.deps.worker_pool.acquire() as check:
            live: int = await check.fetchval(f'SELECT count(*) FROM "{schema}".jobs')  # noqa: S608  # Why: fixture schema identifier.
        assert live == 4

    async def test_duplicate_members_of_a_popped_pair_resolve_to_the_single_new_row(
        self, clean_jobs_app: JobsApp
    ) -> None:
        app = clean_jobs_app
        backend = app.backend
        templates = render(_schema_of(app))

        stored = (
            await backend.enqueue_batch(
                [_make_args(actor="test_actor", idempotency_key=_IDEMP_KEY_2)]
            )
        )[0]
        first = _make_args(
            actor="test_actor", idempotency_key=_IDEMP_KEY_2, payload={"first": True}
        )
        second = _make_args(
            actor="test_actor", idempotency_key=_IDEMP_KEY_2, payload={"second": True}
        )

        async with _hooked_connection(
            app,
            {(templates.enqueue_batch_fetch_existing, 0): lambda: _delete_job(app, stored.id)},
        ) as conn:
            rows = await backend.enqueue_batch([first, second], connection=conn)

        assert [row.id for row in rows] == [first.id, first.id], (
            "both members of one freed pair resolve to the single re-registered "
            f"row; got {[row.id for row in rows]}"
        )
        assert rows[0].payload == {"first": True}
        assert rows[1].payload == {"first": True}
        inserts = conn.calls_of(templates.enqueue_batch)
        assert len(inserts) == 2
        assert inserts[1][0] == [first.id, second.id], (
            "one re-insert carries both unresolved occurrences in input order"
        )
        async with app.deps.worker_pool.acquire() as check:
            live: int = await check.fetchval(
                f'SELECT count(*) FROM "{_schema_of(app)}".jobs '  # noqa: S608  # Why: fixture schema identifier.
                "WHERE idempotency_scope = $1 AND idempotency_key = $2",
                "",
                _IDEMP_KEY_2,
            )
        assert live == 1, f"exactly one live row may hold the pair; found {live}"

    async def test_cross_actor_hit_on_the_re_assembly_withdraws_the_whole_batch(
        self, clean_jobs_app: JobsApp
    ) -> None:
        app = clean_jobs_app
        backend = app.backend
        schema = _schema_of(app)
        templates = render(schema)

        stored = (
            await backend.enqueue_batch(
                [_make_args(actor="holder_actor", idempotency_key=_IDEMP_KEY_3)]
            )
        )[0]
        # Two members of one freed pair under different actors: the re-insert
        # registers the first, so the re-assembly reads the second as a
        # cross-actor hit on a row written inside this very call.
        first = _make_args(actor="first_actor", idempotency_key=_IDEMP_KEY_3)
        second = _make_args(actor="second_actor", idempotency_key=_IDEMP_KEY_3)
        sibling = _make_args(actor="sibling_actor")

        async with _hooked_connection(
            app,
            {(templates.enqueue_batch_fetch_existing, 0): lambda: _delete_job(app, stored.id)},
        ) as conn:
            with pytest.raises(IdempotencyKeyActorMismatchError) as refused:
                await backend.enqueue_batch([first, second, sibling], connection=conn)

        assert refused.value.actor == "second_actor"
        assert refused.value.existing_actor == "first_actor"
        assert refused.value.existing_job_id == first.id, (
            "the refusal names the row the re-insert wrote, which no longer "
            f"exists after the rollback; got {refused.value.existing_job_id!r}"
        )
        async with app.deps.worker_pool.acquire() as check:
            live: int = await check.fetchval(f'SELECT count(*) FROM "{schema}".jobs')  # noqa: S608  # Why: fixture schema identifier.
        assert live == 0, (
            "a cross-actor refusal withdraws the whole batch, both the initial "
            f"insert and the re-insert, sibling included; found {live} rows"
        )

    async def test_atomic_chunk_rollback_discards_earlier_chunks_and_the_batch_row(
        self, clean_jobs_app: JobsApp
    ) -> None:
        app = clean_jobs_app
        backend = app.backend
        schema = _schema_of(app)
        templates = render(schema)
        batch_id = new_uuid()

        stored = (
            await backend.enqueue_batch(
                [_make_args(actor="holder_actor", idempotency_key=_IDEMP_KEY_1)]
            )
        )[0]
        sibling = _make_args(actor="sibling_actor")
        first = _make_args(actor="first_actor", idempotency_key=_IDEMP_KEY_1)
        second = _make_args(actor="second_actor", idempotency_key=_IDEMP_KEY_1)

        async with _hooked_connection(
            app,
            {(templates.enqueue_batch_fetch_existing, 0): lambda: _delete_job(app, stored.id)},
        ) as conn:
            with pytest.raises(IdempotencyKeyActorMismatchError) as refused:
                await backend.enqueue_batch_atomic(
                    [sibling, first, second],
                    batch_id=batch_id,
                    batch_row=_batch_row_for(batch_id, expected_size=3),
                    finalizer_args=None,
                    chunk_size=2,
                    connection=conn,
                )

        assert refused.value.existing_job_id == first.id, (
            "the second chunk must collide with the row the first chunk's "
            "recovered member wrote, so the earlier chunk really was recovered "
            f"before the rollback; got {refused.value.existing_job_id!r}"
        )

        async with app.deps.worker_pool.acquire() as check:
            live: int = await check.fetchval(f'SELECT count(*) FROM "{schema}".jobs')  # noqa: S608  # Why: fixture schema identifier.
        assert live == 0, (
            "the atomic call shares one transaction, so its refusal discards the "
            f"earlier chunk's rows and its own re-insert; found {live} rows"
        )
        assert await backend.get_batch(batch_id) is None, (
            "a refused atomic batch leaves no batch row behind"
        )

    async def test_a_holder_that_stays_unresolved_after_one_re_insert_fails_loudly(
        self, clean_jobs_app: JobsApp
    ) -> None:
        """A member that loses the pair again, to a holder deleted before the read
        that follows the re-insert, cannot be resolved by the one retry: the
        failure names the member and its pair and leaves no row behind."""
        app = clean_jobs_app
        backend = app.backend
        schema = _schema_of(app)
        templates = render(schema)

        stored, stored_recovered = await backend.enqueue_batch(
            [
                _make_args(actor="holder_actor", idempotency_key=_IDEMP_KEY_2),
                _make_args(actor="test_actor", idempotency_key=_IDEMP_KEY_1),
            ]
        )
        member = _make_args(actor="test_actor", idempotency_key=_IDEMP_KEY_2)
        recovered_member = _make_args(actor="test_actor", idempotency_key=_IDEMP_KEY_1)
        sibling = _make_args(actor="test_actor", payload={"sibling": True})
        # The holder the re-insert loses the pair to, gone again before the
        # read that follows it: the pair is occupied at the re-insert and free
        # at the read, which is the one shape the recovery has no answer for.
        usurper = _make_args(actor="usurper_actor", idempotency_key=_IDEMP_KEY_2)

        async def _delete_initial_holders() -> None:
            await _delete_job(app, stored.id)
            await _delete_job(app, stored_recovered.id)

        async def _register_usurper() -> None:
            await backend.enqueue(usurper)

        async with _hooked_connection(
            app,
            {
                (templates.enqueue_batch_fetch_existing, 0): _delete_initial_holders,
                (templates.enqueue_batch, 1): _register_usurper,
                (templates.enqueue_batch_fetch_existing, 1): lambda: _delete_job(app, usurper.id),
            },
        ) as conn:
            with pytest.raises(RuntimeError) as failed:
                await backend.enqueue_batch([recovered_member, member, sibling], connection=conn)

        message = str(failed.value)
        assert repr(member.id) in message or str(member.id) in message, (
            f"the diagnostic names the unresolved args.id; got {message!r}"
        )
        assert f"idempotency_scope={member.idempotency_scope!r}" in message
        assert f"idempotency_key={member.idempotency_key!r}" in message
        assert "after one re-insert" in message
        inserts = conn.calls_of(templates.enqueue_batch)
        assert len(inserts) == 2
        assert inserts[1][0] == [recovered_member.id, member.id], (
            "the failing retry also recovered the other popped member, so the "
            "rollback assertion covers a partially successful re-insert"
        )
        async with app.deps.worker_pool.acquire() as check:
            live: int = await check.fetchval(f'SELECT count(*) FROM "{schema}".jobs')  # noqa: S608  # Why: fixture schema identifier.
        assert live == 0, (
            "a member nobody can resolve withdraws the batch: no sibling row, no "
            f"re-inserted row, no usurper row; found {live} rows"
        )

    async def test_first_read_back_holder_survives_pop_race_retry(
        self, clean_jobs_app: JobsApp
    ) -> None:
        """A holder resolved by the first read-back stays resolved across the
        pop-race retry even if that holder is deleted before any second
        read-back could run."""
        app = clean_jobs_app
        backend = app.backend
        schema = _schema_of(app)
        templates = render(schema)

        stored_stable, stored_popped = await backend.enqueue_batch(
            [
                _make_args(
                    actor="test_actor", idempotency_key=_IDEMP_KEY_3, payload={"stable": True}
                ),
                _make_args(
                    actor="test_actor", idempotency_key=_IDEMP_KEY_1, payload={"popped": True}
                ),
            ]
        )
        stable_hit = _make_args(actor="test_actor", idempotency_key=_IDEMP_KEY_3)
        popped = _make_args(actor="test_actor", idempotency_key=_IDEMP_KEY_1)

        # Delete the popped holder before the first read-back, then delete the
        # stable holder (already resolved by that read-back) right before the
        # retry INSERT runs.
        async with _hooked_connection(
            app,
            {
                (templates.enqueue_batch_fetch_existing, 0): lambda: _delete_job(
                    app, stored_popped.id
                ),
                (templates.enqueue_batch, 1): lambda: _delete_job(app, stored_stable.id),
            },
        ) as conn:
            rows = await backend.enqueue_batch([stable_hit, popped], connection=conn)

        assert [row.id for row in rows] == [stored_stable.id, popped.id], (
            "the pair the first read-back resolved stays resolved across the "
            f"retry; got {[row.id for row in rows]}"
        )
        assert len(conn.calls_of(templates.enqueue_batch_fetch_existing)) == 1, (
            "the retry must not re-read pairs the first read-back already answered"
        )
        async with app.deps.worker_pool.acquire() as check:
            live: int = await check.fetchval(f'SELECT count(*) FROM "{schema}".jobs')  # noqa: S608  # Why: fixture schema identifier.
        assert live == 1, f"the batch registers its one recoverable member; found {live}"

    async def test_pop_race_retry_does_not_re_read_holders_answered_in_first_pass(
        self, clean_jobs_app: JobsApp
    ) -> None:
        """With no further deletion, the retry must not issue a second
        read-back for a pair the first read-back already answered."""
        app = clean_jobs_app
        backend = app.backend
        templates = render(_schema_of(app))

        stored_stable, stored_popped = await backend.enqueue_batch(
            [
                _make_args(actor="test_actor", idempotency_key=_IDEMP_KEY_3),
                _make_args(actor="test_actor", idempotency_key=_IDEMP_KEY_1),
            ]
        )
        stable_hit = _make_args(actor="test_actor", idempotency_key=_IDEMP_KEY_3)
        popped = _make_args(actor="test_actor", idempotency_key=_IDEMP_KEY_1)

        async with _hooked_connection(
            app,
            {
                (templates.enqueue_batch_fetch_existing, 0): lambda: _delete_job(
                    app, stored_popped.id
                )
            },
        ) as conn:
            rows = await backend.enqueue_batch([stable_hit, popped], connection=conn)

        assert [row.id for row in rows] == [stored_stable.id, popped.id]
        reads = conn.calls_of(templates.enqueue_batch_fetch_existing)
        assert len(reads) == 1, (
            "the pair the first read-back resolved must not be re-read by the "
            f"retry; {len(reads)} read-back statements ran: {reads!r}"
        )


class TestDoSelectBatchInsert:
    """Where the batch INSERT answers a conflict with the stored row itself,
    the read-back and its pop-race recovery cannot be reached at all."""

    @pytest.fixture(autouse=True)
    async def _do_select_render(self, clean_jobs_app: JobsApp) -> None:
        """These cases describe the render that resolves a conflict in place."""
        if not await _uses_do_select_render(clean_jobs_app):
            pytest.skip(
                "the DO SELECT render needs PostgreSQL 19+ on a direct pool; "
                "the PG 19 lane runs this case"
            )

    async def test_a_conflicting_member_is_answered_without_a_read_back(
        self, clean_jobs_app: JobsApp
    ) -> None:
        app = clean_jobs_app
        backend = app.backend
        templates = render(_schema_of(app))

        stored = (
            await backend.enqueue_batch(
                [_make_args(actor="test_actor", idempotency_key=_IDEMP_KEY_1)]
            )
        )[0]
        deduped = _make_args(actor="test_actor", idempotency_key=_IDEMP_KEY_1)
        sibling = _make_args(actor="test_actor", payload={"sibling": True})

        # The hook would delete the holder if the batch ever read it back; on
        # this render the stored row arrives with the INSERT itself.
        async with _hooked_connection(
            app,
            {(templates.enqueue_batch_fetch_existing, 0): lambda: _delete_job(app, stored.id)},
        ) as conn:
            rows = await backend.enqueue_batch([deduped, sibling], connection=conn)

        assert [row.id for row in rows] == [stored.id, sibling.id], (
            "the conflicting member resolves to the stored holder the INSERT "
            f"returned; got {[row.id for row in rows]}"
        )
        assert len(conn.calls_of(templates.enqueue_batch_do_select)) == 1, (
            "the conflict is answered in one INSERT and never re-inserted"
        )
        assert conn.calls_of(templates.enqueue_batch_fetch_existing) == [], (
            "no conflicting row is ever read back, so the pop race recovery "
            "cannot be reached on this render"
        )
