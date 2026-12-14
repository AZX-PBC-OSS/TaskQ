"""Integration tests for PostgresBackend.cancel_where."""

import asyncio
from datetime import UTC, datetime
from unittest.mock import AsyncMock, MagicMock

import asyncpg
import pytest

from taskq._ids import new_job_id, new_uuid
from taskq.backend._cancel_bulk import _cancel_where
from taskq.backend._protocol import Backend, JobFilter
from taskq.testing.fixtures import JobsApp
from taskq.testing.jobs import make_enqueue_args

_NOW = datetime(2026, 1, 1, tzinfo=UTC)


@pytest.mark.integration
class TestCancelWherePostgres:
    async def test_pg_cancel_where_pending(self, backend_pair: Backend) -> None:
        """PostgresBackend.cancel_where cancels pending jobs by tag."""
        for _ in range(3):
            await backend_pair.enqueue(make_enqueue_args(tags=("tenant-acme",), scheduled_at=_NOW))
        await backend_pair.enqueue(make_enqueue_args(tags=("other",), scheduled_at=_NOW))

        result = await backend_pair.cancel_where(
            JobFilter(tags=("tenant-acme",)),
            reason="offboard",
        )

        assert result.cancelled_directly == 3
        assert result.cancel_requested == 0

        remaining = await backend_pair.list_jobs(JobFilter(tags=("other",)))
        assert len(remaining) == 1
        assert remaining[0].status in ("pending", "scheduled")

    async def test_pg_cancel_where_events_inserted(self, backend_pair: Backend) -> None:
        """cancel_where inserts job_events for cancelled jobs."""
        args = make_enqueue_args(tags=("tenant-acme",), scheduled_at=_NOW)
        row = await backend_pair.enqueue(args)

        await backend_pair.cancel_where(
            JobFilter(tags=("tenant-acme",)),
            reason="test",
        )

        events = await backend_pair.get_events(row.id)
        kinds = [e.kind for e in events]
        assert "state_change" in kinds
        assert "cancel_request" in kinds
        sc = [e for e in events if e.kind == "state_change"]
        assert sc[0].detail.get("from_state") in ("pending", "scheduled")
        assert sc[0].detail.get("to_state") == "cancelled"

    async def test_pg_bulk_cancel_marks_origin_consistently_with_single_job_cancel(
        self, backend_pair: Backend
    ) -> None:
        """A job cancelled by a bulk filter carries the same cancel-origin
        marker on its row as the same job cancelled one at a time.

        Bulk cancel is how an operator offboards a tenant or aborts a bad
        deploy, and it is exactly when monitoring needs to say *why* a
        large population of rows went terminal. If the bulk path writes a
        different marker from the single-job path - or none at all - the
        cancelled-jobs view splits into two populations that mean the same
        thing, and the bulk one is the population with no explanation
        attached.
        """
        single = await backend_pair.enqueue(
            make_enqueue_args(tags=("single-cancel",), scheduled_at=_NOW)
        )
        bulk = await backend_pair.enqueue(
            make_enqueue_args(tags=("bulk-cancel",), scheduled_at=_NOW)
        )

        await backend_pair.write_cancel_request(single.id, "offboard")
        await backend_pair.cancel_where(JobFilter(tags=("bulk-cancel",)), reason="offboard")

        single_row = await backend_pair.get(single.id)
        bulk_row = await backend_pair.get(bulk.id)
        assert single_row is not None
        assert bulk_row is not None
        assert single_row.status == bulk_row.status == "cancelled"

        assert bulk_row.error_class is not None, (
            "a bulk-cancelled job row carries no cancel-origin marker, so a "
            "mass cancellation is indistinguishable on the row from any other "
            "terminal cancel"
        )
        assert bulk_row.error_class == single_row.error_class, (
            "the bulk-cancel and single-job cancel paths stamp different "
            f"cancel-origin markers ({bulk_row.error_class!r} vs "
            f"{single_row.error_class!r}); the same outcome must read the same "
            "way whichever path produced it"
        )

    async def test_pg_bulk_cancelled_job_leaves_terminal_timeline_entry(
        self, backend_pair: Backend
    ) -> None:
        """Every job a bulk cancel terminates keeps a terminal-cancel entry
        on its event timeline.

        The bulk path writes its events in bounded committed batches rather
        than one per call, which is the shape most likely to drop a
        transition. No cancelled job may end with a timeline that never
        shows it ending.
        """
        rows = [
            await backend_pair.enqueue(
                make_enqueue_args(tags=("timeline-bulk",), scheduled_at=_NOW)
            )
            for _ in range(3)
        ]

        await backend_pair.cancel_where(JobFilter(tags=("timeline-bulk",)), reason="offboard")

        for row in rows:
            updated = await backend_pair.get(row.id)
            assert updated is not None
            assert updated.status == "cancelled"
            events = await backend_pair.get_events(row.id)
            terminal = [
                e
                for e in events
                if e.kind == "state_change" and e.detail.get("to_state") == "cancelled"
            ]
            assert terminal, (
                "a bulk-cancelled job left no terminal-cancel entry on its "
                f"event timeline; kinds were {[e.kind for e in events]}"
            )

    async def test_pg_cancel_where_reason_with_quotes(self, backend_pair: Backend) -> None:
        """Reason containing double-quotes does not cause DataError."""
        args = make_enqueue_args(tags=("tenant-acme",), scheduled_at=_NOW)
        row = await backend_pair.enqueue(args)

        result = await backend_pair.cancel_where(
            JobFilter(tags=("tenant-acme",)),
            reason='offboard "tenant-acme" \\ done',
        )

        assert result.cancelled_directly == 1
        events = await backend_pair.get_events(row.id)
        cr = [e for e in events if e.kind == "cancel_request"]
        assert cr[0].detail.get("reason") == 'offboard "tenant-acme" \\ done'

    async def test_pg_cancel_where_batch_id_filter(self, backend_pair: Backend) -> None:
        """cancel_where works with batch_id filter on Postgres."""
        bid = new_uuid()
        for _ in range(3):
            await backend_pair.enqueue(
                make_enqueue_args(
                    scheduled_at=_NOW,
                    metadata={"batch_id": str(bid)},
                )
            )

        result = await backend_pair.cancel_where(
            JobFilter(batch_id=bid),
            reason="batch abort",
        )

        assert result.cancelled_directly == 3

    async def test_pg_cancel_where_caps_the_write_and_reports_the_reached_cap(
        self, clean_jobs_app: JobsApp
    ) -> None:
        """``max_affected`` bounds the write, ``cap_reached`` says so, and the
        rows past the cap stay cancellable for the next run."""
        backend = clean_jobs_app.backend
        for _ in range(5):
            await backend.enqueue(make_enqueue_args(tags=("capped",), scheduled_at=_NOW))

        first = await backend.cancel_where(
            JobFilter(tags=("capped",)), reason="capped", max_affected=2
        )

        assert first.cancelled_directly == 2
        assert first.cap_reached is True
        assert len(first.cancelled_ids) == 2
        remaining = await backend.list_jobs(JobFilter(tags=("capped",), status="pending"))
        assert len(remaining) == 3, "the rows past the cap are left for a re-run"

        second = await backend.cancel_where(JobFilter(tags=("capped",)), reason="capped")

        assert second.cancelled_directly == 3
        assert second.cap_reached is False, "an uncapped call never reports a reached cap"
        assert await backend.list_jobs(JobFilter(tags=("capped",), status="pending")) == []

    async def test_pg_cancel_where_cap_spends_on_pending_scheduled_before_running(
        self, clean_jobs_app: JobsApp
    ) -> None:
        """Under a cap the pending/scheduled arm owns the allowance first.

        The two arms are not one merged selection: PostgreSQL drains pending and
        scheduled rows before it stamps any running row, so a one-row allowance
        cancels the queued job and leaves the running one untouched. The mirror
        must select in the same order or a capped call would cancel a different
        set.
        """
        backend = clean_jobs_app.backend
        schema = clean_jobs_app.deps.settings.schema_name
        # The claimed row is enqueued first, so plain id order points at it; the
        # assertion still expects the pending row, which is what proves the arm
        # order rather than the id order decided the allowance.
        claimed = await backend.enqueue(make_enqueue_args(tags=("capped",), scheduled_at=_NOW))
        queued = await backend.enqueue(make_enqueue_args(tags=("capped",), scheduled_at=_NOW))
        async with clean_jobs_app.deps.worker_pool.acquire() as conn:
            await conn.execute(
                f"UPDATE \"{schema}\".jobs SET status = 'running', locked_by_worker = $1 "  # Why: schema is a fixture identifier, the ids are $N binds.
                "WHERE id = $2",
                new_uuid(),
                claimed.id,
            )

        result = await backend.cancel_where(
            JobFilter(tags=("capped",)), reason="capped", max_affected=1
        )

        assert result.cancelled_directly == 1
        assert result.cancel_requested == 0
        assert result.cancelled_ids == (queued.id,), (
            "the pending row must be the row the cap spends on"
        )
        assert result.cap_reached is True
        running_row = await backend.get(claimed.id)
        assert running_row is not None
        assert running_row.status == "running"
        assert running_row.cancel_phase == 0, "the running row keeps its untouched phase"

    async def test_pg_cancel_where_rejects_a_non_positive_cap(
        self, clean_jobs_app: JobsApp
    ) -> None:
        """A cap is a positive count: zero or negative is a caller bug, raised
        before any SQL, and nothing is cancelled."""
        backend = clean_jobs_app.backend
        row = await backend.enqueue(make_enqueue_args(tags=("capped",), scheduled_at=_NOW))

        for bad in (0, -1):
            with pytest.raises(ValueError, match="max_affected"):
                await backend.cancel_where(
                    JobFilter(tags=("capped",)), reason=None, max_affected=bad
                )

        unchanged = await backend.get(row.id)
        assert unchanged is not None and unchanged.status == "pending"

    async def test_pg_cancel_where_running_cooperative(
        self,
        clean_jobs_app: JobsApp,
    ) -> None:
        """cancel_where sets cancel_phase=1 for running jobs on Postgres."""
        backend = clean_jobs_app.backend
        deps = clean_jobs_app.deps
        schema = deps.settings.schema_name

        args = make_enqueue_args(tags=("tenant-acme",), scheduled_at=_NOW)
        row = await backend.enqueue(args)

        worker_id = new_uuid()
        async with deps.worker_pool.acquire() as conn:
            await conn.execute(
                f'UPDATE "{schema}".jobs '
                f"SET status = 'running', locked_by_worker = $1 WHERE id = $2",
                worker_id,
                row.id,
            )

        result = await backend.cancel_where(
            JobFilter(tags=("tenant-acme",)),
            reason="offboard",
        )

        assert result.cancelled_directly == 0
        assert result.cancel_requested == 1

        updated = await backend.get(row.id)
        assert updated is not None
        assert updated.status == "running"
        assert updated.cancel_phase == 1

        events = await backend.get_events(row.id)
        kinds = [e.kind for e in events]
        assert "cancel_request" in kinds
        assert "state_change" not in kinds

    async def test_pg_cancel_where_does_not_clobber_concurrent_claim(
        self,
        clean_jobs_app: JobsApp,
    ) -> None:
        """EPQ regression: a job claimed while cancel_where executes must
        not be overwritten to terminal 'cancelled'."""
        backend = clean_jobs_app.backend
        deps = clean_jobs_app.deps
        schema = deps.settings.schema_name

        args = make_enqueue_args(tags=("tenant-acme",), scheduled_at=_NOW)
        row = await backend.enqueue(args)
        worker_id = new_uuid()

        claim_conn = await deps.worker_pool.acquire()
        try:
            claim_tx = claim_conn.transaction()
            await claim_tx.start()
            await claim_conn.execute(
                f'UPDATE "{schema}".jobs '
                f"SET status = 'running', locked_by_worker = $1 WHERE id = $2",
                worker_id,
                row.id,
            )

            cancel_task = asyncio.create_task(
                backend.cancel_where(JobFilter(tags=("tenant-acme",)), reason="offboard")
            )
            await asyncio.sleep(0.2)
            await claim_tx.commit()
            result = await cancel_task

            assert result.cancelled_directly == 0
            assert result.cancel_requested == 1, (
                "statement 2's fresh snapshot is the entire rationale of the "
                "two-statement design: it must catch the job claimed between "
                "the two statements and request cooperative cancel"
            )
            updated = await backend.get(row.id)
            assert updated is not None
            assert updated.status == "running"
            assert updated.cancel_phase == 1, (
                "the concurrently-claimed job must land in cooperative "
                "cancel (phase 1), not be clobbered to terminal 'cancelled'"
            )
        finally:
            await deps.worker_pool.release(claim_conn)

    async def test_pg_cancel_where_notify_sent_for_running(
        self,
        clean_jobs_app: JobsApp,
        pg_dsn: str,
    ) -> None:
        """Batched NOTIFY fires on the fleet and per-worker channels."""
        import asyncpg

        from taskq.constants import events_channel, worker_channel

        backend = clean_jobs_app.backend
        deps = clean_jobs_app.deps
        schema = deps.settings.schema_name

        args = make_enqueue_args(tags=("tenant-acme",), scheduled_at=_NOW)
        row = await backend.enqueue(args)
        worker_id = new_uuid()
        async with deps.worker_pool.acquire() as conn:
            await conn.execute(
                f'UPDATE "{schema}".jobs '
                f"SET status = 'running', locked_by_worker = $1 WHERE id = $2",
                worker_id,
                row.id,
            )

        received: list[str] = []
        listen_conn = await asyncpg.connect(pg_dsn)
        try:
            await listen_conn.add_listener(
                events_channel(schema),
                lambda _c, _p, _ch, payload: received.append(payload),
            )
            await listen_conn.add_listener(
                worker_channel(schema, str(worker_id)),
                lambda _c, _p, _ch, payload: received.append(payload),
            )
            result = await backend.cancel_where(JobFilter(tags=("tenant-acme",)), reason="offboard")
            assert result.cancel_requested == 1
            await asyncio.sleep(0.3)
        finally:
            await listen_conn.close()

        assert len(received) == 2


class TestDeadlockRetry:
    """Unit tests for the deadlock retry loop in _cancel_where.

    These don't need a real Postgres - they mock the pool to simulate
    deadlock-then-success and deadlock-then-exhaustion scenarios.
    """

    @staticmethod
    def _mock_pool_and_conn(
        fetch_rows: list[dict[str, object] | None] | None = None,
    ) -> tuple[MagicMock, MagicMock]:
        conn = MagicMock()

        if fetch_rows is not None:
            conn.fetchrow = AsyncMock(side_effect=fetch_rows)
        else:
            conn.fetchrow = AsyncMock(return_value=None)

        conn.executemany = AsyncMock(return_value=None)

        # The batched event INSERTs and the batch GUC capture/restore
        # (current_setting fetch + set_config executes) run via
        # conn.fetch/conn.execute - bare MagicMock attributes would not be
        # awaitable. The fetch answers by statement shape: the batch's own
        # GUC capture (both previous values in one row) and the drain's
        # plan-cache probe.
        async def _fetch(sql: str, *args: object) -> list[dict[str, object]]:
            return [
                {
                    "prev_statement_timeout": "0",
                    "prev_transaction_timeout": "0",
                    "prev_transaction_timeout_ms": 0,
                    "applied_statement_timeout_ms": 0,
                    "prev_plan_cache_mode": "auto",
                }
            ]

        conn.fetch = _fetch
        conn.execute = AsyncMock(return_value="INSERT 0 1")
        # A live connection outside any caller transaction: the batch owns its
        # transaction, so the GUC lifecycle takes the arm-and-restore path.
        conn.is_in_transaction = MagicMock(return_value=False)
        conn.is_closed = MagicMock(return_value=False)

        tx = AsyncMock()
        tx.__aenter__ = AsyncMock(return_value=tx)
        tx.__aexit__ = AsyncMock(return_value=False)
        conn.transaction = MagicMock(return_value=tx)

        conn.__aenter__ = AsyncMock(return_value=conn)
        conn.__aexit__ = AsyncMock(return_value=False)

        pool = MagicMock()
        pool.acquire = MagicMock(return_value=conn)
        return pool, conn

    @staticmethod
    def _ps_success_row() -> dict[str, object]:
        return {
            "matched_count": 1,
            "cancelled_directly": 1,
            "cancelled_ids": [new_uuid()],
            "cancelled_prev_statuses": ["pending"],
        }

    @staticmethod
    def _ps_empty_row() -> dict[str, object]:
        """The pending arm's terminating batch: an empty window (matched
        0 below the batch size ends that arm's drain)."""
        return {
            "matched_count": 0,
            "cancelled_directly": 0,
            "cancelled_ids": [],
            "cancelled_prev_statuses": [],
        }

    @staticmethod
    def _running_empty_row() -> dict[str, object]:
        return {
            "matched_count": 0,
            "cancel_requested": 0,
            "cancel_requested_ids": [],
            "cancel_requested_workers": [],
        }

    @staticmethod
    def _running_success_row() -> dict[str, object]:
        wid = new_uuid()
        return {
            "matched_count": 1,
            "cancel_requested": 1,
            "cancel_requested_ids": [new_uuid()],
            "cancel_requested_workers": [wid],
        }

    async def test_deadlock_retry_succeeds_on_second_attempt(self) -> None:
        """_cancel_where retries on DeadlockDetectedError and succeeds."""
        ps_row = self._ps_success_row()
        running_row = self._running_empty_row()
        # Round 1: the ps arm's first batch deadlocks, its retry commits
        # the ps row (matched 1 < batch size ends that drain), the
        # running arm drains empty. Round 2 (the fixpoint's
        # confirmation pass): both arms window empty and the loop stops.
        pool, _ = self._mock_pool_and_conn(
            fetch_rows=[
                asyncpg.DeadlockDetectedError(),
                ps_row,
                running_row,
                self._ps_empty_row(),
                self._running_empty_row(),
            ]
        )

        result, _notify = await _cancel_where(pool, "taskq", JobFilter(tags=("x",)), "test")

        assert result.cancelled_directly == 1
        assert result.cancel_requested == 0
        assert len(result.cancelled_ids) == 1

    async def test_deadlock_retry_exhausted_raises(self) -> None:
        """_cancel_where raises after 3 failed attempts."""
        pool, _ = self._mock_pool_and_conn(
            fetch_rows=[asyncpg.DeadlockDetectedError()] * 3,
        )

        with pytest.raises(asyncpg.DeadlockDetectedError):
            await _cancel_where(pool, "taskq", JobFilter(tags=("x",)), "test")

    async def test_no_deadlock_no_retry(self) -> None:
        """_cancel_where succeeds immediately without retry."""
        ps_row = self._ps_success_row()
        running_row = self._running_empty_row()
        # Round 1 drains both arms (2 driving fetchrows); round 2, the
        # fixpoint's confirmation pass, which must run because round
        # 1 made progress, windows both arms empty (2 more) and stops.
        pool, conn = self._mock_pool_and_conn(
            fetch_rows=[
                ps_row,
                running_row,
                self._ps_empty_row(),
                self._running_empty_row(),
            ]
        )

        await _cancel_where(pool, "taskq", JobFilter(tags=("x",)), "test")

        assert conn.fetchrow.call_count == 4, (
            "round 1's two driving batches plus round 2's two empty "
            "confirmation batches: the fixpoint's bounded, terminating shape"
        )

    async def test_deadlock_during_executemany_retries_correctly(self) -> None:
        """Deadlock during the event write (after fetchrow succeeds)
        retries the batch - no phantom IDs from the aborted attempt."""
        ps_row = self._ps_success_row()
        running_row = self._running_empty_row()
        # Attempt 1: fetchrow → ps_row, batched event INSERT → deadlock
        # Attempt 2: fetchrow → ps_row, event INSERTs → ok, fetchrow → running_row
        # Round 2 (the fixpoint confirmation): both arms empty.
        pool, conn = self._mock_pool_and_conn(
            fetch_rows=[
                ps_row,
                ps_row,
                running_row,
                self._ps_empty_row(),
                self._running_empty_row(),
            ]
        )

        # The batch transaction also carries statement_timeout capture /
        # restore executes around the driving fetchrow; the injected
        # deadlock must land on the batch's event INSERT (after the
        # fetchrow succeeded and the handler began), not on those, so
        # gate on the statement's shape rather than its call ordinal.
        event_inserts = [0]

        def _is_event_insert(query: str) -> bool:
            upper = query.lstrip().upper()
            return upper.startswith("INSERT INTO") and ".JOB_EVENTS" in upper

        async def _flaky_execute(
            query: str,
            *a: object,
            **kw: object,
        ) -> str:
            if _is_event_insert(query):
                event_inserts[0] += 1
                if event_inserts[0] == 1:
                    raise asyncpg.DeadlockDetectedError()
            return "INSERT 0 1"

        conn.execute = _flaky_execute

        result, _notify = await _cancel_where(pool, "taskq", JobFilter(tags=("x",)), "test")

        assert result.cancelled_directly == 1
        assert len(result.cancelled_ids) == 1

    async def test_a_retry_before_the_first_commit_does_not_duplicate_result_ids(self) -> None:
        """A dead connection before the first COMMIT must not spend the cap twice.

        The first attempt writes its events but fails to commit, so the fresh-
        connection retry drives the same batch again. Only the acknowledged
        attempt may contribute IDs to the result and the remaining allowance.
        """
        ps_row = {**self._ps_success_row(), "last_id": new_uuid()}
        pool, conn = self._mock_pool_and_conn(fetch_rows=[ps_row, ps_row])
        commits = 0

        async def _fail_first_commit() -> None:
            nonlocal commits
            commits += 1
            if commits == 1:
                raise asyncpg.InternalClientError("simulated dead connection")

        conn.transaction.return_value.commit = _fail_first_commit

        result, _notify = await _cancel_where(
            pool,
            "taskq",
            JobFilter(tags=("x",)),
            "test",
            batch_size=1,
            max_affected=1,
        )

        assert len(result.cancelled_ids) == 1
        assert result.cancelled_directly == 1
        assert result.cap_reached is True

    async def test_a_retry_before_running_commit_does_not_duplicate_result_or_notify(self) -> None:
        """A retried cooperative-cancel batch publishes its row and wake once."""
        running_row = {**self._running_success_row(), "last_id": new_uuid()}
        pool, conn = self._mock_pool_and_conn(
            fetch_rows=[self._ps_empty_row(), running_row, running_row]
        )
        commits = 0

        async def _fail_running_commit() -> None:
            nonlocal commits
            commits += 1
            if commits == 2:
                raise asyncpg.InternalClientError("simulated dead connection")

        conn.transaction.return_value.commit = _fail_running_commit

        result, notify = await _cancel_where(
            pool,
            "taskq",
            JobFilter(tags=("x",)),
            "test",
            batch_size=1,
            max_affected=1,
        )

        assert result.cancel_requested == 1
        assert len(result.cancel_requested_ids) == 1
        assert result.cap_reached is True
        assert len(notify) == 1

    async def test_notify_target_filters_none_worker_id(self) -> None:
        """A running job with NULL locked_by_worker is excluded from
        notify_targets (no worker to NOTIFY)."""
        jid = new_job_id()
        pool, _ = self._mock_pool_and_conn(
            fetch_rows=[
                None,
                {
                    "matched_count": 1,
                    "cancel_requested": 1,
                    "cancel_requested_ids": [jid],
                    "cancel_requested_workers": [None],
                },
                self._ps_empty_row(),
                self._running_empty_row(),
            ]
        )

        result, notify = await _cancel_where(pool, "taskq", JobFilter(tags=("x",)), "test")

        assert result.cancel_requested == 1
        assert len(notify) == 0
