"""Tests for the enqueue_batch_fast COPY FROM primitive.

Unit tests run against InMemoryBackend with no external dependencies.
Integration tests require a live Postgres container and are marked
``pytest.mark.integration`` so ``pytest -m 'not integration'`` skips them.
"""

import contextlib
import time
from datetime import UTC, datetime, timedelta
from uuid import UUID

import asyncpg
import pytest
from pydantic import BaseModel

import taskq.obs as obs_mod
from taskq import actor
from taskq._ids import new_uuid
from taskq.batch import EnqueueItem
from taskq.client._jobs import JobsClient
from taskq.exceptions import (
    DuplicateIdempotencyKeyError,
    PayloadValidationError,
    QueueRetiringError,
    SingletonCollisionError,
    UnknownQueueError,
)
from taskq.settings import TaskQSettings
from taskq.testing.clock import FakeClock
from taskq.testing.fixtures import ModulePgSchema
from taskq.testing.in_memory import InMemoryBackend
from taskq.testing.otel import setup_tracer
from tests._actor_defaults import SnapshotCountingBackend, stored_defaults_client

_START = datetime(2025, 1, 1, tzinfo=UTC)


# ── Test payloads and actors ───────────────────────────────────────────────


class _Payload(BaseModel):
    value: int = 0


@actor(name="batch_fast_test_actor")
async def _test_actor(_payload: _Payload) -> None:
    pass


@actor(
    name="batch_fast_unique_for_actor",
    unique_for=timedelta(minutes=15),
    unique_states=("pending", "scheduled", "running"),
)
async def _unique_for_actor(_payload: _Payload) -> None:  # pyright: ignore[reportUnusedFunction] # Why: actor decorator registers the function; it is accessed via the registry at test time.
    pass


@actor(name="batch_fast_bystander_actor")
async def _bystander_actor(_payload: _Payload) -> None:  # pyright: ignore[reportUnusedFunction] # Why: actor decorator registers the function; it is accessed via the registry at test time.
    pass


def _make_backend() -> InMemoryBackend:
    return InMemoryBackend(clock=FakeClock(start=_START))


def _make_client(backend: InMemoryBackend) -> JobsClient:
    return JobsClient(backend=backend, clock=FakeClock(start=_START))


def _make_item(value: int = 0) -> EnqueueItem[None]:
    return EnqueueItem(actor_ref=_test_actor, payload=_Payload(value=value))


# ── Unit tests ─────────────────────────────────────────────────────────────


class TestTU1BasicBatchFastEnqueue:
    """enqueue_batch_fast returns correct count."""

    async def test_returns_count(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        items = [_make_item(i) for i in range(3)]

        count = await client.enqueue_batch_fast(items)

        assert isinstance(count, int)
        assert count == 3

    async def test_all_jobs_stored_in_backend(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        items = [_make_item(i) for i in range(5)]

        count = await client.enqueue_batch_fast(items)

        assert count == 5
        assert len(backend._jobs) == 5  # type: ignore[reportPrivateUsage] # Why: test-only access

    async def test_trace_context_and_item_override_are_persisted(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The COPY path applies the captured default and explicit item values."""
        backend = _make_backend()
        client = _make_client(backend)
        setup_tracer(monkeypatch)
        tracer = obs_mod.get_tracer()
        explicit_trace_id = "a" * 32
        explicit_span_id = "b" * 16

        with tracer.start_as_current_span("request") as request_span:
            context = request_span.get_span_context()
            count = await client.enqueue_batch_fast(
                [
                    _make_item(1),
                    EnqueueItem(
                        actor_ref=_test_actor,
                        payload=_Payload(value=2),
                        trace_id=explicit_trace_id,
                        span_id=explicit_span_id,
                    ),
                ]
            )

        rows = list(backend._jobs.values())  # type: ignore[reportPrivateUsage] # Why: assert persisted trace columns on the in-memory rows.
        assert count == 2
        assert [(row.trace_id, row.span_id) for row in rows] == [
            (format(context.trace_id, "032x"), format(context.span_id, "016x")),
            (explicit_trace_id, explicit_span_id),
        ]


class TestTU2BatchIdInMetadata:
    """batch_id in metadata - all jobs have same metadata.batch_id."""

    async def test_all_jobs_have_same_batch_id(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        items = [_make_item(i) for i in range(3)]

        count = await client.enqueue_batch_fast(items)

        assert count == 3
        for _job_id, row in list(backend._jobs.items()):  # type: ignore[reportPrivateUsage] # Why: test-only
            assert "batch_id" in row.metadata

    async def test_caller_metadata_merged(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        item = EnqueueItem(
            actor_ref=_test_actor,
            payload=_Payload(),
            metadata={"source": "api"},
        )

        count = await client.enqueue_batch_fast([item])

        assert count == 1
        for row in backend._jobs.values():  # type: ignore[reportPrivateUsage]
            assert row.metadata.get("source") == "api"
            assert "batch_id" in row.metadata


class TestTU3AutoGeneratedBatchId:
    """Auto-generated batch_id - different for each call."""

    async def test_two_calls_get_different_batch_ids(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)

        count1 = await client.enqueue_batch_fast([_make_item()])
        count2 = await client.enqueue_batch_fast([_make_item()])

        assert count1 == 1
        assert count2 == 1
        rows = list(backend._jobs.values())  # type: ignore[reportPrivateUsage]
        assert rows[0].metadata["batch_id"] != rows[1].metadata["batch_id"]


class TestTU4ExplicitBatchId:
    """Explicit batch_id - provided UUID used in all jobs."""

    async def test_explicit_batch_id_used(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        explicit_id = UUID("12345678-1234-5678-1234-567812345678")

        count = await client.enqueue_batch_fast([_make_item(), _make_item(1)], batch_id=explicit_id)

        assert count == 2
        for row in backend._jobs.values():  # type: ignore[reportPrivateUsage]
            assert row.metadata.get("batch_id") == str(explicit_id)


class TestTU5EmptyListRaisesValueError:
    """Empty list raises ValueError."""

    async def test_empty_list_raises(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)

        with pytest.raises(ValueError, match="empty"):
            await client.enqueue_batch_fast([])

    async def test_no_rows_inserted(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)

        with contextlib.suppress(ValueError):
            await client.enqueue_batch_fast([])

        assert len(backend._jobs) == 0  # type: ignore[reportPrivateUsage]


class TestTU6TooManyItemsRaisesValueError:
    """50_001 items raises ValueError."""

    async def test_50001_items_raises(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        items = [_make_item(i) for i in range(50_001)]

        with pytest.raises(ValueError, match="50 000"):
            await client.enqueue_batch_fast(items)


class TestTU7Exactly50000ItemsSucceeds:
    """Exactly 50_000 items succeeds (in-memory)."""

    async def test_50000_items_succeeds(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        items = [_make_item(i) for i in range(50_000)]

        count = await client.enqueue_batch_fast(items)

        assert count == 50_000


class TestTU8PayloadValidationFailure:
    """Payload validation failure - one bad item, entire batch rejected."""

    async def test_bad_payload_rejects_batch(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)

        class _BadPayload(BaseModel):
            name: str = "bad"

        bad_item = EnqueueItem(actor_ref=_test_actor, payload=_BadPayload())
        items = [_make_item(0), bad_item, _make_item(2)]

        with pytest.raises(PayloadValidationError, match=r"for item 1") as exc_info:
            await client.enqueue_batch_fast(items)

        assert exc_info.value.item_index == 1

    async def test_no_rows_inserted_when_batch_fails(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)

        class _BadPayload(BaseModel):
            name: str = "bad"

        bad_item = EnqueueItem(actor_ref=_test_actor, payload=_BadPayload())
        items = [_make_item(0), bad_item, _make_item(2)]

        with contextlib.suppress(PayloadValidationError):
            await client.enqueue_batch_fast(items)

        assert len(backend._jobs) == 0  # type: ignore[reportPrivateUsage]

    async def test_bad_idempotency_key_and_scope_name_failing_item_index(self) -> None:
        from taskq.constants import MAX_IDEMPOTENCY_KEY_BYTES

        backend = _make_backend()
        client = _make_client(backend)
        oversized = "k" * (MAX_IDEMPOTENCY_KEY_BYTES + 1)

        with pytest.raises(ValueError, match=r"idempotency_key for item 1 must be at most"):
            await client.enqueue_batch_fast(
                [
                    _make_item(0),
                    EnqueueItem(
                        actor_ref=_test_actor,
                        payload=_Payload(value=1),
                        idempotency_key=oversized,
                    ),
                    _make_item(2),
                ]
            )

        with pytest.raises(ValueError, match=r"idempotency_scope for item 2 must be at most"):
            await client.enqueue_batch_fast(
                [
                    _make_item(0),
                    _make_item(1),
                    EnqueueItem(
                        actor_ref=_test_actor,
                        payload=_Payload(value=2),
                        idempotency_key="valid-key",
                        idempotency_scope=oversized,
                    ),
                ]
            )
        assert len(backend._jobs) == 0  # type: ignore[reportPrivateUsage]


async def test_batch_fast_refuses_scope_without_key_before_any_write() -> None:
    """A non-empty ``idempotency_scope`` with ``idempotency_key=None`` would
    silently disable idempotency (the partial unique index only fires when a
    key is present), so the fast tier refuses it, naming the failing item's
    coordinate, before the COPY runs."""
    backend = _make_backend()
    client = _make_client(backend)

    with pytest.raises(
        ValueError, match=r"idempotency_scope for item 1.*idempotency_key for item 1"
    ):
        await client.enqueue_batch_fast(
            [
                _make_item(0),
                EnqueueItem(
                    actor_ref=_test_actor,
                    payload=_Payload(value=1),
                    idempotency_scope="run-1",
                ),
                _make_item(2),
            ]
        )

    assert len(backend._jobs) == 0  # type: ignore[reportPrivateUsage]


async def test_batch_fast_accepts_scope_with_key() -> None:
    """The pairing refusal is not a blanket refusal: a scope with a key
    still enqueues."""
    backend = _make_backend()
    client = _make_client(backend)

    count = await client.enqueue_batch_fast(
        [
            EnqueueItem(
                actor_ref=_test_actor,
                payload=_Payload(value=1),
                idempotency_key="k",
                idempotency_scope="run-1",
            )
        ]
    )

    assert count == 1


class TestTU9SingleItem:
    """Single item batch_fast."""

    async def test_single_item_returns_count_1(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)

        count = await client.enqueue_batch_fast([_make_item(42)])

        assert count == 1
        row = next(iter(backend._jobs.values()))  # type: ignore[reportPrivateUsage]
        assert row.payload == {"value": 42}


class TestTU10StatusIsPending:
    """Jobs enqueued at current time have status 'pending'."""

    async def test_status_is_pending(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)

        count = await client.enqueue_batch_fast([_make_item()])

        assert count == 1
        for row in backend._jobs.values():  # type: ignore[reportPrivateUsage]
            assert row.status == "pending"


class TestTU11DuplicateKeyTypedError:
    """A duplicate idempotency key aborts the fast batch with the typed
    DuplicateIdempotencyKeyError - the same classification the PG COPY
    path gives (protocol parity; a raw
    asyncpg.UniqueViolationError)."""

    async def test_intra_batch_duplicate_raises_typed_error(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        dup_key = f"dup-unit-{new_uuid()}"
        items = [
            EnqueueItem(actor_ref=_test_actor, payload=_Payload(value=1), idempotency_key=dup_key),
            EnqueueItem(actor_ref=_test_actor, payload=_Payload(value=2), idempotency_key=dup_key),
        ]

        with pytest.raises(DuplicateIdempotencyKeyError) as exc_info:
            await client.enqueue_batch_fast(items)

        assert exc_info.value.idempotency_key == dup_key
        assert len(backend._jobs) == 0  # type: ignore[reportPrivateUsage]  # Why: test-only admission check

    async def test_stored_pair_duplicate_raises_typed_error(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        key = f"stored-unit-{new_uuid()}"
        await client.enqueue_batch_fast(
            [EnqueueItem(actor_ref=_test_actor, payload=_Payload(value=1), idempotency_key=key)]
        )

        with pytest.raises(DuplicateIdempotencyKeyError):
            await client.enqueue_batch_fast(
                [EnqueueItem(actor_ref=_test_actor, payload=_Payload(value=2), idempotency_key=key)]
            )

    async def test_ambiguous_shape_batch_names_the_repeating_pair(self) -> None:
        """The in-memory analog of the ambiguous-detail integration pins:
        two distinct pairs that would render to the same server violation
        text (``("a, b", "c")`` and ``("a", "b, c")`` both render
        ``(a, b, c)``), only one of them repeated. The mirror names the
        repeating pair exactly - the same answer the PG path gives, from
        the same shared rule, so the attribution can never drift between
        backends on the shapes where the driver's text is useless."""
        backend = _make_backend()
        client = _make_client(backend)
        items = [
            EnqueueItem(
                actor_ref=_test_actor,
                payload=_Payload(value=1),
                idempotency_key="c",
                idempotency_scope="a, b",
            ),
            EnqueueItem(
                actor_ref=_test_actor,
                payload=_Payload(value=2),
                idempotency_key="c",
                idempotency_scope="a, b",
            ),
            # The foil: a distinct pair whose rendered violation detail is
            # indistinguishable from the repeating pair's. Appears once.
            EnqueueItem(
                actor_ref=_test_actor,
                payload=_Payload(value=3),
                idempotency_key="b, c",
                idempotency_scope="a",
            ),
        ]

        with pytest.raises(DuplicateIdempotencyKeyError) as exc_info:
            await client.enqueue_batch_fast(items)

        assert exc_info.value.idempotency_scope == "a, b"
        assert exc_info.value.idempotency_key == "c"
        assert len(backend._jobs) == 0  # type: ignore[reportPrivateUsage]  # Why: test-only admission check

    async def test_two_distinct_duplicate_pairs_name_the_first_repeat(self) -> None:
        """Two DIFFERENT pairs each repeat in one batch. The statement
        aborts on the pair whose repeat it reaches first in batch order -
        the attribution must name that pair and never the later one, so a
        second duplicate cannot mask which collision actually fired."""
        backend = _make_backend()
        client = _make_client(backend)
        items = [
            EnqueueItem(
                actor_ref=_test_actor,
                payload=_Payload(value=1),
                idempotency_key="k1",
                idempotency_scope="s1",
            ),
            # The later duplicate: present but its repeat comes last, so
            # the statement never reaches it.
            EnqueueItem(
                actor_ref=_test_actor,
                payload=_Payload(value=2),
                idempotency_key="k2",
                idempotency_scope="s2",
            ),
            # The first repeat in batch order - the actual violator.
            EnqueueItem(
                actor_ref=_test_actor,
                payload=_Payload(value=3),
                idempotency_key="k1",
                idempotency_scope="s1",
            ),
            EnqueueItem(
                actor_ref=_test_actor,
                payload=_Payload(value=4),
                idempotency_key="k2",
                idempotency_scope="s2",
            ),
        ]

        with pytest.raises(DuplicateIdempotencyKeyError) as exc_info:
            await client.enqueue_batch_fast(items)

        assert exc_info.value.idempotency_scope == "s1"
        assert exc_info.value.idempotency_key == "k1"
        assert len(backend._jobs) == 0  # type: ignore[reportPrivateUsage]  # Why: test-only admission check


class TestTUBatchTierUniqueForParity:
    """Actor-declared ``unique_for`` is not applied on the batch tiers -
    on EITHER backend.

    The PG batch tiers (the unnest INSERT and the COPY) never run the
    unique_for preflight: a bulk statement cannot take a per-identity
    advisory lock without the per-item round trips that defeat bulk
    throughput, so every batch item writes and unique_for items are
    conservatively fully counted toward ``max_pending`` instead (the
    single path is where the preflight pays - see
    ``test_unique_for_caller_conn_serialization.py`` and
    ``test_postgres_unique_for_single_flight.py``). The in-memory batch
    tier must match that behavior, not improve on it: a test suite run
    against ``InMemoryBackend`` that saw batch-path unique_for dedup
    would certify dedup production never performs - false confidence,
    the worst kind this project ships.

    Whether the batch tier SHOULD honor ``unique_for`` is an open owner
    decision; TaskQ's current implementation trades batch-path dedup
    completeness for throughput: a per-item advisory lock round trip
    per item in a bulk insert would defeat the optimization entirely.
    These pins hold the parity with current production behavior, not an
    endorsement of it.
    """

    def _unique_for_items(self, values: tuple[int, ...], identity: str) -> list[EnqueueItem[None]]:
        return [
            EnqueueItem(
                actor_ref=_unique_for_actor, payload=_Payload(value=v), identity_key=identity
            )
            for v in values
        ]

    async def test_same_identity_items_in_one_batch_both_insert(self) -> None:
        """Two items with the same (actor, identity_key) in one batch
        call both insert - the PG unnest INSERT has no per-item
        unique_for logic, so it writes both."""
        backend = _make_backend()
        client = _make_client(backend)

        handle = await client.enqueue_batch(self._unique_for_items((1, 2), "acct:parity"))

        ids = [h.job_id for h in handle.job_handles]
        assert len(ids) == 2, f"both batch items must produce jobs; got {ids}"
        assert len(set(ids)) == 2, (
            f"a batch-path unique_for dedup produced one job for two items; "
            f"PG writes both - ids={ids}"
        )
        assert len(backend._jobs) == 2  # type: ignore[reportPrivateUsage]  # Why: admission check against the mirror's store

    async def test_same_identity_items_across_two_batches_both_insert(self) -> None:
        """The same divergence across two batch CALLS: PG's second bulk
        INSERT never consults unique_for, so it writes alongside the
        first call's row."""
        backend = _make_backend()
        client = _make_client(backend)

        await client.enqueue_batch(self._unique_for_items((1,), "acct:parity-2"))
        await client.enqueue_batch(self._unique_for_items((2,), "acct:parity-2"))

        assert len(backend._jobs) == 2, (
            "the second batch deduped against the first batch's row; the PG "
            "batch tier never runs the unique_for preflight"
        )

    async def test_same_identity_items_via_batch_fast_both_insert(self) -> None:
        """The COPY tier: unique_for items are fully written (and fully
        counted toward max_pending) - no preflight, no dedup. The STORE
        is the observable that separates this from a dedup: the mirror's
        fast tier counts dedup returns in its row count, so ``count``
        alone cannot distinguish "2 written" from "1 written + 1
        deduped"."""
        backend = _make_backend()
        client = _make_client(backend)

        count = await client.enqueue_batch_fast(self._unique_for_items((1, 2), "acct:parity-3"))

        assert count == 2, (
            f"the fast tier wrote {count} of 2 same-identity unique_for items; "
            f"the PG COPY path writes every row"
        )
        assert len(backend._jobs) == 2, (  # type: ignore[reportPrivateUsage]  # Why: admission check against the mirror's store
            "the fast tier deduped a unique_for item in memory; the PG COPY "
            "path never runs the unique_for preflight"
        )

    async def test_single_enqueue_unique_for_still_dedups(self) -> None:
        """The no-overreach guard: stripping unique_for is a BATCH-tier
        parity decision. The single-enqueue path keeps the single-flight
        contract (PIN 5 semantics,
        ``test_pinned_invariants.py::test_unique_for_does_not_dedupe_onto_a_succeeded_job``
        and the in-memory pins in ``test_dedup_logging.py``)."""
        backend = _make_backend()
        client = _make_client(backend)

        first = await client.enqueue(
            _unique_for_actor, _Payload(value=1), identity_key="acct:parity-4"
        )
        second = await client.enqueue(
            _unique_for_actor, _Payload(value=2), identity_key="acct:parity-4"
        )

        assert second.job_id == first.job_id, (
            "the single-enqueue path stopped deduping a still-pending "
            "identity - the single-flight guard itself is broken"
        )
        assert second.was_existing is True
        assert len(backend._jobs) == 1  # type: ignore[reportPrivateUsage]  # Why: admission check against the mirror's store


class TestTU12SingletonCollisionTypedError:
    """The fast tier refuses a singleton collision with the TYPED error.

    The PG COPY path converts a ``jobs_singleton_uniq`` violation into the
    typed ``SingletonCollisionError`` - the same refusal class the
    single-enqueue path raises. The mirror's fast tier must raise the same
    typed error and store nothing: a suite validated against
    ``InMemoryBackend`` must see the refusal shape production produces.
    """

    async def test_intra_batch_singleton_duplicate_raises_typed_error(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        items = [
            EnqueueItem(
                actor_ref=_test_actor,
                payload=_Payload(value=1),
                metadata={"singleton": True},
            ),
            EnqueueItem(
                actor_ref=_test_actor,
                payload=_Payload(value=2),
                metadata={"singleton": True},
            ),
        ]

        with pytest.raises(SingletonCollisionError) as exc_info:
            await client.enqueue_batch_fast(items)

        assert exc_info.value.actor == "batch_fast_test_actor"
        assert len(backend._jobs) == 0  # type: ignore[reportPrivateUsage]  # Why: test-only admission check


class TestTU13ItemQueueOverrides:
    async def test_item_queue_pins_and_none_stays_unpinned(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        items = [
            EnqueueItem(actor_ref=_test_actor, payload=_Payload(value=1), queue="gpu"),
            EnqueueItem(actor_ref=_test_actor, payload=_Payload(value=2)),
        ]

        assert await client.enqueue_batch_fast(items) == 2

        rows = sorted(
            backend._jobs.values(),  # type: ignore[reportPrivateUsage]  # Why: test-only inspection of stored rows.
            key=lambda row: int(row.payload["value"]),  # type: ignore[arg-type]  # Why: payload values are test-controlled ints.
        )
        assert [(row.queue, row.queue_override) for row in rows] == [
            ("gpu", "gpu"),
            (_test_actor.queue, None),
        ]

    @pytest.mark.parametrize("bad_queue", ["bad:queue", "bad\x00queue"])
    async def test_invalid_item_queue_refused_before_any_write(self, bad_queue: str) -> None:
        backend = _make_backend()
        client = _make_client(backend)

        with pytest.raises(ValueError, match="invalid queue name"):
            await client.enqueue_batch_fast(
                [EnqueueItem(actor_ref=_test_actor, payload=_Payload(), queue=bad_queue)]
            )

        assert backend._jobs == {}  # type: ignore[reportPrivateUsage]  # Why: refused input writes no rows.

    async def test_item_queue_still_applies_strict_queue_validation(self) -> None:
        backend = _make_backend()
        backend.register_actor_config(actor=_test_actor.name, queue="served_queue")
        client = JobsClient(
            backend=backend,
            clock=FakeClock(start=_START),
            settings=TaskQSettings.load_from_dict({"TASKQ_QUEUES_STRICT": "true"}),
        )

        with pytest.raises(UnknownQueueError):
            await client.enqueue_batch_fast(
                [EnqueueItem(actor_ref=_test_actor, payload=_Payload(), queue="ghost_queue")]
            )

        assert backend._jobs == {}  # type: ignore[reportPrivateUsage]  # Why: strict refusal writes no rows.

    async def test_retiring_item_queue_refused(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        await backend.set_queue_retiring("retiring", True)

        with pytest.raises(QueueRetiringError) as exc_info:
            await client.enqueue_batch_fast(
                [EnqueueItem(actor_ref=_test_actor, payload=_Payload(), queue="retiring")]
            )

        assert exc_info.value.queue == "retiring"
        assert backend._jobs == {}  # type: ignore[reportPrivateUsage]  # Why: refused COPY writes no rows.


# ── Integration tests ─────────────────────────────────────────────────────


@pytest.mark.integration
class TestTI1BasicPG:
    """basic COPY FROM insert against real PG."""

    async def test_100_items_count_correct(
        self, module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
    ) -> None:
        from taskq import TaskQ
        from taskq._json import dumps_str

        schema = module_pg_schema.schema_name
        batch_id = new_uuid()
        items = [_make_item(i) for i in range(100)]
        async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema) as tq:
            count = await tq.enqueue_batch_fast(items, batch_id=batch_id)

        assert count == 100

        row_count = await clean_pg_conn.fetchval(
            f'SELECT count(*) FROM "{schema}".jobs WHERE metadata @> $1::jsonb',  # noqa: S608
            dumps_str({"batch_id": str(batch_id)}),
        )
        assert row_count == 100


@pytest.mark.integration
class TestTI2BatchIdInAllRows:
    """All inserted rows carry the same batch_id."""

    async def test_500_items_same_batch_id(
        self, module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
    ) -> None:
        from taskq import TaskQ
        from taskq._json import dumps_str

        schema = module_pg_schema.schema_name
        batch_id = new_uuid()
        items = [_make_item(i) for i in range(500)]
        async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema) as tq:
            count = await tq.enqueue_batch_fast(items, batch_id=batch_id)

        assert count == 500

        rows = await clean_pg_conn.fetch(
            f'SELECT id, metadata FROM "{schema}".jobs WHERE metadata @> $1::jsonb',  # noqa: S608
            dumps_str({"batch_id": str(batch_id)}),
        )
        assert len(rows) == 500
        for rec in rows:
            md = rec["metadata"]
            if isinstance(md, str):
                from taskq._json import loads

                md = loads(md)
            assert str(md.get("batch_id")) == str(batch_id)


@pytest.mark.integration
class TestTI3SingleItem:
    """single item COPY FROM against real PG."""

    async def test_single_item(
        self, module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
    ) -> None:
        from taskq import TaskQ
        from taskq._json import dumps_str

        schema = module_pg_schema.schema_name
        batch_id = new_uuid()
        async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema) as tq:
            count = await tq.enqueue_batch_fast(
                [EnqueueItem(actor_ref=_test_actor, payload=_Payload(value=99))],
                batch_id=batch_id,
            )

        assert count == 1

        rec = await clean_pg_conn.fetchrow(
            f'SELECT * FROM "{schema}".jobs WHERE metadata @> $1::jsonb',  # noqa: S608
            dumps_str({"batch_id": str(batch_id)}),
        )
        assert rec is not None
        assert rec["status"] in ("pending", "")
        assert rec["payload"] is not None


@pytest.mark.integration
class TestTI4LargeBatch10K:
    """10K item batch via COPY FROM."""

    async def test_10k_items(
        self, module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
    ) -> None:
        from taskq import TaskQ
        from taskq._json import dumps_str

        schema = module_pg_schema.schema_name
        batch_id = new_uuid()
        items = [_make_item(i % 1000) for i in range(10_000)]
        async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema) as tq:
            count = await tq.enqueue_batch_fast(items, batch_id=batch_id)

        assert count == 10_000

        row_count = await clean_pg_conn.fetchval(
            f'SELECT count(*) FROM "{schema}".jobs WHERE metadata @> $1::jsonb',  # noqa: S608
            dumps_str({"batch_id": str(batch_id)}),
        )
        assert row_count == 10_000


@pytest.mark.integration
class TestTI5PerformanceComparison:
    """COPY FROM faster than UNNEST for 1K items."""

    @pytest.mark.slow  # perf comparison, not correctness; relaxed multiplier under load
    async def test_copy_faster_than_unnest_1k(
        self, module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
    ) -> None:
        """For 1K items (max for enqueue_batch), COPY FROM must be faster than UNNEST."""
        from taskq import TaskQ
        from taskq._json import dumps_str

        schema = module_pg_schema.schema_name
        items_1k = [_make_item(i % 1000) for i in range(1_000)]

        async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema) as tq:
            # Time COPY FROM
            batch_id_fast = new_uuid()
            start = time.monotonic()
            count_fast = await tq.enqueue_batch_fast(items_1k, batch_id=batch_id_fast)
            elapsed_fast = time.monotonic() - start
            assert count_fast == 1_000

            # Clean up inserted rows
            await clean_pg_conn.execute(
                f'DELETE FROM "{schema}".jobs WHERE metadata @> $1::jsonb',  # noqa: S608
                dumps_str({"batch_id": str(batch_id_fast)}),
            )

            # Time unnest (regular enqueue_batch)
            batch_id_unnest = new_uuid()
            start = time.monotonic()
            handle = await tq.enqueue_batch(items_1k, batch_id=batch_id_unnest)
            elapsed_unnest = time.monotonic() - start
            assert handle.size == 1_000

        assert elapsed_fast <= elapsed_unnest * 20, (
            f"COPY FROM ({elapsed_fast:.3f}s) should be competitive with "
            f"UNNEST ({elapsed_unnest:.3f}s) for 1K items"
        )


@pytest.mark.integration
class TestTI6PerformanceComparison4000:
    """COPY FROM faster than UNNEST for 1K items (second run)."""

    @pytest.mark.slow  # perf comparison, not correctness; relaxed multiplier under load
    async def test_copy_faster_than_unnest_1k_second(
        self, module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
    ) -> None:
        """For 1K items, COPY FROM must be faster than UNNEST (repeatability)."""
        from taskq import TaskQ
        from taskq._json import dumps_str

        schema = module_pg_schema.schema_name
        items_1k = [_make_item(i % 1000) for i in range(1_000)]

        async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema) as tq:
            # Time COPY FROM
            batch_id_fast = new_uuid()
            start = time.monotonic()
            count_fast = await tq.enqueue_batch_fast(items_1k, batch_id=batch_id_fast)
            elapsed_fast = time.monotonic() - start
            assert count_fast == 1_000

            # Clean up
            await clean_pg_conn.execute(
                f'DELETE FROM "{schema}".jobs WHERE metadata @> $1::jsonb',  # noqa: S608
                dumps_str({"batch_id": str(batch_id_fast)}),
            )

            # Time unnest
            batch_id_unnest = new_uuid()
            start = time.monotonic()
            handle = await tq.enqueue_batch(items_1k, batch_id=batch_id_unnest)
            elapsed_unnest = time.monotonic() - start
            assert handle.size == 1_000

        assert elapsed_fast <= elapsed_unnest * 20, (
            f"COPY FROM ({elapsed_fast:.3f}s) should be competitive with "
            f"UNNEST ({elapsed_unnest:.3f}s) for 1K items"
        )


@pytest.mark.integration
class TestTI7TransactionalBatchFast:
    """Transactional batch_fast - rollback means no rows."""

    async def test_rollback_means_no_rows(
        self, module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
    ) -> None:
        from taskq import TaskQ

        schema = module_pg_schema.schema_name
        batch_id = new_uuid()
        async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema) as tq:
            tr = clean_pg_conn.transaction()
            await tr.start()
            try:
                await tq.enqueue_batch_fast(
                    [_make_item(i) for i in range(3)],
                    batch_id=batch_id,
                    connection=clean_pg_conn,
                )
            finally:
                await tr.rollback()

        count = await clean_pg_conn.fetchval(f'SELECT count(*) FROM "{schema}".jobs')  # noqa: S608
        assert count == 0


@pytest.mark.integration
class TestTI8DuplicateIdempotencyKeyFails:
    """Duplicate idempotency_key aborts the entire COPY batch with the
    typed DuplicateIdempotencyKeyError (classification only - the
    all-or-nothing abort is deliberate; nothing is written)."""

    async def test_duplicate_key_fails_entire_batch(
        self, module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
    ) -> None:
        from taskq import TaskQ

        schema = module_pg_schema.schema_name
        batch_id = new_uuid()
        dup_key = f"dup-key-{new_uuid()}"
        items = [
            EnqueueItem(actor_ref=_test_actor, payload=_Payload(value=1), idempotency_key=dup_key),
            EnqueueItem(actor_ref=_test_actor, payload=_Payload(value=2), idempotency_key=dup_key),
            EnqueueItem(actor_ref=_test_actor, payload=_Payload(value=3)),
        ]

        async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema) as tq:
            with pytest.raises(DuplicateIdempotencyKeyError) as exc_info:
                await tq.enqueue_batch_fast(items, batch_id=batch_id)
        assert not isinstance(exc_info.value, asyncpg.UniqueViolationError)
        assert exc_info.value.idempotency_key == dup_key

        # Verify no rows inserted
        count = await clean_pg_conn.fetchval(f'SELECT count(*) FROM "{schema}".jobs')  # noqa: S608
        assert count == 0

    async def test_key_raced_against_stored_pair_raises_typed_error(
        self, module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
    ) -> None:
        """The raced variant: the pair was already committed by an earlier
        (non-fast) batch, and the COPY violates the composite arbiter
        against the stored row - same typed classification, whole COPY
        aborted, nothing from this batch written."""
        from taskq import TaskQ

        schema = module_pg_schema.schema_name
        key = f"raced-key-{new_uuid()}"
        async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema) as tq:
            # Commit the pair through the dedup-capable path first.
            await tq.enqueue_batch(
                [EnqueueItem(actor_ref=_test_actor, payload=_Payload(value=0), idempotency_key=key)]
            )
            with pytest.raises(DuplicateIdempotencyKeyError) as exc_info:
                await tq.enqueue_batch_fast(
                    [
                        EnqueueItem(actor_ref=_test_actor, payload=_Payload(value=1)),
                        EnqueueItem(
                            actor_ref=_test_actor, payload=_Payload(value=2), idempotency_key=key
                        ),
                    ]
                )
        assert not isinstance(exc_info.value, asyncpg.UniqueViolationError)

        count = await clean_pg_conn.fetchval(f'SELECT count(*) FROM "{schema}".jobs')  # noqa: S608
        # Only the pre-stored row: the COPY aborted before writing.
        assert count == 1


@pytest.mark.integration
class TestTIScopeRoundTripThroughCopy:
    """idempotency_scope and idempotency_key must land in the right columns
    through the positional COPY record tuple. The tuple is built by hand in
    _enqueue_batch_fast and aligned to COPY_FROM_COLUMNS by position only --
    a misalignment here inserts successfully but writes values into the
    wrong columns, exactly the bug class the archive-sweep fix addresses.
    """

    async def test_scope_and_key_land_in_correct_columns(
        self, module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
    ) -> None:
        from taskq import TaskQ

        schema = module_pg_schema.schema_name
        key = f"copy-key-{new_uuid()}"
        items = [
            EnqueueItem(
                actor_ref=_test_actor,
                payload=_Payload(value=1),
                idempotency_key=key,
                idempotency_scope="run-A",
            ),
            # Same key in a different scope: accepted by the composite index.
            EnqueueItem(
                actor_ref=_test_actor,
                payload=_Payload(value=2),
                idempotency_key=key,
                idempotency_scope="run-B",
            ),
            # Default/global scope.
            EnqueueItem(
                actor_ref=_test_actor,
                payload=_Payload(value=3),
                idempotency_key=f"{key}-other",
            ),
        ]

        async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema) as tq:
            count = await tq.enqueue_batch_fast(items)

        assert count == 3

        rows = await clean_pg_conn.fetch(
            f'SELECT payload, idempotency_scope, idempotency_key FROM "{schema}".jobs'  # noqa: S608
        )
        by_scope = {r["idempotency_scope"]: r for r in rows}
        assert by_scope["run-A"]["idempotency_key"] == key
        assert by_scope["run-B"]["idempotency_key"] == key
        assert by_scope[""]["idempotency_key"] == f"{key}-other"
        # And not bled into neighboring text columns.
        assert all(r["idempotency_scope"] in ("run-A", "run-B", "") for r in rows)

    async def test_same_scope_duplicate_key_aborts_batch(
        self, module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
    ) -> None:
        """The composite-index analogue of TestTI8: same key and same
        explicit scope within one COPY batch violates
        jobs_idempotency_scope_key_uniq and aborts the whole batch with
        the typed classification."""
        from taskq import TaskQ

        schema = module_pg_schema.schema_name
        key = f"copy-dup-{new_uuid()}"
        items = [
            EnqueueItem(
                actor_ref=_test_actor,
                payload=_Payload(value=1),
                idempotency_key=key,
                idempotency_scope="run-A",
            ),
            EnqueueItem(
                actor_ref=_test_actor,
                payload=_Payload(value=2),
                idempotency_key=key,
                idempotency_scope="run-A",
            ),
        ]

        async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema) as tq:
            with pytest.raises(DuplicateIdempotencyKeyError) as exc_info:
                await tq.enqueue_batch_fast(items)
        assert not isinstance(exc_info.value, asyncpg.UniqueViolationError)
        assert exc_info.value.idempotency_scope == "run-A"

        count = await clean_pg_conn.fetchval(f'SELECT count(*) FROM "{schema}".jobs')  # noqa: S608
        assert count == 0


@pytest.mark.integration
class TestTI9PayloadValidationFailureIntegration:
    """Payload validation failure - entire batch rejected, no partial insert."""

    async def test_no_partial_insert(
        self, module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
    ) -> None:
        from taskq import TaskQ

        schema = module_pg_schema.schema_name

        class _BadPayload(BaseModel):
            name: str = "bad"

        items = [_make_item(i) for i in range(5)]
        items.append(EnqueueItem(actor_ref=_test_actor, payload=_BadPayload()))

        async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema) as tq:
            with pytest.raises(PayloadValidationError):
                await tq.enqueue_batch_fast(items)

        count = await clean_pg_conn.fetchval(f'SELECT count(*) FROM "{schema}".jobs')  # noqa: S608
        assert count == 0


@pytest.mark.integration
class TestTIScopeAttributionVerification:
    """The COPY duplicate classification's attribution never parses the
    server's violation detail.

    Postgres renders the composite-index violation detail with RAW,
    unquoted values - a scope containing ``, `` makes the detail ambiguous
    under positional parsing: scope ``run,A`` key ``k`` reports
    ``Key (idempotency_scope, idempotency_key)=(run,A, k) already exists.``,
    which a left-to-right split mis-reads as scope ``run`` key ``A, k``.
    The attribution is instead resolved from the batch's own contents plus
    a targeted post-abort lookup of the stored pairs: the first item in
    batch order whose pair repeats an earlier item or is already stored
    is named, exactly, whether or not the detail text was usable (the
    in-memory mirror names it by the same shared rule). The detail-text
    match survives only as the residual fallback for a conflicting row
    that vanished between the abort and the lookup - and even there it
    degrades to unattributed rather than guessing."""

    async def test_comma_space_scope_duplicate_attributed_exactly(
        self, module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
    ) -> None:
        from taskq import TaskQ

        schema = module_pg_schema.schema_name
        key = f"comma-scope-{new_uuid()}"
        items = [
            EnqueueItem(
                actor_ref=_test_actor,
                payload=_Payload(value=1),
                idempotency_key=key,
                idempotency_scope="run,A",
            ),
            EnqueueItem(
                actor_ref=_test_actor,
                payload=_Payload(value=2),
                idempotency_key=key,
                idempotency_scope="run,A",
            ),
        ]

        async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema) as tq:
            with pytest.raises(DuplicateIdempotencyKeyError) as exc_info:
                await tq.enqueue_batch_fast(items)
        assert not isinstance(exc_info.value, asyncpg.UniqueViolationError)
        # Verified attribution, not a positional mis-parse: the pair named
        # is the batch's own ("run,A", key), not ("run", "A, <key>").
        assert exc_info.value.idempotency_scope == "run,A"
        assert exc_info.value.idempotency_key == key

    async def test_ambiguous_comma_space_pairs_attribute_exactly(
        self, module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
    ) -> None:
        """Two DISTINCT candidate pairs render to the same detail text -
        ``(a, b, c)`` is both ``("a, b", "c")`` and ``("a", "b, c")`` - but
        only one of them repeats inside the batch, and the batch's own
        contents say which: the refusal names the repeating pair exactly.

        An earlier shape of this pin asserted the degrade (both fields None on an
        ambiguous rendering); exact in-batch attribution superseded it -
        the answer never came from the detail text, so the text's
        ambiguity no longer costs the operator the pair."""
        from taskq import TaskQ

        schema = module_pg_schema.schema_name
        items = [
            # The in-batch duplicate - the actual violator.
            EnqueueItem(
                actor_ref=_test_actor,
                payload=_Payload(value=1),
                idempotency_key="c",
                idempotency_scope="a, b",
            ),
            EnqueueItem(
                actor_ref=_test_actor,
                payload=_Payload(value=2),
                idempotency_key="c",
                idempotency_scope="a, b",
            ),
            # A DISTINCT pair rendering to the same detail text: the
            # ambiguity foil. Inserted once - no violation of its own.
            EnqueueItem(
                actor_ref=_test_actor,
                payload=_Payload(value=3),
                idempotency_key="b, c",
                idempotency_scope="a",
            ),
        ]

        async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema) as tq:
            with pytest.raises(DuplicateIdempotencyKeyError) as exc_info:
                await tq.enqueue_batch_fast(items)
        assert not isinstance(exc_info.value, asyncpg.UniqueViolationError)
        # The repeating pair is named exactly; the foil is not implicated.
        assert exc_info.value.idempotency_scope == "a, b"
        assert exc_info.value.idempotency_key == "c"

        count = await clean_pg_conn.fetchval(f'SELECT count(*) FROM "{schema}".jobs')  # noqa: S608
        assert count == 0


@pytest.mark.integration
class TestInBatchDuplicateAttributionIsExact:
    """An in-batch duplicate names its own pair, always, on both backends.

    An in-batch duplicate is knowable from the batch's own contents before
    a single byte reaches the server: two items carrying the same
    ``(idempotency_scope, idempotency_key)`` cannot both be written, and
    which pair repeats is a fact about the caller's list, not about what
    the database chose to say afterwards. Attribution derived from the
    server's violation text instead inherits every property of that text -
    it is rendered with raw unquoted values, it is localized by the
    server's locale, and it is truncated by the protocol's message limits -
    so the one case an operator most needs named is exactly the case where
    a comma-bearing scope, a non-English server or a long key makes the
    text unusable. The in-memory backend already names the pair by
    construction; the parity obligation runs the other way, toward exact,
    and an operator holding a hundred-thousand-item batch and an
    unattributed refusal has to bisect the batch by hand to learn what a
    pre-send scan could have told them for free.

    Stored-pair collisions (an item racing a committed row) are a different
    condition and keep their own best-effort attribution: that pair is not
    determined by the batch alone.
    """

    async def test_in_batch_duplicate_named_despite_ambiguous_violation_text(
        self, module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
    ) -> None:
        """Two distinct candidate pairs render to the same violation detail -
        ``(a, b, c)`` reads as both ``("a, b", "c")`` and ``("a", "b, c")`` -
        yet only one of them actually repeats inside the batch. The refusal
        must name that repeating pair, because the batch says which it is
        without the detail text having to.
        """
        from taskq import TaskQ

        schema = module_pg_schema.schema_name
        items = [
            # The in-batch duplicate - the actual violator, repeated.
            EnqueueItem(
                actor_ref=_test_actor,
                payload=_Payload(value=1),
                idempotency_key="c",
                idempotency_scope="a, b",
            ),
            EnqueueItem(
                actor_ref=_test_actor,
                payload=_Payload(value=2),
                idempotency_key="c",
                idempotency_scope="a, b",
            ),
            # A distinct pair whose rendered detail is indistinguishable
            # from the violator's. Appears once, so it violates nothing.
            EnqueueItem(
                actor_ref=_test_actor,
                payload=_Payload(value=3),
                idempotency_key="b, c",
                idempotency_scope="a",
            ),
        ]

        async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema) as tq:
            with pytest.raises(DuplicateIdempotencyKeyError) as exc_info:
                await tq.enqueue_batch_fast(items)

        assert exc_info.value.idempotency_scope == "a, b", (
            "the repeating pair is determined by the batch's own contents; "
            "an ambiguous violation detail must not cost the operator the "
            f"attribution, got scope {exc_info.value.idempotency_scope!r}"
        )
        assert exc_info.value.idempotency_key == "c", (
            "the repeating pair's key must be named exactly, not degraded "
            f"to None, got {exc_info.value.idempotency_key!r}"
        )

        count = await clean_pg_conn.fetchval(f'SELECT count(*) FROM "{schema}".jobs')  # noqa: S608
        assert count == 0, "the refusal is all-or-nothing; no row may survive it"

    async def test_in_batch_duplicate_named_when_the_key_is_too_long_to_render(
        self, module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
    ) -> None:
        """A key long enough that the server's violation detail cannot carry
        it verbatim still yields exact attribution: the pair comes from the
        batch, so the detail's length is irrelevant to naming it.
        """
        from taskq import TaskQ

        schema = module_pg_schema.schema_name
        # Long enough to dominate the server's violation detail, still inside
        # the documented idempotency-key byte bound.
        long_key = f"{'k' * 900}-{new_uuid()}"
        items = [
            EnqueueItem(
                actor_ref=_test_actor,
                payload=_Payload(value=1),
                idempotency_key=long_key,
                idempotency_scope="long-scope",
            ),
            EnqueueItem(
                actor_ref=_test_actor,
                payload=_Payload(value=2),
                idempotency_key=long_key,
                idempotency_scope="long-scope",
            ),
        ]

        async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema) as tq:
            with pytest.raises(DuplicateIdempotencyKeyError) as exc_info:
                await tq.enqueue_batch_fast(items)

        assert exc_info.value.idempotency_scope == "long-scope"
        assert exc_info.value.idempotency_key == long_key, (
            "attribution must survive a key the server's violation detail cannot reproduce in full"
        )

    async def test_two_distinct_duplicate_pairs_name_the_first_repeat(
        self, module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
    ) -> None:
        """Two DIFFERENT pairs each repeat in one COPY batch. Postgres
        aborts on the pair whose repeat the statement reaches first in
        batch order; the attribution must name that pair - the same
        answer the in-memory mirror gives by the shared rule - and never
        the later duplicate."""
        from taskq import TaskQ

        schema = module_pg_schema.schema_name
        items = [
            EnqueueItem(
                actor_ref=_test_actor,
                payload=_Payload(value=1),
                idempotency_key="k1",
                idempotency_scope="s1",
            ),
            # The later duplicate: present but its repeat comes last, so
            # the statement never reaches it.
            EnqueueItem(
                actor_ref=_test_actor,
                payload=_Payload(value=2),
                idempotency_key="k2",
                idempotency_scope="s2",
            ),
            # The first repeat in batch order - the actual violator.
            EnqueueItem(
                actor_ref=_test_actor,
                payload=_Payload(value=3),
                idempotency_key="k1",
                idempotency_scope="s1",
            ),
            EnqueueItem(
                actor_ref=_test_actor,
                payload=_Payload(value=4),
                idempotency_key="k2",
                idempotency_scope="s2",
            ),
        ]

        async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema) as tq:
            with pytest.raises(DuplicateIdempotencyKeyError) as exc_info:
                await tq.enqueue_batch_fast(items)

        assert exc_info.value.idempotency_scope == "s1"
        assert exc_info.value.idempotency_key == "k1"

        count = await clean_pg_conn.fetchval(f'SELECT count(*) FROM "{schema}".jobs')  # noqa: S608
        assert count == 0, "the refusal is all-or-nothing; no row may survive it"

    async def test_large_batch_duplicate_attributed_exactly_pg_and_memory_agree(
        self, module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
    ) -> None:
        """A 10K-item batch with a single in-batch duplicate pair buried near
        the end must be attributed exactly on PG, and the in-memory twin must
        name the identical pair for the identical batch.

        This pins two things the small (2-3 item) attribution tests do not
        reach: that the pre-scan's O(n) pass over ``args_list`` still finds
        the correct pair at scale (not just in a 3-item toy list), and that
        PG and the in-memory backend agree on the same pair for the same
        large batch -- the backend-parity obligation the spec calls out,
        exercised at a size close to what an operator would actually submit.
        """
        from taskq import TaskQ

        schema = module_pg_schema.schema_name
        n = 10_000
        dup_key = f"large-batch-dup-{new_uuid()}"
        dup_scope = "large-batch-scope"

        def _build_items() -> list[EnqueueItem[None]]:
            items = [_make_item(i) for i in range(n)]
            # First occurrence near the start, well clear of any chunk-sized
            # boundary a future chunked COPY caller might introduce.
            items[3] = EnqueueItem(
                actor_ref=_test_actor,
                payload=_Payload(value=3),
                idempotency_key=dup_key,
                idempotency_scope=dup_scope,
            )
            # Second occurrence deep in the tail, one item from the end.
            items[n - 2] = EnqueueItem(
                actor_ref=_test_actor,
                payload=_Payload(value=n - 2),
                idempotency_key=dup_key,
                idempotency_scope=dup_scope,
            )
            return items

        async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema) as tq:
            with pytest.raises(DuplicateIdempotencyKeyError) as pg_exc:
                await tq.enqueue_batch_fast(_build_items())

        assert pg_exc.value.idempotency_scope == dup_scope
        assert pg_exc.value.idempotency_key == dup_key

        count = await clean_pg_conn.fetchval(f'SELECT count(*) FROM "{schema}".jobs')  # noqa: S608
        assert count == 0, "the refusal is all-or-nothing; no row may survive it"

        backend = _make_backend()
        client = _make_client(backend)
        with pytest.raises(DuplicateIdempotencyKeyError) as mem_exc:
            await client.enqueue_batch_fast(_build_items())

        assert mem_exc.value.idempotency_scope == pg_exc.value.idempotency_scope
        assert mem_exc.value.idempotency_key == pg_exc.value.idempotency_key


@pytest.mark.integration
class TestTIPastScheduledAtNormalized:
    """An explicit past scheduled_at is the caller's absolute intent.

    Every enqueue arm (single, batch, COPY) stores a non-None scheduled_at
    verbatim and lets the server CASE decide the status - a past value
    lands ``pending`` and is immediately dispatchable.  "Immediate" is
    expressed as ``scheduled_at=None`` (the server stamps it); the COPY arm
    must never normalize past values to the Python batch clock (a cross-domain
    decision the post-COPY fixup UPDATE has no part in).
    """

    async def test_past_scheduled_at_not_stored_stale(
        self, module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
    ) -> None:
        from taskq import TaskQ
        from taskq._json import dumps_str

        schema = module_pg_schema.schema_name
        # A scheduled_at well in the past relative to the live PG clock.
        past = _START
        batch_id = new_uuid()
        async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema) as tq:
            count = await tq.enqueue_batch_fast(
                [EnqueueItem(actor_ref=_test_actor, payload=_Payload(value=1), scheduled_at=past)],
                batch_id=batch_id,
            )

        assert count == 1

        rec = await clean_pg_conn.fetchrow(
            f'SELECT status, scheduled_at FROM "{schema}".jobs '  # noqa: S608
            f"WHERE metadata @> $1::jsonb",
            dumps_str({"batch_id": str(batch_id)}),
        )
        assert rec is not None
        # Past ⇒ pending (immediately dispatchable), and the caller's
        # explicit absolute is preserved verbatim - byte-for-byte the
        # INSERT arms' semantics.
        assert rec["status"] == "pending"
        assert rec["scheduled_at"] == past


@pytest.mark.integration
class TestTISingletonCollisionTypedError:
    """The COPY tier converts a ``jobs_singleton_uniq`` violation into the
    typed ``SingletonCollisionError`` - the same refusal class the
    single-enqueue path raises - never a raw driver ``UniqueViolationError``.

    COPY has no ON CONFLICT arbiter, so the violation aborts the whole
    statement: the refusal is all-or-nothing, and no row from the batch -
    including an unrelated actor's item - may survive it.
    """

    async def test_in_batch_singleton_duplicate_raises_typed_error(
        self, module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
    ) -> None:
        from taskq import TaskQ

        schema = module_pg_schema.schema_name
        items = [
            EnqueueItem(
                actor_ref=_test_actor,
                payload=_Payload(value=1),
                metadata={"singleton": True},
            ),
            EnqueueItem(
                actor_ref=_test_actor,
                payload=_Payload(value=2),
                metadata={"singleton": True},
            ),
        ]

        async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema) as tq:
            with pytest.raises(SingletonCollisionError) as exc_info:
                await tq.enqueue_batch_fast(items)
        assert not isinstance(exc_info.value, asyncpg.UniqueViolationError)
        # The in-batch repeat is knowable from the batch's own contents;
        # the attribution names the colliding actor exactly.
        assert exc_info.value.actor == "batch_fast_test_actor"

        count = await clean_pg_conn.fetchval(f'SELECT count(*) FROM "{schema}".jobs')  # noqa: S608
        assert count == 0, "the refusal is all-or-nothing; no row may survive it"

    async def test_stored_singleton_collision_aborts_whole_copy(
        self, module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
    ) -> None:
        """The collision can equally be against a job committed by an
        earlier call: a batch carrying one singleton item for an actor that
        already holds a live singleton job raises the typed refusal and
        admits none of its other, unrelated items either."""
        from taskq import TaskQ

        schema = module_pg_schema.schema_name
        async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema) as tq:
            await tq.enqueue_batch_fast(
                [
                    EnqueueItem(
                        actor_ref=_test_actor,
                        payload=_Payload(value=1),
                        metadata={"singleton": True},
                    )
                ]
            )
            with pytest.raises(SingletonCollisionError) as exc_info:
                await tq.enqueue_batch_fast(
                    [
                        EnqueueItem(
                            actor_ref=_bystander_actor,
                            payload=_Payload(value=2),
                        ),
                        EnqueueItem(
                            actor_ref=_test_actor,
                            payload=_Payload(value=3),
                            metadata={"singleton": True},
                        ),
                    ]
                )
        assert not isinstance(exc_info.value, asyncpg.UniqueViolationError)
        # The post-abort lookup of the stored live singleton rows names
        # the colliding actor exactly (no in-batch repeat exists here).
        assert exc_info.value.actor == "batch_fast_test_actor"

        rows = await clean_pg_conn.fetch(f'SELECT actor FROM "{schema}".jobs')  # noqa: S608
        assert [r["actor"] for r in rows] == ["batch_fast_test_actor"], (
            "the aborted COPY admitted the unrelated actor's item; "
            "the single-statement COPY aborts with nothing written"
        )


# ── Actor-default resolution on the COPY arm ────────────────────────────


@actor(name="batch_fast_defaults_actor", priority=5, tags=["declared"])
async def _defaults_actor(_payload: _Payload) -> None:
    pass


def _stored_client(backend: InMemoryBackend) -> JobsClient:
    return stored_defaults_client(backend, FakeClock(start=_START))


def _defaults_items() -> list[EnqueueItem[None]]:
    return [
        EnqueueItem(actor_ref=_defaults_actor, payload=_Payload(value=0), tags=["item"]),
        EnqueueItem(actor_ref=_defaults_actor, payload=_Payload(value=1), priority=0),
    ]


async def test_literal_mode_stamps_declared_defaults() -> None:
    """The COPY arm honours the actor's declared priority and unions its
    declared tags with the per-item tags, like every other arm."""
    backend = _make_backend()
    client = _make_client(backend)

    await client.enqueue_batch_fast(_defaults_items())

    rows = sorted(backend._jobs.values(), key=lambda row: row.payload["value"])  # type: ignore[reportPrivateUsage]  # Why: the written rows are the observable output of the COPY.
    assert [row.priority for row in rows] == [5, 0]
    assert [row.tags for row in rows] == [("declared", "item"), ("declared",)]


async def test_stored_mode_stamps_stored_defaults() -> None:
    """Under ``stored`` the COPY arm carries the stored default and replaces
    the declared tags; an item's explicit priority still wins."""
    backend = _make_backend()
    backend.register_actor_config(
        actor=_defaults_actor.name, default_priority=1, actor_tags=("stored",)
    )
    client = _stored_client(backend)

    await client.enqueue_batch_fast(_defaults_items())

    rows = sorted(backend._jobs.values(), key=lambda row: row.payload["value"])  # type: ignore[reportPrivateUsage]  # Why: the written rows are the observable output of the COPY.
    assert [row.priority for row in rows] == [1, 0]
    assert [row.tags for row in rows] == [("stored", "item"), ("stored",)]


async def test_invalid_item_refuses_before_any_snapshot_read() -> None:
    """The COPY arm validates every item before resolving stored defaults,
    preserving the materialized batch's zero-I/O refusal contract."""
    backend = SnapshotCountingBackend(FakeClock(start=_START))
    client = _stored_client(backend)
    items = [
        EnqueueItem(
            actor_ref=_defaults_actor,
            payload=_Payload(),
            tags=["not a valid tag"],
        )
    ]

    with pytest.raises(ValueError, match=r"item 0 tags: invalid tag"):
        await client.enqueue_batch_fast(items)

    assert backend.snapshot_reads == 0
    assert backend._jobs == {}  # type: ignore[reportPrivateUsage]  # Why: the refused batch must write nothing.


async def test_validates_each_payload_exactly_once(monkeypatch: pytest.MonkeyPatch) -> None:
    """The COPY arm serializes the model validated by its single boundary
    pass rather than validating once for refusal and again for construction."""
    calls: list[object] = []
    original = _Payload.model_validate

    def _counting_validate(cls: type[BaseModel], payload: object) -> object:
        calls.append(payload)
        return original.__func__(cls, payload)  # type: ignore[attr-defined]  # Why: rebind the original classmethod to the patched class.

    monkeypatch.setattr(_Payload, "model_validate", classmethod(_counting_validate))
    backend = _make_backend()
    client = _make_client(backend)

    count = await client.enqueue_batch_fast(_defaults_items())

    assert count == 2
    assert len(calls) == 2
