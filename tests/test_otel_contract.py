"""Pins the OpenTelemetry surface TaskQ's floors are chosen against.

The floors in pyproject.toml (`opentelemetry-api>=1.42.0` and the matching
`otel` extra) are a measured boundary, not a guess: 1.42.0 is the lowest
version the suite ran green on. These tests fail loudly if a version inside
that range stops providing what TaskQ relies on, instead of letting it surface
as an ImportError or an AttributeError somewhere deep in a metrics assertion.

They exist mainly because of one seam. `src/taskq/testing/otel.py` must
not import `HistogramDataPoint` and `NumberDataPoint` from
`opentelemetry.sdk.metrics._internal.point`, which carries no stability
guarantee at all: a private module can be renamed in any release, including a
patch. Both names turn out to be re-exported from the public
`opentelemetry.sdk.metrics.export` (verified identical objects, and listed in
its `__all__`, on 1.42.0, 1.43.0 and 1.44.0), so the import moved there and the
private dependency is gone. What is left to defend is the shape of the two
dataclasses, which the public path does not promise field-by-field.
"""

# ruff: noqa: S608  # Why: every schema interpolation is a fixture-derived test
# identifier, and every value is $-bound (the tests/web_admin/test_batch_detail_pg.py
# header's own rule for the real-PG seeding this file carries).

import asyncio
import dataclasses
from datetime import UTC, datetime, timedelta
from typing import Any, Literal
from uuid import UUID

import asyncpg
import pytest
import structlog

pytest.importorskip("opentelemetry.sdk")

# Import follows the importorskip guard above deliberately.
from opentelemetry.sdk.metrics.export import (
    HistogramDataPoint,
    NumberDataPoint,
)
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

import taskq.obs._otel as otel_mod
from taskq._ids import new_uuid
from taskq.testing.fixtures import ModulePgSchema
from taskq.testing.otel import counter_data_points, histogram_points

# The fields TaskQ actually reads, not the full dataclass. A future release may
# add fields freely; removing or renaming one of these is what breaks us.
pytestmark = [pytest.mark.otel]

_NUMBER_FIELDS_USED = frozenset({"attributes", "value"})
_HISTOGRAM_FIELDS_USED = frozenset(
    {"attributes", "count", "sum", "bucket_counts", "explicit_bounds"}
)


def test_data_points_are_importable_from_the_public_module() -> None:
    """Neither name may drift back to a private module.

    `opentelemetry.sdk.metrics.export` is the supported path. If a future
    release drops these from it, the fix is a narrow shim with a clear message,
    not a quiet reach back into `_internal`.
    """
    from opentelemetry.sdk.metrics import export

    assert "NumberDataPoint" in export.__all__
    assert "HistogramDataPoint" in export.__all__


def test_number_data_point_keeps_the_fields_taskq_reads() -> None:
    """`counter_value` and `counter_data_points` read `.value` and `.attributes`."""
    present = {f.name for f in dataclasses.fields(NumberDataPoint)}
    missing = _NUMBER_FIELDS_USED - present
    assert not missing, (
        f"NumberDataPoint no longer provides {sorted(missing)}. "
        "src/taskq/testing/otel.py reads these; adjust it and the floor together."
    )


def test_histogram_data_point_keeps_the_fields_taskq_reads() -> None:
    """`histogram_points` hands these straight to callers asserting on them."""
    present = {f.name for f in dataclasses.fields(HistogramDataPoint)}
    missing = _HISTOGRAM_FIELDS_USED - present
    assert not missing, (
        f"HistogramDataPoint no longer provides {sorted(missing)}. "
        "src/taskq/testing/otel.py returns these; adjust it and the floor together."
    )


def test_prometheus_reader_accepts_the_registry_kwarg() -> None:
    """The reason the floor is 1.42.0 and not lower.

    `opentelemetry-exporter-prometheus` 0.62b0 hard-codes the global
    REGISTRY, so isolated metric scrapes are impossible.
    0.63b0 added the public `registry=` kwarg and requires
    `opentelemetry-sdk~=1.42.0`, which is what pins the whole floor set to
    1.42.0. Measured: on 0.62b0 this suite produces 7 TypeErrors in
    tests/test_prometheus_metrics.py.
    """
    import inspect

    pytest.importorskip("opentelemetry.exporter.prometheus")
    from opentelemetry.exporter.prometheus import PrometheusMetricReader

    assert "registry" in inspect.signature(PrometheusMetricReader.__init__).parameters


# ── The memoized-tracer contract ───────────────────────────────────────
#
# ``get_tracer()`` resolves the tracer
# once per process, never per span (a per-span
# ``importlib.metadata.version`` call costs ~320µs,
# benchmarks/ab_otel_hotspots.py). The pins below hold the two halves of that design:
# the memo actually memoizes, and - the part that makes memoization
# legal - a tracer resolved before an SDK registers still rebinds to the
# real one afterwards (the API's ProxyTracer re-checks the global
# provider on every span start, opentelemetry/trace/__init__.py
# ``ProxyTracer._tracer``). Memoization must never pin the proxy/no-op
# behavior into a worker that configures its SDK later.


def test_get_tracer_resolves_once_and_memoizes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Two ``get_tracer()`` calls hit ``trace.get_tracer`` exactly once and
    return the same object - the memo is the whole optimization."""
    monkeypatch.setattr(otel_mod, "_library_tracer", None)  # pyright: ignore[reportPrivateUsage]  # Why: reset the memo so this test observes its own resolution, not one an earlier test warmed.

    import opentelemetry.trace as trace_api

    calls: list[tuple[str, str]] = []
    real_get_tracer = trace_api.get_tracer

    def counting_get_tracer(name: str, version: str | None = None, **kwargs: object):  # type: ignore[no-untyped-def]
        calls.append((name, version or ""))
        return real_get_tracer(name, version, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(trace_api, "get_tracer", counting_get_tracer)

    first = otel_mod.get_tracer()
    second = otel_mod.get_tracer()

    assert first is second
    assert calls == [(otel_mod.INSTRUMENTATION_NAME, otel_mod._version())]


def test_memoized_tracer_rebinds_after_sdk_registration(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The transition contract: a tracer memoized with no provider yields
    non-recording spans, and the same memoized object yields recording
    spans once a real provider registers. If memoization ever swaps the
    ProxyTracer for something that pins the no-op behavior, a worker that
    configures its SDK after first span goes silently dark - this pin is
    what makes the memoization safe to keep."""
    import opentelemetry.trace as trace_api

    # Force the no-provider path for the resolution (and restore whatever
    # the process had afterwards - never set the global for real).
    monkeypatch.setattr(trace_api, "_TRACER_PROVIDER", None)  # pyright: ignore[reportPrivateUsage]
    monkeypatch.setattr(otel_mod, "_library_tracer", None)  # pyright: ignore[reportPrivateUsage]

    tracer = otel_mod.get_tracer()
    pre = tracer.start_span("pre-registration")
    assert not pre.is_recording()  # Why: a method on the OTel Span API, not a property.
    pre.end()

    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    monkeypatch.setattr(trace_api, "_TRACER_PROVIDER", provider)  # pyright: ignore[reportPrivateUsage]

    # The same memoized object, now backed by the real provider.
    assert otel_mod.get_tracer() is tracer
    post = tracer.start_span("post-registration")
    assert post.is_recording()
    post.end()
    assert {s.name for s in exporter.get_finished_spans()} == {"post-registration"}


# ── Emit-site coverage (hardening wave) ──────────────────────────────────
#
# 15 of the module's ~65 emit sites had no assertion anywhere: the calls
# compiled, so their label dicts could drift (a renamed label key, a new
# unbounded label value, a swapped attribute) without any test going
# red. This section drives the top sites through their real paths (the
# terminal write, the leader prune, the shared dedup reporter, the error
# reporter, the progress flush) and pins each instrument's datapoint
# with its exact documented label set - cardinality is part of the
# contract, so the attribute dict is compared, not membership.


_INSTRUMENTS: tuple[tuple[str, str, str, str], ...] = (
    # (module attr, metric name, kind, unit) - the module-level singletons
    # the emit sites record on; the lazy instruments need only get_meter.
    ("_pool_acquire_duration", "taskq.dispatch.pool_acquire_duration", "histogram", "s"),
    ("_corrupt_dispatch_rows", "taskq.dispatch.corrupt_rows", "counter", "1"),
    ("_pruned_jobs", "taskq.pruned.jobs", "counter", "1"),
    ("_archived_jobs", "taskq.archived.jobs", "counter", "1"),
    ("_expired_archive_jobs", "taskq.expired_archive.jobs", "counter", "1"),
    ("_error_reporter_failures", "taskq.error_reporter.failures", "counter", "1"),
    ("_dead_letter_classified", "taskq.jobs.dead_letter_classified", "counter", "1"),
)


@pytest.fixture
def meter_reader(monkeypatch: pytest.MonkeyPatch) -> Any:
    """Per-test meter isolation for the emit sites under test.

    Replaces the named module singletons with instruments on a fresh
    MeterProvider, re-points ``get_meter`` so the LAZY instruments
    resolve onto the same provider, and flips ``_otel_enabled`` on (the
    root conftest's autouse guards restore both ends).
    """
    from opentelemetry.sdk.metrics import MeterProvider
    from opentelemetry.sdk.metrics.export import InMemoryMetricReader

    import taskq.obs as obs_mod

    reader = InMemoryMetricReader()
    provider = MeterProvider(metric_readers=[reader])
    meter = provider.get_meter(obs_mod.INSTRUMENTATION_NAME, otel_mod._version())

    for attr, name, kind, unit in _INSTRUMENTS:
        instrument: object
        if kind == "counter":
            instrument = meter.create_counter(name, unit=unit)
        else:
            instrument = meter.create_histogram(name, unit=unit)
        monkeypatch.setattr(otel_mod, attr, instrument)

    monkeypatch.setattr(otel_mod, "get_meter", lambda: meter)
    otel_mod.set_otel_enabled(True)
    return reader


# ── Real path: the terminal write's interruption counters ───────────────


class _TerminalConn:
    def __init__(self, row: dict[str, object] | BaseException | None) -> None:
        self._row = row

    async def fetchrow(self, _sql: str, *_args: object) -> dict[str, object] | None:
        if isinstance(self._row, BaseException):
            raise self._row
        return self._row


class _TerminalPool:
    def __init__(self, row: dict[str, object] | BaseException | None) -> None:
        self._row = row

    def acquire(self, *, timeout: float | None = None) -> Any:
        conn = _TerminalConn(self._row)

        class _Ctx:
            async def __aenter__(self) -> _TerminalConn:
                return conn

            async def __aexit__(self, *exc_info: object) -> None:
                return None

        return _Ctx()


class _ReadBackBackend:
    """Answers ``Backend.get`` with the row a committed write would leave."""

    def __init__(self, row: object) -> None:
        self._row = row

    async def get(self, _job_id: UUID) -> Any:
        return self._row


@pytest.mark.parametrize(
    ("row_status", "expected_hold"),
    [
        ("pending", "0"),
        ("scheduled", ">0"),
    ],
)
async def test_mark_interrupted_released_emits_the_documented_label_pair(
    meter_reader: Any,
    row_status: str,
    expected_hold: str,
) -> None:
    """``taskq.jobs.interrupted`` rides the REAL ``_mark_interrupted``
    release arm: one datapoint, labels exactly ``{actor, hold}`` with
    hold in ``{'0', '>0'}`` - the split an operator reads to see whether
    deploys are interrupting responsive or unresponsive actors.

    Regression caught: a label rename (``held=`` vs ``hold=``) or a third
    hold value silently breaks every dashboard built on the documented
    pair, and the counter is the only record of the interruption class.
    """
    from taskq.backend._sql_templates import render
    from taskq.backend._terminal import (
        _mark_interrupted,  # pyright: ignore[reportPrivateUsage]  # Why: the shared terminal-write body is the real path under test.
    )

    rec: dict[str, object] = {
        "outcome_branch": "released",
        "status": row_status,
        "actor": "alpha",
        "attempt": 1,
    }
    job_id, worker_id = new_uuid(), new_uuid()

    outcome = await _mark_interrupted(
        _TerminalPool(rec),  # pyright: ignore[reportArgumentType]  # Why: duck-typed pool double, the dispatcher's real input shape.
        render("taskq"),
        job_id,
        worker_id,
        attempt=1,
        hold=timedelta(seconds=10),
    )

    assert outcome == row_status
    points = counter_data_points(meter_reader, "taskq.jobs.interrupted")
    assert len(points) == 1
    assert points[0].attributes == {"actor": "alpha", "hold": expected_hold}


async def test_mark_interrupted_fenced_out_emits_the_noop_counter(
    meter_reader: Any,
) -> None:
    """The fenced-out arm (the row moved: a reclaim, a terminal write, an
    operator cancel in flight) emits ``taskq.jobs.interrupted_noop`` with
    the empty-actor label - a silent no-op on a release path is the
    failure mode the project rule names.

    Regression caught: dropping the noop instrumentation (or attributing
    a foreign actor to it) turns "the interruption looked released but
    never landed" back into an undetectable incident.
    """
    from taskq.backend._sql_templates import render
    from taskq.backend._terminal import _mark_interrupted  # pyright: ignore[reportPrivateUsage]

    job_id, worker_id = new_uuid(), new_uuid()

    outcome = await _mark_interrupted(
        _TerminalPool(None),  # pyright: ignore[reportArgumentType]
        render("taskq"),
        job_id,
        worker_id,
        attempt=1,
        hold=timedelta(seconds=10),
    )

    assert outcome == "noop"
    points = counter_data_points(meter_reader, "taskq.jobs.interrupted_noop")
    assert len(points) == 1
    assert points[0].attributes == {"actor": ""}


async def test_a_recovered_interruption_emits_the_release_counter(
    meter_reader: Any,
) -> None:
    """A committed release whose acknowledgement died still counts as released.

    The first transport call raises before the backend can emit anything, the
    retry fences, and the read-back proves the release. The recovered outcome
    must carry the same counter as an ordinarily acknowledged release.
    """
    from taskq.backend._sql_templates import render
    from taskq.backend._terminal import _mark_interrupted  # pyright: ignore[reportPrivateUsage]
    from taskq.testing.jobs import make_job_row
    from taskq.worker._handlers import _terminal_write_with_retry  # pyright: ignore[reportPrivateUsage]
    from taskq.worker._terminal_ack_recovery import interrupted_ack_recovery

    worker_id = new_uuid()
    job = make_job_row(actor="alpha", locked_by_worker=worker_id)
    committed = dataclasses.replace(
        job,
        status="scheduled",
        locked_by_worker=None,
        lock_expires_at=None,
        interrupt_count=job.interrupt_count + 1,
    )

    ack = interrupted_ack_recovery(
        backend=_ReadBackBackend(committed),  # pyright: ignore[reportArgumentType]  # Why: the recovery seam needs only Backend.get.
        job=job,
    )
    transports = iter(
        (
            _TerminalPool(OSError("connection reset by peer (after COMMIT)")),
            _TerminalPool(None),
        )
    )

    async def write() -> Literal["pending", "scheduled", "failed:DeadlineExceeded", "noop"]:
        return await _mark_interrupted(
            next(transports),  # pyright: ignore[reportArgumentType]  # Why: duck-typed pool double, the terminal write's real input shape.
            render("taskq"),
            job.id,
            worker_id,
            attempt=job.attempt,
            claim_epoch=job.claim_epoch,
            hold=timedelta(seconds=10),
        )

    outcome = await _terminal_write_with_retry(
        write,
        log=structlog.get_logger("test"),
        job=job,
        write_name="mark_interrupted",
        is_fence_miss=ack.is_fence_miss,
        recover_committed=ack.recover_committed,
    )

    assert outcome == "scheduled"
    points = counter_data_points(meter_reader, "taskq.jobs.interrupted")
    assert len(points) == 1
    assert points[0].attributes == {"actor": "alpha", "hold": ">0"}
    noop_points = counter_data_points(meter_reader, "taskq.jobs.interrupted_noop")
    assert len(noop_points) == 1, "the retry's declined call remains separately visible"


@pytest.mark.parametrize(
    "order", ["write-first", "read-back-first"], ids=["write-first", "read-back-first"]
)
async def test_one_release_is_counted_once_however_many_writers_observe_it(
    meter_reader: Any,
    order: str,
) -> None:
    """The interrupt counter counts releases, not observations.

    A shutdown release has two observers: the statement that closed the claim
    (the consumer's arm, or the RELEASING phase whichever won the fence) and
    the read-back that proves a committed write whose acknowledgement was
    lost. Either can run first, and both derive the same labels from the row,
    so one claim stays one increment. Regression caught: a claim-keyless
    counter double-counts exactly the race where the RELEASING phase lands
    while the consumer's write is retrying.
    """
    from taskq.backend._sql_templates import render
    from taskq.backend._terminal import _mark_interrupted  # pyright: ignore[reportPrivateUsage]
    from taskq.testing.jobs import make_job_row
    from taskq.worker._terminal_ack_recovery import interrupted_ack_recovery

    worker_id = new_uuid()
    job = make_job_row(actor="alpha", locked_by_worker=worker_id)
    committed = dataclasses.replace(
        job,
        status="scheduled",
        locked_by_worker=None,
        lock_expires_at=None,
        interrupt_count=job.interrupt_count + 1,
    )

    ack = interrupted_ack_recovery(
        backend=_ReadBackBackend(committed),  # pyright: ignore[reportArgumentType]  # Why: the recovery seam needs only Backend.get.
        job=job,
    )

    async def write() -> str:
        return await _mark_interrupted(
            _TerminalPool(
                {
                    "outcome_branch": "released",
                    "status": committed.status,
                    "actor": committed.actor,
                    "attempt": committed.attempt,
                }
            ),  # pyright: ignore[reportArgumentType]  # Why: duck-typed pool double, the terminal write's real input shape.
            render("taskq"),
            job.id,
            worker_id,
            attempt=job.attempt,
            claim_epoch=job.claim_epoch,
            hold=timedelta(seconds=10),
        )

    if order == "write-first":
        assert await write() == "scheduled"
        assert await ack.recover_committed() == "scheduled"
    else:
        assert await ack.recover_committed() == "scheduled"
        assert await write() == "scheduled"

    points = counter_data_points(meter_reader, "taskq.jobs.interrupted")
    assert len(points) == 1
    assert points[0].attributes == {"actor": "alpha", "hold": ">0"}
    assert points[0].value == 1, "one claim is one release, not one per observer"


def test_release_deduplication_evicts_oldest_completed_claims(
    meter_reader: Any,
) -> None:
    """The deduplication history forgets claims beyond its bounded window.

    Re-observing the oldest claim is deliberate: its second increment is the
    public signal that 4,096 newer releases evicted its key. Embedded workers
    can restart in one process, so completed claims cannot accumulate forever.
    """
    oldest = new_uuid()

    def release(job_id: UUID) -> None:
        otel_mod.record_job_interrupted(
            "alpha",
            held=False,
            job_id=job_id,
            attempt=1,
            claim_epoch=1,
        )

    release(oldest)
    for _ in range(4096):
        release(new_uuid())
    release(oldest)

    points = counter_data_points(meter_reader, "taskq.jobs.interrupted")
    assert len(points) == 1
    assert points[0].value == 4098


def test_an_external_caller_without_a_claim_identity_counts_every_call(
    meter_reader: Any,
) -> None:
    """The published call shape predates the claim key and still counts.

    ``record_job_interrupted(actor, held=...)`` is the documented surface an
    embedder or downstream tool calls; the claim identity is optional, and a
    caller that cannot present it increments per call, the contract the
    helper always had. A job id alone is not a claim identity either (the
    attempt is what separates one release of a job from the next), so it
    counts per call too.
    """
    otel_mod.record_job_interrupted("alpha", held=True)
    otel_mod.record_job_interrupted("alpha", held=True)
    otel_mod.record_job_interrupted("beta", held=False, job_id=new_uuid())

    points = counter_data_points(meter_reader, "taskq.jobs.interrupted")
    assert len(points) == 2
    alpha = [p for p in points if p.attributes == {"actor": "alpha", "hold": ">0"}]
    beta = [p for p in points if p.attributes == {"actor": "beta", "hold": "0"}]
    assert len(alpha) == 1 and alpha[0].value == 2
    assert len(beta) == 1 and beta[0].value == 1


@pytest.mark.parametrize(
    ("hold", "expected_status", "expected_hold"),
    [
        (timedelta(0), "pending", "0"),
        (timedelta(seconds=10), "scheduled", ">0"),
    ],
    ids=["immediate", "held"],
)
async def test_in_memory_mark_interrupted_matches_postgres_counter_contract(
    meter_reader: Any,
    hold: timedelta,
    expected_status: str,
    expected_hold: str,
) -> None:
    """``InMemoryBackend.mark_interrupted`` emits the same claim-deduplicated
    counters as PostgreSQL for acknowledged, fenced-out, and recovered releases."""
    from datetime import UTC, datetime

    from taskq._ids import new_job_id
    from taskq.backend._protocol import EnqueueArgs
    from taskq.testing.clock import FakeClock
    from taskq.testing.in_memory import InMemoryBackend
    from taskq.worker._handlers import _terminal_write_with_retry  # pyright: ignore[reportPrivateUsage]
    from taskq.worker._terminal_ack_recovery import interrupted_ack_recovery

    start = datetime(2026, 1, 1, tzinfo=UTC)
    backend = InMemoryBackend(clock=FakeClock(start=start))
    backend.register_actor_config(actor="alpha")
    worker_id = backend._worker_id  # pyright: ignore[reportPrivateUsage]  # Why: test-only; matches the runner's registered worker id on InMemoryBackend.

    # Enqueue and claim both jobs up front so an immediate release of the first
    # job cannot be re-claimed ahead of the second.
    acked_id, recovered_id = new_job_id(), new_job_id()
    for jid in (acked_id, recovered_id):
        await backend.enqueue(
            EnqueueArgs(
                id=jid,
                actor="alpha",
                queue="default",
                payload={},
                max_attempts=3,
                retry_kind="transient",
                scheduled_at=start,
            )
        )
    claimed = await backend.dispatch_batch(worker_id, ["default"], 2, timedelta(seconds=60))
    assert len(claimed) == 2
    acked_job, recovered_job = claimed

    # 1. Acknowledged release emits taskq.jobs.interrupted once and zero noops.
    outcome = await backend.mark_interrupted(
        acked_job.id,
        worker_id,
        attempt=acked_job.attempt,
        claim_epoch=acked_job.claim_epoch,
        hold=hold,
    )
    assert outcome == expected_status

    # 2. A second call on the already-released claim fences out and emits noop.
    fenced = await backend.mark_interrupted(
        acked_job.id,
        worker_id,
        attempt=acked_job.attempt,
        claim_epoch=acked_job.claim_epoch,
        hold=hold,
    )
    assert fenced == "noop"

    # 3. A committed release with a lost acknowledgement recovers via read-back
    # and still counts the claim once (never double-counted by statement + read-back).
    ack = interrupted_ack_recovery(backend, recovered_job)
    calls = 0

    async def write_with_lost_ack() -> Literal[
        "pending", "scheduled", "failed:DeadlineExceeded", "noop"
    ]:
        nonlocal calls
        calls += 1
        result = await backend.mark_interrupted(
            recovered_job.id,
            worker_id,
            attempt=recovered_job.attempt,
            claim_epoch=recovered_job.claim_epoch,
            hold=hold,
        )
        if calls == 1:
            raise OSError("connection reset by peer (after COMMIT)")
        return result

    recovered_outcome = await _terminal_write_with_retry(
        write_with_lost_ack,
        log=structlog.get_logger("test"),
        job=recovered_job,
        write_name="mark_interrupted",
        is_fence_miss=ack.is_fence_miss,
        recover_committed=ack.recover_committed,
    )
    assert recovered_outcome == expected_status

    points = counter_data_points(meter_reader, "taskq.jobs.interrupted")
    assert len(points) == 1
    assert points[0].attributes == {"actor": "alpha", "hold": expected_hold}
    assert points[0].value == 2
    noop_points = counter_data_points(meter_reader, "taskq.jobs.interrupted_noop")
    assert len(noop_points) == 1
    assert noop_points[0].attributes == {"actor": ""}
    assert noop_points[0].value == 2


# ── Real path: the leader prune's archive counters ───────────────────────
#
# The counter-contract arms run the real sweeps over the module's real
# pool (the tests/test_leader_prune.py seeding): the rows the sweeps
# archive and hard-delete are real rows, so the counters' (actor, status)
# labels and values are the database's own answer.


async def _seed_terminal_job(
    conn: asyncpg.Connection,
    schema: str,
    *,
    status: str,
    finished_at: datetime,
    actor: str = "alpha",
    queue: str = "default",
) -> Any:
    jid = new_uuid()
    now = datetime.now(UTC)
    await conn.execute(
        f"""INSERT INTO "{schema}".jobs (
            id, actor, queue, payload, max_attempts, retry_kind,
            status, priority, scheduled_at, schedule_to_close,
            finished_at, metadata, payload_schema_ver
        ) VALUES (
            $1, $2, $3, '{{"v": 1}}'::jsonb, 3, 'transient',
            $4::{schema}.job_status, 0, $5, $6, $7, '{{}}'::jsonb, 1
        )""",
        jid,
        actor,
        queue,
        status,
        now,
        now + timedelta(hours=1),
        finished_at,
    )
    return jid


async def _seed_expired_archive_row(
    conn: asyncpg.Connection,
    schema: str,
    *,
    status: str,
    expire_at: datetime,
    actor: str = "alpha",
    queue: str = "default",
) -> Any:
    jid = new_uuid()
    now = datetime.now(UTC)
    await conn.execute(
        f"""INSERT INTO "{schema}".jobs_archive (
            id, actor, queue, payload, max_attempts, retry_kind,
            status, priority, scheduled_at, schedule_to_close,
            finished_at, archived_at, expire_at, metadata, payload_schema_ver
        ) VALUES (
            $1, $2, $3, '{{"v": 1}}'::jsonb, 3, 'transient',
            $4::{schema}.job_status, 0, $5, $6, $7, $8, $9, '{{}}'::jsonb, 1
        )""",
        jid,
        actor,
        queue,
        status,
        now,
        now + timedelta(hours=1),
        now - timedelta(days=40),
        now - timedelta(days=39),
        expire_at,
    )
    return jid


async def test_prune_terminal_jobs_emits_paired_prune_and_archive_counters(
    meter_reader: Any,
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The fleet-wide prune arm records ``taskq.pruned.jobs`` and
    ``taskq.archived.jobs`` together, per (actor, status) group, from the
    write statement's RETURNING - the real ``prune_terminal_jobs`` loop,
    batch statement by batch statement, over real rows.

    Regression caught: the two counters ride the same row loop; a drift
    that records one without the other (a refactor adding an early
    ``continue``) makes the prune total and the archive total disagree -
    exactly the dashboard anomaly the paired emit exists to prevent.
    """
    from taskq.worker._leader_shared import prune_terminal_jobs

    schema = module_pg_schema.schema_name
    old = datetime.now(UTC) - timedelta(days=40)
    for _ in range(2):
        await _seed_terminal_job(clean_pg_conn, schema, status="succeeded", finished_at=old)

    result = await prune_terminal_jobs(
        clean_pg_conn,
        retention_per_status={"succeeded": timedelta(days=1)},
        archive_retention=timedelta(days=30),
        schema=schema,
    )

    assert result.total_deleted == 2
    archived = counter_data_points(meter_reader, "taskq.archived.jobs")
    assert len(archived) == 1
    assert archived[0].attributes == {"status": "succeeded"}
    assert archived[0].value == 2
    pruned = counter_data_points(meter_reader, "taskq.pruned.jobs")
    assert len(pruned) == 1
    assert pruned[0].attributes == {"actor": "alpha", "status": "succeeded"}
    assert pruned[0].value == 2


async def test_archive_expiry_sweep_emits_the_expiry_counter(
    meter_reader: Any,
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The archive expiry sweep records ``taskq.expired_archive.jobs`` per
    status group from the hard-delete's RETURNING, through the real
    ``archive_expiry_sweep`` drain over real expired archive rows.

    Regression caught: this is the sweep that hard-deletes expired
    archive rows; its counter disappearing (a refactor renaming the
    instrument the loop closes over) would make archive growth look
    unbounded while the rows were actually being dropped.
    """
    from taskq.worker._leader_shared import archive_expiry_sweep

    schema = module_pg_schema.schema_name
    for _ in range(3):
        await _seed_expired_archive_row(
            clean_pg_conn,
            schema,
            status="failed",
            expire_at=datetime.now(UTC) - timedelta(hours=1),
        )

    result = await archive_expiry_sweep(clean_pg_conn, schema=schema)

    assert result.total_deleted == 3
    points = counter_data_points(meter_reader, "taskq.expired_archive.jobs")
    assert len(points) == 1
    assert points[0].attributes == {"status": "failed"}
    assert points[0].value == 3


# ── Real path: the shared dedup reporter and the error reporter ─────────


async def test_enqueue_dedup_reporter_emits_the_documented_reason_label(
    meter_reader: Any,
) -> None:
    """``taskq.enqueue.dedups`` rides the shared seam
    (``_log_enqueue_dedup``) every dedup site reports through, labelled
    with the bounded reason enum - the rate signal that survives the
    per-hit WARNING budget at batch scale.

    Regression caught: a site reporting through a private counter (or a
    reason string outside the enum) splits the dedup rate across
    instruments the budget-bounded log arm was supposed to replace.
    """
    from taskq.backend._enqueue import _log_enqueue_dedup  # pyright: ignore[reportPrivateUsage]
    from taskq.testing.jobs import make_job_row

    _log_enqueue_dedup(make_job_row(status="running"), dedup_reason="idempotency_key")

    points = counter_data_points(meter_reader, "taskq.enqueue.dedups")
    assert len(points) == 1
    assert points[0].attributes == {"dedup_reason": "idempotency_key"}


async def test_failing_error_reporter_emits_its_type_label(
    meter_reader: Any,
) -> None:
    """A reporter whose ``report()`` raises is counted on
    ``taskq.error_reporter.failures`` with the reporter CLASS NAME - the
    real ``invoke_error_reporter`` defensive wrap.

    Regression caught: the counter is the only signal that a vendor hook
    (Sentry forwarder, DLQ writer) is silently eating every terminal
    failure; a label rename orphans the alert that watches for it.
    """
    from taskq.obs.error_reporter import invoke_error_reporter
    from taskq.testing.jobs import make_job_row

    class _BoomReporter:
        async def report(self, job: object, exception: BaseException) -> None:
            raise RuntimeError("boom")

    await invoke_error_reporter(_BoomReporter(), make_job_row(status="failed"), RuntimeError("x"))

    points = counter_data_points(meter_reader, "taskq.error_reporter.failures")
    assert len(points) == 1
    assert points[0].attributes == {"reporter_type": "_BoomReporter"}


# ── Real path: the progress flush's two failure stages ───────────────────


class _FlushPool:
    """Pool double for ``_flush_buffer``: the acquire itself can fail (the
    pool-stage arm) or hand out a conn whose statement fails (the
    per-job arm)."""

    def __init__(self, conn: object | None, acquire_error: Exception | None = None) -> None:
        self._conn = conn
        self._acquire_error = acquire_error

    def acquire(self, timeout: float | None = None) -> Any:
        del timeout  # The stage split is the contract under test, not the checkout bound.
        if self._acquire_error is not None:
            raise self._acquire_error
        conn = self._conn

        class _Ctx:
            async def __aenter__(self) -> object:
                return conn

            async def __aexit__(self, *exc_info: object) -> None:
                return None

        return _Ctx()


@pytest.mark.parametrize(
    ("scenario", "expected_stage", "expected_error_type"),
    [
        ("acquire_fails", "pool", "RuntimeError"),
        ("statement_fails", "per_job", "ValueError"),
    ],
)
async def test_progress_flush_failures_carry_the_stage_split(
    meter_reader: Any,
    scenario: str,
    expected_stage: str,
    expected_error_type: str,
) -> None:
    """``taskq.progress.flush_failures`` keeps the pool/per_job stages
    distinguishable - the two are materially different incidents (every
    job's progress lost vs one job's delta lost) and must never fold
    into one label - through the REAL ``_flush_buffer`` failure arms.

    Regression caught: an alert rule keys on ``stage='pool'`` for the
    page-now condition; folding the stages (or renaming the label) makes
    a pool outage read as per-job noise.
    """
    from taskq.progress._buffer import _ProgressBuffer  # pyright: ignore[reportPrivateUsage]
    from taskq.progress._flush import _flush_buffer  # pyright: ignore[reportPrivateUsage]

    job_id, worker_id = new_uuid(), new_uuid()
    buffer = _ProgressBuffer(job_id=job_id, base_seq=0, attempt=1)
    buffers: dict[UUID, _ProgressBuffer] = {}

    if scenario == "acquire_fails":
        pool: Any = _FlushPool(conn=None, acquire_error=RuntimeError("pool exhausted"))
    else:

        class _FailingConn:
            async def fetchrow(self, _sql: str, *_args: object) -> object:
                raise ValueError("value too long for column")

        pool = _FlushPool(conn=_FailingConn())

    await _flush_buffer(pool, "taskq", job_id, worker_id, buffer, buffers)

    points = counter_data_points(meter_reader, "taskq.progress.flush_failures")
    assert len(points) == 1
    assert points[0].attributes == {"stage": expected_stage, "error_type": expected_error_type}


def test_progress_flush_statement_timeout_records_per_job_stage(
    meter_reader: Any,
) -> None:
    """A stalled ``fetchrow`` bounded by ``acquire_timeout`` records ``stage="per_job"``."""
    from taskq.progress._buffer import _ProgressBuffer  # pyright: ignore[reportPrivateUsage]
    from taskq.progress._flush import _flush_buffer  # pyright: ignore[reportPrivateUsage]
    from tests._progress_pool_doubles import StallingCheckoutPool
    from tests._virtual_clock import run_virtual

    async def scenario() -> None:
        job_id, worker_id = new_uuid(), new_uuid()
        buffer = _ProgressBuffer(job_id=job_id, base_seq=0, attempt=1)
        buffer.pending_seq_delta = 1
        buffer.dirty = True
        pool = StallingCheckoutPool(stall="statement")
        await _flush_buffer(
            pool,  # pyright: ignore[reportArgumentType]  # Why: only acquire/fetchrow are reached on the stalled-statement path.
            "taskq",
            job_id,
            worker_id,
            buffer,
            {job_id: buffer},
            acquire_timeout=1.5,
        )

    run_virtual(scenario)

    [point] = counter_data_points(meter_reader, "taskq.progress.flush_failures")
    assert point.attributes == {"stage": "per_job", "error_type": "TimeoutError"}
    assert point.value == 1


async def test_flush_tick_pool_failures_log_once_per_batch_and_count_every_lost_flush(
    meter_reader: Any,
) -> None:
    """A saturated pool in a tick logs one pool-error per failed batch while
    the counter still counts every lost flush.

    The two channels count different units on purpose: the log is the incident
    record (33 dirty jobs over two row-batches are two failed batches, and one
    ERROR line per batch keeps a saturated pool from flooding the log every
    coalesce window), while the counter keeps the per-flush unit the
    pool-getter arm and the batch statement arm already use, so one
    ``stage="pool"`` increment always means one job's lost flush and an alert
    baseline tuned to that unit neither under- nor over-triggers. A checkout
    that times out loses every job in its batch, so the accurate count of
    lost flushes is 33, not 2.
    """
    from taskq.progress._buffer import _ProgressBuffer  # pyright: ignore[reportPrivateUsage]
    from taskq.progress._flush import (  # pyright: ignore[reportPrivateUsage]
        _FLUSH_BATCH_ROWS,
        _flush_dirty_set,
    )
    from tests._ratelimit_pool_doubles import RecordingCheckoutPool

    buffers: dict[UUID, _ProgressBuffer] = {}
    for _ in range(_FLUSH_BATCH_ROWS + 1):
        job_id = new_uuid()
        buf = _ProgressBuffer(job_id=job_id, base_seq=0, attempt=1)
        buf.pending_seq_delta = 1
        buf.pending_state["step"] = 1
        buf.dirty = True
        buffers[job_id] = buf

    with structlog.testing.capture_logs() as logs:
        await _flush_dirty_set(
            RecordingCheckoutPool(times_out=True),  # pyright: ignore[reportArgumentType]  # Why: only acquire(timeout=...) is reached on the saturated path.
            "taskq",
            new_uuid(),
            buffers,
            list(buffers.items()),
        )

    records = [entry for entry in logs if entry.get("event") == "progress-flush-pool-error"]
    assert sorted(entry["job_count"] for entry in records) == [1, _FLUSH_BATCH_ROWS], (
        f"one incident log per failed batch, got {records}"
    )

    [point] = counter_data_points(meter_reader, "taskq.progress.flush_failures")
    assert point.attributes == {"stage": "pool", "error_type": "TimeoutError"}
    assert point.value == len(buffers), (
        f"every lost flush counts ({len(buffers)}), not one per failed batch (2): {point.value}"
    )


def test_progress_flush_tick_timeout_carries_the_tick_stage(meter_reader: Any) -> None:
    """A tick that overruns its deadline records the ``tick`` stage.

    The stage is what separates "one connection could not be checked out"
    from "the whole tick was cancelled", which an operator pages on
    differently: a stalled tick means a slow statement or a wedged pool and
    the flush loop is falling behind, while a pool-stage failure is a lost
    batch that the next tick retries.
    """
    from taskq.progress._buffer import _ProgressBuffer  # pyright: ignore[reportPrivateUsage]
    from taskq.progress._flush import progress_flush_loop  # pyright: ignore[reportPrivateUsage]
    from taskq.worker._watchdog import LoopLiveness
    from tests._progress_pool_doubles import StallingCheckoutPool
    from tests._virtual_clock import run_virtual

    job_id, worker_id = new_uuid(), new_uuid()
    coalesce_interval = 0.5
    pool = StallingCheckoutPool(stall="statement")

    async def scenario() -> None:
        loop = asyncio.get_running_loop()
        buf = _ProgressBuffer(job_id=job_id, base_seq=0, attempt=1)
        buf.pending_seq_delta = 1
        buf.dirty = True
        shutdown = asyncio.Event()
        loop.call_later(coalesce_interval, shutdown.set)
        await progress_flush_loop(
            lambda: pool,  # pyright: ignore[reportArgumentType]  # Why: only acquire/statement are reached on the stalled path.
            "taskq",
            worker_id,
            {job_id: buf},
            coalesce_interval,
            shutdown,
            liveness=LoopLiveness(grace_factor=3.0, stale_floor=0.5, clock=loop.time),
            acquire_timeout=5.0,
        )

    run_virtual(scenario)

    [point] = counter_data_points(meter_reader, "taskq.progress.flush_failures")
    assert point.attributes == {"stage": "tick", "error_type": "TimeoutError"}
    assert point.value == 1


def test_progress_flush_tick_timeout_counts_only_unrecorded_unflushed_jobs(
    meter_reader: Any,
) -> None:
    """``stage="tick"`` counts remaining unrecorded dirty jobs with zero double-counting.

    When batch 0 already failed at ``stage="pool"`` (32 jobs) and batch 1 then
    stalls until the tick deadline (32 jobs), the counter records 32 under
    ``stage="pool"`` and 32 under ``stage="tick"``, summing to the exact 64
    lost job flush attempts, while ``progress-flush-tick-timeout`` logs both
    ``dirty_jobs=64`` and ``unflushed_jobs=32``.
    """
    from collections.abc import AsyncGenerator
    from contextlib import asynccontextmanager

    from taskq.progress._buffer import _ProgressBuffer  # pyright: ignore[reportPrivateUsage]
    from taskq.progress._flush import (  # pyright: ignore[reportPrivateUsage]
        _FLUSH_BATCH_ROWS,
        progress_flush_loop,
    )
    from tests._virtual_clock import run_virtual

    total_jobs = 2 * _FLUSH_BATCH_ROWS
    coalesce_interval = 0.5
    acquire_timeout = 1.0

    class _FailFirstThenStallPool:
        def __init__(self) -> None:
            self.calls = 0

        @asynccontextmanager
        async def acquire(self, *, timeout: float | None = None) -> AsyncGenerator[Any, None]:  # noqa: ASYNC109  # Why: mirrors asyncpg.Pool.acquire's signature.
            del timeout
            self.calls += 1
            if self.calls == 1:
                raise RuntimeError("transient pool checkout failure")
            yield self

        async def fetch(self, *_args: object) -> list[dict[str, object]]:
            await asyncio.Event().wait()
            return []  # pragma: no cover  # Why: this batch intentionally stalls.

    async def scenario() -> None:
        loop = asyncio.get_running_loop()
        buffers: dict[UUID, _ProgressBuffer] = {}
        for _ in range(total_jobs):
            job_id = new_uuid()
            buf = _ProgressBuffer(job_id=job_id, base_seq=0, attempt=1)
            buf.pending_seq_delta = 1
            buf.dirty = True
            buffers[job_id] = buf
        shutdown = asyncio.Event()
        loop.call_later(coalesce_interval + 0.05, shutdown.set)
        pool = _FailFirstThenStallPool()

        with structlog.testing.capture_logs() as logs:
            await progress_flush_loop(
                lambda: pool,  # pyright: ignore[reportArgumentType]  # Why: only acquire/fetch are reached on this path.
                "taskq",
                new_uuid(),
                buffers,
                coalesce_interval,
                shutdown,
                acquire_timeout=acquire_timeout,
            )

        [timeout_log] = [e for e in logs if e.get("event") == "progress-flush-tick-timeout"]
        assert timeout_log["dirty_jobs"] == total_jobs
        assert timeout_log["unflushed_jobs"] == _FLUSH_BATCH_ROWS

    run_virtual(scenario)

    points: dict[tuple[object, object], float] = {}
    for point in counter_data_points(meter_reader, "taskq.progress.flush_failures"):
        attrs = point.attributes
        assert attrs is not None
        points[(attrs["stage"], attrs["error_type"])] = point.value
    assert points == {
        ("pool", "RuntimeError"): _FLUSH_BATCH_ROWS,
        ("tick", "TimeoutError"): _FLUSH_BATCH_ROWS,
    }
    assert sum(points.values()) == total_jobs


# ── Label pins: the remaining unasserted emit sites ──────────────────────


def test_remaining_emit_sites_record_their_exact_documented_labels(
    meter_reader: Any,
) -> None:
    """The single-instrument emit sites whose labels had no pin: the
    pool-acquire histogram, the corrupt-dispatch-row counter, the
    queue-wait histogram, the ratelimit dependency-failure counter, and
    the keyed-reclaim drain trio (failure / duration / rows), and the
    dead-letter classification counter.

    Regression caught: each attribute dict is compared EXACTLY - a new
    unbounded label value (a queue name skipping ``_bounded_queue``), a
    swapped label key, or a spill of caller-controlled strings into a
    label set breaks the pin before it breaks the metric store's
    cardinality budget.
    """
    otel_mod.record_pool_acquire_duration("invoices", 0.25)
    otel_mod.record_corrupt_dispatch_row("invoices", "payload")
    otel_mod.record_queue_wait("alpha", "invoices", 1.5)
    otel_mod.record_ratelimit_acquire_dependency_failure("ConnectionError")
    otel_mod.record_reservation_reclaim_drain_failure("TimeoutError")
    otel_mod.record_reservation_reclaim_drain_duration(0.75)
    otel_mod.record_reservation_reclaim_drain_rows(7)
    otel_mod.record_dead_letter_classified("prune_ready", 3)

    acquire_points = histogram_points(meter_reader, "taskq.dispatch.pool_acquire_duration")
    assert len(acquire_points) == 1
    assert acquire_points[0].attributes == {"queue": "invoices"}

    corrupt = counter_data_points(meter_reader, "taskq.dispatch.corrupt_rows")
    assert len(corrupt) == 1
    assert corrupt[0].attributes == {"queue": "invoices", "column": "payload"}

    wait_points = histogram_points(meter_reader, "taskq.jobs.queue_wait_seconds")
    assert len(wait_points) == 1
    assert wait_points[0].attributes == {"actor": "alpha", "queue": "invoices"}

    dependency = counter_data_points(meter_reader, "taskq.ratelimit.acquire_dependency_failures")
    assert len(dependency) == 1
    assert dependency[0].attributes == {"error_type": "ConnectionError"}

    drain_failure = counter_data_points(meter_reader, "taskq.ratelimit.reclaim_drain_failures")
    assert len(drain_failure) == 1
    assert drain_failure[0].attributes == {"error_type": "TimeoutError"}

    drain_duration = histogram_points(meter_reader, "taskq.ratelimit.reclaim_drain_duration")
    assert len(drain_duration) == 1
    assert drain_duration[0].attributes == {}, "the duration histogram carries no labels"
    assert drain_duration[0].sum == pytest.approx(0.75)

    drain_rows = counter_data_points(meter_reader, "taskq.ratelimit.reclaim_drain_rows")
    assert len(drain_rows) == 1
    assert drain_rows[0].attributes == {}, "the rows counter carries no labels"
    assert drain_rows[0].value == 7

    classified = counter_data_points(meter_reader, "taskq.jobs.dead_letter_classified")
    assert len(classified) == 1
    assert classified[0].attributes == {"verdict": "prune_ready"}, (
        "the classification counter's only label is the code-fixed verdict pair; "
        "anything else spills episode identity into the metric store"
    )
    assert classified[0].value == 3


def test_reservation_reclaim_heal_failure_records_its_exact_label(
    meter_reader: Any,
) -> None:
    """The keyed-reclaim HEAL failure counter - the last of the reclaim
    trio's siblings. The heal is the AVAILABILITY arm (a failed
    re-materialisation denies new admissions for the bucket); the drain
    failures above are STORAGE. The docstring forbids the two sharing a
    counter, so an exact-label pin on the heal's own instrument is what
    keeps a refactor from folding them back together.
    """
    otel_mod.record_reservation_reclaim_heal_failure("KeyError")

    heal = counter_data_points(meter_reader, "taskq.ratelimit.reclaim_heal_failures")
    assert len(heal) == 1
    assert heal[0].attributes == {"error_type": "KeyError"}
    assert heal[0].value == 1


def test_error_reporter_failure_counter_records_its_exact_label(
    meter_reader: Any,
) -> None:
    """The singleton emit the real-path reporter test above exercises
    through ``invoke_error_reporter``, pinned at the instrument itself:
    ``taskq.error_reporter.failures`` carries exactly
    ``{"reporter_type": <class name>}``. A rename of the label key or an
    unbounded reporter-type value breaks the pin before it breaks the
    cardinality budget.
    """
    otel_mod.record_error_reporter_failure("_BoomReporter")

    points = counter_data_points(meter_reader, "taskq.error_reporter.failures")
    assert len(points) == 1
    assert points[0].attributes == {"reporter_type": "_BoomReporter"}
    assert points[0].value == 1
