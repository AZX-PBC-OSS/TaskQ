"""Behavioural tests for dedicated ``pg_pool`` override wiring beside ``client=``.

A host that mounts the admin UI beside a ``TaskQ`` client may keep a dedicated
read-write PostgreSQL pool for admin rendering. The client stays authoritative
for the schema, the lifecycle, the backend-mediated mutations, and the rotating
Redis handle; every admin read and pool-mediated write (including audit rows,
cancel-event folds, and the shared SAML replay store) takes the override.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import httpx
import pytest

pytest.importorskip("fastapi")
pytest.importorskip("jinja2")

import structlog.types
from fastapi import FastAPI

from taskq import TaskQ
from taskq._ids import new_uuid
from taskq.exceptions import ClientNotOpenError
from taskq.web.admin import (
    AdminPoolUnavailableError,
    get_pg_pool,
    get_redis_client,
    get_stream_pool,
    setup_admin_state,
    teardown_admin_state,
)
from taskq.web.admin._factory import (  # pyright: ignore[reportPrivateUsage]  # Why: these tests pin the backend dependency and dedicated stream-pool predicate.
    get_backend,
    has_dedicated_stream_pool,
)
from taskq.web.admin._state import (  # pyright: ignore[reportPrivateUsage]  # Why: the live-resolution leaf is the contract these tests pin; it is not a public surface.
    resolve_live_backend,
)
from tests._job_record import full_record

from . import (
    CheckoutRecordingPool,
    ClosableStubPool,
    RedisProbe,
    StubBackend,
    StubRecord,
    _StubPool,
)
from ._fixtures import deferred_bundle, request_for

pytestmark = [pytest.mark.fastapi]


@pytest.mark.parametrize(
    "client_at_construction",
    [True, False],
    ids=["client-at-construction", "client-at-readiness"],
)
@pytest.mark.parametrize(
    "pool_at_construction",
    [True, False],
    ids=["pool-at-construction", "pool-at-readiness"],
)
async def test_every_wiring_shape_routes_admin_reads_through_the_pool_override(
    client_at_construction: bool, pool_at_construction: bool
) -> None:
    """Each of the four construction/readiness shapes serves pages, the bounded
    read adapter, and nested progress through the override pool, while the
    backend and Redis client still resolve live from the mounted client."""
    render = CheckoutRecordingPool(progress_seq=7)
    client_pool = CheckoutRecordingPool()
    redis_probe = RedisProbe(reachable=False)
    tq = TaskQ(pool=client_pool, schema="taskq", redis_client=redis_probe)  # type: ignore[arg-type]  # Why: caller-owned resources at construction, the established convention.
    await tq.open()
    app = FastAPI()
    try:
        at_construction: dict[str, Any] = {}
        at_readiness: dict[str, Any] = {}
        (at_construction if client_at_construction else at_readiness)["client"] = tq
        (at_construction if pool_at_construction else at_readiness)["pg_pool"] = render
        bundle = deferred_bundle(**at_construction)
        setup_admin_state(app, bundle, **at_readiness)
        app.include_router(bundle.router, prefix="/admin")

        client_checkouts = client_pool.checkouts
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            pages = await client.get("/admin/queues")
            assert pages.status_code == 200, pages.text[:200]
            dead_letters = await client.get("/admin/dead-letters")
            assert dead_letters.status_code == 200, dead_letters.text[:200]
            progress = await client.get(f"/admin/jobs/api/job/{new_uuid()}/state")

        assert progress.status_code == 200, progress.text[:200]
        assert progress.json()["progress_seq"] == 7
        assert render.checkouts > 0, "admin reads must go through the override pool"
        assert client_pool.checkouts == client_checkouts, (
            "no admin read may touch the client's own pool while an override serves"
        )
        assert app.state.taskq_pg_pool is render
        assert resolve_live_backend(app.state) is tq.backend
        assert get_redis_client(request_for(app)) is redis_probe
    finally:
        await tq.close()


async def test_a_cancel_writes_its_audit_row_through_the_pool_override_not_the_clients_pool(
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """An audited mutation under a ``pg_pool=`` override keeps the two owners
    split: the cancel's job read and write go through the mounted client's own
    backend (its pool), while the audit row and the cancel-event fold ride the
    override.

    The attribution is observable here and not in the assembled
    real-PostgreSQL lifecycle test, whose two pools share one database: the
    mutation statements are scripted on the client's pool only and the audit
    statements on the override only, so the stub's fail-closed rule means
    neither write could have landed on the other pool. An audit writer
    regressed onto the client's pool degrades loudly
    (``admin-audit-record-failed``) instead of landing unattributed.
    """
    render = CheckoutRecordingPool()
    client_pool = CheckoutRecordingPool()
    job_id = new_uuid()
    client_pool.scripts['SELECT * FROM "taskq".jobs WHERE id = $1'] = StubRecord(
        full_record(job_id=job_id)
    )
    client_pool.scripts["FROM prev p LEFT JOIN upd u ON TRUE"] = StubRecord(
        {"applied_status": "pending"}
    )
    # The audit row's INSERT and the cancel-event fold's UPDATE are scripted
    # on the override only: the client's pool fails them closed, so a writer
    # regressed there degrades loudly instead of landing unattributed.
    render.scripts['INSERT INTO "taskq".admin_audit'] = "INSERT 0 1"
    render.scripts['UPDATE "taskq".job_events'] = "UPDATE 1"
    redis_probe = RedisProbe(reachable=False)
    tq = TaskQ(pool=client_pool, schema="taskq", redis_client=redis_probe)  # type: ignore[arg-type]  # Why: caller-owned resources at construction, the established convention.
    await tq.open()
    app = FastAPI()
    try:
        bundle = deferred_bundle(client=tq)
        setup_admin_state(app, bundle, pg_pool=render)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        app.include_router(bundle.router, prefix="/admin")

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test", follow_redirects=False
        ) as client:
            page = await client.get("/admin/queues")
            assert page.status_code == 200, page.text[:200]
            token = client.cookies.get("taskq_csrf_token")
            assert token is not None, "the page render minted the CSRF cookie"

            client_checkouts = client_pool.checkouts
            render_checkouts = render.checkouts
            cancelled = await client.post(
                f"/admin/jobs/{job_id}/cancel",
                data={"csrf_token": token, "reason": "attribution check"},
            )

        assert cancelled.status_code == 303, cancelled.text[:200]
        assert client_pool.checkouts > client_checkouts, (
            "the cancel's job read and write must go through the client's own pool"
        )
        assert render.checkouts > render_checkouts, (
            "the audit row and the cancel-event fold must check out the override"
        )
        audit_degradations = [
            event
            for event in structlog_capture
            if event["event"] in ("admin-audit-record-failed", "admin-audit-cancel-fold-failed")
        ]
        assert not audit_degradations, (
            "the audit row and the fold must land on the override rather than degrade: "
            f"{audit_degradations}"
        )
    finally:
        await tq.close()


@pytest.mark.parametrize(
    "client_at_construction",
    [True, False],
    ids=["client-at-construction", "client-at-readiness"],
)
@pytest.mark.parametrize(
    "alias_at_construction",
    [True, False],
    ids=["alias-at-construction", "alias-at-readiness"],
)
async def test_a_client_pool_override_normalizes_and_follows_credential_rotation(
    client_at_construction: bool,
    alias_at_construction: bool,
) -> None:
    """Passing the client's own pool as the override is the same wiring as no
    override at all: it is stored as shared mode, so a later
    ``reload_credentials()`` reaches the admin surface through repeated setup
    and a fresh lifespan instead of holding the retired pool. The client's own
    origin does not exempt a construction-time alias: the pool is the bundle's
    construction input whether the client was wired at construction or
    arrives at readiness."""
    pools = [ClosableStubPool(progress_seq=1), ClosableStubPool(progress_seq=2)]
    built: list[ClosableStubPool] = []

    async def pool_factory() -> ClosableStubPool:
        pool = pools[len(built)]
        built.append(pool)
        return pool

    tq = TaskQ(pool_factory=pool_factory, schema="taskq")
    await tq.open()
    try:
        app = FastAPI()
        bundle = deferred_bundle(
            client=tq if client_at_construction else None,
            pg_pool=tq.pg_pool if alias_at_construction else None,
        )
        setup_admin_state(
            app,
            bundle,
            client=None if client_at_construction else tq,
            pg_pool=None if alias_at_construction else tq.pg_pool,
        )
        app.include_router(bundle.router, prefix="/admin")

        assert app.state.taskq_pg_pool is None, (
            "the client's own pool is not an override and is stored as shared mode"
        )
        assert get_pg_pool(request_for(app)) is pools[0]

        await tq.reload_credentials()
        setup_admin_state(app, bundle)

        assert app.state.taskq_pg_pool is None
        assert get_pg_pool(request_for(app)) is pools[1], (
            "a repeated setup must not resurrect the retired client pool"
        )
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            assert (await client.get("/admin/queues")).status_code == 200
            progress = await client.get(f"/admin/jobs/api/job/{new_uuid()}/state")
        assert progress.status_code == 200, progress.text[:200]
        assert progress.json()["progress_seq"] == 2

        teardown_admin_state(app)
        setup_admin_state(app, bundle, client=None if client_at_construction else tq)

        assert app.state.taskq_pg_pool is None
        assert get_pg_pool(request_for(app)) is pools[1], (
            "a new lifespan must not resurrect the retired construction-time alias"
        )
    finally:
        await tq.close()


async def test_a_host_pool_override_swap_reaches_pages_the_read_adapter_and_nested_progress() -> (
    None
):
    """A host rotating ``app.state.taskq_pg_pool`` moves pages, the cached
    bounded read adapter, and nested progress onto the replacement without a
    rebuild, and a repeated no-argument setup adopts the swap."""
    tq = TaskQ(pool=_StubPool(), schema="taskq")  # type: ignore[arg-type]  # Why: caller-owned pool at construction, the established convention.
    retired = CheckoutRecordingPool(progress_seq=1)
    rotated = CheckoutRecordingPool(progress_seq=2)
    app = FastAPI()
    try:
        await tq.open()
        bundle = deferred_bundle(client=tq)
        setup_admin_state(app, bundle, pg_pool=retired)
        app.include_router(bundle.router, prefix="/admin")

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            assert (await client.get("/admin/queues")).status_code == 200
            assert (await client.get("/admin/dead-letters")).status_code == 200
            adapter = app.state.taskq_pool_backend
            assert adapter is not None

            retired_checkouts = retired.checkouts
            rotated_checkouts = rotated.checkouts
            app.state.taskq_pg_pool = rotated

            assert (await client.get("/admin/queues")).status_code == 200
            assert (await client.get("/admin/dead-letters")).status_code == 200
            progress = await client.get(f"/admin/jobs/api/job/{new_uuid()}/state")

        assert retired.checkouts == retired_checkouts, "the retired render pool must stop serving"
        assert rotated.checkouts > rotated_checkouts
        assert progress.status_code == 200, progress.text[:200]
        assert progress.json()["progress_seq"] == 2
        assert app.state.taskq_pool_backend is adapter, (
            "the cached read adapter resolves the live pool per checkout"
        )

        setup_admin_state(app, bundle)

        assert app.state.taskq_pg_pool is rotated
        assert get_pg_pool(request_for(app)) is rotated
    finally:
        await tq.close()


@pytest.mark.parametrize(
    "pool_at_construction",
    [True, False],
    ids=["pool-at-construction", "pool-at-readiness"],
)
async def test_a_cleared_pool_override_reverts_to_the_clients_live_pool(
    pool_at_construction: bool,
) -> None:
    """A host that clears ``app.state.taskq_pg_pool`` to ``None`` moves the
    admin surface back onto the client's own pool, and a repeated no-argument
    setup adopts the cleared value instead of resurrecting the retired
    override, whether that override came from construction or readiness."""
    tq = TaskQ(pool=ClosableStubPool(progress_seq=3), schema="taskq")  # type: ignore[arg-type]  # Why: caller-owned pool at construction, the established convention.
    render = CheckoutRecordingPool(progress_seq=1)
    await tq.open()
    app = FastAPI()
    try:
        bundle = deferred_bundle(
            client=tq,
            pg_pool=render if pool_at_construction else None,
        )
        setup_admin_state(
            app,
            bundle,
            pg_pool=None if pool_at_construction else render,
        )
        app.include_router(bundle.router, prefix="/admin")

        app.state.taskq_pg_pool = None
        assert get_pg_pool(request_for(app)) is tq.pg_pool

        setup_admin_state(app, bundle)

        assert app.state.taskq_pg_pool is None
        assert get_pg_pool(request_for(app)) is tq.pg_pool
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            progress = await client.get(f"/admin/jobs/api/job/{new_uuid()}/state")
        assert progress.status_code == 200, progress.text[:200]
        assert progress.json()["progress_seq"] == 3
    finally:
        await tq.close()


async def test_a_snooze_runs_the_job_write_and_its_audit_row_on_the_pool_override() -> None:
    """An operator deferral is ONE transaction on the admin primary pool.

    The route drives the backend's caller-supplied-connection form, so under a
    ``pg_pool=`` override the job-row write, its ``job_events`` row and its
    ``admin_audit`` row all ride the override. The mutation statements are
    scripted on the override only and the client's pool fails them closed, so a
    deferral regressed onto the client's pool raises at the stub instead of
    splitting the transaction across two owners.
    """
    render = CheckoutRecordingPool()
    client_pool = CheckoutRecordingPool()
    job_id = new_uuid()
    deferred_until = datetime(2026, 12, 14, 12, 0, tzinfo=UTC)
    render.scripts["WITH params AS ("] = StubRecord(
        {"refusal": None, "current_scheduled_at": None, "new_scheduled_at": deferred_until}
    )
    render.scripts['INSERT INTO "taskq".admin_audit'] = "INSERT 0 1"
    redis_probe = RedisProbe(reachable=False)
    tq = TaskQ(pool=client_pool, schema="taskq", redis_client=redis_probe)  # type: ignore[arg-type]  # Why: caller-owned resources at construction, the established convention.
    await tq.open()
    app = FastAPI()
    try:
        bundle = deferred_bundle(client=tq)
        setup_admin_state(app, bundle, pg_pool=render)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        app.include_router(bundle.router, prefix="/admin")

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test", follow_redirects=False
        ) as client:
            page = await client.get("/admin/queues")
            assert page.status_code == 200, page.text[:200]
            token = client.cookies.get("taskq_csrf_token")
            assert token is not None, "the page render minted the CSRF cookie"

            client_checkouts = client_pool.checkouts
            render_checkouts = render.checkouts
            response = await client.post(
                f"/admin/jobs/{job_id}/snooze",
                data={"csrf_token": token, "delay_seconds": "900", "reason": "upstream lag"},
            )

        assert response.status_code == 303, response.text[:200]
        assert response.headers["location"] == f"/admin/jobs/{job_id}"
        assert render.checkouts > render_checkouts, (
            "the deferral and its audit row must check out the override"
        )
        assert client_pool.checkouts == client_checkouts, (
            "the deferral's transaction must not also touch the client's own pool"
        )
    finally:
        await tq.close()


def test_a_cleared_raw_pool_fails_readiness_instead_of_resurrecting_the_bundles_pool(
    stub_pool: _StubPool,
) -> None:
    """Raw wiring is presence-sensitive too: clearing the live pool makes the
    next readiness call refuse for want of a pool rather than quietly serving
    from the construction-time one the host retired."""
    app = FastAPI()
    bundle = deferred_bundle(pg_pool=stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    setup_admin_state(app, bundle)
    app.state.taskq_pg_pool = None

    with pytest.raises(RuntimeError, match="no PostgreSQL pool"):
        setup_admin_state(app, bundle)

    assert app.state.taskq_pg_pool is None


@pytest.mark.parametrize(
    "with_client",
    [False, True],
    ids=["raw-wiring", "client-wiring"],
)
async def test_a_cleared_construction_time_stream_pool_stays_shared_across_repeated_setup(
    with_client: bool,
) -> None:
    """Clearing ``app.state.taskq_stream_pool`` to ``None`` retires a dedicated
    construction-time LISTEN pool: re-running ``setup_admin_state(app, bundle)``
    adopts ``None`` rather than resurrecting ``bundle.stream_pool``, and
    ``get_stream_pool`` falls back to the live primary pool."""
    primary = _StubPool()
    dedicated = _StubPool()
    app = FastAPI()
    tq: TaskQ | None = None
    try:
        if with_client:
            render = _StubPool()
            tq = TaskQ(pool=primary, schema="taskq")  # type: ignore[arg-type]  # Why: caller-owned pool at construction, the established convention.
            await tq.open()
            bundle = deferred_bundle(client=tq, pg_pool=render, stream_pool=dedicated)
            expected_primary = render
        else:
            bundle = deferred_bundle(pg_pool=primary, stream_pool=dedicated)
            expected_primary = primary

        setup_admin_state(app, bundle)
        assert app.state.taskq_stream_pool is dedicated
        assert get_stream_pool(request_for(app)) is dedicated
        assert has_dedicated_stream_pool(request_for(app)) is True

        app.state.taskq_stream_pool = None
        setup_admin_state(app, bundle)

        assert app.state.taskq_stream_pool is None, (
            "repeated setup must adopt the live None instead of resurrecting bundle.stream_pool"
        )
        assert get_stream_pool(request_for(app)) is expected_primary
        assert has_dedicated_stream_pool(request_for(app)) is False
    finally:
        if tq is not None:
            await tq.close()


async def test_a_closed_client_fails_closed_while_the_host_pool_override_stays_open() -> None:
    """The client's lifecycle outranks the override: closing it fails every
    admin surface closed even though the host pool is open and never touched,
    and reopening restores service without re-wiring."""
    tq = TaskQ(pool=_StubPool(), schema="taskq")  # type: ignore[arg-type]  # Why: caller-owned pool at construction, the established convention.
    render = CheckoutRecordingPool(progress_seq=1)
    app = FastAPI()
    try:
        await tq.open()
        bundle = deferred_bundle(client=tq)
        setup_admin_state(app, bundle, pg_pool=render)
        app.include_router(bundle.router, prefix="/admin")

        await tq.close()
        checkouts_before = render.checkouts

        for dependency in (get_pg_pool, get_backend, get_redis_client):
            with pytest.raises(AdminPoolUnavailableError) as refusal:
                dependency(request_for(app))
            assert isinstance(refusal.value.__cause__, ClientNotOpenError), (
                "the public outage must retain the client's lifecycle failure as its cause"
            )

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            page = await client.get("/admin/queues", headers={"Accept": "text/html"})
            assert page.status_code == 503, page.text[:200]
            assert "unreachable" in page.text
            assert page.headers["retry-after"] == "5"

            envelope = await client.get("/admin/jobs/count")
            assert envelope.status_code == 503
            assert envelope.json() == {"detail": "postgres_unavailable"}

            nested = await client.get(f"/admin/jobs/api/job/{new_uuid()}/state")
            assert nested.status_code == 503
            assert nested.json() == {"detail": "postgres_unavailable"}

            assert render.checkouts == checkouts_before, (
                "a closed client must never fall through to the live host pool"
            )

            await tq.open()
            assert (await client.get("/admin/queues")).status_code == 200
            restored = await client.get(f"/admin/jobs/api/job/{new_uuid()}/state")

        assert restored.status_code == 200, restored.text[:200]
        assert restored.json()["progress_seq"] == 1
        assert render.checkouts > checkouts_before, "reopening serves through the override again"
    finally:
        await tq.close()


async def test_a_stream_pool_shares_the_override_or_stays_dedicated() -> None:
    """``stream_pool`` is normalized against the live primary pool, which under
    an override is the override: naming it publishes shared mode, a distinct
    pool stays dedicated."""
    tq = TaskQ(pool=_StubPool(), schema="taskq")  # type: ignore[arg-type]  # Why: caller-owned pool at construction, the established convention.
    render = _StubPool()
    dedicated = _StubPool()
    await tq.open()
    try:
        shared_app = FastAPI()
        shared_bundle = deferred_bundle(client=tq)
        setup_admin_state(shared_app, shared_bundle, pg_pool=render, stream_pool=render)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        assert shared_app.state.taskq_stream_pool is None, (
            "the override is not a second pool: the streams share it"
        )
        assert get_stream_pool(request_for(shared_app)) is render

        dedicated_app = FastAPI()
        dedicated_bundle = deferred_bundle(client=tq)
        setup_admin_state(  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
            dedicated_app, dedicated_bundle, pg_pool=render, stream_pool=dedicated
        )
        assert dedicated_app.state.taskq_stream_pool is dedicated
        assert get_stream_pool(request_for(dedicated_app)) is dedicated
    finally:
        await tq.close()


async def test_a_stream_pool_naming_the_clients_pool_is_refused_before_any_state_change() -> None:
    """A distinct override with ``stream_pool=client.pg_pool`` is refused: the
    client's rotation would strand the override and LISTEN would spend the
    client pool's whole dedicated budget. Nothing is published first."""
    tq = TaskQ(pool=_StubPool(), schema="taskq")  # type: ignore[arg-type]  # Why: caller-owned pool at construction, the established convention.
    await tq.open()
    app = FastAPI()
    try:
        bundle = deferred_bundle(client=tq)
        with pytest.raises(ValueError, match=r"stream_pool=client\.pg_pool is unsafe"):
            setup_admin_state(app, bundle, pg_pool=_StubPool(), stream_pool=tq.pg_pool)

        assert not hasattr(app.state, "taskq_client")
        assert not hasattr(app.state, "taskq_pg_pool")
        assert not hasattr(app.state, "taskq_stream_pool")
    finally:
        await tq.close()


@pytest.mark.parametrize(
    ("resource", "value"),
    [
        pytest.param("backend", StubBackend(), id="backend"),
        pytest.param("redis_client", object(), id="redis-client"),
    ],
)
async def test_attaching_a_client_to_an_active_raw_bundle_refuses_bound_resources(
    resource: str, value: Any
) -> None:
    """Split-phase wiring cannot smuggle the raw-to-client loophole: a client
    attached to an active raw bundle that readiness bound a backend or Redis
    client on is refused, because the client owns both."""
    tq = TaskQ(pool=_StubPool(), schema="taskq")  # type: ignore[arg-type]  # Why: caller-owned pool at construction, the established convention.
    await tq.open()
    try:
        app = FastAPI()
        bundle = deferred_bundle(pg_pool=_StubPool())  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        setup_admin_state(app, bundle, **{resource: value})

        with pytest.raises(ValueError, match=f"client= supplies its own {resource}"):
            setup_admin_state(app, bundle, client=tq)

        assert app.state.taskq_client is None
    finally:
        await tq.close()


async def test_attaching_a_client_adopts_cleared_raw_backend_and_redis_bindings() -> None:
    """Clearing the live backend and Redis handles retires them before a
    client takes over. Their construction-time copies must not reappear as
    conflicts or bindings when the active pool-only bundle attaches it."""
    render = CheckoutRecordingPool(progress_seq=4)
    tq = TaskQ(pool=_StubPool(), schema="taskq")  # type: ignore[arg-type]  # Why: caller-owned pool at construction, the established convention.
    await tq.open()
    app = FastAPI()
    try:
        bundle = deferred_bundle(
            pg_pool=render,
            backend=StubBackend(),
            redis_client=object(),
        )
        setup_admin_state(app, bundle)
        app.state.taskq_backend = None
        app.state.taskq_redis_client = None

        setup_admin_state(app, bundle, client=tq)

        assert app.state.taskq_client is tq
        assert app.state.taskq_pg_pool is render
        assert app.state.taskq_backend is None
        assert app.state.taskq_redis_client is None
        assert resolve_live_backend(app.state) is tq.backend
    finally:
        await tq.close()


async def test_a_pool_only_raw_bundle_promotes_its_pool_when_a_client_is_attached() -> None:
    """An active raw bundle with nothing but a pool has no competing resource,
    so attaching a client is allowed and promotes that pool to the override:
    the host keeps rendering through it while the client takes over lifecycle
    and mutations."""
    render = CheckoutRecordingPool(progress_seq=4)
    tq = TaskQ(pool=_StubPool(), schema="taskq")  # type: ignore[arg-type]  # Why: caller-owned pool at construction, the established convention.
    await tq.open()
    app = FastAPI()
    try:
        bundle = deferred_bundle(pg_pool=render)
        setup_admin_state(app, bundle)
        assert app.state.taskq_client is None
        assert app.state.taskq_pg_pool is render

        setup_admin_state(app, bundle, client=tq)

        assert app.state.taskq_client is tq
        assert app.state.taskq_pg_pool is render, "the active raw pool becomes the override"
        assert resolve_live_backend(app.state) is tq.backend

        app.include_router(bundle.router, prefix="/admin")
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            assert (await client.get("/admin/queues")).status_code == 200
            progress = await client.get(f"/admin/jobs/api/job/{new_uuid()}/state")
        assert progress.status_code == 200, progress.text[:200]
        assert progress.json()["progress_seq"] == 4
    finally:
        await tq.close()


async def test_a_client_wired_override_rebinds_after_teardown_across_lifespans() -> None:
    """The override is per-lifespan state like every other live binding: a
    teardown releases it, and the same deferred bundle accepts a fresh client
    and render pool on the next lifespan."""
    app = FastAPI()
    bundle = deferred_bundle()
    app.include_router(bundle.router, prefix="/admin")
    renders = [CheckoutRecordingPool(progress_seq=1), CheckoutRecordingPool(progress_seq=2)]
    clients = [TaskQ(pool=_StubPool(), schema="taskq") for _ in renders]  # type: ignore[arg-type]  # Why: caller-owned pools at construction, the established convention.
    for client in clients:
        await client.open()

    try:
        for index, (client, render) in enumerate(zip(clients, renders, strict=True)):
            setup_admin_state(app, bundle, client=client, pg_pool=render)
            assert app.state.taskq_pg_pool is render
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as http_client:
                progress = await http_client.get(f"/admin/jobs/api/job/{new_uuid()}/state")
            assert progress.status_code == 200, progress.text[:200]
            assert progress.json()["progress_seq"] == index + 1

            teardown_admin_state(app)

            assert not hasattr(app.state, "taskq_client")
            assert not hasattr(app.state, "taskq_pg_pool")
            assert bundle.pg_pool is None and bundle.client is None
    finally:
        teardown_admin_state(app)
        for client in clients:
            await client.close()
