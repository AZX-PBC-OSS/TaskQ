"""Cross-replica shared replay store for the SAML admin auth.

The SAML auth's assertion-replay gate and answered-AuthnRequest gate were
process-local dicts: in any deployment with more than one process, bundle A's
acceptance was invisible to bundle B, so a captured, correctly-signed response
re-POSTed to a SIBLING replica minted a second session (cross-replica replay),
and a flood of accepted logins could evict a consumed record that was then
re-accepted.

These tests drive TWO auth bundles over the same Postgres schema -- the
deployment shape of two admin replicas (separate pools, one shared store) --
and pin the shared semantics: the sibling refuses a consumed assertion, refuses
a fresh assertion answering an already-answered request, and cannot evict a
record by flood. The expired-row lifecycle is pinned at the store level.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncGenerator, Iterator
from contextlib import asynccontextmanager
from typing import Any, NoReturn

import pytest
import structlog.testing

pytest.importorskip("fastapi")
pytest.importorskip("onelogin.saml2.auth")

import asyncpg
from fastapi import FastAPI, HTTPException, Request
from fastapi.testclient import TestClient

from taskq.constants import DEFAULT_ADMIN_ACQUIRE_TIMEOUT
from taskq.migrate import apply_pending
from taskq.settings import TaskQSettings
from taskq.web.admin.auth.saml import SAMLAuthConfig, create_saml_auth
from tests._sso_saml_crypto import (
    ACS_URL,
    IDP_CERT_PEM,
    IDP_ENTITY_ID,
    SP_ENTITY_ID,
    build_saml_response,
)
from tests.test_sso_saml import (
    _TEST_BASE_URL,  # pyright: ignore[reportPrivateUsage]  # Why: shared fixture constant, the acs base URL the fixture crypto is built for.
    _assertion_id,  # pyright: ignore[reportPrivateUsage]  # Why: the fixture-XML assertion-ID extractor, shared so both suites read it identically.
    _correlation_cookie,  # pyright: ignore[reportPrivateUsage]  # Why: shared helper, same capture semantics as the single-bundle suites.
    _do_login,  # pyright: ignore[reportPrivateUsage]  # Why: shared helper (spies OneLogin's login to return the issued request ID).
)

pytestmark = [pytest.mark.saml]

_SSO_URL = "https://idp.test.invalid/sso"
_SESSION_SECRET = "s" * 32


@pytest.fixture(scope="module")
def saml_schema() -> str:
    # This module gets its own database on the shared container (the
    # module-scoped pg_dsn fixture), so one fixed schema name cannot collide
    # with anything.
    return "taskq_saml_replay"


def _config(**overrides: Any) -> SAMLAuthConfig:
    return SAMLAuthConfig(
        entity_id=SP_ENTITY_ID,
        acs_url=ACS_URL,
        idp_entity_id=IDP_ENTITY_ID,
        idp_sso_url=_SSO_URL,
        idp_x509_cert=IDP_CERT_PEM,
        session_secret=_SESSION_SECRET,
        secure_cookie=False,
        **overrides,
    )


@pytest.fixture(scope="module")
def migrated_dsn(pg_dsn: str, saml_schema: str) -> Iterator[str]:
    """The module's PG database with the bundled migrations applied.

    The real migration path is exercised, not a hand-written CREATE TABLE: if
    the bundled migration drifts from what saml.py's statements expect, every
    test here fails.
    """

    async def _apply() -> None:
        conn = await asyncpg.connect(pg_dsn)
        try:
            await apply_pending(conn, schema=saml_schema)
        finally:
            await conn.close()

    asyncio.run(_apply())
    yield pg_dsn


def _replica(config: SAMLAuthConfig, dsn: str, schema: str) -> FastAPI:
    """One replica: its own pool over the same database and schema.

    The lifespan wires exactly the keys the admin app's ``setup_admin_state``
    sets (``taskq_pg_pool`` + ``taskq_schema``), which is the wiring the
    store resolution in saml.py reads. TestClient runs each app in its own
    event loop, so each replica owns its pool the way a replica owns its
    process.
    """
    bundle = create_saml_auth(config, base_path="/admin")

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
        pool = await asyncpg.create_pool(dsn, min_size=1, max_size=2)
        app.state.taskq_pg_pool = pool
        app.state.taskq_schema = schema
        try:
            yield
        finally:
            await pool.close()

    app = FastAPI(lifespan=lifespan)
    app.include_router(bundle.router, prefix="/admin")
    return app


def _request_with_state(**state: Any) -> Request:
    """A Request whose app.state carries *state* (for store-selection pins)."""
    app = FastAPI()
    for key, value in state.items():
        setattr(app.state, key, value)
    return Request(scope={"type": "http", "app": app})


def _post_response(client: TestClient, response_b64: str) -> Any:
    return client.post(
        "/admin/callback",
        data={"SAMLResponse": response_b64},
        follow_redirects=False,
    )


# ── The two-bundle repro: cross-replica replay must be refused ────────────


@pytest.mark.integration
def test_a_second_replica_cannot_accept_an_assertion_the_first_consumed(
    migrated_dsn: str,
    saml_schema: str,
) -> None:
    """The confirmed defect, as a test: bundle A consumes an assertion,
    bundle B must not succeed on the same assertion.

    Two bundles over one shared store, both replicas live at once. Replica A
    performs an honest login; the captured POST is then presented to replica
    B with the correlation cookie re-supplied (the browser's copy was
    cleared; a replaying party holds a capture). A process-local store on
    B sees nothing of A's acceptance and mints a second
    session; the shared store makes B read the row A wrote and refuse.
    """
    config = _config()
    with (
        TestClient(
            _replica(config, migrated_dsn, saml_schema), base_url=_TEST_BASE_URL
        ) as client_a,
        TestClient(
            _replica(config, migrated_dsn, saml_schema), base_url=_TEST_BASE_URL
        ) as client_b,
    ):
        request_id = _do_login(client_a)
        correlation_cookie = _correlation_cookie(client_a)
        saml_response = build_saml_response(nameid="user-saml-1", in_response_to=request_id)

        first = _post_response(client_a, saml_response)
        assert first.headers.get("location") == "/admin", (
            "replica A must accept the honest login; the repro is void otherwise"
        )
        assert "taskq_session=" in first.headers.get("set-cookie", "")

        client_b.cookies.set("taskq_saml_request", correlation_cookie)
        second = _post_response(client_b, saml_response)

    assert "error=authentication+failed" in second.headers.get("location", ""), (
        "a sibling replica must refuse an assertion another replica already "
        f"consumed; got redirect to {second.headers.get('location')!r}"
    )
    assert "taskq_session=" not in second.headers.get("set-cookie", ""), (
        "the cross-replica replay must not mint a second session"
    )


@pytest.mark.integration
def test_a_fresh_assertion_answering_an_answered_request_is_refused_on_the_sibling(
    migrated_dsn: str,
    saml_schema: str,
) -> None:
    """The answered-request gate is shared too, separately from the replay gate.

    A second DISTINCT assertion (fresh ID, so the replay gate alone cannot
    refuse it) answering the same AuthnRequest ID, presented to the sibling
    with the captured correlation cookie: refused, because the answered
    record replica A wrote is visible to replica B. This is the gate the
    replay cache cannot cover.
    """
    config = _config()
    with (
        TestClient(
            _replica(config, migrated_dsn, saml_schema), base_url=_TEST_BASE_URL
        ) as client_a,
        TestClient(
            _replica(config, migrated_dsn, saml_schema), base_url=_TEST_BASE_URL
        ) as client_b,
    ):
        request_id = _do_login(client_a)
        correlation_cookie = _correlation_cookie(client_a)
        first = build_saml_response(nameid="user-saml-1", in_response_to=request_id)
        accepted = _post_response(client_a, first)
        assert accepted.headers.get("location") == "/admin", (
            "replica A must accept the honest login; the repro is void otherwise"
        )

        second = build_saml_response(nameid="user-saml-1", in_response_to=request_id)
        assert _assertion_id(second) != _assertion_id(first), (
            "the replay must carry a fresh assertion ID so this test can only "
            "pass through the answered-request gate, not the replay gate"
        )

        client_b.cookies.set("taskq_saml_request", correlation_cookie)
        replayed = _post_response(client_b, second)

    assert "error=authentication+failed" in replayed.headers.get("location", ""), (
        "a fresh assertion answering an already-answered AuthnRequest must be "
        f"refused on the sibling; got redirect to {replayed.headers.get('location')!r}"
    )
    assert "taskq_session=" not in replayed.headers.get("set-cookie", "")


@pytest.mark.integration
def test_answered_request_claim_allows_only_one_concurrent_winner(
    migrated_dsn: str, saml_schema: str
) -> None:
    """Two distinct assertions can race past the answered-request read; the
    atomic write must still refuse the loser rather than minting two sessions."""

    async def _run() -> None:
        from taskq._ids import new_uuid
        from taskq.web.admin.auth.saml import (  # pyright: ignore[reportPrivateUsage]  # Why: the shared store's atomic admission contract is the subject.
            _PostgresSamlReplayStore,
        )

        pool = await asyncpg.create_pool(migrated_dsn, min_size=2, max_size=2)
        assert pool is not None
        try:
            store = _PostgresSamlReplayStore(
                pool, saml_schema, acquire_timeout=DEFAULT_ADMIN_ACQUIRE_TIMEOUT
            )
            request_id = str(new_uuid())
            now = time.time()

            outcomes = await asyncio.gather(
                store.record_answered(request_id, ttl=300, now=now),
                store.record_answered(request_id, ttl=300, now=now),
                return_exceptions=True,
            )

            assert sum(isinstance(outcome, ValueError) for outcome in outcomes) == 1, (
                f"both concurrent answers were recorded: {outcomes!r}"
            )
            assert await store.already_answered(request_id, now=now + 1)
        finally:
            await pool.close()

    asyncio.run(_run())


def test_in_process_answered_request_claim_rejects_a_second_live_claim() -> None:
    """The bare-app fallback enforces the same first-wins answered contract."""
    from taskq.web.admin.auth.saml import (  # pyright: ignore[reportPrivateUsage]  # Why: the fallback's half of the shared store contract.
        _InProcessSamlReplayStore,
    )

    async def _run() -> None:
        store = _InProcessSamlReplayStore()
        now = time.time()
        await store.record_answered("request-live", ttl=300, now=now)
        with pytest.raises(ValueError, match="already answered"):
            await store.record_answered("request-live", ttl=300, now=now + 1)

        await store.record_answered("request-expired", ttl=1, now=now)
        await store.record_answered("request-expired", ttl=300, now=now + 2)

    asyncio.run(_run())


# ── Flood eviction is structurally impossible on the shared store ─────────


@pytest.mark.integration
def test_a_flood_of_accepted_logins_cannot_evict_a_consumed_assertion(
    migrated_dsn: str,
    saml_schema: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The 10k-entry flood that evicted a consumed record cannot recur.

    The in-process fallback's cap is shrunk to 2 so the flood below would
    evict the first login's record IF the records were still process-local;
    with the DB-keyed store (no cap: rows expire by TTL, never by pressure)
    the same flood leaves the consumed record in place and the replay is
    refused. Under the in-memory mutation this test goes red on its own.
    """
    import taskq.web.admin.auth.saml as saml_module

    # Shrink both in-process caps so the flood below would evict the first
    # login's records if the records were still process-local (the triage
    # repro flooded the replay cache's 10k cap; shrinking both caps here
    # makes the same eviction reachable at test scale).
    monkeypatch.setattr(saml_module, "_REPLAY_CACHE_MAX_ENTRIES", 2)
    monkeypatch.setattr(saml_module, "_ANSWERED_REQUEST_MAX_ENTRIES", 2)
    with TestClient(
        _replica(_config(), migrated_dsn, saml_schema), base_url=_TEST_BASE_URL
    ) as client:
        request_id = _do_login(client)
        first_cookie = _correlation_cookie(client)
        first = build_saml_response(nameid="user-saml-1", in_response_to=request_id)
        accepted = _post_response(client, first)
        assert accepted.headers.get("location") == "/admin", (
            "the honest login must be accepted; the repro is void otherwise"
        )

        # The flood: only accepted logins write replay records, so each round
        # is a full /login + accepted assertion. Four more accepted logins
        # push five records through a cap-2 in-process set.
        for _ in range(4):
            flood_request_id = _do_login(client)
            flood = build_saml_response(nameid="user-saml-1", in_response_to=flood_request_id)
            flood_resp = _post_response(client, flood)
            assert flood_resp.headers.get("location") == "/admin", (
                "each flood round must be accepted so it actually writes a record"
            )

        # The captured first POST, replayed after the flood by a second
        # replica over the shared store. A fresh replica owns its own app and
        # pool on its own event loop; reusing the first app's pool from a new
        # TestClient loop would use one asyncpg pool across two threads.
        with TestClient(
            _replica(_config(), migrated_dsn, saml_schema), base_url=_TEST_BASE_URL
        ) as replayer:
            replayer.cookies.set("taskq_saml_request", first_cookie)
            replayed = _post_response(replayer, first)

    assert "error=authentication+failed" in replayed.headers.get("location", ""), (
        "a flood of accepted logins must not evict a consumed assertion from "
        f"the shared store; got redirect to {replayed.headers.get('location')!r}"
    )
    assert "taskq_session=" not in replayed.headers.get("set-cookie", "")


# ── Expiry: a past-NotOnOrAfter row neither blocks nor lingers ────────────


@pytest.mark.integration
def test_an_expired_replay_row_neither_blocks_nor_lingers(
    migrated_dsn: str, saml_schema: str
) -> None:
    """Expiry semantics of the shared store, driven against the real table.

    A replay record whose NotOnOrAfter has passed must not block a later
    claim of the same ID (the assertion's own timestamps already refuse the
    assertion; the record has nothing left to refuse), must not be returned
    by the answered gate past its TTL, and must be swept rather than linger.
    """

    async def _run() -> None:
        pool = await asyncpg.create_pool(migrated_dsn, min_size=1, max_size=1)
        try:
            from taskq.web.admin.auth.saml import (  # pyright: ignore[reportPrivateUsage]  # Why: the store's expiry semantics are the subject; the class is not public API.
                _PostgresSamlReplayStore,
            )

            store = _PostgresSamlReplayStore(
                pool, saml_schema, acquire_timeout=DEFAULT_ADMIN_ACQUIRE_TIMEOUT
            )
            # The count assertion below is only meaningful on a table this
            # test owns: the module's other tests write rows (fresh IDs each,
            # no cross-test reads), so start from a clean slate whatever the
            # random order.
            async with pool.acquire() as conn:
                # Schema is this module's own fixed name on its own database.
                await conn.execute(f'TRUNCATE "{saml_schema}".saml_replay_store')
            now = time.time()
            # Two rows that are already expired the moment they are written:
            # one assertion record past its NotOnOrAfter, one answered
            # record past its TTL.
            await store.consume("assertion-stale", now - 1000, now=now)
            await store.record_answered("request-stale", ttl=300, now=now - 400)

            # The expired answered record answers nothing.
            assert not await store.already_answered("request-stale", now=now)
            assert not await store.already_answered("request-stale", now=now + 1)

            # A live claim of the same assertion ID succeeds: the expired row
            # does not block it (and is reclaimed in place by the claim).
            await store.consume("assertion-stale", now + 600, now=now + 1)
            # The live record refuses a second presentation.
            with pytest.raises(ValueError, match="replayed"):
                await store.consume("assertion-stale", now + 600, now=now + 2)

            # The sweep left exactly the live row: the expired debris (the
            # stale answered record, any superseded assertion record) is gone.
            async with pool.acquire() as conn:
                count = await conn.fetchval(
                    f'SELECT count(*) FROM "{saml_schema}".saml_replay_store'  # noqa: S608  # Why: schema is this module's own fixed name on its own database; no user input.
                )
            assert count == 1, f"expected exactly the one live row, found {count}"
        finally:
            await pool.close()

    asyncio.run(_run())


# ── Store selection: shared Postgres when the admin pool is present ───────


def test_store_selection_wires_postgres_only_when_the_admin_pool_is_present(
    saml_schema: str,
) -> None:
    """Pins the wiring decision.

    The admin app always populates ``app.state.taskq_pg_pool`` and
    ``app.state.taskq_schema`` (``setup_admin_state``) before its first
    request, so every SAML callback served through it shares the Postgres
    store. Bare apps -- embedders mounting the router on their own app, and
    the bare test fixtures -- carry neither key and keep the bundle-local
    in-process store. A legacy pool without a schema does not half-share: it
    stays in-process rather than guessing a schema. Namespaced wiring instead
    fails closed when either half is absent. The legacy un-namespaced keys
    still select the shared store (the fallback keeps hand-assembled
    ``app.state`` setups working), and when both sets exist the namespaced
    keys win.

    A TaskQ-wired app is different: its siblings share the Postgres rows, so
    a process-local fallback would silently accept a replay on this replica.
    No resolvable live pool there refuses the store instead of falling back.
    """
    from taskq.web.admin import AdminPoolUnavailableError
    from taskq.web.admin.auth.saml import (  # pyright: ignore[reportPrivateUsage]  # Why: the selection under test is the wiring; these are not public API.
        _InProcessSamlReplayStore,
        _PostgresSamlReplayStore,
        _replay_store_for,
    )

    fallback = _InProcessSamlReplayStore()

    bare = _request_with_state()
    assert isinstance(_replay_store_for(bare, fallback), _InProcessSamlReplayStore), (
        "a bare app (no admin state) must keep the in-process store"
    )

    wired = _request_with_state(taskq_pg_pool=object(), taskq_schema=saml_schema)
    store = _replay_store_for(wired, fallback)
    assert isinstance(store, _PostgresSamlReplayStore), (
        "the admin app's namespaced state shape must select the shared Postgres store"
    )

    legacy = _request_with_state(pg_pool=object(), schema=saml_schema)
    assert isinstance(_replay_store_for(legacy, fallback), _PostgresSamlReplayStore), (
        "the legacy un-namespaced keys must keep selecting the shared store"
    )

    both = _request_with_state(
        taskq_pg_pool=object(),
        taskq_schema=saml_schema,
        pg_pool=object(),
        schema="legacy_schema",
    )
    namespaced_pool = both.app.state.taskq_pg_pool
    selected = _replay_store_for(both, fallback)
    assert isinstance(selected, _PostgresSamlReplayStore)
    assert selected._bounded_pool.pool is namespaced_pool, (  # pyright: ignore[reportPrivateUsage]  # Why: the precedence pin reads the store's bounded pool handle; there is no other observable.
        "when both key sets exist, the namespaced keys must win"
    )
    assert selected._schema == saml_schema  # pyright: ignore[reportPrivateUsage]  # Why: the schema half of the same precedence contract.

    namespaced_without_schema = _request_with_state(taskq_pg_pool=object())
    with pytest.raises(AdminPoolUnavailableError, match="schema"):
        _replay_store_for(namespaced_without_schema, fallback)

    legacy_without_schema = _request_with_state(pg_pool=object())
    assert isinstance(
        _replay_store_for(legacy_without_schema, fallback), _InProcessSamlReplayStore
    ), "the legacy pool-only wiring keeps its in-process fallback"


def test_namespaced_wiring_without_a_live_pool_fails_closed() -> None:
    """A TaskQ-wired app never falls back to process-local replay state.

    Every sibling replica writes the shared rows, so a local store here would
    accept a replay the other replicas refuse. An unbound deferred wiring and
    a closed client both refuse the login instead.
    """
    from taskq.exceptions import ClientNotOpenError
    from taskq.web.admin import AdminPoolUnavailableError
    from taskq.web.admin.auth.saml import (  # pyright: ignore[reportPrivateUsage]  # Why: the selection under test is the wiring; not public API.
        _InProcessSamlReplayStore,
        _replay_store_for,
    )

    class _ClosedClient:
        """A TaskQ client after ``close()``: its live resources refuse."""

        schema = "taskq"

        @property
        def pg_pool(self) -> Any:
            raise ClientNotOpenError("TaskQ is not open, call open() before pg_pool")

    fallback = _InProcessSamlReplayStore()

    for unbound in (
        _request_with_state(taskq_client=None),
        _request_with_state(taskq_client=None, pg_pool=object(), schema="taskq"),
        _request_with_state(taskq_schema="taskq"),
        _request_with_state(taskq_schema="taskq", pg_pool=object(), schema="legacy"),
        _request_with_state(taskq_pg_pool=None),
        _request_with_state(taskq_pg_pool=None, pg_pool=object(), schema="taskq"),
        _request_with_state(taskq_client=None, taskq_pg_pool=None, taskq_schema="taskq"),
    ):
        with pytest.raises(AdminPoolUnavailableError):
            _replay_store_for(unbound, fallback)

    closed = _request_with_state(
        taskq_client=_ClosedClient(), taskq_pg_pool=None, taskq_schema="taskq"
    )
    with pytest.raises(AdminPoolUnavailableError):
        _replay_store_for(closed, fallback)


async def test_store_selection_follows_a_clients_pool_override_and_lifecycle(
    saml_schema: str,
) -> None:
    """A client-wired replica keeps the shared rows on the host's ``pg_pool=``
    override, and a closed client refuses the store even while that override
    is still open: the client's lifecycle is checked first."""
    from taskq import TaskQ
    from taskq.web.admin import AdminPoolUnavailableError
    from taskq.web.admin.auth.saml import (  # pyright: ignore[reportPrivateUsage]  # Why: the selection under test is the wiring; these are not public API.
        _InProcessSamlReplayStore,
        _PostgresSamlReplayStore,
        _replay_store_for,
    )
    from tests.web_admin import StubPool

    fallback = _InProcessSamlReplayStore()
    render = StubPool()
    tq = TaskQ(pool=StubPool(), schema=saml_schema)  # type: ignore[arg-type]  # Why: caller-owned pool at construction, the established convention.
    await tq.open()
    request = _request_with_state(taskq_client=tq, taskq_pg_pool=render, taskq_schema=saml_schema)
    try:
        store = _replay_store_for(request, fallback)
        assert isinstance(store, _PostgresSamlReplayStore)
        assert store._bounded_pool.pool is render, (  # pyright: ignore[reportPrivateUsage]  # Why: the store's bounded pool handle is the only observable for which pool it claims rows on.
            "the shared replay store must claim rows on the host's override pool"
        )
    finally:
        await tq.close()

    with pytest.raises(AdminPoolUnavailableError):
        _replay_store_for(request, fallback)


@pytest.mark.integration
def test_callback_refuses_a_session_when_taskq_wiring_has_no_live_pool(
    migrated_dsn: str,
    saml_schema: str,
) -> None:
    """The fail-closed selection reaches the served callback: driving a valid,
    signed SAML response against a TaskQ-wired app with no live pool refuses
    the login with the error redirect and mints no session, while the same
    signed login flow succeeds against both a live-pool replica and a bare app.
    """
    from taskq.web.admin.auth._session import SESSION_COOKIE_NAME  # pyright: ignore[reportPrivateUsage]  # Why: the cookie whose absence proves no session was minted.

    def _callback_client(**state: Any) -> TestClient:
        bundle = create_saml_auth(_config(), base_path="/admin")
        app = FastAPI()
        for key, value in state.items():
            setattr(app.state, key, value)
        app.include_router(bundle.router, prefix="/admin")
        return TestClient(app, base_url=_TEST_BASE_URL, raise_server_exceptions=False)

    # Control 1: a TaskQ-wired replica with a live pool accepts a valid signed response.
    with TestClient(
        _replica(_config(), migrated_dsn, saml_schema), base_url=_TEST_BASE_URL
    ) as live_client:
        live_request_id = _do_login(live_client)
        live_response = build_saml_response(nameid="user-saml-1", in_response_to=live_request_id)
        accepted = _post_response(live_client, live_response)
    assert accepted.status_code == 302
    assert accepted.headers.get("location") == "/admin"
    assert f"{SESSION_COOKIE_NAME}=" in accepted.headers.get("set-cookie", "")

    # Control 2: a bare app (no TaskQ wiring) accepts via its in-process fallback.
    with _callback_client() as bare_client:
        bare_request_id = _do_login(bare_client)
        bare_response = build_saml_response(nameid="user-saml-1", in_response_to=bare_request_id)
        bare_accepted = _post_response(bare_client, bare_response)
    assert bare_accepted.status_code == 302
    assert bare_accepted.headers.get("location") == "/admin"
    assert f"{SESSION_COOKIE_NAME}=" in bare_accepted.headers.get("set-cookie", "")

    # Subject: namespaced TaskQ wiring with no live pool fails closed even for
    # an otherwise valid, properly signed SAML response.
    with _callback_client(taskq_pg_pool=None, taskq_schema=saml_schema) as wired_client:
        wired_request_id = _do_login(wired_client)
        wired_response = build_saml_response(nameid="user-saml-1", in_response_to=wired_request_id)
        refused = _post_response(wired_client, wired_response)
    assert refused.status_code == 302, refused.text[:200]
    assert "error=authentication+failed" in refused.headers.get("location", ""), (
        "a TaskQ-wired app with no live pool must land on the auth-failure redirect"
    )
    assert f"{SESSION_COOKIE_NAME}=" not in refused.headers.get("set-cookie", "")
    assert SESSION_COOKIE_NAME not in refused.cookies, "no session may be minted"


# ── Bounded pool checkouts on the shared SAML replay store ──────────────


class _SaturatedSamlPool:
    """Every checkout immediately times out and records the acquire bound."""

    def __init__(self) -> None:
        self.acquire_timeouts: list[float | None] = []

    def acquire(self, *, timeout: float | None = None) -> NoReturn:
        self.acquire_timeouts.append(timeout)
        raise TimeoutError("simulated pool exhaustion")

    def get_size(self) -> int:
        return 4

    def get_idle_size(self) -> int:
        return 0


async def test_postgres_saml_replay_store_bounds_all_three_operations(
    saml_schema: str,
) -> None:
    """``consume``, ``already_answered``, and ``record_answered`` each acquire
    through ``BoundedPool`` with ``role="admin-saml"`` and the configured
    acquire timeout."""
    from taskq.web.admin.auth.saml import (  # pyright: ignore[reportPrivateUsage]  # Why: testing the replay store's bounded checkout contract directly.
        _PostgresSamlReplayStore,
    )

    pool = _SaturatedSamlPool()
    store = _PostgresSamlReplayStore(pool, saml_schema, acquire_timeout=0.3)  # type: ignore[arg-type]  # Why: duck-typed exhausted pool double.
    now = time.time()

    with structlog.testing.capture_logs() as logs:
        with pytest.raises(HTTPException) as consume_exc:
            await store.consume("assertion-1", now + 60, now=now)
        with pytest.raises(HTTPException) as answered_exc:
            await store.already_answered("request-1", now=now)
        with pytest.raises(HTTPException) as record_exc:
            await store.record_answered("request-1", ttl=300, now=now)

    for exc_info in (consume_exc, answered_exc, record_exc):
        assert exc_info.value.status_code == 503
        assert exc_info.value.headers == {"Retry-After": "2"}
        assert "TASKQ_ADMIN_ACQUIRE_TIMEOUT" in str(exc_info.value.detail)

    assert pool.acquire_timeouts == [0.3, 0.3, 0.3]
    timeout_logs = [e for e in logs if e.get("event") == "pool-acquire-timeout"]
    assert len(timeout_logs) == 3
    for entry in timeout_logs:
        assert entry["role"] == "admin-saml"
        assert entry["acquire_timeout"] == 0.3


def test_replay_store_selection_uses_live_admin_acquire_timeout_and_default(
    saml_schema: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``_replay_store_for`` reads ``TASKQ_ADMIN_ACQUIRE_TIMEOUT`` from the
    app's current ``TaskQSettings`` and falls back to
    ``DEFAULT_ADMIN_ACQUIRE_TIMEOUT`` when no settings object is bound."""
    from taskq.web.admin.auth.saml import (  # pyright: ignore[reportPrivateUsage]  # Why: testing store wiring directly.
        _InProcessSamlReplayStore,
        _PostgresSamlReplayStore,
        _replay_store_for,
    )

    monkeypatch.setenv("TASKQ_ADMIN_ACQUIRE_TIMEOUT", "0.75")
    fallback = _InProcessSamlReplayStore()
    configured_req = _request_with_state(
        taskq_pg_pool=object(),
        taskq_schema=saml_schema,
        taskq_settings=TaskQSettings.load(read_dotfiles=False),
    )
    configured_store = _replay_store_for(configured_req, fallback)
    assert isinstance(configured_store, _PostgresSamlReplayStore)
    assert configured_store._bounded_pool.acquire_timeout == 0.75  # pyright: ignore[reportPrivateUsage]  # Why: verifying configured timeout propagated to the bounded pool wrapper.

    default_req = _request_with_state(taskq_pg_pool=object(), taskq_schema=saml_schema)
    default_store = _replay_store_for(default_req, fallback)
    assert isinstance(default_store, _PostgresSamlReplayStore)
    assert default_store._bounded_pool.acquire_timeout == DEFAULT_ADMIN_ACQUIRE_TIMEOUT  # pyright: ignore[reportPrivateUsage]  # Why: verifying default timeout fallback when no settings are bound.


def test_saml_callback_fails_closed_under_pool_saturation(
    saml_schema: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A valid, signed SAML ``/callback`` against a saturated Postgres pool
    bounds the checkout to ``TASKQ_ADMIN_ACQUIRE_TIMEOUT``, emits
    ``pool-acquire-timeout`` (``role="admin-saml"``), clears the correlation
    cookie, mints no session cookie, and never falls back to process-local state."""
    from taskq.web.admin.auth._session import SESSION_COOKIE_NAME  # pyright: ignore[reportPrivateUsage]  # Why: the cookie whose absence proves no session was minted.

    monkeypatch.setenv("TASKQ_ADMIN_ACQUIRE_TIMEOUT", "0.25")
    saturated_pool = _SaturatedSamlPool()
    bundle = create_saml_auth(_config(), base_path="/admin")
    app = FastAPI()
    app.state.taskq_pg_pool = saturated_pool
    app.state.taskq_schema = saml_schema
    app.state.taskq_settings = TaskQSettings.load(read_dotfiles=False)
    app.include_router(bundle.router, prefix="/admin")

    with (
        structlog.testing.capture_logs() as logs,
        TestClient(app, base_url=_TEST_BASE_URL, raise_server_exceptions=False) as client,
    ):
        request_id = _do_login(client)
        signed_response = build_saml_response(nameid="user-saml-1", in_response_to=request_id)
        resp = _post_response(client, signed_response)

    assert resp.status_code == 302, resp.text[:200]
    assert "error=authentication+failed" in resp.headers.get("location", "")
    set_cookie_headers = resp.headers.get_list("set-cookie")
    assert all(f"{SESSION_COOKIE_NAME}=" not in header for header in set_cookie_headers)
    assert any(
        "taskq_saml_request=" in header and ("Max-Age=0" in header or "expires=" in header.lower())
        for header in set_cookie_headers
    ), f"correlation cookie must be cleared on failure; got {set_cookie_headers!r}"
    assert saturated_pool.acquire_timeouts == [0.25]
    timeout_logs = [e for e in logs if e.get("event") == "pool-acquire-timeout"]
    assert len(timeout_logs) == 1
    assert timeout_logs[0]["role"] == "admin-saml"
    assert timeout_logs[0]["acquire_timeout"] == 0.25
