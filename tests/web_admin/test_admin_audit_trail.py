"""Tests for the admin audit trail (issue #324): who did what, durably.

Unit tier: scripted asyncpg connection stubs pin that every admin mutation
route writes its ``admin_audit`` row (same transaction on the
admin-owned-SQL paths, own bounded checkout on the backend-mediated ones),
that the principal comes from the auth dependency's return value, that the
dev no-auth path records the explicit ``anonymous`` subject, and that the
disabled (403) paths write nothing. The end-to-end tier against a real
migrated Postgres lives in tests/test_admin_audit_trail.py.
"""

# ruff: noqa: S608  # Why: every schema interpolation is a fixture-derived test
# identifier, and every value is $-bound (the tests/web_admin/test_batch_detail_pg.py
# header's own rule for the real-PG seeding this file carries).

import re
from datetime import UTC, datetime, timedelta
from typing import Any

import asyncpg
import httpx
import pytest

pytest.importorskip("fastapi")
pytest.importorskip("jinja2")

from fastapi import FastAPI  # Why: importorskip guard must precede.

from taskq._ids import new_uuid
from taskq._json import loads
from taskq.backend._protocol import OperatorSnoozeResult
from taskq.testing.fixtures import ModulePgSchema
from taskq.web.admin._audit import ANONYMOUS_SUBJECT, principal_subject
from taskq.web.admin.auth import IdentityClaims

from . import StubBackend, StubConnection, StubRecord, _stub_job_row, is_bounded_read_setup

pytestmark = [pytest.mark.fastapi]

_CLAIMS = IdentityClaims(subject="ops-admin@example.com", email=None, groups=frozenset(), raw={})


def _fixed_auth() -> Any:
    async def _dependency() -> IdentityClaims:
        return _CLAIMS

    return _dependency


# ── the real-PG tier ─────────────────────────────────────────────────────


def _pg_app(pool: asyncpg.Pool, schema: str, **router_kwargs: object) -> FastAPI:
    from taskq.web.admin import create_router, setup_admin_state

    bundle = create_router(pool, schema=schema, base_path="", **router_kwargs)
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router)
    return app


async def _pg_csrf_token(pool: asyncpg.Pool, schema: str) -> str:
    """Mint a real CSRF cookie the way the page does: one GET /queues."""
    app = _pg_app(pool, schema)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        await client.get("/queues")
        token = client.cookies.get("taskq_csrf_token", "")
    assert token, "the queues page never minted a CSRF cookie"
    return token


def _get_csrf_token(client: Any) -> str:
    """GET the queues page to set the CSRF cookie, then return the token value."""
    client.get("/queues")
    return client.cookies.get("taskq_csrf_token", "")


class _RecordingConnection(StubConnection):
    """Connection stub that records execute() calls and active transaction depth."""

    def __init__(self, **kwargs: object) -> None:
        super().__init__(**kwargs)  # type: ignore[arg-type]  # Why: the fail-closed stub's script machinery (the render scripts + any per-test scripts) lives on the base.
        self.execute_calls: list[tuple[str, tuple[object, ...]]] = []
        self.execute_depths: list[int] = []
        self.transaction_depth = 0
        self.max_transaction_depth = 0

    def transaction(self, **kwargs: Any) -> Any:
        conn = self
        inner = super().transaction(**kwargs)

        class _TrackedTransaction:
            async def __aenter__(self) -> Any:
                conn.transaction_depth += 1
                conn.max_transaction_depth = max(conn.max_transaction_depth, conn.transaction_depth)
                return await inner.__aenter__()

            async def __aexit__(self, *args: object) -> Any:
                conn.transaction_depth -= 1
                return await inner.__aexit__(*args)

        return _TrackedTransaction()

    async def execute(self, query: str, *args: object) -> str:
        if is_bounded_read_setup(query):
            # A page read's per-statement timeout is setup, never a mutation:
            # counting it would make "the refused path wrote nothing" fail on
            # the CSRF-minting page load that preceded the refusal.
            return "SELECT 1"
        self.execute_calls.append((query, args))
        self.execute_depths.append(self.transaction_depth)
        return "UPDATE 1"


class _AcquireCtx:
    def __init__(self, conn: _RecordingConnection) -> None:
        self._conn = conn

    async def __aenter__(self) -> _RecordingConnection:
        return self._conn

    async def __aexit__(self, *args: object) -> None:
        pass


class _RecordingPool:
    """Pool stub that always yields the same recording connection."""

    def __init__(self, conn: _RecordingConnection) -> None:
        self._conn = conn

    def acquire(self, *, timeout: float | None = None) -> _AcquireCtx:
        return _AcquireCtx(self._conn)


def _make_app(pool: Any, **kwargs: Any) -> Any:
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from taskq.web.admin import create_router, setup_admin_state

    bundle = create_router(pool, **kwargs)
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router)
    return TestClient(app)


def _audit_inserts(conn: _RecordingConnection) -> list[tuple[str, tuple[object, ...]]]:
    return [(sql, args) for sql, args in conn.execute_calls if "admin_audit" in sql]


def _audit_insert_depths(conn: _RecordingConnection) -> list[int]:
    return [
        depth
        for (sql, _), depth in zip(conn.execute_calls, conn.execute_depths, strict=True)
        if "admin_audit" in sql
    ]


# ── principal_subject normalization ─────────────────────────────────────


def test_principal_subject_identity_claims() -> None:
    assert principal_subject(_CLAIMS) == "ops-admin@example.com"


def test_principal_subject_none_is_explicit_anonymous() -> None:
    """The no-auth dev path resolves to the explicit 'anonymous' subject,
    never NULL and never a crash."""
    assert principal_subject(None) == ANONYMOUS_SUBJECT


def test_principal_subject_string_principal() -> None:
    """A custom auth dependency may return a bare subject string."""
    assert principal_subject("deployment-operator") == "deployment-operator"


# ── credential-shaped principals never reach the ledger (#463) ───────────


# A realistic bearer JWT: three base64url segments, two dots.
_JWT_TOKEN = (
    "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9."
    "eyJzdWIiOiIxMjM0NTY3ODkwIiwibmFtZSI6ImFkbWluIn0."
    "dBjftJeZ4CVPmB92K27uhbUJU1p1r_wW1gFWFOEjXk"
)


def test_principal_subject_redacts_a_credential_shaped_string() -> None:
    """A bare credential-shaped principal must never reach the bound
    subject verbatim (#463). The admin-ui guide's own worked example
    returns ``credentials.credentials``, so a host following the docs puts
    the raw bearer credential on ``request.state.principal``; the audit
    table is never pruned and the subject is rendered on the job detail
    page. The binding site masks the credential material with the house
    redaction marker; the non-secret frame survives so the row still says
    SOMETHING about what arrived."""
    for principal in (_JWT_TOKEN, f"Bearer {_JWT_TOKEN}", f"Authorization: Bearer {_JWT_TOKEN}"):
        subject = principal_subject(principal)
        assert _JWT_TOKEN not in subject, "the raw token reached the bound subject"
        if principal == _JWT_TOKEN:
            assert "***" in subject, (
                f"the credential was dropped silently, not redacted: {subject!r}"
            )
        else:
            assert re.search(r"Bearer~[0-9a-f]{12}\Z", subject), (
                f"the bearer JWT was not masked to a correlation token: {subject!r}"
            )


def test_principal_subject_redaction_is_loud() -> None:
    """The credential redaction is logged loudly -- the operator must learn
    their auth dependency is leaking credentials into the trail -- and the
    log line carries no token material itself."""
    import structlog.testing

    with structlog.testing.capture_logs() as logs:
        subject = principal_subject(f"Authorization: Bearer {_JWT_TOKEN}")
    assert any(log["event"] == "admin-audit-principal-credential-redacted" for log in logs), (
        f"the redaction was silent: {logs}"
    )
    for log in logs:
        assert _JWT_TOKEN not in str(log), "the loud log leaked the token it redacted"
    assert _JWT_TOKEN not in subject


def test_principal_subject_clean_strings_run_unmasked() -> None:
    """A legitimate bare subject (the documented custom-dependency shape)
    binds verbatim: the redaction must not over-redact identity."""
    assert principal_subject("deployment-operator") == "deployment-operator"
    assert principal_subject("ops-admin@example.com") == "ops-admin@example.com"


def test_typed_subject_is_detected_loudly_but_bound_verbatim() -> None:
    """(#463 round 2) The typed path binds ``.subject`` verbatim (the
    identity contract -- masking honest identity is its own falsification),
    but not silently: a credential-shaped typed subject fires the same
    loud event the string path fires, so a dependency that wraps the
    credential in a claims object is never a quiet leak. The warning
    carries no token material itself."""
    import structlog.testing

    claims = IdentityClaims(subject=f"Bearer {_JWT_TOKEN}", email=None, groups=frozenset(), raw={})
    with structlog.testing.capture_logs() as logs:
        subject = principal_subject(claims)
    assert any(log["event"] == "admin-audit-principal-credential-redacted" for log in logs), (
        f"the typed credential-shaped subject was detected silently: {logs}"
    )
    for log in logs:
        assert _JWT_TOKEN not in str(log), "the loud log leaked the token it detected"
    # The identity contract holds: the subject field binds verbatim.
    assert subject == f"Bearer {_JWT_TOKEN}"


def test_typed_subject_honest_identity_warns_nothing() -> None:
    """The typed detection must not cry wolf on honest identity: a claims
    object whose subject is a real identity fires no event (a false
    positive here would page on every request of a legitimately-named
    principal)."""
    import structlog.testing

    with structlog.testing.capture_logs() as logs:
        subject = principal_subject(_CLAIMS)
    assert logs == [], f"honest typed identity was flagged: {logs}"
    assert subject == "ops-admin@example.com"


def test_credential_principal_never_reaches_the_audit_bind(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """(#463) Through the route with the guide's own worked-example
    dependency shape (it returns the raw bearer credential): the
    ``admin_audit`` INSERT's ``principal_subject`` bind carries the
    redacted marker, never the token."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_ACTIONS_ENABLED", "true")

    async def _token_auth() -> str:
        return f"Authorization: Bearer {_JWT_TOKEN}"

    conn = _RecordingConnection()
    client = _make_app(_RecordingPool(conn), auth_dependency=_token_auth)
    sid = new_uuid()
    csrf = _get_csrf_token(client)
    resp = client.post(
        f"/schedules/{sid}/enable", data={"csrf_token": csrf}, follow_redirects=False
    )
    assert resp.status_code == 303  # pyright: ignore[reportUnknownMemberType]
    inserts = _audit_inserts(conn)
    assert len(inserts) == 1
    assert _JWT_TOKEN not in str(inserts[0][1]), "the raw token reached the audit INSERT bind"


# ── Schedule enable / disable / skip (admin-owned SQL, same transaction) ─


def test_schedule_enable_writes_audit_row_in_the_same_transaction(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_ACTIONS_ENABLED", "true")
    conn = _RecordingConnection()
    client = _make_app(_RecordingPool(conn), auth_dependency=_fixed_auth())
    sid = new_uuid()
    token = _get_csrf_token(client)
    resp = client.post(
        f"/schedules/{sid}/enable", data={"csrf_token": token}, follow_redirects=False
    )
    assert resp.status_code == 303  # pyright: ignore[reportUnknownMemberType]
    inserts = _audit_inserts(conn)
    assert len(inserts) == 1
    sql, args = inserts[0]
    assert "INSERT INTO" in sql and "admin_audit" in sql
    # (principal_subject, action, target_type, target_id, reason, detail)
    assert args[0] == "ops-admin@example.com"
    assert args[1] == "schedule.enable"
    assert args[2] == "schedule"
    assert args[3] == str(sid)
    # The audit row was written inside the mutation's transaction block,
    # not after it: checking active depth at the INSERT stays sensitive even
    # after the CSRF GET opened its own read-only transactions.
    assert _audit_insert_depths(conn) == [1]
    assert conn.transaction_depth == 0


def test_schedule_disable_writes_audit_row(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_ACTIONS_ENABLED", "true")
    conn = _RecordingConnection()
    client = _make_app(_RecordingPool(conn), auth_dependency=_fixed_auth())
    sid = new_uuid()
    token = _get_csrf_token(client)
    resp = client.post(
        f"/schedules/{sid}/disable", data={"csrf_token": token}, follow_redirects=False
    )
    assert resp.status_code == 303  # pyright: ignore[reportUnknownMemberType]
    inserts = _audit_inserts(conn)
    assert len(inserts) == 1
    assert inserts[0][1][1] == "schedule.disable"


def test_schedule_skip_writes_audit_row(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_ACTIONS_ENABLED", "true")
    db_now = datetime.now(UTC)
    row = StubRecord(
        cron_expr="* * * * *",
        timezone="UTC",
        dst_strategy="skip",
        next_fire_at=db_now - timedelta(minutes=2),
        db_now=db_now,
    )

    class _SkipConn(_RecordingConnection):
        async def fetchrow(self, query: str, *args: object) -> StubRecord | None:
            return row

    conn = _SkipConn()
    client = _make_app(_RecordingPool(conn), auth_dependency=_fixed_auth())
    sid = new_uuid()
    token = _get_csrf_token(client)
    resp = client.post(f"/schedules/{sid}/skip", data={"csrf_token": token}, follow_redirects=False)
    assert resp.status_code == 303  # pyright: ignore[reportUnknownMemberType]
    inserts = _audit_inserts(conn)
    assert len(inserts) == 1
    assert inserts[0][1][1] == "schedule.skip"
    assert inserts[0][1][0] == "ops-admin@example.com"


def test_schedule_enable_403_writes_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The disabled path is refused before any statement runs: no mutation,
    and above all no audit row pretending one happened."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_ACTIONS_ENABLED", "false")
    conn = _RecordingConnection()
    client = _make_app(_RecordingPool(conn), auth_dependency=_fixed_auth())
    sid = new_uuid()
    token = _get_csrf_token(client)
    resp = client.post(f"/schedules/{sid}/enable", data={"csrf_token": token})
    assert resp.status_code == 403  # pyright: ignore[reportUnknownMemberType]
    assert conn.execute_calls == []


def test_schedule_enable_without_auth_records_anonymous(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The dev router (auth_dependency=None) records the explicit
    'anonymous' principal instead of crashing on a missing claims object."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_ACTIONS_ENABLED", "true")
    conn = _RecordingConnection()
    client = _make_app(_RecordingPool(conn))
    sid = new_uuid()
    token = _get_csrf_token(client)
    resp = client.post(
        f"/schedules/{sid}/enable", data={"csrf_token": token}, follow_redirects=False
    )
    assert resp.status_code == 303  # pyright: ignore[reportUnknownMemberType]
    inserts = _audit_inserts(conn)
    assert len(inserts) == 1
    assert inserts[0][1][0] == ANONYMOUS_SUBJECT


# ── Job cancel (backend-mediated) ────────────────────────────────────────


def test_cancel_writes_audit_row_and_round_trips_the_form_reason(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_ACTIONS_ENABLED", "true")
    jid = new_uuid()
    backend = StubBackend(job_row=_stub_job_row(jid, status="pending"))
    conn = _RecordingConnection()
    client = _make_app(_RecordingPool(conn), backend=backend, auth_dependency=_fixed_auth())
    token = _get_csrf_token(client)
    resp = client.post(
        f"/jobs/{jid}/cancel",
        data={"csrf_token": token, "reason": "duplicate run"},
        follow_redirects=False,
    )
    assert resp.status_code == 303  # pyright: ignore[reportUnknownMemberType]
    # The reason round-trips form -> write_cancel_request.
    assert len(backend.cancel_calls) == 1
    assert backend.cancel_calls[0][1] == "duplicate run"
    # And the audit row carries the principal, the action, the target, and
    # the same reason.
    inserts = _audit_inserts(conn)
    assert len(inserts) == 1
    args = inserts[0][1]
    assert args[0] == "ops-admin@example.com"
    assert args[1] == "job.cancel"
    assert args[2] == "job"
    assert args[3] == str(jid)
    assert args[4] == "duplicate run"
    # The principal is folded into the cancel_request event too (the
    # per-job event log carries it): the fold UPDATE was issued.
    folds = [
        sql for sql, _ in conn.execute_calls if "job_events" in sql and "jsonb_build_object" in sql
    ]
    assert len(folds) == 1


def test_cancel_403_writes_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_ACTIONS_ENABLED", "false")
    jid = new_uuid()
    backend = StubBackend(job_row=_stub_job_row(jid, status="pending"))
    conn = _RecordingConnection()
    client = _make_app(_RecordingPool(conn), backend=backend, auth_dependency=_fixed_auth())
    token = _get_csrf_token(client)
    resp = client.post(f"/jobs/{jid}/cancel", data={"csrf_token": token})
    assert resp.status_code == 403  # pyright: ignore[reportUnknownMemberType]
    assert conn.execute_calls == []
    assert len(backend.cancel_calls) == 0


def test_cancel_without_auth_records_anonymous(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_ACTIONS_ENABLED", "true")
    jid = new_uuid()
    backend = StubBackend(job_row=_stub_job_row(jid, status="pending"))
    conn = _RecordingConnection()
    client = _make_app(_RecordingPool(conn), backend=backend)
    token = _get_csrf_token(client)
    resp = client.post(f"/jobs/{jid}/cancel", data={"csrf_token": token}, follow_redirects=False)
    assert resp.status_code == 303  # pyright: ignore[reportUnknownMemberType]
    inserts = _audit_inserts(conn)
    assert len(inserts) == 1
    assert inserts[0][1][0] == ANONYMOUS_SUBJECT


# ── Job retry (backend-mediated) ─────────────────────────────────────────


def test_retry_writes_audit_row(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_ACTIONS_ENABLED", "true")
    jid = new_uuid()
    backend = StubBackend(job_row=_stub_job_row(jid, status="failed"))
    conn = _RecordingConnection()
    client = _make_app(_RecordingPool(conn), backend=backend, auth_dependency=_fixed_auth())
    token = _get_csrf_token(client)
    resp = client.post(f"/jobs/{jid}/retry", data={"csrf_token": token}, follow_redirects=False)
    assert resp.status_code == 303  # pyright: ignore[reportUnknownMemberType]
    inserts = _audit_inserts(conn)
    assert len(inserts) == 1
    args = inserts[0][1]
    assert args[0] == "ops-admin@example.com"
    assert args[1] == "job.retry"
    assert args[3] == str(jid)


def test_retry_403_writes_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_ACTIONS_ENABLED", "false")
    jid = new_uuid()
    backend = StubBackend(job_row=_stub_job_row(jid, status="failed"))
    conn = _RecordingConnection()
    client = _make_app(_RecordingPool(conn), backend=backend, auth_dependency=_fixed_auth())
    token = _get_csrf_token(client)
    resp = client.post(f"/jobs/{jid}/retry", data={"csrf_token": token})
    assert resp.status_code == 403  # pyright: ignore[reportUnknownMemberType]
    assert conn.execute_calls == []


# ── Job snooze (backend-mediated, same transaction on the caller's conn) ─


def test_snooze_writes_its_audit_row_in_the_mutations_own_transaction(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The deferral and its audit row are one unit: the route opens ONE
    transaction on the admin pool and hands the same connection to the backend
    write and to the audit insert, so a reader can never find the reschedule
    without the record of who asked for it."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_ACTIONS_ENABLED", "true")
    jid = new_uuid()
    scheduled_at = datetime(2026, 12, 14, 12, 0, tzinfo=UTC)
    backend = StubBackend(
        job_row=_stub_job_row(jid, status="pending"),
        snooze_result=OperatorSnoozeResult(scheduled_at=scheduled_at),
    )
    conn = _RecordingConnection()
    client = _make_app(_RecordingPool(conn), backend=backend, auth_dependency=_fixed_auth())
    token = _get_csrf_token(client)
    resp = client.post(
        f"/jobs/{jid}/snooze",
        data={"csrf_token": token, "delay_seconds": "900", "reason": "maintenance window"},
        follow_redirects=False,
    )
    assert resp.status_code == 303  # pyright: ignore[reportUnknownMemberType]
    inserts = _audit_inserts(conn)
    assert len(inserts) == 1
    args = inserts[0][1]
    assert args[0] == "ops-admin@example.com"
    assert args[1] == "job.snooze"
    assert args[2] == "job"
    assert args[3] == str(jid)
    assert args[4] == "maintenance window"
    # The detail names the deferral the row now carries.
    assert isinstance(args[5], str), "the detail binds as jsonb text"
    detail = loads(args[5])
    assert detail["requested_delay_seconds"] == 900
    assert datetime.fromisoformat(detail["scheduled_at"]) == scheduled_at
    # Written inside the mutation's transaction, not after it.
    assert _audit_insert_depths(conn) == [1]
    assert conn.transaction_depth == 0
    # The backend received the normalized operator subject, not a principal
    # object: the event detail it writes names the same identity as the trail.
    assert backend.snooze_calls[0][2] == "ops-admin@example.com"


def test_snooze_refusal_writes_no_audit_row(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A refusal is not a mutation: the trail must not claim a deferral that
    never landed."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_ACTIONS_ENABLED", "true")
    jid = new_uuid()
    backend = StubBackend(
        job_row=_stub_job_row(jid, status="scheduled"),
        snooze_result=OperatorSnoozeResult(refusal="already_deferred_later"),
    )
    conn = _RecordingConnection()
    client = _make_app(_RecordingPool(conn), backend=backend, auth_dependency=_fixed_auth())
    token = _get_csrf_token(client)
    resp = client.post(
        f"/jobs/{jid}/snooze",
        data={"csrf_token": token, "delay_seconds": "60"},
        follow_redirects=False,
    )
    assert resp.status_code == 303  # pyright: ignore[reportUnknownMemberType]
    assert _audit_inserts(conn) == []


def test_snooze_403_writes_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_ACTIONS_ENABLED", "false")
    jid = new_uuid()
    backend = StubBackend(job_row=_stub_job_row(jid, status="pending"))
    conn = _RecordingConnection()
    client = _make_app(_RecordingPool(conn), backend=backend, auth_dependency=_fixed_auth())
    token = _get_csrf_token(client)
    resp = client.post(f"/jobs/{jid}/snooze", data={"csrf_token": token, "delay_seconds": "60"})
    assert resp.status_code == 403  # pyright: ignore[reportUnknownMemberType]
    assert conn.execute_calls == []
    assert backend.snooze_calls == []


# ── Job detail page renders the trail ────────────────────────────────────
#
# The detail-page trail pin runs the real router over the module's real
# pool: the audit row it renders is the one the cancel mutation itself
# wrote through record_admin_action into the real admin_audit table (the
# same write the mutation arms' recording stubs observe above), and the
# job row it renders beside is a real seeded row.


@pytest.mark.integration
async def test_job_detail_renders_audit_entries(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The job detail page renders the per-job audit trail - the real row
    the cancel mutation wrote, read back through the real detail route."""
    schema = module_pg_schema.schema_name
    jid = new_uuid()
    await clean_pg_conn.execute(
        f"""INSERT INTO "{schema}".jobs (
                id, actor, queue, payload, payload_schema_ver, max_attempts,
                retry_kind, status, priority, attempt, metadata,
                created_at, scheduled_at)
            VALUES ($1, 'send_email', 'default', '{{}}'::jsonb, 1, 3,
                'transient', 'pending', 0, 0, '{{}}'::jsonb, now(), now())""",
        jid,
    )
    token = await _pg_csrf_token(module_pg_pool, schema)
    app = _pg_app(
        module_pg_pool,
        schema,
        backend=StubBackend(job_row=_stub_job_row(jid, status="pending")),
        auth_dependency=_fixed_auth(),
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        client.cookies.set("taskq_csrf_token", token)
        cancel_resp = await client.post(
            f"/jobs/{jid}/cancel",
            data={"csrf_token": token, "reason": "duplicate run"},
            follow_redirects=False,
        )
        assert cancel_resp.status_code == 303
        resp = await client.get(f"/jobs/{jid}")
    assert resp.status_code == 200
    assert "Admin Audit Trail" in resp.text
    assert "ops-admin@example.com" in resp.text
    assert "job.cancel" in resp.text
    assert "duplicate run" in resp.text


@pytest.mark.integration
async def test_job_detail_without_audit_table_renders_empty_section(
    pg_dsn: str,
    module_pg_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A schema the audit migration has not reached degrades to the empty
    section, never a 500 (the same contract the schedules page has for a
    missing cron_schedules).

    The schema is the honest partially-migrated state: a fresh schema the
    real chain has applied exactly to ``01.00.19_01`` - ``jobs`` long
    present, ``admin_audit`` (``01.00.19_03``) not yet - and the real
    router reads it there. The degrade arm fires on the server's own
    ``UndefinedTableError``, not a scripted stand-in."""
    from taskq._ids import new_base62
    from taskq.migrate import apply_pending

    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    jid = new_uuid()
    schema = f"aad_{new_base62()}".lower()

    conn = await asyncpg.connect(pg_dsn)
    try:
        await apply_pending(conn, schema=schema, target="01.00.19_01")
        await conn.execute(
            f"""INSERT INTO "{schema}".jobs (
                    id, actor, queue, payload, payload_schema_ver, max_attempts,
                    retry_kind, status, priority, attempt, metadata,
                    created_at, scheduled_at)
                VALUES ($1, 'send_email', 'default', '{{}}'::jsonb, 1, 3,
                    'transient', 'pending', 0, 0, '{{}}'::jsonb, now(), now())""",
            jid,
        )
    finally:
        await conn.close()

    app = _pg_app(module_pg_pool, schema)
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            resp = await client.get(f"/jobs/{jid}")
            assert resp.status_code == 200
            assert "No admin actions recorded." in resp.text
            assert "No decisions recorded." in resp.text
    finally:
        drop_conn = await asyncpg.connect(pg_dsn)
        try:
            await drop_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        finally:
            await drop_conn.close()
