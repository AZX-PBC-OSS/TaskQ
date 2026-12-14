"""Operator snooze through the admin surface: the route contract and its control.

The behavioural contract this file owns is the HTTP one: strict delay parsing,
the gate order (actions, CSRF, form, backend), the uniform delegation to
``snooze_job_with_conn``, the refusal banners the operator lands on, and the
job-detail control's render conditions.

Three neighbouring suites own the rest of this feature's seams:
``tests/web_admin/test_admin_audit_trail.py`` pins that the applied deferral
writes its ``admin_audit`` row in the mutation's own transaction and that a
refusal writes none, ``tests/web_admin/test_pool_override_wiring.py`` pins that
the deferral and its audit row ride the admin pool (the override when the host
mounts one), ``tests/web_admin/test_bounded_pool.py`` pins that the single
admin checkout is bounded, and ``tests/test_operator_snooze_pg.py`` proves the
real-PostgreSQL write, its refusals and its event row.
"""

import html
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("jinja2")

from taskq._ids import new_job_id
from taskq.backend._protocol import (
    OPERATOR_SNOOZE_REFUSAL_VALUES,
    OperatorSnoozeRefusal,
    OperatorSnoozeResult,
)
from taskq.constants import ADMIN_SNOOZE_MAX_SECONDS, MIN_DEFERRAL_INTERVAL
from taskq.web.admin import create_router
from taskq.web.admin.jobs import (
    _SNOOZE_REFUSAL_MESSAGES,  # pyright: ignore[reportPrivateUsage]  # Why: exhaustive banner-coverage contract test against the backend refusal union.
)
from tests._job_record import full_record

from . import StubBackend, StubPool, StubRecord

pytestmark = [pytest.mark.fastapi]

_SNOOZED_AT = datetime(2026, 12, 14, 12, 0, tzinfo=UTC)
_AUDIT_FRAGMENT = 'INSERT INTO "taskq".admin_audit'

#: Every refusal the backend can report except ``not_found`` (which answers 404).
#: Derived from the protocol constant so adding a new refusal automatically
#: extends the redirect and banner tests.
_BANNER_REFUSALS: list[OperatorSnoozeRefusal] = sorted(
    OPERATOR_SNOOZE_REFUSAL_VALUES - {"not_found"}
)


def _get_csrf_token(client: Any) -> str:
    """GET the queues page to set the CSRF cookie, then return the token value."""
    client.get("/queues")
    return client.cookies.get("taskq_csrf_token", "")


def _app_that_records_the_audit_row(
    stub_pool: StubPool, make_app: Callable[..., Any], result: OperatorSnoozeResult
) -> tuple[Any, StubBackend]:
    """Build the served app on a pool that answers the audit INSERT.

    The applied path writes its ``admin_audit`` row in the mutation's own
    transaction, so the fail-closed stub needs a named answer for it before the
    route can return a redirect. The pool and the backend are wired here
    explicitly, so a test never depends on two fixtures sharing one instance.
    """
    stub_pool.scripts[_AUDIT_FRAGMENT] = "INSERT 0 1"
    backend = StubBackend(snooze_result=result)
    return make_app(pool=stub_pool, backend=backend), backend


def _applied(scheduled_at: datetime = _SNOOZED_AT) -> OperatorSnoozeResult:
    return OperatorSnoozeResult(scheduled_at=scheduled_at)


def _job_data(**overrides: object) -> dict[str, object]:
    """The minimal job mapping job_detail.html renders, with per-test overrides."""
    data: dict[str, object] = {
        "id": str(new_job_id()),
        "actor": "sync_data",
        "queue": "default",
        "status": "pending",
        "priority": 0,
        "attempt": 0,
        "max_attempts": 3,
        "retry_kind": "transient",
        "scheduled_at": "2026-12-14T11:00:00+00:00",
        "started_at": None,
        "finished_at": None,
        "error_class": None,
        "error_message": None,
        "error_traceback": None,
        "trace_id": None,
        "payload": "{}",
        "metadata": "{}",
    }
    data.update(overrides)
    return data


def _render_detail(
    monkeypatch: pytest.MonkeyPatch,
    **context: object,
) -> str:
    """Render the job detail template with the actions context a served page gets."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(StubPool())  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    template = bundle.templates.get_template("job_detail.html")
    base: dict[str, object] = {
        "job": _job_data(),
        "attempts": [],
        "events": [],
        "audit_entries": [],
        "terminal_statuses": frozenset(
            {"succeeded", "failed", "cancelled", "crashed", "abandoned"}
        ),
        "is_archived": False,
        "archived_at": None,
        "realtime_mode": "poll",
        "mode_label": "Polling",
        "csrf_token": "csrf-token",
        "admin_actions_enabled": True,
        "backend_configured": True,
        "snooze_min_seconds": int(MIN_DEFERRAL_INTERVAL.total_seconds()),
        "snooze_max_seconds": ADMIN_SNOOZE_MAX_SECONDS,
        "workflow_cancel_required": False,
        "workflow_retry_required": False,
        "workflow_run_id": None,
    }
    base.update(context)
    return template.render(**base)


# ── The 503 gate: no backend, no mutation ──────────────────────────────


def test_snooze_returns_503_without_backend(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = make_app()
    token = _get_csrf_token(client)
    resp = client.post(
        f"/jobs/{new_job_id()}/snooze",
        data={"csrf_token": token, "delay_seconds": "60"},
    )
    assert resp.status_code == 503  # pyright: ignore[reportUnknownMemberType]


# ── Strict delay parsing, at the boundary ──────────────────────────────


@pytest.mark.parametrize(
    "raw_delay",
    ["", "abc", "1.5", "1_000", "+60", " 60", "-60", "0x10", "60s", "\u0666\u0660"],
    ids=[
        "empty",
        "not-a-number",
        "fractional",
        "digit-separators",
        "explicit-sign",
        "leading-space",
        "negative",
        "hex",
        "unit-suffix",
        "non-ascii-digits",
    ],
)
def test_snooze_rejects_a_delay_that_is_not_whole_ascii_seconds(
    monkeypatch: pytest.MonkeyPatch, make_app_with_backend: Callable[..., Any], raw_delay: str
) -> None:
    """The browser's number input is a hint, not a contract: everything that is
    not a plain run of ASCII digits is a 400, never a silently repaired delay."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client, backend = make_app_with_backend(backend=StubBackend(snooze_result=_applied()))
    token = _get_csrf_token(client)
    resp = client.post(
        f"/jobs/{new_job_id()}/snooze",
        data={"csrf_token": token, "delay_seconds": raw_delay},
    )
    assert resp.status_code == 400  # pyright: ignore[reportUnknownMemberType]
    assert backend.snooze_calls == []


@pytest.mark.parametrize(
    "delay_seconds",
    [0, int(MIN_DEFERRAL_INTERVAL.total_seconds()) - 1, ADMIN_SNOOZE_MAX_SECONDS + 1],
    ids=["zero", "below-floor", "above-ceiling"],
)
def test_snooze_rejects_a_delay_outside_the_supported_window(
    monkeypatch: pytest.MonkeyPatch,
    make_app_with_backend: Callable[..., Any],
    delay_seconds: int,
) -> None:
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client, backend = make_app_with_backend(backend=StubBackend(snooze_result=_applied()))
    token = _get_csrf_token(client)
    resp = client.post(
        f"/jobs/{new_job_id()}/snooze",
        data={"csrf_token": token, "delay_seconds": str(delay_seconds)},
    )
    assert resp.status_code == 400  # pyright: ignore[reportUnknownMemberType]
    assert backend.snooze_calls == []


def test_snooze_rejects_an_oversized_digit_delay_as_a_client_error(
    monkeypatch: pytest.MonkeyPatch, make_app_with_backend: Callable[..., Any]
) -> None:
    """Digit-only input still fails with 400 when Python cannot convert it.

    The form is an untrusted boundary: the interpreter's integer-string digit
    limit must not turn an oversized delay into an unhandled server error.
    """
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client, backend = make_app_with_backend(backend=StubBackend(snooze_result=_applied()))
    token = _get_csrf_token(client)

    resp = client.post(
        f"/jobs/{new_job_id()}/snooze",
        data={"csrf_token": token, "delay_seconds": "9" * 5000},
    )

    assert resp.status_code == 400  # pyright: ignore[reportUnknownMemberType]
    assert backend.snooze_calls == []


@pytest.mark.parametrize(
    "delay_seconds",
    [int(MIN_DEFERRAL_INTERVAL.total_seconds()), ADMIN_SNOOZE_MAX_SECONDS],
    ids=["floor", "ceiling"],
)
def test_snooze_accepts_both_ends_of_the_window(
    monkeypatch: pytest.MonkeyPatch,
    stub_pool: StubPool,
    make_app: Callable[..., Any],
    delay_seconds: int,
) -> None:
    """The window's own bounds are inclusive: a boundary that rejects its own
    documented endpoints is off by one."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client, backend = _app_that_records_the_audit_row(stub_pool, make_app, _applied())
    token = _get_csrf_token(client)
    resp = client.post(
        f"/jobs/{new_job_id()}/snooze",
        data={"csrf_token": token, "delay_seconds": str(delay_seconds)},
        follow_redirects=False,
    )
    assert resp.status_code == 303  # pyright: ignore[reportUnknownMemberType]
    assert backend.snooze_calls[0][1] == delay_seconds


# ── The applied deferral ───────────────────────────────────────────────


def test_snooze_applies_through_the_caller_supplied_connection_form(
    monkeypatch: pytest.MonkeyPatch,
    stub_pool: StubPool,
    make_app: Callable[..., Any],
) -> None:
    """One uniform path for every backend: the route hands the write the
    admin-pool connection and lands the operator back on the job page."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    job_id = new_job_id()
    client, backend = _app_that_records_the_audit_row(stub_pool, make_app, _applied())
    token = _get_csrf_token(client)
    resp = client.post(
        f"/jobs/{job_id}/snooze",
        data={"csrf_token": token, "delay_seconds": "900", "reason": "waiting on upstream"},
        follow_redirects=False,
    )

    assert resp.status_code == 303  # pyright: ignore[reportUnknownMemberType]
    assert resp.headers["location"] == f"/jobs/{job_id}"  # pyright: ignore[reportUnknownMemberType]
    assert len(backend.snooze_calls) == 1
    called_id, delay_seconds, operator_subject, operator_reason = backend.snooze_calls[0]
    assert called_id == job_id
    assert delay_seconds == 900
    # The dev no-auth path records the explicit anonymous subject, never an
    # empty string, and never a raw principal object.
    assert operator_subject == "anonymous"
    assert operator_reason == "waiting on upstream"


def test_snooze_without_a_reason_passes_none(
    monkeypatch: pytest.MonkeyPatch,
    stub_pool: StubPool,
    make_app: Callable[..., Any],
) -> None:
    """The browser's empty optional input means no reason, not an empty string."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client, backend = _app_that_records_the_audit_row(stub_pool, make_app, _applied())
    token = _get_csrf_token(client)
    resp = client.post(
        f"/jobs/{new_job_id()}/snooze",
        data={"csrf_token": token, "delay_seconds": "60", "reason": ""},
        follow_redirects=False,
    )
    assert resp.status_code == 303  # pyright: ignore[reportUnknownMemberType]
    assert backend.snooze_calls[0][3] is None


def test_snooze_rejects_a_nul_in_the_reason(
    monkeypatch: pytest.MonkeyPatch, make_app_with_backend: Callable[..., Any]
) -> None:
    """The reason reaches a jsonb detail document, and PostgreSQL rejects a NUL
    in a jsonb string: the same clean 400 the list filters give, not an opaque
    driver error after the write half landed."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client, backend = make_app_with_backend(backend=StubBackend(snooze_result=_applied()))
    token = _get_csrf_token(client)
    resp = client.post(
        f"/jobs/{new_job_id()}/snooze",
        data={"csrf_token": token, "delay_seconds": "60", "reason": "bad\u0000reason"},
    )
    assert resp.status_code == 400  # pyright: ignore[reportUnknownMemberType]
    assert backend.snooze_calls == []


def test_snooze_returns_404_when_no_live_job_has_the_id(
    monkeypatch: pytest.MonkeyPatch, make_app_with_backend: Callable[..., Any]
) -> None:
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client, _ = make_app_with_backend(
        backend=StubBackend(snooze_result=OperatorSnoozeResult(refusal="not_found"))
    )
    token = _get_csrf_token(client)
    resp = client.post(
        f"/jobs/{new_job_id()}/snooze",
        data={"csrf_token": token, "delay_seconds": "60"},
    )
    assert resp.status_code == 404  # pyright: ignore[reportUnknownMemberType]


# ── Refusals: the operator is told which door closed ───────────────────


@pytest.mark.parametrize("refusal", _BANNER_REFUSALS)
def test_snooze_refusal_redirects_to_the_named_banner(
    monkeypatch: pytest.MonkeyPatch,
    make_app_with_backend: Callable[..., Any],
    refusal: OperatorSnoozeRefusal,
) -> None:
    """Every refusal lands the operator back on the job page with the reason
    named, and that reason is a banner code the page knows: a bare redirect
    would read as a deferral that landed."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    job_id = new_job_id()
    client, _ = make_app_with_backend(
        backend=StubBackend(snooze_result=OperatorSnoozeResult(refusal=refusal))
    )
    token = _get_csrf_token(client)
    resp = client.post(
        f"/jobs/{job_id}/snooze",
        data={"csrf_token": token, "delay_seconds": "60"},
        follow_redirects=False,
    )
    assert resp.status_code == 303  # pyright: ignore[reportUnknownMemberType]
    assert resp.headers["location"] == f"/jobs/{job_id}?error=snooze-{refusal}"  # pyright: ignore[reportUnknownMemberType]


def test_snooze_refusal_message_map_covers_every_banner_refusal() -> None:
    """Every non-404 backend refusal must have an operator banner message."""
    assert _SNOOZE_REFUSAL_MESSAGES.keys() == OPERATOR_SNOOZE_REFUSAL_VALUES - {"not_found"}
    assert all(text.strip() for text in _SNOOZE_REFUSAL_MESSAGES.values())


@pytest.mark.parametrize("refusal", _BANNER_REFUSALS)
def test_a_snooze_refusal_renders_its_banner_on_the_job_page(
    monkeypatch: pytest.MonkeyPatch,
    stub_pool: StubPool,
    make_app_with_backend: Callable[..., Any],
    refusal: OperatorSnoozeRefusal,
) -> None:
    """Every refusal code the redirect carries is a banner the page renders: the
    two halves of the refused-op contract meet in the template's error map."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    job_id = new_job_id()
    stub_pool.scripts['SELECT * FROM "taskq".jobs WHERE id = $1'] = StubRecord(
        full_record(job_id=job_id)
    )
    stub_pool.scripts['FROM "taskq".job_attempts WHERE job_id'] = []
    stub_pool.scripts['FROM "taskq".job_events WHERE job_id'] = []
    stub_pool.scripts['FROM "taskq".admin_audit'] = []
    client, _ = make_app_with_backend(backend=StubBackend())

    page = client.get(f"/jobs/{job_id}?error=snooze-{refusal}")

    assert page.status_code == 200  # pyright: ignore[reportUnknownMemberType]
    assert "Snooze was not applied" in page.text
    assert _SNOOZE_REFUSAL_MESSAGES[refusal] in html.unescape(page.text)


def test_an_unknown_error_code_renders_no_banner(
    monkeypatch: pytest.MonkeyPatch, stub_pool: StubPool, make_app_with_backend: Callable[..., Any]
) -> None:
    """The banner is keyed to real refusal codes: an arbitrary ``error`` query
    value must not be echoed onto the page as if it described this job."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    job_id = new_job_id()
    stub_pool.scripts['SELECT * FROM "taskq".jobs WHERE id = $1'] = StubRecord(
        full_record(job_id=job_id)
    )
    stub_pool.scripts['FROM "taskq".job_attempts WHERE job_id'] = []
    stub_pool.scripts['FROM "taskq".job_events WHERE job_id'] = []
    stub_pool.scripts['FROM "taskq".admin_audit'] = []
    client, _ = make_app_with_backend(backend=StubBackend())

    page = client.get(f"/jobs/{job_id}?error=snooze-not-a-real-refusal")

    assert page.status_code == 200  # pyright: ignore[reportUnknownMemberType]
    assert "Snooze was not applied" not in page.text


# ── Gate order ─────────────────────────────────────────────────────────


def test_snooze_refuses_when_actions_are_disabled_before_parsing_the_form(
    monkeypatch: pytest.MonkeyPatch, make_app_with_backend: Callable[..., Any]
) -> None:
    """A disabled deployment answers the actionable configuration refusal, even
    for a request whose delay could never parse: the actions gate is a
    precondition, not a second check after valid input."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_ACTIONS_ENABLED", "false")
    client, backend = make_app_with_backend(backend=StubBackend(snooze_result=_applied()))
    token = _get_csrf_token(client)
    resp = client.post(
        f"/jobs/{new_job_id()}/snooze",
        data={"csrf_token": token, "delay_seconds": "not-a-number"},
    )
    assert resp.status_code == 403  # pyright: ignore[reportUnknownMemberType]
    assert backend.snooze_calls == []


def test_snooze_requires_the_csrf_pair(
    monkeypatch: pytest.MonkeyPatch, make_app_with_backend: Callable[..., Any]
) -> None:
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client, backend = make_app_with_backend(backend=StubBackend(snooze_result=_applied()))
    _get_csrf_token(client)
    resp = client.post(f"/jobs/{new_job_id()}/snooze", data={"delay_seconds": "60"})
    assert resp.status_code == 403  # pyright: ignore[reportUnknownMemberType]
    assert backend.snooze_calls == []


# ── The job detail control ─────────────────────────────────────────────


def test_detail_page_offers_the_deferral_for_a_queued_job(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The form posts to the route, asks for whole seconds inside the supported
    window, and carries the CSRF token: the control is wired to the contract
    the route enforces."""
    job = _job_data()
    html = _render_detail(monkeypatch, job=job)
    assert f'action="/jobs/{job["id"]}/snooze"' in html
    assert 'name="delay_seconds"' in html
    assert 'name="reason"' in html
    assert 'value="csrf-token"' in html
    assert 'type="number"' in html
    assert 'min="1"' in html
    assert f'max="{ADMIN_SNOOZE_MAX_SECONDS}"' in html
    assert 'for="snooze-delay"' in html, "the delay input must carry a real label"
    assert 'id="snooze-delay"' in html
    assert 'for="snooze-reason"' in html, "the reason input must carry a real label"
    assert 'id="snooze-reason"' in html
    assert 'class="flex flex-col gap-4 sm:flex-row sm:items-start sm:justify-between"' in html, (
        "the job header must stack below the desktop breakpoint instead of overflowing"
    )
    assert 'class="inline-flex flex-wrap items-center gap-2"' in html, (
        "the deferral controls must wrap within a narrow job header"
    )


def test_detail_page_binds_snooze_bounds_from_render_context(
    monkeypatch: pytest.MonkeyPatch, stub_pool: StubPool, make_app_with_backend: Callable[..., Any]
) -> None:
    """The job detail route passes the canonical snooze bounds to the template,
    and the template renders those values rather than hardcoded literals."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    job_id = new_job_id()
    stub_pool.scripts['SELECT * FROM "taskq".jobs WHERE id = $1'] = StubRecord(
        {**full_record(job_id=job_id), "status": "pending"}
    )
    stub_pool.scripts['FROM "taskq".job_attempts WHERE job_id'] = []
    stub_pool.scripts['FROM "taskq".job_events WHERE job_id'] = []
    stub_pool.scripts['FROM "taskq".admin_audit'] = []
    client, _ = make_app_with_backend(backend=StubBackend())

    page = client.get(f"/jobs/{job_id}")
    assert page.status_code == 200  # pyright: ignore[reportUnknownMemberType]
    assert f'min="{int(MIN_DEFERRAL_INTERVAL.total_seconds())}"' in page.text
    assert f'max="{ADMIN_SNOOZE_MAX_SECONDS}"' in page.text

    custom_html = _render_detail(monkeypatch, snooze_min_seconds=15, snooze_max_seconds=7200)
    assert 'min="15"' in custom_html
    assert 'max="7200"' in custom_html


@pytest.mark.parametrize("status", ["pending", "scheduled"])
def test_detail_page_offers_the_deferral_for_both_queued_states(
    monkeypatch: pytest.MonkeyPatch, status: str
) -> None:
    html = _render_detail(monkeypatch, job=_job_data(status=status))
    assert "/snooze" in html


@pytest.mark.parametrize(
    ("context", "reason"),
    [
        ({"job": _job_data(status="running")}, "a live attempt defers through the actor"),
        ({"job": _job_data(status="succeeded")}, "a finished job has nothing to defer"),
        ({"workflow_cancel_required": True}, "the workflow partition withholds the form"),
        ({"admin_actions_enabled": False}, "a disabled deployment cannot post it"),
        ({"backend_configured": False}, "a deployment with no backend answers 503"),
    ],
    ids=[
        "running",
        "terminal",
        "workflow-partition",
        "actions-disabled",
        "no-backend",
    ],
)
def test_detail_page_withholds_a_form_whose_post_would_be_refused(
    monkeypatch: pytest.MonkeyPatch, context: dict[str, object], reason: str
) -> None:
    """A rendered button that posts to a guaranteed refusal is a dead button:
    the control is withheld for each refusal known at render time."""
    html = _render_detail(monkeypatch, **context)
    assert "/snooze" not in html, reason
