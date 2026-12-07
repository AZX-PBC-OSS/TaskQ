"""The admin UI's relative-time filter must not answer from the app clock.

Every timestamp the admin UI renders was written by the database clock.
Subtracting them from ``datetime.now()`` in the admin process makes the
displayed age wrong by exactly the app-to-database skew -- NTP drift, a
paused VM, a container clock, WSL2's documented stepping -- and the
question it answers ("how stale is this row?") is asked during an
incident, when a wrong answer costs the most.

Skew direction (see tests/_clock_skew.py): an app clock AHEAD of the
server inflates ages, so a row written a moment ago reads as minutes old.
The assertions here are on the rendered HTML of a real admin request.
"""

import re
from collections.abc import AsyncIterator
from datetime import timedelta

import httpx
import pytest

pytest.importorskip("fastapi", reason="requires taskq[fastapi]")
import pytest_asyncio
from fastapi import FastAPI
from pydantic import BaseModel

import taskq.web.admin._factory as factory
from taskq.actor import actor
from taskq.client import JobsClient
from taskq.web.admin import create_router, setup_admin_state
from tests._clock_skew import app_clock_ahead

pytestmark = [pytest.mark.fastapi]

pytestmark = pytest.mark.integration

_SKEW = timedelta(minutes=5)


def _renders_a_fresh_age(body: str) -> bool:
    """Whether a rendered row's age cell reads as seconds old."""
    return re.search(r">\s*(?:now|a second ago|\d+ seconds ago)\s*</span>", body) is not None


class _Payload(BaseModel):
    value: int = 1


@actor(name="_time_ago_actor")
async def _time_ago_actor(payload: _Payload) -> None:
    pass


@pytest.fixture(autouse=True)
def _dev_environment(monkeypatch: pytest.MonkeyPatch) -> None:  # pyright: ignore[reportUnusedFunction]  # Why: autouse fixture consumed implicitly by the test runner.
    """Same rationale as tests/test_web_admin_integration.py: this file
    tests rendering, not the auth gate, so it builds an unauthenticated
    router under a dev environment label."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")


@pytest.fixture
def _app_clock_ahead_of_server(monkeypatch: pytest.MonkeyPatch) -> None:  # pyright: ignore[reportUnusedFunction]  # Why: requested by name as a test parameter; pyright does not track fixture usage.
    monkeypatch.setattr(factory, "_app_now", app_clock_ahead(_SKEW))


@pytest_asyncio.fixture
async def admin_client(
    clean_jobs_app: tuple[object, object],
) -> AsyncIterator[httpx.AsyncClient]:
    """An admin app served over ASGI, on the same pool the job is seeded in."""
    deps, backend = clean_jobs_app
    schema: str = deps.settings.schema_name  # pyright: ignore[reportAttributeAccessIssue]  # Why: WorkerDeps is only imported for typing in this suite's convention; the field exists at runtime.
    client = JobsClient(backend)  # pyright: ignore[reportArgumentType]  # Why: as above.
    await client.enqueue(_time_ago_actor, _Payload())

    app = FastAPI()
    bundle = create_router(deps.worker_pool, schema=schema, base_path="/admin")  # pyright: ignore[reportAttributeAccessIssue]  # Why: as above.
    setup_admin_state(app, bundle)
    app.include_router(bundle.router, prefix="/admin")
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as http_client:
        yield http_client


async def test_rendered_age_ignores_app_clock_skew(
    admin_client: httpx.AsyncClient,
    _app_clock_ahead_of_server: None,
) -> None:
    """A job created a moment ago must render as "now" on a host whose
    clock runs five minutes ahead of the database."""
    response = await admin_client.get("/admin/jobs")
    assert response.status_code == 200
    body = response.text

    assert "_time_ago_actor" in body, "the seeded job must be on the page"
    assert "5 minutes ago" not in body, (
        f"a just-created job rendered as five minutes old because the age was "
        f"measured against an app clock {_SKEW} ahead of the database"
    )
    assert _renders_a_fresh_age(body), (
        "the seeded row's age must read as seconds old, not as an ISO timestamp "
        "or a skewed age: the filter ages it against the measured database clock"
    )


async def test_rendered_age_is_correct_without_skew(
    admin_client: httpx.AsyncClient,
) -> None:
    """The unskewed case keeps rendering a fresh row as "now"."""
    response = await admin_client.get("/admin/jobs")
    assert response.status_code == 200
    assert "5 minutes ago" not in response.text
    assert _renders_a_fresh_age(response.text)
