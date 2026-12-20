"""HTTP routes: the job API this app owns, plus its index and login pages.

Every route reads its client through :func:`get_tq`, typed against the
structural ``TaskQClient`` protocol, so a test can swap in a client over an
in-memory backend with ``app.dependency_overrides`` and no database.
"""

from __future__ import annotations

from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Request, status
from fastapi.responses import HTMLResponse
from pydantic import BaseModel

from examples.fastapi_app.access import DEMO_TENANT
from examples.fastapi_app.actors import ItemPayload, process_item
from taskq import JobId, TaskQClient

router = APIRouter()


class EnqueuedJob(BaseModel):
    """The handle a successful enqueue answers with."""

    job_id: UUID


class JobView(BaseModel):
    """A job's observable state: its status and, once terminal, its result."""

    job_id: UUID
    status: str
    result: dict[str, object] | None


class CancelView(BaseModel):
    """The outcome of a cancellation request, whether or not it was initiated."""

    job_id: UUID
    previous_status: str
    new_status: str
    cancellation_initiated: bool


def get_tq(request: Request) -> TaskQClient:
    """The one accessor every application route reads its client through.

    Tests override this dependency rather than reaching into ``app.state``,
    which is also why the return type is the protocol: the app's own routes
    work identically over a production ``TaskQ`` and an in-memory
    ``JobsClient``.
    """
    return request.app.state.tq


@router.get("/")
async def index() -> dict[str, str]:
    """A landing page naming the surfaces this app serves."""
    return {
        "service": "taskq-fastapi-example",
        "jobs": "/jobs",
        "api": "/v1",
        "runs": "/v1/runs",
        "progress": "/progress/api/job/{job_id}/state",
        "admin": "/admin",
    }


@router.get("/login", response_class=HTMLResponse)
async def login() -> str:
    """The admin mount's ``login_url``: how this demo authenticates a caller.

    The demo has no login form. When ``TASKQ_DEMO_AUTH_TOKEN`` is set, send
    that value as ``Authorization: Bearer <token>``; the admin mount redirects
    an unauthenticated browser here with the requested page in ``next``.
    """
    return (
        "<!doctype html><title>TaskQ FastAPI example</title>"
        "<p>This demo authenticates requests with a bearer token. Send "
        "<code>Authorization: Bearer &lt;TASKQ_DEMO_AUTH_TOKEN&gt;</code>.</p>"
    )


@router.post("/jobs", status_code=status.HTTP_201_CREATED)
async def enqueue_job(
    payload: ItemPayload = ItemPayload(),
    tq: TaskQClient = Depends(get_tq),
) -> EnqueuedJob:
    """Enqueue one ``process_item`` job for this demo's tenant."""
    handle = await tq.enqueue(process_item, payload, metadata={"tenant": DEMO_TENANT})
    return EnqueuedJob(job_id=handle.job_id)


@router.get("/jobs/{job_id}")
async def read_job(job_id: UUID, tq: TaskQClient = Depends(get_tq)) -> JobView:
    """Read a job's current status and, once terminal, its result."""
    row = await tq.get_row(JobId(job_id))
    if row is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="job not found")
    return JobView(job_id=job_id, status=row.status, result=row.result)


@router.delete("/jobs/{job_id}")
async def cancel_job(job_id: UUID, tq: TaskQClient = Depends(get_tq)) -> CancelView:
    """Request cancellation and report what actually happened."""
    try:
        outcome = await tq.cancel(JobId(job_id))
    except KeyError:
        # ``cancel``'s documented missing-job signal; the route turns it into
        # the same 404 ``read_job`` answers, rather than a false success.
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="job not found") from None
    return CancelView(
        job_id=job_id,
        previous_status=outcome.previous_status,
        new_status=outcome.new_status,
        cancellation_initiated=outcome.cancellation_initiated,
    )
