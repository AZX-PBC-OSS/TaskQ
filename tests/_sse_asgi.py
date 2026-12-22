"""Driving an SSE response through ASGI in a test, and ending sse-starlette's
per-thread shutdown watcher afterwards. Also owns the shared parser for the
SSE wire text those drives (and a buffered ``httpx.ASGITransport`` response)
produce.

``EventSourceResponse.__call__`` — the non-HEAD path every
``ManagedEventSourceResponse`` stream takes — starts the library's
shutdown watcher: a detached task, one per thread, that polls every 0.5 s
for the application-exit signal and otherwise never ends (upstream's
cooperative-shutdown design). A test that drives a real SSE response
through ASGI on the module event loop mints it; no test holds the task
reference, and the conftest leak guard correctly counts an unended
watcher as a leaked task. By default the drive that minted it ends it
inside the call. Concurrent drives opt out and share one outer
``settled_sse_shutdown_watcher`` scope so one drive cannot broadcast the
process-wide exit signal to its siblings. Neither shape needs a
teardown-time classifier tracking the library's private implementation.

The supported lifecycle is the library's public application-exit
contract: ``AppStatus.should_exit``, the attribute the library's own
``AppStatus.disable_automatic_graceful_drain`` documentation instructs
applications to set at shutdown. Setting it makes the watcher break its
poll, broadcast to the registered exit events, and return on its own;
its ``finally`` re-arms the per-thread flag, so the next drive mints a
fresh watcher. The attribute is process-global, so the settle is
flight-tracked: the first settle in a flight records the attribute's
prior value, every entrant sets it, and the last to finish restores the
recorded value — overlapping settles (one drive's settle still waiting
when another enters) cannot strand the flag set, whatever upstream
mints. While it is set, no other test can be streaming (one test runs
at a time in a worker), and a later drive in the same test starts from
the restored value. The attribute is public and
identical across the supported ``sse-starlette>=3.4.6`` range, so a
release that moves the contract fails these imports loudly at the drive
sites instead of an unrelated teardown guard misfiring.

Tasks the drive minted that do not end under the signal are left
pending: a genuine leak stays the leak guard's to name.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncGenerator, Iterable, Set
from typing import Any
from urllib.parse import urlsplit

import pytest
from sse_starlette.sse import AppStatus
from starlette.requests import ClientDisconnect


def parse_sse_frames(lines: Iterable[str]) -> list[dict[str, str]]:
    """Parse an SSE body's lines into one dict per frame.

    A blank line closes a frame; ``field: value`` lines become ``{field: value}``
    and a ``: comment`` line (a keepalive) becomes ``{"comment": ...}``. The
    split is on the first colon only, so a JSON ``data`` payload keeps its own
    colons intact.
    """
    frames: list[dict[str, str]] = []
    current: dict[str, str] = {}
    for line in lines:
        if line == "":
            if current:
                frames.append(current)
                current = {}
        elif line.startswith(": "):
            current["comment"] = line[2:]
        elif ":" in line:
            key, _, value = line.partition(":")
            current[key.strip()] = value.strip()
    if current:
        frames.append(current)
    return frames


#: The watcher polls every 0.5 s; four poll cycles of headroom for a
#: loaded runner before the minted tasks are left to the leak guard.
_WATCHER_EXIT_WAIT_SECS = 2.0

#: Settles in flight, and the flag value the FIRST entrant in the current
#: flight observed. The restore is the LAST finisher's job: a settle
#: entering while another is in flight reads an already-set flag, and
#: restoring that per-settle value would strand it set for the rest of
#: the process. Plain module state, mutated only in synchronous stretches
#: (no await sits between any read and its write), so cooperative
#: scheduling keeps the accounting exact.
_settles_in_flight = 0
_settles_flag_baseline = False


async def settle_sse_library_watcher(
    since: Set[asyncio.Task[object]], *, exit_wait: float = _WATCHER_EXIT_WAIT_SECS
) -> None:
    """End the shutdown watcher minted since *since*, and nothing else.

    Sets the library's public application-exit flag, waits up to *exit_wait*
    for the tasks minted since *since* to finish under it, and restores the
    flag's prior value: the first settle in a flight records that value and
    the last to finish restores it, so overlapping settles cannot strand the
    flag set. Completed tasks' outcomes are retrieved, so a task that died
    with a real exception is never reported unretrieved. Tasks still pending
    when the bound expires are left exactly as they are: the leak guard names
    them, which is the point.
    """
    global _settles_in_flight, _settles_flag_baseline
    current = asyncio.current_task()
    pending = {
        task for task in asyncio.all_tasks() - since if not task.done() and task is not current
    }
    if not pending:
        return
    if _settles_in_flight == 0:
        _settles_flag_baseline = AppStatus.should_exit
    AppStatus.should_exit = True
    _settles_in_flight += 1
    try:
        done, _left_pending = await asyncio.wait(pending, timeout=exit_wait)
        for task in done:
            with contextlib.suppress(asyncio.CancelledError):
                task.exception()
    finally:
        _settles_in_flight -= 1
        if _settles_in_flight == 0:
            AppStatus.should_exit = _settles_flag_baseline


@contextlib.asynccontextmanager
async def settled_sse_shutdown_watcher(
    *, exit_wait: float = _WATCHER_EXIT_WAIT_SECS
) -> AsyncGenerator[None, None]:
    """Wrap one direct ASGI drive of an ``EventSourceResponse``-family
    response so the shutdown watcher it mints is ended on every exit.

    The snapshot is taken before the drive and the settle runs in the
    ``finally``, so the abort paths — a send failure, a client disconnect
    surfacing as an exception — end the watcher too. Drives that mint
    nothing (HEAD short-circuits, ``ManagedStreamingResponse`` streams)
    settle no task and return immediately. *exit_wait* is the settle's own
    bound; callers that know their watcher's poll cadence may tighten it.
    """
    before: set[asyncio.Task[object]] = asyncio.all_tasks()
    try:
        yield
    finally:
        await settle_sse_library_watcher(before, exit_wait=exit_wait)


def _asgi_http_scope(path: str, *, method: str = "GET") -> dict[str, Any]:
    """A minimal ASGI 2.3 HTTP scope matching uvicorn's advertised spec version.

    A query string in *path* is split into ``query_string`` the way a server
    does, so a drive can exercise a route's query parameters; ``raw_path``
    carries the path alone, as the ASGI spec defines it.
    """
    split = urlsplit(path)
    return {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": "2.3"},
        "http_version": "1.1",
        "method": method,
        "scheme": "http",
        "path": split.path,
        "raw_path": split.path.encode("ascii"),
        "query_string": split.query.encode("ascii"),
        "root_path": "",
        "headers": [(b"host", b"test")],
        "client": ("127.0.0.1", 1234),
        "server": ("test", 80),
    }


async def open_sse_stream(
    app: Any,
    path: str,
    *,
    method: str = "GET",
    hold_until: asyncio.Event | None = None,
    opened: asyncio.Event | None = None,
    frames: list[str] | None = None,
    timeout: float = 10.0,  # noqa: ASYNC109  # Why: the bound is the drive's span, not an awaited operation's timeout.
    settle_watcher: bool = True,
) -> int:
    """Drive one ASGI request on a streaming route, returning its HTTP status.

    ``hold_until`` keeps the response open until the test releases it; with no
    hold the drive disconnects after the first frame (an ordinary client
    hang-up). ``opened`` fires on the first status or body message, ``frames``
    collects the body chunks, and ``method`` drives the HEAD short-circuit.
    ``timeout`` bounds a drive the test never releases, so a regression cannot
    park the suite forever. By default the shutdown watcher each drive mints
    is settled on every exit. When ``settle_watcher`` is false, the caller
    settles it once under an outer ``settled_sse_shutdown_watcher`` scope so
    concurrent drives do not broadcast the process-wide exit signal to each other.
    """
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    disconnect = hold_until if hold_until is not None else asyncio.Event()
    status = 0
    first_receive = True

    async def receive() -> dict[str, Any]:
        nonlocal first_receive
        if first_receive:
            first_receive = False
            return {"type": "http.request", "body": b"", "more_body": False}
        remaining = max(deadline - loop.time(), 0.001)
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(disconnect.wait(), timeout=remaining)
        return {"type": "http.disconnect"}

    async def send(message: dict[str, Any]) -> None:
        nonlocal status
        kind = message["type"]
        if kind == "http.response.start":
            status = int(message["status"])
            if status != 200:
                if opened is not None:
                    opened.set()
                if hold_until is None:
                    disconnect.set()
            return
        if kind != "http.response.body":
            return
        body: bytes = message.get("body", b"")
        if body:
            text = body.decode("utf-8", "replace")
            if frames is not None:
                frames.append(text)
            if opened is not None:
                opened.set()
        if not message.get("more_body", False) or hold_until is None:
            disconnect.set()

    if settle_watcher:
        async with settled_sse_shutdown_watcher():
            await app(_asgi_http_scope(path, method=method), receive, send)
    else:
        await app(_asgi_http_scope(path, method=method), receive, send)
    return status


class _ClientDisconnectError(OSError):
    """Sentinel raised by the test ASGI ``send`` callable on a forced abort."""


def _is_expected_disconnect(exc: BaseException) -> bool:
    """Whether *exc* consists solely of expected ASGI disconnect exceptions.

    Starlette's exception middleware wraps an ``OSError`` raised by ``send``
    after ``http.response.start`` in ``RuntimeError(...) from exc`` when an
    app registers an ``OSError`` handler; inspecting ``__cause__`` preserves
    only that exact wrapper while letting genuine route ``RuntimeError``s fail.
    """
    if isinstance(exc, (_ClientDisconnectError, ClientDisconnect)):
        return True
    if isinstance(exc, RuntimeError) and exc.__cause__ is not None:
        return _is_expected_disconnect(exc.__cause__)
    if isinstance(exc, BaseExceptionGroup):
        return bool(exc.exceptions) and all(_is_expected_disconnect(sub) for sub in exc.exceptions)
    return False


async def abort_before_first_chunk(app: Any, path: str, *, settle_watcher: bool = True) -> None:
    """Drive an ASGI GET whose client disconnects before the first body chunk.

    ``settle_watcher`` matches :func:`open_sse_stream`: false leaves the shared
    watcher to the caller's outer ``settled_sse_shutdown_watcher`` scope.
    """
    first_receive = True

    async def receive() -> dict[str, Any]:
        nonlocal first_receive
        if first_receive:
            first_receive = False
            return {"type": "http.request", "body": b"", "more_body": False}
        return {"type": "http.disconnect"}

    async def send(_message: dict[str, Any]) -> None:
        raise _ClientDisconnectError("client disconnected")

    try:
        if settle_watcher:
            async with settled_sse_shutdown_watcher():
                await app(_asgi_http_scope(path), receive, send)
        else:
            await app(_asgi_http_scope(path), receive, send)
    except (_ClientDisconnectError, ClientDisconnect):
        return
    except (RuntimeError, BaseExceptionGroup) as exc:
        if _is_expected_disconnect(exc):
            return
        raise
    pytest.fail(f"abort_before_first_chunk({path!r}) returned without raising a disconnect error")
