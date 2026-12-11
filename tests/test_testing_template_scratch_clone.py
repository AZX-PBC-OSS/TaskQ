"""``clone_scratch_db`` behaviour against a real PostgreSQL cluster.

A direct clone of an already-sealed template never rebuilds it, retries the
transient object-in-use (55006) failure without terminating anyone's sessions,
refuses a source that is not sealed, and removes the clone it created on every
post-clone-setup failure or cancellation while closing every session it opened.
"""

from __future__ import annotations

import asyncio
import contextlib
from typing import Any
from urllib.parse import urlsplit

import asyncpg
import pytest
import structlog

from taskq.testing.template import clone_scratch_db
from tests._template_db_fixtures import (
    _assert_session_count,
    _CancellingConnection,
    _create_database,
    _create_database_attempts,
    _drop_quietly,
    _DropFailingConnection,
    _execute,
    _fetchval,
    _install_failing_clone_connection,
    _quiescent_session_count,
    _run_token,
    _scratch_name,
    _session_count,
    _template_prefix,
    _template_state,
    _TemplateHarness,
)

pytestmark = pytest.mark.integration


class _HangingDropConnection:
    """Delegating connection whose ``DROP DATABASE`` never completes."""

    def __init__(self, inner: asyncpg.Connection) -> None:
        self._inner = inner

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    async def execute(self, query: str, *args: Any, **kwargs: Any) -> Any:
        if query.lstrip().upper().startswith("DROP DATABASE"):
            await asyncio.Future()
        return await self._inner.execute(query, *args, **kwargs)


async def test_clone_scratch_db_clones_a_sealed_template_directly(
    pg_dsn: str, templates: _TemplateHarness
) -> None:
    params: dict[str, Any] = {"schema": "tq_direct_clone", "extra_fingerprint": "direct-clone"}
    tpl_db = await templates.ensure(**params)
    before = await _template_state(pg_dsn, tpl_db)
    assert before is not None
    scratch_name = _scratch_name("direct_clone")
    setup: dict[str, object] = {}
    admin_database = str(await _fetchval(pg_dsn, "SELECT current_database()"))

    async def _record_setup(conn: asyncpg.Connection, db_name: str) -> None:
        setup["database"] = await conn.fetchval("SELECT current_database()")
        setup["clone_exists"] = await conn.fetchval(
            "SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = $1)", db_name
        )

    returned = await templates.clone_from_template(
        scratch_name, template_db=tpl_db, post_clone_setup=_record_setup
    )
    try:
        assert urlsplit(returned).path == f"/{scratch_name}", (
            "the returned DSN must be admin_dsn rewritten to the scratch database"
        )
        assert setup["database"] == admin_database, (
            "post_clone_setup must run on the administrative connection, not a new one"
        )
        assert setup["clone_exists"] is True, "post_clone_setup must run after the clone exists"

        conn = await asyncpg.connect(returned)
        try:
            assert await conn.fetchval("SELECT current_database()") == scratch_name
            assert await conn.fetchval("SELECT to_regclass($1)", "tq_direct_clone.jobs") is not None
        finally:
            await conn.close()

        after = await _template_state(pg_dsn, tpl_db)
        assert after is not None
        assert int(after["oid"]) == int(before["oid"]), "cloning must never rebuild the template"
    finally:
        await templates.drop_scratch(scratch_name)


async def test_clone_scratch_db_retries_object_in_use_without_terminating_sessions(
    pg_dsn: str,
    templates: _TemplateHarness,
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    params: dict[str, Any] = {"schema": "tq_direct_retry", "extra_fingerprint": "direct-retry"}
    tpl_db = await templates.ensure(**params)
    connections = _install_failing_clone_connection(monkeypatch, failures=2)
    scratch_name = _scratch_name("direct_retry")

    await templates.clone_from_template(scratch_name, template_db=tpl_db, clone_attempts=5)
    try:
        assert _create_database_attempts(connections) == 3, (
            "a direct clone must retry the transient 55006 clone failure"
        )
        assert [
            event["attempt"]
            for event in structlog_capture
            if event["event"] == "template-clone-retry"
        ] == [1, 2]
        assert not any(
            "pg_terminate_backend" in statement.lower()
            for connection in connections
            for statement in connection.statements
        ), "a direct clone must never terminate foreign sessions"
    finally:
        await templates.drop_scratch(scratch_name)


@pytest.mark.parametrize(
    "source_state",
    ["missing", "ordinary-database", "marked-but-connectable"],
    ids=["missing", "ordinary-database", "unsealed"],
)
async def test_clone_scratch_db_requires_a_sealed_template(pg_dsn: str, source_state: str) -> None:
    label = source_state.replace("-", "_")
    source_name = f"tq_source_{_run_token()}_{label}"
    scratch_name = _scratch_name(f"rejected_source_{label}")
    await _execute(pg_dsn, f'DROP DATABASE IF EXISTS "{source_name}" WITH (FORCE)')
    try:
        if source_state != "missing":
            await _create_database(pg_dsn, source_name)
        if source_state == "marked-but-connectable":
            await _execute(pg_dsn, f'ALTER DATABASE "{source_name}" WITH IS_TEMPLATE = true')

        with pytest.raises(ValueError) as excinfo:
            await clone_scratch_db(
                pg_dsn,
                scratch_name,
                template_db=source_name,
                template_prefix=_template_prefix(),
            )

        assert source_name in str(excinfo.value), "the refusal must name the rejected source"
        assert await _template_state(pg_dsn, scratch_name) is None, (
            "a rejected source must not create the scratch database"
        )
    finally:
        await _drop_quietly(pg_dsn, scratch_name)
        if source_state != "missing":
            with contextlib.suppress(Exception):
                await _execute(pg_dsn, f'ALTER DATABASE "{source_name}" WITH IS_TEMPLATE = false')
            await _execute(pg_dsn, f'DROP DATABASE IF EXISTS "{source_name}" WITH (FORCE)')


async def test_failed_post_clone_setup_removes_the_new_scratch_database(
    pg_dsn: str, templates: _TemplateHarness
) -> None:
    params: dict[str, Any] = {
        "schema": "tq_post_setup_failure",
        "extra_fingerprint": "post-setup-failure",
    }
    tpl_db = await templates.ensure(**params)
    scratch_name = _scratch_name("post_setup_failure")
    failure = RuntimeError("database grant failed")

    async def _failing_setup(conn: asyncpg.Connection, db_name: str) -> None:
        raise failure

    try:
        with pytest.raises(RuntimeError) as excinfo:
            await clone_scratch_db(
                pg_dsn,
                scratch_name,
                template_db=tpl_db,
                template_prefix=_template_prefix(),
                post_clone_setup=_failing_setup,
            )

        assert excinfo.value is failure, "the setup failure must not be masked"
        assert await _template_state(pg_dsn, scratch_name) is None, (
            "a failed post_clone_setup must drop the clone it created"
        )

        reusable = await templates.clone_from_template(scratch_name, template_db=tpl_db)
        assert urlsplit(reusable).path == f"/{scratch_name}", (
            "the cleaned-up name must be immediately cloneable again"
        )
        await templates.drop_scratch(scratch_name)
    finally:
        await _drop_quietly(pg_dsn, scratch_name)


async def test_cancelled_post_clone_setup_removes_the_new_scratch_database(
    pg_dsn: str, templates: _TemplateHarness
) -> None:
    params: dict[str, Any] = {
        "schema": "tq_post_setup_cancel",
        "extra_fingerprint": "post-setup-cancel",
    }
    tpl_db = await templates.ensure(**params)
    scratch_name = _scratch_name("post_setup_cancel")

    async def _cancel_setup(conn: asyncpg.Connection, db_name: str) -> None:
        task = asyncio.current_task()
        assert task is not None
        task.cancel()
        await asyncio.sleep(0)

    clone = asyncio.create_task(
        clone_scratch_db(
            pg_dsn,
            scratch_name,
            template_db=tpl_db,
            template_prefix=_template_prefix(),
            post_clone_setup=_cancel_setup,
        )
    )
    try:
        with pytest.raises(asyncio.CancelledError):
            await clone

        assert await _template_state(pg_dsn, scratch_name) is None, (
            "cancellation during post_clone_setup must drop the clone it created"
        )
    finally:
        await _drop_quietly(pg_dsn, scratch_name)


async def test_failed_post_clone_setup_cleans_up_after_closing_the_admin_connection(
    pg_dsn: str, templates: _TemplateHarness
) -> None:
    params: dict[str, Any] = {
        "schema": "tq_post_setup_closed_admin",
        "extra_fingerprint": "post-setup-closed-admin",
    }
    tpl_db = await templates.ensure(**params)
    scratch_name = _scratch_name("post_setup_closed_admin")
    failure = RuntimeError("post-clone setup failed after closing its connection")

    async def _close_admin_and_fail(conn: asyncpg.Connection, db_name: str) -> None:
        await conn.close()
        raise failure

    try:
        with pytest.raises(RuntimeError) as excinfo:
            await clone_scratch_db(
                pg_dsn,
                scratch_name,
                template_db=tpl_db,
                template_prefix=_template_prefix(),
                post_clone_setup=_close_admin_and_fail,
            )

        assert excinfo.value is failure
        assert await _template_state(pg_dsn, scratch_name) is None, (
            "cleanup must use a fresh connection when post_clone_setup broke the admin session"
        )
    finally:
        await _drop_quietly(pg_dsn, scratch_name)


@pytest.mark.parametrize(
    "signal_case",
    [
        pytest.param("cancelled", id="cancelled"),
        pytest.param("keyboard-interrupt", id="keyboard-interrupt"),
    ],
)
async def test_cancelled_cleanup_propagates_signal_and_closes_sessions(
    pg_dsn: str,
    templates: _TemplateHarness,
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
    signal_case: str,
) -> None:
    params: dict[str, Any] = {
        "schema": "tq_post_setup_cleanup_cancel",
        "extra_fingerprint": "post-setup-cleanup-cancel",
    }
    tpl_db = await templates.ensure(**params)
    scratch_name = _scratch_name(f"post_setup_cleanup_{signal_case.replace('-', '_')}")
    failure = RuntimeError("post-clone setup failed before cleanup was interrupted")
    real_connect = asyncpg.connect
    connections: list[asyncpg.Connection] = []
    setup_failed = False

    async def _connect_interrupting_cleanup(dsn: str, **kwargs: Any) -> Any:
        if setup_failed and signal_case == "keyboard-interrupt":
            raise KeyboardInterrupt("operator interrupted setup cleanup")
        inner = await real_connect(dsn, **kwargs)
        connections.append(inner)
        return _CancellingConnection(inner, cancel_on="drop")

    async def _failing_setup(conn: asyncpg.Connection, db_name: str) -> None:
        nonlocal setup_failed
        setup_failed = True
        raise failure

    expected_signal: type[BaseException] = (
        asyncio.CancelledError if signal_case == "cancelled" else KeyboardInterrupt
    )
    baseline = await _quiescent_session_count(pg_dsn)
    try:
        with monkeypatch.context() as scoped:
            scoped.setattr(asyncpg, "connect", _connect_interrupting_cleanup)
            if signal_case == "cancelled":
                clone = asyncio.create_task(
                    clone_scratch_db(
                        pg_dsn,
                        scratch_name,
                        template_db=tpl_db,
                        template_prefix=_template_prefix(),
                        post_clone_setup=_failing_setup,
                    )
                )
                with pytest.raises(expected_signal):
                    await clone
                assert clone.cancelled(), "the clone task must finish in the cancelled state"
            else:
                with pytest.raises(expected_signal):
                    await clone_scratch_db(
                        pg_dsn,
                        scratch_name,
                        template_db=tpl_db,
                        template_prefix=_template_prefix(),
                        post_clone_setup=_failing_setup,
                    )

        assert len(connections) == (2 if signal_case == "cancelled" else 1)
        assert all(conn.is_closed() for conn in connections), (
            "both the clone session and any opened cleanup session must close deterministically"
        )
        await _assert_session_count(pg_dsn, baseline)
        assert not any(
            event["event"] == "scratch-db-setup-cleanup-failed" for event in structlog_capture
        ), "external cancellation or interrupt must not be logged as a cleanup failure"
    finally:
        for conn in connections:
            await conn.close()
        await _drop_quietly(pg_dsn, scratch_name)


async def test_failed_cleanup_keeps_the_post_clone_setup_error_and_reports_it(
    pg_dsn: str,
    templates: _TemplateHarness,
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    params: dict[str, Any] = {
        "schema": "tq_post_setup_cleanup",
        "extra_fingerprint": "post-setup-cleanup",
    }
    tpl_db = await templates.ensure(**params)
    scratch_name = _scratch_name("post_setup_cleanup")
    setup_failure = RuntimeError("post-clone grant failed")
    cleanup_failure = RuntimeError("database is still in use")
    real_connect = asyncpg.connect

    async def _connect_failing_drop(dsn: str, **kwargs: Any) -> Any:
        inner = await real_connect(dsn, **kwargs)
        return _DropFailingConnection(inner, error=cleanup_failure)

    async def _failing_setup(conn: asyncpg.Connection, db_name: str) -> None:
        raise setup_failure

    try:
        with monkeypatch.context() as scoped:
            scoped.setattr(asyncpg, "connect", _connect_failing_drop)
            with pytest.raises(RuntimeError) as excinfo:
                await clone_scratch_db(
                    pg_dsn,
                    scratch_name,
                    template_db=tpl_db,
                    template_prefix=_template_prefix(),
                    post_clone_setup=_failing_setup,
                )
        assert excinfo.value is setup_failure, (
            "a cleanup failure must not replace the post_clone_setup error"
        )

        events = [
            event
            for event in structlog_capture
            if event["event"] == "scratch-db-setup-cleanup-failed"
        ]
        assert len(events) == 1
        event = events[0]
        assert event["database"] == scratch_name
        assert event["host"] == urlsplit(pg_dsn).hostname
        assert event["error_type"] == "RuntimeError"
        password = urlsplit(pg_dsn).password
        if password:
            assert password not in repr(events), "cleanup logging must never echo the DSN password"
    finally:
        await _drop_quietly(pg_dsn, scratch_name)


async def test_cleanup_timeout_keeps_the_setup_error_and_closes_sessions(
    pg_dsn: str,
    templates: _TemplateHarness,
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """A wedged cleanup is bounded without replacing the setup failure."""
    params: dict[str, Any] = {
        "schema": "tq_post_setup_cleanup_timeout",
        "extra_fingerprint": "post-setup-cleanup-timeout",
    }
    tpl_db = await templates.ensure(**params)
    scratch_name = _scratch_name("post_setup_cleanup_timeout")
    setup_failure = RuntimeError("post-clone setup failed before cleanup hung")
    real_connect = asyncpg.connect
    connections: list[asyncpg.Connection] = []

    async def _connect_hanging_drop(dsn: str, **kwargs: Any) -> Any:
        inner = await real_connect(dsn, **kwargs)
        connections.append(inner)
        return _HangingDropConnection(inner)

    async def _failing_setup(conn: asyncpg.Connection, db_name: str) -> None:
        raise setup_failure

    baseline = await _quiescent_session_count(pg_dsn)
    try:
        with monkeypatch.context() as scoped:
            scoped.setattr(asyncpg, "connect", _connect_hanging_drop)
            with pytest.raises(RuntimeError) as excinfo:
                await asyncio.wait_for(
                    clone_scratch_db(
                        pg_dsn,
                        scratch_name,
                        template_db=tpl_db,
                        template_prefix=_template_prefix(),
                        post_clone_setup=_failing_setup,
                        operation_timeout_secs=0.5,
                    ),
                    timeout=3,
                )

        assert excinfo.value is setup_failure
        events = [
            event
            for event in structlog_capture
            if event["event"] == "scratch-db-setup-cleanup-failed"
        ]
        assert len(events) == 1
        assert events[0]["database"] == scratch_name
        assert events[0]["error_type"] == "TimeoutError"
        assert len(connections) == 2
        assert all(conn.is_closed() for conn in connections)
        await _assert_session_count(pg_dsn, baseline)
        assert await _template_state(pg_dsn, scratch_name) is not None, (
            "positive control: the interrupted cleanup did not drop the scratch database"
        )
    finally:
        for conn in connections:
            conn.terminate()
        await _drop_quietly(pg_dsn, scratch_name)


async def test_clone_and_its_failure_paths_leak_no_postgresql_sessions(
    pg_dsn: str, templates: _TemplateHarness
) -> None:
    params: dict[str, Any] = {"schema": "tq_clone_sessions", "extra_fingerprint": "clone-sessions"}
    tpl_db = await templates.ensure(**params)
    baseline = await _quiescent_session_count(pg_dsn)
    # Why: a counter that can never move would make every later assertion vacuous.
    live_session = await asyncpg.connect(pg_dsn)
    try:
        assert await _session_count(pg_dsn) == baseline + 1
    finally:
        await live_session.close()
    await _assert_session_count(pg_dsn, baseline)

    for index in range(3):
        scratch_name = _scratch_name(f"sessions_ok_{index}")
        await templates.clone_from_template(scratch_name, template_db=tpl_db)
        await templates.drop_scratch(scratch_name)
        await _assert_session_count(
            pg_dsn,
            baseline,
            message="a successful clone must close every session it opened",
        )

    async def _failing_setup(conn: asyncpg.Connection, db_name: str) -> None:
        raise RuntimeError("post-clone setup failed")

    for index in range(3):
        scratch_name = _scratch_name(f"sessions_error_{index}")
        try:
            with pytest.raises(RuntimeError):
                await clone_scratch_db(
                    pg_dsn,
                    scratch_name,
                    template_db=tpl_db,
                    template_prefix=_template_prefix(),
                    post_clone_setup=_failing_setup,
                )
            assert await _template_state(pg_dsn, scratch_name) is None
            await _assert_session_count(
                pg_dsn,
                baseline,
                message="the post_clone_setup error path must close its sessions and cleanup session",
            )
        finally:
            await _drop_quietly(pg_dsn, scratch_name)

    async def _cancel_setup(conn: asyncpg.Connection, db_name: str) -> None:
        task = asyncio.current_task()
        assert task is not None
        task.cancel()
        await asyncio.sleep(0)

    for index in range(3):
        scratch_name = _scratch_name(f"sessions_cancel_{index}")
        clone = asyncio.create_task(
            clone_scratch_db(
                pg_dsn,
                scratch_name,
                template_db=tpl_db,
                template_prefix=_template_prefix(),
                post_clone_setup=_cancel_setup,
            )
        )
        try:
            with pytest.raises(asyncio.CancelledError):
                await clone
            assert await _template_state(pg_dsn, scratch_name) is None
            await _assert_session_count(
                pg_dsn,
                baseline,
                message="the cancellation path must close its sessions and cleanup session",
            )
        finally:
            await _drop_quietly(pg_dsn, scratch_name)
