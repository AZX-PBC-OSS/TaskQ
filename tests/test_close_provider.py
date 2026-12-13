"""close_provider_bounded: releasing a credential provider at teardown."""

from __future__ import annotations

import asyncio
import threading
from typing import Any

import pytest
import structlog.testing

from taskq._close import close_provider_bounded, close_sync_or_async


class _Provider:
    def __init__(self, *, hang: bool = False, fail: bool = False) -> None:
        self.hang = hang
        self.fail = fail
        self.closed = 0

    async def aclose(self) -> None:
        if self.hang:
            await asyncio.Event().wait()
        if self.fail:
            raise RuntimeError("session already closed")
        self.closed += 1


class _SyncCloseProvider:
    def __init__(self, *, fail: bool = False) -> None:
        self.fail = fail
        self.closed = 0
        self.thread_id: int | None = None

    def close(self) -> None:
        self.thread_id = threading.get_ident()
        if self.fail:
            raise RuntimeError("sync transport close failed")
        self.closed += 1


class _SyncAcloseProvider:
    def __init__(self) -> None:
        self.closed = 0
        self.thread_id: int | None = None

    def aclose(self) -> None:
        self.thread_id = threading.get_ident()
        self.closed += 1


class _AsyncCloseOnlyProvider:
    def __init__(self) -> None:
        self.closed = 0
        self.thread_id: int | None = None

    async def close(self) -> None:
        self.thread_id = threading.get_ident()
        self.closed += 1


class _BothReleaseProvider:
    def __init__(self) -> None:
        self.aclose_calls = 0
        self.close_calls = 0

    def aclose(self) -> None:
        self.aclose_calls += 1

    def close(self) -> None:
        self.close_calls += 1


class _NonCallableAcloseProvider:
    aclose: None = None

    def __init__(self) -> None:
        self.close_calls = 0

    def close(self) -> None:
        self.close_calls += 1


class _SyncWrapperReturningAwaitableProvider:
    def __init__(self, *, hang: bool = False) -> None:
        self.hang = hang
        self.call_thread_id: int | None = None
        self.body_thread_id: int | None = None
        self.closed = 0

    def aclose(self) -> Any:
        self.call_thread_id = threading.get_ident()
        return self._finish()

    async def _finish(self) -> None:
        self.body_thread_id = threading.get_ident()
        if self.hang:
            await asyncio.Event().wait()
        self.closed += 1


class _ParkedSyncReleaseProvider:
    """Provider whose sync close parks on a threading.Event (released in finally)."""

    def __init__(self, *, method: str) -> None:
        self.park = threading.Event()
        self.parked = threading.Event()
        self.returned = threading.Event()
        self.thread_id: int | None = None
        setattr(self, method, self._release)

    def _release(self) -> None:
        self.thread_id = threading.get_ident()
        self.parked.set()
        self.park.wait(timeout=10.0)
        self.returned.set()


async def test_a_provider_with_aclose_is_closed() -> None:
    provider = _Provider()
    await close_provider_bounded(provider, "test", 1.0)
    assert provider.closed == 1


async def test_a_provider_without_release_method_is_left_alone() -> None:
    """A token signer or a caller-owned Vault client has nothing to release."""
    await close_provider_bounded(object(), "test", 1.0)


@pytest.mark.parametrize(
    "provider_type",
    [_SyncCloseProvider, _SyncAcloseProvider],
    ids=["sync-close", "sync-aclose"],
)
async def test_sync_release_runs_off_loop_with_no_false_error(
    provider_type: type[_SyncCloseProvider] | type[_SyncAcloseProvider],
) -> None:
    """Sync close()/aclose() runs off the event loop and logs no teardown error."""
    provider = provider_type()
    loop_thread = threading.get_ident()

    with structlog.testing.capture_logs() as logs:
        await close_provider_bounded(provider, "client", 1.0)

    assert provider.closed == 1
    assert provider.thread_id is not None
    assert provider.thread_id != loop_thread
    assert [e for e in logs if e["event"] == "provider-teardown-close-error"] == []


async def test_async_close_only_provider_runs_inline_on_loop() -> None:
    provider = _AsyncCloseOnlyProvider()
    loop_thread = threading.get_ident()

    with structlog.testing.capture_logs() as logs:
        await close_provider_bounded(provider, "client", 1.0)

    assert provider.closed == 1
    assert provider.thread_id == loop_thread
    assert [e for e in logs if e["event"] == "provider-teardown-close-error"] == []


async def test_aclose_takes_precedence_and_non_callable_aclose_falls_back_to_close() -> None:
    both = _BothReleaseProvider()
    await close_provider_bounded(both, "client", 1.0)
    assert both.aclose_calls == 1
    assert both.close_calls == 0

    fallback = _NonCallableAcloseProvider()
    await close_provider_bounded(fallback, "client", 1.0)
    assert fallback.close_calls == 1


async def test_sync_wrapper_returning_awaitable_completes_on_loop_and_hang_is_not_offloaded() -> (
    None
):
    loop_thread = threading.get_ident()
    ok_provider = _SyncWrapperReturningAwaitableProvider()
    with structlog.testing.capture_logs() as logs:
        await close_provider_bounded(ok_provider, "client", 1.0)
    assert ok_provider.closed == 1
    assert ok_provider.call_thread_id != loop_thread
    assert ok_provider.body_thread_id == loop_thread
    assert [e for e in logs if e["event"] == "provider-teardown-close-error"] == []

    hanging_provider = _SyncWrapperReturningAwaitableProvider(hang=True)
    with structlog.testing.capture_logs() as logs:
        await asyncio.wait_for(close_provider_bounded(hanging_provider, "client", 0.2), 2.0)
    assert hanging_provider.body_thread_id == loop_thread
    entry = next(e for e in logs if e["event"] == "provider-teardown-close-timeout")
    assert entry["label"] == "client"
    assert entry["close_timeout"] == 0.2
    assert entry["offloaded"] is False


async def test_a_hung_async_close_is_bounded_and_reported_as_not_offloaded() -> None:
    with structlog.testing.capture_logs() as logs:
        await asyncio.wait_for(close_provider_bounded(_Provider(hang=True), "ui-admin", 0.05), 2.0)
    entry = next(e for e in logs if e["event"] == "provider-teardown-close-timeout")
    assert entry["label"] == "ui-admin"
    assert entry["close_timeout"] == 0.05
    assert entry["offloaded"] is False


@pytest.mark.parametrize("method", ["close", "aclose"], ids=["sync-close", "sync-aclose"])
async def test_a_parked_sync_close_keeps_loop_responsive_and_reports_offloaded_timeout(
    method: str,
) -> None:
    """A blocking sync close/aclose runs on a worker thread, keeps the event
    loop free for sibling work, fires the close timeout promptly, logs
    offloaded=True, and never emits a false teardown error."""
    provider = _ParkedSyncReleaseProvider(method=method)
    loop_thread = threading.get_ident()
    sibling_ran = asyncio.Event()

    async def sibling() -> None:
        sibling_ran.set()

    with structlog.testing.capture_logs() as logs:
        teardown = asyncio.create_task(close_provider_bounded(provider, "client", 0.05))
        try:
            assert await asyncio.wait_for(asyncio.to_thread(provider.parked.wait, 5.0), 5.0)
            await asyncio.wait_for(sibling(), timeout=5.0)
            assert sibling_ran.is_set()
            await asyncio.wait_for(teardown, timeout=5.0)
        finally:
            provider.park.set()
            await asyncio.gather(teardown, return_exceptions=True)
        assert await asyncio.wait_for(asyncio.to_thread(provider.returned.wait, 5.0), 5.0)

    assert provider.thread_id is not None
    assert provider.thread_id != loop_thread
    timeouts = [e for e in logs if e["event"] == "provider-teardown-close-timeout"]
    assert len(timeouts) == 1
    assert timeouts[0]["label"] == "client"
    assert timeouts[0]["close_timeout"] == 0.05
    assert timeouts[0]["offloaded"] is True
    assert [e for e in logs if e["event"] == "provider-teardown-close-error"] == []


async def test_nested_offloaded_sync_release_reports_offloaded_true_on_timeout() -> None:
    """An async provider.aclose() whose inner close_sync_or_async() offloads a
    blocking sync credential still reports offloaded=True on timeout."""
    inner = _ParkedSyncReleaseProvider(method="close")

    class _WrappingAsyncProvider:
        async def aclose(self) -> None:
            await close_sync_or_async(inner)

    with structlog.testing.capture_logs() as logs:
        teardown = asyncio.create_task(
            close_provider_bounded(_WrappingAsyncProvider(), "worker", 0.05)
        )
        try:
            assert await asyncio.wait_for(asyncio.to_thread(inner.parked.wait, 5.0), 5.0)
            await asyncio.wait_for(teardown, timeout=5.0)
        finally:
            inner.park.set()
            await asyncio.gather(teardown, return_exceptions=True)
        assert await asyncio.wait_for(asyncio.to_thread(inner.returned.wait, 5.0), 5.0)

    entry = next(e for e in logs if e["event"] == "provider-teardown-close-timeout")
    assert entry["label"] == "worker"
    assert entry["close_timeout"] == 0.05
    assert entry["offloaded"] is True


async def test_a_failing_close_is_reported_and_never_raises() -> None:
    with structlog.testing.capture_logs() as logs:
        await close_provider_bounded(_Provider(fail=True), "ui-admin", 1.0)
    entry = next(e for e in logs if e["event"] == "provider-teardown-close-error")
    assert "RuntimeError" in entry["error"]


async def test_a_failing_sync_close_is_reported_and_never_raises() -> None:
    with structlog.testing.capture_logs() as logs:
        await close_provider_bounded(_SyncCloseProvider(fail=True), "client", 1.0)
    entry = next(e for e in logs if e["event"] == "provider-teardown-close-error")
    assert entry["label"] == "client"
    assert "sync transport close failed" in entry["error"]
