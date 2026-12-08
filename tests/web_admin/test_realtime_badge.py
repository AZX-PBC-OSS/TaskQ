"""Unit tests for the three-state real-time badge and Redis health cache in the admin UI."""

from unittest.mock import AsyncMock

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("jinja2")

from taskq.web.admin import create_router
from taskq.web.admin._factory import (  # pyright: ignore[reportPrivateUsage]  # Why: testing internal cache mechanics that have no other public surface.
    _RedisHealthCache,
    get_realtime_mode,
)

from . import _StubPool

pytestmark = [pytest.mark.fastapi]


# ---------------------------------------------------------------------------
# no redis_client → always polling
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_no_redis_client_returns_polling() -> None:
    """A missing Redis client returns ('polling', 'polling mode')."""
    result = await get_realtime_mode(None, _RedisHealthCache())
    assert result == ("polling", "polling mode")


# ---------------------------------------------------------------------------
# redis_client present, ping succeeds → realtime
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_redis_ping_success_returns_realtime() -> None:
    """Successful ping returns ('realtime', 'real-time mode')."""
    mock_client = AsyncMock()
    mock_client.ping = AsyncMock(return_value=True)
    result = await get_realtime_mode(mock_client, _RedisHealthCache())
    assert result == ("realtime", "real-time mode")


# ---------------------------------------------------------------------------
# redis_client present, ping raises ConnectionError → degraded
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_redis_ping_connection_error_returns_degraded() -> None:
    """ping raising ConnectionError returns ('polling-degraded', ...)."""
    mock_client = AsyncMock()
    mock_client.ping = AsyncMock(side_effect=ConnectionError("refused"))
    result = await get_realtime_mode(mock_client, _RedisHealthCache())
    assert result == ("polling-degraded", "polling mode (Redis unavailable)")


# ---------------------------------------------------------------------------
# ping raises asyncio.TimeoutError → degraded
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_redis_ping_timeout_returns_degraded() -> None:
    """ping raising asyncio.TimeoutError returns ('polling-degraded', ...)."""
    mock_client = AsyncMock()
    mock_client.ping = AsyncMock(side_effect=TimeoutError())
    result = await get_realtime_mode(mock_client, _RedisHealthCache())
    assert result == ("polling-degraded", "polling mode (Redis unavailable)")


# ---------------------------------------------------------------------------
# cache hit - ping called exactly once across two calls within TTL
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_cache_hit_ping_called_once() -> None:
    """Two calls within the cache TTL invoke ping exactly once."""
    mock_client = AsyncMock()
    mock_client.ping = AsyncMock(return_value=True)
    cache = _RedisHealthCache()

    first = await get_realtime_mode(mock_client, cache)
    second = await get_realtime_mode(mock_client, cache)

    assert first == ("realtime", "real-time mode")
    assert second == ("realtime", "real-time mode")
    mock_client.ping.assert_called_once()


# ---------------------------------------------------------------------------
# cache expiry - ping called twice when expires_at is wound back
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_cache_expiry_ping_called_twice() -> None:
    """Expiring the cache between two calls causes ping to be called twice."""
    mock_client = AsyncMock()
    mock_client.ping = AsyncMock(return_value=True)
    cache = _RedisHealthCache()

    # First call populates the cache.
    await get_realtime_mode(mock_client, cache)
    assert mock_client.ping.call_count == 1

    # Forcibly expire the cache by winding expires_at to the past.
    cache.expires_at = 0.0

    # Second call should re-ping because the cache is stale.
    await get_realtime_mode(mock_client, cache)
    assert mock_client.ping.call_count == 2


# ---------------------------------------------------------------------------
# one app's Redis verdict never decides another app's
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_broken_redis_on_one_app_never_degrades_another_app() -> None:
    """Each app's cache holds its own verdict for the whole TTL window.

    Two admin apps sharing a process can be wired to different Redis clients
    (an embedded host per tenant, say). A failing probe on one must not flip
    the mode the other renders until its own TTL expires.
    """
    broken_client = AsyncMock()
    broken_client.ping = AsyncMock(side_effect=ConnectionError("refused"))
    healthy_client = AsyncMock()
    healthy_client.ping = AsyncMock(return_value=True)
    broken_cache = _RedisHealthCache()
    healthy_cache = _RedisHealthCache()

    assert await get_realtime_mode(broken_client, broken_cache) == (
        "polling-degraded",
        "polling mode (Redis unavailable)",
    )
    assert await get_realtime_mode(healthy_client, healthy_cache) == (
        "realtime",
        "real-time mode",
    )

    # Both verdicts are cached: the healthy app keeps its own even though the
    # sibling app's client is still unreachable.
    assert await get_realtime_mode(healthy_client, healthy_cache) == (
        "realtime",
        "real-time mode",
    )
    assert await get_realtime_mode(broken_client, broken_cache) == (
        "polling-degraded",
        "polling mode (Redis unavailable)",
    )
    broken_client.ping.assert_called_once()
    healthy_client.ping.assert_called_once()


# ---------------------------------------------------------------------------
# poll_interval_ms in rendered template reflects settings
# ---------------------------------------------------------------------------


def test_poll_interval_ms_in_template(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """admin_ui_polling_interval_seconds=5.0 → poll_interval_ms=5000 in the Jinja2 env."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_UI_POLLING_INTERVAL_SECONDS", "5.0")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    assert env.globals["poll_interval_ms"] == 5000  # pyright: ignore[reportArgumentType]  # Why: Jinja2 globals dict is typed narrowly; int is a valid template global.


# ---------------------------------------------------------------------------
# meta refresh present/absent based on realtime_mode
# ---------------------------------------------------------------------------


def _render_base_with_mode(
    monkeypatch: pytest.MonkeyPatch,
    pool: _StubPool,
    realtime_mode: str,
    mode_label: str,
    suppress_refresh: bool = False,
) -> str:
    """Render _base.html with the given realtime_mode and mode_label."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    return env.get_template("_base.html").render(
        realtime_mode=realtime_mode,
        mode_label=mode_label,
        suppress_refresh=suppress_refresh,
    )


def test_meta_refresh_present_in_polling_mode(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """realtime_mode='polling' → <meta http-equiv='refresh'> is present."""
    html = _render_base_with_mode(
        monkeypatch, stub_pool, realtime_mode="polling", mode_label="polling mode"
    )
    assert '<meta http-equiv="refresh"' in html


def test_meta_refresh_absent_in_realtime_mode(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """A page that owns its own transport (suppress_refresh) renders no meta
    refresh in real-time mode. The suppression is per-page, never
    badge-keyed: a page with no JS machinery keeps the meta refresh in
    every mode (test_admin_page_render_pins.py holds that matrix)."""
    html = _render_base_with_mode(
        monkeypatch,
        stub_pool,
        realtime_mode="realtime",
        mode_label="real-time mode",
        suppress_refresh=True,
    )
    assert '<meta http-equiv="refresh"' not in html


def test_meta_refresh_present_in_polling_degraded_mode(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """realtime_mode='polling-degraded' → <meta http-equiv='refresh'> is present."""
    html = _render_base_with_mode(
        monkeypatch,
        stub_pool,
        realtime_mode="polling-degraded",
        mode_label="polling mode (Redis unavailable)",
    )
    assert '<meta http-equiv="refresh"' in html
