"""Per-test readers for the rate-limit admission counters.

The refund instrument is created at import time, so redirecting ``get_meter``
is not enough for its counter: the module-level counter itself is rebound to a
per-test meter. ``tests/conftest.py`` imports these fixtures to register
them for every suite that asserts the counters.
"""

from collections.abc import Iterator

import pytest
from opentelemetry.sdk.metrics.export import InMemoryMetricReader

import taskq.obs as obs_mod
import taskq.obs._otel as otel_mod


@pytest.fixture
def refund_failures_reader(
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[InMemoryMetricReader]:
    """Per-test ``taskq.ratelimit.refund_failures`` counter."""
    from opentelemetry.sdk.metrics import MeterProvider

    reader = InMemoryMetricReader()
    meter = MeterProvider(metric_readers=[reader]).get_meter(obs_mod.INSTRUMENTATION_NAME)
    monkeypatch.setattr(
        otel_mod,
        "_ratelimit_refund_failures",  # pyright: ignore[reportPrivateUsage]  # Why: the counter is a module-level instrument, the only observable this fixture isolates.
        meter.create_counter("taskq.ratelimit.refund_failures", unit="1"),
    )
    was_enabled = otel_mod.otel_enabled()
    otel_mod.set_otel_enabled(True)
    try:
        yield reader
    finally:
        otel_mod.set_otel_enabled(was_enabled)


@pytest.fixture
def acquire_dependency_failures_reader(
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[InMemoryMetricReader]:
    """Per-test reader for the lazy ``taskq.ratelimit.acquire_dependency_failures`` counter."""
    from opentelemetry.sdk.metrics import MeterProvider

    reader = InMemoryMetricReader()
    meter = MeterProvider(metric_readers=[reader]).get_meter(obs_mod.INSTRUMENTATION_NAME)
    monkeypatch.setattr(otel_mod, "get_meter", lambda: meter)
    was_enabled = otel_mod.otel_enabled()
    otel_mod.set_otel_enabled(True)
    try:
        yield reader
    finally:
        otel_mod.set_otel_enabled(was_enabled)
