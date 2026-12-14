"""Unit tests for toxiproxy image pre-pull retries in ``tests.system_e2e._toxiproxy``.

``docker-py``'s ``ImageCollection.pull`` consumes the pull stream without
inspecting JSON error frames and then calls ``images.get``, turning transient
registry errors into unretried ``ImageNotFound`` failures. These tests cover
``_ensure_toxiproxy_image`` hermetically with an injected Docker client double
and sleep recorder (no Docker daemon and no wall-clock sleeps).
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator

import pytest

pytest.importorskip("docker")

from docker.errors import ImageNotFound

from tests.system_e2e._toxiproxy import (
    _TOXIPROXY_IMAGE,
    _ensure_toxiproxy_image,
    start_toxiproxy,
)


class _FakeImages:
    def __init__(self, outcomes: list[object]) -> None:
        self._outcomes = list(outcomes)
        self.get_calls: list[str] = []

    def get(self, image: str) -> object:
        self.get_calls.append(image)
        outcome = self._outcomes.pop(0)
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome


class _FakeApi:
    def __init__(self, streams: list[Iterable[dict[str, object]] | BaseException]) -> None:
        self._streams = list(streams)
        self.pull_calls: list[tuple[str, str | None, bool, bool]] = []

    def pull(
        self,
        repository: str,
        *,
        tag: str | None = None,
        stream: bool = False,
        decode: bool = False,
    ) -> Iterable[dict[str, object]]:
        self.pull_calls.append((repository, tag, stream, decode))
        next_item = self._streams.pop(0)
        if isinstance(next_item, BaseException):
            raise next_item
        return next_item


class _FakeDockerClient:
    def __init__(
        self,
        *,
        get_outcomes: list[object],
        pull_streams: list[Iterable[dict[str, object]] | BaseException] | None = None,
    ) -> None:
        self.images = _FakeImages(get_outcomes)
        self.api = _FakeApi(pull_streams or [])
        self.closed = False

    def close(self) -> None:
        self.closed = True


def test_cached_image_returns_immediately_without_pulling_or_sleeping() -> None:
    client = _FakeDockerClient(get_outcomes=[object()])
    sleeps: list[float] = []

    _ensure_toxiproxy_image(client=client, sleep=sleeps.append)

    assert client.images.get_calls == [_TOXIPROXY_IMAGE]
    assert client.api.pull_calls == []
    assert sleeps == []
    assert client.closed is False


def test_transient_stream_error_retries_with_backoff_and_succeeds() -> None:
    client = _FakeDockerClient(
        get_outcomes=[ImageNotFound("not cached"), object()],
        pull_streams=[
            [
                {"status": "Pulling from shopify/toxiproxy"},
                {"error": "received unexpected HTTP status: 503 Service Unavailable"},
            ],
            [{"status": "Status: Downloaded newer image"}],
        ],
    )
    sleeps: list[float] = []

    _ensure_toxiproxy_image(client=client, attempts=3, backoff_s=2.0, sleep=sleeps.append)

    assert sleeps == [2.0]
    assert client.api.pull_calls == [
        ("ghcr.io/shopify/toxiproxy", "2.12.0", True, True),
        ("ghcr.io/shopify/toxiproxy", "2.12.0", True, True),
    ]
    assert client.images.get_calls == [_TOXIPROXY_IMAGE, _TOXIPROXY_IMAGE]


def test_error_detail_frame_retries_and_closes_aborted_stream() -> None:
    stream_closed = False

    def _failing_stream() -> Iterator[dict[str, object]]:
        nonlocal stream_closed
        try:
            yield {"errorDetail": {"message": "toomanyrequests: rate limit exceeded"}}
            yield {"status": "unreachable"}
        finally:
            stream_closed = True

    client = _FakeDockerClient(
        get_outcomes=[ImageNotFound("not cached"), object()],
        pull_streams=[_failing_stream(), [{"status": "Downloaded"}]],
    )
    sleeps: list[float] = []

    _ensure_toxiproxy_image(client=client, attempts=2, backoff_s=1.5, sleep=sleeps.append)

    assert stream_closed is True
    assert sleeps == [1.5]
    assert len(client.api.pull_calls) == 2


def test_transient_post_pull_image_not_found_retries_and_succeeds() -> None:
    client = _FakeDockerClient(
        get_outcomes=[
            ImageNotFound("not cached"),
            ImageNotFound("missing after silent pull abort"),
            object(),
        ],
        pull_streams=[
            [{"status": "Pulling layer"}],
            [{"status": "Status: Downloaded newer image"}],
        ],
    )
    sleeps: list[float] = []

    _ensure_toxiproxy_image(client=client, attempts=3, backoff_s=2.0, sleep=sleeps.append)

    assert sleeps == [2.0]
    assert len(client.api.pull_calls) == 2
    assert client.images.get_calls == [_TOXIPROXY_IMAGE, _TOXIPROXY_IMAGE, _TOXIPROXY_IMAGE]


def test_permanent_failure_raises_with_registry_error_cause_and_exact_backoffs() -> None:
    final_error = "received unexpected HTTP status: 503 Service Unavailable"
    client = _FakeDockerClient(
        get_outcomes=[ImageNotFound("not cached")],
        pull_streams=[
            [{"error": "502 Bad Gateway"}],
            [{"error": "504 Gateway Timeout"}],
            [{"error": final_error}],
        ],
    )
    sleeps: list[float] = []

    with pytest.raises(RuntimeError) as exc_info:
        _ensure_toxiproxy_image(client=client, attempts=3, backoff_s=2.0, sleep=sleeps.append)

    assert final_error in str(exc_info.value)
    assert isinstance(exc_info.value.__cause__, RuntimeError)
    assert final_error in str(exc_info.value.__cause__)
    assert sleeps == [2.0, 4.0]
    assert len(client.api.pull_calls) == 3


def test_digest_pinned_image_splits_repository_and_digest() -> None:
    digest = f"sha256:{'a' * 64}"
    image = f"ghcr.io/shopify/toxiproxy@{digest}"
    client = _FakeDockerClient(
        get_outcomes=[ImageNotFound("not cached"), object()],
        pull_streams=[[{"status": "Downloaded"}]],
    )
    sleeps: list[float] = []

    _ensure_toxiproxy_image(image, client=client, sleep=sleeps.append)

    assert client.api.pull_calls == [("ghcr.io/shopify/toxiproxy", digest, True, True)]
    assert sleeps == []


def test_owned_client_from_env_is_closed_on_success_and_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cached_client = _FakeDockerClient(get_outcomes=[object()])
    monkeypatch.setattr("docker.from_env", lambda: cached_client)

    _ensure_toxiproxy_image(sleep=lambda _s: None)
    assert cached_client.closed is True

    failing_client = _FakeDockerClient(
        get_outcomes=[ImageNotFound("not cached")],
        pull_streams=[[{"error": "registry unavailable"}]],
    )
    monkeypatch.setattr("docker.from_env", lambda: failing_client)

    with pytest.raises(RuntimeError, match="registry unavailable"):
        _ensure_toxiproxy_image(attempts=1, sleep=lambda _s: None)
    assert failing_client.closed is True


def test_start_toxiproxy_ensures_image_before_starting_container(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events: list[str] = []

    class _FakeContainer:
        def __init__(self, image: str) -> None:
            events.append(f"init:{image}")

        def with_command(self, _cmd: str) -> _FakeContainer:
            return self

        def with_kwargs(self, **_kwargs: object) -> _FakeContainer:
            return self

        def start(self) -> None:
            events.append("container.start")

    class _RecordingClient(_FakeDockerClient):
        def __init__(self) -> None:
            super().__init__(get_outcomes=[object()])

        def close(self) -> None:
            events.append("docker.close")
            super().close()

    monkeypatch.setattr("docker.from_env", _RecordingClient)
    monkeypatch.setattr("testcontainers.core.container.DockerContainer", _FakeContainer)

    proxy = start_toxiproxy()
    assert proxy.base_url.startswith("http://127.0.0.1:")
    assert events == ["docker.close", f"init:{_TOXIPROXY_IMAGE}", "container.start"]
