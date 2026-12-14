"""Shared Postgres + Dragonfly container pair per pytest invocation.

Module-level imports stay stdlib and ``taskq``-internal; ``filelock``, ``docker``,
and ``testcontainers`` are imported lazily inside the helpers that use them.
"""

from __future__ import annotations

import os
import re
import sys
import warnings
from collections.abc import Callable, Generator, Iterable, Mapping, Sequence
from contextlib import contextmanager, suppress
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Protocol, cast

from taskq._json import dumps_str, loads_strict_json_object
from taskq._json import loads as _json_loads

# Disable Ryuk so the creator xdist worker exiting does not reap containers shared by sibling workers.
os.environ["TESTCONTAINERS_RYUK_DISABLED"] = "true"

CREATOR_PID_LABEL = "taskq.test.creator-pid"
CONTROLLER_PID_LABEL = "taskq.test.controller-pid"
MANAGED_LABEL = "taskq.test.managed"
OWNER_PID_LABEL_RE = re.compile(r".*\.test\.(creator|controller)-pid$")

_PG_IMAGE_DEFAULT = "postgres:18-alpine"
_IMAGE_REF_RE = re.compile(
    r"^(?:[a-z0-9][a-z0-9.-]*(?::\d{1,5})?/)?"
    r"[a-z0-9][a-z0-9._-]*(?:/[a-z0-9][a-z0-9._-]*)*"
    r"(?::[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}|@sha256:[0-9a-f]{64})$"
)


def _validated_pg_image(raw: str) -> str:
    if _IMAGE_REF_RE.fullmatch(raw) is None:
        msg = (
            f"invalid TASKQ_TEST_PG_IMAGE={raw!r} (want a full 'name:tag' or "
            "'name@sha256:...' image reference, e.g. 'postgres:19-alpine')"
        )
        raise ValueError(msg)
    return raw


_PG_IMAGE = _validated_pg_image(os.environ.get("TASKQ_TEST_PG_IMAGE", _PG_IMAGE_DEFAULT))
_PG_USERNAME = "taskq"
_PG_PASSWORD = "taskq"  # noqa: S105  # Why: throwaway test-container credential.
_PG_DBNAME = "taskq"
_PG_SHM_SIZE = "512m"

TMPFS_SIZE_ENV_VAR = "TASKQ_TEST_TMPFS_SIZE"
TMPFS_SIZE_DEFAULT = "2g"
VOLUME_PURPOSE_LABEL = "taskq.test.volume-purpose"
VOLUME_NAME_PREFIX = "taskq-test-"

DRAGONFLY_IMAGE = "docker.dragonflydb.io/dragonflydb/dragonfly:v2.0.0"
DRAGONFLY_RESOURCE_FLAGS = "--proactor_threads 2 --maxmemory 512mb"
REDIS_DB_POOL_SIZE = 1024

_REPO_OWNED_IMAGE_PREFIXES = ("taskq-e2e-worker", "taskq-example-e2e")
SWEEP_AGE_LIMIT = timedelta(hours=24)
_PROTECTED_NAME_PREFIX = "taskq-"
_E2E_NETWORK_NAME_RE = re.compile(r"^taskq-e2e-net-(\d+)$")

_INFO_FILENAME = "taskq-test-services.json"
_LOCK_FILENAME = "taskq-test-services.lock"
_REDIS_DB_FILENAME = "taskq-test-services.redis-db"
_HOLDERS_FILENAME = "holders.json"
_HOLDERS_LOCK_FILENAME = "holders.lock"


def creator_labels() -> dict[str, str]:
    """Return ownership + managed labels for containers/volumes started by this process."""
    labels = {CREATOR_PID_LABEL: str(os.getpid()), MANAGED_LABEL: "true"}
    if "PYTEST_XDIST_WORKER" in os.environ:
        labels[CONTROLLER_PID_LABEL] = str(os.getppid())
    return labels


def pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except OSError:
        return True
    return True


def labeled_pids(labels: Mapping[str, str]) -> list[int]:
    pids: list[int] = []
    for key, raw in labels.items():
        if not OWNER_PID_LABEL_RE.match(key):
            continue
        with suppress(ValueError):
            pids.append(int(raw))
    return pids


def _pg_max_wal_size() -> str:
    configured = os.environ.get(TMPFS_SIZE_ENV_VAR) or TMPFS_SIZE_DEFAULT
    match = re.fullmatch(r"(\d+)([kmg]?)b?", configured, flags=re.IGNORECASE)
    if match is None:
        msg = (
            f"invalid {TMPFS_SIZE_ENV_VAR}={configured!r} "
            "(want an integer with optional k/m/g suffix)"
        )
        raise ValueError(msg)
    size_bytes = (
        int(match.group(1)) * {"": 1, "k": 1024, "m": 1024**2, "g": 1024**3}[match.group(2).lower()]
    )
    max_wal_mb = min(512, size_bytes // (8 * 1024**2))
    if max_wal_mb < 32:
        msg = (
            f"{TMPFS_SIZE_ENV_VAR}={configured!r} is too small for a shared PostgreSQL container "
            "(PostgreSQL requires max_wal_size >= 32MB, i.e. tmpfs >= 256m)"
        )
        raise ValueError(msg)
    daemon_bytes = _docker_daemon_memory_bytes()
    if daemon_bytes is not None:
        max_wal_mb = max(32, min(max_wal_mb, daemon_bytes // (8 * 1024**2)))
    return f"{max_wal_mb}MB"


def _docker_daemon_memory_bytes() -> int | None:
    try:
        raw = _docker_client().info().get("MemTotal")
    except (*_docker_errors(), OSError):
        return None
    return raw if isinstance(raw, int) and raw > 0 else None


def _pg_command() -> str:
    return (
        "-c max_connections=1000"
        " -c fsync=off"
        " -c synchronous_commit=off"
        " -c full_page_writes=off"
        f" -c max_wal_size={_pg_max_wal_size()}"
        " -c checkpoint_timeout=300"
    )


def _owner_liveness_sweeps(labels: Mapping[str, str], *, created: datetime, now: datetime) -> bool:
    """Verdict for a resource whose owner labels are present.

    A dead owner's leftover is swept immediately. A live owner keeps it only until
    ``SWEEP_AGE_LIMIT``: without that bound a recycled pid would shield an ancient
    leftover forever.
    """
    if not any(pid_alive(pid) for pid in labeled_pids(labels)):
        return True
    return now - created > SWEEP_AGE_LIMIT


def should_sweep_stale_container(
    *,
    image: str,
    name: str,
    labels: Mapping[str, str],
    running: bool,
    created: datetime,
    now: datetime,
) -> bool:
    """Pure keep/remove predicate for leftover test containers.

    Never sweeps ``taskq-*`` compose containers or unlabeled co-tenant containers.
    Managed and repo-owned containers go by owner liveness, aged out past
    ``SWEEP_AGE_LIMIT``; an unlabeled one is only ever removed once it has stopped.
    """
    if name.startswith(_PROTECTED_NAME_PREFIX):
        return False
    is_managed = labels.get(MANAGED_LABEL) == "true"
    if not is_managed and not image.startswith(_REPO_OWNED_IMAGE_PREFIXES):
        return False
    if any(OWNER_PID_LABEL_RE.match(key) for key in labels):
        return _owner_liveness_sweeps(labels, created=created, now=now)
    if is_managed and now - created > SWEEP_AGE_LIMIT:
        return True
    return not running


def should_sweep_stale_volume(
    *, name: str, labels: Mapping[str, str], created: datetime, now: datetime
) -> bool:
    """Pure keep/remove predicate for named test volumes, on the container rules."""
    if not name.startswith(VOLUME_NAME_PREFIX):
        return False
    if labels.get(MANAGED_LABEL) != "true":
        return False
    if any(OWNER_PID_LABEL_RE.match(key) for key in labels):
        return _owner_liveness_sweeps(labels, created=created, now=now)
    return now - created > SWEEP_AGE_LIMIT


def should_sweep_stale_network(*, name: str, created: datetime, now: datetime) -> bool:
    match = _E2E_NETWORK_NAME_RE.fullmatch(name)
    if match is None:
        return False
    return (not pid_alive(int(match.group(1)))) or (now - created > SWEEP_AGE_LIMIT)


class _DockerContainerLike(Protocol):
    @property
    def id(self) -> str: ...
    @property
    def name(self) -> str: ...
    @property
    def status(self) -> str: ...
    @property
    def labels(self) -> dict[str, str]: ...
    @property
    def attrs(self) -> dict[str, object]: ...
    def remove(self, *, force: bool = ..., v: bool = ...) -> None: ...


class _RemovableContainerLike(Protocol):
    """What removing a container actually needs; the full model is not required."""

    def remove(self, *, force: bool = ..., v: bool = ...) -> None: ...


class _DockerNetworkLike(Protocol):
    @property
    def name(self) -> str: ...
    @property
    def attrs(self) -> dict[str, object]: ...
    def remove(self) -> None: ...


class _DockerContainersLike(Protocol):
    def get(self, container_id: str) -> _DockerContainerLike: ...
    def list(
        self, *, all: bool = ..., ignore_removed: bool = ...
    ) -> list[_DockerContainerLike]: ...


class _DockerImageLike(Protocol):
    @property
    def attrs(self) -> dict[str, object]: ...


class _DockerImagesLike(Protocol):
    def get(self, name: str) -> _DockerImageLike: ...
    def pull(self, name: str) -> _DockerImageLike: ...


class _DockerVolumeLike(Protocol):
    @property
    def name(self) -> str: ...
    @property
    def attrs(self) -> dict[str, object]: ...
    def remove(self, *, force: bool = ...) -> None: ...


class _DockerVolumesLike(Protocol):
    def create(self, *, name: str, labels: Mapping[str, str]) -> _DockerVolumeLike: ...
    def get(self, name: str) -> _DockerVolumeLike: ...
    def list(self) -> list[_DockerVolumeLike]: ...


class _DockerNetworksLike(Protocol):
    def list(self) -> list[_DockerNetworkLike]: ...


class _DockerClientLike(Protocol):
    @property
    def containers(self) -> _DockerContainersLike: ...
    @property
    def networks(self) -> _DockerNetworksLike: ...
    @property
    def images(self) -> _DockerImagesLike: ...
    @property
    def volumes(self) -> _DockerVolumesLike: ...
    def info(self) -> dict[str, object]: ...


class _TestContainerLike(Protocol):
    @property
    def image(self) -> str: ...
    def with_tmpfs_mount(self, container_path: str, size: str | None = ...) -> object: ...
    def with_volume_mapping(self, host: str, container: str, mode: str = ...) -> object: ...


class _StartedTestContainerLike(Protocol):
    """The testcontainers surface a startup rollback needs."""

    @property
    def image(self) -> str: ...
    def get_wrapped_container(self) -> _RemovableContainerLike: ...


def _docker_client() -> _DockerClientLike:
    import docker

    return cast("_DockerClientLike", docker.from_env())


def _docker_errors() -> tuple[type[Exception], ...]:
    from docker.errors import DockerException

    return (DockerException,)


def docker_unreachable_reason() -> str | None:
    try:
        from docker import from_env

        from_env().ping()
    except (*_docker_errors(), OSError) as exc:
        return f"Docker daemon unreachable ({exc})"
    return None


def skip_test_without_docker() -> None:
    reason = docker_unreachable_reason()
    if reason is not None:
        import pytest

        pytest.skip(
            f"{reason}, start Docker, or deselect the container tier with -m 'not integration'"
        )


def docker_shares_host_kernel() -> bool | None:
    import platform

    try:
        info = _docker_client().info()
    except (*_docker_errors(), OSError):
        return None
    kernel = str(info.get("KernelVersion") or "")
    return kernel == platform.release() if kernel else None


def skip_test_without_shared_kernel(*, feature: str) -> None:
    if docker_shares_host_kernel() is False:
        import pytest

        pytest.skip(
            f"{feature} requires the Docker daemon to share this host's kernel; this "
            "daemon runs in a VM (Docker Desktop or a remote/VM daemon), where the "
            "socket is bound in the container's kernel and unreachable from the host"
        )


def container_running(container_id: str) -> bool:
    """Whether *container_id* is running, distinguishing absence from a fault.

    Only ``NotFound`` means the container is gone. Every other daemon or socket
    error propagates, because a transient fault read as "not running" makes the
    caller retire a pair that is still serving its siblings.
    """
    from docker.errors import NotFound

    try:
        return _docker_client().containers.get(container_id).status == "running"
    except NotFound:
        return False


def _short_container_id(container_id: str) -> str:
    """The 12-character prefix Docker prints; full ids make a log line unreadable."""
    return container_id[:12]


def _log_teardown_error(*, action: str, target: str, exc: BaseException) -> None:
    """Report one failed teardown, sweep, or rollback step on stderr and as a warning.

    Best-effort cleanup has no caller to return to, and pytest hides captured
    stderr on passing runs, so emitting a ``RuntimeWarning`` alongside the
    stderr line keeps leaked containers, volumes, or networks visible in the
    warnings summary even when the suite is green. The step and its target name
    what failed; only the error's type and text follow, never the pair's DSN or
    credentials.
    """
    from taskq.obs._redact_exc import safe_exception_message

    detail = " ".join(f"{type(exc).__name__}: {safe_exception_message(exc)}".split())
    line = f"[TaskQ] event=teardown-error action={action} target={target} error={detail}"
    with suppress(OSError, ValueError):
        print(line, file=sys.stderr)
    # Emit as a visible warning even under warnings-as-errors without raising into teardown.
    with suppress(OSError, ValueError), warnings.catch_warnings():
        warnings.simplefilter("always", RuntimeWarning)
        warnings.warn(line, RuntimeWarning, stacklevel=2)


def _volume_is_in_use(exc: BaseException) -> bool:
    """The daemon refused to remove a volume a live container still mounts."""
    from docker.errors import APIError

    return isinstance(exc, APIError) and (
        exc.status_code == 409 or "volume is in use" in str(exc).lower()
    )


@contextmanager
def _teardown_step(
    *, action: str, target: str, expected: Callable[[BaseException], bool] | None = None
) -> Generator[None, None, None]:
    """Run one best-effort teardown step and keep going whatever it hits.

    ``NotFound`` is a completed teardown of something already gone; ``expected`` names
    any other refusal this caller treats as routine (the daemon's volume refcount
    guard). Everything else is reported once on stderr and swallowed, so a sibling
    container, network, or volume is still processed.
    """
    from docker.errors import NotFound

    try:
        yield
    except NotFound:
        pass
    except (*_docker_errors(), OSError) as exc:
        if expected is None or not expected(exc):
            _log_teardown_error(action=action, target=target, exc=exc)


@contextmanager
def _rollback_step(*, action: str, target: str) -> Generator[None, None, None]:
    """Run one undo or teardown step without ever replacing an in-flight error.

    Deliberately broader than ``_teardown_step``: a rollback or fixture teardown
    runs while another exception may already be in flight (a lock timeout, a full
    disk, a failing test body), and a secondary failure here would otherwise mask
    what actually broke.
    """
    try:
        yield
    except BaseException as exc:
        # Deliberately broad: a rollback step must never replace the in-flight failure.
        from docker.errors import NotFound

        if not isinstance(exc, NotFound):
            _log_teardown_error(action=action, target=target, exc=exc)


def remove_container_with_volumes(container: _RemovableContainerLike) -> None:
    from docker.errors import NotFound

    with suppress(NotFound):
        container.remove(force=True, v=True)


def image_volume_paths(image: str) -> tuple[str, ...]:
    from docker.errors import ImageNotFound

    images = _docker_client().images
    try:
        attrs = images.get(image).attrs
    except ImageNotFound:
        attrs = images.pull(image).attrs
    config = cast("dict[str, object] | None", attrs.get("Config"))
    volumes = cast("dict[str, object] | None", (config or {}).get("Volumes"))
    return tuple(sorted(volumes or {}))


def with_ephemeral_data[T: _TestContainerLike](container: T, *, size: str | None = None) -> T:
    """Mount tmpfs over every ``VOLUME`` declared by *container*'s image (zero anonymous volumes)."""
    resolved = size or os.environ.get(TMPFS_SIZE_ENV_VAR) or TMPFS_SIZE_DEFAULT
    for path in image_volume_paths(container.image):
        container.with_tmpfs_mount(path, f"rw,nosuid,nodev,size={resolved}")
    return container


def _validate_purpose(purpose: str) -> None:
    if not re.fullmatch(r"[a-z0-9][a-z0-9-]*", purpose):
        msg = f"invalid persistent test-volume purpose {purpose!r} (want lowercase [a-z0-9-])"
        raise ValueError(msg)


@contextmanager
def persistent_test_volume(
    container: _TestContainerLike, *, purpose: str
) -> Generator[None, None, None]:
    """Mount labelled named volumes for crash/restart fixtures whose data must survive stop/start."""
    _validate_purpose(purpose)
    paths = image_volume_paths(container.image)
    if not paths:
        msg = f"{container.image} declares no VOLUME path; a restart fixture cannot persist data on it"
        raise RuntimeError(msg)
    client = _docker_client()
    names: list[str] = []
    try:
        for index, path in enumerate(paths):
            suffix = f"-{index}" if index else ""
            name = f"{VOLUME_NAME_PREFIX}{purpose}-{os.getpid()}-{os.urandom(4).hex()}{suffix}"
            client.volumes.create(
                name=name, labels={**creator_labels(), VOLUME_PURPOSE_LABEL: purpose}
            )
            names.append(name)
            container.with_volume_mapping(name, path, mode="rw")
        yield
    finally:
        for name in names:
            with _teardown_step(action="remove-volume", target=name):
                client.volumes.get(name).remove(force=True)


def _created_or_now(
    attrs: Mapping[str, object], now: datetime, *, key: str = "Created"
) -> datetime:
    try:
        return datetime.fromisoformat(str(attrs.get(key)))
    except ValueError:
        return now


def _remove_stale_networks(client: _DockerClientLike, now: datetime) -> int:
    from docker.errors import NotFound

    try:
        networks = client.networks.list()
    except NotFound:
        return 0
    except (*_docker_errors(), OSError) as exc:
        _log_teardown_error(action="list-networks", target="sweep", exc=exc)
        return 0
    swept = 0
    for network in networks:
        name = network.name or ""
        with _teardown_step(action="remove-network", target=name):
            if should_sweep_stale_network(
                name=name,
                created=_created_or_now(network.attrs, now),
                now=now,
            ):
                network.remove()
                swept += 1
    return swept


def cleanup_stale_test_volumes(client: _DockerClientLike, now: datetime) -> int:
    from docker.errors import NotFound

    try:
        volumes = client.volumes.list()
    except NotFound:
        return 0
    except (*_docker_errors(), OSError) as exc:
        _log_teardown_error(action="list-volumes", target="sweep", exc=exc)
        return 0
    swept = 0
    for volume in volumes:
        name = volume.name or ""
        # A live fixture still mounting its volume is the daemon's own refcount guard.
        with _teardown_step(action="remove-volume", target=name, expected=_volume_is_in_use):
            if should_sweep_stale_volume(
                name=name,
                labels=cast("dict[str, str]", volume.attrs.get("Labels") or {}),
                created=_created_or_now(volume.attrs, now, key="CreatedAt"),
                now=now,
            ):
                volume.remove(force=True)
                swept += 1
    return swept


def cleanup_stale_testcontainers() -> None:
    """Best-effort cleanup of stale TaskQ-managed containers, e2e networks, and named test volumes."""
    now = datetime.now(tz=UTC)
    from docker.errors import NotFound

    try:
        client = _docker_client()
    except NotFound:
        return
    except (*_docker_errors(), OSError) as exc:
        _log_teardown_error(action="connect", target="sweep", exc=exc)
        return
    try:
        # ignore_removed: docker-py resolves each listed ID with get(), so a
        # co-tenant container vanishing mid-listing raises NotFound and would
        # otherwise abort the sweep, stranding the surviving stale TaskQ containers.
        containers = client.containers.list(all=True, ignore_removed=True)
    except NotFound:
        containers = []
    except (*_docker_errors(), OSError) as exc:
        _log_teardown_error(action="list-containers", target="sweep", exc=exc)
        containers = []
    swept_containers = 0
    for container in containers:
        with _teardown_step(action="remove-container", target=container.name or container.id):
            config = cast("dict[str, object] | None", container.attrs.get("Config"))
            image = str((config or {}).get("Image") or "")
            if should_sweep_stale_container(
                image=image,
                name=container.name or "",
                labels=container.labels,
                running=container.status == "running",
                created=_created_or_now(container.attrs, now),
                now=now,
            ):
                remove_container_with_volumes(container)
                swept_containers += 1
    swept_networks = _remove_stale_networks(client, now)
    swept_volumes = cleanup_stale_test_volumes(client, now)
    summary = (
        f"[TaskQ] event=swept containers={swept_containers} networks={swept_networks}"
        f" volumes={swept_volumes}"
    )
    print(summary)
    if swept_containers or swept_networks or swept_volumes:
        warnings.warn(summary, RuntimeWarning, stacklevel=2)


def _discard_testcontainer(container: _StartedTestContainerLike) -> None:
    """Remove a test container a failed startup created but never handed to a caller.

    ``DockerContainer.start()`` assigns the wrapped container before it starts it, so
    a failure part-way leaves it on the daemon. ``ContainerStartException`` means the
    create never got that far: there is nothing to remove.
    """
    from testcontainers.core.exceptions import ContainerStartException

    with suppress(ContainerStartException):
        remove_container_with_volumes(container.get_wrapped_container())


def _rollback_started_containers(containers: Sequence[_StartedTestContainerLike]) -> None:
    """Tear down, newest first, whatever a failed startup already brought up."""
    for container in reversed(containers):
        with _rollback_step(action="remove-container", target=container.image):
            _discard_testcontainer(container)


def start_shared_services() -> SharedServices:
    """Start the shared Postgres + Dragonfly pair without orphaning a partial start."""
    from testcontainers.community.postgres import PostgresContainer
    from testcontainers.community.redis import RedisContainer

    cleanup_stale_testcontainers()

    owner_labels = creator_labels()
    started: list[_StartedTestContainerLike] = []
    try:
        pg = with_ephemeral_data(
            PostgresContainer(
                _PG_IMAGE,
                username=_PG_USERNAME,
                password=_PG_PASSWORD,
                dbname=_PG_DBNAME,
                command=_pg_command(),
            ).with_kwargs(labels=owner_labels, shm_size=_PG_SHM_SIZE)
        )
        # Recorded before starting: start() creates the container before it is ready,
        # so a failure from here on still has something to remove.
        started.append(pg)
        pg.start()
        redis = with_ephemeral_data(
            RedisContainer(image=DRAGONFLY_IMAGE)
            .with_command(f"--dbnum {REDIS_DB_POOL_SIZE} {DRAGONFLY_RESOURCE_FLAGS}")
            .with_kwargs(labels=owner_labels)
        )
        started.append(redis)
        redis.start()
        return SharedServices(
            pg_dsn=pg.get_connection_url().replace("postgresql+psycopg2://", "postgresql://"),
            pg_container_id=str(pg.get_wrapped_container().id),
            redis_host=str(redis.get_container_host_ip()),
            redis_port=int(redis.get_exposed_port(6379)),
            redis_container_id=str(redis.get_wrapped_container().id),
        )
    except BaseException:
        _rollback_started_containers(started)
        raise


def stop_shared_services(info: SharedServices) -> bool:
    """Remove both pair containers and report whether the pair is fully gone.

    A caller cannot forget a pair it failed to remove: the boolean is what keeps
    the published record around for the next acquisition to retry. Each target is
    attempted independently, so one refusal never strands the sibling.
    """
    from docker.errors import NotFound

    try:
        containers = _docker_client().containers
    except (*_docker_errors(), OSError) as exc:
        _log_teardown_error(action="connect", target="pair", exc=exc)
        return False
    all_removed = True
    for container_id in (info.pg_container_id, info.redis_container_id):
        try:
            remove_container_with_volumes(containers.get(container_id))
        except NotFound:
            # Already gone, which is a completed removal.
            pass
        except (*_docker_errors(), OSError) as exc:
            _log_teardown_error(
                action="remove-container", target=_short_container_id(container_id), exc=exc
            )
            all_removed = False
    return all_removed


def services_have_live_owner(info: SharedServices) -> bool:
    try:
        client = _docker_client()
        saw_label = False
        pids: list[int] = []
        for container_id in (info.pg_container_id, info.redis_container_id):
            labels = client.containers.get(container_id).labels
            saw_label = saw_label or any(OWNER_PID_LABEL_RE.match(key) for key in labels)
            pids.extend(labeled_pids(labels))
        return True if not saw_label else any(pid_alive(pid) for pid in pids)
    except _docker_errors():
        return True


class _TempPathFactoryLike(Protocol):
    def getbasetemp(self) -> Path: ...


def invocation_state_dir(factory: _TempPathFactoryLike) -> Path:
    basetemp = factory.getbasetemp()
    return basetemp.parent if basetemp.name.startswith("popen-") else basetemp


@dataclass(frozen=True)
class SharedServices:
    pg_dsn: str
    pg_container_id: str
    redis_host: str
    redis_port: int
    redis_container_id: str


def _atomic_write_text(path: Path, text: str) -> None:
    """Replace ``path`` atomically, leaving no ``.tmp`` file behind when the write fails."""
    tmp = path.with_name(path.name + ".tmp")
    try:
        tmp.write_text(text, encoding="utf-8")
        os.replace(tmp, path)
    except BaseException:
        with _rollback_step(action="unlink-temp", target=str(tmp)):
            tmp.unlink(missing_ok=True)
        raise


def _read_int(path: Path) -> int:
    with suppress(OSError, ValueError):
        return int(path.read_text().strip())
    return 0


@contextmanager
def _holder_registry(state_dir: Path) -> Generator[Path, None, None]:
    from filelock import FileLock

    with FileLock(str(state_dir / _HOLDERS_LOCK_FILENAME)):
        yield state_dir / _HOLDERS_FILENAME


def _read_holders(path: Path, *, allow_missing: bool) -> dict[str, list[int]]:
    """Read the live holders of each container, refusing state it cannot trust.

    Both callers rewrite the whole file, so every entry is validated before any of
    it is believed: corrupt state must raise, never read as "nobody holds this
    pair", which would let a release stop containers a sibling worker still uses.
    ``allow_missing`` is for the claim path, which creates the file on first use.
    """
    try:
        text = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        if allow_missing:
            return {}
        raise
    registry = loads_strict_json_object(text, what=f"holder registry {path}")
    holders: dict[str, list[int]] = {}
    for container_id, pids in registry.items():
        if not isinstance(pids, list):
            msg = (
                f"holder registry {path} entry {container_id!r} must be a list of pids, "
                f"got {type(pids).__name__}"
            )
            raise ValueError(msg)
        live: list[int] = []
        for raw_pid in cast("list[object]", pids):
            # A non-positive pid addresses a process group, so it would look alive
            # forever and pin the pair; a boolean is not a pid at all.
            if type(raw_pid) is not int or raw_pid <= 0:
                msg = (
                    f"holder registry {path} entry {container_id!r} holds {raw_pid!r}; "
                    "every holder must be a positive process id"
                )
                raise ValueError(msg)
            if pid_alive(raw_pid):
                live.append(raw_pid)
        if live:
            holders[container_id] = live
    return holders


def claim_container_holders(
    container_ids: Iterable[str], *, state_dir: Path, pid: int | None = None
) -> bool:
    holder = os.getpid() if pid is None else pid
    ids = list(container_ids)
    claim_published = False
    try:
        with _holder_registry(state_dir) as path:
            holders = _read_holders(path, allow_missing=True)
            already_held = any(container_id in holders for container_id in ids)
            for container_id in ids:
                holders.setdefault(container_id, []).append(holder)
            _atomic_write_text(path, dumps_str(holders))
            claim_published = True
            return already_held
    except BaseException:
        # The registry write can commit before lock release fails. Undo only that
        # published claim; a failed write must not release an older nested claim.
        if claim_published:
            with _rollback_step(action="release-holders", target=", ".join(ids)):
                release_container_holders(ids, state_dir=state_dir, pid=holder)
        raise


def release_container_holders(
    container_ids: Iterable[str], *, state_dir: Path, pid: int | None = None
) -> bool:
    holder = os.getpid() if pid is None else pid
    ids = list(container_ids)
    with _holder_registry(state_dir) as path:
        # A release always follows a claim in the same state dir, so a missing
        # registry cannot say whether this process was the last holder.
        holders = _read_holders(path, allow_missing=False)
        for container_id in ids:
            remaining = holders.get(container_id)
            if remaining and holder in remaining:
                remaining.remove(holder)
            if not remaining:
                holders.pop(container_id, None)
        _atomic_write_text(path, dumps_str(holders))
        return not any(container_id in holders for container_id in ids)


def _recorded_pair_is(info_path: Path, info: SharedServices) -> bool:
    with suppress(OSError, ValueError, TypeError):
        return SharedServices(**_json_loads(info_path.read_text(encoding="utf-8"))) == info
    return False


def _pair_target(pg_container_id: str, redis_container_id: str) -> str:
    return (
        f"pg={_short_container_id(pg_container_id)} redis={_short_container_id(redis_container_id)}"
    )


def _retire_recorded_pair(info: SharedServices, *, info_path: Path) -> None:
    """Stop a recorded pair that is being replaced, keeping its record if it survives.

    A pair whose containers could not be removed must not be forgotten: dropping
    the record would hand the next acquisition a fresh pair while these containers
    keep running as unaccounted duplicates. Failing here leaves both the record
    and the container for the next acquisition to retry.
    """
    if stop_shared_services(info):
        return
    msg = (
        f"could not remove the retired shared container pair "
        f"{_pair_target(info.pg_container_id, info.redis_container_id)}; keeping {info_path} "
        "so the next acquisition retries instead of starting a duplicate pair"
    )
    raise RuntimeError(msg)


def _log_pair_event(
    event: str,
    info: SharedServices,
    *,
    state_dir: Path | None = None,
    reason: str | None = None,
) -> None:
    parts = [
        f"event={event}",
        _pair_target(info.pg_container_id, info.redis_container_id),
    ]
    if reason is not None:
        parts.append(f"reason={reason}")
    if state_dir is not None:
        parts.append(f"state_dir={state_dir}")
    print("[TaskQ] " + " ".join(parts))


def _undo_acquisition(
    *,
    claimed: tuple[str, str] | None,
    fresh: SharedServices | None,
    state_dir: Path,
    info_path: Path,
) -> None:
    """Undo a half-finished acquire, so a failed call leaves no claim and no pair it owns.

    Only a pair this call started is stopped and unlinked: a reused pair belongs to the
    process still holding it, and dropping its record would strand that run. A pair that
    survived its stop keeps its record, so the next acquisition retries the removal.
    """
    if claimed is not None:
        with _rollback_step(action="release-holders", target=_pair_target(*claimed)):
            release_container_holders(claimed, state_dir=state_dir)
    if fresh is not None:
        stopped = False
        with _rollback_step(
            action="remove-container",
            target=_pair_target(fresh.pg_container_id, fresh.redis_container_id),
        ):
            stopped = stop_shared_services(fresh)
        with _rollback_step(action="unlink-state", target=str(info_path)):
            if stopped and _recorded_pair_is(info_path, fresh):
                info_path.unlink(missing_ok=True)


def _undo_after_lock_release(
    *,
    claimed: tuple[str, str] | None,
    fresh: SharedServices | None,
    state_dir: Path,
    info_path: Path,
) -> None:
    """Undo an acquisition whose invocation-lock exit failed.

    Because ``filelock`` unlocks the OS lock before clearing its descriptor,
    a sibling worker may already have acquired the lock and adopted a freshly
    published pair. Re-acquire the invocation lock before deciding whether this
    call is still the sole holder; if re-acquisition fails, drop only our own
    holder claim and never stop containers a sibling may now use.
    """
    if claimed is None and fresh is None:
        return
    from filelock import FileLock

    lock_path = state_dir / _LOCK_FILENAME
    reacquired = False
    last_holder = False
    with _rollback_step(action="lock-pair", target=str(lock_path)), FileLock(str(lock_path)):
        reacquired = True
        if claimed is not None:
            with _rollback_step(action="release-holders", target=_pair_target(*claimed)):
                last_holder = release_container_holders(claimed, state_dir=state_dir)
        if fresh is not None and last_holder:
            pair_target = _pair_target(fresh.pg_container_id, fresh.redis_container_id)
            stopped = False
            with _rollback_step(action="remove-container", target=pair_target):
                stopped = stop_shared_services(fresh)
            with _rollback_step(action="unlink-state", target=str(info_path)):
                if stopped and _recorded_pair_is(info_path, fresh):
                    info_path.unlink(missing_ok=True)
    if not reacquired and claimed is not None:
        with _rollback_step(action="release-holders", target=_pair_target(*claimed)):
            release_container_holders(claimed, state_dir=state_dir)


def _acquire_pair(state_dir: Path, *, info_path: Path, redis_db_path: Path) -> SharedServices:
    """Reuse a pair still in use, or start and publish a fresh one, under the invocation lock.

    Failures inside the critical section are undone before the invocation lock
    opens, so no sibling can observe a half-published pair. If exiting the lock
    itself raises after the critical section succeeded, the OS lock may already
    be free and a sibling may have adopted the published pair; the outer handler
    therefore re-acquires the lock and stops a fresh pair only when releasing
    this process's holder claim confirms no live holder remains. The pair event
    is logged last, so a publish that never became durable is never announced.
    """
    from filelock import FileLock

    lock = FileLock(str(state_dir / _LOCK_FILENAME))
    info: SharedServices | None = None
    fresh_start_reason: str | None = None
    claimed: tuple[str, str] | None = None
    fresh: SharedServices | None = None
    rolled_back = False
    try:
        with lock:
            try:
                if info_path.exists():
                    try:
                        candidate = SharedServices(
                            **_json_loads(info_path.read_text(encoding="utf-8"))
                        )
                    except (ValueError, TypeError):
                        candidate = None
                    if candidate is None:
                        fresh_start_reason = "corrupt-state-file"
                    else:
                        recorded = (candidate.pg_container_id, candidate.redis_container_id)
                        already_held = claim_container_holders(recorded, state_dir=state_dir)
                        claimed = recorded
                        if not all(container_running(container_id) for container_id in recorded):
                            # A member died, so the pair can serve nobody: once no live holder
                            # remains, the survivor goes with it rather than being adopted.
                            last_holder = release_container_holders(recorded, state_dir=state_dir)
                            claimed = None  # the release above dropped our claim either way
                            if last_holder:
                                _retire_recorded_pair(candidate, info_path=info_path)
                            info_path.unlink(missing_ok=True)
                            fresh_start_reason = "recorded-containers-not-running"
                        elif already_held or services_have_live_owner(candidate):
                            info = candidate
                        else:
                            release_container_holders(recorded, state_dir=state_dir)
                            claimed = None
                            _retire_recorded_pair(candidate, info_path=info_path)
                            info_path.unlink(missing_ok=True)
                            fresh_start_reason = "recorded-pair-unheld"
                if info is not None:
                    _log_pair_event("pair-reused", info)
                    return info
                info = start_shared_services()
                fresh = info
                claimed = (info.pg_container_id, info.redis_container_id)
                claim_container_holders(claimed, state_dir=state_dir)
                _atomic_write_text(info_path, dumps_str(asdict(info)))
                _atomic_write_text(redis_db_path, "0")
                _log_pair_event(
                    "pair-fresh-started" if fresh_start_reason else "pair-started",
                    info,
                    state_dir=state_dir,
                    reason=fresh_start_reason,
                )
                return info
            except BaseException:
                _undo_acquisition(
                    claimed=claimed, fresh=fresh, state_dir=state_dir, info_path=info_path
                )
                rolled_back = True
                raise
    except BaseException:
        # Lock exit may fail after the OS lock has already opened, so rollback
        # here must be sibling-safe; body failures already undid themselves above.
        if not rolled_back:
            _undo_after_lock_release(
                claimed=claimed, fresh=fresh, state_dir=state_dir, info_path=info_path
            )
        raise


def _release_pair(info: SharedServices, *, state_dir: Path, info_path: Path) -> None:
    """Release this session's holder claim and stop the pair if no live holder remains.

    Each teardown step is isolated so a secondary failure is reported without
    masking an in-flight test exception, and a failed holder release never
    assumes this process was the last holder. A pair that could not be removed
    keeps its record and is not announced as stopped.
    """
    from filelock import FileLock

    pair_target = _pair_target(info.pg_container_id, info.redis_container_id)
    lock_path = state_dir / _LOCK_FILENAME
    with _rollback_step(action="lock-pair", target=str(lock_path)), FileLock(str(lock_path)):
        last_holder = False
        with _rollback_step(action="release-holders", target=pair_target):
            last_holder = release_container_holders(
                (info.pg_container_id, info.redis_container_id), state_dir=state_dir
            )
        if not last_holder:
            return
        stopped = False
        with _rollback_step(action="remove-container", target=pair_target):
            stopped = stop_shared_services(info)
        if stopped:
            with _rollback_step(action="unlink-state", target=str(info_path)):
                if _recorded_pair_is(info_path, info):
                    info_path.unlink(missing_ok=True)
            with _rollback_step(action="log-pair-event", target=pair_target):
                _log_pair_event("pair-stopped", info)


@contextmanager
def shared_service_pair(state_dir: Path) -> Generator[SharedServices, None, None]:
    """Acquire the shared Postgres + Dragonfly pair for one session-fixture lifetime."""
    info_path = state_dir / _INFO_FILENAME
    redis_db_path = state_dir / _REDIS_DB_FILENAME
    info = _acquire_pair(state_dir, info_path=info_path, redis_db_path=redis_db_path)

    try:
        yield info
    finally:
        _release_pair(info, state_dir=state_dir, info_path=info_path)


def next_redis_logical_db(state_dir: Path) -> int:
    from filelock import FileLock

    lock = FileLock(str(state_dir / _LOCK_FILENAME))
    with lock:
        path = state_dir / _REDIS_DB_FILENAME
        db = _read_int(path) + 1
        if db >= REDIS_DB_POOL_SIZE:
            msg = f"exhausted Redis logical DBs ({REDIS_DB_POOL_SIZE})"
            raise RuntimeError(msg)
        _atomic_write_text(path, str(db))
        return db
