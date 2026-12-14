"""Unit tests for the shared-container machinery in ``taskq.testing._shared_containers``.

That module exists to keep one Postgres + one Dragonfly across all xdist workers
of one pytest invocation (a ``-n 4`` run without this boots four of each, and the
contention was the measured cause of heavy PG tests tripping pytest-timeout
intermittently). Its keep/remove and holder-registry decisions are pure file/OS
state, so the whole contract is testable without Docker: the Docker I/O wrappers
around them are exercised by every integration run and by the container census.

The sweep contract pinned here exists because a liveness-blind sweep in the
implementation this design was ported from once force-removed a CONCURRENTLY
running pytest session's containers on a shared Docker daemon (~98x
ConnectionRefusedError), so the label rules below are critical, not hygiene.
Owner liveness protects a live session up to ``SWEEP_AGE_LIMIT`` only: past that
bound the age backstop wins, so a recycled pid cannot shield an ancient leftover.
The teardown pins hold the other half of the contract - ``NotFound`` is silent, any
other refusal is reported once on stderr and as a ``RuntimeWarning``, and a sibling
resource is still processed - because best-effort cleanup that fails quietly is a
leak nobody sees.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import warnings
from collections.abc import Callable, Generator, Iterable, Iterator, Mapping, Sequence
from contextlib import AbstractContextManager, contextmanager
from dataclasses import asdict
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import pytest
import yaml

from taskq.testing import _shared_containers as sc
from tests._ns_patch import patch_ns

if TYPE_CHECKING:
    import filelock
    from _pytest.monkeypatch import MonkeyPatch

_NOW = datetime(2026, 9, 1, 12, 0, 0, tzinfo=UTC)
# The harness's configured image, not a literal: the exact-image sweep set is
# derived from ``_shared_containers._PG_IMAGE`` (``TASKQ_TEST_PG_IMAGE``-overridable, the
# CI version matrix's seam), so a pinned literal here would disagree with the
# module under test on every overridden run. Under the default env this is
# ``postgres:18-alpine``, which is the value these tests pin.
_PG_IMAGE = sc._PG_IMAGE
_DRAGONFLY_IMAGE = "docker.dragonflydb.io/dragonflydb/dragonfly:v2.0.0"
_COMPOSE_FILE = Path(__file__).resolve().parents[1] / "docker-compose.yml"


def _compose_images() -> list[str]:
    """Every image the docker-compose dev stack runs, read live from the
    compose file. The sweep guard below must track THOSE tags - hardcoding
    them here is what let the postgres 18.4→18.6 and redis 8.6.3→8.10.1 bumps
    strand the guard on tags nothing runs anymore."""
    document = cast("dict[str, Any]", yaml.safe_load(_COMPOSE_FILE.read_text(encoding="utf-8")))
    services = document.get("services") or {}
    assert isinstance(services, dict), "docker-compose.yml: `services` is not a mapping"
    images: list[str] = []
    for name, service in services.items():
        assert isinstance(service, dict), f"docker-compose.yml: service {name!r} is not a mapping"
        image = service.get("image")
        if image is None:
            continue
        assert isinstance(image, str), (
            f"docker-compose.yml: service {name!r} has a non-string image"
        )
        images.append(image)
    assert images, "docker-compose.yml declares no images for the sweep guard to check"
    return images


def _decide(
    *,
    image: str = _PG_IMAGE,
    name: str = "nostalgic_turing",
    labels: dict[str, str] | None = None,
    running: bool = True,
    created: datetime = _NOW - timedelta(hours=1),
    now: datetime = _NOW,
) -> bool:
    return sc.should_sweep_stale_container(
        image=image,
        name=name,
        labels=labels or {},
        running=running,
        created=created,
        now=now,
    )


def _dead_pid() -> int:
    """A pid that provably does not exist: spawn a trivial child and reap it."""
    proc = subprocess.Popen(
        [sys.executable, "-c", "pass"]
    )  # Why: fixed argv, project interpreter; spawns a provably-dead pid for liveness tests.
    proc.wait(timeout=10)
    return proc.pid


def _holders(state_dir: Path) -> dict[str, list[int]]:
    """One invocation's registry contents, dead holders already pruned.

    A state dir that has not been claimed yet has no registry file; that reads as
    empty here and on the claim path, while a release refuses the same absence.
    """
    path = state_dir / "holders.json"
    return sc._read_holders(path, allow_missing=True)  # pyright: ignore[reportPrivateUsage]  # Why: the on-disk registry shape is the contract under test.


# ── Ownership labels ────────────────────────────────────────────────────────


def test_an_outer_environment_cannot_reenable_ryuk() -> None:
    """Ryuk is keyed to the creating process, so it can reap a shared pair while
    sibling xdist workers still use it. An inherited opt-out of the harness's
    disable setting must not restore that unsafe lifecycle."""
    code = (
        "from testcontainers.core.config import testcontainers_config\n"
        "import taskq.testing._shared_containers\n"
        "print(testcontainers_config.ryuk_disabled)\n"
    )
    proc = subprocess.run(  # noqa: S603  # Why: fixed argv, project interpreter, and a literal probe; no shell or untrusted input.
        [sys.executable, "-c", code],
        capture_output=True,
        env={**os.environ, "TESTCONTAINERS_RYUK_DISABLED": "false"},
        check=True,
        timeout=120,
        text=True,
    )
    assert proc.stdout.strip() == "True"


def test_creator_labels_record_an_xdist_worker_and_its_controller(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Two pids because the creating xdist WORKER can exit before sibling workers
    finish; its pytest controller outlives every worker and keeps proving the
    owning invocation is alive."""
    monkeypatch.setenv("PYTEST_XDIST_WORKER", "gw0")
    labels = sc.creator_labels()
    assert set(labels) == {sc.CREATOR_PID_LABEL, sc.CONTROLLER_PID_LABEL, sc.MANAGED_LABEL}
    assert labels[sc.MANAGED_LABEL] == "true"
    assert int(labels[sc.CREATOR_PID_LABEL]) == os.getpid()
    assert int(labels[sc.CONTROLLER_PID_LABEL]) == os.getppid()


def test_a_crashed_serial_run_is_not_kept_alive_by_its_shell() -> None:
    """Under ``-n0`` the parent is the invoking shell, not a pytest controller.
    Once the pytest creator has crashed, a still-running terminal must not shield
    its containers and restart volumes from every later sweep."""
    code = (
        "import json\n"
        "from taskq.testing._shared_containers import creator_labels\n"
        "print(json.dumps(creator_labels()))\n"
    )
    env = {key: value for key, value in os.environ.items() if key != "PYTEST_XDIST_WORKER"}
    proc = subprocess.run(  # noqa: S603  # Why: fixed argv, project interpreter, and a literal probe; no shell or untrusted input.
        [sys.executable, "-c", code],
        capture_output=True,
        env=env,
        check=True,
        timeout=120,
        text=True,
    )
    labels = json.loads(proc.stdout)
    creator_pid = int(labels[sc.CREATOR_PID_LABEL])
    assert sc.pid_alive(creator_pid) is False

    assert (
        sc.should_sweep_stale_container(
            image=sc._PG_IMAGE,
            name="crashed-serial-run",
            labels=labels,
            running=True,
            created=_NOW,
            now=_NOW,
        )
        is True
    )
    assert (
        sc.should_sweep_stale_volume(
            name=f"{sc.VOLUME_NAME_PREFIX}notify-chaos-{creator_pid}-abcd",
            labels=labels,
            created=_NOW,
            now=_NOW,
        )
        is True
    )


def test_owner_pid_label_re_matches_any_project_shape() -> None:
    """Cross-repo courtesy on a shared daemon: any project may label with the same
    ``.test.(creator|controller)-pid`` suffix shape, and every repo's sweep
    must honor any of them so one checkout's sweep never kills another's live run."""
    assert sc.OWNER_PID_LABEL_RE.match("taskq.test.creator-pid")
    assert sc.OWNER_PID_LABEL_RE.match("otherproject.test.controller-pid")
    assert sc.OWNER_PID_LABEL_RE.match("anotherapp.test.creator-pid")
    assert sc.OWNER_PID_LABEL_RE.match("myapp.test.controller-pid")
    assert sc.OWNER_PID_LABEL_RE.match("com.example.test.creator-pid")
    assert not sc.OWNER_PID_LABEL_RE.match("org.testcontainers.session-id")
    assert not sc.OWNER_PID_LABEL_RE.match("taskq.test.creator-pid-extra")
    assert not sc.OWNER_PID_LABEL_RE.match("com.example.taskq.creator-pid")


def test_labeled_pids_collects_parseable_pids_across_all_owner_labels() -> None:
    """All parseable pid values across ours and any other project's labels; an
    unparseable value cannot have come from a real labeling site (all write
    ``str(pid)``), protects no live run, and is dropped."""
    labels = {
        sc.CREATOR_PID_LABEL: "123",
        "otherproject.test.controller-pid": "456",
        "unrelated": "789",
        "anotherapp.test.creator-pid": "not-a-pid",
    }
    assert sc.labeled_pids(labels) == [123, 456]


def test_pid_alive_self_true_and_reaped_child_false() -> None:
    assert sc.pid_alive(os.getpid()) is True
    assert sc.pid_alive(_dead_pid()) is False


# ── Daemon reachability (the portability seam) ─────────────────────────────


def test_docker_unreachable_reason_is_none_when_ping_succeeds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A reachable daemon (``ping()`` returns) is not a reason to skip."""
    monkeypatch.setattr("docker.from_env", lambda **_kwargs: SimpleNamespace(ping=lambda: None))
    assert sc.docker_unreachable_reason() is None


def test_docker_unreachable_reason_reports_daemon_connection_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The SDK's daemon-down shape (``DockerException`` from ``ping()``)
    becomes the skip reason - exactly what a container start would hit."""
    from docker.errors import DockerException

    def _from_env(**_kwargs: object) -> object:
        def _ping() -> None:
            raise DockerException("Error while fetching server API version")

        return SimpleNamespace(ping=_ping)

    monkeypatch.setattr("docker.from_env", _from_env)
    reason = sc.docker_unreachable_reason()
    assert reason is not None
    assert reason.startswith("Docker daemon unreachable")
    assert "server API version" in reason


def test_docker_unreachable_reason_reports_transport_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An absent socket / refused connection (``OSError`` family) is also a
    daemon-unreachable reason - the DOCKER_HOST-pointing-nowhere case."""

    def _from_env(**_kwargs: object) -> object:
        def _ping() -> None:
            raise FileNotFoundError("no such socket")

        return SimpleNamespace(ping=_ping)

    monkeypatch.setattr("docker.from_env", _from_env)
    reason = sc.docker_unreachable_reason()
    assert reason is not None
    assert "no such socket" in reason


def test_skip_test_without_docker_skips_with_reason_when_unreachable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(sc, "docker_unreachable_reason", lambda: "Docker daemon unreachable (down)")
    with pytest.raises(pytest.skip.Exception, match="Docker daemon unreachable"):
        sc.skip_test_without_docker()


def test_skip_test_without_docker_is_a_no_op_when_reachable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(sc, "docker_unreachable_reason", lambda: None)
    sc.skip_test_without_docker()


def test_docker_shares_host_kernel_when_the_releases_match(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A native daemon reports the host's own kernel release; that is the shape in
    which a bind-mounted Unix socket is reachable from the test process."""
    import platform

    monkeypatch.setattr(
        sc,
        "_docker_client",
        lambda: SimpleNamespace(info=lambda: {"KernelVersion": platform.release()}),
    )
    assert sc.docker_shares_host_kernel() is True


def test_docker_shares_no_host_kernel_when_the_daemon_runs_in_a_vm(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Docker Desktop (and a remote or VM-hosted daemon) reports the VM's kernel."""
    monkeypatch.setattr(
        sc,
        "_docker_client",
        lambda: SimpleNamespace(info=lambda: {"KernelVersion": "0.0.0-not-this-host"}),
    )
    assert sc.docker_shares_host_kernel() is False


def test_docker_shares_host_kernel_is_unknown_when_the_daemon_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An unanswerable probe stays unknown, so the caller runs its test rather than
    hiding it behind a skip."""
    from docker.errors import DockerException

    def _info() -> dict[str, object]:
        raise DockerException("daemon down")

    monkeypatch.setattr(sc, "_docker_client", lambda: SimpleNamespace(info=_info))
    assert sc.docker_shares_host_kernel() is None


def test_skip_without_shared_kernel_skips_only_on_a_definite_no(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Unknown (None) runs the test: an inconclusive probe must never suppress a
    real assertion. ``False`` skips with a reason naming the environment limit."""
    monkeypatch.setattr(sc, "docker_shares_host_kernel", lambda: None)
    sc.skip_test_without_shared_kernel(feature="a socket")

    monkeypatch.setattr(sc, "docker_shares_host_kernel", lambda: False)
    with pytest.raises(pytest.skip.Exception, match="share this host's kernel"):
        sc.skip_test_without_shared_kernel(feature="a bind-mounted socket")

    monkeypatch.setattr(sc, "docker_shares_host_kernel", lambda: True)
    sc.skip_test_without_shared_kernel(feature="a socket")


# ── Sweep decision ──────────────────────────────────────────────────────────


def test_a_container_whose_creator_process_is_alive_is_kept() -> None:
    labels = {
        sc.MANAGED_LABEL: "true",
        sc.CREATOR_PID_LABEL: str(os.getpid()),
        sc.CONTROLLER_PID_LABEL: str(os.getppid()),
    }
    assert _decide(labels=labels) is False


def test_a_container_with_a_dead_creator_but_a_live_controller_is_kept() -> None:
    """The xdist case the second label exists for: the creating worker can exit
    before sibling workers finish, so a dead creator pid alone must not condemn
    containers still in use."""
    labels = {
        sc.MANAGED_LABEL: "true",
        sc.CREATOR_PID_LABEL: str(_dead_pid()),
        sc.CONTROLLER_PID_LABEL: str(os.getpid()),
    }
    assert _decide(labels=labels) is False


def test_a_container_with_a_live_creator_but_a_dead_controller_is_kept() -> None:
    labels = {
        sc.MANAGED_LABEL: "true",
        sc.CREATOR_PID_LABEL: str(os.getpid()),
        sc.CONTROLLER_PID_LABEL: str(_dead_pid()),
    }
    assert _decide(labels=labels) is False


def test_a_container_is_swept_once_every_labeled_owner_is_dead() -> None:
    labels = {
        sc.MANAGED_LABEL: "true",
        sc.CREATOR_PID_LABEL: str(_dead_pid()),
        sc.CONTROLLER_PID_LABEL: str(_dead_pid()),
    }
    assert _decide(labels=labels) is True


def test_an_ancient_labeled_container_with_a_live_owner_is_kept_up_to_the_age_backstop() -> None:
    """A live owner grants a grace period, not immunity: a soak or a long-running
    local session legitimately owns containers up to 24h old, and removing one kills
    a live run. Past that bound the age backstop wins, so a recycled pid cannot
    shield an ancient leftover forever."""
    labels = {sc.MANAGED_LABEL: "true", sc.CREATOR_PID_LABEL: str(os.getpid())}
    assert _decide(labels=labels, created=_NOW - sc.SWEEP_AGE_LIMIT) is False
    assert _decide(labels=labels, created=_NOW - sc.SWEEP_AGE_LIMIT + timedelta(seconds=1)) is False


def test_a_labeled_container_past_the_age_limit_is_swept_despite_a_live_owner() -> None:
    labels = {sc.MANAGED_LABEL: "true", sc.CREATOR_PID_LABEL: str(os.getpid())}
    assert _decide(labels=labels, created=_NOW - sc.SWEEP_AGE_LIMIT - timedelta(seconds=1)) is True


def test_an_unparseable_creator_pid_label_is_treated_as_stale() -> None:
    """Real labeling sites only ever write ``str(pid)``, so a non-integer value
    protects nobody and is swept."""
    assert _decide(labels={sc.MANAGED_LABEL: "true", sc.CREATOR_PID_LABEL: "not-a-pid"}) is True


def test_a_running_unlabeled_container_is_kept() -> None:
    """An unlabeled container is never provably ours and is never swept."""
    assert _decide() is False


def test_an_exited_unlabeled_container_is_not_swept() -> None:
    """An unlabeled co-tenant container is never swept, even when stopped."""
    assert _decide(running=False) is False
    assert _decide(image=_DRAGONFLY_IMAGE, running=False) is False
    assert _decide(image="timescale/timescaledb:2.32.1-pg18", running=False) is False


def test_an_ancient_unlabeled_container_is_not_swept_by_the_age_backstop() -> None:
    """The 24h backstop applies only to managed containers, never unlabeled co-tenants."""
    assert _decide(running=True, created=_NOW - sc.SWEEP_AGE_LIMIT - timedelta(seconds=1)) is False
    assert (
        _decide(
            labels={sc.MANAGED_LABEL: "true"},
            running=True,
            created=_NOW - sc.SWEEP_AGE_LIMIT - timedelta(seconds=1),
        )
        is True
    )


def test_a_running_unlabeled_container_exactly_at_the_age_limit_is_kept() -> None:
    assert _decide(running=True, created=_NOW - sc.SWEEP_AGE_LIMIT) is False


def test_a_foreign_repo_label_with_a_live_pid_is_honored() -> None:
    """A stopped managed container carrying a foreign-shaped owner key whose pid
    is alive is kept: owner liveness decides instead of sweeping on stopped state."""
    assert (
        _decide(
            running=False,
            labels={
                sc.MANAGED_LABEL: "true",
                "otherproject.test.creator-pid": str(os.getpid()),
            },
        )
        is False
    )


def test_a_created_container_with_a_dotted_owner_key_and_a_live_pid_is_kept() -> None:
    """The suffix shape honors whatever precedes ``.test.``: a stopped managed
    container labeled ``com.example.test.creator-pid`` with a live pid is kept by
    owner liveness; were the label missed, the stopped-container branch would
    sweep it despite the live owner."""
    assert (
        _decide(
            running=False,
            labels={
                sc.MANAGED_LABEL: "true",
                "com.example.test.creator-pid": str(os.getpid()),
            },
        )
        is False
    )


def test_a_foreign_repo_label_whose_pids_are_all_dead_is_swept() -> None:
    assert (
        _decide(
            labels={
                sc.MANAGED_LABEL: "true",
                "otherproject.test.creator-pid": str(_dead_pid()),
                "myapp.test.controller-pid": str(_dead_pid()),
            }
        )
        is True
    )


def test_the_compose_dev_stack_is_never_swept() -> None:
    """The docker-compose dev stack pins ``container_name: taskq-*``; those
    containers are never ours to remove, whatever their image or state."""
    for name in ("taskq-postgres", "taskq-redis", "taskq-admin"):
        assert (
            _decide(
                name=name,
                labels={
                    sc.CREATOR_PID_LABEL: str(_dead_pid()),
                    sc.MANAGED_LABEL: "true",
                },
                running=False,
            )
            is False
        )


def test_images_outside_the_sweep_prefixes_are_ignored() -> None:
    """Only TaskQ's own test images are managed: none of the images the
    compose dev stack runs may match the exact-image/family rules, so the sweep cannot
    touch the dev stack even by image. The images are read live from
    docker-compose.yml (see ``_compose_images``) so the next Dependabot tag
    bump cannot silently strand this guard the way 18.4→18.6 did."""
    for image in _compose_images():
        assert _decide(image=image, running=False) is False
    assert _decide(image="hello-world", running=False) is False


def test_owned_non_default_image_is_swept_only_after_its_owner_dies() -> None:
    """An explicit suite-managed marker admits a non-prefix image without
    widening the image allowlist to co-tenants. Owner liveness still decides
    removal."""
    managed = {"taskq.test.managed": "true"}
    live = {**managed, sc.CREATOR_PID_LABEL: str(os.getpid())}
    dead = {**managed, sc.CREATOR_PID_LABEL: str(_dead_pid())}

    assert _decide(image="redis:8.10.3", labels=live) is False
    assert _decide(image="redis:8.10.3", labels=dead) is True


def test_managed_taskq_test_images_are_swept_when_exited() -> None:
    """Managed containers for the shared pair images and repo-owned e2e images
    are swept once stopped; operator ``taskq-example`` tags are not."""
    managed = {sc.MANAGED_LABEL: "true"}
    assert _decide(image=_PG_IMAGE, labels=managed, running=False) is True
    assert _decide(image=_DRAGONFLY_IMAGE, labels=managed, running=False) is True
    assert _decide(image="taskq-e2e-worker-r1:sha-abc", running=False) is True
    assert _decide(image="taskq-example-e2e-r1:sha-abc", running=False) is True
    assert _decide(image="taskq-example:dev", running=False) is False
    assert _decide(image="taskq-example:sha-abc", running=False) is False


def test_a_near_miss_postgres_tag_is_not_a_sweep_candidate() -> None:
    """The PG entry is matched by EXACT reference, not by repository prefix.

    The compose dev stack runs versioned ``postgres:*`` tags on the same daemon, so
    a prefix match on the configured image would make a near-miss tag
    (``postgres:18-alpine3.22``, or a future ``postgres:18-alpine-slim``) something
    this suite believes it started and may delete. Only the reference the harness
    actually starts is a candidate; anything else needs ``MANAGED_LABEL``.
    """
    assert _decide(image=f"{_PG_IMAGE}-slim", running=False) is False
    assert (
        _decide(image=f"{_PG_IMAGE}-slim", labels={sc.MANAGED_LABEL: "true"}, running=False) is True
    )


def test_an_unparseable_image_override_is_refused_at_import() -> None:
    """``TASKQ_TEST_PG_IMAGE`` is validated where it enters the module.

    An unparseable override (a bare repository, a shell fragment) would otherwise
    reach Docker as a confusing daemon error and, worse, become a sweep image no
    container can carry - so this suite's own leftovers would be an eternal leak.
    Fail closed, loudly, at import.
    """
    proc = subprocess.run(  # Why: fixed argv, project interpreter, and a literal probe; no shell or untrusted input.
        [sys.executable, "-c", "import taskq.testing._shared_containers"],
        capture_output=True,
        env={**os.environ, "TASKQ_TEST_PG_IMAGE": "postgres"},
        check=False,
        timeout=120,
        text=True,
    )
    assert proc.returncode != 0, "a tagless image override was accepted"
    assert "invalid TASKQ_TEST_PG_IMAGE" in proc.stderr, proc.stderr


def test_the_image_override_accepts_registry_ports_and_digest_pins() -> None:
    """The validator refuses floating references, not these pinned forms.

    A developer pointing the suite at a local registry mirror
    (``localhost:5000/...``) or a digest-pinned image must not be turned away at
    import: the guard exists so an unparseable value cannot become a sweep image
    no container can carry, not to narrow those supported overrides.
    """
    digest = "a" * 64
    for reference in (
        "postgres:18-alpine",
        "localhost:5000/postgres:18.6",
        "ghcr.io/org/postgres:1.2.3-rc1",
        f"postgres@sha256:{digest}",
    ):
        assert sc._validated_pg_image(reference) == reference  # pyright: ignore[reportPrivateUsage]  # Why: the boundary validator is the contract under test.

    for floating in ("postgres", "localhost:5000/postgres", "Postgres:18", ""):
        with pytest.raises(ValueError, match="invalid TASKQ_TEST_PG_IMAGE"):
            sc._validated_pg_image(floating)  # pyright: ignore[reportPrivateUsage]  # Why: the boundary validator is the contract under test.


def test_the_e2e_tier_honours_the_shared_postgres_image_override() -> None:
    """The e2e container must not silently stay on its default major.

    Import the real conftest in a fresh interpreter, where the environment boundary
    and module-level selection behave exactly as they do in the e2e lane.
    """
    override = "postgres:19-alpine"
    proc = subprocess.run(  # Why: fixed argv, project interpreter, and a literal import probe.
        [
            sys.executable,
            "-c",
            "import tests.e2e.conftest as c; print(c._PG_IMAGE)",
        ],
        capture_output=True,
        env={**os.environ, "TASKQ_TEST_PG_IMAGE": override},
        check=True,
        timeout=120,
        text=True,
    )
    assert proc.stdout.strip() == override


def test_the_wal_budget_never_exceeds_an_eighth_of_the_docker_vm(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The tmpfs ceiling and the daemon's ``MemTotal`` are two independent bounds.

    A 4 GiB tmpfs allows the 512 MiB ceiling, but a 2 GiB Docker Desktop VM cannot
    hold a 512 MiB WAL target plus the shared buffers and 1000 connection backends:
    the mount size is a ceiling, not a reservation, so the daemon's own memory
    answer has to bound it too.
    """
    monkeypatch.setenv(sc.TMPFS_SIZE_ENV_VAR, "4g")
    monkeypatch.setattr(sc, "_docker_daemon_memory_bytes", lambda: 2 * 1024**3)
    assert sc._pg_max_wal_size() == "256MB"  # pyright: ignore[reportPrivateUsage]  # Why: the pure budget computation is the contract under test.

    monkeypatch.setattr(sc, "_docker_daemon_memory_bytes", lambda: None)
    assert sc._pg_max_wal_size() == "512MB"  # pyright: ignore[reportPrivateUsage]  # Why: an unreachable daemon leaves the tmpfs rule alone.


def test_under_the_image_override_managed_containers_stay_sweepable() -> None:
    """``TASKQ_TEST_PG_IMAGE`` changes what starts, not what the sweep may clean:
    managed leftovers from either image remain sweepable."""
    override = "postgres:15-alpine" if _PG_IMAGE != "postgres:15-alpine" else "postgres:16-alpine"
    managed = {sc.MANAGED_LABEL: "true"}
    assert _decide(image=override, labels=managed, running=False) is True
    assert _decide(image=sc._PG_IMAGE_DEFAULT, labels=managed, running=False) is True


# ── Per-invocation state-dir resolution ─────────────────────────────────────


class _BasetempFactory:
    """Structural ``pytest.TempPathFactory`` stand-in: the resolver only reads
    ``getbasetemp()``, so unit tests control the basetemp shape directly."""

    def __init__(self, basetemp: Path) -> None:
        self._basetemp = basetemp

    def getbasetemp(self) -> Path:
        return self._basetemp


def test_a_serial_shaped_basetemp_resolves_to_itself(tmp_path: Path) -> None:
    """A serial run's basetemp IS the invocation dir (``pytest-N``). Resolving to
    its parent instead (the old ``basetemp.parent`` computation) landed on
    ``/tmp/pytest-of-<user>`` - one state dir shared by every serial invocation
    of the user, which is how two repos ended up reusing each other's pair."""
    serial = tmp_path / "pytest-41"
    serial.mkdir()
    assert sc.invocation_state_dir(_BasetempFactory(serial)) == serial


def test_a_worker_shaped_basetemp_resolves_to_the_shared_invocation_dir(tmp_path: Path) -> None:
    """xdist workers get ``pytest-N/popen-gwK`` one level below the invocation
    dir; every worker of one invocation must resolve to that same parent."""
    invocation = tmp_path / "pytest-41"
    invocation.mkdir()
    for worker in ("popen-gw0", "popen-gw2", "popen-gw10"):
        (invocation / worker).mkdir()
        assert sc.invocation_state_dir(_BasetempFactory(invocation / worker)) == invocation


# ── shared_service_pair: lock + refcount + reuse-or-start ───────────────────


def _services_with_ids(*, pg_container_id: str, redis_container_id: str) -> sc.SharedServices:
    """A pair record with chosen container ids; the address is fixed so equality and
    identity assertions in these tests never hinge on a port."""
    return sc.SharedServices(
        pg_dsn="postgresql://taskq:taskq@127.0.0.1:5555/taskq",
        pg_container_id=pg_container_id,
        redis_host="127.0.0.1",
        redis_port=6666,
        redis_container_id=redis_container_id,
    )


def _fake_services() -> sc.SharedServices:
    """The pair the faked ``start_shared_services`` hands back."""
    return _services_with_ids(pg_container_id="fake-pg-id", redis_container_id="fake-redis-id")


@pytest.fixture
def pair_fakes(monkeypatch: MonkeyPatch) -> dict[str, list[object]]:
    """Replace every Docker-touching helper the pair context manager calls, and
    record the calls so assertions can inspect the lifecycle decisions."""
    calls: dict[str, list[object]] = {"start": [], "stop": [], "running": [], "live_owner": []}

    def fake_start() -> sc.SharedServices:
        calls["start"].append(None)
        return _fake_services()

    def fake_stop(info: sc.SharedServices) -> bool:
        calls["stop"].append(info)
        return True

    def fake_running(container_id: str) -> bool:
        calls["running"].append(container_id)
        return True

    def fake_live_owner(info: sc.SharedServices) -> bool:
        calls["live_owner"].append(info)
        return True

    monkeypatch.setattr(sc, "start_shared_services", fake_start)
    monkeypatch.setattr(sc, "stop_shared_services", fake_stop)
    monkeypatch.setattr(sc, "container_running", fake_running)
    monkeypatch.setattr(sc, "services_have_live_owner", fake_live_owner)
    return calls


def test_first_acquire_starts_the_pair_and_writes_state(
    tmp_path: Path, pair_fakes: dict[str, list[object]]
) -> None:
    with sc.shared_service_pair(tmp_path) as services:
        assert services == _fake_services()
        assert (tmp_path / "taskq-test-services.json").exists()
        # The state file is written by the module's orjson serializer, so the
        # pin compares against that writer's output (compact), not stdlib
        # json's. The contract that matters is "valid JSON that reads back
        # identical", asserted by the round-trip below.
        state_payload = {
            "pg_dsn": "postgresql://taskq:taskq@127.0.0.1:5555/taskq",
            "pg_container_id": "fake-pg-id",
            "redis_host": "127.0.0.1",
            "redis_port": 6666,
            "redis_container_id": "fake-redis-id",
        }
        state_text = (tmp_path / "taskq-test-services.json").read_text()
        assert state_text == sc.dumps_str(state_payload)
        assert json.loads(state_text) == state_payload
        assert _holders(tmp_path) == {"fake-pg-id": [os.getpid()], "fake-redis-id": [os.getpid()]}
        assert (tmp_path / "taskq-test-services.redis-db").read_text() == "0"
    assert len(pair_fakes["start"]) == 1
    assert _holders(tmp_path) == {}


def test_later_acquires_reuse_the_running_pair_without_starting(
    tmp_path: Path, pair_fakes: dict[str, list[object]]
) -> None:
    """While any reference is held, later acquire/release cycles (workers joining
    and finishing at different times) reuse the running pair; only the last
    release stops it. Two full sequential lifecycles with nothing held in
    between would rightly tear down and restart."""
    with sc.shared_service_pair(tmp_path):
        with sc.shared_service_pair(tmp_path):
            pass
        assert _holders(tmp_path)["fake-pg-id"] == [os.getpid()]
        assert pair_fakes["stop"] == []
        with sc.shared_service_pair(tmp_path):
            pass
        assert len(pair_fakes["start"]) == 1
        assert _holders(tmp_path)["fake-pg-id"] == [os.getpid()]
        assert pair_fakes["stop"] == []
    assert len(pair_fakes["start"]) == 1
    assert _holders(tmp_path) == {}


def test_last_release_stops_the_pair_and_unlinks_state(
    tmp_path: Path, pair_fakes: dict[str, list[object]]
) -> None:
    me = os.getpid()
    with sc.shared_service_pair(tmp_path):
        first = _holders(tmp_path)["fake-pg-id"]
        with sc.shared_service_pair(tmp_path):
            second = _holders(tmp_path)["fake-pg-id"]
        # Inner release: one reference still held, pair must stay up.
        assert (first, second) == ([me], [me, me])
        assert pair_fakes["stop"] == []
        assert (tmp_path / "taskq-test-services.json").exists()
        assert _holders(tmp_path)["fake-pg-id"] == [me]
    # Outer release: no live holder left → pair stopped, state unlinked.
    assert _holders(tmp_path) == {}
    assert pair_fakes["stop"] == [_fake_services()]
    assert not (tmp_path / "taskq-test-services.json").exists()


def test_a_recorded_pair_nobody_holds_and_nobody_owns_is_removed_not_reused(
    tmp_path: Path, monkeypatch: MonkeyPatch, pair_fakes: dict[str, list[object]]
) -> None:
    """The dead-run case, reachable within one invocation when every labeled pid
    is dead (the creating worker exited and the xdist controller died - e.g. the
    controller was killed while a worker still wound down): the holders it left
    behind are dead pids, pruned on read. Blindly reusing the pair would hand a
    NEW run containers a concurrent sweep would remove mid-session, so it is
    stopped and re-created instead."""
    leaked = _fake_services()
    (tmp_path / "taskq-test-services.json").write_text(json.dumps(asdict(leaked)))
    sc.claim_container_holders((leaked.pg_container_id,), state_dir=tmp_path, pid=_dead_pid())

    monkeypatch.setattr(sc, "services_have_live_owner", lambda info: False)
    with sc.shared_service_pair(tmp_path) as services:
        assert services == _fake_services()
        assert _holders(tmp_path)["fake-pg-id"] == [os.getpid()]
    assert pair_fakes["stop"] == [leaked, _fake_services()]
    assert len(pair_fakes["start"]) == 1
    assert _holders(tmp_path) == {}
    assert not (tmp_path / "taskq-test-services.json").exists()


def test_a_pair_a_live_process_still_holds_survives_its_creators_exit(
    tmp_path: Path, monkeypatch: MonkeyPatch, pair_fakes: dict[str, list[object]]
) -> None:
    """The sibling-worker case: within one invocation the worker that created
    the pair can exit before its siblings finish (its two labeled pids - itself
    and the controller it recorded - both dead in the worst case), while a
    sibling worker's session fixtures still hold the pair. Judging "is anyone
    using this" from the CREATOR's labels alone would read that as a crashed
    run and force-remove containers a live worker's asyncpg pools are connected
    to. The sibling's holder reference in the invocation's registry is what
    keeps the pair alive."""
    live = _fake_services()
    (tmp_path / "taskq-test-services.json").write_text(json.dumps(asdict(live)))
    # The creating worker, now exited - no labeled pid of the pair is alive any more.
    monkeypatch.setattr(sc, "services_have_live_owner", lambda info: False)
    # A sibling worker, still running, holding the pair.
    sibling = os.getppid()
    sc.claim_container_holders(
        (live.pg_container_id, live.redis_container_id), state_dir=tmp_path, pid=sibling
    )

    # A third worker of the same invocation acquiring and releasing meanwhile.
    with sc.shared_service_pair(tmp_path) as services:
        assert services == live
    assert pair_fakes["start"] == []
    assert pair_fakes["stop"] == []
    assert (tmp_path / "taskq-test-services.json").exists()
    assert _holders(tmp_path) == {"fake-pg-id": [sibling], "fake-redis-id": [sibling]}


def test_a_killed_workers_reference_never_wedges_the_pair_up(
    tmp_path: Path, pair_fakes: dict[str, list[object]]
) -> None:
    """Crash safety, the other direction: a SIGKILLed xdist worker leaves a
    holder entry nobody will ever release. Dead holders are pruned on every
    read, so the last live holder's release still tears the pair down instead
    of leaking it until the 24h sweep backstop."""
    with sc.shared_service_pair(tmp_path):
        sc.claim_container_holders(
            ("fake-pg-id", "fake-redis-id"), state_dir=tmp_path, pid=_dead_pid()
        )
    assert pair_fakes["stop"] == [_fake_services()]
    assert _holders(tmp_path) == {}


def test_a_release_never_unlinks_another_workers_pair_record(
    tmp_path: Path, pair_fakes: dict[str, list[object]]
) -> None:
    """A late release must not strand a pair started meanwhile: if the state file has
    already been replaced by another worker's fresh start (same invocation, same
    state dir), only OUR containers come down - the record stays pointing at theirs."""
    replacement = json.dumps(
        asdict(sc.SharedServices(**{**asdict(_fake_services()), "pg_container_id": "other-pg-id"}))
    )
    with sc.shared_service_pair(tmp_path):
        (tmp_path / "taskq-test-services.json").write_text(replacement)
    assert pair_fakes["stop"] == [_fake_services()]
    assert (tmp_path / "taskq-test-services.json").read_text() == replacement


# ── Holder registry: untrusted state fails closed ──────────────────────────
#
# Both writers rewrite the whole registry, so anything the module cannot parse or
# type must raise instead of reading as "nobody holds this pair". Reading corrupt
# state as empty is how a release reports itself as the last holder and stops
# containers a sibling worker is still using.


@pytest.mark.parametrize(
    "registry_text",
    [
        "{not json",
        '["pg-id"]',
        '{"pg-id": [1], "pg-id": [2]}',
        '{"pg-id": 1234}',
        '{"pg-id": [true]}',
        '{"pg-id": ["1234"]}',
        '{"pg-id": [12.5]}',
        '{"pg-id": [0]}',
        '{"pg-id": [-1]}',
    ],
    ids=[
        "malformed-json",
        "non-object-root",
        "duplicate-keys",
        "non-list-value",
        "boolean-pid",
        "string-pid",
        "fractional-pid",
        "zero-pid",
        "negative-pid",
    ],
)
def test_a_claim_refuses_an_untrustworthy_holder_registry(
    tmp_path: Path, registry_text: str
) -> None:
    """A claim that believed any of these would rewrite live sibling claims away,
    so it raises and leaves the file byte-for-byte as it found it."""
    path = tmp_path / "holders.json"
    path.write_text(registry_text)

    with pytest.raises(ValueError, match="holder registry"):
        sc.claim_container_holders(("pg-id",), state_dir=tmp_path)

    assert path.read_text() == registry_text


def test_a_claim_validates_entries_outside_its_own_containers(tmp_path: Path) -> None:
    """Every entry is rewritten, so an unrelated malformed entry cannot be skipped:
    doing so would launder corrupt state into the next whole-file write."""
    path = tmp_path / "holders.json"
    registry_text = f'{{"pg-id": [{os.getpid()}], "redis-id": false}}'
    path.write_text(registry_text)

    with pytest.raises(ValueError, match="entry 'redis-id' must be a list"):
        sc.claim_container_holders(("pg-id",), state_dir=tmp_path)

    assert path.read_text() == registry_text


def test_a_release_refuses_an_untrustworthy_holder_registry(tmp_path: Path) -> None:
    """A release cannot conclude "last holder" from state it could not trust: that
    verdict is what stops the pair, and the bytes are left untouched."""
    path = tmp_path / "holders.json"
    path.write_text('{"pg-id": [true]}')

    with pytest.raises(ValueError, match="every holder must be a positive process id"):
        sc.release_container_holders(("pg-id",), state_dir=tmp_path)

    assert path.read_text() == '{"pg-id": [true]}'


def test_an_unreadable_holder_registry_fails_closed(tmp_path: Path) -> None:
    """A directory squatting on the registry path stands in for any read error: a
    failure to read is not evidence that nobody holds the pair."""
    (tmp_path / "holders.json").mkdir()

    with pytest.raises(IsADirectoryError, match=r"holders\.json"):
        sc.claim_container_holders(("pg-id",), state_dir=tmp_path)
    with pytest.raises(IsADirectoryError, match=r"holders\.json"):
        sc.release_container_holders(("pg-id",), state_dir=tmp_path)


def test_a_claim_creates_a_missing_registry_but_a_release_refuses_it(tmp_path: Path) -> None:
    """The claim path owns the file's creation; a release that finds no file at all
    cannot tell whether it was the last holder, so it fails closed."""
    assert sc.claim_container_holders(("pg-id",), state_dir=tmp_path) is False
    assert _holders(tmp_path) == {"pg-id": [os.getpid()]}

    (tmp_path / "holders.json").unlink()
    with pytest.raises(FileNotFoundError, match=r"holders\.json"):
        sc.release_container_holders(("pg-id",), state_dir=tmp_path)


def test_nested_claims_keep_their_duplicates_and_dead_holders_are_pruned(tmp_path: Path) -> None:
    """Strict validation must not disturb the registry's legitimate shapes: two
    nested claims by one process are two references, and a dead holder is pruned
    rather than counted as live."""
    sc.claim_container_holders(("pg-id",), state_dir=tmp_path, pid=_dead_pid())
    sc.claim_container_holders(("pg-id",), state_dir=tmp_path)
    sc.claim_container_holders(("pg-id",), state_dir=tmp_path)

    assert _holders(tmp_path) == {"pg-id": [os.getpid(), os.getpid()]}
    assert sc.release_container_holders(("pg-id",), state_dir=tmp_path) is False
    assert sc.release_container_holders(("pg-id",), state_dir=tmp_path) is True
    assert _holders(tmp_path) == {}


def test_a_corrupt_registry_at_pair_exit_keeps_the_pair_and_its_record(
    tmp_path: Path,
    pair_fakes: dict[str, list[object]],
    capsys: pytest.CaptureFixture[str],
) -> None:
    """The release cannot prove it was the last holder, so the pair and its record
    stay and the refusal is reported instead of silently assumed away."""
    with (
        pytest.warns(RuntimeWarning, match=r"event=teardown-error action=release-holders"),
        sc.shared_service_pair(tmp_path),
    ):
        (tmp_path / "holders.json").write_text("{not json")

    assert pair_fakes["stop"] == []
    assert (tmp_path / "taskq-test-services.json").exists()
    assert "event=teardown-error action=release-holders" in capsys.readouterr().err


# ── Recorded-pair inspection: absence is not a daemon fault ────────────────


@pytest.mark.parametrize(("status", "expected"), [("running", True), ("exited", False)])
def test_container_running_reports_the_daemon_status(
    monkeypatch: MonkeyPatch, status: str, expected: bool
) -> None:
    """A container the daemon knows about is judged by its own status."""
    container = _FakeSweepContainer(container_id="pg-id", status=status)
    monkeypatch.setattr(sc, "_docker_client", lambda: _FakeSweepClient([container], []))

    assert sc.container_running("pg-id") is expected


def test_container_running_treats_a_missing_container_as_absent(monkeypatch: MonkeyPatch) -> None:
    """``NotFound`` is the only outcome that means "gone"; the acquire then retires
    the recorded pair."""
    monkeypatch.setattr(sc, "_docker_client", lambda: _FakeSweepClient([], []))

    assert sc.container_running("gone-id") is False


def test_container_running_propagates_a_daemon_fault(monkeypatch: MonkeyPatch) -> None:
    """A transient API error is not evidence that the container is gone."""
    from docker.errors import APIError

    def failing_get(_container_id: str) -> object:
        raise APIError("daemon hiccup")

    monkeypatch.setattr(
        sc, "_docker_client", lambda: SimpleNamespace(containers=SimpleNamespace(get=failing_get))
    )

    with pytest.raises(APIError, match="daemon hiccup"):
        sc.container_running("pg-id")


def test_a_daemon_fault_while_inspecting_a_recorded_pair_fails_closed(
    tmp_path: Path,
    pair_fakes: dict[str, list[object]],
    monkeypatch: MonkeyPatch,
) -> None:
    """Through the real acquire: a hiccup during inspection must not stop
    containers, drop the record, start a duplicate pair, or release the holder a
    sibling worker still has."""
    from docker.errors import APIError

    recorded = _fake_services()
    info_path = tmp_path / "taskq-test-services.json"
    info_text = json.dumps(asdict(recorded))
    info_path.write_text(info_text)
    sibling = os.getppid()
    sc.claim_container_holders(
        (recorded.pg_container_id, recorded.redis_container_id), state_dir=tmp_path, pid=sibling
    )

    def hiccup(_container_id: str) -> bool:
        raise APIError("daemon hiccup")

    monkeypatch.setattr(sc, "container_running", hiccup)

    with pytest.raises(APIError, match="daemon hiccup"), sc.shared_service_pair(tmp_path):
        pass

    assert pair_fakes["start"] == []
    assert pair_fakes["stop"] == []
    assert info_path.read_text() == info_text
    assert _holders(tmp_path) == {"fake-pg-id": [sibling], "fake-redis-id": [sibling]}


def test_a_corrupt_info_file_starts_fresh(
    tmp_path: Path, pair_fakes: dict[str, list[object]]
) -> None:
    (tmp_path / "taskq-test-services.json").write_text("{not json")
    with sc.shared_service_pair(tmp_path) as services:
        assert services == _fake_services()
    assert len(pair_fakes["start"]) == 1


# ── Redis logical-DB allocation ─────────────────────────────────────────────


def test_redis_db_allocation_is_unique_and_monotonic(tmp_path: Path) -> None:
    """Every consumer (module or test function) across every xdist worker draws
    from one file-backed counter, so two workers can never collide on the same
    logical DB in the shared Dragonfly - a collision would let one consumer's
    FLUSHDB wipe another's mid-run state."""
    assert [sc.next_redis_logical_db(tmp_path) for _ in range(3)] == [1, 2, 3]


def test_pair_start_resets_the_redis_db_counter(tmp_path: Path) -> None:
    """The DBs live in the container: a fresh pair means a fresh DB space, so
    starting one resets the counter (a mid-invocation fresh start would
    otherwise march toward exhaustion on DBs that no longer exist)."""
    assert sc.next_redis_logical_db(tmp_path) == 1
    (tmp_path / "taskq-test-services.redis-db").write_text("0")
    assert sc.next_redis_logical_db(tmp_path) == 1


def test_redis_db_allocation_exhaustion_raises_loudly(tmp_path: Path) -> None:
    """Never wrap around: sharing a DB between consumers would let one
    consumer's FLUSHDB wipe another's mid-run state."""
    (tmp_path / "taskq-test-services.redis-db").write_text(str(sc.REDIS_DB_POOL_SIZE - 1))
    with pytest.raises(RuntimeError, match="exhausted"):
        sc.next_redis_logical_db(tmp_path)


def test_redis_db_counter_survives_a_torn_write(tmp_path: Path) -> None:
    (tmp_path / "taskq-test-services.redis-db").write_text("")
    assert sc.next_redis_logical_db(tmp_path) == 1


# ── Session-fixture wrapping (the integration shape, without Docker) ───────


def test_two_session_fixtures_over_one_pair_teardown_once(
    tmp_path: Path, pair_fakes: dict[str, list[object]]
) -> None:
    """The published surface wraps the pair TWICE per worker (pg_container and
    redis_container each hold a reference); the pair must be stopped exactly
    once, when the last reference of the last worker releases."""

    def pg_like(shim_services: sc.SharedServices) -> Iterator[str]:
        with sc.shared_service_pair(tmp_path):
            yield shim_services.pg_dsn

    def redis_like(shim_services: sc.SharedServices) -> Iterator[int]:
        with sc.shared_service_pair(tmp_path):
            yield shim_services.redis_port

    pg_gen = pg_like(_fake_services())
    redis_gen = redis_like(_fake_services())
    assert next(pg_gen).startswith("postgresql://")
    assert next(redis_gen) == 6666
    assert _holders(tmp_path)["fake-pg-id"] == [os.getpid(), os.getpid()]
    # Simulate the two session fixtures finalizing in arbitrary order.
    next(pg_gen, None)
    assert pair_fakes["stop"] == []
    next(redis_gen, None)
    assert pair_fakes["stop"] == [_fake_services()]
    assert not (tmp_path / "taskq-test-services.json").exists()


# ── e2e worker image sweepability (Ryuk is disabled process-wide) ───────────
#
# ``TESTCONTAINERS_RYUK_DISABLED=true`` is set at import of the shared-container
# machinery, so e2e runs lose Ryuk's crash reap: a crashed e2e run's leftover
# worker containers must therefore be sweep candidates like every other
# test-managed container.


def test_e2e_worker_image_is_a_sweep_candidate() -> None:
    """The e2e worker image (pid-owned ``taskq-e2e-worker-r<pid>:sha-<hash>``
    since per-session teardown; the legacy ``taskq-e2e-worker:sha-<hash>``
    shape used below still matches - the sweep keys on the repository
    prefix) matches the sweep prefixes: exited leftovers are swept, labeled
    ones go by owner liveness (rule 3), and a live owner's are kept."""
    image = "taskq-e2e-worker:sha-4f2a91c0b7"
    assert _decide(image=image, running=False) is True
    dead_owner = {
        sc.CREATOR_PID_LABEL: str(_dead_pid()),
        sc.CONTROLLER_PID_LABEL: str(_dead_pid()),
    }
    assert _decide(image=image, labels=dead_owner, running=True) is True
    live_owner = {sc.CREATOR_PID_LABEL: str(os.getpid())}
    assert _decide(image=image, labels=live_owner, running=True) is False


def test_e2e_worker_image_running_unlabeled_leftover_is_kept_not_deleted_blindly() -> None:
    """A RUNNING unlabeled worker container (pre-label code) is left alone however
    old it is: without a label the sweep cannot prove it is a leftover, and killing a
    live e2e run is the failure this whole predicate exists to prevent."""
    image = "taskq-e2e-worker:sha-4f2a91c0b7"
    assert _decide(image=image, running=True) is False
    assert (
        _decide(image=image, running=True, created=_NOW - sc.SWEEP_AGE_LIMIT - timedelta(days=2))
        is False
    )


# ── e2e network sweep ───────────────────────────────────────────────────────
#
# e2e sessions create one pid-suffixed Docker network (``taskq-e2e-net-<pid>``);
# a crashed run leaks it (networks are outside Ryuk's reap even when enabled).
# The sweep removes them by pid liveness with the same 24h age backstop.


def test_e2e_network_whose_pid_is_dead_is_swept() -> None:
    assert (
        sc.should_sweep_stale_network(
            name=f"taskq-e2e-net-{_dead_pid()}",
            created=_NOW - timedelta(hours=1),
            now=_NOW,
        )
        is True
    )


def test_e2e_network_whose_pid_is_alive_is_kept() -> None:
    assert (
        sc.should_sweep_stale_network(
            name=f"taskq-e2e-net-{os.getpid()}",
            created=_NOW - timedelta(hours=1),
            now=_NOW,
        )
        is False
    )


def test_non_e2e_network_names_are_never_swept() -> None:
    """Docker's own bridges and anything outside the exact pid-suffixed
    pattern are not this suite's to remove, however old."""
    for name in (
        "bridge",
        "host",
        "none",
        "taskq-e2e-net",
        "taskq-e2e-net-abc",
        "taskq-e2e-net-123-extra",
        "prefix-taskq-e2e-net-123",
        "taskq_default",
    ):
        assert (
            sc.should_sweep_stale_network(name=name, created=_NOW - timedelta(days=2), now=_NOW)
            is False
        ), name


def test_ancient_e2e_network_is_swept_even_with_a_live_pid() -> None:
    """Age backstop against pid recycling - mirrors the container sweep."""
    assert (
        sc.should_sweep_stale_network(
            name=f"taskq-e2e-net-{os.getpid()}",
            created=_NOW - sc.SWEEP_AGE_LIMIT - timedelta(seconds=1),
            now=_NOW,
        )
        is True
    )


def test_e2e_network_exactly_at_the_age_limit_with_a_live_pid_is_kept() -> None:
    assert (
        sc.should_sweep_stale_network(
            name=f"taskq-e2e-net-{os.getpid()}",
            created=_NOW - sc.SWEEP_AGE_LIMIT,
            now=_NOW,
        )
        is False
    )


# ── Sweep + pair lifecycle observability ([TaskQ] decision logs) ────────────


class _FakeSweepContainer:
    """The docker-sdk container surface the sweep reads (name/status/labels/
    attrs/remove) - one stale, one live, one foreign, per the test's needs."""

    def __init__(
        self,
        *,
        name: str = "nostalgic_turing",
        image: str = _PG_IMAGE,
        labels: dict[str, str] | None = None,
        status: str = "exited",
        created: datetime | None = None,
        container_id: str = "fake-sweep-id",
        remove_error: BaseException | None = None,
        removal_log: list[str] | None = None,
    ) -> None:
        # Relative to the real clock, not to _NOW. These fakes are read by
        # cleanup_stale_testcontainers(), which stamps `now` from
        # datetime.now(UTC); a _NOW-derived default is a time bomb that arms
        # SWEEP_AGE_LIMIT after _NOW, when the age backstop starts firing
        # before the liveness and holder checks these tests are about. _NOW
        # stays correct for the pure should_sweep_* tests, which pass both
        # sides explicitly.
        created = datetime.now(UTC) - timedelta(hours=1) if created is None else created
        self.id = container_id
        self.name = name
        self.status = status
        self.labels = labels or {}
        self.attrs = {
            "Config": {"Image": image},
            "Created": created.isoformat(),
        }
        self.remove_error = remove_error
        self.removal_log = removal_log
        self.removed = False
        self.remove_kwargs: dict[str, object] = {}

    def remove(
        self, *, force: bool = False, v: bool = False
    ) -> None:  # Why: mirrors the docker-sdk signature the sweep calls.
        if self.removal_log is not None:
            self.removal_log.append(self.name)
        if self.remove_error is not None:
            raise self.remove_error
        self.removed = True
        self.remove_kwargs = {"force": force, "v": v}


class _FakeSweepNetwork:
    def __init__(
        self,
        *,
        name: str,
        created: datetime | None = None,
        remove_error: BaseException | None = None,
    ) -> None:
        # Real clock, for the same reason as _FakeSweepContainer above.
        created = datetime.now(UTC) - timedelta(hours=1) if created is None else created
        self.name = name
        self.attrs = {"Created": created.isoformat()}
        self.remove_error = remove_error
        self.removed = False

    def remove(self) -> None:
        if self.remove_error is not None:
            raise self.remove_error
        self.removed = True


class _FakeSweepVolume:
    """The docker-sdk volume surface the sweep and the persistent-volume helper
    read (name/labels/attrs/remove). ``in_use`` reproduces the daemon's own refusal
    to remove a volume a container still mounts, which is the guard that keeps a
    live fixture's volume even when its owner pids look dead."""

    def __init__(
        self,
        *,
        name: str,
        labels: dict[str, str] | None = None,
        created: datetime | None = None,
        in_use: bool = False,
        remove_error: BaseException | None = None,
    ) -> None:
        # Real clock, for the same reason as _FakeSweepContainer above.
        created = datetime.now(UTC) - timedelta(hours=1) if created is None else created
        self.name = name
        # No ``labels`` shortcut: docker-py's ``Volume`` model exposes labels only
        # through ``attrs``, so a fake with one would let production read an
        # attribute the real object does not have (and pass).
        self.attrs = {"Name": name, "Labels": labels or {}, "CreatedAt": created.isoformat()}
        self.in_use = in_use
        self.remove_error = remove_error
        self.removed = False
        self.remove_kwargs: dict[str, object] = {}

    def remove(self, *, force: bool = False) -> None:
        if self.remove_error is not None:
            raise self.remove_error
        if self.in_use:
            from docker.errors import APIError

            raise APIError(f"remove {self.name}: volume is in use")
        self.removed = True
        self.remove_kwargs = {"force": force}


class _FakeSweepVolumes:
    def __init__(
        self,
        volumes: list[_FakeSweepVolume],
        *,
        created_in_use: bool = False,
        list_error: BaseException | None = None,
    ) -> None:
        self._volumes = volumes
        self._created_in_use = created_in_use
        self._list_error = list_error
        self.created: list[str] = []

    def list(self) -> list[_FakeSweepVolume]:
        if self._list_error is not None:
            raise self._list_error
        return self._volumes

    def get(self, name: str) -> _FakeSweepVolume:
        for volume in self._volumes:
            if volume.name == name:
                return volume
        raise KeyError(name)

    def create(self, *, name: str, labels: Mapping[str, str]) -> _FakeSweepVolume:
        volume = _FakeSweepVolume(name=name, labels=labels, in_use=self._created_in_use)
        self._volumes.append(volume)
        self.created.append(name)
        return volume


class _FakeSweepContainers:
    def __init__(
        self,
        containers: list[_FakeSweepContainer],
        *,
        list_error: BaseException | None = None,
        listed_ids: Sequence[str] | None = None,
    ) -> None:
        self._containers = containers
        self._list_error = list_error
        self._listed_ids = listed_ids
        self.list_calls: list[dict[str, bool]] = []

    def list(
        self, *, all: bool = False, ignore_removed: bool = False
    ) -> list[_FakeSweepContainer]:  # Why: mirrors the docker-sdk keywords the sweep passes.
        self.list_calls.append({"all": all, "ignore_removed": ignore_removed})
        if self._list_error is not None:
            raise self._list_error
        if self._listed_ids is None:
            return self._containers
        # docker-py lists container IDs, then reloads each one via get(); a
        # container that vanished in between raises NotFound, dropped only when
        # ignore_removed is set. Model that loop so callers cannot pass tests by
        # skipping it.
        from docker.errors import NotFound

        resolved: list[_FakeSweepContainer] = []
        for container_id in self._listed_ids:
            try:
                resolved.append(self.get(container_id))
            except NotFound:
                if not ignore_removed:
                    raise
        return resolved

    def get(self, container_id: str) -> _FakeSweepContainer:
        for container in self._containers:
            if container.id == container_id:
                return container
        # docker-py raises NotFound for a container that is already gone, which is
        # the single most common teardown outcome; the fake must not be gentler.
        from docker.errors import NotFound

        raise NotFound(f"No such container: {container_id}")


class _FakeSweepNetworks:
    def __init__(
        self, networks: list[_FakeSweepNetwork], *, list_error: BaseException | None = None
    ) -> None:
        self._networks = networks
        self._list_error = list_error

    def list(self) -> list[_FakeSweepNetwork]:
        if self._list_error is not None:
            raise self._list_error
        return self._networks


class _FakeSweepClient:
    def __init__(
        self,
        containers: list[_FakeSweepContainer],
        networks: list[_FakeSweepNetwork],
        volumes: list[_FakeSweepVolume] | None = None,
        *,
        container_list_error: BaseException | None = None,
        network_list_error: BaseException | None = None,
        volume_list_error: BaseException | None = None,
        listed_container_ids: Sequence[str] | None = None,
    ) -> None:
        self.containers = _FakeSweepContainers(
            containers, list_error=container_list_error, listed_ids=listed_container_ids
        )
        self.networks = _FakeSweepNetworks(networks, list_error=network_list_error)
        self.volumes = _FakeSweepVolumes(volumes or [], list_error=volume_list_error)


def test_sweep_removes_stale_containers_and_networks_and_logs_counts(
    monkeypatch: MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """The Docker-I/O sweep removes exactly the stale container and the stale
    e2e network (keeping live/foreign ones), logs one ``[TaskQ]`` line with
    the counts, and emits a RuntimeWarning so swept leaks stay visible on green runs."""
    stale_container = _FakeSweepContainer(
        labels={
            sc.MANAGED_LABEL: "true",
            sc.CREATOR_PID_LABEL: str(_dead_pid()),
            sc.CONTROLLER_PID_LABEL: str(_dead_pid()),
        }
    )
    live_container = _FakeSweepContainer(
        labels={sc.MANAGED_LABEL: "true", sc.CREATOR_PID_LABEL: str(os.getpid())}, status="running"
    )
    foreign_container = _FakeSweepContainer(image="redis:8.10.1", status="running")
    stale_network = _FakeSweepNetwork(name=f"taskq-e2e-net-{_dead_pid()}")
    live_network = _FakeSweepNetwork(name=f"taskq-e2e-net-{os.getpid()}")
    foreign_network = _FakeSweepNetwork(name="bridge")
    client = _FakeSweepClient(
        [stale_container, live_container, foreign_container],
        [stale_network, live_network, foreign_network],
    )
    monkeypatch.setattr(sc, "_docker_client", lambda: client)

    with pytest.warns(RuntimeWarning, match=r"event=swept containers=1 networks=1 volumes=0"):
        sc.cleanup_stale_testcontainers()

    assert stale_container.removed is True
    assert live_container.removed is False
    assert foreign_container.removed is False
    assert stale_network.removed is True
    assert live_network.removed is False
    assert foreign_network.removed is False
    out = capsys.readouterr().out
    assert "event=swept containers=1 networks=1 volumes=0" in out


def test_swept_containers_take_their_anonymous_volumes_with_them(
    monkeypatch: MonkeyPatch,
) -> None:
    """A swept container is removed with ``v=True``: ``v=False`` (docker-py's
    default) would orphan one unattributable data volume per swept container -
    the disk-filling leak this sweep exists to prevent."""
    stale = _FakeSweepContainer(
        labels={
            sc.MANAGED_LABEL: "true",
            sc.CREATOR_PID_LABEL: str(_dead_pid()),
            sc.CONTROLLER_PID_LABEL: str(_dead_pid()),
        }
    )
    monkeypatch.setattr(sc, "_docker_client", lambda: _FakeSweepClient([stale], []))

    with pytest.warns(RuntimeWarning, match=r"event=swept containers=1 networks=0 volumes=0"):
        sc.cleanup_stale_testcontainers()

    assert stale.remove_kwargs == {"force": True, "v": True}


def test_pair_teardown_removes_both_containers_with_their_volumes(
    monkeypatch: MonkeyPatch,
) -> None:
    """The last holder's teardown removes both containers of the pair, each with
    ``v=True`` - the same volume contract the sweep keeps (a per-invocation
    teardown that dropped them would leak a Postgres data volume every run)."""
    pg = _FakeSweepContainer(container_id="pg-id", status="running")
    redis = _FakeSweepContainer(container_id="redis-id", status="running")
    monkeypatch.setattr(sc, "_docker_client", lambda: _FakeSweepClient([pg, redis], []))

    stopped = sc.stop_shared_services(
        sc.SharedServices(
            pg_dsn="postgresql://taskq:taskq@127.0.0.1:5432/taskq",
            pg_container_id="pg-id",
            redis_host="127.0.0.1",
            redis_port=6379,
            redis_container_id="redis-id",
        )
    )

    assert stopped is True
    assert pg.remove_kwargs == {"force": True, "v": True}
    assert redis.remove_kwargs == {"force": True, "v": True}


def test_sweep_leaves_everything_when_nothing_is_stale_but_still_logs(
    monkeypatch: MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A clean daemon still logs the zero-count sweep line - the line's
    presence is the evidence the sweep RAN (its absence means a Docker error
    short-circuited it) - and emits no warning when nothing was swept."""
    client = _FakeSweepClient(
        [
            _FakeSweepContainer(
                labels={sc.MANAGED_LABEL: "true", sc.CREATOR_PID_LABEL: str(os.getpid())},
                status="running",
            )
        ],
        [_FakeSweepNetwork(name=f"taskq-e2e-net-{os.getpid()}")],
    )
    monkeypatch.setattr(sc, "_docker_client", lambda: client)

    with warnings.catch_warnings(record=True) as recorded:
        warnings.simplefilter("always")
        sc.cleanup_stale_testcontainers()

    assert recorded == []
    assert "event=swept containers=0 networks=0 volumes=0" in capsys.readouterr().out


def test_the_sweep_never_consults_the_holder_registry(monkeypatch: MonkeyPatch) -> None:
    """Cross-invocation sweep safety is the pid LABELS' job alone: the registry
    is per-invocation, so a sweep that consulted it could never see another
    invocation's holders anyway. Any registry access from the sweep is a defect
    - it would mean sweep decisions again depend on visibility the per-
    invocation placement no longer guarantees. The registry seams raise if
    touched while a full sweep (with a sweepable container) runs."""

    def _no_registry(*args: object, **kwargs: object) -> object:
        raise AssertionError("the sweep must not touch the holder registry")

    monkeypatch.setattr(sc, "_holder_registry", _no_registry)
    monkeypatch.setattr(sc, "claim_container_holders", _no_registry)
    monkeypatch.setattr(sc, "release_container_holders", _no_registry)
    dead_labels = {
        sc.MANAGED_LABEL: "true",
        sc.CREATOR_PID_LABEL: str(_dead_pid()),
        sc.CONTROLLER_PID_LABEL: str(_dead_pid()),
    }
    stale = _FakeSweepContainer(labels=dead_labels, status="running")
    monkeypatch.setattr(sc, "_docker_client", lambda: _FakeSweepClient([stale], []))

    with pytest.warns(RuntimeWarning, match=r"event=swept containers=1 networks=0 volumes=0"):
        sc.cleanup_stale_testcontainers()

    assert stale.removed is True


def test_two_invocations_state_dirs_yield_independent_pairs(
    tmp_path: Path, monkeypatch: MonkeyPatch
) -> None:
    """Per-invocation scoping, end to end over the pair machinery: invocation
    B's state dir sees neither A's recorded pair nor A's holder references, so
    B boots its own pair, and A's teardown cannot touch B's - no invocation can
    find or reuse another's pair, whatever repo's suite is running next to it."""
    started: list[sc.SharedServices] = []
    stopped: list[sc.SharedServices] = []

    def fake_start() -> sc.SharedServices:
        nth = len(started)
        info = sc.SharedServices(
            pg_dsn=f"postgresql://taskq:taskq@127.0.0.1:{5555 + nth}/taskq",
            pg_container_id=f"pg-id-{nth}",
            redis_host="127.0.0.1",
            redis_port=6666 + nth,
            redis_container_id=f"redis-id-{nth}",
        )
        started.append(info)
        return info

    monkeypatch.setattr(sc, "start_shared_services", fake_start)

    def fake_stop(info: sc.SharedServices) -> bool:
        stopped.append(info)
        return True

    monkeypatch.setattr(sc, "stop_shared_services", fake_stop)
    monkeypatch.setattr(sc, "container_running", lambda container_id: True)
    monkeypatch.setattr(sc, "services_have_live_owner", lambda info: True)

    dir_a = tmp_path / "pytest-41"
    dir_b = tmp_path / "pytest-42"
    dir_a.mkdir()
    dir_b.mkdir()

    with sc.shared_service_pair(dir_a):
        # A holds its pair; only A's registry knows about it.
        assert _holders(dir_a) == {"pg-id-0": [os.getpid()], "redis-id-0": [os.getpid()]}
        assert _holders(dir_b) == {}
        with sc.shared_service_pair(dir_b) as services_b:
            # B found nothing reusable in its state dir: its own fresh pair.
            assert services_b.pg_container_id == "pg-id-1"
            assert len(started) == 2
            assert (
                json.loads((dir_b / "taskq-test-services.json").read_text())["pg_container_id"]
                == "pg-id-1"
            )
        # B's release tears down exactly B's pair; A's record and holders stay.
        assert [info.pg_container_id for info in stopped] == ["pg-id-1"]
        assert (dir_a / "taskq-test-services.json").exists()
        assert not (dir_b / "taskq-test-services.json").exists()
    assert [info.pg_container_id for info in stopped] == ["pg-id-1", "pg-id-0"]
    assert _holders(dir_a) == {}
    assert _holders(dir_b) == {}


def test_pair_lifecycle_logs_started_reused_and_stopped(
    tmp_path: Path,
    pair_fakes: dict[str, list[object]],
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Fresh start, later reuse, and last-release teardown each log one
    ``[TaskQ]`` decision line with stable keys."""
    with sc.shared_service_pair(tmp_path):
        first = capsys.readouterr().out
        assert "event=pair-started" in first
        assert "event=pair-reused" not in first
        with sc.shared_service_pair(tmp_path):
            reused = capsys.readouterr().out
            assert "event=pair-reused" in reused
            assert "event=pair-started" not in reused
    stopped = capsys.readouterr().out
    assert "event=pair-stopped" in stopped


def test_pair_fresh_start_after_an_unheld_pair_logs_the_reason(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
    pair_fakes: dict[str, list[object]],
    capsys: pytest.CaptureFixture[str],
) -> None:
    """The crashed-run rejection (a recorded pair no live process holds and no live
    labeled owner) starts a FRESH pair and logs the reason."""
    leaked = _fake_services()
    (tmp_path / "taskq-test-services.json").write_text(json.dumps(asdict(leaked)))
    monkeypatch.setattr(sc, "services_have_live_owner", lambda info: False)

    with sc.shared_service_pair(tmp_path):
        out = capsys.readouterr().out

    assert "event=pair-fresh-started" in out
    assert "reason=recorded-pair-unheld" in out


# ── Data directories: tmpfs for ephemeral containers, named volumes for restarts ──
#
# Every ephemeral test container writes its data directories to RAM (a dynamic
# tmpfs over whatever the image declares as VOLUME) unless the fixture must keep
# that data across `docker stop`/`kill` + `start`, in which case it mounts a
# labelled named volume. These pins cover the decisions and the mount wiring
# without Docker; the canary at the end of the section proves the property on a
# real container.


class _FakeContainer:
    """The testcontainers surface the data-directory helpers drive."""

    def __init__(self, image: str) -> None:
        self.image = image
        self.tmpfs: dict[str, str] = {}
        self.mounts: dict[str, str] = {}

    def with_tmpfs_mount(self, container_path: str, size: str | None = None) -> _FakeContainer:
        self.tmpfs[container_path] = size or ""
        return self

    def with_volume_mapping(self, host: str, container: str, mode: str = "ro") -> _FakeContainer:
        self.mounts[container] = f"{host}:{mode}"
        return self


class _FakeImage:
    def __init__(self, volumes: dict[str, object] | None) -> None:
        self.attrs: dict[str, object] = {
            "Config": {"Volumes": volumes} if volumes is not None else {}
        }


class _FakeImages:
    """``images.get``/``images.pull`` over a name → declared-volumes map; a name in
    ``unfetched`` is an image Docker has not pulled yet (``get`` raises, ``pull``
    records the fetch)."""

    def __init__(
        self, declared: dict[str, dict[str, object] | None], *, unfetched: tuple[str, ...] = ()
    ) -> None:
        self.declared = declared
        self.unfetched = set(unfetched)
        self.pulled: list[str] = []

    def get(self, name: str) -> _FakeImage:
        from docker.errors import ImageNotFound

        if name in self.unfetched or name not in self.declared:
            raise ImageNotFound(name)
        return _FakeImage(self.declared[name])

    def pull(self, name: str) -> _FakeImage:
        self.pulled.append(name)
        self.unfetched.discard(name)
        return _FakeImage(self.declared.setdefault(name, {}))


def _fake_docker(
    monkeypatch: MonkeyPatch,
    declared: dict[str, dict[str, object] | None],
    *,
    unfetched: tuple[str, ...] = (),
) -> _FakeImages:
    """Point the module's docker client at a fake whose only populated collection
    is ``images`` (the data-directory helpers read nothing else)."""
    images = _FakeImages(declared, unfetched=unfetched)
    monkeypatch.setattr(sc, "_docker_client", lambda: SimpleNamespace(images=images))
    return images


def test_image_volume_paths_reads_the_volumes_the_image_declares(monkeypatch: MonkeyPatch) -> None:
    """Read from the image config, not a version table: the path moved between
    majors (``/var/lib/postgresql/data`` on pre-18, ``/var/lib/postgresql`` on 18+)
    and Dragonfly declares ``/data``."""
    _fake_docker(
        monkeypatch,
        {
            "postgres:18-alpine": {"/var/lib/postgresql": {}},
            "postgres:17-alpine": {"/var/lib/postgresql/data": {}},
            "dragonfly:test": {"/data": {}},
        },
    )
    assert sc.image_volume_paths("postgres:18-alpine") == ("/var/lib/postgresql",)
    assert sc.image_volume_paths("postgres:17-alpine") == ("/var/lib/postgresql/data",)
    assert sc.image_volume_paths("dragonfly:test") == ("/data",)


def test_image_volume_paths_is_empty_for_an_image_declaring_none(
    monkeypatch: MonkeyPatch,
) -> None:
    """A worker/app image declares no data directory; the helper must say so
    rather than invent one to mount."""
    _fake_docker(monkeypatch, {"taskq-e2e-worker:sha-1": None})
    assert sc.image_volume_paths("taskq-e2e-worker:sha-1") == ()


def test_image_volume_paths_pulls_an_image_it_has_not_fetched(monkeypatch: MonkeyPatch) -> None:
    """The helper runs before the container start that would pull the image, so an
    absent image must be fetched, not reported as having no data directory."""
    images = _fake_docker(
        monkeypatch,
        {"postgres:19-alpine": {"/var/lib/postgresql": {}}},
        unfetched=("postgres:19-alpine",),
    )
    assert sc.image_volume_paths("postgres:19-alpine") == ("/var/lib/postgresql",)
    assert images.pulled == ["postgres:19-alpine"]


def test_with_ephemeral_data_mounts_a_sized_tmpfs_over_every_declared_path(
    monkeypatch: MonkeyPatch,
) -> None:
    """The options string is the whole mount spec Docker parses: a bare size is not
    a tmpfs mount. Unbounded or disk-backed data directories are the leak this
    closes."""
    _fake_docker(monkeypatch, {"postgres:18-alpine": {"/var/lib/postgresql": {}}})
    monkeypatch.delenv(sc.TMPFS_SIZE_ENV_VAR, raising=False)
    container = _FakeContainer("postgres:18-alpine")

    assert sc.with_ephemeral_data(container) is container
    assert container.tmpfs == {
        "/var/lib/postgresql": f"rw,nosuid,nodev,size={sc.TMPFS_SIZE_DEFAULT}"
    }


def test_with_ephemeral_data_honours_the_size_override(monkeypatch: MonkeyPatch) -> None:
    """``TASKQ_TEST_TMPFS_SIZE`` sizes the mount for a host whose Docker VM is short
    of RAM; an explicit per-call size wins over it."""
    _fake_docker(monkeypatch, {"postgres:18-alpine": {"/var/lib/postgresql": {}}})
    monkeypatch.setenv(sc.TMPFS_SIZE_ENV_VAR, "512m")

    sized_by_env = sc.with_ephemeral_data(_FakeContainer("postgres:18-alpine"))
    assert sized_by_env.tmpfs == {"/var/lib/postgresql": "rw,nosuid,nodev,size=512m"}

    sized_by_caller = sc.with_ephemeral_data(_FakeContainer("postgres:18-alpine"), size="3g")
    assert sized_by_caller.tmpfs == {"/var/lib/postgresql": "rw,nosuid,nodev,size=3g"}


def test_with_ephemeral_data_leaves_an_image_without_volumes_untouched(
    monkeypatch: MonkeyPatch,
) -> None:
    _fake_docker(monkeypatch, {"taskq-e2e-worker:sha-1": None})
    container = _FakeContainer("taskq-e2e-worker:sha-1")
    sc.with_ephemeral_data(container)
    assert container.tmpfs == {}


def test_restart_volume_mounts_a_labelled_named_volume_and_removes_it(
    monkeypatch: MonkeyPatch,
) -> None:
    """The restart/crash-recovery carve-out: a named volume at the image's data
    directory, carrying this process's ownership labels and the purpose, removed
    when the fixture ends (the container is stopped first, see the ordering note)."""
    images = _FakeImages({"postgres:18-alpine": {"/var/lib/postgresql": {}}})
    volumes = _FakeSweepVolumes([])
    monkeypatch.setattr(
        sc, "_docker_client", lambda: SimpleNamespace(images=images, volumes=volumes)
    )
    container = _FakeContainer("postgres:18-alpine")

    with sc.persistent_test_volume(container, purpose="pg-restart"):
        assert len(volumes.created) == 1
        name = volumes.created[0]
        assert name.startswith(f"{sc.VOLUME_NAME_PREFIX}pg-restart-{os.getpid()}-")
        assert container.mounts == {"/var/lib/postgresql": f"{name}:rw"}
        # The volume's labels are what make a crashed fixture's leftovers sweepable.
        (labelled,) = [v for v in volumes.list() if v.name == name]
        labels = labelled.attrs["Labels"]
        assert isinstance(labels, dict)
        assert labels[sc.MANAGED_LABEL] == "true"
        assert labels[sc.CREATOR_PID_LABEL] == str(os.getpid())
        assert labels[sc.VOLUME_PURPOSE_LABEL] == "pg-restart"

    assert next(v for v in volumes.list() if v.name == name).removed is True


def test_restart_volume_is_removed_when_the_fixture_body_raises(
    monkeypatch: MonkeyPatch,
) -> None:
    """Teardown is scoped, not success-path: a failing restart test must not strand
    a data-carrying named volume on the daemon."""
    images = _FakeImages({"postgres:18-alpine": {"/var/lib/postgresql": {}}})
    volumes = _FakeSweepVolumes([])
    monkeypatch.setattr(
        sc, "_docker_client", lambda: SimpleNamespace(images=images, volumes=volumes)
    )

    with (
        pytest.raises(RuntimeError, match="boom"),
        sc.persistent_test_volume(_FakeContainer("postgres:18-alpine"), purpose="kill9-pg"),
    ):
        raise RuntimeError("boom")

    assert len(volumes.created) == 1
    assert volumes.list()[0].removed is True


def test_restart_volume_refuses_an_image_with_no_data_directory(
    monkeypatch: MonkeyPatch,
) -> None:
    """A restart fixture on an image with no declared VOLUME cannot persist
    anything; silently starting one would pass the test on lost data."""
    _fake_docker(monkeypatch, {"app:1": None})
    with (
        pytest.raises(RuntimeError, match="declares no VOLUME path"),
        sc.persistent_test_volume(_FakeContainer("app:1"), purpose="pg-restart"),
    ):
        pass


def test_restart_volume_rejects_a_malformed_purpose(monkeypatch: MonkeyPatch) -> None:
    """The purpose becomes a volume-name component the sweep attributes by; a value
    that could change the name's shape must fail at fixture setup."""
    _fake_docker(monkeypatch, {"postgres:18-alpine": {"/var/lib/postgresql": {}}})
    with (
        pytest.raises(ValueError, match="invalid persistent test-volume purpose"),
        sc.persistent_test_volume(_FakeContainer("postgres:18-alpine"), purpose="../escape"),
    ):
        pass


# ── Named test-volume sweep ─────────────────────────────────────────────────


def _decide_volume(
    *,
    name: str = f"{sc.VOLUME_NAME_PREFIX}pg-restart-123-abcd",
    labels: dict[str, str] | None = None,
    created: datetime = _NOW - timedelta(hours=1),
    now: datetime = _NOW,
) -> bool:
    return sc.should_sweep_stale_volume(
        name=name,
        labels=labels if labels is not None else {sc.MANAGED_LABEL: "true"},
        created=created,
        now=now,
    )


def test_a_test_volume_whose_owners_are_dead_is_swept() -> None:
    labels = {
        sc.MANAGED_LABEL: "true",
        sc.CREATOR_PID_LABEL: str(_dead_pid()),
        sc.CONTROLLER_PID_LABEL: str(_dead_pid()),
    }
    assert _decide_volume(labels=labels) is True


def test_a_test_volume_whose_owner_is_alive_is_kept() -> None:
    labels = {sc.MANAGED_LABEL: "true", sc.CREATOR_PID_LABEL: str(os.getpid())}
    assert _decide_volume(labels=labels) is False


def test_a_test_volume_with_a_live_owner_is_kept_up_to_the_age_backstop() -> None:
    """The container rules apply unchanged: a live owner keeps its volume while the
    fixture runs, and the 24h bound is the backstop against a recycled pid."""
    labels = {sc.MANAGED_LABEL: "true", sc.CREATOR_PID_LABEL: str(os.getpid())}
    assert _decide_volume(labels=labels, created=_NOW - sc.SWEEP_AGE_LIMIT) is False
    assert _decide_volume(labels=labels, created=_NOW - sc.SWEEP_AGE_LIMIT * 2) is True


def test_an_anonymous_volume_is_never_swept() -> None:
    """Docker names anonymous volumes by a hex id; they are not this suite's to
    attribute (and `remove_container_with_volumes` is what takes them)."""
    assert _decide_volume(name="9f2c1b7d4e5a6f8091a2b3c4d5e6f708", labels={}) is False


def test_another_projects_named_volume_is_never_swept() -> None:
    labels = {sc.MANAGED_LABEL: "true", sc.CREATOR_PID_LABEL: str(_dead_pid())}
    assert _decide_volume(name="otherproject-cache-1", labels=labels) is False


def test_a_prefixed_volume_without_the_managed_marker_is_never_swept() -> None:
    """Both proofs are required: the name prefix AND the marker this suite's
    creation path stamps. A hand-made volume that merely looks like ours is not."""
    assert _decide_volume(labels={sc.CREATOR_PID_LABEL: str(_dead_pid())}) is False


def test_an_unowned_test_volume_is_swept_only_past_the_age_backstop() -> None:
    assert _decide_volume(labels={sc.MANAGED_LABEL: "true"}) is False
    assert (
        _decide_volume(
            labels={sc.MANAGED_LABEL: "true"},
            created=_NOW - sc.SWEEP_AGE_LIMIT - timedelta(seconds=1),
        )
        is True
    )


def test_volume_sweep_removes_only_this_suites_dead_volumes(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """The I/O arm: dead-owned swept, live/foreign/anonymous kept, and an in-use
    volume tolerated silently (Docker's own refusal is the reference-count guard,
    and a live fixture holding it is not a sweep failure)."""
    dead = _FakeSweepVolume(
        name=f"{sc.VOLUME_NAME_PREFIX}kill9-pg-{_dead_pid()}-abcd",
        labels={
            sc.MANAGED_LABEL: "true",
            sc.CREATOR_PID_LABEL: str(_dead_pid()),
            sc.CONTROLLER_PID_LABEL: str(_dead_pid()),
        },
    )
    live = _FakeSweepVolume(
        name=f"{sc.VOLUME_NAME_PREFIX}notify-chaos-{os.getpid()}-ef01",
        labels={sc.MANAGED_LABEL: "true", sc.CREATOR_PID_LABEL: str(os.getpid())},
    )
    in_use = _FakeSweepVolume(
        name=f"{sc.VOLUME_NAME_PREFIX}pg-restart-{_dead_pid()}-1234",
        labels={sc.MANAGED_LABEL: "true", sc.CREATOR_PID_LABEL: str(_dead_pid())},
        in_use=True,
    )
    anonymous = _FakeSweepVolume(name="f2becfa12949d013cc8c4a7c7d5fe26690eb319a")
    foreign = _FakeSweepVolume(
        name="otherproject-data",
        labels={sc.MANAGED_LABEL: "true", sc.CREATOR_PID_LABEL: str(_dead_pid())},
    )
    client = _FakeSweepClient([], [], [dead, live, in_use, anonymous, foreign])

    assert sc.cleanup_stale_test_volumes(client, datetime.now(tz=UTC)) == 1

    assert dead.removed is True and dead.remove_kwargs == {"force": True}
    assert live.removed is False
    assert in_use.removed is False
    assert anonymous.removed is False
    assert foreign.removed is False
    assert capsys.readouterr().err == ""


def test_the_sweep_log_line_reports_volumes_too(
    monkeypatch: MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """One line reports what the whole sweep removed, volumes included: the line's
    presence is the evidence the sweep ran, its counts the evidence of what it saw,
    and a non-zero sweep emits a RuntimeWarning so leaks show up on green runs."""
    dead_volume = _FakeSweepVolume(
        name=f"{sc.VOLUME_NAME_PREFIX}pg-restart-{_dead_pid()}-abcd",
        labels={sc.MANAGED_LABEL: "true", sc.CREATOR_PID_LABEL: str(_dead_pid())},
    )
    monkeypatch.setattr(sc, "_docker_client", lambda: _FakeSweepClient([], [], [dead_volume]))

    with pytest.warns(RuntimeWarning, match=r"event=swept containers=0 networks=0 volumes=1"):
        sc.cleanup_stale_testcontainers()

    assert "event=swept containers=0 networks=0 volumes=1" in capsys.readouterr().out


# ── Sweep coverage for every image family this suite starts ──────────────────


def test_timescaledb_containers_require_managed_label_to_be_swept() -> None:
    """Unlabeled TimescaleDB containers belong to co-tenants and are never swept;
    managed ones are swept once their owner pid dies."""
    assert _decide(image="timescale/timescaledb:2.32.1-pg18", running=False) is False
    dead_owner = {sc.MANAGED_LABEL: "true", sc.CREATOR_PID_LABEL: str(_dead_pid())}
    assert _decide(image="timescale/timescaledb:2.32.1-pg18", labels=dead_owner) is True


def test_the_compose_dev_stack_repositories_stay_out_of_the_sweep_prefixes() -> None:
    """``postgres:``/``redis:`` are the repositories the generated dev stack runs on
    other tags; adding either as a bare prefix would make the sweep a hazard to a
    developer's stack. The suite's own tailor/redis fixtures are labeled instead
    (``MANAGED_LABEL``), which is what admits them."""
    assert _decide(image="postgres:18", running=False) is False
    assert _decide(image="redis:8.10.3", running=False) is False
    managed_dead = {sc.MANAGED_LABEL: "true", sc.CREATOR_PID_LABEL: str(_dead_pid())}
    assert _decide(image="redis:8.10.3", labels=managed_dead) is True


# ── Teardown idempotency ────────────────────────────────────────────────────


def test_removing_an_already_removed_container_is_a_no_op() -> None:
    """A duplicate teardown (or a sweep racing the owning run's last release) must
    not surface ``NotFound`` out of a best-effort cleanup path."""

    class _Gone:
        def __init__(self) -> None:
            self.calls: list[dict[str, object]] = []

        def remove(self, *, force: bool = False, v: bool = False) -> None:
            from docker.errors import NotFound

            self.calls.append({"force": force, "v": v})
            raise NotFound("No such container")

    container = _Gone()
    sc.remove_container_with_volumes(cast("Any", container))
    assert container.calls == [{"force": True, "v": True}]


# ── Teardown, sweep, and rollback diagnostics ──────────────────────────────
#
# Best-effort cleanup has no caller to return an error to, so stderr is the only
# place an operator can learn that a container, volume, or network outlived the
# run. These pins hold the three-way contract: NotFound is silent, a refusal is
# reported once and never stops the siblings, and the line never carries the DSN.


def test_a_missing_container_is_not_reported_at_teardown(
    monkeypatch: MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A duplicate teardown, or a sweep racing the owner's last release, is routine:
    ``NotFound`` is a completed removal, not an operator-actionable failure."""
    redis = _FakeSweepContainer(container_id="redis-id", status="running")
    monkeypatch.setattr(sc, "_docker_client", lambda: _FakeSweepClient([redis], []))

    with warnings.catch_warnings(record=True) as recorded:
        warnings.simplefilter("always")
        stopped = sc.stop_shared_services(
            _services_with_ids(pg_container_id="gone-pg-id", redis_container_id="redis-id")
        )

    assert stopped is True
    assert redis.remove_kwargs == {"force": True, "v": True}
    assert recorded == []
    assert capsys.readouterr().err == ""


def test_a_refused_container_removal_is_reported_and_the_sibling_still_goes(
    monkeypatch: MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A daemon or permission failure while removing one member must neither hide
    nor strand the other: the remaining container is still removed, long container
    ids are shortened to 12 chars in the target field, and exactly one secret-free
    line is written to stderr and emitted as a RuntimeWarning."""
    from docker.errors import APIError

    long_pg_id = "abcdef0123456789abcdef0123456789"
    pg = _FakeSweepContainer(
        container_id=long_pg_id,
        status="running",
        remove_error=APIError("cannot remove pg container"),
    )
    redis = _FakeSweepContainer(container_id="redis-id", status="running")
    monkeypatch.setattr(sc, "_docker_client", lambda: _FakeSweepClient([pg, redis], []))

    with pytest.warns(
        RuntimeWarning,
        match=r"event=teardown-error action=remove-container target=abcdef012345 ",
    ) as warned:
        stopped = sc.stop_shared_services(
            _services_with_ids(pg_container_id=long_pg_id, redis_container_id="redis-id")
        )

    assert stopped is False
    assert pg.removed is False
    assert redis.remove_kwargs == {"force": True, "v": True}
    err = capsys.readouterr().err
    assert "event=teardown-error action=remove-container target=abcdef012345 " in err
    assert f"target={long_pg_id}" not in err
    assert "cannot remove pg container" in err
    assert f"target={long_pg_id}" not in str(warned[0].message)
    # The pair's DSN carries the throwaway password; it must never reach stderr or warnings.
    assert "taskq:taskq@" not in err
    assert "taskq:taskq@" not in str(warned[0].message)


def test_a_warning_as_error_does_not_interrupt_teardown(
    monkeypatch: MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A strict warning filter must neither turn a best-effort diagnostic into
    an exception nor hide the RuntimeWarning from the warnings summary."""
    from docker.errors import APIError

    attempted: list[str] = []
    pg = _FakeSweepContainer(
        name="pg",
        container_id="pg-id",
        status="running",
        remove_error=APIError("pg removal refused"),
        removal_log=attempted,
    )
    redis = _FakeSweepContainer(
        name="redis", container_id="redis-id", status="running", removal_log=attempted
    )
    monkeypatch.setattr(sc, "_docker_client", lambda: _FakeSweepClient([pg, redis], []))

    with warnings.catch_warnings(record=True) as recorded:
        warnings.simplefilter("error", RuntimeWarning)
        stopped = sc.stop_shared_services(
            _services_with_ids(pg_container_id="pg-id", redis_container_id="redis-id")
        )
        # Caller's strict filter is restored immediately after the diagnostic emits.
        with pytest.raises(RuntimeWarning, match="caller filter intact"):
            warnings.warn("caller filter intact", RuntimeWarning, stacklevel=1)

    assert stopped is False
    assert attempted == ["pg", "redis"]
    assert pg.removed is False
    assert redis.removed is True
    assert len(recorded) == 1
    assert issubclass(recorded[0].category, RuntimeWarning)
    assert "event=teardown-error action=remove-container target=pg-id" in str(recorded[0].message)
    assert "pg removal refused" in str(recorded[0].message)
    assert "event=teardown-error action=remove-container target=pg-id" in capsys.readouterr().err


def test_a_refused_second_container_removal_preserves_the_failed_outcome(
    monkeypatch: MonkeyPatch,
) -> None:
    """A successful first removal must not hide a refusal for the second member."""
    from docker.errors import APIError

    pg = _FakeSweepContainer(container_id="pg-id", status="running")
    redis = _FakeSweepContainer(
        container_id="redis-id", status="running", remove_error=APIError("redis removal refused")
    )
    monkeypatch.setattr(sc, "_docker_client", lambda: _FakeSweepClient([pg, redis], []))

    with pytest.warns(RuntimeWarning, match=r"action=remove-container target=redis-id"):
        stopped = sc.stop_shared_services(
            _services_with_ids(pg_container_id="pg-id", redis_container_id="redis-id")
        )

    assert stopped is False
    assert pg.removed is True
    assert redis.removed is False


@pytest.mark.parametrize("setup_error_kind", ["docker", "not-found"])
def test_a_docker_client_setup_failure_at_teardown_is_reported(
    monkeypatch: MonkeyPatch, capsys: pytest.CaptureFixture[str], setup_error_kind: str
) -> None:
    """No setup failure proves either container is gone, including ``NotFound``."""
    from docker.errors import DockerException, NotFound

    error_type = DockerException if setup_error_kind == "docker" else NotFound

    def unreachable() -> object:
        raise error_type("cannot connect to the Docker daemon")

    monkeypatch.setattr(sc, "_docker_client", unreachable)

    with pytest.warns(
        RuntimeWarning,
        match=r"event=teardown-error action=connect target=pair .*cannot connect to the Docker daemon",
    ):
        stopped = sc.stop_shared_services(_fake_services())

    assert stopped is False
    err = capsys.readouterr().err
    assert "event=teardown-error action=connect target=pair" in err
    assert "cannot connect to the Docker daemon" in err


@pytest.mark.parametrize(
    "stream_error",
    [OSError("stderr is unwritable"), ValueError("I/O operation on closed file")],
    ids=["unwritable", "closed"],
)
def test_an_unwritable_diagnostic_stream_does_not_stop_teardown(
    monkeypatch: MonkeyPatch,
    stream_error: BaseException,
) -> None:
    """An unusable stderr cannot report the refusal, but neither strands the sibling
    nor suppresses the RuntimeWarning."""
    from docker.errors import APIError

    class _ClosedStderr:
        def write(self, _text: str) -> int:
            raise stream_error

    pg = _FakeSweepContainer(
        container_id="pg-id", status="running", remove_error=APIError("cannot remove pg-id")
    )
    redis = _FakeSweepContainer(container_id="redis-id", status="running")
    monkeypatch.setattr(sc, "_docker_client", lambda: _FakeSweepClient([pg, redis], []))
    patch_ns(monkeypatch, sc, "sys", stderr=_ClosedStderr())

    with pytest.warns(
        RuntimeWarning,
        match=r"event=teardown-error action=remove-container target=pg-id",
    ):
        stopped = sc.stop_shared_services(
            _services_with_ids(pg_container_id="pg-id", redis_container_id="redis-id")
        )

    assert stopped is False
    assert redis.remove_kwargs == {"force": True, "v": True}


def test_teardown_diagnostics_redact_credentials_carried_by_docker_errors(
    monkeypatch: MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """The daemon's error text is external input and can quote a connection URL."""
    from docker.errors import APIError

    password = "teardown-password-7319"
    pg = _FakeSweepContainer(
        container_id="pg-id",
        status="running",
        remove_error=APIError(
            f"remove failed for postgresql://taskq:{password}@db.internal:5432/taskq"
        ),
    )
    monkeypatch.setattr(sc, "_docker_client", lambda: _FakeSweepClient([pg], []))

    with pytest.warns(
        RuntimeWarning,
        match=r"event=teardown-error action=remove-container target=pg-id",
    ) as warned:
        stopped = sc.stop_shared_services(
            _services_with_ids(pg_container_id="pg-id", redis_container_id="gone-redis-id")
        )

    assert stopped is False
    err = capsys.readouterr().err
    warning_text = str(warned[0].message)
    assert "event=teardown-error action=remove-container target=pg-id" in err
    assert password not in err
    assert password not in warning_text
    assert "postgresql://taskq:***@db.internal:5432/taskq" in err
    assert "postgresql://taskq:***@db.internal:5432/taskq" in warning_text


def test_the_sweep_reports_every_failed_listing_and_still_logs_its_counts(
    monkeypatch: MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A daemon that cannot answer one listing must not silence the sweep or abort
    the rest of it: each failed phase is reported on stderr and via RuntimeWarning,
    every phase still runs, and the zero-count summary emits no swept warning."""
    from docker.errors import DockerException

    client = _FakeSweepClient(
        [],
        [],
        [],
        container_list_error=DockerException("cannot list containers"),
        network_list_error=DockerException("cannot list networks"),
        volume_list_error=DockerException("cannot list volumes"),
    )
    monkeypatch.setattr(sc, "_docker_client", lambda: client)

    with pytest.warns(RuntimeWarning, match=r"event=teardown-error") as warned:
        sc.cleanup_stale_testcontainers()

    captured = capsys.readouterr()
    warning_messages = [str(item.message) for item in warned]
    for action in ("list-containers", "list-networks", "list-volumes"):
        expected = f"event=teardown-error action={action} target=sweep"
        assert expected in captured.err
        assert any(expected in msg for msg in warning_messages)
    assert not any("event=swept" in msg for msg in warning_messages)
    assert "event=swept containers=0 networks=0 volumes=0" in captured.out


def test_missing_resources_during_sweep_listing_are_not_reported(
    monkeypatch: MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A resource disappearing while the sweep lists it is still routine teardown."""
    from docker.errors import NotFound

    client = _FakeSweepClient(
        [],
        [],
        [],
        container_list_error=NotFound("containers disappeared"),
        network_list_error=NotFound("networks disappeared"),
        volume_list_error=NotFound("volumes disappeared"),
    )
    monkeypatch.setattr(sc, "_docker_client", lambda: client)

    with warnings.catch_warnings(record=True) as recorded:
        warnings.simplefilter("always")
        sc.cleanup_stale_testcontainers()

    captured = capsys.readouterr()
    assert recorded == []
    assert captured.err == ""
    assert "event=swept containers=0 networks=0 volumes=0" in captured.out


def test_container_disappearing_during_listing_does_not_strand_stale_siblings(
    monkeypatch: MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A vanished ID between stale siblings must not abort the remaining sweep."""
    dead_pid = _dead_pid()
    dead_owner = {
        sc.MANAGED_LABEL: "true",
        sc.CREATOR_PID_LABEL: str(dead_pid),
        sc.CONTROLLER_PID_LABEL: str(dead_pid),
    }
    stale_before = _FakeSweepContainer(container_id="stale-before-vanish", labels=dead_owner)
    stale_after = _FakeSweepContainer(container_id="stale-after-vanish", labels=dead_owner)
    live = _FakeSweepContainer(
        container_id="live-session",
        labels={sc.MANAGED_LABEL: "true", sc.CREATOR_PID_LABEL: str(os.getpid())},
        status="running",
    )
    stale_network = _FakeSweepNetwork(name=f"taskq-e2e-net-{dead_pid}")
    stale_volume = _FakeSweepVolume(
        name=f"{sc.VOLUME_NAME_PREFIX}pg-restart-{dead_pid}-abcd",
        labels=dead_owner,
    )
    client = _FakeSweepClient(
        [stale_before, stale_after, live],
        [stale_network],
        [stale_volume],
        # The daemon returned these IDs before the co-tenant disappeared.
        listed_container_ids=[
            "stale-before-vanish",
            "vanished-co-tenant",
            "stale-after-vanish",
            "live-session",
        ],
    )
    monkeypatch.setattr(sc, "_docker_client", lambda: client)

    with pytest.warns(RuntimeWarning, match=r"event=swept containers=2 networks=1 volumes=1"):
        sc.cleanup_stale_testcontainers()

    assert client.containers.list_calls == [{"all": True, "ignore_removed": True}]
    assert stale_before.remove_kwargs == {"force": True, "v": True}
    assert stale_after.remove_kwargs == {"force": True, "v": True}
    assert live.removed is False
    assert stale_network.removed is True
    assert stale_volume.remove_kwargs == {"force": True}
    captured = capsys.readouterr()
    assert "event=swept containers=2 networks=1 volumes=1" in captured.out
    assert "teardown-error" not in captured.err


def test_the_sweep_reports_a_refused_removal_and_keeps_going(
    monkeypatch: MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from docker.errors import APIError

    dead_owner = {sc.MANAGED_LABEL: "true", sc.CREATOR_PID_LABEL: str(_dead_pid())}
    refused = _FakeSweepContainer(
        name="refused", labels=dead_owner, remove_error=APIError("cannot remove refused")
    )
    stale = _FakeSweepContainer(name="stale", labels=dead_owner)
    monkeypatch.setattr(sc, "_docker_client", lambda: _FakeSweepClient([refused, stale], []))

    with pytest.warns(RuntimeWarning, match=r"\[TaskQ\] event=(?:teardown-error|swept)") as warned:
        sc.cleanup_stale_testcontainers()

    captured = capsys.readouterr()
    warning_messages = [str(item.message) for item in warned]
    assert stale.removed is True
    assert "event=teardown-error action=remove-container target=refused" in captured.err
    assert "event=swept containers=1 networks=0 volumes=0" in captured.out
    assert any(
        "event=teardown-error action=remove-container target=refused" in msg
        for msg in warning_messages
    )
    assert any("event=swept containers=1 networks=0 volumes=0" in msg for msg in warning_messages)


def test_failed_network_and_volume_removals_are_reported_without_stranding_siblings(
    monkeypatch: MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Each sweep phase isolates Docker and socket failures per resource."""
    from docker.errors import APIError

    dead_network = f"taskq-e2e-net-{_dead_pid()}"
    refused_network = _FakeSweepNetwork(
        name=dead_network, remove_error=APIError("network removal refused")
    )
    stale_network = _FakeSweepNetwork(name=f"taskq-e2e-net-{_dead_pid()}")
    dead_labels = {sc.MANAGED_LABEL: "true", sc.CREATOR_PID_LABEL: str(_dead_pid())}
    refused_volume = _FakeSweepVolume(
        name=f"{sc.VOLUME_NAME_PREFIX}pg-restart-{_dead_pid()}-refused",
        labels=dead_labels,
        remove_error=OSError(13, "volume permission denied"),
    )
    stale_volume = _FakeSweepVolume(
        name=f"{sc.VOLUME_NAME_PREFIX}pg-restart-{_dead_pid()}-stale",
        labels=dead_labels,
    )
    client = _FakeSweepClient([], [refused_network, stale_network], [refused_volume, stale_volume])
    monkeypatch.setattr(sc, "_docker_client", lambda: client)

    with pytest.warns(RuntimeWarning, match=r"\[TaskQ\] event=(?:teardown-error|swept)") as warned:
        sc.cleanup_stale_testcontainers()

    assert stale_network.removed is True
    assert stale_volume.removed is True
    captured = capsys.readouterr()
    warning_messages = [str(item.message) for item in warned]
    assert f"action=remove-network target={dead_network}" in captured.err
    assert f"action=remove-volume target={refused_volume.name}" in captured.err
    assert "volume permission denied" in captured.err
    assert "event=swept containers=0 networks=1 volumes=1" in captured.out
    assert any(f"action=remove-network target={dead_network}" in msg for msg in warning_messages)
    assert any(
        f"action=remove-volume target={refused_volume.name}" in msg for msg in warning_messages
    )
    assert any("event=swept containers=0 networks=1 volumes=1" in msg for msg in warning_messages)


def test_the_sweep_stays_silent_when_the_daemon_refuses_an_in_use_volume(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """The daemon's 409 refusal means a live fixture still mounts the volume: that is
    the refcount guard doing its job, not a sweep failure to wake anyone for."""
    in_use = _FakeSweepVolume(
        name=f"{sc.VOLUME_NAME_PREFIX}pg-restart-{_dead_pid()}-1234",
        labels={sc.MANAGED_LABEL: "true", sc.CREATOR_PID_LABEL: str(_dead_pid())},
        in_use=True,
    )

    with warnings.catch_warnings(record=True) as recorded:
        warnings.simplefilter("always")
        swept = sc.cleanup_stale_test_volumes(
            _FakeSweepClient([], [], [in_use]), datetime.now(tz=UTC)
        )

    assert swept == 0
    assert in_use.removed is False
    assert recorded == []
    assert capsys.readouterr().err == ""


def test_a_restart_fixture_reports_a_held_volume_and_removes_its_sibling(
    monkeypatch: MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """The fixture owns its volumes, so a 409 is reported without stranding the rest."""
    images = _FakeImages({"postgres:18-alpine": {"/var/lib/postgresql": {}, "/data": {}}})
    volumes = _FakeSweepVolumes([])
    monkeypatch.setattr(
        sc, "_docker_client", lambda: SimpleNamespace(images=images, volumes=volumes)
    )

    with (
        pytest.warns(RuntimeWarning, match=r"event=teardown-error action=remove-volume"),
        sc.persistent_test_volume(_FakeContainer("postgres:18-alpine"), purpose="held-volume"),
    ):
        held, removable = volumes.list()
        held.in_use = True

    assert held.removed is False
    assert removable.removed is True
    err = capsys.readouterr().err
    assert f"event=teardown-error action=remove-volume target={held.name}" in err
    assert "volume is in use" in err
    assert len(err.splitlines()) == 1


# ── Transactional startup rollback ─────────────────────────────────────────
#
# testcontainers assigns the wrapped container before starting it, so every
# failure after the first start orphans whatever is already up. These pins drive
# the real start_shared_services() over fake testcontainers classes whose start
# can fail at each step, and assert the daemon sees the rollback.


class _FakeStartableContainer:
    """A testcontainers container whose lifecycle a startup test can make fail.

    ``create_calls`` mirrors ``DockerContainer.start()``: the wrapped docker
    container is assigned before the start is attempted, so a failure part-way
    leaves it on the daemon exactly as the real class does.
    """

    def __init__(self, *, image: str, container_id: str, removal_log: list[str]) -> None:
        self.image = image
        self.container_id = container_id
        self.create_calls = 0
        self.started = False
        self.create_before_failing = True
        self.start_error: BaseException | None = None
        self.resolve_error: BaseException | None = None
        self.wrapped = _FakeSweepContainer(
            name=container_id,
            image=image,
            container_id=container_id,
            status="running",
            removal_log=removal_log,
        )

    def with_kwargs(self, **_kwargs: object) -> _FakeStartableContainer:
        return self

    def with_command(self, _command: str) -> _FakeStartableContainer:
        return self

    def start(self) -> _FakeStartableContainer:
        if self.create_before_failing:
            self.create_calls += 1
        if self.start_error is not None:
            raise self.start_error
        self.started = True
        return self

    def get_wrapped_container(self) -> _FakeSweepContainer:
        if self.create_calls == 0:
            from testcontainers.core.exceptions import ContainerStartException

            raise ContainerStartException("Container is not started")
        return self.wrapped

    def get_connection_url(self) -> str:
        if self.resolve_error is not None:
            raise self.resolve_error
        return "postgresql+psycopg2://taskq:taskq@127.0.0.1:5555/taskq"

    def get_container_host_ip(self) -> str:
        return "127.0.0.1"

    def get_exposed_port(self, _port: int) -> int:
        return 6666


class _StartupFakes:
    """The two containers ``start_shared_services()`` constructs, pre-built so a
    test can make either lifecycle step fail before the call."""

    def __init__(self) -> None:
        self.removals: list[str] = []
        self.postgres = _FakeStartableContainer(
            image=_PG_IMAGE, container_id="fresh-pg", removal_log=self.removals
        )
        self.redis = _FakeStartableContainer(
            image=_DRAGONFLY_IMAGE, container_id="fresh-redis", removal_log=self.removals
        )


@pytest.fixture
def startup_fakes(monkeypatch: MonkeyPatch) -> _StartupFakes:
    """Replace testcontainers' classes with the fakes above; the module imports
    them inside ``start_shared_services()``, so these attributes are what the real
    production path resolves."""
    postgres_module = pytest.importorskip("testcontainers.community.postgres")
    redis_module = pytest.importorskip("testcontainers.community.redis")
    fakes = _StartupFakes()
    monkeypatch.setattr(postgres_module, "PostgresContainer", lambda *_a, **_k: fakes.postgres)
    monkeypatch.setattr(redis_module, "RedisContainer", lambda *_a, **_k: fakes.redis)
    # Every image declares no data directory (so the tmpfs wiring stays out of the
    # way) and the daemon reports no memory budget.
    images = _FakeImages({})
    monkeypatch.setattr(sc, "_docker_client", lambda: SimpleNamespace(images=images, info=dict))
    monkeypatch.setattr(sc, "cleanup_stale_testcontainers", lambda: None)
    return fakes


def test_a_failed_postgres_start_removes_the_container_it_created(
    startup_fakes: _StartupFakes, capsys: pytest.CaptureFixture[str]
) -> None:
    """The first start is the commonest leak: the container exists on the daemon before
    it is ready, so a refused start must take it back off."""
    startup_fakes.postgres.start_error = RuntimeError("fresh-pg did not start")

    with pytest.raises(RuntimeError, match="fresh-pg did not start"):
        sc.start_shared_services()

    assert startup_fakes.removals == ["fresh-pg"]
    assert startup_fakes.postgres.wrapped.remove_kwargs == {"force": True, "v": True}
    assert startup_fakes.redis.started is False
    assert capsys.readouterr().err == ""


def test_failed_redis_data_directory_setup_removes_the_started_postgres(
    startup_fakes: _StartupFakes, monkeypatch: MonkeyPatch
) -> None:
    """Redis setup can fail after Postgres is running but before Redis is recorded."""
    from docker.errors import DockerException

    real_image_volume_paths = sc.image_volume_paths

    def fail_redis_image_inspection(image: str) -> tuple[str, ...]:
        if image == sc.DRAGONFLY_IMAGE:
            raise DockerException("cannot inspect the Dragonfly image")
        return real_image_volume_paths(image)

    monkeypatch.setattr(sc, "image_volume_paths", fail_redis_image_inspection)

    with pytest.raises(DockerException, match="cannot inspect the Dragonfly image"):
        sc.start_shared_services()

    assert startup_fakes.removals == ["fresh-pg"]
    assert startup_fakes.redis.started is False


def test_a_start_that_never_created_a_container_removes_nothing_and_says_nothing(
    startup_fakes: _StartupFakes, capsys: pytest.CaptureFixture[str]
) -> None:
    """A failure before the container exists (an unpullable image, a refused create)
    leaves nothing to remove; reporting it as a teardown failure would be noise."""
    startup_fakes.postgres.create_before_failing = False
    startup_fakes.postgres.start_error = RuntimeError("image pull failed")

    with pytest.raises(RuntimeError, match="image pull failed"):
        sc.start_shared_services()

    assert startup_fakes.removals == []
    assert capsys.readouterr().err == ""


def test_a_failed_redis_start_removes_both_containers_newest_first(
    startup_fakes: _StartupFakes,
) -> None:
    """The pair is torn down like nested ``finally`` blocks: the member started last
    goes first, so a container never loses the dependency it is still talking to."""
    startup_fakes.redis.start_error = RuntimeError("fresh-redis did not start")

    with pytest.raises(RuntimeError, match="fresh-redis did not start"):
        sc.start_shared_services()

    assert startup_fakes.removals == ["fresh-redis", "fresh-pg"]


def test_failed_post_start_resolution_removes_both_containers(
    startup_fakes: _StartupFakes,
) -> None:
    """Both containers are running by the time the URLs and ids are read; a failure
    there is the leak window furthest from the start call and the easiest to miss."""
    startup_fakes.postgres.resolve_error = RuntimeError("fresh-pg resolved no url")

    with pytest.raises(RuntimeError, match="fresh-pg resolved no url"):
        sc.start_shared_services()

    assert startup_fakes.removals == ["fresh-redis", "fresh-pg"]


def test_an_interrupted_start_still_rolls_back_and_propagates_the_interrupt(
    startup_fakes: _StartupFakes,
) -> None:
    """Ctrl-C during a container start is a ``BaseException``: catching only
    ``Exception`` is what orphans a pair on every interrupted run."""
    startup_fakes.redis.start_error = KeyboardInterrupt()

    with pytest.raises(KeyboardInterrupt):
        sc.start_shared_services()

    assert startup_fakes.removals == ["fresh-redis", "fresh-pg"]


def test_a_failed_rollback_is_reported_without_masking_the_primary_error(
    startup_fakes: _StartupFakes, capsys: pytest.CaptureFixture[str]
) -> None:
    """The caller must still see what actually broke; the secondary rollback failure
    is worth a stderr line and RuntimeWarning, never a replacement exception."""
    from docker.errors import APIError

    startup_fakes.postgres.start_error = RuntimeError("fresh-pg did not start")
    startup_fakes.postgres.wrapped.remove_error = APIError("cannot remove fresh-pg")

    with (
        pytest.warns(RuntimeWarning, match=r"event=teardown-error action=remove-container"),
        pytest.raises(RuntimeError, match="fresh-pg did not start"),
    ):
        sc.start_shared_services()

    err = capsys.readouterr().err
    assert f"event=teardown-error action=remove-container target={_PG_IMAGE}" in err
    assert "cannot remove fresh-pg" in err


def test_an_interrupted_rollback_preserves_the_start_error_and_removes_the_sibling(
    startup_fakes: _StartupFakes, capsys: pytest.CaptureFixture[str]
) -> None:
    """A second interrupt during undo must not replace the error being rolled back."""
    startup_fakes.redis.start_error = RuntimeError("fresh-redis did not start")
    startup_fakes.redis.wrapped.remove_error = KeyboardInterrupt()

    with (
        pytest.warns(
            RuntimeWarning,
            match=r"event=teardown-error action=remove-container .*error=KeyboardInterrupt",
        ),
        pytest.raises(RuntimeError, match="fresh-redis did not start"),
    ):
        sc.start_shared_services()

    assert startup_fakes.removals == ["fresh-redis", "fresh-pg"]
    err = capsys.readouterr().err
    assert "event=teardown-error action=remove-container" in err
    assert "error=KeyboardInterrupt" in err


# ── Transactional publish and claim rollback ───────────────────────────────
#
# A fresh pair is published in four steps under the invocation lock: claim the
# containers, write the state record, reset the Redis DB counter, announce the
# pair. A failure in any of them must leave no claim, no container, and no record
# behind - and must never announce a pair that was never durable.


def _fail_writes_to(file_name: str, monkeypatch: MonkeyPatch) -> None:
    """Make the atomic write of *file_name* fail the way a full disk does."""
    real_write_text = Path.write_text

    def failing_write_text(
        self: Path,
        data: str,
        encoding: str | None = None,
        errors: str | None = None,
        newline: str | None = None,
    ) -> int:
        if self.name == file_name:
            raise OSError(28, "No space left on device")
        return real_write_text(self, data, encoding=encoding, errors=errors, newline=newline)

    monkeypatch.setattr(Path, "write_text", failing_write_text)


def test_a_failed_initial_holder_claim_stops_the_fresh_pair_and_leaves_no_state(
    tmp_path: Path,
    pair_fakes: dict[str, list[object]],
    monkeypatch: MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A failure after the first durable publish step gets the same undo as later writes."""
    real_claim = sc.claim_container_holders

    def fail_after_claim(container_ids: Iterable[str], *, state_dir: Path) -> bool:
        real_claim(container_ids, state_dir=state_dir)
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(sc, "claim_container_holders", fail_after_claim)

    with (
        pytest.raises(OSError, match="No space left on device"),
        sc.shared_service_pair(tmp_path),
    ):
        pass

    assert pair_fakes["stop"] == [_fake_services()]
    assert _holders(tmp_path) == {}
    assert not (tmp_path / "taskq-test-services.json").exists()
    assert "event=pair-started" not in capsys.readouterr().out


@pytest.mark.parametrize(
    "failing_file",
    ["taskq-test-services.json.tmp", "taskq-test-services.redis-db.tmp"],
    ids=["state-record", "redis-db-counter"],
)
def test_a_failed_state_write_stops_the_fresh_pair_and_leaves_no_state(
    tmp_path: Path,
    pair_fakes: dict[str, list[object]],
    monkeypatch: MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    failing_file: str,
) -> None:
    """A failed publish leaves nothing behind: the containers are stopped, the holder
    claim is released, no state record exists, and no pair-started line was written.
    """
    _fail_writes_to(failing_file, monkeypatch)

    with (
        pytest.raises(OSError, match="No space left on device"),
        sc.shared_service_pair(tmp_path),
    ):
        pass

    assert pair_fakes["stop"] == [_fake_services()]
    assert _holders(tmp_path) == {}
    assert not (tmp_path / "taskq-test-services.json").exists()
    assert not (tmp_path / failing_file).exists()
    assert "event=pair-started" not in capsys.readouterr().out


def test_an_interrupted_pair_undo_preserves_the_publish_error_and_retains_the_record(
    tmp_path: Path,
    pair_fakes: dict[str, list[object]],
    monkeypatch: MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A secondary interrupt during pair removal neither replaces the publish
    failure nor drops the record of a pair whose containers may still be running:
    the next acquisition retries the removal instead of starting duplicates."""
    _fail_writes_to("taskq-test-services.redis-db.tmp", monkeypatch)

    def interrupted_stop(_info: sc.SharedServices) -> bool:
        raise KeyboardInterrupt

    monkeypatch.setattr(sc, "stop_shared_services", interrupted_stop)

    with (
        pytest.warns(
            RuntimeWarning,
            match=r"event=teardown-error action=remove-container .*error=KeyboardInterrupt",
        ),
        pytest.raises(OSError, match="No space left on device"),
        sc.shared_service_pair(tmp_path),
    ):
        pass

    assert _holders(tmp_path) == {}
    info_path = tmp_path / "taskq-test-services.json"
    assert json.loads(info_path.read_text())["pg_container_id"] == "fake-pg-id"
    err = capsys.readouterr().err
    assert "event=teardown-error action=remove-container" in err
    assert "error=KeyboardInterrupt" in err


def test_a_failed_publish_retains_the_record_when_the_fresh_pair_cannot_be_stopped(
    tmp_path: Path,
    pair_fakes: dict[str, list[object]],
    monkeypatch: MonkeyPatch,
) -> None:
    """A pair that survived its own rollback keeps its record: forgetting it would
    leave the containers running as unaccounted duplicates."""
    _fail_writes_to("taskq-test-services.redis-db.tmp", monkeypatch)
    monkeypatch.setattr(sc, "stop_shared_services", lambda info: False)

    with (
        pytest.raises(OSError, match="No space left on device"),
        sc.shared_service_pair(tmp_path),
    ):
        pass

    assert _holders(tmp_path) == {}
    info_path = tmp_path / "taskq-test-services.json"
    assert json.loads(info_path.read_text())["pg_container_id"] == "fake-pg-id"


def test_a_failed_acquire_rolls_back_while_the_invocation_lock_is_still_held(
    tmp_path: Path,
    pair_fakes: dict[str, list[object]],
    monkeypatch: MonkeyPatch,
) -> None:
    """The rollback must finish before the invocation lock opens: the moment the
    lock is free a sibling worker can enter, and a still-published record hands it
    a pair this call is about to stop under it."""
    import filelock

    seen_at_release: dict[str, object] = {}
    real_file_lock = filelock.FileLock

    @contextmanager
    def snapshot_pair_state_at_release(filename: str) -> Generator[filelock.FileLock, None, None]:
        try:
            with real_file_lock(filename) as lock:
                yield lock
        finally:
            if Path(filename).name == "taskq-test-services.lock":
                # The first state a sibling worker could observe once the lock opens.
                seen_at_release["record"] = (tmp_path / "taskq-test-services.json").exists()
                seen_at_release["holders"] = _holders(tmp_path)

    monkeypatch.setattr(filelock, "FileLock", snapshot_pair_state_at_release)
    _fail_writes_to("taskq-test-services.redis-db.tmp", monkeypatch)

    with (
        pytest.raises(OSError, match="No space left on device"),
        sc.shared_service_pair(tmp_path),
    ):
        pass

    assert seen_at_release == {"record": False, "holders": {}}


def test_a_pair_that_could_not_be_announced_is_still_rolled_back(
    tmp_path: Path,
    pair_fakes: dict[str, list[object]],
    monkeypatch: MonkeyPatch,
) -> None:
    """The announcement is last: a failure writing it leaves a claimed, recorded pair
    the caller never receives, so it is torn down rather than leaked."""

    def broken_log(*_args: object, **_kwargs: object) -> None:
        raise RuntimeError("stdout is closed")

    monkeypatch.setattr(sc, "_log_pair_event", broken_log)

    with pytest.raises(RuntimeError, match="stdout is closed"), sc.shared_service_pair(tmp_path):
        pass

    assert pair_fakes["stop"] == [_fake_services()]
    assert _holders(tmp_path) == {}
    assert not (tmp_path / "taskq-test-services.json").exists()


def test_a_failed_reuse_announcement_releases_the_holder_claim(
    tmp_path: Path, pair_fakes: dict[str, list[object]], monkeypatch: MonkeyPatch
) -> None:
    """A claim taken for a pair that is never handed back makes this worker look like
    a live holder of containers it does not use, so the pair is never torn down."""
    (tmp_path / "taskq-test-services.json").write_text(json.dumps(asdict(_fake_services())))

    def broken_log(*_args: object, **_kwargs: object) -> None:
        raise RuntimeError("stdout is closed")

    monkeypatch.setattr(sc, "_log_pair_event", broken_log)

    with pytest.raises(RuntimeError, match="stdout is closed"), sc.shared_service_pair(tmp_path):
        pass

    assert _holders(tmp_path) == {}
    # The pair belongs to whoever is still holding it; a failed acquire never removes it.
    assert pair_fakes["stop"] == []
    assert (tmp_path / "taskq-test-services.json").exists()


def test_a_reuse_claim_that_fails_after_its_registry_write_is_released(
    tmp_path: Path, pair_fakes: dict[str, list[object]], monkeypatch: MonkeyPatch
) -> None:
    """A lock-release failure cannot strand a claim for a pair the caller never got."""
    (tmp_path / "taskq-test-services.json").write_text(json.dumps(asdict(_fake_services())))
    real_registry = sc._holder_registry  # pyright: ignore[reportPrivateUsage]  # Why: the lock-exit failure is the external filesystem boundary under test.
    failed = False

    @contextmanager
    def fail_first_registry_exit(state_dir: Path) -> Generator[Path, None, None]:
        nonlocal failed
        with real_registry(state_dir) as path:
            yield path
        if not failed:
            failed = True
            raise OSError("holder lock release failed")

    monkeypatch.setattr(sc, "_holder_registry", fail_first_registry_exit)

    with (
        pytest.raises(OSError, match="holder lock release failed"),
        sc.shared_service_pair(tmp_path),
    ):
        pass

    assert _holders(tmp_path) == {}
    assert pair_fakes["stop"] == []
    assert (tmp_path / "taskq-test-services.json").exists()


def test_a_reuse_claim_that_fails_before_writing_preserves_the_outer_claim(
    tmp_path: Path, pair_fakes: dict[str, list[object]], monkeypatch: MonkeyPatch
) -> None:
    """A failed nested acquire must not release a fixture claim it never added."""
    with sc.shared_service_pair(tmp_path):
        with monkeypatch.context() as write_failure:
            _fail_writes_to("holders.json.tmp", write_failure)
            with (
                pytest.raises(OSError, match="No space left on device"),
                sc.shared_service_pair(tmp_path),
            ):
                pass

        assert _holders(tmp_path) == {
            "fake-pg-id": [os.getpid()],
            "fake-redis-id": [os.getpid()],
        }
        assert pair_fakes["stop"] == []

    assert pair_fakes["stop"] == [_fake_services()]


def _invocation_lock_exit_failure_once(
    real_file_lock: type[filelock.FileLock],
) -> Callable[[str], AbstractContextManager[filelock.FileLock]]:
    """Return a ``FileLock`` wrapper whose first invocation-lock exit raises.

    The inner lock exits before the injected ``OSError`` is raised, matching
    ``filelock`` releasing the OS lock before its Python exit cleanup fails.
    Only the first exit on ``taskq-test-services.lock`` fails so rollback can
    re-acquire the invocation lock cleanly.
    """
    failed = False

    @contextmanager
    def fail_pair_lock_exit(filename: str) -> Generator[filelock.FileLock, None, None]:
        nonlocal failed
        with real_file_lock(filename) as lock:
            yield lock
        if not failed and Path(filename).name == "taskq-test-services.lock":
            failed = True
            raise OSError("invocation lock release failed")

    return fail_pair_lock_exit


@pytest.mark.parametrize("reuse", [False, True], ids=["fresh-pair", "reused-pair"])
def test_an_invocation_lock_release_failure_rolls_back_the_acquisition(
    tmp_path: Path,
    pair_fakes: dict[str, list[object]],
    monkeypatch: MonkeyPatch,
    reuse: bool,
) -> None:
    """Releasing the invocation lock is part of acquisition, before the caller owns it."""
    import filelock

    info_path = tmp_path / "taskq-test-services.json"
    if reuse:
        info_path.write_text(json.dumps(asdict(_fake_services())))
    monkeypatch.setattr(filelock, "FileLock", _invocation_lock_exit_failure_once(filelock.FileLock))

    with (
        pytest.raises(OSError, match="invocation lock release failed"),
        sc.shared_service_pair(tmp_path),
    ):
        pass

    assert _holders(tmp_path) == {}
    assert pair_fakes["stop"] == ([] if reuse else [_fake_services()])
    assert info_path.exists() is reuse


def test_a_lock_release_failure_retains_the_record_when_the_pair_cannot_be_stopped(
    tmp_path: Path,
    pair_fakes: dict[str, list[object]],
    monkeypatch: MonkeyPatch,
) -> None:
    """The undo after a failed lock exit keeps the record of a pair it could not
    remove, and still surfaces the original lock failure."""
    import filelock

    monkeypatch.setattr(filelock, "FileLock", _invocation_lock_exit_failure_once(filelock.FileLock))
    monkeypatch.setattr(sc, "stop_shared_services", lambda info: False)

    with (
        pytest.raises(OSError, match="invocation lock release failed"),
        sc.shared_service_pair(tmp_path),
    ):
        pass

    info_path = tmp_path / "taskq-test-services.json"
    assert json.loads(info_path.read_text())["pg_container_id"] == "fake-pg-id"


def test_an_invocation_lock_release_failure_does_not_stop_a_pair_adopted_by_a_sibling(
    tmp_path: Path,
    pair_fakes: dict[str, list[object]],
    monkeypatch: MonkeyPatch,
) -> None:
    """Because filelock unlocks the OS lock before clearing its descriptor, a
    sibling can acquire the lock and adopt a freshly published pair before the
    first process's lock exit raises. The first process must release only its
    own claim and leave the adopted pair running."""
    import filelock

    info_path = tmp_path / "taskq-test-services.json"
    redis_db_path = tmp_path / "taskq-test-services.redis-db"
    real_file_lock = filelock.FileLock
    sibling_pid = os.getppid()
    adopted_by_sibling: list[sc.SharedServices] = []
    failed = False

    @contextmanager
    def adopt_then_fail_lock_exit(filename: str) -> Generator[filelock.FileLock, None, None]:
        nonlocal failed
        with real_file_lock(filename) as lock:
            yield lock
        if not failed and Path(filename).name == "taskq-test-services.lock":
            failed = True
            # The OS lock is now open: a sibling worker enters, claims, and adopts the pair.
            with monkeypatch.context() as sibling_env:
                sibling_env.setattr(os, "getpid", lambda: sibling_pid)
                adopted_by_sibling.append(
                    sc._acquire_pair(tmp_path, info_path=info_path, redis_db_path=redis_db_path)  # pyright: ignore[reportPrivateUsage]  # Why: drives the real sibling adoption path between OS unlock and lock-exit failure.
                )
            raise OSError("invocation lock release failed")

    monkeypatch.setattr(filelock, "FileLock", adopt_then_fail_lock_exit)

    with (
        pytest.raises(OSError, match="invocation lock release failed"),
        sc.shared_service_pair(tmp_path),
    ):
        pass

    assert adopted_by_sibling == [_fake_services()]
    assert pair_fakes["stop"] == []
    assert info_path.exists() is True
    assert _holders(tmp_path) == {
        "fake-pg-id": [sibling_pid],
        "fake-redis-id": [sibling_pid],
    }

    # Once the sibling itself exits, the pair is cleanly stopped and unlinked.
    with monkeypatch.context() as sibling_env:
        sibling_env.setattr(os, "getpid", lambda: sibling_pid)
        sc._release_pair(adopted_by_sibling[0], state_dir=tmp_path, info_path=info_path)  # pyright: ignore[reportPrivateUsage]  # Why: completes the sibling's lifecycle after adoption.

    assert pair_fakes["stop"] == [_fake_services()]
    assert _holders(tmp_path) == {}
    assert info_path.exists() is False


def test_failed_holder_release_at_pair_exit_preserves_primary_error_and_does_not_stop_pair(
    tmp_path: Path,
    pair_fakes: dict[str, list[object]],
    monkeypatch: MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A failing holder release during session teardown must neither replace the
    test body's primary exception nor assume this process was the last holder."""

    def broken_release(*_args: object, **_kwargs: object) -> bool:
        raise OSError(28, "No space left on device")

    with (
        pytest.warns(
            RuntimeWarning,
            match=r"event=teardown-error action=release-holders .*No space left on device",
        ),
        pytest.raises(RuntimeError, match="test body boom"),
        sc.shared_service_pair(tmp_path),
    ):
        monkeypatch.setattr(sc, "release_container_holders", broken_release)
        raise RuntimeError("test body boom")

    assert pair_fakes["stop"] == []
    assert (tmp_path / "taskq-test-services.json").exists()
    err = capsys.readouterr().err
    assert "event=teardown-error action=release-holders" in err
    assert "No space left on device" in err


def test_failed_lock_acquire_at_pair_exit_preserves_primary_error_and_does_not_stop_pair(
    tmp_path: Path,
    pair_fakes: dict[str, list[object]],
    monkeypatch: MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """An unavailable invocation lock during session exit is reported without
    masking the test failure or tearing down containers siblings may still hold."""
    import filelock

    @contextmanager
    def broken_lock(_filename: str) -> Generator[object, None, None]:
        raise OSError("invocation lock unavailable")
        yield

    with (
        pytest.warns(
            RuntimeWarning,
            match=r"event=teardown-error action=lock-pair .*invocation lock unavailable",
        ),
        pytest.raises(RuntimeError, match="test body boom"),
        sc.shared_service_pair(tmp_path),
    ):
        monkeypatch.setattr(filelock, "FileLock", broken_lock)
        raise RuntimeError("test body boom")

    assert pair_fakes["stop"] == []
    assert (tmp_path / "taskq-test-services.json").exists()
    err = capsys.readouterr().err
    assert "event=teardown-error action=lock-pair" in err
    assert "invocation lock unavailable" in err


def test_failed_state_unlink_at_pair_exit_preserves_primary_error_and_logs_stop(
    tmp_path: Path,
    pair_fakes: dict[str, list[object]],
    monkeypatch: MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """After holder release confirms last-holder status and containers are stopped,
    a failed state-file unlink must neither mask the primary exception nor skip the
    pair-stopped announcement."""
    real_unlink = Path.unlink

    def refuse_state_unlink(self: Path, *, missing_ok: bool = False) -> None:
        if self.name == "taskq-test-services.json":
            raise OSError(13, "state unlink refused")
        real_unlink(self, missing_ok=missing_ok)

    with (
        pytest.warns(
            RuntimeWarning,
            match=r"event=teardown-error action=unlink-state .*state unlink refused",
        ),
        pytest.raises(RuntimeError, match="test body boom"),
        sc.shared_service_pair(tmp_path),
    ):
        monkeypatch.setattr(Path, "unlink", refuse_state_unlink)
        raise RuntimeError("test body boom")

    assert pair_fakes["stop"] == [_fake_services()]
    captured = capsys.readouterr()
    assert "event=teardown-error action=unlink-state" in captured.err
    assert "event=pair-stopped" in captured.out


def test_an_unremoved_pair_at_exit_keeps_its_record_and_is_not_announced_as_stopped(
    tmp_path: Path,
    pair_fakes: dict[str, list[object]],
    monkeypatch: MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A pair whose containers survived the stop is not forgotten and not
    announced: the record stays for the next acquisition to retry, and no
    pair-stopped line claims a teardown that did not happen."""
    monkeypatch.setattr(sc, "stop_shared_services", lambda info: False)

    with sc.shared_service_pair(tmp_path):
        pass

    info_path = tmp_path / "taskq-test-services.json"
    assert json.loads(info_path.read_text())["pg_container_id"] == "fake-pg-id"
    assert "event=pair-stopped" not in capsys.readouterr().out


def test_failed_pair_stop_announcement_preserves_primary_error(
    tmp_path: Path,
    pair_fakes: dict[str, list[object]],
    monkeypatch: MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A closed stdout during pair-stopped logging must not replace a test failure."""

    def broken_log(*_args: object, **_kwargs: object) -> None:
        raise ValueError("stdout is closed")

    with (
        pytest.warns(
            RuntimeWarning,
            match=r"event=teardown-error action=log-pair-event .*stdout is closed",
        ),
        pytest.raises(RuntimeError, match="test body boom"),
        sc.shared_service_pair(tmp_path),
    ):
        monkeypatch.setattr(sc, "_log_pair_event", broken_log)
        raise RuntimeError("test body boom")

    assert pair_fakes["stop"] == [_fake_services()]
    assert not (tmp_path / "taskq-test-services.json").exists()
    assert "event=teardown-error action=log-pair-event" in capsys.readouterr().err


def test_a_half_dead_recorded_pair_unlinks_its_stale_record_before_starting_fresh(
    tmp_path: Path,
    pair_fakes: dict[str, list[object]],
    monkeypatch: MonkeyPatch,
) -> None:
    """If the fresh start after a half-dead pair fails, the stale state file is
    already gone, matching the recorded-pair-unheld branch."""
    recorded = _services_with_ids(
        pg_container_id="stale-pg-id", redis_container_id="stale-redis-id"
    )
    info_path = tmp_path / "taskq-test-services.json"
    info_path.write_text(json.dumps(asdict(recorded)))
    monkeypatch.setattr(sc, "container_running", lambda container_id: container_id == "stale-pg-id")

    def failing_start() -> sc.SharedServices:
        raise RuntimeError("fresh start failed")

    monkeypatch.setattr(sc, "start_shared_services", failing_start)

    with (
        pytest.raises(RuntimeError, match="fresh start failed"),
        sc.shared_service_pair(tmp_path),
    ):
        pass

    assert pair_fakes["stop"] == [recorded]
    assert not info_path.exists()


def test_a_half_dead_recorded_pair_takes_its_survivor_with_it(
    tmp_path: Path, pair_fakes: dict[str, list[object]], monkeypatch: MonkeyPatch
) -> None:
    """One member died, so the pair serves nobody: the still-running sibling is
    stopped with it instead of being adopted into a fresh pair."""
    recorded = _services_with_ids(
        pg_container_id="stale-pg-id", redis_container_id="stale-redis-id"
    )
    (tmp_path / "taskq-test-services.json").write_text(json.dumps(asdict(recorded)))
    monkeypatch.setattr(sc, "container_running", lambda container_id: container_id == "stale-pg-id")

    with sc.shared_service_pair(tmp_path) as services:
        assert services == _fake_services()

    assert pair_fakes["stop"] == [recorded, _fake_services()]


def test_a_half_dead_recorded_pair_a_live_worker_still_holds_is_left_alone(
    tmp_path: Path, pair_fakes: dict[str, list[object]], monkeypatch: MonkeyPatch
) -> None:
    """A sibling worker still holds the pair; removing the survivor under its feet is
    the concurrent-run kill the whole label and holder design exists to prevent."""
    recorded = _services_with_ids(
        pg_container_id="stale-pg-id", redis_container_id="stale-redis-id"
    )
    (tmp_path / "taskq-test-services.json").write_text(json.dumps(asdict(recorded)))
    sc.claim_container_holders(
        (recorded.pg_container_id, recorded.redis_container_id),
        state_dir=tmp_path,
        pid=os.getppid(),
    )
    monkeypatch.setattr(sc, "container_running", lambda container_id: container_id == "stale-pg-id")

    with sc.shared_service_pair(tmp_path) as services:
        assert services == _fake_services()

    assert pair_fakes["stop"] == [_fake_services()]


def test_a_half_dead_recorded_pair_that_cannot_be_stopped_fails_closed(
    tmp_path: Path,
    pair_fakes: dict[str, list[object]],
    monkeypatch: MonkeyPatch,
) -> None:
    """The last holder could not remove the survivor, so the acquire aborts before
    dropping the record or starting a duplicate pair, and preserves the record so
    the next acquisition still sees the containers it owns."""
    recorded = _services_with_ids(
        pg_container_id="stale-pg-id", redis_container_id="stale-redis-id"
    )
    info_path = tmp_path / "taskq-test-services.json"
    info_text = json.dumps(asdict(recorded))
    info_path.write_text(info_text)
    monkeypatch.setattr(sc, "container_running", lambda container_id: container_id == "stale-pg-id")
    monkeypatch.setattr(sc, "stop_shared_services", lambda info: False)

    with (
        pytest.raises(
            RuntimeError,
            match=r"could not remove the retired shared container pair pg=stale-pg-id",
        ),
        sc.shared_service_pair(tmp_path),
    ):
        pass

    assert pair_fakes["start"] == []
    assert info_path.read_text() == info_text
    assert _holders(tmp_path) == {}


def test_an_unheld_recorded_pair_that_cannot_be_stopped_fails_closed(
    tmp_path: Path,
    pair_fakes: dict[str, list[object]],
    monkeypatch: MonkeyPatch,
) -> None:
    """The running-but-unheld pair could not be removed, so the acquire aborts
    before dropping the record or starting a duplicate pair."""
    recorded = _fake_services()
    info_path = tmp_path / "taskq-test-services.json"
    info_text = json.dumps(asdict(recorded))
    info_path.write_text(info_text)
    monkeypatch.setattr(sc, "services_have_live_owner", lambda info: False)
    monkeypatch.setattr(sc, "stop_shared_services", lambda info: False)

    with (
        pytest.raises(
            RuntimeError,
            match=r"could not remove the retired shared container pair pg=fake-pg-id",
        ),
        sc.shared_service_pair(tmp_path),
    ):
        pass

    assert pair_fakes["start"] == []
    assert info_path.read_text() == info_text
    assert _holders(tmp_path) == {}


# ── Atomic state-file writes ───────────────────────────────────────────────


def test_a_successful_atomic_write_leaves_no_temporary_file(tmp_path: Path) -> None:
    """A successful write must leave no residue either: the temporary is renamed, not
    copied, so a reader never sees a partial state file."""
    assert sc.next_redis_logical_db(tmp_path) == 1
    assert sorted(p.name for p in tmp_path.iterdir() if p.suffix == ".tmp") == []


@pytest.mark.parametrize("failure", ["write", "replace"], ids=["torn-write", "failed-replace"])
def test_a_failed_atomic_write_cleans_up_its_temporary(
    tmp_path: Path, monkeypatch: MonkeyPatch, failure: str
) -> None:
    """A torn write or a failed rename must not leave a ``.tmp`` file behind: the next
    run's reader tolerates the target being absent, but a stale temporary beside it is
    pure residue on every subsequent failure."""
    if failure == "write":
        _fail_writes_to("taskq-test-services.redis-db.tmp", monkeypatch)
    else:

        def refuse_replace(_src: object, _dst: object) -> None:
            raise OSError(5, "Input/output error")

        patch_ns(monkeypatch, sc, "os", replace=refuse_replace)

    with pytest.raises(OSError):
        sc.next_redis_logical_db(tmp_path)

    assert not (tmp_path / "taskq-test-services.redis-db").exists()
    assert not (tmp_path / "taskq-test-services.redis-db.tmp").exists()


def test_a_failed_temporary_unlink_is_reported_without_masking_the_write_error(
    tmp_path: Path, monkeypatch: MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Residue that cannot be removed is visible; the original write failure still wins."""
    _fail_writes_to("taskq-test-services.redis-db.tmp", monkeypatch)
    real_unlink = Path.unlink

    def refuse_temporary_unlink(self: Path, *, missing_ok: bool = False) -> None:
        if self.name == "taskq-test-services.redis-db.tmp":
            raise OSError(13, "temporary file permission denied")
        real_unlink(self, missing_ok=missing_ok)

    monkeypatch.setattr(Path, "unlink", refuse_temporary_unlink)

    with (
        pytest.warns(
            RuntimeWarning,
            match=r"event=teardown-error action=unlink-temp .*temporary file permission denied",
        ),
        pytest.raises(OSError, match="No space left on device"),
    ):
        sc.next_redis_logical_db(tmp_path)

    err = capsys.readouterr().err
    assert "event=teardown-error action=unlink-temp" in err
    assert "temporary file permission denied" in err


# ── Behavioural canary: zero anonymous volumes on a real daemon ─────────────
#
# The unit pins above prove the wiring; this proves the outcome on real images,
# which is where the declared VOLUME path actually decides whether Docker creates
# an anonymous volume: Postgres 18 (``VOLUME /var/lib/postgresql``) and
# Dragonfly (``VOLUME /data``).


@pytest.mark.integration
@pytest.mark.parametrize(
    ("tmpfs_size", "tmpfs_wal_cap_mb"),
    [(None, 256), ("512m", 64)],
    ids=["default-size", "ram-constrained-size"],
)
def test_ephemeral_test_containers_run_without_any_docker_volume(
    monkeypatch: pytest.MonkeyPatch, tmpfs_size: str | None, tmpfs_wal_cap_mb: int
) -> None:
    """A container started through ``with_ephemeral_data`` mounts NO Docker volume
    (``Mounts=[]``: its data directory is tmpfs), so there is no anonymous volume
    for a teardown to orphan.

    This is the contract the AST-sniffing removal-checks could not prove: reading
    ``Config.Volumes`` off the image and mounting tmpfs there is the only thing that
    stops Docker materialising the anonymous volume, and ``Mounts`` is the daemon's
    own answer.

    Why the assertion stops there instead of also diffing the daemon's volume list:
    an anonymous volume carries no creator record (that is exactly why it is the
    unreclaimable leak class), so a global before/after census cannot attribute a
    new name to this container and turns red on any other process using the same
    daemon. ``Mounts`` plus ``Tmpfs`` covering every declared path IS the attributable
    statement: Docker creates the volume only for a declared path left uncovered.
    The removal side is pinned separately (``v=True`` at both teardown seams) and on
    a real container by the restart fixture below, whose volume name is ours alone.
    """
    sc.skip_test_without_docker()
    if tmpfs_size is None:
        monkeypatch.delenv(sc.TMPFS_SIZE_ENV_VAR, raising=False)
    else:
        monkeypatch.setenv(sc.TMPFS_SIZE_ENV_VAR, tmpfs_size)
    import asyncio

    import asyncpg
    import docker

    # The expected bound follows this host's real Docker VM, not a CI-machine
    # assumption that every daemon has at least 2 GiB.
    daemon_bytes = sc._docker_daemon_memory_bytes()  # pyright: ignore[reportPrivateUsage]  # Why: the integration expectation reads the same external boundary as the harness.
    daemon_wal_cap_mb = 512 if daemon_bytes is None else max(2, daemon_bytes // (8 * 1024**2))
    expected_max_wal_size = f"{min(tmpfs_wal_cap_mb, daemon_wal_cap_mb)}MB"
    info = sc.start_shared_services()
    try:
        client = docker.from_env()
        for image, container_id in (
            (sc._PG_IMAGE, info.pg_container_id),
            (sc.DRAGONFLY_IMAGE, info.redis_container_id),
        ):
            attrs = client.containers.get(container_id).attrs
            mounts = attrs.get("Mounts")
            assert mounts == [], (
                f"{image} mounted {mounts!r}: an ephemeral test container must "
                "mount no Docker volume at all (its data directory is tmpfs)"
            )
            host_config = attrs.get("HostConfig") or {}
            # The data directory really is RAM-backed, not merely unmounted: every
            # path the image declares as a VOLUME is a tmpfs mount.
            declared = set(sc.image_volume_paths(image))
            assert declared, f"{image} declares no VOLUME path for this pin"
            tmpfs = host_config.get("Tmpfs") or {}
            assert set(tmpfs) == declared
            for options in tmpfs.values():
                assert str(options).startswith("rw,"), options
                assert "size=" in str(options), options
            # Nothing else (a bind or named volume) can be attached either.
            assert not host_config.get("Binds")

        pg_host_config = client.containers.get(info.pg_container_id).attrs["HostConfig"]
        assert pg_host_config["ShmSize"] == 512 * 1024 * 1024

        async def _max_wal_size() -> str:
            conn = await asyncpg.connect(info.pg_dsn)
            try:
                return str(await conn.fetchval("SHOW max_wal_size"))
            finally:
                await conn.close()

        assert asyncio.run(_max_wal_size()) == expected_max_wal_size
    finally:
        sc.stop_shared_services(info)


@pytest.mark.integration
def test_a_restart_fixture_volume_keeps_its_data_across_a_container_restart() -> None:
    """The restart carve-out, end to end on a real container: the named volume IS the
    data directory, so a row written before ``docker stop`` is still there after
    ``start`` (tmpfs would come back empty), and the fixture removes the volume when
    it ends.

    This is the property the three restart/crash-recovery fixtures buy by not using
    tmpfs; the wiring that matters is testcontainers' bind mapping of a volume NAME,
    which only a real start proves.
    """
    sc.skip_test_without_docker()
    import asyncio

    import asyncpg
    from testcontainers.community.postgres import PostgresContainer

    from tests.conftest import free_host_port

    container = PostgresContainer(
        "postgres:18-alpine",
        username="taskq",
        password="taskq",
        dbname="taskq",
    ).with_kwargs(labels=sc.creator_labels())
    # A pinned host port survives stop/start; a Docker-assigned one is re-drawn.
    container.with_bind_ports(5432, free_host_port())

    async def _write(url: str) -> None:
        conn = await asyncpg.connect(url)
        try:
            await conn.execute("CREATE TABLE probe (x int)")
            await conn.execute("INSERT INTO probe VALUES (42)")
        finally:
            await conn.close()

    async def _read(url: str) -> int:
        for _attempt in range(60):
            try:
                conn = await asyncpg.connect(url)
            except (OSError, asyncpg.PostgresError):
                await asyncio.sleep(0.5)
                continue
            try:
                return int(await conn.fetchval("select x from probe"))
            finally:
                await conn.close()
        raise AssertionError("restarted Postgres never came back")

    with sc.persistent_test_volume(container, purpose="shared-containers-test"), container:
        url = container.get_connection_url().replace("postgresql+psycopg2://", "postgresql://")
        mounts = container.get_wrapped_container().attrs.get("Mounts") or []
        volume_names = [m["Name"] for m in mounts if m.get("Type") == "volume"]
        assert len(volume_names) == 1, mounts
        assert volume_names[0].startswith(f"{sc.VOLUME_NAME_PREFIX}shared-containers-test-")

        asyncio.run(_write(url))
        wrapped = container.get_wrapped_container()
        wrapped.stop()
        wrapped.start()
        assert asyncio.run(_read(url)) == 42

    # The fixture takes its volume with it; a leaked one would be swept, but only
    # after its owner pids die.
    import docker

    remaining = docker.from_env().volumes.list(filters={"name": volume_names[0]})
    assert [v.name for v in remaining] == []
