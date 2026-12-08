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
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from collections.abc import Iterator, Mapping
from dataclasses import asdict
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import pytest
import yaml

from taskq.testing import _shared_containers as sc

if TYPE_CHECKING:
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
    """One invocation's registry contents, dead holders already pruned."""
    return sc._read_holders(state_dir / "holders.json")  # pyright: ignore[reportPrivateUsage]  # Why: the on-disk registry shape is the contract under test.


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
    labels = {sc.CREATOR_PID_LABEL: str(os.getpid()), sc.CONTROLLER_PID_LABEL: str(os.getppid())}
    assert _decide(labels=labels) is False


def test_a_container_with_a_dead_creator_but_a_live_controller_is_kept() -> None:
    """The xdist case the second label exists for: the creating worker can exit
    before sibling workers finish, so a dead creator pid alone must not condemn
    containers still in use."""
    labels = {sc.CREATOR_PID_LABEL: str(_dead_pid()), sc.CONTROLLER_PID_LABEL: str(os.getpid())}
    assert _decide(labels=labels) is False


def test_a_container_with_a_live_creator_but_a_dead_controller_is_kept() -> None:
    labels = {sc.CREATOR_PID_LABEL: str(os.getpid()), sc.CONTROLLER_PID_LABEL: str(_dead_pid())}
    assert _decide(labels=labels) is False


def test_a_container_is_swept_once_every_labeled_owner_is_dead() -> None:
    labels = {
        sc.MANAGED_LABEL: "true",
        sc.CREATOR_PID_LABEL: str(_dead_pid()),
        sc.CONTROLLER_PID_LABEL: str(_dead_pid()),
    }
    assert _decide(labels=labels) is True


def test_an_ancient_labeled_container_with_a_live_owner_is_kept() -> None:
    """Owner liveness is evaluated BEFORE the age backstop: a soak or a long-running
    local session legitimately owns containers older than 24h, and removing them
    kills a live run. The backstop therefore only reaches containers whose pid
    signals are absent (rule 4); a recycled pid shielding a dead run's leftover is
    the accepted cost of never killing a live one."""
    labels = {sc.CREATOR_PID_LABEL: str(os.getpid())}
    assert _decide(labels=labels, created=_NOW - sc.SWEEP_AGE_LIMIT - timedelta(seconds=1)) is False


def test_a_labeled_container_exactly_at_the_age_limit_with_a_live_owner_is_kept() -> None:
    labels = {sc.CREATOR_PID_LABEL: str(os.getpid())}
    assert _decide(labels=labels, created=_NOW - sc.SWEEP_AGE_LIMIT) is False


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
    """A created container (not running) carrying a foreign-shaped owner key
    whose pid is alive is kept: the label arm decides, not the default arm."""
    assert (
        _decide(running=False, labels={"otherproject.test.creator-pid": str(os.getpid())}) is False
    )


def test_a_created_container_with_a_dotted_owner_key_and_a_live_pid_is_kept() -> None:
    """The suffix shape honors whatever precedes ``.test.``: a created container
    (not running) labeled ``com.example.test.creator-pid`` with a LIVE pid is
    kept by the label arm — were the label missed, the default arm would sweep
    the non-running container despite the live owner."""
    assert (
        _decide(
            running=False,
            labels={"com.example.test.creator-pid": str(os.getpid())},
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


def _fake_services() -> sc.SharedServices:
    return sc.SharedServices(
        pg_dsn="postgresql://taskq:taskq@127.0.0.1:5555/taskq",
        pg_container_id="fake-pg-id",
        redis_host="127.0.0.1",
        redis_port=6666,
        redis_container_id="fake-redis-id",
    )


@pytest.fixture
def pair_fakes(monkeypatch: MonkeyPatch) -> dict[str, list[object]]:
    """Replace every Docker-touching helper the pair context manager calls, and
    record the calls so assertions can inspect the lifecycle decisions."""
    calls: dict[str, list[object]] = {"start": [], "stop": [], "running": [], "live_owner": []}

    def fake_start() -> sc.SharedServices:
        calls["start"].append(None)
        return _fake_services()

    def fake_stop(info: sc.SharedServices) -> None:
        calls["stop"].append(info)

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


def test_a_corrupt_holder_registry_is_tolerated(
    tmp_path: Path, pair_fakes: dict[str, list[object]]
) -> None:
    """A torn or hand-mangled registry must never break suite startup: it reads as
    "nothing is held", so this acquire becomes the sole reference and teardown still
    removes the pair (worst case a lingered pair the next run's sweep clears)."""
    (tmp_path / "holders.json").write_text("{not json")
    with sc.shared_service_pair(tmp_path):
        assert _holders(tmp_path)["fake-pg-id"] == [os.getpid()]
    assert pair_fakes["stop"] == [_fake_services()]
    assert _holders(tmp_path) == {}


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
    """A RUNNING unlabeled worker container (pre-label code) keeps the rule-5
    semantics: left alone until the 24h backstop, never killed on a guess."""
    assert _decide(image="taskq-e2e-worker:sha-4f2a91c0b7", running=True) is False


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
        self.removed = False
        self.remove_kwargs: dict[str, object] = {}

    def remove(
        self, *, force: bool = False, v: bool = False
    ) -> None:  # Why: mirrors the docker-sdk signature the sweep calls.
        self.removed = True
        self.remove_kwargs = {"force": force, "v": v}


class _FakeSweepNetwork:
    def __init__(
        self,
        *,
        name: str,
        created: datetime | None = None,
    ) -> None:
        # Real clock, for the same reason as _FakeSweepContainer above.
        created = datetime.now(UTC) - timedelta(hours=1) if created is None else created
        self.name = name
        self.attrs = {"Created": created.isoformat()}
        self.removed = False

    def remove(self) -> None:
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
    ) -> None:
        # Real clock, for the same reason as _FakeSweepContainer above.
        created = datetime.now(UTC) - timedelta(hours=1) if created is None else created
        self.name = name
        # No ``labels`` shortcut: docker-py's ``Volume`` model exposes labels only
        # through ``attrs``, so a fake with one would let production read an
        # attribute the real object does not have (and pass).
        self.attrs = {"Name": name, "Labels": labels or {}, "CreatedAt": created.isoformat()}
        self.in_use = in_use
        self.removed = False
        self.remove_kwargs: dict[str, object] = {}

    def remove(self, *, force: bool = False) -> None:
        if self.in_use:
            from docker.errors import APIError

            raise APIError(f"remove {self.name}: volume is in use")
        self.removed = True
        self.remove_kwargs = {"force": force}


class _FakeSweepVolumes:
    def __init__(self, volumes: list[_FakeSweepVolume]) -> None:
        self._volumes = volumes
        self.created: list[str] = []

    def list(self) -> list[_FakeSweepVolume]:
        return self._volumes

    def get(self, name: str) -> _FakeSweepVolume:
        for volume in self._volumes:
            if volume.name == name:
                return volume
        raise KeyError(name)

    def create(self, *, name: str, labels: Mapping[str, str]) -> _FakeSweepVolume:
        volume = _FakeSweepVolume(name=name, labels=labels)
        self._volumes.append(volume)
        self.created.append(name)
        return volume


class _FakeSweepContainers:
    def __init__(self, containers: list[_FakeSweepContainer]) -> None:
        self._containers = containers

    def list(
        self, *, all: bool = True
    ) -> list[_FakeSweepContainer]:  # Why: mirrors the docker-sdk keyword the sweep passes.
        return self._containers

    def get(self, container_id: str) -> _FakeSweepContainer:
        for container in self._containers:
            if container.id == container_id:
                return container
        raise KeyError(container_id)


class _FakeSweepNetworks:
    def __init__(self, networks: list[_FakeSweepNetwork]) -> None:
        self._networks = networks

    def list(self) -> list[_FakeSweepNetwork]:
        return self._networks


class _FakeSweepClient:
    def __init__(
        self,
        containers: list[_FakeSweepContainer],
        networks: list[_FakeSweepNetwork],
        volumes: list[_FakeSweepVolume] | None = None,
    ) -> None:
        self.containers = _FakeSweepContainers(containers)
        self.networks = _FakeSweepNetworks(networks)
        self.volumes = _FakeSweepVolumes(volumes or [])


def test_sweep_removes_stale_containers_and_networks_and_logs_counts(
    monkeypatch: MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """The Docker-I/O sweep removes exactly the stale container and the stale
    e2e network (keeping live/foreign ones) and logs one ``[TaskQ]`` line with
    the counts."""
    stale_container = _FakeSweepContainer(
        labels={
            sc.MANAGED_LABEL: "true",
            sc.CREATOR_PID_LABEL: str(_dead_pid()),
            sc.CONTROLLER_PID_LABEL: str(_dead_pid()),
        }
    )
    live_container = _FakeSweepContainer(
        labels={sc.CREATOR_PID_LABEL: str(os.getpid())}, status="running"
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

    sc.cleanup_stale_testcontainers()

    assert stale_container.removed is True
    assert live_container.removed is False
    assert foreign_container.removed is False
    assert stale_network.removed is True
    assert live_network.removed is False
    assert foreign_network.removed is False
    out = capsys.readouterr().out
    assert "event=swept containers=1 networks=1" in out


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

    sc.stop_shared_services(
        sc.SharedServices(
            pg_dsn="postgresql://taskq:taskq@127.0.0.1:5432/taskq",
            pg_container_id="pg-id",
            redis_host="127.0.0.1",
            redis_port=6379,
            redis_container_id="redis-id",
        )
    )

    assert pg.remove_kwargs == {"force": True, "v": True}
    assert redis.remove_kwargs == {"force": True, "v": True}


def test_sweep_leaves_everything_when_nothing_is_stale_but_still_logs(
    monkeypatch: MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A clean daemon still logs the zero-count sweep line - the line's
    presence is the evidence the sweep RAN (its absence means a Docker error
    short-circuited it)."""
    client = _FakeSweepClient(
        [_FakeSweepContainer(labels={sc.CREATOR_PID_LABEL: str(os.getpid())}, status="running")],
        [_FakeSweepNetwork(name=f"taskq-e2e-net-{os.getpid()}")],
    )
    monkeypatch.setattr(sc, "_docker_client", lambda: client)

    sc.cleanup_stale_testcontainers()

    assert "event=swept containers=0 networks=0" in capsys.readouterr().out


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
    monkeypatch.setattr(sc, "stop_shared_services", lambda info: stopped.append(info))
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


def test_a_test_volume_with_a_live_owner_is_kept_however_old_it_is() -> None:
    """Liveness before age, as for containers: a multi-day soak owns its volumes."""
    labels = {sc.MANAGED_LABEL: "true", sc.CREATOR_PID_LABEL: str(os.getpid())}
    assert _decide_volume(labels=labels, created=_NOW - sc.SWEEP_AGE_LIMIT * 2) is False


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


def test_volume_sweep_removes_only_this_suites_dead_volumes() -> None:
    """The I/O arm: dead-owned swept, live/foreign/anonymous kept, and an in-use
    volume tolerated (Docker's own refusal is the reference-count guard)."""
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


def test_the_sweep_log_line_reports_volumes_too(
    monkeypatch: MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """One line reports what the whole sweep removed, volumes included: the line's
    presence is the evidence the sweep ran, its counts the evidence of what it saw."""
    dead_volume = _FakeSweepVolume(
        name=f"{sc.VOLUME_NAME_PREFIX}pg-restart-{_dead_pid()}-abcd",
        labels={sc.MANAGED_LABEL: "true", sc.CREATOR_PID_LABEL: str(_dead_pid())},
    )
    monkeypatch.setattr(sc, "_docker_client", lambda: _FakeSweepClient([], [], [dead_volume]))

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


# ── Behavioural canary: zero anonymous volumes on a real daemon ─────────────
#
# The unit pins above prove the wiring; this proves the outcome on real images,
# which is where the declared VOLUME path actually decides whether Docker creates
# an anonymous volume. Both images are the ones the ticket names: Postgres 18
# (``VOLUME /var/lib/postgresql``) and Dragonfly (``VOLUME /data``).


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
