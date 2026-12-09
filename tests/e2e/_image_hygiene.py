"""Worker-image hygiene for the e2e tier: pid-owned naming, sweeps, teardown.

``e2e_worker_image`` (conftest) builds one worker image per session via
containerspec under a PID-OWNED repository name (``taskq-e2e-worker-r<pid>``
for worker tests, ``taskq-example-e2e-r<pid>`` for the example-image
contract), so this session's tag is exclusively its own. That is what makes
``remove_e2e_image`` safe to call blind in teardown: it removes exactly this
run's image and nothing any other run owns. Both repositories begin with an
entry in ``taskq.testing._shared_containers._REPO_OWNED_IMAGE_PREFIXES``, so
leftover containers remain sweep candidates.

Session start sweeps crashed runs' leftovers, mirroring the stale-network
sweep's rule: the pid suffix IS the owner identity, dead owner ⇒ remove, with
the shared 24 h age backstop against pid recycling.

The wheel the image installs is built into a short-lived OS tempdir that
disappears as soon as the build returns, so a normal run writes no
``dist-e2e-*`` artifact into the repository at all. Older runs left
``dist-e2e-wheels/`` and dead-owner ``dist-e2e-<pid>/`` directories behind;
``clean_e2e_strays()`` (``make clean-e2e``) still removes them, together with
legacy ``taskq-e2e-worker:sha-*`` images that record no owner pid.

Import purity: the docker SDK is imported inside the functions that use it,
matching ``taskq.testing._shared_containers``' boundary rule. The Docker I/O
wrappers are best-effort by design - a Docker hiccup must never fail a test
session - while the keep/remove decisions are pure and unit-tested in
``test_image_hygiene.py`` (the same split ``tests/test_shared_containers.py``
applies to ``taskq.testing._shared_containers``).
"""

from __future__ import annotations

import re
import shutil
import warnings
from datetime import UTC, datetime
from pathlib import Path

from taskq.testing._shared_containers import (
    SWEEP_AGE_LIMIT,
    _created_or_now,
    cleanup_stale_testcontainers,
    pid_alive,
)

__all__ = [
    "E2E_IMAGE_PREFIXES",
    "EXAMPLE_E2E_IMAGE_PREFIX",
    "WORKER_IMAGE_PREFIX",
    "clean_e2e_strays",
    "example_e2e_image_target",
    "remove_e2e_image",
    "should_remove_legacy_wheel_scratch_dir",
    "should_sweep_stale_e2e_image",
    "sweep_stale_e2e_images",
    "worker_image_target",
]

_REPO_ROOT = Path(__file__).resolve().parents[2]

# Every e2e image repository starts with one of these prefixes. They are also
# the entries taskq.testing._shared_containers._REPO_OWNED_IMAGE_PREFIXES uses
# to treat e2e containers as sweep candidates - a property pinned by
# test_image_hygiene.py (target helpers keep these prefixes).
WORKER_IMAGE_PREFIX = "taskq-e2e-worker"
EXAMPLE_E2E_IMAGE_PREFIX = "taskq-example-e2e"
E2E_IMAGE_PREFIXES: tuple[str, ...] = (WORKER_IMAGE_PREFIX, EXAMPLE_E2E_IMAGE_PREFIX)

# Pre-upgrade wheel cache: one content-addressed subdir per wheel digest.
# Nothing writes it any more (the wheel now lives in a short-lived OS
# tempdir), so ``clean_e2e_strays`` removes it wholesale for developers who
# ran an older checkout.
LEGACY_WHEEL_CACHE_DIR = _REPO_ROOT / "dist-e2e-wheels"

_PID_OWNED_REPOSITORY_RE = re.compile(
    rf"^(?:{'|'.join(re.escape(prefix) for prefix in E2E_IMAGE_PREFIXES)})-r(\d+)$"
)
_LEGACY_WHEEL_SCRATCH_DIR_RE = re.compile(r"^dist-e2e-(\d+)$")


def worker_image_target(pid: int) -> str:
    """The pid-owned DockerTarget repository name for one test process.

    Pid ownership is what lets teardown remove this session's image blind:
    the tag is this process's alone (conftest builds under
    ``worker_image_target(os.getpid())``), while the shared prefix keeps the
    image's containers sweepable and the content hash (host-path-independent
    since containerspec 0.3.1) keeps BuildKit's layer cache warm across runs.
    """
    return f"{WORKER_IMAGE_PREFIX}-r{pid}"


def example_e2e_image_target(pid: int) -> str:
    """The pid-owned DockerTarget repository name for example-image e2e tests."""
    return f"{EXAMPLE_E2E_IMAGE_PREFIX}-r{pid}"


def should_sweep_stale_e2e_image(*, repository: str, created: datetime, now: datetime) -> bool:
    """Keep/remove decision for one e2e-image repository - the image twin of
    ``taskq.testing._shared_containers.should_sweep_stale_network``: the pid
    suffix IS the owner identity, so sweep iff that pid is dead, with the
    24 h age backstop against pid recycling.

    Covers both pid-owned worker repositories (``taskq-e2e-worker-r<pid>``)
    and pid-owned example-image e2e repositories (``taskq-example-e2e-r<pid>``).
    Legacy exact-name repositories and any other name shape are never
    auto-swept: a legacy name records no owner, and a concurrent checkout
    running pre-ownership code can still be building into it -
    ``make clean-e2e`` owns those instead.
    """
    match = _PID_OWNED_REPOSITORY_RE.fullmatch(repository)
    if match is None:
        return False
    return (not pid_alive(int(match.group(1)))) or (now - created > SWEEP_AGE_LIMIT)


def should_remove_legacy_wheel_scratch_dir(*, name: str, created: datetime, now: datetime) -> bool:
    """Keep/remove decision for one legacy wheel scratch dir
    (``dist-e2e-<pid>`` - the pre-upgrade ``uv build --out-dir`` of a run's
    wheel build).

    Same rule as :func:`should_sweep_stale_e2e_image`: the pid suffix is the
    owner identity; remove iff dead, with the age backstop. The current wheel
    build writes into a short-lived OS tempdir, so only ``clean_e2e_strays``
    consults this, for directories older checkouts left behind. The legacy
    wheel cache and any non-``dist-e2e-<pid>`` name are never matched.
    """
    match = _LEGACY_WHEEL_SCRATCH_DIR_RE.fullmatch(name)
    if match is None:
        return False
    return (not pid_alive(int(match.group(1)))) or (now - created > SWEEP_AGE_LIMIT)


# ── Docker I/O wrappers (best-effort: never raise) ─────────────────────────


def _e2e_image_entries() -> list[tuple[str, datetime]] | None:
    """``(tag, created)`` for every image whose repository starts with one of
    :data:`E2E_IMAGE_PREFIXES`, or ``None`` when Docker cannot list them.

    One listing call for both the automatic sweep and the manual clean; the
    created timestamp parses through the shared sweep's tolerant
    ``_created_or_now`` (Docker emits RFC 3339 with nanosecond precision,
    and a missing/unparseable value reads as *now* - age 0 keeps, which
    is the fail-safe direction for removal).
    """
    import docker
    from docker.errors import DockerException

    try:
        images = docker.from_env().images.list()
    except DockerException:
        return None
    now = datetime.now(tz=UTC)
    entries: list[tuple[str, datetime]] = []
    for image in images:
        try:
            created = _created_or_now(image.attrs, now)
            entries.extend(
                (tag, created)
                for tag in image.tags
                if tag.rsplit(":", 1)[0].startswith(E2E_IMAGE_PREFIXES)
            )
        except DockerException:
            continue
    return entries


def sweep_stale_e2e_images() -> int:
    """Session-start sweep: remove pid-owned e2e images whose owner pid is
    dead (crashed runs' leftovers). Never raises; per-image Docker errors
    (e.g. an image a leftover container still references) skip that image
    for a later sweep. Returns how many were removed.
    """
    import docker
    from docker.errors import DockerException

    try:
        client = docker.from_env()
    except DockerException:
        return 0
    now = datetime.now(tz=UTC)
    swept = 0
    for tag, created in _e2e_image_entries() or []:
        if not should_sweep_stale_e2e_image(
            repository=tag.rsplit(":", 1)[0], created=created, now=now
        ):
            continue
        try:
            # Non-force on purpose: refuses (and defers to a later sweep)
            # while any container - even a stopped leftover - references it.
            client.images.remove(tag)
            swept += 1
        except DockerException:
            continue
    return swept


def remove_e2e_image(tag: str) -> bool:
    """Teardown removal of exactly this session's pid-owned e2e image tag.

    Safe to call blind: the pid-owned repository name guarantees no other
    session can hold this tag (see :func:`worker_image_target` and
    :func:`example_e2e_image_target`). Non-force, so an image some leftover
    container still references is refused rather than ripped out - it then
    falls to the next session-start sweep. Best-effort: a failure emits a
    :class:`RuntimeWarning`, never raised.
    """
    import docker
    from docker.errors import DockerException

    try:
        docker.from_env().images.remove(tag)
    except DockerException as exc:
        warnings.warn(
            f"[TaskQ] event=e2e-image-removal-failed tag={tag} error={exc!r}",
            RuntimeWarning,
            stacklevel=2,
        )
        return False
    return True


def _mtime_as_datetime(path: Path) -> datetime:
    """The path's mtime as an aware datetime - the age input for the
    filesystem decision rules."""
    return datetime.fromtimestamp(path.stat().st_mtime, tz=UTC)


# ── Manual cleanup (make clean-e2e) ────────────────────────────────────────


def clean_e2e_strays() -> bool:
    """The ``make clean-e2e`` body: remove e2e Docker strays (containers,
    networks, and images, including crashed runs' leftovers) and legacy
    pre-upgrade repo-root ``dist-e2e-*`` wheel directories. Unlike the
    session-start image sweep this is user-invoked and verbose - one line per
    decision. Returns False when the manual image/directory pass records an
    inspection or removal failure; deliberately kept live-owner resources are
    not failures.

    Removes, in order:

    1. Stale test containers + pid-suffixed networks - the standard sweep
       every e2e run starts with (:func:`cleanup_stale_testcontainers`).
    2. Images this tier built: pid-owned worker (``taskq-e2e-worker-r<pid>``)
       and example-image (``taskq-example-e2e-r<pid>``) repositories whose
       owner pid is dead (including crashed runs' leftovers), plus legacy
       ``taskq-e2e-worker:sha-*`` images from pre-ownership runs (no owner is
       recorded in those names, so the automatic sweep must leave them; here
       they are unambiguously this tier's strays). Removal is non-force: any
       image a container still references is refused and reported, never ripped
       out.
    3. Legacy pre-upgrade repo-root wheel cache (``dist-e2e-wheels/``)
       wholesale - nothing writes it any more, and a manual clean wants the
       space back.
    4. Legacy pre-upgrade repo-root dead-owner wheel scratch dirs
       (``dist-e2e-<pid>/``).

    Current wheel builds use short-lived OS tempdirs cleaned up when the build
    returns and left to the OS temp reaper if a process is hard-killed
    (``SIGKILL``); this command does not sweep OS temp directories.

    Resources whose owner pid is alive - a concurrently running e2e session -
    are skipped and reported, never removed; an artifact is removed only when
    its owner pid is dead or it is older than the shared 24 h age backstop (no
    e2e session outlives it).
    """
    import docker
    from docker.errors import DockerException

    cleanup_stale_testcontainers()

    failures = 0
    try:
        client = docker.from_env()
    except DockerException as exc:
        print(f"[TaskQ] clean-e2e: docker unavailable ({exc!r}) - image pass failed")
        client = None
        failures += 1
    now = datetime.now(tz=UTC)

    removed = 0
    kept = 0
    if client is not None:
        image_entries = _e2e_image_entries()
        if image_entries is None:
            print("[TaskQ] clean-e2e: could not list images - image pass failed")
            failures += 1
            image_entries = []
        for tag, created in image_entries:
            repository = tag.rsplit(":", 1)[0]
            if _PID_OWNED_REPOSITORY_RE.fullmatch(repository):
                if not should_sweep_stale_e2e_image(
                    repository=repository, created=created, now=now
                ):
                    print(f"[TaskQ] clean-e2e: keeping image {tag} (owner pid alive)")
                    kept += 1
                    continue
            elif repository != WORKER_IMAGE_PREFIX:
                print(f"[TaskQ] clean-e2e: keeping image {tag} (unrecognized name)")
                kept += 1
                continue
            try:
                client.images.remove(tag)
                print(f"[TaskQ] clean-e2e: removed image {tag}")
                removed += 1
            except DockerException as exc:
                print(f"[TaskQ] clean-e2e: could not remove {tag} ({exc!r})")
                failures += 1

    legacy_wheels_removed = False
    if LEGACY_WHEEL_CACHE_DIR.is_dir():
        try:
            shutil.rmtree(LEGACY_WHEEL_CACHE_DIR)
        except OSError as exc:
            print(
                f"[TaskQ] clean-e2e: could not remove legacy wheel cache "
                f"{LEGACY_WHEEL_CACHE_DIR.name}/ ({exc!r})"
            )
            failures += 1
        else:
            legacy_wheels_removed = True
            print(f"[TaskQ] clean-e2e: removed legacy wheel cache {LEGACY_WHEEL_CACHE_DIR.name}/")

    scratch = 0
    scratch_kept = 0
    for path in _REPO_ROOT.glob("dist-e2e-*"):
        if path == LEGACY_WHEEL_CACHE_DIR or not path.is_dir():
            continue
        try:
            stale = should_remove_legacy_wheel_scratch_dir(
                name=path.name, created=_mtime_as_datetime(path), now=now
            )
        except OSError as exc:
            print(f"[TaskQ] clean-e2e: could not inspect scratch dir {path.name}/ ({exc!r})")
            failures += 1
            continue
        if stale:
            try:
                shutil.rmtree(path)
            except OSError as exc:
                print(f"[TaskQ] clean-e2e: could not remove scratch dir {path.name}/ ({exc!r})")
                failures += 1
                continue
            print(f"[TaskQ] clean-e2e: removed legacy scratch dir {path.name}/")
            scratch += 1
        else:
            print(f"[TaskQ] clean-e2e: keeping scratch dir {path.name}/")
            scratch_kept += 1

    print(
        "[TaskQ] clean-e2e: done "
        f"images_removed={removed} images_kept={kept} failures={failures} "
        f"legacy_wheel_cache_removed={legacy_wheels_removed} "
        f"legacy_scratch_dirs_removed={scratch} legacy_scratch_dirs_kept={scratch_kept}"
    )
    return failures == 0
