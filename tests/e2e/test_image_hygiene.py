"""Unit tests for the e2e tier's image-hygiene rules (no Docker needed).

The Docker I/O wrappers in :mod:`tests.e2e._image_hygiene` are exercised by
every e2e session (the sweeps run at ``e2e_network`` setup, the teardown by
``e2e_worker_image`` and ``test_example_image_spec``); these tests pin the
pure keep/remove decisions those wrappers rely on - the same split
``tests/test_shared_containers.py`` applies to
``taskq.testing._shared_containers``.

This module requests none of the shared infra fixtures, so the autouse
``clean_e2e_state`` guard in the e2e conftest early-yields without booting
any container.
"""

from __future__ import annotations

import os
import subprocess
import sys
from collections.abc import Callable
from datetime import UTC, datetime, timedelta

import pytest

from taskq.testing._shared_containers import _REPO_OWNED_IMAGE_PREFIXES, SWEEP_AGE_LIMIT

from ._image_hygiene import (
    E2E_IMAGE_PREFIXES,
    EXAMPLE_E2E_IMAGE_PREFIX,
    WORKER_IMAGE_PREFIX,
    example_e2e_image_target,
    should_sweep_stale_e2e_image,
    should_sweep_stale_wheel_cache_entry,
    should_sweep_stale_wheel_scratch_dir,
    worker_image_target,
)

pytestmark = [pytest.mark.e2e]

# Fixed clock: the decisions are pure functions of (repository/name, created,
# now), so a frozen now makes every age assertion exact.
_NOW = datetime(2026, 9, 3, 12, 0, 0, tzinfo=UTC)
_FRESH = timedelta(seconds=30)
_PAST_LIMIT = SWEEP_AGE_LIMIT + timedelta(hours=1)


def _dead_pid() -> int:
    """A pid that provably does not exist: spawn a trivial child and reap it
    (mirrors ``tests/test_shared_containers.py``'s helper)."""
    proc = subprocess.Popen(  # Why: fixed argv, project interpreter; spawns a provably-dead pid for liveness tests.
        [sys.executable, "-c", "pass"]
    )
    proc.wait(timeout=10)
    return proc.pid


def test_e2e_image_targets_keep_the_shared_sweep_prefixes() -> None:
    """Both pid-owned repository shapes MUST start with a prefix registered in
    ``taskq.testing._shared_containers._REPO_OWNED_IMAGE_PREFIXES`` so leftover
    containers stay sweepable alongside the image sweep and ``make clean-e2e``."""
    pid = os.getpid()
    assert set(E2E_IMAGE_PREFIXES) <= set(_REPO_OWNED_IMAGE_PREFIXES)
    for target, prefix in (
        (worker_image_target(pid), WORKER_IMAGE_PREFIX),
        (example_e2e_image_target(pid), EXAMPLE_E2E_IMAGE_PREFIX),
    ):
        assert target.startswith(prefix)
        assert target.startswith(_REPO_OWNED_IMAGE_PREFIXES)
        assert target.endswith(f"-r{pid}")
        # Valid Docker repository: no tag colon, no path separators.
        assert "/" not in target and ":" not in target


@pytest.mark.parametrize("target_fn", [worker_image_target, example_e2e_image_target])
def test_pid_owned_image_sweeps_iff_owner_dead(target_fn: Callable[[int], str]) -> None:
    """Dead owner pid -> remove; live owner pid -> keep. The pid suffix is the
    whole owner identity (the image twin of the stale-network sweep rule)."""
    dead = target_fn(_dead_pid())
    live = target_fn(os.getpid())
    assert should_sweep_stale_e2e_image(repository=dead, created=_NOW - _FRESH, now=_NOW) is True
    assert should_sweep_stale_e2e_image(repository=live, created=_NOW - _FRESH, now=_NOW) is False


@pytest.mark.parametrize("target_fn", [worker_image_target, example_e2e_image_target])
def test_pid_owned_image_age_backstop_beats_recycled_pid(
    target_fn: Callable[[int], str],
) -> None:
    """Over the 24 h age limit a pid-owned image is swept even if its pid
    number now belongs to an unrelated live process - pid recycling must not
    shield a stray forever (same backstop the container sweep carries)."""
    live_owner = target_fn(os.getpid())
    assert (
        should_sweep_stale_e2e_image(repository=live_owner, created=_NOW - _PAST_LIMIT, now=_NOW)
        is True
    )


def test_legacy_and_foreign_repositories_are_never_auto_swept() -> None:
    """The automatic sweep never touches legacy exact-name worker images (a
    concurrent checkout running pre-ownership code can still build into that
    name - ``make clean-e2e`` owns them), operator ``taskq-example`` tags, or
    any unrecognized name shape."""
    repositories = [
        WORKER_IMAGE_PREFIX,  # legacy, pre-pid-ownership
        EXAMPLE_E2E_IMAGE_PREFIX,  # missing pid suffix
        f"{WORKER_IMAGE_PREFIX}-r12x",  # suffix is not a pid
        f"{EXAMPLE_E2E_IMAGE_PREFIX}-r12x",  # suffix is not a pid
        f"{WORKER_IMAGE_PREFIX}-worker",  # other shape, still prefixed
        "taskq-example",  # operator compose image, never e2e-owned
        f"taskq-example-r{_dead_pid()}",  # missing -e2e segment
        "postgres",
        "",
    ]
    for repository in repositories:
        assert (
            should_sweep_stale_e2e_image(
                repository=repository, created=_NOW - _PAST_LIMIT, now=_NOW
            )
            is False
        ), repository


def test_wheel_scratch_dir_sweeps_iff_owner_dead_or_old() -> None:
    """``dist-e2e-<pid>`` scratch dirs follow the pid-owner rule, with the
    age backstop; the content-addressed wheel cache dir and any other name
    are not scratch dirs."""
    dead = f"dist-e2e-{_dead_pid()}"
    live = f"dist-e2e-{os.getpid()}"
    assert should_sweep_stale_wheel_scratch_dir(name=dead, created=_NOW - _FRESH, now=_NOW) is True
    assert should_sweep_stale_wheel_scratch_dir(name=live, created=_NOW - _FRESH, now=_NOW) is False
    assert (
        should_sweep_stale_wheel_scratch_dir(name=live, created=_NOW - _PAST_LIMIT, now=_NOW)
        is True
    )
    for name in ("dist-e2e-wheels", "dist-e2e-abc", "dist-e2e-", "dist", ""):
        assert (
            should_sweep_stale_wheel_scratch_dir(name=name, created=_NOW - _PAST_LIMIT, now=_NOW)
            is False
        ), name


def test_cached_wheel_entry_is_age_swept_only() -> None:
    """Cached wheel entries carry no owner identity - identical content is
    legitimately reusable by any live session - so only the age backstop
    applies."""
    assert should_sweep_stale_wheel_cache_entry(created=_NOW - _FRESH, now=_NOW) is False
    assert should_sweep_stale_wheel_cache_entry(created=_NOW - SWEEP_AGE_LIMIT, now=_NOW) is False
    assert should_sweep_stale_wheel_cache_entry(created=_NOW - _PAST_LIMIT, now=_NOW) is True
