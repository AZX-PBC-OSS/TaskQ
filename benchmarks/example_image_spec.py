"""Build the examples Compose stack's image via containerspec.

The examples Compose stack (``examples/docker-compose.yml``) builds its image
from the repository root with ``examples/Dockerfile`` — a build TaskQ's
compose E2E (``tests/test_compose_stack_e2e.py``) and every local
``cd examples && docker compose up`` pay. Expressed as a containerspec
``ImageSpec``, the image is content-hashed: the tag pins the spec's content
(``taskq-example:sha-<16 hex>``), so a rebuild after a no-op change is
skipped entirely — even when BuildKit's layer cache is gone (pruned, or a
fresh CI runner), because the image itself is the cache key.

Measured 2026-09: true-cold
build is ~9 s slower via the spec (staging + digest + ``--pull``), the
repeated-run path drops from ~2.4-5.5 s (warm ``docker compose build``) to
~1.2 s (tag-exists skip), and after a builder-cache eviction from ~36 s to
the same ~1.2 s. The spec mirrors ``examples/Dockerfile``'s base image,
system-interpreter binding, pinned ``uv``, locked ``--no-dev`` sync, ``pip``
and cache removal, and non-root ``taskq`` runtime user, while using
containerspec's own staged-context, BuildKit pip-cache, and fixed-UID
``user()``/``chown()`` layers (functionally equivalent rather than byte-equal).

Usage (the compose file picks the image up via ``TASKQ_EXAMPLE_IMAGE``)::

    export TASKQ_EXAMPLE_IMAGE="$(uv run --no-sync python benchmarks/example_image_spec.py)"
    export TASKQ_EXAMPLE_PULL_POLICY=missing
    docker compose -f examples/docker-compose.yml up -d   # no --build: reuses the hashed image

``--print-tag`` prints the tag without building (pure Python, no Docker).

The build context is staged, not used in place: containerspec hashes the
copy layer's source path string and its bytes, so the staging directory must
be stable across runs (a per-run temp path would re-mint the hash and pay a
full rebuild every run — the same lesson ``tests/e2e/conftest.py``'s wheel
cache learned). Staging also replicates the root ``.dockerignore``'s
root-anchored semantics (Docker's dockerignore is not gitignore: a bare
``__pycache__`` excludes only the root-level dir, nested ones stay in the
context — verified against this daemon's build), keeping the staged build
context aligned with ``docker build -f examples/Dockerfile .``.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import fnmatch
import hashlib
import os
import re
import shutil
import sys
import tempfile
from collections.abc import Iterable
from pathlib import Path
from typing import TYPE_CHECKING, Final

if TYPE_CHECKING:
    from containerspec import ImageSpec

_REPO_ROOT = Path(__file__).resolve().parents[1]

#: Repository name for the content-hashed image.
IMAGE_REPOSITORY = "taskq-example"

#: Stable staging root outside the repository (the staged context is a full
#: copy of it — inside the repo it would feed the next context walk into
#: itself).
_CONTEXT_CACHE_ROOT = Path.home() / ".cache" / "taskq" / "docker-contexts"

#: Maximum number of staged content-addressed context directories retained
#: under ``_CONTEXT_CACHE_ROOT / "example"`` (the active digest plus at most
#: two recent siblings).
MAX_RETAINED_CONTEXTS: Final[int] = 3

#: Pattern matching content-addressed staged context directory names (16-hex).
_STAGED_DIGEST_RE: Final[re.Pattern[str]] = re.compile(r"^[0-9a-f]{16}$")


def _dockerignore_patterns(repo_root: Path) -> list[str]:
    """Non-comment patterns from the root .dockerignore, in file order."""
    patterns: list[str] = []
    for line in (repo_root / ".dockerignore").read_text().splitlines():
        stripped = line.strip()
        if stripped and not stripped.startswith("#"):
            patterns.append(stripped)
    return patterns


def _context_entries(repo_root: Path) -> list[tuple[str, Path]]:
    """Walk ``repo_root`` the way ``docker build`` assembles its context.

    Root-anchored pattern match (``fnmatch`` on the repo-relative path), with
    an excluded directory pruning its whole subtree — Docker re-includes
    nothing under an excluded dir.
    """
    patterns = _dockerignore_patterns(repo_root)
    excluded_prefixes: list[str] = []

    def excluded(rel: str) -> bool:
        if any(fnmatch.fnmatchcase(rel, pat) for pat in patterns):
            return True
        return any(rel.startswith(prefix) for prefix in excluded_prefixes)

    entries: list[tuple[str, Path]] = []
    for path in sorted(repo_root.rglob("*")):
        rel = path.relative_to(repo_root).as_posix()
        if excluded(rel):
            if path.is_dir():
                excluded_prefixes.append(rel + "/")
            continue
        entries.append((rel, path))
    return entries


def _context_digest(repo_root: Path) -> str:
    """16-hex digest of the context's paths + file bytes (cache-busts on any
    content change; recomputed every call so a source edit is never stale)."""
    digest = hashlib.sha256()
    for rel, path in _context_entries(repo_root):
        if not path.is_file():
            continue
        digest.update(rel.encode())
        digest.update(path.read_bytes())
    return digest.hexdigest()[:16]


def stale_staged_contexts(
    entries: Iterable[tuple[str, float]],
    *,
    keep_digest: str,
    max_retained: int = MAX_RETAINED_CONTEXTS,
) -> list[str]:
    """Return staged digest directory names to prune beyond *max_retained*.

    Only 16-hex digest directories other than *keep_digest* are candidates;
    unrelated files, directories, and in-flight staging scratch directories
    are ignored. Keeps *keep_digest* plus the most recently touched siblings
    up to *max_retained* total entries.
    """
    sibling_cap = max(max_retained - 1, 0)
    candidates = [
        (name, mtime)
        for name, mtime in entries
        if name != keep_digest and _STAGED_DIGEST_RE.fullmatch(name) is not None
    ]
    candidates.sort(key=lambda item: (item[1], item[0]), reverse=True)
    return [name for name, _mtime in candidates[sibling_cap:]]


def prune_staged_contexts(
    example_cache_dir: Path,
    *,
    keep_digest: str,
    max_retained: int = MAX_RETAINED_CONTEXTS,
) -> int:
    """Best-effort retention sweep over staged context sibling directories.

    Tolerates concurrent removals (``FileNotFoundError``) and logs real
    deletion failures to ``sys.stderr`` (keeping stdout reserved for the
    image tag). Returns the number of directories actually removed.
    """
    if not example_cache_dir.is_dir():
        return 0
    try:
        children = list(example_cache_dir.iterdir())
    except OSError:
        return 0
    entries: list[tuple[str, float]] = []
    for child in children:
        try:
            if not child.is_dir() or _STAGED_DIGEST_RE.fullmatch(child.name) is None:
                continue
            entries.append((child.name, child.stat().st_mtime))
        except OSError:
            continue
    removed = 0
    for name in stale_staged_contexts(entries, keep_digest=keep_digest, max_retained=max_retained):
        stale_dir = example_cache_dir / name
        try:
            shutil.rmtree(stale_dir)
        except FileNotFoundError:
            continue
        except OSError as exc:
            print(
                f"[TaskQ] event=example-context-prune-failed path={stale_dir} error={exc!r}",
                file=sys.stderr,
            )
            continue
        removed += 1
    return removed


def stage_context(repo_root: Path = _REPO_ROOT, cache_root: Path = _CONTEXT_CACHE_ROOT) -> Path:
    """Stage the build context at a stable, content-addressed path.

    The digest is recomputed on every call (so an edited source always mints
    a new staging entry and never serves stale bytes); the copy itself is
    reused when that entry already exists, which is what keeps the spec's
    content hash — and therefore the image tag — stable across runs. Stale
    sibling digest directories beyond :data:`MAX_RETAINED_CONTEXTS` are
    pruned best-effort after staging or reuse so the cache stays bounded.
    """
    digest = _context_digest(repo_root)
    target = cache_root / "example" / digest
    if target.exists():
        with contextlib.suppress(OSError):
            os.utime(target, None)
        prune_staged_contexts(target.parent, keep_digest=digest)
        return target
    # The scratch dir must share the target's filesystem for the atomic
    # os.replace (a /tmp scratch is cross-device when the cache lives in $home).
    target.parent.mkdir(parents=True, exist_ok=True)
    scratch = Path(tempfile.mkdtemp(prefix="taskq-example-ctx-", dir=target.parent))
    last_exc: OSError | None = None
    try:
        ctx = scratch / "ctx"
        for rel, path in _context_entries(repo_root):
            dest = ctx / rel
            if path.is_dir():
                dest.mkdir(parents=True, exist_ok=True)
            elif path.is_symlink():
                dest.parent.mkdir(parents=True, exist_ok=True)
                os.symlink(os.readlink(path), dest)
            else:
                dest.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(path, dest, follow_symlinks=False)
        try:
            os.replace(ctx, target)  # atomic on one filesystem
            scratch.rmdir()
        except OSError as exc:
            # Either lost a concurrent race (target now exists) or hit a real
            # filesystem/permission error (re-raised below with cause chained).
            last_exc = exc
    finally:
        shutil.rmtree(scratch, ignore_errors=True)
    if not target.exists():
        raise RuntimeError(f"failed to stage build context at {target}") from last_exc
    prune_staged_contexts(target.parent, keep_digest=digest)
    return target


def example_image_spec(repo_root: Path = _REPO_ROOT) -> ImageSpec:
    """``examples/Dockerfile`` expressed as an ``ImageSpec`` chain.

    Mirrors ``examples/Dockerfile``: ``python:3.14-slim-trixie`` base,
    ``UV_PYTHON_PREFERENCE=only-system`` + ``UV_PYTHON=3.14`` system-interpreter
    binding (independent of the repository's ``.python-version``), pinned
    ``uv==0.13.10``, locked ``--no-dev`` sync with the ``fastapi`` and ``redis``
    extras, uv cache and ``pip`` removal, and a non-root ``taskq`` runtime user.

    Layer structure differs mechanically from ``examples/Dockerfile`` (staged
    copy context, BuildKit pip cache mount, and ``containerspec``'s fixed-UID
    ``user()``/``chown()`` layers instead of ``groupadd --system``), so the two
    builds are functionally equivalent rather than byte-equal.
    """
    from containerspec import ImageSpec

    context = stage_context(repo_root)
    return (
        ImageSpec.from_registry("python:3.14-slim-trixie", pin_digest=False)
        .env({"UV_PYTHON_PREFERENCE": "only-system", "UV_PYTHON": "3.14"})
        .pip_install("uv==0.13.10")
        .workdir("/app")
        .copy(str(context), "/app")
        .run_commands(
            "uv sync --locked --no-dev --extra fastapi --extra redis && rm -rf /root/.cache/uv",
            "pip uninstall --no-cache-dir -y pip",
        )
        .user(uid=1000, gid=1000, name="taskq")
        .chown("/app")
    )


def build_example_image(repo_root: Path = _REPO_ROOT) -> str:
    """Build (or reuse by content hash) the examples image; return its tag."""
    from containerspec import DockerTarget

    spec = example_image_spec(repo_root)
    built = asyncio.run(spec.build(DockerTarget(IMAGE_REPOSITORY)))
    return built.tag


def print_tag(repo_root: Path = _REPO_ROOT) -> str:
    """The content-hashed tag, daemonless (pure hashing, no build)."""
    return example_image_spec(repo_root).tag(IMAGE_REPOSITORY)


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Build the examples compose image via containerspec."
    )
    parser.add_argument(
        "--print-tag",
        action="store_true",
        help="print the content-hashed tag without building (no Docker needed)",
    )
    args = parser.parse_args()
    tag = print_tag() if args.print_tag else build_example_image()
    print(tag)
    return 0


if __name__ == "__main__":
    sys.exit(main())
