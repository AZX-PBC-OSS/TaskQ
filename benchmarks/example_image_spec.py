"""Build the examples Compose stack's image via containerspec.

The examples Compose stack (``examples/docker-compose.yml``) builds its image
from the repository root with ``examples/Dockerfile`` — a build TaskQ's
compose E2E (``tests/test_compose_stack_e2e.py``) and every local
``cd examples && docker compose up`` pay. Expressed as a containerspec
``ImageSpec``, the image is content-hashed: the tag pins the spec's content
(``taskq-example:sha-<16 hex>``), so a rebuild after a no-op change is
skipped entirely — even when BuildKit's layer cache is gone (pruned, or a
fresh CI runner), because the image itself is the cache key.

The spec mirrors ``examples/Dockerfile``'s base image, system-interpreter
binding, pinned ``uv``, locked ``--no-dev`` sync, ``pip`` and cache removal,
and non-root ``taskq`` runtime user, while using containerspec's own
``.dockerignore``-aware COPY staging and fixed-UID ``user()``/``chown()``
layers (functionally equivalent rather than byte-equal). The root
``.dockerignore`` is loaded with ``containerspec.load_dockerignore`` and
handed to the copy layer, so ignored local artifacts never enter the build
context or the content hash.

Usage (the compose file picks the image up via ``TASKQ_EXAMPLE_IMAGE``)::

    export TASKQ_EXAMPLE_IMAGE="$(uv run --no-sync python benchmarks/example_image_spec.py)"
    export TASKQ_EXAMPLE_PULL_POLICY=missing
    docker compose -f examples/docker-compose.yml up -d   # no --build: reuses the hashed image

``--print-tag`` prints the tag without building (pure Python, no Docker).
"""

from __future__ import annotations

import argparse
import asyncio
import sys
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from containerspec import ImageSpec

_REPO_ROOT = Path(__file__).resolve().parents[1]

#: Repository name for the content-hashed image.
IMAGE_REPOSITORY = "taskq-example"


def example_image_spec(repo_root: Path = _REPO_ROOT) -> ImageSpec:
    """``examples/Dockerfile`` expressed as an ``ImageSpec`` chain.

    Mirrors ``examples/Dockerfile``: ``python:3.14-slim-trixie`` base,
    ``UV_PYTHON_PREFERENCE=only-system`` + ``UV_PYTHON=3.14`` system-interpreter
    binding (independent of the repository's ``.python-version``), pinned
    ``uv==0.13.10``, locked ``--no-dev`` sync with the ``fastapi`` and ``redis``
    extras, uv cache and ``pip`` removal, and a hardened non-root ``taskq``
    runtime user (no home directory created, ``/app`` recorded as its home,
    ``/usr/sbin/nologin`` login shell).

    The copy layer covers *repo_root* and filters it with the root
    ``.dockerignore``, matching what ``docker build -f examples/Dockerfile .``
    sees. containerspec hashes the copied content (not the host path), so the
    same tree in two checkouts shares one content hash and image tag.

    Layer structure differs mechanically from ``examples/Dockerfile`` (staged
    copy context, BuildKit pip cache mount, and ``containerspec``'s fixed-UID
    ``user()``/``chown()`` layers instead of ``groupadd --system``), so the two
    builds are functionally equivalent rather than byte-equal.
    """
    from containerspec import ImageSpec, load_dockerignore

    return (
        ImageSpec.from_registry("python:3.14-slim-trixie", pin_digest=False)  # noqa: S604  # Why: ``shell=`` in user() below is a login-shell path, not a subprocess shell.
        .env({"UV_PYTHON_PREFERENCE": "only-system", "UV_PYTHON": "3.14"})
        .pip_install("uv==0.13.10")
        .workdir("/app")
        .copy(
            str(repo_root),
            "/app",
            ignore=load_dockerignore(repo_root / ".dockerignore"),
        )
        .run_commands(
            "uv sync --locked --no-dev --extra fastapi --extra redis && rm -rf /root/.cache/uv",
            "pip uninstall --no-cache-dir -y pip",
        )
        .user(
            uid=1000,
            gid=1000,
            name="taskq",
            create_home=False,
            home="/app",
            shell="/usr/sbin/nologin",
        )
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
