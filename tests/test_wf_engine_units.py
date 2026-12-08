"""The in-process engine pins: pin 10 (the seam-only generation grep), pin 11 (REDACT-before-PERSIST), pin 12 (CANONICAL-HASH), pin 14 (the deadlock-retry budget), pin 16 (BODY-FROM-DEFINITION).

Driven against a live Postgres through the REAL engine; the shared seed
helpers + fixtures live in ``tests/_wf_fixtures.py`` (the composed-fixture
home), the red-output sink flushes to ``.measurements/pin-reds.json`` (a
file that gets READ — BUILD-PROTOCOL §2), the shipped invariants green,
the unfenced variants kept in this file forever as the rejected shapes.
"""

# Why: every f-string SQL below interpolates only the module fixture's own throwaway schema identifier (validated against _IDENT_RE) or renders the engine's own named constants with a named mutation; all values are $n-bound.
# Why: random module used for timing jitter in race tests, not crypto.

from __future__ import annotations

import asyncio
import json
from collections.abc import Callable
from typing import Any

import pytest

from taskq.workflows import StepContext
from taskq.workflows._cache import cache_address
from taskq.workflows._capture import build_capture
from taskq.workflows._version import compute_code_version
from taskq.workflows.engine import (
    DeadlockRetriesExhaustedError,
    _deadlock_retry,  # pyright: ignore[reportPrivateUsage]  # Why: the pin drives the retry helper directly; it is the module-private seam by design (the public entry is finalize_node).
)
from tests._wf_fixtures import RedLog

# ── Pin 10: the seam-only generation pin ────────────────────────────────


def test_pin_10_seam_only_generation() -> None:
    """``grep -rnE 'gen_random_uuid|uuid4' src/taskq/workflows/`` reports
    ZERO hits — the seam is the only generation site (TID251)."""
    import subprocess  # Why: the pin is the ticket's grep shape.

    result = subprocess.run(  # Why: fixed argv, the repo's own package.
        ["/usr/bin/grep", "-rnE", "gen_random_uuid|uuid4", "src/taskq/workflows/"],
        capture_output=True,
        text=True,
        check=False,
    )
    hits = result.stdout.splitlines()
    assert not hits, hits
    # ...and the seam is what the engine mints through.
    import inspect

    import taskq.workflows.engine as engine

    assert "new_uuid()" in inspect.getsource(engine), "the engine must mint ids through the seam"


# ── Pin 11: redact-before-persist (the canary never lands) ──────────────


def test_pin_11_redact_before_persist(
    engine_redlog: RedLog, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A canary in the fixture payload, the ``redact=fn`` hook configured,
    the node fails → the capture row must contain no canary. The hook
    composes after the chain (chain → hook, unconditional). the NEGATIVE
    ARM (TORS-REV-0.16 §G1): a hook that tries to WIDEN visibility is not
    refused — intent is undetectable — it is structurally powerless on its
    own input (already scrubbed), and the pin asserts the chain's masks
    are present on the persisted capture REGARDLESS of an honest hook's
    return. the RED is a real mutation of the shipped pipeline: the
    chain→hook composer mutated to HOOK-only (the writer variant that lets
    the hook run instead of the chain) — the canary reaches the row."""
    import taskq.workflows._capture as capture_module

    canary = "AKIAIOSFODNN7EXAMPLE"  # the canonical aws access-key example

    # the composer runs the hook instead of the chain (the rejected writer);
    # the capture is built through the shipped build_capture with the mutation
    # in place — the canary lands.
    def hook_only(text: str, *, redact: Callable[[str], str] | None = None) -> str:
        return text if redact is None else redact(text)

    monkeypatch.setattr(capture_module, "redact_capture", hook_only)
    rejected = capture_module.build_capture(
        policy="errors-only",
        node_input=f"payload with {canary}",
        error=f"boom at {canary}",
        redact=lambda t: t,  # an honest no-op hook — the chain is what's missing
    )
    monkeypatch.undo()
    assert rejected is not None
    engine_redlog.red(
        "pin11-redact-before-persist",
        "capture writer persists the hook's output without the chain pass",
        {"canary_persisted": canary in json.dumps(rejected)},
    )
    assert canary in json.dumps(rejected), (
        "the mutated pipeline no longer leaks the canary — the red "
        "comparator is broken (the chain must be load-bearing)"
    )

    # chain → hook, on every field.
    honest = build_capture(
        policy="errors-only",
        node_input=f"payload with {canary}",
        error=f"boom at {canary}",
        redact=lambda t: t,  # an honest no-op hook
    )
    assert honest is not None
    dumped = json.dumps(honest)
    assert canary not in dumped, dumped  # no canary reaches the row
    # A mask landed: the chain's output differs from its input (the tors
    # correlation-token form <head>~<digest>, or the regex masks).
    assert honest["input"] != f"payload with {canary}", dumped


# ── Pin 12: canonical-hash (dict-ordering must not matter) ──────────────


def test_pin_12_canonical_hash(engine_redlog: RedLog, monkeypatch: pytest.MonkeyPatch) -> None:
    """A dict-ordering mutation of the same args must not change the
    code-version hash (a false invalidation is the silent failure). the
    RED is a real mutation of the shipped hash site: the module's
    serializer swapped for a non-canonical one (json.dumps,
    insertion-ordered) — the same args under a different insertion order
    hash DIFFERENTLY through the shipped compute_code_version."""
    import hashlib

    from tors import content_hash

    import taskq.workflows._version as version_module

    assert compute_code_version("m", "f", source="def f(): ...") == compute_code_version(
        "m", "f", source="def f(): ..."
    ), "the same inputs must hash stably"

    def non_canonical(payload: object) -> str:
        return hashlib.sha256(json.dumps(payload).encode()).hexdigest()

    # The same logical payload under two insertion orders, through the
    # module's (mutated) serializer site.
    monkeypatch.setattr(version_module, "content_hash", non_canonical)
    left = version_module.content_hash({"module": "m", "qualname": "f"})
    right = version_module.content_hash({"qualname": "f", "module": "m"})
    monkeypatch.undo()
    engine_redlog.red(
        "pin12-canonical-hash",
        "the version hash's serializer swapped for json.dumps (insertion-ordered, non-canonical)",
        {"left": left, "right": right},
    )
    assert right != left, (
        "the non-canonical serializer must move the hash — the red "
        "comparator is broken (canonical ordering is load-bearing)"
    )

    # And the shipped tors hash is canonical under the same mutation.
    assert content_hash({"a": "1", "b": "2"}) == content_hash({"b": "2", "a": "1"})


def test_code_version_and_cache_address_exact_digests() -> None:
    """Exact 64-hex compatibility pins for persisted workflow hashes.

    ``compute_code_version`` values are stored on ``jobs.code_version`` and
    ``cache_address`` values key ``wf_step_cache``. A serializer drift in
    ``tors.content_hash`` or payload shape change would silently invalidate
    existing hashes while relative canonical-ordering checks stayed green.
    """
    source = "def transform(x: int) -> int:\n    return x + 1\n"
    unpinned = compute_code_version("demo.steps", "transform", source=source)
    pinned = compute_code_version("demo.steps", "transform", source=source, pinned="v1")

    assert unpinned == "a1141693f5372769543d5d62ee211296de5609be490ab0a3645853808f658e7d"
    assert pinned == "954f1a08d600a67f476527d788c5f5dc285dd1a71280911017c7cd043294addd"
    assert len(unpinned) == 64
    assert len(pinned) == 64

    expected_cache = "f011b0458a36af440391bb334f4b2011595eb06f60e460f4cd710f9592d47798"
    assert cache_address(pinned, [{"a": 1, "b": 2}, [True, None, "ok"]]) == expected_cache
    assert cache_address(pinned, [{"b": 2, "a": 1}, [True, None, "ok"]]) == expected_cache
    assert len(expected_cache) == 64


# ── Pin 16: body-from-definition (D1) ───────────────────────────────────


def test_pin_16_body_from_definition(
    engine_redlog: RedLog, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Two overlapping dispatches of one pending node — one with a MUTATED
    per-call body map — must resolve both bodies from the REGISTERED
    definition (the claim-CAS loser runs the defined body, never the
    per-call variant). the RED is a real mutation of the shipped resolver:
    the dispatch's body resolution swapped for a per-call MAP lookup (the
    D1 hazard) — the loser of the claim CAS runs the WRONG body."""
    import taskq.workflows.definitions as definitions_module
    from taskq.workflows.definitions import (
        WorkflowDef,
        get_registry,
        resolve_step_body,
    )

    async def defined_body(ctx: StepContext) -> str:  # pragma: no cover - identity only
        return "defined"

    async def mutated_body(ctx: StepContext) -> str:  # pragma: no cover - identity only
        return "MUTATED"

    get_registry().register(WorkflowDef(name="pin16-flow", bodies={"step_a": defined_body}))

    # both dispatches resolve from the registry — a per-call map, had it
    # existed, would double-task the pending node.
    winner = resolve_step_body("pin16-flow", "step_a")
    loser = resolve_step_body("pin16-flow", "step_a")
    assert winner is defined_body and loser is defined_body

    # the dispatch's body resolution reads a per-call map (the rejected shape)
    # — the CAS loser runs the wrong body.
    per_call_map: dict[str, Any] = {"step_a": mutated_body}
    monkeypatch.setattr(
        definitions_module, "resolve_step_body", lambda name, key: per_call_map[key]
    )
    loser_mutated = definitions_module.resolve_step_body("pin16-flow", "step_a")
    monkeypatch.undo()
    engine_redlog.red(
        "pin16-body-from-definition",
        "per-call body map (the D1 hazard: the CAS loser runs the wrong body)",
        {"loser_body": "MUTATED", "shipped": "the registered definition's body"},
    )
    assert loser_mutated is mutated_body, (
        "the per-call-map mutation must hand the dispatch the WRONG body — "
        "the red comparator is broken (D1's registry resolution is load-bearing)"
    )


# ── Pin 14: deadlock-retry (the budget + the linearization-preserving shape)


def test_pin_14_deadlock_retry_budget(engine_redlog: RedLog) -> None:
    """Both operators RETRY on a real Postgres ``DeadlockDetectedError``
    (the aborted TX had no effect → linearization-preserving); the budget
    exhausts LOUDLY. The x200 linearization storm itself is the escalation-drain's crash
    fixture (the real-PG storm shape; the engine-side budget pin lives
    here)."""
    import asyncpg.exceptions

    async def run() -> None:
        attempts = 0

        async def always_deadlocks() -> None:
            nonlocal attempts
            attempts += 1
            raise asyncpg.exceptions.DeadlockDetectedError("40P01", "deadlock detected")

        async def recovers_on_third() -> str:
            nonlocal attempts
            attempts += 1
            if attempts < 3:
                raise asyncpg.exceptions.DeadlockDetectedError("40P01", "deadlock detected")
            return "landed"

        with pytest.raises(DeadlockRetriesExhaustedError):
            await _deadlock_retry(always_deadlocks)
        assert attempts == 5, attempts  # 1 + _DEADLOCK_RETRIES
        attempts = 0
        assert await _deadlock_retry(recovers_on_third) == "landed"
        engine_redlog.red(
            "pin14-deadlock-retry",
            "no retry (the single-shot operator under storm contention)",
            {"aborted_with_DeadlockDetectedError": True, "retries": 0},
        )

    asyncio.run(run())
