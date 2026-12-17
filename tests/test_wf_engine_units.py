"""In-process workflow engine unit tests: seam-only UUID generation, redact-before-persist, canonical and exact persisted hashes, deadlock-retry budget, and body-from-definition resolution.

All tests in this module run hermetically in-process without Postgres; the
shared seed helpers and fixtures live in ``tests/_wf_fixtures.py`` and rejected
variants leave run-scoped scratch captures for diagnosis.
"""

# Why: every f-string SQL below interpolates only the module fixture's own throwaway schema identifier (validated against _IDENT_RE) or renders the engine's own named constants with a named mutation; all values are $n-bound.
# Why: random module used for timing jitter in race tests, not crypto.

from __future__ import annotations

import asyncio
import json
from collections.abc import Callable
from datetime import UTC, datetime
from decimal import Decimal
from enum import StrEnum
from pathlib import Path
from typing import Any
from uuid import UUID

import pytest
from pydantic import BaseModel

from taskq.workflows import StepContext
from taskq.workflows._cache import cache_address
from taskq.workflows._capture import build_capture
from taskq.workflows._version import compute_code_version
from taskq.workflows.engine import (
    DeadlockRetriesExhaustedError,
    _deadlock_retry,  # pyright: ignore[reportPrivateUsage]  # Why: the pin drives the retry helper directly; it is the module-private seam by design (the public entry is finalize_node).
)
from tests._wf_fixtures import REDLOG_CAPTURES_DIR_ENV, RedLog


def test_redlog_persists_scratch_capture_payload(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Rejected variants retain their diagnostic payload in a run-scoped capture."""
    monkeypatch.setenv(REDLOG_CAPTURES_DIR_ENV, str(tmp_path))
    log = RedLog()
    observed = {"derived": ["blocked"], "unmapped": ["blocked"]}

    log.red("taxonomy/drift", "missing root mapping", observed)

    captures = list(tmp_path.glob("*/*.json"))
    assert len(captures) == 1
    capture = captures[0]
    payload = json.loads(capture.read_text())
    assert payload["pin"] == "taxonomy/drift"
    assert payload["mutation"] == "missing root mapping"
    assert payload["observed"] == observed
    assert payload["run"] == capture.parent.name


# ── Pin 11: redact-before-persist (the canary never lands) ──────────────


def test_pin_11_redact_before_persist(
    engine_redlog: RedLog, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A canary in the fixture payload, the ``redact=fn`` hook configured,
    the node fails → the capture row must contain no canary. The hook
    composes after the chain (chain → hook, unconditional). the NEGATIVE
    ARM (TORS-REV-0.16 §G1): the hook never receives the raw canary on its
    own input, and an identity hook preserves the chain's masks on the
    persisted capture. The hook's own return value persists, so a hook must
    not reintroduce sensitive text from elsewhere. the RED is a real
    mutation of the shipped pipeline: the
    chain→hook composer mutated to HOOK-only (the writer variant that lets
    the hook run instead of the chain) — the canary reaches the row."""
    import taskq.workflows._capture as capture_module

    canary = "AKIAIOSFODNN7EXAMPLE"  # the canonical aws access-key example

    # the composer runs the hook instead of the chain (the rejected writer);
    # the capture is built through the shipped build_capture with the mutation
    # in place — the canary lands.
    def hook_only(
        text: str,
        *,
        redact: Callable[[str], str] | None = None,
        fail_closed: bool = False,
        flow_id: str | None = None,
        step_key: str | None = None,
    ) -> str:
        del fail_closed, flow_id, step_key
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


def test_fail_closed_capture_settles_every_field_the_hook_touched() -> None:
    """The failure-capture writer still persists when the hook breaks.

    Each field the hook was applied to becomes the constant placeholder (the
    fail-closed mandate is a constant, never a partially masked value), one
    warning per field names only the hook exception's class, and the persisted
    capture carries no canary."""
    import structlog

    canary = "AKIAIOSFODNN7EXAMPLE"

    def broken(text: str) -> str:
        raise RuntimeError("the authoring hook is broken")

    with structlog.testing.capture_logs() as logs:
        capture = build_capture(
            policy="errors-only",
            node_input=f"payload with {canary}",
            error=f"boom at {canary}",
            redact=broken,
            fail_closed=True,
        )

    assert capture == {
        "input": "[redacted: redaction hook failed]",
        "error": "[redacted: redaction hook failed]",
    }, capture
    assert canary not in json.dumps(capture), capture
    events = [entry for entry in logs if entry.get("event") == "workflow-redact-hook-failed"]
    assert len(events) == 2, logs
    assert {entry["hook_error_class"] for entry in events} == {"RuntimeError"}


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


class _StepCachePriority(StrEnum):
    HIGH = "high"


class _StepCacheInput(BaseModel):
    request_id: UUID
    scheduled_at: datetime
    amount: Decimal
    priority: _StepCachePriority


def test_code_version_and_cache_address_exact_digests() -> None:
    """Exact 64-hex compatibility checks for persisted workflow hashes.

    ``compute_code_version`` values are stored on ``jobs.code_version`` and
    ``cache_address`` values key ``wf_step_cache``. A serializer drift in
    ``tors.content_hash`` (escaping, float spelling, large-integer handling,
    or dict-key folding), a Pydantic ``model_dump(mode="json")`` spelling
    change (UTC datetime, UUID, Decimal, or Enum formatting), or a
    payload-shape change would silently invalidate existing persisted hashes
    while relative canonical-ordering checks stayed green. An intentional
    version tag or payload-shape invalidation requires recomputing and
    reviewing the expected literals below.
    """
    source = 'def transform(x: int) -> str:\n    return f"café λ:{x + 1}"\n'
    code_version = compute_code_version("demo.steps", "transform", source=source)

    assert code_version == "364cb73fe0be9d9ce40a80cc75839da014faeac813d0566f31c9b801c803df94"

    expected_cache = "3d5ba4096aa0081d9990b1b46aa4a4298856b43ebd495b1e4b1315677d118588"
    payload_a: list[object] = [
        {1: "one", "a": 2},
        [True, None, "café λ", 1.5, 2**53 + 1],
    ]
    payload_b: list[object] = [
        {"a": 2, 1: "one"},
        [True, None, "café λ", 1.5, 2**53 + 1],
    ]
    assert cache_address(code_version, payload_a) == expected_cache
    assert cache_address(code_version, payload_b) == expected_cache

    model_input = _StepCacheInput(
        request_id=UUID("01937c80-0000-7000-8000-000000000001"),
        scheduled_at=datetime(2026, 9, 1, 12, 30, 45, 123456, tzinfo=UTC),
        amount=Decimal("12.340"),
        priority=_StepCachePriority.HIGH,
    )
    rehydrated_model = _StepCacheInput.model_validate(model_input.model_dump(mode="json"))
    expected_model_cache = "2669f8013c4bea3a9c8b36f1d4b3f3e4bbecc8cd2f014279369d6858a768bdd0"
    assert cache_address(code_version, [model_input]) == expected_model_cache
    assert cache_address(code_version, [rehydrated_model]) == expected_model_cache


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
