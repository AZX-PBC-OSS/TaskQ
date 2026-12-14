# Why: the schema is a fixture-derived test identifier; every value is $-bound.
"""The coverage-closing pins, part 2 (the estate floor): the capture
module's pure functions (the byte-cap truncation, the redact chain, the
policy refusal), the reducer resolution's definition fallback, the
engine's NodeSpec guards, the ctx.step's encode branches. Pure
functions first (fast, exact), the live paths second."""

from __future__ import annotations

from typing import Any

import pytest
from pydantic import BaseModel
from tors import utf8_byte_len

from taskq.workflows import Promise


class Ingest(BaseModel):
    doc_id: str


# ── _capture.py: the pure capture contract ──────────────────────────────


def test_build_capture_refuses_an_unknown_policy() -> None:
    from taskq.workflows._capture import build_capture

    with pytest.raises(ValueError, match="capture policy must be one of"):
        build_capture(policy="sometimes", node_input=None, error=None)


def test_build_capture_none_is_the_refusal() -> None:
    from taskq.workflows._capture import build_capture

    assert build_capture(policy="none", node_input="x", error="boom") is None


def test_build_capture_truncates_the_multibyte_payload_under_the_cap() -> None:
    """A multi-byte-heavy payload (each char 3 UTF-8 bytes) truncates to the
    byte cap - the cap is BYTES, never chars - and the whole payload, not just
    the field that was cut, stays inside it. (The multibyte text is the
    input's VALUE - the redact chain's processing is the caller's; the capture
    passes it through.)"""
    from taskq.workflows._capture import TRUNCATED_MARKER, build_capture

    heavy = "冰" * 4000  # 12 000 bytes of payload
    capture = build_capture(
        policy="errors-only",
        node_input=heavy,
        error="e",
        max_bytes=1024,
        redact=lambda text: text,  # the identity hook: the raw text walks
    )
    assert capture is not None
    assert capture["input"] == "冰" * 341
    assert capture["error"] == "e"
    assert capture[TRUNCATED_MARKER] == 4000 - 341
    payload_bytes = sum(
        utf8_byte_len(value) for key, value in capture.items() if key != TRUNCATED_MARKER
    )
    assert payload_bytes == 1024, payload_bytes


def test_build_capture_spends_the_whole_byte_budget_on_ascii_payload() -> None:
    """An ASCII payload fills the cap exactly and the dropped count is exact.

    The cap is a byte budget, so a payload whose characters are one byte each
    must use all of it; a character-first bound would leave up to three
    quarters of the budget unused on the common case.
    """
    from taskq.workflows._capture import TRUNCATED_MARKER, build_capture

    capture = build_capture(
        policy="errors-only",
        node_input="a" * 4000,
        error=None,
        max_bytes=1024,
        redact=lambda text: text,
    )
    assert capture is not None
    assert capture["input"] == "a" * 1024
    assert capture[TRUNCATED_MARKER] == 4000 - 1024


def test_build_capture_trims_the_cut_to_a_word_edge() -> None:
    """The truncation keeps whole words: the persisted capture ends where a
    reader can resume, not mid-word, and the text stays a prefix of the
    original so nothing is invented."""
    from taskq.workflows._capture import build_capture

    sentence = "the quick brown fox jumps over the lazy dog"
    capture = build_capture(
        policy="errors-only",
        node_input=sentence,
        error=None,
        max_bytes=20,
        redact=lambda text: text,
    )
    assert capture is not None
    text = str(capture["input"])
    assert text == "the quick brown fox"
    assert sentence.startswith(f"{text} ")
    assert utf8_byte_len(text) <= 20


def test_build_capture_redact_chain_runs_before_truncation() -> None:
    """The redact HOOK: the marker is masked before the truncation —
    the persisted row carries no marker (pin 11: masks are irreversible,
    so truncating scrubbed text cannot reveal what the mask hid)."""
    from taskq.workflows._capture import build_capture

    capture = build_capture(
        policy="errors-only",
        node_input="SECRET_MARKER the rest of the payload text",
        error=None,
        redact=lambda text: text.replace("SECRET_MARKER", "[MASKED]"),
        max_bytes=32,
    )
    assert capture is not None
    text = str(capture)
    assert "SECRET_MARKER" not in text, "the marker rode the capture"


def test_build_capture_no_fields_is_none() -> None:
    from taskq.workflows._capture import build_capture

    assert build_capture(policy="errors-only", node_input=None, error=None) is None


def test_redact_capture_hook_receives_the_chained_text() -> None:
    """The capture hook post-composes on the credential chain: it never sees
    the raw vendor secret, and its own output is the returned value."""
    import re

    from taskq.workflows._capture import redact_capture

    seen: list[str] = []

    def hook(text: str) -> str:
        seen.append(text)
        return f"hook:{text}"

    out = redact_capture("key=AKIAIOSFODNN7EXAMPLE", redact=hook)

    assert len(seen) == 1
    assert re.fullmatch(r"key=AKIA~[0-9a-f]{12}", seen[0]), seen
    assert out == f"hook:{seen[0]}"


def test_redact_hold_context_hook_post_composes_on_every_string() -> None:
    """The hold hook runs after chain → hold-token masking on secret and
    clean strings alike, including nested values; it is never a replacement
    for either default pass."""
    from taskq.workflows._capture import redact_hold_context

    seen: list[str] = []

    def hook(text: str) -> str:
        seen.append(text)
        return f"hook:{text}"

    out = redact_hold_context(
        {"nested": ["sk-canary-123456", "plain"]},
        redact=hook,
    )

    assert seen == ["***", "plain"]
    assert out == {"nested": ["hook:***", "hook:plain"]}


def test_redact_hold_context_masks_token_shaped_object_keys_and_disambiguates_collisions() -> None:
    """``redact_hold_context`` must mask secret and token-shaped dict keys at
    every depth (correlation tokens for recognized vendor secrets, and ``***``,
    ``***[2]``, ... disambiguation for colliding masked keys) without dropping
    entries or exposing raw key bytes."""
    import json
    import re

    from taskq.workflows._capture import redact_hold_context

    walked = redact_hold_context(
        {
            "reason": "irreversible redaction",
            "tool": "redact",
            "sk-top-level-canary-123456": "top",
            "args": {
                "sk-canary-key-123456": "d1",
                "rk.dot-canary-key-654321": {"nested": "kept"},
            },
        }
    )

    dumped = json.dumps(walked)
    assert "sk-top-level-canary-123456" not in dumped, (
        f"a top-level token-shaped wait-context key survived unmasked: {dumped}"
    )
    assert "sk-canary-key-123456" not in dumped, (
        f"a token-shaped wait-context key survived unmasked: {dumped}"
    )
    assert "rk.dot-canary-key-654321" not in dumped, (
        f"a nested token-shaped wait-context key survived unmasked: {dumped}"
    )
    top_secret_keys = [k for k in walked if k not in {"reason", "tool", "args"}]
    assert len(top_secret_keys) == 1, walked
    assert re.fullmatch(r"sk-~[0-9a-f]{12}", top_secret_keys[0]), top_secret_keys
    assert walked[top_secret_keys[0]] == "top"
    args = walked["args"]
    assert isinstance(args, dict)
    assert len(args) == 2, f"colliding masked keys must both survive, got {args!r}"
    assert set(args.keys()) == {"***", "***[2]"}, args
    assert list(args.values()) == ["d1", {"nested": "kept"}]


@pytest.mark.parametrize("surface", ["hold", "admin"])
def test_masked_key_collision_suffixes_stay_flat_when_an_ordinal_key_exists(
    surface: str,
) -> None:
    """A literal ``***[2]`` key must not make the next collision compound its
    suffix: collision disambiguation always counts from the original masked
    key, preserving the documented ``***``, ``***[2]``, ``***[3]`` sequence."""
    from taskq.web.admin._wf_actions import _redact_io_doc
    from taskq.workflows._capture import redact_hold_context

    walk = redact_hold_context if surface == "hold" else _redact_io_doc
    out = walk(
        {
            "sk-canary-one-123456": "first",
            "***[2]": "literal",
            "rk.canary-two-654321": "second",
        }
    )

    assert out == {"***": "first", "***[2]": "literal", "***[3]": "second"}


def test_redact_hold_context_masks_tuples_before_json_persistence() -> None:
    """``args`` accepts arbitrary objects and orjson encodes tuples as arrays.
    The pre-persistence walk must therefore descend into tuples too, rather
    than letting a valid caller shape carry a token into ``wf_signals``."""
    from taskq._json import dumps_jsonb_str
    from taskq.workflows._capture import redact_hold_context

    masked = redact_hold_context(
        {"args": ("sk-canary-tuple-123456", {"nested": ("rk.dot-tuple-654321",)})}
    )

    assert dumps_jsonb_str(masked) == '{"args":["***",{"nested":["***"]}]}'


def test_hitl_client_context_masks_token_shaped_keys_on_a_raw_row() -> None:
    """The read side re-walks the payload of every row it serves — including a
    row written before the persist-time key mask existed — so a token-shaped
    key cannot reach the enumeration surface on an old row. The structural
    ``reason`` key survives the built-in masks, which is what
    ``HoldContext.reason`` reads."""
    from typing import cast

    import asyncpg as _asyncpg

    from taskq.workflows.api._hitl import HitlClient

    # ``_context`` is the read-side walk and touches no connection, so the pool
    # is only a type seat for this unit exercise.
    client = HitlClient(cast("_asyncpg.Pool", None), "wf")
    row: dict[str, Any] = {
        "id": "018f1c7e-5a2b-7c3d-8e4f-9a0b1c2d3e4f",
        "workflow_id": "018f1c7e-5a2b-7c3d-8e4f-9a0b1c2d3e4f",
        "node_key": "review",
        "signal_name": "Approval",
        "hold_epoch": 1,
        "map_index": None,
        "call_id": "call-1",
        "payload_schema": {},
        "created_at": None,
        "expires_at": None,
        "status": "held",
        "payload": {
            "reason": "irreversible redaction",
            "tool": "redact",
            "args": {"sk-canary-key-123456": "d1"},
        },
    }

    context = client._context(row)  # pyright: ignore[reportPrivateUsage]  # Why: the read-side walk is the unit under test; no pool is reached.

    assert "canary" not in str(context.payload), context.payload
    assert context.payload["args"] == {"***": "d1"}, context.payload
    assert context.reason == "irreversible redaction"


# ── _capture.py: the hold-token pass (the shared compiled redactor) ─────


def test_the_hold_token_pass_masks_all_nine_prefixes_with_valid_tails() -> None:
    """Every ``sk``/``pk``/``rk`` head over the ``-``/``_``/``.`` delimiters
    with a ``token_dot`` tail of >= 7 chars masks to ``***`` — including
    the dot-delimited heads the old Python prefilter missed. The left
    boundary keeps an alphanumeric-prefixed word (``desk-``, ``task_``,
    ``disk.``) out of the mask."""
    from taskq.workflows._capture import _mask_hold_token

    for head in ("sk", "pk", "rk"):
        for sep in ("-", "_", "."):
            bare = f"{head}{sep}canary-123456"
            assert _mask_hold_token(bare) == "***", bare
            assert _mask_hold_token(f"{head}{sep}abcdefg") == "***"
            embedded = f"token={bare} rest"
            assert _mask_hold_token(embedded) == "token=*** rest", embedded

    for untouched in ("desk-1234567890", "task_1234567890", "disk.1234567890"):
        assert _mask_hold_token(untouched) == untouched, untouched


def test_the_hold_token_pass_masks_every_occurrence_in_one_string() -> None:
    """The retired ``re.sub`` masked every match. The compiled replacement
    must resume scanning after a replacement, including when the same token
    occurs again later in one operator-supplied context value."""
    from taskq.workflows._capture import _mask_hold_token

    raw = "first=sk-one-123456 second=rk.two_789012 third=sk-one-123456"

    assert _mask_hold_token(raw) == "first=*** second=*** third=***"


def test_hold_context_scrubs_large_documents_without_collapsing() -> None:
    """The shared hold-token redactor accepts the whole operator document.

    Admin and hold-context diagnostics are bounded by their callers, not by a
    redactor that can raise or replace an entire large document with ``***``.
    """
    from taskq.workflows._capture import redact_hold_context

    raw = f"begin:{'x' * 100_000}:token=sk-canary-123456:end"

    assert redact_hold_context({"value": raw}) == {"value": f"begin:{'x' * 100_000}:token=***:end"}


def test_the_hold_token_pass_leaves_short_tails_alone() -> None:
    """The tail floor is 7 ``token_dot`` chars: a shorter tail is not the
    token shape (ordinary context values — ``approve``, ``d1``, ``100`` —
    can never match)."""
    from taskq.workflows._capture import _mask_hold_token

    for short in ("sk-abc12", "pk_123456", "rk.a1b2c3", "sk-.a1b2c"):
        assert _mask_hold_token(short) == short, short


def test_the_hold_token_pass_uses_the_token_dot_tail_alphabet() -> None:
    """Tail parity is more than length: dots, underscores, hyphens and ASCII
    alphanumerics all count, while an unsupported character terminates the
    candidate instead of being swept into the mask."""
    from taskq.workflows._capture import _mask_hold_token

    for tail in ("abc_def", "abc.def", "abc-def", "ABC1234"):
        assert _mask_hold_token(f"sk-{tail}") == "***", tail
    assert _mask_hold_token("sk-abc$defg") == "sk-abc$defg"
    assert _mask_hold_token("sk-abcdefg!rest") == "***!rest"


def test_the_hold_token_pass_keeps_the_ascii_left_boundary_at_unicode_edges() -> None:
    """Parity with the retired ``(?<![A-Za-z0-9])`` boundary: a non-ASCII
    letter and an underscore are both left boundaries, not token characters.
    A Unicode-aware ``alnum`` interpretation would silently stop masking the
    first reachable hold-token shape."""
    from taskq.workflows._capture import _mask_hold_token

    assert _mask_hold_token("ésk-canary-123456") == "é***"
    assert _mask_hold_token("_sk-canary-123456") == "_***"
    assert _mask_hold_token("9sk-canary-123456") == "9sk-canary-123456"


def test_the_hold_token_pass_clean_text_returns_the_identical_object() -> None:
    """Clean text pays nothing and allocates nothing: the compiled
    redactor's fast path returns the exact original string object."""
    from taskq.workflows._capture import _mask_hold_token

    for clean in ("approve d1 100 nothing secret here", "échec: ünïcödé ✨"):
        assert _mask_hold_token(clean) is clean


def test_the_hold_pass_composes_mask_credentials_and_keeps_correlation_tokens() -> None:
    """The hold surface's real order is chain → token-head pass. The
    chain rewrites vendor keys into ``<head>~<12-hex>`` correlation
    tokens whose ``~`` sits outside ``token_dot`` — those must SURVIVE
    the pass intact while a bare hold token in the same string masks."""
    import re

    from taskq.obs._redact_exc import mask_credentials
    from taskq.workflows._capture import _mask_hold_token

    for head in ("sk_live_", "pk_test_", "rk_live_"):
        composed = _mask_hold_token(
            mask_credentials(f"key={head}abcd1234abcd1234abcd1234 bare=sk-canary-123456")
        )
        assert re.fullmatch(
            rf"key={head}~[0-9a-f]{{12}} bare=\*\*\*",
            composed,
        ), composed


def test_hold_and_admin_io_compose_credentials_before_hold_tokens() -> None:
    """Both production walkers own chain → hold-token ordering. A Stripe key
    must reach the hook/display as its intact correlation token while the bare
    dot-head beside it masks; reversing or omitting the chain fails here."""
    import re

    import taskq.workflows._capture as capture
    from taskq.web.admin._wf_actions import _redact_io_doc

    for walk in (capture.redact_hold_context, _redact_io_doc):
        for head in ("sk_live_", "pk_test_", "rk_live_"):
            raw = f"key={head}abcd1234abcd1234abcd1234 bare=rk.dot-canary-123456"
            out = walk({"value": raw})
            assert isinstance(out, dict)
            masked = out["value"]
            assert isinstance(masked, str)
            assert re.fullmatch(
                rf"key={head}~[0-9a-f]{{12}} bare=\*\*\*",
                masked,
            ), (walk, masked)


def test_hold_and_admin_io_use_the_same_compiled_redactor_instance(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The shared-seam contract is object identity, not merely equal output:
    replacing the capture module's one compiled instance must change both the
    hold-context walk and the Admin I/O walk. A second Admin redactor with an
    identical rule would leave the Admin side untouched and fail this pin."""
    import taskq.workflows._capture as capture
    from taskq.web.admin._wf_actions import _redact_io_doc

    class _SharedMarker:
        def scrub(self, text: str) -> str:
            return f"shared:{text}"

    monkeypatch.setattr(capture, "_HOLD_TOKEN_REDACTOR", _SharedMarker())

    # Keys and values both: the hold-context walk and the Admin I/O walk are one
    # walker, so a replaced instance changes every string on both surfaces.
    assert capture.redact_hold_context({"value": "plain"}) == {"shared:value": "shared:plain"}
    assert _redact_io_doc({"value": "plain"}) == {"shared:value": "shared:plain"}


# ── engine.py: the NodeSpec guards + the reducer body ───────────────────


async def test_insert_node_the_deps_guard(wf_conn: Any, wf_schema: str) -> None:
    """The joined node's counter guard: the deps_pending is the declared
    parent count's twin — a mismatching spec is the named refusal."""
    from taskq.workflows._sql import WorkflowSql
    from taskq.workflows._types import NodeSpec
    from taskq.workflows.engine import insert_node

    wsql = WorkflowSql.build(wf_schema)
    with pytest.raises(ValueError, match="deps_pending must be >= 0"):
        await insert_node(
            wf_conn,
            wsql,
            NodeSpec(
                flow_id="018f1c7e-5a2b-7c3d-8e4f-9a0b1c2d3e4f",
                step_key="n",
                actor="wf",
                queue="q",
                payload={},
                parents=("p",),
                deps_pending=-1,
            ),
        )
    with pytest.raises(ValueError, match="must equal the declared parent count"):
        await insert_node(
            wf_conn,
            wsql,
            NodeSpec(
                flow_id="018f1c7e-5a2b-7c3d-8e4f-9a0b1c2d3e4f",
                step_key="n",
                actor="wf",
                queue="q",
                payload={},
                parents=("p", "p2"),
                deps_pending=1,
            ),
        )


def test_join_metadata_the_child_driven_shape_record() -> None:
    """The fan-in bound's shape record: the child-driven escape rides the ROW (the
    rederive reads it; the record never guesses)."""
    from taskq.backend._protocol import JobId
    from taskq.workflows._types import ConsumerBinding, _join_metadata

    meta = _join_metadata(
        JobId("018f1c7e-5a2b-7c3d-8e4f-9a0b1c2d3e4f"),
        (ConsumerBinding(step_key="c", actor="wf", queue="q"),),
        child_driven=True,
    )
    assert meta["join_shape"] == "child_driven"
    assert meta["blocking_reason"] == "join"


# ── context.py: the encode branches ─────────────────────────────────────


def test_encode_step_result_the_model_and_the_plain_form() -> None:
    from taskq.workflows.context import WorkflowSteps

    class Out(BaseModel):
        n: int

    encoded_model = WorkflowSteps._encode_step_result(Out(n=1))
    assert '"n"' in encoded_model
    encoded_plain = WorkflowSteps._encode_step_result({"n": 1})
    assert '"n"' in encoded_plain


# ── _reducers.py: the resolution's verdict (the adapter's fix) ─────────


async def test_resolve_reducer_the_definition_fallback(wf_pool: Any, wf_schema: str) -> None:
    """The adapter's defect, fixed at the source (the wedged-hold fix,
    2026-10-09): the old adapter called the registry's body with one
    argument (``definition_body(None)``) — a step body (ctx + params)
    raised TypeError, the fire's tx rolled back, and the sweep re-fired
    FOREVER (the wedged arm, the drive's max_ticks). the VERDICT:
    the registry's bodies are STEP bodies — never reducers — so the
    resolution returns no body for a graph that resolves (the row's own
    claim owns the execution, the wired args), and the LOUD face is
    reserved for the name that resolves NOWHERE (the R2-2 deployment
    defect). The RED evidence (the pin's own recorded history): the
    adapter's observed TypeError."""

    del wf_pool, wf_schema  # the registry is process-level; no DB here
    from taskq.workflows import WorkflowApp, build, step

    ran: dict[str, bool] = {}

    async def join_body(ctx: Any, items: list[str]) -> list[str]:
        ran["join"] = True
        return items

    app = WorkflowApp()

    @app.workflow("reducer_fallback_xf")
    def reducer_fallback() -> Promise[object]:
        return build(step(join_body, Ingest(doc_id="d"), key="solo"))

    app.get("reducer_fallback_xf")  # the compile registers the bodies (D1)

    from taskq.workflows._reducers import resolve_flow_reducer

    resolved = resolve_flow_reducer(
        "018f1c7e-5a2b-7c3d-8e4f-9a0b1c2d3e4f", "solo", workflow_name="reducer_fallback_xf"
    )
    # the registered step body is never adapted to the reducer convention — no
    # body (the claim's own execution), and the graph resolved (the name is
    # registered here) so the face is the healthy one, never the loud stamp.
    assert resolved.body is None, (
        "the resolution adapted a STEP body to the reducer convention — "
        "the TypeError machine is back"
    )
    assert resolved.loud is not True, (
        "a graph that RESOLVES in this process stamped the loud "
        "deployment-defect face — the healthy shape's record would lie"
    )
    assert ran.get("join") is not True, (
        "the resolution RAN the step body itself — the claim owns the execution; RE-DERIVE THE PIN"
    )


# ── _capture.py: the failure-persistence fail-closed hook ───────────────


def test_a_raising_hook_fails_closed_to_the_placeholder_and_names_only_its_class() -> None:
    """Failure persistence settles instead of crashing the terminal write.

    The anomaly warning carries safe correlation identifiers and the hook
    exception's class only; the hook's own exception text and source payload
    are never emitted or persisted."""
    import json

    import structlog

    from taskq.workflows._capture import redact_capture

    def broken(text: str) -> str:
        raise RuntimeError(f"the hook could not mask {text}")

    with structlog.testing.capture_logs() as logs:
        persisted = redact_capture(
            "boom tenant-acme",
            redact=broken,
            fail_closed=True,
            flow_id="00000000-0000-0000-0000-000000000042",
            step_key="charge_card",
        )

    assert persisted == "[redacted: redaction hook failed]"
    events = [entry for entry in logs if entry.get("event") == "workflow-redact-hook-failed"]
    assert len(events) == 1, logs
    assert events[0]["log_level"] == "warning"
    assert events[0]["hook_error_class"] == "RuntimeError"
    assert events[0]["flow_id"] == "00000000-0000-0000-0000-000000000042"
    assert events[0]["step_key"] == "charge_card"
    emitted = json.dumps(logs)
    assert "tenant-acme" not in emitted, emitted
    assert "the hook could not mask" not in emitted, emitted


@pytest.mark.parametrize("bad_kind", ["none", "int", "coroutine"])
def test_a_non_string_hook_return_fails_closed_in_failure_mode(bad_kind: str) -> None:
    """A hook returning a non-str fails closed to the placeholder with TypeError
    and closes any unawaited coroutine without emitting RuntimeWarning."""
    import gc
    import json
    import warnings

    import structlog

    from taskq.workflows._capture import REDACT_HOOK_FAILED_TEXT, redact_capture

    async def _async_return(text: str) -> str:
        return f"secret-coro-{text}"

    def bad_hook(text: str) -> Any:
        if bad_kind == "none":
            return None
        if bad_kind == "int":
            return 42
        return _async_return(text)

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        with structlog.testing.capture_logs() as logs:
            persisted = redact_capture(
                "boom tenant-acme",
                redact=bad_hook,
                fail_closed=True,
                flow_id="00000000-0000-0000-0000-000000000099",
                step_key="notify",
            )
        gc.collect()

    assert persisted == REDACT_HOOK_FAILED_TEXT
    events = [entry for entry in logs if entry.get("event") == "workflow-redact-hook-failed"]
    assert len(events) == 1, logs
    assert events[0]["hook_error_class"] == "TypeError"
    assert events[0]["flow_id"] == "00000000-0000-0000-0000-000000000099"
    assert events[0]["step_key"] == "notify"
    emitted = json.dumps(logs)
    assert "tenant-acme" not in emitted, emitted
    assert "42" not in emitted, emitted
    runtime_warnings = [w for w in caught if issubclass(w.category, RuntimeWarning)]
    assert not runtime_warnings, [str(w.message) for w in runtime_warnings]


@pytest.mark.parametrize("bad_kind", ["none", "int", "coroutine"])
def test_a_non_string_hook_return_raises_type_error_in_loud_and_document_modes(
    bad_kind: str,
) -> None:
    """In loud mode and document redaction, a non-str return raises TypeError
    rather than substituting a non-string into the payload, and closes any
    unawaited coroutine cleanly."""
    import gc
    import warnings

    from taskq.workflows._capture import redact_capture, redact_json_doc

    async def _async_return(text: str) -> str:
        return f"secret-coro-{text}"

    def bad_hook(text: str) -> Any:
        if bad_kind == "none":
            return None
        if bad_kind == "int":
            return 999
        return _async_return(text)

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        with pytest.raises(TypeError, match="redact hook must return str"):
            redact_capture("boom tenant-acme", redact=bad_hook, fail_closed=False)
        with pytest.raises(TypeError, match="redact hook must return str"):
            redact_json_doc({"reason": "approve tenant-acme"}, redact=bad_hook)
        gc.collect()

    runtime_warnings = [w for w in caught if issubclass(w.category, RuntimeWarning)]
    assert not runtime_warnings, [str(w.message) for w in runtime_warnings]


def test_fail_closed_redaction_lets_a_base_exception_propagate() -> None:
    """Only ``Exception`` is settled: cancellation and shutdown still unwind."""
    import asyncio

    from taskq.workflows._capture import redact_capture

    def cancel(text: str) -> str:
        raise asyncio.CancelledError

    with pytest.raises(asyncio.CancelledError):
        redact_capture("boom", redact=cancel, fail_closed=True)


def test_the_hold_context_pipeline_still_raises_loudly_on_a_broken_hook() -> None:
    """The default mode is loud: an authoring mistake surfaces while the body
    still runs, instead of persisting a placeholder the author never sees."""
    from taskq.workflows._capture import redact_hold_context

    def broken(text: str) -> str:
        raise RuntimeError("broken authoring hook")

    with pytest.raises(RuntimeError, match="broken authoring hook"):
        redact_hold_context({"reason": "approve"}, redact=broken)


def test_build_capture_never_runs_the_hook_again_over_the_redacted_error() -> None:
    """A non-idempotent hook runs once per string: the engine hands the capture
    the error it already redacted for persistence, so the builder re-runs only
    the built-in chain there while still applying the hook to the raw input."""
    from taskq.workflows._capture import build_capture

    seen: list[str] = []

    def appending(text: str) -> str:
        seen.append(text)
        return f"{text}!"

    capture = build_capture(
        policy="errors-only",
        node_input="wired args",
        error="boom!",
        redact=appending,
        fail_closed=True,
        error_already_redacted=True,
    )

    assert capture == {"input": "wired args!", "error": "boom!"}, capture
    assert seen == ["wired args"], seen
