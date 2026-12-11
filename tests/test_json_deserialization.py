"""Tests for taskq._json deserialization behavior.

The principle of least surprise: ``loads`` returns plain Python types
(str, int, float, bool, None, list, dict). Type coercion to UUID, datetime,
etc. is the responsibility of the consuming Pydantic model's
``model_validate``, not the deserializer. This ensures that a developer
who declares ``batch_id: str`` gets a ``str``, and a developer who
declares ``batch_id: UUID`` gets a ``UUID`` - the declared field type
is the source of truth.
"""

from __future__ import annotations

import sys
from uuid import UUID

import asyncpg
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from pydantic import BaseModel
from tors import utf8_byte_len

from taskq._ids import new_uuid
from taskq._json import (
    NUL_JSONB_ERROR,
    _encoded_has_nul,
    dumps,
    dumps_jsonb_str,
    dumps_str,
    loads,
)
from taskq.backend._records import jsonb_param
from taskq.worker._handlers import _TERMINAL_WRITE_INFRA_EXCEPTIONS

# ── The misclassification this guard exists to prevent ──────────────────


def test_untranslatable_character_error_matches_the_infra_tuple() -> None:
    """Pins the framing: a NUL rejected by ``jsonb_in`` is indistinguishable
    from a transient database fault at the terminal-write site.

    ``UntranslatableCharacterError`` (SQLSTATE 22P05) derives from
    ``DataError`` and so from ``PostgresError``, the blanket entry in
    ``_TERMINAL_WRITE_INFRA_EXCEPTIONS``. That tuple classifies infra faults
    as retryable, so a permanent data defect would be retried forever. If
    this assertion ever fails, the rationale for rejecting at enqueue has
    changed and the guard should be revisited rather than silently kept.
    """
    exc = asyncpg.exceptions.UntranslatableCharacterError
    assert exc.sqlstate == "22P05"
    assert issubclass(exc, asyncpg.PostgresError)
    assert issubclass(exc, _TERMINAL_WRITE_INFRA_EXCEPTIONS)


# ── loads returns plain types (no UUID revival) ─────────────────────────


class TestLoadsReturnsPlainTypes:
    """loads must not convert UUID-like strings to UUID objects."""

    def test_uuid_like_string_stays_str(self) -> None:
        """A string that looks like a UUID must remain a str after loads."""
        uid = str(new_uuid())
        data = dumps_str({"batch_id": uid})
        result = loads(data)
        assert isinstance(result["batch_id"], str), (
            f"loads converted a UUID-like string to {type(result['batch_id']).__name__}; "
            "loads must return plain str - type coercion is Pydantic's job"
        )
        assert result["batch_id"] == uid

    def test_nested_uuid_like_string_stays_str(self) -> None:
        """UUID-like strings in nested dicts must remain str."""
        uid = str(new_uuid())
        data = dumps_str({"outer": {"inner": {"batch_id": uid}}})
        result = loads(data)
        assert isinstance(result["outer"]["inner"]["batch_id"], str)

    def test_uuid_like_string_in_list_stays_str(self) -> None:
        """UUID-like strings in lists must remain str."""
        uid1 = str(new_uuid())
        uid2 = str(new_uuid())
        data = dumps_str({"ids": [uid1, uid2]})
        result = loads(data)
        assert all(isinstance(v, str) for v in result["ids"])

    def test_non_uuid_string_stays_str(self) -> None:
        """Regular strings must remain str (sanity check)."""
        data = dumps_str({"name": "hello"})
        result = loads(data)
        assert isinstance(result["name"], str)
        assert result["name"] == "hello"

    def test_int_stays_int(self) -> None:
        """Integers must remain int."""
        data = dumps_str({"count": 42})
        result = loads(data)
        assert isinstance(result["count"], int)
        assert result["count"] == 42


def test_dumps_str_supports_canonical_key_ordering() -> None:
    """Canonical JSON comparisons can request recursive key ordering."""
    assert dumps_str({"z": {"b": 1, "a": 2}, "a": 0}, sort_keys=True) == (
        '{"a":0,"z":{"a":2,"b":1}}'
    )


# ── Pydantic model_validate handles type coercion correctly ─────────────


class TestPydanticHandlesCoercion:
    """Pydantic's model_validate coerces str→UUID when the field is UUID,
    and keeps str when the field is str. This is the correct layer for
    type coercion."""

    def test_str_field_accepts_str_from_loads(self) -> None:
        """A model with batch_id: str accepts the str from loads."""

        class MyPayload(BaseModel):
            batch_id: str

        uid = new_uuid()
        data = dumps_str({"batch_id": str(uid)})
        raw = loads(data)
        payload = MyPayload.model_validate(raw)
        assert isinstance(payload.batch_id, str)
        assert payload.batch_id == str(uid)

    def test_uuid_field_coerces_str_from_loads(self) -> None:
        """A model with batch_id: UUID coerces the str from loads to UUID."""

        class MyPayload(BaseModel):
            batch_id: UUID

        uid = new_uuid()
        data = dumps_str({"batch_id": str(uid)})
        raw = loads(data)
        payload = MyPayload.model_validate(raw)
        assert isinstance(payload.batch_id, UUID)
        assert payload.batch_id == uid

    def test_str_field_roundtrip_through_dumps_loads_validate(self) -> None:
        """Full round-trip: dumps(UUID) → loads(str) → model_validate(str field).

        orjson serializes UUID to its canonical string form. loads returns
        that string as str. model_validate accepts str for a str field.
        """

        class StrPayload(BaseModel):
            batch_id: str

        uid = new_uuid()
        data = dumps({"batch_id": uid})
        raw = loads(data)
        # After loads, batch_id is a str (orjson serializes UUID to string)
        assert isinstance(raw["batch_id"], str)
        payload = StrPayload.model_validate(raw)
        assert isinstance(payload.batch_id, str)
        assert payload.batch_id == str(uid)

    def test_uuid_field_roundtrip_through_dumps_loads_validate(self) -> None:
        """Full round-trip: dumps(UUID) → loads(str) → model_validate(UUID field).

        orjson serializes UUID to its canonical string form. loads returns
        that string as str. model_validate coerces str to UUID for a UUID field.
        """

        class UuidPayload(BaseModel):
            batch_id: UUID

        uid = new_uuid()
        data = dumps({"batch_id": uid})
        raw = loads(data)
        assert isinstance(raw["batch_id"], str)
        payload = UuidPayload.model_validate(raw)
        assert isinstance(payload.batch_id, UUID)
        assert payload.batch_id == uid


# ── UTF-8 measurement used by result and capture byte caps ─────────────


@pytest.mark.parametrize(
    "payload",
    [
        "hello, world",
        "café naïve résumé",
        "中文字符测试",
        "TaskQ 任务队列 — émoticône 🚀",
        "\U0001f680\U0001f4a3\U0001f525",
        "e\u0301tude",
        "👨‍👩‍👧‍👦 family",
        "x" * 65_536,
        "🚀" * 16_384,
        "中" * 21_845 + "x",
    ],
    ids=[
        "ascii",
        "two-byte",
        "three-byte",
        "mixed-width",
        "astral",
        "combining-mark",
        "zwj-sequence",
        "ascii-64kib",
        "astral-64kib",
        "three-byte-over-64kib",
    ],
)
def test_utf8_byte_len_matches_the_stdlib_oracle(payload: str) -> None:
    """The result and capture caps need UTF-8 bytes, not codepoint count."""
    assert utf8_byte_len(payload) == len(payload.encode("utf-8"))


@given(
    st.text(
        alphabet=st.characters(blacklist_categories=("Cs",)),
        max_size=4096,
    )
)
@settings(max_examples=256, deadline=None)
def test_utf8_byte_len_property_matches_the_stdlib_oracle(payload: str) -> None:
    assert utf8_byte_len(payload) == len(payload.encode("utf-8"))


@given(st.text(alphabet=st.characters(categories=("Cs",)), min_size=1, max_size=64))
@settings(max_examples=64, deadline=None)
def test_utf8_byte_len_lone_surrogate_raises_like_the_stdlib(surrogates: str) -> None:
    """An unencodable value must fail, never produce a wrong cap verdict."""
    with pytest.raises(UnicodeEncodeError):
        surrogates.encode("utf-8")
    with pytest.raises(UnicodeEncodeError):
        utf8_byte_len(surrogates)


# ── jsonb NUL rejection ─────────────────────────────────────────────────


class TestDumpsJsonbStrRejectsNul:
    """PostgreSQL ``jsonb`` decodes to ``text``, which cannot hold a NUL, so
    ``'{"a":"\\u0000"}'::jsonb`` fails with SQLSTATE 22P05 even though the
    same value is accepted by a ``json`` column.

    Caller-supplied payloads, metadata and actor results are validated for
    type and size only, so without this guard a NUL reaches the INSERT and
    raises ``asyncpg.UntranslatableCharacterError``. On the terminal-write
    path that is misread as transient infrastructure failure, leaving the job
    ``running`` to be reclaimed and re-run forever.
    """

    def test_nul_in_value_rejected(self) -> None:
        with pytest.raises(ValueError, match="NUL character"):
            dumps_jsonb_str({"text": "a\x00b"})

    def test_nul_in_key_rejected(self) -> None:
        with pytest.raises(ValueError, match="NUL character"):
            dumps_jsonb_str({"k\x00": "v"})

    def test_nul_nested_in_list_rejected(self) -> None:
        with pytest.raises(ValueError, match="NUL character"):
            dumps_jsonb_str({"a": {"b": [{"c": "\x00"}]}})

    def test_jsonb_param_rejects_nul(self) -> None:
        with pytest.raises(ValueError, match="NUL character"):
            jsonb_param({"text": "a\x00b"})

    def test_jsonb_param_rejects_nul_nested(self) -> None:
        with pytest.raises(ValueError, match="NUL character"):
            jsonb_param({"outer": [{"inner": "\x00"}]})

    def test_jsonb_param_none_passes_through(self) -> None:
        assert jsonb_param(None) is None

    def test_jsonb_param_clean_value_unchanged(self) -> None:
        assert jsonb_param({"a": "b"}) == '{"a":"b"}'

    def test_literal_backslash_u0000_is_not_a_nul(self) -> None:
        """The cheap prefilter looks for the six characters orjson emits for a
        NUL, which are also what it emits for the *literal* text
        ``\\u0000``. jsonb stores that happily, so it must not be rejected."""
        assert dumps_jsonb_str({"text": "\\u0000"}) == '{"text":"\\\\u0000"}'

    def test_other_c0_controls_are_allowed(self) -> None:
        """Only NUL is fatal to jsonb; the rest of C0 round-trips fine."""
        assert dumps_jsonb_str({"text": "a\x01\x1f\tb"}) == '{"text":"a\\u0001\\u001f\\tb"}'

    def test_ordinary_value_unchanged(self) -> None:
        assert dumps_jsonb_str({"n": 1}) == dumps_str({"n": 1})


# ── the escape-parity differential defense ───────────────────────────────

# The oracle: the escape-parity rule re-derived from the contract (an
# occurrence is live iff the maximal backslash run immediately before it is
# even), written differently from the scan itself -- a backward scan over a
# find loop rather than tors's Rust implementation. Sharing no code with
# the scan is what makes a differential failure meaningful.
#
# The shape algebra, so the expectations below are checkable: payload bytes
# ``k`` backslashes followed by ``u0000`` contain exactly one needle match
# (the k-th backslash), and the run immediately before it is ``k - 1`` --
# so an ODD number of backslashes is a live NUL escape (JSON: ``\\u0000``)
# and an even number is the literal text ``u0000`` behind escaped
# backslashes, which jsonb accepts.
_NUL_ESCAPE = b"\\u0000"


def _oracle(data: bytes) -> bool:
    start = 0
    while True:
        pos = data.find(_NUL_ESCAPE, start)
        if pos == -1:
            return False
        run = pos
        while run > 0 and data[run - 1] == 0x5C:  # b"\\"
            run -= 1
        if (pos - run) % 2 == 0:
            return True
        start = pos + 1


def _escape_literals(n: int) -> bytes:
    """n escaped-literal occurrences (an odd -- one-backslash -- run before each match).

    The scan's worst shape: no match is live, so the scan must walk the
    whole payload and confirm every one of them.
    """
    return b'"' + b"\\\\u0000" * n + b'"'


# --- the adversarial shapes -------------------------------------------------


@pytest.mark.parametrize(
    ("data", "expected"),
    [
        # no backslash, no escape: the common clean result
        (b'"clean result payload"', False),
        # empty payload: the scan runs before the empty-bytes guard upstream
        (b"", False),
        # a live escape orjson actually emits for a real NUL: mid-payload
        (b'"mid\\u0000point"', True),
        # live at the very end and the very start of the payload
        (b'"terminal\\u0000"', True),
        (b'"\\u0000terminal"', True),
        # live at offset 0 of the whole payload (no preceding byte at all:
        # an empty run, 0 is even)
        (b'\\u0000"', True),
        # dense: every byte run is a live escape
        (b'""' + b"\\u0000" * 64, True),
        # escaped-literal: every match rejected, full walk, False
        (_escape_literals(64), False),
        # the run algebra from the differential note: odd k live, even k literal
        (b'"' + b"\\" + b"u0000" + b'"', True),  # k=1: the escape itself
        (b'"' + b"\\" * 2 + b"u0000" + b'"', False),  # k=2: literal text
        (b'"' + b"\\" * 3 + b"u0000" + b'"', True),  # k=3: \\ then \u0000
        (b'"' + b"\\" * 4 + b"u0000" + b'"', False),  # k=4: two escaped pairs
        (b'"' + b"\\" * 5 + b"u0000" + b'"', True),  # k=5: \\ \\ then \u0000
        # an escaped-literal run riding into a live escape
        (b'"' + b"\\\\u0000" + b"\\u0000" + b'"', True),
        # a live escape riding into an escaped-literal run
        (b'"' + b"\\u0000" + b"\\\\u0000" + b'"', True),
        # multibyte UTF-8 around the escape: byte offsets must not drift
        ('"héllo→\\u0000→wörld"'.encode(), True),
        ('"héllo→\\\\u0000→wörld"'.encode(), False),
        # the escape truncated at a multibyte boundary is not a match
        ("é".encode() + b"\\u0", False),
    ],
)
def test_named_adversarial_shapes_match_the_oracle(data: bytes, expected: bool) -> None:
    assert _encoded_has_nul(data) is expected
    assert _oracle(data) is expected, "oracle disagrees with the pin's expectation"


# --- randomized sweep -------------------------------------------------------


def _backslash_heavy_bytes() -> st.SearchStrategy[bytes]:
    """Byte strings over the alphabet that can actually move the verdict."""
    return st.lists(
        st.sampled_from(
            [
                b"\\",
                b"\\\\",
                b"u0000",
                b"\\u0000",
                b'"',
                b"a",
                "é".encode(),
                "→".encode(),
            ]
        ),
        max_size=60,
    ).map(b"".join)


@settings(max_examples=500, deadline=None)
@given(_backslash_heavy_bytes())
def test_randomized_backslash_heavy_sweep_matches_the_oracle(data: bytes) -> None:
    assert _encoded_has_nul(data) == _oracle(data)


# --- the consumers of the verdict -------------------------------------------


def test_dumps_jsonb_str_raises_the_pinned_error_for_a_live_nul() -> None:
    with pytest.raises(ValueError) as exc_info:
        dumps_jsonb_str({"k": "a\x00b"})
    assert str(exc_info.value) == NUL_JSONB_ERROR


def test_dumps_jsonb_str_rejects_a_real_nul_inside_a_backslash_rich_value() -> None:
    """A real NUL adjacent to backslash text: the parity rule must see it."""
    with pytest.raises(ValueError, match="NUL character"):
        dumps_jsonb_str({"k": "a\\\\\x00"})


@pytest.mark.parametrize("n_units", [9361, 9362, 9363])
def test_verdicts_hold_at_the_max_result_bytes_boundary(n_units: int) -> None:
    """The scan's verdict is stable across the MAX_RESULT_BYTES boundary.

    The terminal write scans result_bytes before the size bound is
    reported; payloads at and around 65536 bytes must classify the same,
    including the no-live-escape full walk at exactly the bound (9362
    seven-byte units + the two quote bytes).
    """
    payload = _escape_literals(n_units)
    assert len(payload) == 7 * n_units + 2
    assert _encoded_has_nul(payload) is False
    assert _oracle(payload) is False


@pytest.mark.parametrize("n_units", [9361, 9362, 9363])
def test_live_nul_is_detected_at_the_max_result_bytes_boundary(n_units: int) -> None:
    """A real NUL at the same three byte sizes must not ride through a
    size-dependent scan fast path that the escaped-literal cases cannot see."""
    size = 7 * n_units + 2
    payload = dumps("a" * (size - 8) + "\x00")

    assert len(payload) == size
    assert _encoded_has_nul(payload) is True
    assert _oracle(payload) is True


# ── JSON backend security invariants ────────────────────────────────────


class TestJsonBackendSecurityInvariants:
    """Behavioral regression tests for the meteorjson-backed JSON boundary."""

    def test_loads_rejects_released_memoryview_with_value_error(self) -> None:
        """A released memoryview raises ValueError cleanly instead of dereferencing freed memory."""
        mv = memoryview(b'{"ok":true}')
        mv.release()
        with pytest.raises(ValueError):
            loads(mv)

    def test_loads_rejects_excessive_nesting_depth_with_value_error(self) -> None:
        """Deeply nested documents fail with ValueError rather than overflowing the stack."""
        deep = "[" * 2000 + "]" * 2000
        with pytest.raises(ValueError, match="depth limit exceeded"):
            loads(deep)

    def test_importing_taskq_does_not_load_orjson(self) -> None:
        """Fresh interpreter import and distribution metadata exclude orjson."""
        import importlib.metadata
        import re
        import subprocess

        requires = importlib.metadata.requires("taskq-py") or []
        dep_names = {re.split(r"[\s\[<>=!~;]", req, maxsplit=1)[0].lower() for req in requires}
        assert "meteorjson" in dep_names
        assert "orjson" not in dep_names

        proc = subprocess.run(
            [
                sys.executable,
                "-c",
                (
                    "import sys, taskq, taskq._json; "
                    "assert taskq._json.loads(taskq._json.dumps({'ok': True})) == {'ok': True}; "
                    "assert 'orjson' not in sys.modules"
                ),
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, proc.stderr
