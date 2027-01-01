"""Tests for the supported JSON serialization module."""

from __future__ import annotations

import taskq._json as _json_impl
import taskq.serialization as serialization


def test_public_module_reexports_supported_helpers() -> None:
    """The public names remain the same tested implementations."""
    assert serialization.__all__ == ["dumps", "dumps_jsonb_str", "dumps_str", "loads"]
    assert serialization.dumps is _json_impl.dumps
    assert serialization.dumps_str is _json_impl.dumps_str
    assert serialization.dumps_jsonb_str is _json_impl.dumps_jsonb_str
    assert serialization.loads is _json_impl.loads


def test_public_helpers_round_trip_json_values() -> None:
    """Bytes and text encodings both decode to the original JSON shape."""
    payload = {"attempt": 3, "actor": "upload", "tags": ["safe", "public"]}

    encoded = serialization.dumps(payload)

    assert isinstance(encoded, bytes)
    assert serialization.loads(encoded) == payload
    assert serialization.loads(serialization.dumps_str(payload)) == payload
    assert serialization.loads(serialization.dumps_jsonb_str(payload)) == payload


def test_jsonb_text_helper_rejects_nul_characters() -> None:
    """The public JSONB helper enforces PostgreSQL's NUL restriction."""
    try:
        serialization.dumps_jsonb_str({"name": "bad\x00value"})
    except ValueError as exc:
        assert "NUL character" in str(exc)
    else:
        raise AssertionError("JSONB serialization accepted a NUL character")
