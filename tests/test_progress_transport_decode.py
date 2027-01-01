"""Regression tests for safe Redis progress-payload decode logging."""

import structlog.testing

from taskq.client._transport import _decode_stream_payload


def test_invalid_utf8_logs_decode_metadata_without_payload_bytes() -> None:
    payload = b"private-stream-content\xff"

    with structlog.testing.capture_logs() as logs:
        decoded = _decode_stream_payload(
            payload,
            channel_log_fields={"channel": "test-progress-channel"},
        )

    assert decoded is None
    assert len(logs) == 1
    assert logs[0]["event"] == "stream-event-decode-error"
    assert logs[0]["channel"] == "test-progress-channel"
    assert logs[0]["error_type"] == "UnicodeDecodeError"
    assert logs[0]["error_encoding"] == "utf-8"
    assert logs[0]["error_start"] == len(b"private-stream-content")
    assert logs[0]["error_end"] == len(b"private-stream-content") + 1
    assert logs[0]["error_reason"] == "invalid start byte"
    assert "private-stream-content" not in repr(logs)


def test_other_decode_exceptions_log_only_their_type() -> None:
    class BrokenString:
        def __str__(self) -> str:
            raise ValueError("private-string-content")

    with structlog.testing.capture_logs() as logs:
        decoded = _decode_stream_payload(
            BrokenString(),
            channel_log_fields={"channel": "test-progress-channel"},
        )

    assert decoded is None
    assert len(logs) == 1
    assert logs[0]["event"] == "stream-event-decode-error"
    assert logs[0]["error_type"] == "ValueError"
    assert "private-string-content" not in repr(logs)
