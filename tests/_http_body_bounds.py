"""Shared request-body streams and oversized form bodies for HTTP boundary tests.

The enqueue, SAML callback, and logout suites drive the same chunked-stream
and oversized body shapes through real ASGI transports. Keeping them here
prevents the request-shape semantics and size caps from drifting between
modules.
"""

from __future__ import annotations

from collections.abc import Sequence

import httpx

__all__ = [
    "TrackingChunkStream",
    "oversized_chunked_multipart",
    "oversized_chunked_urlencoded",
    "oversized_multipart_body",
    "oversized_urlencoded_body",
]


class TrackingChunkStream(httpx.AsyncByteStream):
    """Chunked request body that records how many chunks the server pulled."""

    def __init__(self, chunks: Sequence[bytes]) -> None:
        self._chunks = list(chunks)
        self._index = 0

    @property
    def chunks_read(self) -> int:
        return self._index

    def __aiter__(self) -> TrackingChunkStream:
        return self

    async def __anext__(self) -> bytes:
        if self._index >= len(self._chunks):
            raise StopAsyncIteration
        chunk = self._chunks[self._index]
        self._index += 1
        return chunk

    async def aclose(self) -> None:
        return None


def oversized_urlencoded_body() -> bytes:
    """Four 512 KiB fields (~2 MiB total), above every configured body cap.

    Sent with a declared ``Content-Length``, so a total-body limit refuses it
    before the form parser starts. The body also exceeds both the callback's
    1 MiB form bounds and the logout's 16 KiB ``max_part_size``, so a parser
    that ran anyway would still refuse it.
    """
    field = "a" * (512 * 1024)
    return "&".join(f"f{i}={field}" for i in range(4)).encode("ascii")


def oversized_chunked_urlencoded() -> list[bytes]:
    """Thirty-two 64 KiB chunks (~2 MiB total) without Content-Length."""
    chunk = b"a" * (64 * 1024)
    return [b"f0=" + chunk, *(f"&f{i}=".encode("ascii") + chunk for i in range(1, 32))]


def oversized_multipart_body(boundary: str) -> tuple[str, bytes]:
    """Declared-length multipart upload carrying a 2 MiB file part."""
    body = (
        (
            f"--{boundary}\r\n"
            'Content-Disposition: form-data; name="file"; filename="oversized.bin"\r\n'
            "Content-Type: application/octet-stream\r\n\r\n"
        ).encode("ascii")
        + (b"x" * (2 * 1024 * 1024))
        + f"\r\n--{boundary}--\r\n".encode("ascii")
    )
    return f"multipart/form-data; boundary={boundary}", body


def oversized_chunked_multipart(boundary: str) -> list[bytes]:
    """Chunked multipart upload that constructs a file part before overflow.

    No ``Content-Length`` is declared. The first chunk carries the complete
    part headers plus a little file data, so the parser has already built an
    ``UploadFile`` before later chunks push the request past the configured
    limit; a parser-error cleanup path is then exercised with a live upload.
    """
    header = (
        f"--{boundary}\r\n"
        'Content-Disposition: form-data; name="file"; filename="streamed.bin"\r\n'
        "Content-Type: application/octet-stream\r\n\r\n"
    ).encode("ascii")
    chunks = [header + b"x" * (4 * 1024)]
    total = len(chunks[0])
    data_chunk = b"x" * (64 * 1024)
    while total <= 2 * 1024 * 1024:
        chunks.append(data_chunk)
        total += len(data_chunk)
    chunks.append(f"\r\n--{boundary}--\r\n".encode("ascii"))
    return chunks
