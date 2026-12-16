"""Unit tests for PipeWireClient helpers and HTTP error handling."""

from __future__ import annotations

from pathlib import Path

import httpx
import pytest

from pipewire.client import _http_to_ws_url, _iter_source, _raise_for_http_error
from pipewire.core.errors import PipeWireError


def test_http_to_ws_url() -> None:
    assert _http_to_ws_url("http://127.0.0.1:8000/", "/ws/x") == "ws://127.0.0.1:8000/ws/x"
    assert _http_to_ws_url("https://example.com", "/ws/x") == "wss://example.com/ws/x"


def test_raise_for_http_error_parses_pipewire_error() -> None:
    req = httpx.Request("GET", "http://test/api/streams/missing")
    resp = httpx.Response(
        404,
        json={"error": {"code": "stream_not_found", "message": "not found"}},
        request=req,
    )
    with pytest.raises(PipeWireError) as exc_info:
        _raise_for_http_error(resp)
    assert exc_info.value.code == "stream_not_found"
    assert exc_info.value.http_status == 404


@pytest.mark.asyncio
async def test_iter_source_bytes_and_file(tmp_path: Path) -> None:
    chunks_from_bytes = [c async for c in _iter_source(b"abcdefghij", 4)]
    assert chunks_from_bytes == [b"abcd", b"efgh", b"ij"]

    sample = tmp_path / "sample.bin"
    sample.write_bytes(b"0123456789")
    chunks_from_file = [c async for c in _iter_source(sample, 3)]
    assert chunks_from_file == [b"012", b"345", b"678", b"9"]
