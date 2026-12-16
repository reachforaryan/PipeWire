"""Async Python producer/consumer client for PipeWire."""

from __future__ import annotations

import hashlib
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import httpx
import websockets

from pipewire.core.chunks import SequenceValidator
from pipewire.core.compression import get_codec
from pipewire.core.errors import (
    ChecksumMismatchError,
    DigestMismatchError,
    MalformedFrameError,
    PipeWireError,
    SizeMismatchError,
)
from pipewire.protocol import (
    FrameType,
    compute_crc32,
    decode_control,
    decode_data_frame,
    encode_control,
    encode_data_frame,
)


def _http_to_ws_url(base_url: str, path: str) -> str:
    base = base_url.rstrip("/")
    if base.startswith("https://"):
        ws_base = "wss://" + base[len("https://") :]
    elif base.startswith("http://"):
        ws_base = "ws://" + base[len("http://") :]
    else:
        ws_base = base
    return f"{ws_base}{path}"


def _raise_for_http_error(resp: httpx.Response) -> None:
    if resp.is_success:
        return
    try:
        body = resp.json()
        err = body.get("error")
        if isinstance(err, dict) and isinstance(err.get("code"), str):
            raise PipeWireError(
                str(err.get("message", resp.text)),
                code=err["code"],
                http_status=resp.status_code,
            )
    except ValueError:
        pass
    raise PipeWireError(
        f"HTTP {resp.status_code}: {resp.text}",
        code="http_error",
        http_status=resp.status_code,
    )


async def _iter_source(
    data: AsyncIterator[bytes] | bytes | Path,
    chunk_size: int,
) -> AsyncIterator[bytes]:
    if isinstance(data, bytes):
        for offset in range(0, len(data), chunk_size):
            yield data[offset : offset + chunk_size]
        return
    if isinstance(data, Path):
        with data.open("rb") as fh:
            while True:
                piece = fh.read(chunk_size)
                if not piece:
                    break
                yield piece
        return
    async for piece in data:
        if piece:
            yield piece


class PipeWireClient:
    """Async REST + WebSocket client for producing and consuming PipeWire streams."""

    def __init__(self, base_url: str, *, timeout_s: float = 30.0) -> None:
        self._base_url = base_url.rstrip("/")
        self._timeout_s = timeout_s
        self._http = httpx.AsyncClient(base_url=self._base_url, timeout=timeout_s)

    async def __aenter__(self) -> PipeWireClient:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        await self._http.aclose()

    async def create_stream(
        self,
        *,
        content_type: str = "application/octet-stream",
        expected_size: int | None = None,
        metadata: dict[str, str] | None = None,
        codec: str = "zstd",
        level: int | None = None,
        chunk_size: int | None = None,
        min_consumers: int = 1,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "content_type": content_type,
            "expected_size": expected_size,
            "metadata": metadata or {},
            "compression": {"codec": codec, "level": level},
            "min_consumers": min_consumers,
        }
        if chunk_size is not None:
            payload["chunk_size"] = chunk_size
        resp = await self._http.post("/api/streams", json=payload)
        _raise_for_http_error(resp)
        result: dict[str, Any] = resp.json()
        return result

    async def get_stream(self, stream_id: str) -> dict[str, Any]:
        resp = await self._http.get(f"/api/streams/{stream_id}")
        _raise_for_http_error(resp)
        result: dict[str, Any] = resp.json()
        return result

    async def list_streams(self, state: str | None = None) -> list[dict[str, Any]]:
        params = {"state": state} if state is not None else None
        resp = await self._http.get("/api/streams", params=params)
        _raise_for_http_error(resp)
        result: list[dict[str, Any]] = resp.json()
        return result

    async def close_stream(self, stream_id: str, producer_token: str) -> dict[str, Any]:
        resp = await self._http.post(
            f"/api/streams/{stream_id}/close",
            headers={"Authorization": f"Bearer {producer_token}"},
        )
        _raise_for_http_error(resp)
        result: dict[str, Any] = resp.json()
        return result

    async def cancel_stream(self, stream_id: str, producer_token: str) -> dict[str, Any]:
        resp = await self._http.post(
            f"/api/streams/{stream_id}/cancel",
            headers={"Authorization": f"Bearer {producer_token}"},
        )
        _raise_for_http_error(resp)
        result: dict[str, Any] = resp.json()
        return result

    async def snapshot(self) -> dict[str, Any]:
        resp = await self._http.get("/api/snapshot")
        _raise_for_http_error(resp)
        result: dict[str, Any] = resp.json()
        return result

    async def produce(
        self,
        stream_id: str,
        producer_token: str,
        data: AsyncIterator[bytes] | bytes | Path,
        *,
        frame_size: int | None = None,
    ) -> dict[str, Any]:
        """Stream bytes to a PipeWire producer endpoint and verify completion."""
        url = _http_to_ws_url(self._base_url, f"/ws/streams/{stream_id}/produce")
        headers = {"Authorization": f"Bearer {producer_token}"}

        async with websockets.connect(url, additional_headers=headers, max_size=None) as ws:
            ready: dict[str, Any] | None = None
            while ready is None:
                raw = await ws.recv()
                if not isinstance(raw, str):
                    raise MalformedFrameError("Expected JSON control message before ready")
                ctrl = decode_control(raw)
                if ctrl["type"] == "waiting":
                    continue
                if ctrl["type"] == "ready":
                    ready = ctrl
                    break
                if ctrl["type"] == "error":
                    raise PipeWireError(str(ctrl.get("message", "")), code=str(ctrl.get("code")))
                raise MalformedFrameError(f"Unexpected control message: {ctrl['type']!r}")

            send_size = frame_size if frame_size is not None else int(ready["chunk_size"])
            hasher = hashlib.sha256()
            total_bytes = 0
            seq = 0

            async for piece in _iter_source(data, send_size):
                hasher.update(piece)
                total_bytes += len(piece)
                frame = encode_data_frame(FrameType.DATA_IN, seq, piece)
                await ws.send(frame)
                seq += 1

            await ws.send(
                encode_control(
                    {
                        "type": "complete",
                        "total_bytes": total_bytes,
                        "sha256": hasher.hexdigest(),
                    }
                )
            )

            final_raw = await ws.recv()
            if not isinstance(final_raw, str):
                raise MalformedFrameError("Expected JSON completion message")
            final_ctrl = decode_control(final_raw)
            if final_ctrl["type"] == "completed":
                return final_ctrl
            if final_ctrl["type"] == "error":
                raise PipeWireError(
                    str(final_ctrl.get("message", "")),
                    code=str(final_ctrl.get("code", "internal_error")),
                )
            raise MalformedFrameError(f"Unexpected final message: {final_ctrl['type']!r}")

    async def consume(
        self,
        stream_id: str,
        consumer_token: str,
    ) -> AsyncIterator[bytes]:
        """Consume a stream, verifying seq, CRC32, decompression, size, and SHA-256."""
        url = _http_to_ws_url(self._base_url, f"/ws/streams/{stream_id}/consume")
        headers = {"Authorization": f"Bearer {consumer_token}"}

        async with websockets.connect(url, additional_headers=headers, max_size=None) as ws:
            hello_raw = await ws.recv()
            if not isinstance(hello_raw, str):
                raise MalformedFrameError("Expected JSON hello message")
            hello = decode_control(hello_raw)
            if hello["type"] == "error":
                raise PipeWireError(
                    str(hello.get("message", "")),
                    code=str(hello.get("code", "internal_error")),
                )
            if hello["type"] != "hello":
                raise MalformedFrameError(f"Expected hello message, got {hello['type']!r}")

            codec = get_codec(str(hello["codec"]), hello.get("level"))
            decompressor = codec.new_decompressor()
            seq_validator = SequenceValidator()
            hasher = hashlib.sha256()
            total_bytes = 0

            while True:
                msg = await ws.recv()
                if isinstance(msg, bytes):
                    wire = decode_data_frame(msg, expected_type=FrameType.DATA_OUT)
                    seq_validator.check(wire.seq)
                    actual_crc = compute_crc32(wire.payload)
                    if actual_crc != wire.crc32:
                        raise ChecksumMismatchError(
                            f"Consumer CRC32 mismatch on seq {wire.seq}: "
                            f"expected {wire.crc32:#x}, got {actual_crc:#x}"
                        )
                    decompressed = decompressor.decompress(wire.payload)
                    if wire.orig_size > 0 and len(decompressed) != wire.orig_size:
                        raise SizeMismatchError(
                            f"Decompressed size {len(decompressed)} != orig_size {wire.orig_size} "
                            f"on seq {wire.seq}"
                        )
                    if decompressed:
                        hasher.update(decompressed)
                        total_bytes += len(decompressed)
                        yield decompressed
                else:
                    ctrl = decode_control(msg)
                    ctrl_type = ctrl["type"]
                    if ctrl_type == "end":
                        decompressor.finish()
                        expected_total = int(ctrl["total_bytes"])
                        expected_sha = str(ctrl["sha256"])
                        if total_bytes != expected_total:
                            raise SizeMismatchError(
                                f"Reconstructed size {total_bytes} != end.total_bytes "
                                f"{expected_total}"
                            )
                        actual_sha = hasher.hexdigest()
                        if actual_sha != expected_sha:
                            raise DigestMismatchError(
                                f"Reconstructed SHA-256 {actual_sha} != end.sha256 {expected_sha}"
                            )
                        return
                    if ctrl_type == "error":
                        raise PipeWireError(
                            str(ctrl.get("message", "")),
                            code=str(ctrl.get("code", "internal_error")),
                        )
                    raise MalformedFrameError(f"Unexpected consumer control message: {ctrl_type!r}")

    async def consume_to_file(
        self,
        stream_id: str,
        consumer_token: str,
        output_path: Path,
    ) -> int:
        """Stream decompressed bytes directly into output_path and return bytes written."""
        written = 0
        with output_path.open("wb") as fh:
            async for chunk in self.consume(stream_id, consumer_token):
                fh.write(chunk)
                written += len(chunk)
        return written
