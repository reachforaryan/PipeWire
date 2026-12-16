"""End-to-end integration tests against a real uvicorn PipeWireServer."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import socket
from collections.abc import AsyncIterator
from typing import Any

import pytest
import websockets
from fastapi import FastAPI

from pipewire.client import PipeWireClient
from pipewire.config import Settings
from pipewire.core.errors import PipeWireError
from pipewire.protocol import (
    FrameType,
    decode_control,
    encode_control,
    encode_data_frame,
)
from pipewire.server import PipeWireServer


def _ws_url(base_url: str, path: str) -> str:
    return base_url.replace("http://", "ws://", 1) + path


async def _collect_consumer(client: PipeWireClient, stream_id: str, consumer_token: str) -> bytes:
    parts = bytearray()
    async for chunk in client.consume(stream_id, consumer_token):
        parts.extend(chunk)
    return bytes(parts)


async def _wait_for_stream_state(
    client: PipeWireClient, stream_id: str, expected_state: str, *, timeout_s: float = 5.0
) -> dict[str, Any]:
    async with asyncio.timeout(timeout_s):
        while True:
            info = await client.get_stream(stream_id)
            if info["state"] == expected_state:
                return info
            await asyncio.sleep(0.02)


@pytest.mark.parametrize("codec,level", [("zstd", 3), ("none", None)])
async def test_end_to_end_binary_transfer(
    live_server: tuple[str, FastAPI, PipeWireServer],
    codec: str,
    level: int | None,
) -> None:
    base_url, app, _ = live_server
    payload = (b"PipeWire streaming payload! " * 10_000) + b"tail-bytes"
    expected_sha = hashlib.sha256(payload).hexdigest()

    async with asyncio.timeout(15.0), PipeWireClient(base_url) as client:
        created = await client.create_stream(
            expected_size=len(payload),
            codec=codec,
            level=level,
            chunk_size=16_384,
            min_consumers=1,
        )
        stream_id = created["stream"]["id"]
        prod_token = created["producer_token"]
        cons_token = created["consumer_token"]

        cons_task = asyncio.create_task(_collect_consumer(client, stream_id, cons_token))
        prod_result = await client.produce(stream_id, prod_token, payload, frame_size=10_000)
        reconstructed = await cons_task

        assert reconstructed == payload
        assert prod_result["bytes_in"] == len(payload)
        assert prod_result["sha256"] == expected_sha
        if codec == "zstd":
            assert prod_result["bytes_out"] < len(payload)

        info = await _wait_for_stream_state(client, stream_id, "completed")
        assert info["sha256"] == expected_sha
        assert info["bytes_in"] == len(payload)
        assert app.state.manager.budget.in_use == 0


@pytest.mark.parametrize("payload", [b"", b"X", b"unknown-length-stream-" * 2048])
async def test_unknown_length_empty_and_single_byte_streams(
    live_server: tuple[str, FastAPI, PipeWireServer],
    payload: bytes,
) -> None:
    base_url, app, _ = live_server
    expected_sha = hashlib.sha256(payload).hexdigest()

    async with asyncio.timeout(15.0), PipeWireClient(base_url) as client:
        created = await client.create_stream(
            expected_size=None,
            codec="zstd",
            level=1,
            chunk_size=8_192,
            min_consumers=1,
        )
        stream_id = created["stream"]["id"]

        cons_task = asyncio.create_task(
            _collect_consumer(client, stream_id, created["consumer_token"])
        )
        prod_result = await client.produce(stream_id, created["producer_token"], payload)
        reconstructed = await cons_task

        assert reconstructed == payload
        assert prod_result["bytes_in"] == len(payload)
        assert prod_result["sha256"] == expected_sha
        assert app.state.manager.budget.in_use == 0


async def test_multiple_concurrent_producers(
    live_server: tuple[str, FastAPI, PipeWireServer],
) -> None:
    base_url, app, _ = live_server
    configs: list[tuple[str, int | None, bytes]] = [
        ("zstd", 1, bytes((i * 13) % 251 for i in range(150_000))),
        ("zstd", 3, (b"compressible-alpha-" * 8_000)),
        ("zstd", 6, (b"compressible-beta-1234567890" * 6_000)),
        ("none", None, bytes((i * 29 + 7) % 256 for i in range(120_000))),
    ]

    async def _run_one(codec: str, level: int | None, payload: bytes) -> None:
        async with PipeWireClient(base_url) as client:
            created = await client.create_stream(
                expected_size=len(payload),
                codec=codec,
                level=level,
                chunk_size=16_384,
                min_consumers=1,
            )
            stream_id = created["stream"]["id"]
            cons_task = asyncio.create_task(
                _collect_consumer(client, stream_id, created["consumer_token"])
            )
            prod_res = await client.produce(stream_id, created["producer_token"], payload)
            received = await cons_task
            assert received == payload
            assert prod_res["sha256"] == hashlib.sha256(payload).hexdigest()

    async with asyncio.timeout(20.0):
        await asyncio.gather(*(_run_one(c, lvl, data) for c, lvl, data in configs))

    assert app.state.manager.budget.in_use == 0


async def test_fanout_multiple_consumers(
    live_server: tuple[str, FastAPI, PipeWireServer],
) -> None:
    base_url, app, _ = live_server
    payload = (b"fanout-data-block-" * 15_000) + b"end"

    async with asyncio.timeout(15.0), PipeWireClient(base_url) as client:
        created = await client.create_stream(
            expected_size=len(payload),
            codec="zstd",
            level=3,
            chunk_size=16_384,
            min_consumers=3,
        )
        stream_id = created["stream"]["id"]
        cons_token = created["consumer_token"]

        cons_tasks = [
            asyncio.create_task(_collect_consumer(client, stream_id, cons_token)) for _ in range(3)
        ]
        prod_res = await client.produce(stream_id, created["producer_token"], payload)
        results = await asyncio.gather(*cons_tasks)

        assert all(r == payload for r in results)
        assert prod_res["bytes_in"] == len(payload)
        assert app.state.manager.budget.in_use == 0


async def test_slow_consumer_backpressure_and_eviction(server_factory: Any) -> None:
    settings = Settings(
        log_level="WARNING",
        slow_consumer_timeout_s=0.4,
        buffer_max_items=2,
        buffer_max_bytes=16_384,
        global_buffer_bytes=65_536,
    )
    async with server_factory(settings) as (base_url, app, _):
        # Small chunk size + capped client SO_RCVBUF (before connect) so TCP backpressure triggers.
        block = bytes((i * 37 + (i >> 3)) % 256 for i in range(8_192))
        total_blocks = 512
        expected_payload = block * total_blocks

        async def _gen_blocks() -> AsyncIterator[bytes]:
            for _ in range(total_blocks):
                yield block

        async with asyncio.timeout(15.0), PipeWireClient(base_url) as client:
            created = await client.create_stream(
                expected_size=len(expected_payload),
                codec="none",
                chunk_size=8_192,
                min_consumers=2,
            )
            stream_id = created["stream"]["id"]
            cons_token = created["consumer_token"]

            fast_task = asyncio.create_task(_collect_consumer(client, stream_id, cons_token))

            # Stalled consumer: completes WS handshake, reads hello, then stops reading entirely.
            slow_error_code: str | None = None
            stalled_ready = asyncio.Event()

            async def _stalled_consumer() -> None:
                nonlocal slow_error_code
                import base64
                import os

                port = int(base_url.rsplit(":", 1)[1])
                raw_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                raw_sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
                raw_sock.connect(("127.0.0.1", port))
                raw_sock.setblocking(False)
                reader, writer = await asyncio.open_connection(sock=raw_sock)
                try:
                    ws_key = base64.b64encode(os.urandom(16)).decode("ascii")
                    req = (
                        f"GET /ws/streams/{stream_id}/consume HTTP/1.1\r\n"
                        f"Host: 127.0.0.1:{port}\r\n"
                        f"Upgrade: websocket\r\n"
                        f"Connection: Upgrade\r\n"
                        f"Sec-WebSocket-Key: {ws_key}\r\n"
                        f"Sec-WebSocket-Version: 13\r\n"
                        f"Authorization: Bearer {cons_token}\r\n\r\n"
                    ).encode("ascii")
                    writer.write(req)
                    await writer.drain()
                    # Read HTTP 101 response headers.
                    header_data = await reader.readuntil(b"\r\n\r\n")
                    assert b"101" in header_data
                    # Stop reading from the socket so TCP backpressure propagates to the server.
                    stalled_ready.set()
                    await asyncio.sleep(1.0)
                    # Drain until EOF and verify the server sent the slow_consumer error JSON.
                    remaining = await reader.read()
                    if b'"slow_consumer"' in remaining:
                        slow_error_code = "slow_consumer"
                finally:
                    writer.close()
                    await writer.wait_closed()

            slow_task = asyncio.create_task(_stalled_consumer())
            await stalled_ready.wait()
            prod_res = await client.produce(stream_id, created["producer_token"], _gen_blocks())
            fast_received = await fast_task
            await slow_task

            assert fast_received == expected_payload
            assert prod_res["bytes_in"] == len(expected_payload)
            assert app.state.manager.totals.slow_consumer_disconnects >= 1
            assert slow_error_code == "slow_consumer"
            assert app.state.manager.budget.in_use == 0


async def test_producer_disconnect_mid_stream(
    live_server: tuple[str, FastAPI, PipeWireServer],
) -> None:
    base_url, app, _ = live_server

    async with asyncio.timeout(15.0), PipeWireClient(base_url) as client:
        created = await client.create_stream(
            expected_size=None,
            codec="zstd",
            level=1,
            chunk_size=4_096,
            min_consumers=1,
        )
        stream_id = created["stream"]["id"]
        prod_token = created["producer_token"]
        cons_token = created["consumer_token"]

        cons_task = asyncio.create_task(_collect_consumer(client, stream_id, cons_token))

        prod_url = _ws_url(base_url, f"/ws/streams/{stream_id}/produce")
        async with websockets.connect(
            prod_url, additional_headers={"Authorization": f"Bearer {prod_token}"}
        ) as ws:
            while True:
                raw = await ws.recv()
                assert isinstance(raw, str)
                if decode_control(raw)["type"] == "ready":
                    break
            await ws.send(encode_data_frame(FrameType.DATA_IN, 0, b"partial-data-" * 100))
            # Close without sending `complete`.

        with pytest.raises(PipeWireError) as exc_info:
            await cons_task
        assert exc_info.value.code == "producer_disconnected"

        info = await _wait_for_stream_state(client, stream_id, "failed")
        assert info["error"]["code"] == "producer_disconnected"
        assert app.state.manager.budget.in_use == 0


@pytest.mark.parametrize(
    "fault,expected_code",
    [
        ("bad_crc", "checksum_mismatch"),
        ("seq_gap", "sequence_gap"),
        ("bad_digest", "digest_mismatch"),
        ("bad_size", "size_mismatch"),
    ],
)
async def test_integrity_errors(
    live_server: tuple[str, FastAPI, PipeWireServer],
    fault: str,
    expected_code: str,
) -> None:
    base_url, app, _ = live_server

    async with asyncio.timeout(15.0), PipeWireClient(base_url) as client:
        created = await client.create_stream(
            expected_size=None,
            codec="none",
            chunk_size=4_096,
            min_consumers=1,
        )
        stream_id = created["stream"]["id"]
        prod_token = created["producer_token"]
        cons_token = created["consumer_token"]

        cons_task = asyncio.create_task(_collect_consumer(client, stream_id, cons_token))

        prod_url = _ws_url(base_url, f"/ws/streams/{stream_id}/produce")
        prod_err_code: str | None = None
        async with websockets.connect(
            prod_url, additional_headers={"Authorization": f"Bearer {prod_token}"}
        ) as ws:
            while True:
                raw = await ws.recv()
                assert isinstance(raw, str)
                if decode_control(raw)["type"] == "ready":
                    break

            payload = b"hello-integrity-check"
            if fault == "bad_crc":
                good = encode_data_frame(FrameType.DATA_IN, 0, payload)
                # Flip CRC32 bytes at offset 12..16.
                bad_crc_frame = good[:12] + bytes(b ^ 0xFF for b in good[12:16]) + good[16:]
                await ws.send(bad_crc_frame)
            elif fault == "seq_gap":
                await ws.send(encode_data_frame(FrameType.DATA_IN, 0, payload))
                await ws.send(encode_data_frame(FrameType.DATA_IN, 2, payload))
            elif fault == "bad_digest":
                await ws.send(encode_data_frame(FrameType.DATA_IN, 0, payload))
                await ws.send(
                    encode_control(
                        {
                            "type": "complete",
                            "total_bytes": len(payload),
                            "sha256": "0" * 64,
                        }
                    )
                )
            elif fault == "bad_size":
                await ws.send(encode_data_frame(FrameType.DATA_IN, 0, payload))
                await ws.send(
                    encode_control(
                        {
                            "type": "complete",
                            "total_bytes": len(payload) + 99,
                            "sha256": hashlib.sha256(payload).hexdigest(),
                        }
                    )
                )

            try:
                resp = await ws.recv()
                if isinstance(resp, str):
                    ctrl = decode_control(resp)
                    if ctrl["type"] == "error":
                        prod_err_code = str(ctrl["code"])
            except websockets.ConnectionClosed:
                pass

        with pytest.raises(PipeWireError) as cons_exc:
            await cons_task
        assert cons_exc.value.code == expected_code
        assert prod_err_code == expected_code

        info = await _wait_for_stream_state(client, stream_id, "failed")
        assert info["error"]["code"] == expected_code
        assert app.state.manager.budget.in_use == 0


async def test_cancellation_via_rest_and_producer_abort(
    live_server: tuple[str, FastAPI, PipeWireServer],
) -> None:
    base_url, app, _ = live_server

    async with asyncio.timeout(15.0), PipeWireClient(base_url) as client:
        # 1) REST cancel while active
        created = await client.create_stream(codec="none", chunk_size=4_096, min_consumers=1)
        stream_id = created["stream"]["id"]
        prod_token = created["producer_token"]
        cons_token = created["consumer_token"]

        cons_task = asyncio.create_task(_collect_consumer(client, stream_id, cons_token))
        prod_url = _ws_url(base_url, f"/ws/streams/{stream_id}/produce")
        async with websockets.connect(
            prod_url, additional_headers={"Authorization": f"Bearer {prod_token}"}
        ) as ws:
            while True:
                raw = await ws.recv()
                assert isinstance(raw, str)
                if decode_control(raw)["type"] == "ready":
                    break
            await ws.send(encode_data_frame(FrameType.DATA_IN, 0, b"before-cancel"))
            cancel_info = await client.cancel_stream(stream_id, prod_token)
            assert cancel_info["state"] == "cancelled"

        with pytest.raises(PipeWireError) as exc1:
            await cons_task
        assert exc1.value.code == "cancelled_by_user"

        # 2) Producer abort control message
        created2 = await client.create_stream(codec="none", chunk_size=4_096, min_consumers=1)
        stream_id2 = created2["stream"]["id"]
        prod_token2 = created2["producer_token"]
        cons_token2 = created2["consumer_token"]

        cons_task2 = asyncio.create_task(_collect_consumer(client, stream_id2, cons_token2))
        prod_url2 = _ws_url(base_url, f"/ws/streams/{stream_id2}/produce")
        async with websockets.connect(
            prod_url2, additional_headers={"Authorization": f"Bearer {prod_token2}"}
        ) as ws2:
            while True:
                raw = await ws2.recv()
                assert isinstance(raw, str)
                if decode_control(raw)["type"] == "ready":
                    break
            await ws2.send(encode_data_frame(FrameType.DATA_IN, 0, b"before-abort"))
            await ws2.send(encode_control({"type": "abort", "reason": "client requested"}))
            with contextlib.suppress(websockets.ConnectionClosed):
                await ws2.recv()

        with pytest.raises(PipeWireError) as exc2:
            await cons_task2
        assert exc2.value.code == "cancelled_by_producer"

        info2 = await _wait_for_stream_state(client, stream_id2, "cancelled")
        assert info2["error"]["code"] == "cancelled_by_producer"
        assert app.state.manager.budget.in_use == 0


async def test_dashboard_websocket_live_snapshot(server_factory: Any) -> None:
    settings = Settings(log_level="WARNING", snapshot_interval_s=0.1)
    async with server_factory(settings) as (base_url, _, _):
        dash_url = _ws_url(base_url, "/ws/dashboard")
        payload = b"dashboard-observability-test-" * 1_000

        async with (
            asyncio.timeout(15.0),
            websockets.connect(dash_url) as dash_ws,
            PipeWireClient(base_url) as client,
        ):
            first_raw = await dash_ws.recv()
            assert isinstance(first_raw, str)
            snap0 = json.loads(first_raw)
            assert "totals" in snap0
            assert "streams" in snap0
            assert snap0["connections"]["dashboards"] >= 1

            created = await client.create_stream(
                expected_size=len(payload), codec="zstd", level=1, min_consumers=1
            )
            stream_id = created["stream"]["id"]
            cons_task = asyncio.create_task(
                _collect_consumer(client, stream_id, created["consumer_token"])
            )
            await client.produce(stream_id, created["producer_token"], payload)
            assert await cons_task == payload

            # Wait for a snapshot reflecting the completed stream.
            matched = False
            for _ in range(30):
                raw = await dash_ws.recv()
                assert isinstance(raw, str)
                snap = json.loads(raw)
                if snap["totals"]["streams_completed"] >= 1 and any(
                    s["id"] == stream_id and s["state"] == "completed" for s in snap["streams"]
                ):
                    matched = True
                    break
            assert matched, "Dashboard snapshot did not reflect completed stream"


async def test_graceful_server_shutdown_with_active_stream(server_factory: Any) -> None:
    settings = Settings(log_level="WARNING", shutdown_grace_s=0.15)
    async with (
        server_factory(settings) as (base_url, _, server),
        asyncio.timeout(15.0),
        PipeWireClient(base_url) as client,
    ):
        created = await client.create_stream(codec="none", chunk_size=4_096, min_consumers=1)
        stream_id = created["stream"]["id"]
        prod_token = created["producer_token"]
        cons_token = created["consumer_token"]

        cons_task = asyncio.create_task(_collect_consumer(client, stream_id, cons_token))
        prod_url = _ws_url(base_url, f"/ws/streams/{stream_id}/produce")
        async with websockets.connect(
            prod_url, additional_headers={"Authorization": f"Bearer {prod_token}"}
        ) as ws:
            while True:
                raw = await ws.recv()
                assert isinstance(raw, str)
                if decode_control(raw)["type"] == "ready":
                    break
            await ws.send(encode_data_frame(FrameType.DATA_IN, 0, b"in-flight-chunk"))
            # Trigger graceful server shutdown while stream is still open.
            server.should_exit = True

            with pytest.raises(PipeWireError) as cons_exc:
                await cons_task
            assert cons_exc.value.code == "server_shutdown"
