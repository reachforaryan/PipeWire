"""Load tests proving bounded memory and buffer budget enforcement."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import socket
from collections.abc import AsyncIterator

import psutil
import pytest
from fastapi import FastAPI

from pipewire.api.app import create_app
from pipewire.client import PipeWireClient
from pipewire.config import Settings
from pipewire.server import PipeWireServer, build_server

pytestmark = pytest.mark.load


@contextlib.asynccontextmanager
async def _run_server(
    settings: Settings,
) -> AsyncIterator[tuple[str, FastAPI, PipeWireServer]]:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind(("127.0.0.1", 0))
    sock.listen(128)
    port = int(sock.getsockname()[1])
    cfg = settings.model_copy(update={"host": "127.0.0.1", "port": port})
    app = create_app(cfg)
    server = build_server(cfg, app=app)
    server.install_signal_handlers = lambda: None  # type: ignore[method-assign]
    serve_task = asyncio.create_task(server.serve(sockets=[sock]))
    try:
        async with asyncio.timeout(10.0):
            while not server.started:
                if serve_task.done():
                    serve_task.result()
                await asyncio.sleep(0.01)
        yield f"http://127.0.0.1:{port}", app, server
    finally:
        server.should_exit = True
        try:
            async with asyncio.timeout(10.0):
                await serve_task
        except TimeoutError:
            serve_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await serve_task
        finally:
            sock.close()


def _make_block(seed: int, size: int) -> bytes:
    """Deterministic semi-compressible block."""
    pattern = bytes((i * 31 + seed) % 251 for i in range(1024))
    repeats = (size // len(pattern)) + 1
    return (pattern * repeats)[:size]


async def _stream_blocks(total_bytes: int, chunk_size: int) -> AsyncIterator[bytes]:
    block = _make_block(7, chunk_size)
    remaining = total_bytes
    while remaining > 0:
        n = min(remaining, chunk_size)
        yield block if n == chunk_size else block[:n]
        remaining -= n


def _expected_sha256(total_bytes: int, chunk_size: int) -> str:
    block = _make_block(7, chunk_size)
    hasher = hashlib.sha256()
    remaining = total_bytes
    while remaining > 0:
        n = min(remaining, chunk_size)
        hasher.update(block if n == chunk_size else block[:n])
        remaining -= n
    return hasher.hexdigest()


@pytest.mark.parametrize(
    "total_mib,chunk_size,codec,level",
    [
        (8, 16_384, "none", None),
        (8, 65_536, "zstd", 1),
        (32, 65_536, "zstd", 3),
    ],
)
async def test_memory_stays_bounded_above_buffer_budget(
    total_mib: int,
    chunk_size: int,
    codec: str,
    level: int | None,
) -> None:
    total_bytes = total_mib * 1024 * 1024
    buffer_max_bytes = 262_144
    global_buffer_bytes = 524_288
    settings = Settings(
        log_level="WARNING",
        buffer_max_items=16,
        buffer_max_bytes=buffer_max_bytes,
        global_buffer_bytes=global_buffer_bytes,
    )

    proc = psutil.Process()
    expected_sha = _expected_sha256(total_bytes, chunk_size)

    async with _run_server(settings) as (base_url, app, _):
        rss_before = proc.memory_info().rss
        peak_rss = rss_before

        async def _consume_and_hash(
            client: PipeWireClient, stream_id: str, cons_token: str
        ) -> tuple[int, str]:
            nonlocal peak_rss
            hasher = hashlib.sha256()
            received = 0
            async for chunk in client.consume(stream_id, cons_token):
                hasher.update(chunk)
                received += len(chunk)
                if received % (1024 * 1024) < len(chunk):
                    rss_now = proc.memory_info().rss
                    if rss_now > peak_rss:
                        peak_rss = rss_now
            return received, hasher.hexdigest()

        async with asyncio.timeout(60.0), PipeWireClient(base_url, timeout_s=60.0) as client:
            created = await client.create_stream(
                expected_size=total_bytes,
                codec=codec,
                level=level,
                chunk_size=chunk_size,
                min_consumers=1,
            )
            stream_id = created["stream"]["id"]

            cons_task = asyncio.create_task(
                _consume_and_hash(client, stream_id, created["consumer_token"])
            )
            prod_res = await client.produce(
                stream_id,
                created["producer_token"],
                _stream_blocks(total_bytes, chunk_size),
                frame_size=chunk_size,
            )
            received_bytes, received_sha = await cons_task

        assert received_bytes == total_bytes
        assert received_sha == expected_sha
        assert prod_res["bytes_in"] == total_bytes
        assert prod_res["sha256"] == expected_sha

        budget = app.state.manager.budget
        assert budget.high_water <= global_buffer_bytes
        assert budget.in_use == 0

        rss_growth_mib = (peak_rss - rss_before) / (1024 * 1024)
        # Allow headroom for Python/zstd/asyncio overhead, well below unbounded growth.
        assert rss_growth_mib < 64.0, f"RSS grew by {rss_growth_mib:.1f} MiB"
