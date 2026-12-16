"""Fixtures for real-server integration tests."""

from __future__ import annotations

import asyncio
import contextlib
import socket
from collections.abc import AsyncIterator

import pytest
from fastapi import FastAPI

from pipewire.api.app import create_app
from pipewire.config import Settings
from pipewire.server import PipeWireServer, build_server


def _bind_ephemeral_socket() -> tuple[socket.socket, int]:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind(("127.0.0.1", 0))
    sock.listen(128)
    port = int(sock.getsockname()[1])
    return sock, port


@contextlib.asynccontextmanager
async def run_server(
    settings: Settings | None = None,
) -> AsyncIterator[tuple[str, FastAPI, PipeWireServer]]:
    """Start a real PipeWireServer (uvicorn) on an ephemeral localhost port."""
    sock, port = _bind_ephemeral_socket()
    base_cfg = settings if settings is not None else Settings(log_level="WARNING")
    cfg = base_cfg.model_copy(update={"host": "127.0.0.1", "port": port})
    app = create_app(cfg)
    server = build_server(cfg, app=app)
    # Prevent uvicorn from overwriting pytest's signal handlers.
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


@pytest.fixture
async def live_server() -> AsyncIterator[tuple[str, FastAPI, PipeWireServer]]:
    """Yield (base_url, app, server) for a default real uvicorn PipeWireServer."""
    async with run_server() as bundle:
        yield bundle


@pytest.fixture
def server_factory() -> object:
    """Return the run_server async context manager for custom Settings."""
    return run_server
