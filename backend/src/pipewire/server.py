"""Uvicorn server runner with graceful PipeWire stream shutdown."""

from __future__ import annotations

import asyncio
import socket

import uvicorn
from fastapi import FastAPI

from pipewire.api.app import create_app
from pipewire.config import Settings
from pipewire.core.manager import StreamManager
from pipewire.observability.logging import configure_logging
from pipewire.protocol import HEADER_SIZE


class PipeWireServer(uvicorn.Server):
    """Uvicorn Server subclass that drains/cancels PipeWire streams before socket shutdown."""

    def __init__(
        self,
        config: uvicorn.Config,
        *,
        manager: StreamManager,
        settings: Settings,
    ) -> None:
        super().__init__(config)
        self._manager = manager
        self._settings = settings

    async def shutdown(self, sockets: list[socket.socket] | None = None) -> None:
        await self._manager.shutdown(self._settings.shutdown_grace_s)
        # Yield briefly so WebSocket handlers can flush server_shutdown error frames.
        await asyncio.sleep(0.05)
        await super().shutdown(sockets=sockets)


def build_server(
    settings: Settings | None = None,
    app: FastAPI | None = None,
) -> PipeWireServer:
    """Create a configured PipeWireServer with bounded WebSocket frame/queue limits."""
    cfg = settings if settings is not None else Settings()
    application = app if app is not None else create_app(cfg)
    manager: StreamManager = application.state.manager

    uvicorn_config = uvicorn.Config(
        app=application,
        host=cfg.host,
        port=cfg.port,
        log_level=cfg.log_level.lower(),
        ws="websockets-sansio",
        ws_max_size=cfg.max_frame_bytes + HEADER_SIZE + 4096,
        ws_max_queue=cfg.ws_max_queue,
        ws_ping_interval=cfg.ws_ping_interval_s,
        ws_ping_timeout=cfg.ws_ping_timeout_s,
        access_log=False,
    )
    return PipeWireServer(uvicorn_config, manager=manager, settings=cfg)


def main() -> None:
    """Entrypoint for `pipewire-server` and `python -m pipewire`."""
    settings = Settings()
    configure_logging(settings.log_level)
    server = build_server(settings)
    server.run()
