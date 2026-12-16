"""FastAPI application factory for PipeWire."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from pipewire.api.rest import router as rest_router
from pipewire.api.ws import router as ws_router
from pipewire.config import Settings
from pipewire.core.errors import PipeWireError
from pipewire.core.manager import StreamManager
from pipewire.observability.metrics import PipeWireObserver
from pipewire.observability.snapshot import SnapshotBuilder


def create_app(settings: Settings | None = None) -> FastAPI:
    """Create a configured PipeWire FastAPI application with isolated state."""
    cfg = settings if settings is not None else Settings()
    observer = PipeWireObserver()
    manager = StreamManager(cfg, observer=observer)
    observer.bind_manager(manager)
    snapshot_builder = SnapshotBuilder(manager, observer)

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        try:
            yield
        finally:
            await manager.shutdown(cfg.shutdown_grace_s)

    app = FastAPI(
        title="PipeWire",
        version="0.1.0",
        lifespan=lifespan,
    )
    app.state.settings = cfg
    app.state.observer = observer
    app.state.manager = manager
    app.state.snapshot_builder = snapshot_builder

    app.add_middleware(
        CORSMiddleware,
        allow_origins=cfg.cors_origins,
        allow_credentials=False,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    @app.exception_handler(PipeWireError)
    async def _handle_pipewire_error(_request: Request, exc: PipeWireError) -> JSONResponse:
        return JSONResponse(
            status_code=exc.http_status,
            content={"error": exc.to_dict()},
        )

    app.include_router(rest_router)
    app.include_router(ws_router)
    return app
