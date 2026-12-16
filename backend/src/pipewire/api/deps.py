"""Dependency helpers and authentication token extraction."""

from __future__ import annotations

from starlette.requests import HTTPConnection

from pipewire.config import Settings
from pipewire.core.manager import StreamManager
from pipewire.observability.metrics import PipeWireObserver
from pipewire.observability.snapshot import SnapshotBuilder


def extract_token(conn: HTTPConnection) -> str | None:
    """Extract bearer token from Authorization header or ?token= query parameter."""
    auth = conn.headers.get("authorization")
    if auth:
        parts = auth.split(None, 1)
        if len(parts) == 2 and parts[0].lower() == "bearer":
            token = parts[1].strip()
            if token:
                return token
    query_token = conn.query_params.get("token")
    if query_token:
        return query_token
    return None


def get_settings(conn: HTTPConnection) -> Settings:
    settings: Settings = conn.app.state.settings
    return settings


def get_manager(conn: HTTPConnection) -> StreamManager:
    manager: StreamManager = conn.app.state.manager
    return manager


def get_observer(conn: HTTPConnection) -> PipeWireObserver:
    observer: PipeWireObserver = conn.app.state.observer
    return observer


def get_snapshot_builder(conn: HTTPConnection) -> SnapshotBuilder:
    builder: SnapshotBuilder = conn.app.state.snapshot_builder
    return builder
