"""Unit tests for pipewire.core.manager (StreamManager, limits, retention, shutdown)."""

from __future__ import annotations

import pytest

from pipewire.config import Settings
from pipewire.core.errors import (
    InvalidCodecError,
    ServerShutdownError,
    ServiceUnavailableError,
    StreamNotFoundError,
    TooManyStreamsError,
)
from pipewire.core.manager import StreamManager
from pipewire.core.stream import StreamSpec, StreamState


def test_manager_create_get_list_cancel_and_limits() -> None:
    settings = Settings(
        max_active_streams=2,
        finished_stream_retention=2,
        finished_stream_ttl_s=60.0,
    )
    mgr = StreamManager(settings)
    try:
        s1, p1, c1 = mgr.create(StreamSpec())
        _s2, p2, _c2 = mgr.create(StreamSpec(codec="none", level=None))

        assert p1 != c1
        assert p1 != p2
        assert s1.check_producer_token(p1)
        assert s1.check_consumer_token(c1)
        assert mgr.get(s1.id) is s1
        assert mgr.totals.streams_created == 2

        with pytest.raises(TooManyStreamsError):
            mgr.create(StreamSpec())

        with pytest.raises(StreamNotFoundError):
            mgr.get("nonexistent")

        mgr.cancel(s1.id)
        assert s1.state == StreamState.CANCELLED
        assert mgr.totals.streams_cancelled == 1

        # Now an active slot is free.
        s3, _, _ = mgr.create(StreamSpec())
        assert len(mgr.list()) == 3
        assert len(mgr.list(state=StreamState.CANCELLED)) == 1
        assert s3.id in [s.id for s in mgr.list(state=StreamState.CREATED)]
    finally:
        mgr.executor.shutdown(wait=False)


def test_manager_rejects_invalid_codec_on_create() -> None:
    mgr = StreamManager(Settings())
    try:
        with pytest.raises(InvalidCodecError):
            mgr.create(StreamSpec(codec="brotli"))
        assert mgr.totals.streams_created == 0
    finally:
        mgr.executor.shutdown(wait=False)


def test_manager_evicts_finished_streams_by_retention() -> None:
    settings = Settings(
        max_active_streams=5,
        finished_stream_retention=2,
        finished_stream_ttl_s=3600.0,
    )
    mgr = StreamManager(settings)
    try:
        ids: list[str] = []
        for _ in range(4):
            s, _, _ = mgr.create(StreamSpec())
            mgr.cancel(s.id)
            ids.append(s.id)

        remaining = mgr.list()
        assert len(remaining) == 2
        remaining_ids = {s.id for s in remaining}
        assert remaining_ids == {ids[2], ids[3]}
    finally:
        mgr.executor.shutdown(wait=False)


async def test_manager_shutdown_stops_accepting_and_cancels_active() -> None:
    mgr = StreamManager(Settings())
    s1, _, _ = mgr.create(StreamSpec())

    await mgr.shutdown(grace_s=0.05)
    assert not mgr.accepting
    assert s1.state == StreamState.CANCELLED
    assert isinstance(s1.error, ServerShutdownError)

    with pytest.raises(ServiceUnavailableError):
        mgr.create(StreamSpec())
