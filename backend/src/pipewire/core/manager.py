"""StreamManager: stream registry, limits, retention, observer hooks, and graceful shutdown."""

from __future__ import annotations

import asyncio
import secrets
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Literal, Protocol

from pipewire.config import Settings
from pipewire.core.buffer import ByteBudget
from pipewire.core.compression import get_codec
from pipewire.core.errors import (
    CancelledByUserError,
    PipelineError,
    ServerShutdownError,
    ServiceUnavailableError,
    StreamNotFoundError,
    TooManyStreamsError,
)
from pipewire.core.stream import StreamRuntime, StreamSpec, StreamState


class Observer(Protocol):
    """Observability callback interface implemented by pipewire.observability."""

    def on_stream_created(self, s: StreamRuntime) -> None: ...
    def on_state_change(self, s: StreamRuntime, old: StreamState, new: StreamState) -> None: ...
    def on_error(self, stream_id: str | None, error: PipelineError) -> None: ...
    def on_backpressure(self, stream_id: str, waited_s: float) -> None: ...
    def on_chunk_out(
        self, stream_id: str, original: int, compressed: int, compression_s: float
    ) -> None: ...
    def on_chunk_delivered(
        self, stream_id: str, nbytes: int, latency_s: float, residence_s: float
    ) -> None: ...
    def on_connection(
        self, role: Literal["producer", "consumer", "dashboard"], delta: int
    ) -> None: ...


class NullObserver:
    """Default no-op Observer."""

    def on_stream_created(self, s: StreamRuntime) -> None:
        return None

    def on_state_change(self, s: StreamRuntime, old: StreamState, new: StreamState) -> None:
        return None

    def on_error(self, stream_id: str | None, error: PipelineError) -> None:
        return None

    def on_backpressure(self, stream_id: str, waited_s: float) -> None:
        return None

    def on_chunk_out(
        self, stream_id: str, original: int, compressed: int, compression_s: float
    ) -> None:
        return None

    def on_chunk_delivered(
        self, stream_id: str, nbytes: int, latency_s: float, residence_s: float
    ) -> None:
        return None

    def on_connection(self, role: Literal["producer", "consumer", "dashboard"], delta: int) -> None:
        return None


@dataclass(slots=True)
class Totals:
    """Cumulative, monotonic counters updated across the lifetime of StreamManager."""

    streams_created: int = 0
    streams_completed: int = 0
    streams_cancelled: int = 0
    streams_failed: int = 0
    bytes_in: int = 0
    bytes_out: int = 0
    bytes_delivered: int = 0
    chunks_in: int = 0
    chunks_out: int = 0
    backpressure_events: int = 0
    slow_consumer_disconnects: int = 0
    errors: int = 0


class StreamManager:
    """Registry and lifecycle manager for all PipeWire streams."""

    def __init__(self, settings: Settings, observer: Observer | None = None) -> None:
        self.settings: Settings = settings
        self.observer: Observer = observer if observer is not None else NullObserver()
        self.budget: ByteBudget = ByteBudget(settings.global_buffer_bytes)
        self.totals: Totals = Totals()
        self.executor: ThreadPoolExecutor = ThreadPoolExecutor(
            max_workers=settings.executor_workers,
            thread_name_prefix="pipewire-worker",
        )
        self.accepting: bool = True
        self._streams: dict[str, StreamRuntime] = {}
        self._reported_frames_in: dict[str, int] = {}

    def _sync_frames_in(self, stream_id: str) -> None:
        stream = self._streams.get(stream_id)
        if stream is None:
            return
        prev = self._reported_frames_in.get(stream_id, 0)
        curr = stream.stats.frames_in
        if curr > prev:
            self.totals.chunks_in += curr - prev
            self._reported_frames_in[stream_id] = curr

    def _handle_state_change(
        self,
        stream: StreamRuntime,
        old: StreamState,
        new: StreamState,
    ) -> None:
        if new == StreamState.COMPLETED:
            self.totals.streams_completed += 1
        elif new == StreamState.CANCELLED:
            self.totals.streams_cancelled += 1
        elif new == StreamState.FAILED:
            self.totals.streams_failed += 1
        if new.is_terminal:
            self._sync_frames_in(stream.id)
            self._reported_frames_in.pop(stream.id, None)
        self.observer.on_state_change(stream, old, new)

    def _handle_backpressure(self, stream_id: str, waited_s: float) -> None:
        self.totals.backpressure_events += 1
        self.observer.on_backpressure(stream_id, waited_s)

    def _handle_chunk_out(
        self,
        stream_id: str,
        original: int,
        compressed: int,
        compression_s: float,
    ) -> None:
        self._sync_frames_in(stream_id)
        self.totals.bytes_in += original
        self.totals.bytes_out += compressed
        self.totals.chunks_out += 1
        self.observer.on_chunk_out(stream_id, original, compressed, compression_s)

    def _handle_error(self, stream_id: str, error: PipelineError) -> None:
        self.totals.errors += 1
        self.observer.on_error(stream_id, error)

    def _handle_slow_consumer(self, _stream_id: str) -> None:
        self.totals.slow_consumer_disconnects += 1

    def create(self, spec: StreamSpec) -> tuple[StreamRuntime, str, str]:
        """Create a new stream and return (stream, producer_token, consumer_token)."""
        if not self.accepting:
            raise ServiceUnavailableError("Server is shutting down and not accepting new streams")

        self.evict_expired()

        active_count = sum(1 for s in self._streams.values() if not s.state.is_terminal)
        if active_count >= self.settings.max_active_streams:
            raise TooManyStreamsError(
                f"Active stream limit reached ({self.settings.max_active_streams})"
            )

        # Validate codec & level eagerly before allocating a stream.
        get_codec(spec.codec, spec.level)

        stream_id = uuid.uuid4().hex
        producer_token = secrets.token_urlsafe(32)
        consumer_token = secrets.token_urlsafe(32)

        stream = StreamRuntime(
            stream_id,
            spec,
            settings=self.settings,
            budget=self.budget,
            producer_token=producer_token,
            consumer_token=consumer_token,
            executor=self.executor,
            on_state_change=self._handle_state_change,
            on_backpressure=self._handle_backpressure,
            on_chunk_out=self._handle_chunk_out,
            on_error=self._handle_error,
            on_slow_consumer=self._handle_slow_consumer,
        )
        self._streams[stream_id] = stream
        self.totals.streams_created += 1
        self.observer.on_stream_created(stream)
        return stream, producer_token, consumer_token

    def get(self, stream_id: str) -> StreamRuntime:
        stream = self._streams.get(stream_id)
        if stream is None:
            raise StreamNotFoundError(f"Stream {stream_id!r} not found")
        return stream

    def list(self, state: StreamState | None = None) -> list[StreamRuntime]:
        self.evict_expired()
        streams = list(self._streams.values())
        if state is not None:
            streams = [s for s in streams if s.state == state]
        streams.sort(key=lambda s: s.created_at, reverse=True)
        return streams

    def cancel(self, stream_id: str) -> StreamRuntime:
        stream = self.get(stream_id)
        stream.cancel(CancelledByUserError("Stream cancelled by user"))
        return stream

    def close(self, stream_id: str) -> StreamRuntime:
        stream = self.get(stream_id)
        stream.request_close()
        return stream

    async def shutdown(self, grace_s: float) -> None:
        """Stop accepting new streams, wait grace_s for active streams, cancel the rest."""
        self.accepting = False
        active = [s for s in self._streams.values() if not s.state.is_terminal]
        if active and grace_s > 0:
            try:
                async with asyncio.timeout(grace_s):
                    await asyncio.gather(*(s.wait_terminal() for s in active))
            except TimeoutError:
                pass

        for stream in list(self._streams.values()):
            if not stream.state.is_terminal:
                stream.cancel(ServerShutdownError("Server is shutting down"))

        self.executor.shutdown(wait=False, cancel_futures=True)

    def evict_expired(self) -> None:
        """Evict finished streams beyond TTL or retention cap."""
        now = time.time()
        ttl = self.settings.finished_stream_ttl_s
        retention = self.settings.finished_stream_retention

        finished: list[StreamRuntime] = []
        for stream_id, stream in list(self._streams.items()):
            if not stream.state.is_terminal:
                continue
            finished_at = (
                stream.finished_at if stream.finished_at is not None else stream.created_at
            )
            if now - finished_at > ttl:
                self._streams.pop(stream_id, None)
            else:
                finished.append(stream)

        if len(finished) > retention:
            finished.sort(
                key=lambda s: s.finished_at if s.finished_at is not None else s.created_at
            )
            to_evict = len(finished) - retention
            for stream in finished[:to_evict]:
                self._streams.pop(stream.id, None)
