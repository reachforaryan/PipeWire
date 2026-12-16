"""Per-stream runtime, consumer handles, fan-out delivery, and lifecycle state machine."""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import time
import uuid
from collections.abc import Awaitable, Callable, Mapping
from concurrent.futures import Executor
from dataclasses import dataclass, field
from enum import StrEnum
from types import MappingProxyType

from pipewire.config import Settings
from pipewire.core.buffer import BoundedBuffer, BufferClosed, BufferStats, ByteBudget
from pipewire.core.chunks import CompressedChunk
from pipewire.core.compression import get_codec
from pipewire.core.errors import (
    CancelledByProducerError,
    CancelledByUserError,
    ConsumerWaitTimeoutError,
    InvalidStateError,
    PipelineError,
    ProducerAlreadyConnectedError,
    SlowConsumerError,
    StreamAlreadyStartedError,
    TooManyConsumersError,
)
from pipewire.core.pipeline import FrameSource, PipelineStats, compress, rechunk, validate_frames


class StreamState(StrEnum):
    CREATED = "created"
    ACTIVE = "active"
    COMPLETED = "completed"
    CANCELLED = "cancelled"
    FAILED = "failed"

    @property
    def is_terminal(self) -> bool:
        return self in (StreamState.COMPLETED, StreamState.CANCELLED, StreamState.FAILED)


@dataclass(slots=True, frozen=True)
class StreamSpec:
    """Validated stream creation parameters."""

    content_type: str = "application/octet-stream"
    expected_size: int | None = None
    metadata: dict[str, str] = field(default_factory=dict)
    codec: str = "zstd"
    level: int | None = None
    chunk_size: int = 65_536
    min_consumers: int = 1


@dataclass(slots=True, frozen=True)
class EndOfStream:
    """Final item delivered to every consumer on successful stream completion."""

    total_bytes: int
    sha256: str
    chunks: int
    bytes_out: int


class ConsumerHandle:
    """Represents one attached consumer and its bounded output buffer."""

    __slots__ = (
        "_finished",
        "buffer",
        "bytes_sent",
        "chunks_sent",
        "connected_at",
        "error",
        "id",
    )

    def __init__(self, buffer: BoundedBuffer[CompressedChunk | EndOfStream]) -> None:
        self.id: str = uuid.uuid4().hex
        self.buffer: BoundedBuffer[CompressedChunk | EndOfStream] = buffer
        self.connected_at: float = time.time()
        self.bytes_sent: int = 0
        self.chunks_sent: int = 0
        self.error: PipelineError | None = None
        self._finished: bool = False

    def mark_sent(self, nbytes: int) -> None:
        self.bytes_sent += nbytes
        self.chunks_sent += 1

    def mark_finished(self) -> None:
        self._finished = True


StateChangeHook = Callable[["StreamRuntime", StreamState, StreamState], None]
BackpressureHook = Callable[[str, float], None]
ChunkOutHook = Callable[[str, int, int, float], None]
ErrorHook = Callable[[str, PipelineError], None]
SlowConsumerHook = Callable[[str], None]


class StreamRuntime:
    """Owns a single stream's lifecycle, pipeline execution, and fan-out buffers."""

    def __init__(
        self,
        stream_id: str,
        spec: StreamSpec,
        *,
        settings: Settings,
        budget: ByteBudget,
        producer_token: str,
        consumer_token: str,
        executor: Executor | None = None,
        on_state_change: StateChangeHook | None = None,
        on_backpressure: BackpressureHook | None = None,
        on_chunk_out: ChunkOutHook | None = None,
        on_error: ErrorHook | None = None,
        on_slow_consumer: SlowConsumerHook | None = None,
    ) -> None:
        self.id: str = stream_id
        self.spec: StreamSpec = spec
        self.state: StreamState = StreamState.CREATED
        self.created_at: float = time.time()
        self.started_at: float | None = None
        self.finished_at: float | None = None
        self.stats: PipelineStats = PipelineStats()
        self.error: PipelineError | None = None
        self.producer_connected: bool = False
        self.bytes_delivered: int = 0
        self.close_requested: asyncio.Event = asyncio.Event()

        self._settings = settings
        self._budget = budget
        self._executor = executor
        self._producer_token = producer_token
        self._consumer_token = consumer_token
        self._on_state_change = on_state_change
        self._on_backpressure = on_backpressure
        self._on_chunk_out = on_chunk_out
        self._on_error = on_error
        self._on_slow_consumer = on_slow_consumer

        self._consumers: dict[str, ConsumerHandle] = {}
        self._detached_queue_stats: list[BufferStats] = []
        self.consumers: Mapping[str, ConsumerHandle] = MappingProxyType(self._consumers)
        self._min_consumers_event: asyncio.Event = asyncio.Event()
        if spec.min_consumers == 0:
            self._min_consumers_event.set()
        self._terminal_event: asyncio.Event = asyncio.Event()
        self._data_started: bool = False
        self._producer_task: asyncio.Task[object] | None = None

    def check_producer_token(self, token: str) -> bool:
        return hmac.compare_digest(self._producer_token, token)

    def check_consumer_token(self, token: str) -> bool:
        return hmac.compare_digest(self._consumer_token, token)

    def attach_consumer(self) -> ConsumerHandle:
        if self.state.is_terminal:
            raise InvalidStateError(f"Stream {self.id} is in terminal state {self.state}")
        if self._data_started:
            raise StreamAlreadyStartedError(
                f"Stream {self.id} has already started streaming; late consumers cannot join"
            )
        if len(self._consumers) >= self._settings.max_consumers_per_stream:
            raise TooManyConsumersError(
                f"Stream {self.id} reached max_consumers_per_stream "
                f"({self._settings.max_consumers_per_stream})"
            )

        buf: BoundedBuffer[CompressedChunk | EndOfStream] = BoundedBuffer(
            max_items=self._settings.buffer_max_items,
            max_bytes=self._settings.buffer_max_bytes,
            budget=self._budget,
        )
        handle = ConsumerHandle(buf)
        self._consumers[handle.id] = handle
        if len(self._consumers) >= self.spec.min_consumers:
            self._min_consumers_event.set()
        return handle

    def record_delivered(self, nbytes: int) -> None:
        self.bytes_delivered += nbytes

    def detach_consumer(
        self,
        handle: ConsumerHandle,
        error: PipelineError | None = None,
    ) -> None:
        removed = self._consumers.pop(handle.id, None)
        if removed is not None:
            self._detached_queue_stats.append(removed.buffer.stats)
        if len(self._consumers) < self.spec.min_consumers:
            self._min_consumers_event.clear()
        if error is not None and handle.error is None:
            handle.error = error
        handle.buffer.close(error)

    def request_close(self) -> None:
        self.close_requested.set()

    def cancel(self, error: PipelineError) -> None:
        """Transition to CANCELLED immediately, close all buffers, and cancel producer task."""
        if not self._finish(StreamState.CANCELLED, error):
            return
        task = self._producer_task
        if task is not None and not task.done():
            task.cancel()

    def queue_stats(self) -> list[BufferStats]:
        if self._consumers:
            return [handle.buffer.stats for handle in self._consumers.values()]
        return list(self._detached_queue_stats)

    async def wait_terminal(self) -> None:
        await self._terminal_event.wait()

    def _transition(self, new_state: StreamState) -> bool:
        old = self.state
        if old == new_state or old.is_terminal:
            return False
        self.state = new_state
        if new_state == StreamState.ACTIVE and self.started_at is None:
            self.started_at = time.time()
        if new_state.is_terminal:
            self.finished_at = time.time()
            self._terminal_event.set()
        if self._on_state_change is not None:
            self._on_state_change(self, old, new_state)
        return True

    def _finish(self, terminal_state: StreamState, error: PipelineError | None) -> bool:
        if self.state.is_terminal:
            return False
        if error is not None:
            self.error = error
        transitioned = self._transition(terminal_state)
        if not transitioned:
            return False

        if error is not None:
            for handle in list(self._consumers.values()):
                if handle.error is None:
                    handle.error = error
                handle.buffer.close(error)
            self._consumers.clear()
            if self._on_error is not None:
                self._on_error(self.id, error)
        return True

    async def _deliver_item(
        self,
        item: CompressedChunk | EndOfStream,
        nbytes: int,
    ) -> None:
        for handle in list(self._consumers.values()):
            if handle.id not in self._consumers:
                continue
            try:
                waited = await handle.buffer.put(
                    item,
                    nbytes,
                    timeout=self._settings.slow_consumer_timeout_s,
                )
            except TimeoutError:
                err = SlowConsumerError(
                    f"Consumer {handle.id} exceeded slow_consumer_timeout_s "
                    f"({self._settings.slow_consumer_timeout_s}s)"
                )
                self.detach_consumer(handle, err)
                if self._on_slow_consumer is not None:
                    self._on_slow_consumer(self.id)
                if self._on_error is not None:
                    self._on_error(self.id, err)
            except BufferClosed:
                self._consumers.pop(handle.id, None)
            else:
                if waited > 0.0 and self._on_backpressure is not None:
                    self._on_backpressure(self.id, waited)

    async def run_producer(
        self,
        source: FrameSource,
        *,
        on_ready: Callable[[], Awaitable[None]],
    ) -> EndOfStream:
        """Execute the full streaming pipeline for this stream."""
        if self.state.is_terminal:
            raise InvalidStateError(f"Stream {self.id} is already {self.state}")
        if self.producer_connected:
            raise ProducerAlreadyConnectedError(f"Stream {self.id} already has an active producer")

        self.producer_connected = True
        self._producer_task = asyncio.current_task()

        try:
            if len(self._consumers) < self.spec.min_consumers:
                try:
                    async with asyncio.timeout(self._settings.consumer_wait_timeout_s):
                        while len(self._consumers) < self.spec.min_consumers:
                            await self._min_consumers_event.wait()
                except TimeoutError:
                    raise ConsumerWaitTimeoutError(
                        f"Timed out waiting for {self.spec.min_consumers} consumer(s) "
                        f"after {self._settings.consumer_wait_timeout_s}s"
                    ) from None

            await on_ready()
            self._transition(StreamState.ACTIVE)

            codec = get_codec(self.spec.codec, self.spec.level)
            validated = validate_frames(
                source,
                stats=self.stats,
                max_frame_bytes=self._settings.max_frame_bytes,
                max_stream_bytes=self._settings.max_stream_bytes,
                expected_size=self.spec.expected_size,
                executor=self._executor,
                offload_min_bytes=self._settings.executor_offload_min_bytes,
            )
            chunked = rechunk(
                validated,
                stream_id=self.id,
                chunk_size=self.spec.chunk_size,
            )
            compressed = compress(
                chunked,
                codec=codec,
                stream_id=self.id,
                stats=self.stats,
                executor=self._executor,
                offload_min_bytes=self._settings.executor_offload_min_bytes,
            )

            prev_comp_ns = 0
            async for out_chunk in compressed:
                self._data_started = True
                delta_comp_s = (self.stats.compression_ns - prev_comp_ns) / 1e9
                prev_comp_ns = self.stats.compression_ns
                if self._on_chunk_out is not None:
                    self._on_chunk_out(
                        self.id,
                        out_chunk.original_size,
                        len(out_chunk.payload),
                        delta_comp_s,
                    )
                await self._deliver_item(out_chunk, len(out_chunk.payload))

            self._data_started = True
            digest = self.stats.sha256
            if digest is None:
                digest = hashlib.sha256(b"").hexdigest()
                self.stats.sha256 = digest

            end = EndOfStream(
                total_bytes=self.stats.bytes_in,
                sha256=digest,
                chunks=self.stats.chunks_out,
                bytes_out=self.stats.bytes_out,
            )
            await self._deliver_item(end, 0)

            active_handles = list(self._consumers.values())
            for handle in active_handles:
                handle.buffer.close(None)

            for handle in active_handles:
                if handle.id not in self._consumers:
                    continue
                try:
                    async with asyncio.timeout(self._settings.slow_consumer_timeout_s):
                        await handle.buffer.wait_drained()
                except TimeoutError:
                    err = SlowConsumerError(
                        f"Consumer {handle.id} timed out draining stream {self.id}"
                    )
                    self.detach_consumer(handle, err)
                    if self._on_slow_consumer is not None:
                        self._on_slow_consumer(self.id)
                    if self._on_error is not None:
                        self._on_error(self.id, err)

            self._finish(StreamState.COMPLETED, None)
            return end
        except CancelledByProducerError as exc:
            self._finish(StreamState.CANCELLED, exc)
            raise
        except PipelineError as exc:
            self._finish(StreamState.FAILED, exc)
            raise
        except asyncio.CancelledError:
            self._finish(StreamState.CANCELLED, CancelledByUserError("Stream cancelled"))
            raise
        finally:
            self.producer_connected = False
            self._producer_task = None
