"""Bounded async FIFO buffers and process-wide byte budget for backpressure."""

from __future__ import annotations

import asyncio
import time
from collections import deque
from dataclasses import dataclass

from pipewire.core.errors import PipelineError


class ByteBudget:
    """Global byte budget shared by all buffers. acquire() waits when exhausted."""

    def __init__(self, capacity: int) -> None:
        if capacity <= 0:
            raise ValueError(f"ByteBudget capacity must be positive, got {capacity}")
        self.capacity = capacity
        self._in_use = 0
        self._high_water = 0
        self._space_event = asyncio.Event()
        self._space_event.set()

    @property
    def in_use(self) -> int:
        return self._in_use

    @property
    def high_water(self) -> int:
        return self._high_water

    async def acquire(self, n: int) -> None:
        """Wait until n bytes are available, then reserve them."""
        if n < 0:
            raise ValueError(f"acquire size must be non-negative, got {n}")
        if n == 0:
            return
        if n > self.capacity:
            raise ValueError(f"Requested {n} bytes exceeds ByteBudget capacity {self.capacity}")

        while self._in_use + n > self.capacity:
            self._space_event.clear()
            await self._space_event.wait()

        self._in_use += n
        if self._in_use > self._high_water:
            self._high_water = self._in_use

    def release(self, n: int) -> None:
        """Release n previously acquired bytes and wake waiters."""
        if n < 0:
            raise ValueError(f"release size must be non-negative, got {n}")
        if n == 0:
            return
        self._in_use = max(0, self._in_use - n)
        self._space_event.set()


class BufferClosed(Exception):
    """Raised by get()/put() after close(); .error is PipelineError or None for clean end."""

    def __init__(self, error: PipelineError | None = None) -> None:
        msg = error.message if error is not None else "Buffer closed"
        super().__init__(msg)
        self.error = error


@dataclass(slots=True)
class BufferStats:
    """Mutable buffer statistics read by observability."""

    items: int = 0
    bytes: int = 0
    max_items: int = 0
    max_bytes: int = 0
    high_water_items: int = 0
    high_water_bytes: int = 0
    puts: int = 0
    gets: int = 0
    put_waits: int = 0
    put_wait_seconds_total: float = 0.0
    put_wait_seconds_max: float = 0.0
    residence_seconds_total: float = 0.0
    residence_seconds_max: float = 0.0


class BoundedBuffer[T]:
    """Single-producer single-consumer async FIFO bounded by items, bytes, and ByteBudget."""

    def __init__(
        self,
        max_items: int,
        max_bytes: int,
        budget: ByteBudget | None = None,
    ) -> None:
        if max_items <= 0:
            raise ValueError(f"max_items must be positive, got {max_items}")
        if max_bytes <= 0:
            raise ValueError(f"max_bytes must be positive, got {max_bytes}")
        self._max_items = max_items
        self._max_bytes = max_bytes
        self._budget = budget
        self._queue: deque[tuple[T, int, float]] = deque()
        self._bytes = 0
        self._closed = False
        self._error: PipelineError | None = None
        self._not_full = asyncio.Event()
        self._not_full.set()
        self._not_empty = asyncio.Event()
        self._drained = asyncio.Event()
        self._drained.set()
        self.stats = BufferStats(max_items=max_items, max_bytes=max_bytes)

    @property
    def closed(self) -> bool:
        return self._closed

    def _has_local_space(self, nbytes: int) -> bool:
        if len(self._queue) >= self._max_items:
            return False
        if len(self._queue) == 0:
            return True
        return self._bytes + nbytes <= self._max_bytes

    async def put(
        self,
        item: T,
        nbytes: int,
        timeout: float | None = None,  # noqa: ASYNC109
    ) -> float:
        """Wait for space and enqueue item. Returns seconds waited.

        Raises TimeoutError (leaking nothing) or BufferClosed.
        An item larger than max_bytes is admitted only when the buffer is empty.
        """
        if nbytes < 0:
            raise ValueError(f"nbytes must be non-negative, got {nbytes}")
        if self._closed:
            raise BufferClosed(self._error)

        start = time.monotonic()
        did_wait = False
        acquired_budget = False

        try:
            async with asyncio.timeout(timeout):
                while not self._has_local_space(nbytes):
                    if self._closed:
                        raise BufferClosed(self._error)
                    did_wait = True
                    self._not_full.clear()
                    await self._not_full.wait()

                if self._closed:
                    raise BufferClosed(self._error)

                if self._budget is not None and nbytes > 0:
                    if self._budget.in_use + nbytes > self._budget.capacity:
                        did_wait = True
                    await self._budget.acquire(nbytes)
                    acquired_budget = True
                    if self._closed:
                        self._budget.release(nbytes)
                        acquired_budget = False
                        raise BufferClosed(self._error)
        except BaseException:
            if acquired_budget and self._budget is not None and nbytes > 0:
                self._budget.release(nbytes)
            raise

        now = time.monotonic()
        waited = 0.0
        if did_wait:
            waited = max(0.0, now - start)
            self.stats.put_waits += 1
            self.stats.put_wait_seconds_total += waited
            if waited > self.stats.put_wait_seconds_max:
                self.stats.put_wait_seconds_max = waited

        self._queue.append((item, nbytes, now))
        self._bytes += nbytes
        self.stats.items = len(self._queue)
        self.stats.bytes = self._bytes
        self.stats.puts += 1
        if self.stats.items > self.stats.high_water_items:
            self.stats.high_water_items = self.stats.items
        if self.stats.bytes > self.stats.high_water_bytes:
            self.stats.high_water_bytes = self.stats.bytes

        self._not_empty.set()
        self._drained.clear()
        return waited

    async def get(self) -> T:
        """Wait for an item.

        After clean close (error is None): drains remaining items, then raises BufferClosed(None).
        After error close (error is not None): discards items and raises BufferClosed(error).
        """
        while True:
            if self._closed and self._error is not None:
                raise BufferClosed(self._error)

            if self._queue:
                item, nbytes, enqueued_at = self._queue.popleft()
                self._bytes -= nbytes
                if self._budget is not None and nbytes > 0:
                    self._budget.release(nbytes)

                residence = max(0.0, time.monotonic() - enqueued_at)
                self.stats.items = len(self._queue)
                self.stats.bytes = self._bytes
                self.stats.gets += 1
                self.stats.residence_seconds_total += residence
                if residence > self.stats.residence_seconds_max:
                    self.stats.residence_seconds_max = residence

                self._not_full.set()
                if not self._queue:
                    self._drained.set()
                return item

            if self._closed:
                raise BufferClosed(self._error)

            self._not_empty.clear()
            await self._not_empty.wait()

    def close(self, error: PipelineError | None = None) -> None:
        """Close the buffer. Idempotent; releases budget for discarded items on error."""
        if self._closed:
            if self._error is not None or error is None:
                return
            # Upgrade clean close to error close (e.g., slow consumer during drain).
            self._error = error
        else:
            self._closed = True
            self._error = error

        if error is not None and self._queue:
            discarded_bytes = self._bytes
            self._queue.clear()
            self._bytes = 0
            self.stats.items = 0
            self.stats.bytes = 0
            if self._budget is not None and discarded_bytes > 0:
                self._budget.release(discarded_bytes)
            self._drained.set()
        elif not self._queue:
            self._drained.set()

        self._not_full.set()
        self._not_empty.set()

    async def wait_drained(self) -> None:
        """Wait until the buffer is empty (or closed with error)."""
        await self._drained.wait()
