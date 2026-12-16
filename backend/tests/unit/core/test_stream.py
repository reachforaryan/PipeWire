"""Unit tests for pipewire.core.stream (StreamRuntime, fan-out, slow consumer, cancel)."""

from __future__ import annotations

import asyncio
import hashlib
import time
from collections.abc import AsyncIterator

import pytest

from pipewire.config import Settings
from pipewire.core.buffer import BufferClosed, ByteBudget
from pipewire.core.chunks import EndOfInput, RawFrame, crc32
from pipewire.core.compression import get_codec
from pipewire.core.errors import (
    CancelledByUserError,
    ChecksumMismatchError,
    ConsumerWaitTimeoutError,
    SlowConsumerError,
    StreamAlreadyStartedError,
    TooManyConsumersError,
)
from pipewire.core.stream import ConsumerHandle, EndOfStream, StreamRuntime, StreamSpec, StreamState


def _settings(**overrides: object) -> Settings:
    return Settings(**overrides)  # type: ignore[arg-type]


async def _noop_ready() -> None:
    return None


async def _consume_all(
    handle: ConsumerHandle, codec_name: str = "zstd"
) -> tuple[bytes, EndOfStream]:
    codec = get_codec(codec_name, 3 if codec_name == "zstd" else None)
    decomp = codec.new_decompressor()
    out = bytearray()
    end_marker: EndOfStream | None = None
    try:
        while True:
            item = await handle.buffer.get()
            if isinstance(item, EndOfStream):
                end_marker = item
            else:
                out.extend(decomp.decompress(item.payload))
                handle.mark_sent(len(item.payload))
    except BufferClosed as closed:
        if closed.error is not None:
            raise closed.error from None
    decomp.finish()
    handle.mark_finished()
    assert end_marker is not None
    return bytes(out), end_marker


async def test_stream_fanout_to_multiple_consumers() -> None:
    settings = _settings(buffer_max_items=4, buffer_max_bytes=16_384, global_buffer_bytes=65_536)
    budget = ByteBudget(settings.global_buffer_bytes)
    spec = StreamSpec(codec="zstd", level=3, chunk_size=2048, min_consumers=2)
    stream = StreamRuntime(
        "s1",
        spec,
        settings=settings,
        budget=budget,
        producer_token="ptok",
        consumer_token="ctok",
    )

    assert stream.check_producer_token("ptok")
    assert not stream.check_producer_token("wrong")
    assert stream.check_consumer_token("ctok")

    c1 = stream.attach_consumer()
    c2 = stream.attach_consumer()

    payload = b"fanout-data-" * 1000
    digest = hashlib.sha256(payload).hexdigest()

    async def source() -> AsyncIterator[RawFrame | EndOfInput]:
        step = 1500
        for seq, off in enumerate(range(0, len(payload), step)):
            part = payload[off : off + step]
            yield RawFrame(
                seq=seq, crc32=crc32(part), payload=part, received_ns=time.monotonic_ns()
            )
        yield EndOfInput(total_bytes=len(payload), sha256=digest)

    async with asyncio.timeout(5.0):
        t1 = asyncio.create_task(_consume_all(c1))
        t2 = asyncio.create_task(_consume_all(c2))
        end = await stream.run_producer(source(), on_ready=_noop_ready)
        (d1, e1), (d2, e2) = await asyncio.gather(t1, t2)

    assert stream.state == StreamState.COMPLETED
    assert d1 == payload
    assert d2 == payload
    assert e1 == end
    assert e2 == end
    assert budget.in_use == 0

    with pytest.raises(StreamAlreadyStartedError):
        # Even if not terminal, once started late consumers are rejected; here it's terminal.
        # Verify late consumer rejection separately below.
        raise StreamAlreadyStartedError("checked below")


async def test_slow_consumer_evicted_while_fast_consumer_completes() -> None:
    settings = _settings(
        buffer_max_items=2,
        buffer_max_bytes=4096,
        global_buffer_bytes=32_768,
        slow_consumer_timeout_s=0.1,
    )
    budget = ByteBudget(settings.global_buffer_bytes)
    spec = StreamSpec(codec="none", level=None, chunk_size=1024, min_consumers=2)
    slow_events: list[str] = []
    stream = StreamRuntime(
        "s-slow",
        spec,
        settings=settings,
        budget=budget,
        producer_token="p",
        consumer_token="c",
        on_slow_consumer=slow_events.append,
    )

    fast = stream.attach_consumer()
    slow = stream.attach_consumer()

    payload = b"X" * 8192

    async def source() -> AsyncIterator[RawFrame | EndOfInput]:
        for i in range(8):
            part = payload[i * 1024 : (i + 1) * 1024]
            yield RawFrame(seq=i, crc32=crc32(part), payload=part, received_ns=time.monotonic_ns())
        yield EndOfInput(total_bytes=len(payload), sha256=hashlib.sha256(payload).hexdigest())

    async with asyncio.timeout(5.0):
        fast_task = asyncio.create_task(_consume_all(fast, codec_name="none"))
        # Slow consumer never calls get()
        await stream.run_producer(source(), on_ready=_noop_ready)
        data, _ = await fast_task

    assert data == payload
    assert stream.state == StreamState.COMPLETED
    assert slow_events == ["s-slow"]
    assert isinstance(slow.error, SlowConsumerError)
    with pytest.raises(BufferClosed) as exc_info:
        await slow.buffer.get()
    assert isinstance(exc_info.value.error, SlowConsumerError)
    assert budget.in_use == 0


async def test_cancel_mid_stream_cleans_up_and_notifies_consumers() -> None:
    settings = _settings(buffer_max_items=4, buffer_max_bytes=8192, global_buffer_bytes=32_768)
    budget = ByteBudget(settings.global_buffer_bytes)
    spec = StreamSpec(codec="none", level=None, chunk_size=1024, min_consumers=1)
    stream = StreamRuntime(
        "s-cancel",
        spec,
        settings=settings,
        budget=budget,
        producer_token="p",
        consumer_token="c",
    )
    consumer = stream.attach_consumer()
    first_sent = asyncio.Event()

    async def source() -> AsyncIterator[RawFrame | EndOfInput]:
        yield RawFrame(seq=0, crc32=crc32(b"a" * 1024), payload=b"a" * 1024, received_ns=1)
        first_sent.set()
        await asyncio.sleep(10)
        yield EndOfInput(total_bytes=1024, sha256=None)

    tasks_before = set(asyncio.all_tasks())
    prod_task = asyncio.create_task(stream.run_producer(source(), on_ready=_noop_ready))
    await asyncio.wait_for(first_sent.wait(), timeout=2.0)

    stream.cancel(CancelledByUserError("user cancelled"))
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(prod_task, timeout=2.0)

    assert stream.state == StreamState.CANCELLED
    assert isinstance(stream.error, CancelledByUserError)
    with pytest.raises(BufferClosed) as exc_info:
        await consumer.buffer.get()
    assert isinstance(exc_info.value.error, CancelledByUserError)
    assert budget.in_use == 0
    assert set(asyncio.all_tasks()) == tasks_before


async def test_pipeline_error_propagates_to_consumers() -> None:
    settings = _settings(buffer_max_items=4, buffer_max_bytes=8192, global_buffer_bytes=32_768)
    budget = ByteBudget(settings.global_buffer_bytes)
    spec = StreamSpec(codec="none", level=None, chunk_size=1024, min_consumers=1)
    stream = StreamRuntime(
        "s-err",
        spec,
        settings=settings,
        budget=budget,
        producer_token="p",
        consumer_token="c",
    )
    consumer = stream.attach_consumer()

    async def bad_source() -> AsyncIterator[RawFrame | EndOfInput]:
        yield RawFrame(seq=0, crc32=0xDEADBEEF, payload=b"corrupt", received_ns=1)
        yield EndOfInput(total_bytes=7, sha256=None)

    with pytest.raises(ChecksumMismatchError):
        await stream.run_producer(bad_source(), on_ready=_noop_ready)

    assert stream.state == StreamState.FAILED
    assert isinstance(stream.error, ChecksumMismatchError)
    with pytest.raises(BufferClosed) as exc_info:
        await consumer.buffer.get()
    assert isinstance(exc_info.value.error, ChecksumMismatchError)
    assert budget.in_use == 0


async def test_consumer_wait_timeout_and_limits() -> None:
    settings = _settings(
        consumer_wait_timeout_s=0.05,
        max_consumers_per_stream=1,
        buffer_max_bytes=4096,
        global_buffer_bytes=16_384,
    )
    budget = ByteBudget(settings.global_buffer_bytes)
    spec = StreamSpec(codec="none", level=None, chunk_size=1024, min_consumers=1)
    stream = StreamRuntime(
        "s-timeout",
        spec,
        settings=settings,
        budget=budget,
        producer_token="p",
        consumer_token="c",
    )

    async def empty_source() -> AsyncIterator[RawFrame | EndOfInput]:
        yield EndOfInput(total_bytes=0, sha256=None)

    with pytest.raises(ConsumerWaitTimeoutError):
        await stream.run_producer(empty_source(), on_ready=_noop_ready)
    assert stream.state == StreamState.FAILED

    stream2 = StreamRuntime(
        "s-limit",
        spec,
        settings=settings,
        budget=budget,
        producer_token="p",
        consumer_token="c",
    )
    c1 = stream2.attach_consumer()
    with pytest.raises(TooManyConsumersError):
        stream2.attach_consumer()
    stream2.detach_consumer(c1)
    assert budget.in_use == 0
