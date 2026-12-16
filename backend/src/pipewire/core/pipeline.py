"""Async generator pipeline stages: validate_frames, rechunk, compress."""

from __future__ import annotations

import asyncio
import hashlib
import time
from collections.abc import AsyncIterator
from concurrent.futures import Executor
from dataclasses import dataclass

from pipewire.core.chunks import (
    Chunk,
    CompressedChunk,
    EndOfInput,
    RawFrame,
    Rechunker,
    SequenceValidator,
    crc32,
)
from pipewire.core.compression import Codec, Compressor
from pipewire.core.errors import (
    ChecksumMismatchError,
    DigestMismatchError,
    FrameTooLargeError,
    ProducerDisconnectedError,
    SizeMismatchError,
    StreamTooLargeError,
)

FrameSource = AsyncIterator[RawFrame | EndOfInput]


@dataclass(slots=True)
class PipelineStats:
    """Mutable per-stream pipeline statistics written only by the owning pipeline task."""

    frames_in: int = 0
    bytes_in: int = 0
    chunks_out: int = 0
    bytes_out: int = 0
    compression_ns: int = 0
    sha256: str | None = None
    started_ns: int | None = None
    finished_ns: int | None = None


def _hash_and_crc(payload: bytes, hasher: hashlib._Hash) -> int:
    actual_crc = crc32(payload)
    hasher.update(payload)
    return actual_crc


def _compress_chunk(compressor: Compressor, payload: bytes) -> tuple[bytes, int]:
    t0 = time.perf_counter_ns()
    out = compressor.compress(payload)
    dt = time.perf_counter_ns() - t0
    return out, dt


def _finish_compressor(compressor: Compressor) -> tuple[bytes, int]:
    t0 = time.perf_counter_ns()
    out = compressor.finish()
    dt = time.perf_counter_ns() - t0
    return out, dt


async def validate_frames(
    src: FrameSource,
    *,
    stats: PipelineStats,
    max_frame_bytes: int,
    max_stream_bytes: int | None,
    expected_size: int | None,
    executor: Executor | None = None,
    offload_min_bytes: int = 16_384,
) -> AsyncIterator[RawFrame]:
    """Validate frame sequence, CRC32, size limits, and end-of-input digest/size."""
    validator = SequenceValidator(start=0)
    hasher = hashlib.sha256()
    loop = asyncio.get_running_loop()
    saw_end = False

    async for item in src:
        if isinstance(item, EndOfInput):
            saw_end = True
            digest = hasher.hexdigest()
            stats.sha256 = digest
            stats.finished_ns = time.monotonic_ns()

            if item.total_bytes is not None and item.total_bytes != stats.bytes_in:
                raise SizeMismatchError(
                    f"Declared total_bytes {item.total_bytes} does not match "
                    f"received {stats.bytes_in} bytes"
                )
            if expected_size is not None and expected_size != stats.bytes_in:
                raise SizeMismatchError(
                    f"Expected {expected_size} bytes, received {stats.bytes_in} bytes"
                )
            if item.sha256 is not None and item.sha256.lower() != digest:
                raise DigestMismatchError(
                    f"SHA-256 mismatch: expected {item.sha256.lower()}, computed {digest}"
                )
            break

        payload = item.payload
        frame_len = len(payload)
        if frame_len > max_frame_bytes:
            raise FrameTooLargeError(
                f"Frame size {frame_len} exceeds max_frame_bytes {max_frame_bytes}"
            )

        validator.check(item.seq)

        if max_stream_bytes is not None and stats.bytes_in + frame_len > max_stream_bytes:
            raise StreamTooLargeError(
                f"Stream size {stats.bytes_in + frame_len} exceeds "
                f"max_stream_bytes {max_stream_bytes}"
            )

        if executor is not None and frame_len >= offload_min_bytes:
            actual_crc = await loop.run_in_executor(executor, _hash_and_crc, payload, hasher)
        else:
            actual_crc = _hash_and_crc(payload, hasher)

        if actual_crc != item.crc32:
            raise ChecksumMismatchError(
                f"CRC32 mismatch on frame seq={item.seq}: "
                f"expected {item.crc32:#010x}, computed {actual_crc:#010x}"
            )

        if stats.started_ns is None:
            stats.started_ns = item.received_ns
        stats.frames_in += 1
        stats.bytes_in += frame_len
        yield item

    if not saw_end:
        raise ProducerDisconnectedError("Producer disconnected before sending complete")


async def rechunk(
    frames: AsyncIterator[RawFrame],
    *,
    stream_id: str,
    chunk_size: int,
) -> AsyncIterator[Chunk]:
    """Coalesce/split validated frames into fixed chunk_size Chunks (final chunk may be short)."""
    rechunker = Rechunker(chunk_size)
    out_seq = 0

    async for frame in frames:
        for payload, ingest_ns in rechunker.feed(frame.payload, frame.received_ns):
            yield Chunk(
                stream_id=stream_id,
                seq=out_seq,
                payload=payload,
                crc32=crc32(payload),
                ingest_ns=ingest_ns,
            )
            out_seq += 1

    tail = rechunker.flush()
    if tail is not None:
        payload, ingest_ns = tail
        yield Chunk(
            stream_id=stream_id,
            seq=out_seq,
            payload=payload,
            crc32=crc32(payload),
            ingest_ns=ingest_ns,
        )


async def compress(
    chunks: AsyncIterator[Chunk],
    *,
    codec: Codec,
    stream_id: str,
    stats: PipelineStats,
    executor: Executor | None = None,
    offload_min_bytes: int = 16_384,
) -> AsyncIterator[CompressedChunk]:
    """Compress chunks using a dedicated per-stream compressor and emit the finish() tail."""
    compressor = codec.new_compressor()
    loop = asyncio.get_running_loop()
    out_seq = 0
    last_ingest_ns = time.monotonic_ns()

    async for chunk in chunks:
        last_ingest_ns = chunk.ingest_ns
        if executor is not None and len(chunk.payload) >= offload_min_bytes:
            compressed, dt = await loop.run_in_executor(
                executor, _compress_chunk, compressor, chunk.payload
            )
        else:
            compressed, dt = _compress_chunk(compressor, chunk.payload)

        stats.compression_ns += dt
        if compressed:
            stats.chunks_out += 1
            stats.bytes_out += len(compressed)
            yield CompressedChunk(
                stream_id=stream_id,
                seq=out_seq,
                payload=compressed,
                crc32=crc32(compressed),
                original_size=len(chunk.payload),
                ingest_ns=chunk.ingest_ns,
            )
            out_seq += 1

    if executor is not None:
        tail, dt = await loop.run_in_executor(executor, _finish_compressor, compressor)
    else:
        tail, dt = _finish_compressor(compressor)

    stats.compression_ns += dt
    if tail:
        stats.chunks_out += 1
        stats.bytes_out += len(tail)
        yield CompressedChunk(
            stream_id=stream_id,
            seq=out_seq,
            payload=tail,
            crc32=crc32(tail),
            original_size=0,
            ingest_ns=last_ingest_ns,
        )
