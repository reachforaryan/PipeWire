"""Unit tests for pipewire.core.pipeline stages."""

from __future__ import annotations

import hashlib
import time
from collections.abc import AsyncIterator
from concurrent.futures import ThreadPoolExecutor

import pytest

from pipewire.core.chunks import EndOfInput, RawFrame, crc32
from pipewire.core.compression import get_codec
from pipewire.core.errors import (
    ChecksumMismatchError,
    DigestMismatchError,
    DuplicateChunkError,
    FrameTooLargeError,
    ProducerDisconnectedError,
    SequenceGapError,
    SizeMismatchError,
    StreamTooLargeError,
)
from pipewire.core.pipeline import PipelineStats, compress, rechunk, validate_frames


async def _gen_frames(items: list[RawFrame | EndOfInput]) -> AsyncIterator[RawFrame | EndOfInput]:
    for item in items:
        yield item


def _mk_frame(seq: int, payload: bytes, bad_crc: bool = False) -> RawFrame:
    c = crc32(payload) ^ (0xFF if bad_crc else 0)
    return RawFrame(seq=seq, crc32=c, payload=payload, received_ns=time.monotonic_ns())


async def test_full_pipeline_roundtrip_with_executor() -> None:
    raw_parts = [b"hello world! " * 2000, b"pipewire streaming " * 1500, b"tail"]
    full_data = b"".join(raw_parts)
    digest = hashlib.sha256(full_data).hexdigest()

    items: list[RawFrame | EndOfInput] = [_mk_frame(i, p) for i, p in enumerate(raw_parts)]
    items.append(EndOfInput(total_bytes=len(full_data), sha256=digest))

    stats = PipelineStats()
    codec = get_codec("zstd", 3)

    with ThreadPoolExecutor(max_workers=2) as executor:
        validated = validate_frames(
            _gen_frames(items),
            stats=stats,
            max_frame_bytes=1024 * 1024,
            max_stream_bytes=None,
            expected_size=len(full_data),
            executor=executor,
            offload_min_bytes=1024,
        )
        chunked = rechunk(validated, stream_id="s1", chunk_size=4096)
        compressed = compress(
            chunked,
            codec=codec,
            stream_id="s1",
            stats=stats,
            executor=executor,
            offload_min_bytes=1024,
        )

        decomp = codec.new_decompressor()
        out = bytearray()
        async for ch in compressed:
            assert ch.payload
            assert ch.crc32 == crc32(ch.payload)
            out.extend(decomp.decompress(ch.payload))
        decomp.finish()

    assert bytes(out) == full_data
    assert stats.frames_in == 3
    assert stats.bytes_in == len(full_data)
    assert stats.sha256 == digest
    assert stats.chunks_out > 0
    assert stats.bytes_out > 0
    assert stats.compression_ns > 0


async def test_validate_frames_errors() -> None:
    # Checksum mismatch
    with pytest.raises(ChecksumMismatchError):
        async for _ in validate_frames(
            _gen_frames([_mk_frame(0, b"abc", bad_crc=True), EndOfInput(3, None)]),
            stats=PipelineStats(),
            max_frame_bytes=100,
            max_stream_bytes=None,
            expected_size=None,
        ):
            pass

    # Sequence gap
    with pytest.raises(SequenceGapError):
        async for _ in validate_frames(
            _gen_frames([_mk_frame(0, b"a"), _mk_frame(2, b"b"), EndOfInput(2, None)]),
            stats=PipelineStats(),
            max_frame_bytes=100,
            max_stream_bytes=None,
            expected_size=None,
        ):
            pass

    # Duplicate sequence
    with pytest.raises(DuplicateChunkError):
        async for _ in validate_frames(
            _gen_frames([_mk_frame(0, b"a"), _mk_frame(0, b"b"), EndOfInput(2, None)]),
            stats=PipelineStats(),
            max_frame_bytes=100,
            max_stream_bytes=None,
            expected_size=None,
        ):
            pass

    # Frame too large
    with pytest.raises(FrameTooLargeError):
        async for _ in validate_frames(
            _gen_frames([_mk_frame(0, b"x" * 11), EndOfInput(11, None)]),
            stats=PipelineStats(),
            max_frame_bytes=10,
            max_stream_bytes=None,
            expected_size=None,
        ):
            pass

    # Stream too large
    with pytest.raises(StreamTooLargeError):
        async for _ in validate_frames(
            _gen_frames([_mk_frame(0, b"x" * 6), _mk_frame(1, b"y" * 6), EndOfInput(12, None)]),
            stats=PipelineStats(),
            max_frame_bytes=10,
            max_stream_bytes=10,
            expected_size=None,
        ):
            pass

    # Size mismatch
    with pytest.raises(SizeMismatchError):
        async for _ in validate_frames(
            _gen_frames([_mk_frame(0, b"abc"), EndOfInput(999, None)]),
            stats=PipelineStats(),
            max_frame_bytes=100,
            max_stream_bytes=None,
            expected_size=None,
        ):
            pass

    # Digest mismatch
    with pytest.raises(DigestMismatchError):
        async for _ in validate_frames(
            _gen_frames([_mk_frame(0, b"abc"), EndOfInput(3, "0" * 64)]),
            stats=PipelineStats(),
            max_frame_bytes=100,
            max_stream_bytes=None,
            expected_size=None,
        ):
            pass

    # Producer disconnected without EndOfInput
    with pytest.raises(ProducerDisconnectedError):
        async for _ in validate_frames(
            _gen_frames([_mk_frame(0, b"abc")]),
            stats=PipelineStats(),
            max_frame_bytes=100,
            max_stream_bytes=None,
            expected_size=None,
        ):
            pass
