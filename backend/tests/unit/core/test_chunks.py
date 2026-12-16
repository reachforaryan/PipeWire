"""Unit tests for pipewire.core.chunks."""

from __future__ import annotations

import pytest

from pipewire.core.chunks import (
    Chunk,
    CompressedChunk,
    Rechunker,
    SequenceValidator,
    crc32,
)
from pipewire.core.errors import DuplicateChunkError, SequenceGapError


def test_chunk_and_compressed_chunk_ids() -> None:
    c = Chunk(stream_id="abc", seq=3, payload=b"hi", crc32=crc32(b"hi"), ingest_ns=10)
    cc = CompressedChunk(
        stream_id="abc",
        seq=4,
        payload=b"xy",
        crc32=crc32(b"xy"),
        original_size=10,
        ingest_ns=10,
    )
    assert c.id == "abc:3"
    assert cc.id == "abc:4"


def test_crc32_unsigned_and_memoryview() -> None:
    data = b"hello pipewire"
    assert crc32(data) == crc32(memoryview(data))
    assert 0 <= crc32(data) <= 0xFFFFFFFF


def test_sequence_validator_in_order() -> None:
    v = SequenceValidator(start=0)
    for i in range(5):
        assert v.expected == i
        v.check(i)
    assert v.expected == 5


def test_sequence_validator_gap_and_duplicate() -> None:
    v = SequenceValidator(start=0)
    v.check(0)
    v.check(1)
    with pytest.raises(DuplicateChunkError):
        v.check(1)
    with pytest.raises(DuplicateChunkError):
        v.check(0)
    with pytest.raises(SequenceGapError):
        v.check(3)
    assert v.expected == 2


def test_rechunker_coalesces_splits_and_bounds_pending() -> None:
    r = Rechunker(chunk_size=4)
    assert r.pending_bytes == 0
    assert r.feed(b"", 1) == []

    # Small inputs coalesce; earliest ingest_ns preserved.
    assert r.feed(b"ab", 10) == []
    assert r.pending_bytes == 2
    assert r.feed(b"c", 20) == []
    assert r.pending_bytes == 3
    out = r.feed(b"defghij", 30)
    assert out == [(b"abcd", 10), (b"efgh", 30)]
    assert r.pending_bytes == 2
    assert r.pending_bytes < 4

    tail = r.flush()
    assert tail == (b"ij", 30)
    assert r.pending_bytes == 0
    assert r.flush() is None


def test_rechunker_invalid_size() -> None:
    with pytest.raises(ValueError):
        Rechunker(0)
    with pytest.raises(ValueError):
        Rechunker(-5)
