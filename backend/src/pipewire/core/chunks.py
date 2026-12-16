"""Chunk data types, CRC32 helper, sequence validation, and bounded rechunking."""

from __future__ import annotations

import zlib
from dataclasses import dataclass

from pipewire.core.errors import DuplicateChunkError, SequenceGapError


@dataclass(slots=True, frozen=True)
class RawFrame:
    """One producer data frame, already decoded from the wire."""

    seq: int
    crc32: int
    payload: bytes
    received_ns: int


@dataclass(slots=True, frozen=True)
class EndOfInput:
    """Marks the end of producer input (producer 'complete' or REST close)."""

    total_bytes: int | None
    sha256: str | None


@dataclass(slots=True, frozen=True)
class Chunk:
    """Validated raw data, re-chunked to the configured chunk_size."""

    stream_id: str
    seq: int
    payload: bytes
    crc32: int
    ingest_ns: int

    @property
    def id(self) -> str:
        return f"{self.stream_id}:{self.seq}"


@dataclass(slots=True, frozen=True)
class CompressedChunk:
    """Compressed output chunk ready for fan-out delivery."""

    stream_id: str
    seq: int
    payload: bytes
    crc32: int
    original_size: int
    ingest_ns: int

    @property
    def id(self) -> str:
        return f"{self.stream_id}:{self.seq}"


class SequenceValidator:
    """Strict in-order sequence validator. First anomaly raises."""

    def __init__(self, start: int = 0) -> None:
        self._expected = start

    @property
    def expected(self) -> int:
        return self._expected

    def check(self, seq: int) -> None:
        if seq < self._expected:
            raise DuplicateChunkError(
                f"Duplicate or out-of-order sequence {seq}, expected {self._expected}"
            )
        if seq > self._expected:
            raise SequenceGapError(f"Sequence gap: got {seq}, expected {self._expected}")
        self._expected += 1


def crc32(data: bytes | memoryview) -> int:
    """Return unsigned 32-bit CRC32 of data."""
    return zlib.crc32(data) & 0xFFFFFFFF


class Rechunker:
    """Splits/coalesces byte segments into exact chunk_size pieces (last may be short).

    Holds at most chunk_size - 1 pending bytes at any time.
    """

    def __init__(self, chunk_size: int) -> None:
        if chunk_size <= 0:
            raise ValueError(f"chunk_size must be positive, got {chunk_size}")
        self._chunk_size = chunk_size
        self._buf = bytearray()
        self._buf_ingest_ns: int | None = None

    @property
    def pending_bytes(self) -> int:
        return len(self._buf)

    def feed(self, data: bytes, ingest_ns: int) -> list[tuple[bytes, int]]:
        """Feed raw bytes and return any complete (payload, ingest_ns) chunks."""
        if not data:
            return []

        out: list[tuple[bytes, int]] = []
        view = memoryview(data)
        total = len(data)
        offset = 0

        if self._buf:
            need = self._chunk_size - len(self._buf)
            if total < need:
                self._buf.extend(data)
                return out
            self._buf.extend(view[:need])
            assert self._buf_ingest_ns is not None
            out.append((bytes(self._buf), self._buf_ingest_ns))
            self._buf.clear()
            self._buf_ingest_ns = None
            offset = need

        while total - offset >= self._chunk_size:
            end = offset + self._chunk_size
            out.append((bytes(view[offset:end]), ingest_ns))
            offset = end

        if offset < total:
            self._buf.extend(view[offset:])
            self._buf_ingest_ns = ingest_ns

        return out

    def flush(self) -> tuple[bytes, int] | None:
        """Flush any remaining partial chunk (< chunk_size) or return None if empty."""
        if not self._buf:
            return None
        assert self._buf_ingest_ns is not None
        result = (bytes(self._buf), self._buf_ingest_ns)
        self._buf.clear()
        self._buf_ingest_ns = None
        return result
