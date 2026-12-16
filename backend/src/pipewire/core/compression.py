"""Streaming compression codecs (Zstandard and identity/none)."""

from __future__ import annotations

from typing import Protocol

import zstandard as zstd

from pipewire.core.errors import CompressionError, InvalidCodecError, TruncatedStreamError

ZSTD_MIN_LEVEL: int = -7
ZSTD_MAX_LEVEL: int = 22
ZSTD_DEFAULT_LEVEL: int = 3
ZSTD_MAX_WINDOW_SIZE: int = 1 << 27  # 128 MiB


class Compressor(Protocol):
    def compress(self, data: bytes) -> bytes: ...
    def finish(self) -> bytes: ...


class Decompressor(Protocol):
    def decompress(self, data: bytes) -> bytes: ...
    def finish(self) -> None: ...


class Codec(Protocol):
    name: str
    level: int | None

    def new_compressor(self) -> Compressor: ...
    def new_decompressor(self) -> Decompressor: ...


class _ZstdCompressor:
    """Single-stream block-flushed Zstandard compressor."""

    def __init__(self, level: int) -> None:
        cctx = zstd.ZstdCompressor(level=level, write_checksum=True)
        self._cobj = cctx.compressobj()
        self._finished = False

    def compress(self, data: bytes) -> bytes:
        if self._finished:
            raise CompressionError("Zstd compressor already finished")
        try:
            out = self._cobj.compress(data)
            out += self._cobj.flush(zstd.COMPRESSOBJ_FLUSH_BLOCK)
            return bytes(out)
        except zstd.ZstdError as exc:
            raise CompressionError(f"Zstd compression failed: {exc}") from exc

    def finish(self) -> bytes:
        if self._finished:
            raise CompressionError("Zstd compressor already finished")
        self._finished = True
        try:
            return bytes(self._cobj.flush(zstd.COMPRESSOBJ_FLUSH_FINISH))
        except zstd.ZstdError as exc:
            raise CompressionError(f"Zstd finish failed: {exc}") from exc


class _ZstdDecompressor:
    """Single-frame Zstandard decompressor with bounded window and EOF check."""

    def __init__(self) -> None:
        dctx = zstd.ZstdDecompressor(max_window_size=ZSTD_MAX_WINDOW_SIZE)
        self._dobj = dctx.decompressobj()
        self._finished = False

    def decompress(self, data: bytes) -> bytes:
        if self._finished:
            raise CompressionError("Zstd decompressor already finished")
        if self._dobj.eof and data:
            raise CompressionError("Trailing bytes after end of Zstd frame")
        try:
            return bytes(self._dobj.decompress(data))
        except zstd.ZstdError as exc:
            raise CompressionError(f"Zstd decompression failed: {exc}") from exc

    def finish(self) -> None:
        if self._finished:
            return
        self._finished = True
        if not self._dobj.eof:
            raise TruncatedStreamError("Zstd frame is incomplete (truncated stream)")


class ZstdCodec:
    """Zstandard streaming codec with block-flushed chunks and frame checksum."""

    name: str = "zstd"

    def __init__(self, level: int = ZSTD_DEFAULT_LEVEL) -> None:
        if level < ZSTD_MIN_LEVEL or level > ZSTD_MAX_LEVEL:
            raise InvalidCodecError(
                f"Zstd level must be between {ZSTD_MIN_LEVEL} and {ZSTD_MAX_LEVEL}, got {level}"
            )
        self.level: int | None = level

    def new_compressor(self) -> Compressor:
        assert self.level is not None
        return _ZstdCompressor(self.level)

    def new_decompressor(self) -> Decompressor:
        return _ZstdDecompressor()


class _IdentityCompressor:
    def compress(self, data: bytes) -> bytes:
        return data

    def finish(self) -> bytes:
        return b""


class _IdentityDecompressor:
    def decompress(self, data: bytes) -> bytes:
        return data

    def finish(self) -> None:
        return None


class IdentityCodec:
    """Pass-through ('none') codec for uncompressed baseline streaming."""

    name: str = "none"
    level: int | None = None

    def new_compressor(self) -> Compressor:
        return _IdentityCompressor()

    def new_decompressor(self) -> Decompressor:
        return _IdentityDecompressor()


def get_codec(name: str, level: int | None = None) -> Codec:
    """Return a configured Codec instance by name, or raise InvalidCodecError."""
    if name == "zstd":
        resolved_level = ZSTD_DEFAULT_LEVEL if level is None else level
        return ZstdCodec(level=resolved_level)
    if name == "none":
        if level is not None:
            raise InvalidCodecError("Codec 'none' does not accept a compression level")
        return IdentityCodec()
    raise InvalidCodecError(f"Unsupported codec: {name!r}")


def available_codecs() -> list[str]:
    """Return the list of supported codec names."""
    return ["zstd", "none"]
