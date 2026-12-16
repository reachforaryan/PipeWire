"""Unit tests for pipewire.core.compression."""

from __future__ import annotations

import os

import pytest

from pipewire.core.compression import (
    ZSTD_MAX_LEVEL,
    ZSTD_MIN_LEVEL,
    IdentityCodec,
    ZstdCodec,
    available_codecs,
    get_codec,
)
from pipewire.core.errors import CompressionError, InvalidCodecError, TruncatedStreamError


def test_available_codecs_and_get_codec() -> None:
    assert available_codecs() == ["zstd", "none"]
    z = get_codec("zstd", None)
    assert isinstance(z, ZstdCodec)
    assert z.level == 3

    ident = get_codec("none", None)
    assert isinstance(ident, IdentityCodec)
    assert ident.level is None

    with pytest.raises(InvalidCodecError):
        get_codec("gzip", None)
    with pytest.raises(InvalidCodecError):
        get_codec("none", 1)
    with pytest.raises(InvalidCodecError):
        get_codec("zstd", ZSTD_MIN_LEVEL - 1)
    with pytest.raises(InvalidCodecError):
        get_codec("zstd", ZSTD_MAX_LEVEL + 1)


@pytest.mark.parametrize("level", [ZSTD_MIN_LEVEL, 1, 3, 9, 15, ZSTD_MAX_LEVEL])
@pytest.mark.parametrize(
    "chunks",
    [
        [],
        [b"a"],
        [b"A" * 65_536],
        [b"hello " * 1000, b"world " * 1000, b"!"],
        [os.urandom(4096), os.urandom(4096)],
    ],
)
def test_zstd_roundtrip_and_chunk_at_a_time_decode(level: int, chunks: list[bytes]) -> None:
    codec = get_codec("zstd", level)
    comp = codec.new_compressor()
    decomp = codec.new_decompressor()

    expected_prefix = bytearray()
    decoded = bytearray()
    for ch in chunks:
        c = comp.compress(ch)
        if c:
            decoded.extend(decomp.decompress(c))
        expected_prefix.extend(ch)
        # Block flush ensures consumer decodes each chunk immediately.
        assert bytes(decoded) == bytes(expected_prefix)

    tail = comp.finish()
    if tail:
        decoded.extend(decomp.decompress(tail))
    decomp.finish()
    assert bytes(decoded) == bytes(expected_prefix)


def test_zstd_interleaved_stream_isolation() -> None:
    c1 = get_codec("zstd", 1).new_compressor()
    c2 = get_codec("zstd", 9).new_compressor()
    d1 = get_codec("zstd", 1).new_decompressor()
    d2 = get_codec("zstd", 9).new_decompressor()

    out1 = bytearray()
    out2 = bytearray()
    for i in range(10):
        p1 = f"stream-one-{i}-".encode() * 200
        p2 = f"stream-two-{i}-".encode() * 200
        out1.extend(d1.decompress(c1.compress(p1)))
        out2.extend(d2.decompress(c2.compress(p2)))

    out1.extend(d1.decompress(c1.finish()))
    out2.extend(d2.decompress(c2.finish()))
    d1.finish()
    d2.finish()
    assert out1.startswith(b"stream-one-0-")
    assert out2.startswith(b"stream-two-0-")


def test_zstd_truncated_frame_detected() -> None:
    codec = get_codec("zstd", 3)
    comp = codec.new_compressor()
    decomp = codec.new_decompressor()

    block = comp.compress(b"hello world " * 100)
    # Intentionally omit comp.finish()
    decomp.decompress(block)
    with pytest.raises(TruncatedStreamError):
        decomp.finish()


def test_zstd_corrupted_byte_detected() -> None:
    codec = get_codec("zstd", 3)
    comp = codec.new_compressor()
    data = bytearray(comp.compress(b"integrity test payload " * 200) + comp.finish())
    # Flip a byte in the middle of the frame.
    data[len(data) // 2] ^= 0xFF

    decomp = codec.new_decompressor()
    with pytest.raises(CompressionError):
        decomp.decompress(bytes(data))
        decomp.finish()


def test_identity_codec_roundtrip() -> None:
    codec = get_codec("none", None)
    comp = codec.new_compressor()
    decomp = codec.new_decompressor()
    assert decomp.decompress(comp.compress(b"raw")) == b"raw"
    assert comp.finish() == b""
    decomp.finish()
