from __future__ import annotations

import pytest

from pipewire.config import Settings
from pipewire.core.errors import FrameTooLargeError, MalformedFrameError
from pipewire.protocol import (
    HEADER_SIZE,
    FrameType,
    compute_crc32,
    decode_control,
    decode_data_frame,
    encode_control,
    encode_data_frame,
)


def test_data_frame_round_trip() -> None:
    payload = b"hello pipewire"
    raw = encode_data_frame(FrameType.DATA_IN, seq=7, payload=payload)
    assert len(raw) == HEADER_SIZE + len(payload)
    frame = decode_data_frame(raw, expected_type=FrameType.DATA_IN, max_payload_bytes=1024)
    assert frame.frame_type is FrameType.DATA_IN
    assert frame.seq == 7
    assert frame.crc32 == compute_crc32(payload)
    assert frame.orig_size == 0
    assert frame.payload == payload


def test_data_out_orig_size_preserved() -> None:
    raw = encode_data_frame(FrameType.DATA_OUT, seq=0, payload=b"abc", orig_size=1234)
    frame = decode_data_frame(raw, expected_type=FrameType.DATA_OUT)
    assert frame.orig_size == 1234
    assert frame.payload == b"abc"


def test_decode_rejects_short_bad_magic_wrong_type_and_oversized() -> None:
    with pytest.raises(MalformedFrameError):
        decode_data_frame(b"short")

    bad_magic = b"XX" + encode_data_frame(FrameType.DATA_IN, 0, b"a")[2:]
    with pytest.raises(MalformedFrameError):
        decode_data_frame(bad_magic)

    raw = encode_data_frame(FrameType.DATA_IN, 0, b"a" * 10)
    with pytest.raises(MalformedFrameError):
        decode_data_frame(raw, expected_type=FrameType.DATA_OUT)

    with pytest.raises(FrameTooLargeError):
        decode_data_frame(raw, max_payload_bytes=5)


def test_control_round_trip_and_validation() -> None:
    encoded = encode_control({"type": "complete", "total_bytes": 42})
    assert decode_control(encoded) == {"type": "complete", "total_bytes": 42}

    with pytest.raises(MalformedFrameError):
        decode_control("{not json")

    with pytest.raises(MalformedFrameError):
        decode_control("[1, 2, 3]")

    with pytest.raises(MalformedFrameError):
        decode_control('{"no_type": true}')


def test_settings_bounds_validation() -> None:
    s = Settings()
    assert s.min_chunk_size <= s.default_chunk_size <= s.max_chunk_size
    assert s.buffer_max_bytes <= s.global_buffer_bytes

    with pytest.raises(ValueError):
        Settings(min_chunk_size=100_000, default_chunk_size=65_536)

    with pytest.raises(ValueError):
        Settings(buffer_max_bytes=100_000_000, global_buffer_bytes=1_000_000)
