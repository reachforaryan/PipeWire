"""Binary and JSON wire protocol shared by server and client.

See docs/protocol.md for the authoritative specification.
"""

from __future__ import annotations

import json
import struct
import zlib
from dataclasses import dataclass
from enum import IntEnum
from typing import Any

from pipewire.core.errors import FrameTooLargeError, MalformedFrameError

MAGIC = b"PW"
PROTOCOL_VERSION = 1
_HEADER_STRUCT = struct.Struct("!2sBBQII")
HEADER_SIZE = _HEADER_STRUCT.size  # 20 bytes


class FrameType(IntEnum):
    DATA_IN = 0x01
    DATA_OUT = 0x02


@dataclass(slots=True, frozen=True)
class WireDataFrame:
    frame_type: FrameType
    seq: int
    crc32: int
    orig_size: int
    payload: bytes


def compute_crc32(data: bytes | memoryview) -> int:
    return zlib.crc32(data) & 0xFFFFFFFF


def encode_data_frame(
    frame_type: FrameType,
    seq: int,
    payload: bytes,
    *,
    crc32: int | None = None,
    orig_size: int = 0,
) -> bytes:
    """Encode a binary DATA_IN or DATA_OUT frame."""
    if seq < 0:
        raise ValueError("seq must be non-negative")
    if orig_size < 0 or orig_size > 0xFFFFFFFF:
        raise ValueError("orig_size out of uint32 range")
    checksum = compute_crc32(payload) if crc32 is None else (crc32 & 0xFFFFFFFF)
    header = _HEADER_STRUCT.pack(
        MAGIC,
        PROTOCOL_VERSION,
        int(frame_type),
        seq,
        checksum,
        orig_size,
    )
    return header + payload


def decode_data_frame(
    data: bytes,
    *,
    expected_type: FrameType | None = None,
    max_payload_bytes: int | None = None,
) -> WireDataFrame:
    """Decode and validate the header of a binary data frame."""
    if len(data) < HEADER_SIZE:
        raise MalformedFrameError(
            f"Binary frame too short: {len(data)} bytes (minimum {HEADER_SIZE})"
        )
    magic, version, raw_type, seq, crc, orig_size = _HEADER_STRUCT.unpack_from(data, 0)
    if magic != MAGIC:
        raise MalformedFrameError("Invalid frame magic bytes")
    if version != PROTOCOL_VERSION:
        raise MalformedFrameError(f"Unsupported protocol version: {version}")
    try:
        frame_type = FrameType(raw_type)
    except ValueError as exc:
        raise MalformedFrameError(f"Unknown frame type: {raw_type}") from exc
    if expected_type is not None and frame_type is not expected_type:
        raise MalformedFrameError(
            f"Unexpected frame type {frame_type.name}; expected {expected_type.name}"
        )
    payload = data[HEADER_SIZE:]
    if max_payload_bytes is not None and len(payload) > max_payload_bytes:
        raise FrameTooLargeError(
            f"Frame payload {len(payload)} bytes exceeds limit {max_payload_bytes}"
        )
    return WireDataFrame(
        frame_type=frame_type,
        seq=seq,
        crc32=crc,
        orig_size=orig_size,
        payload=payload,
    )


def encode_control(msg: dict[str, Any]) -> str:
    return json.dumps(msg, separators=(",", ":"))


def decode_control(text: str) -> dict[str, Any]:
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError as exc:
        raise MalformedFrameError(f"Invalid JSON control frame: {exc.msg}") from exc
    if not isinstance(parsed, dict) or not isinstance(parsed.get("type"), str):
        raise MalformedFrameError("Control frame must be a JSON object with a string 'type'")
    return parsed
