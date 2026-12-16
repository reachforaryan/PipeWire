"""Pydantic v2 request and response schemas for the PipeWire REST API."""

from __future__ import annotations

from pydantic import BaseModel, Field, field_validator

from pipewire.core.stream import StreamRuntime


class CompressionConfig(BaseModel):
    codec: str = Field(default="zstd", min_length=1, max_length=32)
    level: int | None = None


class CreateStreamRequest(BaseModel):
    content_type: str = Field(default="application/octet-stream", min_length=1, max_length=256)
    expected_size: int | None = Field(default=None, ge=0)
    metadata: dict[str, str] = Field(default_factory=dict)
    compression: CompressionConfig = Field(default_factory=CompressionConfig)
    chunk_size: int | None = Field(default=None, ge=1)
    min_consumers: int = Field(default=1, ge=0)

    @field_validator("metadata")
    @classmethod
    def _validate_metadata(cls, value: dict[str, str]) -> dict[str, str]:
        if len(value) > 32:
            raise ValueError("metadata may contain at most 32 keys")
        for k, v in value.items():
            if len(k) > 64:
                raise ValueError(f"metadata key {k!r} exceeds 64 characters")
            if len(v) > 256:
                raise ValueError(f"metadata value for {k!r} exceeds 256 characters")
        return value


class ErrorDetail(BaseModel):
    code: str
    message: str


class ErrorBody(BaseModel):
    error: ErrorDetail


class QueueInfo(BaseModel):
    items: int
    bytes: int
    max_items: int
    max_bytes: int
    high_water_bytes: int
    put_waits: int
    put_wait_seconds_max: float
    residence_seconds_max: float


class StreamInfo(BaseModel):
    id: str
    state: str
    content_type: str
    expected_size: int | None
    metadata: dict[str, str]
    codec: str
    level: int | None
    chunk_size: int
    min_consumers: int
    created_at: float
    started_at: float | None
    finished_at: float | None
    bytes_in: int
    bytes_out: int
    bytes_delivered: int
    frames_in: int
    chunks_out: int
    compression_ratio: float | None
    compression_seconds: float
    sha256: str | None
    producer_connected: bool
    consumers: int
    queues: list[QueueInfo]
    error: ErrorDetail | None


class StreamEndpoints(BaseModel):
    produce: str
    consume: str


class CreateStreamResponse(BaseModel):
    stream: StreamInfo
    producer_token: str
    consumer_token: str
    endpoints: StreamEndpoints


def stream_to_info(stream: StreamRuntime) -> StreamInfo:
    """Convert a StreamRuntime to a public StreamInfo (never exposing tokens)."""
    bytes_delivered = stream.bytes_delivered
    comp_ratio = (
        round(stream.stats.bytes_in / stream.stats.bytes_out, 4)
        if stream.stats.bytes_out > 0
        else None
    )
    queues = [
        QueueInfo(
            items=q.items,
            bytes=q.bytes,
            max_items=q.max_items,
            max_bytes=q.max_bytes,
            high_water_bytes=q.high_water_bytes,
            put_waits=q.put_waits,
            put_wait_seconds_max=round(q.put_wait_seconds_max, 6),
            residence_seconds_max=round(q.residence_seconds_max, 6),
        )
        for q in stream.queue_stats()
    ]
    return StreamInfo(
        id=stream.id,
        state=stream.state.value,
        content_type=stream.spec.content_type,
        expected_size=stream.spec.expected_size,
        metadata=dict(stream.spec.metadata),
        codec=stream.spec.codec,
        level=stream.spec.level,
        chunk_size=stream.spec.chunk_size,
        min_consumers=stream.spec.min_consumers,
        created_at=stream.created_at,
        started_at=stream.started_at,
        finished_at=stream.finished_at,
        bytes_in=stream.stats.bytes_in,
        bytes_out=stream.stats.bytes_out,
        bytes_delivered=bytes_delivered,
        frames_in=stream.stats.frames_in,
        chunks_out=stream.stats.chunks_out,
        compression_ratio=comp_ratio,
        compression_seconds=round(stream.stats.compression_ns / 1e9, 6),
        sha256=stream.stats.sha256,
        producer_connected=stream.producer_connected,
        consumers=len(stream.consumers),
        queues=queues,
        error=(
            ErrorDetail(code=stream.error.code, message=stream.error.message)
            if stream.error is not None
            else None
        ),
    )
