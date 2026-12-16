"""Environment-based configuration for PipeWire."""

from __future__ import annotations

from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime configuration loaded from PIPEWIRE_* environment variables."""

    model_config = SettingsConfigDict(
        env_prefix="PIPEWIRE_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # Server
    host: str = "127.0.0.1"
    port: int = Field(default=8000, ge=1, le=65535)
    log_level: str = "INFO"
    cors_origins: list[str] = Field(
        default_factory=lambda: ["http://localhost:5173", "http://127.0.0.1:5173"]
    )

    # Chunking & framing
    default_chunk_size: int = Field(default=65_536, ge=1024, le=4 * 1024 * 1024)
    min_chunk_size: int = Field(default=1024, ge=256)
    max_chunk_size: int = Field(default=4 * 1024 * 1024, ge=1024)
    max_frame_bytes: int = Field(default=4 * 1024 * 1024, ge=1024)
    max_stream_bytes: int | None = Field(default=None, ge=1)

    # Buffering & backpressure
    buffer_max_items: int = Field(default=64, ge=1, le=4096)
    buffer_max_bytes: int = Field(default=4 * 1024 * 1024, ge=4096)
    global_buffer_bytes: int = Field(default=64 * 1024 * 1024, ge=16_384)
    slow_consumer_timeout_s: float = Field(default=15.0, gt=0.0)
    consumer_wait_timeout_s: float = Field(default=30.0, gt=0.0)
    producer_idle_timeout_s: float = Field(default=60.0, gt=0.0)

    # Concurrency & limits
    max_active_streams: int = Field(default=64, ge=1)
    max_consumers_per_stream: int = Field(default=16, ge=1)
    executor_workers: int = Field(default=4, ge=1, le=64)
    executor_offload_min_bytes: int = Field(default=16_384, ge=0)

    # Retention & lifecycle
    finished_stream_retention: int = Field(default=200, ge=1)
    finished_stream_ttl_s: float = Field(default=3600.0, gt=0.0)
    shutdown_grace_s: float = Field(default=10.0, ge=0.0)

    # Observability
    snapshot_interval_s: float = Field(default=0.5, ge=0.05, le=60.0)

    # WebSocket transport
    ws_max_queue: int = Field(default=16, ge=1, le=1024)
    ws_ping_interval_s: float | None = Field(default=20.0, gt=0.0)
    ws_ping_timeout_s: float | None = Field(default=20.0, gt=0.0)

    @model_validator(mode="after")
    def _validate_bounds(self) -> Settings:
        if self.min_chunk_size > self.default_chunk_size:
            raise ValueError("min_chunk_size must be <= default_chunk_size")
        if self.default_chunk_size > self.max_chunk_size:
            raise ValueError("default_chunk_size must be <= max_chunk_size")
        if self.buffer_max_bytes > self.global_buffer_bytes:
            raise ValueError("buffer_max_bytes must be <= global_buffer_bytes")
        return self
