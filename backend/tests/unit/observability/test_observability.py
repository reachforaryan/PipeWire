"""Unit tests for logging redaction, Prometheus metrics, and SnapshotBuilder."""

from __future__ import annotations

import json
import logging

from pipewire.config import Settings
from pipewire.core.errors import ChecksumMismatchError
from pipewire.core.manager import StreamManager
from pipewire.core.stream import StreamSpec
from pipewire.observability.logging import JsonFormatter, TokenRedactionFilter, redact_tokens
from pipewire.observability.metrics import LATENCY_RING_SIZE, RECENT_ERRORS_SIZE, PipeWireObserver
from pipewire.observability.snapshot import SnapshotBuilder


def test_token_redaction_strips_query_and_bearer() -> None:
    raw = "GET /ws/streams/abc/produce?token=supersecret123 Authorization: Bearer tok_xyz987"
    redacted = redact_tokens(raw)
    assert "supersecret123" not in redacted
    assert "tok_xyz987" not in redacted
    assert "?token=[REDACTED]" in redacted
    assert "Bearer [REDACTED]" in redacted


def test_json_formatter_and_filter_redact_tokens() -> None:
    record = logging.LogRecord(
        name="pipewire.test",
        level=logging.INFO,
        pathname=__file__,
        lineno=1,
        msg="connect ?token=%s header=%s",
        args=("secret_a", "Bearer secret_b"),
        exc_info=None,
    )
    filt = TokenRedactionFilter()
    assert filt.filter(record) is True
    formatted = JsonFormatter().format(record)
    parsed = json.loads(formatted)
    assert "secret_a" not in formatted
    assert "secret_b" not in formatted
    assert parsed["level"] == "INFO"
    assert parsed["logger"] == "pipewire.test"


def test_observer_metrics_and_rings() -> None:
    settings = Settings()
    observer = PipeWireObserver()
    manager = StreamManager(settings, observer=observer)
    observer.bind_manager(manager)

    stream, _, _ = manager.create(StreamSpec(codec="zstd", level=3, chunk_size=4096))
    observer.on_connection("producer", 1)
    observer.on_connection("consumer", 2)
    observer.on_chunk_out(stream.id, 4096, 1024, 0.002)
    observer.on_chunk_delivered(stream.id, 1024, 0.005, 0.001)
    observer.on_backpressure(stream.id, 0.01)
    observer.on_error(stream.id, ChecksumMismatchError("bad crc"))

    payload, content_type = observer.render_metrics()
    text = payload.decode("utf-8")
    assert "text/plain" in content_type
    assert "pipewire_streams_created_total 1.0" in text
    assert 'pipewire_connections{role="producer"} 1.0' in text
    assert 'pipewire_connections{role="consumer"} 2.0' in text
    assert 'pipewire_errors_total{code="checksum_mismatch"} 1.0' in text
    assert "pipewire_chunk_latency_seconds_count 1.0" in text
    assert "pipewire_buffer_budget_bytes" in text
    assert "pipewire_process_rss_bytes" in text

    # Ring bounds
    for i in range(LATENCY_RING_SIZE + 50):
        observer.on_chunk_delivered(stream.id, 1, 0.001 * (i % 10), 0.0)
    assert len(observer.latency_ring) == LATENCY_RING_SIZE

    for i in range(RECENT_ERRORS_SIZE + 10):
        observer.on_error(stream.id, ChecksumMismatchError(f"err-{i}"))
    assert len(observer.recent_errors) == RECENT_ERRORS_SIZE


def test_snapshot_builder_schema() -> None:
    settings = Settings()
    observer = PipeWireObserver()
    manager = StreamManager(settings, observer=observer)
    observer.bind_manager(manager)
    builder = SnapshotBuilder(manager, observer)

    stream, _, _ = manager.create(StreamSpec(codec="none", chunk_size=4096))
    observer.on_chunk_delivered(stream.id, 512, 0.004, 0.001)
    snap = builder.build()

    assert set(snap.keys()) >= {
        "ts",
        "uptime_s",
        "shutting_down",
        "totals",
        "rates",
        "compression",
        "connections",
        "state_counts",
        "buffers",
        "latency_ms",
        "process",
        "streams",
        "recent_errors",
    }
    assert snap["shutting_down"] is False
    assert snap["totals"]["streams_created"] == 1
    assert snap["totals"]["bytes_delivered"] == 512
    assert snap["latency_ms"]["samples"] == 1
    assert snap["latency_ms"]["p50"] is not None
    assert snap["process"]["rss_bytes"] > 0
    assert len(snap["streams"]) == 1
    assert "producer_token" not in json.dumps(snap)
    assert "consumer_token" not in json.dumps(snap)
