"""Live observability snapshot builder matching docs/architecture.md §9."""

from __future__ import annotations

import math
import time
from typing import Any

import psutil

from pipewire.core.manager import StreamManager
from pipewire.core.stream import StreamRuntime, StreamState
from pipewire.observability.metrics import PipeWireObserver

MAX_FINISHED_IN_SNAPSHOT = 50


def _percentile(sorted_vals: list[float], p: float) -> float:
    if not sorted_vals:
        return 0.0
    if len(sorted_vals) == 1:
        return sorted_vals[0]
    k = (len(sorted_vals) - 1) * p
    f = math.floor(k)
    c = math.ceil(k)
    if f == c:
        return sorted_vals[int(k)]
    return sorted_vals[f] + (sorted_vals[c] - sorted_vals[f]) * (k - f)


class SnapshotBuilder:
    """Builds JSON-serializable dashboard snapshots with real counter-delta rates."""

    def __init__(self, manager: StreamManager, observer: PipeWireObserver) -> None:
        self._manager = manager
        self._observer = observer
        self._process = psutil.Process()
        # Prime cpu_percent so subsequent calls return non-blocking delta percentages.
        self._process.cpu_percent(interval=None)
        self._started_monotonic = time.monotonic()
        self._last_monotonic = self._started_monotonic
        self._last_bytes_in = 0
        self._last_bytes_out = 0
        self._last_bytes_delivered = 0
        self._stream_prev_in: dict[str, tuple[float, int]] = {}

    def build(self) -> dict[str, Any]:
        now_wall = time.time()
        now_mono = time.monotonic()
        dt = now_mono - self._last_monotonic
        totals = self._manager.totals

        if dt > 0.0:
            rate_in = max(0.0, (totals.bytes_in - self._last_bytes_in) / dt)
            rate_out = max(0.0, (totals.bytes_out - self._last_bytes_out) / dt)
            rate_delivered = max(0.0, (totals.bytes_delivered - self._last_bytes_delivered) / dt)
        else:
            rate_in = 0.0
            rate_out = 0.0
            rate_delivered = 0.0

        self._last_monotonic = now_mono
        self._last_bytes_in = totals.bytes_in
        self._last_bytes_out = totals.bytes_out
        self._last_bytes_delivered = totals.bytes_delivered

        ratio: float | None = (
            round(totals.bytes_in / totals.bytes_out, 4) if totals.bytes_out > 0 else None
        )
        bytes_saved = totals.bytes_in - totals.bytes_out

        all_streams = self._manager.list()
        state_counts: dict[str, int] = {s.value: 0 for s in StreamState}
        active_streams: list[StreamRuntime] = []
        finished_streams: list[StreamRuntime] = []
        for s in all_streams:
            state_counts[s.state.value] += 1
            if s.state.is_terminal:
                finished_streams.append(s)
            else:
                active_streams.append(s)

        selected_streams = active_streams + finished_streams[:MAX_FINISHED_IN_SNAPSHOT]
        active_ids = {s.id for s in selected_streams}
        for stale_id in list(self._stream_prev_in):
            if stale_id not in active_ids:
                self._stream_prev_in.pop(stale_id, None)

        stream_summaries = [self._stream_summary(s, now_mono) for s in selected_streams]

        budget = self._manager.budget
        utilization = (budget.in_use / budget.capacity) if budget.capacity > 0 else 0.0

        lat_samples_ms = sorted(v * 1000.0 for v in self._observer.latency_ring)
        if lat_samples_ms:
            latency_ms: dict[str, Any] = {
                "p50": round(_percentile(lat_samples_ms, 0.50), 3),
                "p95": round(_percentile(lat_samples_ms, 0.95), 3),
                "p99": round(_percentile(lat_samples_ms, 0.99), 3),
                "samples": len(lat_samples_ms),
            }
        else:
            latency_ms = {"p50": None, "p95": None, "p99": None, "samples": 0}

        rss_bytes = int(self._process.memory_info().rss)
        cpu_percent = round(float(self._process.cpu_percent(interval=None)), 2)
        threads = int(self._process.num_threads())

        return {
            "ts": round(now_wall, 3),
            "uptime_s": round(now_mono - self._started_monotonic, 3),
            "shutting_down": not self._manager.accepting,
            "totals": {
                "streams_created": totals.streams_created,
                "streams_completed": totals.streams_completed,
                "streams_cancelled": totals.streams_cancelled,
                "streams_failed": totals.streams_failed,
                "bytes_in": totals.bytes_in,
                "bytes_out": totals.bytes_out,
                "bytes_delivered": totals.bytes_delivered,
                "chunks_in": totals.chunks_in,
                "chunks_out": totals.chunks_out,
                "backpressure_events": totals.backpressure_events,
                "slow_consumer_disconnects": totals.slow_consumer_disconnects,
                "errors": totals.errors,
            },
            "rates": {
                "bytes_in_per_s": round(rate_in, 2),
                "bytes_out_per_s": round(rate_out, 2),
                "bytes_delivered_per_s": round(rate_delivered, 2),
            },
            "compression": {
                "ratio": ratio,
                "bytes_saved": bytes_saved,
            },
            "connections": {
                "producers": self._observer.connections.get("producer", 0),
                "consumers": self._observer.connections.get("consumer", 0),
                "dashboards": self._observer.connections.get("dashboard", 0),
            },
            "state_counts": state_counts,
            "buffers": {
                "budget_bytes": budget.capacity,
                "in_use_bytes": budget.in_use,
                "high_water_bytes": budget.high_water,
                "utilization": round(utilization, 4),
            },
            "latency_ms": latency_ms,
            "process": {
                "rss_bytes": rss_bytes,
                "cpu_percent": cpu_percent,
                "threads": threads,
            },
            "streams": stream_summaries,
            "recent_errors": [e.to_dict() for e in self._observer.recent_errors],
        }

    def _stream_summary(self, s: StreamRuntime, now_mono: float) -> dict[str, Any]:
        prev = self._stream_prev_in.get(s.id)
        if prev is not None and now_mono > prev[0]:
            rate_in_per_s = max(0.0, (s.stats.bytes_in - prev[1]) / (now_mono - prev[0]))
        else:
            rate_in_per_s = 0.0
        self._stream_prev_in[s.id] = (now_mono, s.stats.bytes_in)

        qstats = s.queue_stats()
        q_items = sum(q.items for q in qstats)
        q_bytes = sum(q.bytes for q in qstats)
        q_max_bytes = sum(q.max_bytes for q in qstats)
        q_put_waits = sum(q.put_waits for q in qstats)
        q_util = (q_bytes / q_max_bytes) if q_max_bytes > 0 else 0.0

        bytes_delivered = s.bytes_delivered
        comp_ratio = (
            round(s.stats.bytes_in / s.stats.bytes_out, 4) if s.stats.bytes_out > 0 else None
        )

        return {
            "id": s.id,
            "state": s.state.value,
            "content_type": s.spec.content_type,
            "expected_size": s.spec.expected_size,
            "codec": s.spec.codec,
            "level": s.spec.level,
            "chunk_size": s.spec.chunk_size,
            "min_consumers": s.spec.min_consumers,
            "created_at": s.created_at,
            "started_at": s.started_at,
            "finished_at": s.finished_at,
            "bytes_in": s.stats.bytes_in,
            "bytes_out": s.stats.bytes_out,
            "bytes_delivered": bytes_delivered,
            "frames_in": s.stats.frames_in,
            "chunks_out": s.stats.chunks_out,
            "compression_ratio": comp_ratio,
            "compression_seconds": round(s.stats.compression_ns / 1e9, 6),
            "sha256": s.stats.sha256,
            "producer_connected": s.producer_connected,
            "consumers": len(s.consumers),
            "queue": {
                "items": q_items,
                "bytes": q_bytes,
                "max_bytes": q_max_bytes,
                "utilization": round(q_util, 4),
                "put_waits": q_put_waits,
            },
            "rate_in_per_s": round(rate_in_per_s, 2),
            "error": s.error.to_dict() if s.error is not None else None,
        }
