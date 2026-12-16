"""Prometheus metrics and Observer implementation for PipeWire."""

from __future__ import annotations

import logging
import time
from collections import deque
from collections.abc import Iterator
from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal

import psutil
from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, Histogram, generate_latest
from prometheus_client.core import CounterMetricFamily, GaugeMetricFamily
from prometheus_client.metrics_core import Metric

from pipewire.core.errors import PipelineError
from pipewire.core.stream import StreamRuntime, StreamState

if TYPE_CHECKING:
    from pipewire.core.manager import StreamManager

logger = logging.getLogger("pipewire.observability")

LATENCY_RING_SIZE = 2048
RECENT_ERRORS_SIZE = 50


@dataclass(slots=True, frozen=True)
class ErrorRecord:
    ts: float
    stream_id: str | None
    code: str
    message: str

    def to_dict(self) -> dict[str, object]:
        return {
            "ts": self.ts,
            "stream_id": self.stream_id,
            "code": self.code,
            "message": self.message,
        }


class _PipeWireCollector:
    """Custom Prometheus collector reading live state from StreamManager and PipeWireObserver."""

    def __init__(self, observer: PipeWireObserver) -> None:
        self._observer = observer
        self._process = psutil.Process()

    def collect(self) -> Iterator[Metric]:
        manager = self._observer.manager
        totals = manager.totals if manager is not None else None

        yield CounterMetricFamily(
            "pipewire_streams_created_total",
            "Total streams created",
            value=float(totals.streams_created if totals else 0),
        )

        finished = CounterMetricFamily(
            "pipewire_streams_finished_total",
            "Total streams finished by outcome",
            labels=["outcome"],
        )
        finished.add_metric(["completed"], float(totals.streams_completed if totals else 0))
        finished.add_metric(["cancelled"], float(totals.streams_cancelled if totals else 0))
        finished.add_metric(["failed"], float(totals.streams_failed if totals else 0))
        yield finished

        yield CounterMetricFamily(
            "pipewire_bytes_in_total",
            "Total uncompressed input bytes ingested",
            value=float(totals.bytes_in if totals else 0),
        )
        yield CounterMetricFamily(
            "pipewire_bytes_out_total",
            "Total compressed output bytes produced",
            value=float(totals.bytes_out if totals else 0),
        )
        yield CounterMetricFamily(
            "pipewire_bytes_delivered_total",
            "Total compressed bytes delivered to consumers",
            value=float(totals.bytes_delivered if totals else 0),
        )
        yield CounterMetricFamily(
            "pipewire_chunks_in_total",
            "Total input frames ingested",
            value=float(totals.chunks_in if totals else 0),
        )
        yield CounterMetricFamily(
            "pipewire_chunks_out_total",
            "Total compressed chunks produced",
            value=float(totals.chunks_out if totals else 0),
        )
        yield CounterMetricFamily(
            "pipewire_backpressure_events_total",
            "Total backpressure wait events",
            value=float(totals.backpressure_events if totals else 0),
        )
        yield CounterMetricFamily(
            "pipewire_slow_consumer_disconnects_total",
            "Total slow consumers detached",
            value=float(totals.slow_consumer_disconnects if totals else 0),
        )

        errors_metric = CounterMetricFamily(
            "pipewire_errors_total",
            "Total errors by stable error code",
            labels=["code"],
        )
        for code, count in sorted(self._observer.error_counts.items()):
            errors_metric.add_metric([code], float(count))
        yield errors_metric

        state_counts: dict[StreamState, int] = {s: 0 for s in StreamState}
        if manager is not None:
            for stream in manager.list():
                state_counts[stream.state] += 1
        streams_gauge = GaugeMetricFamily(
            "pipewire_streams",
            "Current number of streams by state",
            labels=["state"],
        )
        for state in StreamState:
            streams_gauge.add_metric([state.value], float(state_counts[state]))
        yield streams_gauge

        conn_gauge = GaugeMetricFamily(
            "pipewire_connections",
            "Current active WebSocket connections by role",
            labels=["role"],
        )
        for role in ("producer", "consumer", "dashboard"):
            conn_gauge.add_metric([role], float(self._observer.connections.get(role, 0)))
        yield conn_gauge

        in_use = manager.budget.in_use if manager is not None else 0
        budget_cap = manager.budget.capacity if manager is not None else 0
        yield GaugeMetricFamily(
            "pipewire_buffer_bytes",
            "Current bytes held across all consumer buffers",
            value=float(in_use),
        )
        yield GaugeMetricFamily(
            "pipewire_buffer_budget_bytes",
            "Configured global buffer byte budget",
            value=float(budget_cap),
        )

        rss = int(self._process.memory_info().rss)
        yield GaugeMetricFamily(
            "pipewire_process_rss_bytes",
            "Current process resident set size in bytes",
            value=float(rss),
        )


class PipeWireObserver:
    """Implements core.manager.Observer with per-app Prometheus registry and rings."""

    def __init__(self) -> None:
        self.registry: CollectorRegistry = CollectorRegistry()
        self.manager: StreamManager | None = None
        self.connections: dict[str, int] = {
            "producer": 0,
            "consumer": 0,
            "dashboard": 0,
        }
        self.latency_ring: deque[float] = deque(maxlen=LATENCY_RING_SIZE)
        self.recent_errors: deque[ErrorRecord] = deque(maxlen=RECENT_ERRORS_SIZE)
        self.error_counts: dict[str, int] = {}
        self._stream_codecs: dict[str, str] = {}

        self.chunk_latency_hist = Histogram(
            "pipewire_chunk_latency_seconds",
            "End-to-end chunk latency from ingest to consumer send",
            registry=self.registry,
        )
        self.queue_residence_hist = Histogram(
            "pipewire_queue_residence_seconds",
            "Time a chunk spent in a consumer buffer",
            registry=self.registry,
        )
        self.backpressure_wait_hist = Histogram(
            "pipewire_backpressure_wait_seconds",
            "Duration a producer waited due to backpressure",
            registry=self.registry,
        )
        self.compression_hist = Histogram(
            "pipewire_compression_seconds",
            "Compression duration per chunk",
            labelnames=["codec"],
            registry=self.registry,
        )

        self.registry.register(_PipeWireCollector(self))

    def bind_manager(self, manager: StreamManager) -> None:
        self.manager = manager

    def on_stream_created(self, s: StreamRuntime) -> None:
        self._stream_codecs[s.id] = s.spec.codec
        logger.info(
            "Stream created",
            extra={"stream_id": s.id},
        )

    def on_state_change(self, s: StreamRuntime, old: StreamState, new: StreamState) -> None:
        if new.is_terminal:
            self._stream_codecs.pop(s.id, None)
        logger.info(
            "Stream state changed: %s -> %s",
            old.value,
            new.value,
            extra={"stream_id": s.id},
        )

    def on_error(self, stream_id: str | None, error: PipelineError) -> None:
        self.error_counts[error.code] = self.error_counts.get(error.code, 0) + 1
        self.recent_errors.append(
            ErrorRecord(
                ts=time.time(),
                stream_id=stream_id,
                code=error.code,
                message=error.message,
            )
        )
        logger.warning(
            "Stream error (%s): %s",
            error.code,
            error.message,
            extra={"stream_id": stream_id, "error_code": error.code},
        )

    def on_backpressure(self, stream_id: str, waited_s: float) -> None:
        self.backpressure_wait_hist.observe(max(0.0, waited_s))

    def on_chunk_out(
        self, stream_id: str, original: int, compressed: int, compression_s: float
    ) -> None:
        codec = self._stream_codecs.get(stream_id, "unknown")
        self.compression_hist.labels(codec=codec).observe(max(0.0, compression_s))

    def on_chunk_delivered(
        self, stream_id: str, nbytes: int, latency_s: float, residence_s: float
    ) -> None:
        if self.manager is not None:
            self.manager.totals.bytes_delivered += nbytes
        lat = max(0.0, latency_s)
        res = max(0.0, residence_s)
        self.latency_ring.append(lat)
        self.chunk_latency_hist.observe(lat)
        self.queue_residence_hist.observe(res)

    def on_connection(self, role: Literal["producer", "consumer", "dashboard"], delta: int) -> None:
        current = self.connections.get(role, 0) + delta
        self.connections[role] = max(0, current)

    def render_metrics(self) -> tuple[bytes, str]:
        return generate_latest(self.registry), CONTENT_TYPE_LATEST
