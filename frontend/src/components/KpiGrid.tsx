import type { HistoryPoint, Snapshot } from "../types/snapshot";
import {
  formatBytes,
  formatCount,
  formatCpuPercent,
  formatLatencyMs,
  formatPercent,
  formatRate,
  formatRatio,
} from "../utils/format";
import { Sparkline } from "./Sparkline";

interface KpiGridProps {
  snapshot: Snapshot | null;
  history: HistoryPoint[];
}

function utilizationTone(utilization: number): string {
  if (utilization >= 0.85) return "tone-danger";
  if (utilization >= 0.6) return "tone-warn";
  return "tone-ok";
}

export function KpiGrid({ snapshot, history }: KpiGridProps) {
  const bytesInHistory = history.map((h) => h.bytesInPerS);
  const bytesOutHistory = history.map((h) => h.bytesOutPerS);
  const rssHistory = history.map((h) => h.rssBytes);

  const bufferUtil = snapshot ? snapshot.buffers.utilization : 0;

  return (
    <section className="kpi-grid" aria-label="System Metrics">
      {/* 1. Streams */}
      <article className="kpi-card">
        <div className="kpi-header">
          <span className="kpi-title">Streams</span>
          <span className="kpi-badge mono">
            {snapshot ? `${formatCount(snapshot.totals.streams_created)} total` : "—"}
          </span>
        </div>
        <div className="kpi-primary mono" data-testid="kpi-active-streams">
          {snapshot ? formatCount(snapshot.state_counts.active) : "—"}
          <span className="kpi-unit">active</span>
        </div>
        <div className="kpi-breakdown mono">
          <span className="text-emerald">
            {snapshot ? formatCount(snapshot.state_counts.completed) : "—"} done
          </span>
          <span className="text-amber">
            {snapshot ? formatCount(snapshot.state_counts.cancelled) : "—"} cancel
          </span>
          <span className="text-rose">
            {snapshot ? formatCount(snapshot.state_counts.failed) : "—"} fail
          </span>
        </div>
      </article>

      {/* 2. Connections */}
      <article className="kpi-card">
        <div className="kpi-header">
          <span className="kpi-title">Connections</span>
          <span className="kpi-badge mono">
            {snapshot ? `${formatCount(snapshot.connections.dashboards)} ui` : "—"}
          </span>
        </div>
        <div className="kpi-split">
          <div>
            <div className="kpi-sublabel">Producers</div>
            <div className="kpi-secondary mono" data-testid="kpi-producers">
              {snapshot ? formatCount(snapshot.connections.producers) : "—"}
            </div>
          </div>
          <div>
            <div className="kpi-sublabel">Consumers</div>
            <div className="kpi-secondary mono" data-testid="kpi-consumers">
              {snapshot ? formatCount(snapshot.connections.consumers) : "—"}
            </div>
          </div>
        </div>
        <div className="kpi-footnote mono">
          {snapshot
            ? `${formatCount(snapshot.totals.chunks_in)} in / ${formatCount(snapshot.totals.chunks_out)} out chunks`
            : "Waiting for telemetry"}
        </div>
      </article>

      {/* 3. Throughput */}
      <article className="kpi-card">
        <div className="kpi-header">
          <span className="kpi-title">Throughput</span>
          <span className="kpi-legend">
            <span className="legend-dot legend-in" /> In
            <span className="legend-dot legend-out" /> Out
          </span>
        </div>
        <div className="kpi-split">
          <div>
            <div className="kpi-sublabel">Incoming</div>
            <div className="kpi-secondary mono" data-testid="kpi-rate-in">
              {snapshot ? formatRate(snapshot.rates.bytes_in_per_s) : "—"}
            </div>
          </div>
          <div>
            <div className="kpi-sublabel">Outgoing</div>
            <div className="kpi-secondary mono" data-testid="kpi-rate-out">
              {snapshot ? formatRate(snapshot.rates.bytes_out_per_s) : "—"}
            </div>
          </div>
        </div>
        <Sparkline
          values={bytesInHistory}
          secondaryValues={bytesOutHistory}
          stroke="var(--accent-cyan)"
          secondaryStroke="var(--accent-emerald)"
          label="Incoming and outgoing throughput history"
        />
      </article>

      {/* 4. Compression */}
      <article className="kpi-card">
        <div className="kpi-header">
          <span className="kpi-title">Compression</span>
          <span className="kpi-badge mono">cumulative</span>
        </div>
        <div className="kpi-primary mono" data-testid="kpi-compression-ratio">
          {snapshot ? formatRatio(snapshot.compression.ratio) : "—"}
        </div>
        <div className="kpi-footnote mono" data-testid="kpi-bytes-saved">
          {snapshot
            ? `${formatBytes(snapshot.compression.bytes_saved)} saved (${formatBytes(snapshot.totals.bytes_in)} → ${formatBytes(snapshot.totals.bytes_out)})`
            : "No compressed bytes yet"}
        </div>
      </article>

      {/* 5. Processing Latency */}
      <article className="kpi-card">
        <div className="kpi-header">
          <span className="kpi-title">Processing Latency</span>
          <span className="kpi-badge mono">
            {snapshot ? `${formatCount(snapshot.latency_ms.samples)} samples` : "—"}
          </span>
        </div>
        <div className="kpi-trio mono">
          <div>
            <span className="kpi-sublabel">p50</span>
            <span className="kpi-stat" data-testid="kpi-latency-p50">
              {snapshot ? formatLatencyMs(snapshot.latency_ms.p50) : "—"}
            </span>
          </div>
          <div>
            <span className="kpi-sublabel">p95</span>
            <span className="kpi-stat" data-testid="kpi-latency-p95">
              {snapshot ? formatLatencyMs(snapshot.latency_ms.p95) : "—"}
            </span>
          </div>
          <div>
            <span className="kpi-sublabel">p99</span>
            <span className="kpi-stat" data-testid="kpi-latency-p99">
              {snapshot ? formatLatencyMs(snapshot.latency_ms.p99) : "—"}
            </span>
          </div>
        </div>
        <div className="kpi-footnote mono">Ingest-to-delivery chunk ring</div>
      </article>

      {/* 6. Process Memory & CPU */}
      <article className="kpi-card">
        <div className="kpi-header">
          <span className="kpi-title">Process Resources</span>
          <span className="kpi-badge mono">
            {snapshot ? `${snapshot.process.threads} threads` : "—"}
          </span>
        </div>
        <div className="kpi-split">
          <div>
            <div className="kpi-sublabel">RSS Memory</div>
            <div className="kpi-secondary mono" data-testid="kpi-rss">
              {snapshot ? formatBytes(snapshot.process.rss_bytes) : "—"}
            </div>
          </div>
          <div>
            <div className="kpi-sublabel">CPU</div>
            <div className="kpi-secondary mono" data-testid="kpi-cpu">
              {snapshot ? formatCpuPercent(snapshot.process.cpu_percent) : "—"}
            </div>
          </div>
        </div>
        <Sparkline
          values={rssHistory}
          stroke="var(--accent-violet)"
          label="Process RSS memory history"
        />
      </article>

      {/* 7. Global Buffer & Backpressure */}
      <article className="kpi-card kpi-card-wide">
        <div className="kpi-header">
          <span className="kpi-title">Global Buffer Budget &amp; Backpressure</span>
          <span className="kpi-badge mono" data-testid="kpi-buffer-util">
            {snapshot ? formatPercent(bufferUtil) : "—"}
          </span>
        </div>
        <div
          className="progress-track"
          role="progressbar"
          aria-label="Global buffer utilization"
          aria-valuemin={0}
          aria-valuemax={100}
          aria-valuenow={Math.round(bufferUtil * 100)}
        >
          <div
            className={`progress-fill ${utilizationTone(bufferUtil)}`}
            style={{ width: `${Math.min(100, Math.max(0, bufferUtil * 100))}%` }}
          />
        </div>
        <div className="buffer-meta mono">
          <span>
            In use:{" "}
            <strong>
              {snapshot ? formatBytes(snapshot.buffers.in_use_bytes) : "—"}
            </strong>{" "}
            / {snapshot ? formatBytes(snapshot.buffers.budget_bytes) : "—"}
          </span>
          <span>
            High water:{" "}
            <strong>
              {snapshot ? formatBytes(snapshot.buffers.high_water_bytes) : "—"}
            </strong>
          </span>
          <span data-testid="kpi-backpressure">
            Backpressure waits:{" "}
            <strong>
              {snapshot ? formatCount(snapshot.totals.backpressure_events) : "—"}
            </strong>
          </span>
          <span data-testid="kpi-slow-disconnects">
            Slow-consumer disconnects:{" "}
            <strong
              className={
                snapshot && snapshot.totals.slow_consumer_disconnects > 0
                  ? "text-rose"
                  : ""
              }
            >
              {snapshot
                ? formatCount(snapshot.totals.slow_consumer_disconnects)
                : "—"}
            </strong>
          </span>
        </div>
      </article>
    </section>
  );
}
