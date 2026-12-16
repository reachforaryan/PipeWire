import { Fragment, useState } from "react";
import type { StreamFilter, StreamSummary } from "../types/snapshot";
import {
  formatBytes,
  formatCount,
  formatDuration,
  formatPercent,
  formatRate,
  formatRatio,
  formatTimestamp,
} from "../utils/format";

interface StreamsTableProps {
  streams: StreamSummary[];
  filter: StreamFilter;
  hasSnapshot: boolean;
}

function shortId(id: string): string {
  return id.length > 14 ? `${id.slice(0, 14)}…` : id;
}

function queueTone(utilization: number): string {
  if (utilization >= 0.85) return "tone-danger";
  if (utilization >= 0.6) return "tone-warn";
  return "tone-ok";
}

export function StreamsTable({
  streams,
  filter,
  hasSnapshot,
}: StreamsTableProps) {
  const [expandedId, setExpandedId] = useState<string | null>(null);

  const visibleStreams =
    filter === "all" ? streams : streams.filter((s) => s.state === filter);

  const toggleRow = (id: string) => {
    setExpandedId((prev) => (prev === id ? null : id));
  };

  return (
    <section className="panel" aria-label="Streams">
      <div className="panel-header">
        <h2 className="panel-title">Streams</h2>
        <span className="panel-count mono">
          {visibleStreams.length} shown
          {filter !== "all" ? ` (${filter})` : ""}
        </span>
      </div>

      {!hasSnapshot ? (
        <div className="empty-state">
          Connecting to PipeWire backend for live stream telemetry…
        </div>
      ) : visibleStreams.length === 0 ? (
        <div className="empty-state">
          {filter === "all"
            ? "No active or recent streams. Create a stream via POST /api/streams to see live metrics."
            : `No streams in "${filter}" state.`}
        </div>
      ) : (
        <div className="table-wrap">
          <table className="data-table">
            <thead>
              <tr>
                <th>Stream ID</th>
                <th>State</th>
                <th>Codec</th>
                <th className="num">Bytes In / Out</th>
                <th className="num">Ratio</th>
                <th className="num">Rate In</th>
                <th className="num">Consumers</th>
                <th>Queue Util</th>
                <th className="num">Put Waits</th>
                <th>Error</th>
              </tr>
            </thead>
            <tbody>
              {visibleStreams.map((stream) => {
                const isExpanded = expandedId === stream.id;
                const utilPct = Math.min(
                  100,
                  Math.max(0, stream.queue.utilization * 100),
                );
                return (
                  <Fragment key={stream.id}>
                    <tr
                      className={`stream-row${isExpanded ? " is-expanded" : ""}`}
                      onClick={() => toggleRow(stream.id)}
                      onKeyDown={(e) => {
                        if (e.key === "Enter" || e.key === " ") {
                          e.preventDefault();
                          toggleRow(stream.id);
                        }
                      }}
                      tabIndex={0}
                      aria-expanded={isExpanded}
                    >
                      <td className="mono" title={stream.id}>
                        <span className="expand-caret" aria-hidden="true">
                          {isExpanded ? "▾" : "▸"}
                        </span>
                        {shortId(stream.id)}
                      </td>
                      <td>
                        <span className={`state-badge state-${stream.state}`}>
                          {stream.state}
                        </span>
                      </td>
                      <td className="mono">
                        {stream.codec}
                        {stream.level !== null ? `:${stream.level}` : ""}
                      </td>
                      <td className="num mono">
                        {formatBytes(stream.bytes_in)} /{" "}
                        {formatBytes(stream.bytes_out)}
                      </td>
                      <td className="num mono">
                        {formatRatio(stream.compression_ratio)}
                      </td>
                      <td className="num mono">
                        {formatRate(stream.rate_in_per_s)}
                      </td>
                      <td className="num mono">{stream.consumers}</td>
                      <td>
                        <div className="inline-bar-cell">
                          <div className="mini-track">
                            <div
                              className={`progress-fill ${queueTone(stream.queue.utilization)}`}
                              style={{ width: `${utilPct}%` }}
                            />
                          </div>
                          <span className="mono">
                            {formatPercent(stream.queue.utilization, 0)}
                          </span>
                        </div>
                      </td>
                      <td className="num mono">
                        {formatCount(stream.queue.put_waits)}
                      </td>
                      <td className="mono">
                        {stream.error ? (
                          <span className="error-code">{stream.error.code}</span>
                        ) : (
                          <span className="muted">—</span>
                        )}
                      </td>
                    </tr>

                    {isExpanded && (
                      <tr className="detail-row">
                        <td colSpan={10}>
                          <div className="detail-grid mono">
                            <div>
                              <span className="detail-label">Full ID</span>
                              <span className="detail-val">{stream.id}</span>
                            </div>
                            <div>
                              <span className="detail-label">Content Type</span>
                              <span className="detail-val">
                                {stream.content_type}
                              </span>
                            </div>
                            <div>
                              <span className="detail-label">Chunk Size</span>
                              <span className="detail-val">
                                {formatBytes(stream.chunk_size)}
                              </span>
                            </div>
                            <div>
                              <span className="detail-label">
                                Frames In / Chunks Out
                              </span>
                              <span className="detail-val">
                                {formatCount(stream.frames_in)} /{" "}
                                {formatCount(stream.chunks_out)}
                              </span>
                            </div>
                            <div>
                              <span className="detail-label">
                                Bytes Delivered
                              </span>
                              <span className="detail-val">
                                {formatBytes(stream.bytes_delivered)}
                              </span>
                            </div>
                            <div>
                              <span className="detail-label">
                                Compression Time
                              </span>
                              <span className="detail-val">
                                {formatDuration(stream.compression_seconds)}
                              </span>
                            </div>
                            <div>
                              <span className="detail-label">
                                Producer / Min Consumers
                              </span>
                              <span className="detail-val">
                                {stream.producer_connected
                                  ? "connected"
                                  : "disconnected"}{" "}
                                / {stream.min_consumers}
                              </span>
                            </div>
                            <div>
                              <span className="detail-label">
                                Queue Depth
                              </span>
                              <span className="detail-val">
                                {stream.queue.items} items (
                                {formatBytes(stream.queue.bytes)} /{" "}
                                {formatBytes(stream.queue.max_bytes)})
                              </span>
                            </div>
                            <div>
                              <span className="detail-label">
                                Created / Started / Finished
                              </span>
                              <span className="detail-val">
                                {formatTimestamp(stream.created_at)} /{" "}
                                {formatTimestamp(stream.started_at)} /{" "}
                                {formatTimestamp(stream.finished_at)}
                              </span>
                            </div>
                            {stream.sha256 && (
                              <div className="detail-wide">
                                <span className="detail-label">SHA-256</span>
                                <span className="detail-val">
                                  {stream.sha256}
                                </span>
                              </div>
                            )}
                            {stream.error && (
                              <div className="detail-wide detail-error">
                                <span className="detail-label">
                                  Error ({stream.error.code})
                                </span>
                                <span className="detail-val">
                                  {stream.error.message}
                                </span>
                              </div>
                            )}
                          </div>
                        </td>
                      </tr>
                    )}
                  </Fragment>
                );
              })}
            </tbody>
          </table>
        </div>
      )}
    </section>
  );
}
