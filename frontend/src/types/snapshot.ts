export type StreamState =
  | "created"
  | "active"
  | "completed"
  | "cancelled"
  | "failed";

export type StreamFilter = "all" | StreamState;

export type ConnectionStatus =
  | "connecting"
  | "live"
  | "reconnecting"
  | "offline";

export interface ErrorDetail {
  code: string;
  message: string;
}

export interface QueueDetail {
  items: number;
  bytes: number;
  max_items: number;
  max_bytes: number;
  high_water_bytes: number;
  put_waits: number;
  put_wait_seconds_max: number;
  residence_seconds_max: number;
}

export interface QueueSummary {
  items: number;
  bytes: number;
  max_bytes: number;
  utilization: number;
  put_waits: number;
}

export interface StreamInfo {
  id: string;
  state: StreamState;
  content_type: string;
  expected_size: number | null;
  metadata: Record<string, string>;
  codec: string;
  level: number | null;
  chunk_size: number;
  min_consumers: number;
  created_at: number;
  started_at: number | null;
  finished_at: number | null;
  bytes_in: number;
  bytes_out: number;
  bytes_delivered: number;
  frames_in: number;
  chunks_out: number;
  compression_ratio: number | null;
  compression_seconds: number;
  sha256: string | null;
  producer_connected: boolean;
  consumers: number;
  queues: QueueDetail[];
  error: ErrorDetail | null;
}

export interface StreamSummary {
  id: string;
  state: StreamState;
  content_type: string;
  expected_size: number | null;
  codec: string;
  level: number | null;
  chunk_size: number;
  min_consumers: number;
  created_at: number;
  started_at: number | null;
  finished_at: number | null;
  bytes_in: number;
  bytes_out: number;
  bytes_delivered: number;
  frames_in: number;
  chunks_out: number;
  compression_ratio: number | null;
  compression_seconds: number;
  sha256: string | null;
  producer_connected: boolean;
  consumers: number;
  queue: QueueSummary;
  rate_in_per_s: number;
  error: ErrorDetail | null;
}

export interface RecentError {
  ts: number;
  stream_id: string | null;
  code: string;
  message: string;
}

export interface Totals {
  streams_created: number;
  streams_completed: number;
  streams_cancelled: number;
  streams_failed: number;
  bytes_in: number;
  bytes_out: number;
  bytes_delivered: number;
  chunks_in: number;
  chunks_out: number;
  backpressure_events: number;
  slow_consumer_disconnects: number;
  errors: number;
}

export interface Rates {
  bytes_in_per_s: number;
  bytes_out_per_s: number;
  bytes_delivered_per_s: number;
}

export interface CompressionStats {
  ratio: number | null;
  bytes_saved: number;
}

export interface Connections {
  producers: number;
  consumers: number;
  dashboards: number;
}

export interface StateCounts {
  created: number;
  active: number;
  completed: number;
  cancelled: number;
  failed: number;
}

export interface BufferBudgetStats {
  budget_bytes: number;
  in_use_bytes: number;
  high_water_bytes: number;
  utilization: number;
}

export interface LatencyPercentiles {
  p50: number | null;
  p95: number | null;
  p99: number | null;
  samples: number;
}

export interface ProcessStats {
  rss_bytes: number;
  cpu_percent: number;
  threads: number;
}

export interface Snapshot {
  ts: number;
  uptime_s: number;
  shutting_down: boolean;
  totals: Totals;
  rates: Rates;
  compression: CompressionStats;
  connections: Connections;
  state_counts: StateCounts;
  buffers: BufferBudgetStats;
  latency_ms: LatencyPercentiles;
  process: ProcessStats;
  streams: StreamSummary[];
  recent_errors: RecentError[];
}

export interface HistoryPoint {
  ts: number;
  bytesInPerS: number;
  bytesOutPerS: number;
  rssBytes: number;
  cpuPercent: number;
}
