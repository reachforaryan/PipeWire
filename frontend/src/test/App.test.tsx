import { act, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { App } from "../App";
import type { Snapshot } from "../types/snapshot";

class MockWebSocket {
  static OPEN = 1;
  static instances: MockWebSocket[] = [];

  readyState = 0;
  url: string;
  onopen: ((ev: Event) => void) | null = null;
  onmessage: ((ev: MessageEvent<string>) => void) | null = null;
  onerror: ((ev: Event) => void) | null = null;
  onclose: ((ev: CloseEvent) => void) | null = null;

  constructor(url: string) {
    this.url = url;
    MockWebSocket.instances.push(this);
  }

  emitOpen(): void {
    this.readyState = MockWebSocket.OPEN;
    this.onopen?.(new Event("open"));
  }

  emitSnapshot(snapshot: Snapshot): void {
    this.onmessage?.(
      new MessageEvent<string>("message", { data: JSON.stringify(snapshot) }),
    );
  }

  close(): void {
    this.readyState = 3;
  }
}

const SAMPLE_SNAPSHOT: Snapshot = {
  ts: 1765880000.0,
  uptime_s: 125.0,
  shutting_down: false,
  totals: {
    streams_created: 5,
    streams_completed: 2,
    streams_cancelled: 1,
    streams_failed: 1,
    bytes_in: 10 * 1024 * 1024,
    bytes_out: 2 * 1024 * 1024,
    bytes_delivered: 2 * 1024 * 1024,
    chunks_in: 160,
    chunks_out: 160,
    backpressure_events: 7,
    slow_consumer_disconnects: 1,
    errors: 1,
  },
  rates: {
    bytes_in_per_s: 25_000_000,
    bytes_out_per_s: 5_000_000,
    bytes_delivered_per_s: 5_000_000,
  },
  compression: {
    ratio: 5.0,
    bytes_saved: 8 * 1024 * 1024,
  },
  connections: {
    producers: 1,
    consumers: 2,
    dashboards: 1,
  },
  state_counts: {
    created: 0,
    active: 1,
    completed: 2,
    cancelled: 1,
    failed: 1,
  },
  buffers: {
    budget_bytes: 64 * 1024 * 1024,
    in_use_bytes: 16 * 1024 * 1024,
    high_water_bytes: 24 * 1024 * 1024,
    utilization: 0.25,
  },
  latency_ms: {
    p50: 1.4,
    p95: 4.8,
    p99: 9.2,
    samples: 160,
  },
  process: {
    rss_bytes: 96 * 1024 * 1024,
    cpu_percent: 14.5,
    threads: 6,
  },
  streams: [
    {
      id: "stream-active-001",
      state: "active",
      content_type: "application/octet-stream",
      expected_size: null,
      codec: "zstd",
      level: 3,
      chunk_size: 65536,
      min_consumers: 1,
      created_at: 1765879900.0,
      started_at: 1765879901.0,
      finished_at: null,
      bytes_in: 6 * 1024 * 1024,
      bytes_out: 1 * 1024 * 1024,
      bytes_delivered: 1 * 1024 * 1024,
      frames_in: 96,
      chunks_out: 96,
      compression_ratio: 6.0,
      compression_seconds: 0.12,
      sha256: null,
      producer_connected: true,
      consumers: 2,
      queue: {
        items: 4,
        bytes: 262144,
        max_bytes: 4194304,
        utilization: 0.0625,
        put_waits: 3,
      },
      rate_in_per_s: 25_000_000,
      error: null,
    },
    {
      id: "stream-failed-002",
      state: "failed",
      content_type: "application/json",
      expected_size: 1024,
      codec: "zstd",
      level: 1,
      chunk_size: 65536,
      min_consumers: 1,
      created_at: 1765879800.0,
      started_at: 1765879801.0,
      finished_at: 1765879820.0,
      bytes_in: 512,
      bytes_out: 256,
      bytes_delivered: 0,
      frames_in: 1,
      chunks_out: 1,
      compression_ratio: 2.0,
      compression_seconds: 0.01,
      sha256: null,
      producer_connected: false,
      consumers: 0,
      queue: {
        items: 0,
        bytes: 0,
        max_bytes: 4194304,
        utilization: 0,
        put_waits: 0,
      },
      rate_in_per_s: 0,
      error: {
        code: "producer_disconnected",
        message: "Producer closed before complete",
      },
    },
  ],
  recent_errors: [
    {
      ts: 1765879820.0,
      stream_id: "stream-failed-002",
      code: "producer_disconnected",
      message: "Producer closed before complete",
    },
  ],
};

describe("App", () => {
  beforeEach(() => {
    MockWebSocket.instances = [];
    vi.stubGlobal("WebSocket", MockWebSocket);
  });

  afterEach(() => {
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
  });

  it("renders live snapshot metrics, filters streams, expands details, and displays recent errors", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn().mockResolvedValue({
        ok: true,
        json: async () => SAMPLE_SNAPSHOT,
      }),
    );

    render(<App />);

    await waitFor(() => {
      expect(screen.getByTestId("kpi-rate-in")).toHaveTextContent("25.00 MB/s");
    });

    act(() => {
      MockWebSocket.instances[0].emitOpen();
      MockWebSocket.instances[0].emitSnapshot(SAMPLE_SNAPSHOT);
    });

    expect(screen.getByTestId("connection-status")).toHaveTextContent("Live");
    expect(screen.getByTestId("uptime-value")).toHaveTextContent("2m 5s");
    expect(screen.getByTestId("kpi-active-streams")).toHaveTextContent("1active");
    expect(screen.getByTestId("kpi-producers")).toHaveTextContent("1");
    expect(screen.getByTestId("kpi-consumers")).toHaveTextContent("2");
    expect(screen.getByTestId("kpi-rate-out")).toHaveTextContent("5.00 MB/s");
    expect(screen.getByTestId("kpi-compression-ratio")).toHaveTextContent("5.00x");
    expect(screen.getByTestId("kpi-bytes-saved")).toHaveTextContent("8.00 MiB saved");
    expect(screen.getByTestId("kpi-latency-p50")).toHaveTextContent("1.4 ms");
    expect(screen.getByTestId("kpi-latency-p95")).toHaveTextContent("4.8 ms");
    expect(screen.getByTestId("kpi-latency-p99")).toHaveTextContent("9.2 ms");
    expect(screen.getByTestId("kpi-rss")).toHaveTextContent("96.00 MiB");
    expect(screen.getByTestId("kpi-cpu")).toHaveTextContent("14.5%");
    expect(screen.getByTestId("kpi-buffer-util")).toHaveTextContent("25.0%");
    expect(screen.getByTestId("kpi-backpressure")).toHaveTextContent("7");
    expect(screen.getByTestId("kpi-slow-disconnects")).toHaveTextContent("1");

    // Both streams visible initially
    expect(screen.getByText("stream-active-…")).toBeInTheDocument();
    expect(screen.getByText("stream-failed-…")).toBeInTheDocument();

    // Filter to failed streams only
    fireEvent.click(screen.getByRole("button", { name: /Failed/i }));
    expect(screen.queryByText("stream-active-…")).not.toBeInTheDocument();
    expect(screen.getByText("stream-failed-…")).toBeInTheDocument();

    // Click row to expand details
    fireEvent.click(screen.getByText("stream-failed-…"));
    expect(screen.getByText("application/json")).toBeInTheDocument();

    // Recent errors panel renders real error
    expect(
      screen.getAllByText("Producer closed before complete").length,
    ).toBeGreaterThanOrEqual(1);
  });

  it("renders clean empty states when idle with zero streams and no errors", async () => {
    const emptySnapshot: Snapshot = {
      ...SAMPLE_SNAPSHOT,
      totals: {
        ...SAMPLE_SNAPSHOT.totals,
        streams_created: 0,
        streams_completed: 0,
        streams_cancelled: 0,
        streams_failed: 0,
        bytes_in: 0,
        bytes_out: 0,
      },
      rates: {
        bytes_in_per_s: 0,
        bytes_out_per_s: 0,
        bytes_delivered_per_s: 0,
      },
      compression: { ratio: null, bytes_saved: 0 },
      state_counts: {
        created: 0,
        active: 0,
        completed: 0,
        cancelled: 0,
        failed: 0,
      },
      latency_ms: { p50: null, p95: null, p99: null, samples: 0 },
      streams: [],
      recent_errors: [],
    };

    vi.stubGlobal(
      "fetch",
      vi.fn().mockResolvedValue({
        ok: true,
        json: async () => emptySnapshot,
      }),
    );

    render(<App />);

    await waitFor(() => {
      expect(
        screen.getByText(/No active or recent streams/i),
      ).toBeInTheDocument();
    });
    expect(
      screen.getByText(/No errors or disconnects recorded/i),
    ).toBeInTheDocument();
    expect(screen.getByTestId("kpi-compression-ratio")).toHaveTextContent("—");
  });
});
