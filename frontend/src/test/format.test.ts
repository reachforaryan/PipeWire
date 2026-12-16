import { describe, expect, it } from "vitest";
import {
  formatBytes,
  formatCount,
  formatCpuPercent,
  formatDuration,
  formatLatencyMs,
  formatPercent,
  formatRate,
  formatRatio,
  formatTimestamp,
} from "../utils/format";

describe("format utilities", () => {
  it("formats byte sizes cleanly", () => {
    expect(formatBytes(0)).toBe("0 B");
    expect(formatBytes(512)).toBe("512 B");
    expect(formatBytes(1024)).toBe("1.00 KiB");
    expect(formatBytes(1024 * 1024 * 2.5)).toBe("2.50 MiB");
    expect(formatBytes(1024 ** 3)).toBe("1.00 GiB");
    expect(formatBytes(-2048)).toBe("-2.00 KiB");
  });

  it("formats transfer rates", () => {
    expect(formatRate(0)).toBe("0 B/s");
    expect(formatRate(750)).toBe("750 B/s");
    expect(formatRate(12_500)).toBe("12.50 KB/s");
    expect(formatRate(45_600_000)).toBe("45.60 MB/s");
    expect(formatRate(1_500_000_000)).toBe("1.50 GB/s");
  });

  it("formats durations across units", () => {
    expect(formatDuration(0.25)).toBe("250ms");
    expect(formatDuration(12.3)).toBe("12.3s");
    expect(formatDuration(125)).toBe("2m 5s");
    expect(formatDuration(3665)).toBe("1h 1m 5s");
    expect(formatDuration(90061)).toBe("1d 1h 1m");
  });

  it("formats ratios, percentages, latency, counts, and timestamps", () => {
    expect(formatRatio(null)).toBe("—");
    expect(formatRatio(3.456)).toBe("3.46x");

    expect(formatPercent(0.425)).toBe("42.5%");
    expect(formatPercent(1.2, 0)).toBe("100%");
    expect(formatCpuPercent(18.45)).toBe("18.4%");

    expect(formatLatencyMs(null)).toBe("—");
    expect(formatLatencyMs(0.42)).toBe("0.42 ms");
    expect(formatLatencyMs(12.34)).toBe("12.3 ms");
    expect(formatLatencyMs(215.7)).toBe("216 ms");

    expect(formatCount(12345)).toBe("12,345");
    expect(formatTimestamp(null)).toBe("—");
    expect(formatTimestamp(1765880000)).toMatch(/^\d{2}:\d{2}:\d{2}$/);
  });
});
