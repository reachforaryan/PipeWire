---
name: streaming-benchmarks
description: >-
  Use when measuring PipeWire performance or memory: running or extending the
  benchmark harness, profiling memory growth, proving memory stays bounded as stream
  size grows, comparing codecs/levels/chunk sizes/concurrency/slow consumers, and
  writing benchmark results into documentation without invented numbers.
---

# Streaming benchmarks and memory profiling

## Rules

- **Never write a performance number that was not produced by a command in this
  repo on recorded hardware.** Every table in `docs/benchmarks.md` must cite the
  command, git revision (or "uncommitted"), date, hardware, OS, Python version and
  configuration that produced it. Raw JSON results live in `bench/results/`.
- Measure the server process, not the benchmark client: the harness launches the
  server as a **separate subprocess** and samples it with `psutil.Process(pid)`
  (RSS, CPU times) every ~50 ms. Client and server sharing a process corrupts both
  memory and CPU numbers.
- Warm up (one short stream) before measuring; report the median of ≥3 runs for
  headline numbers when time allows, otherwise state "single run".
- Generate data deterministically (seeded) and stream it from a generator — the
  client must not hold the whole payload in memory either.

## Metrics and how to get them

| Metric | Source |
|--------|--------|
| Input/output throughput | bytes / wall time at producer and consumer |
| End-to-end latency | producer records send time per byte offset; consumer records receive time of the decompressed byte at that offset (same clock, same process) → p50/p95/p99 |
| Compression / decompression time | server `compression_seconds` metric; client-side timing around decompress |
| Ratio | server stream stats (`bytes_in / bytes_out`) |
| Peak RSS | psutil sampling of the server PID (max of samples) |
| Queue wait / max occupancy | server snapshot (`/api/snapshot`) per-stream queue stats |
| CPU utilisation | psutil `cpu_times` delta / wall time |

## Proving bounded memory

1. Run the same configuration with increasing total sizes (e.g. 64 MiB, 256 MiB,
   1 GiB) with buffer budget much smaller than the payload.
2. Record peak server RSS for each. Fit/compare: bounded means
   `peak_rss(1GiB) - peak_rss(64MiB)` is small relative to the 16× payload growth
   (assert < a fixed slack, e.g. 64 MiB, not proportional to size).
3. Also assert the server-side buffer high-water mark ≤ configured budget.
4. Use `tracemalloc` (snapshot diff `compare_to(..., "lineno")`) in a unit-level
   harness to locate any growing allocation site.

## Slow consumers

Simulate with an `await asyncio.sleep(delay)` per received message on the consumer.
Report: producer throughput drop (backpressure working), backpressure event count,
queue occupancy pinned near capacity, and RSS still flat.

## Commands

```bash
cd backend
uv run python -m bench.run --suite quick      # minutes; CI-friendly
uv run python -m bench.run --suite full       # full matrix, writes bench/results/*.json
uv run python -m bench.report bench/results/<file>.json   # markdown tables
```
