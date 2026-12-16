# PipeWire Implementation Plan

Each milestone is independently verifiable via `scripts/verify.sh`.

## Milestone 1 — Foundation & Scaffolding
- `backend/pyproject.toml` (Python >=3.12, FastAPI, uvicorn, websockets, zstandard,
  pydantic-settings, prometheus-client, psutil, httpx; dev: pytest, pytest-asyncio,
  ruff, mypy).
- `backend/src/pipewire/config.py`, `protocol.py`, `core/errors.py`.
- `frontend/` Vite + React + TypeScript + Vitest scaffold.
- `scripts/verify.sh` + `.gitignore`.
- **Verify:** `uv sync`, `npm install`, unit tests for `protocol.py` and `config.py`.

## Milestone 2 — Core Streaming Engine (`backend-core`)
- `core/chunks.py`: `RawFrame`, `EndOfInput`, `Chunk`, `CompressedChunk`, `SequenceValidator`, `crc32`, `Rechunker`.
- `core/compression.py`: `Codec` protocol, `ZstdCodec` (block flush, checksum, isolated per-stream), `IdentityCodec`, registry.
- `core/buffer.py`: `ByteBudget`, `BoundedBuffer` (items + bytes + global budget, wait/residence stats, clean vs error close).
- `core/pipeline.py`: `validate_frames`, `rechunk`, `compress` (executor offload for large chunks).
- `core/stream.py`: `StreamRuntime`, `ConsumerHandle`, fan-out delivery, slow-consumer eviction, cancellation, terminal state machine.
- `core/manager.py`: `StreamManager`, resource limits, retention/eviction, graceful shutdown, `Observer` hooks.
- **Verify:** Full unit test suite in `tests/unit/core/` (no network), ruff, mypy strict.

## Milestone 3 — API, Observability, Server & Python Client (`backend-api`)
- `observability/`: structured JSON logging (token redaction), per-app Prometheus `CollectorRegistry`, live `SnapshotBuilder` (rates, latency percentiles, process RSS/CPU, error ring).
- `api/`: REST endpoints (`/api/streams`, `/api/snapshot`, `/healthz`, `/readyz`, `/metrics`) and WebSockets (`/ws/streams/{id}/produce`, `/ws/streams/{id}/consume`, `/ws/dashboard`).
- `server.py` + `__main__.py`: uvicorn runner with `ws_max_size`, `ws_max_queue`, graceful shutdown.
- `client.py` + `cli.py`: async `PipeWireClient` (create, produce, consume with decompression + SHA-256 verification) and CLI.
- **Verify:** Unit tests in `tests/unit/(api|client|observability)/`, ruff, mypy strict.

## Milestone 4 — Live Observability Dashboard (`frontend`)
- Live WebSocket connection to `/ws/dashboard` with auto-reconnect and `/api/snapshot` fallback.
- Displays: active/completed/cancelled/failed streams, connected producers/consumers,
  in/out throughput, compression ratio & bytes saved, p50/p95/p99 latency, RSS memory,
  queue utilization & backpressure events, recent errors, and stream detail inspection.
- **Verify:** `npm run lint`, `npm run typecheck`, `npm test -- --run`, `npm run build`.

## Milestone 5 — Integration, Failure, Load Tests & Benchmarks (`testing`)
- `tests/integration/`: real uvicorn server on ephemeral port testing end-to-end binary
  transfer, unknown-length streams, multiple concurrent producers, multiple consumers
  (fan-out), slow consumer backpressure & eviction, producer disconnect mid-stream,
  corrupted CRC / truncated stream / digest mismatch, cancellation, and graceful shutdown.
- `tests/load/`: payloads larger than configured buffer budget proving memory does not
  grow linearly with stream size, varied chunk sizes and zstd levels.
- `bench/run.py` & `bench/report.py`: separate-process server measurement with `psutil`
  comparing uncompressed vs zstd levels, chunk sizes, concurrency, and slow consumers.
- **Verify:** `scripts/verify.sh --load` and real benchmark run written to `bench/results/` and `docs/benchmarks.md`.

## Milestone 6 — Independent Review, Docker Compose & Documentation
- Independent code review (`pipewire-review` subagent) across backend, frontend, tests,
  and benchmarks; fix all CRITICAL/MAJOR findings.
- `docker-compose.yml`, `backend/Dockerfile`, `frontend/Dockerfile`, `deploy/nginx.conf`.
- Complete `README.md` (setup, architecture, API examples, limitations including
  non-resumability, benchmark methodology & results).
- Final `scripts/verify.sh` verification.
