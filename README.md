# PipeWire

Self-hosted real-time data streaming and compression engine built with Python (`asyncio`, FastAPI, WebSockets, Zstandard) and a live React + TypeScript observability dashboard.

![PipeWire Observability Dashboard](docs/dashboard.png)

## Overview

PipeWire ingests arbitrary byte streams from multiple concurrent producers, validates and re-chunks payloads incrementally, compresses them on the fly with Zstandard (`zstd`) or passthrough (`none`), fans them out to one or more consumers through bounded byte-budgeted buffers, and verifies end-to-end integrity without buffering entire payloads in memory.

## How It Works

```text
Producer ──WS binary──▶ Validation (seq, CRC32, SHA-256, size limits)
                             │
                             ▼
                        Rechunker (fixed chunk_size, bounded < chunk_size)
                             │
                             ▼
                     Compression (per-stream Zstd / none, ThreadPoolExecutor)
                             │
                             ▼
                  Bounded Fan-Out Buffers (per-consumer items+bytes + global ByteBudget)
                             │
                             ▼
                      Consumer(s) ◀──WS binary── Transport (single-writer, backpressure)
```

1. **Stream creation:** A client calls `POST /api/streams` with content type, chunk size, codec (`zstd` or `none`), compression level, and minimum consumer count. The server returns a stream ID and separate producer/consumer bearer tokens.
2. **Binary framing:** Producers send 20-byte big-endian binary headers (`PW` magic, protocol version, frame type, `uint64` sequence number, `uint32` CRC32, `uint32` original size) followed by raw payload bytes over `/ws/streams/{id}/produce`. Control events (`waiting`, `ready`, `complete`, `abort`, `error`) travel as JSON text frames.
3. **Incremental pipeline:** Incoming frames are checked for sequence gaps, duplicates, CRC32 mismatches, and size limits, re-chunked to `chunk_size`, and compressed in an isolated per-stream `ZstdCompressor` (offloaded to a bounded `ThreadPoolExecutor` for chunks ≥ 16 KiB) with block-level flushing so consumers decode immediately.
4. **Bounded backpressure & fan-out:** Each attached consumer has a `BoundedBuffer` capped by both item count and byte count, drawing from a process-wide `ByteBudget`. When a consumer stalls, the producer awaits (propagating backpressure to the TCP socket); if a consumer exceeds `PIPEWIRE_SLOW_CONSUMER_TIMEOUT_S`, it is evicted with `slow_consumer` while other consumers continue.
5. **End-to-end verification:** On `complete`, the server verifies total byte count and SHA-256 digest, flushes the Zstd frame, and sends an `end` control message. Each consumer verifies every chunk's sequence/CRC32, checks for truncated Zstd frames, and validates the reconstructed byte count and SHA-256 digest.
6. **Live observability:** Counters, histograms, and process resource stats are exposed at `/metrics` (Prometheus), `/api/snapshot`, and pushed over `/ws/dashboard` to the React UI.

## Quick Start

### Prerequisites
- Python 3.12+ and [`uv`](https://docs.astral.sh/uv/)
- Node.js 20+ and `npm`

### Local Development
```bash
# Backend (http://127.0.0.1:8000)
cd backend
uv sync --python 3.12
uv run pipewire-server

# Dashboard (http://localhost:5173)
cd frontend
npm install
npm run dev
```

### Docker Compose
```bash
docker compose up --build
```
- Dashboard: `http://localhost:3000`
- Backend API / Prometheus `/metrics`: `http://localhost:8000`

## API & Client Usage

### Create a Stream
```bash
curl -s -X POST http://127.0.0.1:8000/api/streams \
  -H "Content-Type: application/json" \
  -d '{
    "content_type": "application/octet-stream",
    "compression": {"codec": "zstd", "level": 3},
    "chunk_size": 65536,
    "min_consumers": 1
  }'
```

### Python Async Client
```python
import asyncio
from pipewire.client import PipeWireClient

async def main() -> None:
    async with PipeWireClient("http://127.0.0.1:8000") as client:
        created = await client.create_stream(codec="zstd", level=3, chunk_size=65536)
        stream_id = created["stream"]["id"]
        ptok = created["producer_token"]
        ctok = created["consumer_token"]

        async def _consume() -> bytes:
            out = bytearray()
            async for chunk in client.consume(stream_id, ctok):
                out.extend(chunk)
            return bytes(out)

        consumer_task = asyncio.create_task(_consume())
        await client.produce(stream_id, ptok, b"hello pipewire " * 10_000)
        assert await consumer_task == b"hello pipewire " * 10_000

asyncio.run(main())
```

### CLI
```bash
cd backend
uv run pipewire inspect http://127.0.0.1:8000 <stream_id>
```

## Configuration

All settings use the `PIPEWIRE_` environment prefix (see [.env.example](.env.example) and [backend/src/pipewire/config.py](backend/src/pipewire/config.py)):

| Variable | Default | Description |
|----------|---------|-------------|
| `PIPEWIRE_HOST` | `127.0.0.1` | Server bind host |
| `PIPEWIRE_PORT` | `8000` | Server bind port |
| `PIPEWIRE_CORS_ORIGINS` | `["http://localhost:5173","http://127.0.0.1:5173"]` | Allowed CORS origins |
| `PIPEWIRE_DEFAULT_CHUNK_SIZE` | `65536` | Default re-chunk size (bytes) |
| `PIPEWIRE_MAX_FRAME_BYTES` | `4194304` | Max incoming binary frame payload |
| `PIPEWIRE_BUFFER_MAX_ITEMS` | `64` | Max items per consumer buffer |
| `PIPEWIRE_BUFFER_MAX_BYTES` | `4194304` | Max bytes per consumer buffer |
| `PIPEWIRE_GLOBAL_BUFFER_BYTES` | `67108864` | Global in-flight byte budget |
| `PIPEWIRE_SLOW_CONSUMER_TIMEOUT_S` | `15.0` | Timeout before evicting stalled consumer |
| `PIPEWIRE_MAX_ACTIVE_STREAMS` | `64` | Concurrent active stream limit |
| `PIPEWIRE_MAX_CONSUMERS_PER_STREAM` | `16` | Max consumers per stream |

## Testing & Benchmarks

Run formatting, linting, strict type checking, unit tests, integration tests, and frontend build:
```bash
./scripts/verify.sh
./scripts/verify.sh --load   # includes bounded-memory load tests
```

Run reproducible separate-process benchmarks (server RSS/CPU sampled via `psutil`):
```bash
cd backend
uv run python -m bench.run --suite quick
uv run python -m bench.report bench/results/latest.json
```

Measured results (`quick` suite, Darwin arm64, 8 CPUs, Python 3.12.14, 2 MiB global buffer budget — full tables in [docs/benchmarks.md](docs/benchmarks.md)):
- **Throughput (8 MiB, 64 KiB chunks):** `none` 129.15 MiB/s, `zstd-L3` 185.77 MiB/s.
- **Slow-consumer backpressure (2 MiB):** producer throttled from 76.33 MiB/s to 9.77 MiB/s with flat RSS (57.97 MiB).
- **Memory scaling (2 MiB budget):** 8 MiB payload → 56.45 MiB peak RSS; 64 MiB payload → 77.08 MiB peak RSS.

## Documentation & Limitations

- [docs/architecture.md](docs/architecture.md) — module boundaries, interfaces, and API schemas
- [docs/protocol.md](docs/protocol.md) — binary and JSON WebSocket wire protocol
- [docs/benchmarks.md](docs/benchmarks.md) — full benchmark tables and methodology

**Limitations:**
- **No stream resumability:** A producer disconnect before `complete` fails the stream (`producer_disconnected`) and notifies consumers to discard partial output.
- **No mid-stream consumer join:** Consumers must attach before the first compressed output chunk is produced (`stream_already_started`).
- **Single-process state:** Stream registries and buffers live in-process.
