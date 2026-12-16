# PipeWire — Real-Time Data Streaming & Compression Engine

PipeWire is a self-hosted, real-time data streaming and compression engine built with
Python (`asyncio`, FastAPI, WebSockets, Zstandard) and a live React + TypeScript
observability dashboard.

It accepts binary and structured data streams from multiple simultaneous producers,
validates and re-chunks payloads incrementally, compresses them on the fly with
Zstandard (`zstd`) or passthrough (`none`), fans them out to one or more consumers
through bounded byte-budgeted buffers, and verifies end-to-end integrity without
loading entire datasets into memory.

## Architecture

```text
Producer ──WS binary──▶ Ingestion & Validation (seq, CRC32, SHA-256, limits)
                             │
                             ▼
                        Rechunker (fixed chunk_size, bounded < chunk_size)
                             │
                             ▼
                     Compression Stage (per-stream Zstd / none, ThreadPoolExecutor)
                             │
                             ▼
                  Bounded Fan-Out Buffers (per-consumer items+bytes + global ByteBudget)
                             │
                             ▼
                      Consumer(s) ◀──WS binary── Transport (single-writer, backpressure)
```

- **Core engine (`backend/src/pipewire/core/`)**: Transport-free `asyncio` pipeline
  (`chunks.py`, `compression.py`, `buffer.py`, `pipeline.py`, `stream.py`, `manager.py`).
  Never imports FastAPI, Starlette, or uvicorn.
- **Wire protocol (`backend/src/pipewire/protocol.py`)**: 20-byte big-endian binary
  header (`PW`, version, frame type, `uint64` seq, `uint32` CRC32, `uint32` orig_size)
  for data frames and JSON text frames for control messages. See [docs/protocol.md](docs/protocol.md).
- **API & Observability (`backend/src/pipewire/api/`, `observability/`)**: FastAPI
  REST + WebSocket endpoints, structured JSON logging with token redaction, per-app
  Prometheus `CollectorRegistry` (`/metrics`), and live snapshot builder (`/api/snapshot`,
  `/ws/dashboard`). See [docs/architecture.md](docs/architecture.md).
- **Dashboard (`frontend/`)**: React + TypeScript + Vite live observability UI
  connected to `/ws/dashboard` (with `/api/snapshot` fallback).

## Quick Start (Local Development)

### Prerequisites
- Python 3.12+ and [`uv`](https://docs.astral.sh/uv/)
- Node.js 20+ and `npm`

### 1. Run the Backend
```bash
cd backend
uv sync --python 3.12
uv run pipewire-server
```
The API and WebSocket server listens on `http://127.0.0.1:8000` by default.
Prometheus metrics are at `http://127.0.0.1:8000/metrics`.

### 2. Run the Dashboard
```bash
cd frontend
npm install
npm run dev
```
Open `http://localhost:5173`. Vite proxies `/api`, `/ws`, `/metrics`, and `/healthz`
to `http://127.0.0.1:8000`.

### 3. Run with Docker Compose
```bash
docker compose up --build
```
- Dashboard: `http://localhost:3000`
- Backend API / Metrics: `http://localhost:8000`

## API & CLI Examples

### Create a Stream (REST)
```bash
curl -s -X POST http://127.0.0.1:8000/api/streams \
  -H "Content-Type: application/json" \
  -d '{
    "content_type": "application/octet-stream",
    "compression": {"codec": "zstd", "level": 3},
    "chunk_size": 65536,
    "min_consumers": 1
  }' | jq .
```
Returns `stream`, `producer_token`, `consumer_token`, and WebSocket endpoints.
Tokens are never returned by `GET /api/streams`, `GET /api/streams/{id}`, or `/api/snapshot`.

### Stream a File with the Python Client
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
        reconstructed = await consumer_task
        assert reconstructed == b"hello pipewire " * 10_000

asyncio.run(main())
```

### CLI
```bash
cd backend
uv run pipewire inspect http://127.0.0.1:8000 <stream_id>
```

## Configuration

All settings are environment-based with the `PIPEWIRE_` prefix (see
[backend/src/pipewire/config.py](backend/src/pipewire/config.py)):

| Variable | Default | Description |
|----------|---------|-------------|
| `PIPEWIRE_HOST` | `127.0.0.1` | Bind host |
| `PIPEWIRE_PORT` | `8000` | Bind port |
| `PIPEWIRE_CORS_ORIGINS` | `["http://localhost:5173","http://127.0.0.1:5173"]` | Allowed CORS origins |
| `PIPEWIRE_DEFAULT_CHUNK_SIZE` | `65536` | Default rechunk size (bytes) |
| `PIPEWIRE_MAX_FRAME_BYTES` | `4194304` | Max incoming binary frame payload |
| `PIPEWIRE_BUFFER_MAX_ITEMS` | `64` | Max items per consumer buffer |
| `PIPEWIRE_BUFFER_MAX_BYTES` | `4194304` | Max bytes per consumer buffer |
| `PIPEWIRE_GLOBAL_BUFFER_BYTES` | `67108864` | Global in-flight byte budget |
| `PIPEWIRE_SLOW_CONSUMER_TIMEOUT_S` | `15.0` | Evict stalled consumer after timeout |
| `PIPEWIRE_MAX_ACTIVE_STREAMS` | `64` | Concurrent active stream limit |
| `PIPEWIRE_MAX_CONSUMERS_PER_STREAM` | `16` | Max consumers per stream |

## Verification & Testing

Run the full quality gate (ruff format, ruff lint, mypy strict, pytest unit+integration,
frontend lint, typecheck, vitest, and Vite build):

```bash
./scripts/verify.sh
```

Include load and memory-boundedness tests:
```bash
./scripts/verify.sh --load
```

## Benchmarks

Benchmarks launch `pipewire-server` as a separate subprocess and sample server RSS and
CPU via `psutil` while streaming deterministically generated data without holding whole
payloads in memory:

```bash
cd backend
uv run python -m bench.run --suite quick   # fast matrix (~15-30s)
uv run python -m bench.run --suite full    # full matrix
uv run python -m bench.report bench/results/latest.json
```

Recorded results from this repository are in [docs/benchmarks.md](docs/benchmarks.md).
Summary from `quick` suite on Darwin arm64 (8 CPUs, Python 3.12.14, 2 MiB global buffer budget):
- **Throughput (8 MiB, 64 KiB chunks):** `none` 125.4 MiB/s, `zstd-L3` 188.38 MiB/s.
- **Slow consumer backpressure:** producer throughput throttled from 82.42 MiB/s to 10.27 MiB/s with flat RSS (59.23 MiB).
- **Bounded memory scaling (2 MiB budget):** 8 MiB payload -> 56.16 MiB peak RSS; 64 MiB payload -> 64.23 MiB peak RSS (+8.1 MiB for 8x payload).

## Known Limitations

- **No stream resumability:** Interrupted streams cannot be resumed. If a producer
  disconnects before sending `complete`, the stream transitions to `failed`
  (`producer_disconnected`) and consumers are notified to discard partial output.
- **No mid-stream consumer join:** Consumers must attach before the first output chunk
  is produced (Zstandard frames cannot be decoded mid-stream). Late consumers are
  rejected with `stream_already_started`.
- **Single-process deployment:** Stream state and buffers live in-process; cross-process
  clustering is intentionally out of scope.
