# PipeWire architecture and interface contracts

Status: **agreed contract** for implementation. Changing a public signature or a
wire/JSON schema in this file requires updating this file first and notifying the
orchestrator (owners of dependent modules must be told).

## 1. Overview

```
 producer client ──WS binary frames──▶ api/ws_producer ──┐  (frame_source async generator)
                                                         ▼
                   core.pipeline (one task per stream, owned by the producer handler)
   validate_frames ─▶ rechunk ─▶ compress (executor) ─▶ deliver (fan-out)
   (seq, CRC32,       (fixed      (zstd/none,           │ one BoundedBuffer per consumer,
    size, sha256)      chunk_size) block flush)         │ bytes counted in global ByteBudget
                                                        ▼
 consumer client ◀──WS binary frames── api/ws_consumer (sender loop per consumer)

 StreamManager (registry, limits, retention, shutdown) ── Observer ──▶ observability
 (metrics, snapshot, error ring, structured logs) ──▶ /metrics, /api/snapshot, /ws/dashboard ──▶ React dashboard
```

Single process, asyncio, no broker. Redis is not used (optional in spec; nothing here
needs cross-process coordination). Payload bytes are never stored outside the bounded
per-consumer buffers and the rechunker's `< chunk_size` partial buffer.

## 2. Directory layout and ownership

```
backend/
  pyproject.toml                    orchestrator
  src/pipewire/
    __init__.py, config.py          orchestrator
    protocol.py                     orchestrator   (wire format, shared by server+client)
    core/errors.py                  orchestrator   (error codes + exception types)
    core/chunks.py                  backend-core
    core/compression.py             backend-core
    core/buffer.py                  backend-core
    core/pipeline.py                backend-core
    core/stream.py                  backend-core
    core/manager.py                 backend-core
    observability/{logging,metrics,snapshot}.py   backend-api
    api/{app,rest,ws,schemas,deps}.py             backend-api
    server.py, __main__.py          backend-api   (uvicorn runner + graceful shutdown)
    client.py, cli.py               backend-api   (Python producer/consumer client + CLI)
  tests/unit/core/                  backend-core
  tests/unit/(api|client|observability)/  backend-api
  tests/integration/, tests/load/   testing
  bench/                            testing
frontend/                           frontend
deploy/, docker-compose.yml, Dockerfiles, scripts/   orchestrator
docs/                               orchestrator (agents may append sections they own)
```

## 3. Stream lifecycle

```
CREATED ──(producer attached, min_consumers reached, first frame)──▶ ACTIVE
CREATED/ACTIVE ──complete verified + all consumers drained──▶ COMPLETED
CREATED/ACTIVE ──cancel (REST, producer abort, shutdown)──▶ CANCELLED
CREATED/ACTIVE ──any PipelineError (integrity, disconnect, timeout, limits)──▶ FAILED
```

Terminal states are final; the first terminal transition wins (later ones are no-ops).
**Interrupted streams cannot be resumed** (documented limitation): a producer
disconnect without a `complete` message fails the stream with `producer_disconnected`.

Explicit incomplete-stream behaviour:
- producer disconnects / idle timeout → `failed` (`producer_disconnected` / `producer_idle_timeout`); consumers get an `error` message and must discard partial output.
- `complete.total_bytes` ≠ bytes received, or `expected_size` set and not matched → `failed` (`size_mismatch`).
- `complete.sha256` given and ≠ server-computed digest → `failed` (`digest_mismatch`).
- REST `close` → stop reading input, finalize what has been received (no producer digest to verify; the server digest is still sent to consumers).

Consumers must attach **before data flows**. Producer data is not read until
`min_consumers` (default 1, may be 0) consumers are attached (`consumer_wait_timeout_s`
→ `failed`/`consumer_wait_timeout`). A consumer arriving after the first output chunk
was produced is rejected with `stream_already_started` (a zstd stream cannot be decoded
from the middle).

Multiple consumers = fan-out: every consumer receives every output chunk. The slowest
consumer applies backpressure to the stream; a consumer that blocks a put for longer than
`slow_consumer_timeout_s` is detached with `slow_consumer` and the others continue.

## 4. Configuration (`pipewire.config.Settings`, env prefix `PIPEWIRE_`)

See `backend/src/pipewire/config.py` (authoritative, with defaults and bounds).

## 5. Core interfaces (backend-core implements, everyone else codes against these)

All in `pipewire.core`. Types are `@dataclass(slots=True, frozen=True)` unless noted.

### 5.1 chunks.py

```python
@dataclass(slots=True, frozen=True)
class RawFrame:            # one producer data frame, already decoded from the wire
    seq: int
    crc32: int             # CRC32 of payload as claimed by the producer
    payload: bytes
    received_ns: int       # time.monotonic_ns() at receipt

@dataclass(slots=True, frozen=True)
class EndOfInput:          # producer said "complete" (or REST close)
    total_bytes: int | None    # None for REST close
    sha256: str | None         # lowercase hex, optional

@dataclass(slots=True, frozen=True)
class Chunk:               # validated raw data, re-chunked to chunk_size
    stream_id: str
    seq: int               # output sequence, from 0
    payload: bytes
    crc32: int             # of payload
    ingest_ns: int         # received_ns of the earliest contributing frame
    @property
    def id(self) -> str: ...   # f"{stream_id}:{seq}"

@dataclass(slots=True, frozen=True)
class CompressedChunk:
    stream_id: str
    seq: int
    payload: bytes         # compressed bytes (may be b"" only for... never: empty outputs are skipped)
    crc32: int             # of compressed payload
    original_size: int
    ingest_ns: int
    @property
    def id(self) -> str: ...

class SequenceValidator:
    """Strict in-order validation. First anomaly raises."""
    def __init__(self, start: int = 0) -> None: ...
    @property
    def expected(self) -> int: ...
    def check(self, seq: int) -> None: ...   # raises SequenceGapError / DuplicateChunkError

def crc32(data: bytes | memoryview) -> int: ...   # zlib.crc32 & 0xFFFFFFFF

class Rechunker:
    """Splits/coalesces byte segments into exactly chunk_size pieces (last may be short).
    Holds at most chunk_size-1 pending bytes."""
    def __init__(self, chunk_size: int) -> None: ...
    def feed(self, data: bytes, ingest_ns: int) -> list[tuple[bytes, int]]: ...  # (payload, ingest_ns)
    def flush(self) -> tuple[bytes, int] | None: ...
    @property
    def pending_bytes(self) -> int: ...
```

### 5.2 compression.py

```python
class Compressor(Protocol):
    def compress(self, data: bytes) -> bytes: ...  # block-flushed: output decodable now
    def finish(self) -> bytes: ...                 # ends frame; exactly once

class Decompressor(Protocol):
    def decompress(self, data: bytes) -> bytes: ...
    def finish(self) -> None: ...                  # raises TruncatedStreamError if frame incomplete

class Codec(Protocol):
    name: str
    level: int | None
    def new_compressor(self) -> Compressor: ...
    def new_decompressor(self) -> Decompressor: ...

class ZstdCodec:  ...      # level in [ZSTD_MIN_LEVEL, ZSTD_MAX_LEVEL]; write_checksum=True
class IdentityCodec: ...   # name "none"
ZSTD_MIN_LEVEL: int = -7; ZSTD_MAX_LEVEL: int = 22
def get_codec(name: str, level: int | None) -> Codec: ...  # raises InvalidCodecError; zstd default level 3
def available_codecs() -> list[str]: ...
```

### 5.3 buffer.py

```python
class ByteBudget:
    """Global byte budget shared by all buffers. acquire waits when exhausted."""
    def __init__(self, capacity: int) -> None: ...
    capacity: int
    @property
    def in_use(self) -> int: ...
    @property
    def high_water(self) -> int: ...
    async def acquire(self, n: int) -> None: ...   # n > capacity → acquires capacity-limited? No: raises ValueError
    def release(self, n: int) -> None: ...

class BufferClosed(Exception):
    """Raised by get() after close(); .error is the PipelineError (or None for clean end)."""

@dataclass(slots=True)
class BufferStats:         # mutable, read by observability
    items: int; bytes: int; max_items: int; max_bytes: int
    high_water_items: int; high_water_bytes: int
    puts: int; gets: int
    put_waits: int                 # number of puts that had to wait (backpressure events)
    put_wait_seconds_total: float
    put_wait_seconds_max: float
    residence_seconds_total: float # sum of enqueue→dequeue times
    residence_seconds_max: float

class BoundedBuffer(Generic[T]):
    """Single-producer single-consumer async FIFO bounded by items AND bytes, plus ByteBudget.
    Items are (item, nbytes). End/terminal markers are delivered via close()."""
    def __init__(self, max_items: int, max_bytes: int, budget: ByteBudget | None = None) -> None: ...
    stats: BufferStats
    async def put(self, item: T, nbytes: int, timeout: float | None = None) -> float:
        """Waits for space. Returns seconds waited. Raises TimeoutError (nothing accounted)
        or BufferClosed. An item larger than max_bytes is admitted only when the buffer is empty."""
    async def get(self) -> T:
        """Waits for an item. After close(): drains remaining items when close was clean
        (error is None), then raises BufferClosed. On close(error) raises immediately and discards items."""
    def close(self, error: PipelineError | None = None) -> None:  # idempotent; releases budget for discarded items
    @property
    def closed(self) -> bool: ...
    async def wait_drained(self) -> None: ...  # until empty (or closed)
```

### 5.4 pipeline.py

Stages are async generators; each is unit-testable alone.

```python
FrameSource = AsyncIterator[RawFrame | EndOfInput]

@dataclass(slots=True)
class PipelineStats:   # mutable; written only by the owning pipeline task
    frames_in: int = 0; bytes_in: int = 0
    chunks_out: int = 0; bytes_out: int = 0        # compressed
    compression_ns: int = 0
    sha256: str | None = None                      # set when input finished
    started_ns: int | None = None; finished_ns: int | None = None

async def validate_frames(src: FrameSource, *, stats: PipelineStats, max_frame_bytes: int,
                          max_stream_bytes: int | None, expected_size: int | None
                          ) -> AsyncIterator[RawFrame]: ...
    # checks seq, CRC, frame size, cumulative size; hashes sha256; on EndOfInput verifies
    # total_bytes/sha256/expected_size then stops. Raises PipelineError subclasses.
async def rechunk(frames: AsyncIterator[RawFrame], *, stream_id: str, chunk_size: int
                  ) -> AsyncIterator[Chunk]: ...
async def compress(chunks: AsyncIterator[Chunk], *, codec: Codec, stream_id: str,
                   stats: PipelineStats, executor: Executor | None) -> AsyncIterator[CompressedChunk]: ...
    # one compressor per call; emits the finish() tail as a final chunk; skips empty outputs.
```

Delivery (fan-out) lives in `stream.py` because it needs consumer membership.

### 5.5 stream.py

```python
class StreamState(StrEnum): CREATED, ACTIVE, COMPLETED, CANCELLED, FAILED

@dataclass(slots=True, frozen=True)
class StreamSpec:          # validated creation parameters
    content_type: str; expected_size: int | None; metadata: dict[str, str]
    codec: str; level: int | None; chunk_size: int; min_consumers: int

@dataclass(slots=True, frozen=True)
class EndOfStream:        # last item delivered to every consumer on success
    total_bytes: int; sha256: str; chunks: int; bytes_out: int

class ConsumerHandle:
    id: str                       # uuid4 hex
    buffer: BoundedBuffer[CompressedChunk | EndOfStream]
    connected_at: float
    bytes_sent: int; chunks_sent: int   # updated by the API sender loop via mark_sent()
    def mark_sent(self, nbytes: int) -> None: ...
    def mark_finished(self) -> None: ...   # API calls after sending end message
    error: PipelineError | None

class StreamRuntime:
    id: str; spec: StreamSpec; state: StreamState
    created_at: float; started_at: float | None; finished_at: float | None   # wall clock epoch
    stats: PipelineStats
    error: PipelineError | None
    producer_connected: bool
    consumers: Mapping[str, ConsumerHandle]  # currently attached
    def check_producer_token(self, token: str) -> bool: ...   # hmac.compare_digest
    def check_consumer_token(self, token: str) -> bool: ...
    def attach_consumer(self) -> ConsumerHandle: ...  # raises StreamAlreadyStartedError, TooManyConsumersError, InvalidStateError
    def detach_consumer(self, handle: ConsumerHandle, error: PipelineError | None = None) -> None: ...
    async def run_producer(self, source: FrameSource, *, on_ready: Callable[[], Awaitable[None]]) -> EndOfStream:
        """Called by the producer WS handler. Raises ProducerAlreadyConnectedError if one is attached.
        Waits for min_consumers (consumer_wait_timeout), awaits on_ready() (handler sends `ready`),
        runs validate→rechunk→compress→deliver, puts EndOfStream to all consumers, waits for
        consumers to drain (slow_consumer_timeout each), marks COMPLETED and returns.
        On PipelineError: marks FAILED (closing consumer buffers with the error) and re-raises.
        On CancelledError: marks CANCELLED (or keeps the already-recorded cancel reason) and re-raises."""
    def request_close(self) -> None: ...             # REST close; source sees it (see manager)
    def cancel(self, error: PipelineError) -> None:   # error is CancelledByUser / ServerShutdown
        """Transition to CANCELLED/FAILED terminal immediately: cancels the producer task if running,
        closes all consumer buffers with error, releases resources. Idempotent."""
    close_requested: asyncio.Event
    def queue_stats(self) -> list[BufferStats]: ...
```

### 5.6 manager.py

```python
class Observer(Protocol):     # implemented by observability; NullObserver default
    def on_stream_created(self, s: StreamRuntime) -> None: ...
    def on_state_change(self, s: StreamRuntime, old: StreamState, new: StreamState) -> None: ...
    def on_error(self, stream_id: str | None, error: PipelineError) -> None: ...
    def on_backpressure(self, stream_id: str, waited_s: float) -> None: ...
    def on_chunk_out(self, stream_id: str, original: int, compressed: int, compression_s: float) -> None: ...
    def on_chunk_delivered(self, stream_id: str, nbytes: int, latency_s: float, residence_s: float) -> None: ...
    def on_connection(self, role: Literal["producer", "consumer", "dashboard"], delta: int) -> None: ...

@dataclass(slots=True)
class Totals:  # cumulative, monotonic; mutable
    streams_created: int; streams_completed: int; streams_cancelled: int; streams_failed: int
    bytes_in: int; bytes_out: int; bytes_delivered: int; chunks_in: int; chunks_out: int
    backpressure_events: int; slow_consumer_disconnects: int; errors: int

class StreamManager:
    def __init__(self, settings: Settings, observer: Observer | None = None) -> None: ...
    budget: ByteBudget; totals: Totals; executor: ThreadPoolExecutor
    accepting: bool
    def create(self, spec: StreamSpec) -> tuple[StreamRuntime, str, str]:  # (stream, producer_token, consumer_token)
        # raises TooManyStreamsError, ServiceUnavailableError (shutting down)
    def get(self, stream_id: str) -> StreamRuntime: ...   # raises StreamNotFoundError
    def list(self, state: StreamState | None = None) -> list[StreamRuntime]: ...  # active + retained finished, newest first
    def cancel(self, stream_id: str) -> StreamRuntime: ...
    def close(self, stream_id: str) -> StreamRuntime: ...
    async def shutdown(self, grace_s: float) -> None: ...  # stop accepting; wait grace for active; cancel rest (ServerShutdownError); shut executor
    def evict_expired(self) -> None: ...   # retention: max N finished, TTL; called on create/list
```

## 6. Error model (`pipewire.core.errors`)

Every failure is a `PipelineError(code, message, close_code)`. Codes are stable strings
(see `errors.py` for the full table). The API turns them into JSON `{"type":"error",
"code":..., "message":...}` before closing the socket, and into HTTP error bodies
`{"error": {"code":..., "message":...}}` for REST.

## 7. Wire protocol

See `docs/protocol.md` and `backend/src/pipewire/protocol.py`.

## 8. REST API (prefix `/api`)

| Method | Path | Auth | Result |
|--------|------|------|--------|
| POST | `/api/streams` | – | 201 `CreateStreamResponse` |
| GET | `/api/streams?state=` | – | 200 `StreamInfo[]` |
| GET | `/api/streams/{id}` | – | 200 `StreamInfo` / 404 |
| POST | `/api/streams/{id}/close` | Bearer producer_token | 202 `StreamInfo` |
| POST | `/api/streams/{id}/cancel` | Bearer producer_token | 200 `StreamInfo` |
| GET | `/api/snapshot` | – | 200 `Snapshot` |
| GET | `/healthz` | – | 200 `{"status":"ok"}` |
| GET | `/readyz` | – | 200 / 503 while shutting down |
| GET | `/metrics` | – | Prometheus text |

WebSockets: `/ws/streams/{id}/produce`, `/ws/streams/{id}/consume`, `/ws/dashboard`.
Tokens: `Authorization: Bearer <token>` header, or `?token=` query parameter (browsers);
tokens are redacted from logs.

`CreateStreamRequest`:
```json
{"content_type": "application/octet-stream", "expected_size": null,
 "metadata": {"k": "v"}, "compression": {"codec": "zstd", "level": 3},
 "chunk_size": 65536, "min_consumers": 1}
```
Bounds: metadata ≤ 32 keys, key ≤ 64 chars, value ≤ 256 chars; chunk_size within
`[min_chunk_size, max_chunk_size]`; min_consumers within `[0, max_consumers_per_stream]`.

`CreateStreamResponse`: `{"stream": StreamInfo, "producer_token": str, "consumer_token": str,
"endpoints": {"produce": "/ws/streams/{id}/produce", "consume": "/ws/streams/{id}/consume"}}`

`StreamInfo`:
```json
{"id": "…", "state": "active", "content_type": "…", "expected_size": null, "metadata": {},
 "codec": "zstd", "level": 3, "chunk_size": 65536, "min_consumers": 1,
 "created_at": 0.0, "started_at": null, "finished_at": null,
 "bytes_in": 0, "bytes_out": 0, "bytes_delivered": 0, "frames_in": 0, "chunks_out": 0,
 "compression_ratio": null, "compression_seconds": 0.0, "sha256": null,
 "producer_connected": false, "consumers": 0,
 "queues": [{"items": 0, "bytes": 0, "max_items": 64, "max_bytes": 4194304,
             "high_water_bytes": 0, "put_waits": 0, "put_wait_seconds_max": 0.0,
             "residence_seconds_max": 0.0}],
 "error": null}
```
`error` is `{"code": str, "message": str}` when set. Tokens never appear in `StreamInfo`.

## 9. Dashboard snapshot (`GET /api/snapshot`, pushed on `/ws/dashboard` every `snapshot_interval_s`)

```json
{
  "ts": 1765880000.0, "uptime_s": 12.3, "shutting_down": false,
  "totals": {"streams_created": 0, "streams_completed": 0, "streams_cancelled": 0,
             "streams_failed": 0, "bytes_in": 0, "bytes_out": 0, "bytes_delivered": 0,
             "chunks_in": 0, "chunks_out": 0, "backpressure_events": 0,
             "slow_consumer_disconnects": 0, "errors": 0},
  "rates": {"bytes_in_per_s": 0.0, "bytes_out_per_s": 0.0, "bytes_delivered_per_s": 0.0},
  "compression": {"ratio": null, "bytes_saved": 0},
  "connections": {"producers": 0, "consumers": 0, "dashboards": 0},
  "state_counts": {"created": 0, "active": 0, "completed": 0, "cancelled": 0, "failed": 0},
  "buffers": {"budget_bytes": 0, "in_use_bytes": 0, "high_water_bytes": 0, "utilization": 0.0},
  "latency_ms": {"p50": null, "p95": null, "p99": null, "samples": 0},
  "process": {"rss_bytes": 0, "cpu_percent": 0.0, "threads": 0},
  "streams": [ StreamSummary ],
  "recent_errors": [{"ts": 0.0, "stream_id": "…" , "code": "…", "message": "…"}]
}
```
`StreamSummary` = `StreamInfo` minus `metadata`, `queues` replaced by aggregated
`"queue": {"items", "bytes", "max_bytes", "utilization", "put_waits"}`, plus
`"rate_in_per_s"`. `streams` holds all active streams plus up to 50 most recent finished.
`recent_errors` holds at most 50 entries (ring buffer). Rates are computed by the backend
from counter deltas between snapshots. Latency percentiles come from a bounded ring
(last 2048 delivered chunks). `ratio` = bytes_in / bytes_out over completed+active data
(null when bytes_out is 0); `bytes_saved` = bytes_in − bytes_out.

## 10. Prometheus metrics (`/metrics`)

Counters read from `Totals` via a custom collector: `pipewire_streams_created_total`,
`pipewire_streams_finished_total{outcome}`, `pipewire_bytes_in_total`, `pipewire_bytes_out_total`,
`pipewire_bytes_delivered_total`, `pipewire_chunks_in_total`, `pipewire_chunks_out_total`,
`pipewire_backpressure_events_total`, `pipewire_slow_consumer_disconnects_total`,
`pipewire_errors_total{code}`. Gauges: `pipewire_streams{state}`, `pipewire_connections{role}`,
`pipewire_buffer_bytes`, `pipewire_buffer_budget_bytes`, `pipewire_process_rss_bytes`.
Histograms: `pipewire_chunk_latency_seconds`, `pipewire_queue_residence_seconds`,
`pipewire_backpressure_wait_seconds`, `pipewire_compression_seconds{codec}` (per chunk).
Each app instance uses its own `CollectorRegistry` (tests create many apps).

## 11. Concurrency, memory and integrity risks (and mitigations)

| Risk | Mitigation |
|------|------------|
| Slow consumer → unbounded growth | per-consumer `BoundedBuffer` (items+bytes) + global `ByteBudget`; producer awaits; slow consumer detached after timeout |
| Many streams → memory | `max_active_streams`, global budget, `ws_max_size`/`ws_max_queue` in uvicorn |
| Huge frames | `max_frame_bytes` enforced by uvicorn `ws_max_size` and validated again |
| Shared compressor state | one compressor per stream, owned by the pipeline task; executor calls are sequential per stream |
| Event-loop blocking | zstd + sha256 + crc run in a bounded `ThreadPoolExecutor` for chunks ≥ 16 KiB |
| Leaked tasks/buffers on cancel | terminal transition closes buffers (releasing budget), cancels producer task; tests assert budget.in_use == 0 and no stray tasks |
| Race: complete vs cancel vs disconnect | single `_finish(state, error)` guarded by state check; first wins |
| Truncated / corrupted data | per-frame CRC32 (producer→server), per-chunk CRC32 (server→consumer), sequence numbers both ways, SHA-256 + byte count in `complete` and `end`, zstd frame checksum, truncated-frame detection at decoder finish |
| Registry growth | finished streams retained up to `finished_stream_retention` and `finished_stream_ttl_s` |
| Token leakage | tokens only in create response; `hmac.compare_digest`; query tokens redacted in logs |
