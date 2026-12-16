# PipeWire Wire Protocol

Version: `1`

PipeWire uses WebSockets with **binary frames for data** (zero JSON/base64 overhead)
and **text JSON frames for control**.

## 1. Binary data frame layout

All multi-byte integers are unsigned big-endian (`!`).

```
Offset  Size  Field
0       2     magic     = b"PW" (0x50 0x57)
2       1     version   = 1
3       1     frame_type:
                0x01 = DATA_IN  (producer -> server, uncompressed payload)
                0x02 = DATA_OUT (server -> consumer, compressed payload)
4       8     seq       (uint64, strictly 0, 1, 2, ...)
12      4     crc32     (uint32, CRC32 of payload bytes)
16      4     orig_size (uint32, 0 for DATA_IN; uncompressed byte count for DATA_OUT)
20      N     payload   (raw or compressed bytes; N <= max_frame_bytes)
```

Total header size: **20 bytes** (`HEADER_SIZE = 20`, struct format `!2sBBQII`).

Validation rules:
- Frame shorter than 20 bytes, wrong magic, unsupported version, or wrong `frame_type`
  for the endpoint -> `malformed_frame`.
- `len(payload) > max_frame_bytes` -> `frame_too_large` (close code 1009).
- `crc32(payload) != header.crc32` -> `checksum_mismatch`.
- `seq < expected` -> `duplicate_chunk`; `seq > expected` -> `sequence_gap`.

## 2. Producer control messages (`/ws/streams/{id}/produce`)

### Server -> Producer
- `{"type": "waiting", "min_consumers": int, "consumers": int}`
  Sent immediately after accept if `consumers < min_consumers`.
- `{"type": "ready", "stream_id": str, "chunk_size": int, "max_frame_bytes": int, "codec": str, "level": int | null}`
  Sent once `min_consumers` are attached; producer may begin sending `DATA_IN` frames.
- `{"type": "completed", "stream_id": str, "bytes_in": int, "bytes_out": int, "chunks_out": int, "sha256": str}`
  Sent after `complete` is verified and all consumers have drained, right before close `1000`.
- `{"type": "error", "code": str, "message": str}`
  Sent before closing with the corresponding close code.

### Producer -> Server
- Binary `DATA_IN` frames (`seq = 0, 1, 2, ...`).
- `{"type": "complete", "total_bytes": int, "sha256": str | null}`
  Explicit end-of-stream. Server verifies `total_bytes == bytes_in`, `expected_size`
  (if configured), and `sha256` (if provided).
- `{"type": "abort", "reason": str | null}`
  Cancels the stream (`cancelled_by_producer`).

## 3. Consumer control messages (`/ws/streams/{id}/consume`)

### Server -> Consumer
- `{"type": "hello", "stream_id": str, "consumer_id": str, "content_type": str, "expected_size": int | null, "codec": str, "level": int | null, "chunk_size": int, "metadata": dict}`
  Sent immediately after accept.
- Binary `DATA_OUT` frames (`seq = 0, 1, 2, ...`). Consumer verifies `seq` and `crc32`,
  decompresses `payload` using `codec`, updates its SHA-256 hasher, and checks
  `len(decompressed) == orig_size` (for non-final flush chunks or cumulative total).
- `{"type": "end", "stream_id": str, "total_bytes": int, "bytes_out": int, "chunks": int, "sha256": str}`
  Explicit end-of-stream. Consumer finishes its decompressor (checking for truncated
  zstd frame) and verifies `reconstructed_bytes == total_bytes` and
  `reconstructed_sha256 == sha256`. Server closes with `1000`.
- `{"type": "error", "code": str, "message": str}`
  Sent before closing on stream failure, cancellation, or `slow_consumer` eviction.

## 4. Dashboard WebSocket (`/ws/dashboard`)

Server pushes JSON `Snapshot` objects (defined in `docs/architecture.md` §9) at
`PIPEWIRE_SNAPSHOT_INTERVAL_S` (default 0.5s). No client messages required.
