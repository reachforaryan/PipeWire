---
name: zstd-streaming
description: >-
  Use when writing or reviewing code that compresses or decompresses PipeWire
  streams with Zstandard (python `zstandard` package) or adds another codec:
  streaming compressobj/decompressobj usage, flush modes, per-stream context
  isolation, executor offload, bounded decompression, and ratio/timing accounting.
---

# Zstandard streaming compression in PipeWire

Library: `zstandard` (python-zstandard, `import zstandard as zstd`). It releases the
GIL while compressing, so running compression in a thread pool gives real
parallelism across streams.

## Codec interface (backend/src/pipewire/core/compression.py)

```python
class Compressor(Protocol):
    def compress(self, data: bytes) -> bytes: ...   # returns bytes decodable so far
    def finish(self) -> bytes: ...                   # ends the frame; call exactly once

class Decompressor(Protocol):
    def decompress(self, data: bytes) -> bytes: ...
    def finish(self) -> None: ...                    # raises if frame incomplete

class Codec(Protocol):
    name: str          # "zstd" | "none"
    level: int | None
    def new_compressor(self) -> Compressor: ...
    def new_decompressor(self) -> Decompressor: ...
```

New algorithms are added by implementing `Codec` and registering it in the codec
registry; nothing else in the pipeline may import `zstandard` directly.

## Correct streaming usage

```python
cctx = zstd.ZstdCompressor(level=level)          # cheap to keep; one per stream
cobj = cctx.compressobj()
out = cobj.compress(chunk)                       # may return b"" (buffered internally)
out += cobj.flush(zstd.COMPRESSOBJ_FLUSH_BLOCK)  # make everything so far decodable
...
tail = cobj.flush(zstd.COMPRESSOBJ_FLUSH_FINISH) # ends frame + checksum; once only
```

- **Flush a block after every chunk** so a consumer can decode each delivered chunk
  immediately (low latency, bounded consumer memory). This costs a little ratio vs.
  never flushing; that trade-off is intentional and should be documented.
- Pass `write_checksum=True` to `ZstdCompressor` so the frame carries its own
  content checksum (defence in depth beside PipeWire's CRC32/SHA-256).
- **One `compressobj` per stream, never shared.** Compression objects are not safe
  for concurrent use. A stream's single pipeline task owns its compressor; offloading
  `compress` to an executor is fine because calls for one stream are sequential.
- Do not create a new `ZstdCompressor` per chunk (expensive, and resets the window,
  destroying ratio).

Decompression (consumer side):

```python
dobj = zstd.ZstdDecompressor(max_window_size=1 << 27).decompressobj()
raw = dobj.decompress(compressed_chunk)  # output for that chunk only
```

- `decompressobj()` handles a single frame. After the frame ends, further input is
  an error — treat trailing bytes as corruption.
- `dobj.eof` (python-zstandard ≥0.22: `eof` attribute) tells whether the frame was
  fully consumed; a missing final block → **truncated** stream.
- Cap `max_window_size` to prevent memory exhaustion from hostile frames. PipeWire
  servers never decompress untrusted producer input today; if that is ever added,
  decompress via `stream_reader(...).read(n)` with a bounded `n` (bomb protection).

## Accounting

For every stream record: original bytes in, compressed bytes out, cumulative
compression time (`time.perf_counter_ns` around compress/flush) and ratio
`original / compressed` (guard divide-by-zero; ratio is undefined for 0 bytes).
`none` codec must go through the same code path so baselines are comparable.

## Tests to keep

- Round trip for empty input, 1 byte, exactly chunk_size, many chunks, random
  (incompressible) and highly compressible data, every supported level.
- Chunk-at-a-time decode equals the original prefix after each chunk.
- Two interleaved streams with different levels decode correctly (isolation).
- Truncated frame (drop final block) and a flipped byte are detected.
