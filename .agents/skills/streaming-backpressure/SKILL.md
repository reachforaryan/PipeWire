---
name: streaming-backpressure
description: >-
  Use when implementing, modifying, testing, or reviewing PipeWire's asyncio
  streaming pipeline: incremental chunk processing, bounded producer-consumer
  queues, byte budgets, backpressure, fan-out to multiple consumers, cancellation
  propagation, and resource cleanup. Covers the invariants that keep memory
  bounded and the tests that prove it.
---

# Streaming pipeline, bounded buffers and backpressure (asyncio)

PipeWire's core promise: memory stays bounded no matter how large a stream is or
how slow a consumer is. Every change to `backend/src/pipewire/core/` must keep the
invariants below true and keep the tests that prove them passing.

## Invariants (never break these)

1. **No unbounded containers on the data path.** Never use `asyncio.Queue()` with
   `maxsize=0`, never append payloads to a list/bytearray that grows with the stream,
   never `b"".join(...)` a whole stream. Any accumulation (e.g. the rechunker's
   partial chunk) must be capped at a configured size (`< chunk_size`).
2. **Bound by bytes, not just items.** A queue of 32 items of 16 MiB each is 512 MiB.
   `BoundedBuffer` limits both `max_items` and `max_bytes`, and every put also
   acquires from the process-wide `ByteBudget`. Release exactly what was acquired,
   on every path (get, close, cancel, error) — use `try/finally`.
3. **Backpressure is "await, don't drop".** When a buffer is full the producer
   coroutine awaits. The WebSocket producer handler therefore stops calling
   `receive()`, uvicorn's bounded `ws_max_queue` fills, the TCP window closes and the
   remote client is slowed. Data is never silently dropped.
4. **Slow-consumer policy is explicit.** With fan-out, the slowest consumer gates the
   stream. If a single consumer blocks a put longer than `slow_consumer_timeout_s`, that
   consumer is detached with error code `slow_consumer` (it receives an error frame
   and close code 1013); the remaining consumers continue. Count each wait as a
   `backpressure` event and record the wait duration.
5. **One owner per mutable state.** Each stream has exactly one pipeline task that
   owns its compressor, sequence validator and hasher. Other coroutines interact
   via buffers/events, never by touching that state directly.
6. **Cancellation always propagates and always cleans up.** Cancel → close every
   consumer buffer with the reason → release budget → close sockets → remove
   tasks. A stream reaches exactly one terminal state (`completed`, `cancelled`,
   `failed`) exactly once; terminal transitions are idempotent.
7. **Never swallow `asyncio.CancelledError`.** Catch it only to clean up, then
   re-raise. Do not use bare `except:` or `except BaseException` without re-raising.
8. **Keep strong references to tasks** (`asyncio.create_task` results) and await or
   cancel them on teardown. Prefer `asyncio.TaskGroup` for structured lifetimes.

## Stage contract

Stages are async generators `AsyncIterator[Chunk] -> AsyncIterator[Chunk]`. A stage:
- processes one chunk at a time and yields as soon as output is available;
- never needs to see the whole payload;
- raises a `PipelineError` subclass (with a stable `code`) on invalid input, which
  the orchestrator converts into the stream's `failed` state;
- releases its resources in `finally` (generator close / cancellation).

Testing a stage needs no network: feed it an async generator, collect output.

## Patterns

Blocking put with timeout that still releases budget correctly:

```python
async def put(self, chunk: Chunk, timeout: float | None) -> None:
    async with asyncio.timeout(timeout):          # raises TimeoutError
        await self._space_available(len(chunk))  # waits on Condition
    # Only account after waiting succeeded, so a timeout leaks nothing.
```

CPU-heavy work (zstd at high levels, sha256 of big chunks) runs in a bounded
executor (`loop.run_in_executor(executor, fn, data)`), never inline on the loop for
large inputs. The stream's single pipeline task awaits it, so per-stream state is
still touched by one logical owner at a time.

## Required tests when touching this area

- Queue at capacity blocks the producer; a `get()` unblocks it (assert with
  `asyncio.wait_for(..., 0.05)` raising `TimeoutError` before the get).
- Byte limit enforced independently of item limit; budget returns to 0 after
  close/cancel/error (assert `budget.in_use == 0`).
- Slow consumer is detached after the timeout and others still receive all data.
- Cancellation mid-stream: no pending tasks left (`asyncio.all_tasks()` diff),
  buffers closed, consumers receive `cancelled`.
- Error in a middle stage propagates to the end and to consumers with its code.
- Memory boundedness: stream N× the buffer budget and assert peak buffered bytes
  never exceed the configured budget (use the buffer's high-water mark metric).
