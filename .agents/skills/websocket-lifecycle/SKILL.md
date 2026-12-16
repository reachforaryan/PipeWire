---
name: websocket-lifecycle
description: >-
  Use when building, debugging, or testing PipeWire's FastAPI/Starlette WebSocket
  endpoints (producer, consumer, dashboard) or the Python client: connection
  accept/auth, receive loops, disconnect handling, close codes, single-writer sends,
  uvicorn frame/queue limits, keepalive, graceful shutdown, and real-server tests.
---

# WebSocket connection lifecycle (FastAPI + uvicorn + websockets client)

## Server handler shape

```python
@router.websocket("/ws/streams/{stream_id}/produce")
async def produce(ws: WebSocket, stream_id: str) -> None:
    # 1. Authenticate BEFORE accept when possible: reject with ws.close(code=1008)
    #    (policy violation) — Starlette sends HTTP 403 for close-before-accept.
    # 2. await ws.accept()
    # 3. Loop: msg = await ws.receive(); handle "websocket.disconnect" explicitly.
    # 4. finally: release stream attachment exactly once.
```

- `ws.receive()` returns a dict: `{"type": "websocket.receive", "bytes"|"text": ...}`
  or `{"type": "websocket.disconnect", "code": int}`. Using `receive_bytes()` raises
  `WebSocketDisconnect`; either is fine but handle both paths.
- After a disconnect, any `send_*` raises; guard sends in teardown with
  `contextlib.suppress(WebSocketDisconnect, RuntimeError)`.
- **Single writer:** only one coroutine may send on a socket. If both the pipeline and
  a heartbeat need to send, route through one sender task/queue.
- Backpressure: do not read the next frame until the previous one is handed to the
  pipeline (which may await). This is what makes TCP-level backpressure work.

## Close codes used by PipeWire

| Code | Meaning in PipeWire |
|------|---------------------|
| 1000 | Normal completion (stream completed and verified) |
| 1001 | Server shutting down |
| 1008 | Auth/ownership failure, wrong role |
| 1009 | Frame larger than `max_frame_bytes` |
| 1011 | Internal error |
| 1013 | Try again later: slow consumer detached / resource limit reached |
| 4000-4099 | Application errors; always preceded by a JSON `error` frame carrying a stable `code` |

Always send the JSON `error` message *before* closing so clients get an actionable
reason (close reasons are limited to 123 bytes).

## uvicorn limits (memory safety)

Run uvicorn with `ws_max_size` ≈ `max_frame_bytes + header` and a small
`ws_max_queue` (e.g. 16). Otherwise a client can make the server buffer up to
16 MiB × 32 frames per connection. Use `ws="websockets"` explicitly; set
`ws_ping_interval`/`ws_ping_timeout` so dead peers are detected.

## Graceful shutdown

PipeWire runs uvicorn through `pipewire.server` with a `Server` subclass whose
`shutdown()` first calls `StreamManager.shutdown(grace_s)` (refuse new streams,
let in-flight streams finish for the grace period, then cancel them with reason
`server_shutdown` and close sockets with 1001) and only then delegates to uvicorn.

## Testing

- Unit-test protocol encode/decode without sockets.
- Integration tests run a **real uvicorn server** on an ephemeral port in the test
  process (fixture in `tests/integration/conftest.py`) and use the `websockets`
  client. Starlette's `TestClient` WebSocket is synchronous and hides backpressure
  and concurrency bugs — do not rely on it for streaming tests.
- Disconnect tests: close the client socket abruptly mid-stream
  (`await ws.transport.abort()` style / `close()` without the `complete` message) and
  assert the stream becomes `failed` with `producer_disconnected` and consumers get
  that code.
- Always bound waits in tests with `asyncio.timeout(...)` so hangs fail fast.
