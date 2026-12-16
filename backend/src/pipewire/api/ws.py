"""WebSocket endpoints: producer, consumer, and dashboard."""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections.abc import AsyncIterator, MutableMapping
from typing import Any

from fastapi import APIRouter, WebSocket, WebSocketDisconnect

from pipewire.api.deps import (
    extract_token,
    get_manager,
    get_observer,
    get_settings,
    get_snapshot_builder,
)
from pipewire.core.buffer import BufferClosed
from pipewire.core.chunks import CompressedChunk, EndOfInput, RawFrame
from pipewire.core.errors import (
    CancelledByProducerError,
    MalformedFrameError,
    PipeWireError,
    ProducerDisconnectedError,
    ProducerIdleTimeoutError,
    StreamNotFoundError,
)
from pipewire.core.stream import EndOfStream, StreamRuntime
from pipewire.protocol import (
    FrameType,
    decode_control,
    decode_data_frame,
    encode_control,
    encode_data_frame,
)

router = APIRouter()


async def _send_error_and_close(ws: WebSocket, code: str, message: str, close_code: int) -> None:
    with contextlib.suppress(WebSocketDisconnect, RuntimeError):
        await ws.send_text(encode_control({"type": "error", "code": code, "message": message}))
    with contextlib.suppress(WebSocketDisconnect, RuntimeError):
        await ws.close(code=close_code)


async def _producer_frame_source(
    ws: WebSocket,
    stream: StreamRuntime,
    *,
    max_frame_bytes: int,
    idle_timeout_s: float,
) -> AsyncIterator[RawFrame | EndOfInput]:
    """Read binary DATA_IN and JSON control frames from the producer WebSocket."""
    while True:
        if stream.close_requested.is_set():
            yield EndOfInput(total_bytes=None, sha256=None)
            return

        recv_task: asyncio.Task[MutableMapping[str, Any]] = asyncio.create_task(ws.receive())
        close_task: asyncio.Task[bool] = asyncio.create_task(stream.close_requested.wait())
        try:
            done, pending = await asyncio.wait(
                {recv_task, close_task},
                timeout=idle_timeout_s,
                return_when=asyncio.FIRST_COMPLETED,
            )
            for task in pending:
                task.cancel()
            for task in pending:
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await task
        except BaseException:
            recv_task.cancel()
            close_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await recv_task
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await close_task
            raise

        if not done:
            raise ProducerIdleTimeoutError(
                f"Producer idle timeout exceeded ({idle_timeout_s}s) on stream {stream.id}"
            )

        if close_task in done and stream.close_requested.is_set():
            yield EndOfInput(total_bytes=None, sha256=None)
            return

        msg = recv_task.result()
        msg_type = msg.get("type")
        if msg_type == "websocket.disconnect":
            raise ProducerDisconnectedError(
                f"Producer disconnected before completing stream {stream.id}"
            )

        raw_bytes = msg.get("bytes")
        if raw_bytes is not None:
            wire = decode_data_frame(
                raw_bytes,
                expected_type=FrameType.DATA_IN,
                max_payload_bytes=max_frame_bytes,
            )
            yield RawFrame(
                seq=wire.seq,
                crc32=wire.crc32,
                payload=wire.payload,
                received_ns=time.monotonic_ns(),
            )
            continue

        raw_text = msg.get("text")
        if raw_text is not None:
            ctrl = decode_control(raw_text)
            ctrl_type = ctrl["type"]
            if ctrl_type == "complete":
                total_bytes = ctrl.get("total_bytes")
                if (
                    not isinstance(total_bytes, int)
                    or isinstance(total_bytes, bool)
                    or total_bytes < 0
                ):
                    raise MalformedFrameError(
                        "'complete' message requires a non-negative integer 'total_bytes'"
                    )
                sha256 = ctrl.get("sha256")
                if sha256 is not None and not isinstance(sha256, str):
                    raise MalformedFrameError("'complete.sha256' must be a string or null")
                yield EndOfInput(total_bytes=total_bytes, sha256=sha256)
                return
            if ctrl_type == "abort":
                reason = ctrl.get("reason")
                msg_str = reason if isinstance(reason, str) and reason else "Aborted by producer"
                raise CancelledByProducerError(msg_str)
            raise MalformedFrameError(f"Unsupported producer control message type: {ctrl_type!r}")

        raise MalformedFrameError("Empty WebSocket frame received")


@router.websocket("/ws/streams/{stream_id}/produce")
async def ws_produce(ws: WebSocket, stream_id: str) -> None:
    manager = get_manager(ws)
    observer = get_observer(ws)
    settings = get_settings(ws)

    try:
        stream = manager.get(stream_id)
    except StreamNotFoundError:
        await ws.close(code=1008)
        return

    token = extract_token(ws)
    if token is None or not stream.check_producer_token(token):
        await ws.close(code=1008)
        return

    await ws.accept()
    observer.on_connection("producer", 1)
    try:
        if len(stream.consumers) < stream.spec.min_consumers:
            await ws.send_text(
                encode_control(
                    {
                        "type": "waiting",
                        "min_consumers": stream.spec.min_consumers,
                        "consumers": len(stream.consumers),
                    }
                )
            )

        async def _on_ready() -> None:
            try:
                await ws.send_text(
                    encode_control(
                        {
                            "type": "ready",
                            "stream_id": stream.id,
                            "chunk_size": stream.spec.chunk_size,
                            "max_frame_bytes": settings.max_frame_bytes,
                            "codec": stream.spec.codec,
                            "level": stream.spec.level,
                        }
                    )
                )
            except (WebSocketDisconnect, RuntimeError) as exc:
                raise ProducerDisconnectedError(
                    "Producer disconnected before ready handshake completed"
                ) from exc

        source = _producer_frame_source(
            ws,
            stream,
            max_frame_bytes=settings.max_frame_bytes,
            idle_timeout_s=settings.producer_idle_timeout_s,
        )
        end = await stream.run_producer(source, on_ready=_on_ready)
        with contextlib.suppress(WebSocketDisconnect, RuntimeError):
            await ws.send_text(
                encode_control(
                    {
                        "type": "completed",
                        "stream_id": stream.id,
                        "bytes_in": end.total_bytes,
                        "bytes_out": end.bytes_out,
                        "chunks_out": end.chunks,
                        "sha256": end.sha256,
                    }
                )
            )
        with contextlib.suppress(WebSocketDisconnect, RuntimeError):
            await ws.close(code=1000)
    except PipeWireError as exc:
        await _send_error_and_close(ws, exc.code, exc.message, exc.close_code)
    except WebSocketDisconnect:
        pass
    except asyncio.CancelledError:
        err = stream.error
        if err is not None:
            await _send_error_and_close(ws, err.code, err.message, err.close_code)
        else:
            with contextlib.suppress(WebSocketDisconnect, RuntimeError):
                await ws.close(code=1001)
        raise
    finally:
        observer.on_connection("producer", -1)


@router.websocket("/ws/streams/{stream_id}/consume")
async def ws_consume(ws: WebSocket, stream_id: str) -> None:
    manager = get_manager(ws)
    observer = get_observer(ws)

    try:
        stream = manager.get(stream_id)
    except StreamNotFoundError:
        await ws.close(code=1008)
        return

    token = extract_token(ws)
    if token is None or not stream.check_consumer_token(token):
        await ws.close(code=1008)
        return

    try:
        handle = stream.attach_consumer()
    except PipeWireError as exc:
        await ws.accept()
        await _send_error_and_close(ws, exc.code, exc.message, exc.close_code)
        return

    await ws.accept()
    observer.on_connection("consumer", 1)
    try:
        await ws.send_text(
            encode_control(
                {
                    "type": "hello",
                    "stream_id": stream.id,
                    "consumer_id": handle.id,
                    "content_type": stream.spec.content_type,
                    "expected_size": stream.spec.expected_size,
                    "codec": stream.spec.codec,
                    "level": stream.spec.level,
                    "chunk_size": stream.spec.chunk_size,
                    "metadata": dict(stream.spec.metadata),
                }
            )
        )

        prev_res_total = 0.0
        while True:
            item = await handle.buffer.get()
            if isinstance(item, CompressedChunk):
                frame_bytes = encode_data_frame(
                    FrameType.DATA_OUT,
                    item.seq,
                    item.payload,
                    crc32=item.crc32,
                    orig_size=item.original_size,
                )
                await ws.send_bytes(frame_bytes)
                handle.mark_sent(len(item.payload))
                stream.record_delivered(len(item.payload))
                latency_s = max(0.0, (time.monotonic_ns() - item.ingest_ns) / 1e9)
                res_total = handle.buffer.stats.residence_seconds_total
                residence_s = max(0.0, res_total - prev_res_total)
                prev_res_total = res_total
                observer.on_chunk_delivered(stream.id, len(item.payload), latency_s, residence_s)
            elif isinstance(item, EndOfStream):
                await ws.send_text(
                    encode_control(
                        {
                            "type": "end",
                            "stream_id": stream.id,
                            "total_bytes": item.total_bytes,
                            "bytes_out": item.bytes_out,
                            "chunks": item.chunks,
                            "sha256": item.sha256,
                        }
                    )
                )
                handle.mark_finished()
                with contextlib.suppress(WebSocketDisconnect, RuntimeError):
                    await ws.close(code=1000)
                break
    except BufferClosed as exc:
        if exc.error is not None:
            await _send_error_and_close(ws, exc.error.code, exc.error.message, exc.error.close_code)
        else:
            with contextlib.suppress(WebSocketDisconnect, RuntimeError):
                await ws.close(code=1000)
    except WebSocketDisconnect:
        pass
    finally:
        stream.detach_consumer(handle)
        observer.on_connection("consumer", -1)


@router.websocket("/ws/dashboard")
async def ws_dashboard(ws: WebSocket) -> None:
    settings = get_settings(ws)
    observer = get_observer(ws)
    builder = get_snapshot_builder(ws)

    await ws.accept()
    observer.on_connection("dashboard", 1)
    try:
        while True:
            snapshot = builder.build()
            await ws.send_text(encode_control(snapshot))
            await asyncio.sleep(settings.snapshot_interval_s)
    except (WebSocketDisconnect, RuntimeError):
        pass
    finally:
        observer.on_connection("dashboard", -1)
