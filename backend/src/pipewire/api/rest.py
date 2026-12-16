"""REST API endpoints for PipeWire."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Request, Response
from fastapi.responses import JSONResponse

from pipewire.api.deps import (
    extract_token,
    get_manager,
    get_observer,
    get_settings,
    get_snapshot_builder,
)
from pipewire.api.schemas import (
    CreateStreamRequest,
    CreateStreamResponse,
    StreamEndpoints,
    StreamInfo,
    stream_to_info,
)
from pipewire.core.errors import PipelineError, UnauthorizedError
from pipewire.core.stream import StreamSpec, StreamState

router = APIRouter()


@router.post("/api/streams", status_code=201, response_model=CreateStreamResponse)
async def create_stream(body: CreateStreamRequest, request: Request) -> CreateStreamResponse:
    settings = get_settings(request)
    manager = get_manager(request)

    chunk_size = body.chunk_size if body.chunk_size is not None else settings.default_chunk_size
    if chunk_size < settings.min_chunk_size or chunk_size > settings.max_chunk_size:
        raise PipelineError(
            f"chunk_size {chunk_size} out of allowed range "
            f"[{settings.min_chunk_size}, {settings.max_chunk_size}]",
            code="invalid_chunk_size",
            http_status=400,
        )
    if body.min_consumers > settings.max_consumers_per_stream:
        raise PipelineError(
            f"min_consumers {body.min_consumers} exceeds max_consumers_per_stream "
            f"({settings.max_consumers_per_stream})",
            code="invalid_min_consumers",
            http_status=400,
        )

    spec = StreamSpec(
        content_type=body.content_type,
        expected_size=body.expected_size,
        metadata=dict(body.metadata),
        codec=body.compression.codec,
        level=body.compression.level,
        chunk_size=chunk_size,
        min_consumers=body.min_consumers,
    )
    stream, producer_token, consumer_token = manager.create(spec)
    return CreateStreamResponse(
        stream=stream_to_info(stream),
        producer_token=producer_token,
        consumer_token=consumer_token,
        endpoints=StreamEndpoints(
            produce=f"/ws/streams/{stream.id}/produce",
            consume=f"/ws/streams/{stream.id}/consume",
        ),
    )


@router.get("/api/streams", response_model=list[StreamInfo])
async def list_streams(
    request: Request,
    state: StreamState | None = None,
) -> list[StreamInfo]:
    manager = get_manager(request)
    return [stream_to_info(s) for s in manager.list(state=state)]


@router.get("/api/streams/{stream_id}", response_model=StreamInfo)
async def get_stream(stream_id: str, request: Request) -> StreamInfo:
    manager = get_manager(request)
    return stream_to_info(manager.get(stream_id))


@router.post("/api/streams/{stream_id}/close", status_code=202, response_model=StreamInfo)
async def close_stream(stream_id: str, request: Request) -> StreamInfo:
    manager = get_manager(request)
    stream = manager.get(stream_id)
    token = extract_token(request)
    if token is None or not stream.check_producer_token(token):
        raise UnauthorizedError("Valid producer token required to close stream")
    manager.close(stream_id)
    return stream_to_info(stream)


@router.post("/api/streams/{stream_id}/cancel", status_code=200, response_model=StreamInfo)
async def cancel_stream(stream_id: str, request: Request) -> StreamInfo:
    manager = get_manager(request)
    stream = manager.get(stream_id)
    token = extract_token(request)
    if token is None or not stream.check_producer_token(token):
        raise UnauthorizedError("Valid producer token required to cancel stream")
    manager.cancel(stream_id)
    return stream_to_info(stream)


@router.get("/api/snapshot")
async def get_snapshot(request: Request) -> dict[str, Any]:
    builder = get_snapshot_builder(request)
    return builder.build()


@router.get("/healthz")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


@router.get("/readyz")
async def readyz(request: Request) -> Response:
    manager = get_manager(request)
    if not manager.accepting:
        return JSONResponse(status_code=503, content={"status": "shutting_down"})
    return JSONResponse(status_code=200, content={"status": "ready"})


@router.get("/metrics")
async def metrics(request: Request) -> Response:
    observer = get_observer(request)
    payload, content_type = observer.render_metrics()
    return Response(content=payload, media_type=content_type)
