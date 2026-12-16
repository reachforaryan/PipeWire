"""Unit tests for PipeWire REST API endpoints via httpx AsyncClient + ASGITransport."""

from __future__ import annotations

import httpx
import pytest

from pipewire.api.app import create_app
from pipewire.config import Settings


@pytest.mark.asyncio
async def test_health_ready_and_metrics() -> None:
    app = create_app(Settings())
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        h = await client.get("/healthz")
        assert h.status_code == 200
        assert h.json() == {"status": "ok"}

        r = await client.get("/readyz")
        assert r.status_code == 200
        assert r.json() == {"status": "ready"}

        m = await client.get("/metrics")
        assert m.status_code == 200
        assert "pipewire_streams_created_total" in m.text

        # Simulate shutdown -> /readyz returns 503
        app.state.manager.accepting = False
        r2 = await client.get("/readyz")
        assert r2.status_code == 503


@pytest.mark.asyncio
async def test_stream_crud_auth_and_token_hiding() -> None:
    app = create_app(Settings())
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        create_resp = await client.post(
            "/api/streams",
            json={
                "content_type": "application/json",
                "metadata": {"env": "test"},
                "compression": {"codec": "zstd", "level": 3},
                "chunk_size": 8192,
                "min_consumers": 1,
            },
        )
        assert create_resp.status_code == 201
        created = create_resp.json()
        stream_id = created["stream"]["id"]
        prod_token = created["producer_token"]
        cons_token = created["consumer_token"]
        assert created["endpoints"]["produce"] == f"/ws/streams/{stream_id}/produce"
        assert created["endpoints"]["consume"] == f"/ws/streams/{stream_id}/consume"

        # Inspect and list never expose tokens
        inspect_resp = await client.get(f"/api/streams/{stream_id}")
        assert inspect_resp.status_code == 200
        assert prod_token not in inspect_resp.text
        assert cons_token not in inspect_resp.text

        list_resp = await client.get("/api/streams", params={"state": "created"})
        assert list_resp.status_code == 200
        assert len(list_resp.json()) == 1
        assert prod_token not in list_resp.text

        # Snapshot never exposes tokens
        snap_resp = await client.get("/api/snapshot")
        assert snap_resp.status_code == 200
        assert prod_token not in snap_resp.text
        assert cons_token not in snap_resp.text

        # Close/cancel require valid producer token
        unauth_close = await client.post(f"/api/streams/{stream_id}/close")
        assert unauth_close.status_code == 401
        assert unauth_close.json()["error"]["code"] == "unauthorized"

        wrong_cancel = await client.post(
            f"/api/streams/{stream_id}/cancel",
            headers={"Authorization": f"Bearer {cons_token}"},
        )
        assert wrong_cancel.status_code == 401

        ok_close = await client.post(
            f"/api/streams/{stream_id}/close",
            headers={"Authorization": f"Bearer {prod_token}"},
        )
        assert ok_close.status_code == 202

        ok_cancel = await client.post(
            f"/api/streams/{stream_id}/cancel",
            params={"token": prod_token},
        )
        assert ok_cancel.status_code == 200
        assert ok_cancel.json()["state"] == "cancelled"


@pytest.mark.asyncio
async def test_validation_and_not_found_errors() -> None:
    app = create_app(Settings(min_chunk_size=1024, default_chunk_size=2048, max_chunk_size=4096))
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        missing = await client.get("/api/streams/does-not-exist")
        assert missing.status_code == 404
        assert missing.json()["error"]["code"] == "stream_not_found"

        bad_chunk = await client.post("/api/streams", json={"chunk_size": 8192})
        assert bad_chunk.status_code == 400
        assert bad_chunk.json()["error"]["code"] == "invalid_chunk_size"

        bad_codec = await client.post(
            "/api/streams",
            json={"compression": {"codec": "bogus"}},
        )
        assert bad_codec.status_code == 400
        assert bad_codec.json()["error"]["code"] == "invalid_codec"
