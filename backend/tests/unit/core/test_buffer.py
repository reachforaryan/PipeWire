"""Unit tests for pipewire.core.buffer (ByteBudget and BoundedBuffer)."""

from __future__ import annotations

import asyncio

import pytest

from pipewire.core.buffer import BoundedBuffer, BufferClosed, ByteBudget
from pipewire.core.errors import CancelledByUserError


async def test_buffer_blocks_at_item_capacity_and_unblocks_on_get() -> None:
    budget = ByteBudget(1024)
    buf: BoundedBuffer[int] = BoundedBuffer(max_items=2, max_bytes=1024, budget=budget)

    await buf.put(1, 10)
    await buf.put(2, 10)

    put_task = asyncio.create_task(buf.put(3, 10))
    with pytest.raises(TimeoutError):
        await asyncio.wait_for(asyncio.shield(put_task), timeout=0.05)

    assert await buf.get() == 1
    waited = await asyncio.wait_for(put_task, timeout=1.0)
    assert waited >= 0.0
    assert buf.stats.put_waits == 1
    assert await buf.get() == 2
    assert await buf.get() == 3
    assert budget.in_use == 0


async def test_buffer_enforces_byte_limit_independently_of_items() -> None:
    budget = ByteBudget(200)
    buf: BoundedBuffer[bytes] = BoundedBuffer(max_items=10, max_bytes=100, budget=budget)

    await buf.put(b"a" * 60, 60)
    put_task = asyncio.create_task(buf.put(b"b" * 60, 60))
    with pytest.raises(TimeoutError):
        await asyncio.wait_for(asyncio.shield(put_task), timeout=0.05)

    assert await buf.get() == b"a" * 60
    await asyncio.wait_for(put_task, timeout=1.0)
    assert buf.stats.high_water_bytes <= 100
    assert await buf.get() == b"b" * 60
    assert budget.in_use == 0


async def test_oversized_item_admitted_only_when_empty() -> None:
    budget = ByteBudget(500)
    buf: BoundedBuffer[bytes] = BoundedBuffer(max_items=4, max_bytes=100, budget=budget)

    await buf.put(b"x" * 200, 200)
    assert budget.in_use == 200
    assert await buf.get() == b"x" * 200
    assert budget.in_use == 0


async def test_put_timeout_leaks_no_budget() -> None:
    budget = ByteBudget(100)
    buf: BoundedBuffer[bytes] = BoundedBuffer(max_items=1, max_bytes=100, budget=budget)

    await buf.put(b"a" * 50, 50)
    with pytest.raises(TimeoutError):
        await buf.put(b"b" * 50, 50, timeout=0.03)

    assert budget.in_use == 50
    assert await buf.get() == b"a" * 50
    assert budget.in_use == 0


async def test_clean_close_drains_then_raises_buffer_closed_none() -> None:
    budget = ByteBudget(1024)
    buf: BoundedBuffer[str] = BoundedBuffer(max_items=4, max_bytes=1024, budget=budget)

    await buf.put("a", 10)
    await buf.put("b", 20)
    buf.close(None)

    assert await buf.get() == "a"
    assert await buf.get() == "b"
    with pytest.raises(BufferClosed) as exc_info:
        await buf.get()
    assert exc_info.value.error is None
    assert budget.in_use == 0


async def test_error_close_discards_and_releases_budget() -> None:
    budget = ByteBudget(1024)
    buf: BoundedBuffer[str] = BoundedBuffer(max_items=4, max_bytes=1024, budget=budget)

    await buf.put("a", 100)
    await buf.put("b", 200)
    assert budget.in_use == 300

    err = CancelledByUserError("cancel")
    buf.close(err)
    assert budget.in_use == 0

    with pytest.raises(BufferClosed) as exc_info:
        await buf.get()
    assert exc_info.value.error is err


async def test_global_byte_budget_shared_across_buffers() -> None:
    budget = ByteBudget(100)
    b1: BoundedBuffer[bytes] = BoundedBuffer(max_items=4, max_bytes=100, budget=budget)
    b2: BoundedBuffer[bytes] = BoundedBuffer(max_items=4, max_bytes=100, budget=budget)

    await b1.put(b"a" * 80, 80)
    put_task = asyncio.create_task(b2.put(b"b" * 50, 50))
    with pytest.raises(TimeoutError):
        await asyncio.wait_for(asyncio.shield(put_task), timeout=0.05)

    assert await b1.get() == b"a" * 80
    await asyncio.wait_for(put_task, timeout=1.0)
    assert budget.high_water <= 100
    assert await b2.get() == b"b" * 50
    assert budget.in_use == 0
