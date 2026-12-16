"""Reproducible streaming & memory benchmark harness for PipeWire."""

from __future__ import annotations

import argparse
import asyncio
import bisect
import contextlib
import datetime as dt
import hashlib
import json
import os
import platform
import socket
import subprocess
import sys
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

import httpx
import psutil
import websockets

from pipewire.client import PipeWireClient
from pipewire.core.chunks import SequenceValidator
from pipewire.core.compression import get_codec
from pipewire.protocol import (
    FrameType,
    compute_crc32,
    decode_control,
    decode_data_frame,
    encode_control,
    encode_data_frame,
)

MIB = 1024 * 1024


@dataclass(slots=True)
class ScenarioResult:
    group: str
    name: str
    codec: str
    level: int | None
    chunk_size: int
    concurrency: int
    total_mib: float
    consumer_delay_ms: float
    wall_s: float
    input_mb_s: float
    output_mb_s: float
    compression_ratio: float | None
    compression_s: float
    latency_p50_ms: float | None
    latency_p95_ms: float | None
    latency_p99_ms: float | None
    peak_rss_mib: float
    max_queue_bytes: int
    max_queue_items: int
    backpressure_events: int
    cpu_percent: float


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _git_revision() -> str:
    try:
        out = subprocess.check_output(
            ["git", "rev-parse", "--short", "HEAD"],
            stderr=subprocess.DEVNULL,
            text=True,
        ).strip()
        dirty = subprocess.check_output(
            ["git", "status", "--porcelain"],
            stderr=subprocess.DEVNULL,
            text=True,
        ).strip()
        return f"{out}-dirty" if dirty else out
    except Exception:
        return "unknown"


def _make_compressible_block(size: int, seed: int = 42) -> bytes:
    """Deterministic semi-compressible data (structured log-like + pseudo-random mix)."""
    unit = (
        f"2026-01-01T00:00:00Z INFO pipewire.bench seed={seed} "
        f"payload=0123456789abcdef metric=latency_ms status=ok\n"
    ).encode()
    repeats = (size // len(unit)) + 1
    return (unit * repeats)[:size]


def _percentile(sorted_vals: list[float], pct: float) -> float | None:
    if not sorted_vals:
        return None
    idx = min(len(sorted_vals) - 1, max(0, round((pct / 100.0) * (len(sorted_vals) - 1))))
    return round(sorted_vals[idx], 3)


class ServerProcess:
    """Manages a separate pipewire-server subprocess and samples its RSS/CPU."""

    def __init__(self, env_overrides: dict[str, str] | None = None) -> None:
        self.port = _find_free_port()
        self.base_url = f"http://127.0.0.1:{self.port}"
        self._env_overrides = env_overrides or {}
        self._proc: asyncio.subprocess.Process | None = None
        self.ps: psutil.Process | None = None

    async def start(self) -> None:
        env = os.environ.copy()
        env.update(
            {
                "PIPEWIRE_HOST": "127.0.0.1",
                "PIPEWIRE_PORT": str(self.port),
                "PIPEWIRE_LOG_LEVEL": "WARNING",
                "PIPEWIRE_SLOW_CONSUMER_TIMEOUT_S": "30.0",
            }
        )
        env.update(self._env_overrides)
        self._proc = await asyncio.create_subprocess_exec(
            sys.executable,
            "-m",
            "pipewire",
            env=env,
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL,
        )
        self.ps = psutil.Process(self._proc.pid)
        async with httpx.AsyncClient(base_url=self.base_url, timeout=2.0) as client:
            deadline = time.monotonic() + 15.0
            while time.monotonic() < deadline:
                if self._proc.returncode is not None:
                    raise RuntimeError(f"pipewire-server exited early with {self._proc.returncode}")
                try:
                    resp = await client.get("/healthz")
                    if resp.status_code == 200:
                        return
                except httpx.HTTPError:
                    pass
                await asyncio.sleep(0.05)
        raise TimeoutError("Timed out waiting for pipewire-server /healthz")

    async def stop(self) -> None:
        if self._proc is None:
            return
        if self._proc.returncode is None:
            self._proc.terminate()
            try:
                await asyncio.wait_for(self._proc.wait(), timeout=5.0)
            except TimeoutError:
                self._proc.kill()
                await self._proc.wait()
        self._proc = None
        self.ps = None


async def _sample_process(
    ps: psutil.Process, stop_event: asyncio.Event, interval_s: float = 0.05
) -> float:
    peak_rss = 0
    while not stop_event.is_set():
        with contextlib.suppress(psutil.Error):
            rss = int(ps.memory_info().rss)
            if rss > peak_rss:
                peak_rss = rss
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(stop_event.wait(), timeout=interval_s)
    return peak_rss / MIB


async def _run_single_stream(
    base_url: str,
    *,
    total_bytes: int,
    chunk_size: int,
    codec: str,
    level: int | None,
    consumer_delay_s: float = 0.0,
) -> tuple[dict[str, Any], list[float], int]:
    """Run one producer + one consumer and return (stream_info, latencies_ms, bytes_out)."""
    block = _make_compressible_block(chunk_size)
    ws_base = base_url.replace("http://", "ws://", 1)

    send_offsets: list[int] = []
    send_times_ns: list[int] = []
    latencies_ms: list[float] = []

    async with PipeWireClient(base_url, timeout_s=120.0) as client:
        created = await client.create_stream(
            expected_size=total_bytes,
            codec=codec,
            level=level,
            chunk_size=chunk_size,
            min_consumers=1,
        )
        stream_id = created["stream"]["id"]
        prod_token = created["producer_token"]
        cons_token = created["consumer_token"]

        async def _consumer() -> int:
            url = f"{ws_base}/ws/streams/{stream_id}/consume"
            headers = {"Authorization": f"Bearer {cons_token}"}
            async with websockets.connect(url, additional_headers=headers, max_size=None) as ws:
                hello_raw = await ws.recv()
                assert isinstance(hello_raw, str)
                hello = decode_control(hello_raw)
                assert hello["type"] == "hello"

                c = get_codec(str(hello["codec"]), hello.get("level"))
                dec = c.new_decompressor()
                seq_val = SequenceValidator()
                received = 0
                bytes_wire = 0

                while True:
                    msg = await ws.recv()
                    if isinstance(msg, bytes):
                        wire = decode_data_frame(msg, expected_type=FrameType.DATA_OUT)
                        seq_val.check(wire.seq)
                        assert compute_crc32(wire.payload) == wire.crc32
                        bytes_wire += len(wire.payload)
                        raw = dec.decompress(wire.payload)
                        if raw:
                            now_ns = time.monotonic_ns()
                            received += len(raw)
                            idx = bisect.bisect_left(send_offsets, received)
                            if idx < len(send_times_ns):
                                latencies_ms.append((now_ns - send_times_ns[idx]) / 1_000_000.0)
                        if consumer_delay_s > 0.0:
                            await asyncio.sleep(consumer_delay_s)
                    else:
                        ctrl = decode_control(msg)
                        if ctrl["type"] == "end":
                            dec.finish()
                            assert received == int(ctrl["total_bytes"])
                            return bytes_wire
                        raise RuntimeError(f"Consumer error: {ctrl}")

        async def _producer() -> None:
            url = f"{ws_base}/ws/streams/{stream_id}/produce"
            headers = {"Authorization": f"Bearer {prod_token}"}
            async with websockets.connect(url, additional_headers=headers, max_size=None) as ws:
                while True:
                    raw = await ws.recv()
                    assert isinstance(raw, str)
                    ctrl = decode_control(raw)
                    if ctrl["type"] == "ready":
                        break
                    if ctrl["type"] == "error":
                        raise RuntimeError(f"Producer error: {ctrl}")

                hasher = hashlib.sha256()
                sent = 0
                seq = 0
                while sent < total_bytes:
                    n = min(chunk_size, total_bytes - sent)
                    piece = block if n == chunk_size else block[:n]
                    hasher.update(piece)
                    frame = encode_data_frame(FrameType.DATA_IN, seq, piece)
                    send_ns = time.monotonic_ns()
                    await ws.send(frame)
                    sent += n
                    send_offsets.append(sent)
                    send_times_ns.append(send_ns)
                    seq += 1

                await ws.send(
                    encode_control(
                        {
                            "type": "complete",
                            "total_bytes": sent,
                            "sha256": hasher.hexdigest(),
                        }
                    )
                )
                final_raw = await ws.recv()
                assert isinstance(final_raw, str)
                final_ctrl = decode_control(final_raw)
                if final_ctrl["type"] != "completed":
                    raise RuntimeError(f"Unexpected producer completion: {final_ctrl}")

        cons_task = asyncio.create_task(_consumer())
        await _producer()
        bytes_wire = await cons_task
        info = await client.get_stream(stream_id)
        return info, latencies_ms, bytes_wire


async def _run_scenario(
    server: ServerProcess,
    *,
    group: str,
    name: str,
    codec: str,
    level: int | None,
    chunk_size: int,
    concurrency: int,
    per_stream_mib: float,
    consumer_delay_ms: float = 0.0,
) -> ScenarioResult:
    assert server.ps is not None
    per_stream_bytes = int(per_stream_mib * MIB)
    total_bytes = per_stream_bytes * concurrency

    stop_event = asyncio.Event()
    sampler_task = asyncio.create_task(_sample_process(server.ps, stop_event))
    cpu_before = server.ps.cpu_times()
    t0 = time.monotonic()

    results = await asyncio.gather(
        *(
            _run_single_stream(
                server.base_url,
                total_bytes=per_stream_bytes,
                chunk_size=chunk_size,
                codec=codec,
                level=level,
                consumer_delay_s=consumer_delay_ms / 1000.0,
            )
            for _ in range(concurrency)
        )
    )

    wall_s = max(time.monotonic() - t0, 1e-6)
    cpu_after = server.ps.cpu_times()
    stop_event.set()
    peak_rss_mib = await sampler_task

    cpu_delta = (cpu_after.user - cpu_before.user) + (cpu_after.system - cpu_before.system)
    cpu_percent = round((cpu_delta / wall_s) * 100.0, 1)

    all_latencies: list[float] = []
    bytes_in_sum = 0
    bytes_out_sum = 0
    compression_s_sum = 0.0
    max_q_bytes = 0
    max_q_items = 0
    bp_events = 0

    for info, lats, _ in results:
        all_latencies.extend(lats)
        bytes_in_sum += int(info["bytes_in"])
        bytes_out_sum += int(info["bytes_out"])
        compression_s_sum += float(info["compression_seconds"])
        for q in info.get("queues", []):
            max_q_bytes = max(max_q_bytes, int(q["high_water_bytes"]))
            max_q_items = max(max_q_items, int(q["items"]))
            bp_events += int(q["put_waits"])

    all_latencies.sort()
    ratio = round(bytes_in_sum / bytes_out_sum, 2) if bytes_out_sum > 0 else None

    return ScenarioResult(
        group=group,
        name=name,
        codec=codec,
        level=level,
        chunk_size=chunk_size,
        concurrency=concurrency,
        total_mib=round(total_bytes / MIB, 2),
        consumer_delay_ms=consumer_delay_ms,
        wall_s=round(wall_s, 3),
        input_mb_s=round((bytes_in_sum / MIB) / wall_s, 2),
        output_mb_s=round((bytes_out_sum / MIB) / wall_s, 2),
        compression_ratio=ratio,
        compression_s=round(compression_s_sum, 4),
        latency_p50_ms=_percentile(all_latencies, 50.0),
        latency_p95_ms=_percentile(all_latencies, 95.0),
        latency_p99_ms=_percentile(all_latencies, 99.0),
        peak_rss_mib=round(peak_rss_mib, 2),
        max_queue_bytes=max_q_bytes,
        max_queue_items=max_q_items,
        backpressure_events=bp_events,
        cpu_percent=cpu_percent,
    )


async def run_suite(suite: str, output_path: Path) -> dict[str, Any]:
    is_full = suite == "full"
    base_mib = 32.0 if is_full else 8.0
    slow_mib = 8.0 if is_full else 2.0
    mem_sizes = [16.0, 64.0, 128.0] if is_full else [8.0, 32.0, 64.0]

    scenarios: list[ScenarioResult] = []

    # Main server for scenarios 1-4
    server = ServerProcess()
    await server.start()
    try:
        # Warmup stream
        await _run_single_stream(
            server.base_url,
            total_bytes=1 * MIB,
            chunk_size=65_536,
            codec="zstd",
            level=3,
        )

        # 1. Codecs & levels
        for codec, level in [("none", None), ("zstd", 1), ("zstd", 3), ("zstd", 6)]:
            label = codec if level is None else f"{codec}-L{level}"
            res = await _run_scenario(
                server,
                group="codecs",
                name=label,
                codec=codec,
                level=level,
                chunk_size=65_536,
                concurrency=1,
                per_stream_mib=base_mib,
            )
            scenarios.append(res)
            print(f"[codecs] {label}: {res.input_mb_s} MiB/s, ratio={res.compression_ratio}x")

        # 2. Chunk sizes
        for cs in [16_384, 65_536, 262_144]:
            label = f"{cs // 1024}KiB"
            res = await _run_scenario(
                server,
                group="chunk_sizes",
                name=label,
                codec="zstd",
                level=3,
                chunk_size=cs,
                concurrency=1,
                per_stream_mib=base_mib,
            )
            scenarios.append(res)
            print(f"[chunk_sizes] {label}: {res.input_mb_s} MiB/s, p95={res.latency_p95_ms} ms")

        # 3. Concurrency
        for conc in [1, 4]:
            label = f"{conc}x-streams"
            res = await _run_scenario(
                server,
                group="concurrency",
                name=label,
                codec="zstd",
                level=3,
                chunk_size=65_536,
                concurrency=conc,
                per_stream_mib=base_mib / conc if conc > 1 else base_mib,
            )
            scenarios.append(res)
            print(f"[concurrency] {label}: {res.input_mb_s} MiB/s, cpu={res.cpu_percent}%")
    finally:
        await server.stop()

    # 4. Fast vs slow consumer with tight buffer budget to exercise backpressure
    bp_server = ServerProcess(
        {
            "PIPEWIRE_BUFFER_MAX_ITEMS": "4",
            "PIPEWIRE_BUFFER_MAX_BYTES": "262144",
            "PIPEWIRE_GLOBAL_BUFFER_BYTES": "524288",
        }
    )
    await bp_server.start()
    try:
        for label, delay_ms in [("fast-consumer", 0.0), ("slow-consumer-5ms", 5.0)]:
            res = await _run_scenario(
                bp_server,
                group="slow_consumer",
                name=label,
                codec="none",
                level=None,
                chunk_size=65_536,
                concurrency=1,
                per_stream_mib=slow_mib,
                consumer_delay_ms=delay_ms,
            )
            scenarios.append(res)
            print(
                f"[slow_consumer] {label}: {res.input_mb_s} MiB/s, "
                f"bp_events={res.backpressure_events}, rss={res.peak_rss_mib} MiB"
            )
    finally:
        await bp_server.stop()

    # 5. Memory scaling with 2 MiB global buffer budget
    mem_server = ServerProcess(
        {
            "PIPEWIRE_BUFFER_MAX_ITEMS": "16",
            "PIPEWIRE_BUFFER_MAX_BYTES": "1048576",
            "PIPEWIRE_GLOBAL_BUFFER_BYTES": "2097152",
        }
    )
    await mem_server.start()
    try:
        for size_mib in mem_sizes:
            label = f"{int(size_mib)}MiB"
            res = await _run_scenario(
                mem_server,
                group="memory_scaling",
                name=label,
                codec="zstd",
                level=3,
                chunk_size=65_536,
                concurrency=1,
                per_stream_mib=size_mib,
            )
            scenarios.append(res)
            print(
                f"[memory_scaling] {label}: peak_rss={res.peak_rss_mib} MiB, "
                f"max_q={res.max_queue_bytes} B"
            )
    finally:
        await mem_server.stop()

    report: dict[str, Any] = {
        "metadata": {
            "suite": suite,
            "timestamp_utc": dt.datetime.now(dt.UTC).isoformat(),
            "git_rev": _git_revision(),
            "os": f"{platform.system()} {platform.release()} ({platform.machine()})",
            "cpu_count": os.cpu_count(),
            "python_version": platform.python_version(),
            "command": f"uv run python -m bench.run --suite {suite}",
            "runs_per_scenario": 1,
        },
        "scenarios": [asdict(s) for s in scenarios],
    }

    def _write() -> None:
        output_path.parent.mkdir(parents=True, exist_ok=True)
        output_path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")

    await asyncio.to_thread(_write)
    print(f"\nWrote benchmark results to {output_path}")
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description="Run PipeWire streaming benchmarks.")
    parser.add_argument(
        "--suite",
        choices=["quick", "full"],
        default="quick",
        help="Benchmark suite size (default: quick)",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("bench/results/latest.json"),
        help="Output JSON path (default: bench/results/latest.json)",
    )
    args = parser.parse_args()
    asyncio.run(run_suite(args.suite, args.output))


if __name__ == "__main__":
    main()
