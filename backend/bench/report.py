"""Generate Markdown benchmark tables from a bench/run.py JSON result file."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any


def _fmt(val: Any, suffix: str = "") -> str:
    if val is None:
        return "—"
    return f"{val}{suffix}"


def render_markdown(data: dict[str, Any]) -> str:
    meta = data["metadata"]
    scenarios: list[dict[str, Any]] = data["scenarios"]

    lines: list[str] = [
        "# PipeWire Benchmark Results",
        "",
        "## Environment",
        "",
        f"- **Command:** `{meta.get('command', 'uv run python -m bench.run')}`",
        f"- **Suite:** `{meta.get('suite')}` (single run per scenario)",
        f"- **Date (UTC):** `{meta.get('timestamp_utc')}`",
        f"- **Git revision:** `{meta.get('git_rev')}`",
        f"- **OS / Arch:** `{meta.get('os')}`",
        f"- **CPUs:** `{meta.get('cpu_count')}`",
        f"- **Python:** `{meta.get('python_version')}`",
        "",
    ]

    groups = [
        ("codecs", "1. Codecs & Compression Levels"),
        ("chunk_sizes", "2. Chunk Sizes (zstd level 3)"),
        ("concurrency", "3. Concurrency (zstd level 3)"),
        ("slow_consumer", "4. Fast vs Slow Consumer (Backpressure)"),
        ("memory_scaling", "5. Memory Scaling (2 MiB Global Buffer Budget)"),
    ]

    for group_key, title in groups:
        rows = [s for s in scenarios if s.get("group") == group_key]
        if not rows:
            continue
        lines.append(f"## {title}")
        lines.append("")
        lines.append(
            "| Scenario | Payload (MiB) | In (MiB/s) | Out (MiB/s) | Ratio | "
            "Comp (s) | p50 / p95 / p99 (ms) | Peak RSS (MiB) | Max Q (KiB) | BP Events | CPU % |"
        )
        lines.append(
            "|----------|--------------:|-----------:|------------:|------:|"
            "---------:|---------------------:|---------------:|------------:|----------:|------:|"
        )
        for r in rows:
            lat = (
                f"{_fmt(r['latency_p50_ms'])} / "
                f"{_fmt(r['latency_p95_ms'])} / "
                f"{_fmt(r['latency_p99_ms'])}"
            )
            max_q_kib = round(int(r["max_queue_bytes"]) / 1024.0, 1)
            lines.append(
                f"| `{r['name']}` | {r['total_mib']} | {r['input_mb_s']} | {r['output_mb_s']} | "
                f"{_fmt(r['compression_ratio'], 'x')} | {r['compression_s']} | {lat} | "
                f"{r['peak_rss_mib']} | {max_q_kib} | {r['backpressure_events']} | "
                f"{r['cpu_percent']}% |"
            )
        lines.append("")

    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description="Render PipeWire benchmark JSON as Markdown.")
    parser.add_argument("result_file", type=Path, help="Path to JSON file from bench.run")
    args = parser.parse_args()
    data = json.loads(args.result_file.read_text(encoding="utf-8"))
    print(render_markdown(data))


if __name__ == "__main__":
    main()
