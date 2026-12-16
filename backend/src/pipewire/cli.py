"""Simple CLI for PipeWire (produce, consume, inspect)."""

from __future__ import annotations

import argparse
import asyncio
import json
from pathlib import Path

from pipewire.client import PipeWireClient


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="pipewire", description="PipeWire streaming CLI")
    parser.add_argument(
        "--url",
        default="http://127.0.0.1:8000",
        help="PipeWire server base URL (default: http://127.0.0.1:8000)",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_prod = sub.add_parser("produce", help="Stream a file to a PipeWire stream")
    p_prod.add_argument("--stream-id", required=True)
    p_prod.add_argument("--token", required=True)
    p_prod.add_argument("--input", required=True, type=Path)

    p_cons = sub.add_parser("consume", help="Consume a PipeWire stream to a file")
    p_cons.add_argument("--stream-id", required=True)
    p_cons.add_argument("--token", required=True)
    p_cons.add_argument("--output", required=True, type=Path)

    p_insp = sub.add_parser("inspect", help="Inspect a stream or list all streams")
    p_insp.add_argument("--stream-id", default=None)

    return parser


async def _run(args: argparse.Namespace) -> int:
    async with PipeWireClient(args.url) as client:
        if args.command == "produce":
            result = await client.produce(args.stream_id, args.token, args.input)
            print(json.dumps(result, indent=2))
            return 0
        if args.command == "consume":
            written = await client.consume_to_file(args.stream_id, args.token, args.output)
            print(json.dumps({"stream_id": args.stream_id, "bytes_written": written}, indent=2))
            return 0
        if args.command == "inspect":
            if args.stream_id:
                info = await client.get_stream(args.stream_id)
                print(json.dumps(info, indent=2))
            else:
                streams = await client.list_streams()
                print(json.dumps(streams, indent=2))
            return 0
    return 1


def main(argv: list[str] | None = None) -> None:
    parser = _build_parser()
    args = parser.parse_args(argv)
    raise SystemExit(asyncio.run(_run(args)))
