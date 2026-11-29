#!/usr/bin/env python3
"""Hold raw TCP connections to verify the listener's connection ceiling."""

from __future__ import annotations

import argparse
import asyncio
import json
import re
import time
import urllib.request
from pathlib import Path


def metric(text: str, name: str) -> float:
    match = re.search(rf"(?m)^{re.escape(name)}\s+([^\s]+)", text)
    if match is None:
        return float("nan")
    try:
        return float(match.group(1))
    except ValueError:
        return float("nan")


def read_metrics(url: str) -> str:
    with urllib.request.urlopen(url, timeout=2) as response:
        return response.read().decode()


async def run(args: argparse.Namespace) -> int:
    writers = []
    failures = []

    async def connect(index: int) -> None:
        await asyncio.sleep(index / args.rate)
        try:
            _, writer = await asyncio.wait_for(
                asyncio.open_connection(args.host, args.port),
                timeout=args.connect_timeout,
            )
            writers.append(writer)
        except Exception as error:
            failures.append({"index": index, "error": f"{type(error).__name__}: {error}"})

    started = time.monotonic()
    await asyncio.gather(*(connect(index) for index in range(args.connections)))
    ramp_elapsed = time.monotonic() - started
    samples = []
    for _ in range(args.sample_count):
        try:
            text = read_metrics(args.metrics_url)
            samples.append(
                {
                    "connections": metric(text, "rcaster_connections"),
                    "ready": metric(text, "rcaster_ready"),
                    "subscribers": metric(text, "rcaster_subscribers"),
                    "sessions": metric(text, "rcaster_sessions"),
                }
            )
        except Exception as error:
            samples.append({"error": f"{type(error).__name__}: {error}"})
        await asyncio.sleep(args.sample_interval)

    server_peak = max(
        (sample["connections"] for sample in samples if sample.get("connections") is not None),
        default=float("nan"),
    )
    result = {
        "attempted": args.connections,
        "client_opened": len(writers),
        "client_connect_failures": failures[:50],
        "client_failure_count": len(failures),
        "ramp_elapsed_s": round(ramp_elapsed, 3),
        "server_connection_peak": server_peak,
        "configured_max_connections": args.configured_max,
        "samples": samples,
    }
    result["pass"] = (
        len(failures) == 0
        and server_peak <= args.configured_max
        and server_peak >= args.configured_max * 0.95
    )

    for writer in writers:
        writer.close()
    await asyncio.gather(
        *(writer.wait_closed() for writer in writers), return_exceptions=True
    )
    Path(args.output).write_text(
        json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0 if result["pass"] else 1


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=2101)
    parser.add_argument("--metrics-url", default="http://127.0.0.1:9100/metrics")
    parser.add_argument("--connections", type=int, default=3100)
    parser.add_argument("--rate", type=float, default=500.0)
    parser.add_argument("--connect-timeout", type=float, default=5.0)
    parser.add_argument("--sample-count", type=int, default=12)
    parser.add_argument("--sample-interval", type=float, default=0.25)
    parser.add_argument("--configured-max", type=int, default=3000)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    return asyncio.run(run(args))


if __name__ == "__main__":
    raise SystemExit(main())
