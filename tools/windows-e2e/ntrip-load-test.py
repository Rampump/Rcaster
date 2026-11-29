#!/usr/bin/env python3
"""Hold many authenticated NTRIP subscriptions and record the result."""

from __future__ import annotations

import argparse
import asyncio
import base64
import ipaddress
import json
import time
from collections import Counter
from pathlib import Path


def source_address(target: dict[str, object], index: int) -> tuple[str, int] | None:
    base = target.get("source_ip_base")
    if not base:
        return None
    span = max(1, int(target.get("source_ip_span", 1)))
    return (str(ipaddress.ip_address(str(base)) + index % span), 0)


async def preflight(target: dict[str, object], timeout_s: float) -> dict[str, object]:
    attempts = 0
    last_response = ""
    while attempts < 60:
        attempts += 1
        writer = None
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(
                    str(target["host"]),
                    int(target["port"]),
                    local_addr=source_address(target, 0),
                ),
                timeout=timeout_s,
            )
            token = base64.b64encode(
                f"{target['username']}:{target['password']}".encode()
            ).decode()
            request = (
                f"GET /{target['mountpoint']} HTTP/1.0\r\n"
                "User-Agent: NTRIP RcasterCapacityProbe\r\n"
                f"Authorization: Basic {token}\r\n\r\n"
            ).encode()
            writer.write(request)
            await writer.drain()
            header = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout=timeout_s)
            last_response = header.split(b"\r\n", 1)[0].decode("latin-1", errors="replace")
            if last_response.startswith(("ICY 200 OK", "HTTP/1.1 200", "HTTP/1.0 200")):
                return {"ok": True, "attempts": attempts, "response": last_response}
        except Exception as error:
            last_response = f"{type(error).__name__}: {error}"
        finally:
            if writer is not None:
                writer.close()
                try:
                    await writer.wait_closed()
                except Exception:
                    pass
        await asyncio.sleep(1)
    return {"ok": False, "attempts": attempts, "response": last_response}


async def worker(
    index: int,
    target: dict[str, object],
    started_at: float,
    stop: asyncio.Event,
    counters: dict[str, object],
) -> None:
    delay = (
        float(target["ramp_seconds"])
        * index
        / max(1, int(target["connections"]))
    )
    if delay > 0:
        await asyncio.sleep(delay)
    if stop.is_set():
        return

    writer = None
    connected = False
    attempts = 0
    first_response = ""
    try:
        while attempts < 10 and not connected:
            attempts += 1
            try:
                reader, writer = await asyncio.wait_for(
                    asyncio.open_connection(
                        str(target["host"]),
                        int(target["port"]),
                        local_addr=source_address(target, index),
                    ),
                    timeout=float(target["connect_timeout"]),
                )
                token = base64.b64encode(
                    f"{target['username']}:{target['password']}".encode()
                ).decode()
                request = (
                    f"GET /{target['mountpoint']} HTTP/1.0\r\n"
                    "User-Agent: NTRIP RcasterCapacityProbe\r\n"
                    f"Authorization: Basic {token}\r\n\r\n"
                ).encode()
                writer.write(request)
                await writer.drain()
                header = await asyncio.wait_for(
                    reader.readuntil(b"\r\n\r\n"),
                    timeout=float(target["header_timeout"]),
                )
                first_response = header.split(b"\r\n", 1)[0].decode(
                    "latin-1", errors="replace"
                )
                connected = first_response.startswith(
                    ("ICY 200 OK", "HTTP/1.1 200", "HTTP/1.0 200")
                )
                if connected:
                    break
            except Exception as error:
                first_response = f"{type(error).__name__}: {error}"
            if writer is not None:
                writer.close()
                await writer.wait_closed()
                writer = None
            await asyncio.sleep(0.25)

        counters["started"] += 1
        counters["responses"][first_response or "NO_RESPONSE"] += 1
        if not connected:
            counters["rejected"] += 1
            counters["rejected_details"].append(
                {"index": index, "attempts": attempts, "response": first_response}
            )
            return

        counters["accepted"] += 1
        counters["active"] += 1
        while not stop.is_set():
            try:
                data = await asyncio.wait_for(reader.read(65536), timeout=1.0)
            except asyncio.TimeoutError:
                continue
            if not data:
                counters["closed_early"] += 1
                break
            counters["bytes"] += len(data)
    except Exception as error:
        counters["failed"] += 1
        counters["error_details"].append(
            {"index": index, "attempts": attempts, "error": f"{type(error).__name__}: {error}"}
        )
    finally:
        if connected:
            counters["active"] -= 1
        if writer is not None:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass


def snapshot(
    target: dict[str, object], elapsed_s: float, counters: dict[str, object]
) -> dict[str, object]:
    return {
        "elapsed_s": round(elapsed_s, 3),
        "endpoint": f"{target['host']}:{target['port']}/{target['mountpoint']}",
        "target_connections": target["connections"],
        "started": counters["started"],
        "accepted": counters["accepted"],
        "rejected": counters["rejected"],
        "failed": counters["failed"],
        "active": counters["active"],
        "closed_early": counters["closed_early"],
        "bytes": counters["bytes"],
        "responses": dict(counters["responses"]),
    }


async def run(args: argparse.Namespace) -> int:
    target_items = json.loads(Path(args.targets_file).read_text(encoding="utf-8"))
    match = next(
        (item for item in target_items if item.get("name") == args.target_name), None
    )
    if match is None:
        raise SystemExit(f"target {args.target_name!r} not found")
    target = dict(match)
    target.update(
        {
            "connections": args.connections,
            "ramp_seconds": args.ramp_seconds,
            "connect_timeout": args.connect_timeout,
            "header_timeout": args.header_timeout,
            "source_ip_base": args.source_ip_base,
            "source_ip_span": args.source_ip_span,
        }
    )
    if args.mountpoint:
        target["mountpoint"] = args.mountpoint

    output_path = Path(args.output)
    status_path = Path(args.status)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    preflight_result = await preflight(target, args.header_timeout)
    if not preflight_result["ok"]:
        result = {
            "pass": False,
            "phase": "preflight",
            "preflight": preflight_result,
            "target": f"{target['host']}:{target['port']}/{target['mountpoint']}",
        }
        output_path.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 2

    counters: dict[str, object] = {
        "started": 0,
        "accepted": 0,
        "rejected": 0,
        "failed": 0,
        "active": 0,
        "closed_early": 0,
        "bytes": 0,
        "responses": Counter(),
        "rejected_details": [],
        "error_details": [],
    }
    stop = asyncio.Event()
    started_at = time.monotonic()
    tasks = [
        asyncio.create_task(worker(index, target, started_at, stop, counters))
        for index in range(args.connections)
    ]
    snapshots = []
    next_snapshot = started_at
    test_end = started_at + args.ramp_seconds + args.hold_seconds
    while time.monotonic() < test_end:
        await asyncio.sleep(min(1.0, max(0.05, test_end - time.monotonic())))
        now = time.monotonic()
        if now >= next_snapshot:
            state = snapshot(target, now - started_at, counters)
            snapshots.append(state)
            status_path.write_text(
                json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8"
            )
            next_snapshot = now + 2.0

    stop.set()
    try:
        await asyncio.wait_for(asyncio.gather(*tasks), timeout=5)
    except asyncio.TimeoutError:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    final = snapshot(target, time.monotonic() - started_at, counters)
    passed = final["accepted"] >= args.expected_accepted
    result = {
        "pass": passed,
        "preflight": preflight_result,
        "final": final,
        "expected_accepted_min": args.expected_accepted,
        "snapshots": snapshots,
        "rejected_details": counters["rejected_details"][:50],
        "error_details": counters["error_details"][:50],
    }
    output_path.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    status_path.write_text(json.dumps(final, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0 if passed else 1


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--targets-file", required=True)
    parser.add_argument("--target-name", required=True)
    parser.add_argument("--mountpoint")
    parser.add_argument("--connections", type=int, default=1000)
    parser.add_argument("--ramp-seconds", type=float, default=10.0)
    parser.add_argument("--hold-seconds", type=float, default=60.0)
    parser.add_argument("--connect-timeout", type=float, default=10.0)
    parser.add_argument("--header-timeout", type=float, default=15.0)
    parser.add_argument("--source-ip-base")
    parser.add_argument("--source-ip-span", type=int, default=1)
    parser.add_argument("--expected-accepted", type=int, default=1)
    parser.add_argument("--output", required=True)
    parser.add_argument("--status", required=True)
    args = parser.parse_args()
    return asyncio.run(run(args))


if __name__ == "__main__":
    raise SystemExit(main())
