#!/usr/bin/env python3
"""Pull NTRIP streams through selected node endpoints and record byte counts."""

from __future__ import annotations

import argparse
import base64
import json
import socket
import time
from pathlib import Path


def pull(item: dict[str, object], seconds: float) -> dict[str, object]:
    name = str(item["name"])
    host = str(item["host"])
    port = int(item["port"])
    mountpoint = str(item["mountpoint"])
    username = str(item["username"])
    password = str(item["password"])
    result: dict[str, object] = {
        "name": name,
        "endpoint": f"{host}:{port}/{mountpoint}",
        "bytes": 0,
        "response": "",
        "error": "",
    }
    sock: socket.socket | None = None
    try:
        sock = socket.create_connection((host, port), timeout=8)
        sock.settimeout(8)
        token = base64.b64encode(f"{username}:{password}".encode()).decode()
        request = (
            f"GET /{mountpoint} HTTP/1.0\r\n"
            "User-Agent: NTRIP RCasterPullProbe\r\n"
            f"Authorization: Basic {token}\r\n"
            "\r\n"
        ).encode()
        sock.sendall(request)
        deadline = time.monotonic() + seconds
        response = b""
        while time.monotonic() < deadline:
            try:
                data = sock.recv(8192)
            except socket.timeout:
                continue
            if not data:
                break
            if not response:
                response = data[:512]
            if response.startswith(b"ICY 200 OK"):
                body = data[len(b"ICY 200 OK\r\n\r\n") :] if len(data) > 14 else b""
                result["bytes"] = int(result["bytes"]) + len(body)
            elif response.startswith(b"HTTP/"):
                marker = b"\r\n\r\n"
                body = data.split(marker, 1)[1] if marker in data else b""
                result["bytes"] = int(result["bytes"]) + len(body)
        result["response"] = response.decode("latin-1", errors="replace")
    except Exception as error:
        result["error"] = f"{type(error).__name__}: {error}"
    finally:
        if sock is not None:
            sock.close()
    return result


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--targets", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--seconds", type=float, default=8.0)
    args = parser.parse_args()

    targets = json.loads(Path(args.targets).read_text(encoding="utf-8"))
    results = [pull(item, args.seconds) for item in targets]
    Path(args.output).write_text(
        json.dumps({"targets": results}, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    print(json.dumps({"targets": results}, ensure_ascii=False, indent=2))
    return 0 if all(not item["error"] and int(item["bytes"]) > 0 for item in results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
