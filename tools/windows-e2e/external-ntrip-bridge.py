#!/usr/bin/env python3
"""Bridge external NTRIP mountpoints into RCaster source mountpoints."""

from __future__ import annotations

import argparse
import base64
import json
import socket
import threading
import time
from pathlib import Path


def recv_headers(sock: socket.socket, timeout_s: float = 10.0) -> tuple[bytes, bytes]:
    deadline = time.monotonic() + timeout_s
    data = b""
    while b"\r\n\r\n" not in data:
        if time.monotonic() >= deadline:
            raise TimeoutError("NTRIP response header timeout")
        chunk = sock.recv(4096)
        if not chunk:
            raise ConnectionError("NTRIP peer closed before response headers")
        data += chunk
    headers, body = data.split(b"\r\n\r\n", 1)
    return headers + b"\r\n\r\n", body


def bridge_worker(spec: dict[str, object], stop: threading.Event, stats: dict) -> None:
    name = str(spec["name"])
    upstream = spec["upstream"]
    downstream = spec["downstream"]
    upstream_auth = base64.b64encode(
        f"{upstream['username']}:{upstream['password']}".encode()
    ).decode()
    upstream_request = (
        f"GET /{upstream['mountpoint']} HTTP/1.0\r\n"
        f"Host: {upstream['host']}\r\n"
        "User-Agent: NTRIP RCasterExternalBridge/1.0\r\n"
        "Ntrip-Version: Ntrip/2.0\r\n"
        f"Authorization: Basic {upstream_auth}\r\n"
        "\r\n"
    ).encode()
    downstream_request = (
        f"SOURCE {downstream['password']} /{downstream['mountpoint']}\r\n"
        f"Source-Agent: NTRIP RCasterExternalBridge/{name}\r\n"
        "\r\n"
    ).encode()

    while not stop.is_set():
        current = stats[name]
        upstream_sock: socket.socket | None = None
        downstream_sock: socket.socket | None = None
        try:
            upstream_sock = socket.create_connection(
                (str(upstream["host"]), int(upstream["port"])), timeout=10
            )
            upstream_sock.settimeout(10)
            upstream_sock.sendall(upstream_request)
            upstream_headers, initial_body = recv_headers(upstream_sock)
            if not (
                upstream_headers.startswith(b"ICY 200 OK")
                or upstream_headers.startswith(b"HTTP/1.1 200")
                or upstream_headers.startswith(b"HTTP/1.0 200")
            ):
                raise RuntimeError(
                    upstream_headers.decode("latin-1", errors="replace")
                )

            downstream_sock = socket.create_connection(
                (str(downstream["host"]), int(downstream["port"])), timeout=10
            )
            downstream_sock.settimeout(10)
            downstream_sock.sendall(downstream_request)
            downstream_headers, initial_downstream_body = recv_headers(downstream_sock)
            if not downstream_headers.startswith(b"ICY 200 OK"):
                raise RuntimeError(
                    downstream_headers.decode("latin-1", errors="replace")
                )
            if initial_downstream_body:
                raise RuntimeError("unexpected data in downstream source response")

            current["connected"] = True
            current["last_error"] = ""
            current["connected_at"] = time.strftime("%Y-%m-%dT%H:%M:%S%z")
            if initial_body:
                downstream_sock.sendall(initial_body)
                current["bytes"] += len(initial_body)

            upstream_sock.settimeout(20)
            while not stop.is_set():
                data = upstream_sock.recv(16384)
                if not data:
                    raise ConnectionError("upstream stream ended")
                downstream_sock.sendall(data)
                current["bytes"] += len(data)
                current["updated_at"] = time.strftime("%Y-%m-%dT%H:%M:%S%z")
        except Exception as error:
            current["connected"] = False
            current["last_error"] = f"{type(error).__name__}: {error}"
        finally:
            current["connected"] = False
            for sock in (downstream_sock, upstream_sock):
                if sock is not None:
                    try:
                        sock.close()
                    except Exception:
                        pass
        stop.wait(3)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True)
    parser.add_argument("--status", required=True)
    parser.add_argument("--duration", type=float, default=600.0)
    args = parser.parse_args()

    specs = json.loads(Path(args.config).read_text(encoding="utf-8"))
    stats = {
        str(spec["name"]): {
            "connected": False,
            "bytes": 0,
            "last_error": "",
            "connected_at": None,
            "updated_at": None,
        }
        for spec in specs
    }
    stop = threading.Event()
    threads = [
        threading.Thread(
            target=bridge_worker,
            args=(spec, stop, stats),
            daemon=True,
            name=str(spec["name"]),
        )
        for spec in specs
    ]
    for thread in threads:
        thread.start()

    status_path = Path(args.status)
    deadline = time.monotonic() + args.duration
    try:
        while time.monotonic() < deadline:
            status_path.write_text(
                json.dumps({"bridges": stats}, ensure_ascii=False, indent=2),
                encoding="utf-8",
            )
            time.sleep(2)
    finally:
        stop.set()
        for thread in threads:
            thread.join(timeout=5)
        status_path.write_text(
            json.dumps(
                {"finished": True, "bridges": stats},
                ensure_ascii=False,
                indent=2,
            ),
            encoding="utf-8",
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
