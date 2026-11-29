#!/usr/bin/env python3
"""Fan out a real serial GNSS stream to several NTRIP 1.0 mountpoints."""

from __future__ import annotations

import argparse
import json
import socket
import time
from pathlib import Path

import serial


class Target:
    def __init__(self, item: dict[str, object]) -> None:
        self.name = str(item["name"])
        self.host = str(item["host"])
        self.port = int(item["port"])
        self.mountpoint = str(item["mountpoint"])
        self.password = str(item["password"])
        self.socket: socket.socket | None = None
        self.next_attempt = 0.0
        self.connected = False
        self.bytes_sent = 0
        self.last_error = ""

    def ensure_connected(self) -> None:
        if self.socket is not None:
            return
        now = time.monotonic()
        if now < self.next_attempt:
            return
        self.next_attempt = now + 3.0
        try:
            sock = socket.create_connection((self.host, self.port), timeout=5)
            sock.settimeout(2)
            request = (
                f"SOURCE {self.password} /{self.mountpoint}\r\n"
                f"Source-Agent: NTRIP RCasterField/{self.name}\r\n"
                "\r\n"
            ).encode("ascii")
            sock.sendall(request)
            response = sock.recv(512)
            if not response.startswith(b"ICY 200 OK"):
                raise RuntimeError(f"unexpected response: {response!r}")
            sock.settimeout(1)
            self.socket = sock
            self.connected = True
            self.last_error = ""
        except Exception as error:
            self.connected = False
            self.last_error = f"{type(error).__name__}: {error}"
            try:
                sock.close()
            except Exception:
                pass

    def send(self, data: bytes) -> None:
        self.ensure_connected()
        if self.socket is None:
            return
        try:
            self.socket.sendall(data)
            self.bytes_sent += len(data)
        except Exception as error:
            self.last_error = f"{type(error).__name__}: {error}"
            self.connected = False
            try:
                self.socket.close()
            except Exception:
                pass
            self.socket = None

    def close(self) -> None:
        if self.socket is not None:
            try:
                self.socket.close()
            except Exception:
                pass
        self.socket = None
        self.connected = False

    def status(self) -> dict[str, object]:
        return {
            "name": self.name,
            "endpoint": f"{self.host}:{self.port}/{self.mountpoint}",
            "connected": self.connected,
            "bytes_sent": self.bytes_sent,
            "last_error": self.last_error,
        }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--targets", required=True)
    parser.add_argument("--status", required=True)
    parser.add_argument("--port", default="COM3")
    parser.add_argument("--baud", type=int, default=460800)
    parser.add_argument("--duration", type=float, default=300.0)
    args = parser.parse_args()

    target_data = json.loads(Path(args.targets).read_text(encoding="utf-8"))
    targets = [Target(item) for item in target_data]
    status_path = Path(args.status)
    deadline = time.monotonic() + args.duration
    last_status = 0.0
    total_read = 0

    try:
        with serial.Serial(
            port=args.port,
            baudrate=args.baud,
            bytesize=serial.EIGHTBITS,
            parity=serial.PARITY_NONE,
            stopbits=serial.STOPBITS_ONE,
            timeout=0.25,
        ) as stream:
            while time.monotonic() < deadline:
                data = stream.read(4096)
                if data:
                    total_read += len(data)
                    for target in targets:
                        target.send(data)
                now = time.monotonic()
                if now - last_status >= 2.0:
                    last_status = now
                    status_path.write_text(
                        json.dumps(
                            {
                                "serial": {"port": args.port, "baud": args.baud},
                                "total_serial_bytes": total_read,
                                "targets": [target.status() for target in targets],
                            },
                            ensure_ascii=False,
                            indent=2,
                        ),
                        encoding="utf-8",
                    )
    finally:
        for target in targets:
            target.close()
        status_path.write_text(
            json.dumps(
                {
                    "finished": True,
                    "serial": {"port": args.port, "baud": args.baud},
                    "total_serial_bytes": total_read,
                    "targets": [target.status() for target in targets],
                },
                ensure_ascii=False,
                indent=2,
            ),
            encoding="utf-8",
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
