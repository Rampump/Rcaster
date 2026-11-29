#!/usr/bin/env python3
"""Temporarily raise one core node's listener and fan-out capacity."""

from __future__ import annotations

import argparse
import json
import os
import stat
import subprocess
import time
import urllib.request
from pathlib import Path


CONFIG_PATH = Path("/etc/rcaster/caster.json")
BACKUP_PATH = Path("/tmp/rcaster-listener-capacity-backup.json")


def read_config() -> tuple[dict[str, object], int, int, int]:
    metadata = CONFIG_PATH.stat()
    return (
        json.loads(CONFIG_PATH.read_text(encoding="utf-8")),
        metadata.st_mode,
        metadata.st_uid,
        metadata.st_gid,
    )


def write_config(config: dict[str, object], mode: int, uid: int, gid: int) -> None:
    temporary = CONFIG_PATH.with_suffix(".json.capacity-tmp")
    with temporary.open("w", encoding="utf-8") as handle:
        json.dump(config, handle, separators=(",", ":"), ensure_ascii=False)
        handle.write("\n")
        handle.flush()
        os.fsync(handle.fileno())
    os.chmod(temporary, stat.S_IMODE(mode))
    os.chown(temporary, uid, gid)
    temporary.replace(CONFIG_PATH)


def restart_and_wait() -> dict[str, object]:
    subprocess.run(["systemctl", "restart", "rcaster"], check=True)
    deadline = time.monotonic() + 120
    last_error = ""
    last_status = None
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(
                "http://127.0.0.1:9100/health/ready", timeout=2
            ) as response:
                last_status = response.status
                response.read()
                if response.status == 200:
                    return {"ready_status": 200, "waited_s": round(120 - (deadline - time.monotonic()), 2)}
        except Exception as error:
            last_error = f"{type(error).__name__}: {error}"
        time.sleep(1)
    raise RuntimeError(f"rcaster did not become ready: {last_status} {last_error}")


def apply(connections: int, subscribers: int, per_source: int) -> dict[str, object]:
    config, mode, uid, gid = read_config()
    if not BACKUP_PATH.exists():
        BACKUP_PATH.write_text(
            json.dumps(
                {"config": config, "mode": mode, "uid": uid, "gid": gid},
                separators=(",", ":"),
            ),
            encoding="utf-8",
        )
    config["max_connections"] = connections
    config["max_subscribers"] = subscribers
    config["max_subscribers_per_source"] = per_source
    write_config(config, mode, uid, gid)
    ready = restart_and_wait()
    return {
        "action": "apply",
        "max_connections": connections,
        "max_subscribers": subscribers,
        "max_subscribers_per_source": per_source,
        **ready,
    }


def restore() -> dict[str, object]:
    backup = json.loads(BACKUP_PATH.read_text(encoding="utf-8"))
    write_config(
        backup["config"],
        int(backup["mode"]),
        int(backup["uid"]),
        int(backup["gid"]),
    )
    ready = restart_and_wait()
    BACKUP_PATH.unlink()
    return {"action": "restore", **ready}


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=("apply", "restore"))
    parser.add_argument("--max-connections", type=int, default=12000)
    parser.add_argument("--max-subscribers", type=int, default=12000)
    parser.add_argument("--max-subscribers-per-source", type=int, default=12000)
    args = parser.parse_args()
    if args.action == "apply":
        result = apply(
            args.max_connections,
            args.max_subscribers,
            args.max_subscribers_per_source,
        )
    else:
        result = restore()
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
