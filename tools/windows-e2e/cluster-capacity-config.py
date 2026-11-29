#!/usr/bin/env python3
"""Temporarily raise one client-IP quota in the shared Caster config."""

from __future__ import annotations

import argparse
import base64
import json
import subprocess
from pathlib import Path


CLUSTER = "production"
CONFIG_KEY = f"/rcaster/{CLUSTER}/config/caster"
BACKUP_PATH = Path("/tmp/rcaster-capacity-config-backup.json")
ENDPOINTS = (
    "https://101.33.212.76:2379,"
    "https://139.199.14.2:2379,"
    "https://134.175.139.223:2379"
)


def etcdctl(*args: str, stdin: str | None = None) -> str:
    command = [
        "etcdctl",
        f"--endpoints={ENDPOINTS}",
        "--cacert=/var/lib/rcaster/pki/trust/trust-bundle.pem",
        "--cert=/var/lib/rcaster/pki/node/CURRENT/node.crt",
        "--key=/var/lib/rcaster/pki/node/CURRENT/node.key",
        *args,
    ]
    result = subprocess.run(
        command,
        input=stdin,
        text=True,
        capture_output=True,
        check=False,
    )
    if result.returncode != 0:
        raise RuntimeError(result.stderr.strip() or result.stdout.strip())
    return result.stdout


def read_config() -> tuple[dict[str, object], int]:
    response = json.loads(etcdctl("get", CONFIG_KEY, "--write-out=json"))
    entries = response.get("kvs", [])
    if len(entries) != 1:
        raise RuntimeError(f"expected one Caster config key, found {len(entries)}")
    entry = entries[0]
    config = json.loads(base64.b64decode(entry["value"]).decode())
    return config, int(entry["mod_revision"])


def write_config(config: dict[str, object], compare_revision: int) -> int:
    generation = int(config["generation"])
    value = json.dumps(config, separators=(",", ":"), ensure_ascii=False)
    archive_key = f"/rcaster/{CLUSTER}/config/revisions/{generation}"
    transaction = (
        f'mod("{CONFIG_KEY}") = "{compare_revision}"\n\n'
        f"put {CONFIG_KEY} {json.dumps(value, ensure_ascii=False)}\n"
        f"put {archive_key} {json.dumps(value, ensure_ascii=False)}\n\n\n"
    )
    output = etcdctl("txn", "-i", stdin=transaction)
    if "SUCCESS" not in output:
        raise RuntimeError(output.strip())
    return generation


def apply_quota(
    client_ips: list[str],
    quota: int,
    max_subscribers: int | None,
    max_subscribers_per_source: int | None,
) -> dict[str, object]:
    config, revision = read_config()
    if not BACKUP_PATH.exists():
        BACKUP_PATH.write_text(
            json.dumps({"config": config, "revision": revision}, separators=(",", ":")),
            encoding="utf-8",
        )
    limits = config.get("session_limits")
    if client_ips or isinstance(limits, dict):
        if not isinstance(limits, dict):
            limits = {
                "default_max_sessions": 3,
                "per_username": {},
                "default_max_ip_sessions": 16,
                "per_ip": {},
            }
        per_ip = limits.get("per_ip")
        if not isinstance(per_ip, dict):
            per_ip = {}
        for client_ip in client_ips:
            per_ip[f"{client_ip}/32"] = quota
        limits["per_ip"] = per_ip
        config["session_limits"] = limits
    if max_subscribers is not None or max_subscribers_per_source is not None:
        config_limits = config.get("limits")
        if not isinstance(config_limits, dict):
            config_limits = {
                "max_sources": 500,
                "max_validating_sources": 64,
                "validation_buffer_max_bytes": 67108864,
                "max_connections": 3000,
                "auth_max_concurrency": 4,
                "accept_rate_per_second": 1000,
                "max_subscribers": 2500,
                "max_subscribers_per_source": 2000,
                "max_source_bitrate_bps": 131072,
            }
        if max_subscribers is not None:
            config_limits["max_subscribers"] = max_subscribers
        if max_subscribers_per_source is not None:
            config_limits["max_subscribers_per_source"] = max_subscribers_per_source
        config["limits"] = config_limits
    config["generation"] = int(config["generation"]) + 1
    generation = write_config(config, revision)
    return {
        "action": "apply",
        "old_generation": int(config["generation"]) - 1,
        "new_generation": generation,
        "client_ips": client_ips,
        "quota": quota,
        "session_limits": limits,
        "max_subscribers": max_subscribers,
        "max_subscribers_per_source": max_subscribers_per_source,
    }


def restore_quota() -> dict[str, object]:
    backup = json.loads(BACKUP_PATH.read_text(encoding="utf-8"))
    current, revision = read_config()
    original = backup["config"]
    current["generation"] = int(current["generation"]) + 1
    if "session_limits" in original:
        current["session_limits"] = original["session_limits"]
    else:
        current.pop("session_limits", None)
    if "limits" in original:
        current["limits"] = original["limits"]
    else:
        current.pop("limits", None)
    generation = write_config(current, revision)
    BACKUP_PATH.unlink()
    return {
        "action": "restore",
        "restored_generation": generation,
        "original_generation": original["generation"],
    }


def clear_test_overrides() -> dict[str, object]:
    current, revision = read_config()
    current["generation"] = int(current["generation"]) + 1
    current.pop("limits", None)
    current.pop("session_limits", None)
    generation = write_config(current, revision)
    return {"action": "clear-test-overrides", "generation": generation}


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=("apply", "restore", "clear-test-overrides"))
    parser.add_argument("--client-ip", action="append", default=[])
    parser.add_argument("--quota", type=int, default=1100)
    parser.add_argument("--max-subscribers", type=int)
    parser.add_argument("--max-subscribers-per-source", type=int)
    args = parser.parse_args()
    if args.action == "apply":
        result = apply_quota(
            args.client_ip,
            args.quota,
            args.max_subscribers,
            args.max_subscribers_per_source,
        )
    elif args.action == "restore":
        result = restore_quota()
    else:
        result = clear_test_overrides()
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
