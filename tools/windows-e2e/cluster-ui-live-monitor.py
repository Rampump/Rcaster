#!/usr/bin/env python3
"""Open local and cross-node NTRIP sources through each node's web UI."""

from __future__ import annotations

import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path

from playwright.sync_api import Page, sync_playwright


ROOT = Path(__file__).resolve().parents[2]
OUTPUT = ROOT / "docs" / "deployment-evidence" / "2026-11-29"
ADMIN_PASSWORD = os.environ["RCASTER_ADMIN_PASSWORD"]
LOCAL_ONLY = os.environ.get("RCASTER_LOCAL_ONLY") == "1"

NODES = [
    {
        "name": "core-a",
        "url": "http://127.0.0.1:15758/admin/",
        "local": "MPCOREA",
        "remote": "MPCOREB",
    },
    {
        "name": "core-b",
        "url": "http://127.0.0.1:25758/admin/",
        "local": "MPCOREB",
        "remote": "MPCOREC",
    },
    {
        "name": "core-c",
        "url": "http://127.0.0.1:35758/admin/",
        "local": "MPCOREC",
        "remote": "MPEDGE01",
    },
    {
        "name": "edge-01",
        "url": "http://127.0.0.1:45758/admin/",
        "local": "MPEDGE01",
        "remote": "MPCOREA",
    },
    {
        "name": "edge-win",
        "url": "http://127.0.0.1:5758/admin/",
        "local": "MPEDGEWIN",
        "remote": "MPCOREB",
    },
]


def wait_for(page: Page, expression: str, timeout_s: float = 30.0) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if page.evaluate(expression):
            return
        time.sleep(0.1)
    raise RuntimeError(f"timed out waiting for {expression}")


def login(page: Page, url: str) -> None:
    page.goto(url, wait_until="networkidle")
    if page.locator("#account").is_hidden():
        page.locator("#username").fill("admin")
        page.locator("#password").fill(ADMIN_PASSWORD)
        page.locator("#login button").click()
    wait_for(
        page,
        "!document.getElementById('admin-shell').hidden "
        "&& !document.getElementById('account').hidden",
    )


def open_sources(page: Page) -> None:
    page.evaluate("location.hash = '#/sources'")
    wait_for(
        page,
        "document.querySelector('.page:not([hidden])')?.dataset.page === 'sources'",
    )
    wait_for(page, "document.querySelectorAll('#sources tr').length >= 5")


def live_monitor(page: Page, mountpoint: str) -> None:
    row = page.locator("#sources tr", has_text=mountpoint)
    if row.count() != 1:
        raise RuntimeError(f"expected one source row for {mountpoint}")
    row.locator("td:last-child button").first.click()
    wait_for(
        page,
        "document.getElementById('source-health').classList.contains('sat-monitor') "
        "&& document.querySelectorAll('#source-health .signal-bar').length > 0",
    )
    wait_for(
        page,
        f"document.getElementById('status').textContent.includes('{mountpoint}')",
    )


def screenshot(page: Page, name: str) -> str:
    path = OUTPUT / f"{name}.png"
    page.screenshot(path=str(path), full_page=True)
    return str(path)


def main() -> int:
    OUTPUT.mkdir(parents=True, exist_ok=True)
    evidence: list[dict[str, str]] = []
    try:
        with sync_playwright() as playwright:
            browser = playwright.chromium.launch(headless=True)
            context = browser.new_context(viewport={"width": 1440, "height": 1000})
            page = context.new_page()
            for node in NODES:
                login(page, node["url"])
                open_sources(page)
                live_monitor(page, node["local"])
                evidence.append(
                    {
                        "step": (
                            f"{node['name']} 从本节点实时读取 {node['local']} 的 RTCM"
                        ),
                        "screenshot": screenshot(
                            page, f"07-{node['name']}-local-{node['local']}"
                        ),
                    }
                )

                if not LOCAL_ONLY:
                    live_monitor(page, node["remote"])
                    evidence.append(
                        {
                            "step": (
                                f"{node['name']} 通过 Relay 实时读取 "
                                f"{node['remote']} 的 RTCM"
                            ),
                            "screenshot": screenshot(
                                page, f"08-{node['name']}-relay-{node['remote']}"
                            ),
                        }
                    )
            context.close()
            browser.close()
    except Exception as error:
        result = {
            "pass": False,
            "error": f"{type(error).__name__}: {error}",
            "evidence": evidence,
            "finished_at": datetime.now(timezone.utc).isoformat(),
        }
    else:
        result = {
            "pass": True,
            "local_only": LOCAL_ONLY,
            "evidence": evidence,
            "finished_at": datetime.now(timezone.utc).isoformat(),
        }

    (OUTPUT / "live-monitor-result.json").write_text(
        json.dumps(result, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0 if result["pass"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
