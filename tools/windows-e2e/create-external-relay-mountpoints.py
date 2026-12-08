#!/usr/bin/env python3
"""Create the two external-caster bridge mountpoints through node UIs."""

from __future__ import annotations

import os
import time
from pathlib import Path

from playwright.sync_api import Page, sync_playwright


ROOT = Path(__file__).resolve().parents[2]
OUTPUT = ROOT / "docs" / "deployment-evidence" / "2026-11-29"
PASSWORD = os.environ["RCASTER_ADMIN_PASSWORD"]

STEPS = [
    {
        "name": "core-a",
        "url": "http://127.0.0.1:15758/admin/",
        "mountpoint": "CRTKNET",
        "upload_password": "CrtkBridge20261129",
    },
    {
        "name": "core-b",
        "url": "http://127.0.0.1:25758/admin/",
        "mountpoint": "RTK2GO",
        "upload_password": "Rtk2goBridge20261129",
    },
]


def wait_for(page: Page, expression: str, timeout_s: float = 20.0) -> None:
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
        page.locator("#password").fill(PASSWORD)
        page.locator("#login button").click()
    wait_for(
        page,
        "!document.getElementById('admin-shell').hidden "
        "&& !document.getElementById('account').hidden",
    )


def main() -> int:
    OUTPUT.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(channel="chrome", headless=True)
        page = browser.new_page(viewport={"width": 1440, "height": 1000})
        for step in STEPS:
            login(page, step["url"])
            page.evaluate("location.hash = '#/mountpoints'")
            wait_for(
                page,
                "document.querySelector('.page:not([hidden])')?.dataset.page "
                "=== 'mountpoints'",
            )
            if step["mountpoint"] in page.locator("#mountpoints").inner_text():
                continue

            page.locator("#mount-name").fill(step["mountpoint"])
            page.locator("#mount-owner").fill("")
            page.locator("#mount-password").fill(step["upload_password"])
            page.screenshot(
                path=str(OUTPUT / f"12-{step['name']}-{step['mountpoint']}-ready.png"),
                full_page=True,
            )
            page.locator("#mount-save").click()
            wait_for(
                page,
                f"document.getElementById('mountpoints').textContent"
                f".includes('{step['mountpoint']}')",
            )
            page.screenshot(
                path=str(
                    OUTPUT / f"13-{step['name']}-{step['mountpoint']}-created.png"
                ),
                full_page=True,
            )
        browser.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
