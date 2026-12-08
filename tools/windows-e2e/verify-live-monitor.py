#!/usr/bin/env python3
"""Verify one administrator portal route and capture the live satellite view."""

from __future__ import annotations

import argparse
import os
import time
from pathlib import Path

from playwright.sync_api import sync_playwright


def wait_for(page, expression: str, timeout_s: float = 30.0) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if page.evaluate(expression):
            return
        time.sleep(0.1)
    raise RuntimeError(f"timed out waiting for {expression}")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", required=True)
    parser.add_argument("--mountpoint", required=True)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    password = os.environ["RCASTER_ADMIN_PASSWORD"]

    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(channel="chrome", headless=True)
        page = browser.new_page(viewport={"width": 1920, "height": 1080})
        page.goto(args.url, wait_until="networkidle")
        if page.locator("#account").is_hidden():
            page.locator("#username").fill("admin")
            page.locator("#password").fill(password)
            page.locator("#login button").click()
        wait_for(
            page,
            "!document.getElementById('admin-shell').hidden "
            "&& !document.getElementById('account').hidden",
        )
        page.evaluate("location.hash = '#/sources'")
        wait_for(
            page,
            "document.querySelector('.page:not([hidden])')?.dataset.page === 'sources'",
        )
        try:
            wait_for(page, "document.querySelectorAll('#sources tr').length >= 2")
        except Exception:
            output = Path(args.output).with_name(
                Path(args.output).stem + "-debug.png"
            )
            page.screenshot(path=str(output), full_page=True)
            print(page.locator("body").inner_text())
            raise
        row = page.locator("#sources tr", has_text=args.mountpoint)
        if row.count() != 1:
            raise RuntimeError(f"expected one row for {args.mountpoint}")
        row.locator("td:last-child button").first.click()
        wait_for(
            page,
            "document.getElementById('source-health').classList.contains('sat-monitor') "
            "&& document.querySelectorAll('#source-health .signal-bar').length > 0",
        )
        page.evaluate(
            "document.querySelector('.page:not([hidden]) > section').scrollLeft = 0"
        )
        output = Path(args.output)
        output.parent.mkdir(parents=True, exist_ok=True)
        page.screenshot(path=str(output), full_page=True)
        print(output)
        browser.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
