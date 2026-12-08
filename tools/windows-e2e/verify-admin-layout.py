#!/usr/bin/env python3
"""Verify that wide admin tables stay inside their section scroll regions."""

from __future__ import annotations

import os
import sys
import time
from pathlib import Path

from playwright.sync_api import sync_playwright


def wait_for(page, expression: str, timeout_s: float = 20.0) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if page.evaluate(expression):
            return
        time.sleep(0.1)
    raise RuntimeError(f"timed out waiting for {expression}")


def main() -> int:
    url = sys.argv[1]
    output = Path(sys.argv[2])
    password = os.environ["RCASTER_ADMIN_PASSWORD"]
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(channel="chrome", headless=True)
        page = browser.new_page(viewport={"width": 1100, "height": 800})
        page.goto(url, wait_until="networkidle")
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
        wait_for(page, "document.querySelectorAll('#sources tr').length >= 2")
        metrics = page.evaluate(
            """() => {
              const root = document.documentElement;
              const sections = [...document.querySelectorAll('.page:not([hidden]) > section')]
                .map(section => ({
                  clientWidth: section.clientWidth,
                  scrollWidth: section.scrollWidth,
                  overflowX: getComputedStyle(section).overflowX
                }));
              return {
                viewport: root.clientWidth,
                documentScrollWidth: root.scrollWidth,
                sections
              };
            }"""
        )
        output.parent.mkdir(parents=True, exist_ok=True)
        page.screenshot(path=str(output), full_page=True)
        print(metrics)
        browser.close()
    if metrics["documentScrollWidth"] > metrics["viewport"] + 1:
        raise RuntimeError("admin page still overflows horizontally")
    if not metrics["sections"] or any(
        section["overflowX"] not in ("auto", "scroll")
        for section in metrics["sections"]
    ):
        raise RuntimeError("admin sections do not own horizontal scrolling")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
