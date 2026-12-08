#!/usr/bin/env python3
"""Regression gate for logout after a refreshed authenticated page."""

from __future__ import annotations

import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from playwright.sync_api import sync_playwright


ROOT = Path(__file__).resolve().parents[2]
OUTPUT = ROOT / "tools/web-e2e/runs" / datetime.now().strftime("%Y%m%d-%H%M%S")


def wait_until(page, expression: str, timeout_s: float = 10.0) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if page.evaluate(expression):
            return
        time.sleep(0.1)
    raise RuntimeError(f"timed out waiting for {expression}")


def main() -> int:
    url = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1/"
    username = os.environ.get("RCASTER_ADMIN_USER", "admin")
    password = os.environ.get("RCASTER_ADMIN_PASSWORD", "admin123")
    OUTPUT.mkdir(parents=True, exist_ok=True)
    result = {"url": url, "pass": False}
    try:
        with sync_playwright() as playwright:
            browser = playwright.chromium.launch(headless=True)
            page = browser.new_page(viewport={"width": 1440, "height": 900})
            page.goto(url, wait_until="networkidle")
            page.locator("#portal-language").select_option("zh-CN")
            page.get_by_role("button", name="登录").click()
            page.locator("#username").fill(username)
            page.locator("#password").fill(password)
            page.get_by_role("button", name="登录", exact=True).last.click()
            wait_until(page, "document.getElementById('portal-logout-button').hidden===false")

            page.reload(wait_until="domcontentloaded")
            wait_until(page, "document.getElementById('portal-logout-button').hidden===false")
            page.get_by_role("button", name="退出").click()
            wait_until(page, "document.getElementById('portal-login-button').hidden===false")

            page.reload(wait_until="domcontentloaded")
            wait_until(page, "signedIn===false")
            result["after_reload"] = page.evaluate(
                "({signedIn,loginVisible:!document.getElementById('portal-login-button').hidden,"
                "logoutHidden:document.getElementById('portal-logout-button').hidden,"
                "session:document.getElementById('session-status').textContent})"
            )
            if (
                result["after_reload"]["signedIn"]
                or not result["after_reload"]["loginVisible"]
                or not result["after_reload"]["logoutHidden"]
            ):
                raise RuntimeError(f"logout did not persist: {result['after_reload']}")
            page.screenshot(path=str(OUTPUT / "logged-out.png"), full_page=True)
            browser.close()
        result["pass"] = True
    except Exception as error:
        result["error"] = f"{type(error).__name__}: {error}"
    finally:
        result["finished_at"] = datetime.now(timezone.utc).isoformat()
        (OUTPUT / "result.json").write_text(
            json.dumps(result, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
    print(json.dumps({"output": str(OUTPUT), **result}, ensure_ascii=False, indent=2))
    return 0 if result["pass"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
