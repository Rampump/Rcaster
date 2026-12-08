#!/usr/bin/env python3
"""Browser gate for account and mountpoint form validation."""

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


def admin_frame(page):
    for frame in page.frames:
        if frame.locator("#user-name").count():
            return frame
    raise RuntimeError("admin form frame not found")


def main() -> int:
    url = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1/"
    admin_user = os.environ.get("RCASTER_ADMIN_USER", "admin")
    admin_password = os.environ.get("RCASTER_ADMIN_PASSWORD", "admin123")
    OUTPUT.mkdir(parents=True, exist_ok=True)
    result = {"url": url, "checks": {}, "pass": False}
    errors: list[str] = []
    try:
        with sync_playwright() as playwright:
            browser = playwright.chromium.launch(headless=True)
            page = browser.new_page(viewport={"width": 1440, "height": 900})
            page.on(
                "console",
                lambda message: errors.append(message.text)
                if message.type == "error"
                else None,
            )
            page.goto(url, wait_until="networkidle")
            page.get_by_role("button", name="登录").click()
            page.locator("#username").fill(admin_user)
            page.locator("#password").fill(admin_password)
            page.get_by_role("button", name="登录", exact=True).last.click()
            page.wait_for_timeout(1200)
            page.locator('a[href="#/admin/accounts"]').click()
            page.wait_for_timeout(1200)
            frame = admin_frame(page)

            result["checks"]["identity_fields"] = {
                "user_id_visible": frame.locator("#user-id").is_visible(),
                "owner_tag": frame.locator("#mount-owner").evaluate(
                    "element=>element.tagName"
                ),
                "advanced_collapsed": not frame.locator(
                    "details.advanced-settings:not(#user-permissions):not(#mount-status)"
                ).evaluate("element=>element.open"),
                "user_permissions_hidden": frame.locator(
                    "#user-permissions"
                ).is_hidden(),
                "mount_status_hidden": frame.locator("#mount-status").is_hidden(),
                "username_help": frame.locator(
                    "[data-admin-i18n='help.username']"
                ).inner_text(),
            }
            if (
                result["checks"]["identity_fields"]["user_id_visible"]
                or result["checks"]["identity_fields"]["owner_tag"] != "INPUT"
                or not result["checks"]["identity_fields"]["advanced_collapsed"]
                or not result["checks"]["identity_fields"]["user_permissions_hidden"]
                or not result["checks"]["identity_fields"]["mount_status_hidden"]
                or "用户名长度" not in result["checks"]["identity_fields"]["username_help"]
            ):
                raise RuntimeError(
                    f"account identity fields failed: {result['checks']['identity_fields']}"
                )
            result["checks"]["localized_help"] = frame.evaluate(
                "(() => {setAdminLocale('en');"
                "const en=document.querySelector('[data-admin-i18n=\"help.username\"]').textContent;"
                "setAdminLocale('zh-CN');"
                "const zh=document.querySelector('[data-admin-i18n=\"help.username\"]').textContent;"
                "return {en,zh};})()"
            )
            if (
                "3–32 characters" not in result["checks"]["localized_help"]["en"]
                or "用户名长度" not in result["checks"]["localized_help"]["zh"]
            ):
                raise RuntimeError(
                    f"localized help failed: {result['checks']['localized_help']}"
                )

            frame.locator("#user-name").fill("numericuser")
            frame.locator("#user-password").fill("123456789012")
            frame.locator("#user-save").click()
            wait_until(
                frame,
                "document.getElementById('users').textContent.includes('numericuser')",
            )
            result["checks"]["numeric_user_password"] = "accepted"

            frame.locator("#user-name").fill("1badname")
            frame.locator("#user-password").fill("V7!mQ2#pL9@xR4")
            frame.locator("#user-save").click()
            result["checks"]["invalid_username"] = frame.evaluate(
                "({invalid:document.getElementById('user-name').getAttribute('aria-invalid'),"
                "message:document.getElementById('user-validation').textContent,"
                "border:getComputedStyle(document.getElementById('user-name')).borderColor})"
            )
            if (
                result["checks"]["invalid_username"]["invalid"] != "true"
                or not result["checks"]["invalid_username"]["message"]
                or result["checks"]["invalid_username"]["border"]
                not in ("rgb(220, 38, 38)", "rgba(220, 38, 38, 1)")
            ):
                raise RuntimeError(
                    f"username validation failed: {result['checks']['invalid_username']}"
                )

            frame.locator("#user-name").fill("fieldrtk9")
            frame.locator("#user-password").fill("V7!mQ2#pL9@xR4")
            frame.locator("#user-save").click()
            wait_until(
                frame,
                "document.getElementById('users').textContent.includes('fieldrtk9')",
            )
            result["checks"]["owner_input"] = frame.locator("#mount-owner").evaluate(
                "element=>({tag:element.tagName,placeholder:element.placeholder})"
            )
            if (
                result["checks"]["owner_input"]["tag"] != "INPUT"
                or "留空默认" not in result["checks"]["owner_input"]["placeholder"]
            ):
                raise RuntimeError(
                    f"owner username input failed: {result['checks']['owner_input']}"
                )
            result["checks"]["created_user_permissions"] = frame.evaluate(
                "(() => {const user=usersCache.find(user=>user.username==='fieldrtk9');"
                "return {enabled:user.enabled,ntrip:user.ntrip_enabled,web:user.web_enabled};})()"
            )
            if result["checks"]["created_user_permissions"] != {
                "enabled": True,
                "ntrip": True,
                "web": True,
            }:
                raise RuntimeError(
                    f"new user defaults failed: {result['checks']['created_user_permissions']}"
                )

            frame.locator("#mount-name").fill("BAD-1")
            frame.locator("#mount-password").fill("U8!nR3#wK6@bT1")
            frame.locator("#mount-save").click()
            result["checks"]["invalid_mountpoint"] = frame.evaluate(
                "({invalid:document.getElementById('mount-name').getAttribute('aria-invalid'),"
                "message:document.getElementById('mount-validation').textContent})"
            )
            if (
                result["checks"]["invalid_mountpoint"]["invalid"] != "true"
                or not result["checks"]["invalid_mountpoint"]["message"]
            ):
                raise RuntimeError(
                    f"mountpoint validation failed: {result['checks']['invalid_mountpoint']}"
                )

            frame.locator("#mount-name").fill("BASE01")
            frame.locator("#mount-owner").fill("")
            frame.locator("#mount-password").fill("123456789012")
            frame.locator("#mount-save").click()
            wait_until(
                frame,
                "document.getElementById('mountpoints').textContent.includes('BASE01')",
            )
            result["checks"]["default_mount_owner"] = frame.evaluate(
                "(() => fetch('/admin/v1/mountpoints/BASE01')"
                ".then(response=>response.json())"
                ".then(result=>({owner:result.mountpoint.owner_user_id,"
                "hasPassword:result.mountpoint.has_ntrip1_password})))()"
            )
            default_admin_id = frame.evaluate(
                "usersCache.find(user=>user.username==='admin').user_id"
            )
            if (
                result["checks"]["default_mount_owner"]["owner"] != default_admin_id
                or not result["checks"]["default_mount_owner"]["hasPassword"]
            ):
                raise RuntimeError(
                    f"default mount owner failed: {result['checks']['default_mount_owner']}"
                )

            frame.locator("#mount-name").fill("BASE02")
            frame.locator("#mount-owner").fill("fieldrtk9")
            frame.locator("#mount-password").fill("567890123456")
            frame.locator("#mount-save").click()
            wait_until(
                frame,
                "document.getElementById('mountpoints').textContent.includes('BASE02')",
            )
            result["checks"]["mountpoints"] = frame.locator(
                "#mountpoints"
            ).inner_text()
            if (
                result["checks"]["mountpoints"].count("NTRIP 1+2") != 3
            ):
                raise RuntimeError(
                    f"mountpoint auth rows failed: {result['checks']['mountpoints']}"
                )

            page.screenshot(path=str(OUTPUT / "account-form.png"), full_page=True)
            browser.close()
        result["console_errors"] = errors
        if errors:
            raise RuntimeError(f"browser console errors: {errors}")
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
