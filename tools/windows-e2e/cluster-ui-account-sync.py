#!/usr/bin/env python3
"""Create users and mountpoints from different node UIs, then verify sync."""

from __future__ import annotations

import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from playwright.sync_api import Page, sync_playwright


ROOT = Path(__file__).resolve().parents[2]
OUTPUT = ROOT / "docs" / "deployment-evidence" / "2026-11-29"

NODES = [
    {
        "name": "core-a",
        "url": "http://127.0.0.1:15758/admin/",
        "username": "uacore",
        "user_password": "NodeA20261129",
        "mountpoint": "MPCOREA",
        "upload_password": "UploadA20261129",
    },
    {
        "name": "core-b",
        "url": "http://127.0.0.1:25758/admin/",
        "username": "ubcore",
        "user_password": "NodeB20261129",
        "mountpoint": "MPCOREB",
        "upload_password": "UploadB20261129",
    },
    {
        "name": "core-c",
        "url": "http://127.0.0.1:35758/admin/",
        "username": "uccore",
        "user_password": "NodeC20261129",
        "mountpoint": "MPCOREC",
        "upload_password": "UploadC20261129",
    },
    {
        "name": "edge-01",
        "url": "http://127.0.0.1:45758/admin/",
        "username": "uedge01",
        "user_password": "NodeD20261129",
        "mountpoint": "MPEDGE01",
        "upload_password": "UploadD20261129",
    },
    {
        "name": "edge-win",
        "url": "http://127.0.0.1:5758/admin/",
        "username": "uwin01",
        "user_password": "NodeE20261129",
        "mountpoint": "MPEDGEWIN",
        "upload_password": "UploadE20261129",
    },
]


def wait_for(page: Page, expression: str, timeout_s: float = 20.0) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if page.evaluate(expression):
            return
        time.sleep(0.1)
    raise RuntimeError(f"timed out waiting for {expression}")


def login(page: Page, node: dict[str, str], admin_password: str) -> None:
    page.goto(node["url"], wait_until="networkidle")
    if page.locator("#account").is_hidden():
        page.locator("#username").fill("admin")
        page.locator("#password").fill(admin_password)
        page.locator("#login button").click()
    wait_for(
        page,
        "!document.getElementById('admin-shell').hidden "
        "&& !document.getElementById('account').hidden",
    )


def route(page: Page, name: str, ready_selector: str) -> None:
    page.evaluate(f"location.hash = '#/{name}'")
    wait_for(
        page,
        "document.querySelector('.page:not([hidden])')?.dataset.page "
        f"=== '{name}' && !!document.querySelector('{ready_selector}')",
    )


def screenshot(page: Page, name: str) -> str:
    path = OUTPUT / f"{name}.png"
    page.screenshot(path=str(path), full_page=True)
    return str(path)


def create_user(
    page: Page, node: dict[str, str], evidence: list[dict[str, str]]
) -> None:
    route(page, "users", "#user-name")
    if node["username"] in page.locator("#users").inner_text():
        evidence.append(
            {
                "step": f"用户 {node['username']} 已存在，保留跨节点同步证据",
                "screenshot": screenshot(page, f"02-{node['name']}-user-existing"),
            }
        )
        return
    page.locator("#user-name").fill(node["username"])
    page.locator("#user-password").fill(node["user_password"])
    evidence.append(
        {
            "step": f"准备从 {node['name']} 创建用户",
            "screenshot": screenshot(page, f"01-{node['name']}-user-ready"),
        }
    )
    page.locator("#user-save").click()
    wait_for(
        page,
        "document.getElementById('users').textContent"
        f".includes('{node['username']}')",
    )
    evidence.append(
        {
            "step": f"从 {node['name']} 创建用户 {node['username']}",
            "screenshot": screenshot(page, f"02-{node['name']}-user-created"),
        }
    )


def create_mountpoint(
    page: Page, node: dict[str, str], evidence: list[dict[str, str]]
) -> None:
    route(page, "mountpoints", "#mount-name")
    if node["mountpoint"] in page.locator("#mountpoints").inner_text():
        evidence.append(
            {
                "step": f"挂载点 {node['mountpoint']} 已存在，保留跨节点同步证据",
                "screenshot": screenshot(page, f"04-{node['name']}-mount-existing"),
            }
        )
        return
    page.locator("#mount-name").fill(node["mountpoint"])
    page.locator("#mount-owner").fill(node["username"])
    page.locator("#mount-password").fill(node["upload_password"])
    evidence.append(
        {
            "step": f"准备从 {node['name']} 创建挂载点",
            "screenshot": screenshot(page, f"03-{node['name']}-mount-ready"),
        }
    )
    page.locator("#mount-save").click()
    wait_for(
        page,
        "document.getElementById('mountpoints').textContent"
        f".includes('{node['mountpoint']}')",
    )
    evidence.append(
        {
            "step": (
                f"从 {node['name']} 创建挂载点 {node['mountpoint']}，"
                f"所有者 {node['username']}"
            ),
            "screenshot": screenshot(page, f"04-{node['name']}-mount-created"),
        }
    )


def verify_sync(page: Page, evidence: list[dict[str, str]]) -> None:
    usernames = [node["username"] for node in NODES]
    mountpoints = [node["mountpoint"] for node in NODES]
    for node in NODES:
        login(page, node, ADMIN_PASSWORD)
        route(page, "users", "#users")
        wait_for(
            page,
            " && ".join(
                f"document.getElementById('users').textContent.includes('{name}')"
                for name in usernames
            ),
        )
        evidence.append(
            {
                "step": f"{node['name']} 用户列表已同步全部节点创建的用户",
                "screenshot": screenshot(page, f"05-{node['name']}-users-synced"),
            }
        )

        route(page, "mountpoints", "#mountpoints")
        wait_for(
            page,
            " && ".join(
                f"document.getElementById('mountpoints').textContent.includes('{name}')"
                for name in mountpoints
            ),
        )
        evidence.append(
            {
                "step": f"{node['name']} 挂载点列表已同步全部节点创建的挂载点",
                "screenshot": screenshot(page, f"06-{node['name']}-mounts-synced"),
            }
        )


ADMIN_PASSWORD = os.environ.get("RCASTER_ADMIN_PASSWORD", "")


def main() -> int:
    if not ADMIN_PASSWORD:
        raise SystemExit("RCASTER_ADMIN_PASSWORD is required")

    OUTPUT.mkdir(parents=True, exist_ok=True)
    evidence: list[dict[str, str]] = []
    console_errors: list[str] = []
    try:
        with sync_playwright() as playwright:
            browser = playwright.chromium.launch(headless=True)
            context = browser.new_context(viewport={"width": 1440, "height": 1000})
            page = context.new_page()
            page.on(
                "console",
                lambda message: console_errors.append(message.text)
                if message.type == "error"
                else None,
            )

            for node in NODES:
                login(page, node, ADMIN_PASSWORD)
                create_user(page, node, evidence)
                create_mountpoint(page, node, evidence)

            verify_sync(page, evidence)
            context.close()
            browser.close()
    except Exception as error:
        result = {
            "pass": False,
            "error": f"{type(error).__name__}: {error}",
            "evidence": evidence,
            "console_errors": console_errors,
            "finished_at": datetime.now(timezone.utc).isoformat(),
        }
        (OUTPUT / "account-sync-result.json").write_text(
            json.dumps(result, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 1

    result = {
        "pass": True,
        "nodes": NODES,
        "evidence": evidence,
        "console_errors": console_errors,
        "finished_at": datetime.now(timezone.utc).isoformat(),
    }
    (OUTPUT / "account-sync-result.json").write_text(
        json.dumps(result, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
