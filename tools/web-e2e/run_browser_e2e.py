#!/usr/bin/env python3
"""Browser-level standalone admin/public acceptance test.

The test runs Caster, an NTRIP source, Chromium and the browser assertions
inside one WSL Linux network namespace. It never contacts the soak cluster.
"""

from __future__ import annotations

import json
import hashlib
import math
import os
import shutil
import signal
import socket
import ssl
import subprocess
import sys
import tempfile
import threading
import time
import traceback
import base64
import http.client
import urllib.request
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from websockets.sync.client import connect


ROOT = Path(__file__).resolve().parents[2]
BINARY = ROOT / "target/release/rcaster"
CAPTURE = ROOT / "target/com3-rtcm3-capture.bin"
OUTPUT = ROOT / "tools/web-e2e/runs" / datetime.now().strftime("%Y%m%d-%H%M%S")
CRTK_SNAPSHOT = ROOT / "tools/near-e2e/data/crtk-str-20261125.json"
sys.path.insert(0, str(ROOT / "tools/near-e2e"))
import rtcm  # noqa: E402


def free_ports(count: int) -> list[int]:
    sockets: list[socket.socket] = []
    try:
        for _ in range(count):
            listener = socket.socket()
            listener.bind(("127.0.0.1", 0))
            sockets.append(listener)
        return [listener.getsockname()[1] for listener in sockets]
    finally:
        for listener in sockets:
            listener.close()


def request(url: str, method: str = "GET") -> urllib.response.addinfourl:
    context = ssl._create_unverified_context()
    return urllib.request.urlopen(
        urllib.request.Request(url, method=method),
        timeout=3,
        context=context,
    )


def request_mtls(
    url: str,
    ca_certificate: Path,
    certificate: Path,
    private_key: Path,
    authorization: str | None = None,
) -> urllib.response.addinfourl:
    context = ssl.create_default_context(cafile=str(ca_certificate))
    context.check_hostname = False
    context.verify_mode = ssl.CERT_REQUIRED
    context.load_cert_chain(str(certificate), str(private_key))
    headers = {}
    if authorization:
        headers["Authorization"] = authorization
    return urllib.request.urlopen(
        urllib.request.Request(url, headers=headers),
        timeout=5,
        context=context,
    )


def wait_http(url: str, timeout: float = 20.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with request(url) as response:
                if response.status < 500:
                    return
        except Exception:
            pass
        time.sleep(0.1)
    raise RuntimeError(f"timed out waiting for {url}")


class Cdp:
    def __init__(self, websocket_url: str):
        self.websocket = connect(
            websocket_url,
            max_size=None,
            ping_interval=None,
            close_timeout=1,
        )
        self.next_id = 1
        self.events: list[dict] = []
        self.send("Page.enable")
        self.send("Runtime.enable")
        self.send("Network.enable")
        self.send("Log.enable")

    def send(self, method: str, params: dict | None = None) -> dict:
        request_id = self.next_id
        self.next_id += 1
        self.websocket.send(
            json.dumps(
                {
                    "id": request_id,
                    "method": method,
                    "params": params or {},
                }
            )
        )
        while True:
            message = json.loads(self.websocket.recv(timeout=20))
            if message.get("id") == request_id:
                if "error" in message:
                    raise RuntimeError(json.dumps(message["error"]))
                return message.get("result", {})
            self.events.append(message)

    def evaluate(self, expression: str):
        result = self.send(
            "Runtime.evaluate",
            {
                "expression": expression,
                "awaitPromise": True,
                "returnByValue": True,
                "userGesture": True,
            },
        )
        if "exceptionDetails" in result:
            details = result["exceptionDetails"]
            raise RuntimeError(
                details.get("exception", {}).get("description", details.get("text"))
            )
        return result.get("result", {}).get("value")

    def wait_for(self, expression: str, timeout: float = 20.0):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.evaluate(f"(async()=>Boolean(await ({expression})))()"):
                return
            time.sleep(0.1)
        raise RuntimeError(f"timed out waiting for {expression}")

    def navigate(self, url: str) -> None:
        self.send("Page.navigate", {"url": url})
        self.wait_for("document.readyState === 'complete'")

    def close(self) -> None:
        self.websocket.close()


def new_page(debug_port: int, url: str) -> Cdp:
    with request(
        f"http://127.0.0.1:{debug_port}/json/new?about%3Ablank", method="PUT"
    ) as response:
        target = json.loads(response.read())
    page = Cdp(target["webSocketDebuggerUrl"])
    page.navigate(url)
    return page


def accept_confirmation(page: Cdp) -> dict:
    page.wait_for("document.getElementById('confirm-dialog')?.open===true")
    details = page.evaluate(
        "({title:document.getElementById('confirm-title').textContent,"
        "message:document.getElementById('confirm-message').textContent,"
        "impact:document.getElementById('confirm-impact').textContent})"
    )
    page.evaluate("document.getElementById('confirm-accept').click(); true")
    return details


def run_firefox_smoke(public_url: str, admin_url: str) -> dict:
    firefox = shutil.which("firefox-esr") or shutil.which("firefox")
    geckodriver = shutil.which("geckodriver") or str(
        Path.home() / ".local/bin/geckodriver"
    )
    if firefox is None or not Path(geckodriver).is_file():
        return {"available": False}

    from selenium import webdriver
    from selenium.webdriver.firefox.options import Options
    from selenium.webdriver.firefox.service import Service
    from selenium.webdriver.support.ui import WebDriverWait

    options = Options()
    options.binary_location = firefox
    options.add_argument("-headless")
    options.add_argument("--width=1280")
    options.add_argument("--height=900")
    options.accept_insecure_certs = True
    options.set_preference("dom.webdriver.enabled", True)
    driver = webdriver.Firefox(options=options, service=Service(geckodriver))
    try:
        wait = WebDriverWait(driver, 25)
        driver.get(public_url)
        driver.execute_script("location.hash='#/stations'")
        wait.until(
            lambda current: "C63"
            in current.find_element("css selector", "#mounts").text
        )
        driver.execute_script(
            "window.__ffErrors=[];"
            "window.addEventListener('error',event=>window.__ffErrors.push(event.message));"
            "window.addEventListener('unhandledrejection',event=>"
            "window.__ffErrors.push(String(event.reason)));"
        )
        public_state = driver.execute_script(
            "return {mounts:document.getElementById('mounts').textContent,"
            "maps:document.querySelectorAll('#map circle').length,"
            "tiles:document.querySelectorAll('#tile-layer img').length};"
        )
        driver.execute_script(
            "document.getElementById('username').value='owner';"
            "document.getElementById('password').value='secret';"
            "login();"
        )
        wait.until(
            lambda current: "Signed in as owner"
            in current.find_element("css selector", "#session-status").text
        )
        driver.execute_script("location.hash='#/monitor'")
        driver.execute_script(
            "document.querySelector('#mounts button').click();"
        )
        wait.until(
            lambda current: "monitor_snapshot"
            in current.find_element("css selector", "#monitor").text
        )
        driver.set_window_size(390, 844)
        driver.save_screenshot(str(OUTPUT / "firefox-public.png"))
        public_errors = driver.execute_script("return window.__ffErrors || []")
        driver.get(admin_url)
        wait.until(
            lambda current: current.find_element(
                "css selector", "#username"
            ).is_displayed()
        )
        driver.execute_script(
            "window.__ffErrors=[];"
            "window.addEventListener('error',event=>window.__ffErrors.push(event.message));"
            "window.addEventListener('unhandledrejection',event=>"
            "window.__ffErrors.push(String(event.reason)));"
        )
        driver.execute_script(
            "document.getElementById('username').value='firefox-admin';"
            "document.getElementById('password').value='firefox-secret';"
            "login();"
        )
        wait.until(
            lambda current: current.find_element(
                "css selector", "#account-name"
            ).text
            == "firefox-admin"
        )
        wait.until(
            lambda current: current.find_element(
                "css selector", "#data-freshness"
            ).text.startswith("Data current;")
        )
        driver.execute_script("location.hash='#/sources'")
        wait.until(
            lambda current: "C63"
            in current.find_element("css selector", "#sources").text
        )
        driver.set_window_size(1280, 900)
        driver.save_screenshot(str(OUTPUT / "firefox-admin.png"))
        admin_state = driver.execute_script(
            "return {account:document.getElementById('account-name').textContent,"
            "sources:document.getElementById('sources').textContent,"
            "freshness:document.getElementById('data-freshness').textContent,"
            "route:document.querySelector('#admin-nav [aria-current=\"page\"]')"
            "?.dataset.route||'',"
            "upgradeControls:Boolean(document.getElementById('upgrade-preview')),"
            "configPreview:Boolean(document.getElementById('config-preview'))};"
        )
        admin_state["cookies"] = [
            {
                "name": cookie["name"],
                "path": cookie["path"],
                "secure": cookie["secure"],
                "httpOnly": cookie["httpOnly"],
            }
            for cookie in driver.get_cookies()
        ]
        admin_errors = driver.execute_script("return window.__ffErrors || []")
        if public_errors or admin_errors:
            raise RuntimeError(
                f"Firefox runtime errors: public={public_errors} admin={admin_errors}"
            )
        return {
            "available": True,
            "browser": "Firefox",
            "version": driver.capabilities.get("browserVersion", ""),
            "public": public_state,
            "admin": admin_state,
            "runtimeErrors": {"public": public_errors, "admin": admin_errors},
            "screenshots": [
                f"tools/web-e2e/runs/{OUTPUT.name}/firefox-public.png",
                f"tools/web-e2e/runs/{OUTPUT.name}/firefox-admin.png",
            ],
        }
    finally:
        driver.quit()


def approve_upgrade_firefox(admin_url: str, operation_id: str) -> dict:
    firefox = shutil.which("firefox-esr") or shutil.which("firefox")
    geckodriver = shutil.which("geckodriver") or str(
        Path.home() / ".local/bin/geckodriver"
    )
    if firefox is None or not Path(geckodriver).is_file():
        raise RuntimeError("Firefox and geckodriver are required for approval E2E")

    from selenium import webdriver
    from selenium.webdriver.firefox.options import Options
    from selenium.webdriver.firefox.service import Service
    from selenium.webdriver.support.ui import WebDriverWait

    options = Options()
    options.binary_location = firefox
    options.add_argument("-headless")
    options.accept_insecure_certs = True
    driver = webdriver.Firefox(options=options, service=Service(geckodriver))
    try:
        wait = WebDriverWait(driver, 25)
        driver.get(admin_url)
        wait.until(
            lambda current: current.find_element(
                "css selector", "#username"
            ).is_displayed()
        )
        driver.execute_script(
            "document.getElementById('username').value='firefox-admin';"
            "document.getElementById('password').value='firefox-secret';"
            "login();"
        )
        wait.until(
            lambda current: current.find_element(
                "css selector", "#data-freshness"
            ).text.startswith("Data current;")
        )
        driver.execute_script(
            "document.getElementById('upgrade-id').value=arguments[0];"
            "controlUpgrade('approve');",
            operation_id,
        )
        wait.until(
            lambda current: current.execute_script(
                "try{return JSON.parse(document.getElementById('upgrade')"
                ".textContent).status}catch(_){return ''}"
            )
            == "RUNNING"
        )
        return driver.execute_script(
            "return JSON.parse(document.getElementById('upgrade').textContent);"
        )
    finally:
        driver.quit()


def browser_problems(page: Cdp) -> tuple[list[str], list[str]]:
    console_errors: list[str] = []
    network_errors: list[str] = []
    for event in page.events:
        method = event.get("method")
        params = event.get("params", {})
        if method == "Runtime.exceptionThrown":
            console_errors.append(params.get("exceptionDetails", {}).get("text", "exception"))
        elif method == "Runtime.consoleAPICalled" and params.get("type") == "error":
            message = " ".join(
                str(argument.get("value", argument.get("description", "")))
                for argument in params.get("args", [])
            )
            if not message.startswith("Failed to load resource:"):
                console_errors.append(message)
        elif method == "Log.entryAdded" and params.get("entry", {}).get("level") == "error":
            entry = params["entry"]
            if not expected_resource_error(entry.get("url", ""), 0):
                console_errors.append(entry.get("text", "log error"))
        elif method == "Network.loadingFailed" and not params.get("canceled"):
            network_errors.append(params.get("errorText", "network failure"))
        elif method == "Network.responseReceived":
            response = params.get("response", {})
            if response.get("status", 0) >= 400:
                url = response.get("url", "")
                if not expected_resource_error(url, response["status"]):
                    network_errors.append(f"{response['status']} {url}")
    return console_errors, network_errors


def navigate_admin(page: Cdp, route: str, ready: str = "true") -> None:
    page.evaluate(f"location.hash='#/{route}'")
    page.wait_for(
        f"location.hash==='#/{route}'"
        f" && !document.querySelector('.page[data-page=\"{route}\"]').hidden"
        f" && ({ready})"
    )


def exercise_unified_portal(page: Cdp) -> dict:
    page.wait_for("document.readyState==='complete' && document.getElementById('portal-sidebar')")
    if page.evaluate("signedIn"):
        page.evaluate("logout()")
        page.wait_for("document.getElementById('portal-sidebar').hidden")
    initial = page.evaluate(
        "({sidebarHidden:document.getElementById('portal-sidebar').hidden,"
        "loginVisible:!document.getElementById('portal-login-button').hidden,"
        "mapVisible:!document.getElementById('portal-map-page').hidden,"
        "adminVisible:!document.getElementById('portal-admin-nav').hidden})"
    )
    if (
        not initial["sidebarHidden"]
        or not initial["loginVisible"]
        or not initial["mapVisible"]
        or initial["adminVisible"]
    ):
        raise RuntimeError(f"portal anonymous state failed: {initial}")
    page.evaluate(
        "(() => {document.getElementById('username').value='owner';"
        "document.getElementById('password').value='secret';return portalLogin();})()"
    )
    page.wait_for(
        "document.getElementById('session-status').textContent.includes('owner')"
        " && !document.getElementById('portal-sidebar').hidden"
    )
    user_state = page.evaluate(
        "({role:portalRole,sidebarHidden:document.getElementById('portal-sidebar').hidden,"
        "adminVisible:getComputedStyle(document.getElementById('portal-admin-nav')).display!=='none',"
        "monitorVisible:getComputedStyle(document.querySelector('[data-capability=\"monitor\"]')).display!=='none',"
        "adminLinkVisible:getComputedStyle(document.querySelector('[data-capability=\"admin\"]')).display!=='none'})"
    )
    if (
        user_state["role"] != "user"
        or user_state["sidebarHidden"]
        or user_state["adminVisible"]
        or user_state["adminLinkVisible"]
        or not user_state["monitorVisible"]
    ):
        raise RuntimeError(f"portal user state failed: {user_state}")
    page.evaluate("logout()")
    page.wait_for("document.getElementById('portal-sidebar').hidden")
    page.evaluate(
        "(async()=>{const original=window.fetch;"
        "window.fetch=(input,options)=>{const url=typeof input==='string'"
        "?input:input.url;const parsed=new URL(url,location.origin);"
        "if(parsed.pathname==='/admin/v1/auth/login'){return Promise.resolve("
        "new Response(JSON.stringify({code:'UNAVAILABLE'}),{status:503,"
        "headers:{'Content-Type':'application/json'}}))}"
        "return original(input,options)};"
        "document.getElementById('username').value='browser-admin';"
        "document.getElementById('password').value='admin-secret';"
        "try{return await portalLogin()}finally{window.fetch=original}})()"
    )
    page.wait_for(
        "document.getElementById('session-status').textContent.includes('administrator')"
        " && !document.getElementById('portal-admin-nav').hidden"
    )
    return {
        "anonymous": initial,
        "user": user_state,
        "admin": page.evaluate(
            "({role:portalRole,adminVisible:!document.getElementById('portal-admin-nav').hidden,"
            "adminRoutes:[...document.querySelectorAll('#portal-admin-nav a')]"
            ".map(link=>link.getAttribute('href'))})"
        ),
    }


def exercise_admin(page: Cdp, clustered: bool) -> dict:
    page.wait_for("document.querySelector('#username')")
    page.evaluate(
        "(() => {"
        "document.getElementById('username').value='browser-admin';"
        "document.getElementById('password').value='admin-secret';"
        "return login();"
        "})()"
    )
    page.wait_for("!document.getElementById('account').hidden")
    checks = {
        "admin_login": page.evaluate(
            "document.getElementById('account-name').textContent"
        )
    }
    checks["admin_initial_route"] = page.evaluate(
        "({hash:location.hash,"
        "overview:!document.querySelector('.page[data-page=\"overview\"]').hidden,"
        "accounts:!document.querySelector('.page[data-page=\"accounts\"]').hidden,"
        "usersLoaded:document.getElementById('users').children.length,"
        "sourcesLoaded:document.getElementById('sources').children.length})"
    )
    if (
        checks["admin_initial_route"]["hash"] != "#/overview"
        or not checks["admin_initial_route"]["overview"]
        or checks["admin_initial_route"]["accounts"]
        or checks["admin_initial_route"]["usersLoaded"] != 0
        or checks["admin_initial_route"]["sourcesLoaded"] != 0
    ):
        raise RuntimeError(
            f"admin initial route/lazy-load failed: "
            f"{checks['admin_initial_route']}"
        )
    checks["admin_sidebar"] = page.evaluate(
        "(() => {const sidebar=document.querySelector('.admin-sidebar');"
        "return {position:getComputedStyle(sidebar).position,"
        "overflowY:getComputedStyle(sidebar).overflowY,"
        "height:Math.round(sidebar.getBoundingClientRect().height),"
        "viewport:window.innerHeight};})()"
    )
    if checks["admin_sidebar"]["position"] != "fixed":
        raise RuntimeError(f"admin sidebar is not fixed: {checks['admin_sidebar']}")
    navigate_admin(
        page,
        "accounts",
        "document.getElementById('users').textContent.includes('browser-admin')",
    )
    checks["admin_hci"] = measure_admin_hci(page)
    if (
        checks["admin_hci"]["statusRole"] != "status"
        or checks["admin_hci"]["statusLive"] != "polite"
        or not checks["admin_hci"]["focusPreserved"]
        or not checks["admin_hci"]["statusPreserved"]
        or "Editing" not in checks["admin_hci"]["editMode"]
        or checks["admin_hci"]["resetMode"] != "New user"
        or "Editing" not in checks["admin_hci"]["mountEditMode"]
        or checks["admin_hci"]["mountResetMode"] != "New mountpoint"
    ):
        raise RuntimeError(f"admin HCI contract failed: {checks['admin_hci']}")
    checks["admin_operation_json_hci"] = measure_admin_operation_and_json_hci(page)
    required_actions = {
        "users.disable",
        "users.delete",
        "mountpoints.disable",
        "mountpoints.change_owner",
        "sessions.drop",
    }
    if (
        not required_actions.issubset(
            set(checks["admin_operation_json_hci"]["actions"])
        )
        or not checks["admin_operation_json_hci"]["hasCancel"]
        or not checks["admin_operation_json_hci"]["hasRetry"]
        or checks["admin_operation_json_hci"]["jsonInvalid"] != "true"
        or "JSON" not in checks["admin_operation_json_hci"]["status"]
    ):
        raise RuntimeError(
            f"admin operation/JSON HCI failed: "
            f"{checks['admin_operation_json_hci']}"
        )
    navigate_admin(
        page,
        "overview",
        "document.getElementById('cluster').textContent.includes('\"')",
    )
    checks["admin_resilience"] = measure_admin_resilience(page)
    resilience = checks["admin_resilience"]
    if (
        resilience["coordinateError"]["lat"] != "true"
        or resilience["coordinateError"]["lon"] != "true"
        or "together" not in resilience["coordinateError"]["message"]
        or resilience["userError"]["password"] != "true"
        or "Password" not in resilience["userError"]["message"]
        or not resilience["stale"]["freshness"].startswith("Data stale.")
        or resilience["stale"]["accountHidden"]
        or resilience["recovered"]["accountHidden"]
        or not resilience["recovered"]["freshness"].startswith("Data current;")
        or not resilience["upgradeControls"]
        or not resilience["operationWriteControl"]
    ):
        raise RuntimeError(f"admin resilience contract failed: {resilience}")
    navigate_admin(
        page,
        "sources",
        "document.getElementById('sources').textContent.includes('C63')",
    )
    page.evaluate("loadSources()")
    page.wait_for("document.getElementById('sources').textContent.includes('C63')")
    checks["admin_source_filter"] = page.evaluate(
        "document.getElementById('sources').textContent"
    )
    checks["admin_source_pagination"] = measure_admin_source_pagination(page)
    if checks["admin_source_pagination"]["rows"] != 150:
        raise RuntimeError(
            f"admin source pagination failed: {checks['admin_source_pagination']}"
        )
    page.evaluate("loadSources()")
    page.wait_for("document.getElementById('sources').textContent.includes('C63')")
    page.evaluate("showSourceHealth('C63')")
    page.wait_for(
        "document.getElementById('source-health')"
        ".textContent.includes('\"packets\"')"
    )
    checks["source_health"] = page.evaluate(
        "(() => {"
        "const value=JSON.parse(document.getElementById('source-health').textContent);"
        "return {health:value.health,position_available:"
        "value.profile.position_available,valid_frames:value.profile.valid_frames,"
        "message_numbers:value.profile.message_numbers};"
        "})()"
    )
    if not clustered:
        checks["admin_monitor_reconnect"] = measure_admin_monitor_reconnect(page)
        if (
            not checks["admin_monitor_reconnect"]["open"]
            or not checks["admin_monitor_reconnect"]["retryHidden"]
        ):
            raise RuntimeError(
                f"admin monitor reconnect failed: "
                f"{checks['admin_monitor_reconnect']}"
            )
    page.evaluate("showSourceHistory('C63')")
    page.wait_for(
        "document.getElementById('source-health')"
        ".textContent.includes('\"points\"')"
    )
    navigate_admin(page, "operations")
    if clustered:
        page.wait_for(
            "document.getElementById('config-status')"
            ".textContent.includes('\"generation\"')"
            " && document.getElementById('config-json').value.length > 25"
        )
    else:
        page.wait_for(
            "document.getElementById('config-status')"
            ".textContent.includes('\"available\"')"
            " && document.querySelector('#config-revisions')"
            ".textContent.includes('Config history unavailable')"
        )
    page.evaluate(
        "(() => {"
        "document.getElementById('operation-id').value='missing';"
        "return loadOperation();"
        "})()"
    )
    page.wait_for(
        "(() => {const text=document.getElementById('operation').textContent;"
        "return text.length>0&&!text.startsWith('Error: {');})()"
    )
    checks["admin_health_history_config_operation"] = True
    if clustered:
        page.evaluate(
            "(() => {"
            "const config=JSON.parse(document.getElementById('config-json').value);"
            "config.source_health.alert_clear_s=31;"
            "document.getElementById('config-json').value=JSON.stringify(config,null,2);"
            "return previewConfig();"
            "})()"
        )
        page.wait_for("!document.getElementById('config-apply').hidden")
        checks["config_diff"] = page.evaluate(
            "document.getElementById('config-diff').textContent"
        )
        if "source_health.alert_clear_s" not in checks["config_diff"]:
            raise RuntimeError(f"config diff missing change: {checks['config_diff']}")
        page.evaluate("saveConfig()")
        page.wait_for(
            "(() => {const status=JSON.parse("
            "document.getElementById('config-status').textContent);"
            "return status.generation>=2;})()"
        )
        checks["config_apply"] = page.evaluate(
            "JSON.parse(document.getElementById('config-status').textContent).generation"
        )
    navigate_admin(page, "overview")
    page.evaluate("setMaintenance(true)")
    page.wait_for(
        "document.getElementById('maintenance').textContent.includes('true')"
    )
    checks["maintenance_enable"] = page.evaluate(
        "document.getElementById('maintenance').textContent"
    )
    page.evaluate("setMaintenance(false)")
    page.wait_for(
        "document.getElementById('maintenance').textContent.includes('false')"
    )
    checks["maintenance_disable"] = page.evaluate(
        "document.getElementById('maintenance').textContent"
    )
    checks["admin_mobile_layout"] = measure_mobile_layout(page, "admin")
    checks["admin_route_navigation"] = page.evaluate(
        "({current:currentPage,"
        "active:document.querySelector('#admin-nav [aria-current=\"page\"]')"
        ".dataset.route,"
        "title:document.title})"
    )
    if checks["admin_route_navigation"]["current"] != "overview":
        raise RuntimeError(
            f"admin route navigation failed: {checks['admin_route_navigation']}"
        )
    return checks


def exercise_admin_mutations(
    page: Cdp,
    clustered: bool,
    clear_port: int,
    clients: list[LocalClient],
    source: LocalSource,
) -> dict:
    page.evaluate("window.confirm=()=>true; true")
    checks: dict = {}
    navigate_admin(
        page,
        "accounts",
        "document.getElementById('users').textContent.includes('browser-admin')",
    )

    page.evaluate(
        "(() => {"
        "userRevision=null;"
        "document.getElementById('user-name').value='browseruser';"
        "document.getElementById('user-password').value='User!Pass42x';"
        "document.getElementById('user-role').value='user';"
        "document.getElementById('user-enabled').checked=true;"
        "document.getElementById('user-ntrip-enabled').checked=true;"
        "document.getElementById('user-web-enabled').checked=false;"
        "return saveUser();"
        "})()"
    )
    checks["user_create_status"] = page.evaluate(
        "document.getElementById('status').textContent"
    )
    if checks["user_create_status"].startswith("Error:"):
        raise RuntimeError(f"user create failed: {checks['user_create_status']}")
    page.wait_for(
        "document.getElementById('users').textContent.includes('browseruser')"
    )
    checks["user_scope_flags"] = page.evaluate(
        "(() => {const user=usersCache.find(user=>user.username==='browseruser');"
        "window.__browserUserId=user.user_id;"
        "return fetch('/admin/v1/users/'+encodeURIComponent(user.user_id))})()"
        ".then(response=>response.json())"
        ".then(result=>({ntrip_enabled:result.user.ntrip_enabled,"
        "web_enabled:result.user.web_enabled}))"
    )
    if checks["user_scope_flags"] != {
        "ntrip_enabled": True,
        "web_enabled": False,
    }:
        raise RuntimeError(f"user scope flags failed: {checks['user_scope_flags']}")
    checks["user_create"] = True

    if clustered:
        navigate_admin(
            page,
            "overview",
            "JSON.parse(document.getElementById('cluster').textContent).ready === true",
        )
        page.wait_for(
            "JSON.parse(document.getElementById('cluster').textContent).ready === true",
            timeout=10,
        )
        navigate_admin(
            page,
            "accounts",
            "document.getElementById('users').textContent.includes('browseruser')",
        )
    user_client = connect_local_client(
        clear_port,
        "browseruser",
        "User!Pass42x",
    )
    clients.append(user_client)
    page.evaluate("load()")
    if clustered:
        time.sleep(0.25)
        checks["sessions_after_client"] = page.evaluate(
            "fetch('/admin/v1/sessions').then(response=>response.json())"
        )
        navigate_admin(
            page,
            "near",
            "document.getElementById('sessions').textContent.includes('browseruser')",
        )
        page.wait_for(
            "document.getElementById('sessions')"
            ".textContent.includes('browseruser')"
        )
        navigate_admin(
            page,
            "accounts",
            "document.getElementById('users').textContent.includes('browseruser')",
        )

    page.evaluate(
        "(() => {"
        "const row=[...document.querySelectorAll('#users tr')]"
        ".find(row=>row.textContent.includes('browseruser'));"
        "row.querySelectorAll('button')[0].click();"
        "document.getElementById('user-enabled').checked=false;"
        "return saveUser();"
        "})()"
    )
    page.wait_for(
        "document.getElementById('users').textContent"
        ".includes('browseruseruserfalse')"
    )
    if not user_client.wait_closed():
        raise RuntimeError("disabling user did not disconnect the NTRIP client")
    checks["user_disable_kicks_client"] = True

    page.evaluate(
        "(() => {"
        "const row=[...document.querySelectorAll('#users tr')]"
        ".find(row=>row.textContent.includes('browseruser'));"
        "row.querySelectorAll('button')[0].click();"
        "document.getElementById('user-enabled').checked=true;"
        "document.getElementById('user-web-enabled').checked=true;"
        "return saveUser();"
        "})()"
    )
    page.wait_for(
        "document.getElementById('users').textContent"
        ".includes('browseruserusertrue')"
    )
    checks["user_scope_flags_update"] = page.evaluate(
        "fetch('/admin/v1/users/'+encodeURIComponent(window.__browserUserId))"
        ".then(response=>response.json())"
        ".then(result=>({ntrip_enabled:result.user.ntrip_enabled,"
        "web_enabled:result.user.web_enabled}))"
    )
    if checks["user_scope_flags_update"] != {
        "ntrip_enabled": True,
        "web_enabled": True,
    }:
        raise RuntimeError(
            f"user scope flags update failed: "
            f"{checks['user_scope_flags_update']}"
        )

    page.evaluate(
        "(() => {"
        "mountRevision=null;"
        "document.getElementById('mount-name').value='TMP1';"
        "document.getElementById('mount-owner').value='browseruser';"
        "document.getElementById('mount-password').value='Upload!Pass42x';"
        "document.getElementById('mount-region').value='e2e';"
        "document.getElementById('mount-latitude').value='31.2';"
        "document.getElementById('mount-longitude').value='121.4';"
        "document.getElementById('mount-radius').value='25000';"
        "document.getElementById('mount-str-fields').value="
        "JSON.stringify({identifier:'Browser Farm',network:'RCaster-E2E',"
        "country:'CHN',carrier:'2',navigation_system:'GPS+GLO'});"
        "document.getElementById('mount-source-expectation').value="
        "JSON.stringify({formats:['rtcm3'],msm_versions:[4]});"
        "document.getElementById('mount-enabled').checked=true;"
        "document.getElementById('mount-advertise').checked=true;"
        "return saveMount();"
        "})()"
    )
    page.wait_for(
        "document.getElementById('mountpoints').textContent.includes('TMP1')"
    )
    checks["mountpoint_metadata_create"] = page.evaluate(
        "fetch('/admin/v1/mountpoints/TMP1')"
        ".then(response=>response.json())"
        ".then(result=>({latitude:result.mountpoint.latitude,"
        "longitude:result.mountpoint.longitude,"
        "coverage_radius_m:result.mountpoint.coverage_radius_m,"
        "identifier:result.mountpoint.str_fields.identifier,"
        "network:result.mountpoint.str_fields.network,"
        "format:result.mountpoint.source_expectation.formats[0],"
        "msm_version:result.mountpoint.source_expectation.msm_versions[0]}))"
    )
    if checks["mountpoint_metadata_create"] != {
        "latitude": 31.2,
        "longitude": 121.4,
        "coverage_radius_m": 25000.0,
        "identifier": "Browser Farm",
        "network": "RCaster-E2E",
        "format": "rtcm3",
        "msm_version": 4,
    }:
        raise RuntimeError(
            f"mountpoint metadata create failed: "
            f"{checks['mountpoint_metadata_create']}"
        )
    checks["mountpoint_create"] = True

    page.evaluate(
        "(() => {"
        "const row=[...document.querySelectorAll('#mountpoints tr')]"
        ".find(row=>row.textContent.includes('TMP1'));"
        "row.querySelectorAll('button')[0].click();"
        "document.getElementById('mount-region').value='e2e-edited';"
        "document.getElementById('mount-latitude').value='31.3';"
        "document.getElementById('mount-longitude').value='121.5';"
        "document.getElementById('mount-radius').value='30000';"
        "document.getElementById('mount-str-fields').value="
        "JSON.stringify({identifier:'Browser Farm Edited',network:'RCaster-E2E',"
        "country:'CHN',carrier:'1',navigation_system:'GPS+GLO'});"
        "document.getElementById('mount-source-expectation').value="
        "JSON.stringify({formats:['rtcm3'],msm_versions:[4,7]});"
        "document.getElementById('mount-enabled').checked=false;"
        "return saveMount();"
        "})()"
    )
    page.wait_for(
        "(() => {const row=[...document.querySelectorAll('#mountpoints tr')]"
        ".find(row=>row.textContent.includes('TMP1'));"
        "return row&&row.textContent.includes('browseruser')"
        "&&row.textContent.includes('false')})()"
    )
    checks["mountpoint_metadata_update"] = page.evaluate(
        "fetch('/admin/v1/mountpoints/TMP1')"
        ".then(response=>response.json())"
        ".then(result=>({latitude:result.mountpoint.latitude,"
        "longitude:result.mountpoint.longitude,"
        "coverage_radius_m:result.mountpoint.coverage_radius_m,"
        "identifier:result.mountpoint.str_fields.identifier,"
        "msm_versions:result.mountpoint.source_expectation.msm_versions}))"
    )
    if checks["mountpoint_metadata_update"] != {
        "latitude": 31.3,
        "longitude": 121.5,
        "coverage_radius_m": 30000.0,
        "identifier": "Browser Farm Edited",
        "msm_versions": [4, 7],
    }:
        raise RuntimeError(
            f"mountpoint metadata update failed: "
            f"{checks['mountpoint_metadata_update']}"
        )
    checks["mountpoint_update_disable"] = True

    page.evaluate(
        "(() => {"
        "const row=[...document.querySelectorAll('#mountpoints tr')]"
        ".find(row=>row.textContent.includes('TMP1'));"
        "row.querySelectorAll('button')[1].click();"
        "return true;"
        "})()"
    )
    checks["mountpoint_delete_confirmation"] = accept_confirmation(page)
    page.wait_for(
        "!document.getElementById('mountpoints').textContent.includes('TMP1')"
    )
    checks["mountpoint_delete"] = True

    page.evaluate(
        "(() => {"
        "const row=[...document.querySelectorAll('#users tr')]"
        ".find(row=>row.textContent.includes('browseruser'));"
        "row.querySelectorAll('button')[1].click();"
        "return true;"
        "})()"
    )
    checks["user_delete_confirmation"] = accept_confirmation(page)
    page.wait_for(
        "!document.getElementById('users').textContent.includes('browseruser')"
    )
    checks["user_delete"] = True

    navigate_admin(
        page,
        "security",
        "document.getElementById('blacklist').children.length > 0"
        " || document.getElementById('api-tokens-section').hidden === false",
    )
    page.evaluate(
        "(() => {"
        "blacklistRevision=null;"
        "document.getElementById('bl-id').value='e2e-rule';"
        "document.getElementById('bl-cidr').value='198.51.100.0/24';"
        "document.getElementById('bl-quota').value='0';"
        "document.getElementById('bl-description').value='browser e2e';"
        "return addBlacklist();"
        "})()"
    )
    page.wait_for(
        "document.getElementById('blacklist').textContent.includes('e2e-rule')"
    )
    checks["blacklist_create"] = True

    page.evaluate(
        "(() => {"
        "const row=[...document.querySelectorAll('#blacklist tr')]"
        ".find(row=>row.textContent.includes('e2e-rule'));"
        "row.querySelectorAll('button')[0].click();"
        "document.getElementById('bl-quota').value='1';"
        "return addBlacklist();"
        "})()"
    )
    page.wait_for(
        "document.getElementById('blacklist').textContent"
        ".includes('e2e-rule198.51.100.0/241true')"
    )
    checks["blacklist_update"] = True

    page.evaluate(
        "(() => {"
        "const row=[...document.querySelectorAll('#blacklist tr')]"
        ".find(row=>row.textContent.includes('e2e-rule'));"
        "row.querySelectorAll('button')[1].click();"
        "return true;"
        "})()"
    )
    checks["blacklist_delete_confirmation"] = accept_confirmation(page)
    page.wait_for(
        "!document.getElementById('blacklist').textContent.includes('e2e-rule')"
    )
    checks["blacklist_delete"] = True

    page.evaluate(
        "(() => {"
        "document.getElementById('api-token-name').value='browser-token';"
        "document.getElementById('api-token-scope').value='read';"
        "document.getElementById('api-token-expiry').value='60';"
        "return createApiToken();"
        "})()"
    )
    page.wait_for(
        "document.getElementById('api-token-secret')"
        ".textContent.startsWith('rcaster_')"
    )
    page.wait_for(
        "document.getElementById('api-tokens').textContent.includes('browser-token')"
    )
    checks["api_token_create"] = page.evaluate(
        "({secret_prefix:document.getElementById('api-token-secret')"
        ".textContent.slice(0,8),"
        "listed:document.getElementById('api-tokens')"
        ".textContent.includes('browser-token')})"
    )
    page.evaluate(
        "(() => {"
        "const row=[...document.querySelectorAll('#api-tokens tr')]"
        ".find(row=>row.textContent.includes('browser-token'));"
        "row.querySelector('button').click();"
        "return true;"
        "})()"
    )
    checks["api_token_revoke_confirmation"] = accept_confirmation(page)
    page.wait_for(
        "!document.getElementById('api-tokens').textContent.includes('browser-token')"
    )
    checks["api_token_revoke"] = True
    checks["api_token_double_submit"] = measure_api_token_double_submit(page)
    if checks["api_token_double_submit"]["created"] != 1:
        raise RuntimeError(
            f"API token double-submit guard failed: "
            f"{checks['api_token_double_submit']}"
        )

    if clustered:
        navigate_admin(
            page,
            "accounts",
            "document.getElementById('users').textContent.includes('browser-admin')",
        )
        page.evaluate(
            "(() => {"
            "userRevision=null;"
            "document.getElementById('user-name').value='batchuser';"
            "document.getElementById('user-password').value='Batch!Pass42x';"
            "document.getElementById('user-role').value='user';"
            "document.getElementById('user-enabled').checked=true;"
            "return saveUser();"
            "})()"
        )
        page.wait_for(
            "document.getElementById('users').textContent.includes('batchuser')"
        )
        navigate_admin(page, "operations")
        page.evaluate(
            "(() => {"
            "document.getElementById('batch-action').value='users.disable';"
            "document.getElementById('batch-targets').value='batchuser';"
            "return previewBatchDisable();"
            "})()"
        )
        page.wait_for(
            "!document.getElementById('batch-disable-start').hidden"
        )
        page.evaluate("startBatchDisable()")
        page.wait_for(
            "document.getElementById('operation-id').value.length > 0"
        )
        page.wait_for(
            "(() => {"
            "const id=document.getElementById('operation-id').value;"
            "return api('/admin/v1/operations/'+encodeURIComponent(id))"
            ".then(operation=>operation.status==='SUCCEEDED');"
            "})()",
            timeout=20,
        )
        navigate_admin(
            page,
            "accounts",
            "document.getElementById('users').textContent.includes('batchuser')",
        )
        page.wait_for(
            "document.getElementById('users').textContent"
            ".includes('batchuseruserfalse')"
        )
        checks["batch_users_disable"] = page.evaluate(
            "document.getElementById('operation-id').value"
        )
        page.evaluate(
            "(() => {"
            "const row=[...document.querySelectorAll('#users tr')]"
            ".find(row=>row.textContent.includes('batchuser'));"
            "row.querySelectorAll('button')[1].click();"
            "return true;"
            "})()"
        )
        accept_confirmation(page)
        page.wait_for(
            "!document.getElementById('users').textContent.includes('batchuser')"
        )

    owner_client = connect_local_client(clear_port, "owner", "secret")
    clients.append(owner_client)
    navigate_admin(
        page,
        "near",
        "document.getElementById('sessions').textContent.includes('owner')",
    )
    page.wait_for(
        "(() => {"
        "const row=[...document.querySelectorAll('#sessions tr')]"
        ".find(row=>row.textContent.includes('client')"
        "&&row.textContent.includes('owner'));"
        "return Boolean(row);"
        "})()"
    )
    page.evaluate(
        "(() => {"
        "const row=[...document.querySelectorAll('#sessions tr')]"
        ".find(row=>row.textContent.includes('client')"
        "&&row.textContent.includes('owner'));"
        "row.querySelector('button').click();"
        "return true;"
        "})()"
    )
    checks["session_disconnect_confirmation"] = accept_confirmation(page)
    if not owner_client.wait_closed():
        raise RuntimeError("session disconnect did not close the NTRIP client")
    page.evaluate("load()")
    page.wait_for(
        "![...document.querySelectorAll('#sessions tr')]"
        ".some(row=>row.textContent.includes('client')"
        "&&row.textContent.includes('owner'))"
    )
    checks["session_disconnect_kicks_client"] = True

    navigate_admin(
        page,
        "sources",
        "document.getElementById('sources').textContent.includes('C63')",
    )
    page.evaluate(
        "(() => {"
        "const row=[...document.querySelectorAll('#sources tr')]"
        ".find(row=>row.textContent.includes('C63'));"
        "row.querySelectorAll('button')[3].click();"
        "return true;"
        "})()"
    )
    checks["source_disconnect_confirmation"] = accept_confirmation(page)
    if "Subscribers:" not in checks["source_disconnect_confirmation"]["impact"]:
        raise RuntimeError(
            "source disconnect confirmation omitted impact: "
            f"{checks['source_disconnect_confirmation']}"
        )
    if not source.closed.wait(5):
        raise RuntimeError("source disconnect did not close the NTRIP source")
    page.evaluate("loadSources()")
    page.wait_for(
        "!document.getElementById('sources').textContent.includes('C63')"
    )
    checks["source_disconnect_kicks_source"] = True

    mount_source = LocalSource(clear_port, source.payload)
    page.evaluate("loadSources()")
    page.wait_for(
        "document.getElementById('sources').textContent.includes('C63')"
    )
    navigate_admin(
        page,
        "accounts",
        "document.getElementById('mountpoints').textContent.includes('C63')",
    )
    page.evaluate(
        "(() => {"
        "const row=[...document.querySelectorAll('#mountpoints tr')]"
        ".find(row=>row.textContent.includes('C63'));"
        "row.querySelectorAll('button')[0].click();"
        "document.getElementById('mount-enabled').checked=false;"
        "return saveMount();"
        "})()"
    )
    if not mount_source.closed.wait(5):
        raise RuntimeError("disabling mountpoint did not close the NTRIP source")
    page.wait_for(
        "fetch('/admin/v1/mountpoints/C63')"
        ".then(response=>response.json())"
        ".then(result=>result.mountpoint.enabled===false)"
    )
    checks["mountpoint_disable_kicks_source"] = True
    page.evaluate(
        "(() => {"
        "const row=[...document.querySelectorAll('#mountpoints tr')]"
        ".find(row=>row.textContent.includes('C63'));"
        "row.querySelectorAll('button')[0].click();"
        "document.getElementById('mount-enabled').checked=true;"
        "return saveMount();"
        "})()"
    )
    page.wait_for(
        "fetch('/admin/v1/mountpoints/C63')"
        ".then(response=>response.json())"
        ".then(result=>result.mountpoint.enabled===true)"
    )
    page.evaluate("logout()")
    page.wait_for(
        "!document.getElementById('login').hidden"
        " && document.getElementById('account').hidden"
    )
    checks["admin_logout"] = page.evaluate(
        "document.getElementById('status').textContent"
    )
    return checks


def gcj02_from_wgs84(longitude: float, latitude: float) -> tuple[float, float]:
    if (
        longitude < 72.004
        or longitude > 137.8347
        or latitude < 0.8293
        or latitude > 55.8271
    ):
        return longitude, latitude

    def transform_latitude(x: float, y: float) -> float:
        value = (
            -100.0
            + 2.0 * x
            + 3.0 * y
            + 0.2 * y * y
            + 0.1 * x * y
            + 0.2 * math.sqrt(abs(x))
        )
        value += (
            20.0 * math.sin(6.0 * x * math.pi)
            + 20.0 * math.sin(2.0 * x * math.pi)
        ) * 2.0 / 3.0
        value += (
            20.0 * math.sin(y * math.pi)
            + 40.0 * math.sin(y / 3.0 * math.pi)
        ) * 2.0 / 3.0
        value += (
            160.0 * math.sin(y / 12.0 * math.pi)
            + 320.0 * math.sin(y * math.pi / 30.0)
        ) * 2.0 / 3.0
        return value

    def transform_longitude(x: float, y: float) -> float:
        value = (
            300.0
            + x
            + 2.0 * y
            + 0.1 * x * x
            + 0.1 * x * y
            + 0.1 * math.sqrt(abs(x))
        )
        value += (
            20.0 * math.sin(6.0 * x * math.pi)
            + 20.0 * math.sin(2.0 * x * math.pi)
        ) * 2.0 / 3.0
        value += (
            20.0 * math.sin(x * math.pi)
            + 40.0 * math.sin(x / 3.0 * math.pi)
        ) * 2.0 / 3.0
        value += (
            150.0 * math.sin(x / 12.0 * math.pi)
            + 300.0 * math.sin(x / 30.0 * math.pi)
        ) * 2.0 / 3.0
        return value

    delta_latitude = transform_latitude(longitude - 105.0, latitude - 35.0)
    delta_longitude = transform_longitude(longitude - 105.0, latitude - 35.0)
    radians = latitude / 180.0 * math.pi
    magic = 1.0 - 0.00669342162296594323 * math.sin(radians) ** 2
    root = math.sqrt(magic)
    delta_latitude = (
        delta_latitude
        * 180.0
        / (
            (6378245.0 * (1.0 - 0.00669342162296594323) / (magic * root))
            * math.pi
        )
    )
    delta_longitude = (
        delta_longitude
        * 180.0
        / (6378245.0 / root * math.cos(radians) * math.pi)
    )
    return longitude + delta_longitude, latitude + delta_latitude


def haversine_m(
    left_latitude: float,
    left_longitude: float,
    right_latitude: float,
    right_longitude: float,
) -> float:
    radius = 6_371_000.0
    latitude_delta = math.radians(right_latitude - left_latitude)
    longitude_delta = math.radians(right_longitude - left_longitude)
    value = (
        math.sin(latitude_delta / 2.0) ** 2
        + math.cos(math.radians(left_latitude))
        * math.cos(math.radians(right_latitude))
        * math.sin(longitude_delta / 2.0) ** 2
    )
    return radius * 2.0 * math.asin(min(1.0, math.sqrt(value)))


def crtk_map_records() -> list[dict]:
    snapshot = json.loads(CRTK_SNAPSHOT.read_text(encoding="utf-8"))
    return [
        record
        for record in snapshot["records"]
        if record["mountpoint"] != "NEAR"
        and -90.0 <= float(record["latitude"]) <= 90.0
        and -180.0 <= float(record["longitude"]) <= 180.0
    ]


def dense_crtk_subset(records: list[dict]) -> tuple[dict, list[dict]]:
    best_anchor = records[0]
    best_nearby: list[dict] = []
    for anchor in records:
        nearby = [
            record
            for record in records
            if record is not anchor
            and haversine_m(
                float(anchor["latitude"]),
                float(anchor["longitude"]),
                float(record["latitude"]),
                float(record["longitude"]),
            )
            <= 30_000.0
        ]
        if not 3 <= len(nearby) <= 15:
            continue
        if len(nearby) > len(best_nearby):
            best_anchor = anchor
            best_nearby = nearby
    return best_anchor, ([best_anchor] + best_nearby)[:15]


def measure_crtk_map(page: Cdp, coordinate_system: str, mode: str) -> dict:
    records = crtk_map_records()
    features = [
        {
            "type": "Feature",
            "geometry": {
                "type": "Point",
                "coordinates": [
                    float(record["longitude"]),
                    float(record["latitude"]),
                ],
            },
            "properties": {
                "mountpoint": record["mountpoint"],
                "identifier": record["identifier"],
                "format": record["format"],
                "network": record["network"],
                "region": "crtk.net",
                "coverage_m": None,
            },
        }
        for record in records
    ]
    feature_json = json.dumps(features, ensure_ascii=False, separators=(",", ":"))
    page.evaluate(
        "(features=>{window.__crtkMapFeatures=features;"
        "refreshMap=async()=>{};mapData={type:'FeatureCollection',features};"
        "mapCamera.initialized=false;renderMap(mapData);"
        f"return {len(features)};}})({feature_json})"
    )
    page.wait_for("document.querySelectorAll('#map circle').length > 0")
    global_result = page.evaluate(
        "(() => {const circles=[...document.querySelectorAll('#map circle')];"
        "return {circle_count:circles.length,"
        "marker_total:circles.reduce((sum,circle)=>sum+Number(circle.dataset.clusterCount||1),0),"
        "focusable_markers:circles.filter(circle=>circle.tabIndex===0&&"
        "circle.getAttribute('role')==='button').length,"
        "bbox:mapBbox(),zoom:mapCamera.zoom};})()"
    )
    if global_result["marker_total"] != len(features):
        raise RuntimeError(
            f"CRTK global marker count mismatch: {global_result} for {len(features)}"
        )
    if global_result["focusable_markers"] != global_result["circle_count"]:
        raise RuntimeError(
            f"CRTK map markers are not keyboard accessible: {global_result}"
        )

    anchor, subset = dense_crtk_subset(records)
    subset_features = [
        feature
        for feature in features
        if feature["properties"]["mountpoint"]
        in {record["mountpoint"] for record in subset}
    ]
    subset_json = json.dumps(
        subset_features, ensure_ascii=False, separators=(",", ":")
    )
    anchor_longitude = float(anchor["longitude"])
    anchor_latitude = float(anchor["latitude"])
    display_longitude, display_latitude = (
        gcj02_from_wgs84(anchor_longitude, anchor_latitude)
        if coordinate_system == "gcj02"
        else (anchor_longitude, anchor_latitude)
    )
    local_result = page.evaluate(
        "(features=>{mapData={type:'FeatureCollection',features};"
        f"const longitude={display_longitude!r},latitude={display_latitude!r};"
        "mapCamera.centerX=longitudeX(longitude);"
        "mapCamera.centerY=latitudeY(latitude);"
        "mapCamera.zoom=Math.min(9,mapZoomBounds()[1]);"
        "mapCamera.initialized=true;drawMap();"
        "const shell=document.getElementById('map-shell');"
        "return {width:shell.clientWidth,height:shell.clientHeight,"
        "zoom:mapCamera.zoom,centerX:mapCamera.centerX,centerY:mapCamera.centerY,"
        "bbox:mapBbox(),circles:[...document.querySelectorAll('#map circle')]"
        ".map(circle=>({mountpoint:circle.dataset.mountpoint,"
        "longitude:Number(circle.dataset.longitude),latitude:Number(circle.dataset.latitude),"
        "displayLongitude:Number(circle.dataset.displayLongitude),"
        "displayLatitude:Number(circle.dataset.displayLatitude),"
        "x:Number(circle.getAttribute('cx')),y:Number(circle.getAttribute('cy'))}))};})"
        f"({subset_json})"
    )
    page.wait_for(
        "[...document.querySelectorAll('#tile-layer img')].length > 0"
        " && [...document.querySelectorAll('#tile-layer img')]"
        ".every(image=>image.complete&&image.naturalWidth===256"
        "&&image.naturalHeight===256)"
    )
    time.sleep(0.3)
    size = 256.0 * 2.0 ** int(local_result["zoom"])
    left = local_result["centerX"] * size - local_result["width"] / 2.0
    top = local_result["centerY"] * size - local_result["height"] / 2.0
    errors: list[float] = []
    coordinate_errors: list[float] = []
    for circle in local_result["circles"]:
        display_lon, display_lat = (
            gcj02_from_wgs84(circle["longitude"], circle["latitude"])
            if coordinate_system == "gcj02"
            else (circle["longitude"], circle["latitude"])
        )
        expected_x = (display_lon + 180.0) / 360.0 * size - left
        radians = max(
            -85.05112878,
            min(85.05112878, display_lat),
        ) * math.pi / 180.0
        expected_y = (
            1.0
            - math.log(math.tan(radians) + 1.0 / math.cos(radians)) / math.pi
        ) / 2.0 * size - top
        errors.append(
            math.hypot(circle["x"] - expected_x, circle["y"] - expected_y)
        )
        coordinate_errors.append(
            math.hypot(
                circle["displayLongitude"] - display_lon,
                circle["displayLatitude"] - display_lat,
            )
        )
    if not errors:
        raise RuntimeError("CRTK dense subset produced no visible markers")
    control_x, control_y = gcj02_from_wgs84(116.397, 39.909)
    js_control = page.evaluate("wgs84ToGcj02(116.397,39.909)")
    control_error = math.hypot(
        js_control[0] - control_x,
        js_control[1] - control_y,
    )
    control_offset_m = haversine_m(39.909, 116.397, control_y, control_x)
    page.evaluate(
        "document.getElementById('map-shell')"
        ".scrollIntoView({block:'center'}); true"
    )
    time.sleep(0.2)
    screenshot = page.send("Page.captureScreenshot", {"format": "png"})
    screenshot_path = OUTPUT / f"map-{mode}.png"
    screenshot_path.write_bytes(base64.b64decode(screenshot["data"]))
    return {
        "source": str(CRTK_SNAPSHOT.relative_to(ROOT)),
        "feature_count": len(features),
        "global": global_result,
        "dense_anchor": anchor["mountpoint"],
        "dense_subset": len(subset_features),
        "visible_markers": len(local_result["circles"]),
        "local_bbox": local_result["bbox"],
        "max_pixel_error": round(max(errors), 9),
        "mean_pixel_error": round(sum(errors) / len(errors), 9),
        "max_coordinate_error_degrees": round(max(coordinate_errors), 12),
        "gcj02_control_error_degrees": round(control_error, 12),
        "gcj02_beijing_offset_m": round(control_offset_m, 3),
        "screenshot": str(screenshot_path.relative_to(ROOT)),
    }


def capture_amap_china_view(page: Cdp) -> dict:
    page.evaluate(
        "(() => {"
        "const feature={type:'Feature',geometry:{type:'Point',"
        "coordinates:[121.4,31.2]},properties:{mountpoint:'C63',"
        "identifier:'Shanghai map tile control',format:'RTCM 3.3',"
        "network:'RCaster',region:'browser-test',coverage_m:25000}};"
        "mapData={type:'FeatureCollection',features:[feature]};"
        "const point=displayPosition(121.4,31.2);"
        "mapCamera.centerX=longitudeX(point[0]);"
        "mapCamera.centerY=latitudeY(point[1]);"
        "mapCamera.zoom=12;mapCamera.initialized=true;drawMap();"
        "document.getElementById('map-shell')"
        ".scrollIntoView({block:'center'});return true;})()"
    )
    page.wait_for(
        "[...document.querySelectorAll('#tile-layer img')].length > 0"
        " && [...document.querySelectorAll('#tile-layer img')]"
        ".every(image=>image.complete&&image.naturalWidth===256"
        "&&image.naturalHeight===256)"
    )
    time.sleep(0.3)
    screenshot = page.send("Page.captureScreenshot", {"format": "png"})
    screenshot_path = OUTPUT / "map-amap-china.png"
    screenshot_path.write_bytes(base64.b64decode(screenshot["data"]))
    return page.evaluate(
        "(() => {const images=[...document.querySelectorAll('#tile-layer img')];"
        "return {zoom:mapCamera.zoom,count:images.length,"
        "loaded:images.filter(image=>image.naturalWidth===256).length,"
        "hosts:[...new Set(images.map(image=>new URL(image.src).host))],"
        "screenshot:'tools/web-e2e/runs/"
        f"{OUTPUT.name}/map-amap-china.png'}};}})()"
    )


def measure_mobile_layout(page: Cdp, label: str) -> dict:
    page.send(
        "Emulation.setDeviceMetricsOverride",
        {
            "width": 390,
            "height": 844,
            "deviceScaleFactor": 1,
            "mobile": False,
        },
    )
    time.sleep(0.2)
    result = page.evaluate(
        "({innerWidth:window.innerWidth,"
        "scrollWidth:document.documentElement.scrollWidth,"
        "bodyWidth:document.body.scrollWidth,"
        "mapWidth:document.getElementById('map-shell')?.clientWidth||0})"
    )
    screenshot = page.send("Page.captureScreenshot", {"format": "png"})
    path = OUTPUT / f"mobile-{label}.png"
    path.write_bytes(base64.b64decode(screenshot["data"]))
    page.send("Emulation.clearDeviceMetricsOverride")
    if result["scrollWidth"] > result["innerWidth"] + 1:
        raise RuntimeError(f"mobile horizontal overflow in {label}: {result}")
    result["screenshot"] = str(path.relative_to(ROOT))
    return result


def measure_public_touch_map(page: Cdp) -> dict:
    page.send(
        "Emulation.setDeviceMetricsOverride",
        {
            "width": 800,
            "height": 700,
            "deviceScaleFactor": 1,
            "mobile": True,
        },
    )
    page.send(
        "Emulation.setTouchEmulationEnabled",
        {"enabled": True, "maxTouchPoints": 2},
    )
    try:
        page.evaluate(
            "(() => {"
            "mapData={type:'FeatureCollection',features:[]};"
            "mapCamera.centerX=.5;mapCamera.centerY=.5;"
            "mapCamera.zoom=6;mapCamera.initialized=true;drawMap();"
            "document.getElementById('map-shell')"
            ".scrollIntoView({block:'center'});return true;})()"
        )
        time.sleep(0.2)
        start = page.evaluate("mapCamera.zoom")
        rect = page.evaluate(
            "(() => {const rect=document.getElementById('map')"
            ".getBoundingClientRect();"
            "return {left:rect.left,top:rect.top,"
            "width:rect.width,height:rect.height};})()"
        )
        center_x = rect["left"] + rect["width"] / 2
        center_y = rect["top"] + rect["height"] / 2
        page.send(
            "Input.dispatchMouseEvent",
            {
                "type": "mouseWheel",
                "x": center_x,
                "y": center_y,
                "deltaX": 0,
                "deltaY": -1,
            },
        )
        time.sleep(0.1)
        wheeled = page.evaluate(
            "({zoom:mapCamera.zoom,centerX:mapCamera.centerX,"
            "centerY:mapCamera.centerY})"
        )
        page.evaluate(
            "mapCamera.centerX=.5;mapCamera.centerY=.5;"
            "mapCamera.zoom=6;drawMap();true"
        )

        def touch_points(offset: int) -> list[dict]:
            return [
                {
                    "x": center_x - offset,
                    "y": center_y,
                    "id": 11,
                    "radiusX": 2,
                    "radiusY": 2,
                    "force": 1,
                },
                {
                    "x": center_x + offset,
                    "y": center_y,
                    "id": 12,
                    "radiusX": 2,
                    "radiusY": 2,
                    "force": 1,
                },
            ]

        page.send(
            "Input.dispatchTouchEvent",
            {"type": "touchStart", "touchPoints": touch_points(35)},
        )
        page.send(
            "Input.dispatchTouchEvent",
            {"type": "touchMove", "touchPoints": touch_points(80)},
        )
        page.send(
            "Input.dispatchTouchEvent",
            {"type": "touchEnd", "touchPoints": []},
        )
        time.sleep(0.1)
        pinched = page.evaluate(
            "({zoom:mapCamera.zoom,centerX:mapCamera.centerX,"
            "centerY:mapCamera.centerY})"
        )

        page.send(
            "Input.dispatchTouchEvent",
            {
                "type": "touchStart",
                "touchPoints": [
                    {
                        "x": center_x,
                        "y": center_y,
                        "id": 13,
                        "radiusX": 2,
                        "radiusY": 2,
                        "force": 1,
                    }
                ],
            },
        )
        page.send(
            "Input.dispatchTouchEvent",
            {
                "type": "touchMove",
                "touchPoints": [
                    {
                        "x": center_x + 70,
                        "y": center_y + 20,
                        "id": 13,
                        "radiusX": 2,
                        "radiusY": 2,
                        "force": 1,
                    }
                ],
            },
        )
        page.send(
            "Input.dispatchTouchEvent",
            {"type": "touchEnd", "touchPoints": []},
        )
        time.sleep(0.1)
        panned = page.evaluate(
            "({zoom:mapCamera.zoom,centerX:mapCamera.centerX,"
            "centerY:mapCamera.centerY})"
        )
    finally:
        page.send("Emulation.setTouchEmulationEnabled", {"enabled": False})
        page.send("Emulation.clearDeviceMetricsOverride")

    if pinched["zoom"] < start + 1:
        raise RuntimeError(
            f"public map pinch zoom failed: start={start}, result={pinched}"
        )
    if (
        wheeled["zoom"] < start + 1
        or abs(wheeled["centerX"] - 0.5) > 0.001
        or abs(wheeled["centerY"] - 0.5) > 0.001
    ):
        raise RuntimeError(f"public map wheel zoom failed: {wheeled}")
    if (
        abs(pinched["centerX"] - 0.5) > 0.001
        or abs(pinched["centerY"] - 0.5) > 0.001
    ):
        raise RuntimeError(
            f"public map pinch center drifted: {pinched}"
        )
    if (
        abs(panned["centerX"] - pinched["centerX"]) < 0.00001
        or abs(panned["centerY"] - 0.5) < 0.00001
    ):
        raise RuntimeError(
            f"public map touch pan failed: pinch={pinched}, pan={panned}"
        )
    return {
        "start_zoom": start,
        "wheeled": wheeled,
        "pinched": pinched,
        "panned": panned,
    }


def measure_public_directory_pagination(page: Cdp) -> dict:
    return page.evaluate(
        "(async()=>{"
        "const originalFetch=window.fetch;"
        "const records=Array.from({length:250},(_,index)=>({"
        "mountpoint:'PAGE'+String(index).padStart(4,'0'),"
        "format:'RTCM 3.3',region:'pagination-test'}));"
        "window.fetch=(input,options)=>{"
        "const url=typeof input==='string'?input:input.url;"
        "const parsed=new URL(url,location.origin);"
        "if(parsed.pathname==='/api/v1/mountpoints'){"
        "const limit=Number(parsed.searchParams.get('limit')||100);"
        "const cursor=parsed.searchParams.get('cursor');"
        "const start=cursor?records.findIndex(record=>record.mountpoint>cursor):0;"
        "const page=records.slice(Math.max(0,start),Math.max(0,start)+limit);"
        "const next=start+limit<records.length?records[start+limit-1].mountpoint:null;"
        "return Promise.resolve(new Response(JSON.stringify("
        "{mountpoints:page,next_cursor:next}),"
        "{status:200,headers:{'Content-Type':'application/json'}}));}"
        "return originalFetch(input,options)};"
        "try{await load();"
        "return {rows:document.querySelectorAll('#mounts tr').length,"
        "first:document.querySelector('#mounts tr')?.textContent||'',"
        "last:[...document.querySelectorAll('#mounts tr')].at(-1)?.textContent||''};"
        "}finally{window.fetch=originalFetch}})()"
    )


def measure_admin_source_pagination(page: Cdp) -> dict:
    return page.evaluate(
        "(async()=>{"
        "const originalFetch=window.fetch;"
        "const records=Array.from({length:150},(_,index)=>({"
        "mountpoint:'SRC'+String(index).padStart(4,'0'),format:'RTCM 3.3',"
        "format_details:'1005,1074',caster_id:'pagination-caster',"
        "admission:{validation_result:'pass',msm_versions:[4]},region:'pagination-test'}));"
        "window.fetch=(input,options)=>{"
        "const url=typeof input==='string'?input:input.url;"
        "const parsed=new URL(url,location.origin);"
        "if(parsed.pathname==='/admin/v1/sources'){"
        "const limit=Number(parsed.searchParams.get('limit')||100);"
        "const cursor=parsed.searchParams.get('cursor');"
        "const start=cursor?records.findIndex(record=>record.mountpoint>cursor):0;"
        "const page=records.slice(Math.max(0,start),Math.max(0,start)+limit);"
        "const next=start+limit<records.length?records[start+limit-1].mountpoint:null;"
        "return Promise.resolve(new Response(JSON.stringify("
        "{sources:page,next_cursor:next}),"
        "{status:200,headers:{'Content-Type':'application/json'}}));}"
        "return originalFetch(input,options)};"
        "try{await loadSources();"
        "return {rows:document.querySelectorAll('#sources tr').length,"
        "first:document.querySelector('#sources tr')?.textContent||'',"
        "last:[...document.querySelectorAll('#sources tr')].at(-1)?.textContent||''};"
        "}finally{window.fetch=originalFetch}})()"
    )


def measure_admin_hci(page: Cdp) -> dict:
    return page.evaluate(
        "(async()=>{"
        "const status=document.getElementById('status');"
        "const edit=[...document.querySelectorAll('#users tr')]"
        ".find(row=>row.textContent.includes('browser-admin'))"
        ".querySelector('button');"
        "const focusKey=edit.dataset.focusKey||'';"
        "edit.focus();"
        "status.textContent='User saved';"
        "await load();"
        "const focusPreserved=Boolean(focusKey)&&"
        "document.activeElement?.dataset.focusKey===focusKey;"
        "const statusPreserved=status.textContent==='User saved';"
        "const mode=document.getElementById('user-mode');"
        "const cancel=document.getElementById('user-cancel');"
        "edit.click();"
        "const editMode=mode?.textContent||'';"
        "if(cancel)cancel.click();"
        "const resetMode=mode?.textContent||'';"
        "const mountEdit=[...document.querySelectorAll('#mountpoints tr')]"
        ".find(row=>row.textContent.includes('C63')).querySelector('button');"
        "const mountMode=document.getElementById('mount-mode');"
        "const mountCancel=document.getElementById('mount-cancel');"
        "mountEdit.click();"
        "const mountEditMode=mountMode?.textContent||'';"
        "if(mountCancel)mountCancel.click();"
        "const mountResetMode=mountMode?.textContent||'';"
        "return {statusRole:status.getAttribute('role')||'',"
        "statusLive:status.getAttribute('aria-live')||'',"
        "focusPreserved,statusPreserved,editMode,resetMode,"
        "mountEditMode,mountResetMode};})()"
    )


def measure_admin_operation_and_json_hci(page: Cdp) -> dict:
    return page.evaluate(
        "(async()=>{"
        "const actions=[...document.querySelectorAll('#batch-action option')]"
        ".map(option=>option.value);"
        "document.getElementById('mount-name').value='JSONTEST';"
        "document.getElementById('mount-owner').value='owner';"
        "document.getElementById('mount-password').value='Upload!Pass42x';"
        "document.getElementById('mount-source-expectation').value='{bad';"
        "await saveMount();"
        "const jsonValid=document.getElementById('mount-source-expectation')"
        ".getAttribute('aria-invalid');"
        "resetMount();"
        "return {actions,hasCancel:Boolean(document.getElementById('operation-cancel')),"
        "hasRetry:Boolean(document.getElementById('operation-retry')),"
        "jsonInvalid:jsonValid,status:document.getElementById('status').textContent};})()"
    )


def measure_admin_resilience(page: Cdp) -> dict:
    return page.evaluate(
        "(async()=>{"
        "resetMount();"
        "document.getElementById('mount-name').value='VALIDATION';"
        "document.getElementById('mount-owner').value='owner';"
        "document.getElementById('mount-password').value='Upload!Pass42x';"
        "document.getElementById('mount-latitude').value='31.2';"
        "await saveMount();"
        "const coordinateError={lat:document.getElementById('mount-latitude')"
        ".getAttribute('aria-invalid'),lon:document.getElementById('mount-longitude')"
        ".getAttribute('aria-invalid'),message:document.getElementById('mount-validation')"
        ".textContent};"
        "resetMount();"
        "document.getElementById('user-name').value='missingpassword';"
        "await saveUser();"
        "const userError={password:document.getElementById('user-password')"
        ".getAttribute('aria-invalid'),message:document.getElementById('user-validation')"
        ".textContent};"
        "resetUser();"
        "const originalFetch=window.fetch;"
        "window.fetch=(input,options)=>{const url=typeof input==='string'?input:input.url;"
        "const parsed=new URL(url,location.origin);if(parsed.pathname==='/admin/v1/cluster/status')"
        "{return Promise.resolve(new Response(JSON.stringify({code:'UNAVAILABLE',"
        "message:'temporary failure'}),{status:503,headers:{'Content-Type':'application/json'}}))}"
        "return originalFetch(input,options)};"
        "let stale={};try{await load();stale={freshness:document.getElementById('data-freshness')"
        ".textContent,accountHidden:document.getElementById('account').hidden,"
        "status:document.getElementById('status').textContent}}finally{window.fetch=originalFetch}"
        "await load();"
        "const recovered={freshness:document.getElementById('data-freshness').textContent,"
        "accountHidden:document.getElementById('account').hidden};"
        "return {coordinateError,userError,stale,recovered,"
        "upgradeControls:['upgrade-preview','upgrade-start','upgrade-approve',"
        "'upgrade-cancel','upgrade-rollback'].every(id=>Boolean(document.getElementById(id))),"
        "operationWriteControl:document.getElementById('operation-cancel')"
        ".closest('.write-control')!==null};})()"
    )


def measure_api_token_double_submit(page: Cdp) -> dict:
    return page.evaluate(
        "(async()=>{"
        "const before=await api('/admin/v1/api-tokens');"
        "const originalFetch=window.fetch;"
        "window.fetch=(input,options)=>{"
        "const url=typeof input==='string'?input:input.url;"
        "const parsed=new URL(url,location.origin);"
        "if(parsed.pathname==='/admin/v1/api-tokens'&&"
        "(options?.method||'GET')==='POST'){"
        "return new Promise(resolve=>setTimeout(()=>"
        "resolve(originalFetch(input,options)),150));}"
        "return originalFetch(input,options)};"
        "document.getElementById('api-token-name').value='double-submit';"
        "document.getElementById('api-token-expiry').value='60';"
        "try{await Promise.allSettled([createApiToken(),createApiToken()]);}"
        "finally{window.fetch=originalFetch}"
        "const after=await api('/admin/v1/api-tokens');"
        "const created=after.tokens.filter(token=>token.name==='double-submit');"
        "for(const token of created){"
        "await api('/admin/v1/api-tokens/'+encodeURIComponent(token.token_id),"
        "{method:'DELETE'})}"
        "return {before:before.tokens.length,after:after.tokens.length,"
        "created:created.length,secret:document.getElementById('api-token-secret')"
        ".textContent.startsWith('rcaster_')};})()"
    )


def measure_admin_monitor_reconnect(page: Cdp) -> dict:
    page.evaluate("monitorSource('C63')")
    page.wait_for("monitorSocket?.readyState===1", timeout=25)
    page.evaluate("monitorSocket.close()")
    page.wait_for("!document.getElementById('live-retry').hidden")
    page.evaluate("document.getElementById('live-retry').click()")
    page.wait_for("monitorSocket?.readyState===1", timeout=25)
    return page.evaluate(
        "({open:monitorSocket.readyState===1,"
        "retryHidden:document.getElementById('live-retry').hidden,"
        "status:document.getElementById('status').textContent})"
    )


def measure_public_monitor_recovery(page: Cdp) -> dict:
    page.evaluate("socket.close()")
    page.wait_for("!document.getElementById('monitor-retry').hidden")
    page.evaluate(
        "document.getElementById('monitor').textContent='';"
        "document.getElementById('monitor-retry').click()"
    )
    page.wait_for(
        "document.getElementById('monitor')"
        ".textContent.includes('monitor_snapshot')",
        timeout=25,
    )
    reconnect = page.evaluate(
        "({open:socket.readyState===1,"
        "retryHidden:document.getElementById('monitor-retry').hidden,"
        "status:document.getElementById('status').textContent})"
    )
    idle_session = page.evaluate(
        "(async()=>{const original=window.fetch;"
        "window.fetch=(input,options)=>{const url=typeof input==='string'"
        "?input:input.url;if(url.endsWith('/api/v1/auth/session')){return Promise.resolve("
        "new Response(JSON.stringify({code:'UNAUTHENTICATED'}),{status:401,"
        "headers:{'Content-Type':'application/json'}}))}"
        "return original(input,options)};"
        "try{await refreshPublicSession()}finally{window.fetch=original}"
        "return {signedIn,session:document.getElementById('session-status').textContent,"
        "status:document.getElementById('status').textContent};})()"
    )
    page.evaluate(
        "(() => {document.getElementById('username').value='owner';"
        "document.getElementById('password').value='secret';return login();})()"
    )
    page.wait_for("signedIn===true")
    stale = page.evaluate(
        "(async()=>{const original=window.fetch;"
        "window.fetch=(input,options)=>{const url=typeof input==='string'"
        "?input:input.url;const parsed=new URL(url,location.origin);"
        "if(parsed.pathname==='/api/v1/mountpoints'){return Promise.resolve(new Response("
        "JSON.stringify({code:'UNAVAILABLE',message:'temporary failure'}),{status:503,"
        "headers:{'Content-Type':'application/json'}}))}return original(input,options)};"
        "let staleText='';try{await load();staleText=document.getElementById('data-freshness')"
        ".textContent}finally{window.fetch=original}await load();"
        "return {stale:staleText,recovered:document.getElementById('data-freshness').textContent};})()"
    )
    session_expired = page.evaluate(
        "(async()=>{const original=window.fetch;"
        "window.fetch=(input,options)=>{const url=typeof input==='string'"
        "?input:input.url;if(url.includes('/api/v1/monitors/')"
        "&&url.endsWith('/ticket')){return Promise.resolve(new Response("
        "JSON.stringify({message:'session expired'}),{status:401,"
        "headers:{'Content-Type':'application/json'}}))}"
        "return original(input,options)};"
        "try{await monitor('C63')}finally{window.fetch=original}"
        "return document.getElementById('status').textContent;})()"
    )
    page.evaluate(
        "if(socket)socket.close();if(chartTimer)clearInterval(chartTimer);true"
    )
    return {
        "reconnect": reconnect,
        "idleSession": idle_session,
        "stale": stale,
        "sessionExpiredStatus": session_expired,
    }


def exercise_signed_upgrade_browser(
    debug_port: int,
    admin_url: str,
    request_body: dict,
) -> dict:
    page = new_page(debug_port, admin_url)
    try:
        page.wait_for("document.querySelector('#username')")
        page.evaluate(
            "(() => {"
            "document.getElementById('username').value='browser-admin';"
            "document.getElementById('password').value='admin-secret';"
            "return login();"
            "})()"
        )
        page.wait_for(
            "document.getElementById('data-freshness')"
            ".textContent.startsWith('Data current;')"
        )
        navigate_admin(page, "upgrade")
        payload = json.dumps(request_body)
        page.evaluate(
            "document.getElementById('upgrade-json').value="
            + json.dumps(payload)
            + "; true"
        )
        page.evaluate("previewUpgrade()")
        page.wait_for("!document.getElementById('upgrade-start').hidden")
        page.evaluate("startUpgrade()")
        page.wait_for("document.getElementById('upgrade-id').value.length > 0")
        first_id = page.evaluate("document.getElementById('upgrade-id').value")
        first_status = page.evaluate(
            "api('/admin/v1/upgrades/'+encodeURIComponent("
            "document.getElementById('upgrade-id').value))"
            ".then(operation=>operation.status)"
        )
        if first_status != "PENDING_APPROVAL":
            raise RuntimeError(f"upgrade did not await approval: {first_status}")

        page.evaluate(
            "(() => {controlUpgrade('cancel'); return true;})()"
        )
        accept_confirmation(page)
        page.wait_for(
            "api('/admin/v1/upgrades/'+encodeURIComponent("
            "document.getElementById('upgrade-id').value))"
            ".then(operation=>operation.status==='CANCELED')"
        )

        page.evaluate("previewUpgrade()")
        page.wait_for("!document.getElementById('upgrade-start').hidden")
        page.evaluate(
            "(() => {controlUpgrade('rollback'); return true;})()"
        )
        accept_confirmation(page)
        page.wait_for(
            "document.getElementById('upgrade-id').value !== "
            + json.dumps(first_id)
        )
        rollback_id = page.evaluate(
            "document.getElementById('upgrade-id').value"
        )
        rollback_status = page.evaluate(
            "api('/admin/v1/upgrades/'+encodeURIComponent("
            "document.getElementById('upgrade-id').value))"
            ".then(operation=>operation.status)"
        )
        if rollback_status != "PENDING_APPROVAL":
            raise RuntimeError(
                f"rollback did not await approval: {rollback_status}"
            )

        page.evaluate(
            "(() => {controlUpgrade('cancel'); return true;})()"
        )
        accept_confirmation(page)
        page.wait_for(
            "api('/admin/v1/upgrades/'+encodeURIComponent("
            "document.getElementById('upgrade-id').value))"
            ".then(operation=>operation.status==='CANCELED')"
        )

        page.evaluate("previewUpgrade()")
        page.wait_for("!document.getElementById('upgrade-start').hidden")
        page.evaluate("startUpgrade()")
        page.wait_for(
            "document.getElementById('upgrade-id').value !== "
            + json.dumps(rollback_id)
        )
        approval_id = page.evaluate(
            "document.getElementById('upgrade-id').value"
        )
        return {
            "first_id": first_id,
            "first_status": first_status,
            "first_canceled": True,
            "rollback_id": rollback_id,
            "rollback_status": rollback_status,
            "rollback_canceled": True,
            "approval_id": approval_id,
        }
    finally:
        page.close()


def expected_resource_error(url: str, status: int) -> bool:
    return (
        url.endswith("/favicon.ico")
        or url.endswith("/admin/v1/auth/session") and status in (0, 401)
        or url.endswith("/admin/v1/auth/login") and status == 405
        or url.endswith("/admin/v1/config/revisions?limit=20")
        and status in (0, 503)
        or url.endswith("/admin/v1/operations/missing")
    )


class LocalSource:
    def __init__(self, port: int, payload: bytes):
        self.payload = payload
        self.stop = threading.Event()
        self.closed = threading.Event()
        self.error: str | None = None
        self.socket = socket.create_connection(("127.0.0.1", port), timeout=5)
        self.socket.sendall(
            b"SOURCE upload /C63\r\n"
            b"Source-Agent: RCaster-browser-e2e/1.0\r\n\r\n"
        )
        header = bytearray()
        while b"\r\n\r\n" not in header:
            chunk = self.socket.recv(1024)
            if not chunk:
                break
            header.extend(chunk)
        if not bytes(header).startswith(b"ICY 200 OK"):
            raise RuntimeError(f"source rejected: {bytes(header)!r}")
        self.thread = threading.Thread(target=self.run, name="browser-e2e-source")
        self.thread.start()

    def run(self) -> None:
        try:
            while not self.stop.is_set():
                self.socket.sendall(self.payload)
                self.stop.wait(0.5)
        except OSError:
            self.error = "source socket closed"
        finally:
            self.closed.set()

    def close(self) -> None:
        self.stop.set()
        self.socket.close()
        self.thread.join(timeout=3)


class LocalClient:
    def __init__(self, port: int, username: str, password: str):
        self.closed = threading.Event()
        self.socket = socket.create_connection(("127.0.0.1", port), timeout=5)
        credentials = base64.b64encode(f"{username}:{password}".encode()).decode()
        self.socket.sendall(
            (
                "GET /C63 HTTP/1.1\r\n"
                "Host: 127.0.0.1\r\n"
                "Ntrip-Version: Ntrip/2.0\r\n"
                f"Authorization: Basic {credentials}\r\n\r\n"
            ).encode()
        )
        header = bytearray()
        while b"\r\n\r\n" not in header:
            chunk = self.socket.recv(1024)
            if not chunk:
                break
            header.extend(chunk)
        if b" 200 " not in header.split(b"\r\n", 1)[0]:
            raise RuntimeError(f"client rejected: {bytes(header)!r}")
        self.thread = threading.Thread(target=self.run, name="browser-e2e-client")
        self.thread.start()

    def run(self) -> None:
        try:
            while not self.closed.is_set():
                if not self.socket.recv(4096):
                    break
        except OSError:
            pass
        finally:
            self.closed.set()

    def wait_closed(self, timeout: float = 5.0) -> bool:
        return self.closed.wait(timeout)

    def close(self) -> None:
        self.closed.set()
        self.socket.close()
        self.thread.join(timeout=3)


def connect_local_client(
    port: int,
    username: str,
    password: str,
    timeout: float = 10.0,
) -> LocalClient:
    deadline = time.monotonic() + timeout
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            return LocalClient(port, username, password)
        except (OSError, RuntimeError) as error:
            last_error = error
            time.sleep(0.1)
    raise RuntimeError(f"NTRIP client session could not be established: {last_error}")


class AdminProxyServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, address, upstream_port: int, client_context: ssl.SSLContext):
        super().__init__(address, AdminProxyHandler)
        self.upstream_port = upstream_port
        self.client_context = client_context

    def handle_error(self, request, client_address) -> None:
        if isinstance(
            sys.exception(), (BrokenPipeError, ConnectionResetError, ssl.SSLError)
        ):
            return
        super().handle_error(request, client_address)


class AdminProxyHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_args) -> None:
        pass

    def do_GET(self) -> None:
        self.proxy()

    def do_POST(self) -> None:
        self.proxy()

    def do_PATCH(self) -> None:
        self.proxy()

    def do_DELETE(self) -> None:
        self.proxy()

    def proxy(self) -> None:
        length = int(self.headers.get("Content-Length", "0") or "0")
        body = self.rfile.read(length) if length else None
        headers = {
            name: value
            for name, value in self.headers.items()
            if name.lower() not in {"host", "connection", "content-length"}
        }
        headers["Host"] = f"127.0.0.1:{self.server.upstream_port}"
        connection = http.client.HTTPSConnection(
            "127.0.0.1",
            self.server.upstream_port,
            context=self.server.client_context,
            timeout=20,
        )
        try:
            connection.request(self.command, self.path, body=body, headers=headers)
            response = connection.getresponse()
            data = response.read()
            self.send_response(response.status, response.reason)
            for name, value in response.getheaders():
                if name.lower() not in {
                    "connection",
                    "content-length",
                    "transfer-encoding",
                }:
                    self.send_header(name, value)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        except Exception as error:
            data = json.dumps(
                {"code": "PROXY_ERROR", "message": str(error)}
            ).encode()
            self.send_response(502)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        finally:
            connection.close()


def hash_password(password: str) -> str:
    result = subprocess.run(
        [str(BINARY), "hash-password"],
        input=f"{password}\n",
        text=True,
        capture_output=True,
        check=True,
    )
    return result.stdout.strip()


UPGRADE_PRIVATE_KEY = "0b" * 32
UPGRADE_PUBLIC_KEY = (
    "66be7e332c7a453332bd9d0a7f7db055f5c5ef1a06ada66d98b39fb6810c473a"
)


def signed_upgrade_request(temp: Path) -> dict:
    private_key = temp / "upgrade.key"
    private_key.write_text(UPGRADE_PRIVATE_KEY + "\n", encoding="utf-8")
    os.chmod(private_key, 0o600)
    digest = hashlib.sha256(BINARY.read_bytes()).hexdigest()
    manifest = {
        "schema_version": 1,
        "version": "browser-e2e",
        "os": "linux",
        "arch": "x86_64",
        "config_schema": 1,
        "etcd_schema": 1,
        "api_schema": 1,
        "artifact_url": "https://artifacts.example.test/rcaster",
        "artifact_size": BINARY.stat().st_size,
        "artifact_sha256": digest,
    }
    manifest_path = temp / "upgrade-manifest.json"
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    signer = BINARY.with_name("rcaster-upgrade-signer")
    signed = subprocess.run(
        [
            str(signer),
            "--private-key",
            str(private_key),
            "--manifest",
            str(manifest_path),
        ],
        check=True,
        capture_output=True,
        text=True,
    )
    request = json.loads(signed.stdout)
    request.update(
        {
            "nodes": [{"caster_id": "browser-caster", "role": "core"}],
            "max_unavailable_core": 1,
            "max_unavailable_edge": 1,
            "post_upgrade_stability_s": 0,
            "auto_rollback": True,
        }
    )
    return request


def write_accounts(path: Path) -> None:
    now = "2026-11-25T00:00:00Z"
    accounts = {
        "users": [
            {
                "schema_version": 1,
                "mod_revision": 1,
                "user_id": "owner-id",
                "username": "owner",
                "password_hash": hash_password("secret"),
                "auth_version": 1,
                "enabled": True,
                "ntrip_enabled": True,
                "web_enabled": True,
                "role": "user",
                "created_at": now,
                "updated_at": now,
            },
            {
                "schema_version": 1,
                "mod_revision": 1,
                "user_id": "browser-admin",
                "username": "browser-admin",
                "password_hash": hash_password("admin-secret"),
                "auth_version": 1,
                "enabled": True,
                "ntrip_enabled": False,
                "web_enabled": True,
                "role": "admin",
                "created_at": now,
                "updated_at": now,
            },
            {
                "schema_version": 1,
                "mod_revision": 1,
                "user_id": "firefox-admin",
                "username": "firefox-admin",
                "password_hash": hash_password("firefox-secret"),
                "auth_version": 1,
                "enabled": True,
                "ntrip_enabled": False,
                "web_enabled": True,
                "role": "admin",
                "created_at": now,
                "updated_at": now,
            },
        ],
        "mountpoints": [
            {
                "schema_version": 1,
                "mod_revision": 1,
                "mountpoint": "C63",
                "owner_user_id": "owner-id",
                "enabled": True,
                "ntrip1_upload_password_hash": hash_password("upload"),
                "advertise": True,
                "region": "browser-test",
                "latitude": 31.2,
                "longitude": 121.4,
                "coverage_radius_m": 25000.0,
                "created_at": now,
                "updated_at": now,
            }
        ],
    }
    path.write_text(json.dumps(accounts), encoding="utf-8")


def run_test(temp: Path, clustered: bool) -> dict:
    temp.mkdir(parents=True, exist_ok=True)
    ports = free_ports(9 if clustered else 5)
    clear_port, public_port, admin_port, health_port, debug_port = ports[:5]
    etcd_client_port, etcd_peer_port, tls_port, admin_proxy_port = (
        ports[5:] if clustered else (None, None, None, None)
    )
    subprocess.run(
        [
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            str(temp / "server.key"),
            "-out",
            str(temp / "server.crt"),
            "-days",
            "1",
            "-subj",
            "/CN=localhost",
            "-addext",
            "subjectAltName=DNS:localhost,IP:127.0.0.1",
        ],
        check=True,
        capture_output=True,
    )
    os.chmod(temp / "server.key", 0o600)
    if clustered:
        (temp / "client.ext").write_text(
            "basicConstraints=CA:FALSE\nextendedKeyUsage=clientAuth\n",
            encoding="utf-8",
        )
        subprocess.run(
            [
                "openssl",
                "req",
                "-newkey",
                "rsa:2048",
                "-nodes",
                "-keyout",
                str(temp / "client.key"),
                "-out",
                str(temp / "client.csr"),
                "-subj",
                "/CN=rcaster-browser-client",
            ],
            check=True,
            capture_output=True,
        )
        subprocess.run(
            [
                "openssl",
                "x509",
                "-req",
                "-in",
                str(temp / "client.csr"),
                "-CA",
                str(temp / "server.crt"),
                "-CAkey",
                str(temp / "server.key"),
                "-CAcreateserial",
                "-out",
                str(temp / "client.crt"),
                "-days",
                "1",
                "-extfile",
                str(temp / "client.ext"),
            ],
            check=True,
            capture_output=True,
        )
    write_accounts(temp / "accounts.json")
    subprocess.run(
        [
            str(BINARY),
            "import-accounts",
            "--database",
            str(temp / "accounts.redb"),
            "--input",
            str(temp / "accounts.json"),
        ],
        check=True,
        capture_output=True,
    )
    config = {
        "bind": f"127.0.0.1:{clear_port}",
        "public_bind": f"127.0.0.1:{public_port}",
        "admin_bind": f"127.0.0.1:{admin_port}",
        "health_bind": f"127.0.0.1:{health_port}",
        "account_db": "accounts.redb",
        "tls_certificate": "server.crt",
        "tls_private_key": "server.key",
        "tls_expected_names": ["localhost", "127.0.0.1"],
        "client_auth_required": True,
        "client_auth_require_tls": False,
        "source_auth_require_tls": False,
        "head_timeout_ms": 5000,
        "public_map_tiles": {
            "url_template": (
                "https://webrd01.is.autonavi.com/appmaptile"
                "?lang=zh_cn&size=1&scale=1&style=8&x={x}&y={y}&z={z}"
                if clustered
                else "https://a.tile.openstreetmap.fr/osmfr/{z}/{x}/{y}.png"
            ),
            "attribution": "© 高德地图" if clustered else "© OpenStreetMap contributors",
            "min_zoom": 0,
            "max_zoom": 19 if not clustered else 18,
            "coordinate_system": "gcj02" if clustered else "wgs84",
        },
    }
    upgrade_request = None
    if clustered:
        config["cluster"] = {
            "etcd_endpoints": [f"http://127.0.0.1:{etcd_client_port}"],
            "cluster_id": "browser-e2e",
            "caster_id": "browser-caster",
            "runtime_epoch": f"epoch-{time.time_ns()}",
            "relay_endpoint": "127.0.0.1:1",
            "coordinator_tls": {
                "ca_certificate": "server.crt",
                "certificate": "server.crt",
                "private_key": "server.key",
                "server_name": "localhost",
                "service_token": "browser-e2e",
            },
        }
        config["upgrade"] = {
            "trusted_public_keys": [UPGRADE_PUBLIC_KEY],
            "artifact_hosts": ["artifacts.example.test"],
            "require_approval": True,
        }
        upgrade_request = signed_upgrade_request(temp)
    (temp / "caster.json").write_text(json.dumps(config), encoding="utf-8")

    result: dict = {
        "mode": "clustered" if clustered else "standalone",
        "started_at": datetime.now(timezone.utc).isoformat(),
        "checks": {},
        "console_errors": [],
        "network_errors": [],
    }
    etcd = None
    if clustered:
        (temp / "etcd-data").mkdir()
        etcd = subprocess.Popen(
            [
                "/usr/bin/etcd",
                "--name",
                "browser",
                "--data-dir",
                str(temp / "etcd-data"),
                "--listen-client-urls",
                f"http://127.0.0.1:{etcd_client_port}",
                "--advertise-client-urls",
                f"http://127.0.0.1:{etcd_client_port}",
                "--listen-peer-urls",
                f"http://127.0.0.1:{etcd_peer_port}",
                "--initial-advertise-peer-urls",
                f"http://127.0.0.1:{etcd_peer_port}",
                "--initial-cluster",
                f"browser=http://127.0.0.1:{etcd_peer_port}",
                "--initial-cluster-token",
                f"browser-{time.time_ns()}",
                "--initial-cluster-state",
                "new",
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
        wait_http(f"http://127.0.0.1:{etcd_client_port}/health")
        subprocess.run(
            [
                "/usr/bin/etcdctl",
                "--endpoints",
                f"http://127.0.0.1:{etcd_client_port}",
                "put",
                "/rcaster/browser-e2e/config/caster",
                '{"schema_version":1,"generation":1}',
            ],
            check=True,
            capture_output=True,
        )
    caster_log = (temp / "caster.log").open("w+", encoding="utf-8")
    caster = subprocess.Popen(
        [str(BINARY), "serve", "--config", str(temp / "caster.json")],
        cwd=temp,
        stdout=caster_log,
        stderr=subprocess.STDOUT,
        start_new_session=True,
    )
    source = None
    chrome = None
    admin = None
    public = None
    admin_proxy = None
    proxy_thread = None
    clients: list[LocalClient] = []
    try:
        wait_http(f"http://127.0.0.1:{health_port}/health/live")
        wait_http(f"https://127.0.0.1:{public_port}/")
        source_payload = rtcm.payload_for_station(
            rtcm.first_epoch(CAPTURE.read_bytes()),
            63,
            31.2,
            121.4,
        )
        source = LocalSource(clear_port, source_payload)

        profile = temp / "chrome"
        profile.mkdir()
        chrome_home = temp / "home"
        chrome_home.mkdir()
        chrome = subprocess.Popen(
            [
                shutil.which("chromium") or "/usr/bin/chromium",
                "--headless=new",
                "--disable-gpu",
                "--disable-background-networking",
                "--disable-component-update",
                "--disable-default-apps",
                "--disable-sync",
                "--ignore-certificate-errors",
                "--no-first-run",
                "--no-sandbox",
                "--password-store=basic",
                f"--remote-debugging-port={debug_port}",
                f"--user-data-dir={profile}",
                "about:blank",
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
            env={**os.environ, "HOME": str(chrome_home)},
        )
        wait_http(f"http://127.0.0.1:{debug_port}/json/version")
        if clustered:
            client_context = ssl.create_default_context(
                cafile=str(temp / "server.crt")
            )
            client_context.check_hostname = False
            client_context.load_cert_chain(
                str(temp / "client.crt"),
                str(temp / "client.key"),
            )
            admin_proxy = AdminProxyServer(
                ("127.0.0.1", admin_proxy_port),
                admin_port,
                client_context,
            )
            server_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            server_context.load_cert_chain(
                str(temp / "server.crt"),
                str(temp / "server.key"),
            )
            admin_proxy.socket = server_context.wrap_socket(
                admin_proxy.socket,
                server_side=True,
            )
            proxy_thread = threading.Thread(
                target=admin_proxy.serve_forever,
                name="browser-e2e-admin-proxy",
                daemon=True,
            )
            proxy_thread.start()

        if clustered:
            with request_mtls(
                f"https://127.0.0.1:{admin_port}/admin/",
                temp / "server.crt",
                temp / "client.crt",
                temp / "client.key",
            ) as response:
                admin_page = response.read().decode("utf-8")
            assert "RCaster Admin" in admin_page
            with request_mtls(
                f"https://127.0.0.1:{admin_port}/admin/v1/config/status",
                temp / "server.crt",
                temp / "client.crt",
                temp / "client.key",
                "Bearer browser-e2e",
            ) as response:
                config_status = json.loads(response.read())
            assert config_status["available"] is True
            assert config_status["generation"] == 1
            result["checks"]["cluster_mtls_admin_config"] = config_status
        admin_url_port = admin_proxy_port if clustered else admin_port
        admin = new_page(debug_port, f"https://127.0.0.1:{admin_url_port}/admin/")
        result["checks"].update(exercise_admin(admin, clustered))
        if source.error:
            result["checks"]["source_error"] = source.error

        public = new_page(debug_port, f"https://127.0.0.1:{public_port}/")
        public.wait_for(
            "document.getElementById('mounts').textContent.includes('C63')"
        )
        result["checks"]["firefox_smoke"] = run_firefox_smoke(
            f"https://127.0.0.1:{public_port}/",
            f"https://localhost:{admin_url_port}/admin/",
        )
        firefox_smoke = result["checks"]["firefox_smoke"]
        if firefox_smoke.get("available") and (
            "C63" not in firefox_smoke["public"]["mounts"]
            or "C63" not in firefox_smoke["admin"]["sources"]
            or not firefox_smoke["admin"]["freshness"].startswith("Data current;")
            or not firefox_smoke["admin"]["upgradeControls"]
            or not firefox_smoke["admin"]["configPreview"]
        ):
            raise RuntimeError(f"Firefox smoke failed: {firefox_smoke}")
        result["checks"]["public_map_bbox"] = public.evaluate("mapBbox()")
        public.evaluate("refreshMap()")
        result["checks"]["public_map_data"] = public.evaluate(
            "({features:(mapData?.features||[]).length,"
            "sample:(mapData?.features||[])[0]?.properties||null,"
            "zoom:mapCamera.zoom})"
        )
        if result["checks"]["public_map_data"]["zoom"] > 3:
            raise RuntimeError(
                f"public map did not retain the global overview: "
                f"{result['checks']['public_map_data']}"
            )
        public.wait_for("document.querySelectorAll('#map circle').length > 0")
        result["checks"]["public_directory_map"] = public.evaluate(
            "({mounts:document.getElementById('mounts').textContent,"
            "map_points:document.querySelectorAll('#map circle').length})"
        )
        public.wait_for(
            "document.querySelectorAll('#tile-layer img').length > 0"
        )
        public.wait_for(
            "[...document.querySelectorAll('#tile-layer img')]"
            ".every(image=>image.complete)"
        )
        result["checks"]["public_map_tiles"] = public.evaluate(
            "(() => {const images=[...document.querySelectorAll('#tile-layer img')];"
            "return {coordinate_system:tileConfig.coordinate_system,"
            "count:images.length,loaded:images.filter(image=>image.naturalWidth>0).length,"
            "hosts:[...new Set(images.map(image=>new URL(image.src).host))],"
            "attribution:document.getElementById('map-attribution').textContent};})()"
        )
        result["checks"]["public_crtk_map"] = measure_crtk_map(
            public,
            result["checks"]["public_map_tiles"]["coordinate_system"],
            "clustered" if clustered else "standalone",
        )
        if clustered:
            result["checks"]["public_map_amap_china"] = capture_amap_china_view(
                public
            )
        result["checks"]["public_mobile_layout"] = measure_mobile_layout(
            public, "public"
        )
        result["checks"]["public_touch_map"] = measure_public_touch_map(public)
        result["checks"]["public_directory_pagination"] = (
            measure_public_directory_pagination(public)
        )
        if result["checks"]["public_directory_pagination"]["rows"] != 250:
            raise RuntimeError(
                "public directory pagination failed: "
                f"{result['checks']['public_directory_pagination']}"
            )
        public.evaluate("load()")
        public.wait_for(
            "document.getElementById('mounts').textContent.includes('C63')"
        )
        result["checks"]["public_login_result"] = public.evaluate(
            "(() => {"
            "document.getElementById('username').value='owner';"
            "document.getElementById('password').value='secret';"
            "return login().then(() => ({"
            "status:document.getElementById('session-status').textContent,"
            "csrf:Boolean(csrf),signedIn"
            "}));"
            "})()"
        )
        public.wait_for(
            "document.getElementById('session-status')"
            ".textContent.includes('Signed in as owner')"
        )
        public.evaluate("document.querySelector('#mounts button').click(); true")
        public.wait_for(
            "document.getElementById('monitor')"
            ".textContent.includes('monitor_snapshot')",
            timeout=25,
        )
        result["checks"]["public_login_ticket_websocket"] = public.evaluate(
            "(() => {const value=JSON.parse("
            "document.getElementById('monitor').textContent);"
            "return {type:value.type,mountpoint:value.mountpoint,"
            "satellite_count:value.snapshot.profile.satellite_count,"
            "msm_observation_count:value.snapshot.profile.msm_observation_count};"
            "})()"
        )
        result["checks"]["public_monitor_recovery"] = (
            measure_public_monitor_recovery(public)
        )
        if (
            not result["checks"]["public_monitor_recovery"]["reconnect"]["open"]
            or not result["checks"]["public_monitor_recovery"]["reconnect"][
                "retryHidden"
            ]
            or "Live: C63"
            not in result["checks"]["public_monitor_recovery"]["reconnect"]["status"]
            or result["checks"]["public_monitor_recovery"]["idleSession"][
                "signedIn"
            ]
            or "Session expired"
            not in result["checks"]["public_monitor_recovery"]["idleSession"][
                "session"
            ]
            or not result["checks"]["public_monitor_recovery"]["stale"][
                "stale"
            ].startswith("Data stale.")
            or not result["checks"]["public_monitor_recovery"]["stale"][
                "recovered"
            ].startswith("Updated ")
            or "Session expired"
            not in result["checks"]["public_monitor_recovery"][
                "sessionExpiredStatus"
            ]
        ):
            raise RuntimeError(
                f"public monitor recovery failed: "
                f"{result['checks']['public_monitor_recovery']}"
            )
        result["checks"].update(
            exercise_admin_mutations(
                admin,
                clustered,
                clear_port,
                clients,
                source,
            )
        )
        result["checks"]["unified_portal"] = exercise_unified_portal(public)
        with request(f"http://127.0.0.1:{health_port}/metrics") as response:
            metrics_text = response.read().decode("utf-8")
        required_metrics = [
            "rcaster_parser_framing_errors_total",
            "rcaster_parser_resynchronizations_total",
            "rcaster_parser_dropped_bytes_total",
            "rcaster_parser_max_pending_bytes",
            "rcaster_relay_slow_consumers_total",
            "rcaster_etcd_admission_latency_seconds",
            "rcaster_etcd_lease_remaining_seconds",
            "rcaster_etcd_watch_lag_revisions",
            "rcaster_etcd_watch_recoveries_total",
            "rcaster_near_query_latency_seconds",
        ]
        missing_metrics = [
            name for name in required_metrics if name not in metrics_text
        ]
        if missing_metrics:
            raise RuntimeError(f"missing runtime metrics: {missing_metrics}")
        result["checks"]["runtime_metrics"] = required_metrics

        for page in (admin, public):
            if page is None:
                continue
            console_errors, network_errors = browser_problems(page)
            result["console_errors"].extend(console_errors)
            result["network_errors"].extend(network_errors)
        if result["console_errors"] or result["network_errors"]:
            raise RuntimeError(
                "browser errors: "
                + json.dumps(
                    {
                        "console": result["console_errors"],
                        "network": result["network_errors"],
                    }
                )
            )
        if clustered:
            if upgrade_request is None:
                raise RuntimeError("signed upgrade test request is unavailable")
            upgrade_check = exercise_signed_upgrade_browser(
                debug_port,
                f"https://127.0.0.1:{admin_url_port}/admin/",
                upgrade_request,
            )
            approved = approve_upgrade_firefox(
                f"https://localhost:{admin_url_port}/admin/",
                upgrade_check["approval_id"],
            )
            if approved.get("status") != "RUNNING":
                raise RuntimeError(f"upgrade approval failed: {approved}")
            upgrade_check["approved"] = approved
            result["checks"]["signed_upgrade_browser"] = upgrade_check
            caster.wait(timeout=10)
        result["pass"] = True
    except Exception as error:
        result["pass"] = False
        result["error"] = f"{type(error).__name__}: {error}"
        result["traceback"] = traceback.format_exc()
        for name, page in (("admin", admin), ("public", public)):
            if page is not None:
                try:
                    result[f"{name}_state"] = page.evaluate(
                        "({url:location.href,title:document.title,"
                        "body:document.body?.innerText.slice(0,1000)||''})"
                    )
                except Exception:
                    pass
    finally:
        for page in (admin, public):
            if page is not None:
                page.close()
        if source is not None:
            source.close()
        for client in clients:
            client.close()
        if admin_proxy is not None:
            admin_proxy.shutdown()
            admin_proxy.server_close()
        if proxy_thread is not None:
            proxy_thread.join(timeout=3)
        for process in (chrome, caster, etcd):
            if process is not None and process.poll() is None:
                try:
                    os.killpg(process.pid, signal.SIGTERM)
                    process.wait(timeout=5)
                except (ProcessLookupError, subprocess.TimeoutExpired):
                    try:
                        os.killpg(process.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
        caster_log.flush()
        caster_log.seek(0)
        result["caster_log"] = caster_log.read()
        caster_log.close()
        result["finished_at"] = datetime.now(timezone.utc).isoformat()
    return result


def main() -> int:
    if not BINARY.exists():
        raise SystemExit(f"release binary missing: {BINARY}")
    if not CAPTURE.exists():
        raise SystemExit(f"capture missing: {CAPTURE}")
    if shutil.which("chromium") is None:
        raise SystemExit("chromium is required in WSL")
    OUTPUT.mkdir(parents=True, exist_ok=True)
    temp = Path(tempfile.mkdtemp(prefix="rcaster-web-e2e."))
    results: dict[str, dict] = {}
    try:
        for mode, clustered in (("standalone", False), ("clustered", True)):
            try:
                results[mode] = run_test(temp / mode, clustered)
            except Exception as error:
                results[mode] = {
                    "mode": mode,
                    "pass": False,
                    "error": f"{type(error).__name__}: {error}",
                    "checks": {},
                    "console_errors": [],
                    "network_errors": [],
                }
    except Exception as error:
        results["harness"] = {"pass": False, "error": str(error)}
    finally:
        if temp.name.startswith("rcaster-web-e2e.") and temp.parent == Path("/tmp"):
            shutil.rmtree(temp, ignore_errors=True)
    result = {
        "pass": bool(results) and all(item.get("pass") for item in results.values()),
        "modes": results,
        "finished_at": datetime.now(timezone.utc).isoformat(),
    }
    (OUTPUT / "result.json").write_text(
        json.dumps(result, indent=2),
        encoding="utf-8",
    )
    print(
        json.dumps(
            {"output": str(OUTPUT), **result},
            indent=2,
        )
    )
    return 0 if result.get("pass") else 1


if __name__ == "__main__":
    sys.exit(main())
