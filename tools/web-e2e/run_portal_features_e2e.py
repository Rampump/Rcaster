#!/usr/bin/env python3
"""Validate portal i18n, map switching, and CRTK STR coordinate rendering."""

from __future__ import annotations

import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from playwright.sync_api import sync_playwright


ROOT = Path(__file__).resolve().parents[2]
SNAPSHOT = Path(
    os.environ.get(
        "RCASTER_STR_SNAPSHOT",
        ROOT / "tools/near-e2e/data/crtk-str-20261125.json",
    )
)
OUTPUT = ROOT / "tools/web-e2e/runs" / datetime.now().strftime("%Y%m%d-%H%M%S")


def crtk_features() -> list[dict]:
    snapshot = json.loads(SNAPSHOT.read_text(encoding="utf-8"))
    features = []
    for record in snapshot["records"]:
        if record["mountpoint"] == "NEAR":
            continue
        latitude = float(record["latitude"])
        longitude = float(record["longitude"])
        if not (-90 <= latitude <= 90 and -180 <= longitude <= 180):
            continue
        features.append(
            {
                "type": "Feature",
                "geometry": {
                    "type": "Point",
                    "coordinates": [longitude, latitude],
                },
                "properties": {
                    "mountpoint": record["mountpoint"],
                    "format": record["format"],
                    "identifier": record.get("identifier") or record["mountpoint"],
                    "network": record.get("network") or "CRTK",
                    "region": record.get("country") or "CRTK",
                    "coverage_m": 0,
                },
            }
        )
    return features


def wait_tiles(page) -> dict:
    wait_until(
        page,
        "document.querySelectorAll('#tile-layer img').length>0"
        "&&[...document.querySelectorAll('#tile-layer img')].every(image=>image.complete)",
        timeout=20_000,
    )
    return page.evaluate(
        "(() => {const images=[...document.querySelectorAll('#tile-layer img')];"
        "return {loaded:images.filter(image=>image.naturalWidth===256"
        "&&image.naturalHeight===256).length,"
        "hosts:[...new Set(images.map(image=>new URL(image.src).host))],"
        "coordinateSystem:tileConfig.coordinate_system,"
        "provider:document.getElementById('map-provider').value};})()"
    )


def wait_until(page, expression: str, timeout: float = 10_000) -> None:
    deadline = time.monotonic() + timeout / 1000
    while time.monotonic() < deadline:
        if page.evaluate(expression):
            return
        time.sleep(0.1)
    raise RuntimeError(f"timed out waiting for: {expression}")


def main() -> int:
    url = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8443/#/map"
    OUTPUT.mkdir(parents=True, exist_ok=True)
    result: dict = {"url": url, "checks": {}, "pass": False}
    errors: list[str] = []
    failed_responses: list[str] = []
    try:
        features = crtk_features()
        result["str_feature_count"] = len(features)
        with sync_playwright() as playwright:
            browser = playwright.chromium.launch(headless=True)
            page = browser.new_page(viewport={"width": 1440, "height": 900})
            page.on(
                "console",
                lambda message: errors.append(message.text)
                if message.type == "error"
                else None,
            )
            page.on(
                "response",
                lambda response: failed_responses.append(
                    f"{response.status} {response.url}"
                )
                if response.status >= 400
                and not response.url.endswith("/favicon.ico")
                else None,
            )
            page.goto(url, wait_until="networkidle")

            page.locator("#portal-language").select_option("zh-CN")
            result["checks"]["chinese"] = page.evaluate(
                "({lang:document.documentElement.lang,"
                "heading:document.querySelector('.map-toolbar h1').textContent,"
                "map:document.querySelector('[data-capability=\"map\"]').textContent.trim(),"
                "stations:document.querySelector('[data-capability=\"stations\"]').textContent.trim(),"
                "freshness:document.getElementById('data-freshness').textContent,"
                "monitorHidden:getComputedStyle(document.querySelector('[data-capability=\"monitor\"]')).display==='none'})"
            )
            chinese = result["checks"]["chinese"]
            if (
                chinese["lang"] != "zh-CN"
                or chinese["heading"] != "在线站点"
                or chinese["map"] != "地图"
                or chinese["stations"] != "站点"
                or chinese["monitorHidden"] is not True
            ):
                raise RuntimeError(f"Chinese localization failed: {chinese}")
            if not chinese["freshness"].startswith("已更新 "):
                raise RuntimeError(
                    f"Chinese freshness was not localized: {chinese}"
                )

            page.locator("#portal-language").select_option("en")
            result["checks"]["english"] = page.evaluate(
                "({lang:document.documentElement.lang,"
                "heading:document.querySelector('.map-toolbar h1').textContent,"
                "login:document.getElementById('portal-login-button').textContent,"
                "freshness:document.getElementById('data-freshness').textContent})"
            )
            english = result["checks"]["english"]
            if (
                english["lang"] != "en"
                or english["heading"] != "Online stations"
                or english["login"] != "Login"
            ):
                raise RuntimeError(f"English localization failed: {english}")
            if not english["freshness"].startswith("Updated "):
                raise RuntimeError(
                    f"English freshness was not localized: {english}"
                )

            options = page.locator("#map-provider option").evaluate_all(
                "options=>options.map(option=>option.value)"
            )
            result["checks"]["providers"] = options
            if "osm" not in options or "amap" not in options:
                raise RuntimeError(f"map providers missing: {options}")

            for provider, coordinate_system, expected_host in [
                ("osm", "wgs84", "a.tile.openstreetmap.fr"),
                ("amap", "gcj02", "webrd01.is.autonavi.com"),
            ]:
                page.locator("#map-provider").select_option(provider)
                wait_until(
                    page,
                    f"tileConfig.coordinate_system==='{coordinate_system}'"
                )
                page.evaluate(
                    "(features=>refreshMap().then(()=>{"
                    "window.__crtkFeatures=features;"
                    "mapCamera.initialized=false;"
                    "renderMap({type:'FeatureCollection',features});}))",
                    features,
                )
                tile_state = wait_tiles(page)
                marker_total = page.evaluate(
                    "[...document.querySelectorAll('#map circle')]"
                    ".reduce((sum,circle)=>sum+Number(circle.dataset.clusterCount||1),0)"
                )
                result["checks"][provider] = {
                    **tile_state,
                    "markerTotal": marker_total,
                }
                if (
                    tile_state["provider"] != provider
                    or tile_state["coordinateSystem"] != coordinate_system
                    or expected_host not in tile_state["hosts"]
                    or tile_state["loaded"] < 1
                    or marker_total != len(features)
                ):
                    raise RuntimeError(
                        f"{provider} STR render failed: {result['checks'][provider]}"
                    )
                page.screenshot(path=str(OUTPUT / f"str-{provider}.png"))

            result["persisted_language"] = page.evaluate(
                "localStorage.getItem('rcaster.locale')"
            )
            result["persisted_provider"] = page.evaluate(
                "localStorage.getItem('rcaster.map-provider')"
            )
            if result["persisted_language"] != "en" or result["persisted_provider"] != "amap":
                raise RuntimeError("portal preferences were not persisted")
            browser.close()
        result["console_errors"] = errors
        result["failed_responses"] = failed_responses
        if errors or failed_responses:
            raise RuntimeError(
                f"browser errors: console={errors}, responses={failed_responses}"
            )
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
