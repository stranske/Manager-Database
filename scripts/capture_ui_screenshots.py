"""Capture deterministic UI screenshots for CI artifacts."""

from __future__ import annotations

import argparse
import csv
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Literal, Protocol
from urllib.error import HTTPError
from urllib.parse import urljoin, urlsplit
from urllib.request import urlopen

if TYPE_CHECKING:
    from playwright.sync_api import BrowserContext, Request, Route
    from playwright.sync_api import Page as BrowserPage


@dataclass(frozen=True)
class ScreenshotTarget:
    title: str
    visible_text: str
    route: str
    filename: str


SCREENSHOT_TARGETS = [
    ScreenshotTarget("Dashboard", "Holdings Delta", "/index.html", "dashboard.png"),
    ScreenshotTarget("Daily Report", "Filings & Diffs", "/daily-report/", "daily-report.png"),
    ScreenshotTarget("Search", "Universal Search", "/search/", "search.png"),
    ScreenshotTarget("Upload", "Upload Document", "/upload/", "upload.png"),
]


class Page(Protocol):
    def goto(
        self, url: str, *, wait_until: Literal["domcontentloaded"], timeout: int
    ) -> object: ...

    def wait_for_selector(self, selector: str, *, timeout: int) -> object: ...

    def screenshot(self, *, path: str, full_page: bool) -> object: ...


def expected_png_paths(output_dir: Path) -> list[Path]:
    """Return the required screenshot files."""
    return [output_dir / target.filename for target in SCREENSHOT_TARGETS]


def assert_non_empty_pngs(output_dir: Path) -> None:
    """Fail when any expected screenshot is missing or empty."""
    missing_or_empty = [
        path
        for path in expected_png_paths(output_dir)
        if not path.exists() or path.stat().st_size == 0
    ]
    if missing_or_empty:
        formatted = ", ".join(str(path) for path in missing_or_empty)
        raise RuntimeError(f"Missing or empty UI screenshot artifact(s): {formatted}")


def wait_for_ui(base_url: str, *, timeout_s: float = 60.0, interval_s: float = 1.0) -> None:
    """Wait for the static demo server to accept HTTP requests."""
    deadline = time.monotonic() + timeout_s
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            with urlopen(base_url, timeout=interval_s) as response:
                if 200 <= response.status < 300:
                    return
        except HTTPError as exc:
            last_error = exc
        except Exception as exc:
            last_error = exc
        time.sleep(interval_s)
    raise RuntimeError(f"UI did not become reachable at {base_url}: {last_error}")


def _capture_target(
    page: Page, target: ScreenshotTarget, *, base_url: str, output_dir: Path, timeout_ms: int
) -> None:
    url = urljoin(base_url.rstrip("/") + "/", target.route.lstrip("/"))
    page.goto(url, wait_until="domcontentloaded", timeout=timeout_ms)
    try:
        page.wait_for_selector(f"text={target.visible_text}", timeout=timeout_ms)
    except Exception as exc:
        raise RuntimeError(f"{target.title} did not render at {url}") from exc
    page.screenshot(path=str(output_dir / target.filename), full_page=True)


def _verify_journey(page: BrowserPage, target: ScreenshotTarget, *, timeout_ms: int) -> None:
    from playwright.sync_api import expect

    if target.title == "Dashboard":
        expect(page.get_by_text("All Managers Summary", exact=True)).to_be_visible(
            timeout=timeout_ms
        )
    elif target.title == "Daily Report":
        expect(page.get_by_text("Example Cloud Systems", exact=True)).to_be_visible(
            timeout=timeout_ms
        )
        expect(page.get_by_text("Synthetic Energy Holdings", exact=True)).to_be_visible(
            timeout=timeout_ms
        )
        with page.expect_download(timeout=timeout_ms) as event:
            page.get_by_role("button", name="Download CSV", exact=True).click()
        download = event.value
        if download.suggested_filename != "diff_2026-03-15.csv":
            raise RuntimeError(f"Wrong Daily Report download: {download.suggested_filename}")
        with Path(download.path()).open(encoding="utf-8", newline="") as stream:
            rows = list(csv.DictReader(stream))
        actual = {
            (row["name_of_issuer"], row["delta_type"]): (
                float(row["shares_curr"]),
                float(row["value_curr"]),
            )
            for row in rows
        }
        expected = {
            ("Example Cloud Systems", "ADD"): (840, 2_250_000),
            ("Synthetic Energy Holdings", "INCREASE"): (1_200, 4_150_000),
        }
        if len(rows) != 2 or actual != expected:
            raise RuntimeError(f"Unexpected Daily Report CSV rows: {rows!r}")
    elif target.title == "Search":
        field = page.get_by_role(
            "textbox", name="Search managers, filings, holdings, news, and documents"
        )
        field.fill("Example Cloud Systems")
        field.press("Enter")
        expect(page.get_by_text("Example Cloud Systems", exact=False).first).to_be_visible(
            timeout=timeout_ms
        )
        expect(page.get_by_role("heading", name="Results", exact=True)).to_be_visible(
            timeout=timeout_ms
        )
        field.fill("no such synthetic issuer 51986")
        field.press("Enter")
        expect(page.get_by_text("No results found.", exact=True)).to_be_visible(timeout=timeout_ms)
    elif target.title == "Upload":
        content = "Offline smoke fixture: synthetic research note."
        page.locator('input[type="file"]').set_input_files(
            {"name": "offline-smoke.txt", "mimeType": "text/plain", "buffer": content.encode()}
        )
        expect(page.get_by_role("textbox", name="First 500 chars")).to_have_value(
            content, timeout=timeout_ms
        )
        page.get_by_role("button", name="Store Document").click()
        expect(page.get_by_text("Uploaded document ID:", exact=False)).to_be_visible(
            timeout=timeout_ms
        )


def capture_targets(page: Page, *, base_url: str, output_dir: Path, timeout_ms: int) -> None:
    """Require page-specific content before taking each screenshot."""
    output_dir.mkdir(parents=True, exist_ok=True)
    for target in SCREENSHOT_TARGETS:
        _capture_target(
            page, target, base_url=base_url, output_dir=output_dir, timeout_ms=timeout_ms
        )
    assert_non_empty_pngs(output_dir)


def _http_origin(url: str) -> tuple[str, str | None, int] | None:
    parsed = urlsplit(url)
    defaults = {"http": 80, "https": 443}
    if parsed.scheme not in defaults:
        return None
    port = parsed.port
    return (parsed.scheme, parsed.hostname, port if port is not None else defaults[parsed.scheme])


def _capture_journey(
    context: BrowserContext,
    target: ScreenshotTarget,
    *,
    base_url: str,
    output_dir: Path,
    timeout_ms: int,
) -> None:
    origin = _http_origin(base_url)
    invalid_requests: list[str] = []

    def intercept(route: Route) -> None:
        url = route.request.url
        request_origin = _http_origin(url)
        if request_origin is not None and request_origin != origin:
            invalid_requests.append(f"external request: {url}")
            route.abort()
        else:
            route.continue_()

    def record_failed_request(request: Request) -> None:
        if _http_origin(request.url) == origin:
            invalid_requests.append(f"request failed: {request.url}: {request.failure}")

    context.route("**/*", intercept)
    context.on("requestfailed", record_failed_request)
    context.on(
        "response",
        lambda response: (
            invalid_requests.append(f"HTTP {response.status}: {response.url}")
            if response.status >= 400 and urlsplit(response.url).path != "/favicon.ico"
            else None
        ),
    )
    page = context.new_page()
    page.set_default_timeout(timeout_ms)
    page.on("pageerror", lambda error: invalid_requests.append(f"browser error: {error}"))
    _capture_target(page, target, base_url=base_url, output_dir=output_dir, timeout_ms=timeout_ms)
    page.wait_for_load_state("load", timeout=timeout_ms)
    expected_path = urlsplit(
        urljoin(
            base_url.rstrip("/") + "/",
            "" if target.title == "Dashboard" else target.route.lstrip("/"),
        )
    ).path.rstrip("/")
    observed_path = urlsplit(page.url).path.rstrip("/")
    if observed_path != expected_path:
        raise RuntimeError(f"{target.title} opened at unexpected path: {observed_path}")
    _verify_journey(page, target, timeout_ms=timeout_ms)
    exceptions = page.get_by_test_id("stException").all_text_contents()
    if exceptions or invalid_requests:
        raise RuntimeError(f"{target.title} runtime errors: {exceptions + invalid_requests}")
    print(f"Verified {target.title}", flush=True)


def capture_with_playwright(
    *, base_url: str, output_dir: Path, timeout_ms: int, browser_channel: str | None = None
) -> None:
    """Verify the offline analyst journeys and capture real browser screenshots."""
    from playwright.sync_api import sync_playwright

    parsed = urlsplit(base_url)
    if parsed.hostname not in {"127.0.0.1", "localhost", "::1"} or parsed.scheme != "http":
        raise ValueError("Use a loopback HTTP server for the synthetic offline smoke.")
    wait_for_ui(base_url, timeout_s=timeout_ms / 1000)
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(channel=browser_channel)
        try:
            output_dir.mkdir(parents=True, exist_ok=True)
            for target in SCREENSHOT_TARGETS:
                # Each direct route starts as a fresh visitor. Closing its context
                # cannot report a cancellation against a different route.
                context = browser.new_context(
                    viewport={"width": 1440, "height": 1100}, service_workers="block"
                )
                try:
                    _capture_journey(
                        context,
                        target,
                        base_url=base_url,
                        output_dir=output_dir,
                        timeout_ms=timeout_ms,
                    )
                finally:
                    context.close()
            assert_non_empty_pngs(output_dir)
        finally:
            browser.close()


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--output-dir", type=Path, default=Path("artifacts/ui"))
    parser.add_argument("--timeout-ms", type=int, default=90_000)
    parser.add_argument("--browser-channel", help="Use a locally installed browser (e.g. chrome).")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv or sys.argv[1:])
    try:
        capture_with_playwright(
            base_url=args.base_url,
            output_dir=args.output_dir,
            timeout_ms=args.timeout_ms,
            browser_channel=args.browser_channel,
        )
    except Exception as exc:
        print(f"UI screenshot capture failed: {exc}", file=sys.stderr)
        return 1
    print(f"Captured UI screenshots in {args.output_dir}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
