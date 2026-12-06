from __future__ import annotations

import re
import sys
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from scripts import capture_ui_screenshots
from scripts.capture_ui_screenshots import (
    SCREENSHOT_TARGETS,
    assert_non_empty_pngs,
    capture_targets,
    wait_for_ui,
)


class FakePage:
    def __init__(self) -> None:
        self.urls: list[str] = []
        self.selectors: list[str] = []
        self.paths: list[Path] = []

    def goto(self, url: str, *, wait_until: str, timeout: int) -> None:
        assert wait_until == "domcontentloaded"
        assert timeout == 123
        self.urls.append(url)

    def screenshot(self, *, path: str, full_page: bool) -> None:
        assert full_page is True
        screenshot_path = Path(path)
        screenshot_path.write_bytes(b"png")
        self.paths.append(screenshot_path)

    def wait_for_selector(self, selector: str, *, timeout: int) -> None:
        assert timeout == 123
        self.selectors.append(selector)


class FallbackPage(FakePage):
    def wait_for_selector(self, selector: str, *, timeout: int) -> None:
        super().wait_for_selector(selector, timeout=timeout)
        if selector.startswith("text="):
            raise TimeoutError("sentinel did not render")


def test_fixed_capture_targets_exclude_research() -> None:
    assert [target.title for target in SCREENSHOT_TARGETS] == [
        "Dashboard",
        "Daily Report",
        "Search",
        "Upload",
    ]
    assert "research" not in {target.route.strip("/") for target in SCREENSHOT_TARGETS}


def test_capture_targets_visits_routes_and_requires_non_empty_pngs(tmp_path: Path) -> None:
    page = FakePage()

    capture_targets(page, base_url="http://ui.local/base", output_dir=tmp_path, timeout_ms=123)

    assert page.urls == [
        "http://ui.local/base/index.html",
        "http://ui.local/base/daily-report/",
        "http://ui.local/base/search/",
        "http://ui.local/base/upload/",
    ]
    assert page.selectors == [
        "text=Holdings Delta",
        "text=Filings & Diffs",
        "text=Universal Search",
        "text=Upload Document",
    ]
    assert sorted(path.name for path in page.paths) == [
        "daily-report.png",
        "dashboard.png",
        "search.png",
        "upload.png",
    ]


def test_capture_rejects_shell_without_page_content(tmp_path: Path) -> None:
    page = FallbackPage()

    with pytest.raises(RuntimeError, match="Dashboard did not render"):
        capture_targets(page, base_url="http://ui.local", output_dir=tmp_path, timeout_ms=123)

    assert page.paths == []
    assert page.selectors == ["text=Holdings Delta"]


def test_journey_assertions_use_capture_timeout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    expect = MagicMock()
    monkeypatch.setitem(sys.modules, "playwright.sync_api", SimpleNamespace(expect=expect))
    page = MagicMock()

    csv = tmp_path / "diff_2026-03-15.csv"
    csv.write_text(
        "name_of_issuer,delta_type,shares_curr,value_curr\n"
        "Example Cloud Systems,ADD,840,2250000\n"
        "Synthetic Energy Holdings,INCREASE,1200,4150000\n",
        encoding="utf-8",
    )
    download = page.expect_download.return_value.__enter__.return_value.value
    download.suggested_filename = csv.name
    download.path.return_value = csv
    for target in SCREENSHOT_TARGETS:
        capture_ui_screenshots._verify_journey(page, target, timeout_ms=12_345)

    assertions = expect.return_value
    assert assertions.to_be_visible.call_count == 7
    assert all(
        call.kwargs == {"timeout": 12_345} for call in assertions.to_be_visible.call_args_list
    )
    assert assertions.to_have_value.call_args.kwargs == {"timeout": 12_345}


def test_prior_route_cancellation_does_not_fail_next_route(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    base_url = "http://127.0.0.1:8501"
    sync_playwright = MagicMock()
    browser = sync_playwright.return_value.__enter__.return_value.chromium.launch.return_value
    contexts: list[MagicMock] = []
    handlers: list[dict[str, Callable[[SimpleNamespace], None]]] = []

    def new_context(**kwargs: object) -> MagicMock:
        context = MagicMock()
        contexts.append(context)
        registered: dict[str, Callable[[SimpleNamespace], None]] = {}
        handlers.append(registered)
        context.on.side_effect = registered.__setitem__
        page = context.new_page.return_value
        page.get_by_test_id.return_value.all_text_contents.return_value = []

        def navigate(url: str, **kwargs: object) -> None:
            page.url = base_url + "/" if url.endswith("/index.html") else url
            if url.endswith("/daily-report/"):
                # A deferred event belongs to the Dashboard context, never the next route.
                handlers[0]["requestfailed"](
                    SimpleNamespace(url=f"{base_url}/dashboard-request", failure="net::ERR_ABORTED")
                )

        def screenshot(*, path: str, full_page: bool) -> None:
            Path(path).write_bytes(b"png")

        page.goto.side_effect = navigate
        page.screenshot.side_effect = screenshot
        return context

    browser.new_context.side_effect = new_context
    monkeypatch.setitem(
        sys.modules,
        "playwright.sync_api",
        SimpleNamespace(Request=object, Route=object, sync_playwright=sync_playwright),
    )
    monkeypatch.setattr(capture_ui_screenshots, "wait_for_ui", MagicMock())
    monkeypatch.setattr(capture_ui_screenshots, "_verify_journey", MagicMock())

    capture_ui_screenshots.capture_with_playwright(
        base_url=base_url, output_dir=tmp_path, timeout_ms=123
    )

    assert len(contexts) == len(SCREENSHOT_TARGETS)
    for context in contexts:
        context.close.assert_called_once()


@pytest.mark.parametrize(
    ("request_url", "is_external"),
    [
        ("http://localhost/index.html", False),
        ("http://localhost:80/index.html", False),
        ("http://localhost:81/index.html", True),
        ("https://localhost/index.html", True),
        ("https://offline-smoke.invalid/widget.js", True),
    ],
)
def test_capture_enforces_normalized_http_origin(
    request_url: str, is_external: bool, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    context = MagicMock()
    page = context.new_page.return_value
    page.url = "http://localhost/"
    page.get_by_test_id.return_value.all_text_contents.return_value = []
    route = MagicMock()
    route.request.url = request_url

    def navigate(*args: object, **kwargs: object) -> None:
        pattern, intercept = context.route.call_args.args
        assert pattern == "**/*"
        intercept(route)

    page.goto.side_effect = navigate
    monkeypatch.setattr(capture_ui_screenshots, "_verify_journey", MagicMock())

    def capture() -> None:
        capture_ui_screenshots._capture_journey(
            context,
            SCREENSHOT_TARGETS[0],
            base_url="http://localhost:80",
            output_dir=tmp_path,
            timeout_ms=123,
        )

    if is_external:
        with pytest.raises(RuntimeError, match=re.escape(f"external request: {request_url}")):
            capture()
        route.abort.assert_called_once_with()
        route.continue_.assert_not_called()
    else:
        capture()
        route.continue_.assert_called_once_with()
        route.abort.assert_not_called()


@pytest.mark.parametrize(
    ("base_url", "request_origin"),
    [
        ("http://127.0.0.1:8501", "http://127.0.0.1:8501"),
        ("http://localhost:80", "http://localhost"),
    ],
)
def test_capture_rejects_stylesheet_failure_before_response_headers(
    base_url: str, request_origin: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    stylesheet = f"{request_origin}/design-system/components.css"
    sync_playwright = MagicMock()
    playwright = sync_playwright.return_value.__enter__.return_value
    context = playwright.chromium.launch.return_value.new_context.return_value
    page = context.new_page.return_value
    page.get_by_test_id.return_value.all_text_contents.return_value = []
    handlers: dict[str, Callable[[SimpleNamespace], None]] = {}
    context.on.side_effect = handlers.__setitem__
    verified_journeys: list[str] = []

    def navigate(url: str, **kwargs: object) -> None:
        page.url = base_url + "/" if url.endswith("/index.html") else url
        # A connection reset has no response event, and the page still renders.
        if url.endswith("/index.html") and "requestfailed" in handlers:
            handlers["requestfailed"](
                SimpleNamespace(url=stylesheet, failure="net::ERR_CONNECTION_RESET")
            )

    def screenshot(*, path: str, full_page: bool) -> None:
        Path(path).write_bytes(b"png")

    page.goto.side_effect = navigate
    page.screenshot.side_effect = screenshot
    monkeypatch.setitem(
        sys.modules,
        "playwright.sync_api",
        SimpleNamespace(Request=object, Route=object, sync_playwright=sync_playwright),
    )
    monkeypatch.setattr(capture_ui_screenshots, "wait_for_ui", MagicMock())
    monkeypatch.setattr(
        capture_ui_screenshots,
        "_verify_journey",
        lambda page, target, **kwargs: verified_journeys.append(target.title),
    )

    with pytest.raises(RuntimeError, match=re.escape(f"{stylesheet}: net::ERR_CONNECTION_RESET")):
        capture_ui_screenshots.capture_with_playwright(
            base_url=base_url, output_dir=tmp_path, timeout_ms=123
        )

    assert verified_journeys == ["Dashboard"]


def test_assert_non_empty_pngs_fails_for_missing_or_empty_files(tmp_path: Path) -> None:
    (tmp_path / "dashboard.png").write_bytes(b"png")
    (tmp_path / "daily-report.png").write_bytes(b"")
    (tmp_path / "search.png").write_bytes(b"png")

    with pytest.raises(RuntimeError, match="Missing or empty UI screenshot"):
        assert_non_empty_pngs(tmp_path)


def test_wait_for_ui_retries_until_http_reachable(monkeypatch) -> None:
    calls = {"count": 0}

    class FakeResponse:
        status = 200

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return None

    def fake_urlopen(url: str, timeout: float) -> FakeResponse:
        calls["count"] += 1
        assert url == "http://ui.local"
        assert timeout == 0.1
        if calls["count"] == 1:
            raise OSError("warming")
        return FakeResponse()

    monotonic_values = iter([0.0, 0.0, 0.05, 0.05])
    monkeypatch.setattr("scripts.capture_ui_screenshots.urlopen", fake_urlopen)
    monkeypatch.setattr(
        "scripts.capture_ui_screenshots.time.monotonic", lambda: next(monotonic_values)
    )
    monkeypatch.setattr("scripts.capture_ui_screenshots.time.sleep", lambda seconds: None)

    wait_for_ui("http://ui.local", timeout_s=1.0, interval_s=0.1)

    assert calls["count"] == 2


def test_wait_for_ui_rejects_http_4xx(monkeypatch) -> None:
    from email.message import Message
    from urllib.error import HTTPError

    calls = {"count": 0}

    def fake_urlopen(url: str, timeout: float) -> object:
        calls["count"] += 1
        raise HTTPError(url=url, code=404, msg="not found", hdrs=Message(), fp=None)

    monkeypatch.setattr("scripts.capture_ui_screenshots.urlopen", fake_urlopen)

    with pytest.raises(RuntimeError, match="HTTP Error 404"):
        wait_for_ui("http://ui.local/missing", timeout_s=0.02, interval_s=0.005)
    assert calls["count"] >= 1
