"""Prefect schedule serving registry and accelerated scheduler smoke tests."""

from __future__ import annotations

import base64
import importlib
import json
import os
import re
import shutil
import socket
import sqlite3
import subprocess
import sys
import textwrap
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Iterator
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Any
from unittest.mock import Mock

import pytest
import yaml
from prefect.server.api.server import create_api_app
from prefect.settings import PREFECT_SERVER_API_AUTH_STRING, temporary_settings
from starlette.testclient import TestClient

from adapters import base as adapter_base
from etl import serve_schedules

ROOT = Path(__file__).resolve().parents[1]

ACCELERATED_HEADLINE = "Issue 2114 schedule serving smoke headline"
ACCELERATED_INTERVAL_SECONDS = 5
DOCUMENTED_ETL_SERVE_CMD = ["python", "-m", "etl.serve_schedules"]
SCHEDULE_SMOKE_TIMEOUT_SECONDS = 120.0


@dataclass(frozen=True)
class ScheduleSmokeEvidence:
    flow_run_id: str
    elapsed_seconds: float
    fixture_row: tuple[Any, ...]


class _StubRssHandler(BaseHTTPRequestHandler):
    rss_xml: str = ""

    def do_GET(self) -> None:  # noqa: N802
        self.send_response(200)
        self.send_header("Content-Type", "application/rss+xml")
        self.end_headers()
        self.wfile.write(type(self).rss_xml.encode())

    def log_message(self, *_args: object) -> None:
        return


def _rss_xml(*, link: str, title: str, pub_date: str = "Wed, 31 Dec 2025 12:00:00 GMT") -> str:
    return textwrap.dedent(f"""\
        <?xml version="1.0"?>
        <rss><channel>
        <item>
          <title>{title}</title>
          <link>{link}</link>
          <pubDate>{pub_date}</pubDate>
          <description>schedule-serving smoke body</description>
        </item>
        </channel></rss>""")


DISPOSABLE_DB_DDL = """
CREATE TABLE IF NOT EXISTS managers (
    manager_id INTEGER PRIMARY KEY,
    name TEXT,
    aliases TEXT
);
CREATE TABLE IF NOT EXISTS news_items (
    news_id INTEGER PRIMARY KEY AUTOINCREMENT,
    manager_id INTEGER,
    published_at TEXT NOT NULL,
    source TEXT NOT NULL,
    headline TEXT NOT NULL,
    url TEXT,
    body_snippet TEXT,
    topics TEXT DEFAULT '[]',
    confidence REAL,
    created_at TEXT DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(url, published_at)
);
CREATE TABLE IF NOT EXISTS watermarks (
    source TEXT PRIMARY KEY,
    latest_published_at TEXT,
    updated_at TEXT
);
"""


@pytest.fixture
def disposable_sqlite_db(tmp_path: Path) -> Iterator[Path]:
    db_path = tmp_path / "schedule_serving.db"
    with sqlite3.connect(db_path) as conn:
        conn.executescript(DISPOSABLE_DB_DDL)
    yield db_path


def test_deployment_registry_matches_etl_flow_modules() -> None:
    serve_schedules.validate_deployment_registry_complete()


def test_registry_validation_fails_when_scheduled_definition_missing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    trimmed = dict(serve_schedules.DEPLOYMENT_REGISTRY)
    trimmed.pop("uk-nightly")
    monkeypatch.setattr(serve_schedules, "DEPLOYMENT_REGISTRY", trimmed)
    with pytest.raises(AssertionError, match="Missing deployment registration"):
        serve_schedules.validate_deployment_registry_complete()


def test_default_and_opt_in_deployment_sets(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(serve_schedules.OPT_IN_ENV_VAR, raising=False)
    default_names = serve_schedules.selected_deployment_names()
    assert default_names == serve_schedules.DEFAULT_DEPLOYMENT_NAMES

    opt_in = {"uk-nightly", "data-quality"}
    monkeypatch.setenv(serve_schedules.OPT_IN_ENV_VAR, "uk-nightly,data-quality")
    enabled = serve_schedules.selected_deployment_names()
    assert enabled == serve_schedules.DEFAULT_DEPLOYMENT_NAMES | opt_in

    all_enabled = serve_schedules.selected_deployment_names(enable_all=True)
    assert all_enabled == set(serve_schedules.DEPLOYMENT_REGISTRY)


def test_disabled_deployments_absent_and_enabled_deployments_served_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv(serve_schedules.OPT_IN_ENV_VAR, raising=False)
    default_deployments = serve_schedules.deployments_to_serve()
    default_names = {deployment.name for deployment in default_deployments}
    assert default_names == serve_schedules.DEFAULT_DEPLOYMENT_NAMES
    assert len(default_names) == len(default_deployments)

    all_deployments = serve_schedules.deployments_to_serve(enable_all=True)
    all_names = [deployment.name for deployment in all_deployments]
    assert len(all_names) == len(set(all_names))
    assert set(all_names) == set(serve_schedules.DEPLOYMENT_REGISTRY)


def test_documented_compose_and_dockerfile_serve_schedules_command() -> None:
    dockerfile = (ROOT / "etl" / "Dockerfile").read_text(encoding="utf-8")
    compose = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    assert 'CMD ["python", "-m", "etl.serve_schedules"]' in dockerfile
    assert 'command: ["python", "-m", "etl.serve_schedules"]' in compose


def test_default_served_deployments_keep_shipped_crons() -> None:
    edgar = serve_schedules.DEPLOYMENT_REGISTRY["edgar-nightly"][0]
    news = serve_schedules.DEPLOYMENT_REGISTRY["news-hourly"][0]
    assert edgar.schedules[0].schedule.cron == "0 4 * * *"
    assert news.schedules[0].schedule.cron == "0 * * * *"


def test_opt_in_env_rejects_unknown_deployment_name() -> None:
    with pytest.raises(ValueError, match="Unknown deployment name"):
        serve_schedules.parse_opt_in_deployment_names("not-a-real-deployment")


def test_parse_opt_in_deployment_names_ignores_whitespace_and_empty_segments() -> None:
    names = serve_schedules.parse_opt_in_deployment_names(" uk-nightly , data-quality , ,")
    assert names == {"uk-nightly", "data-quality"}


def test_main_serves_default_deployments_with_pause_on_shutdown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured: dict[str, Any] = {}

    def fake_serve(*deployments: Any, pause_on_shutdown: bool = False) -> None:
        captured["deployments"] = deployments
        captured["pause_on_shutdown"] = pause_on_shutdown

    monkeypatch.setattr(serve_schedules, "serve", fake_serve)
    monkeypatch.delenv(serve_schedules.OPT_IN_ENV_VAR, raising=False)
    serve_schedules.main()
    names = {deployment.name for deployment in captured["deployments"]}
    assert names == serve_schedules.DEFAULT_DEPLOYMENT_NAMES
    assert captured["pause_on_shutdown"] is True


def test_main_serves_opt_in_deployments_when_env_set(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: dict[str, Any] = {}

    def fake_serve(*deployments: Any, pause_on_shutdown: bool = False) -> None:
        captured["deployments"] = deployments

    monkeypatch.setattr(serve_schedules, "serve", fake_serve)
    monkeypatch.setenv(serve_schedules.OPT_IN_ENV_VAR, "  uk-nightly , ,")
    serve_schedules.main()
    names = {deployment.name for deployment in captured["deployments"]}
    assert names == serve_schedules.DEFAULT_DEPLOYMENT_NAMES | {"uk-nightly"}


def _start_stub_rss_server(
    link: str,
    title: str,
    *,
    pub_date: str = "Wed, 31 Dec 2025 12:00:00 GMT",
) -> tuple[HTTPServer, int]:
    _StubRssHandler.rss_xml = _rss_xml(link=link, title=title, pub_date=pub_date)
    server = HTTPServer(("127.0.0.1", 0), _StubRssHandler)
    port = server.server_address[1]
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server, port


def _update_stub_rss_feed(
    rss_server: HTTPServer,
    *,
    link: str,
    title: str,
    pub_date: str,
) -> int:
    _StubRssHandler.rss_xml = _rss_xml(link=link, title=title, pub_date=pub_date)
    port = rss_server.server_address[1]
    return int(port)


def _reserve_local_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _wait_for_prefect_api(api_url: str, timeout: float = 60.0) -> None:
    health_url = api_url.rstrip("/") + "/health"
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(health_url, timeout=2) as response:
                if response.status == 200:
                    return
        except OSError:
            time.sleep(1)
    raise AssertionError(f"Prefect API did not become healthy at {health_url}")


def _prefect_post_json(api_url: str, path: str, payload: dict[str, Any]) -> list[dict[str, Any]]:
    request_url = api_url.rstrip("/") + path
    body = json.dumps(payload).encode("utf-8")
    request = urllib.request.Request(
        request_url,
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=10) as response:
        parsed = json.loads(response.read().decode("utf-8"))
    if not isinstance(parsed, list):
        raise AssertionError(f"Expected list response from {path}, got {type(parsed)!r}")
    return parsed


def _completed_flow_run_id_from_log(log_path: Path) -> str | None:
    if not log_path.exists():
        return None
    contents = log_path.read_text(encoding="utf-8", errors="replace")
    if "Finished in state Completed()" not in contents:
        return None
    for pattern in (
        r"Flow run '([0-9a-f-]{36})'",
        r"flow_run_id=([0-9a-f-]{36})",
        r"([0-9a-f-]{36}).*Finished in state Completed\(\)",
    ):
        match = re.search(pattern, contents)
        if match:
            return match.group(1)
    return "completed-run-logged"


def _scheduler_log_shows_completed_run(log_path: Path) -> bool:
    if not log_path.exists():
        return False
    contents = log_path.read_text(encoding="utf-8", errors="replace")
    return "Finished in state Completed()" in contents


def _registered_deployment_crons(api_url: str) -> dict[str, str]:
    deployments = _prefect_post_json(api_url, "/deployments/filter", {"limit": 50})
    crons: dict[str, str] = {}
    for item in deployments:
        name = item.get("name")
        if not isinstance(name, str):
            continue
        for entry in item.get("schedules") or []:
            if not isinstance(entry, dict):
                continue
            schedule = entry.get("schedule")
            if not isinstance(schedule, dict):
                continue
            cron = schedule.get("cron")
            if isinstance(cron, str):
                crons[name] = cron
                break
    return crons


def _count_news_headlines(db_path: Path, headline: str) -> int:
    with sqlite3.connect(db_path) as conn:
        row = conn.execute(
            "SELECT COUNT(*) FROM news_items WHERE headline = ?",
            (headline,),
        ).fetchone()
    return int(row[0])


def _read_fixture_news_row(db_path: Path, headline: str) -> tuple[Any, ...]:
    with sqlite3.connect(db_path) as conn:
        row = conn.execute(
            "SELECT headline, source FROM news_items WHERE headline = ?",
            (headline,),
        ).fetchone()
    if row is None:
        raise AssertionError(f"No fixture news row for headline {headline!r}")
    return row


def _scheduler_child_script(*, interval_seconds: int) -> str:
    return textwrap.dedent(f"""
        from datetime import timedelta

        import etl.serve_schedules as serve_schedules
        from etl.news_flow import news_flow

        _interval = {interval_seconds}

        def deployments_to_serve(*, enable_all=False):
            return [
                news_flow.to_deployment(
                    "news-hourly",
                    interval=timedelta(seconds=_interval),
                )
            ]

        serve_schedules.deployments_to_serve = deployments_to_serve
        serve_schedules.main()
        """)


def _run_serve_schedules_scheduler(
    *,
    db_path: Path,
    prefect_home: Path,
    prefect_api_url: str,
    rss_port: int,
    scheduler_log: Path,
    interval_seconds: int = ACCELERATED_INTERVAL_SECONDS,
) -> subprocess.Popen[str]:
    env = os.environ.copy()
    env.pop("DB_URL", None)
    env.pop("PREFECT_API_AUTH_STRING", None)
    env.pop("PREFECT_SERVER_API_AUTH_STRING", None)
    env.update(
        {
            "DB_PATH": str(db_path),
            "NEWS_SOURCES": "rss",
            "NEWS_RSS_FEEDS": f"http://127.0.0.1:{rss_port}/feed.xml",
            "PREFECT_HOME": str(prefect_home),
            "PREFECT_API_URL": prefect_api_url,
        }
    )
    log_handle = scheduler_log.open("w", encoding="utf-8")
    return subprocess.Popen(
        [sys.executable, "-c", _scheduler_child_script(interval_seconds=interval_seconds)],
        env=env,
        cwd=ROOT,
        stdout=log_handle,
        stderr=subprocess.STDOUT,
        text=True,
    )


def _stop_scheduler(proc: subprocess.Popen[str] | None, *, timeout: float = 15.0) -> None:
    if proc is None:
        return
    proc.terminate()
    try:
        proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=timeout)


def _wait_for_scheduled_news_ingestion(
    *,
    db_path: Path,
    headline: str,
    scheduler_log: Path,
    deadline: float,
) -> ScheduleSmokeEvidence:
    started = time.monotonic()
    while time.monotonic() < deadline:
        flow_run_id = _completed_flow_run_id_from_log(scheduler_log)
        if (
            _count_news_headlines(db_path, headline) > 0
            and flow_run_id
            and _scheduler_log_shows_completed_run(scheduler_log)
        ):
            row = _read_fixture_news_row(db_path, headline)
            elapsed = time.monotonic() - started
            return ScheduleSmokeEvidence(
                flow_run_id=flow_run_id,
                elapsed_seconds=elapsed,
                fixture_row=row,
            )
        time.sleep(1)
    if _count_news_headlines(db_path, headline) == 0:
        raise AssertionError("Scheduled smoke did not persist the fixture news record")
    raise AssertionError("Fixture news persisted but no completed Prefect flow run was observed")


def _start_prefect_server(prefect_home: Path, prefect_api_url: str) -> subprocess.Popen[Any]:
    prefect_port = urllib.parse.urlparse(prefect_api_url).port
    if prefect_port is None:
        raise AssertionError(f"Could not parse port from Prefect API URL {prefect_api_url!r}")
    base_env = os.environ.copy()
    base_env.pop("DB_URL", None)
    base_env.pop("PREFECT_API_AUTH_STRING", None)
    base_env.pop("PREFECT_SERVER_API_AUTH_STRING", None)
    base_env.update({"PREFECT_HOME": str(prefect_home), "PREFECT_API_URL": prefect_api_url})
    return subprocess.Popen(
        [
            sys.executable,
            "-m",
            "prefect",
            "server",
            "start",
            "--host",
            "127.0.0.1",
            "--port",
            str(prefect_port),
        ],
        env=base_env,
        cwd=ROOT,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.STDOUT,
        text=True,
    )


def _run_accelerated_smoke(
    *,
    db_path: Path,
    headline: str,
    prefect_home: Path,
    prefect_api_url: str,
    rss_server: HTTPServer,
    rss_port: int,
    scheduler_log: Path,
    deadline: float,
) -> tuple[ScheduleSmokeEvidence, subprocess.Popen[str]]:
    scheduler_proc = _run_serve_schedules_scheduler(
        db_path=db_path,
        prefect_home=prefect_home,
        prefect_api_url=prefect_api_url,
        rss_port=rss_port,
        scheduler_log=scheduler_log,
    )
    evidence = None
    try:
        evidence = _wait_for_scheduled_news_ingestion(
            db_path=db_path,
            headline=headline,
            scheduler_log=scheduler_log,
            deadline=deadline,
        )
    finally:
        if evidence is None:
            _stop_scheduler(scheduler_proc)
    return evidence, scheduler_proc


def test_accelerated_smoke_stops_scheduler_when_ingestion_fails(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    scheduler_proc = Mock(spec=subprocess.Popen)
    monkeypatch.setattr(
        f"{__name__}._run_serve_schedules_scheduler", Mock(return_value=scheduler_proc)
    )
    monkeypatch.setattr(
        f"{__name__}._wait_for_scheduled_news_ingestion",
        Mock(side_effect=AssertionError("fixture ingestion timed out")),
    )

    with pytest.raises(AssertionError, match="fixture ingestion timed out"):
        _run_accelerated_smoke(
            db_path=tmp_path / "schedule_serving.db",
            headline=ACCELERATED_HEADLINE,
            prefect_home=tmp_path / "prefect_home",
            prefect_api_url="http://127.0.0.1:4200/api",
            rss_server=Mock(spec=HTTPServer),
            rss_port=0,
            scheduler_log=tmp_path / "scheduler.log",
            deadline=time.monotonic(),
        )

    scheduler_proc.terminate.assert_called_once_with()
    scheduler_proc.wait.assert_called_once_with(timeout=15.0)


@pytest.mark.integration
@pytest.mark.nightly
def test_accelerated_schedule_writes_fixture_news_record(disposable_sqlite_db: Path) -> None:
    deadline = time.monotonic() + SCHEDULE_SMOKE_TIMEOUT_SECONDS
    prefect_home = disposable_sqlite_db.parent / "prefect_home"
    if prefect_home.exists():
        shutil.rmtree(prefect_home)
    prefect_home.mkdir()

    article_link = f"http://schedule-serving-smoke.example/article-{time.time_ns()}"
    rss_server, rss_port = _start_stub_rss_server(article_link, ACCELERATED_HEADLINE)

    prefect_port = _reserve_local_port()
    prefect_api_url = f"http://127.0.0.1:{prefect_port}/api"
    server_proc = _start_prefect_server(prefect_home, prefect_api_url)
    scheduler_log = disposable_sqlite_db.parent / "scheduler.log"
    scheduler_proc: subprocess.Popen[str] | None = None
    try:
        _wait_for_prefect_api(prefect_api_url)
        evidence, scheduler_proc = _run_accelerated_smoke(
            db_path=disposable_sqlite_db,
            headline=ACCELERATED_HEADLINE,
            prefect_home=prefect_home,
            prefect_api_url=prefect_api_url,
            rss_server=rss_server,
            rss_port=rss_port,
            scheduler_log=scheduler_log,
            deadline=deadline,
        )
        assert evidence.fixture_row == (ACCELERATED_HEADLINE, "rss")
        assert evidence.elapsed_seconds <= SCHEDULE_SMOKE_TIMEOUT_SECONDS
        print(
            "schedule-smoke evidence:",
            {
                "flow_run_id": evidence.flow_run_id,
                "elapsed_seconds": round(evidence.elapsed_seconds, 2),
                "fixture_row": evidence.fixture_row,
            },
        )
    finally:
        _stop_scheduler(scheduler_proc)
        server_proc.terminate()
        server_proc.wait(timeout=15)
        rss_server.shutdown()


@pytest.mark.integration
@pytest.mark.nightly
def test_deliberate_break_stopping_scheduler_prevents_new_records(
    disposable_sqlite_db: Path,
) -> None:
    smoke_deadline = time.monotonic() + SCHEDULE_SMOKE_TIMEOUT_SECONDS
    prefect_home = disposable_sqlite_db.parent / "prefect_break_home"
    if prefect_home.exists():
        shutil.rmtree(prefect_home)
    prefect_home.mkdir()

    first_link = f"http://schedule-serving-smoke.example/article-{time.time_ns()}"
    rss_server, rss_port = _start_stub_rss_server(first_link, ACCELERATED_HEADLINE)
    second_headline = f"{ACCELERATED_HEADLINE} second"

    prefect_port = _reserve_local_port()
    prefect_api_url = f"http://127.0.0.1:{prefect_port}/api"
    server_proc = _start_prefect_server(prefect_home, prefect_api_url)
    scheduler_log = disposable_sqlite_db.parent / "scheduler.log"
    scheduler_proc: subprocess.Popen[str] | None = None
    try:
        _wait_for_prefect_api(prefect_api_url)
        evidence, scheduler_proc = _run_accelerated_smoke(
            db_path=disposable_sqlite_db,
            headline=ACCELERATED_HEADLINE,
            prefect_home=prefect_home,
            prefect_api_url=prefect_api_url,
            rss_server=rss_server,
            rss_port=rss_port,
            scheduler_log=scheduler_log,
            deadline=smoke_deadline,
        )
        assert evidence.fixture_row == (ACCELERATED_HEADLINE, "rss")

        _stop_scheduler(scheduler_proc)
        scheduler_proc = None

        second_link = f"http://schedule-serving-smoke.example/article-{time.time_ns()}"
        _update_stub_rss_feed(
            rss_server,
            link=second_link,
            title=second_headline,
            pub_date="Thu, 01 Jan 2026 12:00:00 GMT",
        )

        stale_deadline = time.monotonic() + (ACCELERATED_INTERVAL_SECONDS * 3)
        while time.monotonic() < stale_deadline:
            if _count_news_headlines(disposable_sqlite_db, second_headline) > 0:
                raise AssertionError("Second headline appeared while scheduler was stopped")
            time.sleep(1)

        with pytest.raises(AssertionError, match="did not persist the fixture news record"):
            _wait_for_scheduled_news_ingestion(
                db_path=disposable_sqlite_db,
                headline=second_headline,
                scheduler_log=disposable_sqlite_db.parent / "scheduler-stopped.log",
                deadline=time.monotonic() + ACCELERATED_INTERVAL_SECONDS * 2,
            )

        scheduler_proc = _run_serve_schedules_scheduler(
            db_path=disposable_sqlite_db,
            prefect_home=prefect_home,
            prefect_api_url=prefect_api_url,
            rss_port=rss_port,
            scheduler_log=disposable_sqlite_db.parent / "scheduler-second.log",
        )
        recovery = _wait_for_scheduled_news_ingestion(
            db_path=disposable_sqlite_db,
            headline=second_headline,
            scheduler_log=disposable_sqlite_db.parent / "scheduler-second.log",
            deadline=time.monotonic() + SCHEDULE_SMOKE_TIMEOUT_SECONDS,
        )
        assert _count_news_headlines(disposable_sqlite_db, ACCELERATED_HEADLINE) == 1
        assert _count_news_headlines(disposable_sqlite_db, second_headline) == 1
        assert recovery.fixture_row == (second_headline, "rss")
    finally:
        _stop_scheduler(scheduler_proc)
        server_proc.terminate()
        server_proc.wait(timeout=15)
        rss_server.shutdown()


def _docker_compose_binary() -> str | None:
    if shutil.which("docker") is None:
        return None
    return shutil.which("docker-compose") or shutil.which("docker")


def _build_etl_scheduler_image(compose: str) -> None:
    build = subprocess.run(
        [compose, "compose", "build", "etl"],
        cwd=ROOT,
        check=False,
        capture_output=True,
        text=True,
    )
    assert build.returncode == 0, f"docker compose build etl failed:\n{build.stderr[:500]}"


def _etl_service_image_reference(compose: str) -> str:
    listed = subprocess.run(
        [compose, "compose", "config", "--images"],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
    )
    for line in listed.stdout.splitlines():
        name = line.strip()
        if name.endswith("-etl"):
            return name
    raise AssertionError("No etl service image in docker compose config --images")


def _etl_image_id(compose: str) -> str:
    image_ref = _etl_service_image_reference(compose)
    inspected = subprocess.run(
        ["docker", "image", "inspect", image_ref, "--format", "{{.Id}}"],
        check=True,
        capture_output=True,
        text=True,
    )
    image_id = inspected.stdout.strip()
    if not image_id:
        raise AssertionError(f"No image id for etl service image {image_ref!r}")
    return image_id


def _image_cmd(image_id: str) -> list[str]:
    inspected = subprocess.run(
        ["docker", "inspect", image_id, "--format", "{{json .Config.Cmd}}"],
        check=True,
        capture_output=True,
        text=True,
    )
    cmd = json.loads(inspected.stdout)
    if not isinstance(cmd, list):
        raise AssertionError(f"Unexpected image Cmd type: {type(cmd)!r}")
    return cmd


def _prefect_api_url_for_container(prefect_port: int) -> tuple[str, list[str]]:
    if sys.platform == "linux":
        return f"http://127.0.0.1:{prefect_port}/api", ["--network=host"]
    host_url = f"http://host.docker.internal:{prefect_port}/api"
    return host_url, ["--add-host=host.docker.internal:host-gateway"]


def _start_etl_scheduler_container(
    image_id: str,
    *,
    prefect_api_url: str,
    extra_run_args: list[str],
) -> str:
    env_pairs = [
        "DB_PATH=/tmp/schedule_serving.db",
        "NEWS_SOURCES=rss",
        "NEWS_RSS_FEEDS=http://127.0.0.1:9/feed.xml",
        "PREFECT_HOME=/prefect",
        f"PREFECT_API_URL={prefect_api_url}",
    ]
    run_cmd = ["docker", "run", "-d", *extra_run_args]
    for pair in env_pairs:
        run_cmd.extend(["-e", pair])
    run_cmd.append(image_id)
    container_id = subprocess.check_output(run_cmd, text=True).strip()
    if not container_id:
        raise AssertionError("docker run did not return a container id")
    return container_id


def _container_is_running(container_id: str) -> bool:
    running = subprocess.check_output(
        ["docker", "inspect", "-f", "{{.State.Running}}", container_id],
        text=True,
    ).strip()
    return running == "true"


def _container_logs(container_id: str) -> str:
    return subprocess.check_output(
        ["docker", "logs", container_id],
        stderr=subprocess.STDOUT,
        text=True,
    )


def _wait_for_registered_default_crons(
    *,
    api_url: str,
    container_id: str,
    timeout: float = 120.0,
) -> dict[str, str]:
    deadline = time.time() + timeout
    crons: dict[str, str] = {}
    last_poll_error: Exception | None = None
    while time.time() < deadline:
        if not _container_is_running(container_id):
            last_logs = _container_logs(container_id)
            raise AssertionError(f"Scheduler container exited during startup:\n{last_logs[-5000:]}")
        try:
            crons = _registered_deployment_crons(api_url)
        except (OSError, AssertionError) as exc:
            last_poll_error = exc
            crons = {}
        if crons.get("edgar-nightly") == "0 4 * * *" and crons.get("news-hourly") == "0 * * * *":
            return crons
        time.sleep(2)
    last_logs = _container_logs(container_id)
    raise AssertionError(
        f"Default deployment crons not registered at {api_url}: {crons!r}\n"
        f"container_logs_tail:\n{last_logs[-5000:]}"
    ) from last_poll_error


@pytest.mark.integration
@pytest.mark.nightly
@pytest.mark.skipif(_docker_compose_binary() is None, reason="docker not available")
def test_scheduler_image_documented_command_exposes_default_schedules() -> None:
    compose = _docker_compose_binary()
    assert compose is not None
    _build_etl_scheduler_image(compose)
    image_id = _etl_image_id(compose)
    assert _image_cmd(image_id) == DOCUMENTED_ETL_SERVE_CMD

    prefect_home = ROOT / ".pytest_cache" / "prefect_scheduler_image_home"
    if prefect_home.exists():
        shutil.rmtree(prefect_home)
    prefect_home.mkdir(parents=True)

    prefect_port = _reserve_local_port()
    prefect_api_url = f"http://127.0.0.1:{prefect_port}/api"
    server_proc = _start_prefect_server(prefect_home, prefect_api_url)
    container_id = ""
    try:
        _wait_for_prefect_api(prefect_api_url)
        container_prefect_url, extra_args = _prefect_api_url_for_container(prefect_port)
        container_id = _start_etl_scheduler_container(
            image_id,
            prefect_api_url=container_prefect_url,
            extra_run_args=extra_args,
        )
        crons = _wait_for_registered_default_crons(
            api_url=prefect_api_url,
            container_id=container_id,
        )
        print("etl-image-startup crons:", crons)
    finally:
        if container_id:
            subprocess.run(["docker", "rm", "-f", container_id], check=False)
        server_proc.terminate()
        server_proc.wait(timeout=15)


def test_serve_schedules_import_does_not_call_serve(monkeypatch: pytest.MonkeyPatch) -> None:
    import prefect

    called: list[Any] = []

    def unexpected_serve(*_args: Any, **_kwargs: Any) -> None:
        called.append(True)

    monkeypatch.setattr(prefect, "serve", unexpected_serve)
    importlib.reload(serve_schedules)
    assert called == []


def _parse_compose_port_host_ip(port_spec: Any) -> tuple[str | None, str]:
    if isinstance(port_spec, dict):
        host_ip = port_spec.get("host_ip")
        target = str(port_spec.get("target", ""))
        return (str(host_ip) if host_ip is not None else None), target
    text = str(port_spec).split("/", 1)[0]
    if text.startswith("["):
        host_part, _, rest = text[1:].partition("]:")
        _, _, target = rest.partition(":")
        return host_part, target
    parts = text.split(":")
    if len(parts) == 3:
        return parts[0], parts[2]
    if len(parts) == 2:
        return None, parts[1]
    return None, parts[0]


def test_compose_prefect_binds_loopback_and_configures_basic_auth(tmp_path: Path) -> None:
    compose = yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    prefect_service = compose["services"]["prefect"]
    etl_service = compose["services"]["etl"]

    ports = prefect_service.get("ports") or []
    assert ports, "prefect service should declare an explicit loopback port mapping"
    parsed_ports = [_parse_compose_port_host_ip(port_spec) for port_spec in ports]
    port_4200_mappings = [(host_ip, target) for host_ip, target in parsed_ports if target == "4200"]
    assert port_4200_mappings, "prefect service must publish target port 4200 on loopback"
    for port_spec, (host_ip, _target) in zip(ports, parsed_ports, strict=True):
        assert host_ip in {
            "127.0.0.1",
            "::1",
        }, f"Prefect ports must bind to loopback only, got {port_spec!r}"

    prefect_env = prefect_service.get("environment") or {}
    etl_env = etl_service.get("environment") or {}
    assert "PREFECT_SERVER_API_AUTH_STRING" in prefect_env
    assert "PREFECT_API_AUTH_STRING" in etl_env
    assert (
        prefect_env["PREFECT_SERVER_API_AUTH_STRING"] == etl_env["PREFECT_API_AUTH_STRING"]
    ), "prefect and etl services must resolve Prefect Basic Auth with identical precedence"

    docker_bin = shutil.which("docker")
    if docker_bin is not None:
        empty_env_file = tmp_path / "empty.env"
        empty_env_file.write_text("", encoding="utf-8")

        def _render_compose_config(
            *,
            server_auth: str | None,
            client_auth: str | None,
        ) -> dict[str, Any]:
            env = os.environ.copy()
            env.pop("PREFECT_SERVER_API_AUTH_STRING", None)
            env.pop("PREFECT_API_AUTH_STRING", None)
            if server_auth is not None:
                env["PREFECT_SERVER_API_AUTH_STRING"] = server_auth
            if client_auth is not None:
                env["PREFECT_API_AUTH_STRING"] = client_auth
            rendered = subprocess.run(
                [
                    docker_bin,
                    "compose",
                    "--env-file",
                    str(empty_env_file),
                    "-f",
                    "docker-compose.yml",
                    "config",
                    "--format",
                    "json",
                ],
                cwd=ROOT,
                env=env,
                check=True,
                capture_output=True,
                text=True,
            )
            return json.loads(rendered.stdout)

        auth_cases = [
            (None, "prefect:client-only-secret", "prefect:client-only-secret"),
            ("prefect:server-only-secret", None, "prefect:server-only-secret"),
            (
                "prefect:server-preferred-secret",
                "prefect:client-fallback-secret",
                "prefect:server-preferred-secret",
            ),
        ]
        for server_auth, client_auth, expected_auth in auth_cases:
            resolved = _render_compose_config(server_auth=server_auth, client_auth=client_auth)
            resolved_prefect = resolved["services"]["prefect"]
            resolved_etl = resolved["services"]["etl"]
            assert (
                resolved_prefect["environment"]["PREFECT_SERVER_API_AUTH_STRING"] == expected_auth
            )
            assert resolved_etl["environment"]["PREFECT_API_AUTH_STRING"] == expected_auth
            resolved_ports = resolved_prefect.get("ports") or []
            resolved_port_4200 = [
                entry for entry in resolved_ports if str(entry.get("target")) == "4200"
            ]
            assert (
                resolved_port_4200
            ), "resolved prefect service must publish target port 4200 on loopback"
            for port_entry in resolved_ports:
                assert port_entry.get("host_ip") in {"127.0.0.1", "::1"}


def test_compose_prefect_command_fails_closed_without_auth_string(tmp_path: Path) -> None:
    compose = yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    raw_command = compose["services"]["prefect"]["command"]
    assert isinstance(raw_command, list) and raw_command

    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    fake_prefect = fake_bin / "prefect"
    fake_prefect.write_text(
        f"#!{sys.executable}\nimport sys\nprint('LAUNCHED:' + ' '.join(sys.argv[1:]))\n",
        encoding="utf-8",
    )
    fake_prefect.chmod(0o755)

    argv = [sys.executable, *raw_command[1:]] if raw_command[0] == "python" else list(raw_command)
    base_env = os.environ.copy()
    base_env["PATH"] = f"{fake_bin}{os.pathsep}{base_env.get('PATH', '')}"

    for invalid_auth in (None, "", "no-colon", ":secret", "user:", " : "):
        env = dict(base_env)
        if invalid_auth is None:
            env.pop("PREFECT_SERVER_API_AUTH_STRING", None)
        else:
            env["PREFECT_SERVER_API_AUTH_STRING"] = invalid_auth
        proc = subprocess.run(
            argv,
            cwd=ROOT,
            env=env,
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
        assert proc.returncode != 0, (
            f"prefect command must fail closed for auth={invalid_auth!r}, "
            f"stdout={proc.stdout!r}, stderr={proc.stderr!r}"
        )
        assert "LAUNCHED:" not in proc.stdout

    valid_env = dict(base_env)
    valid_env["PREFECT_SERVER_API_AUTH_STRING"] = "prefect:test-secret"
    proc = subprocess.run(
        argv,
        cwd=ROOT,
        env=valid_env,
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert proc.stdout.strip() == "LAUNCHED:server start --host 0.0.0.0 --port 4200"


def test_prefect_api_app_enforces_basic_auth_and_keeps_healthcheck_open() -> None:
    auth_string = "prefect:test-secret"
    with temporary_settings({PREFECT_SERVER_API_AUTH_STRING: auth_string}):
        app = create_api_app(ignore_cache=True)
        client = TestClient(app)

        assert client.get("/health").status_code == 200
        assert client.get("/version").status_code == 401
        assert client.post("/deployments/filter", json={"limit": 1}).status_code == 401

        bad_token = base64.b64encode(b"prefect:wrong-secret").decode("utf-8")
        assert (
            client.get("/version", headers={"Authorization": f"Basic {bad_token}"}).status_code
            == 401
        )
        assert (
            client.post(
                "/deployments/filter",
                json={"limit": 1},
                headers={"Authorization": f"Basic {bad_token}"},
            ).status_code
            == 401
        )

        good_token = base64.b64encode(auth_string.encode("utf-8")).decode("utf-8")
        assert (
            client.get("/version", headers={"Authorization": f"Basic {good_token}"}).status_code
            == 200
        )


def test_scheduler_smoke_strips_caller_db_url_and_connects_to_disposable_sqlite(
    monkeypatch: pytest.MonkeyPatch,
    disposable_sqlite_db: Path,
    tmp_path: Path,
) -> None:
    monkeypatch.setenv("DB_URL", "postgresql://postgres:secret@127.0.0.1:5432/prod_db")
    monkeypatch.setenv("PREFECT_API_AUTH_STRING", "prefect:caller-secret")
    monkeypatch.setenv("PREFECT_SERVER_API_AUTH_STRING", "prefect:caller-secret")

    captured_env: dict[str, str] = {}

    def fake_popen(_cmd: Any, *, env: dict[str, str], **_kwargs: Any) -> Mock:
        captured_env.update(env)
        return Mock(spec=subprocess.Popen)

    monkeypatch.setattr(subprocess, "Popen", fake_popen)

    _run_serve_schedules_scheduler(
        db_path=disposable_sqlite_db,
        prefect_home=tmp_path / "prefect_home",
        prefect_api_url="http://127.0.0.1:4200/api",
        rss_port=12345,
        scheduler_log=tmp_path / "scheduler.log",
    )

    class _ForbidPostgres:
        class Error(Exception):
            pass

        @staticmethod
        def connect(url: str, **_kwargs: Any) -> Any:
            raise AssertionError(f"Smoke scheduler must not connect to Postgres DB_URL={url!r}")

    monkeypatch.setattr(adapter_base, "psycopg", _ForbidPostgres)
    if "DB_URL" in captured_env:
        monkeypatch.setenv("DB_URL", captured_env["DB_URL"])
    else:
        monkeypatch.delenv("DB_URL", raising=False)
    monkeypatch.setenv("DB_PATH", captured_env["DB_PATH"])

    conn = adapter_base.connect_db()
    try:
        assert isinstance(conn, sqlite3.Connection)
        db_files = [
            Path(row[2]).resolve() for row in conn.execute("PRAGMA database_list") if row[2]
        ]
        assert disposable_sqlite_db.resolve() in db_files
    finally:
        conn.close()

    assert "DB_URL" not in captured_env
    assert "PREFECT_API_AUTH_STRING" not in captured_env
    assert "PREFECT_SERVER_API_AUTH_STRING" not in captured_env


def test_start_prefect_server_strips_caller_db_url_and_auth_env(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.setenv("DB_URL", "postgresql://postgres:secret@127.0.0.1:5432/prod_db")
    monkeypatch.setenv("PREFECT_API_AUTH_STRING", "prefect:caller-secret")
    monkeypatch.setenv("PREFECT_SERVER_API_AUTH_STRING", "prefect:caller-secret")

    captured_env: dict[str, str] = {}

    def fake_popen(_cmd: Any, *, env: dict[str, str], **_kwargs: Any) -> Mock:
        captured_env.update(env)
        return Mock(spec=subprocess.Popen)

    monkeypatch.setattr(subprocess, "Popen", fake_popen)

    _start_prefect_server(tmp_path / "prefect_home", "http://127.0.0.1:4201/api")

    assert "DB_URL" not in captured_env
    assert "PREFECT_API_AUTH_STRING" not in captured_env
    assert "PREFECT_SERVER_API_AUTH_STRING" not in captured_env
