"""Prefect schedule serving registry and accelerated scheduler smoke tests."""

from __future__ import annotations

import importlib
import json
import os
import shutil
import socket
import sqlite3
import subprocess
import sys
import textwrap
import threading
import time
import urllib.request
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pytest

from etl import serve_schedules

ROOT = Path(__file__).resolve().parents[1]

ACCELERATED_DEPLOYMENT_NAME = "schedule-serving-smoke-news"
ACCELERATED_HEADLINE = "Issue 2114 schedule serving smoke headline"
DOCUMENTED_ETL_SERVE_CMD = ["python", "-m", "etl.serve_schedules"]
SCHEDULE_SMOKE_TIMEOUT_SECONDS = 120.0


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


def _reserve_local_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _wait_for_prefect_api(api_url: str, timeout: float = 60.0) -> None:
    os.environ["PREFECT_API_URL"] = api_url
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


def _scheduler_log_shows_completed_run(log_path: Path) -> bool:
    if not log_path.exists():
        return False
    contents = log_path.read_text(encoding="utf-8", errors="replace")
    return "Finished in state Completed()" in contents


def _wait_for_scheduled_news_ingestion(
    *,
    db_path: Path,
    headline: str,
    scheduler_log: Path,
    timeout: float = SCHEDULE_SMOKE_TIMEOUT_SECONDS,
) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if _count_news_headlines(db_path, headline) > 0 and _scheduler_log_shows_completed_run(
            scheduler_log
        ):
            return
        time.sleep(1)
    if _count_news_headlines(db_path, headline) == 0:
        raise AssertionError("Scheduled smoke did not persist the fixture news record")
    raise AssertionError("Fixture news persisted but no completed Prefect flow run was observed")


def _count_news_headlines(db_path: Path, headline: str) -> int:
    with sqlite3.connect(db_path) as conn:
        row = conn.execute(
            "SELECT COUNT(*) FROM news_items WHERE headline = ?",
            (headline,),
        ).fetchone()
    return int(row[0])


def _run_accelerated_scheduler(
    *,
    db_path: Path,
    prefect_home: Path,
    prefect_api_url: str,
    rss_port: int,
    scheduler_log: Path,
    interval_seconds: int = 5,
) -> subprocess.Popen[str]:
    env = os.environ.copy()
    env.update(
        {
            "DB_PATH": str(db_path),
            "NEWS_SOURCES": "rss",
            "NEWS_RSS_FEEDS": f"http://127.0.0.1:{rss_port}/feed.xml",
            "PREFECT_HOME": str(prefect_home),
            "PREFECT_API_URL": prefect_api_url,
        }
    )
    script = textwrap.dedent(f"""
        from datetime import timedelta
        from prefect import serve
        from etl.news_flow import news_flow

        deployment = news_flow.to_deployment(
            {ACCELERATED_DEPLOYMENT_NAME!r},
            interval=timedelta(seconds={interval_seconds}),
        )
        serve(deployment, pause_on_shutdown=False)
        """)
    log_handle = scheduler_log.open("w", encoding="utf-8")
    return subprocess.Popen(
        [sys.executable, "-c", script],
        env=env,
        cwd=ROOT,
        stdout=log_handle,
        stderr=subprocess.STDOUT,
        text=True,
    )


def _schedule_smoke_once(*, db_path: Path) -> int:
    prefect_home = db_path.parent / "prefect_home"
    if prefect_home.exists():
        shutil.rmtree(prefect_home)
    prefect_home.mkdir()

    article_link = f"http://schedule-serving-smoke.example/article-{time.time_ns()}"
    rss_server, rss_port = _start_stub_rss_server(article_link, ACCELERATED_HEADLINE)

    prefect_port = _reserve_local_port()
    prefect_api_url = f"http://127.0.0.1:{prefect_port}/api"
    base_env = os.environ.copy()
    base_env["PREFECT_HOME"] = str(prefect_home)
    base_env["PREFECT_API_URL"] = prefect_api_url
    server_proc = subprocess.Popen(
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
    )
    scheduler_log = db_path.parent / "scheduler.log"
    scheduler_proc: subprocess.Popen[str] | None = None
    try:
        _wait_for_prefect_api(prefect_api_url)
        scheduler_proc = _run_accelerated_scheduler(
            db_path=db_path,
            prefect_home=prefect_home,
            prefect_api_url=prefect_api_url,
            rss_port=rss_port,
            scheduler_log=scheduler_log,
        )
        _wait_for_scheduled_news_ingestion(
            db_path=db_path,
            headline=ACCELERATED_HEADLINE,
            scheduler_log=scheduler_log,
        )
        return _count_news_headlines(db_path, ACCELERATED_HEADLINE)
    finally:
        if scheduler_proc is not None:
            scheduler_proc.terminate()
            scheduler_proc.wait(timeout=15)
        server_proc.terminate()
        server_proc.wait(timeout=15)
        rss_server.shutdown()


@pytest.mark.integration
@pytest.mark.nightly
def test_accelerated_schedule_writes_fixture_news_record(disposable_sqlite_db: Path) -> None:
    count = _schedule_smoke_once(db_path=disposable_sqlite_db)
    assert count == 1
    with sqlite3.connect(disposable_sqlite_db) as conn:
        row = conn.execute(
            "SELECT headline, source FROM news_items WHERE headline = ?",
            (ACCELERATED_HEADLINE,),
        ).fetchone()
    assert row == (ACCELERATED_HEADLINE, "rss")


@pytest.mark.integration
@pytest.mark.nightly
def test_deliberate_break_stopping_scheduler_prevents_new_records(
    disposable_sqlite_db: Path,
) -> None:
    assert _schedule_smoke_once(db_path=disposable_sqlite_db) == 1

    prefect_home = disposable_sqlite_db.parent / "prefect_break_home"
    if prefect_home.exists():
        shutil.rmtree(prefect_home)
    prefect_home.mkdir()

    second_link = f"http://schedule-serving-smoke.example/article-{time.time_ns()}"
    rss_server, rss_port = _start_stub_rss_server(
        second_link,
        f"{ACCELERATED_HEADLINE} second",
        pub_date="Thu, 01 Jan 2026 12:00:00 GMT",
    )
    prefect_port = _reserve_local_port()
    prefect_api_url = f"http://127.0.0.1:{prefect_port}/api"
    base_env = os.environ.copy()
    base_env.update({"PREFECT_HOME": str(prefect_home), "PREFECT_API_URL": prefect_api_url})
    server_proc = subprocess.Popen(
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
    )
    scheduler_proc: subprocess.Popen[str] | None = None
    try:
        _wait_for_prefect_api(prefect_api_url)
        time.sleep(15)
        assert _count_news_headlines(disposable_sqlite_db, f"{ACCELERATED_HEADLINE} second") == 0

        scheduler_log = disposable_sqlite_db.parent / "scheduler-second.log"
        scheduler_proc = _run_accelerated_scheduler(
            db_path=disposable_sqlite_db,
            prefect_home=prefect_home,
            prefect_api_url=prefect_api_url,
            rss_port=rss_port,
            scheduler_log=scheduler_log,
        )
        _wait_for_scheduled_news_ingestion(
            db_path=disposable_sqlite_db,
            headline=f"{ACCELERATED_HEADLINE} second",
            scheduler_log=scheduler_log,
        )
        assert _count_news_headlines(disposable_sqlite_db, ACCELERATED_HEADLINE) == 1
        assert _count_news_headlines(disposable_sqlite_db, f"{ACCELERATED_HEADLINE} second") == 1
    finally:
        if scheduler_proc is not None:
            scheduler_proc.terminate()
            scheduler_proc.wait(timeout=15)
        server_proc.terminate()
        server_proc.wait(timeout=15)
        rss_server.shutdown()


def _docker_compose_binary() -> str | None:
    return shutil.which("docker")


def _build_etl_scheduler_image(compose: str) -> None:
    build = subprocess.run(
        [compose, "compose", "build", "etl"],
        cwd=ROOT,
        check=False,
        capture_output=True,
        text=True,
    )
    if build.returncode != 0:
        pytest.skip(f"docker compose build etl unavailable: {build.stderr[:300]}")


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


def _assert_default_deployments_in_etl_container(compose: str) -> None:
    inspect_cmd = textwrap.dedent("""
        from etl.serve_schedules import deployments_to_serve
        deployments = deployments_to_serve()
        names = sorted(deployment.name for deployment in deployments)
        crons = {
            deployment.name: deployment.schedules[0].schedule.cron
            for deployment in deployments
            if deployment.schedules
        }
        assert names == ["edgar-nightly", "news-hourly"], names
        assert crons["edgar-nightly"] == "0 4 * * *"
        assert crons["news-hourly"] == "0 * * * *"
        """)
    run = subprocess.run(
        [compose, "compose", "run", "--rm", "--no-deps", "-T", "etl", "python", "-c", inspect_cmd],
        cwd=ROOT,
        check=False,
        capture_output=True,
        text=True,
    )
    if run.returncode != 0:
        raise AssertionError(
            "etl container failed default deployment inspection:\n"
            f"stdout={run.stdout}\nstderr={run.stderr}"
        )


@pytest.mark.integration
@pytest.mark.nightly
@pytest.mark.skipif(_docker_compose_binary() is None, reason="docker not available")
def test_scheduler_image_documented_command_exposes_default_schedules() -> None:
    compose = _docker_compose_binary()
    assert compose is not None
    _build_etl_scheduler_image(compose)
    image_id = _etl_image_id(compose)
    assert _image_cmd(image_id) == DOCUMENTED_ETL_SERVE_CMD
    _assert_default_deployments_in_etl_container(compose)


def test_schedule_serving_module_is_importable_without_side_effects() -> None:
    importlib.reload(serve_schedules)
