"""Disposable Postgres restore drill (issue #2119).

Runs real ``pg_dump`` / ``pg_restore`` through ``scripts/db_snapshot_restore.py`` with
only ``aws s3 cp`` stubbed to a local directory. Uses ``MGRDB_PG_TEST_URL`` when set;
otherwise probes the standard local pgvector URL, then starts a disposable
``pgvector/pgvector:pg16`` container when Docker is available. PostgreSQL client
tools (``pg_dump``, ``pg_restore``, ``psql``) must be on ``PATH``.

    pytest -q tests/test_restore_drill.py
"""

from __future__ import annotations

import asyncio
import json
import os
import re
import shutil
import socket
import subprocess
import time
import uuid
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

import pytest
import yaml  # type: ignore[import-untyped]
from sqlalchemy.engine import make_url

from scripts import db_snapshot_restore

ROOT = Path(__file__).resolve().parents[1]
SCHEMA_SQL = ROOT / "schema.sql"

FIXTURE_MANAGER_NAME = "RestoreDrill Fund LLC"
FIXTURE_CIK = "0002119001"
FIXTURE_CUSIP = "211911219"
FIXTURE_ISSUER = "Restore Drill Issuer Inc."
DRILL_BUCKET_URI = "s3://manager-db-restore-drill-local"
_PGVECTOR_IMAGE = "pgvector/pgvector:pg16"
_DEFAULT_PG_URL = "postgresql://postgres:postgres@127.0.0.1:5432/postgres"
_DOCKER_CONTAINER_ID: str | None = None


class RestoreDrillError(Exception):
    """Raised when restore drill preconditions or verification fail."""


@dataclass(frozen=True)
class RestoreDrillFixture:
    manager_id: int
    filing_id: int
    manager_name: str
    cusip: str


@dataclass(frozen=True)
class RestoreDrillDatabases:
    source_url: str
    target_url: str
    source_name: str
    target_name: str
    maintenance_url: str


def _require_pg_client_tools() -> None:
    missing = [tool for tool in ("pg_dump", "pg_restore", "psql") if shutil.which(tool) is None]
    if missing:
        pytest.fail(
            "restore drill requires PostgreSQL client tools on PATH "
            f"(missing: {', '.join(missing)})"
        )


def _parse_pg_tool_major(tool: str) -> int:
    proc = subprocess.run([tool, "--version"], capture_output=True, text=True, check=True)
    match = re.search(r"\(PostgreSQL\)\s+(\d+)", proc.stdout)
    if not match:
        pytest.fail(f"restore drill could not parse {tool} version from: {proc.stdout!r}")
    return int(match.group(1))


def _server_major_from_url(url: str) -> int:
    psycopg = pytest.importorskip("psycopg")
    with psycopg.connect(url, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute("SHOW server_version_num")
            server_version_num = int(cur.fetchone()[0])
    return server_version_num // 10000


def _safe_url_display(url: str) -> str:
    return make_url(url).render_as_string(hide_password=True)


def _pg_client_mismatch_message(server_major: int, mismatched: list[str]) -> str:
    return (
        "restore drill requires PostgreSQL client major version "
        f"{server_major} for {', '.join(mismatched)}; install "
        f"postgresql-client-{server_major} (PG 17+ dumps emit transaction_timeout "
        "that PG 16 cannot restore)"
    )


def _restore_drill_strict_pg_client() -> bool:
    return os.environ.get("MGRDB_RESTORE_DRILL_STRICT_PG_CLIENT", "").strip().lower() in {
        "1",
        "true",
        "yes",
    }


def _require_pg_client_matches_server(server_major: int) -> None:
    mismatched: list[str] = []
    for tool in ("pg_dump", "pg_restore"):
        if _parse_pg_tool_major(tool) != server_major:
            mismatched.append(tool)
    if mismatched:
        message = _pg_client_mismatch_message(server_major, mismatched)
        if _restore_drill_strict_pg_client():
            pytest.fail(message)
        pytest.skip(message)


def _probe_live_pg_url(url: str, *, timeout_s: float = 3.0) -> bool:
    psycopg = pytest.importorskip("psycopg")
    deadline = time.monotonic() + timeout_s
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            with psycopg.connect(url, connect_timeout=1) as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT 1")
                    cur.execute(
                        "SELECT 1 FROM pg_available_extensions WHERE name = %s",
                        ("vector",),
                    )
                    if cur.fetchone() is None:
                        raise RuntimeError("pgvector extension is not available")
            return True
        except Exception as exc:  # noqa: BLE001 — probe loop
            last_error = exc
            time.sleep(0.25)
    if last_error is not None:
        print(
            f"restore-drill postgres probe failed for {_safe_url_display(url)!r}: {last_error}",
            flush=True,
        )
    return False


def _candidate_probe_urls() -> list[str]:
    urls: list[str] = []
    configured = os.environ.get("MGRDB_PG_TEST_URL", "").strip()
    if configured:
        urls.append(configured)
        return urls
    urls.append(_DEFAULT_PG_URL)
    user = os.environ.get("USER", "").strip()
    if user:
        urls.append(f"postgresql://{user}@127.0.0.1:5432/postgres")
    return urls


def _pick_free_tcp_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _docker_bin() -> str | None:
    found = shutil.which("docker")
    if found:
        return found
    for candidate in (
        "/usr/local/bin/docker",
        "/opt/homebrew/bin/docker",
        "/Applications/Docker.app/Contents/Resources/bin/docker",
    ):
        if os.path.isfile(candidate) and os.access(candidate, os.X_OK):
            return candidate
    return None


def _start_docker_pgvector() -> str:
    global _DOCKER_CONTAINER_ID
    docker = _docker_bin()
    if docker is None:
        pytest.fail(
            "restore drill needs Postgres: set MGRDB_PG_TEST_URL or run Docker "
            f"to launch {_PGVECTOR_IMAGE}"
        )
    port = _pick_free_tcp_port()
    proc = subprocess.run(
        [
            docker,
            "run",
            "-d",
            "--rm",
            "-p",
            f"127.0.0.1:{port}:5432",
            "-e",
            "POSTGRES_PASSWORD=postgres",
            _PGVECTOR_IMAGE,
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        pytest.fail(
            "restore drill could not start disposable pgvector container: "
            + (proc.stderr or proc.stdout or "unknown docker error").strip()
        )
    container_id = proc.stdout.strip()
    if not container_id:
        pytest.fail("docker run returned no container id for restore drill")
    _DOCKER_CONTAINER_ID = container_id
    url = f"postgresql://postgres:postgres@127.0.0.1:{port}/postgres"
    if not _probe_live_pg_url(url, timeout_s=60.0):
        _stop_docker_pgvector()
        pytest.fail("restore drill timed out waiting for disposable pgvector postgres")
    print(f"restore-drill started disposable pgvector on {url}", flush=True)
    return url


def _stop_docker_pgvector() -> None:
    global _DOCKER_CONTAINER_ID
    container_id = _DOCKER_CONTAINER_ID
    if not container_id:
        return
    docker = _docker_bin()
    if docker is None:
        return
    proc = subprocess.run(
        [docker, "rm", "-f", container_id],
        check=False,
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        err = (proc.stderr or proc.stdout or "unknown docker error").strip()
        print(
            f"restore-drill failed to stop disposable pgvector container "
            f"{container_id[:12]}: {err}",
            flush=True,
        )
        return
    _DOCKER_CONTAINER_ID = None
    print(f"restore-drill stopped disposable pgvector container {container_id[:12]}", flush=True)


def _resolve_pg_test_url() -> str:
    if os.environ.get("CI") and not os.environ.get("MGRDB_PG_TEST_URL", "").strip():
        pytest.skip(
            "restore drill in CI requires MGRDB_PG_TEST_URL and matching PostgreSQL "
            "client tools (see postgres-integration job in .github/workflows/ci.yml)"
        )
    for candidate in _candidate_probe_urls():
        if _probe_live_pg_url(candidate):
            os.environ["MGRDB_PG_TEST_URL"] = candidate
            _require_pg_client_matches_server(_server_major_from_url(candidate))
            return candidate
    configured = os.environ.get("MGRDB_PG_TEST_URL", "").strip()
    if configured:
        pytest.fail(
            f"MGRDB_PG_TEST_URL is set but not reachable: {_safe_url_display(configured)!r}"
        )
    _require_pg_client_matches_server(16)
    url = _start_docker_pgvector()
    os.environ["MGRDB_PG_TEST_URL"] = url
    return url


def _url_with_database(base_url: str, database: str) -> str:
    return make_url(base_url).set(database=database).render_as_string(hide_password=False)


def _maintenance_url(pg_test_url: str) -> str:
    parsed = make_url(pg_test_url)
    maintenance_db = parsed.database or "postgres"
    return parsed.set(database=maintenance_db).render_as_string(hide_password=False)


def _create_pair(pg_test_url: str) -> RestoreDrillDatabases:
    suffix = uuid.uuid4().hex[:10]
    source_name = f"mgrdb_r2119_src_{suffix}"
    target_name = f"mgrdb_r2119_tgt_{suffix}"
    maintenance = _maintenance_url(pg_test_url)
    psycopg = pytest.importorskip("psycopg")
    with psycopg.connect(maintenance, autocommit=True) as conn:
        conn.execute(f'CREATE DATABASE "{source_name}"')
        try:
            conn.execute(f'CREATE DATABASE "{target_name}"')
        except Exception:
            conn.execute(f'DROP DATABASE IF EXISTS "{source_name}" WITH (FORCE)')
            raise
    return RestoreDrillDatabases(
        source_url=_url_with_database(pg_test_url, source_name),
        target_url=_url_with_database(pg_test_url, target_name),
        source_name=source_name,
        target_name=target_name,
        maintenance_url=maintenance,
    )


def _drop_databases(pair: RestoreDrillDatabases) -> None:
    psycopg = pytest.importorskip("psycopg")
    with psycopg.connect(pair.maintenance_url, autocommit=True) as conn:
        conn.execute(f'DROP DATABASE IF EXISTS "{pair.target_name}" WITH (FORCE)')
        conn.execute(f'DROP DATABASE IF EXISTS "{pair.source_name}" WITH (FORCE)')
    print(
        f"restore-drill teardown: dropped source={pair.source_name} target={pair.target_name}",
        flush=True,
    )


def _apply_schema(db_url: str) -> None:
    subprocess.run(
        ["psql", db_url, "-v", "ON_ERROR_STOP=1", "-f", str(SCHEMA_SQL)],
        check=True,
        capture_output=True,
        text=True,
    )


def _seed_source(conn: Any) -> RestoreDrillFixture:
    with conn.cursor() as cur:
        cur.execute(
            "INSERT INTO managers(name, cik) VALUES (%s, %s) RETURNING manager_id",
            (FIXTURE_MANAGER_NAME, FIXTURE_CIK),
        )
        manager_id = int(cur.fetchone()[0])
        cur.execute(
            """
            INSERT INTO filings(manager_id, type, period_end, filed_date, source, url, raw_key)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            RETURNING filing_id
            """,
            (
                manager_id,
                "13F-HR",
                date(2026, 6, 30),
                date(2026, 7, 15),
                "sec",
                "https://example.com/restore-drill/filing",
                "restore-drill-filing-key",
            ),
        )
        filing_id = int(cur.fetchone()[0])
        cur.execute(
            """
            INSERT INTO holdings(filing_id, cusip, name_of_issuer, shares, value_usd)
            VALUES (%s, %s, %s, %s, %s)
            """,
            (filing_id, FIXTURE_CUSIP, FIXTURE_ISSUER, 2119, 211900.0),
        )
    conn.commit()
    fixture = RestoreDrillFixture(
        manager_id=manager_id,
        filing_id=filing_id,
        manager_name=FIXTURE_MANAGER_NAME,
        cusip=FIXTURE_CUSIP,
    )
    print(
        "restore-drill fixture identity:",
        json.dumps(
            {
                "manager_id": fixture.manager_id,
                "filing_id": fixture.filing_id,
                "manager_name": fixture.manager_name,
                "cik": FIXTURE_CIK,
                "cusip": fixture.cusip,
                "issuer": FIXTURE_ISSUER,
            },
            sort_keys=True,
        ),
        flush=True,
    )
    return fixture


def _install_s3_stub(monkeypatch: pytest.MonkeyPatch, store_root: Path) -> None:
    store_root.mkdir(parents=True, exist_ok=True)
    real_run = subprocess.run

    def _run(command: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        if len(command) >= 4 and command[0:3] == ["aws", "s3", "cp"]:
            src, dst = command[3], command[4]
            if dst.startswith("s3://"):
                key = dst[len("s3://") :]
                dest = store_root / key
                dest.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(src, dest)
            elif src.startswith("s3://"):
                key = src[len("s3://") :]
                shutil.copy2(store_root / key, dst)
            else:
                raise AssertionError(f"unexpected aws s3 cp transfer: {command!r}")
            return subprocess.CompletedProcess(command, 0, "", "")
        return real_run(command, **kwargs)

    monkeypatch.setattr(subprocess, "run", _run)


def _stub_snapshot_uri(store_root: Path, dump_path: Path) -> str:
    return f"s3://{dump_path.relative_to(store_root).as_posix()}"


def _assert_distinct_target(source_url: str, target_url: str) -> None:
    if make_url(source_url).database == make_url(target_url).database:
        raise RestoreDrillError("restore target must not point at the source database")


def _read_join(db_url: str, fixture: RestoreDrillFixture) -> tuple[str, str, str] | None:
    psycopg = pytest.importorskip("psycopg")
    with psycopg.connect(db_url) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT current_database()")
            db_name = str(cur.fetchone()[0])
            cur.execute(
                """
                SELECT m.name, f.type, h.cusip
                FROM managers m
                JOIN filings f ON f.manager_id = m.manager_id
                JOIN holdings h ON h.filing_id = f.filing_id
                WHERE m.manager_id = %s AND f.filing_id = %s AND h.cusip = %s
                """,
                (fixture.manager_id, fixture.filing_id, fixture.cusip),
            )
            row = cur.fetchone()
            if row is None:
                return None
            if db_name != make_url(db_url).database:
                raise RestoreDrillError(f"connection database mismatch: {db_name!r}")
            return str(row[0]), str(row[1]), str(row[2])


def _verify_restored_target(
    pair: RestoreDrillDatabases,
    fixture: RestoreDrillFixture,
) -> None:
    _assert_distinct_target(pair.source_url, pair.target_url)
    row = _read_join(pair.target_url, fixture)
    if row is None:
        raise RestoreDrillError("restored target has no matching manager/filing/holding join")
    manager_name, filing_type, cusip = row
    assert manager_name == fixture.manager_name
    assert filing_type == "13F-HR"
    assert cusip == fixture.cusip
    psycopg = pytest.importorskip("psycopg")
    with psycopg.connect(pair.target_url) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT current_database()")
            current = str(cur.fetchone()[0])
    assert current == pair.target_name
    assert current != pair.source_name
    print(
        "restore-drill target identity:",
        json.dumps(
            {"current_database": current, "expected_database": pair.target_name},
            sort_keys=True,
        ),
        flush=True,
    )


def _health_detailed_for_db(
    db_url: str,
    monkeypatch: pytest.MonkeyPatch,
) -> dict[str, Any]:
    from api import chat

    monkeypatch.setenv("DB_URL", db_url)
    monkeypatch.delenv("DB_PATH", raising=False)
    monkeypatch.delenv("REDIS_URL", raising=False)
    monkeypatch.setattr(chat, "_ping_minio", lambda _timeout: None)

    response = asyncio.run(chat.health_detailed())
    payload = json.loads(response.body)
    print("restore-drill /health/detailed:", json.dumps(payload, sort_keys=True), flush=True)
    assert payload["components"]["database"]["healthy"] is True
    return payload


def _run_backup_and_restore(
    pair: RestoreDrillDatabases,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    _install_s3_stub(monkeypatch, tmp_path / "s3")
    _assert_distinct_target(pair.source_url, pair.target_url)
    db_snapshot_restore._run_backup(pair.source_url, DRILL_BUCKET_URI, None)
    objects = list((tmp_path / "s3").rglob("*.dump"))
    assert objects, "stubbed S3 store missing pg_dump artifact"
    snapshot_uri = _stub_snapshot_uri(tmp_path / "s3", objects[0])
    db_snapshot_restore._run_restore(pair.target_url, snapshot_uri)


def _prepare_source(pair: RestoreDrillDatabases) -> RestoreDrillFixture:
    _apply_schema(pair.source_url)
    psycopg = pytest.importorskip("psycopg")
    with psycopg.connect(pair.source_url) as conn:
        return _seed_source(conn)


@pytest.fixture(scope="session")
def pg_test_url() -> Iterator[str]:
    _require_pg_client_tools()
    url = _resolve_pg_test_url()
    container_started = _DOCKER_CONTAINER_ID is not None
    try:
        yield url
    finally:
        if container_started:
            _stop_docker_pgvector()


def test_create_pair_drops_source_when_target_create_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pg_test_url = "postgresql://postgres:postgres@127.0.0.1:5432/postgres"
    psycopg = pytest.importorskip("psycopg")
    executed: list[str] = []

    class FakeConn:
        def __enter__(self) -> FakeConn:
            return self

        def __exit__(self, *_args: object) -> None:
            return None

        def execute(self, sql: str) -> None:
            executed.append(sql)
            if "CREATE DATABASE" in sql and "_tgt_" in sql:
                raise psycopg.Error("injected target create failure")

    monkeypatch.setattr(psycopg, "connect", lambda *_a, **_k: FakeConn())
    with pytest.raises(psycopg.Error, match="injected target create failure"):
        _create_pair(pg_test_url)
    assert any("DROP DATABASE" in sql and "_src_" in sql for sql in executed)


def test_safe_url_display_hides_password() -> None:
    url = "postgresql://mgruser:s3cr3tpass@db.example.com:5432/postgres"
    rendered = _safe_url_display(url)
    assert "s3cr3tpass" not in rendered
    assert "mgruser" in rendered


def test_restore_drill_wired_into_postgres_integration_job() -> None:
    """T4: postgres-integration must install matching PG 16 clients and run this module."""
    ci_path = ROOT / ".github/workflows/ci.yml"
    workflow = yaml.safe_load(ci_path.read_text(encoding="utf-8"))
    job = workflow["jobs"]["postgres-integration"]
    assert job["env"]["MGRDB_PG_TEST_URL"]
    assert job["env"]["MGRDB_RESTORE_DRILL_STRICT_PG_CLIENT"] == "1"

    step_runs = [
        step["run"]
        for step in job["steps"]
        if isinstance(step, dict) and isinstance(step.get("run"), str)
    ]
    install_run = next(run for run in step_runs if "postgresql-client-16" in run)
    assert "/usr/lib/postgresql/16/bin" in install_run
    drill_run = next(run for run in step_runs if "tests/test_restore_drill.py" in run)
    assert drill_run.strip() == "pytest -v -s tests/test_restore_drill.py"


def test_pg_client_version_mismatch_skips_outside_ci(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("CI", raising=False)
    monkeypatch.delenv("MGRDB_RESTORE_DRILL_STRICT_PG_CLIENT", raising=False)
    monkeypatch.setattr(
        "tests.test_restore_drill._parse_pg_tool_major",
        lambda _tool: 17,
    )
    with pytest.raises(pytest.skip.Exception, match="postgresql-client-16"):
        _require_pg_client_matches_server(16)


def test_pg_client_version_mismatch_fails_when_strict(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MGRDB_RESTORE_DRILL_STRICT_PG_CLIENT", "1")
    monkeypatch.setattr(
        "tests.test_restore_drill._parse_pg_tool_major",
        lambda _tool: 17,
    )
    with pytest.raises(pytest.fail.Exception, match="postgresql-client-16"):
        _require_pg_client_matches_server(16)


def test_stop_docker_pgvector_keeps_id_when_rm_fails(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    global _DOCKER_CONTAINER_ID
    container_id = "deadbeefdeadbeefdeadbeefdeadbeef"
    _DOCKER_CONTAINER_ID = container_id
    try:
        monkeypatch.setattr(
            "tests.test_restore_drill._docker_bin",
            lambda: "/usr/bin/docker",
        )

        def _fake_rm(command: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
            assert command[-1] == container_id
            return subprocess.CompletedProcess(command, 1, "", "removal denied")

        monkeypatch.setattr(subprocess, "run", _fake_rm)
        _stop_docker_pgvector()
        assert _DOCKER_CONTAINER_ID == container_id
        assert "failed to stop" in capsys.readouterr().out
    finally:
        _DOCKER_CONTAINER_ID = None


def test_restore_drill_round_trip_reads_manager_filing_holding_join(
    pg_test_url: str,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    pair = _create_pair(pg_test_url)
    try:
        fixture = _prepare_source(pair)
        _apply_schema(pair.target_url)
        _run_backup_and_restore(pair, monkeypatch, tmp_path)
        _verify_restored_target(pair, fixture)
        health = _health_detailed_for_db(pair.target_url, monkeypatch)
        assert health["components"]["database"]["healthy"] is True
    finally:
        _drop_databases(pair)


def test_restore_drill_fails_when_target_points_at_source(
    pg_test_url: str,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    pair = _create_pair(pg_test_url)
    try:
        fixture = _prepare_source(pair)
        _run_backup_and_restore(pair, monkeypatch, tmp_path)
        same_target = RestoreDrillDatabases(
            source_url=pair.source_url,
            target_url=pair.source_url,
            source_name=pair.source_name,
            target_name=pair.source_name,
            maintenance_url=pair.maintenance_url,
        )
        with pytest.raises(RestoreDrillError, match="must not point at the source"):
            _verify_restored_target(same_target, fixture)
    finally:
        _drop_databases(pair)


def test_restore_drill_fails_on_empty_target(
    pg_test_url: str,
) -> None:
    pair = _create_pair(pg_test_url)
    try:
        fixture = _prepare_source(pair)
        _apply_schema(pair.target_url)
        with pytest.raises(RestoreDrillError, match="no matching"):
            _verify_restored_target(pair, fixture)
    finally:
        _drop_databases(pair)


def test_deliberate_break_skipping_pg_restore_fails_drill(
    pg_test_url: str,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    pair = _create_pair(pg_test_url)
    try:
        fixture = _prepare_source(pair)
        _apply_schema(pair.target_url)
        _install_s3_stub(monkeypatch, tmp_path / "s3")
        s3_run = subprocess.run

        def _run(command: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
            if command and command[0] == "pg_restore":
                return subprocess.CompletedProcess(command, 0, "", "")
            return s3_run(command, **kwargs)

        monkeypatch.setattr(subprocess, "run", _run)
        db_snapshot_restore._run_backup(pair.source_url, DRILL_BUCKET_URI, None)
        objects = list((tmp_path / "s3").rglob("*.dump"))
        snapshot_uri = _stub_snapshot_uri(tmp_path / "s3", objects[0])
        db_snapshot_restore._run_restore(pair.target_url, snapshot_uri)
        with pytest.raises(RestoreDrillError, match="no matching"):
            _verify_restored_target(pair, fixture)
    finally:
        _drop_databases(pair)

    parsed = make_url(pg_test_url)
    schema_env = {
        **os.environ,
        "PGHOST": parsed.host or "localhost",
        "PGPORT": str(parsed.port or 5432),
        "PGUSER": parsed.username or "postgres",
    }
    if parsed.password:
        schema_env["PGPASSWORD"] = parsed.password
    schema_check = subprocess.run(
        ["bash", str(ROOT / "scripts" / "verify_schema_idempotence.sh")],
        cwd=ROOT,
        env=schema_env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert schema_check.returncode == 0, schema_check.stdout + schema_check.stderr
