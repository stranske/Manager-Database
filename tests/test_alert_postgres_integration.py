"""Postgres-backed integration tests for alert persistence and dispatch paths.

Set ``MGRDB_PG_TEST_URL`` to run these against a live Postgres database:

    MGRDB_PG_TEST_URL=postgresql://postgres:postgres@localhost:5432/postgres \
        pytest tests/test_alert_postgres_integration.py -v
"""

from __future__ import annotations

import asyncio
import os
import re
import threading
from collections.abc import Generator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import pytest

import etl.activism_flow as activism_flow
import etl.edgar_flow as flow
from alerts.channels import DeliveryResult, NotificationChannel
from alerts.db import (
    ensure_alert_tables,
    fetch_rule_by_id,
    insert_pending_alert,
    record_delivery_error,
    record_delivery_success,
    rule_from_row,
)
from alerts.integration import (
    build_new_filing_event,
    evaluate_and_record_new_filing_alerts,
    fire_alerts_for_event,
)
from alerts.models import FiredAlert

ROOT = Path(__file__).resolve().parents[1]
SCHEMA_SQL = ROOT / "schema.sql"


class PgAlertFixture:
    def __init__(self, conn: Any, *, manager_id: int, rule_id: int) -> None:
        self.conn = conn
        self.manager_id = manager_id
        self.rule_id = rule_id


class MockStreamlitChannel(NotificationChannel):
    channel_name = "streamlit"

    async def deliver(self, alert: FiredAlert) -> DeliveryResult:
        return DeliveryResult(success=True, channel=self.channel_name, skipped=False)


@pytest.fixture(scope="module")
def psycopg_module():
    return pytest.importorskip("psycopg")


@pytest.fixture(scope="module")
def pg_url() -> str:
    url = os.environ.get("MGRDB_PG_TEST_URL")
    if not url:
        pytest.skip("MGRDB_PG_TEST_URL not set; skipping Postgres alert integration tests")
    return url


@pytest.fixture
def pg_conn(pg_url: str, psycopg_module) -> Generator[PgAlertFixture]:
    """Isolate reused filing/rule identities and durable delivery claims per case."""
    with psycopg_module.connect(pg_url, autocommit=False) as conn:
        _reset_public_schema(conn)
        _apply_schema_sql(conn)
        fixture = _seed_alert_fixtures(conn)
        yield fixture


def _split_sql_statements(sql: str) -> list[str]:
    stmts: list[str] = []
    buf: list[str] = []
    in_dollar_quote = False
    dollar_tag = ""
    i = 0
    n = len(sql)

    while i < n:
        ch = sql[i]
        if not in_dollar_quote:
            if ch == "-" and i + 1 < n and sql[i + 1] == "-":
                while i < n and sql[i] != "\n":
                    i += 1
                continue
            if ch == "$":
                j = i + 1
                while j < n and sql[j] != "$":
                    j += 1
                if j < n:
                    tag = sql[i : j + 1]
                    in_dollar_quote = True
                    dollar_tag = tag
                    buf.append(tag)
                    i = j + 1
                    continue
            if ch == ";":
                buf.append(";")
                stmt = "".join(buf).strip()
                if stmt:
                    stmts.append(stmt)
                buf = []
                i += 1
                continue
        else:
            if sql[i : i + len(dollar_tag)] == dollar_tag:
                buf.append(dollar_tag)
                i += len(dollar_tag)
                in_dollar_quote = False
                dollar_tag = ""
                continue

        buf.append(ch)
        i += 1

    remaining = "".join(buf).strip()
    if remaining:
        stmts.append(remaining)
    return stmts


def _reset_public_schema(conn: Any) -> None:
    with conn.cursor() as cur:
        cur.execute("DROP SCHEMA IF EXISTS public CASCADE")
        cur.execute("CREATE SCHEMA public")
        cur.execute("GRANT ALL ON SCHEMA public TO public")
    conn.commit()


def _apply_schema_sql(conn: Any) -> None:
    for idx, stmt in enumerate(_split_sql_statements(SCHEMA_SQL.read_text()), 1):
        try:
            with conn.cursor() as cur:
                cur.execute(stmt)
        except Exception as exc:
            conn.rollback()
            preview = stmt if len(stmt) <= 400 else stmt[:400] + "..."
            pytest.fail(
                f"schema.sql failed at statement {idx}: {type(exc).__name__}: {exc}\n{preview}"
            )
    conn.commit()


def _seed_alert_fixtures(conn: Any) -> PgAlertFixture:
    with conn.cursor() as cur:
        cur.execute(
            "INSERT INTO managers(name, cik) VALUES (%s, %s) RETURNING manager_id",
            ("Elliott", "0001791786"),
        )
        manager_id = int(cur.fetchone()[0])

    ensure_alert_tables(conn)
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO alert_rules(
                name, event_type, condition_json, channels, enabled, manager_id, created_by
            ) VALUES (%s, %s, %s::jsonb, %s, %s, %s, %s)
            RETURNING rule_id
            """,
            (
                "New Filing Rule",
                "new_filing",
                '{"any_new_filing":true}',
                ["streamlit"],
                True,
                manager_id,
                "pytest",
            ),
        )
        rule_id = int(cur.fetchone()[0])
    conn.commit()
    return PgAlertFixture(conn=conn, manager_id=manager_id, rule_id=rule_id)


def _fired_alert(pg_conn: PgAlertFixture) -> FiredAlert:
    row = fetch_rule_by_id(pg_conn.conn, pg_conn.rule_id)
    assert row is not None
    return FiredAlert(
        rule=rule_from_row(row),
        event=build_new_filing_event(
            filing_id=1,
            manager_id=pg_conn.manager_id,
            filing_type="13F-HR",
            filed_date="2026-04-15",
        ),
        channels=["streamlit"],
    )


def test_ensure_alert_tables_creates_postgres_tables(pg_conn: PgAlertFixture):
    with pg_conn.conn.cursor() as cur:
        cur.execute("SAVEPOINT alert_table_contract")
        cur.execute("DROP TABLE IF EXISTS activism_event_alert_pending")
        cur.execute("DROP TABLE IF EXISTS alert_delivery_attempts")
        cur.execute("DROP TABLE IF EXISTS alert_history")
        cur.execute("DROP TABLE IF EXISTS alert_rules")

    try:
        ensure_alert_tables(pg_conn.conn)

        rows = pg_conn.conn.execute("""
            SELECT table_name
              FROM information_schema.tables
             WHERE table_schema = 'public'
               AND table_name IN ('alert_rules', 'alert_history')
            """).fetchall()

        assert {row[0] for row in rows} == {"alert_rules", "alert_history"}
    finally:
        with pg_conn.conn.cursor() as cur:
            cur.execute("ROLLBACK TO SAVEPOINT alert_table_contract")
            cur.execute("RELEASE SAVEPOINT alert_table_contract")


def test_insert_pending_and_record_delivery_postgres(pg_conn: PgAlertFixture):
    alert_id = insert_pending_alert(pg_conn.conn, _fired_alert(pg_conn))

    record_delivery_success(pg_conn.conn, alert_id, "streamlit")
    record_delivery_error(pg_conn.conn, alert_id, "slack", "webhook unavailable")

    row = pg_conn.conn.execute(
        """
        SELECT delivered_channels, delivery_errors
          FROM alert_history
         WHERE alert_id = %s
        """,
        (alert_id,),
    ).fetchone()

    assert row is not None
    assert "streamlit" in row[0]
    assert row[1]["slack"] == "webhook unavailable"


def test_evaluate_and_record_new_filing_alerts_postgres(pg_conn: PgAlertFixture):
    alert_ids = evaluate_and_record_new_filing_alerts(
        pg_conn.conn,
        filing_id=1,
        manager_id=pg_conn.manager_id,
        filing_type="13F-HR",
        filed_date="2026-04-15",
    )

    assert alert_ids
    row = pg_conn.conn.execute(
        """
        SELECT rule_id, event_type, payload_json
          FROM alert_history
         WHERE alert_id = %s
        """,
        (alert_ids[0],),
    ).fetchone()

    assert row is not None
    assert row[0] == pg_conn.rule_id
    assert row[1] == "new_filing"
    assert row[2]["type"] == "13F-HR"


@pytest.mark.asyncio
async def test_fire_alerts_for_event_records_streamlit_channel(pg_conn: PgAlertFixture):
    alert_ids = await fire_alerts_for_event(
        pg_conn.conn,
        build_new_filing_event(
            filing_id=1,
            manager_id=pg_conn.manager_id,
            filing_type="13F-HR",
            filed_date="2026-04-15",
        ),
        channels={"streamlit": MockStreamlitChannel()},
    )

    assert alert_ids
    row = pg_conn.conn.execute(
        """
        SELECT delivered_channels
          FROM alert_history
         WHERE alert_id = %s
        """,
        (alert_ids[0],),
    ).fetchone()

    assert row is not None
    assert "streamlit" in row[0]


@pytest.mark.asyncio
async def test_pending_activism_drain_commits_on_caller_managed_postgres_connection(
    pg_conn: PgAlertFixture, pg_url, psycopg_module, monkeypatch
):
    """Drained rows must be gone for other sessions, not only inside the drain transaction."""
    conn = pg_conn.conn
    assert conn.autocommit is False
    monkeypatch.setattr(
        activism_flow.alert_integration,
        "build_configured_channels",
        lambda: {"streamlit": MockStreamlitChannel()},
    )
    conn.execute(
        "UPDATE alert_rules SET event_type = 'activism_event', condition_json = '{}'::jsonb"
    )
    filing_id = conn.execute(
        """
        INSERT INTO activism_filings(manager_id, filing_type, subject_company, filed_date, url)
        VALUES (%s, 'SC 13D', 'Target Corp', '2026-04-15', 'https://example.test/13d')
        RETURNING filing_id
        """,
        (pg_conn.manager_id,),
    ).fetchone()[0]
    event_id = conn.execute(
        """
        INSERT INTO activism_events(manager_id, filing_id, event_type, subject_company)
        VALUES (%s, %s, 'initial_stake', 'Target Corp')
        RETURNING event_id
        """,
        (pg_conn.manager_id, filing_id),
    ).fetchone()[0]
    conn.execute(
        "INSERT INTO activism_event_alert_pending(event_id, rule_id, channel, detected_at) "
        "VALUES (%s, %s, 'streamlit', '2026-04-15T00:00:00+00:00')",
        (event_id, pg_conn.rule_id),
    )
    conn.commit()

    with psycopg_module.connect(pg_url, autocommit=True) as reader:
        pending_sql = "SELECT COUNT(*) FROM activism_event_alert_pending"
        assert reader.execute(pending_sql).fetchone()[0] == 1

        drained = await activism_flow._drain_pending_activism_event_alerts(conn, pg_conn.manager_id)

        assert drained == (1, 1)
        assert reader.execute(pending_sql).fetchone()[0] == 0
        assert reader.execute("SELECT delivered_channels FROM alert_history").fetchall() == [
            (["streamlit"],)
        ]


@pytest.mark.asyncio
async def test_pending_activism_drain_holds_advisory_lock_and_stops_for_erasure_on_postgres(
    pg_conn: PgAlertFixture, pg_url, psycopg_module, monkeypatch
):
    """PostgreSQL restart drain must hold the manager advisory lock and stop when erasing."""
    from services.manager_deletion import _ensure_ledger, _manager_lock_key

    conn = pg_conn.conn
    conn.execute(
        "UPDATE alert_rules SET event_type = 'activism_event', condition_json = '{}'::jsonb"
    )
    filing_id = conn.execute(
        """
        INSERT INTO activism_filings(manager_id, filing_type, subject_company, filed_date, url)
        VALUES (%s, 'SC 13D', 'Target Corp', '2026-04-15', 'https://example.test/13d')
        RETURNING filing_id
        """,
        (pg_conn.manager_id,),
    ).fetchone()[0]
    event_id = conn.execute(
        """
        INSERT INTO activism_events(manager_id, filing_id, event_type, subject_company)
        VALUES (%s, %s, 'initial_stake', 'Target Corp')
        RETURNING event_id
        """,
        (pg_conn.manager_id, filing_id),
    ).fetchone()[0]
    conn.execute(
        "INSERT INTO activism_event_alert_pending(event_id, rule_id, channel, detected_at) "
        "VALUES (%s, %s, 'streamlit', '2026-04-15T00:00:00+00:00')",
        (event_id, pg_conn.rule_id),
    )
    _ensure_ledger(conn)
    conn.execute(
        "INSERT INTO manager_deletion_operations(operation_id, manager_id, state) "
        "VALUES ('op-erasing-1', %s, 'object_failed')",
        (pg_conn.manager_id,),
    )
    conn.commit()

    monkeypatch.setattr(
        activism_flow.alert_integration,
        "build_configured_channels",
        lambda: {"streamlit": MockStreamlitChannel()},
    )
    lock_key = _manager_lock_key(pg_conn.manager_id)

    with psycopg_module.connect(pg_url, autocommit=True) as observer:
        assert await activism_flow._drain_pending_activism_event_alerts(
            conn, pg_conn.manager_id
        ) == (0, 0)
        assert observer.execute("SELECT COUNT(*) FROM alert_history").fetchone() == (0,)
        assert observer.execute("SELECT COUNT(*) FROM activism_event_alert_pending").fetchone() == (
            1,
        )
        assert observer.execute("SELECT pg_try_advisory_lock(%s)", (lock_key,)).fetchone() == (
            True,
        )
        assert observer.execute("SELECT pg_advisory_unlock(%s)", (lock_key,)).fetchone() == (True,)

        conn.execute("DELETE FROM manager_deletion_operations WHERE operation_id = 'op-erasing-1'")
        conn.commit()

        real_fire = activism_flow.alert_integration.fire_alerts_for_event
        observed_try_lock: list[bool] = []

        async def check_lock_held(drain_conn, event, **kwargs):
            acquired = bool(
                observer.execute("SELECT pg_try_advisory_lock(%s)", (lock_key,)).fetchone()[0]
            )
            observed_try_lock.append(acquired)
            if acquired:
                observer.execute("SELECT pg_advisory_unlock(%s)", (lock_key,))
            return await real_fire(drain_conn, event, **kwargs)

        monkeypatch.setattr(
            activism_flow.alert_integration, "fire_alerts_for_event", check_lock_held
        )

        assert await activism_flow._drain_pending_activism_event_alerts(
            conn, pg_conn.manager_id
        ) == (1, 1)
        assert observed_try_lock == [False]
        assert observer.execute("SELECT pg_try_advisory_lock(%s)", (lock_key,)).fetchone() == (
            True,
        )
        assert observer.execute("SELECT pg_advisory_unlock(%s)", (lock_key,)).fetchone() == (True,)


@pytest.mark.asyncio
async def test_activism_staging_failure_rolls_back_filing_and_events_on_postgres(
    pg_conn: PgAlertFixture, pg_url, monkeypatch
):
    conn = pg_conn.conn
    conn.execute(
        "UPDATE alert_rules SET event_type = 'activism_event', condition_json = '{}'::jsonb"
    )
    conn.commit()
    monkeypatch.setenv("DB_URL", pg_url)
    monkeypatch.setattr(activism_flow.S3, "put_object", lambda **_: None)
    monkeypatch.setattr(
        activism_flow.alert_integration,
        "build_configured_channels",
        lambda: {"streamlit": MockStreamlitChannel()},
    )

    async def list_filings(*args, **kwargs):
        return [{"accession": "retry-13d", "filed": "2026-04-15", "form": "SC 13D"}]

    async def download(_):
        return (ROOT / "tests/data/sample_13d.txt").read_text()

    monkeypatch.setattr(activism_flow.edgar, "list_new_filings", list_filings)
    monkeypatch.setattr(activism_flow.edgar, "download", download)
    stage = activism_flow._stage_activism_event_alert_pending

    def stage_then_fail(ingest_conn, engine, events):
        assert ingest_conn.autocommit is True
        stage(ingest_conn, engine, events)
        assert ingest_conn.execute("SELECT COUNT(*) FROM activism_event_alert_pending").fetchone()[
            0
        ]
        # The fixture uses a separate session, which must see no partial filing.
        assert conn.execute("SELECT COUNT(*) FROM activism_filings").fetchone() == (0,)
        raise RuntimeError("pending staging failed")

    with monkeypatch.context() as patch:
        patch.setattr(activism_flow, "_stage_activism_event_alert_pending", stage_then_fail)
        with pytest.raises(RuntimeError, match="pending staging failed"):
            await activism_flow.fetch_activism_filings.fn(pg_conn.manager_id, "2026-04-01")

    assert conn.execute("SELECT COUNT(*) FROM activism_filings").fetchone() == (0,)
    assert conn.execute("SELECT COUNT(*) FROM activism_events").fetchone() == (0,)
    assert conn.execute("SELECT COUNT(*) FROM activism_event_alert_pending").fetchone() == (0,)
    conn.commit()

    assert len(await activism_flow.fetch_activism_filings.fn(pg_conn.manager_id, "2026-04-01")) == 1

    assert conn.execute("SELECT COUNT(*) FROM activism_filings").fetchone() == (1,)
    event_count = conn.execute("SELECT COUNT(*) FROM activism_events").fetchone()[0]
    assert event_count > 0
    assert conn.execute("SELECT COUNT(*) FROM activism_event_alert_pending").fetchone() == (0,)
    assert (
        conn.execute("SELECT delivered_channels FROM alert_history").fetchall()
        == [(["streamlit"],)] * event_count
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("callback_fails", [False, True], ids=["success", "callback-failure"])
async def test_scheduled_edgar_alert_transaction(
    pg_conn: PgAlertFixture, pg_url, psycopg_module, monkeypatch, callback_fails
):
    """Callback failure cannot erase already committed delivery records."""
    pg_conn.conn.commit()
    accession = f"scheduled-alert-{callback_fails}"

    class Adapter:
        async def list_new_filings(self, cik, since):
            return [{"accession": accession, "filed": "2026-04-15", "form": "13F-HR"}]

        async def download(self, filing):
            # Binary input bypasses unrelated document embedding in this alert test.
            return accession.encode()

        async def parse(self, raw):
            return []

    conn = psycopg_module.connect(pg_url, autocommit=True)
    monkeypatch.setattr(flow, "connect_db", lambda _: conn)
    monkeypatch.setattr(flow, "ADAPTER", Adapter())
    monkeypatch.setattr(flow.S3, "put_object", lambda **kwargs: None)
    observed_filings = []

    async def dispatch(db_conn, event, **kwargs):
        assert db_conn is conn
        assert not conn.autocommit
        with psycopg_module.connect(pg_url, autocommit=True) as reader:
            assert (
                reader.execute(
                    "SELECT COUNT(*) FROM filings WHERE filing_id = %s",
                    (event.payload["filing_id"],),
                ).fetchone()[0]
                == 1
            )
        observed_filings.append(event.payload["filing_id"])
        ids = await fire_alerts_for_event(
            db_conn, event, channels={"streamlit": MockStreamlitChannel()}, **kwargs
        )
        assert ids
        assert db_conn.execute(
            "SELECT delivered_channels FROM alert_history WHERE alert_id = %s", (ids[0],)
        ).fetchone()[0] == ["streamlit"]
        if callback_fails:
            raise RuntimeError("injected callback failure after alert write")
        return ids

    monkeypatch.setattr(flow, "fire_alerts_for_event", dispatch)
    if callback_fails:
        with pytest.raises(RuntimeError, match="injected callback failure"):
            await flow.fetch_and_store.fn("0001791786", "2026-01-01")
    else:
        assert await flow.fetch_and_store.fn("0001791786", "2026-01-01") == []
    assert conn.closed
    assert len(observed_filings) == 1
    with psycopg_module.connect(pg_url, autocommit=True) as reader:
        assert (
            reader.execute(
                "SELECT COUNT(*) FROM filings WHERE filing_id = %s", (observed_filings[0],)
            ).fetchone()[0]
            == 1
        )
        alerts = reader.execute(
            "SELECT delivered_channels FROM alert_history WHERE payload_json->>'accession' = %s",
            (accession,),
        ).fetchall()
        assert alerts == [(["streamlit"],)]


@pytest.mark.asyncio
@pytest.mark.parametrize("callback_fails", [False, True], ids=["success", "callback-failure"])
async def test_fetch_and_store_rollback_boundary_calls_quietly_only_on_exception(
    pg_conn: PgAlertFixture, pg_url, psycopg_module, monkeypatch, callback_fails
):
    """Distinguish exception-only rollback from success-path cleanup."""
    import etl.ingest_flow as ingest_module

    pg_conn.conn.commit()
    accession = f"rollback-boundary-{callback_fails}"
    rollback_calls: list[Any] = []
    original_rollback = ingest_module._rollback_quietly

    def spy_rollback(conn):
        rollback_calls.append(conn)
        original_rollback(conn)

    monkeypatch.setattr(ingest_module, "_rollback_quietly", spy_rollback)

    class Adapter:
        async def list_new_filings(self, cik, since):
            return [{"accession": accession, "filed": "2026-04-15", "form": "13F-HR"}]

        async def download(self, filing):
            return accession.encode()

        async def parse(self, raw):
            return []

    conn = psycopg_module.connect(pg_url, autocommit=True)
    monkeypatch.setattr(flow, "connect_db", lambda _: conn)
    monkeypatch.setattr(flow, "ADAPTER", Adapter())
    monkeypatch.setattr(flow.S3, "put_object", lambda **kwargs: None)
    observed_filings: list[int] = []

    async def dispatch(db_conn, event, **kwargs):
        assert db_conn is conn
        assert not conn.autocommit
        observed_filings.append(event.payload["filing_id"])
        ids = await fire_alerts_for_event(
            db_conn, event, channels={"streamlit": MockStreamlitChannel()}, **kwargs
        )
        assert ids
        # Uncommitted marker write: must disappear on exception rollback only.
        db_conn.execute("CREATE TABLE IF NOT EXISTS rollback_boundary_probe (marker text NOT NULL)")
        db_conn.execute(
            "INSERT INTO rollback_boundary_probe (marker) VALUES (%s)",
            (f"uncommitted-{accession}",),
        )
        if callback_fails:
            raise RuntimeError("injected failure after uncommitted probe write")
        return ids

    monkeypatch.setattr(flow, "fire_alerts_for_event", dispatch)
    if callback_fails:
        with pytest.raises(RuntimeError, match="injected failure"):
            await flow.fetch_and_store.fn("0001791786", "2026-01-01")
        assert rollback_calls == [conn]
    else:
        assert await flow.fetch_and_store.fn("0001791786", "2026-01-01") == []
        assert rollback_calls == []

    assert conn.closed
    assert len(observed_filings) == 1
    with psycopg_module.connect(pg_url, autocommit=True) as reader:
        assert (
            reader.execute(
                "SELECT COUNT(*) FROM filings WHERE filing_id = %s", (observed_filings[0],)
            ).fetchone()[0]
            == 1
        )
        alerts = reader.execute(
            "SELECT delivered_channels FROM alert_history WHERE payload_json->>'accession' = %s",
            (accession,),
        ).fetchall()
        assert alerts == [(["streamlit"],)]
        probe_exists = (
            reader.execute(
                "SELECT COUNT(*) FROM information_schema.tables"
                " WHERE table_schema = 'public' AND table_name = 'rollback_boundary_probe'"
            ).fetchone()[0]
            == 1
        )
        if callback_fails:
            assert not probe_exists
        else:
            assert probe_exists
            assert reader.execute("SELECT COUNT(*) FROM rollback_boundary_probe").fetchone()[0] == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("commit_reached_server", [False, True])
async def test_external_delivery_commit_failure_retry(
    pg_conn, pg_url, psycopg_module, monkeypatch, commit_reached_server
):
    """A real PostgreSQL claim survives an ambiguous post-send commit and ETL retry."""
    pg_conn.conn.execute(
        "UPDATE alert_rules SET channels = %s WHERE rule_id = %s",
        (["email", "slack"], pg_conn.rule_id),
    )
    pg_conn.conn.commit()
    accession = f"outbox-commit-failure-{commit_reached_server}"
    deliveries = []
    connections = []
    fail_next_commit = False
    injected = False

    class FailingConnection:
        def __init__(self):
            self.connection = psycopg_module.connect(pg_url, autocommit=True)

        def __getattr__(self, name):
            return getattr(self.connection, name)

        @property
        def autocommit(self):
            return self.connection.autocommit

        @autocommit.setter
        def autocommit(self, value):
            self.connection.autocommit = value

        def commit(self):
            nonlocal fail_next_commit
            if fail_next_commit:
                fail_next_commit = False
                if commit_reached_server:
                    self.connection.commit()
                raise RuntimeError("injected post-delivery commit failure")
            self.connection.commit()

    def connect(_):
        conn = FailingConnection()
        connections.append(conn)
        return conn

    class Adapter:
        async def list_new_filings(self, cik, since):
            if since >= "2026-04-15":
                return []
            return [{"accession": accession, "filed": "2026-04-15", "form": "13F-HR"}]

        async def download(self, filing):
            return accession.encode()

        async def parse(self, raw):
            return []

    class ExternalChannel(NotificationChannel):
        def __init__(self, name):
            self.channel_name = name

        async def deliver(self, alert):
            nonlocal fail_next_commit, injected
            with psycopg_module.connect(pg_url, autocommit=True) as reader:
                assert reader.execute(
                    "SELECT COUNT(*) FROM filings WHERE filing_id = %s",
                    (alert.event.payload["filing_id"],),
                ).fetchone() == (1,)
                attempt_count = reader.execute(
                    """SELECT COUNT(*) FROM alert_delivery_attempts a
                    JOIN alert_history h USING (alert_id)
                    WHERE h.payload_json->>'accession' = %s AND a.channel = %s""",
                    (accession, self.channel_name),
                ).fetchone()
                assert attempt_count == (1,)
            deliveries.append(self.channel_name)
            if not injected:
                injected = True
                fail_next_commit = True
            return DeliveryResult(success=True, channel=self.channel_name)

    async def dispatch(conn, event, **kwargs):
        return await fire_alerts_for_event(
            conn,
            event,
            channels={name: ExternalChannel(name) for name in ["email", "slack"]},
            **kwargs,
        )

    monkeypatch.setattr(flow, "connect_db", connect)
    monkeypatch.setattr(flow, "ADAPTER", Adapter())
    monkeypatch.setattr(flow.S3, "put_object", lambda **kwargs: None)
    monkeypatch.setattr(flow, "fire_alerts_for_event", dispatch)
    try:
        with pytest.raises(RuntimeError, match="injected post-delivery commit failure"):
            await flow.fetch_and_store.fn("0001791786", "2026-01-01")
        assert connections[0].closed
        assert deliveries == ["email"]
        await flow.fetch_and_store.fn("0001791786", "2026-04-15")
        assert connections[1].closed
        assert deliveries == ["email", "slack"]
        with psycopg_module.connect(pg_url, autocommit=True) as reader:
            rows = reader.execute(
                "SELECT delivered_channels FROM alert_history WHERE payload_json->>'accession' = %s",
                (accession,),
            ).fetchall()
            assert rows == [(["email", "slack"] if commit_reached_server else ["slack"],)]
            assert reader.execute(
                "SELECT finished FROM edgar_filing_alert_intents WHERE event_json::jsonb"
                "->'payload'->>'accession' = %s",
                (accession,),
            ).fetchone() == (True,)
    finally:
        pg_conn.conn.execute(
            "UPDATE alert_rules SET channels = %s WHERE rule_id = %s",
            (["streamlit"], pg_conn.rule_id),
        )
        pg_conn.conn.commit()


@pytest.mark.parametrize("failure", ["none", "channel", "outcome"])
def test_large_delta_daily_producer_durable_dispatch(
    pg_conn, pg_url, psycopg_module, monkeypatch, failure
):
    import alerts.integration as integration
    import etl.daily_diff_flow as daily

    conn = pg_conn.conn
    conn.execute(
        "UPDATE alert_rules SET event_type=%s, condition_json=%s::jsonb, channels=%s WHERE rule_id=%s",
        (
            "large_delta",
            '{"delta_type":"buy","value_usd_gt":350}',
            ["email", "slack"],
            pg_conn.rule_id,
        ),
    )
    for period, filed, positions in [
        ("2023-12-31", "2024-01-15", [("AAA", 100, 1000)]),
        ("2024-03-31", "2024-04-15", [("AAA", 120, 1200), ("CCC", 40, 400)]),
    ]:
        filing = conn.execute(
            "INSERT INTO filings(manager_id,type,period_end,filed_date,source) VALUES (%s,%s,%s,%s,%s) RETURNING filing_id",
            (pg_conn.manager_id, "13F-HR", period, filed, "test"),
        ).fetchone()[0]
        for cusip, shares, value in positions:
            conn.execute(
                "INSERT INTO holdings(filing_id,cusip,name_of_issuer,shares,value_usd) VALUES (%s,%s,%s,%s,%s)",
                (filing, cusip, cusip, shares, value),
            )
    conn.commit()
    sends = []
    connections = []
    injected = False

    class Connection:
        def __init__(self):
            self.connection = psycopg_module.connect(pg_url, autocommit=True)
            self.armed = False

        def __getattr__(self, name):
            return getattr(self.connection, name)

        def commit(self):
            if self.armed:
                self.armed = False
                raise RuntimeError("injected outcome commit failure")
            self.connection.commit()

    def connect():
        result = Connection()
        connections.append(result)
        return result

    class Channel(NotificationChannel):
        def __init__(self, name):
            self.channel_name = name

        async def deliver(self, alert):
            nonlocal injected
            with psycopg_module.connect(pg_url, autocommit=True) as observer:
                assert (
                    observer.execute(
                        "SELECT COUNT(*) FROM daily_diffs WHERE report_date=%s", ("2024-05-01",)
                    ).fetchone()[0]
                    > 0
                )
                assert (
                    observer.execute(
                        "SELECT COUNT(*) FROM alert_delivery_attempts WHERE channel=%s",
                        (self.channel_name,),
                    ).fetchone()[0]
                    >= 1
                )
            sends.append(self.channel_name)
            if not injected and failure in ["channel", "outcome"]:
                injected = True
                if failure == "channel":
                    raise RuntimeError("injected channel failure")
                connections[-1].connection.autocommit = False
                connections[-1].armed = True
            return DeliveryResult(channel=self.channel_name, success=True)

    monkeypatch.setattr(daily, "connect_db", connect)
    monkeypatch.setattr(
        integration,
        "build_configured_channels",
        lambda: {name: Channel(name) for name in ["email", "slack"]},
    )
    first = daily.daily_diff_flow.fn(date="2024-05-01")
    daily.daily_diff_flow.fn(date="2024-05-01")
    daily.daily_diff_flow.fn(date="2024-05-01")
    assert sends == ["email", "slack"]
    with psycopg_module.connect(pg_url, autocommit=True) as observer:
        delivered = observer.execute(
            "SELECT delivered_channels FROM alert_history WHERE event_type='large_delta'"
        ).fetchone()[0]
        assert delivered == (["email", "slack"] if failure == "none" else ["slack"])
        assert observer.execute("SELECT COUNT(*) FROM daily_diffs").fetchone()[0] == 2
        assert observer.execute("SELECT COUNT(*) FROM alert_delivery_attempts").fetchone()[0] == 2
    if failure != "none":
        assert first.warnings


_FORBIDDEN_DDL_RE = re.compile(r"^\s*(?:--[^\n]*\n\s*)*(?:CREATE|ALTER|DROP)\b", re.IGNORECASE)


class _NoDdlCursor:
    def __init__(self, cursor: Any, record_and_check: Any) -> None:
        self._cursor = cursor
        self._record_and_check = record_and_check

    def __getattr__(self, name: str) -> Any:
        return getattr(self._cursor, name)

    def __enter__(self) -> _NoDdlCursor:
        self._cursor.__enter__()
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> Any:
        return self._cursor.__exit__(exc_type, exc, tb)

    def execute(self, query: Any, params: Any = None, *args: Any, **kwargs: Any) -> Any:
        self._record_and_check(query)
        return self._cursor.execute(query, params, *args, **kwargs)

    def executemany(self, query: Any, params_seq: Any, *args: Any, **kwargs: Any) -> Any:
        self._record_and_check(query)
        return self._cursor.executemany(query, params_seq, *args, **kwargs)


class _NoDdlConnection:
    def __init__(self, conn: Any) -> None:
        self._conn = conn
        self.statements: list[str] = []

    def _record_and_check(self, query: Any) -> None:
        sql = query.decode("utf-8", errors="replace") if isinstance(query, bytes) else str(query)
        self.statements.append(sql)
        if _FORBIDDEN_DDL_RE.match(sql):
            raise AssertionError(f"Unexpected DDL statement during alert dispatch: {sql}")

    def __getattr__(self, name: str) -> Any:
        return getattr(self._conn, name)

    @property
    def autocommit(self) -> bool:
        return bool(self._conn.autocommit)

    @autocommit.setter
    def autocommit(self, value: bool) -> None:
        self._conn.autocommit = value

    def __enter__(self) -> _NoDdlConnection:
        self._conn.__enter__()
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> Any:
        return self._conn.__exit__(exc_type, exc, tb)

    def execute(self, query: Any, params: Any = None, *args: Any, **kwargs: Any) -> Any:
        self._record_and_check(query)
        return self._conn.execute(query, params, *args, **kwargs)

    def cursor(self, *args: Any, **kwargs: Any) -> _NoDdlCursor:
        return _NoDdlCursor(self._conn.cursor(*args, **kwargs), self._record_and_check)


@pytest.mark.asyncio
async def test_fire_alerts_for_event_dispatches_without_ddl_on_postgres(
    pg_conn: PgAlertFixture, pg_url: str, psycopg_module
):
    """Dispatching an event twice over autocommit=True executes zero DDL and sends once."""
    pg_conn.conn.commit()
    sends: list[FiredAlert] = []

    class CountingStreamlitChannel(NotificationChannel):
        channel_name = "streamlit"

        async def deliver(self, alert: FiredAlert) -> DeliveryResult:
            sends.append(alert)
            return DeliveryResult(success=True, channel=self.channel_name, skipped=False)

    event = build_new_filing_event(
        filing_id=4242,
        manager_id=pg_conn.manager_id,
        filing_type="13F-HR",
        filed_date="2026-04-15",
    )

    with psycopg_module.connect(pg_url, autocommit=True) as raw_conn:
        wrapped = _NoDdlConnection(raw_conn)
        assert wrapped.autocommit is True
        first_ids = await fire_alerts_for_event(
            wrapped,
            event,
            channels={"streamlit": CountingStreamlitChannel()},
        )
        second_ids = await fire_alerts_for_event(
            wrapped,
            event,
            channels={"streamlit": CountingStreamlitChannel()},
        )

    assert len(first_ids) == 1
    assert second_ids == first_ids
    assert len(sends) == 1
    assert wrapped.statements
    assert not any(_FORBIDDEN_DDL_RE.match(stmt) for stmt in wrapped.statements)

    with psycopg_module.connect(pg_url, autocommit=True) as reader:
        history_rows = reader.execute(
            """
            SELECT alert_id, event_key, delivered_channels
              FROM alert_history
             WHERE alert_id = %s
            """,
            (first_ids[0],),
        ).fetchall()
        assert len(history_rows) == 1
        assert history_rows[0][0] == first_ids[0]
        assert history_rows[0][1]
        assert history_rows[0][2] == ["streamlit"]

        claim_rows = reader.execute(
            """
            SELECT alert_id, channel, claimed_at
              FROM alert_delivery_attempts
             WHERE alert_id = %s
            """,
            (first_ids[0],),
        ).fetchall()
        assert len(claim_rows) == 1
        assert claim_rows[0][0] == first_ids[0]
        assert claim_rows[0][1] == "streamlit"
        assert claim_rows[0][2] is not None


class _InterleavingPgConnection:
    """Pause right before UPDATE alert_history so a second connection commits first."""

    def __init__(self, conn: Any) -> None:
        self._conn = conn
        self._before_history_update: Any = None

    def arm_before_history_update(self, hook: Any) -> None:
        self._before_history_update = hook

    def __getattr__(self, name: str) -> Any:
        return getattr(self._conn, name)

    @property
    def autocommit(self) -> bool:
        return bool(self._conn.autocommit)

    @autocommit.setter
    def autocommit(self, value: bool) -> None:
        self._conn.autocommit = value

    def __enter__(self) -> _InterleavingPgConnection:
        self._conn.__enter__()
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> Any:
        return self._conn.__exit__(exc_type, exc, tb)

    def execute(self, query: Any, params: Any = None, *args: Any, **kwargs: Any) -> Any:
        sql = query.decode("utf-8", errors="replace") if isinstance(query, bytes) else str(query)
        if self._before_history_update is not None and "update alert_history" in " ".join(
            sql.lower().split()
        ):
            hook = self._before_history_update
            self._before_history_update = None
            hook()
        return self._conn.execute(query, params, *args, **kwargs)


def _run_interleaved_postgres_dispatch(
    pg_url: str,
    psycopg_module: Any,
    *,
    fired_factory: Any,
    email_result: DeliveryResult,
    slack_result: DeliveryResult,
    first_to_commit: str,
) -> tuple[int, int, list[str], bool]:
    from alerts.dispatch import AlertDispatcher

    email_claimed = threading.Event()
    slack_claimed = threading.Event()
    release_first_writer = threading.Event()
    first_writer_committed = threading.Event()
    hook_fired = threading.Event()
    sends: list[str] = []
    sends_lock = threading.Lock()

    def trigger_first_writer() -> None:
        hook_fired.set()
        release_first_writer.set()
        assert first_writer_committed.wait(timeout=10.0), "first writer did not commit in time"

    def run_worker(role: str) -> int:
        raw_conn = psycopg_module.connect(pg_url, autocommit=True)
        conn = _InterleavingPgConnection(raw_conn)
        try:
            assert conn.autocommit is True
            if role == "slack":
                assert email_claimed.wait(timeout=10.0), "email worker did not claim in time"

            class _CoordinatedChannel(NotificationChannel):
                def __init__(self, name: str, result: DeliveryResult) -> None:
                    self.channel_name = name
                    self._result = result

                async def deliver(self, alert: FiredAlert) -> DeliveryResult:
                    _ = alert
                    with sends_lock:
                        sends.append(self.channel_name)
                    if self.channel_name == "email":
                        email_claimed.set()
                        assert slack_claimed.wait(
                            timeout=10.0
                        ), "slack worker did not claim in time"
                    else:
                        slack_claimed.set()

                    if self.channel_name == first_to_commit:
                        assert release_first_writer.wait(
                            timeout=10.0
                        ), "second writer never reached alert_history UPDATE"
                    else:
                        conn.arm_before_history_update(trigger_first_writer)
                    return self._result

            class _UnexpectedChannel(NotificationChannel):
                def __init__(self, name: str) -> None:
                    self.channel_name = name

                async def deliver(self, alert: FiredAlert) -> DeliveryResult:
                    _ = alert
                    raise AssertionError(
                        f"{role} worker unexpectedly delivered {self.channel_name}"
                    )

            if role == "email":
                channels = {
                    "email": _CoordinatedChannel("email", email_result),
                    "slack": _UnexpectedChannel("slack"),
                }
            else:
                channels = {
                    "email": _UnexpectedChannel("email"),
                    "slack": _CoordinatedChannel("slack", slack_result),
                }

            dispatcher = AlertDispatcher(conn, channels)
            return asyncio.run(dispatcher.dispatch_single(fired_factory()))
        finally:
            raw_conn.close()
            if role == "email":
                email_claimed.set()
            else:
                slack_claimed.set()
            if role == first_to_commit:
                first_writer_committed.set()
            else:
                release_first_writer.set()

    with ThreadPoolExecutor(max_workers=2) as pool:
        fut_email = pool.submit(run_worker, "email")
        fut_slack = pool.submit(run_worker, "slack")
        alert_id_email = fut_email.result(timeout=20.0)
        alert_id_slack = fut_slack.result(timeout=20.0)

    return alert_id_email, alert_id_slack, sends, hook_fired.is_set()


@pytest.mark.parametrize("second_outcome", ["error", "skipped"])
@pytest.mark.parametrize("first_to_commit", ["email", "slack"])
def test_concurrent_two_connection_interleaving_postgres(
    pg_conn: PgAlertFixture,
    pg_url: str,
    psycopg_module: Any,
    second_outcome: str,
    first_to_commit: str,
):
    from alerts.dispatch import AlertDispatcher
    from api.alerts import _channel_outcomes

    pg_conn.conn.execute(
        "UPDATE alert_rules SET channels = %s WHERE rule_id = %s",
        (["email", "slack"], pg_conn.rule_id),
    )
    pg_conn.conn.commit()
    rule_row = fetch_rule_by_id(pg_conn.conn, pg_conn.rule_id)
    assert rule_row is not None
    rule = rule_from_row(rule_row)

    def fired() -> FiredAlert:
        return FiredAlert(
            rule=rule,
            event=build_new_filing_event(
                filing_id=5050,
                manager_id=pg_conn.manager_id,
                filing_type="13F-HR",
                filed_date="2026-04-15",
            ),
            channels=["email", "slack"],
        )

    slack_result = (
        DeliveryResult("slack", success=False, error_message="Slack timeout")
        if second_outcome == "error"
        else DeliveryResult("slack", success=True, skipped=True, error_message="webhook unset")
    )

    alert_id_email, alert_id_slack, sends, hook_fired = _run_interleaved_postgres_dispatch(
        pg_url,
        psycopg_module,
        fired_factory=fired,
        email_result=DeliveryResult("email", success=True),
        slack_result=slack_result,
        first_to_commit=first_to_commit,
    )

    assert hook_fired is True
    assert alert_id_email == alert_id_slack
    assert sorted(sends) == ["email", "slack"]

    with psycopg_module.connect(pg_url, autocommit=True) as reader:
        row = reader.execute(
            "SELECT delivered_channels, delivery_errors FROM alert_history WHERE alert_id = %s",
            (alert_id_email,),
        ).fetchone()
        assert row is not None
        delivered, errors = row[0], row[1]
        claims = [
            claim_row[0]
            for claim_row in reader.execute(
                "SELECT channel FROM alert_delivery_attempts "
                "WHERE alert_id = %s ORDER BY channel",
                (alert_id_email,),
            ).fetchall()
        ]

    assert delivered == ["email"]
    expected_error = "Slack timeout" if second_outcome == "error" else "skipped: webhook unset"
    assert errors == {"slack": expected_error}
    assert claims == ["email", "slack"]
    assert _channel_outcomes(delivered, errors, claims) == {
        "email": "delivered",
        "slack": second_outcome,
    }

    class _ExplodingChannel(NotificationChannel):
        def __init__(self, name: str) -> None:
            self.channel_name = name

        async def deliver(self, alert: FiredAlert) -> DeliveryResult:
            _ = alert
            raise AssertionError(f"replay must not re-send {self.channel_name}")

    with psycopg_module.connect(pg_url, autocommit=True) as replay_conn:
        replay_dispatcher = AlertDispatcher(
            replay_conn,
            {"email": _ExplodingChannel("email"), "slack": _ExplodingChannel("slack")},
        )
        assert asyncio.run(replay_dispatcher.dispatch_single(fired())) == alert_id_email


def test_record_delivery_same_column_and_caller_transaction_postgres(
    pg_conn: PgAlertFixture,
    pg_url: str,
    psycopg_module: Any,
):
    pg_conn.conn.execute(
        "UPDATE alert_rules SET channels = %s WHERE rule_id = %s",
        (["email", "slack"], pg_conn.rule_id),
    )
    pg_conn.conn.commit()
    rule_row = fetch_rule_by_id(pg_conn.conn, pg_conn.rule_id)
    assert rule_row is not None
    rule = rule_from_row(rule_row)

    # Same-column concurrent interleaving: both channels write delivered_channels on autocommit=True.
    def fired_both_success() -> FiredAlert:
        return FiredAlert(
            rule=rule,
            event=build_new_filing_event(
                filing_id=5051,
                manager_id=pg_conn.manager_id,
                filing_type="13F-HR",
                filed_date="2026-04-15",
            ),
            channels=["email", "slack"],
        )

    aid1, aid2, sends, hook_fired = _run_interleaved_postgres_dispatch(
        pg_url,
        psycopg_module,
        fired_factory=fired_both_success,
        email_result=DeliveryResult("email", success=True),
        slack_result=DeliveryResult("slack", success=True),
        first_to_commit="slack",
    )
    assert hook_fired is True
    assert aid1 == aid2
    assert sorted(sends) == ["email", "slack"]
    with psycopg_module.connect(pg_url, autocommit=True) as reader:
        delivered = reader.execute(
            "SELECT delivered_channels FROM alert_history WHERE alert_id = %s",
            (aid1,),
        ).fetchone()[0]
        assert set(delivered) == {"email", "slack"}

    # Non-autocommit caller domain writes must not be committed early by record_delivery_*.
    alert_id = insert_pending_alert(pg_conn.conn, _fired_alert(pg_conn))
    pg_conn.conn.execute("CREATE TABLE caller_tx_probe (marker text NOT NULL)")
    pg_conn.conn.commit()

    pg_conn.conn.execute("INSERT INTO caller_tx_probe (marker) VALUES (%s)", ("uncommitted",))
    record_delivery_success(pg_conn.conn, alert_id, "email")
    record_delivery_error(pg_conn.conn, alert_id, "slack", "HTTP 502")

    with psycopg_module.connect(pg_url, autocommit=True) as reader:
        assert reader.execute("SELECT COUNT(*) FROM caller_tx_probe").fetchone()[0] == 0
        row = reader.execute(
            "SELECT delivered_channels, delivery_errors FROM alert_history WHERE alert_id = %s",
            (alert_id,),
        ).fetchone()
        assert row == ([], None)

    pg_conn.conn.rollback()
    with psycopg_module.connect(pg_url, autocommit=True) as reader:
        assert reader.execute("SELECT COUNT(*) FROM caller_tx_probe").fetchone()[0] == 0


def test_record_delivery_boundary_branches_postgres(pg_conn: PgAlertFixture):
    alert_id = insert_pending_alert(pg_conn.conn, _fired_alert(pg_conn))

    # Deduplication: recording the same channel twice stores it once alongside a distinct control.
    record_delivery_success(pg_conn.conn, alert_id, "email")
    record_delivery_success(pg_conn.conn, alert_id, "email")
    record_delivery_success(pg_conn.conn, alert_id, "slack")
    record_delivery_success(pg_conn.conn, alert_id, "email")
    delivered = pg_conn.conn.execute(
        "SELECT delivered_channels FROM alert_history WHERE alert_id = %s",
        (alert_id,),
    ).fetchone()[0]
    assert delivered == ["email", "slack"]

    # Valid-state control plus NULL / non-object JSONB normalization in record_delivery_error.
    error_cases: list[tuple[str | None, dict[str, str]]] = [
        ('{"slack": "HTTP 500"}', {"slack": "HTTP 500", "email": "SMTP 550"}),
        (None, {"email": "SMTP 550"}),
        ('["slack"]', {"email": "SMTP 550"}),
        ("42", {"email": "SMTP 550"}),
    ]
    for seed_json, expected in error_cases:
        if seed_json is None:
            pg_conn.conn.execute(
                "UPDATE alert_history SET delivery_errors = NULL WHERE alert_id = %s",
                (alert_id,),
            )
        else:
            pg_conn.conn.execute(
                "UPDATE alert_history SET delivery_errors = %s::jsonb WHERE alert_id = %s",
                (seed_json, alert_id),
            )
        record_delivery_error(pg_conn.conn, alert_id, "email", "SMTP 550")
        stored = pg_conn.conn.execute(
            "SELECT delivery_errors FROM alert_history WHERE alert_id = %s",
            (alert_id,),
        ).fetchone()[0]
        assert stored == expected

    # Missing alert_id raises ValueError for both writers while the valid row remains intact.
    missing_id = alert_id + 999
    with pytest.raises(ValueError, match=f"Alert history row not found: {missing_id}"):
        record_delivery_success(pg_conn.conn, missing_id, "email")
    with pytest.raises(ValueError, match=f"Alert history row not found: {missing_id}"):
        record_delivery_error(pg_conn.conn, missing_id, "slack", "HTTP 502")
