from __future__ import annotations

import os
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

import pytest

from api import activism
from etl import activism_campaign_flow, activism_flow
from etl.activism_detection import (
    ActivismEvent,
    ensure_activism_events_table,
    insert_activism_events,
)


class _Cursor:
    def __init__(
        self,
        row: tuple[Any, ...] | None = None,
        *,
        rows: list[tuple[Any, ...]] | None = None,
        rowcount: int = 1,
    ) -> None:
        self._row = row
        self._rows = rows or ([] if row is None else [row])
        self.rowcount = rowcount
        self.lastrowid = None

    def fetchone(self) -> tuple[Any, ...] | None:
        return self._row

    def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._rows)


class _StrictPostgresConn:
    forbidden_tokens = ("AUTOINCREMENT", "INSERT OR IGNORE", "PRAGMA")

    def __init__(self) -> None:
        self.executed: list[tuple[str, Any]] = []

    @property
    def statements(self) -> list[str]:
        return [sql for sql, _params in self.executed]

    @property
    def params(self) -> list[Any]:
        return [params for _sql, params in self.executed]

    def execute(self, sql: str, params: Any = None) -> _Cursor:
        normalized = " ".join(sql.split())
        for token in self.forbidden_tokens:
            if token in normalized.upper():
                raise AssertionError(f"SQLite-only SQL used for Postgres: {token}")
        if "?" in normalized:
            raise AssertionError("SQLite placeholder used for Postgres")
        self.executed.append((normalized, params))
        if normalized.startswith("SELECT to_regclass"):
            return _Cursor(("activism_campaign_timeline",))
        if normalized.startswith("SELECT filing_id FROM activism_filings"):
            return _Cursor(None, rowcount=0)
        if normalized.startswith("INSERT INTO activism_filings"):
            return _Cursor((42,))
        if normalized.startswith("SELECT filing_id, event_id, event_date"):
            return _Cursor(rows=[])
        return _Cursor()


def test_activism_table_setup_uses_postgres_ddl_without_sqlite_tokens() -> None:
    conn = _StrictPostgresConn()

    activism_flow._ensure_activism_filings_table(conn)
    ensure_activism_events_table(conn)

    statements = "\n".join(conn.statements)
    assert "BIGSERIAL PRIMARY KEY" in statements
    assert "MANAGER_ID BIGINT NOT NULL REFERENCES MANAGERS(MANAGER_ID)" in statements.upper()
    assert "FILING_ID BIGINT NOT NULL REFERENCES ACTIVISM_FILINGS(FILING_ID)" in statements.upper()
    assert "FILING_TYPE TEXT NOT NULL CHECK" in statements.upper()
    assert "FILED_DATE DATE NOT NULL" in statements.upper()
    assert "NUMERIC(8,4)" in statements.upper()
    assert "TEXT[]" in statements
    assert "DOUBLE PRECISION" not in statements.upper()
    assert "MANAGER_ID INTEGER" not in statements.upper()
    assert "FILING_ID INTEGER" not in statements.upper()
    assert "FILED_DATE TEXT" not in statements.upper()
    assert "AUTOINCREMENT" not in statements
    assert "INSERT OR IGNORE" not in statements
    assert "PRAGMA" not in statements


def test_activism_event_insert_uses_backend_placeholder_and_conflict_clause() -> None:
    conn = _StrictPostgresConn()
    event = ActivismEvent(
        manager_id=1,
        filing_id=2,
        event_type="initial_stake",
        subject_company="Example Co",
        subject_cusip="123456789",
        ownership_pct=5.1,
        previous_pct=None,
        delta_pct=None,
    )

    inserted = insert_activism_events(conn, [event])

    assert inserted == [event]
    insert_sql = next(
        sql for sql in conn.statements if sql.startswith("INSERT INTO activism_events")
    )
    assert "%s" in insert_sql
    assert "ON CONFLICT DO NOTHING" in insert_sql
    assert "INSERT OR IGNORE" not in insert_sql
    assert "?" not in insert_sql


def test_activism_filing_upsert_uses_postgres_placeholders_and_array_members() -> None:
    conn = _StrictPostgresConn()
    filing_id, is_new = activism_flow._upsert_activism_filing(
        conn,
        manager_id=7,
        filing={"form": "SC 13D", "filed": "2026-05-09", "url": "https://sec.example/filing"},
        parsed={
            "subject_company": "Example Co",
            "cusip": "123456789",
            "ownership_pct": 6.2,
            "shares": 1000,
            "group_members": ["Fund A", "Fund B"],
            "purpose_snippet": "Engagement",
        },
        raw_key="raw/activism/example.txt",
    )

    assert (filing_id, is_new) == (42, True)
    insert_sql = next(
        sql for sql in conn.statements if sql.startswith("INSERT INTO activism_filings")
    )
    assert "%s" in insert_sql
    assert "?" not in insert_sql
    insert_params = conn.params[-1]
    assert insert_params[6] == ["Fund A", "Fund B"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure_point",
    ["detect_events", "_stage_activism_event_alert_pending"],
    ids=["detect", "stage"],
)
async def test_postgres_retry_stages_events_if_first_attempt_failed(monkeypatch, failure_point):
    class AutocommitConnection(_StrictPostgresConn):
        filing_id: int | None = None

        @contextmanager
        def transaction(self):
            before = self.filing_id
            try:
                yield
            except BaseException:
                self.filing_id = before
                raise

        def execute(self, sql, params=None):
            cursor = super().execute(sql, params)
            if sql.startswith("SELECT filing_id FROM activism_filings"):
                return _Cursor((self.filing_id,)) if self.filing_id is not None else _Cursor()
            if sql.startswith("INSERT INTO activism_filings"):
                self.filing_id = cursor.fetchone()[0]
            return cursor

        def commit(self):
            pass

        def rollback(self):
            pass  # An autocommitted statement cannot be rolled back.

        def close(self):
            pass

    conn = AutocommitConnection()
    filing = {"form": "SC 13D", "filed": "2026-05-09", "accession": "retry"}
    parsed = {"subject_company": "Example Co", "cusip": "123456789", "ownership_pct": 6.2}
    staged: list[int] = []

    async def list_filings(*args, **kwargs):
        return [filing]

    async def download(_):
        return "example filing"

    async def parse(*args, **kwargs):
        return parsed

    async def drain(*args):
        return 0, 0

    def stage(conn, engine, events):
        staged.extend(event.filing_id for event in events)

    def fail_before_commit(*args, **kwargs):
        raise RuntimeError("filing processing failed")

    monkeypatch.setattr(activism_flow, "connect_db", lambda _: conn)
    monkeypatch.setattr(activism_flow, "_load_manager_row", lambda *_: ("Manager", "123"))
    monkeypatch.setattr(activism_flow, "acquire_manager_ingestion_lock", lambda *_: True)
    monkeypatch.setattr(activism_flow, "release_manager_ingestion_lock", lambda *_: None)
    monkeypatch.setattr(activism_flow, "_drain_pending_activism_event_alerts", drain)
    monkeypatch.setattr(activism_flow, "_stage_activism_event_alert_pending", stage)
    monkeypatch.setattr(activism_flow.S3, "put_object", lambda **_: None)
    monkeypatch.setattr(activism_flow.edgar, "list_new_filings", list_filings)
    monkeypatch.setattr(activism_flow.edgar, "download", download)
    monkeypatch.setattr(activism_flow.edgar, "parse", parse)

    with monkeypatch.context() as patch:
        patch.setattr(activism_flow, failure_point, fail_before_commit)
        with pytest.raises(RuntimeError, match="filing processing failed"):
            await activism_flow.fetch_activism_filings.fn(7, "2026-05-01")

    assert conn.filing_id is None
    assert staged == []

    retried = await activism_flow.fetch_activism_filings.fn(7, "2026-05-01")

    assert conn.filing_id is not None
    assert [row["filing_id"] for row in retried] == [conn.filing_id]
    assert set(staged) == {conn.filing_id}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "scenario",
    ["active-erasure", "dispatched", "dispatch-error"],
    ids=["active-erasure", "dispatched", "dispatch-error"],
)
async def test_postgres_restart_drain_acquires_erasure_lock_and_respects_active_erasure(
    monkeypatch, scenario
):
    from services.manager_deletion import _manager_lock_key

    manager_id = 7
    expected_lock_key = _manager_lock_key(manager_id)

    class AdvisoryLockPostgresConn(_StrictPostgresConn):
        def __init__(self, *, erasure_active: bool) -> None:
            super().__init__()
            self.autocommit = True
            self.erasure_active = erasure_active
            self.lock_held = False
            self.lock_events: list[tuple[str, int]] = []
            self.pending_ids = [101]
            self.rollbacks = 0
            self.commits = 0

        def execute(self, sql: str, params: Any = None) -> _Cursor:
            cursor = super().execute(sql, params)
            normalized = " ".join(sql.split())
            if normalized == "SELECT pg_advisory_lock(%s)":
                assert params == (expected_lock_key,)
                self.lock_held = True
                self.lock_events.append(("lock", expected_lock_key))
                return _Cursor((None,))
            if normalized == "SELECT pg_advisory_unlock(%s)":
                assert params == (expected_lock_key,)
                self.lock_held = False
                self.lock_events.append(("unlock", expected_lock_key))
                return _Cursor((True,))
            if normalized.startswith("SELECT column_name FROM information_schema.columns"):
                return _Cursor(rows=[("manager_id",)])
            if normalized.startswith("SELECT 1 FROM managers"):
                return _Cursor((1,))
            if normalized.startswith("SELECT to_regclass"):
                return _Cursor(("manager_deletion_operations",))
            if normalized.startswith("SELECT 1 FROM manager_deletion_operations"):
                return _Cursor((1,)) if self.erasure_active else _Cursor(None, rowcount=0)
            if normalized.startswith("SELECT COUNT(*) FROM activism_event_alert_pending"):
                return _Cursor((len(self.pending_ids),))
            if normalized.startswith("SELECT pending.event_id FROM activism_event_alert_pending"):
                if not self.pending_ids:
                    return _Cursor(None, rowcount=0)
                return _Cursor((self.pending_ids[0],))
            if normalized.startswith("SELECT event_id, manager_id, filing_id, event_type"):
                return _Cursor(
                    (
                        101,
                        manager_id,
                        42,
                        "initial_stake",
                        "Example Co",
                        "123456789",
                        6.2,
                        None,
                        None,
                        "2026-05-09T12:00:00+00:00",
                        None,
                    )
                )
            return cursor

        def commit(self) -> None:
            self.commits += 1

        def rollback(self) -> None:
            self.rollbacks += 1

    conn = AdvisoryLockPostgresConn(erasure_active=(scenario == "active-erasure"))
    dispatched_under_lock: list[bool] = []

    def fake_observed(_conn, _engine, _event_id, _alert_event):
        assert conn.lock_held is True
        return {"1": ["email"]}

    async def fake_fire(_conn, _event, **kwargs):
        dispatched_under_lock.append(conn.lock_held)
        if scenario == "dispatch-error":
            raise RuntimeError("channel transport failure")
        return [1]

    def fake_retire(_conn, _engine, event_id, _alert_event, **kwargs):
        assert conn.lock_held is True
        conn.pending_ids = [pid for pid in conn.pending_ids if pid != event_id]

    monkeypatch.setattr(activism_flow, "_pending_observed_channels", fake_observed)
    monkeypatch.setattr(activism_flow.alert_integration, "fire_alerts_for_event", fake_fire)
    monkeypatch.setattr(activism_flow, "_retire_activism_event_alert_pending", fake_retire)

    if scenario == "dispatch-error":
        with pytest.raises(RuntimeError, match="channel transport failure"):
            await activism_flow._drain_pending_activism_event_alerts(conn, manager_id)
        assert dispatched_under_lock == [True]
        assert conn.rollbacks == 1
    else:
        result = await activism_flow._drain_pending_activism_event_alerts(conn, manager_id)
        if scenario == "active-erasure":
            assert result == (0, 0)
            assert dispatched_under_lock == []
            assert not any("activism_event_alert_pending" in stmt for stmt in conn.statements)
        else:
            assert result == (1, 1)
            assert dispatched_under_lock == [True]
            assert conn.pending_ids == []

    assert conn.lock_held is False
    assert conn.lock_events == [("lock", expected_lock_key), ("unlock", expected_lock_key)]


@pytest.fixture(params=["id", "manager_id"])
def activism_sqlite(request: pytest.FixtureRequest) -> Iterator[sqlite3.Connection]:
    conn = sqlite3.connect(":memory:")
    conn.execute(f"CREATE TABLE managers ({request.param} INTEGER PRIMARY KEY, name TEXT)")
    conn.executescript("""
        INSERT INTO managers VALUES (7, 'Example Manager');
        CREATE TABLE activism_filings (
            filing_id INTEGER PRIMARY KEY, manager_id INTEGER, filing_type TEXT,
            subject_company TEXT, subject_cusip TEXT, ownership_pct REAL,
            shares INTEGER, filed_date TEXT, url TEXT
        );
        INSERT INTO activism_filings VALUES
            (10, 7, 'SC 13D', 'Example Co', '123456789', 6.2, 1000, '2026-05-09', NULL);
        CREATE TABLE activism_events (
            event_id INTEGER PRIMARY KEY, manager_id INTEGER, event_type TEXT,
            subject_company TEXT, subject_cusip TEXT, ownership_pct REAL,
            previous_pct REAL, delta_pct REAL, threshold_crossed REAL, detected_at TEXT
        );
        INSERT INTO activism_events VALUES
            (20, 7, 'initial_stake', 'Example Co', '123456789', 6.2,
             NULL, NULL, NULL, '2026-05-09T12:00:00');
        CREATE TABLE activism_campaigns (
            campaign_id INTEGER PRIMARY KEY, manager_id INTEGER, target_identifier TEXT,
            target_company TEXT, first_filed TEXT, last_filed TEXT, status TEXT,
            peak_ownership_pct REAL, latest_ownership_pct REAL, filing_count INTEGER,
            event_count INTEGER, latest_event_type TEXT, data_quality_flags TEXT,
            window_return REAL
        );
        INSERT INTO activism_campaigns VALUES
            (30, 7, '123456789', 'Example Co', '2026-05-09', '2026-05-09', 'active',
             6.2, 6.2, 1, 1, 'initial_stake', '[]', 0.12);
    """)
    try:
        yield conn
    finally:
        conn.close()


@pytest.mark.parametrize("missing_manager", [False, True])
@pytest.mark.parametrize(
    "query,kwargs,record_key,expected",
    [
        (activism.query_activism_filings, {"manager_id": 7}, "filing_id", 10),
        (activism.query_activism_events, {"manager_id": 7}, "event_id", 20),
        (activism.query_active_campaigns, {}, "event_count", 1),
        (activism.query_activism_campaigns, {"manager_id": 7}, "campaign_id", 30),
        (activism.query_manager_activism_profile, {"manager_id": 7}, "campaign_count", 1),
    ],
)
def test_activism_queries_resolve_manager_join(
    activism_sqlite, missing_manager, query, kwargs, record_key, expected
):
    if missing_manager:
        activism_sqlite.execute("DELETE FROM managers")

    result = query(activism_sqlite, **kwargs)
    if isinstance(result, list):
        assert len(result) == 1
        result = result[0]
    assert result is not None
    assert getattr(result, record_key) == expected
    assert result.manager_name == (None if missing_manager else "Example Manager")


@pytest.mark.parametrize(
    "query,filter_name",
    [
        (activism.query_activism_filings, "cusip"),
        (activism.query_activism_events, "cusip"),
        (activism.query_activism_campaigns, "target_identifier"),
    ],
)
def test_activism_join_keeps_filters_parameterized(activism_sqlite, query, filter_name):
    assert len(query(activism_sqlite, **{filter_name: "123456789"})) == 1
    assert query(activism_sqlite, **{filter_name: "123456789' OR 1=1 --"}) == []


def test_activism_timeline_needs_no_manager_join(activism_sqlite):
    entries = activism.query_activism_timeline(activism_sqlite, 7)
    assert [entry.type for entry in entries] == ["event", "filing"]
    assert all(entry.ownership_pct == 6.2 for entry in entries)


def test_campaign_timeline_order_by_uses_postgres_placeholders() -> None:
    conn = _StrictPostgresConn()

    assert activism.query_activism_campaign_timeline(conn, 30) == []
    query_sql = next(
        sql for sql in conn.statements if sql.startswith("SELECT filing_id, event_id, event_date")
    )
    assert "%s" in query_sql
    assert "?" not in query_sql
    assert "'%/A'" not in query_sql
    assert conn.params[-1] == (30, "%/A")


_ACTIVISM_PG_DDL_PREFIXES = (
    "CREATE TABLE IF NOT EXISTS managers (",
    "CREATE TABLE IF NOT EXISTS activism_filings (",
    "CREATE INDEX IF NOT EXISTS idx_activism_",
    "CREATE TABLE IF NOT EXISTS activism_events (",
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_activism_events_",
    "CREATE TABLE IF NOT EXISTS activism_campaigns (",
    "CREATE TABLE IF NOT EXISTS activism_campaign_timeline (",
    "CREATE UNIQUE INDEX IF NOT EXISTS uq_activism_campaign_timeline_",
    "CREATE TABLE IF NOT EXISTS activism_documents (",
)


@pytest.fixture
def activism_pg_url() -> str:
    url = os.environ.get("MGRDB_PG_TEST_URL")
    if not url:
        pytest.skip("MGRDB_PG_TEST_URL not set; skipping Postgres activism autocommit tests")
    return url


def _bootstrap_activism_pg_schema(conn: Any, schema_name: str) -> None:
    """Create an isolated schema with canonical activism tables from schema.sql."""
    from tests.test_schema_postgres_bootstrap import SCHEMA_SQL, _split_sql_statements

    conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
    conn.execute(f'CREATE SCHEMA "{schema_name}"')
    conn.execute(f'SET search_path TO "{schema_name}"')
    for stmt in _split_sql_statements(SCHEMA_SQL.read_text()):
        if stmt.startswith(_ACTIVISM_PG_DDL_PREFIXES):
            conn.execute(stmt)


def test_materialize_activism_campaigns_postgres_autocommit_commits_and_reads_back(
    activism_pg_url: str,
) -> None:
    psycopg = pytest.importorskip("psycopg")
    schema_name = "mgr_activism_autocommit_commit"
    with psycopg.connect(activism_pg_url, autocommit=True) as conn:
        try:
            _bootstrap_activism_pg_schema(conn, schema_name)
            manager_id = conn.execute(
                "INSERT INTO managers(name, cik) VALUES (%s, %s) RETURNING manager_id",
                ("Autocommit Activist", "0001971001"),
            ).fetchone()[0]
            filing_1 = conn.execute(
                "INSERT INTO activism_filings("
                "manager_id, filing_type, subject_company, subject_cusip, "
                "ownership_pct, shares, filed_date, url) "
                "VALUES (%s, 'SC 13D', 'Target Alpha Inc', '123456789', "
                "5.5, 100000, '2026-05-01', 'https://sec.example/13d-1') "
                "RETURNING filing_id",
                (manager_id,),
            ).fetchone()[0]
            filing_2 = conn.execute(
                "INSERT INTO activism_filings("
                "manager_id, filing_type, subject_company, subject_cusip, "
                "ownership_pct, shares, filed_date, url) "
                "VALUES (%s, 'SC 13D/A', 'Target Alpha Inc', '123456789', "
                "7.2, 130000, '2026-05-15', 'https://sec.example/13da-2') "
                "RETURNING filing_id",
                (manager_id,),
            ).fetchone()[0]
            conn.execute(
                "INSERT INTO activism_events("
                "manager_id, filing_id, event_type, subject_company, subject_cusip, "
                "ownership_pct) VALUES (%s, %s, 'initial_stake', 'Target Alpha Inc', '123456789', 5.5)",
                (manager_id, filing_1),
            )
            conn.execute(
                "INSERT INTO activism_events("
                "manager_id, filing_id, event_type, subject_company, subject_cusip, "
                "ownership_pct, previous_pct, delta_pct) "
                "VALUES (%s, %s, 'stake_increase', 'Target Alpha Inc', '123456789', 7.2, 5.5, 1.7)",
                (manager_id, filing_2),
            )

            assert conn.autocommit is True
            assert conn.info.transaction_status == psycopg.pq.TransactionStatus.IDLE

            # Call directly on the autocommit connection with no caller BEGIN.
            summary = activism_campaign_flow.materialize_activism_campaigns(conn)

            assert summary.filings_scanned == 2
            assert summary.campaigns_written == 1
            assert summary.timeline_rows_written == 2

            with psycopg.connect(activism_pg_url, autocommit=True) as reader:
                reader.execute(f'SET search_path TO "{schema_name}"')
                assert reader.execute("SELECT COUNT(*) FROM activism_campaigns").fetchone() == (1,)
                assert reader.execute(
                    "SELECT COUNT(*) FROM activism_campaign_timeline"
                ).fetchone() == (2,)
                assert reader.execute("SELECT COUNT(*) FROM activism_documents").fetchone() == (2,)
        finally:
            conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')


def test_materialize_activism_campaigns_postgres_autocommit_rolls_back_and_retries(
    activism_pg_url: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    psycopg = pytest.importorskip("psycopg")
    schema_name = "mgr_activism_autocommit_rollback"
    with psycopg.connect(activism_pg_url, autocommit=True) as conn:
        try:
            _bootstrap_activism_pg_schema(conn, schema_name)
            manager_id = conn.execute(
                "INSERT INTO managers(name, cik) VALUES (%s, %s) RETURNING manager_id",
                ("Rollback Activist", "0001971002"),
            ).fetchone()[0]
            filing_1 = conn.execute(
                "INSERT INTO activism_filings("
                "manager_id, filing_type, subject_company, subject_cusip, "
                "ownership_pct, shares, filed_date, url) "
                "VALUES (%s, 'SC 13D', 'Target One Corp', '111111111', "
                "6.1, 100000, '2026-05-01', 'https://sec.example/target-1') "
                "RETURNING filing_id",
                (manager_id,),
            ).fetchone()[0]
            filing_2 = conn.execute(
                "INSERT INTO activism_filings("
                "manager_id, filing_type, subject_company, subject_cusip, "
                "ownership_pct, shares, filed_date, url) "
                "VALUES (%s, 'SC 13D', 'Target Two Corp', '222222222', "
                "8.4, 200000, '2026-05-02', 'https://sec.example/target-2') "
                "RETURNING filing_id",
                (manager_id,),
            ).fetchone()[0]
            conn.execute(
                "INSERT INTO activism_events("
                "manager_id, filing_id, event_type, subject_company, subject_cusip, "
                "ownership_pct) VALUES (%s, %s, 'initial_stake', 'Target One Corp', '111111111', 6.1)",
                (manager_id, filing_1),
            )
            conn.execute(
                "INSERT INTO activism_events("
                "manager_id, filing_id, event_type, subject_company, subject_cusip, "
                "ownership_pct) VALUES (%s, %s, 'initial_stake', 'Target Two Corp', '222222222', 8.4)",
                (manager_id, filing_2),
            )
            filings_before = conn.execute(
                "SELECT filing_id, manager_id, subject_cusip "
                "FROM activism_filings ORDER BY filing_id"
            ).fetchall()
            assert len(filings_before) == 2

            original_upsert = activism_campaign_flow._upsert_campaign
            calls = 0

            def fail_after_first_campaign(*args: Any, **kwargs: Any) -> int:
                nonlocal calls
                calls += 1
                if calls == 2:
                    raise RuntimeError("injected mid-materialization failure")
                return original_upsert(*args, **kwargs)

            monkeypatch.setattr(
                activism_campaign_flow, "_upsert_campaign", fail_after_first_campaign
            )

            with pytest.raises(RuntimeError, match="injected mid-materialization failure"):
                activism_campaign_flow.materialize_activism_campaigns(conn)

            assert calls == 2
            with psycopg.connect(activism_pg_url, autocommit=True) as reader:
                reader.execute(f'SET search_path TO "{schema_name}"')
                assert reader.execute("SELECT COUNT(*) FROM activism_campaigns").fetchone() == (0,)
                assert reader.execute(
                    "SELECT COUNT(*) FROM activism_campaign_timeline"
                ).fetchone() == (0,)
                assert reader.execute("SELECT COUNT(*) FROM activism_documents").fetchone() == (0,)
                assert (
                    reader.execute(
                        "SELECT filing_id, manager_id, subject_cusip "
                        "FROM activism_filings ORDER BY filing_id"
                    ).fetchall()
                    == filings_before
                )

            monkeypatch.setattr(activism_campaign_flow, "_upsert_campaign", original_upsert)
            summary = activism_campaign_flow.materialize_activism_campaigns(conn)

            assert summary.filings_scanned == 2
            assert summary.campaigns_written == 2
            assert summary.timeline_rows_written == 2
            with psycopg.connect(activism_pg_url, autocommit=True) as reader:
                reader.execute(f'SET search_path TO "{schema_name}"')
                assert reader.execute("SELECT COUNT(*) FROM activism_campaigns").fetchone() == (2,)
                assert reader.execute(
                    "SELECT COUNT(*) FROM activism_campaign_timeline"
                ).fetchone() == (2,)
                assert reader.execute("SELECT COUNT(*) FROM activism_documents").fetchone() == (2,)
        finally:
            conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')


class _TransactionalPostgresConn(_StrictPostgresConn):
    """Postgres-like test double enforcing SAVEPOINT transaction-block rules."""

    def __init__(self, *, autocommit: bool) -> None:
        super().__init__()
        self.autocommit = autocommit
        self.in_transaction = not autocommit
        self.transaction_entries = 0
        self.transaction_commits = 0
        self.transaction_rollbacks = 0
        self.direct_commits = 0

    def execute(self, sql: str, params: Any = None) -> _Cursor:
        normalized = " ".join(sql.split())
        if normalized.upper().startswith("SAVEPOINT ") and not self.in_transaction:
            raise AssertionError("SAVEPOINT can only be used in transaction blocks")
        if normalized.startswith("SELECT to_regclass"):
            self.executed.append((normalized, params))
            return _Cursor(("activism_filings",))
        return super().execute(sql, params)

    @contextmanager
    def transaction(self) -> Iterator[None]:
        self.transaction_entries += 1
        was_in_tx = self.in_transaction
        self.in_transaction = True
        try:
            yield
        except BaseException:
            self.transaction_rollbacks += 1
            raise
        else:
            self.transaction_commits += 1
        finally:
            self.in_transaction = was_in_tx

    def commit(self) -> None:
        self.direct_commits += 1


def test_materialize_activism_campaigns_postgres_autocommit_uses_transaction_context(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    expected = activism_campaign_flow.CampaignRunSummary(
        filings_scanned=2, campaigns_written=1, timeline_rows_written=2
    )
    observed_in_tx: list[bool] = []

    def fake_materialize(conn: Any, *args: Any, **kwargs: Any) -> Any:
        observed_in_tx.append(conn.in_transaction)
        return expected

    monkeypatch.setattr(activism_campaign_flow, "_materialize_activism_campaigns", fake_materialize)

    conn = _TransactionalPostgresConn(autocommit=True)
    summary = activism_campaign_flow.materialize_activism_campaigns(conn)

    assert summary == expected
    assert observed_in_tx == [True]
    assert conn.transaction_entries == 1
    assert conn.transaction_commits == 1
    assert conn.transaction_rollbacks == 0
    assert conn.direct_commits == 0
    assert not any(stmt.upper().startswith("SAVEPOINT") for stmt in conn.statements)

    def fail_materialize(*args: Any, **kwargs: Any) -> Any:
        raise RuntimeError("boom inside transaction")

    monkeypatch.setattr(activism_campaign_flow, "_materialize_activism_campaigns", fail_materialize)
    failing_conn = _TransactionalPostgresConn(autocommit=True)
    with pytest.raises(RuntimeError, match="boom inside transaction"):
        activism_campaign_flow.materialize_activism_campaigns(failing_conn)

    assert failing_conn.transaction_entries == 1
    assert failing_conn.transaction_commits == 0
    assert failing_conn.transaction_rollbacks == 1
    assert failing_conn.direct_commits == 0
    assert not any(stmt.upper().startswith("SAVEPOINT") for stmt in failing_conn.statements)


def test_materialize_activism_campaigns_postgres_transactional_keeps_savepoint_path(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    expected = activism_campaign_flow.CampaignRunSummary(
        filings_scanned=1, campaigns_written=1, timeline_rows_written=1
    )
    monkeypatch.setattr(
        activism_campaign_flow,
        "_materialize_activism_campaigns",
        lambda *args, **kwargs: expected,
    )

    conn = _TransactionalPostgresConn(autocommit=False)
    summary = activism_campaign_flow.materialize_activism_campaigns(conn)

    assert summary == expected
    assert conn.transaction_entries == 0
    assert conn.direct_commits == 1
    savepoint_stmts = [stmt for stmt in conn.statements if "SAVEPOINT" in stmt.upper()]
    assert savepoint_stmts == [
        "SAVEPOINT activism_campaign_materialization",
        "RELEASE SAVEPOINT activism_campaign_materialization",
    ]

    def fail_materialize(*args: Any, **kwargs: Any) -> Any:
        raise RuntimeError("boom inside savepoint")

    monkeypatch.setattr(activism_campaign_flow, "_materialize_activism_campaigns", fail_materialize)
    failing_conn = _TransactionalPostgresConn(autocommit=False)
    with pytest.raises(RuntimeError, match="boom inside savepoint"):
        activism_campaign_flow.materialize_activism_campaigns(failing_conn)

    assert failing_conn.transaction_entries == 0
    assert failing_conn.direct_commits == 0
    fail_savepoint_stmts = [stmt for stmt in failing_conn.statements if "SAVEPOINT" in stmt.upper()]
    assert fail_savepoint_stmts == [
        "SAVEPOINT activism_campaign_materialization",
        "ROLLBACK TO SAVEPOINT activism_campaign_materialization",
        "RELEASE SAVEPOINT activism_campaign_materialization",
    ]


def test_materialize_activism_campaigns_postgres_transactional_caller_commits_and_reads_back(
    activism_pg_url: str,
) -> None:
    psycopg = pytest.importorskip("psycopg")
    schema_name = "mgr_activism_transactional_commit"
    with psycopg.connect(activism_pg_url, autocommit=False) as conn:
        try:
            _bootstrap_activism_pg_schema(conn, schema_name)
            manager_id = conn.execute(
                "INSERT INTO managers(name, cik) VALUES (%s, %s) RETURNING manager_id",
                ("Transactional Activist", "0001971003"),
            ).fetchone()[0]
            filing_1 = conn.execute(
                "INSERT INTO activism_filings("
                "manager_id, filing_type, subject_company, subject_cusip, "
                "ownership_pct, shares, filed_date, url) "
                "VALUES (%s, 'SC 13D', 'Target Gamma Inc', '987654321', "
                "5.8, 120000, '2026-05-05', 'https://sec.example/gamma-1') "
                "RETURNING filing_id",
                (manager_id,),
            ).fetchone()[0]
            conn.execute(
                "INSERT INTO activism_events("
                "manager_id, filing_id, event_type, subject_company, subject_cusip, "
                "ownership_pct) VALUES (%s, %s, 'initial_stake', 'Target Gamma Inc', '987654321', 5.8)",
                (manager_id, filing_1),
            )

            assert conn.autocommit is False
            assert conn.info.transaction_status == psycopg.pq.TransactionStatus.INTRANS

            summary = activism_campaign_flow.materialize_activism_campaigns(conn)

            assert summary.filings_scanned == 1
            assert summary.campaigns_written == 1
            assert summary.timeline_rows_written == 1

            with psycopg.connect(activism_pg_url, autocommit=True) as reader:
                reader.execute(f'SET search_path TO "{schema_name}"')
                assert reader.execute("SELECT COUNT(*) FROM activism_campaigns").fetchone() == (1,)
                assert reader.execute(
                    "SELECT COUNT(*) FROM activism_campaign_timeline"
                ).fetchone() == (1,)
                assert reader.execute("SELECT COUNT(*) FROM activism_documents").fetchone() == (1,)
        finally:
            conn.rollback()
            conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
            conn.commit()
