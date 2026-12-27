import hashlib
import json
import logging
import sqlite3
import sys
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import httpx
import pytest

sys.path.append(str(Path(__file__).resolve().parents[1]))

import adapters.edgar as edgar
import etl.edgar_flow as flow
from etl import point_in_time


@pytest.mark.parametrize(
    "schema, rows",
    [
        (None, []),
        ("name TEXT, cik TEXT", []),
        ("manager_id INTEGER, name TEXT", []),
        ("id INTEGER, cik TEXT", [(None, "0")]),
        ("id INTEGER, cik TEXT", [(7, "other")]),
        ("id INTEGER, cik TEXT", [(7, "0")]),
    ],
)
def test_manager_lookup_rejects_missing_or_deleted_manager(monkeypatch, schema, rows):
    conn = sqlite3.connect(":memory:")
    try:
        if schema:
            conn.execute(f"CREATE TABLE managers ({schema})")
            conn.executemany("INSERT INTO managers VALUES (?, ?)", rows)
        deleted = Mock(return_value=True)
        monkeypatch.setattr(flow, "manager_deletion_active", deleted)
        assert flow._manager_id_for_cik(conn, "0") is None
        if rows == [(7, "0")]:
            deleted.assert_called_once_with(conn, 7)
        else:
            deleted.assert_not_called()
    finally:
        conn.close()


@pytest.mark.parametrize(
    "schema", [None, "manager_id INTEGER", "manager_id INTEGER, filed_date TEXT"]
)
def test_watermark_unavailable_without_filing_history(monkeypatch, tmp_path, schema):
    db_path = tmp_path / "watermark.db"
    conn = sqlite3.connect(db_path)
    try:
        if schema:
            conn.execute(f"CREATE TABLE filings ({schema})")
        conn.commit()
    finally:
        conn.close()
    monkeypatch.setattr(flow, "DB_PATH", str(db_path))
    assert flow._latest_filed_date_for_cik("missing") is None


def test_holdings_resolution_failure_preserves_raw_rows(monkeypatch, caplog):
    conn = sqlite3.connect(":memory:")
    try:
        flow._ensure_legacy_tables(conn)
        conn.execute("INSERT INTO holdings(filing_id, cusip) VALUES (1, 'OLD')")
        resolver = Mock(side_effect=RuntimeError("resolver unavailable"))
        monkeypatch.setattr(flow, "resolve_holding_identifiers", resolver)
        with caplog.at_level(logging.WARNING, logger=flow.__name__):
            flow._replace_holdings_for_filing(
                conn,
                filing_id=1,
                rows=[{"cusip": "RAW", "sshPrnamt": "12", "value": "34"}],
                manager_id=None,
                cik="0",
                accession="1",
                filed_date=None,
            )
        assert conn.execute("SELECT cusip, shares, value_usd FROM holdings").fetchall() == [
            ("RAW", 12, 34)
        ]
        assert resolver.call_count == 1
        assert "Identifier resolution failed; inserting raw holdings" in caplog.messages
    finally:
        conn.close()


def test_empty_holdings_do_not_delete_existing_rows(monkeypatch):
    conn = sqlite3.connect(":memory:")
    try:
        flow._ensure_legacy_tables(conn)
        conn.execute("INSERT INTO holdings(filing_id, cusip) VALUES (1, 'KEEP')")
        resolver = Mock(side_effect=AssertionError("empty holdings must not resolve"))
        monkeypatch.setattr(flow, "resolve_holding_identifiers", resolver)
        flow._replace_holdings_for_filing(
            conn, filing_id=1, rows=[], manager_id=1, cik="0", accession="1", filed_date=None
        )
        assert conn.execute("SELECT cusip FROM holdings").fetchall() == [("KEEP",)]
        resolver.assert_not_called()
    finally:
        conn.close()


def test_bitemporal_unowned_filing_rerun_preserves_version(monkeypatch, tmp_path):
    conn = _connect_bitemporal_holdings_db(tmp_path)
    resolver = Mock()
    monkeypatch.setattr(flow, "resolve_holding_identifiers", resolver)
    try:
        kwargs = {
            "filing_id": 1,
            "rows": [{"cusip": "AAA", "sshPrnamt": 12, "value": 34}],
            "manager_id": None,
            "cik": "0",
            "accession": "1",
            "filed_date": "2024-05-01",
        }
        flow._replace_holdings_for_filing(conn, **kwargs)
        flow._replace_holdings_for_filing(conn, **kwargs)
        assert [
            tuple(row)
            for row in conn.execute(
                "SELECT cusip, shares, value_usd, version, superseded_at FROM holdings"
            )
        ] == [("AAA", 12, 34.0, 1, None)]
        resolver.assert_called_once()
    finally:
        conn.close()


@pytest.mark.asyncio
async def test_deletion_during_second_download_keeps_first_filing(monkeypatch, tmp_path):
    db_path = tmp_path / "deletion.db"
    _setup_relational_schema(db_path)
    monkeypatch.setattr(flow, "DB_PATH", str(db_path))
    monkeypatch.setattr(flow, "ADAPTER", MultiFilingAdapter())
    lock = Mock(side_effect=[True, False])
    release = Mock()
    objects = Mock()
    alerts = AsyncMock()
    monkeypatch.setattr(flow, "acquire_manager_ingestion_lock", lock)
    monkeypatch.setattr(flow, "release_manager_ingestion_lock", release)
    monkeypatch.setattr(flow.S3, "put_object", objects)
    monkeypatch.setattr(flow, "store_document", Mock())
    monkeypatch.setattr(flow, "resolve_holding_identifiers", Mock())
    monkeypatch.setattr(flow, "fire_alerts_for_event", alerts)

    rows = await flow.fetch_and_store.fn("0", "2024-01-01")

    assert rows == [{"nameOfIssuer": "Corp", "cusip": "AAA", "value": 1, "sshPrnamt": 1}]
    assert lock.call_count == 2
    assert release.call_count == objects.call_count == alerts.await_count == 1
    with sqlite3.connect(db_path) as conn:
        assert conn.execute("SELECT COUNT(*) FROM filings").fetchone() == (1,)
        assert conn.execute("SELECT shares FROM holdings").fetchall() == [(1,)]


@pytest.mark.asyncio
async def test_binary_filing_without_manager_skips_text_index(monkeypatch, tmp_path):
    db_path = tmp_path / "binary.db"
    adapter = DummyAdapter()
    adapter.list_new_filings = AsyncMock(return_value=[{}])
    adapter.download = AsyncMock(return_value=b"<xml/>")
    monkeypatch.setattr(flow, "DB_PATH", str(db_path))
    monkeypatch.setattr(flow, "ADAPTER", adapter)
    objects, document = Mock(), Mock()
    alerts = AsyncMock()
    monkeypatch.setattr(flow.S3, "put_object", objects)
    monkeypatch.setattr(flow, "store_document", document)
    monkeypatch.setattr(flow, "resolve_holding_identifiers", Mock())
    monkeypatch.setattr(flow, "fire_alerts_for_event", alerts)

    rows = await flow.fetch_and_store.fn("0", "2024-01-01")

    assert rows == [{"nameOfIssuer": "Corp", "cusip": "AAA", "value": 1, "sshPrnamt": 1}]
    document.assert_not_called()
    raw_key = f"raw/edgar/{hashlib.sha256(b'<xml/>').hexdigest()[:16]}_unknown.xml"
    objects.assert_called_once_with(
        Bucket=flow.BUCKET, Key=raw_key, Body=b"<xml/>", ServerSideEncryption="AES256"
    )
    event = alerts.await_args.args[1]
    assert event.manager_id is None
    assert "filing_id" not in event.payload
    assert event.payload["accession"] == "unknown"
    with sqlite3.connect(db_path) as conn:
        assert conn.execute("SELECT COUNT(*) FROM filings").fetchone() == (0,)
        assert conn.execute("SELECT filing_id, manager_id FROM holdings").fetchall() == [(0, None)]


class DummyAdapter:
    async def list_new_filings(self, cik, since):
        return [{"accession": "1", "cik": cik, "filed": "2024-05-01"}]

    async def download(self, filing):
        return "<xml></xml>"

    async def parse(self, raw):
        return [{"nameOfIssuer": "Corp", "cusip": "AAA", "value": 1, "sshPrnamt": 1}]


class MultiFilingAdapter:
    async def list_new_filings(self, cik, since):
        return [
            {"accession": "1", "cik": cik, "filed": "2024-05-01"},
            {"accession": "2", "cik": cik, "filed": "2024-05-02"},
        ]

    async def download(self, filing):
        return f"<xml accession='{filing['accession']}'></xml>"

    async def parse(self, raw):
        return [{"nameOfIssuer": "Corp", "cusip": "AAA", "value": 1, "sshPrnamt": 1}]


class EmptyFilingAdapter:
    async def list_new_filings(self, cik, since):
        return []

    async def download(self, filing):
        raise AssertionError("download should not be called for empty filings")

    async def parse(self, raw):
        raise AssertionError("parse should not be called for empty filings")


class AmendmentAdapter:
    """Adapter that returns two quarters and an amendment with period_end and form."""

    async def list_new_filings(self, cik, since):
        return [
            {
                "accession": "Q4-2023",
                "cik": cik,
                "filed": "2024-02-01",
                "form": "13F-HR",
                "period_end": "2023-12-31",
            },
            {
                "accession": "Q1-2024",
                "cik": cik,
                "filed": "2024-05-15",
                "form": "13F-HR",
                "period_end": "2024-03-31",
            },
            {
                "accession": "Q1-2024-A",
                "cik": cik,
                "filed": "2024-05-20",
                "form": "13F-HR/A",
                "period_end": "2024-03-31",
            },
        ]

    async def download(self, filing):
        return f"<xml accession='{filing['accession']}'></xml>"

    async def parse(self, raw):
        accession = raw.split("'")[1]
        if "Q4-2023" in accession:
            return [
                {"nameOfIssuer": "Apple", "cusip": "AAPL", "value": 1000, "sshPrnamt": 100},
                {"nameOfIssuer": "Microsoft", "cusip": "MSFT", "value": 2000, "sshPrnamt": 200},
            ]
        elif "Q1-2024" in accession and "A" not in accession:
            return [
                {"nameOfIssuer": "Apple", "cusip": "AAPL", "value": 1100, "sshPrnamt": 110},
                {"nameOfIssuer": "Microsoft", "cusip": "MSFT", "value": 2200, "sshPrnamt": 220},
            ]
        else:  # Amendment
            return [
                {"nameOfIssuer": "Apple", "cusip": "AAPL", "value": 1200, "sshPrnamt": 120},
                {"nameOfIssuer": "Microsoft", "cusip": "MSFT", "value": 2400, "sshPrnamt": 240},
            ]


class MultiRowAdapter:
    async def list_new_filings(self, cik, since):
        return [
            {
                "accession": "1",
                "cik": cik,
                "filed": "2024-05-01",
                "form": "13F-HR",
                "period_end": "2024-03-31",
            }
        ]

    async def download(self, filing):
        return "<xml></xml>"

    async def parse(self, raw):
        return [
            {"nameOfIssuer": "CorpA", "cusip": "AAA", "value": 1, "sshPrnamt": 1},
            {"nameOfIssuer": "CorpB", "cusip": "BBB", "value": 2, "sshPrnamt": 2},
        ]


class StrictPostgresCursor:
    def __init__(self, rows=None):
        self._rows = rows or []

    def fetchall(self):
        return self._rows

    def fetchone(self):
        return self._rows[0] if self._rows else None


class StrictPostgresConnection:
    columns = {
        "managers": {"manager_id", "cik"},
        "filings": {
            "filing_id",
            "manager_id",
            "type",
            "period_end",
            "filed_date",
            "source",
            "raw_key",
            "parsed_payload",
        },
        "holdings": {"holding_id", "filing_id", "cusip", "name_of_issuer", "shares", "value_usd"},
    }

    def __init__(self):
        self.sql = []
        self.params = []
        self.filings = []
        self.holdings = []
        self.commits = 0
        self.transactions = 0
        self.closed = False

    @contextmanager
    def transaction(self):
        self.transactions += 1
        yield

    def execute(self, sql, params=()):
        forbidden = ["PRAGMA", "AUTOINCREMENT", "INSERT OR IGNORE"]
        upper_sql = sql.upper()
        assert not any(token in upper_sql for token in forbidden), sql
        assert "?" not in sql, sql
        self.sql.append(sql)
        self.params.append(tuple(params))

        if "information_schema.columns" in sql:
            assert "table_schema = current_schema()" in sql
            table = params[0]
            return StrictPostgresCursor([(column,) for column in self.columns.get(table, set())])
        if "FROM managers" in sql:
            return StrictPostgresCursor([(321,)])
        if "INSERT INTO filings" in sql:
            self.filings.append(tuple(params))
            return StrictPostgresCursor([(9001,)])
        if "INSERT INTO edgar_filing_alert_intents" in sql:
            return StrictPostgresCursor([(params[0],)])
        if "INSERT INTO holdings" in sql:
            self.holdings.append(tuple(params))
            return StrictPostgresCursor([])
        if "DELETE FROM holdings" in sql:
            self.holdings = [holding for holding in self.holdings if holding[0] != params[0]]
            return StrictPostgresCursor([])
        return StrictPostgresCursor([])

    def commit(self):
        self.commits += 1

    def close(self):
        self.closed = True


def test_edgar_deployment_has_daily_schedule():
    assert flow.edgar_deployment.name == "edgar-nightly"
    assert flow.edgar_deployment.flow_name == flow.edgar_flow.name
    assert flow.edgar_deployment.entrypoint.endswith("etl/edgar_flow.py:edgar_flow")
    assert flow.edgar_deployment.parameters == {"cik_list": None, "since": None}

    schedule = flow.edgar_deployment.schedules[0].schedule
    assert schedule.cron == "0 4 * * *"


def _setup_relational_schema(db_path: Path, cik: str = "0", manager_id: int = 100) -> None:
    conn = sqlite3.connect(db_path)
    conn.execute("""CREATE TABLE IF NOT EXISTS managers (
            manager_id INTEGER PRIMARY KEY,
            name TEXT,
            cik TEXT UNIQUE
        )""")
    conn.execute("""CREATE TABLE IF NOT EXISTS filings (
            filing_id INTEGER PRIMARY KEY AUTOINCREMENT,
            manager_id INTEGER NOT NULL,
            type TEXT NOT NULL,
            period_end TEXT,
            filed_date TEXT,
            source TEXT,
            url TEXT,
            raw_key TEXT UNIQUE,
            schema_version INTEGER,
            FOREIGN KEY(manager_id) REFERENCES managers(manager_id)
        )""")
    conn.execute("""CREATE TABLE IF NOT EXISTS holdings (
            holding_id INTEGER PRIMARY KEY AUTOINCREMENT,
            filing_id INTEGER NOT NULL,
            cusip TEXT,
            name_of_issuer TEXT,
            shares INTEGER,
            value_usd INTEGER,
            FOREIGN KEY(filing_id) REFERENCES filings(filing_id)
        )""")
    conn.execute(
        "INSERT INTO managers(manager_id, name, cik) VALUES (?, ?, ?)",
        (manager_id, "Manager", cik),
    )
    conn.commit()
    conn.close()


@pytest.mark.nightly
@pytest.mark.asyncio
async def test_fetch_and_store_encryption(monkeypatch, tmp_path):
    db_path = tmp_path / "dev.db"
    _setup_relational_schema(db_path)
    monkeypatch.setenv("DB_PATH", str(db_path))
    monkeypatch.setattr(flow, "DB_PATH", str(db_path))
    monkeypatch.setattr(flow, "ADAPTER", DummyAdapter())

    calls = {}

    def put_object(**kwargs):
        calls.update(kwargs)

    monkeypatch.setattr(flow.S3, "put_object", put_object)

    await flow.fetch_and_store.fn("0", "2024-01-01")

    assert calls.get("ServerSideEncryption") == "AES256"
    expected_prefix = hashlib.sha256(b"<xml></xml>").hexdigest()[:16]
    assert calls.get("Key") == f"raw/edgar/{expected_prefix}_1.xml"


@pytest.mark.asyncio
async def test_fetch_and_store_inserts_filings_and_holdings(monkeypatch, tmp_path):
    db_path = tmp_path / "dev.db"
    _setup_relational_schema(db_path)
    monkeypatch.setenv("DB_PATH", str(db_path))
    monkeypatch.setattr(flow, "DB_PATH", str(db_path))
    monkeypatch.setattr(flow, "ADAPTER", MultiFilingAdapter())

    put_calls = []

    def put_object(**kwargs):
        put_calls.append(kwargs)

    stored = []

    def record_document(raw, **kwargs):
        stored.append((raw, kwargs))

    monkeypatch.setattr(flow.S3, "put_object", put_object)
    monkeypatch.setattr(flow, "store_document", record_document)

    results = await flow.fetch_and_store.fn("0", "2024-01-01")

    assert len(results) == 2
    assert len(put_calls) == 2
    assert [item[0] for item in stored] == [
        "<xml accession='1'></xml>",
        "<xml accession='2'></xml>",
    ]
    assert all(item[1]["kind"] == "filing_text" for item in stored)

    conn = sqlite3.connect(db_path)
    filings = conn.execute(
        "SELECT filing_id, manager_id, source, raw_key FROM filings ORDER BY filing_id"
    ).fetchall()
    holdings = conn.execute(
        "SELECT filing_id, cusip, name_of_issuer, shares, value_usd FROM holdings ORDER BY holding_id"
    ).fetchall()
    conn.close()

    assert len(filings) == 2
    assert all(row[1] == 100 for row in filings)
    assert all(row[2] == "edgar" for row in filings)
    assert filings[0][3].endswith("_1.xml")
    assert filings[1][3].endswith("_2.xml")
    assert [row[0] for row in holdings] == [filings[0][0], filings[1][0]]


@pytest.mark.asyncio
async def test_fetch_and_store_fires_new_filing_alerts(monkeypatch, tmp_path):
    db_path = tmp_path / "dev.db"
    _setup_relational_schema(db_path)
    monkeypatch.setenv("DB_PATH", str(db_path))
    monkeypatch.setattr(flow, "DB_PATH", str(db_path))
    monkeypatch.setattr(flow, "ADAPTER", DummyAdapter())
    monkeypatch.setattr(flow.S3, "put_object", lambda **kwargs: kwargs)

    events = []

    async def fake_fire_alerts_for_event(conn, event, **kwargs):
        _ = conn
        events.append(event)
        return [1]

    monkeypatch.setattr(flow, "fire_alerts_for_event", fake_fire_alerts_for_event)

    await flow.fetch_and_store.fn("0", "2024-01-01")

    assert len(events) == 1
    assert events[0].event_type == "new_filing"
    assert events[0].manager_id == 100
    assert events[0].payload["type"] == "13F-HR"
    assert events[0].payload["source"] == "edgar"


@pytest.mark.asyncio
async def test_fetch_and_store_handles_empty_filings(monkeypatch, tmp_path):
    db_path = tmp_path / "dev.db"
    _setup_relational_schema(db_path)
    monkeypatch.setenv("DB_PATH", str(db_path))
    monkeypatch.setattr(flow, "DB_PATH", str(db_path))
    monkeypatch.setattr(flow, "ADAPTER", EmptyFilingAdapter())

    put_calls = []
    stored = []

    def put_object(**kwargs):
        put_calls.append(kwargs)

    def record_document(raw, **kwargs):
        stored.append((raw, kwargs))

    monkeypatch.setattr(flow.S3, "put_object", put_object)
    monkeypatch.setattr(flow, "store_document", record_document)

    results = await flow.fetch_and_store.fn("0", "2024-01-01")

    assert results == []
    assert put_calls == []
    assert stored == []
    conn = sqlite3.connect(db_path)
    filing_count = conn.execute("SELECT COUNT(*) FROM filings").fetchone()[0]
    holding_count = conn.execute("SELECT COUNT(*) FROM holdings").fetchone()[0]
    conn.close()
    assert filing_count == 0
    assert holding_count == 0


@pytest.mark.asyncio
async def test_fetch_and_store_inserts_multiple_rows(monkeypatch, tmp_path):
    db_path = tmp_path / "dev.db"
    _setup_relational_schema(db_path)
    monkeypatch.setenv("DB_PATH", str(db_path))
    monkeypatch.setattr(flow, "DB_PATH", str(db_path))
    monkeypatch.setattr(flow, "ADAPTER", MultiRowAdapter())

    stored = []

    def record_document(raw, **kwargs):
        stored.append((raw, kwargs))

    def put_object(**kwargs):
        expected_prefix = hashlib.sha256(b"<xml></xml>").hexdigest()[:16]
        assert kwargs["Key"] == f"raw/edgar/{expected_prefix}_1.xml"

    monkeypatch.setattr(flow.S3, "put_object", put_object)
    monkeypatch.setattr(flow, "store_document", record_document)

    results = await flow.fetch_and_store.fn("0", "2024-01-01")

    assert len(results) == 2
    borrowed = stored[0][1].pop("connection")
    assert isinstance(borrowed, sqlite3.Connection)
    with pytest.raises(sqlite3.ProgrammingError, match="closed"):
        borrowed.execute("SELECT 1")
    assert stored == [
        (
            "<xml></xml>",
            {
                "db_path": str(db_path),
                "manager_id": 100,
                "kind": "filing_text",
                "filename": "1.xml",
            },
        )
    ]
    conn = sqlite3.connect(db_path)
    filing_id = conn.execute("SELECT filing_id FROM filings").fetchone()[0]
    rows = conn.execute(
        "SELECT filing_id, cusip, value_usd, shares FROM holdings ORDER BY cusip"
    ).fetchall()
    conn.close()
    assert rows == [(filing_id, "AAA", 1, 1), (filing_id, "BBB", 2, 2)]


@pytest.mark.asyncio
async def test_fetch_and_store_uses_postgres_safe_persistence(monkeypatch):
    conn = StrictPostgresConnection()
    monkeypatch.setattr(flow, "connect_db", lambda db_path: conn)
    monkeypatch.setattr(flow, "DB_PATH", "postgres://manager-db")
    monkeypatch.setattr(flow, "ADAPTER", MultiRowAdapter())

    put_calls = []
    stored = []
    events = []

    monkeypatch.setattr(flow.S3, "put_object", lambda **kwargs: put_calls.append(kwargs))
    monkeypatch.setattr(flow, "store_document", lambda raw, **kwargs: stored.append((raw, kwargs)))

    async def fake_fire_alerts_for_event(db_conn, event, **kwargs):
        assert db_conn is conn
        assert conn.commits == 2  # Schema and filing are durable before alert dispatch.
        events.append(event)
        return [1]

    monkeypatch.setattr(flow, "fire_alerts_for_event", fake_fire_alerts_for_event)

    rows = await flow.fetch_and_store.fn("0", "2024-01-01")

    assert len(rows) == 2
    assert len(put_calls) == 1
    assert put_calls[0]["ServerSideEncryption"] == "AES256"
    assert stored == [
        (
            "<xml></xml>",
            {
                "db_path": "postgres://manager-db",
                "connection": conn,
                "manager_id": 321,
                "kind": "filing_text",
                "filename": "1.xml",
            },
        )
    ]
    assert conn.filings == [
        (
            321,
            "13F-HR",
            "2024-05-01",
            "2024-03-31",
            "edgar",
            put_calls[0]["Key"],
            '{"raw_key": "' + put_calls[0]["Key"] + '"}',
        )
    ]
    assert conn.holdings == [
        (9001, "AAA", "CorpA", 1, 1),
        (9001, "BBB", "CorpB", 2, 2),
    ]
    assert conn.commits == 3  # Schema, filing, and alert writes are committed separately.
    assert conn.transactions == 1
    assert conn.closed is True
    assert len(events) == 1
    assert events[0].event_type == "new_filing"
    assert events[0].manager_id == 321
    assert events[0].payload["filing_id"] == 9001


def test_upsert_filing_legacy_handles_minimal_raw_key_schema(tmp_path):
    db_path = tmp_path / "minimal.db"
    conn = sqlite3.connect(db_path)
    conn.execute("CREATE TABLE filings (raw_key TEXT UNIQUE)")

    filing_id = flow._upsert_filing_legacy(conn, 100, "13F-HR", "2024-05-01", "raw.xml")
    duplicate_id = flow._upsert_filing_legacy(conn, 100, "13F-HR", "2024-05-01", "raw.xml")
    rows = conn.execute("SELECT raw_key FROM filings").fetchall()
    conn.close()

    assert filing_id == 0
    assert duplicate_id == 0
    assert rows == [("raw.xml",)]


def test_latest_filed_date_for_cik_reads_existing_watermark(monkeypatch, tmp_path):
    db_path = tmp_path / "dev.db"
    _setup_relational_schema(db_path)
    conn = sqlite3.connect(db_path)
    conn.executemany(
        "INSERT INTO filings(manager_id, type, filed_date, source, raw_key) VALUES (?,?,?,?,?)",
        [
            (100, "13F-HR", "2024-01-01", "edgar", "raw/1.xml"),
            (100, "13F-HR", "2024-05-01", "edgar", "raw/2.xml"),
            (100, "ADV", "2024-08-01", "manual", "raw/manual.xml"),
        ],
    )
    conn.commit()
    conn.close()
    monkeypatch.setattr(flow, "DB_PATH", str(db_path))

    assert flow._latest_filed_date_for_cik("0") == "2024-05-01"


def test_watermark_without_source_column_is_scoped_to_manager(monkeypatch, tmp_path):
    db_path = tmp_path / "legacy-watermark.db"
    conn = sqlite3.connect(db_path)
    try:
        conn.executescript("""
            CREATE TABLE managers (id INTEGER PRIMARY KEY, cik TEXT);
            CREATE TABLE filings (manager_id INTEGER, filed_date TEXT);
            INSERT INTO managers VALUES (1, '0'), (2, 'other');
            INSERT INTO filings VALUES
                (1, '2024-02-01'), (1, '2024-05-01'), (1, NULL), (2, '2025-01-01');
        """)
        conn.commit()
    finally:
        conn.close()
    monkeypatch.setattr(flow, "DB_PATH", str(db_path))

    assert flow._latest_filed_date_for_cik("0") == "2024-05-01"


@pytest.mark.parametrize("schema", ["filing_id INTEGER PRIMARY KEY", "unrelated TEXT"])
def test_upsert_without_raw_key_leaves_legacy_table_unchanged(schema):
    conn = sqlite3.connect(":memory:")
    try:
        conn.execute(f"CREATE TABLE filings ({schema})")

        assert flow._upsert_filing_legacy(conn, 100, "13F-HR", "2024-05-01", "raw.xml") == 0
        assert conn.execute("SELECT * FROM filings").fetchall() == []
    finally:
        conn.close()


@pytest.mark.parametrize("existing_id", [None, 42])
def test_upsert_ignored_by_trigger_returns_existing_id_or_zero(existing_id):
    conn = sqlite3.connect(":memory:")
    try:
        flow._ensure_legacy_tables(conn)
        if existing_id is not None:
            conn.execute(
                "INSERT INTO filings(filing_id, manager_id, type, source, raw_key) "
                "VALUES (?, 100, '13F-HR', 'edgar', 'raw.xml')",
                (existing_id,),
            )
        conn.executescript("""
            CREATE TRIGGER ignore_filing_insert BEFORE INSERT ON filings
            BEGIN SELECT RAISE(IGNORE); END;
        """)

        assert flow._upsert_filing_legacy(conn, 100, "13F-HR", "2024-05-01", "raw.xml") == (
            existing_id or 0
        )
        assert conn.execute("SELECT filing_id, raw_key FROM filings").fetchall() == (
            [] if existing_id is None else [(42, "raw.xml")]
        )
    finally:
        conn.close()


def test_holding_insert_without_recognized_columns_preserves_legacy_rows():
    conn = sqlite3.connect(":memory:")
    try:
        conn.executescript("""
            CREATE TABLE holdings (legacy_note TEXT);
            INSERT INTO holdings VALUES ('keep');
        """)

        flow._insert_holding_legacy(
            conn, 1, {"cusip": "AAA"}, manager_id=100, cik="0", accession="1", filed_date=None
        )

        assert conn.execute("SELECT * FROM holdings").fetchall() == [("keep",)]
    finally:
        conn.close()


def test_upsert_filing_legacy_preserves_period_on_conflict_with_null(tmp_path):
    db_path = tmp_path / "dev.db"
    _setup_relational_schema(db_path)
    conn = sqlite3.connect(db_path)
    try:
        # Insert a filing with a period_end
        filing_id = flow._upsert_filing_legacy(
            conn,
            manager_id=1,
            filing_type="13F-HR",
            filed_date="2024-05-15",
            raw_key="test-key",
            period_end="2024-03-31",
        )
        assert filing_id > 0

        # Replay with NULL period_end - should preserve existing period_end
        filing_id2 = flow._upsert_filing_legacy(
            conn,
            manager_id=1,
            filing_type="13F-HR",
            filed_date="2024-05-15",
            raw_key="test-key",
            period_end=None,
        )
        assert filing_id2 == filing_id

        # Check that period_end is still the original value
        row = conn.execute("SELECT period_end FROM filings WHERE raw_key = 'test-key'").fetchone()
        assert row[0] == "2024-03-31"
    finally:
        conn.close()


def test_upsert_filing_legacy_preserves_period_on_conflict_with_null_postgres(monkeypatch):
    conn = StrictPostgresConnection()
    # Add storage_key to columns for this test
    conn.columns = {k: v.copy() for k, v in conn.columns.items()}
    conn.columns["filings"].add("storage_key")
    monkeypatch.setattr(flow, "connect_db", lambda db_path: conn)
    monkeypatch.setattr(flow, "DB_PATH", "postgres://manager-db")

    # Insert a filing with a period_end
    filing_id = flow._upsert_filing_legacy(
        conn,
        manager_id=321,
        filing_type="13F-HR",
        filed_date="2024-05-15",
        raw_key="test-key",
        period_end="2024-03-31",
    )
    assert filing_id > 0

    # Check that the INSERT SQL includes period_end
    # Skip the information_schema query and get the actual INSERT
    insert_sql = next(sql for sql in conn.sql if "INSERT INTO filings" in sql)
    assert "period_end" in insert_sql
    assert "COALESCE" in insert_sql or "EXCLUDED.period_end" in insert_sql

    # Count SQL statements before replay
    sql_before_replay = len(conn.sql)

    # Replay with NULL period_end - should preserve existing period_end
    filing_id2 = flow._upsert_filing_legacy(
        conn,
        manager_id=321,
        filing_type="13F-HR",
        filed_date="2024-05-15",
        raw_key="test-key",
        period_end=None,
    )
    assert filing_id2 > 0

    # Check that the UPDATE SQL from the replay includes COALESCE to preserve existing period_end
    # Get only statements added by the replay call
    replay_sql = conn.sql[sql_before_replay:]
    update_sql_statements = [sql for sql in replay_sql if "DO UPDATE SET" in sql]
    assert len(update_sql_statements) > 0, "Expected at least one UPDATE statement from replay"
    update_sql = update_sql_statements[0]
    assert "COALESCE(EXCLUDED.period_end, filings.period_end)" in update_sql

    # Verify the period parameter in the replay INSERT is None
    replay_params = conn.params[sql_before_replay:]
    replay_inserts = [
        params
        for sql, params in zip(replay_sql, replay_params, strict=True)
        if "INSERT INTO filings" in sql
    ]
    assert len(replay_inserts) == 1, "Expected exactly one INSERT statement from replay"
    # params: manager_id, type, filed_date, period_end, source, raw_key, payload, storage_key
    assert replay_inserts[0][3] is None
    assert replay_inserts[0][5] == "test-key"


def test_upsert_filing_legacy_new_filing_without_period_stores_null(tmp_path):
    db_path = tmp_path / "dev.db"
    _setup_relational_schema(db_path)
    conn = sqlite3.connect(db_path)
    try:
        filing_id = flow._upsert_filing_legacy(
            conn,
            manager_id=1,
            filing_type="13F-HR",
            filed_date="2024-05-15",
            raw_key="no-period-key",
            period_end=None,
        )
        assert filing_id > 0
        row = conn.execute(
            "SELECT period_end, filed_date FROM filings WHERE raw_key = 'no-period-key'"
        ).fetchone()
        assert row == (None, "2024-05-15")
    finally:
        conn.close()


def test_upsert_filing_legacy_new_filing_without_period_stores_null_postgres():
    conn = StrictPostgresConnection()
    filing_id = flow._upsert_filing_legacy(
        conn,
        manager_id=321,
        filing_type="13F-HR",
        filed_date="2024-05-15",
        raw_key="no-period-key",
        period_end=None,
    )
    assert filing_id > 0
    inserts = [
        params
        for sql, params in zip(conn.sql, conn.params, strict=True)
        if "INSERT INTO filings" in sql
    ]
    assert len(inserts) == 1
    # params: manager_id, type, filed_date, period_end, source, raw_key, payload
    assert inserts[0][2] == "2024-05-15"
    assert inserts[0][3] is None
    assert inserts[0][5] == "no-period-key"


@pytest.mark.asyncio
async def test_fetch_and_store_then_diff_holdings_with_period_end(tmp_path, monkeypatch):
    db_path = tmp_path / "dev.db"
    _setup_relational_schema(db_path, cik="0", manager_id=1)
    monkeypatch.setenv("DB_PATH", str(db_path))
    monkeypatch.setattr(flow, "DB_PATH", str(db_path))
    monkeypatch.setattr(flow, "ADAPTER", AmendmentAdapter())

    put_calls = []
    monkeypatch.setattr(flow.S3, "put_object", lambda **kwargs: put_calls.append(kwargs))
    monkeypatch.setattr(flow, "store_document", lambda raw, **kwargs: None)

    async def fake_fire_alerts(*args, **kwargs):
        return []

    monkeypatch.setattr(flow, "fire_alerts_for_event", fake_fire_alerts)

    # Execute the flow
    await flow.fetch_and_store.fn("0", "2024-01-01")

    # Now try to diff holdings
    import diff_holdings as dh

    result = dh.diff_holdings(1, str(db_path))
    # Should have deltas for both AAPL and MSFT
    assert len(result.deltas) > 0, "Expected deltas to be generated"

    # Check that AAPL changed from 100 to 120 (using amendment, not original Q1 with 110)
    aapl_deltas = [d for d in result.deltas if d["cusip"] == "AAPL"]
    assert len(aapl_deltas) > 0, "Expected AAPL delta"
    aapl_delta = aapl_deltas[0]
    assert (
        aapl_delta["shares_prev"] == 100
    ), f"Expected AAPL shares_prev=100, got {aapl_delta['shares_prev']}"
    assert (
        aapl_delta["shares_curr"] == 120
    ), f"Expected AAPL shares_curr=120, got {aapl_delta['shares_curr']}"

    # Check that MSFT changed from 200 to 240 (using amendment, not original Q1 with 220)
    msft_deltas = [d for d in result.deltas if d["cusip"] == "MSFT"]
    assert len(msft_deltas) > 0, "Expected MSFT delta"
    msft_delta = msft_deltas[0]
    assert (
        msft_delta["shares_prev"] == 200
    ), f"Expected MSFT shares_prev=200, got {msft_delta['shares_prev']}"
    assert (
        msft_delta["shares_curr"] == 240
    ), f"Expected MSFT shares_curr=240, got {msft_delta['shares_curr']}"


@pytest.mark.parametrize("returned_row, expected_id", [(None, 0), ((None,), 0), ((42,), 42)])
def test_postgres_upsert_preserves_storage_key(monkeypatch, returned_row, expected_id):
    conn = Mock()
    conn.execute.return_value.fetchone.return_value = returned_row
    monkeypatch.setattr(flow, "get_table_columns", lambda *_: {"storage_key"})

    assert flow._upsert_filing_legacy(conn, 100, "13F-HR", "2024-05-01", "raw.xml") == expected_id

    conn.execute.assert_called_once()
    sql, params = conn.execute.call_args.args
    # When period_end is not in columns (mocked to only have storage_key), it should not be in SQL
    assert (
        "manager_id, type, filed_date, source, raw_key, parsed_payload, storage_key) VALUES (%s, %s, %s, %s, %s, %s::jsonb, %s)"
        in sql
    )
    assert "period_end = EXCLUDED.period_end" not in sql
    assert "storage_key = EXCLUDED.storage_key" in sql
    assert params == (
        100,
        "13F-HR",
        "2024-05-01",
        "edgar",
        "raw.xml",
        '{"raw_key": "raw.xml"}',
        "raw.xml",
    )


def _connect_bitemporal_holdings_db(tmp_path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(tmp_path / "edgar_bitemporal.db")
    conn.row_factory = sqlite3.Row
    conn.executescript("""
        CREATE TABLE managers (
            manager_id INTEGER PRIMARY KEY,
            name TEXT,
            cik TEXT
        );
        CREATE TABLE filings (
            filing_id INTEGER PRIMARY KEY,
            manager_id INTEGER NOT NULL,
            type TEXT NOT NULL,
            period_end TEXT,
            filed_date TEXT,
            source TEXT NOT NULL,
            raw_key TEXT
        );
        CREATE TABLE holdings (
            holding_id INTEGER PRIMARY KEY AUTOINCREMENT,
            filing_id INTEGER NOT NULL,
            cusip TEXT,
            name_of_issuer TEXT,
            shares INTEGER,
            value_usd REAL,
            content_hash TEXT,
            knowledge_time TEXT NOT NULL,
            superseded_at TEXT,
            version INTEGER NOT NULL DEFAULT 1
        );
        INSERT INTO managers(manager_id, name, cik) VALUES (1, 'Test', '0');
    """)
    return conn


def test_reverse_order_original_keeps_amendment_current(monkeypatch, tmp_path):
    conn = _connect_bitemporal_holdings_db(tmp_path)
    monkeypatch.setattr(flow, "resolve_holding_identifiers", Mock())
    try:
        conn.executescript("""
            INSERT INTO filings VALUES
                (10, 1, '13F-HR/A', '2024-03-31', '2024-05-15', 'edgar', 'amendment'),
                (11, 1, '13F-HR', '2024-03-31', '2024-05-15', 'edgar', 'original');
        """)
        for filing_id, accession, shares in [(10, "amendment", 250), (11, "original", 100)]:
            flow._replace_holdings_for_filing(
                conn,
                filing_id=filing_id,
                rows=[{"cusip": "AAA", "sshPrnamt": shares, "value": shares * 10}],
                manager_id=1,
                cik="0",
                accession=accession,
                filed_date="2024-05-15",
            )

        assert [
            tuple(row)
            for row in conn.execute(
                "SELECT filing_id, shares, superseded_at IS NULL, "
                "knowledge_time = superseded_at, version FROM holdings ORDER BY filing_id"
            )
        ] == [(10, 250, 1, None, 1), (11, 100, 0, 1, 1)]
        assert [
            (r["filing_id"], r["shares"])
            for r in point_in_time.current_holdings(conn, manager_id=1)
        ] == [(10, 250)]
    finally:
        conn.close()


@pytest.mark.asyncio
async def test_edgar_list_new_filings_with_amendment_returns_period_and_form(monkeypatch):
    """Test that list_new_filings returns form and period_end for 13F-HR and 13F-HR/A filings."""
    payload = {
        "filings": {
            "recent": {
                "form": ["13F-HR", "13F-HR", "13F-HR/A"],
                "filingDate": ["2024-02-01", "2024-05-15", "2024-05-20"],
                "accessionNumber": ["0001-01", "0002-02", "0003-03"],
                "reportDate": ["2023-12-31", "2024-03-31", "2024-03-31"],
            }
        }
    }

    class DummyClient:
        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        async def get(self, *a, **k):
            return httpx.Response(200, request=httpx.Request("GET", "x"), json=payload)

    monkeypatch.setattr(edgar.httpx, "AsyncClient", DummyClient)
    filings = await edgar.list_new_filings("1234", "2024-01-01")

    assert len(filings) == 3
    assert filings[0] == {
        "accession": "0001-01",
        "cik": "1234",
        "filed": "2024-02-01",
        "form": "13F-HR",
        "period_end": "2023-12-31",
    }
    assert filings[1] == {
        "accession": "0002-02",
        "cik": "1234",
        "filed": "2024-05-15",
        "form": "13F-HR",
        "period_end": "2024-03-31",
    }
    assert filings[2] == {
        "accession": "0003-03",
        "cik": "1234",
        "filed": "2024-05-20",
        "form": "13F-HR/A",
        "period_end": "2024-03-31",
    }


@pytest.mark.asyncio
async def test_fetch_and_store_persists_period_end_and_amendment_type(monkeypatch, tmp_path):
    """Test that fetch_and_store persists period_end and form (including amendment type) from adapter."""
    db_path = tmp_path / "dev.db"
    _setup_relational_schema(db_path)
    monkeypatch.setenv("DB_PATH", str(db_path))
    monkeypatch.setattr(flow, "DB_PATH", str(db_path))
    monkeypatch.setattr(flow, "ADAPTER", AmendmentAdapter())

    put_calls = []
    monkeypatch.setattr(flow.S3, "put_object", lambda **kwargs: put_calls.append(kwargs))
    monkeypatch.setattr(flow, "store_document", lambda raw, **kwargs: None)

    async def fake_fire_alerts(*args, **kwargs):
        return []

    monkeypatch.setattr(flow, "fire_alerts_for_event", fake_fire_alerts)

    # Execute the flow
    await flow.fetch_and_store.fn("0", "2024-01-01")

    # Read back from database
    conn = sqlite3.connect(db_path)
    filing_rows = conn.execute(
        "SELECT type, period_end, filed_date, raw_key FROM filings ORDER BY filed_date"
    ).fetchall()
    conn.close()

    # Verify: three source filings with correct types and periods
    assert len(filing_rows) == 3
    # Q4-2023 filing
    assert filing_rows[0] == (
        "13F-HR",
        "2023-12-31",
        "2024-02-01",
        "raw/edgar/" + put_calls[0]["Key"].split("/")[-1],
    )
    # Q1-2024 filing
    assert filing_rows[1] == (
        "13F-HR",
        "2024-03-31",
        "2024-05-15",
        "raw/edgar/" + put_calls[1]["Key"].split("/")[-1],
    )
    # Q1-2024/A amendment filing
    assert filing_rows[2] == (
        "13F-HR/A",
        "2024-03-31",
        "2024-05-20",
        "raw/edgar/" + put_calls[2]["Key"].split("/")[-1],
    )

    # Verify: two distinct periods (2023-12-31 and 2024-03-31)
    periods = {row[1] for row in filing_rows}
    assert periods == {"2023-12-31", "2024-03-31"}


@pytest.mark.asyncio
async def test_fetch_and_store_from_submissions_mock_reads_two_quarters_and_amendment_on_postgres(
    monkeypatch,
):
    """Regression: PostgreSQL path ingestion from mocked submissions response.

    Uses disposable PostgreSQL mock to verify period_end and amendment type
    are persisted correctly through the PostgreSQL upsert path.
    """
    conn = StrictPostgresConnection()
    # Add storage_key to columns for this test - copy to avoid mutating class attribute
    conn.columns = {k: v.copy() for k, v in conn.columns.items()}
    conn.columns["filings"].add("storage_key")
    monkeypatch.setattr(flow, "connect_db", lambda db_path: conn)
    monkeypatch.setattr(flow, "DB_PATH", "postgres://manager-db")

    put_calls = []
    monkeypatch.setattr(flow.S3, "put_object", lambda **kwargs: put_calls.append(kwargs))
    monkeypatch.setattr(flow, "store_document", lambda raw, **kwargs: None)

    async def fake_fire_alerts(*args, **kwargs):
        return []

    monkeypatch.setattr(flow, "fire_alerts_for_event", fake_fire_alerts)

    # Mock the HTTP client for the submissions endpoint and downloads
    class DummyClient:
        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        async def get(self, url, **kwargs):
            if "submissions/CIK" in str(url):
                # Return submissions with two quarters and an amendment
                return httpx.Response(
                    200,
                    request=httpx.Request("GET", str(url)),
                    json={
                        "filings": {
                            "recent": {
                                "form": ["13F-HR", "13F-HR", "13F-HR/A"],
                                "filingDate": ["2024-02-01", "2024-05-15", "2024-05-20"],
                                "accessionNumber": ["Q4-2023-acc", "Q1-2024-acc", "Q1-2024-A-acc"],
                                "reportDate": ["2023-12-31", "2024-03-31", "2024-03-31"],
                            }
                        }
                    },
                )
            # For download URLs, return mock XML with holdings
            if "Archives/edgar" in str(url) or "primary_doc.xml" in str(url):
                return httpx.Response(
                    200,
                    request=httpx.Request("GET", str(url)),
                    text="<infoTable><nameOfIssuer>Apple</nameOfIssuer><cusip>AAPL</cusip><value>1000</value><shrsOrPrnAmt><sshPrnamt>100</sshPrnamt></shrsOrPrnAmt></infoTable>",
                )
            return httpx.Response(
                200, request=httpx.Request("GET", str(url)), json={"filings": {"recent": {}}}
            )

    monkeypatch.setattr(edgar.httpx, "AsyncClient", DummyClient)

    # Execute the flow
    await flow.fetch_and_store.fn("0", "2024-01-01")

    # Verify: three filings were inserted with correct types, periods, and storage_key
    assert len(conn.filings) == 3

    # Check each filing
    # Q4-2023 filing
    assert conn.filings[0][:5] == (321, "13F-HR", "2024-02-01", "2023-12-31", "edgar")

    # Q1-2024 filing
    assert conn.filings[1][:5] == (321, "13F-HR", "2024-05-15", "2024-03-31", "edgar")

    # Q1-2024/A amendment filing
    assert conn.filings[2][:5] == (321, "13F-HR/A", "2024-05-20", "2024-03-31", "edgar")

    # Verify all have storage_key set
    for filing in conn.filings:
        assert len(filing) == 8
        assert filing[7] == filing[5]  # storage_key equals raw_key


@pytest.mark.asyncio
async def test_fetch_and_store_from_submissions_mock_reads_two_quarters_and_amendment(
    monkeypatch, tmp_path
):
    """Regression: ingestion from mocked submissions response with two quarters and amendment.

    Starts from a mocked submissions JSON response (not AmendmentAdapter), runs
    fetch_and_store with no pre-seeded filings, and reads back two periods,
    three source filings, and correct amendment type on SQLite.
    """
    db_path = tmp_path / "dev.db"
    _setup_relational_schema(db_path)
    monkeypatch.setenv("DB_PATH", str(db_path))
    monkeypatch.setattr(flow, "DB_PATH", str(db_path))

    # Mock the submissions response
    submissions_payload = {
        "filings": {
            "recent": {
                "form": ["13F-HR", "13F-HR", "13F-HR/A"],
                "filingDate": ["2024-02-01", "2024-05-15", "2024-05-20"],
                "accessionNumber": ["Q4-2023-acc", "Q1-2024-acc", "Q1-2024-A-acc"],
                "reportDate": ["2023-12-31", "2024-03-31", "2024-03-31"],
            }
        }
    }

    put_calls = []
    monkeypatch.setattr(flow.S3, "put_object", lambda **kwargs: put_calls.append(kwargs))
    monkeypatch.setattr(flow, "store_document", lambda raw, **kwargs: None)

    async def fake_fire_alerts(*args, **kwargs):
        return []

    monkeypatch.setattr(flow, "fire_alerts_for_event", fake_fire_alerts)

    # Mock the HTTP client for the submissions endpoint and downloads
    class DummyClient:
        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        async def get(self, url, **kwargs):
            if "submissions/CIK" in str(url):
                return httpx.Response(
                    200, request=httpx.Request("GET", str(url)), json=submissions_payload
                )
            # For download URLs, return mock XML with holdings
            if "Archives/edgar" in str(url) or "primary_doc.xml" in str(url):
                # Return simple XML that the legacy parser can handle
                return httpx.Response(
                    200,
                    request=httpx.Request("GET", str(url)),
                    text="<infoTable><nameOfIssuer>Apple</nameOfIssuer><cusip>AAPL</cusip><value>1000</value><shrsOrPrnAmt><sshPrnamt>100</sshPrnamt></shrsOrPrnAmt></infoTable>",
                )
            # For any other URL (like EFTS), return empty
            return httpx.Response(
                200, request=httpx.Request("GET", str(url)), json={"filings": {"recent": {}}}
            )

    monkeypatch.setattr(edgar.httpx, "AsyncClient", DummyClient)

    # Execute the flow
    await flow.fetch_and_store.fn("0", "2024-01-01")

    # Read back from database
    conn = sqlite3.connect(db_path)
    filing_rows = conn.execute(
        "SELECT type, period_end, filed_date, raw_key FROM filings ORDER BY filed_date"
    ).fetchall()
    conn.close()

    # Verify: three source filings with correct types and periods
    assert len(filing_rows) == 3
    # Q4-2023 filing
    assert filing_rows[0] == (
        "13F-HR",
        "2023-12-31",
        "2024-02-01",
        "raw/edgar/" + put_calls[0]["Key"].split("/")[-1],
    )
    # Q1-2024 filing
    assert filing_rows[1] == (
        "13F-HR",
        "2024-03-31",
        "2024-05-15",
        "raw/edgar/" + put_calls[1]["Key"].split("/")[-1],
    )
    # Q1-2024/A amendment filing
    assert filing_rows[2] == (
        "13F-HR/A",
        "2024-03-31",
        "2024-05-20",
        "raw/edgar/" + put_calls[2]["Key"].split("/")[-1],
    )

    # Verify: two distinct periods (2023-12-31 and 2024-03-31)
    periods = {row[1] for row in filing_rows}
    assert periods == {"2023-12-31", "2024-03-31"}


def test_edgar_replay_original_amendment_original_keeps_amendment(tmp_path):
    conn = _connect_bitemporal_holdings_db(tmp_path)
    conn.execute(
        "INSERT INTO filings(filing_id, manager_id, type, period_end, filed_date, source, raw_key) "
        "VALUES (10, 1, '13F-HR', '2024-03-31', '2024-05-15', 'edgar', 'acc-orig')"
    )
    conn.execute(
        "INSERT INTO filings(filing_id, manager_id, type, period_end, filed_date, source, raw_key) "
        "VALUES (11, 1, '13F-HR/A', '2024-03-31', '2024-05-15', 'edgar', 'acc-amend')"
    )
    conn.commit()
    original = [
        {"nameOfIssuer": "APPLE INC", "cusip": "037833100", "value": 1000, "sshPrnamt": 100},
    ]
    amendment = [
        {"nameOfIssuer": "APPLE INC", "cusip": "037833100", "value": 2500, "sshPrnamt": 250},
    ]
    flow._replace_holdings_for_filing(
        conn,
        filing_id=10,
        rows=original,
        manager_id=1,
        cik="0",
        accession="acc-orig",
        filed_date="2024-05-15",
    )
    flow._replace_holdings_for_filing(
        conn,
        filing_id=11,
        rows=amendment,
        manager_id=1,
        cik="0",
        accession="acc-amend",
        filed_date="2024-05-15",
    )
    t_original = "2024-05-15T12:00:00Z"
    t_amendment = "2024-06-01T12:00:00Z"
    conn.execute(
        "UPDATE holdings SET knowledge_time = ? WHERE filing_id = 10",
        (t_original,),
    )
    conn.execute(
        "UPDATE holdings SET knowledge_time = ? WHERE filing_id = 11",
        (t_amendment,),
    )
    conn.execute(
        "UPDATE holdings SET superseded_at = ? WHERE filing_id = 10 AND superseded_at IS NOT NULL",
        (t_amendment,),
    )
    conn.commit()
    before = conn.execute("SELECT COUNT(*) FROM holdings WHERE filing_id = 10").fetchone()[0]
    flow._replace_holdings_for_filing(
        conn,
        filing_id=10,
        rows=original,
        manager_id=1,
        cik="0",
        accession="acc-orig",
        filed_date="2024-05-15",
    )
    after = conn.execute("SELECT COUNT(*) FROM holdings WHERE filing_id = 10").fetchone()[0]
    assert int(before) == int(after)

    current = point_in_time.current_holdings(conn, manager_id=1)
    apple = [row for row in current if row["cusip"] == "037833100"]
    assert len(apple) == 1
    assert int(apple[0]["shares"]) == 250
    assert int(apple[0]["filing_id"]) == 11

    post = point_in_time.holdings_as_of(conn, 1, datetime(2024, 6, 2, tzinfo=UTC))
    assert len(post) == 1
    assert int(post[0]["shares"]) == 250


def test_replace_holdings_for_filing_uses_postgres_transaction():
    conn = StrictPostgresConnection()
    conn.holdings = [(9001, "OLD", "Old Corp", 9, 9)]

    flow._replace_holdings_for_filing(
        conn,
        filing_id=9001,
        rows=[
            {"nameOfIssuer": "CorpA", "cusip": "AAA", "value": 1, "sshPrnamt": 1},
            {"nameOfIssuer": "CorpB", "cusip": "BBB", "value": 2, "sshPrnamt": 2},
        ],
        manager_id=321,
        cik="0",
        accession="1",
        filed_date="2024-05-01",
    )

    assert conn.transactions == 1
    assert ("DELETE FROM holdings WHERE filing_id = %s", (9001,)) in list(
        zip(conn.sql, conn.params, strict=True)
    )
    assert conn.holdings == [
        (9001, "AAA", "CorpA", 1, 1),
        (9001, "BBB", "CorpB", 2, 2),
    ]


@pytest.mark.asyncio
async def test_fetch_and_store_skips_when_manager_missing(monkeypatch, tmp_path):
    db_path = tmp_path / "dev.db"
    _setup_relational_schema(db_path, cik="not-used")
    monkeypatch.setenv("DB_PATH", str(db_path))
    monkeypatch.setattr(flow, "DB_PATH", str(db_path))
    monkeypatch.setattr(flow, "ADAPTER", DummyAdapter())

    rows = await flow.fetch_and_store.fn("0", "2024-01-01")

    assert rows == []


@pytest.mark.asyncio
async def test_fetch_and_store_idempotent_rerun(monkeypatch, tmp_path):
    """Re-running the same filing must not create duplicate rows."""
    db_path = tmp_path / "dev.db"
    _setup_relational_schema(db_path)
    monkeypatch.setenv("DB_PATH", str(db_path))
    monkeypatch.setattr(flow, "DB_PATH", str(db_path))
    monkeypatch.setattr(flow, "ADAPTER", DummyAdapter())

    stored = []

    def record_document(raw, **kwargs):
        stored.append(raw)

    monkeypatch.setattr(flow.S3, "put_object", lambda **kwargs: None)
    monkeypatch.setattr(flow, "store_document", record_document)

    # First run — should insert 1 filing + 1 holding
    results1 = await flow.fetch_and_store.fn("0", "2024-01-01")
    assert len(results1) == 1

    # Second run — same filing, same raw_key → ON CONFLICT should prevent duplicate
    results2 = await flow.fetch_and_store.fn("0", "2024-01-01")
    assert len(results2) == 1

    conn = sqlite3.connect(db_path)
    filing_count = conn.execute("SELECT COUNT(*) FROM filings").fetchone()[0]
    holding_count = conn.execute("SELECT COUNT(*) FROM holdings").fetchone()[0]
    conn.close()

    # Must have exactly 1 filing (not 2) after two runs with the same data
    assert filing_count == 1
    assert holding_count == 1


@pytest.mark.asyncio
async def test_edgar_flow_skips_userwarning_and_writes_json(monkeypatch, tmp_path):
    captured = {"since": None}

    async def fake_fetch_and_store(cik, since):
        if cik == "bad":
            raise UserWarning("not a filer")
        captured["since"] = since
        return [{"nameOfIssuer": "Corp", "cusip": "AAA", "value": 1, "sshPrnamt": 1}]

    monkeypatch.setattr(flow, "fetch_and_store", fake_fetch_and_store)
    monkeypatch.setattr(flow, "RAW_DIR", tmp_path)

    rows = await flow.edgar_flow.fn(cik_list=["ok", "bad"])

    assert rows == [{"nameOfIssuer": "Corp", "cusip": "AAA", "value": 1, "sshPrnamt": 1}]
    assert captured["since"] == "1970-01-01"
    parsed_path = tmp_path / "parsed.json"
    assert parsed_path.exists()
    assert json.loads(parsed_path.read_text()) == rows


@pytest.mark.asyncio
async def test_edgar_flow_uses_latest_stored_filed_date_when_since_missing(monkeypatch, tmp_path):
    db_path = tmp_path / "dev.db"
    _setup_relational_schema(db_path)
    conn = sqlite3.connect(db_path)
    conn.execute(
        "INSERT INTO filings(manager_id, type, filed_date, source, raw_key) VALUES (?,?,?,?,?)",
        (100, "13F-HR", "2024-05-01", "edgar", "raw/latest.xml"),
    )
    conn.commit()
    conn.close()

    captured = {"since": None}

    async def fake_ingest_flow(*, jurisdiction, identifiers, since, fetcher):
        assert jurisdiction == "us"
        assert identifiers == ["0"]
        assert since is None
        rows = await fetcher("0", "1970-01-01")
        return rows

    async def fake_fetch_and_store(cik, since):
        assert cik == "0"
        captured["since"] = since
        return [{"nameOfIssuer": "Corp", "cusip": "AAA", "value": 1, "sshPrnamt": 1}]

    monkeypatch.setattr(flow, "DB_PATH", str(db_path))
    monkeypatch.setattr(flow.ingest_module, "ingest_flow", fake_ingest_flow)
    monkeypatch.setattr(flow, "fetch_and_store", fake_fetch_and_store)
    monkeypatch.setattr(flow, "RAW_DIR", tmp_path)

    rows = await flow.edgar_flow.fn(cik_list=["0"], since=None)

    assert captured["since"] == "2024-05-01"
    assert rows == [{"nameOfIssuer": "Corp", "cusip": "AAA", "value": 1, "sshPrnamt": 1}]


@pytest.mark.asyncio
async def test_edgar_flow_default_ciks(monkeypatch, tmp_path):
    seen = []

    async def fake_fetch_and_store(cik, since):
        seen.append(cik)
        return []

    monkeypatch.setenv("CIK_LIST", "0001,0002")
    monkeypatch.setattr(flow, "fetch_and_store", fake_fetch_and_store)
    monkeypatch.setattr(flow, "RAW_DIR", tmp_path)

    await flow.edgar_flow.fn(cik_list=None, since="2024-01-01")

    assert seen == ["0001", "0002"]


@pytest.mark.asyncio
async def test_edgar_flow_logs_missing_filings(monkeypatch, tmp_path):
    async def fake_fetch_and_store(cik, since):
        raise UserWarning("not a filer")

    monkeypatch.setattr(flow, "fetch_and_store", fake_fetch_and_store)
    monkeypatch.setattr(flow, "RAW_DIR", tmp_path)

    await flow.edgar_flow.fn(cik_list=["bad"])


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [None, "parse", "filing", "holdings"])
async def test_scheduled_index_and_filing_share_transaction(tmp_path, monkeypatch, failure):
    import embeddings

    db_path = tmp_path / "atomic.db"
    _setup_relational_schema(db_path)
    monkeypatch.setenv("USE_SIMPLE_EMBED", "1")
    monkeypatch.delenv("DB_URL", raising=False)
    # Establish the real document schema independently of the tested filing.
    embeddings.store_document("existing", str(db_path), manager_id=100)
    with sqlite3.connect(db_path) as setup:
        setup.execute("DELETE FROM documents")

    class ObservedConnection(sqlite3.Connection):
        closed = False

        def close(self):
            self.closed = True
            super().close()

    conn = sqlite3.connect(db_path, factory=ObservedConnection)
    monkeypatch.setattr(flow, "connect_db", lambda _: conn)
    monkeypatch.setattr(flow, "DB_PATH", str(db_path))
    adapter = DummyAdapter()
    monkeypatch.setattr(flow, "ADAPTER", adapter)
    objects, events = [], []
    monkeypatch.setattr(flow.S3, "put_object", lambda **kwargs: objects.append(kwargs))
    monkeypatch.setattr(flow, "resolve_holding_identifiers", lambda *args, **kwargs: None)

    def counts():
        with sqlite3.connect(db_path) as read:
            return tuple(
                read.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
                for table in ("documents", "filings", "holdings")
            )

    async def event_after_commit(db_conn, event, **kwargs):
        assert db_conn is conn
        assert counts() == (1, 1, 1)
        events.append(event)

    monkeypatch.setattr(flow, "fire_alerts_for_event", event_after_commit)

    def assert_index_then_fail():
        assert conn.execute("SELECT COUNT(*) FROM documents").fetchone()[0] == 1
        raise RuntimeError("injected post-index failure")

    if failure == "parse":

        async def fail_parse(raw):
            assert_index_then_fail()

        monkeypatch.setattr(adapter, "parse", fail_parse)
    elif failure in ("filing", "holdings"):
        name = "_upsert_filing_legacy" if failure == "filing" else "_insert_holding_legacy"
        real_write = getattr(flow, name)

        def fail_after_write(*args, **kwargs):
            real_write(*args, **kwargs)
            assert_index_then_fail()

        monkeypatch.setattr(flow, name, fail_after_write)

    if failure:
        with pytest.raises(RuntimeError, match="injected post-index failure"):
            await flow.fetch_and_store.fn("0", "2024-01-01")
        assert counts() == (0, 0, 0)
        assert not events
    else:
        assert len(await flow.fetch_and_store.fn("0", "2024-01-01")) == 1
        assert counts() == (1, 1, 1)
        assert len(events) == 1
    assert conn.closed
    assert len(objects) == 1


@pytest.mark.asyncio
async def test_scheduled_second_filing_failure_preserves_committed_first(tmp_path, monkeypatch):
    import embeddings

    db_path = tmp_path / "batch.db"
    _setup_relational_schema(db_path)
    monkeypatch.setenv("USE_SIMPLE_EMBED", "1")
    monkeypatch.delenv("DB_URL", raising=False)
    monkeypatch.setattr(flow, "DB_PATH", str(db_path))
    monkeypatch.setattr(flow.S3, "put_object", lambda **kwargs: None)
    monkeypatch.setattr(flow, "resolve_holding_identifiers", lambda *args, **kwargs: None)
    adapter = MultiFilingAdapter()
    real_parse = adapter.parse

    async def parse(raw):
        if "'2'" in raw:
            raise RuntimeError("second filing failed")
        return await real_parse(raw)

    monkeypatch.setattr(adapter, "parse", parse)
    monkeypatch.setattr(flow, "ADAPTER", adapter)
    events = []

    async def event(db_conn, event, **kwargs):
        events.append(event)

    monkeypatch.setattr(flow, "fire_alerts_for_event", event)
    with pytest.raises(RuntimeError, match="second filing failed"):
        await flow.fetch_and_store.fn("0", "2024-01-01")
    with sqlite3.connect(db_path) as conn:
        assert conn.execute("SELECT filename FROM documents").fetchall() == [("1.xml",)]
        assert conn.execute("SELECT COUNT(*) FROM filings").fetchone()[0] == 1
        assert conn.execute("SELECT COUNT(*) FROM holdings").fetchone()[0] == 1
    assert len(events) == 1
    assert len(embeddings.search_documents("xml", str(db_path))) == 1


@pytest.mark.asyncio
async def test_scheduled_setup_failure_closes_connection(monkeypatch):
    conn = StrictPostgresConnection()
    conn.autocommit = True
    conn.rollback = lambda: None
    monkeypatch.setattr(flow, "connect_db", lambda _: conn)
    monkeypatch.setattr(flow, "ADAPTER", EmptyFilingAdapter())

    def fail_setup(db_conn):
        assert not db_conn.autocommit
        raise RuntimeError("setup failed")

    monkeypatch.setattr(flow, "_ensure_legacy_tables", fail_setup)
    with pytest.raises(RuntimeError, match="setup failed"):
        await flow.fetch_and_store.fn("0", "2024-01-01")
    assert conn.closed
    assert conn.autocommit


def test_missing_filing_unsupported_rule_regression_for_edgar_contract():
    """Scope regression tied to alerts/models.py: EDGAR emits new_filing only.

    ``missing_filing`` stays a known historical name, but no detector emits
    it, so the shared creation contract must reject new rules for it while
    stored rules retain their identity and conditions. Disconnecting the
    creation guard in alerts/models.py makes this fail.
    """
    from datetime import UTC, datetime

    from alerts.models import (
        ALERT_EVENT_TYPES,
        CREATABLE_EVENT_TYPES,
        AlertRule,
        AlertRuleCreate,
    )

    assert "missing_filing" in ALERT_EVENT_TYPES
    assert "missing_filing" not in CREATABLE_EVENT_TYPES
    # pydantic's ValidationError is a ValueError; avoid a direct pydantic
    # test import, which would require declaring it as a test dependency.
    with pytest.raises(ValueError, match="missing_filing is unsupported"):
        AlertRuleCreate(name="New Missing", event_type="missing_filing")
    stored = AlertRule(
        rule_id=42,
        name="Legacy Missing",
        event_type="missing_filing",
        condition_json={"manager_id": 7},
        channels=["email"],
        enabled=True,
        created_at=datetime.now(UTC),
        updated_at=datetime.now(UTC),
    )
    assert (stored.rule_id, stored.condition_json) == (42, {"manager_id": 7})
    assert AlertRuleCreate(name="Ok", event_type="new_filing").event_type == "new_filing"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "recovery",
    ["pending", "nonmatch", "expired", "disabled", "already-finished", "deleted-manager"],
)
async def test_default_restart_recovers_only_recent_eligible_edgar_alerts(
    tmp_path, monkeypatch, recovery
):
    from datetime import timedelta

    from alerts import integration
    from alerts.channels import DeliveryResult
    from alerts.db import ensure_alert_tables

    db_path = tmp_path / "restart.db"
    _setup_relational_schema(db_path)
    with sqlite3.connect(db_path) as conn:
        ensure_alert_tables(conn)
        matching_type = "13D" if recovery == "nonmatch" else "13F-HR"
        conn.execute(
            "INSERT INTO alert_rules(name, event_type, condition_json, channels) VALUES (?, ?, ?, ?)",
            (
                "When observed",
                "new_filing",
                json.dumps({"filing_type": matching_type}),
                '["email"]',
            ),
        )

    monkeypatch.delenv("DB_URL", raising=False)
    monkeypatch.setattr(flow, "DB_PATH", str(db_path))
    monkeypatch.setattr(flow, "RAW_DIR", tmp_path)
    monkeypatch.setattr(flow.S3, "put_object", Mock())
    monkeypatch.setattr(flow, "store_document", Mock())
    monkeypatch.setattr(flow, "resolve_holding_identifiers", Mock())
    adapter = DummyAdapter()
    discover = AsyncMock(
        side_effect=lambda cik, since: (
            [{"accession": "1", "cik": cik, "filed": "2024-05-01"}] if since < "2024-05-01" else []
        )
    )
    monkeypatch.setattr(adapter, "list_new_filings", discover)
    monkeypatch.setattr(flow, "ADAPTER", adapter)

    class ProcessInterrupted(BaseException):
        pass

    real_dispatch = flow.fire_alerts_for_event
    observation = {}

    async def interrupt_after_commit(conn, event, **kwargs):
        observation["event"] = event
        with sqlite3.connect(db_path) as read:
            assert read.execute("SELECT filing_id FROM filings").fetchall() == [(1,)]
        raise ProcessInterrupted

    monkeypatch.setattr(flow, "fire_alerts_for_event", interrupt_after_commit)
    with pytest.raises(ProcessInterrupted):
        await flow.fetch_and_store.fn("0", "1970-01-01")

    email = Mock(deliver=AsyncMock(return_value=DeliveryResult(success=True, channel="email")))
    slack = Mock(deliver=AsyncMock(return_value=DeliveryResult(success=True, channel="slack")))
    monkeypatch.setattr(
        integration, "build_configured_channels", lambda: {"email": email, "slack": slack}
    )
    replay = AsyncMock(wraps=real_dispatch)
    monkeypatch.setattr(flow, "fire_alerts_for_event", replay)
    with sqlite3.connect(db_path) as conn:
        conn.execute(
            "UPDATE alert_rules SET channels = ?, condition_json = ?",
            ('["email","slack"]', '{"filing_type":"13F-HR"}'),
        )
        if recovery == "disabled":
            conn.execute("UPDATE alert_rules SET enabled = FALSE")
        if recovery == "expired":
            old = datetime.now(UTC) - timedelta(days=8)
            conn.execute(
                "UPDATE edgar_filing_alert_intents SET observed_at = ?", (old.isoformat(),)
            )

    if recovery == "already-finished":
        real_lock = flow.acquire_manager_ingestion_lock

        def lock_after_other_run_finishes(conn, manager_id):
            with sqlite3.connect(db_path) as writer:
                writer.execute("UPDATE edgar_filing_alert_intents SET finished = TRUE")
            return real_lock(conn, manager_id)

        monkeypatch.setattr(flow, "acquire_manager_ingestion_lock", lock_after_other_run_finishes)

    if recovery == "deleted-manager":
        second_event = observation["event"].model_copy(
            update={"payload": {**observation["event"].payload, "filing_id": 2, "accession": "2"}}
        )
        with sqlite3.connect(db_path) as writer:
            writer.execute(
                "INSERT INTO filings(filing_id, manager_id, type, filed_date, source, raw_key) "
                "VALUES (2, 100, '13F-HR', '2024-05-01', 'edgar', 'second.xml')"
            )
            writer.execute(
                "INSERT INTO edgar_filing_alert_intents "
                "(filing_id, observed_at, event_json, observed_channels) "
                "SELECT 2, observed_at, ?, observed_channels FROM edgar_filing_alert_intents "
                "WHERE filing_id = 1",
                (second_event.model_dump_json(),),
            )
        real_release = flow.release_manager_ingestion_lock
        deleted = False

        def release_then_delete_manager(conn, manager_id):
            nonlocal deleted
            real_release(conn, manager_id)
            if not deleted:
                with sqlite3.connect(db_path) as writer:
                    writer.execute("DELETE FROM managers WHERE manager_id = ?", (manager_id,))
                deleted = True

        monkeypatch.setattr(flow, "release_manager_ingestion_lock", release_then_delete_manager)

    async def run_ingestion(*, jurisdiction, identifiers, since, fetcher):
        assert jurisdiction == "us" and since is None
        return await fetcher(identifiers[0], "1970-01-01")

    monkeypatch.setattr(flow.ingest_module, "ingest_flow", run_ingestion)
    monkeypatch.setattr(flow, "fetch_and_store", flow.fetch_and_store.fn)
    assert await flow.edgar_flow.fn(cik_list=["0"]) == []
    assert await flow.edgar_flow.fn(cik_list=["0"]) == []
    expected_sends = int(recovery in {"pending", "deleted-manager"})
    assert email.deliver.await_count == expected_sends
    if recovery != "deleted-manager":
        assert [call.args[1] for call in discover.await_args_list] == [
            "1970-01-01",
            "2024-05-01",
            "2024-05-01",
        ]
    slack.deliver.assert_not_awaited()
    if recovery == "pending":
        replay.assert_awaited_once()
        event = replay.await_args.args[1]
        assert event.payload["filing_id"] == 1
        assert event.occurred_at == observation["event"].occurred_at
        with sqlite3.connect(db_path) as conn:
            assert conn.execute(
                "SELECT filing_id, observed_at, finished FROM edgar_filing_alert_intents"
            ).fetchone() == (1, event.occurred_at.isoformat(), 1)


@pytest.mark.asyncio
async def test_fetch_and_store_new_holdings_amendment_bitemporal_then_compute_manager_diffs(
    monkeypatch, tmp_path
):
    """End-to-end bitemporal EDGAR ingest preserves 200 original rows on NEW HOLDINGS and supersedes on RESTATEMENT."""
    from diff_holdings import _fetch_latest_sets
    from etl.daily_diff_flow import compute_manager_diffs

    db_path = tmp_path / "edgar_nh_bitemporal.db"
    conn = sqlite3.connect(db_path)
    conn.executescript("""
        CREATE TABLE managers (manager_id INTEGER PRIMARY KEY, name TEXT, cik TEXT UNIQUE);
        CREATE TABLE filings (
            filing_id INTEGER PRIMARY KEY,
            manager_id INTEGER NOT NULL,
            type TEXT NOT NULL,
            period_end TEXT,
            filed_date TEXT,
            source TEXT NOT NULL,
            url TEXT,
            raw_key TEXT UNIQUE,
            storage_key TEXT,
            parsed_payload TEXT,
            schema_version INTEGER
        );
        CREATE TABLE holdings (
            holding_id INTEGER PRIMARY KEY AUTOINCREMENT,
            filing_id INTEGER NOT NULL,
            cusip TEXT,
            name_of_issuer TEXT,
            shares INTEGER,
            value_usd REAL,
            content_hash TEXT,
            knowledge_time TEXT NOT NULL,
            superseded_at TEXT,
            version INTEGER NOT NULL DEFAULT 1
        );
        CREATE TABLE daily_diffs (
            diff_id INTEGER PRIMARY KEY AUTOINCREMENT,
            manager_id INTEGER NOT NULL,
            report_date TEXT NOT NULL,
            cusip TEXT NOT NULL,
            name_of_issuer TEXT,
            delta_type TEXT NOT NULL,
            shares_prev INTEGER,
            shares_curr INTEGER,
            value_prev REAL,
            value_curr REAL
        );
        INSERT INTO managers(manager_id, name, cik) VALUES (1, 'TestFund', '0000000001');
    """)
    conn.commit()
    conn.close()

    def _build_xml(
        items: list[tuple[str, str, int, int]], amendment_type: str | None = None
    ) -> str:
        cover = (
            f"<coverPage><amendmentInfo><amendmentType>{amendment_type}</amendmentType>"
            "</amendmentInfo></coverPage>"
            if amendment_type
            else ""
        )
        rows_xml = "".join(
            f"<infoTable><nameOfIssuer>{name}</nameOfIssuer><cusip>{cusip}</cusip>"
            f"<value>{val}</value><shrsOrPrnAmt><sshPrnamt>{sh}</sshPrnamt></shrsOrPrnAmt>"
            "</infoTable>"
            for cusip, name, sh, val in items
        )
        return f"<edgarSubmission>{cover}<informationTable>{rows_xml}</informationTable></edgarSubmission>"

    orig_items = [(f"C{i:07d}", f"Issuer {i}", 100, 1000) for i in range(200)]
    new_items = [
        ("NEW000001", "New 1", 50, 500),
        ("NEW000002", "New 2", 50, 500),
        ("NEW000003", "New 3", 50, 500),
    ]
    restate_items = [
        ("REP000001", "Rep 1", 75, 750),
        ("REP000002", "Rep 2", 75, 750),
        ("REP000003", "Rep 3", 75, 750),
    ]

    xml_by_acc = {
        "0001-q4": _build_xml(orig_items),
        "0002-q1": _build_xml(orig_items),
        "0003-q1-nh": _build_xml(new_items, amendment_type="NEW HOLDINGS"),
        "0004-q1-rs": _build_xml(restate_items, amendment_type="RESTATEMENT"),
    }

    batch = [
        {
            "accession": "0001-q4",
            "cik": "0000000001",
            "filed": "2024-02-01",
            "form": "13F-HR",
            "period_end": "2023-12-31",
        },
        {
            "accession": "0002-q1",
            "cik": "0000000001",
            "filed": "2024-05-01",
            "form": "13F-HR",
            "period_end": "2024-03-31",
        },
        {
            "accession": "0003-q1-nh",
            "cik": "0000000001",
            "filed": "2024-05-10",
            "form": "13F-HR/A",
            "period_end": "2024-03-31",
        },
    ]

    class _Adapter:
        async def list_new_filings(self, cik: str, since: str):
            return list(batch)

        async def download(self, filing: dict[str, str]) -> str:
            return xml_by_acc[filing["accession"]]

        async def parse(self, raw: str):
            return edgar._legacy_parse_13f(raw)

    monkeypatch.setenv("DB_PATH", str(db_path))
    monkeypatch.setattr(flow, "DB_PATH", str(db_path))
    monkeypatch.setattr(flow, "ADAPTER", _Adapter())
    monkeypatch.setattr(flow, "resolve_holding_identifiers", Mock())
    monkeypatch.setattr(flow.S3, "put_object", Mock())
    monkeypatch.setattr(flow, "store_document", Mock())
    monkeypatch.setattr(flow, "fire_alerts_for_event", AsyncMock(return_value=[]))

    await flow.fetch_and_store.fn("0000000001", "2024-01-01")

    with sqlite3.connect(db_path) as conn:
        latest, prior = _fetch_latest_sets(1, conn)
        assert len(prior) == 200
        assert len(latest) == 203
        assert compute_manager_diffs.fn(1, "2024-05-11", conn) == 3
        delta_types = {
            row[0]
            for row in conn.execute(
                "SELECT delta_type FROM daily_diffs WHERE manager_id=1 AND report_date='2024-05-11'"
            )
        }
        assert delta_types == {"ADD"}

    # A later full RESTATEMENT must supersede both original and NEW HOLDINGS rows.
    batch[:] = [
        {
            "accession": "0004-q1-rs",
            "cik": "0000000001",
            "filed": "2024-05-20",
            "form": "13F-HR/A",
            "period_end": "2024-03-31",
        },
    ]
    await flow.fetch_and_store.fn("0000000001", "2024-05-10")

    with sqlite3.connect(db_path) as conn:
        latest_after, _ = _fetch_latest_sets(1, conn)
        assert set(latest_after) == {"REP000001", "REP000002", "REP000003"}
        assert compute_manager_diffs.fn(1, "2024-05-21", conn) == 203
        counts = dict(
            conn.execute(
                "SELECT delta_type, COUNT(*) FROM daily_diffs "
                "WHERE manager_id=1 AND report_date='2024-05-21' GROUP BY delta_type"
            ).fetchall()
        )
        assert counts == {"EXIT": 200, "ADD": 3}

        # Directly verify persisted bitemporal supersession on Q1 holdings rows:
        # all 200 baseline rows and 3 NEW HOLDINGS rows must have superseded_at set,
        # and only the 3 RESTATEMENT rows may remain current (superseded_at IS NULL).
        q1_row_states = conn.execute(
            "SELECT f.raw_key, COUNT(*), "
            "SUM(CASE WHEN h.superseded_at IS NULL THEN 1 ELSE 0 END), "
            "SUM(CASE WHEN h.superseded_at IS NOT NULL THEN 1 ELSE 0 END) "
            "FROM holdings h JOIN filings f ON f.filing_id = h.filing_id "
            "WHERE f.manager_id = 1 AND f.period_end = '2024-03-31' "
            "GROUP BY f.filing_id, f.raw_key ORDER BY f.filing_id"
        ).fetchall()
        assert [(total, active, superseded) for _, total, active, superseded in q1_row_states] == [
            (200, 0, 200),
            (3, 0, 3),
            (3, 3, 0),
        ]
        active_q1_cusips = {
            row[0]
            for row in conn.execute(
                "SELECT h.cusip FROM holdings h JOIN filings f ON f.filing_id = h.filing_id "
                "WHERE f.manager_id = 1 AND f.period_end = '2024-03-31' "
                "AND h.superseded_at IS NULL"
            )
        }
        assert active_q1_cusips == {"REP000001", "REP000002", "REP000003"}


@pytest.mark.asyncio
async def test_fetch_and_store_new_holdings_amendment_from_separate_sec_documents(
    monkeypatch, tmp_path
):
    """Real SEC 13F filings split the cover page and the holdings into separate documents.

    ``primary_doc.xml`` carries ``<amendmentType>`` and no ``<infoTable>`` rows; the
    namespaced ``<informationTable>`` carries holdings and no ``<amendmentType>``. A Q1
    NEW HOLDINGS amendment must add its 3 rows to the 200 original Q1 positions (#2073).
    """
    from diff_holdings import _fetch_latest_sets
    from etl.daily_diff_flow import compute_manager_diffs

    db_path = tmp_path / "edgar_nh_split_documents.db"
    conn = sqlite3.connect(db_path)
    conn.executescript("""
        CREATE TABLE managers (manager_id INTEGER PRIMARY KEY, name TEXT, cik TEXT UNIQUE);
        CREATE TABLE filings (
            filing_id INTEGER PRIMARY KEY,
            manager_id INTEGER NOT NULL,
            type TEXT NOT NULL,
            period_end TEXT,
            filed_date TEXT,
            source TEXT NOT NULL,
            url TEXT,
            raw_key TEXT UNIQUE,
            storage_key TEXT,
            parsed_payload TEXT,
            schema_version INTEGER,
            amendment_type TEXT
        );
        CREATE TABLE holdings (
            holding_id INTEGER PRIMARY KEY AUTOINCREMENT,
            filing_id INTEGER NOT NULL,
            cusip TEXT,
            name_of_issuer TEXT,
            shares INTEGER,
            value_usd REAL,
            content_hash TEXT,
            knowledge_time TEXT NOT NULL,
            superseded_at TEXT,
            version INTEGER NOT NULL DEFAULT 1
        );
        CREATE TABLE daily_diffs (
            diff_id INTEGER PRIMARY KEY AUTOINCREMENT,
            manager_id INTEGER NOT NULL,
            report_date TEXT NOT NULL,
            cusip TEXT NOT NULL,
            name_of_issuer TEXT,
            delta_type TEXT NOT NULL,
            shares_prev INTEGER,
            shares_curr INTEGER,
            value_prev REAL,
            value_curr REAL
        );
        INSERT INTO managers(manager_id, name, cik) VALUES (1, 'TestFund', '0000000001');
    """)
    conn.commit()
    conn.close()

    def _cover_page(form: str, period: str, amendment_type: str | None = None) -> str:
        amendment = (
            "<isAmendment>true</isAmendment><amendmentNo>1</amendmentNo>"
            f"<amendmentInfo><amendmentType>{amendment_type}</amendmentType></amendmentInfo>"
            if amendment_type
            else "<isAmendment>false</isAmendment>"
        )
        return (
            '<?xml version="1.0" encoding="UTF-8"?>'
            '<edgarSubmission xmlns="http://www.sec.gov/edgar/thirteenffiler" '
            'xmlns:com="http://www.sec.gov/edgar/common">'
            f"<headerData><submissionType>{form}</submissionType></headerData>"
            f"<formData><coverPage><reportCalendarOrQuarter>{period}</reportCalendarOrQuarter>"
            f"{amendment}</coverPage></formData></edgarSubmission>"
        )

    def _information_table(items: list[tuple[str, str, int, int]]) -> str:
        rows_xml = "".join(
            f"<infoTable><nameOfIssuer>{name}</nameOfIssuer><titleOfClass>COM</titleOfClass>"
            f"<cusip>{cusip}</cusip><value>{val}</value><shrsOrPrnAmt><sshPrnamt>{sh}"
            "</sshPrnamt><sshPrnamtType>SH</sshPrnamtType></shrsOrPrnAmt>"
            "<investmentDiscretion>SOLE</investmentDiscretion></infoTable>"
            for cusip, name, sh, val in items
        )
        return (
            '<?xml version="1.0" encoding="UTF-8"?><informationTable '
            'xmlns="http://www.sec.gov/edgar/document/thirteenf/informationtable">'
            f"{rows_xml}</informationTable>"
        )

    orig_items = [(f"C{i:07d}", f"Issuer {i}", 100, 1000) for i in range(200)]
    new_items = [(f"NEW00000{i}", f"New {i}", 50, 500) for i in range(1, 4)]
    folder = "https://www.sec.gov/Archives/edgar/data/1"
    # Filers name the Information Table freely, so the flow must discover it per filing.
    documents = {
        f"{folder}/000000000124000001/primary_doc.xml": _cover_page("13F-HR", "12-31-2023"),
        f"{folder}/000000000124000001/infotable.xml": _information_table(orig_items),
        f"{folder}/000000000124000002/primary_doc.xml": _cover_page("13F-HR", "03-31-2024"),
        f"{folder}/000000000124000002/form13fInfoTable.xml": _information_table(orig_items),
        f"{folder}/000000000124000003/primary_doc.xml": _cover_page(
            "13F-HR/A", "03-31-2024", amendment_type="NEW HOLDINGS"
        ),
        f"{folder}/000000000124000003/46994.xml": _information_table(new_items),
    }

    class DummyClient:
        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        async def get(self, url, **kwargs):
            url = str(url)
            request = httpx.Request("GET", url)
            if "submissions/CIK" in url:
                return httpx.Response(
                    200,
                    request=request,
                    json={
                        "filings": {
                            "recent": {
                                "form": ["13F-HR", "13F-HR", "13F-HR/A"],
                                "filingDate": ["2024-02-01", "2024-05-01", "2024-05-10"],
                                "accessionNumber": [
                                    "0000000001-24-000001",
                                    "0000000001-24-000002",
                                    "0000000001-24-000003",
                                ],
                                "reportDate": ["2023-12-31", "2024-03-31", "2024-03-31"],
                            }
                        }
                    },
                )
            if url.endswith("/index.json"):
                prefix = url.removesuffix("index.json")
                names = [key.removeprefix(prefix) for key in documents if key.startswith(prefix)]
                items = [{"name": name, "type": "text/xml"} for name in names]
                items.append({"name": f"{prefix.rsplit('/', 2)[-2]}-index.htm", "type": "text"})
                return httpx.Response(200, request=request, json={"directory": {"item": items}})
            if url in documents:
                return httpx.Response(200, request=request, text=documents[url])
            raise AssertionError(f"Unexpected URL: {url}")

    monkeypatch.setattr(edgar, "EDGAR_MIN_REQUEST_INTERVAL", 0)
    monkeypatch.setattr(edgar.httpx, "AsyncClient", DummyClient)
    monkeypatch.setenv("DB_PATH", str(db_path))
    monkeypatch.setattr(flow, "DB_PATH", str(db_path))
    monkeypatch.setattr(flow, "ADAPTER", edgar)
    monkeypatch.setattr(flow, "resolve_holding_identifiers", Mock())
    put_object = Mock()
    monkeypatch.setattr(flow.S3, "put_object", put_object)
    monkeypatch.setattr(flow, "store_document", Mock())
    monkeypatch.setattr(flow, "fire_alerts_for_event", AsyncMock(return_value=[]))

    await flow.fetch_and_store.fn("0000000001", "2024-01-01")

    with sqlite3.connect(db_path) as conn:
        filings = conn.execute(
            "SELECT type, period_end, amendment_type, "
            "(SELECT COUNT(*) FROM holdings h WHERE h.filing_id = f.filing_id) "
            "FROM filings f ORDER BY filed_date"
        ).fetchall()
        assert filings == [
            ("13F-HR", "2023-12-31", None, 200),
            ("13F-HR", "2024-03-31", None, 200),
            ("13F-HR/A", "2024-03-31", "NEW HOLDINGS", 3),
        ]
        latest, prior = _fetch_latest_sets(1, conn)
        assert len(prior) == 200
        assert len(latest) == 203
        assert compute_manager_diffs.fn(1, "2024-05-11", conn) == 3
        delta_types = {
            row[0]
            for row in conn.execute(
                "SELECT delta_type FROM daily_diffs WHERE manager_id=1 AND report_date='2024-05-11'"
            )
        }
        assert delta_types == {"ADD"}
    # The cover page and the Information Table are both retained as raw evidence.
    stored_keys = [call.kwargs["Key"] for call in put_object.call_args_list]
    assert sum(key.endswith("_infotable.xml") for key in stored_keys) == 3
    assert len(stored_keys) == 6


@pytest.mark.asyncio
@pytest.mark.parametrize(("shared", "retry"), [(False, False), (True, False), (False, True)])
async def test_split_document_manager_deletion(monkeypatch, tmp_path, shared, retry):
    from services.manager_deletion import delete_manager_data

    db_path = tmp_path / "edgar_deletion.db"
    with sqlite3.connect(db_path) as conn:
        conn.executescript("""
            CREATE TABLE managers (manager_id INTEGER PRIMARY KEY, cik TEXT UNIQUE);
            INSERT INTO managers VALUES (1, '0000000001'), (2, '0000000002');
        """)
    filing = {"accession": "0000000001-24-000001", "form": "13F-HR", "filed": "2024-02-01"}
    cover = "<edgarSubmission />"
    info_table = Path("tests/data/sample_13f.xml").read_text()
    monkeypatch.setenv("DB_PATH", str(db_path))
    monkeypatch.setattr(flow, "DB_PATH", str(db_path))
    monkeypatch.setattr(flow, "ADAPTER", edgar)
    monkeypatch.setattr(edgar, "list_new_filings", AsyncMock(return_value=[filing]))
    monkeypatch.setattr(edgar, "download", AsyncMock(return_value=cover))
    monkeypatch.setattr(edgar, "download_information_table", AsyncMock(return_value=info_table))
    monkeypatch.setattr(flow, "resolve_holding_identifiers", Mock())
    monkeypatch.setattr(flow, "store_document", Mock())
    monkeypatch.setattr(flow, "fire_alerts_for_event", AsyncMock(return_value=[]))
    put_object = Mock()
    monkeypatch.setattr(flow.S3, "put_object", put_object)
    s3 = Mock()
    s3.delete_objects.return_value = {}
    monkeypatch.setattr("boto3.client", Mock(return_value=s3))

    await flow.fetch_and_store.fn("0000000001", "2024-01-01")

    cover_key, info_key = [call.kwargs["Key"] for call in put_object.call_args_list]
    assert info_key == cover_key.removesuffix(".xml") + "_infotable.xml"
    if retry:
        monkeypatch.setattr(edgar, "download_information_table", AsyncMock(return_value=None))
        await flow.fetch_and_store.fn("0000000001", "2024-01-01")
    with sqlite3.connect(db_path) as conn:
        if shared:
            conn.execute(
                "INSERT INTO filings(manager_id, type, source, parsed_payload) VALUES (?, ?, ?, ?)",
                (2, "13F-HR", "edgar", json.dumps({"info_table_key": info_key})),
            )
        assert delete_manager_data(conn, 1).deleted
    s3.delete_objects.assert_called_once()
    deleted_keys = {obj["Key"] for obj in s3.delete_objects.call_args.kwargs["Delete"]["Objects"]}
    assert deleted_keys == ({cover_key} if shared else {cover_key, info_key})


@pytest.mark.asyncio
async def test_fetch_and_store_retry_malformed_parsed_payload_logs_warning(
    monkeypatch, tmp_path, caplog
):
    db_path = tmp_path / "malformed_retry.db"
    with sqlite3.connect(db_path) as conn:
        conn.executescript("""
            CREATE TABLE managers (manager_id INTEGER PRIMARY KEY, cik TEXT UNIQUE);
            INSERT INTO managers VALUES (1, '0000000001');
        """)
    filing = {"accession": "0000000001-24-000001", "form": "13F-HR", "filed": "2024-02-01"}
    cover = "<edgarSubmission />"
    info_table = Path("tests/data/sample_13f.xml").read_text()
    monkeypatch.setenv("DB_PATH", str(db_path))
    monkeypatch.setattr(flow, "DB_PATH", str(db_path))
    monkeypatch.setattr(flow, "ADAPTER", edgar)
    monkeypatch.setattr(edgar, "list_new_filings", AsyncMock(return_value=[filing]))
    monkeypatch.setattr(edgar, "download", AsyncMock(return_value=cover))
    monkeypatch.setattr(edgar, "download_information_table", AsyncMock(return_value=info_table))
    monkeypatch.setattr(flow, "resolve_holding_identifiers", Mock())
    monkeypatch.setattr(flow, "store_document", Mock())
    monkeypatch.setattr(flow, "fire_alerts_for_event", AsyncMock(return_value=[]))
    monkeypatch.setattr(flow.S3, "put_object", Mock())

    await flow.fetch_and_store.fn("0000000001", "2024-01-01")

    with sqlite3.connect(db_path) as conn:
        raw_key = conn.execute("SELECT raw_key FROM filings WHERE manager_id = 1").fetchone()[0]
        conn.execute(
            "UPDATE filings SET parsed_payload = ? WHERE manager_id = 1",
            ('{"info_table_key":',),
        )
        conn.commit()

    monkeypatch.setattr(edgar, "download_information_table", AsyncMock(return_value=None))
    caplog.clear()
    with caplog.at_level(logging.WARNING, logger=flow.__name__):
        await flow.fetch_and_store.fn("0000000001", "2024-01-01")

    assert any(
        "Malformed parsed_payload while recovering stored info_table_key" in message
        for message in caplog.messages
    )
    with sqlite3.connect(db_path) as conn:
        payload = conn.execute(
            "SELECT parsed_payload FROM filings WHERE raw_key = ?", (raw_key,)
        ).fetchone()[0]
        assert "info_table_key" not in (payload or "")


def test_delete_manager_malformed_parsed_payload_logs_warning(monkeypatch, tmp_path, caplog):
    from services.manager_deletion import delete_manager_data

    db_path = tmp_path / "malformed_delete.db"
    conn = sqlite3.connect(db_path)
    try:
        conn.executescript("""
            CREATE TABLE managers (manager_id INTEGER PRIMARY KEY, cik TEXT UNIQUE);
            CREATE TABLE manager_deletion_operations (
                operation_id TEXT PRIMARY KEY,
                manager_id INTEGER NOT NULL,
                state TEXT NOT NULL,
                ambiguous_keys TEXT,
                created_at TEXT DEFAULT CURRENT_TIMESTAMP,
                completed_at TEXT,
                error TEXT
            );
            CREATE TABLE manager_deletion_objects (
                operation_id TEXT NOT NULL,
                bucket TEXT NOT NULL,
                object_key TEXT NOT NULL,
                state TEXT,
                error TEXT
            );
            CREATE TABLE filings (
                filing_id INTEGER PRIMARY KEY,
                manager_id INTEGER NOT NULL,
                type TEXT NOT NULL,
                source TEXT NOT NULL,
                raw_key TEXT,
                parsed_payload TEXT
            );
            INSERT INTO managers VALUES (1, '0000000001');
            INSERT INTO filings(manager_id, type, source, raw_key, parsed_payload)
            VALUES (1, '13F-HR', 'edgar', 'raw/edgar/cover.xml', '{"info_table_key":');
        """)
        conn.commit()
        s3 = Mock()
        s3.delete_objects.return_value = {}
        monkeypatch.setattr("boto3.client", Mock(return_value=s3))
        caplog.clear()
        with caplog.at_level(logging.WARNING, logger="services.manager_deletion"):
            assert delete_manager_data(conn, 1).deleted
        assert any(
            "Malformed parsed_payload while reading info_table_key" in message
            for message in caplog.messages
        )
        s3.delete_objects.assert_called_once()
    finally:
        conn.close()


def test_shared_exact_keys_batches_info_table_key_from_parsed_payload(tmp_path):
    from services.manager_deletion import _shared_exact_keys

    db_path = tmp_path / "shared_payload.db"
    shared_key = "raw/edgar/abc_infotable.xml"
    with sqlite3.connect(db_path) as conn:
        conn.executescript("""
            CREATE TABLE filings (
                filing_id INTEGER PRIMARY KEY,
                manager_id INTEGER NOT NULL,
                parsed_payload TEXT
            );
        """)
        for index in range(30):
            conn.execute(
                "INSERT INTO filings(manager_id, parsed_payload) VALUES (?, ?)",
                (
                    2,
                    json.dumps({"info_table_key": f"raw/edgar/unrelated_{index}.xml"}),
                ),
            )
        conn.execute(
            "INSERT INTO filings(manager_id, parsed_payload) VALUES (?, ?)",
            (2, json.dumps({"info_table_key": shared_key})),
        )
        assert _shared_exact_keys(conn, 1, {shared_key}) == {shared_key}


@pytest.mark.asyncio
async def test_reingest_repairs_previously_superseded_new_holdings_baseline(monkeypatch, tmp_path):
    """Re-ingesting a stored NEW HOLDINGS amendment repairs its superseded baseline despite matching content_hash."""
    import hashlib
    import json

    from diff_holdings import _fetch_latest_sets
    from etl import ingest_flow as ingest_module
    from etl.daily_diff_flow import compute_manager_diffs

    db_path = tmp_path / "edgar_nh_reingest_repair.db"
    conn = sqlite3.connect(db_path)
    conn.executescript("""
        CREATE TABLE managers (manager_id INTEGER PRIMARY KEY, name TEXT, cik TEXT UNIQUE);
        CREATE TABLE filings (
            filing_id INTEGER PRIMARY KEY,
            manager_id INTEGER NOT NULL,
            type TEXT NOT NULL,
            period_end TEXT,
            filed_date TEXT,
            source TEXT NOT NULL,
            url TEXT,
            raw_key TEXT UNIQUE,
            storage_key TEXT,
            parsed_payload TEXT,
            schema_version INTEGER
        );
        CREATE TABLE holdings (
            holding_id INTEGER PRIMARY KEY AUTOINCREMENT,
            filing_id INTEGER NOT NULL,
            cusip TEXT,
            name_of_issuer TEXT,
            shares INTEGER,
            value_usd REAL,
            content_hash TEXT,
            knowledge_time TEXT NOT NULL,
            superseded_at TEXT,
            version INTEGER NOT NULL DEFAULT 1
        );
        CREATE TABLE daily_diffs (
            diff_id INTEGER PRIMARY KEY AUTOINCREMENT,
            manager_id INTEGER NOT NULL,
            report_date TEXT NOT NULL,
            cusip TEXT NOT NULL,
            name_of_issuer TEXT,
            delta_type TEXT NOT NULL,
            shares_prev INTEGER,
            shares_curr INTEGER,
            value_prev REAL,
            value_curr REAL
        );
        INSERT INTO managers(manager_id, name, cik) VALUES (1, 'TestFund', '0000000001');
    """)

    def _build_xml(
        items: list[tuple[str, str, int, int]], amendment_type: str | None = None
    ) -> str:
        cover = (
            f"<coverPage><amendmentInfo><amendmentType>{amendment_type}</amendmentType>"
            "</amendmentInfo></coverPage>"
            if amendment_type
            else ""
        )
        rows_xml = "".join(
            f"<infoTable><nameOfIssuer>{name}</nameOfIssuer><cusip>{cusip}</cusip>"
            f"<value>{val}</value><shrsOrPrnAmt><sshPrnamt>{sh}</sshPrnamt></shrsOrPrnAmt>"
            "</infoTable>"
            for cusip, name, sh, val in items
        )
        return f"<edgarSubmission>{cover}<informationTable>{rows_xml}</informationTable></edgarSubmission>"

    orig_items = [(f"C{i:07d}", f"Issuer {i}", 100, 1000) for i in range(200)]
    new_items = [
        ("NEW000001", "New 1", 50, 500),
        ("NEW000002", "New 2", 50, 500),
        ("NEW000003", "New 3", 50, 500),
    ]
    nh_xml = _build_xml(new_items, amendment_type="NEW HOLDINGS")
    nh_raw_hash = hashlib.sha256(nh_xml.encode("utf-8")).hexdigest()[:16]
    nh_raw_key = f"raw/edgar/{nh_raw_hash}_0003-q1-nh.xml"
    orig_parsed = [
        {"cusip": c, "nameOfIssuer": n, "sshPrnamt": s, "value": v} for c, n, s, v in orig_items
    ]
    nh_parsed = [
        {"cusip": c, "nameOfIssuer": n, "sshPrnamt": s, "value": v} for c, n, s, v in new_items
    ]
    orig_digest = ingest_module._holdings_content_hash(orig_parsed)
    nh_digest = ingest_module._holdings_content_hash(nh_parsed)

    # Seed pre-fix DB state: Q1 baseline rows were superseded when the old code ingested the amendment
    # without recording amendment_type.
    conn.executemany(
        "INSERT INTO filings(filing_id, manager_id, type, period_end, filed_date, source, raw_key, storage_key, parsed_payload) "
        "VALUES (?, 1, ?, ?, ?, 'edgar', ?, ?, ?)",
        [
            (1, "13F-HR", "2023-12-31", "2024-02-01", "raw/edgar/q4.xml", "raw/edgar/q4.xml", "{}"),
            (2, "13F-HR", "2024-03-31", "2024-05-01", "raw/edgar/q1.xml", "raw/edgar/q1.xml", "{}"),
            (
                3,
                "13F-HR/A",
                "2024-03-31",
                "2024-05-10",
                nh_raw_key,
                nh_raw_key,
                json.dumps({"raw_key": nh_raw_key}),
            ),
        ],
    )
    conn.executemany(
        "INSERT INTO holdings(filing_id, cusip, name_of_issuer, shares, value_usd, content_hash, knowledge_time, superseded_at, version) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1)",
        [(1, c, n, s, v, orig_digest, "2024-02-01T12:00:00Z", None) for c, n, s, v in orig_items]
        + [
            (2, c, n, s, v, orig_digest, "2024-05-01T12:00:00Z", "2024-05-10T12:00:00Z")
            for c, n, s, v in orig_items
        ]
        + [(3, c, n, s, v, nh_digest, "2024-05-10T12:00:00Z", None) for c, n, s, v in new_items],
    )
    conn.commit()
    latest_before, _ = _fetch_latest_sets(1, conn)
    assert len(latest_before) == 3
    conn.close()

    class _Adapter:
        async def list_new_filings(self, cik: str, since: str):
            return [
                {
                    "accession": "0003-q1-nh",
                    "cik": "0000000001",
                    "filed": "2024-05-10",
                    "form": "13F-HR/A",
                    "period_end": "2024-03-31",
                }
            ]

        async def download(self, filing: dict[str, str]) -> str:
            return nh_xml

        async def parse(self, raw: str):
            return edgar._legacy_parse_13f(raw)

    monkeypatch.setenv("DB_PATH", str(db_path))
    monkeypatch.setattr(flow, "DB_PATH", str(db_path))
    monkeypatch.setattr(flow, "ADAPTER", _Adapter())
    monkeypatch.setattr(flow, "resolve_holding_identifiers", Mock())
    monkeypatch.setattr(flow.S3, "put_object", Mock())
    monkeypatch.setattr(flow, "store_document", Mock())
    monkeypatch.setattr(flow, "fire_alerts_for_event", AsyncMock(return_value=[]))

    await flow.fetch_and_store.fn("0000000001", "2024-05-01")

    with sqlite3.connect(db_path) as conn:
        payload = json.loads(
            conn.execute("SELECT parsed_payload FROM filings WHERE filing_id = 3").fetchone()[0]
        )
        assert payload["amendment_type"] == "NEW HOLDINGS"
        active_baseline = conn.execute(
            "SELECT COUNT(*) FROM holdings WHERE filing_id = 2 AND superseded_at IS NULL"
        ).fetchone()[0]
        assert active_baseline == 200
        # No version churn on the amendment filing.
        assert (
            conn.execute("SELECT MAX(version) FROM holdings WHERE filing_id = 3").fetchone()[0] == 1
        )
        latest_after, prior_after = _fetch_latest_sets(1, conn)
        assert len(prior_after) == 200
        assert len(latest_after) == 203
        assert compute_manager_diffs.fn(1, "2024-05-11", conn) == 3
        counts = dict(
            conn.execute(
                "SELECT delta_type, COUNT(*) FROM daily_diffs "
                "WHERE manager_id=1 AND report_date='2024-05-11' GROUP BY delta_type"
            ).fetchall()
        )
        assert counts == {"ADD": 3}


@pytest.mark.asyncio
async def test_reingest_with_changed_rows_repairs_superseded_new_holdings_baseline(
    monkeypatch, tmp_path
):
    """Re-ingesting a NEW HOLDINGS amendment with changed rows repairs a superseded baseline."""
    import hashlib
    import json

    from diff_holdings import _fetch_latest_sets
    from etl import ingest_flow as ingest_module

    db_path = tmp_path / "edgar_nh_reingest_changed.db"
    conn = sqlite3.connect(db_path)
    conn.executescript("""
        CREATE TABLE managers (manager_id INTEGER PRIMARY KEY, name TEXT, cik TEXT UNIQUE);
        CREATE TABLE filings (
            filing_id INTEGER PRIMARY KEY,
            manager_id INTEGER NOT NULL,
            type TEXT NOT NULL,
            period_end TEXT,
            filed_date TEXT,
            source TEXT NOT NULL,
            url TEXT,
            raw_key TEXT UNIQUE,
            storage_key TEXT,
            parsed_payload TEXT,
            schema_version INTEGER
        );
        CREATE TABLE holdings (
            holding_id INTEGER PRIMARY KEY AUTOINCREMENT,
            filing_id INTEGER NOT NULL,
            cusip TEXT,
            name_of_issuer TEXT,
            shares INTEGER,
            value_usd REAL,
            content_hash TEXT,
            knowledge_time TEXT NOT NULL,
            superseded_at TEXT,
            version INTEGER NOT NULL DEFAULT 1
        );
        INSERT INTO managers(manager_id, name, cik) VALUES (1, 'TestFund', '0000000001');
    """)

    def _build_xml(
        items: list[tuple[str, str, int, int]], amendment_type: str | None = None
    ) -> str:
        cover = (
            f"<coverPage><amendmentInfo><amendmentType>{amendment_type}</amendmentType>"
            "</amendmentInfo></coverPage>"
            if amendment_type
            else ""
        )
        rows_xml = "".join(
            f"<infoTable><nameOfIssuer>{name}</nameOfIssuer><cusip>{cusip}</cusip>"
            f"<value>{val}</value><shrsOrPrnAmt><sshPrnamt>{sh}</sshPrnamt></shrsOrPrnAmt>"
            "</infoTable>"
            for cusip, name, sh, val in items
        )
        return f"<edgarSubmission>{cover}<informationTable>{rows_xml}</informationTable></edgarSubmission>"

    orig_items = [(f"C{i:07d}", f"Issuer {i}", 100, 1000) for i in range(200)]
    new_items = [
        ("NEW000001", "New 1", 50, 500),
        ("NEW000002", "New 2", 50, 500),
        ("NEW000003", "New 3", 50, 500),
    ]
    nh_xml = _build_xml(new_items, amendment_type="NEW HOLDINGS")
    nh_raw_hash = hashlib.sha256(nh_xml.encode("utf-8")).hexdigest()[:16]
    nh_raw_key = f"raw/edgar/{nh_raw_hash}_0003-q1-nh.xml"
    orig_parsed = [
        {"cusip": c, "nameOfIssuer": n, "sshPrnamt": s, "value": v} for c, n, s, v in orig_items
    ]
    nh_parsed = [
        {"cusip": c, "nameOfIssuer": n, "sshPrnamt": s, "value": v} for c, n, s, v in new_items
    ]
    orig_digest = ingest_module._holdings_content_hash(orig_parsed)
    nh_digest = ingest_module._holdings_content_hash(nh_parsed)

    conn.executemany(
        "INSERT INTO filings(filing_id, manager_id, type, period_end, filed_date, source, raw_key, storage_key, parsed_payload) "
        "VALUES (?, 1, ?, ?, ?, 'edgar', ?, ?, ?)",
        [
            (1, "13F-HR", "2023-12-31", "2024-02-01", "raw/edgar/q4.xml", "raw/edgar/q4.xml", "{}"),
            (2, "13F-HR", "2024-03-31", "2024-05-01", "raw/edgar/q1.xml", "raw/edgar/q1.xml", "{}"),
            (
                3,
                "13F-HR/A",
                "2024-03-31",
                "2024-05-10",
                nh_raw_key,
                nh_raw_key,
                json.dumps({"raw_key": nh_raw_key}),
            ),
        ],
    )
    conn.executemany(
        "INSERT INTO holdings(filing_id, cusip, name_of_issuer, shares, value_usd, content_hash, knowledge_time, superseded_at, version) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1)",
        [(1, c, n, s, v, orig_digest, "2024-02-01T12:00:00Z", None) for c, n, s, v in orig_items]
        + [
            (2, c, n, s, v, orig_digest, "2024-05-01T12:00:00Z", "2024-05-10T12:00:00Z")
            for c, n, s, v in orig_items
        ]
        + [(3, c, n, s, v, nh_digest, "2024-05-10T12:00:00Z", None) for c, n, s, v in new_items],
    )
    conn.commit()
    conn.close()

    changed_nh_parsed = [dict(row) for row in nh_parsed]
    changed_nh_parsed[0]["sshPrnamt"] = 51

    class _Adapter:
        async def list_new_filings(self, cik: str, since: str):
            return [
                {
                    "accession": "0003-q1-nh",
                    "cik": "0000000001",
                    "filed": "2024-05-10",
                    "form": "13F-HR/A",
                    "period_end": "2024-03-31",
                }
            ]

        async def download(self, filing: dict[str, str]) -> str:
            return nh_xml

        async def parse(self, raw: str):
            return changed_nh_parsed

    monkeypatch.setenv("DB_PATH", str(db_path))
    monkeypatch.setattr(flow, "DB_PATH", str(db_path))
    monkeypatch.setattr(flow, "ADAPTER", _Adapter())
    monkeypatch.setattr(flow, "resolve_holding_identifiers", Mock())
    monkeypatch.setattr(flow.S3, "put_object", Mock())
    monkeypatch.setattr(flow, "store_document", Mock())
    monkeypatch.setattr(flow, "fire_alerts_for_event", AsyncMock(return_value=[]))

    await flow.fetch_and_store.fn("0000000001", "2024-05-01")

    with sqlite3.connect(db_path) as conn:
        payload = json.loads(
            conn.execute("SELECT parsed_payload FROM filings WHERE filing_id = 3").fetchone()[0]
        )
        assert payload["amendment_type"] == "NEW HOLDINGS"
        assert (
            conn.execute(
                "SELECT COUNT(*) FROM holdings WHERE filing_id = 2 AND superseded_at IS NULL"
            ).fetchone()[0]
            == 200
        )
        assert (
            conn.execute(
                "SELECT MAX(version) FROM holdings WHERE filing_id = 3 AND superseded_at IS NULL"
            ).fetchone()[0]
            == 2
        )
        assert (
            conn.execute(
                "SELECT shares FROM holdings WHERE filing_id = 3 AND cusip = 'NEW000001' "
                "AND superseded_at IS NULL"
            ).fetchone()[0]
            == 51
        )
        latest_after, prior_after = _fetch_latest_sets(1, conn)
        assert len(prior_after) == 200
        assert len(latest_after) == 203

    # Later RESTATEMENT for the same period: baseline must stay superseded.
    rs_items = [(f"R{i:07d}", f"Restated {i}", 10, 100) for i in range(5)]
    rs_xml = _build_xml(rs_items, amendment_type="RESTATEMENT")
    rs_raw_hash = hashlib.sha256(rs_xml.encode("utf-8")).hexdigest()[:16]
    rs_raw_key = f"raw/edgar/{rs_raw_hash}_0004-q1-rs.xml"
    rs_parsed = [
        {"cusip": c, "nameOfIssuer": n, "sshPrnamt": s, "value": v} for c, n, s, v in rs_items
    ]

    with sqlite3.connect(db_path) as conn:
        conn.execute(
            "INSERT INTO filings(filing_id, manager_id, type, period_end, filed_date, source, raw_key, storage_key, parsed_payload) "
            "VALUES (4, 1, '13F-HR/A', '2024-03-31', '2024-05-20', 'edgar', ?, ?, ?)",
            (
                rs_raw_key,
                rs_raw_key,
                json.dumps({"raw_key": rs_raw_key, "amendment_type": "RESTATEMENT"}),
            ),
        )
        rs_digest = ingest_module._holdings_content_hash(rs_parsed)
        conn.executemany(
            "INSERT INTO holdings(filing_id, cusip, name_of_issuer, shares, value_usd, content_hash, knowledge_time, superseded_at, version) "
            "VALUES (4, ?, ?, ?, ?, ?, '2024-05-20T12:00:00Z', NULL, 1)",
            [(c, n, s, v, rs_digest) for c, n, s, v in rs_items],
        )
        conn.execute(
            "UPDATE holdings SET superseded_at = '2024-05-20T12:00:00Z' "
            "WHERE filing_id IN (2, 3) AND superseded_at IS NULL"
        )
        conn.commit()

    changed_nh_parsed_2 = [dict(row) for row in nh_parsed]
    changed_nh_parsed_2[1]["sshPrnamt"] = 52

    class _AdapterWithRestatement:
        async def list_new_filings(self, cik: str, since: str):
            return [
                {
                    "accession": "0003-q1-nh",
                    "cik": "0000000001",
                    "filed": "2024-05-10",
                    "form": "13F-HR/A",
                    "period_end": "2024-03-31",
                }
            ]

        async def download(self, filing: dict[str, str]) -> str:
            return nh_xml

        async def parse(self, raw: str):
            return changed_nh_parsed_2

    monkeypatch.setattr(flow, "ADAPTER", _AdapterWithRestatement())
    await flow.fetch_and_store.fn("0000000001", "2024-05-01")

    with sqlite3.connect(db_path) as conn:
        assert (
            conn.execute(
                "SELECT COUNT(*) FROM holdings WHERE filing_id = 2 AND superseded_at IS NULL"
            ).fetchone()[0]
            == 0
        )
        assert (
            conn.execute(
                "SELECT COUNT(*) FROM holdings WHERE filing_id = 3 AND superseded_at IS NULL"
            ).fetchone()[0]
            == 0
        )
        assert (
            conn.execute(
                "SELECT COUNT(*) FROM holdings WHERE filing_id = 4 AND superseded_at IS NULL"
            ).fetchone()[0]
            == 5
        )


def test_repair_stored_new_holdings_amendments_backfills_and_is_idempotent(tmp_path):
    """Rollout repair backfills amendment_type, restores latest-version baselines, and respects restatements."""
    import json

    from diff_holdings import _fetch_latest_sets

    db_path = tmp_path / "edgar_nh_backfill.db"
    conn = sqlite3.connect(db_path)
    conn.executescript("""
        CREATE TABLE managers (manager_id INTEGER PRIMARY KEY, name TEXT, cik TEXT UNIQUE);
        CREATE TABLE filings (
            filing_id INTEGER PRIMARY KEY,
            manager_id INTEGER NOT NULL,
            type TEXT NOT NULL,
            period_end TEXT,
            filed_date TEXT,
            source TEXT NOT NULL,
            raw_key TEXT UNIQUE,
            storage_key TEXT,
            parsed_payload TEXT
        );
        CREATE TABLE holdings (
            holding_id INTEGER PRIMARY KEY AUTOINCREMENT,
            filing_id INTEGER NOT NULL,
            cusip TEXT,
            name_of_issuer TEXT,
            shares INTEGER,
            value_usd REAL,
            content_hash TEXT,
            knowledge_time TEXT NOT NULL,
            superseded_at TEXT,
            version INTEGER NOT NULL DEFAULT 1
        );
        INSERT INTO managers(manager_id, name, cik) VALUES
            (1, 'FundOne', '0000000001'),
            (2, 'FundTwo', '0000000002');
    """)

    nh_xml = (
        "<edgarSubmission><coverPage><amendmentInfo>"
        "<amendmentType>NEW HOLDINGS</amendmentType>"
        "</amendmentInfo></coverPage></edgarSubmission>"
    )
    rs_xml = (
        "<edgarSubmission><coverPage><amendmentInfo>"
        "<amendmentType>RESTATEMENT</amendmentType>"
        "</amendmentInfo></coverPage></edgarSubmission>"
    )

    conn.executemany(
        "INSERT INTO filings(filing_id, manager_id, type, period_end, filed_date, source, raw_key, storage_key, parsed_payload) "
        "VALUES (?, ?, ?, ?, ?, 'edgar', ?, ?, ?)",
        [
            # Manager 1: Q4 + Q1 baseline (v1 superseded by v2; v2 superseded by old-code NEW HOLDINGS) + NEW HOLDINGS
            (10, 1, "13F-HR", "2023-12-31", "2024-02-01", "k-m1-q4", "k-m1-q4", "{}"),
            (11, 1, "13F-HR", "2024-03-31", "2024-05-01", "k-m1-q1", "k-m1-q1", "{}"),
            (
                12,
                1,
                "13F-HR/A",
                "2024-03-31",
                "2024-05-10",
                "k-m1-nh",
                "k-m1-nh",
                json.dumps({"raw_key": "k-m1-nh"}),
            ),
            # Manager 2: Q1 baseline + NEW HOLDINGS + later RESTATEMENT (must NOT restore baseline/NH)
            (20, 2, "13F-HR", "2024-03-31", "2024-05-01", "k-m2-q1", "k-m2-q1", "{}"),
            (
                21,
                2,
                "13F-HR/A",
                "2024-03-31",
                "2024-05-10",
                "k-m2-nh",
                "k-m2-nh",
                json.dumps({"raw_key": "k-m2-nh"}),
            ),
            (
                22,
                2,
                "13F-HR/A",
                "2024-03-31",
                "2024-05-20",
                "k-m2-rs",
                "k-m2-rs",
                json.dumps({"raw_key": "k-m2-rs"}),
            ),
        ],
    )
    conn.executemany(
        "INSERT INTO holdings(filing_id, cusip, name_of_issuer, shares, value_usd, content_hash, knowledge_time, superseded_at, version) "
        "VALUES (?, ?, ?, ?, ?, 'h', ?, ?, ?)",
        [
            # Manager 1 Q4
            (10, "AAA000001", "A1", 100, 1000, "2024-02-01T00:00:00Z", None, 1),
            # Manager 1 Q1 baseline v1 (older version - must remain superseded)
            (11, "OLD000001", "Old", 50, 500, "2024-05-01T00:00:00Z", "2024-05-02T00:00:00Z", 1),
            # Manager 1 Q1 baseline v2 (latest version - must be restored)
            (11, "AAA000001", "A1", 100, 1000, "2024-05-02T00:00:00Z", "2024-05-10T00:00:00Z", 2),
            (11, "BBB000002", "B2", 200, 2000, "2024-05-02T00:00:00Z", "2024-05-10T00:00:00Z", 2),
            # Manager 1 Q1 NEW HOLDINGS
            (12, "NEW000001", "N1", 25, 250, "2024-05-10T00:00:00Z", None, 1),
            # Manager 2 Q1 baseline + NH (both superseded by later RESTATEMENT)
            (20, "M2A000001", "M2A", 100, 1000, "2024-05-01T00:00:00Z", "2024-05-10T00:00:00Z", 1),
            (21, "M2N000001", "M2N", 50, 500, "2024-05-10T00:00:00Z", "2024-05-20T00:00:00Z", 1),
            (22, "M2R000001", "M2R", 75, 750, "2024-05-20T00:00:00Z", None, 1),
        ],
    )
    conn.commit()

    raw_by_key = {"k-m1-nh": nh_xml, "k-m2-nh": nh_xml, "k-m2-rs": rs_xml}
    first_summary = flow.repair_stored_new_holdings_amendments(
        conn, raw_loader=lambda key: raw_by_key.get(key)
    )
    conn.commit()
    assert first_summary == {
        "checked": 3,
        "metadata_updated": 3,
        "baselines_restored": 1,
        "rows_restored": 2,
    }

    # Manager 1: amendment_type recorded, v2 baseline restored, v1 still superseded.
    m1_payload = json.loads(
        conn.execute("SELECT parsed_payload FROM filings WHERE filing_id = 12").fetchone()[0]
    )
    assert m1_payload == {"raw_key": "k-m1-nh", "amendment_type": "NEW HOLDINGS"}
    assert (
        conn.execute(
            "SELECT COUNT(*) FROM holdings WHERE filing_id = 11 AND version = 1 AND superseded_at IS NULL"
        ).fetchone()[0]
        == 0
    )
    assert (
        conn.execute(
            "SELECT COUNT(*) FROM holdings WHERE filing_id = 11 AND version = 2 AND superseded_at IS NULL"
        ).fetchone()[0]
        == 2
    )
    m1_latest, _ = _fetch_latest_sets(1, conn)
    assert set(m1_latest) == {"AAA000001", "BBB000002", "NEW000001"}

    # Manager 2: RESTATEMENT recorded, earlier baseline and NEW HOLDINGS remain superseded.
    m2_rs_payload = json.loads(
        conn.execute("SELECT parsed_payload FROM filings WHERE filing_id = 22").fetchone()[0]
    )
    assert m2_rs_payload == {"raw_key": "k-m2-rs", "amendment_type": "RESTATEMENT"}
    assert (
        conn.execute(
            "SELECT COUNT(*) FROM holdings WHERE filing_id IN (20, 21) AND superseded_at IS NULL"
        ).fetchone()[0]
        == 0
    )
    assert (
        conn.execute(
            "SELECT COUNT(*) FROM holdings WHERE filing_id = 22 AND superseded_at IS NULL"
        ).fetchone()[0]
        == 1
    )

    # Second run is a clean idempotent no-op.
    second_summary = flow.repair_stored_new_holdings_amendments(
        conn, raw_loader=lambda key: raw_by_key.get(key)
    )
    assert second_summary == {
        "checked": 3,
        "metadata_updated": 0,
        "baselines_restored": 0,
        "rows_restored": 0,
    }
    conn.close()
