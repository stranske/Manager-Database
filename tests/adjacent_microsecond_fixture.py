"""#2042: original vs amendment knowledge times differ by one microsecond on one period."""

from __future__ import annotations

import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta

AMENDMENT_INSTANT = datetime(2024, 6, 1, 12, 0, 0, 1, tzinfo=UTC)
JUST_BEFORE_AMENDMENT = AMENDMENT_INSTANT - timedelta(microseconds=1)

AAA_DELTA_JUST_BEFORE_AMENDMENT = {
    "cusip": "AAA",
    "name_of_issuer": "CorpA",
    "delta_type": "INCREASE",
    "shares_prev": 50,
    "shares_curr": 100,
    "value_prev": 500,
    "value_curr": 1000,
}

AAA_DELTA_AT_AMENDMENT_INSTANT = {
    "cusip": "AAA",
    "name_of_issuer": "CorpA",
    "delta_type": "INCREASE",
    "shares_prev": 50,
    "shares_curr": 200,
    "value_prev": 500,
    "value_curr": 2000,
}


def _seed_adjacent_microsecond_db(conn: sqlite3.Connection) -> None:
    conn.execute(
        "CREATE TABLE managers (manager_id INTEGER PRIMARY KEY, name TEXT, cik TEXT UNIQUE)"
    )
    conn.execute(
        "CREATE TABLE filings ("
        "filing_id INTEGER PRIMARY KEY, manager_id INTEGER, type TEXT, "
        "period_end TEXT, filed_date TEXT, source TEXT)"
    )
    conn.execute(
        "CREATE TABLE holdings ("
        "holding_id INTEGER PRIMARY KEY AUTOINCREMENT, filing_id INTEGER, "
        "cusip TEXT, name_of_issuer TEXT, shares INTEGER, value_usd REAL, "
        "knowledge_time TEXT, superseded_at TEXT)"
    )
    conn.execute("INSERT INTO managers(manager_id, name, cik) VALUES (1, 'TestFund', '0000000000')")
    conn.executemany(
        "INSERT INTO filings(filing_id, manager_id, type, period_end, filed_date, source) "
        "VALUES (?, ?, ?, ?, ?, ?)",
        [
            (101, 1, "13F-HR", "2024-03-31", "2024-04-15", "edgar"),
            (102, 1, "13F-HR/A", "2024-03-31", "2024-04-20", "edgar"),
            (201, 1, "13F-HR", "2023-12-31", "2024-01-15", "edgar"),
        ],
    )
    original_kt = "2024-06-01T12:00:00.000000Z"
    amendment_kt = "2024-06-01T12:00:00.000001Z"
    conn.executemany(
        "INSERT INTO holdings(filing_id, cusip, name_of_issuer, shares, value_usd, "
        "knowledge_time, superseded_at) VALUES (?, ?, ?, ?, ?, ?, NULL)",
        [
            (101, "AAA", "CorpA", 100, 1000, original_kt),
            (102, "AAA", "CorpA", 200, 2000, amendment_kt),
            (201, "AAA", "CorpA", 50, 500, "2024-01-15T12:00:00Z"),
        ],
    )


@contextmanager
def adjacent_microsecond_amendment_db() -> Iterator[sqlite3.Connection]:
    conn = sqlite3.connect(":memory:")
    _seed_adjacent_microsecond_db(conn)
    try:
        yield conn
    finally:
        conn.close()


def open_adjacent_microsecond_amendment_conn() -> sqlite3.Connection:
    """Return an open in-memory DB; caller must close."""
    conn = sqlite3.connect(":memory:")
    _seed_adjacent_microsecond_db(conn)
    return conn
