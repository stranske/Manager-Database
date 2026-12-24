import sqlite3
import sys
from pathlib import Path

import pytest

sys.path.append(str(Path(__file__).resolve().parents[1]))

import diff_holdings as diff_holdings_module
from diff_holdings import _fetch_latest_sets, diff_holdings


def _setup_canonical_db() -> sqlite3.Connection:
    """Create an in-memory SQLite DB with the canonical managers/filings/holdings schema."""
    conn = sqlite3.connect(":memory:")
    conn.execute(
        "CREATE TABLE managers (manager_id INTEGER PRIMARY KEY, name TEXT, cik TEXT UNIQUE)"
    )
    conn.execute(
        "CREATE TABLE filings ("
        "filing_id INTEGER PRIMARY KEY, manager_id INTEGER, "
        "type TEXT, filed_date TEXT, source TEXT, raw_key TEXT)"
    )
    conn.execute(
        "CREATE TABLE holdings ("
        "holding_id INTEGER PRIMARY KEY AUTOINCREMENT, "
        "filing_id INTEGER, cusip TEXT, name_of_issuer TEXT, "
        "shares INTEGER, value_usd REAL)"
    )
    # Seed a manager and two filings with overlapping holdings.
    conn.execute("INSERT INTO managers(manager_id, name, cik) VALUES (1, 'TestFund', '0000000000')")
    conn.executemany(
        "INSERT INTO filings(filing_id, manager_id, type, filed_date, source) VALUES (?,?,?,?,?)",
        [
            (101, 1, "13F-HR", "2024-04-01", "edgar"),
            (102, 1, "13F-HR", "2024-01-01", "edgar"),
        ],
    )
    conn.executemany(
        "INSERT INTO holdings(filing_id, cusip, name_of_issuer, shares, value_usd) "
        "VALUES (?,?,?,?,?)",
        [
            # Current filing (101): AAA increased, CCC added, EEE decreased
            (101, "AAA", "CorpA", 120, 1200),
            (101, "CCC", "CorpC", 40, 400),
            (101, "EEE", "CorpE", 8, 80),
            # Prior filing (102): AAA baseline, BBB will exit, EEE baseline
            (102, "AAA", "CorpA", 100, 1000),
            (102, "BBB", "CorpB", 30, 300),
            (102, "EEE", "CorpE", 10, 100),
        ],
    )
    return conn


def test_diff_holdings_returns_structured_four_delta_types():
    """All four delta types must appear with correct values."""
    conn = _setup_canonical_db()
    rows = diff_holdings(1, conn).deltas
    conn.close()

    assert rows == [
        {
            "cusip": "AAA",
            "name_of_issuer": "CorpA",
            "delta_type": "INCREASE",
            "shares_prev": 100,
            "shares_curr": 120,
            "value_prev": 1000,
            "value_curr": 1200,
        },
        {
            "cusip": "BBB",
            "name_of_issuer": "CorpB",
            "delta_type": "EXIT",
            "shares_prev": 30,
            "shares_curr": None,
            "value_prev": 300,
            "value_curr": None,
        },
        {
            "cusip": "CCC",
            "name_of_issuer": "CorpC",
            "delta_type": "ADD",
            "shares_prev": None,
            "shares_curr": 40,
            "value_prev": None,
            "value_curr": 400,
        },
        {
            "cusip": "EEE",
            "name_of_issuer": "CorpE",
            "delta_type": "DECREASE",
            "shares_prev": 10,
            "shares_curr": 8,
            "value_prev": 100,
            "value_curr": 80,
        },
    ]


@pytest.mark.golden
def test_diff_holdings_golden():
    """Golden gate: the exact delta list for a fixture exercising all four branches.

    Two filings per manager produce one of each ``delta_type``
    (INCREASE/EXIT/ADD/DECREASE). Asserting the exact list pins the
    classification logic in ``diff_holdings`` — e.g. swapping INCREASE/DECREASE
    in ``_compare_optional`` handling makes this test fail.
    """
    conn = _setup_canonical_db()
    rows = diff_holdings(1, conn).deltas
    conn.close()

    assert rows == [
        {
            "cusip": "AAA",
            "name_of_issuer": "CorpA",
            "delta_type": "INCREASE",
            "shares_prev": 100,
            "shares_curr": 120,
            "value_prev": 1000,
            "value_curr": 1200,
        },
        {
            "cusip": "BBB",
            "name_of_issuer": "CorpB",
            "delta_type": "EXIT",
            "shares_prev": 30,
            "shares_curr": None,
            "value_prev": 300,
            "value_curr": None,
        },
        {
            "cusip": "CCC",
            "name_of_issuer": "CorpC",
            "delta_type": "ADD",
            "shares_prev": None,
            "shares_curr": 40,
            "value_prev": None,
            "value_curr": 400,
        },
        {
            "cusip": "EEE",
            "name_of_issuer": "CorpE",
            "delta_type": "DECREASE",
            "shares_prev": 10,
            "shares_curr": 8,
            "value_prev": 100,
            "value_curr": 80,
        },
    ]


def test_diff_holdings_accepts_cik_lookup():
    """CIK string should resolve to the same results as integer manager_id."""
    conn = _setup_canonical_db()
    by_cik = diff_holdings("0000000000", conn).deltas
    by_id = diff_holdings(1, conn).deltas
    conn.close()
    assert by_cik == by_id


def test_diff_holdings_accepts_numeric_string_manager_id():
    """A digit-only string should be treated as a manager_id."""
    conn = _setup_canonical_db()
    rows = diff_holdings("1", conn).deltas
    conn.close()
    assert len(rows) == 4  # Same 4 delta types as above


def test_diff_requires_two_filings():
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE managers (manager_id INTEGER PRIMARY KEY, name TEXT, cik TEXT)")
    conn.execute(
        "CREATE TABLE filings (filing_id INTEGER PRIMARY KEY, manager_id INTEGER, "
        "type TEXT, filed_date TEXT, source TEXT)"
    )
    conn.execute(
        "CREATE TABLE holdings (holding_id INTEGER PRIMARY KEY AUTOINCREMENT, "
        "filing_id INTEGER, cusip TEXT, name_of_issuer TEXT, shares INTEGER, value_usd REAL)"
    )
    conn.execute("INSERT INTO managers VALUES (1, 'Test', '0000000000')")
    conn.execute("INSERT INTO filings VALUES (101, 1, '13F-HR', '2024-04-01', 'edgar')")
    conn.execute(
        "INSERT INTO holdings(filing_id, cusip, shares, value_usd) VALUES (101, 'AAA', 120, 1200)"
    )

    with pytest.raises(SystemExit):
        diff_holdings(1, conn)
    conn.close()


def test_diff_requires_existing_manager():
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE managers (manager_id INTEGER PRIMARY KEY, name TEXT, cik TEXT)")
    conn.execute(
        "CREATE TABLE filings (filing_id INTEGER PRIMARY KEY, manager_id INTEGER, "
        "type TEXT, filed_date TEXT, source TEXT)"
    )
    conn.execute(
        "CREATE TABLE holdings (holding_id INTEGER PRIMARY KEY AUTOINCREMENT, "
        "filing_id INTEGER, cusip TEXT, name_of_issuer TEXT, shares INTEGER, value_usd REAL)"
    )
    with pytest.raises(SystemExit):
        diff_holdings("9999999999", conn)
    conn.close()


def test_fetch_latest_sets_only_returns_top_two_dates():
    """Even with 3+ filing dates, only the latest two should be returned."""
    conn = _setup_canonical_db()
    # Add an older third filing.
    conn.execute(
        "INSERT INTO filings(filing_id, manager_id, type, filed_date, source) "
        "VALUES (103, 1, '13F-HR', '2023-10-01', 'edgar')"
    )
    conn.execute(
        "INSERT INTO holdings(filing_id, cusip, name_of_issuer, shares, value_usd) "
        "VALUES (103, 'DDD', 'CorpD', 1, 10)"
    )

    latest, prior = _fetch_latest_sets(1, conn)
    conn.close()

    # DDD is only in the oldest filing — must NOT appear.
    assert "DDD" not in latest
    assert "DDD" not in prior
    # AAA should be in both.
    assert "AAA" in latest and "AAA" in prior


def test_fetch_latest_sets_reconciles_13f_amendments_before_diffing(monkeypatch):
    conn = sqlite3.connect(":memory:")
    conn.execute(
        "CREATE TABLE managers (manager_id INTEGER PRIMARY KEY, name TEXT, cik TEXT UNIQUE)"
    )
    conn.execute(
        "CREATE TABLE filings ("
        "filing_id INTEGER PRIMARY KEY, manager_id INTEGER, type TEXT, "
        "period_end TEXT, filed_date TEXT, source TEXT, raw_key TEXT)"
    )
    conn.execute(
        "CREATE TABLE holdings ("
        "holding_id INTEGER PRIMARY KEY AUTOINCREMENT, filing_id INTEGER, "
        "cusip TEXT, name_of_issuer TEXT, shares INTEGER, value_usd REAL)"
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
    conn.executemany(
        "INSERT INTO holdings(filing_id, cusip, name_of_issuer, shares, value_usd) "
        "VALUES (?, ?, ?, ?, ?)",
        [
            (101, "AAA", "CorpA", 100, 1000),
            (101, "BBB", "CorpB", 50, 500),
            (102, "AAA", "CorpA", 130, 1300),
            (102, "CCC", "CorpC", 10, 100),
            (201, "AAA", "CorpA", 90, 900),
            (201, "DDD", "CorpD", 5, 50),
        ],
    )

    rows = diff_holdings(1, conn).deltas

    assert rows == [
        {
            "cusip": "AAA",
            "name_of_issuer": "CorpA",
            "delta_type": "INCREASE",
            "shares_prev": 90,
            "shares_curr": 130,
            "value_prev": 900,
            "value_curr": 1300,
        },
        {
            "cusip": "CCC",
            "name_of_issuer": "CorpC",
            "delta_type": "ADD",
            "shares_prev": None,
            "shares_curr": 10,
            "value_prev": None,
            "value_curr": 100,
        },
        {
            "cusip": "DDD",
            "name_of_issuer": "CorpD",
            "delta_type": "EXIT",
            "shares_prev": 5,
            "shares_curr": None,
            "value_prev": 50,
            "value_curr": None,
        },
    ]

    def disable_supersede(_manager_id, _conn):
        return [("2024-03-31 amended", 102), ("2024-03-31 original", 101)]

    monkeypatch.setattr(diff_holdings_module, "_select_authoritative_filings", disable_supersede)
    broken_rows = diff_holdings(1, conn).deltas
    conn.close()

    assert broken_rows == [
        {
            "cusip": "AAA",
            "name_of_issuer": "CorpA",
            "delta_type": "INCREASE",
            "shares_prev": 100,
            "shares_curr": 130,
            "value_prev": 1000,
            "value_curr": 1300,
        },
        {
            "cusip": "BBB",
            "name_of_issuer": "CorpB",
            "delta_type": "EXIT",
            "shares_prev": 50,
            "shares_curr": None,
            "value_prev": 500,
            "value_curr": None,
        },
        {
            "cusip": "CCC",
            "name_of_issuer": "CorpC",
            "delta_type": "ADD",
            "shares_prev": None,
            "shares_curr": 10,
            "value_prev": None,
            "value_curr": 100,
        },
    ]


def test_fetch_latest_sets_ignores_missing_period_end_when_period_column_exists():
    conn = sqlite3.connect(":memory:")
    conn.execute(
        "CREATE TABLE managers (manager_id INTEGER PRIMARY KEY, name TEXT, cik TEXT UNIQUE)"
    )
    conn.execute(
        "CREATE TABLE filings ("
        "filing_id INTEGER PRIMARY KEY, manager_id INTEGER, type TEXT, "
        "period_end TEXT, filed_date TEXT, source TEXT, raw_key TEXT)"
    )
    conn.execute(
        "CREATE TABLE holdings ("
        "holding_id INTEGER PRIMARY KEY AUTOINCREMENT, filing_id INTEGER, "
        "cusip TEXT, name_of_issuer TEXT, shares INTEGER, value_usd REAL)"
    )
    conn.execute("INSERT INTO managers(manager_id, name, cik) VALUES (1, 'TestFund', '0000000000')")
    conn.executemany(
        "INSERT INTO filings(filing_id, manager_id, type, period_end, filed_date, source) "
        "VALUES (?, ?, ?, ?, ?, ?)",
        [
            (101, 1, "13F-HR", None, "2024-04-15", "legacy"),
            (102, 1, "13F-HR/A", "2024-03-31", "2024-04-20", "edgar"),
            (201, 1, "13F-HR", "2023-12-31", "2024-01-15", "edgar"),
        ],
    )
    conn.executemany(
        "INSERT INTO holdings(filing_id, cusip, name_of_issuer, shares, value_usd) "
        "VALUES (?, ?, ?, ?, ?)",
        [
            (101, "BBB", "CorpB", 50, 500),
            (102, "AAA", "CorpA", 130, 1300),
            (201, "AAA", "CorpA", 90, 900),
        ],
    )

    rows = diff_holdings(1, conn).deltas
    conn.close()

    assert rows == [
        {
            "cusip": "AAA",
            "name_of_issuer": "CorpA",
            "delta_type": "INCREASE",
            "shares_prev": 90,
            "shares_curr": 130,
            "value_prev": 900,
            "value_curr": 1300,
        }
    ]


def test_mixed_legacy_null_period_filings_yield_no_third_period():
    conn = sqlite3.connect(":memory:")
    conn.execute(
        "CREATE TABLE managers (manager_id INTEGER PRIMARY KEY, name TEXT, cik TEXT UNIQUE)"
    )
    conn.execute(
        "CREATE TABLE filings ("
        "filing_id INTEGER PRIMARY KEY, manager_id INTEGER, type TEXT, "
        "period_end TEXT, filed_date TEXT, source TEXT, raw_key TEXT)"
    )
    conn.execute(
        "CREATE TABLE holdings ("
        "holding_id INTEGER PRIMARY KEY AUTOINCREMENT, filing_id INTEGER, "
        "cusip TEXT, name_of_issuer TEXT, shares INTEGER, value_usd REAL)"
    )
    conn.execute("INSERT INTO managers(manager_id, name, cik) VALUES (1, 'TestFund', '0000000000')")
    conn.executemany(
        "INSERT INTO filings(filing_id, manager_id, type, period_end, filed_date, source) "
        "VALUES (?, ?, ?, ?, ?, ?)",
        [
            # Legacy nightly rows written without a period, one filed after every
            # real period and one filed on a date equal to a real period end.
            (301, 1, "13F-HR", None, "2024-08-14", "edgar"),
            (302, 1, "13F-HR", None, "2024-03-31", "edgar"),
            (102, 1, "13F-HR", "2024-03-31", "2024-05-15", "edgar"),
            (201, 1, "13F-HR", "2023-12-31", "2024-02-14", "edgar"),
        ],
    )
    conn.executemany(
        "INSERT INTO holdings(filing_id, cusip, name_of_issuer, shares, value_usd) "
        "VALUES (?, ?, ?, ?, ?)",
        [
            (301, "ZZZ", "Legacy", 1, 10),
            (302, "YYY", "Legacy", 2, 20),
            (102, "AAA", "CorpA", 130, 1300),
            (201, "AAA", "CorpA", 90, 900),
        ],
    )

    selected = diff_holdings_module._select_authoritative_filings(1, conn)
    assert selected == [("2024-03-31", 102), ("2023-12-31", 201)]
    # Legacy NULL-period rows must not add a third reporting period (e.g. 2024-08-14).
    assert len(selected) == 2

    latest, prior = _fetch_latest_sets(1, conn)
    assert latest["AAA"]["shares"] == 130
    assert prior["AAA"]["shares"] == 90
    assert "ZZZ" not in latest and "YYY" not in latest

    rows = diff_holdings(1, conn).deltas
    conn.close()

    assert [row["cusip"] for row in rows] == ["AAA"]


def test_select_authoritative_filings_keys_by_filed_date_without_period_end_column():
    """Schemas without ``period_end`` still group filings by ``filed_date``."""
    conn = _setup_canonical_db()
    selected = diff_holdings_module._select_authoritative_filings(1, conn)
    conn.close()

    assert selected == [("2024-04-01", 101), ("2024-01-01", 102)]


def test_fetch_latest_sets_ignores_filings_without_holdings():
    conn = _setup_canonical_db()
    conn.execute(
        "INSERT INTO filings(filing_id, manager_id, type, filed_date, source) "
        "VALUES (103, 1, '13F-HR', '2024-07-01', 'edgar')"
    )

    latest, prior = _fetch_latest_sets(1, conn)
    conn.close()

    assert "AAA" in latest and "AAA" in prior
    assert latest["AAA"]["shares"] == 120
    assert prior["AAA"]["shares"] == 100


def test_fetch_latest_sets_prefers_latest_filed_date_before_amendment_tie_breaker():
    conn = sqlite3.connect(":memory:")
    conn.execute(
        "CREATE TABLE managers (manager_id INTEGER PRIMARY KEY, name TEXT, cik TEXT UNIQUE)"
    )
    conn.execute(
        "CREATE TABLE filings ("
        "filing_id INTEGER PRIMARY KEY, manager_id INTEGER, type TEXT, "
        "period_end TEXT, filed_date TEXT, source TEXT, raw_key TEXT)"
    )
    conn.execute(
        "CREATE TABLE holdings ("
        "holding_id INTEGER PRIMARY KEY AUTOINCREMENT, filing_id INTEGER, "
        "cusip TEXT, name_of_issuer TEXT, shares INTEGER, value_usd REAL)"
    )
    conn.execute("INSERT INTO managers(manager_id, name, cik) VALUES (1, 'TestFund', '0000000000')")
    conn.executemany(
        "INSERT INTO filings(filing_id, manager_id, type, period_end, filed_date, source) "
        "VALUES (?, ?, ?, ?, ?, ?)",
        [
            (101, 1, "13F-HR/A", "2024-03-31", "2024-04-15", "edgar"),
            (102, 1, "13F-HR", "2024-03-31", "2024-04-20", "edgar"),
            (103, 1, "13F-HR", "2023-12-31", "2024-01-15", "edgar"),
        ],
    )
    conn.executemany(
        "INSERT INTO holdings(filing_id, cusip, name_of_issuer, shares, value_usd) "
        "VALUES (?, ?, ?, ?, ?)",
        [
            (101, "AAA", "CorpA", 130, 1300),
            (102, "AAA", "CorpA", 140, 1400),
            (103, "AAA", "CorpA", 90, 900),
        ],
    )

    latest, prior = _fetch_latest_sets(1, conn)
    conn.close()

    assert latest["AAA"]["shares"] == 140
    assert prior["AAA"]["shares"] == 90


def test_fetch_latest_sets_uses_postgres_placeholders():
    """Non-sqlite3 connections should produce %s placeholders."""

    class FakeCursor:
        def __init__(self, rows):
            self.rows = rows

        def __iter__(self):
            return iter(self.rows)

        def fetchall(self):
            return self.rows

    class FakePostgresConn:
        def __init__(self):
            self.sql = ""
            self.params: tuple[int, ...] | None = None
            self.calls: list[tuple[str, tuple[int, ...]]] = []

        def execute(self, sql, params):
            self.sql = sql
            self.params = params
            self.calls.append((sql, params))
            if "information_schema.columns" in sql:
                return FakeCursor(
                    [(column,) for column in {"filing_id", "manager_id", "type", "filed_date"}]
                )
            if "FROM filings" in sql:
                return FakeCursor(
                    [
                        (101, "2024-04-01", "2024-04-01", "13F-HR"),
                        (102, "2024-01-01", "2024-01-01", "13F-HR"),
                    ]
                )
            return FakeCursor(
                [
                    ("AAA", 110, 1100, "CorpA"),
                    ("AAA", 100, 1000, "CorpA"),
                ]
            )

    conn = FakePostgresConn()
    _fetch_latest_sets(7, conn)
    assert all("?" not in sql for sql, _params in conn.calls)
    assert any("%s" in sql and params == (7,) for sql, params in conn.calls)


def test_diff_holdings_uses_default_connect_db_when_conn_missing(monkeypatch):
    """When conn=None, diff_holdings should defer to connect_db() defaults."""

    calls: list[object] = []

    class DummyConn:
        def close(self):
            calls.append("closed")

    dummy_conn = DummyConn()

    def fake_connect_db(db_path=None):
        calls.append(db_path)
        return dummy_conn

    monkeypatch.setattr(diff_holdings_module, "connect_db", fake_connect_db)
    monkeypatch.setattr(diff_holdings_module, "_resolve_manager_id", lambda _identifier, _conn: 1)
    monkeypatch.setattr(
        diff_holdings_module, "_fetch_latest_sets", lambda _manager_id, _conn: ({}, {})
    )

    rows = diff_holdings_module.diff_holdings("0000000000").deltas

    assert rows == []
    assert calls == [None, "closed"]


def test_same_day_amendment_agrees_with_point_in_time(same_day_amendment_db):
    """Both selectors choose the same restatement once its holdings are known."""
    from datetime import UTC, datetime

    from etl.point_in_time import holdings_as_of

    conn = same_day_amendment_db
    current, prior = _fetch_latest_sets(1, conn)
    assert set(current) == {"AMENDED"}
    assert set(prior) == {"PRIOR"}
    as_of = holdings_as_of(conn, 1, datetime(2024, 6, 1, 12, tzinfo=UTC))
    assert {row["cusip"] for row in as_of if row["filing_id"] != 3} == set(current)
    before = holdings_as_of(conn, 1, datetime(2024, 6, 1, 11, 59, 59, tzinfo=UTC))
    assert {row["cusip"] for row in before if row["filing_id"] != 3} == {"ORIGINAL"}


def test_correction_current_and_historical_diff():
    from datetime import datetime

    from tests.temporal_holdings_fixture import correction_db

    with correction_db() as conn:
        current = {row["cusip"]: row for row in diff_holdings(1, conn).deltas}
        assert current["KEEP"]["shares_curr"] == 2000
        assert current["REMOVE"]["delta_type"] == "EXIT"
        past = {
            row["cusip"]: row
            for row in diff_holdings(
                1, conn, as_of=datetime.fromisoformat("2026-04-20T00:00:00+00:00")
            ).deltas
        }
        assert past["KEEP"]["shares_curr"] == 1000
        assert "REMOVE" not in past
        assert conn.execute("SELECT COUNT(*) FROM holdings").fetchone()[0] == 5


def test_correction_removing_all_current_positions_keeps_filing_authority():
    from tests.temporal_holdings_fixture import correction_db

    with correction_db() as conn:
        conn.execute("UPDATE holdings SET superseded_at='2026-06-01T00:00:00Z' WHERE filing_id=20")
        rows = diff_holdings(1, conn).deltas
        assert {r["cusip"] for r in rows} == {"KEEP", "REMOVE"}
        assert all(r["delta_type"] == "EXIT" for r in rows)


def test_correction_exact_knowledge_boundary_includes_new_version():
    from datetime import datetime

    from tests.temporal_holdings_fixture import correction_db

    with correction_db() as conn:
        rows = diff_holdings(
            1, conn, as_of=datetime.fromisoformat("2026-05-01T00:00:00+00:00")
        ).deltas
        assert next(r for r in rows if r["cusip"] == "KEEP")["shares_curr"] == 2000


def test_adjacent_microsecond_authoritative_filing_id_flips_at_amendment_instant():
    """Filing authority (not only row deltas) uses original at T-1µs and amendment at T."""
    from tests.adjacent_microsecond_fixture import (
        AMENDMENT_INSTANT,
        JUST_BEFORE_AMENDMENT,
        open_adjacent_microsecond_amendment_conn,
    )

    conn = open_adjacent_microsecond_amendment_conn()
    before = diff_holdings_module._select_authoritative_filings(1, conn, JUST_BEFORE_AMENDMENT)
    at = diff_holdings_module._select_authoritative_filings(1, conn, AMENDMENT_INSTANT)
    conn.close()

    assert before[0][1] == 101
    assert at[0][1] == 102


def test_adjacent_microsecond_amendment_authority_governs_at_instant_only():
    """One microsecond between original and amendment knowledge; authority flips at the amendment."""
    from tests.adjacent_microsecond_fixture import (
        AAA_DELTA_AT_AMENDMENT_INSTANT,
        AAA_DELTA_JUST_BEFORE_AMENDMENT,
        AMENDMENT_INSTANT,
        JUST_BEFORE_AMENDMENT,
        open_adjacent_microsecond_amendment_conn,
    )

    conn = open_adjacent_microsecond_amendment_conn()
    before_rows = diff_holdings(1, conn, as_of=JUST_BEFORE_AMENDMENT).deltas
    at_rows = diff_holdings(1, conn, as_of=AMENDMENT_INSTANT).deltas
    conn.close()

    assert before_rows == [AAA_DELTA_JUST_BEFORE_AMENDMENT]
    assert at_rows == [AAA_DELTA_AT_AMENDMENT_INSTANT]


def test_deliberate_break_julianday_filing_authority_breaks_adjacent_microsecond(monkeypatch):
    """#2042 deliberate break: julianday filing eligibility turns the increase into a false exit."""
    from adapters.base import get_placeholder
    from tests.adjacent_microsecond_fixture import (
        JUST_BEFORE_AMENDMENT,
        open_adjacent_microsecond_amendment_conn,
    )

    def julianday_instant_compare_sql(conn, column, op, table_alias=None):
        col = f"{table_alias}.{column}" if table_alias else column
        marker = get_placeholder(conn)
        return f"julianday({col}) <= julianday({marker})", marker

    monkeypatch.setattr(diff_holdings_module, "_instant_compare_sql", julianday_instant_compare_sql)

    conn = open_adjacent_microsecond_amendment_conn()
    just_before = JUST_BEFORE_AMENDMENT
    before_rows = diff_holdings(1, conn, as_of=just_before).deltas
    conn.close()

    aaa_before = next(row for row in before_rows if row["cusip"] == "AAA")
    assert aaa_before["shares_prev"] == 50
    assert aaa_before["shares_curr"] is None
    assert aaa_before["delta_type"] == "EXIT"
