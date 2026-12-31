"""Acceptance tests for bitemporal holdings + as_of query (#1463)."""

from __future__ import annotations

import os
import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from adapters.base import get_placeholder
from etl import edgar_flow, ingest_flow, point_in_time

_EQUIVALENT_KNOWLEDGE_TIME_FORMS = (
    "2026-05-01T10:30:00.500000Z",
    "2026-05-01T10:30:00.500000+00:00",
    "2026-05-01T12:30:00.500000+02:00",
    "2026-05-01T10:30:00.5Z",
    "2026-05-01T10:30:00.500+00:00",
    "2026-05-01T12:30:00.5+02:00",
)
_EQUIVALENT_SUPERSEDE_TIME_FORMS = (
    "2026-05-01T11:00:00.500000Z",
    "2026-05-01T11:00:00.500000+00:00",
    "2026-05-01T13:00:00.500000+02:00",
    "2026-05-01T11:00:00.5Z",
    "2026-05-01T11:00:00.500+00:00",
    "2026-05-01T13:00:00.5+02:00",
)


def _holding_ids_as_of_vs_visibility_sql(
    conn,
    *,
    manager_id: int,
    filing_id: int,
    cutoff: datetime,
) -> tuple[set[int], set[int]]:
    """IDs selected by holdings_as_of and holdings_visibility_sql for one filing."""
    as_of_ids = {
        int(row["holding_id"])
        for row in point_in_time.holdings_as_of(conn, manager_id, cutoff)
        if int(row["filing_id"]) == filing_id
    }
    predicate, params = point_in_time.holdings_visibility_sql(conn, cutoff)
    marker = get_placeholder(conn)
    vis_rows = conn.execute(
        f"SELECT h.holding_id FROM holdings h WHERE h.filing_id = {marker} AND {predicate}",
        (filing_id, *params),
    ).fetchall()
    sql_ids = {int(row["holding_id"] if hasattr(row, "keys") else row[0]) for row in vis_rows}
    assert as_of_ids == sql_ids
    return as_of_ids, sql_ids


def _assert_equivalent_instant_forms_agree(
    conn,
    *,
    manager_id: int,
    filing_id: int,
) -> None:
    """Equivalent instants must agree at both visibility boundaries."""
    marker = get_placeholder(conn)
    conn.execute(f"DELETE FROM holdings WHERE filing_id = {marker}", (filing_id,))
    conn.execute(
        f"INSERT INTO holdings(filing_id, cusip, name_of_issuer, shares, value_usd, "
        f"content_hash, knowledge_time, superseded_at, version) "
        f"VALUES ({marker}, '594918104', 'MICROSOFT', 10, 50.0, 'hash', {marker}, NULL, 1)",
        (filing_id, _EQUIVALENT_KNOWLEDGE_TIME_FORMS[0]),
    )
    conn.commit()
    holding_row = conn.execute(
        f"SELECT holding_id FROM holdings WHERE filing_id = {marker} LIMIT 1",
        (filing_id,),
    ).fetchone()
    holding_id = int(holding_row["holding_id"] if hasattr(holding_row, "keys") else holding_row[0])

    knowledge_cutoff = datetime(2026, 5, 1, 10, 30, 0, 500_000, tzinfo=UTC)
    supersede_cutoff = datetime(2026, 5, 1, 11, 0, 0, 500_000, tzinfo=UTC)
    tick = timedelta(microseconds=1)
    for knowledge_time, superseded_at in zip(
        _EQUIVALENT_KNOWLEDGE_TIME_FORMS, _EQUIVALENT_SUPERSEDE_TIME_FORMS, strict=True
    ):
        conn.execute(
            f"UPDATE holdings SET knowledge_time = {marker}, superseded_at = {marker} "
            f"WHERE filing_id = {marker} AND holding_id = {marker}",
            (knowledge_time, superseded_at, filing_id, holding_id),
        )
        conn.commit()
        for cutoff, expected in (
            (knowledge_cutoff - tick, set()),
            (knowledge_cutoff, {holding_id}),
            (supersede_cutoff - tick, {holding_id}),
            (supersede_cutoff, set()),
        ):
            ids, _ = _holding_ids_as_of_vs_visibility_sql(
                conn, manager_id=manager_id, filing_id=filing_id, cutoff=cutoff
            )
            assert ids == expected, (knowledge_time, superseded_at, cutoff)


_SUBSECOND_KNOWLEDGE_TIME = "2026-05-01T10:30:00.500000Z"
_CUTOFF_BEFORE_SUBSECOND_KNOWLEDGE = datetime(2026, 5, 1, 10, 30, 0, 100_000, tzinfo=UTC)
_CUTOFF_EXACT_SUBSECOND_KNOWLEDGE = datetime(2026, 5, 1, 10, 30, 0, 500_000, tzinfo=UTC)


def _assert_holdings_as_of_subsecond_knowledge_cutoff(
    conn, *, manager_id: int = 1, filing_id: int = 50
) -> None:
    """Knowledge at .500000Z is not visible before .100000Z and is visible at the exact instant."""
    assert point_in_time.holdings_as_of(conn, manager_id, _CUTOFF_BEFORE_SUBSECOND_KNOWLEDGE) == []
    predicate, params = point_in_time.holdings_visibility_sql(
        conn, _CUTOFF_BEFORE_SUBSECOND_KNOWLEDGE
    )
    marker = get_placeholder(conn)
    before_sql = conn.execute(
        f"SELECT h.holding_id FROM holdings h WHERE h.filing_id = {marker} AND {predicate}",
        (filing_id, *params),
    ).fetchall()
    assert before_sql == []

    visible = point_in_time.holdings_as_of(conn, manager_id, _CUTOFF_EXACT_SUBSECOND_KNOWLEDGE)
    assert len(visible) == 1
    assert visible[0]["cusip"] == "594918104"
    as_of_ids, sql_ids = _holding_ids_as_of_vs_visibility_sql(
        conn,
        manager_id=manager_id,
        filing_id=filing_id,
        cutoff=_CUTOFF_EXACT_SUBSECOND_KNOWLEDGE,
    )
    assert as_of_ids == sql_ids == {int(visible[0]["holding_id"])}


def _connect(tmp_path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(tmp_path / "bitemporal.db")
    conn.row_factory = sqlite3.Row
    conn.execute("""
        CREATE TABLE managers (
            manager_id INTEGER PRIMARY KEY,
            name TEXT
        )
        """)
    conn.execute("""
        CREATE TABLE filings (
            filing_id INTEGER PRIMARY KEY,
            manager_id INTEGER NOT NULL,
            type TEXT NOT NULL,
            period_end TEXT,
            filed_date TEXT,
            source TEXT NOT NULL,
            raw_key TEXT
        )
        """)
    conn.execute("""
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
            version INTEGER NOT NULL DEFAULT 1,
            created_at TEXT
        )
        """)
    conn.execute("INSERT INTO managers(manager_id, name) VALUES (1, 'Test Manager')")
    conn.commit()
    return conn


def test_holdings_as_of_preserves_versions_and_no_lookahead(tmp_path):
    conn = _connect(tmp_path)
    # v1 filing
    conn.execute(
        "INSERT INTO filings(filing_id, manager_id, type, period_end, filed_date, source, raw_key) "
        "VALUES (10, 1, '13F-HR', '2024-03-31', '2024-05-01', 'us', 'acc-v1')"
    )
    v1_rows = [
        {"cusip": "037833100", "nameOfIssuer": "APPLE INC", "sshPrnamt": 100, "value": 1000},
    ]
    t1 = "2024-05-01T12:00:00Z"
    ingest_flow._replace_holdings_rows(
        conn,
        filing_id=10,
        manager_id=1,
        identifier="0000320193",
        external_id="acc-v1",
        filed_date="2024-05-01",
        parsed_rows=v1_rows,
        jurisdiction="us",
    )
    # Force known knowledge_time for v1 rows
    conn.execute("UPDATE holdings SET knowledge_time = ? WHERE filing_id = 10", (t1,))
    conn.commit()

    before = point_in_time.holdings_as_of(conn, 1, datetime(2024, 5, 2, tzinfo=UTC))
    assert len(before) == 1
    assert before[0]["cusip"] == "037833100"
    assert int(before[0]["shares"]) == 100

    # Amended filing with changed holdings (v2)
    conn.execute(
        "INSERT INTO filings(filing_id, manager_id, type, period_end, filed_date, source, raw_key) "
        "VALUES (11, 1, '13F-HR/A', '2024-03-31', '2024-05-10', 'us', 'acc-v2')"
    )
    v2_rows = [
        {"cusip": "037833100", "nameOfIssuer": "APPLE INC", "sshPrnamt": 250, "value": 2500},
    ]
    t2 = "2024-06-01T12:00:00Z"
    ingest_flow._replace_holdings_rows(
        conn,
        filing_id=11,
        manager_id=1,
        identifier="0000320193",
        external_id="acc-v2",
        filed_date="2024-05-10",
        parsed_rows=v2_rows,
        jurisdiction="us",
    )
    conn.execute("UPDATE holdings SET knowledge_time = ? WHERE filing_id = 11", (t2,))
    # Keep superseded_at on v1 as the amendment knowledge time
    conn.execute(
        "UPDATE holdings SET superseded_at = ? WHERE filing_id = 10 AND superseded_at IS NOT NULL",
        (t2,),
    )
    conn.commit()

    # Before v2 knowledge: still v1
    as_of_before_v2 = point_in_time.holdings_as_of(conn, 1, datetime(2024, 5, 15, tzinfo=UTC))
    assert len(as_of_before_v2) == 1
    assert int(as_of_before_v2[0]["shares"]) == 100
    assert int(as_of_before_v2[0]["filing_id"]) == 10

    # After v2 knowledge: v2, and v1 retained with superseded_at
    as_of_after = point_in_time.holdings_as_of(conn, 1, datetime(2024, 6, 15, tzinfo=UTC))
    assert len(as_of_after) == 1
    assert int(as_of_after[0]["shares"]) == 250
    assert int(as_of_after[0]["filing_id"]) == 11

    retained = conn.execute(
        "SELECT holding_id, superseded_at FROM holdings WHERE filing_id = 10"
    ).fetchall()
    assert retained
    assert all(row["superseded_at"] is not None for row in retained)

    # No look-ahead: as_of before v2 must not return v2
    assert all(int(row["filing_id"]) != 11 for row in as_of_before_v2)


def test_holdings_as_of_subsecond_knowledge_cutoff(tmp_path):
    """#1994: as_of must compare instants; knowledge at .500000Z is not known at .100000Z."""
    conn = _connect(tmp_path)
    conn.execute(
        "INSERT INTO filings(filing_id, manager_id, type, period_end, filed_date, source, raw_key) "
        "VALUES (50, 1, '13F-HR', '2026-03-31', '2026-05-01', 'us', 'acc-subsec')"
    )
    rows = [
        {"cusip": "594918104", "nameOfIssuer": "MICROSOFT", "sshPrnamt": 10, "value": 50},
    ]
    ingest_flow._replace_holdings_rows(
        conn,
        filing_id=50,
        manager_id=1,
        identifier="0000789019",
        external_id="acc-subsec",
        filed_date="2026-05-01",
        parsed_rows=rows,
        jurisdiction="us",
    )
    _stamp_filing_knowledge(conn, filing_id=50, knowledge_time=_SUBSECOND_KNOWLEDGE_TIME)
    _assert_holdings_as_of_subsecond_knowledge_cutoff(conn)


def test_deliberate_break_truncating_as_of_literal_breaks_subsecond_exact_cutoff(
    tmp_path, monkeypatch
):
    """#1994 deliberate break: second-resolution cutoffs hide holdings known within the same second."""

    def truncate_as_of_literal(as_of: datetime) -> str:
        return as_of.astimezone(UTC).replace(microsecond=0).isoformat().replace("+00:00", "Z")

    monkeypatch.setattr(point_in_time, "_as_of_literal", truncate_as_of_literal)

    conn = _connect(tmp_path)
    conn.execute(
        "INSERT INTO filings(filing_id, manager_id, type, period_end, filed_date, source, raw_key) "
        "VALUES (53, 1, '13F-HR', '2026-03-31', '2026-05-01', 'us', 'acc-break-subsec')"
    )
    conn.execute(
        "INSERT INTO holdings(filing_id, cusip, name_of_issuer, shares, value_usd, "
        "content_hash, knowledge_time, version) "
        f"VALUES (53, '594918104', 'MICROSOFT', 10, 50.0, 'hash', "
        f"'{_SUBSECOND_KNOWLEDGE_TIME}', 1)"
    )
    conn.commit()

    with pytest.raises(AssertionError):
        _assert_holdings_as_of_subsecond_knowledge_cutoff(conn, filing_id=53)


def test_holdings_as_of_offset_timezone_knowledge_matches_visibility_sql(tmp_path):
    """#1994: 12:00+02:00 is the same instant as 10:00Z and must be visible at 10:30Z."""
    conn = _connect(tmp_path)
    conn.execute(
        "INSERT INTO filings(filing_id, manager_id, type, period_end, filed_date, source, raw_key) "
        "VALUES (51, 1, '13F-HR', '2026-03-31', '2026-05-01', 'us', 'acc-tz')"
    )
    conn.execute(
        "INSERT INTO holdings(filing_id, cusip, name_of_issuer, shares, value_usd, "
        "content_hash, knowledge_time, version) "
        "VALUES (51, '594918104', 'MICROSOFT', 10, 50.0, 'hash', '2026-05-01T12:00:00+02:00', 1)"
    )
    conn.commit()

    cutoff = datetime(2026, 5, 1, 10, 30, 0, tzinfo=UTC)
    rows = point_in_time.holdings_as_of(conn, 1, cutoff)
    assert len(rows) == 1
    assert int(rows[0]["holding_id"]) == 1

    predicate, params = point_in_time.holdings_visibility_sql(conn, cutoff)
    vis_ids = {
        int(row[0])
        for row in conn.execute(
            f"SELECT h.holding_id FROM holdings h WHERE h.filing_id = 51 AND {predicate}",
            params,
        ).fetchall()
    }
    assert vis_ids == {int(rows[0]["holding_id"])}


def test_holdings_as_of_superseded_at_subsecond_boundary(tmp_path):
    """#1994: superseded_at uses the same instant boundary as holdings_visibility_sql."""
    conn = _connect(tmp_path)
    conn.execute(
        "INSERT INTO filings(filing_id, manager_id, type, period_end, filed_date, source, raw_key) "
        "VALUES (52, 1, '13F-HR', '2026-03-31', '2026-05-01', 'us', 'acc-super')"
    )
    conn.execute(
        "INSERT INTO holdings(holding_id, filing_id, cusip, name_of_issuer, shares, value_usd, "
        "content_hash, knowledge_time, superseded_at, version) VALUES "
        "(2, 52, '594918104', 'MICROSOFT', 10, 50.0, 'hash', "
        "'2026-05-01T09:00:00Z', '2026-05-01T10:30:00.500000Z', 1)"
    )
    conn.commit()

    before_supersede = datetime(2026, 5, 1, 10, 30, 0, 100_000, tzinfo=UTC)
    at_supersede = datetime(2026, 5, 1, 10, 30, 0, 500_000, tzinfo=UTC)

    assert point_in_time.holdings_as_of(conn, 1, before_supersede)
    assert point_in_time.holdings_as_of(conn, 1, at_supersede) == []


def test_holdings_as_of_and_visibility_sql_agree_on_equivalent_instant_forms(tmp_path):
    """#1994: Z, +00:00, and offset offsets must yield identical visibility for both temporal columns."""
    conn = _connect(tmp_path)
    conn.execute(
        "INSERT INTO filings(filing_id, manager_id, type, period_end, filed_date, source, raw_key) "
        "VALUES (60, 1, '13F-HR', '2026-03-31', '2026-05-01', 'us', 'acc-eq')"
    )
    conn.commit()
    _assert_equivalent_instant_forms_agree(conn, manager_id=1, filing_id=60)


def test_identical_reingest_is_noop(tmp_path):
    conn = _connect(tmp_path)
    conn.execute(
        "INSERT INTO filings(filing_id, manager_id, type, period_end, filed_date, source, raw_key) "
        "VALUES (20, 1, '13F-HR', '2024-06-30', '2024-08-01', 'us', 'acc-same')"
    )
    rows = [
        {"cusip": "594918104", "nameOfIssuer": "MICROSOFT", "sshPrnamt": 10, "value": 50},
    ]
    first = ingest_flow._replace_holdings_rows(
        conn,
        filing_id=20,
        manager_id=1,
        identifier="0000789019",
        external_id="acc-same",
        filed_date="2024-08-01",
        parsed_rows=rows,
        jurisdiction="us",
    )
    second = ingest_flow._replace_holdings_rows(
        conn,
        filing_id=20,
        manager_id=1,
        identifier="0000789019",
        external_id="acc-same",
        filed_date="2024-08-01",
        parsed_rows=rows,
        jurisdiction="us",
    )
    assert first == 1
    assert second == 0
    conn.execute("UPDATE holdings SET superseded_at = '2024-09-01T00:00:00Z' WHERE filing_id = 20")
    conn.commit()
    third = ingest_flow._replace_holdings_rows(
        conn,
        filing_id=20,
        manager_id=1,
        identifier="0000789019",
        external_id="acc-same",
        filed_date="2024-08-01",
        parsed_rows=rows,
        jurisdiction="us",
    )
    assert third == 0
    versions = conn.execute(
        "SELECT COUNT(*), MAX(version) FROM holdings WHERE filing_id = 20"
    ).fetchone()
    assert int(versions[0]) == 1
    assert int(versions[1]) == 1


def test_identical_reingest_restores_new_holdings_baseline(tmp_path):
    """Identical _replace_holdings_rows re-ingest repairs a superseded NEW HOLDINGS baseline."""
    import json

    conn = sqlite3.connect(tmp_path / "nh_identical.db")
    conn.row_factory = sqlite3.Row
    conn.executescript("""
        CREATE TABLE managers (manager_id INTEGER PRIMARY KEY, name TEXT);
        CREATE TABLE filings (
            filing_id INTEGER PRIMARY KEY,
            manager_id INTEGER NOT NULL,
            type TEXT NOT NULL,
            period_end TEXT,
            filed_date TEXT,
            source TEXT NOT NULL,
            raw_key TEXT,
            amendment_type TEXT,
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
        INSERT INTO managers(manager_id, name) VALUES (1, 'Test Manager');
    """)
    baseline_rows = [
        {"cusip": "111111111", "nameOfIssuer": "Base", "sshPrnamt": 100, "value": 1000},
    ]
    nh_rows = [
        {"cusip": "222222222", "nameOfIssuer": "New", "sshPrnamt": 50, "value": 500},
    ]
    baseline_digest = ingest_flow._holdings_content_hash(baseline_rows)
    nh_digest = ingest_flow._holdings_content_hash(nh_rows)
    nh_payload = json.dumps({"amendment_type": "NEW HOLDINGS"})
    conn.executemany(
        "INSERT INTO filings(filing_id, manager_id, type, period_end, filed_date, source, raw_key, "
        "amendment_type, parsed_payload) VALUES (?, 1, ?, '2024-03-31', ?, 'us', ?, ?, ?)",
        [
            (2, "13F-HR", "2024-05-01", "acc-q1", None, "{}"),
            (3, "13F-HR/A", "2024-05-10", "acc-nh", "NEW HOLDINGS", nh_payload),
        ],
    )
    conn.executemany(
        "INSERT INTO holdings(filing_id, cusip, name_of_issuer, shares, value_usd, content_hash, "
        "knowledge_time, superseded_at, version) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1)",
        [
            (
                2,
                "111111111",
                "Base",
                100,
                1000.0,
                baseline_digest,
                "2024-05-01T12:00:00Z",
                "2024-05-10T12:00:00Z",
            ),
            (3, "222222222", "New", 50, 500.0, nh_digest, "2024-05-10T12:00:00Z", None),
        ],
    )
    conn.commit()

    replayed = ingest_flow._replace_holdings_rows(
        conn,
        filing_id=3,
        manager_id=1,
        identifier="0000789019",
        external_id="acc-nh",
        filed_date="2024-05-10",
        parsed_rows=nh_rows,
        jurisdiction="us",
    )
    assert replayed == 0
    restored = conn.execute(
        "SELECT COUNT(*) FROM holdings WHERE filing_id = 2 AND superseded_at IS NULL"
    ).fetchone()[0]
    assert int(restored) == 1
    conn.close()


def test_changed_reingest_restores_new_holdings_baseline(tmp_path):
    """Changed _replace_holdings_rows re-ingest repairs a superseded NEW HOLDINGS baseline."""
    import json

    conn = sqlite3.connect(tmp_path / "nh_changed.db")
    conn.row_factory = sqlite3.Row
    conn.executescript("""
        CREATE TABLE managers (manager_id INTEGER PRIMARY KEY, name TEXT);
        CREATE TABLE filings (
            filing_id INTEGER PRIMARY KEY,
            manager_id INTEGER NOT NULL,
            type TEXT NOT NULL,
            period_end TEXT,
            filed_date TEXT,
            source TEXT NOT NULL,
            raw_key TEXT,
            amendment_type TEXT,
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
        INSERT INTO managers(manager_id, name) VALUES (1, 'Test Manager');
    """)
    baseline_rows = [
        {"cusip": "111111111", "nameOfIssuer": "Base", "sshPrnamt": 100, "value": 1000},
    ]
    nh_rows = [
        {"cusip": "222222222", "nameOfIssuer": "New", "sshPrnamt": 50, "value": 500},
    ]
    changed_nh_rows = [dict(nh_rows[0])]
    changed_nh_rows[0]["sshPrnamt"] = 51
    baseline_digest = ingest_flow._holdings_content_hash(baseline_rows)
    nh_digest = ingest_flow._holdings_content_hash(nh_rows)
    nh_payload = json.dumps({"amendment_type": "NEW HOLDINGS"})
    conn.executemany(
        "INSERT INTO filings(filing_id, manager_id, type, period_end, filed_date, source, raw_key, "
        "amendment_type, parsed_payload) VALUES (?, 1, ?, '2024-03-31', ?, 'us', ?, ?, ?)",
        [
            (2, "13F-HR", "2024-05-01", "acc-q1", None, "{}"),
            (3, "13F-HR/A", "2024-05-10", "acc-nh", "NEW HOLDINGS", nh_payload),
        ],
    )
    conn.executemany(
        "INSERT INTO holdings(filing_id, cusip, name_of_issuer, shares, value_usd, content_hash, "
        "knowledge_time, superseded_at, version) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1)",
        [
            (
                2,
                "111111111",
                "Base",
                100,
                1000.0,
                baseline_digest,
                "2024-05-01T12:00:00Z",
                "2024-05-10T12:00:00Z",
            ),
            (3, "222222222", "New", 50, 500.0, nh_digest, "2024-05-10T12:00:00Z", None),
        ],
    )
    conn.commit()

    inserted = ingest_flow._replace_holdings_rows(
        conn,
        filing_id=3,
        manager_id=1,
        identifier="0000789019",
        external_id="acc-nh",
        filed_date="2024-05-10",
        parsed_rows=changed_nh_rows,
        jurisdiction="us",
    )
    assert inserted == 1
    restored = conn.execute(
        "SELECT COUNT(*) FROM holdings WHERE filing_id = 2 AND superseded_at IS NULL"
    ).fetchone()[0]
    assert int(restored) == 1
    shares = conn.execute(
        "SELECT shares FROM holdings WHERE filing_id = 3 AND superseded_at IS NULL"
    ).fetchone()[0]
    assert int(shares) == 51
    version = conn.execute(
        "SELECT MAX(version) FROM holdings WHERE filing_id = 3 AND superseded_at IS NULL"
    ).fetchone()[0]
    assert int(version) == 2
    conn.close()


def test_current_holdings_helper_hides_superseded(tmp_path):
    conn = _connect(tmp_path)
    conn.execute(
        "INSERT INTO filings(filing_id, manager_id, type, period_end, filed_date, source, raw_key) "
        "VALUES (30, 1, '13F-HR', '2024-09-30', '2024-11-01', 'us', 'acc-cur')"
    )
    rows_v1 = [
        {"cusip": "023135106", "nameOfIssuer": "AMAZON", "sshPrnamt": 1, "value": 10},
    ]
    rows_v2 = [
        {"cusip": "023135106", "nameOfIssuer": "AMAZON", "sshPrnamt": 9, "value": 90},
    ]
    ingest_flow._replace_holdings_rows(
        conn,
        filing_id=30,
        manager_id=1,
        identifier="0001018724",
        external_id="acc-cur",
        filed_date="2024-11-01",
        parsed_rows=rows_v1,
        jurisdiction="us",
    )
    ingest_flow._replace_holdings_rows(
        conn,
        filing_id=30,
        manager_id=1,
        identifier="0001018724",
        external_id="acc-cur",
        filed_date="2024-11-01",
        parsed_rows=rows_v2,
        jurisdiction="us",
    )
    current = point_in_time.current_holdings(conn, filing_id=30)
    assert len(current) == 1
    assert int(current[0]["shares"]) == 9
    total = conn.execute("SELECT COUNT(*) FROM holdings WHERE filing_id = 30").fetchone()[0]
    assert int(total) == 2


def test_deliberate_break_mutate_breaks_as_of(tmp_path):
    """Reverting append-only to mutate makes the as-of/no-look-ahead test fail."""
    conn = _connect(tmp_path)
    conn.execute(
        "INSERT INTO filings(filing_id, manager_id, type, period_end, filed_date, source, raw_key) "
        "VALUES (40, 1, '13F-HR', '2024-12-31', '2025-02-01', 'us', 'acc-break')"
    )
    v1 = [{"cusip": "A", "nameOfIssuer": "A", "sshPrnamt": 1, "value": 1}]
    v2 = [{"cusip": "A", "nameOfIssuer": "A", "sshPrnamt": 2, "value": 2}]
    ingest_flow._replace_holdings_rows(
        conn,
        filing_id=40,
        manager_id=1,
        identifier="1",
        external_id="acc-break",
        filed_date="2025-02-01",
        parsed_rows=v1,
        jurisdiction="us",
    )
    conn.execute(
        "UPDATE holdings SET knowledge_time = ? WHERE filing_id = 40",
        ("2025-02-01T00:00:00Z",),
    )

    # Deliberate break: mutate/delete instead of append
    ingest_flow._delete_holdings_rows(conn, filing_id=40)
    ingest_flow._insert_holdings_rows(
        conn,
        filing_id=40,
        manager_id=1,
        identifier="1",
        external_id="acc-break",
        filed_date="2025-02-01",
        parsed_rows=v2,
        jurisdiction="us",
        knowledge_time="2025-03-01T00:00:00Z",
        version=2,
    )
    conn.commit()

    before = point_in_time.holdings_as_of(conn, 1, datetime(2025, 2, 15, tzinfo=UTC))
    # Under mutate semantics the historical v1 row is gone, so as-of cannot reconstruct it.
    assert before == [] or all(int(row["shares"]) != 1 for row in before)


def test_same_day_amendment_respects_knowledge_cutoff(same_day_amendment_db):
    """Same-day amendment authority must not depend on insertion order."""
    conn = same_day_amendment_db
    before = point_in_time.holdings_as_of(conn, 1, datetime(2024, 6, 1, 11, 59, 59, tzinfo=UTC))
    assert {row["cusip"] for row in before} == {"PRIOR", "ORIGINAL"}
    after = point_in_time.holdings_as_of(conn, 1, datetime(2024, 6, 1, 12, tzinfo=UTC))
    assert {row["cusip"] for row in after} == {"PRIOR", "AMENDED"}
    assert {row["filing_id"] for row in after} == {1, 3}


def test_same_day_amendment_normalizes_filing_type(same_day_amendment_db):
    conn = same_day_amendment_db
    conn.execute("UPDATE filings SET type = ' 13f-hr/a ' WHERE filing_id = 1")
    rows = point_in_time.holdings_as_of(conn, 1, datetime(2024, 6, 2, tzinfo=UTC))
    assert {row["cusip"] for row in rows} == {"PRIOR", "AMENDED"}


def test_same_day_authority_without_type_column_retains_id_tie(same_day_amendment_db):
    conn = same_day_amendment_db
    conn.execute("ALTER TABLE filings DROP COLUMN type")
    rows = point_in_time.holdings_as_of(conn, 1, datetime(2024, 6, 2, tzinfo=UTC))
    assert {row["cusip"] for row in rows} == {"PRIOR", "ORIGINAL"}


def test_same_day_authority_with_equal_type_retains_id_tie(same_day_amendment_db):
    conn = same_day_amendment_db
    conn.execute("UPDATE filings SET type = '13F-HR/A' WHERE filing_id = 2")
    rows = point_in_time.holdings_as_of(conn, 1, datetime(2024, 6, 2, tzinfo=UTC))
    assert {row["cusip"] for row in rows} == {"PRIOR", "ORIGINAL"}


def test_later_filed_original_outranks_earlier_amendment(same_day_amendment_db):
    conn = same_day_amendment_db
    conn.execute("UPDATE filings SET filed_date = '2024-05-16' WHERE filing_id = 2")
    rows = point_in_time.holdings_as_of(conn, 1, datetime(2024, 6, 2, tzinfo=UTC))
    assert {row["cusip"] for row in rows} == {"PRIOR", "ORIGINAL"}


def _stamp_filing_knowledge(
    conn: sqlite3.Connection, *, filing_id: int, knowledge_time: str
) -> None:
    conn.execute(
        "UPDATE holdings SET knowledge_time = ? WHERE filing_id = ?",
        (knowledge_time, filing_id),
    )
    conn.commit()


def _seed_original_amendment_period(conn: sqlite3.Connection) -> tuple[list[dict], list[dict]]:
    conn.execute(
        "INSERT INTO filings(filing_id, manager_id, type, period_end, filed_date, source, raw_key) "
        "VALUES (10, 1, '13F-HR', '2024-03-31', '2024-05-15', 'us', 'acc-orig')"
    )
    conn.execute(
        "INSERT INTO filings(filing_id, manager_id, type, period_end, filed_date, source, raw_key) "
        "VALUES (11, 1, '13F-HR/A', '2024-03-31', '2024-05-15', 'us', 'acc-amend')"
    )
    original_rows = [
        {"cusip": "037833100", "nameOfIssuer": "APPLE INC", "sshPrnamt": 100, "value": 1000},
    ]
    amendment_rows = [
        {"cusip": "037833100", "nameOfIssuer": "APPLE INC", "sshPrnamt": 250, "value": 2500},
    ]
    return original_rows, amendment_rows


@pytest.mark.parametrize("writer", ["ingest", "edgar"])
def test_metadata_only_amendment_does_not_suppress_original_holdings(tmp_path, writer):
    conn = _connect(tmp_path)
    original_rows, amendment_rows = _seed_original_amendment_period(conn)

    def write(filing_id, rows):
        if writer == "ingest":
            ingest_flow._replace_holdings_rows(
                conn,
                filing_id=filing_id,
                manager_id=1,
                identifier="0000320193",
                external_id=f"acc-{filing_id}",
                filed_date="2024-05-15",
                parsed_rows=rows,
                jurisdiction="us",
            )
        else:
            edgar_flow._replace_holdings_for_filing(
                conn,
                filing_id=filing_id,
                rows=rows,
                manager_id=1,
                cik="0000320193",
                accession=f"acc-{filing_id}",
                filed_date="2024-05-15",
            )

    try:
        # The higher-ranked amendment exists only as metadata, without holdings.
        write(10, original_rows)
        current = point_in_time.current_holdings(conn, manager_id=1)
        assert [(row["filing_id"], int(row["shares"])) for row in current] == [(10, 100)]
        known_at = datetime(2024, 5, 16, tzinfo=UTC)
        _stamp_filing_knowledge(conn, filing_id=10, knowledge_time="2024-05-15T12:00:00Z")
        assert [row["filing_id"] for row in point_in_time.holdings_as_of(conn, 1, known_at)] == [10]

        # Empty parser output is metadata-only, not a replacement portfolio.
        write(11, [])
        current = point_in_time.current_holdings(conn, manager_id=1)
        assert [(row["filing_id"], int(row["shares"])) for row in current] == [(10, 100)]
        write(10, [])
        current = point_in_time.current_holdings(conn, manager_id=1)
        assert [(row["filing_id"], int(row["shares"])) for row in current] == [(10, 100)]

        # Once the amendment's holdings arrive it must still win the same-day tie.
        write(11, amendment_rows)
        current = point_in_time.current_holdings(conn, manager_id=1)
        assert [(row["filing_id"], int(row["shares"])) for row in current] == [(11, 250)]
    finally:
        conn.close()


def test_original_replay_after_amendment_keeps_amendment_current(tmp_path):
    conn = _connect(tmp_path)
    original_rows, amendment_rows = _seed_original_amendment_period(conn)
    ingest_flow._replace_holdings_rows(
        conn,
        filing_id=10,
        manager_id=1,
        identifier="0000320193",
        external_id="acc-orig",
        filed_date="2024-05-15",
        parsed_rows=original_rows,
        jurisdiction="us",
    )
    ingest_flow._replace_holdings_rows(
        conn,
        filing_id=11,
        manager_id=1,
        identifier="0000320193",
        external_id="acc-amend",
        filed_date="2024-05-15",
        parsed_rows=amendment_rows,
        jurisdiction="us",
    )
    t_original = "2024-05-15T12:00:00Z"
    t_amendment = "2024-06-01T12:00:00Z"
    _stamp_filing_knowledge(conn, filing_id=10, knowledge_time=t_original)
    _stamp_filing_knowledge(conn, filing_id=11, knowledge_time=t_amendment)
    conn.execute(
        "UPDATE holdings SET superseded_at = ? WHERE filing_id = 10 AND superseded_at IS NOT NULL",
        (t_amendment,),
    )
    conn.commit()
    counts_before = conn.execute("SELECT COUNT(*) FROM holdings WHERE filing_id = 10").fetchone()[0]
    replayed = ingest_flow._replace_holdings_rows(
        conn,
        filing_id=10,
        manager_id=1,
        identifier="0000320193",
        external_id="acc-orig",
        filed_date="2024-05-15",
        parsed_rows=original_rows,
        jurisdiction="us",
    )
    assert replayed == 0
    counts_after = conn.execute("SELECT COUNT(*) FROM holdings WHERE filing_id = 10").fetchone()[0]
    assert int(counts_before) == int(counts_after)

    current = point_in_time.current_holdings(conn, manager_id=1)
    period_rows = [row for row in current if row["cusip"] == "037833100"]
    assert len(period_rows) == 1
    assert int(period_rows[0]["shares"]) == 250
    assert int(period_rows[0]["filing_id"]) == 11

    pre_amend = point_in_time.holdings_as_of(conn, 1, datetime(2024, 5, 16, tzinfo=UTC))
    assert len(pre_amend) == 1
    assert int(pre_amend[0]["shares"]) == 100
    post_amend = point_in_time.holdings_as_of(conn, 1, datetime(2024, 6, 2, tzinfo=UTC))
    assert len(post_amend) == 1
    assert int(post_amend[0]["shares"]) == 250


def test_reverse_order_ingestion_preserves_authority(tmp_path):
    conn = _connect(tmp_path)
    original_rows, amendment_rows = _seed_original_amendment_period(conn)
    ingest_flow._replace_holdings_rows(
        conn,
        filing_id=11,
        manager_id=1,
        identifier="0000320193",
        external_id="acc-amend",
        filed_date="2024-05-15",
        parsed_rows=amendment_rows,
        jurisdiction="us",
    )
    ingest_flow._replace_holdings_rows(
        conn,
        filing_id=10,
        manager_id=1,
        identifier="0000320193",
        external_id="acc-orig",
        filed_date="2024-05-15",
        parsed_rows=original_rows,
        jurisdiction="us",
    )

    current = point_in_time.current_holdings(conn, manager_id=1)
    period_rows = [row for row in current if row["cusip"] == "037833100"]
    assert len(period_rows) == 1
    assert int(period_rows[0]["shares"]) == 250
    assert int(period_rows[0]["filing_id"]) == 11


def _postgres_disposable_conn():
    """Fresh public schema on the disposable Postgres test database."""
    url = os.environ.get("MGRDB_PG_TEST_URL")
    if not url:
        pytest.skip("MGRDB_PG_TEST_URL not set")
    psycopg = pytest.importorskip("psycopg")
    from tests.test_chain_postgres_integration import _apply_schema_sql, _reset_public_schema

    conn = psycopg.connect(url, autocommit=False)
    _reset_public_schema(conn)
    _apply_schema_sql(conn)
    return conn


@pytest.mark.skipif(
    not os.environ.get("MGRDB_PG_TEST_URL"),
    reason="MGRDB_PG_TEST_URL not set",
)
def test_holdings_as_of_instant_precision_postgres():
    """#1994: subsecond and equivalent-instant parity on Postgres (disposable DB)."""
    conn = _postgres_disposable_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO managers(name, cik) VALUES (%s, %s) RETURNING manager_id",
                ("Precision", "0000000099"),
            )
            manager_id = int(cur.fetchone()[0])
            cur.execute(
                "INSERT INTO filings(filing_id, manager_id, type, period_end, filed_date, source, raw_key) "
                "VALUES (50, %s, '13F-HR', '2026-03-31', '2026-05-01', 'us', 'acc-subsec-pg')",
                (manager_id,),
            )
            cur.execute(
                "INSERT INTO holdings(filing_id, cusip, name_of_issuer, shares, value_usd, "
                "content_hash, knowledge_time, version) "
                "VALUES (50, '594918104', 'MICROSOFT', 10, 50.0, 'hash', %s, 1)",
                (_SUBSECOND_KNOWLEDGE_TIME,),
            )
            cur.execute(
                "INSERT INTO filings(filing_id, manager_id, type, period_end, filed_date, source, raw_key) "
                "VALUES (60, %s, '13F-HR', '2026-03-31', '2026-05-01', 'us', 'acc-eq-pg')",
                (manager_id,),
            )
        conn.commit()
        _assert_holdings_as_of_subsecond_knowledge_cutoff(conn, manager_id=manager_id)
        _assert_equivalent_instant_forms_agree(conn, manager_id=manager_id, filing_id=60)
    finally:
        conn.close()


@pytest.mark.skipif(
    not os.environ.get("MGRDB_PG_TEST_URL"),
    reason="MGRDB_PG_TEST_URL not set",
)
def test_original_replay_after_amendment_postgres():
    from tests.test_chain_postgres_integration import _apply_schema_sql, _reset_public_schema

    psycopg = pytest.importorskip("psycopg")

    with psycopg.connect(os.environ["MGRDB_PG_TEST_URL"], autocommit=False) as conn:
        _reset_public_schema(conn)
        _apply_schema_sql(conn)

        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO managers(name, cik) VALUES (%s, %s) RETURNING manager_id",
                ("Test", "0000000001"),
            )
            manager_id = int(cur.fetchone()[0])
            cur.execute(
                "INSERT INTO filings(filing_id, manager_id, type, period_end, filed_date, source, raw_key) "
                "VALUES (10, %s, '13F-HR', '2024-03-31', '2024-05-15', 'us', 'acc-orig')",
                (manager_id,),
            )
            cur.execute(
                "INSERT INTO filings(filing_id, manager_id, type, period_end, filed_date, source, raw_key) "
                "VALUES (11, %s, '13F-HR/A', '2024-03-31', '2024-05-15', 'us', 'acc-amend')",
                (manager_id,),
            )
        conn.commit()

        original_rows = [
            {"cusip": "037833100", "nameOfIssuer": "APPLE INC", "sshPrnamt": 100, "value": 1000},
        ]
        amendment_rows = [
            {"cusip": "037833100", "nameOfIssuer": "APPLE INC", "sshPrnamt": 250, "value": 2500},
        ]
        ingest_flow._replace_holdings_rows(
            conn,
            filing_id=10,
            manager_id=manager_id,
            identifier="0000320193",
            external_id="acc-orig",
            filed_date="2024-05-15",
            parsed_rows=original_rows,
            jurisdiction="us",
        )
        ingest_flow._replace_holdings_rows(
            conn,
            filing_id=11,
            manager_id=manager_id,
            identifier="0000320193",
            external_id="acc-amend",
            filed_date="2024-05-15",
            parsed_rows=amendment_rows,
            jurisdiction="us",
        )
        before = conn.execute(
            "SELECT COUNT(*) FROM holdings WHERE filing_id = %s", (10,)
        ).fetchone()[0]
        ingest_flow._replace_holdings_rows(
            conn,
            filing_id=10,
            manager_id=manager_id,
            identifier="0000320193",
            external_id="acc-orig",
            filed_date="2024-05-15",
            parsed_rows=original_rows,
            jurisdiction="us",
        )
        after = conn.execute(
            "SELECT COUNT(*) FROM holdings WHERE filing_id = %s", (10,)
        ).fetchone()[0]
        assert int(before) == int(after)

        current = point_in_time.current_holdings(conn, manager_id=manager_id)
        apple = [row for row in current if row.get("cusip") == "037833100"]
        assert len(apple) == 1
        assert int(apple[0]["shares"]) == 250
        assert int(apple[0]["filing_id"]) == 11


def test_backtest_late_amendment_invisible_at_adjacent_period_cutoff(tmp_path):
    from datetime import date

    from etl.backtest_flow import select_new_buys
    from tests.test_backtest_flow import _add_holding, _three_quarter_reentry_fixture

    conn = _three_quarter_reentry_fixture(tmp_path)
    _add_holding(conn, 12, "FUTURE000", "FUTURE", 99_000_000, "2024-12-01T12:00:00Z")
    conn.commit()
    selected = select_new_buys(conn, 1, date(2024, 11, 1), date(2024, 8, 1))
    assert [r["resolved_ticker"] for r in selected] == ["AAA"]


def test_superseded_correction_retains_stored_history():
    from datetime import datetime

    from etl.point_in_time import current_holdings_for_filing
    from tests.temporal_holdings_fixture import correction_db

    with correction_db() as conn:
        assert [r["shares"] for r in current_holdings_for_filing(conn, 20)] == [2000]
        assert [
            r["shares"]
            for r in current_holdings_for_filing(
                conn, 20, datetime.fromisoformat("2026-04-20T00:00:00+00:00")
            )
        ] == [1000, 300]
        assert conn.execute("SELECT COUNT(*) FROM holdings WHERE filing_id=20").fetchone()[0] == 3


@pytest.mark.parametrize(
    ("first", "second"),
    [
        ("2026-05-01T10:30:00.500000Z", "2026-05-01T10:30:00.500001Z"),
        ("2026-05-01T10:30:00.999999Z", "2026-05-01T10:30:01Z"),
    ],
    ids=["same-second", "across-second"],
)
def test_subsecond_microsecond_boundary_knowledge_inclusion_exclusion(tmp_path, first, second):
    """#1994: SQLite distinguishes adjacent instants on both holdings query paths."""
    conn = _connect(tmp_path)
    conn.execute(
        "INSERT INTO filings(filing_id, manager_id, type, period_end, filed_date, source, raw_key) "
        "VALUES (70, 1, '13F-HR', '2026-03-31', '2026-05-01', 'us', 'acc-micro')"
    )
    conn.executemany(
        "INSERT INTO holdings(holding_id, filing_id, cusip, name_of_issuer, shares, value_usd, "
        "content_hash, knowledge_time, superseded_at, version) "
        "VALUES (?, 70, ?, 'ISSUER', 10, 50.0, ?, ?, ?, 1)",
        [
            (701, "594918104", "hash-k-first", first, None),
            (702, "037833100", "hash-k-second", second, None),
            (703, "88160R101", "hash-s-first", "2026-05-01T09:00:00Z", first),
            (704, "02079K305", "hash-s-second", "2026-05-01T09:00:00Z", second),
        ],
    )
    conn.commit()

    first_cutoff = datetime.fromisoformat(first)
    second_cutoff = datetime.fromisoformat(second)
    for cutoff, expected in (
        (first_cutoff - timedelta(microseconds=1), {703, 704}),
        (first_cutoff, {701, 704}),
        (second_cutoff, {701, 702}),
    ):
        ids, _ = _holding_ids_as_of_vs_visibility_sql(
            conn, manager_id=1, filing_id=70, cutoff=cutoff
        )
        assert ids == expected


def test_is_new_holdings_amendment_logs_malformed_payloads_quiet_on_absent(caplog):
    """Malformed UTF-8/JSON parsed_payload logs a warning without leaking payload text; absent metadata is quiet."""
    import logging

    with caplog.at_level(logging.WARNING, logger="etl.point_in_time"):
        assert point_in_time.is_new_holdings_amendment("13F-HR/A", None, None) is False
        assert point_in_time.is_new_holdings_amendment("13F-HR/A", None, "") is False
        assert point_in_time.is_new_holdings_amendment("13F-HR/A", None, "[]") is False
        assert (
            point_in_time.is_new_holdings_amendment("13F-HR/A", None, '{"raw_key": "k"}') is False
        )
        assert caplog.records == []

        bad_utf8 = b"\xff\xfeSECRET_UTF8_TOKEN"
        assert point_in_time.is_new_holdings_amendment("13F-HR/A", None, bad_utf8) is False
        assert len(caplog.records) == 1
        assert "non-UTF-8" in caplog.records[0].message
        assert "SECRET_UTF8_TOKEN" not in caplog.records[0].message

        caplog.clear()
        bad_json = '{"amendment_type": "NEW HOLDINGS", "leak": "SECRET_JSON_TOKEN"'
        assert point_in_time.is_new_holdings_amendment("13F-HR/A", None, bad_json) is False
        assert len(caplog.records) == 1
        assert "JSON" in caplog.records[0].message
        assert "SECRET_JSON_TOKEN" not in caplog.records[0].message


def test_holdings_as_of_preserves_baseline_with_new_holdings_amendment(tmp_path):
    """#2100: holdings_as_of returns baseline plus known NEW HOLDINGS additions and respects restatements."""
    conn = _connect(tmp_path)
    conn.execute("ALTER TABLE filings ADD COLUMN parsed_payload TEXT")
    conn.executemany(
        "INSERT INTO filings(filing_id, manager_id, type, period_end, filed_date, source, raw_key, parsed_payload) "
        "VALUES (?, 1, ?, '2024-03-31', ?, 'us', ?, ?)",
        [
            (10, "13F-HR", "2024-05-01", "acc-base", None),
            (
                11,
                "13F-HR/A",
                "2024-05-10",
                "acc-add-1",
                '{"amendment_type": "NEW HOLDINGS"}',
            ),
            (
                12,
                "13F-HR/A",
                "2024-05-20",
                "acc-add-2",
                '{"amendment_type": "NEW HOLDINGS"}',
            ),
            (
                13,
                "13F-HR/A",
                "2024-05-25",
                "acc-restate",
                '{"amendment_type": "RESTATEMENT"}',
            ),
            (
                14,
                "13F-HR/A",
                "2024-05-30",
                "acc-add-3",
                '{"amendment_type": "NEW HOLDINGS"}',
            ),
        ],
    )
    conn.executemany(
        "INSERT INTO holdings(filing_id, cusip, name_of_issuer, shares, value_usd, "
        "content_hash, knowledge_time, superseded_at, version) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1)",
        [
            (10, "BASE00001", "Base A", 100, 1000.0, "h-a", "2024-05-01T12:00:00Z", None),
            (
                10,
                "SUP000001",
                "Superseded S",
                50,
                500.0,
                "h-s",
                "2024-05-01T12:00:00Z",
                "2024-05-08T00:00:00Z",
            ),
            (11, "ADD000001", "Added B", 200, 2000.0, "h-b", "2024-05-10T12:00:00Z", None),
            (12, "ADD000002", "Future C", 300, 3000.0, "h-c", "2024-05-20T12:00:00Z", None),
            (13, "RST000001", "Restated R", 400, 4000.0, "h-r", "2024-05-25T12:00:00Z", None),
            (14, "ADD000003", "Post-Restate D", 500, 5000.0, "h-d", "2024-05-30T12:00:00Z", None),
        ],
    )
    conn.commit()

    # Before first addition: baseline rows (including not-yet-superseded row).
    before = point_in_time.holdings_as_of(conn, 1, datetime(2024, 5, 5, tzinfo=UTC))
    assert {row["cusip"] for row in before} == {"BASE00001", "SUP000001"}
    assert {int(row["filing_id"]) for row in before} == {10}

    # After first addition (and after supersession): baseline A + addition B; superseded S and future C excluded.
    after_add1 = point_in_time.holdings_as_of(conn, 1, datetime(2024, 5, 11, tzinfo=UTC))
    assert {row["cusip"] for row in after_add1} == {"BASE00001", "ADD000001"}
    assert {int(row["filing_id"]) for row in after_add1} == {10, 11}

    # After second addition: baseline A + additions B and C accumulate.
    after_add2 = point_in_time.holdings_as_of(conn, 1, datetime(2024, 5, 21, tzinfo=UTC))
    assert {row["cusip"] for row in after_add2} == {"BASE00001", "ADD000001", "ADD000002"}
    assert {int(row["filing_id"]) for row in after_add2} == {10, 11, 12}

    # After replacement restatement: omitted prior positions are removed.
    after_restate = point_in_time.holdings_as_of(conn, 1, datetime(2024, 5, 26, tzinfo=UTC))
    assert {row["cusip"] for row in after_restate} == {"RST000001"}
    assert {int(row["filing_id"]) for row in after_restate} == {13}

    # After post-restatement NEW HOLDINGS addition: merges with restatement 13, not original 10.
    after_add3 = point_in_time.holdings_as_of(conn, 1, datetime(2024, 5, 31, tzinfo=UTC))
    assert {row["cusip"] for row in after_add3} == {"RST000001", "ADD000003"}
    assert {int(row["filing_id"]) for row in after_add3} == {13, 14}


def test_holdings_as_of_amendment_type_column_precedence_and_empty_payload(tmp_path):
    """#2100: holdings_as_of honors filings.amendment_type over parsed_payload and handles column-only rows."""
    conn = _connect(tmp_path)
    conn.execute("ALTER TABLE filings ADD COLUMN amendment_type TEXT")
    conn.execute("ALTER TABLE filings ADD COLUMN parsed_payload TEXT")
    conn.executemany(
        "INSERT INTO filings(filing_id, manager_id, type, period_end, filed_date, source, raw_key, "
        "amendment_type, parsed_payload) VALUES (?, 1, ?, '2024-03-31', ?, 'us', ?, ?, ?)",
        [
            (10, "13F-HR", "2024-05-01", "acc-base", None, None),
            # Conflicting row: column says RESTATEMENT while payload says NEW HOLDINGS.
            (
                11,
                "13F-HR/A",
                "2024-05-05",
                "acc-conflict",
                "RESTATEMENT",
                '{"amendment_type": "NEW HOLDINGS"}',
            ),
            # Column-only row: column says NEW HOLDINGS with empty payload.
            (12, "13F-HR/A", "2024-05-10", "acc-col-only", "NEW HOLDINGS", None),
        ],
    )
    conn.executemany(
        "INSERT INTO holdings(filing_id, cusip, name_of_issuer, shares, value_usd, "
        "content_hash, knowledge_time, superseded_at, version) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, NULL, 1)",
        [
            (10, "BASE00001", "Base A", 100, 1000.0, "h-a", "2024-05-01T12:00:00Z"),
            (11, "RST000001", "Restated B", 200, 2000.0, "h-b", "2024-05-05T12:00:00Z"),
            (12, "ADD000001", "Added C", 300, 3000.0, "h-c", "2024-05-10T12:00:00Z"),
        ],
    )
    conn.commit()

    # Column RESTATEMENT overrides payload NEW HOLDINGS, replacing baseline 10.
    after_conflict = point_in_time.holdings_as_of(conn, 1, datetime(2024, 5, 6, tzinfo=UTC))
    assert {row["cusip"] for row in after_conflict} == {"RST000001"}
    assert {int(row["filing_id"]) for row in after_conflict} == {11}

    # Column-only NEW HOLDINGS with empty payload accumulates onto restatement 11.
    after_col_only = point_in_time.holdings_as_of(conn, 1, datetime(2024, 5, 11, tzinfo=UTC))
    assert {row["cusip"] for row in after_col_only} == {"RST000001", "ADD000001"}
    assert {int(row["filing_id"]) for row in after_col_only} == {11, 12}
