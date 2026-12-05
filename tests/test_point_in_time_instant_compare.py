"""Unit tests for etl.point_in_time instant comparison SQL (#1994 / #2007)."""

from __future__ import annotations

import sqlite3
from collections.abc import Generator
from datetime import UTC, datetime

import pytest

from etl import point_in_time


class _PostgresStub:
    """Minimal non-SQLite connection stub for placeholder selection."""

    def execute(self, *args, **kwargs):
        raise NotImplementedError


@pytest.fixture
def sqlite_conn(tmp_path) -> Generator[sqlite3.Connection]:
    conn = sqlite3.connect(tmp_path / "micros.db")
    conn.row_factory = sqlite3.Row
    yield conn
    conn.close()


def test_instant_compare_sqlite_uses_single_cutoff_micros_not_julianday(sqlite_conn):
    sql, marker = point_in_time._instant_compare_sql(
        sqlite_conn, "knowledge_time", "<=", table_alias="h"
    )
    assert marker == "?"
    assert "julianday" not in sql.lower()
    assert "strftime('%s'" in sql
    assert "AS cutoff" in sql
    assert sql.count("?") == 1
    assert "h.knowledge_time" in sql


def test_instant_compare_postgres_uses_native_timestamp_comparison():
    conn = _PostgresStub()
    sql, marker = point_in_time._instant_compare_sql(conn, "superseded_at", ">", table_alias="h")
    assert marker == "%s"
    assert sql == "h.superseded_at > %s"
    assert "julianday" not in sql.lower()


def test_sqlite_micros_expr_orders_adjacent_instants(sqlite_conn):
    """Adjacent UTC microseconds must compare correctly in the shared comparator."""
    micros = point_in_time._sqlite_instant_micros_expr("ts")
    cmp_sql = (
        f"SELECT ({micros.replace('ts', 'col.ts')}) <= "
        f"(SELECT {micros.replace('ts', 'cutoff.cutoff')} "
        f"FROM (SELECT ? AS cutoff) AS cutoff) AS ok "
        f"FROM (SELECT ? AS ts) AS col"
    )
    cases = (
        ("2026-05-01T10:30:00.500000Z", "2026-05-01T10:30:00.500000Z", 1),
        ("2026-05-01T10:30:00.500001Z", "2026-05-01T10:30:00.500000Z", 0),
        ("2026-05-01T10:30:00.999999Z", "2026-05-01T10:30:01Z", 1),
        ("2026-05-01T10:30:01Z", "2026-05-01T10:30:00.999999Z", 0),
    )
    for ts, cutoff, expected in cases:
        row = sqlite_conn.execute(cmp_sql, (cutoff, ts)).fetchone()
        assert int(row["ok"]) == expected, (ts, cutoff)


def test_sqlite_micros_expr_strict_superseded_at_boundary(sqlite_conn):
    """superseded_at > cutoff excludes rows at the exact supersede instant."""
    micros = point_in_time._sqlite_instant_micros_expr("ts")
    cmp_sql = (
        f"SELECT ({micros.replace('ts', 'col.ts')}) > "
        f"(SELECT {micros.replace('ts', 'cutoff.cutoff')} "
        f"FROM (SELECT ? AS cutoff) AS cutoff) AS ok "
        f"FROM (SELECT ? AS ts) AS col"
    )
    cases = (
        ("2026-05-01T10:30:00.500000Z", "2026-05-01T10:30:00.500000Z", 0),
        ("2026-05-01T10:30:00.500001Z", "2026-05-01T10:30:00.500000Z", 1),
        ("2026-05-01T10:30:00.100000Z", "2026-05-01T10:30:00.500000Z", 0),
    )
    for ts, cutoff, expected in cases:
        row = sqlite_conn.execute(cmp_sql, (cutoff, ts)).fetchone()
        assert int(row["ok"]) == expected, (ts, cutoff)


def test_as_of_literal_preserves_fractional_utc_suffixes():
    """#1994: cutoff serialization must not truncate knowledge_time fractions."""
    early = datetime(2026, 5, 1, 10, 30, 0, 100_000, tzinfo=UTC)
    exact = datetime(2026, 5, 1, 10, 30, 0, 500_000, tzinfo=UTC)
    assert point_in_time._as_of_literal(early) == "2026-05-01T10:30:00.100000Z"
    assert point_in_time._as_of_literal(exact) == "2026-05-01T10:30:00.500000Z"


def test_whole_second_as_of_literal_collapses_distinct_subsecond_cutoffs():
    """Truncating literals makes .100000Z and .500000Z indistinguishable as SQL bounds."""
    early = datetime(2026, 5, 1, 10, 30, 0, 100_000, tzinfo=UTC)
    exact = datetime(2026, 5, 1, 10, 30, 0, 500_000, tzinfo=UTC)

    def truncate_to_whole_seconds(as_of: datetime) -> str:
        return as_of.astimezone(UTC).replace(microsecond=0).isoformat().replace("+00:00", "Z")

    assert point_in_time._as_of_literal(early) != point_in_time._as_of_literal(exact)
    assert truncate_to_whole_seconds(early) == truncate_to_whole_seconds(exact)


@pytest.fixture
def bitemporal_sqlite_conn(tmp_path) -> Generator[sqlite3.Connection]:
    conn = sqlite3.connect(tmp_path / "visibility.db")
    conn.row_factory = sqlite3.Row
    conn.execute(
        "CREATE TABLE holdings (holding_id INTEGER PRIMARY KEY, knowledge_time TEXT, superseded_at TEXT)"
    )
    yield conn
    conn.close()


def test_holdings_visibility_sqlite_one_bound_cutoff_per_comparison(bitemporal_sqlite_conn):
    """Each instant comparison reuses a single bound cutoff placeholder."""
    cutoff = datetime(2026, 5, 1, 10, 30, 0, 500_000, tzinfo=UTC)
    predicate, params = point_in_time.holdings_visibility_sql(bitemporal_sqlite_conn, cutoff)
    assert predicate.count("?") == 2
    assert "julianday" not in predicate.lower()
    assert params == (
        point_in_time._as_of_literal(cutoff),
        point_in_time._as_of_literal(cutoff),
    )
