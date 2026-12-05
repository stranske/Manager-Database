"""Unit tests for etl.point_in_time instant comparison SQL (#1994 / #2007)."""

from __future__ import annotations

import sqlite3
from collections.abc import Generator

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
