"""Tests for #1470 short-interest context: stubbed, finite, and non-disruptive."""

from __future__ import annotations

import asyncio
import json
import sqlite3
import subprocess
import sys
from contextlib import closing
from pathlib import Path

import httpx
import pytest
from fastapi import FastAPI

from adapters.short_interest import (
    DEFAULT_FINRA_SHORT_INTEREST_URL,
    ShortInterestFetchError,
    normalize_short_interest_row,
    short_interest_url,
)
from api.signals import router
from etl import short_interest_flow


def _conn(path: str | Path = ":memory:") -> sqlite3.Connection:
    conn = sqlite3.connect(path)
    conn.executescript("""
        CREATE TABLE managers (manager_id INTEGER PRIMARY KEY, name TEXT);
        CREATE TABLE filings (filing_id INTEGER PRIMARY KEY, manager_id INTEGER, filed_date TEXT);
        CREATE TABLE holdings (filing_id INTEGER, cusip TEXT, resolved_ticker TEXT, superseded_at TEXT, knowledge_time TEXT);
        CREATE TABLE conviction_scores (score_id INTEGER PRIMARY KEY, manager_id INTEGER, filing_id INTEGER, cusip TEXT, conviction_pct REAL, name_of_issuer TEXT, value_usd REAL, portfolio_weight REAL);
        INSERT INTO managers VALUES (1, 'Alpha');
        INSERT INTO filings VALUES (10, 1, '2026-07-01');
        INSERT INTO holdings VALUES (10, '037833100', 'AAPL', NULL, '2026-07-01T00:00:00Z');
        INSERT INTO conviction_scores VALUES (1, 1, 10, '037833100', 5.0, 'Apple Inc.', 250.0, 0.05);
        """)
    return conn


def _fetch_ok(ticker: str):
    assert ticker == "AAPL"
    return [
        {
            "symbol": ticker,
            "shortInterest": "250",
            "floatShares": "1000",
            "settlementDate": "2026-07-15",
        }
    ]


def _fetch_error(_: str):
    raise RuntimeError("rate limited")


def test_ingest_stubbed_short_interest_and_annotation():
    conn = _conn()
    result = short_interest_flow.ingest_short_interest_for_manager(conn, 1, fetcher=_fetch_ok)
    assert result == {
        "inserted": 1,
        "rejected": 0,
        "unmatched_issuers": [],
        "errors": [],
        "issuer_count": 1,
    }
    annotation = short_interest_flow.short_interest_annotation(conn, "AAPL", cusip="037833100")
    assert annotation is not None
    assert annotation["short_interest_pct"] == pytest.approx(25.0)
    assert annotation["short_interest_report_date"] == "2026-07-15"


def test_fetch_failure_preserves_conviction_rows_and_returns_no_annotation():
    conn = _conn()
    before = conn.execute("SELECT COUNT(*) FROM conviction_scores").fetchone()[0]
    result = short_interest_flow.ingest_short_interest_for_manager(conn, 1, fetcher=_fetch_error)
    after = conn.execute("SELECT COUNT(*) FROM conviction_scores").fetchone()[0]
    assert before == after == 1
    assert result["inserted"] == 0 and result["errors"]
    assert result["rejected"] == 0
    assert result["unmatched_issuers"] == []
    assert short_interest_flow.short_interest_annotation(conn, "AAPL") is None


def test_deliberate_break_raises_when_graceful_guard_is_disabled():
    with pytest.raises(ShortInterestFetchError):
        short_interest_flow.ingest_short_interest_for_manager(
            _conn(), 1, fetcher=_fetch_error, raise_on_fetch_error=True
        )


def test_repeated_ingest_upserts_one_row_with_latest_values():
    conn = _conn()
    short_interest_flow.ingest_short_interest_for_manager(conn, 1, fetcher=_fetch_ok)

    def _fetch_updated(ticker: str):
        return [
            {
                "symbol": ticker,
                "shortInterest": "400",
                "floatShares": "1000",
                "settlementDate": "2026-07-15",
            }
        ]

    result = short_interest_flow.ingest_short_interest_for_manager(conn, 1, fetcher=_fetch_updated)
    assert result["errors"] == []
    assert result["inserted"] == 0
    assert result["unmatched_issuers"] == []
    rows = conn.execute(
        "SELECT short_interest, short_interest_pct FROM short_interest "
        "WHERE ticker = 'AAPL' AND report_date = '2026-07-15' AND source = 'finra'"
    ).fetchall()
    assert len(rows) == 1
    assert rows[0][0] == pytest.approx(400.0)
    assert rows[0][1] == pytest.approx(40.0)


def test_normalization_keeps_zero_values_and_rejects_unusable_dates():
    zero_row = normalize_short_interest_row(
        {
            "symbol": "AAPL",
            "short_interest": 0,
            "short_interest_pct": 0,
            "report_date": "2026-07-15",
        }
    )
    assert zero_row is not None
    assert zero_row["short_interest"] == 0.0
    assert zero_row["short_interest_pct"] == 0.0

    assert normalize_short_interest_row({"symbol": "AAPL", "shortInterest": "250"}) is None
    assert (
        normalize_short_interest_row(
            {"symbol": "AAPL", "shortInterest": "250", "report_date": "2026-99-99"}
        )
        is None
    )


def test_mixed_payload_only_stores_verified_issuer():
    conn = _conn()
    conn.execute("INSERT INTO holdings VALUES (10, '594918104', 'MSFT', NULL, NULL)")
    conn.execute("INSERT INTO holdings VALUES (10, '67066G104', 'NVDA', NULL, NULL)")
    conn.execute("INSERT INTO holdings VALUES (10, '02079K305', 'GOOGL', NULL, NULL)")
    before = conn.execute("SELECT * FROM conviction_scores").fetchall()

    def fetch(ticker: str):
        if ticker == "MSFT":
            return []
        if ticker == "NVDA":
            return [{"symbol": "AAPL", "shortInterestPct": 12, "date": "2026-07-31"}]
        if ticker == "GOOGL":
            raise RuntimeError("rate limited")
        assert ticker == "AAPL"
        return [
            {"symbol": " aapl ", "shortInterest": 0, "shortInterestPct": 0, "date": "2026-07-15"},
            {"symbol": "MSFT", "shortInterestPct": 9, "date": "2026-06-30"},
            {"shortInterestPct": 10, "date": "2026-06-15"},
            {
                "symbol": "AAPL",
                "cusipNumber": "999999999",
                "shortInterestPct": 11,
                "date": "2026-05-29",
            },
        ]

    for expected_inserted in (1, 0):
        result = short_interest_flow.ingest_short_interest_for_manager(conn, 1, fetcher=fetch)
        assert conn.execute(
            "SELECT ticker, cusip, report_date, short_interest, float_shares, short_interest_pct "
            "FROM short_interest ORDER BY report_date DESC"
        ).fetchall() == [("AAPL", "037833100", "2026-07-15", 0.0, None, 0.0)]
        assert result["inserted"] == expected_inserted
        assert result["rejected"] == 4
        assert sorted(result["unmatched_issuers"]) == ["MSFT", "NVDA"]
        assert len(result["errors"]) == 1
        assert result["errors"][0].startswith("GOOGL:")
        assert "rate limited" in result["errors"][0]
        assert conn.execute("SELECT * FROM conviction_scores").fetchall() == before


def test_matching_cusip_identifies_a_row_with_no_source_symbol():
    conn = _conn()
    result = short_interest_flow.ingest_short_interest_for_manager(
        conn,
        1,
        fetcher=lambda _: [
            {"cusipNumber": "037833100", "shortInterest": 250, "settlementDate": "2026-07-15"},
            {"cusip": "037833100", "ticker": "MSFT", "shortInterestPct": 40, "date": "2026-07-31"},
        ],
    )
    assert result["inserted"] == result["rejected"] == 1
    assert conn.execute("SELECT ticker, cusip, report_date FROM short_interest").fetchall() == [
        ("AAPL", "037833100", "2026-07-15")
    ]


@pytest.mark.parametrize(
    ("shares_short", "optional_metrics", "expected_pct"),
    [
        pytest.param(0.0, {}, None, id="zero-shares-missing-float"),
        pytest.param(0.0, {"float_shares": 0.0}, None, id="zero-float"),
        pytest.param(0.0, {"float_shares": 1000.0}, 0.0, id="zero-percent"),
        pytest.param(125.0, {}, None, id="positive-shares-missing-float"),
        pytest.param(125.0, {"float_shares": 1000.0}, 12.5, id="calculated-percent"),
        pytest.param(
            125.0,
            {"float_shares": 1000.0, "short_interest_pct": 0.0},
            0.0,
            id="explicit-zero-percent",
        ),
    ],
)
def test_offline_short_interest_command_through_signals_api(
    tmp_path, monkeypatch, shares_short, optional_metrics, expected_pct
):
    db_path = tmp_path / "signals.db"
    with closing(_conn(db_path)) as conn:
        conn.executescript("""
            INSERT INTO filings VALUES (20, 2, '2026-07-01');
            INSERT INTO holdings VALUES (10, '594918104', 'MSFT', NULL, '2026-07-01T00:00:00Z');
            INSERT INTO holdings VALUES (10, '67066G104', 'NVDA', NULL, '2026-07-01T00:00:00Z');
            INSERT INTO holdings VALUES (10, '88160R101', 'TSLA', NULL, '2026-08-01T00:00:00Z');
            INSERT INTO holdings VALUES (20, '02079K305', 'GOOGL', NULL, '2026-07-01T00:00:00Z');
            INSERT INTO conviction_scores VALUES (2, 1, 10, '594918104', 3.0, 'Microsoft Corp.', 150.0, 0.03);
            INSERT INTO conviction_scores VALUES (3, 1, 10, '67066G104', 2.0, 'NVIDIA Corp.', 100.0, 0.02);
            """)
    monkeypatch.delenv("DB_URL", raising=False)
    monkeypatch.setenv("DB_PATH", str(db_path))
    monkeypatch.setenv("FINRA_SHORT_INTEREST_URL", (tmp_path / "unavailable-feed.json").as_uri())
    fixture = tmp_path / "short-interest.json"
    fixture.write_text(
        json.dumps(
            [
                {
                    "ticker": "AAPL",
                    "cusip": "037833100",
                    "report_date": "2026-07-15",
                    "short_interest_pct": 2.5,
                    "source": "local-fixture",
                },
                {
                    "cusip": "037833100",
                    "report_date": "2026-07-03",
                    "short_interest_pct": 1.5,
                    "source": "local-fixture",
                },
                {
                    "ticker": "MSFT",
                    # The holdings cutoff does not filter observation dates.
                    "report_date": "2026-07-31",
                    "short_interest": shares_short,
                    **optional_metrics,
                },
                {
                    "ticker": "MSFT",
                    "report_date": "2026-07-03",
                    "short_interest_pct": 8.0,
                },
                {
                    "ticker": "AAPL",
                    "cusip": "594918104",
                    "report_date": "2026-07-15",
                    "short_interest_pct": 30,
                },
                {"ticker": "NVDA", "report_date": "2026-07-15", "float_shares": 1000},
                {"ticker": "TSLA", "report_date": "2026-07-15", "short_interest_pct": 1},
                {"ticker": "GOOGL", "report_date": "2026-07-15", "short_interest_pct": 1},
            ]
        ),
        encoding="utf-8",
    )
    command = [
        sys.executable,
        "-m",
        "etl.short_interest_flow",
        "--manager-id",
        "1",
        "--as-of",
        "2026-07-15",
        "--file",
        str(fixture),
    ]
    app = FastAPI()
    app.include_router(router)

    async def read_signals():
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            response = await client.get("/api/signals/conviction/1", params={"filing_id": 10})
            assert response.status_code == 200
            return response.json()

    before = asyncio.run(read_signals())
    assert [row["short_interest_report_date"] for row in before] == [None, None, None]
    first = subprocess.run(command, capture_output=True, text=True, check=True, timeout=15)
    assert json.loads(first.stdout) == {
        "inserted": 4,
        "rejected": 4,
        "unmatched_issuers": ["NVDA"],
        "errors": [],
        "issuer_count": 3,
    }
    after = asyncio.run(read_signals())
    assert after == [
        {
            **before[0],
            "name_of_issuer": "Apple Inc.",
            "cusip": "037833100",
            "short_interest_pct": 2.5,
            "short_interest_report_date": "2026-07-15",
            "short_interest_source": "local-fixture",
        },
        {
            **before[1],
            "name_of_issuer": "Microsoft Corp.",
            "cusip": "594918104",
            "short_interest_pct": expected_pct,
            "short_interest_report_date": "2026-07-31",
            "short_interest_source": "finra",
        },
        {
            **before[2],
            "name_of_issuer": "NVIDIA Corp.",
            "cusip": "67066G104",
            "short_interest_pct": None,
            "short_interest_report_date": None,
            "short_interest_source": None,
        },
    ]

    second = subprocess.run(command, capture_output=True, text=True, check=True, timeout=15)
    assert json.loads(second.stdout)["inserted"] == 0
    assert asyncio.run(read_signals()) == after
    with closing(sqlite3.connect(db_path)) as conn:
        assert conn.execute(
            "SELECT ticker, cusip, report_date, short_interest, float_shares, short_interest_pct "
            "FROM short_interest ORDER BY ticker, report_date"
        ).fetchall() == [
            ("AAPL", "037833100", "2026-07-03", None, None, 1.5),
            ("AAPL", "037833100", "2026-07-15", None, None, 2.5),
            ("MSFT", "594918104", "2026-07-03", None, None, 8.0),
            (
                "MSFT",
                "594918104",
                "2026-07-31",
                shares_short,
                optional_metrics.get("float_shares"),
                expected_pct,
            ),
        ]


def test_blank_feed_url_override_falls_back_to_the_default(monkeypatch):
    monkeypatch.setenv("FINRA_SHORT_INTEREST_URL", "")
    assert short_interest_url() == DEFAULT_FINRA_SHORT_INTEREST_URL
    monkeypatch.setenv("FINRA_SHORT_INTEREST_URL", "https://feeds.test/short-interest")
    assert short_interest_url() == "https://feeds.test/short-interest"


def test_annotation_prefers_cusip_over_a_reassigned_ticker():
    conn = _conn()
    short_interest_flow.ensure_short_interest_table(conn)
    short_interest_flow.upsert_short_interest(
        conn,
        [
            {
                "ticker": "AAPL",
                "cusip": "037833100",
                "short_interest": 250.0,
                "float_shares": 1000.0,
                "short_interest_pct": 25.0,
                "report_date": "2026-07-15",
                "source": "finra",
            },
            {
                "ticker": "AAPL",
                "cusip": "999999999",
                "short_interest": 900.0,
                "float_shares": 1000.0,
                "short_interest_pct": 90.0,
                "report_date": "2026-07-31",
                "source": "exchange",
            },
        ],
    )
    annotation = short_interest_flow.short_interest_annotation(conn, "AAPL", cusip="037833100")
    assert annotation is not None
    assert annotation["short_interest_pct"] == pytest.approx(25.0)
    assert annotation["short_interest_report_date"] == "2026-07-15"
    assert short_interest_flow.short_interest_annotation(conn, "AAPL", cusip="123456789") is None


def test_annotation_falls_back_to_ticker_for_legacy_rows_without_cusip():
    conn = _conn()
    short_interest_flow.upsert_short_interest(
        conn,
        [
            {"ticker": "AAPL", "short_interest_pct": 25.0, "report_date": "2026-07-15"},
            {
                "ticker": "AAPL",
                "cusip": "999999999",
                "short_interest_pct": 90.0,
                "report_date": "2026-07-31",
            },
        ],
    )

    annotation = short_interest_flow.short_interest_annotation(conn, "aapl", cusip="037833100")
    assert annotation is not None
    assert annotation["short_interest_pct"] == 25.0

    ticker_only = short_interest_flow.short_interest_annotation(conn, "AAPL")
    assert ticker_only is not None
    assert ticker_only["short_interest_pct"] == 90.0


def test_annotation_does_not_initialize_schema():
    conn = _conn()
    with pytest.raises(sqlite3.OperationalError):
        short_interest_flow.short_interest_annotation(conn, "AAPL", cusip="037833100")
    assert (
        conn.execute(
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'short_interest'"
        ).fetchone()[0]
        == 0
    )
