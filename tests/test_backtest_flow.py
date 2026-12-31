"""Acceptance tests for the signal-alpha backtest harness (#1464 / design #1401)."""

from __future__ import annotations

import json
import math
import sqlite3
import sys
from datetime import UTC, date, datetime
from pathlib import Path
from types import SimpleNamespace

import pytest
from alembic.config import Config

from adapters.prices import PriceAdapter, fetch_yfinance_prices
from alembic import command
from etl import backtest_flow, point_in_time
from etl.backtest_flow import (
    BacktestReport,
    Position,
    enforce_no_lookahead,
    persist_backtest,
    run_backtest,
    select_new_buys,
    visible_holdings,
    visible_reporting_filings,
)
from scripts import backtest_report

# Fixture price series. Keys are (ticker) -> {date: close}.
PRICES: dict[str, dict[date, float]] = {
    "AAA": {date(2024, 5, 2): 100.0, date(2024, 8, 1): 120.0},
    "BBB": {date(2024, 8, 2): 200.0, date(2024, 11, 1): 220.0},
    "SPY": {
        date(2024, 5, 2): 100.0,
        date(2024, 8, 1): 105.0,
        date(2024, 8, 2): 105.0,
        date(2024, 11, 1): 107.1,
    },
}

DECISION_DATES = [date(2024, 5, 1), date(2024, 8, 1)]


def _make_fetcher(prices: dict[str, dict[date, float]]):
    calls: list[tuple[str, date, date]] = []

    def fetcher(ticker: str, start: date, end: date) -> dict[date, float]:
        calls.append((ticker, start, end))
        return {d: p for d, p in prices.get(ticker, {}).items() if start <= d <= end}

    fetcher.calls = calls  # type: ignore[attr-defined]
    return fetcher


def _connect(tmp_path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(tmp_path / "backtest.db")
    conn.row_factory = sqlite3.Row
    conn.execute("CREATE TABLE managers (manager_id INTEGER PRIMARY KEY, name TEXT)")
    conn.execute("""
        CREATE TABLE filings (
            filing_id INTEGER PRIMARY KEY,
            manager_id INTEGER NOT NULL,
            type TEXT NOT NULL,
            period_end TEXT,
            filed_date TEXT,
            source TEXT NOT NULL
        )
        """)
    conn.execute("""
        CREATE TABLE holdings (
            holding_id INTEGER PRIMARY KEY AUTOINCREMENT,
            filing_id INTEGER NOT NULL,
            cusip TEXT,
            resolved_ticker TEXT,
            name_of_issuer TEXT,
            shares INTEGER,
            value_usd REAL,
            knowledge_time TEXT NOT NULL,
            superseded_at TEXT,
            version INTEGER NOT NULL DEFAULT 1
        )
        """)
    conn.execute("INSERT INTO managers(manager_id, name) VALUES (1, 'Test Manager')")
    conn.commit()
    return conn


def _add_filing(conn: sqlite3.Connection, filing_id: int, period_end: str, filed_date: str) -> None:
    conn.execute(
        "INSERT INTO filings(filing_id, manager_id, type, period_end, filed_date, source) "
        "VALUES (?, 1, '13F-HR', ?, ?, 'us')",
        (filing_id, period_end, filed_date),
    )


def _add_holding(
    conn: sqlite3.Connection,
    filing_id: int,
    cusip: str,
    ticker: str | None,
    value_usd: float,
    knowledge_time: str,
) -> None:
    conn.execute(
        "INSERT INTO holdings(filing_id, cusip, resolved_ticker, name_of_issuer, shares, "
        "value_usd, knowledge_time) VALUES (?, ?, ?, ?, ?, ?, ?)",
        (filing_id, cusip, ticker, f"{cusip} Corp", 1000, value_usd, knowledge_time),
    )


def _two_quarter_fixture(tmp_path: Path) -> sqlite3.Connection:
    """Q1 discloses AAA; Q2 additionally discloses BBB (the Q2 new buy)."""
    conn = _connect(tmp_path)
    _add_filing(conn, 10, "2024-03-31", "2024-05-01")
    _add_holding(conn, 10, "AAA000000", "AAA", 5_000_000.0, "2024-05-01T12:00:00Z")
    _add_filing(conn, 11, "2024-06-30", "2024-08-01")
    _add_holding(conn, 11, "AAA000000", "AAA", 5_500_000.0, "2024-08-01T12:00:00Z")
    _add_holding(conn, 11, "BBB000000", "BBB", 9_000_000.0, "2024-08-01T12:00:00Z")
    conn.commit()
    return conn


def _adapter(conn: sqlite3.Connection, prices=None) -> PriceAdapter:
    return PriceAdapter(conn, source="test", fetcher=_make_fetcher(prices or PRICES))


def test_two_quarter_backtest_matches_hand_computed_return_and_sharpe(tmp_path):
    """Stubbed prices over two quarters reproduce hand-computed metrics.

    Q1 buys AAA at 100 and exits at 120 (+20%); Q2 buys BBB at 200 and exits at
    220 (+10%). With one position per period the period returns are 0.20 and 0.10:
      total       = 1.20 * 1.10 - 1                       = 0.32
      annualized  = 1.32 ** (4/2) - 1                     = 0.7424
      sharpe      = mean/sample-stdev * sqrt(4)
                  = 0.15 / 0.0707106781 * 2               = 4.2426406871
      hit rate    = 2 filled positions, both positive     = 1.0
    """
    conn = _two_quarter_fixture(tmp_path)
    report = run_backtest(
        conn,
        manager_id=1,
        start_date=date(2024, 1, 1),
        end_date=date(2024, 12, 31),
        price_adapter=_adapter(conn),
        decision_dates=DECISION_DATES,
        entry_lag_days=1,
        holding_period_days=91,
        benchmark_ticker="SPY",
    )

    assert report.periods == 2
    assert report.period_returns == pytest.approx([0.20, 0.10])
    assert report.total_return == pytest.approx(0.32)
    assert report.annualized_return == pytest.approx(0.7424)
    assert report.sharpe == pytest.approx(0.15 / (0.1 / math.sqrt(2)) * 2.0)
    assert report.sharpe == pytest.approx(4.2426406871, rel=1e-9)
    assert report.hit_rate == pytest.approx(1.0)
    assert report.coverage_rate == pytest.approx(1.0)

    # Benchmark: +5% then +2% compounds to 7.1%; excess is strategy minus benchmark.
    assert report.benchmark_total_return == pytest.approx(0.071)
    assert report.excess_return == pytest.approx(0.32 - 0.071)

    tickers = sorted(p.ticker for p in report.filled)
    assert tickers == ["AAA", "BBB"]


@pytest.mark.parametrize(
    ("aaa_exit", "bbb_exit", "average", "volatility", "max_drawdown"),
    [
        (120, 220, 0.15, math.sqrt(0.02), 0.0),
        (80, 180, -0.15, math.sqrt(0.02), 0.28),
        (100, 200, 0.0, 0.0, 0.0),
        (120, 180, 0.05, math.sqrt(0.18), 0.10),
    ],
    ids=["rising", "falling", "unchanged", "down-from-peak"],
)
def test_backtest_risk_metrics_match_hand_computed_two_quarter_portfolios(
    tmp_path, aaa_exit, bbb_exit, average, volatility, max_drawdown
):
    conn = _two_quarter_fixture(tmp_path)
    prices = {ticker: dict(series) for ticker, series in PRICES.items()}
    prices["AAA"][date(2024, 8, 1)] = aaa_exit
    prices["BBB"][date(2024, 11, 1)] = bbb_exit
    report = run_backtest(
        conn,
        1,
        date(2024, 1, 1),
        date(2024, 12, 31),
        price_adapter=_adapter(conn, prices),
        decision_dates=DECISION_DATES,
        persist=False,
    )

    assert report.average_position_return == pytest.approx(average)
    assert report.volatility == pytest.approx(volatility)
    assert report.max_drawdown == pytest.approx(max_drawdown)
    # Replacing the entire AAA sleeve with BBB buys and sells one unit each.
    assert report.turnover == pytest.approx(1.0)


def test_fractional_second_knowledge_excluded_from_visible_filings_and_holdings(tmp_path):
    """#1994: knowledge after decision_cutoff subseconds must not appear in backtest visibility."""
    conn = _connect(tmp_path)
    _add_filing(conn, 10, "2024-03-31", "2024-05-01")
    _add_holding(conn, 10, "AAA000000", "AAA", 5_000_000.0, "2024-05-01T23:59:59.500000Z")
    conn.commit()
    decision = date(2024, 5, 1)
    assert visible_reporting_filings(conn, 1, decision) == {}
    assert visible_holdings(conn, 1, decision) == []
    cutoff_before_late = datetime(2024, 5, 1, 23, 59, 59, tzinfo=UTC)
    assert point_in_time.holdings_as_of(conn, 1, cutoff_before_late) == []
    cutoff_exact_late = datetime(2024, 5, 1, 23, 59, 59, 500_000, tzinfo=UTC)
    assert len(point_in_time.holdings_as_of(conn, 1, cutoff_exact_late)) == 1
    assert len(point_in_time.holdings_as_of(conn, 1, datetime(2024, 5, 2, tzinfo=UTC))) == 1


def test_fractional_second_just_after_cutoff_excluded_from_backtest_visibility(
    tmp_path, monkeypatch
):
    """#1994: a filing with only late-known holdings is excluded at the decision cutoff."""
    conn = _connect(tmp_path)
    _add_filing(conn, 10, "2024-03-31", "2024-05-01")
    _add_filing(conn, 11, "2023-12-31", "2024-05-01")
    _add_holding(conn, 10, "AAA000000", "AAA", 5_000_000.0, "2024-05-01T23:59:59.500000Z")
    _add_holding(conn, 11, "BBB000000", "BBB", 6_000_000.0, "2024-05-01T23:59:59.500001Z")
    conn.commit()

    cutoff_exact = datetime(2024, 5, 1, 23, 59, 59, 500_000, tzinfo=UTC)
    monkeypatch.setattr(backtest_flow, "decision_cutoff", lambda _: cutoff_exact)
    decision = cutoff_exact.date()
    assert visible_reporting_filings(conn, 1, decision) == {date(2024, 3, 31): (10,)}
    assert {row["cusip"] for row in point_in_time.holdings_as_of(conn, 1, cutoff_exact)} == {
        "AAA000000"
    }

    cutoff_after = cutoff_exact.replace(microsecond=500_001)
    monkeypatch.setattr(backtest_flow, "decision_cutoff", lambda _: cutoff_after)
    assert visible_reporting_filings(conn, 1, decision) == {
        date(2024, 3, 31): (10,),
        date(2023, 12, 31): (11,),
    }
    assert {row["cusip"] for row in point_in_time.holdings_as_of(conn, 1, cutoff_after)} == {
        "AAA000000",
        "BBB000000",
    }


def test_no_lookahead_ignores_a_later_known_holding(tmp_path):
    """A holding not knowable at the decision date must never enter the decision set.

    Deliberate-break check: allowing future-dated holdings in (e.g. sourcing the
    decision set from current holdings instead of the as-of snapshot) makes this
    test fail.
    """
    conn = _connect(tmp_path)
    _add_filing(conn, 10, "2024-03-31", "2024-05-01")
    _add_holding(conn, 10, "AAA000000", "AAA", 5_000_000.0, "2024-05-01T12:00:00Z")
    # Restated later: filed before the decision date, but only KNOWN afterwards.
    _add_holding(conn, 10, "ZZZ000000", "ZZZ", 9_999_999.0, "2024-07-15T12:00:00Z")
    conn.commit()

    decision_date = date(2024, 5, 1)
    selected = select_new_buys(conn, 1, decision_date, None, top_n=10)
    assert [row["resolved_ticker"] for row in selected] == [
        "AAA"
    ], "ZZZ was only knowable on 2024-07-15 and must not inform a 2024-05-01 decision"

    report = run_backtest(
        conn,
        manager_id=1,
        start_date=date(2024, 1, 1),
        end_date=date(2024, 12, 31),
        price_adapter=_adapter(conn),
        decision_dates=[decision_date],
        entry_lag_days=1,
        holding_period_days=91,
        benchmark_ticker="SPY",
    )
    assert "ZZZ" not in {p.ticker for p in report.positions}

    # The same holding IS visible once its knowledge time has passed.
    later = select_new_buys(conn, 1, date(2024, 7, 16), None, top_n=10)
    assert sorted(row["resolved_ticker"] for row in later) == ["AAA", "ZZZ"]


def test_enforce_no_lookahead_drops_future_knowledge_rows():
    """The harness-local guard drops future-known rows even if a query returns them."""
    rows = [
        {"cusip": "AAA000000", "knowledge_time": "2024-05-01T12:00:00Z"},
        {"cusip": "ZZZ000000", "knowledge_time": "2024-07-15T12:00:00Z"},
        {"cusip": "NNN000000", "knowledge_time": None},
        {"cusip": "BAD000000", "knowledge_time": "not-a-timestamp"},
    ]
    visible = enforce_no_lookahead(rows, date(2024, 5, 1))
    assert [row["cusip"] for row in visible] == ["AAA000000"]


def test_missing_price_skips_position_without_crashing(tmp_path, caplog, monkeypatch, capsys):
    """A position with no obtainable price is excluded and logged, not fatal."""
    conn = _connect(tmp_path)
    _add_filing(conn, 10, "2024-03-31", "2024-05-01")
    _add_holding(conn, 10, "AAA000000", "AAA", 5_000_000.0, "2024-05-01T12:00:00Z")
    # No price series exists for MIA, and NOTICK never resolved to a ticker.
    _add_holding(conn, 10, "MIA000000", "MIA", 4_000_000.0, "2024-05-01T12:00:00Z")
    _add_holding(conn, 10, "NON000000", None, 3_000_000.0, "2024-05-01T12:00:00Z")
    conn.commit()

    with caplog.at_level("WARNING"):
        report = run_backtest(
            conn,
            manager_id=1,
            start_date=date(2024, 1, 1),
            end_date=date(2024, 12, 31),
            price_adapter=_adapter(conn),
            decision_dates=[date(2024, 5, 1)],
            entry_lag_days=1,
            holding_period_days=91,
            benchmark_ticker="SPY",
        )

    assert [p.ticker for p in report.filled] == ["AAA"]
    # The unresolved holding has no ticker at all, so it is identified by cusip.
    skipped = {p.cusip: (p.ticker, p.skip_reason) for p in report.skipped}
    assert skipped == {
        "MIA000000": ("MIA", "missing_price"),
        "NON000000": (None, "unresolved_ticker"),
    }
    # Metrics reflect only the filled position, and the run completed.
    assert report.period_returns == pytest.approx([0.20])
    assert report.hit_rate == pytest.approx(1.0)
    assert report.coverage_rate == pytest.approx(1 / 3)
    assert report.average_position_return == pytest.approx(0.20)
    assert report.volatility is None
    assert report.max_drawdown == pytest.approx(0.0)
    assert report.turnover is None
    assert "Missing price for position" in caplog.text
    assert "no resolved ticker" in caplog.text

    (stored_run,) = backtest_flow.query_backtest_runs(conn)
    assert stored_run["coverage_rate"] == pytest.approx(1 / 3)

    monkeypatch.setattr(
        backtest_report, "connect_db", lambda: sqlite3.connect(tmp_path / "backtest.db")
    )
    assert backtest_report.main(["--json"]) == 0
    (json_run,) = json.loads(capsys.readouterr().out)
    assert json_run["coverage_rate"] == pytest.approx(1 / 3)
    assert backtest_report.main([]) == 0
    assert capsys.readouterr().out.splitlines()[-1].split()[-1] == "33.33%"

    # Skipped selections retain the same audit trail as filled positions.
    for position in report.skipped:
        holding_id = conn.execute(
            "SELECT holding_id FROM holdings WHERE cusip=?", (position.cusip,)
        ).fetchone()[0]
        assert conn.execute(
            "SELECT source_filing_id, source_holding_id, event_period, "
            "source_knowledge_time, applied_cutoff FROM backtest_results "
            "WHERE run_id=? AND cusip=?",
            (report.run_id, position.cusip),
        ).fetchone()[:] == (
            10,
            holding_id,
            "2024-03-31",
            "2024-05-01T12:00:00+00:00",
            "2024-05-01T23:59:59+00:00",
        )


@pytest.mark.parametrize(
    ("top_n", "expected_coverage"),
    [(0, None), (10, 0.0)],
    ids=["no-eligible-positions", "none-priced"],
)
def test_backtest_coverage_distinguishes_no_selections_from_no_prices(
    tmp_path, top_n, expected_coverage, monkeypatch, capsys
):
    conn = _two_quarter_fixture(tmp_path)
    report = run_backtest(
        conn,
        1,
        date(2024, 1, 1),
        date(2024, 12, 31),
        price_adapter=_adapter(conn, {"SPY": PRICES["SPY"]}),
        decision_dates=DECISION_DATES,
        top_n=top_n,
    )

    if top_n == 0:
        assert not report.positions
    else:
        assert [p.skip_reason for p in report.positions] == ["missing_price", "missing_price"]
    assert report.coverage_rate == expected_coverage
    assert report.average_position_return is None
    assert report.volatility is None
    assert report.max_drawdown is None
    assert report.turnover is None

    (stored_run,) = backtest_flow.query_backtest_runs(conn)
    assert stored_run["coverage_rate"] == expected_coverage

    monkeypatch.setattr(
        backtest_report, "connect_db", lambda: sqlite3.connect(tmp_path / "backtest.db")
    )
    assert backtest_report.main(["--json"]) == 0
    (json_run,) = json.loads(capsys.readouterr().out)
    assert json_run["coverage_rate"] == expected_coverage


def test_backtest_persists_run_and_position_rows(tmp_path, monkeypatch, capsys):
    conn = _two_quarter_fixture(tmp_path)
    # A 10% loss in Q2 leaves a drawdown even though the full run gains 8%.
    prices = {**PRICES, "BBB": {**PRICES["BBB"], date(2024, 11, 1): 180}}
    report = run_backtest(
        conn,
        manager_id=1,
        start_date=date(2024, 1, 1),
        end_date=date(2024, 12, 31),
        price_adapter=_adapter(conn, prices),
        decision_dates=DECISION_DATES,
        entry_lag_days=1,
        holding_period_days=91,
        benchmark_ticker="SPY",
    )

    assert report.run_id is not None
    run_row = conn.execute(
        "SELECT strategy, periods, positions, positions_skipped, total_return, hit_rate "
        "FROM backtest_runs WHERE run_id = ?",
        (report.run_id,),
    ).fetchone()
    assert run_row["strategy"] == "high_conviction_new_buys"
    assert run_row["periods"] == 2
    assert run_row["positions"] == 2
    assert run_row["positions_skipped"] == 0
    assert run_row["total_return"] == pytest.approx(0.08)

    result_rows = conn.execute(
        "SELECT ticker, entry_date, exit_date, position_return FROM backtest_results "
        "WHERE run_id = ? ORDER BY ticker",
        (report.run_id,),
    ).fetchall()
    assert [row["ticker"] for row in result_rows] == ["AAA", "BBB"]
    assert result_rows[0]["entry_date"] == "2024-05-02"
    assert result_rows[0]["exit_date"] == "2024-08-01"
    assert result_rows[0]["position_return"] == pytest.approx(0.20)

    runs = backtest_flow.query_backtest_runs(conn, manager_id=1)
    assert len(runs) == 1
    assert runs[0]["run_id"] == report.run_id
    assert runs[0]["sharpe"] == pytest.approx(math.sqrt(2) / 3)
    expected_metrics = {
        "average_position_return": 0.05,
        "volatility": math.sqrt(0.18),
        "max_drawdown": 0.10,
        "turnover": 1.0,
        "coverage_rate": 1.0,
    }
    expected_provenance = {
        "strategy_id": "high_conviction_new_buys",
        "run_id": report.run_id,
        "as_of_cutoff": "2024-08-01T23:59:59+00:00",
        "disclosure_lag_days": 1,
        "price_source": "test",
        "benchmark": "SPY",
    }
    assert {name: runs[0][name] for name in expected_metrics} == pytest.approx(expected_metrics)
    assert {name: runs[0][name] for name in expected_provenance} == expected_provenance

    monkeypatch.setattr(
        backtest_report, "connect_db", lambda: sqlite3.connect(tmp_path / "backtest.db")
    )
    assert backtest_report.main(["--manager-id", "1"]) == 0
    header, _, values = capsys.readouterr().out.splitlines()
    assert header.endswith("  avg pos volatility max drawdown  turnover  coverage")
    assert values.split()[-5:] == ["5.00%", "42.43%", "10.00%", "100.00%", "100.00%"]

    assert backtest_report.main(["--manager-id", "1", "--json"]) == 0
    (json_row,) = json.loads(capsys.readouterr().out)
    assert {name: json_row[name] for name in expected_metrics} == pytest.approx(expected_metrics)
    assert {name: json_row[name] for name in expected_provenance} == expected_provenance


def test_backtest_persists_effective_pricing_window(tmp_path, monkeypatch, capsys):
    conn = _two_quarter_fixture(tmp_path)
    decision = DECISION_DATES[0]
    prices = {
        "AAA": {decision: 100.0, date(2024, 5, 2): 120.0},
        "SPY": {decision: 100.0, date(2024, 5, 2): 105.0},
    }
    report = run_backtest(
        conn,
        1,
        date(2024, 1, 1),
        date(2024, 12, 31),
        price_adapter=_adapter(conn, prices),
        decision_dates=[decision],
        entry_lag_days=-2,
        holding_period_days=0,
    )

    (position,) = report.filled
    assert position.entry_date == decision
    assert position.exit_date == date(2024, 5, 2)
    assert report.average_position_return == pytest.approx(0.20)

    (run,) = backtest_flow.query_backtest_runs(conn)
    assert run["disclosure_lag_days"] == 0
    (holding_period_days,) = conn.execute(
        "SELECT holding_period_days FROM backtest_runs WHERE run_id = ?", (report.run_id,)
    ).fetchone()
    assert holding_period_days == 1

    monkeypatch.setattr(
        backtest_report, "connect_db", lambda: sqlite3.connect(tmp_path / "backtest.db")
    )
    assert backtest_report.main(["--json"]) == 0
    (json_row,) = json.loads(capsys.readouterr().out)
    assert json_row["disclosure_lag_days"] == 0


@pytest.mark.parametrize(
    ("original_knowledge_time", "expected_known_at"),
    [
        ("2024-05-01T12:00:00Z", datetime(2024, 5, 1, 12, tzinfo=UTC)),
        ("2024-05-01T23:59:59Z", datetime(2024, 5, 1, 23, 59, 59, tzinfo=UTC)),
    ],
    ids=["known-before-cutoff", "known-at-cutoff"],
)
@pytest.mark.parametrize(
    ("ticker", "expected_status", "expected_skip_reason"),
    [
        ("AAA", "filled", None),
        ("MIA", "skipped", "missing_price"),
        (None, "skipped", "unresolved_ticker"),
    ],
    ids=["filled", "missing-price", "unresolved-ticker"],
)
@pytest.mark.parametrize(
    "amendment_filed_date",
    ["2024-05-01", "2024-05-15"],
    ids=["filed-before-cutoff-known-later", "filed-and-known-later"],
)
def test_persisted_positions_record_source_provenance(
    tmp_path,
    amendment_filed_date,
    ticker,
    expected_status,
    expected_skip_reason,
    original_knowledge_time,
    expected_known_at,
):
    conn = _two_quarter_fixture(tmp_path)
    # A holding first known exactly at the inclusive decision cutoff must retain
    # its source instant through persistence and a later amendment replay.
    conn.execute(
        "UPDATE holdings SET resolved_ticker=?, knowledge_time=? WHERE filing_id=10",
        (ticker, original_knowledge_time),
    )
    conn.commit()
    original_holding_id = conn.execute(
        "SELECT holding_id FROM holdings WHERE filing_id=10"
    ).fetchone()[0]

    def replay():
        return run_backtest(
            conn,
            1,
            date(2024, 1, 1),
            date(2024, 5, 1),
            price_adapter=_adapter(conn),
            decision_dates=[date(2024, 5, 1)],
        )

    def reload(run_id):
        # Read through a fresh connection to verify committed, durable provenance.
        with sqlite3.connect(tmp_path / "backtest.db") as reader:
            reader.row_factory = sqlite3.Row
            rows = reader.execute(
                "SELECT ticker, status, skip_reason, source_filing_id, source_holding_id, event_period, "
                "source_knowledge_time, applied_cutoff FROM backtest_results WHERE run_id=?",
                (run_id,),
            ).fetchall()
        assert len(rows) == 1
        return dict(rows[0])

    report = replay()
    saved = reload(report.run_id)
    assert (saved["ticker"], saved["status"], saved["skip_reason"]) == (
        ticker,
        expected_status,
        expected_skip_reason,
    )
    assert saved["source_filing_id"] == 10, saved
    assert saved["source_holding_id"] == original_holding_id
    assert saved["event_period"] == "2024-03-31"
    known_at = datetime.fromisoformat(saved["source_knowledge_time"])
    cutoff = datetime.fromisoformat(saved["applied_cutoff"])
    assert known_at == expected_known_at
    assert cutoff == backtest_flow.decision_cutoff(date(2024, 5, 1))
    assert known_at <= cutoff
    position = report.positions[0]
    assert position.source_filing_id == 10
    assert position.source_holding_id == original_holding_id
    assert position.event_period == date(2024, 3, 31)
    assert position.source_knowledge_time == known_at
    assert position.applied_cutoff == cutoff

    # Knowledge time must isolate the decision even if the amendment was already
    # filed that day. Filtering solely by filed_date would leak that amendment.
    _add_filing(conn, 12, "2024-03-31", amendment_filed_date)
    conn.execute("UPDATE filings SET type='13F-HR/A' WHERE filing_id=12")
    _add_holding(conn, 12, "AAA000000", "AAA", 99_000_000, "2024-05-15T12:00:00Z")
    conn.execute(
        "UPDATE holdings SET superseded_at='2024-05-15T12:00:00Z' WHERE holding_id=?",
        (original_holding_id,),
    )
    conn.commit()
    assert backtest_flow.visible_holdings(conn, 1, date(2024, 5, 15))[0]["filing_id"] == 12
    assert reload(report.run_id) == saved
    assert reload(replay().run_id) == saved


@pytest.mark.parametrize("upgrade_with", ["ensure", "alembic"])
def test_legacy_backtest_provenance_remains_null(tmp_path, monkeypatch, upgrade_with):
    monkeypatch.delenv("DB_URL", raising=False)
    db_path = tmp_path / "legacy.db"
    config = Config(str(Path(__file__).resolve().parents[1] / "alembic.ini"))
    config.set_main_option("sqlalchemy.url", f"sqlite:///{db_path}")
    command.upgrade(config, "024")
    with sqlite3.connect(db_path) as conn:
        conn.execute(
            "INSERT INTO backtest_runs(run_id, strategy, start_date, end_date) "
            "VALUES (1, 'legacy', '2024-05-01', '2024-05-01')"
        )
        conn.execute(
            "INSERT INTO backtest_results(run_id, decision_date, entry_date, exit_date, ticker) "
            "VALUES (1, '2024-05-01', '2024-05-02', '2024-08-01', 'AAA')"
        )
    if upgrade_with == "alembic":
        command.upgrade(config, "025")
    with sqlite3.connect(db_path) as conn:
        if upgrade_with == "ensure":
            backtest_flow.ensure_backtest_tables(conn)
        assert conn.execute(
            "SELECT ticker, source_filing_id, source_holding_id, event_period, "
            "source_knowledge_time, applied_cutoff FROM backtest_results"
        ).fetchall() == [("AAA", None, None, None, None, None)]
        backtest_flow.ensure_backtest_tables(conn)

    # Alembic must also tolerate SQLite tables already upgraded by the helper.
    command.upgrade(config, "025")
    command.downgrade(config, "024")
    with sqlite3.connect(db_path) as conn:
        assert "source_filing_id" not in {
            row[1] for row in conn.execute("PRAGMA table_info(backtest_results)")
        }
        assert conn.execute("SELECT ticker FROM backtest_results").fetchall() == [("AAA",)]


def test_backtest_pairs_portfolio_and_benchmark_periods(tmp_path):
    conn = _two_quarter_fixture(tmp_path)
    prices = {ticker: dict(series) for ticker, series in PRICES.items()}
    del prices["SPY"][date(2024, 11, 1)]
    report = run_backtest(
        conn,
        manager_id=1,
        start_date=date(2024, 1, 1),
        end_date=date(2024, 12, 31),
        price_adapter=_adapter(conn, prices),
        decision_dates=DECISION_DATES,
        entry_lag_days=1,
        holding_period_days=91,
        benchmark_ticker="SPY",
    )

    assert [position.ticker for position in report.filled] == ["AAA", "BBB"]
    assert report.period_returns == pytest.approx([0.20])
    assert report.benchmark_total_return == pytest.approx(0.05)
    assert report.excess_return == pytest.approx(0.15)
    assert report.average_position_return == pytest.approx(0.15)
    assert report.coverage_rate == pytest.approx(1.0)
    assert report.turnover == pytest.approx(1.0)
    assert report.volatility is None


@pytest.mark.parametrize("upgrade_with", ["ensure", "alembic"])
def test_legacy_backtest_metrics_remain_null(tmp_path, monkeypatch, upgrade_with):
    monkeypatch.delenv("DB_URL", raising=False)
    db_path = tmp_path / "legacy.db"
    config = Config(str(Path(__file__).resolve().parents[1] / "alembic.ini"))
    config.set_main_option("sqlalchemy.url", f"sqlite:///{db_path}")
    command.upgrade(config, "028")
    names = ("average_position_return", "volatility", "max_drawdown", "turnover", "coverage_rate")
    with sqlite3.connect(db_path) as conn:
        conn.execute(
            "INSERT INTO backtest_runs(strategy, start_date, end_date) "
            "VALUES ('legacy', '2024-05-01', '2024-05-01')"
        )
        (row,) = backtest_flow.query_backtest_runs(conn)
        assert all(row[name] is None for name in names)
        assert row["as_of_cutoff"] is None
        if upgrade_with == "ensure":
            backtest_flow.ensure_backtest_tables(conn)

    # The migration also has to tolerate SQLite files already upgraded by the harness.
    command.upgrade(config, "029")
    with sqlite3.connect(db_path) as conn:
        assert conn.execute(f"SELECT {', '.join(names)} FROM backtest_runs").fetchall() == [
            (None, None, None, None, None)
        ]
        (row,) = backtest_flow.query_backtest_runs(conn)
        assert all(row[name] is None for name in names)


def test_backtest_persistence_rolls_back_provenance_when_a_later_result_insert_fails(tmp_path):
    conn = _connect(tmp_path)
    report = BacktestReport(
        strategy="test",
        manager_id=1,
        start_date=date(2024, 1, 1),
        end_date=date(2024, 3, 31),
        positions=[
            Position(
                date(2024, 1, 1),
                date(2024, 1, 2),
                date(2024, 4, 2),
                "AAA",
                None,
                source_filing_id=10,
                source_holding_id=100,
                event_period=date(2023, 12, 31),
                source_knowledge_time=datetime(2024, 1, 1, 12, tzinfo=UTC),
                applied_cutoff=backtest_flow.decision_cutoff(date(2024, 1, 1)),
            ),
        ],
    )

    def persist():
        return persist_backtest(
            conn,
            report,
            entry_lag_days=1,
            holding_period_days=91,
            benchmark_ticker="SPY",
            price_source="test",
            top_n=10,
        )

    run_id = persist()
    saved = dict(conn.execute("SELECT * FROM backtest_results").fetchone())
    assert saved["run_id"] == run_id
    assert saved["source_filing_id"] == 10
    assert saved["source_holding_id"] == 100
    assert saved["event_period"] == "2023-12-31"
    assert saved["source_knowledge_time"] == "2024-01-01T12:00:00+00:00"
    assert saved["applied_cutoff"] == "2024-01-01T23:59:59+00:00"
    # The first result of the next run succeeds before the second result fails.
    report.positions.append(
        Position(
            date(2024, 1, 1),
            date(2024, 1, 2),
            date(2024, 4, 2),
            "BBB",
            None,
            status=None,  # type: ignore[arg-type]
        )
    )
    with pytest.raises(sqlite3.IntegrityError):
        persist()

    assert conn.execute("SELECT COUNT(*) FROM backtest_runs").fetchone()[0] == 1
    rows = conn.execute("SELECT * FROM backtest_results").fetchall()
    assert [dict(row) for row in rows] == [saved]


def test_decision_dates_derived_from_filing_disclosure_dates(tmp_path):
    conn = _two_quarter_fixture(tmp_path)
    dates = backtest_flow.derive_decision_dates(conn, 1, date(2024, 1, 1), date(2024, 12, 31))
    assert dates == DECISION_DATES


def test_price_adapter_caches_and_reports_missing(tmp_path):
    conn = _connect(tmp_path)
    fetcher = _make_fetcher(PRICES)
    adapter = PriceAdapter(conn, source="test", fetcher=fetcher)

    assert adapter.close_on_or_before("AAA", date(2024, 5, 2)) == pytest.approx(100.0)
    first_call_count = len(fetcher.calls)
    # Second read for the same date is served from price_cache.
    assert adapter.close_on_or_before("AAA", date(2024, 5, 2)) == pytest.approx(100.0)
    assert len(fetcher.calls) == first_call_count

    cached = conn.execute(
        "SELECT close_usd FROM price_cache WHERE ticker = ? AND price_date = ?",
        ("AAA", "2024-05-02"),
    ).fetchone()
    assert cached["close_usd"] == pytest.approx(100.0)

    # Unknown ticker and empty ticker degrade to None rather than raising.
    assert adapter.close_on_or_before("NOSUCH", date(2024, 5, 2)) is None
    assert adapter.close_on_or_before(None, date(2024, 5, 2)) is None


def test_price_adapter_uses_most_recent_close_within_staleness_window(tmp_path):
    conn = _connect(tmp_path)
    series = {"AAA": {date(2024, 5, 1): 90.0, date(2024, 5, 2): 100.0}}
    adapter = PriceAdapter(conn, source="test", fetcher=_make_fetcher(series))

    # 2024-05-04 has no print; the 05-02 close is the as-of price.
    assert adapter.close_on_or_before("AAA", date(2024, 5, 4)) == pytest.approx(100.0)
    # Beyond the staleness window there is no usable price.
    stale = PriceAdapter(
        conn,
        source="strict",
        fetcher=_make_fetcher(series),
        max_staleness_days=1,
    )
    assert stale.close_on_or_before("AAA", date(2024, 5, 10)) is None


def test_price_adapter_refreshes_a_partial_cache_for_a_newer_as_of_date(tmp_path):
    conn = _connect(tmp_path)
    prices = {"AAA": {date(2024, 5, 1): 90.0}}
    fetcher = _make_fetcher(prices)
    adapter = PriceAdapter(conn, source="test", fetcher=fetcher)

    assert adapter.close_on_or_before("AAA", date(2024, 5, 1)) == pytest.approx(90.0)
    prices["AAA"][date(2024, 5, 2)] = 100.0

    assert adapter.close_on_or_before("AAA", date(2024, 5, 2)) == pytest.approx(100.0)
    assert len(fetcher.calls) == 2


def test_fetch_yfinance_prices_handles_dates_empty_frames_and_missing_dependency(monkeypatch):
    calls: list[dict[str, object]] = []

    class Frame:
        Close = {date(2024, 5, 1): 12.5}

    class Ticker:
        def __init__(self, ticker: str) -> None:
            self.ticker = ticker

        def history(self, **kwargs):
            calls.append(kwargs)
            return Frame()

    monkeypatch.setitem(sys.modules, "yfinance", SimpleNamespace(Ticker=Ticker))
    assert fetch_yfinance_prices("AAA", date(2024, 5, 1), date(2024, 5, 2)) == {
        date(2024, 5, 1): 12.5
    }
    assert calls == [{"start": "2024-05-01", "end": "2024-05-03", "auto_adjust": True}]

    Frame.Close = {}
    assert fetch_yfinance_prices("AAA", date(2024, 5, 1), date(2024, 5, 2)) == {}
    monkeypatch.setitem(sys.modules, "yfinance", None)
    assert fetch_yfinance_prices("AAA", date(2024, 5, 1), date(2024, 5, 2)) == {}


def test_price_adapter_rejects_non_finite_quotes(tmp_path):
    conn = _connect(tmp_path)
    series = {"AAA": {date(2024, 5, 2): float("inf"), date(2024, 5, 1): 90.0}}
    adapter = PriceAdapter(conn, source="test", fetcher=_make_fetcher(series))
    # The infinite quote is discarded; the previous finite close is used instead.
    assert adapter.close_on_or_before("AAA", date(2024, 5, 2)) == pytest.approx(90.0)


def test_price_adapter_survives_a_raising_fetcher(tmp_path):
    conn = _connect(tmp_path)

    def broken(ticker: str, start: date, end: date) -> dict[date, float]:
        raise RuntimeError("provider exploded")

    adapter = PriceAdapter(conn, source="test", fetcher=broken)
    assert adapter.close_on_or_before("AAA", date(2024, 5, 2)) is None


def _three_quarter_reentry_fixture(tmp_path):
    conn = _connect(tmp_path)
    for filing_id, period, filed in [
        (10, "2024-03-31", "2024-05-01"),
        (11, "2024-06-30", "2024-08-01"),
        (12, "2024-09-30", "2024-11-01"),
    ]:
        _add_filing(conn, filing_id, period, filed)
    _add_holding(conn, 10, "AAA000000", "AAA", 50_000_000, "2024-05-01T12:00:00Z")
    _add_holding(conn, 11, "BBB000000", "BBB", 9_000_000, "2024-08-01T12:00:00Z")
    _add_holding(conn, 12, "AAA000000", "AAA", 3_000_000, "2024-11-01T12:00:00Z")
    conn.commit()
    return conn


def test_select_new_buys_reenters_after_intervening_exit(tmp_path):
    conn = _three_quarter_reentry_fixture(tmp_path)
    selected = select_new_buys(conn, 1, date(2024, 11, 1), date(2024, 8, 1))
    assert [(r["resolved_ticker"], r["value_usd"]) for r in selected] == [("AAA", 3_000_000)]


def test_historical_larger_position_does_not_outrank_current(tmp_path):
    conn = _three_quarter_reentry_fixture(tmp_path)
    _add_holding(conn, 12, "CCC000000", "CCC", 4_000_000, "2024-11-01T12:00:00Z")
    conn.commit()
    selected = select_new_buys(conn, 1, date(2024, 11, 1), date(2024, 8, 1))
    assert [(r["resolved_ticker"], r["value_usd"]) for r in selected] == [
        ("CCC", 4_000_000),
        ("AAA", 3_000_000),
    ]


def test_backtest_turnover_averages_transitions_between_priced_portfolios(tmp_path):
    conn = _three_quarter_reentry_fixture(tmp_path)
    _add_holding(conn, 12, "CCC000000", "CCC", 4_000_000, "2024-11-01T12:00:00Z")
    _add_filing(conn, 13, "2024-12-31", "2025-02-01")
    _add_holding(conn, 13, "DDD000000", "DDD", 5_000_000, "2025-02-01T12:00:00Z")
    prices = {
        "AAA": {**PRICES["AAA"], date(2024, 11, 2): 100, date(2025, 2, 1): 130},
        "CCC": {date(2024, 11, 2): 100, date(2025, 2, 1): 90},
        "DDD": {date(2025, 2, 2): 100, date(2025, 5, 4): 100},
        "SPY": {
            **PRICES["SPY"],
            date(2024, 11, 2): 110,
            date(2025, 2, 1): 121,
            date(2025, 2, 2): 121,
            date(2025, 5, 4): 121,
        },
    }
    report = run_backtest(
        conn,
        1,
        date(2024, 1, 1),
        date(2025, 2, 1),
        price_adapter=_adapter(conn, prices),
        decision_dates=[*DECISION_DATES, date(2024, 11, 1), date(2025, 2, 1)],
        persist=False,
    )

    assert [p.ticker for p in report.skipped] == ["BBB"]
    assert [p.ticker for p in report.filled] == ["AAA", "CCC", "AAA", "DDD"]
    # The first transition trades 50% of the portfolio. The second trades 100%.
    assert report.turnover == pytest.approx(0.75)
    assert report.average_position_return == pytest.approx((0.2 + 0.3 - 0.1 + 0.0) / 4)


def test_reenters_persisted_entry_and_metrics(tmp_path):
    conn = _three_quarter_reentry_fixture(tmp_path)
    prices = {ticker: dict(values) for ticker, values in PRICES.items()}
    prices["AAA"].update({date(2024, 11, 2): 100, date(2025, 2, 1): 130})
    prices["SPY"].update({date(2024, 11, 2): 110, date(2025, 2, 1): 121})
    report = run_backtest(
        conn,
        1,
        date(2024, 1, 1),
        date(2024, 12, 31),
        price_adapter=_adapter(conn, prices),
        decision_dates=[*DECISION_DATES, date(2024, 11, 1)],
        entry_lag_days=1,
        holding_period_days=91,
    )
    rows = conn.execute(
        "SELECT ticker, entry_date, position_return FROM backtest_results WHERE run_id=? AND ticker=? ORDER BY entry_date",
        (report.run_id, "AAA"),
    ).fetchall()
    assert [(r["ticker"], r["entry_date"]) for r in rows] == [
        ("AAA", "2024-05-02"),
        ("AAA", "2024-11-02"),
    ]
    assert rows[1]["position_return"] == pytest.approx(0.3)
    assert report.total_return == pytest.approx(1.2 * 1.1 * 1.3 - 1)


def test_older_period_amendment_does_not_retrade_persisted_current_signal(tmp_path):
    """#1994 named amendment: prior-period correction must not retrade a persisted signal."""
    conn = _two_quarter_fixture(tmp_path)
    _add_filing(conn, 12, "2024-03-31", "2024-08-02")
    conn.execute("UPDATE filings SET type='13F-HR/A' WHERE filing_id=12")
    _add_holding(conn, 12, "AAA000000", "AAA", 6_000_000, "2024-08-02T12:00:00Z")
    conn.commit()
    report = run_backtest(
        conn,
        1,
        date(2024, 1, 1),
        date(2024, 12, 31),
        price_adapter=_adapter(conn),
        entry_lag_days=1,
        holding_period_days=91,
    )
    rows = conn.execute(
        "SELECT ticker, entry_date FROM backtest_results WHERE run_id=? AND ticker=? ORDER BY entry_date",
        (report.run_id, "BBB"),
    ).fetchall()
    assert [(r["ticker"], r["entry_date"]) for r in rows] == [("BBB", "2024-08-02")]
    assert [p.ticker for p in report.positions] == ["AAA", "BBB"]
    assert report.period_returns == pytest.approx([0.20, 0.10])
    assert report.total_return == pytest.approx(0.32)


def test_current_period_amendment_selects_only_newly_disclosed_security(tmp_path):
    """#1994 named amendment: select_new_buys ignores unchanged sleeves on amendments."""
    conn = _two_quarter_fixture(tmp_path)
    _add_filing(conn, 12, "2024-06-30", "2024-08-03")
    conn.execute("UPDATE filings SET type='13F-HR/A' WHERE filing_id=12")
    for cusip, ticker, value in [
        ("AAA000000", "AAA", 6_000_000),
        ("BBB000000", "BBB", 10_000_000),
        ("CCC000000", "CCC", 4_000_000),
    ]:
        _add_holding(conn, 12, cusip, ticker, value, "2024-08-03T12:00:00Z")
    conn.commit()
    selected = select_new_buys(conn, 1, date(2024, 8, 3), date(2024, 8, 1))
    assert [(r["resolved_ticker"], r["value_usd"]) for r in selected] == [("CCC", 4_000_000)]


def test_empty_visible_period_preserves_reentry_and_persisted_returns(tmp_path):
    conn = _three_quarter_reentry_fixture(tmp_path)
    conn.execute("DELETE FROM holdings WHERE filing_id=11")
    conn.commit()
    selected = select_new_buys(conn, 1, date(2024, 11, 1), date(2024, 8, 1))
    assert [row["resolved_ticker"] for row in selected] == ["AAA"]
    prices = {ticker: dict(values) for ticker, values in PRICES.items()}
    prices["AAA"].update({date(2024, 11, 2): 100, date(2025, 2, 1): 130})
    prices["SPY"].update({date(2024, 11, 2): 110, date(2025, 2, 1): 121})
    report = run_backtest(
        conn,
        1,
        date(2024, 1, 1),
        date(2024, 12, 31),
        price_adapter=_adapter(conn, prices),
        entry_lag_days=1,
        holding_period_days=91,
    )
    rows = conn.execute(
        "SELECT ticker, entry_date FROM backtest_results WHERE run_id=? ORDER BY entry_date",
        (report.run_id,),
    ).fetchall()
    assert [(row["ticker"], row["entry_date"]) for row in rows] == [
        ("AAA", "2024-05-02"),
        ("AAA", "2024-11-02"),
    ]
    assert report.total_return == pytest.approx(1.2 * 1.3 - 1)


def test_latest_visible_empty_period_does_not_buy_old_holdings(tmp_path):
    conn = _three_quarter_reentry_fixture(tmp_path)
    conn.execute("DELETE FROM holdings WHERE filing_id=12")
    conn.commit()
    assert select_new_buys(conn, 1, date(2024, 11, 1), None) == []


def test_future_empty_filing_does_not_hide_current_reentry(tmp_path):
    conn = _three_quarter_reentry_fixture(tmp_path)
    _add_filing(conn, 13, "2024-12-31", "2025-02-01")
    conn.commit()
    selected = select_new_buys(conn, 1, date(2024, 11, 1), date(2024, 8, 1))
    assert [row["resolved_ticker"] for row in selected] == ["AAA"]


def test_empty_amendment_replaces_original_period_holdings(tmp_path):
    conn = _three_quarter_reentry_fixture(tmp_path)
    _add_filing(conn, 13, "2024-09-30", "2024-11-02")
    conn.execute("UPDATE filings SET type='13F-HR/A' WHERE filing_id=13")
    conn.commit()
    assert select_new_buys(conn, 1, date(2024, 11, 2), None) == []


def test_not_yet_known_nonempty_filing_is_not_an_empty_period(tmp_path):
    conn = _three_quarter_reentry_fixture(tmp_path)
    conn.execute("UPDATE holdings SET knowledge_time='2024-12-01T12:00:00Z' WHERE filing_id=11")
    conn.commit()
    assert select_new_buys(conn, 1, date(2024, 11, 1), date(2024, 5, 1)) == []


def _connect_with_amendment_payload(tmp_path: Path) -> sqlite3.Connection:
    conn = _connect(tmp_path)
    conn.execute("ALTER TABLE filings ADD COLUMN parsed_payload TEXT")
    conn.commit()
    return conn


def _add_amendment_filing(
    conn: sqlite3.Connection,
    filing_id: int,
    period_end: str,
    filed_date: str,
    *,
    amendment_type: str | None,
) -> None:
    payload = json.dumps({"amendment_type": amendment_type}) if amendment_type is not None else None
    conn.execute(
        "INSERT INTO filings(filing_id, manager_id, type, period_end, filed_date, source, parsed_payload) "
        "VALUES (?, 1, '13F-HR/A', ?, ?, 'us', ?)",
        (filing_id, period_end, filed_date, payload),
    )


def test_new_holdings_amendment_preserves_baseline_across_adjacent_periods(tmp_path):
    """#2100: NEW HOLDINGS amendment preserves baseline A, adds B, and prevents false Q2 buy of A."""
    conn = _connect_with_amendment_payload(tmp_path)
    _add_filing(conn, 10, "2024-03-31", "2024-05-01")
    _add_holding(conn, 10, "AAA000000", "AAA", 5_000_000.0, "2024-05-01T12:00:00Z")
    _add_amendment_filing(conn, 11, "2024-03-31", "2024-05-10", amendment_type="NEW HOLDINGS")
    _add_holding(conn, 11, "BBB000000", "BBB", 4_000_000.0, "2024-05-10T12:00:00Z")
    _add_filing(conn, 12, "2024-06-30", "2024-08-01")
    _add_holding(conn, 12, "AAA000000", "AAA", 5_500_000.0, "2024-08-01T12:00:00Z")
    conn.commit()

    # Before amendment: only baseline A is visible.
    assert visible_reporting_filings(conn, 1, date(2024, 5, 1)) == {date(2024, 3, 31): (10,)}
    assert {r["resolved_ticker"] for r in visible_holdings(conn, 1, date(2024, 5, 1))} == {"AAA"}
    assert [r["resolved_ticker"] for r in select_new_buys(conn, 1, date(2024, 5, 1), None)] == [
        "AAA"
    ]

    # After NEW HOLDINGS amendment: both A and B are visible; only newly disclosed B is bought.
    assert visible_reporting_filings(conn, 1, date(2024, 5, 10)) == {date(2024, 3, 31): (10, 11)}
    assert {r["resolved_ticker"] for r in visible_holdings(conn, 1, date(2024, 5, 10))} == {
        "AAA",
        "BBB",
    }
    assert [
        r["resolved_ticker"] for r in select_new_buys(conn, 1, date(2024, 5, 10), date(2024, 5, 1))
    ] == ["BBB"]

    # At Q2: unchanged A from Q1 baseline must NOT trigger a Q2 new buy.
    assert visible_reporting_filings(conn, 1, date(2024, 8, 1)) == {
        date(2024, 3, 31): (10, 11),
        date(2024, 6, 30): (12,),
    }
    assert select_new_buys(conn, 1, date(2024, 8, 1), date(2024, 5, 10)) == []

    # A genuine Q2 new position C is still selected while unchanged A is ignored.
    _add_holding(conn, 12, "CCC000000", "CCC", 3_000_000.0, "2024-08-01T12:00:00Z")
    conn.commit()
    assert [
        r["resolved_ticker"] for r in select_new_buys(conn, 1, date(2024, 8, 1), date(2024, 5, 10))
    ] == ["CCC"]


def test_chained_new_holdings_amendments_accumulate_and_exclude_future_and_superseded(tmp_path):
    """#2100: Chained NEW HOLDINGS accumulate; future additions and superseded rows stay out."""
    conn = _connect_with_amendment_payload(tmp_path)
    _add_filing(conn, 10, "2024-03-31", "2024-05-01")
    _add_holding(conn, 10, "AAA000000", "AAA", 5_000_000.0, "2024-05-01T12:00:00Z")
    conn.execute(
        "INSERT INTO holdings(filing_id, cusip, resolved_ticker, name_of_issuer, shares, "
        "value_usd, knowledge_time, superseded_at) "
        "VALUES (10, 'SUP000000', 'SUP', 'Superseded Corp', 1000, 2000000.0, "
        "'2024-05-01T12:00:00Z', '2024-05-08T00:00:00Z')"
    )
    _add_amendment_filing(conn, 11, "2024-03-31", "2024-05-10", amendment_type="NEW HOLDINGS")
    _add_holding(conn, 11, "BBB000000", "BBB", 4_000_000.0, "2024-05-10T12:00:00Z")
    _add_amendment_filing(conn, 12, "2024-03-31", "2024-05-15", amendment_type="NEW HOLDINGS")
    _add_holding(conn, 12, "CCC000000", "CCC", 3_000_000.0, "2024-05-15T12:00:00Z")
    # Future-filed addition and same-day-filed but future-known addition.
    _add_amendment_filing(conn, 13, "2024-03-31", "2024-05-20", amendment_type="NEW HOLDINGS")
    _add_holding(conn, 13, "FUT000000", "FUT", 6_000_000.0, "2024-05-20T12:00:00Z")
    _add_amendment_filing(conn, 14, "2024-03-31", "2024-05-15", amendment_type="NEW HOLDINGS")
    _add_holding(conn, 14, "LAT000000", "LATE", 7_000_000.0, "2024-05-16T00:00:00Z")
    _add_filing(conn, 15, "2024-06-30", "2024-08-01")
    for cusip, ticker, value in [
        ("AAA000000", "AAA", 5_100_000.0),
        ("BBB000000", "BBB", 4_100_000.0),
        ("CCC000000", "CCC", 3_100_000.0),
        ("SUP000000", "SUP", 2_500_000.0),
    ]:
        _add_holding(conn, 15, cusip, ticker, value, "2024-08-01T12:00:00Z")
    conn.commit()

    assert visible_reporting_filings(conn, 1, date(2024, 5, 15)) == {
        date(2024, 3, 31): (10, 11, 12)
    }
    assert {r["resolved_ticker"] for r in visible_holdings(conn, 1, date(2024, 5, 15))} == {
        "AAA",
        "BBB",
        "CCC",
    }
    assert [
        r["resolved_ticker"] for r in select_new_buys(conn, 1, date(2024, 5, 15), date(2024, 5, 10))
    ] == ["CCC"]

    # At Q2, AAA/BBB/CCC are carried from the Q1 chain; SUP was superseded out of Q1 so it is new.
    assert [
        r["resolved_ticker"] for r in select_new_buys(conn, 1, date(2024, 8, 1), date(2024, 5, 15))
    ] == ["SUP"]


def test_replacement_restatement_removes_omitted_positions_before_later_additions(tmp_path):
    """#2100: RESTATEMENT drops omitted baseline rows; later NEW HOLDINGS accumulate on top."""
    conn = _connect_with_amendment_payload(tmp_path)
    _add_filing(conn, 10, "2024-03-31", "2024-05-01")
    _add_holding(conn, 10, "AAA000000", "AAA", 5_000_000.0, "2024-05-01T12:00:00Z")
    _add_holding(conn, 10, "OMT000000", "OMITTED", 4_000_000.0, "2024-05-01T12:00:00Z")
    # Replacement restatement omits OMITTED without requiring superseded_at on filing 10.
    _add_amendment_filing(conn, 11, "2024-03-31", "2024-05-05", amendment_type="RESTATEMENT")
    _add_holding(conn, 11, "AAA000000", "AAA", 5_000_000.0, "2024-05-05T12:00:00Z")
    # Later NEW HOLDINGS adds BBB on top of restatement 11 (not original 10).
    _add_amendment_filing(conn, 12, "2024-03-31", "2024-05-10", amendment_type="NEW HOLDINGS")
    _add_holding(conn, 12, "BBB000000", "BBB", 3_500_000.0, "2024-05-10T12:00:00Z")
    _add_filing(conn, 13, "2024-06-30", "2024-08-01")
    for cusip, ticker, value in [
        ("AAA000000", "AAA", 5_200_000.0),
        ("BBB000000", "BBB", 3_600_000.0),
        ("OMT000000", "OMITTED", 4_100_000.0),
    ]:
        _add_holding(conn, 13, cusip, ticker, value, "2024-08-01T12:00:00Z")
    conn.commit()

    assert visible_reporting_filings(conn, 1, date(2024, 5, 5)) == {date(2024, 3, 31): (11,)}
    assert {r["resolved_ticker"] for r in visible_holdings(conn, 1, date(2024, 5, 5))} == {"AAA"}

    assert visible_reporting_filings(conn, 1, date(2024, 5, 10)) == {date(2024, 3, 31): (11, 12)}
    assert {r["resolved_ticker"] for r in visible_holdings(conn, 1, date(2024, 5, 10))} == {
        "AAA",
        "BBB",
    }
    assert [
        r["resolved_ticker"] for r in select_new_buys(conn, 1, date(2024, 5, 10), date(2024, 5, 5))
    ] == ["BBB"]

    # Q2 selects only OMITTED because Q1 restatement removed it while keeping AAA and adding BBB.
    assert [
        r["resolved_ticker"] for r in select_new_buys(conn, 1, date(2024, 8, 1), date(2024, 5, 10))
    ] == ["OMITTED"]

    # An undeclared later 13F-HR/A replaces the entire prior chain (10, 11, 12).
    _add_amendment_filing(conn, 14, "2024-03-31", "2024-05-20", amendment_type=None)
    _add_holding(conn, 14, "DDD000000", "DDD", 6_000_000.0, "2024-05-20T12:00:00Z")
    conn.commit()
    assert visible_reporting_filings(conn, 1, date(2024, 5, 20)) == {date(2024, 3, 31): (14,)}
    assert {r["resolved_ticker"] for r in visible_holdings(conn, 1, date(2024, 5, 20))} == {"DDD"}


def test_same_day_new_holdings_amendment_respects_knowledge_cutoff(tmp_path):
    """#2100: Same-day NEW HOLDINGS addition is invisible before its knowledge cutoff and merges after."""
    conn = _connect_with_amendment_payload(tmp_path)
    _add_filing(conn, 10, "2024-03-31", "2024-05-01")
    _add_holding(conn, 10, "AAA000000", "AAA", 5_000_000.0, "2024-05-01T12:00:00Z")
    _add_amendment_filing(conn, 11, "2024-03-31", "2024-05-01", amendment_type="NEW HOLDINGS")
    _add_holding(conn, 11, "BBB000000", "BBB", 4_000_000.0, "2024-05-01T23:59:59.500000Z")
    conn.commit()

    # On 2024-05-01 (cutoff 23:59:59Z), only baseline A is known; fractional-second addition B is excluded.
    assert visible_reporting_filings(conn, 1, date(2024, 5, 1)) == {date(2024, 3, 31): (10,)}
    assert {r["resolved_ticker"] for r in visible_holdings(conn, 1, date(2024, 5, 1))} == {"AAA"}
    assert [r["resolved_ticker"] for r in select_new_buys(conn, 1, date(2024, 5, 1), None)] == [
        "AAA"
    ]

    # Exact intraday cutoffs agree with point_in_time.holdings_as_of.
    before_addition = datetime(2024, 5, 1, 23, 59, 59, tzinfo=UTC)
    exact_addition = datetime(2024, 5, 1, 23, 59, 59, 500_000, tzinfo=UTC)
    assert {r["cusip"] for r in point_in_time.holdings_as_of(conn, 1, before_addition)} == {
        "AAA000000"
    }
    assert {r["cusip"] for r in point_in_time.holdings_as_of(conn, 1, exact_addition)} == {
        "AAA000000",
        "BBB000000",
    }

    # On 2024-05-02, both same-day filings contribute; only newly visible B is selected.
    assert visible_reporting_filings(conn, 1, date(2024, 5, 2)) == {date(2024, 3, 31): (10, 11)}
    assert {r["resolved_ticker"] for r in visible_holdings(conn, 1, date(2024, 5, 2))} == {
        "AAA",
        "BBB",
    }
    assert [
        r["resolved_ticker"] for r in select_new_buys(conn, 1, date(2024, 5, 2), date(2024, 5, 1))
    ] == ["BBB"]


def test_amendment_type_column_precedence_and_empty_payload_in_backtest(tmp_path):
    """#2100: visible_reporting_filings and visible_holdings honor filings.amendment_type over payload."""
    conn = _connect_with_amendment_payload(tmp_path)
    conn.execute("ALTER TABLE filings ADD COLUMN amendment_type TEXT")
    _add_filing(conn, 10, "2024-03-31", "2024-05-01")
    _add_holding(conn, 10, "AAA000000", "AAA", 5_000_000.0, "2024-05-01T12:00:00Z")
    # Conflicting metadata: column declares RESTATEMENT while payload claims NEW HOLDINGS.
    conn.execute(
        "INSERT INTO filings(filing_id, manager_id, type, period_end, filed_date, source, "
        "amendment_type, parsed_payload) "
        "VALUES (11, 1, '13F-HR/A', '2024-03-31', '2024-05-05', 'us', 'RESTATEMENT', ?)",
        (json.dumps({"amendment_type": "NEW HOLDINGS"}),),
    )
    _add_holding(conn, 11, "BBB000000", "BBB", 4_000_000.0, "2024-05-05T12:00:00Z")
    # Column-only addition: column declares NEW HOLDINGS with empty payload.
    conn.execute(
        "INSERT INTO filings(filing_id, manager_id, type, period_end, filed_date, source, "
        "amendment_type, parsed_payload) "
        "VALUES (12, 1, '13F-HR/A', '2024-03-31', '2024-05-10', 'us', 'NEW HOLDINGS', NULL)"
    )
    _add_holding(conn, 12, "CCC000000", "CCC", 3_000_000.0, "2024-05-10T12:00:00Z")
    _add_filing(conn, 13, "2024-06-30", "2024-08-01")
    for cusip, ticker, value in [
        ("AAA000000", "AAA", 5_100_000.0),
        ("BBB000000", "BBB", 4_100_000.0),
        ("CCC000000", "CCC", 3_100_000.0),
    ]:
        _add_holding(conn, 13, cusip, ticker, value, "2024-08-01T12:00:00Z")
    conn.commit()

    # Conflicting column wins over payload: filing 11 replaces baseline 10 and drops AAA.
    assert visible_reporting_filings(conn, 1, date(2024, 5, 5)) == {date(2024, 3, 31): (11,)}
    assert {r["resolved_ticker"] for r in visible_holdings(conn, 1, date(2024, 5, 5))} == {"BBB"}

    # Column-only NEW HOLDINGS with empty payload accumulates onto restatement 11.
    assert visible_reporting_filings(conn, 1, date(2024, 5, 10)) == {date(2024, 3, 31): (11, 12)}
    assert {r["resolved_ticker"] for r in visible_holdings(conn, 1, date(2024, 5, 10))} == {
        "BBB",
        "CCC",
    }
    assert [
        r["resolved_ticker"] for r in select_new_buys(conn, 1, date(2024, 5, 10), date(2024, 5, 5))
    ] == ["CCC"]

    # At Q2, BBB and CCC carry from Q1 while AAA (dropped by restatement 11) is a genuine new buy.
    assert [
        r["resolved_ticker"] for r in select_new_buys(conn, 1, date(2024, 8, 1), date(2024, 5, 10))
    ] == ["AAA"]


def test_empty_replacement_then_new_holdings_and_empty_addition_preserve_authority(tmp_path):
    """#2100: Empty replacement suppresses prior baseline in prior_date checks; empty NEW HOLDINGS preserves chain."""
    conn = _connect_with_amendment_payload(tmp_path)
    _add_filing(conn, 10, "2024-03-31", "2024-05-01")
    _add_holding(conn, 10, "AAA000000", "AAA", 5_000_000.0, "2024-05-01T12:00:00Z")
    # Empty replacement restatement wipes Q1 baseline AAA as of 2024-05-05.
    _add_amendment_filing(conn, 11, "2024-03-31", "2024-05-05", amendment_type="RESTATEMENT")
    # Later NEW HOLDINGS adds AAA back and introduces BBB.
    _add_amendment_filing(conn, 12, "2024-03-31", "2024-05-10", amendment_type="NEW HOLDINGS")
    _add_holding(conn, 12, "AAA000000", "AAA", 6_000_000.0, "2024-05-10T12:00:00Z")
    _add_holding(conn, 12, "BBB000000", "BBB", 4_000_000.0, "2024-05-10T12:00:00Z")
    # A subsequent empty NEW HOLDINGS amendment must not wipe out filings 11-12.
    _add_amendment_filing(conn, 13, "2024-03-31", "2024-05-12", amendment_type="NEW HOLDINGS")
    _add_filing(conn, 14, "2024-06-30", "2024-08-01")
    _add_holding(conn, 14, "AAA000000", "AAA", 6_100_000.0, "2024-08-01T12:00:00Z")
    _add_holding(conn, 14, "CCC000000", "CCC", 3_000_000.0, "2024-08-01T12:00:00Z")
    conn.commit()

    assert visible_reporting_filings(conn, 1, date(2024, 5, 5)) == {date(2024, 3, 31): (11,)}
    assert select_new_buys(conn, 1, date(2024, 5, 5), date(2024, 5, 1)) == []

    # On 2024-05-10, AAA was NOT visible on prior_date 2024-05-05 (replaced by empty 11),
    # so both AAA and BBB are newly disclosed by filing 12.
    assert visible_reporting_filings(conn, 1, date(2024, 5, 10)) == {date(2024, 3, 31): (11, 12)}
    assert [
        r["resolved_ticker"] for r in select_new_buys(conn, 1, date(2024, 5, 10), date(2024, 5, 5))
    ] == ["AAA", "BBB"]

    # Empty NEW HOLDINGS amendment 13 keeps (11, 12, 13) authoritative and triggers no new buys.
    assert visible_reporting_filings(conn, 1, date(2024, 5, 12)) == {
        date(2024, 3, 31): (11, 12, 13)
    }
    assert select_new_buys(conn, 1, date(2024, 5, 12), date(2024, 5, 10)) == []

    # At Q2, AAA carries from filing 12 (not wiped by empty addition 13); only CCC is bought.
    assert [
        r["resolved_ticker"] for r in select_new_buys(conn, 1, date(2024, 8, 1), date(2024, 5, 12))
    ] == ["CCC"]
