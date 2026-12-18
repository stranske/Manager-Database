import asyncio
import json
import sqlite3
import sys
from datetime import date
from pathlib import Path
from typing import Any, cast

import httpx
import pytest

sys.path.append(str(Path(__file__).resolve().parents[1]))

import etl.attribution_flow as attribution_flow
from api.chat import app
from api.signals import (
    get_manager_attribution,
    query_contrarian_signals,
    query_conviction_scores,
    query_crowded_trades,
)
from etl.attribution_flow import ensure_manager_attribution_table
from tests.route_helpers import route_paths


async def _request(path: str, params: dict[str, Any] | None = None):
    await cast(Any, app.router).startup()
    try:
        transport = httpx.ASGITransport(app=cast(Any, app))
        async with httpx.AsyncClient(
            transport=transport, base_url="http://test", timeout=5.0
        ) as client:
            return await client.get(path, params=params)
    finally:
        await cast(Any, app.router).shutdown()


def _seed_db(db_path: Path) -> None:
    conn = sqlite3.connect(db_path)
    try:
        conn.execute("CREATE TABLE managers (manager_id INTEGER PRIMARY KEY, name TEXT)")
        conn.execute(
            "CREATE TABLE filings (filing_id INTEGER PRIMARY KEY, manager_id INTEGER, type TEXT, filed_date TEXT, period_end TEXT, source TEXT)"
        )
        conn.execute(
            "CREATE TABLE holdings (holding_id INTEGER PRIMARY KEY, filing_id INTEGER, cusip TEXT, name_of_issuer TEXT, shares INTEGER, value_usd REAL, resolved_ticker TEXT)"
        )
        conn.execute(
            "CREATE TABLE conviction_scores (score_id INTEGER PRIMARY KEY, manager_id INTEGER, filing_id INTEGER, cusip TEXT, name_of_issuer TEXT, shares INTEGER, value_usd REAL, conviction_pct REAL, portfolio_weight REAL, computed_at TEXT)"
        )
        conn.execute(
            "CREATE TABLE crowded_trades (crowd_id INTEGER PRIMARY KEY, cusip TEXT, name_of_issuer TEXT, manager_count INTEGER, manager_ids TEXT, total_value_usd REAL, avg_conviction_pct REAL, max_conviction_pct REAL, report_date TEXT, computed_at TEXT)"
        )
        conn.execute(
            "CREATE TABLE contrarian_signals (signal_id INTEGER PRIMARY KEY, manager_id INTEGER, cusip TEXT, name_of_issuer TEXT, direction TEXT, consensus_direction TEXT, manager_delta_shares INTEGER, manager_delta_value REAL, consensus_count INTEGER, report_date TEXT, detected_at TEXT)"
        )
        conn.executemany(
            "INSERT INTO managers(manager_id, name) VALUES (?, ?)",
            [(1, "Alpha Partners"), (2, "Zulu Capital"), (3, "Gamma Capital")],
        )
        conn.executemany(
            "INSERT INTO filings(filing_id, manager_id, type, filed_date, period_end, source) VALUES (?, ?, ?, ?, ?, ?)",
            [
                (10, 1, "13F-HR", "2024-05-15", "2024-03-31", "edgar"),
                (11, 1, "13F-HR", "2024-02-15", "2023-12-31", "edgar"),
                (20, 2, "13F-HR", "2024-05-15", "2024-03-31", "edgar"),
            ],
        )
        conn.executemany(
            "INSERT INTO holdings(holding_id, filing_id, cusip, name_of_issuer, shares, value_usd, resolved_ticker) VALUES (?, ?, ?, ?, ?, ?, ?)",
            [
                (1, 10, "AAA111111", "Example Corp", 100, 3000.0, "EXM"),
                (2, 10, "BBB222222", "Second Corp", 75, 1500.0, "SCN"),
                (3, 20, "AAA111111", "Example Corp", 40, 800.0, "EXM"),
            ],
        )
        conn.executemany(
            "INSERT INTO conviction_scores(score_id, manager_id, filing_id, cusip, name_of_issuer, shares, value_usd, conviction_pct, portfolio_weight, computed_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [
                (
                    101,
                    1,
                    10,
                    "AAA111111",
                    "Example Corp",
                    100,
                    3000.0,
                    66.67,
                    0.6667,
                    "2024-05-16T00:00:00",
                ),
                (
                    102,
                    1,
                    10,
                    "BBB222222",
                    "Second Corp",
                    75,
                    1500.0,
                    33.33,
                    0.3333,
                    "2024-05-16T00:00:00",
                ),
                (
                    103,
                    1,
                    11,
                    "OLD000001",
                    "Legacy Corp",
                    10,
                    200.0,
                    100.0,
                    1.0,
                    "2024-02-16T00:00:00",
                ),
            ],
        )
        conn.executemany(
            "INSERT INTO crowded_trades(crowd_id, cusip, name_of_issuer, manager_count, manager_ids, total_value_usd, avg_conviction_pct, max_conviction_pct, report_date, computed_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [
                (
                    201,
                    "AAA111111",
                    "Example Corp",
                    3,
                    "[1, 2, 3]",
                    4200.0,
                    22.25,
                    66.67,
                    "2024-05-01",
                    "2024-05-01T08:00:00",
                ),
                (
                    202,
                    "BBB222222",
                    "Second Corp",
                    2,
                    "[1, 2]",
                    2100.0,
                    19.10,
                    33.33,
                    "2024-05-01",
                    "2024-05-01T08:00:00",
                ),
                (
                    203,
                    "OLD000001",
                    "Legacy Corp",
                    4,
                    "[1, 2, 3, 4]",
                    1800.0,
                    14.00,
                    20.00,
                    "2024-02-01",
                    "2024-02-01T08:00:00",
                ),
            ],
        )
        conn.executemany(
            "INSERT INTO contrarian_signals(signal_id, manager_id, cusip, name_of_issuer, direction, consensus_direction, manager_delta_shares, manager_delta_value, consensus_count, report_date, detected_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [
                (
                    301,
                    1,
                    "AAA111111",
                    "Example Corp",
                    "SELL",
                    "BUY",
                    -100,
                    -2500.0,
                    4,
                    "2024-05-01",
                    "2024-05-01T09:00:00",
                ),
                (
                    302,
                    2,
                    "BBB222222",
                    "Second Corp",
                    "BUY",
                    "SELL",
                    80,
                    1200.0,
                    3,
                    "2024-05-01",
                    "2024-05-01T09:30:00",
                ),
            ],
        )
        conn.commit()
    finally:
        conn.close()


def test_signals_router_is_registered(tmp_path, monkeypatch):
    db_path = tmp_path / "signals.db"
    _seed_db(db_path)
    monkeypatch.setenv("DB_PATH", str(db_path))

    expected_paths = {
        "/api/signals/attribution/{manager_id}",
        "/api/signals/crowded",
        "/api/signals/contrarian",
        "/api/signals/conviction/{manager_id}",
    }
    assert expected_paths.issubset(route_paths(app.routes))

    openapi = app.openapi()
    for path in expected_paths:
        assert "Signals" in next(iter(openapi["paths"][path].values()))["tags"]


def test_get_crowded_trades_filters_by_report_date_and_threshold(tmp_path, monkeypatch):
    db_path = tmp_path / "signals.db"
    _seed_db(db_path)
    monkeypatch.setenv("DB_PATH", str(db_path))

    response = asyncio.run(
        _request(
            "/api/signals/crowded",
            params={"report_date": "2024-05-01", "min_managers": 3},
        )
    )
    assert response.status_code == 200
    payload = response.json()
    assert [item["cusip"] for item in payload] == ["AAA111111"]
    assert payload[0]["manager_names"] == ["Alpha Partners", "Zulu Capital", "Gamma Capital"]


def test_crowded_trades_drops_non_finite_values(tmp_path, monkeypatch):
    db_path = tmp_path / "signals.db"
    _seed_db(db_path)
    conn = sqlite3.connect(db_path)
    try:
        conn.execute(
            "INSERT INTO crowded_trades(crowd_id, cusip, name_of_issuer, manager_count, manager_ids, total_value_usd, avg_conviction_pct, max_conviction_pct, report_date, computed_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                204,
                "INF000001",
                "Infinite Corp",
                4,
                "[1, 2, 3]",
                float("inf"),
                float("-inf"),
                20.0,
                "2024-05-01",
                "2024-05-01T08:00:00",
            ),
        )
        conn.commit()

        rows = query_crowded_trades(conn, report_date=None)
        infinite_row = next(row for row in rows if row.cusip == "INF000001")
        assert infinite_row.total_value_usd is None
        assert infinite_row.avg_conviction_pct is None
    finally:
        conn.close()

    monkeypatch.setenv("DB_PATH", str(db_path))
    response = asyncio.run(_request("/api/signals/crowded"))

    assert response.status_code == 200
    payload = next(item for item in response.json() if item["cusip"] == "INF000001")
    assert payload["total_value_usd"] is None
    assert payload["avg_conviction_pct"] is None


def test_get_contrarian_signals_filters_by_manager(tmp_path, monkeypatch):
    db_path = tmp_path / "signals.db"
    _seed_db(db_path)
    monkeypatch.setenv("DB_PATH", str(db_path))

    response = asyncio.run(
        _request(
            "/api/signals/contrarian",
            params={"report_date": "2024-05-01", "manager_id": 1},
        )
    )
    assert response.status_code == 200
    payload = response.json()
    assert len(payload) == 1
    assert payload[0]["manager_name"] == "Alpha Partners"
    assert payload[0]["consensus_direction"] == "BUY"


def test_contrarian_signals_drops_non_finite_values(tmp_path, monkeypatch):
    db_path = tmp_path / "signals.db"
    _seed_db(db_path)
    conn = sqlite3.connect(db_path)
    try:
        conn.execute(
            "UPDATE contrarian_signals SET manager_delta_value = ? WHERE signal_id = 301",
            (float("inf"),),
        )
        conn.commit()

        rows = query_contrarian_signals(conn, report_date=None)
        infinite_row = next(row for row in rows if row.cusip == "AAA111111")
        assert infinite_row.delta_value is None
    finally:
        conn.close()

    monkeypatch.setenv("DB_PATH", str(db_path))
    response = asyncio.run(_request("/api/signals/contrarian"))

    assert response.status_code == 200
    payload = next(item for item in response.json() if item["cusip"] == "AAA111111")
    assert payload["delta_value"] is None


def test_get_conviction_scores_defaults_to_latest_filing(tmp_path, monkeypatch):
    db_path = tmp_path / "signals.db"
    _seed_db(db_path)
    monkeypatch.setenv("DB_PATH", str(db_path))

    response = asyncio.run(
        _request(
            "/api/signals/conviction/1",
            params={"min_conviction_pct": 40},
        )
    )
    assert response.status_code == 200
    payload = response.json()
    assert [item["cusip"] for item in payload] == ["AAA111111"]
    assert payload[0]["conviction_pct"] == 66.67


def test_conviction_scores_rejects_non_finite_min_conviction_pct(tmp_path, monkeypatch):
    db_path = tmp_path / "signals.db"
    _seed_db(db_path)
    monkeypatch.setenv("DB_PATH", str(db_path))

    for invalid_value in ("not-a-number", "-0.01", "nan", "inf", "100.01"):
        response = asyncio.run(
            _request(
                "/api/signals/conviction/1",
                params={"min_conviction_pct": invalid_value},
            )
        )

        assert response.status_code == 422
        assert any(
            error["loc"] == ["query", "min_conviction_pct"] for error in response.json()["detail"]
        )

    for valid_value in ("0", "0.5", "100"):
        finite_response = asyncio.run(
            _request(
                "/api/signals/conviction/1",
                params={"min_conviction_pct": valid_value},
            )
        )
        assert finite_response.status_code == 200

    parameter = next(
        parameter
        for parameter in app.openapi()["paths"]["/api/signals/conviction/{manager_id}"]["get"][
            "parameters"
        ]
        if parameter["name"] == "min_conviction_pct"
    )
    assert parameter["schema"]["type"] == "number"
    assert parameter["schema"]["minimum"] == 0.0
    assert parameter["schema"]["maximum"] == 100.0


def test_query_conviction_scores_rejects_invalid_minimums():
    for invalid_value in (float("nan"), float("inf"), -0.01, 100.01):
        with pytest.raises(ValueError, match="finite and between 0 and 100"):
            query_conviction_scores(None, 1, min_conviction_pct=invalid_value)


def test_get_conviction_scores_exposes_optional_short_interest_context(tmp_path, monkeypatch):
    db_path = tmp_path / "signals.db"
    _seed_db(db_path)
    conn = sqlite3.connect(db_path)
    conn.execute(
        "CREATE TABLE short_interest (metric_id INTEGER PRIMARY KEY, ticker TEXT, cusip TEXT, short_interest REAL, float_shares REAL, short_interest_pct REAL, report_date TEXT, source TEXT)"
    )
    conn.execute(
        "INSERT INTO short_interest VALUES (1, 'EXM', 'AAA111111', 200, 1000, 20.0, '2024-05-01', 'finra')"
    )
    conn.commit()
    conn.close()
    monkeypatch.setenv("DB_PATH", str(db_path))

    response = asyncio.run(_request("/api/signals/conviction/1"))
    assert response.status_code == 200
    payload = response.json()
    assert payload[0]["short_interest_pct"] == 20.0
    assert payload[0]["short_interest_report_date"] == "2024-05-01"
    assert payload[0]["short_interest_source"] == "finra"


def test_conviction_scores_drop_non_finite_values(tmp_path, monkeypatch):
    db_path = tmp_path / "signals.db"
    _seed_db(db_path)
    conn = sqlite3.connect(db_path)
    try:
        conn.execute(
            "UPDATE conviction_scores "
            "SET value_usd = ?, conviction_pct = ?, portfolio_weight = ? "
            "WHERE score_id = 101",
            (float("inf"), float("inf"), float("inf")),
        )
        conn.execute(
            "CREATE TABLE short_interest (metric_id INTEGER PRIMARY KEY, ticker TEXT, "
            "cusip TEXT, short_interest REAL, float_shares REAL, short_interest_pct REAL, "
            "report_date TEXT, source TEXT)"
        )
        conn.execute(
            "INSERT INTO short_interest VALUES "
            "(1, 'EXM', 'AAA111111', 200, 1000, ?, '2024-05-01', 'finra')",
            (float("inf"),),
        )
        conn.commit()

        rows = query_conviction_scores(conn, 1)
        infinite_row = next(row for row in rows if row.cusip == "AAA111111")
        assert infinite_row.value_usd is None
        assert infinite_row.conviction_pct is None
        assert infinite_row.portfolio_weight is None
        assert infinite_row.short_interest_pct is None
    finally:
        conn.close()

    monkeypatch.setenv("DB_PATH", str(db_path))
    response = asyncio.run(_request("/api/signals/conviction/1"))

    assert response.status_code == 200
    payload = next(item for item in response.json() if item["cusip"] == "AAA111111")
    assert payload["value_usd"] is None
    assert payload["conviction_pct"] is None
    assert payload["portfolio_weight"] is None
    assert payload["short_interest_pct"] is None


def _seed_attribution_cli_fixture(db_path: Path) -> Path:
    """Minimal bitemporal holdings plus acceptance fixture prices for the CLI path."""
    prices = {
        "AAA": {date(2024, 5, 1): 100.0, date(2024, 8, 1): 130.0},
        "BBB": {date(2024, 5, 1): 50.0, date(2024, 8, 1): 40.0},
    }
    prices_path = db_path.parent / "attribution-prices.json"
    prices_path.write_text(
        json.dumps(
            {
                ticker: {day.isoformat(): close for day, close in series.items()}
                for ticker, series in prices.items()
            }
        ),
        encoding="utf-8",
    )
    conn = sqlite3.connect(db_path)
    try:
        conn.execute("CREATE TABLE managers (manager_id INTEGER PRIMARY KEY, name TEXT)")
        conn.execute(
            "CREATE TABLE filings (filing_id INTEGER PRIMARY KEY, manager_id INTEGER NOT NULL, "
            "type TEXT NOT NULL, period_end TEXT, filed_date TEXT, source TEXT NOT NULL)"
        )
        conn.execute(
            "CREATE TABLE holdings (holding_id INTEGER PRIMARY KEY AUTOINCREMENT, filing_id INTEGER "
            "NOT NULL, cusip TEXT, resolved_ticker TEXT, name_of_issuer TEXT, shares INTEGER, "
            "value_usd REAL, knowledge_time TEXT NOT NULL, superseded_at TEXT, version INTEGER "
            "NOT NULL DEFAULT 1)"
        )
        conn.execute("INSERT INTO managers(manager_id, name) VALUES (1, 'Alpha Partners')")
        conn.execute(
            "INSERT INTO filings(filing_id, manager_id, type, period_end, filed_date, source) "
            "VALUES (10, 1, '13F-HR', '2024-03-31', '2024-05-01', 'us')"
        )
        conn.executemany(
            "INSERT INTO holdings(filing_id, cusip, resolved_ticker, name_of_issuer, shares, "
            "value_usd, knowledge_time) VALUES (?, ?, ?, ?, ?, ?, ?)",
            [
                (10, "AAA000000", "AAA", "AAA Corp", 1000, 5_000_000.0, "2024-05-01T12:00:00Z"),
                (10, "BBB000000", "BBB", "BBB Corp", 2000, 3_000_000.0, "2024-05-01T12:00:00Z"),
            ],
        )
        conn.commit()
    finally:
        conn.close()
    return prices_path


def test_cli_fixture_persists_attribution_for_signals_readback(tmp_path, monkeypatch, capsys):
    db_path = tmp_path / "attribution-cli.db"
    prices_path = _seed_attribution_cli_fixture(db_path)
    monkeypatch.delenv("DB_URL", raising=False)
    monkeypatch.setenv("DB_PATH", str(db_path))

    assert (
        attribution_flow.main(
            [
                "--manager-id",
                "1",
                "--as-of",
                "2024-08-01",
                "--prices-json",
                str(prices_path),
                "--db-path",
                str(db_path),
            ]
        )
        == 0
    )
    summary = json.loads(capsys.readouterr().out)
    assert summary["rows_persisted"] == 2
    assert summary["realized_return"] == pytest.approx(0.05)

    response = asyncio.run(
        _request("/api/signals/attribution/1", params={"as_of_date": "2024-08-01"})
    )
    assert response.status_code == 200
    payload = response.json()
    assert payload["as_of_date"] == "2024-08-01"
    assert payload["realized_return"] == pytest.approx(0.05)
    assert payload["hit_rate"] == pytest.approx(0.5)
    assert payload["positions"] == 2
    by_ticker = {row["ticker"]: row for row in payload["rows"]}
    assert by_ticker["AAA"]["position_return"] == pytest.approx(0.30)
    assert by_ticker["BBB"]["position_return"] == pytest.approx(-0.20)


def test_manager_attribution_drops_non_finite_rows_and_overflow(tmp_path, monkeypatch):
    db_path = tmp_path / "signals.db"
    conn = sqlite3.connect(db_path)
    try:
        ensure_manager_attribution_table(conn)
        conn.executemany(
            "INSERT INTO manager_attribution(manager_id, disclosure_date, as_of_date, "
            "security_key, position_return, value_usd, status) "
            "VALUES (1, '2024-05-01', '2024-08-01', ?, ?, ?, 'filled')",
            [
                ("AAA", 1e308, 100.0),
                ("BBB", 1e308, 200.0),
                ("INF", float("inf"), float("inf")),
            ],
        )
        conn.commit()
    finally:
        conn.close()

    monkeypatch.setenv("DB_PATH", str(db_path))
    response_model = get_manager_attribution(1, limit=200)
    assert response_model.realized_return is None
    assert response_model.hit_rate == 1.0

    response = asyncio.run(_request("/api/signals/attribution/1"))

    assert response.status_code == 200
    payload = response.json()
    assert payload["realized_return"] is None
    assert payload["hit_rate"] == 1.0
    infinite_row = next(item for item in payload["rows"] if item["security_key"] == "INF")
    assert infinite_row["position_return"] is None
    assert infinite_row["value_usd"] is None


def test_signals_endpoints_return_empty_arrays_for_missing_data(tmp_path, monkeypatch):
    db_path = tmp_path / "signals.db"
    _seed_db(db_path)
    monkeypatch.setenv("DB_PATH", str(db_path))

    crowded = asyncio.run(_request("/api/signals/crowded", params={"report_date": "2023-01-01"}))
    contrarian = asyncio.run(
        _request("/api/signals/contrarian", params={"report_date": "2023-01-01", "manager_id": 99})
    )
    conviction = asyncio.run(_request("/api/signals/conviction/99"))

    assert crowded.status_code == 200 and crowded.json() == []
    assert contrarian.status_code == 200 and contrarian.json() == []
    assert conviction.status_code == 200 and conviction.json() == []


def test_get_contrarian_signals_supports_sqlite_managers_id_shape(tmp_path, monkeypatch):
    db_path = tmp_path / "signals_legacy.db"
    conn = sqlite3.connect(db_path)
    try:
        conn.execute("CREATE TABLE managers (id INTEGER PRIMARY KEY, name TEXT)")
        conn.execute(
            "CREATE TABLE contrarian_signals (signal_id INTEGER PRIMARY KEY, manager_id INTEGER, cusip TEXT, name_of_issuer TEXT, direction TEXT, consensus_direction TEXT, manager_delta_shares INTEGER, manager_delta_value REAL, consensus_count INTEGER, report_date TEXT, detected_at TEXT)"
        )
        conn.execute("INSERT INTO managers(id, name) VALUES (1, 'Legacy Manager')")
        conn.execute(
            "INSERT INTO contrarian_signals(signal_id, manager_id, cusip, name_of_issuer, direction, consensus_direction, manager_delta_shares, manager_delta_value, consensus_count, report_date, detected_at) VALUES (1, 1, 'AAA111111', 'Example Corp', 'SELL', 'BUY', -10, -250.0, 3, '2024-05-01', '2024-05-01T09:00:00')"
        )
        conn.commit()
    finally:
        conn.close()

    monkeypatch.setenv("DB_PATH", str(db_path))
    response = asyncio.run(
        _request("/api/signals/contrarian", params={"report_date": "2024-05-01"})
    )

    assert response.status_code == 200
    payload = response.json()
    assert payload[0]["manager_name"] == "Legacy Manager"
