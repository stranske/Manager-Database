"""Signal-alpha backtest harness over point-in-time holdings (#1464 / design #1401).

Replays a strategy against ``holdings_as_of`` snapshots, enters each selected
position after a disclosure lag, and reports return, risk, turnover and price
coverage. Results land in ``backtest_runs`` and
``backtest_results``.

INTERNAL USE ONLY: prices come from a free provider under the #1464 owner
decision. Only derived statistics may leave this module.
"""

from __future__ import annotations

import json
import logging
import math
import sqlite3
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from statistics import stdev
from typing import Any

from adapters.base import get_placeholder, get_table_columns
from adapters.prices import PriceAdapter
from etl.point_in_time import (
    _as_of_literal,
    _instant_compare_sql,
    holdings_as_of,
    resolve_period_contributing_filings,
)
from utils.numeric import finite_float_or_none

logger = logging.getLogger(__name__)

DEFAULT_STRATEGY = "high_conviction_new_buys"
DEFAULT_ENTRY_LAG_DAYS = 1
DEFAULT_HOLDING_PERIOD_DAYS = 91
DEFAULT_TOP_N = 10
DEFAULT_BENCHMARK = "SPY"
PERIODS_PER_YEAR = 4.0
RUN_METRIC_COLUMNS = (
    "average_position_return",
    "volatility",
    "max_drawdown",
    "turnover",
    "coverage_rate",
)


def _is_missing_postgres_table_error(exc: Exception) -> bool:
    message = str(exc)
    return (
        "does not exist" in message
        or getattr(exc, "pgcode", None) == "42P01"
        or "UndefinedTable" in exc.__class__.__name__
    )


def ensure_backtest_tables(conn: Any) -> None:
    """Create backtest tables on SQLite; fail fast when Postgres has no schema."""
    if isinstance(conn, sqlite3.Connection):
        conn.execute("""CREATE TABLE IF NOT EXISTS backtest_runs (
                run_id INTEGER PRIMARY KEY,
                strategy TEXT NOT NULL,
                manager_id INTEGER,
                start_date DATE NOT NULL,
                end_date DATE NOT NULL,
                entry_lag_days INTEGER NOT NULL DEFAULT 0,
                holding_period_days INTEGER NOT NULL DEFAULT 91,
                benchmark_ticker TEXT,
                price_source TEXT,
                periods INTEGER NOT NULL DEFAULT 0,
                positions INTEGER NOT NULL DEFAULT 0,
                positions_skipped INTEGER NOT NULL DEFAULT 0,
                total_return REAL,
                annualized_return REAL,
                sharpe REAL,
                hit_rate REAL,
                benchmark_total_return REAL,
                excess_return REAL,
                average_position_return REAL,
                volatility REAL,
                max_drawdown REAL,
                turnover REAL,
                coverage_rate REAL,
                params_json TEXT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )""")
        conn.execute("""CREATE TABLE IF NOT EXISTS backtest_results (
                result_id INTEGER PRIMARY KEY,
                run_id INTEGER NOT NULL REFERENCES backtest_runs(run_id) ON DELETE CASCADE,
                decision_date DATE NOT NULL,
                entry_date DATE NOT NULL,
                exit_date DATE NOT NULL,
                ticker TEXT,
                cusip TEXT,
                entry_price REAL,
                exit_price REAL,
                position_return REAL,
                benchmark_return REAL,
                excess_return REAL,
                weight REAL,
                status TEXT NOT NULL DEFAULT 'filled',
                skip_reason TEXT,
                source_filing_id INTEGER,
                source_holding_id INTEGER,
                event_period DATE,
                source_knowledge_time TIMESTAMP,
                applied_cutoff TIMESTAMP
            )""")
        # CREATE TABLE does not evolve databases created by earlier harness versions.
        run_columns = get_table_columns(conn, "backtest_runs")
        for name in RUN_METRIC_COLUMNS:
            if name in run_columns:
                continue
            try:
                conn.execute(f"ALTER TABLE backtest_runs ADD COLUMN {name} REAL")
            except sqlite3.OperationalError as exc:
                # A concurrent writer may have added this column since introspection.
                if not str(exc).startswith("duplicate column name:"):
                    raise
        columns = get_table_columns(conn, "backtest_results")
        for name, column_type in (
            ("source_filing_id", "INTEGER"),
            ("source_holding_id", "INTEGER"),
            ("event_period", "DATE"),
            ("source_knowledge_time", "TIMESTAMP"),
            ("applied_cutoff", "TIMESTAMP"),
        ):
            if name not in columns:
                conn.execute(f"ALTER TABLE backtest_results ADD COLUMN {name} {column_type}")
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_backtest_results_run ON backtest_results(run_id)"
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_backtest_runs_strategy "
            "ON backtest_runs(strategy, created_at)"
        )
        return

    for table in ("backtest_runs", "backtest_results"):
        try:
            conn.execute(f"SELECT 1 FROM {table} LIMIT 1")
        except Exception as exc:
            if _is_missing_postgres_table_error(exc):
                raise RuntimeError(
                    f"{table} table is missing on Postgres; apply schema migrations first"
                ) from exc
            raise


@dataclass
class Position:
    """One security selected by the strategy at a decision date."""

    decision_date: date
    entry_date: date
    exit_date: date
    ticker: str | None
    cusip: str | None
    weight: float | None = None
    entry_price: float | None = None
    exit_price: float | None = None
    position_return: float | None = None
    benchmark_return: float | None = None
    excess_return: float | None = None
    status: str = "filled"
    skip_reason: str | None = None
    source_filing_id: int | None = None
    source_holding_id: int | None = None
    event_period: date | None = None
    source_knowledge_time: datetime | None = None
    applied_cutoff: datetime | None = None


@dataclass
class BacktestReport:
    """Aggregate outcome of a backtest run."""

    strategy: str
    manager_id: int | None
    start_date: date
    end_date: date
    periods: int = 0
    period_returns: list[float] = field(default_factory=list)
    positions: list[Position] = field(default_factory=list)
    total_return: float | None = None
    annualized_return: float | None = None
    sharpe: float | None = None
    hit_rate: float | None = None
    benchmark_total_return: float | None = None
    excess_return: float | None = None
    run_id: int | None = None
    average_position_return: float | None = None
    volatility: float | None = None
    max_drawdown: float | None = None
    turnover: float | None = None
    coverage_rate: float | None = None

    @property
    def filled(self) -> list[Position]:
        return [p for p in self.positions if p.status == "filled"]

    @property
    def skipped(self) -> list[Position]:
        return [p for p in self.positions if p.status != "filled"]


def _coerce_date(value: Any) -> date | None:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if not value:
        return None
    try:
        return date.fromisoformat(str(value)[:10])
    except ValueError:
        return None


def _knowledge_time(row: dict[str, Any]) -> datetime | None:
    raw = row.get("knowledge_time")
    if not raw:
        return None
    if isinstance(raw, datetime):
        return raw if raw.tzinfo else raw.replace(tzinfo=UTC)
    try:
        parsed = datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)


def decision_cutoff(decision_date: date) -> datetime:
    """End of the decision day in UTC at second resolution (23:59:59).

    A bare ``date`` decision uses this instant as the visibility cutoff. Any
    ``knowledge_time`` strictly after ``23:59:59`` UTC on day ``D`` is invisible
    to date-based ``visible_reporting_filings`` and ``visible_holdings`` (see
    ``tests/test_backtest_flow.py::test_fractional_second_knowledge_excluded_from_visible_filings_and_holdings``).
    Both the as-of query and the guard below use this single cutoff, so the harness
    cannot query one boundary and validate against another.
    """
    return datetime(
        decision_date.year, decision_date.month, decision_date.day, 23, 59, 59, tzinfo=UTC
    )


def enforce_no_lookahead(
    rows: Sequence[dict[str, Any]],
    decision_date: date,
) -> list[dict[str, Any]]:
    """Drop any holding that was not yet knowable on ``decision_date``.

    ``holdings_as_of`` already applies this bound in SQL. Re-checking it here keeps
    the guarantee local to the harness, so a future change that swaps in a
    current-holdings query cannot silently introduce look-ahead bias.
    """
    cutoff = decision_cutoff(decision_date)
    visible: list[dict[str, Any]] = []
    excluded = 0
    for row in rows:
        known_at = _knowledge_time(row)
        if known_at is None or known_at > cutoff:
            excluded += 1
            logger.warning(
                "Dropping look-ahead holding from decision set",
                extra={
                    "decision_date": decision_date.isoformat(),
                    "knowledge_time": known_at.isoformat() if known_at is not None else None,
                    "cusip": row.get("cusip"),
                    "reason": (
                        "unknown_knowledge_time" if known_at is None else "future_knowledge_time"
                    ),
                },
            )
            continue
        visible.append(row)
    if excluded:
        logger.warning(
            "Excluded holdings without decision-time knowledge",
            extra={"decision_date": decision_date.isoformat(), "excluded_count": excluded},
        )
    return visible


def _security_key(row: dict[str, Any]) -> str | None:
    ticker = row.get("resolved_ticker")
    if ticker:
        return str(ticker).strip().upper()
    cusip = row.get("cusip")
    return str(cusip).strip() if cusip else None


def _ticker_for(row: dict[str, Any]) -> str | None:
    ticker = row.get("resolved_ticker")
    return str(ticker).strip().upper() if ticker else None


def visible_holdings(conn: Any, manager_id: int, as_of: date) -> list[dict[str, Any]]:
    """Holdings knowable by the end of ``as_of``, with the look-ahead guard reapplied."""
    rows = holdings_as_of(conn, manager_id, decision_cutoff(as_of))
    rows = enforce_no_lookahead(rows, as_of)
    filing_ids = sorted({int(row["filing_id"]) for row in rows})
    if not filing_ids:
        return []
    columns = get_table_columns(conn, "filings")
    period = "COALESCE(period_end, filed_date)" if "period_end" in columns else "filed_date"
    markers = ", ".join(get_placeholder(conn) for _ in filing_ids)
    periods = dict(
        conn.execute(
            f"SELECT filing_id, {period} FROM filings WHERE filing_id IN ({markers})",
            tuple(filing_ids),
        ).fetchall()
    )
    # Enrich only the backtest's private copy; holdings_as_of keeps its API shape.
    return [{**row, "_reporting_period": periods.get(int(row["filing_id"]))} for row in rows]


def visible_reporting_filings(
    conn: Any, manager_id: int, as_of: date
) -> dict[date, tuple[int, ...]]:
    """Authoritative visible filing chains, including genuinely empty reporting periods.

    A nonempty filing whose holdings are not known yet is not an empty filing.
    Empty filings use their disclosure date, since they have no holding-level
    knowledge timestamp. Authority follows the same amendment ordering as the
    holdings snapshot: each period resolves to its baseline or latest replacement
    restatement plus every visible later ``NEW HOLDINGS`` amendment, so an empty
    replacement amendment still replaces its original rows.
    """
    columns = get_table_columns(conn, "filings")
    period = "COALESCE(f.period_end, f.filed_date)" if "period_end" in columns else "f.filed_date"
    filing_type = "f.type" if "type" in columns else "NULL"
    amend_type = "f.amendment_type" if "amendment_type" in columns else "NULL"
    payload = "f.parsed_payload" if "parsed_payload" in columns else "NULL"
    marker = get_placeholder(conn)
    query = (
        f"SELECT f.filing_id AS filing_id, f.filed_date AS filed_date, "
        f"{period} AS reporting_period, {filing_type} AS filing_type, "
        f"{amend_type} AS amendment_type, {payload} AS parsed_payload "
        f"FROM filings f "
        f"WHERE f.manager_id = {marker} AND f.filed_date <= {marker}"
    )
    params: list[Any] = [manager_id, as_of.isoformat()]
    if "knowledge_time" in get_table_columns(conn, "holdings"):
        knowledge_cutoff, _ = _instant_compare_sql(conn, "knowledge_time", "<=", table_alias="h")
        query += (
            " AND (NOT EXISTS (SELECT 1 FROM holdings h WHERE h.filing_id=f.filing_id)"
            f" OR EXISTS (SELECT 1 FROM holdings h WHERE h.filing_id=f.filing_id AND {knowledge_cutoff}))"
        )
        params.append(_as_of_literal(decision_cutoff(as_of)))
    entries: list[tuple[date, int, Any, Any, Any, Any]] = []
    for row in conn.execute(query, tuple(params)).fetchall():
        if hasattr(row, "keys"):
            filing_id = row["filing_id"]
            filed_date = row["filed_date"]
            period_value = row["reporting_period"]
            kind = row["filing_type"]
            amendment_type = row["amendment_type"]
            parsed_payload = row["parsed_payload"]
        else:
            filing_id, filed_date, period_value, kind, amendment_type, parsed_payload = (
                row[0],
                row[1],
                row[2],
                row[3],
                row[4],
                row[5],
            )
        reporting_period = _coerce_date(period_value)
        if reporting_period is None or reporting_period > as_of:
            continue
        entries.append(
            (reporting_period, int(filing_id), filed_date, kind, amendment_type, parsed_payload)
        )
    return resolve_period_contributing_filings(entries)


def select_adjacent_periods(
    rows: Sequence[dict[str, Any]],
    decision_date: date,
    reporting_periods: Sequence[date] = (),
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Current and immediately preceding visible reporting periods.

    Strategy Contract: a re-entry is new relative to the adjacent period, even
    when it was held in older history. Only current-period sizes inform ranking.
    """
    by_period: dict[date, list[dict[str, Any]]] = {
        period: [] for period in reporting_periods if period <= decision_date
    }
    for row in enforce_no_lookahead(rows, decision_date):
        period = _coerce_date(row.get("_reporting_period"))
        if period is not None and period <= decision_date:
            by_period.setdefault(period, []).append(row)
    ordered = sorted(by_period, reverse=True)
    current = by_period[ordered[0]] if ordered else []
    prior = by_period[ordered[1]] if len(ordered) > 1 else []
    return current, prior


def select_new_buys(
    conn: Any,
    manager_id: int,
    decision_date: date,
    prior_date: date | None,
    *,
    top_n: int = DEFAULT_TOP_N,
) -> list[dict[str, Any]]:
    """Securities newly disclosed at ``decision_date``, ranked by position size.

    "High-conviction new buys" compares the current and adjacent prior visible
    reporting periods, ranked by the current reported value.
    """
    filings = visible_reporting_filings(conn, manager_id, decision_date)
    authoritative_ids = {filing_id for filing_ids in filings.values() for filing_id in filing_ids}
    rows = [
        row
        for row in visible_holdings(conn, manager_id, decision_date)
        if int(row["filing_id"]) in authoritative_ids
    ]
    current, prior = select_adjacent_periods(rows, decision_date, list(filings))
    if not current:
        return []
    prior_keys = {key for row in prior if (key := _security_key(row)) is not None}
    # An unrelated disclosure can leave the adjacent-period signal unchanged.
    # Suppress securities already visible in THIS reporting period at the prior
    # decision, without excluding re-entries from older reporting periods.
    if prior_date is not None:
        current_period = _coerce_date(current[0].get("_reporting_period"))
        prior_filings = visible_reporting_filings(conn, manager_id, prior_date)
        prior_authoritative_ids = {
            filing_id for filing_ids in prior_filings.values() for filing_id in filing_ids
        }
        already_disclosed = visible_holdings(conn, manager_id, prior_date)
        prior_keys.update(
            key
            for row in already_disclosed
            if int(row["filing_id"]) in prior_authoritative_ids
            and _coerce_date(row.get("_reporting_period")) == current_period
            and (key := _security_key(row)) is not None
        )

    # Collapse duplicate current-period security rows only.
    best_by_key: dict[str, dict[str, Any]] = {}
    for row in current:
        key = _security_key(row)
        if key is None or key in prior_keys:
            continue
        incumbent = best_by_key.get(key)
        if incumbent is None or (
            finite_float_or_none(row.get("value_usd"), min_value=0.0) or 0.0
        ) > (finite_float_or_none(incumbent.get("value_usd"), min_value=0.0) or 0.0):
            best_by_key[key] = row

    new_rows = list(best_by_key.values())
    new_rows.sort(
        key=lambda r: (
            -(finite_float_or_none(r.get("value_usd"), min_value=0.0) or 0.0),
            str(_security_key(r) or ""),
        )
    )
    return new_rows[: max(0, int(top_n))]


def derive_decision_dates(
    conn: Any,
    manager_id: int,
    start_date: date,
    end_date: date,
) -> list[date]:
    """Distinct filing disclosure dates in range, which drive the decision cadence."""
    if "filed_date" not in get_table_columns(conn, "filings"):
        return []
    ph = get_placeholder(conn)
    rows = conn.execute(
        "SELECT DISTINCT filed_date FROM filings "
        f"WHERE manager_id = {ph} AND filed_date IS NOT NULL "
        f"AND filed_date >= {ph} AND filed_date <= {ph} "
        "ORDER BY filed_date",
        (manager_id, start_date.isoformat(), end_date.isoformat()),
    ).fetchall()
    dates = [_coerce_date(row[0]) for row in rows]
    return [d for d in dates if d is not None]


def _annualized_risk(returns: Sequence[float]) -> tuple[float | None, float | None]:
    """Return annualized volatility and Sharpe using the same sample deviation."""
    if len(returns) < 2:
        return None, None
    deviation = stdev(returns)
    annualization = math.sqrt(PERIODS_PER_YEAR)
    mean = sum(returns) / len(returns)
    sharpe = (mean / deviation) * annualization if deviation else None
    return deviation * annualization, sharpe


def _max_drawdown(returns: Sequence[float]) -> float | None:
    if not returns:
        return None
    equity = peak = 1.0
    drawdown = 0.0
    for value in returns:
        equity *= 1.0 + value
        peak = max(peak, equity)
        drawdown = max(drawdown, 1.0 - equity / peak)
    return drawdown


def _compound(returns: Sequence[float]) -> float | None:
    if not returns:
        return None
    total = 1.0
    for value in returns:
        total *= 1.0 + value
    return total - 1.0


def _annualize(total_return: float | None, periods: int) -> float | None:
    if total_return is None or periods <= 0:
        return None
    growth = 1.0 + total_return
    if growth <= 0:
        return -1.0
    return growth ** (PERIODS_PER_YEAR / periods) - 1.0


def run_backtest(
    conn: Any,
    manager_id: int,
    start_date: date,
    end_date: date,
    *,
    price_adapter: PriceAdapter,
    strategy: str = DEFAULT_STRATEGY,
    decision_dates: Sequence[date] | None = None,
    entry_lag_days: int = DEFAULT_ENTRY_LAG_DAYS,
    holding_period_days: int = DEFAULT_HOLDING_PERIOD_DAYS,
    top_n: int = DEFAULT_TOP_N,
    benchmark_ticker: str | None = DEFAULT_BENCHMARK,
    persist: bool = True,
) -> BacktestReport:
    """Replay ``strategy`` over point-in-time holdings and report performance.

    Only holdings knowable at each decision date are eligible. A position whose
    entry or exit price is unavailable is recorded as skipped and contributes to
    the coverage denominator.
    """
    entry_lag_days = max(0, int(entry_lag_days))
    holding_period_days = max(1, int(holding_period_days))
    report = BacktestReport(
        strategy=strategy,
        manager_id=manager_id,
        start_date=start_date,
        end_date=end_date,
    )

    dates = list(decision_dates) if decision_dates is not None else None
    if dates is None:
        dates = derive_decision_dates(conn, manager_id, start_date, end_date)
    dates = sorted({d for d in dates if start_date <= d <= end_date})

    period_returns: list[float] = []
    benchmark_returns: list[float] = []
    position_returns: list[float] = []
    turnover_changes: list[float] = []
    prior_priced_tickers: set[str] = set()
    prior_date: date | None = None

    for decision_date in dates:
        selected = select_new_buys(conn, manager_id, decision_date, prior_date, top_n=top_n)
        prior_date = decision_date
        if not selected:
            continue

        entry_date = decision_date + timedelta(days=entry_lag_days)
        exit_date = entry_date + timedelta(days=holding_period_days)
        benchmark_return = _benchmark_return(price_adapter, benchmark_ticker, entry_date, exit_date)

        realized: dict[str, float] = {}
        for row in selected:
            position = _price_position(
                row,
                price_adapter,
                decision_date=decision_date,
                entry_date=entry_date,
                exit_date=exit_date,
                benchmark_return=benchmark_return,
            )
            report.positions.append(position)
            if position.ticker is not None and position.position_return is not None:
                realized[position.ticker] = position.position_return

        if realized:
            position_returns.extend(realized.values())
            priced_tickers = set(realized)
            if prior_priced_tickers:
                # One-way turnover is one minus the shared weight. A common
                # ticker contributes the smaller of its two equal weights.
                shared_weight = len(priced_tickers & prior_priced_tickers) / max(
                    len(priced_tickers), len(prior_priced_tickers)
                )
                turnover_changes.append(1.0 - shared_weight)
            prior_priced_tickers = priced_tickers

        # Excess return is meaningful only when the portfolio and benchmark
        # compound over the identical decision periods. Keep the individual
        # positions for auditability, but exclude an unbenchmarked period from
        # aggregate comparison metrics.
        if not realized or benchmark_return is None:
            continue
        period_returns.append(sum(realized.values()) / len(realized))
        benchmark_returns.append(benchmark_return)

    report.periods = len(period_returns)
    report.period_returns = period_returns
    report.total_return = _compound(period_returns)
    report.annualized_return = _annualize(report.total_return, report.periods)
    report.volatility, report.sharpe = _annualized_risk(period_returns)
    report.max_drawdown = _max_drawdown(period_returns)
    report.benchmark_total_return = _compound(benchmark_returns) if benchmark_returns else None
    if report.total_return is not None and report.benchmark_total_return is not None:
        report.excess_return = report.total_return - report.benchmark_total_return

    if position_returns:
        wins = sum(1 for value in position_returns if value > 0)
        report.hit_rate = wins / len(position_returns)
        report.average_position_return = sum(position_returns) / len(position_returns)
    if turnover_changes:
        report.turnover = sum(turnover_changes) / len(turnover_changes)
    if report.positions:
        report.coverage_rate = len(position_returns) / len(report.positions)

    if persist:
        report.run_id = persist_backtest(
            conn,
            report,
            entry_lag_days=entry_lag_days,
            holding_period_days=holding_period_days,
            benchmark_ticker=benchmark_ticker,
            price_source=price_adapter.source,
            top_n=top_n,
        )
    return report


def _benchmark_return(
    price_adapter: PriceAdapter,
    benchmark_ticker: str | None,
    entry_date: date,
    exit_date: date,
) -> float | None:
    if not benchmark_ticker:
        return None
    entry = price_adapter.close_on_or_before(benchmark_ticker, entry_date)
    exit_price = price_adapter.close_on_or_before(benchmark_ticker, exit_date)
    if entry is None or exit_price is None or entry <= 0:
        logger.warning(
            "Benchmark price unavailable; period recorded without benchmark",
            extra={"benchmark": benchmark_ticker, "entry_date": entry_date.isoformat()},
        )
        return None
    return (exit_price - entry) / entry


def _price_position(
    row: dict[str, Any],
    price_adapter: PriceAdapter,
    *,
    decision_date: date,
    entry_date: date,
    exit_date: date,
    benchmark_return: float | None,
) -> Position:
    ticker = _ticker_for(row)
    cusip = str(row["cusip"]) if row.get("cusip") else None
    position = Position(
        decision_date=decision_date,
        entry_date=entry_date,
        exit_date=exit_date,
        ticker=ticker,
        cusip=cusip,
        weight=finite_float_or_none(row.get("value_usd"), min_value=0.0),
        benchmark_return=benchmark_return,
        source_filing_id=row.get("filing_id"),
        source_holding_id=row.get("holding_id", row.get("id")),
        event_period=_coerce_date(row.get("_reporting_period")),
        source_knowledge_time=_knowledge_time(row),
        applied_cutoff=decision_cutoff(decision_date),
    )

    if not ticker:
        position.status = "skipped"
        position.skip_reason = "unresolved_ticker"
        logger.warning("Holding has no resolved ticker; skipping", extra={"cusip": cusip})
        return position

    entry_price = price_adapter.close_on_or_before(ticker, entry_date)
    exit_price = price_adapter.close_on_or_before(ticker, exit_date)
    if entry_price is None or exit_price is None or entry_price <= 0:
        position.status = "skipped"
        position.skip_reason = "missing_price"
        logger.warning(
            "Missing price for position; excluded from metrics",
            extra={
                "ticker": ticker,
                "entry_date": entry_date.isoformat(),
                "exit_date": exit_date.isoformat(),
            },
        )
        return position

    position.entry_price = entry_price
    position.exit_price = exit_price
    position.position_return = (exit_price - entry_price) / entry_price
    if benchmark_return is not None:
        position.excess_return = position.position_return - benchmark_return
    return position


def persist_backtest(
    conn: Any,
    report: BacktestReport,
    *,
    entry_lag_days: int,
    holding_period_days: int,
    benchmark_ticker: str | None,
    price_source: str,
    top_n: int,
) -> int | None:
    """Write the run header and per-position rows; returns the new ``run_id``."""
    ensure_backtest_tables(conn)
    ph = get_placeholder(conn)
    params_json = json.dumps(
        {"top_n": top_n, "periods_per_year": PERIODS_PER_YEAR},
        sort_keys=True,
    )
    columns = (
        "strategy, manager_id, start_date, end_date, entry_lag_days, holding_period_days, "
        "benchmark_ticker, price_source, periods, positions, positions_skipped, total_return, "
        "annualized_return, sharpe, hit_rate, benchmark_total_return, excess_return, params_json, "
        + ", ".join(RUN_METRIC_COLUMNS)
    )
    values = (
        report.strategy,
        report.manager_id,
        report.start_date.isoformat(),
        report.end_date.isoformat(),
        int(entry_lag_days),
        int(holding_period_days),
        benchmark_ticker,
        price_source,
        report.periods,
        len(report.filled),
        len(report.skipped),
        report.total_return,
        report.annualized_return,
        report.sharpe,
        report.hit_rate,
        report.benchmark_total_return,
        report.excess_return,
        params_json,
        *(getattr(report, name) for name in RUN_METRIC_COLUMNS),
    )
    placeholders = ", ".join([ph] * len(values))
    insert_sql = f"INSERT INTO backtest_runs({columns}) VALUES ({placeholders})"

    def insert_rows() -> int | None:
        if isinstance(conn, sqlite3.Connection):
            cursor = conn.execute(insert_sql, values)
            run_id = int(cursor.lastrowid) if cursor.lastrowid is not None else None
        else:
            row = conn.execute(f"{insert_sql} RETURNING run_id", values).fetchone()
            run_id = int(row[0]) if row else None

        if run_id is not None:
            for position in report.positions:
                conn.execute(
                    "INSERT INTO backtest_results("
                    "run_id, decision_date, entry_date, exit_date, ticker, cusip, entry_price, "
                    "exit_price, position_return, benchmark_return, excess_return, weight, "
                    "status, skip_reason, source_filing_id, source_holding_id, event_period, "
                    "source_knowledge_time, applied_cutoff) "
                    f"VALUES ({', '.join([ph] * 19)})",
                    (
                        run_id,
                        position.decision_date.isoformat(),
                        position.entry_date.isoformat(),
                        position.exit_date.isoformat(),
                        position.ticker,
                        position.cusip,
                        position.entry_price,
                        position.exit_price,
                        position.position_return,
                        position.benchmark_return,
                        position.excess_return,
                        position.weight,
                        position.status,
                        position.skip_reason,
                        position.source_filing_id,
                        position.source_holding_id,
                        position.event_period.isoformat() if position.event_period else None,
                        (
                            position.source_knowledge_time.isoformat()
                            if position.source_knowledge_time
                            else None
                        ),
                        position.applied_cutoff.isoformat() if position.applied_cutoff else None,
                    ),
                )
        return run_id

    if isinstance(conn, sqlite3.Connection):
        with conn:
            run_id = insert_rows()
    else:
        # connect_db() returns psycopg connections in autocommit mode. A
        # transaction context keeps a failed detail insert from orphaning its run.
        with conn.transaction():
            run_id = insert_rows()
    return run_id


def query_backtest_runs(
    conn: Any,
    *,
    strategy: str | None = None,
    manager_id: int | None = None,
    limit: int = 50,
) -> list[dict[str, Any]]:
    """Read-only accessor for stored run metrics (internal reporting surface)."""
    run_columns = get_table_columns(conn, "backtest_runs")
    if not run_columns:
        return []
    ph = get_placeholder(conn)
    where: list[str] = []
    params: list[Any] = []
    if strategy:
        where.append(f"strategy = {ph}")
        params.append(strategy)
    if manager_id is not None:
        where.append(f"manager_id = {ph}")
        params.append(manager_id)
    where_sql = (" WHERE " + " AND ".join(where)) if where else ""
    params.append(max(1, int(limit)))
    # The read-only report also works against databases that predate the new columns.
    metric_sql = ", ".join(
        name if name in run_columns else f"NULL AS {name}" for name in RUN_METRIC_COLUMNS
    )
    cutoff_sql = "NULL"
    if "applied_cutoff" in get_table_columns(conn, "backtest_results"):
        cutoff_sql = (
            "(SELECT MAX(applied_cutoff) FROM backtest_results "
            "WHERE backtest_results.run_id = backtest_runs.run_id)"
        )
    rows = conn.execute(
        "SELECT run_id, strategy, manager_id, start_date, end_date, periods, positions, "
        "positions_skipped, total_return, annualized_return, sharpe, hit_rate, "
        "benchmark_total_return, excess_return, created_at, strategy AS strategy_id, "
        "entry_lag_days AS disclosure_lag_days, price_source, benchmark_ticker AS benchmark, "
        f"{cutoff_sql} AS as_of_cutoff, {metric_sql} "
        f"FROM backtest_runs{where_sql} ORDER BY run_id DESC LIMIT {ph}",
        tuple(params),
    ).fetchall()
    keys = (
        "run_id",
        "strategy",
        "manager_id",
        "start_date",
        "end_date",
        "periods",
        "positions",
        "positions_skipped",
        "total_return",
        "annualized_return",
        "sharpe",
        "hit_rate",
        "benchmark_total_return",
        "excess_return",
        "created_at",
        "strategy_id",
        "disclosure_lag_days",
        "price_source",
        "benchmark",
        "as_of_cutoff",
        *RUN_METRIC_COLUMNS,
    )
    return [dict(zip(keys, row, strict=False)) for row in rows]
