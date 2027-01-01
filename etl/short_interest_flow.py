"""Ingest and expose short-interest annotations without re-scoring conviction (#1470)."""

from __future__ import annotations

import argparse
import json
import logging
from collections.abc import Mapping, Sequence
from datetime import date
from pathlib import Path
from typing import Any

from adapters.base import connect_db, get_placeholder, is_sqlite
from adapters.short_interest import (
    Fetcher,
    ShortInterestFetchError,
    fetch_short_interest_payload,
    normalize_short_interest_row,
)
from etl.insider_flow import resolve_held_issuers

logger = logging.getLogger(__name__)

DDL_SQLITE = """
CREATE TABLE IF NOT EXISTS short_interest (
    metric_id INTEGER PRIMARY KEY,
    ticker TEXT NOT NULL,
    cusip TEXT,
    short_interest REAL,
    float_shares REAL,
    short_interest_pct REAL,
    report_date TEXT NOT NULL,
    source TEXT NOT NULL DEFAULT 'finra',
    ingested_at TEXT DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (ticker, report_date, source)
)
"""

DDL_PG = """
CREATE TABLE IF NOT EXISTS short_interest (
    metric_id bigserial PRIMARY KEY,
    ticker text NOT NULL,
    cusip text,
    short_interest numeric,
    float_shares numeric,
    short_interest_pct numeric,
    report_date date NOT NULL,
    source text NOT NULL DEFAULT 'finra',
    ingested_at timestamptz DEFAULT now(),
    UNIQUE (ticker, report_date, source)
)
"""


def ensure_short_interest_table(conn: Any) -> None:
    """Create the short-interest table and lookup indexes when absent."""
    conn.execute(DDL_SQLITE if is_sqlite(conn) else DDL_PG)
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_short_interest_ticker_date ON short_interest (ticker, report_date DESC)"
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_short_interest_cusip_date ON short_interest (cusip, report_date DESC)"
    )
    if hasattr(conn, "commit"):
        conn.commit()


def upsert_short_interest(conn: Any, rows: Sequence[Mapping[str, Any]]) -> int:
    """Write observations by ticker/reporting date/source and count new rows."""
    if not rows:
        return 0
    ensure_short_interest_table(conn)
    ph = get_placeholder(conn)
    insert_sql = (
        "INSERT INTO short_interest "
        "(cusip, short_interest, float_shares, short_interest_pct, ticker, report_date, source) "
        f"VALUES ({', '.join([ph] * 7)}) "
        "ON CONFLICT(ticker, report_date, source) DO NOTHING"
    )
    update_sql = (
        f"UPDATE short_interest SET cusip = {ph}, short_interest = {ph}, "
        f"float_shares = {ph}, short_interest_pct = {ph} "
        f"WHERE ticker = {ph} AND report_date = {ph} AND source = {ph}"
    )
    inserted = 0
    for row in rows:
        report_date = str(row.get("report_date") or date.today().isoformat())
        params = (
            row.get("cusip"),
            row.get("short_interest"),
            row.get("float_shares"),
            row.get("short_interest_pct"),
            row["ticker"],
            report_date,
            row.get("source") or "finra",
        )
        if conn.execute(insert_sql, params).rowcount == 1:
            inserted += 1
        else:
            conn.execute(update_sql, params)
    if hasattr(conn, "commit"):
        conn.commit()
    return inserted


def _issuer_matches(row: Mapping[str, Any], ticker: str, cusip: str) -> bool:
    source_ticker = row["ticker"]
    source_cusip = str(row["cusip"] or "").upper()
    if source_ticker and ticker and source_ticker != ticker:
        return False
    if source_cusip and cusip and source_cusip != cusip:
        return False
    # The persisted observation needs a ticker, and at least one source ID must match.
    ticker_matches = bool(ticker and source_ticker == ticker)
    cusip_matches = bool(cusip and source_cusip == cusip)
    return bool(source_ticker or ticker) and (ticker_matches or cusip_matches)


def _ingest_observations(
    conn: Any,
    observations: Sequence[Mapping[str, Any]],
    issuers: Sequence[tuple[str, str]],
) -> tuple[int, int, set[tuple[str, str]]]:
    accepted = []
    matched = set()
    for observation in observations:
        row = normalize_short_interest_row(observation)
        if row is None:
            continue
        matches = [issuer for issuer in issuers if _issuer_matches(row, *issuer)]
        if len(matches) != 1:
            continue
        ticker, cusip = matches[0]
        row["ticker"] = row["ticker"] or ticker
        row["cusip"] = str(row["cusip"] or cusip).upper() or None
        accepted.append(row)
        matched.add(matches[0])
    return upsert_short_interest(conn, accepted), len(observations) - len(accepted), matched


def ingest_short_interest_for_issuers(
    conn: Any,
    issuers: Sequence[Mapping[str, Any]],
    *,
    fetcher: Fetcher | None = None,
    raise_on_fetch_error: bool = False,
    file_rows: Sequence[Mapping[str, Any]] | None = None,
) -> dict[str, Any]:
    """Ingest a local batch or issuer-scoped fetches, reporting each outcome."""
    ensure_short_interest_table(conn)
    identities = [
        (
            str(issuer.get("ticker") or "").strip().upper(),
            str(issuer.get("cusip") or "").strip().upper(),
        )
        for issuer in issuers
    ]
    inserted = 0
    rejected = 0
    matched: set[tuple[str, str]] = set()
    failed: set[tuple[str, str]] = set()
    errors: list[str] = []
    if file_rows is not None:
        inserted, rejected, matched = _ingest_observations(conn, file_rows, identities)
    else:
        for identity in identities:
            ticker, _ = identity
            if not ticker:
                continue
            try:
                rows = fetch_short_interest_payload(ticker, fetcher=fetcher)
            except ShortInterestFetchError as exc:
                if raise_on_fetch_error:
                    raise
                errors.append(f"{ticker}: {exc}")
                failed.add(identity)
                logger.warning("short-interest fetch failed for %s: %s", ticker, exc)
                continue
            added, discarded, matches = _ingest_observations(conn, rows, [identity])
            inserted += added
            rejected += discarded
            matched.update(matches)
    matched_or_failed = matched | failed
    unmatched = [
        ticker or cusip for ticker, cusip in identities if (ticker, cusip) not in matched_or_failed
    ]
    return {
        "inserted": inserted,
        "rejected": rejected,
        "unmatched_issuers": unmatched,
        "errors": errors,
        "issuer_count": len(issuers),
    }


def ingest_short_interest_for_manager(
    conn: Any,
    manager_id: int,
    *,
    as_of: date | None = None,
    file_rows: Sequence[Mapping[str, Any]] | None = None,
    fetcher: Fetcher | None = None,
    raise_on_fetch_error: bool = False,
) -> dict[str, Any]:
    return ingest_short_interest_for_issuers(
        conn,
        resolve_held_issuers(conn, manager_id=manager_id, as_of=as_of),
        file_rows=file_rows,
        fetcher=fetcher,
        raise_on_fetch_error=raise_on_fetch_error,
    )


def short_interest_annotation(
    conn: Any, ticker: str | None, *, cusip: str | None = None
) -> dict[str, Any] | None:
    """Return the latest short-interest context for a holding, or ``None`` when absent.

    This is a read path: schema initialization belongs to the migration or the
    ingest flow, so a read-only database role can serve annotations.
    """
    if not ticker and not cusip:
        return None
    ph = "?" if is_sqlite(conn) else "%s"
    sql = (
        "SELECT short_interest, float_shares, short_interest_pct, report_date, source "
        "FROM short_interest WHERE {clause} ORDER BY report_date DESC, metric_id DESC LIMIT 1"
    )
    # A ticker can be reassigned, so a known CUSIP limits fallback to legacy rows.
    lookups: list[tuple[str, Any]] = []
    if cusip:
        lookups.append((f"cusip = {ph}", cusip))
    if ticker:
        ticker_clause = f"UPPER(ticker) = UPPER({ph})"
        if cusip:
            ticker_clause += " AND (cusip IS NULL OR TRIM(cusip) = '')"
        lookups.append((ticker_clause, ticker))
    row = None
    for clause, param in lookups:
        row = conn.execute(sql.format(clause=clause), (param,)).fetchone()
        if row:
            break
    if not row:
        return None
    return {
        "short_interest": row[0],
        "float_shares": row[1],
        "short_interest_pct": row[2],
        "short_interest_report_date": row[3],
        "short_interest_source": row[4],
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Ingest short-interest observations from a file")
    parser.add_argument("--manager-id", required=True, type=int)
    parser.add_argument(
        "--as-of", required=True, type=date.fromisoformat, help="Holdings as-of date"
    )
    parser.add_argument("--file", required=True, type=Path, help="JSON array of observations")
    args = parser.parse_args(argv)
    try:
        rows = json.loads(args.file.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        parser.error(f"cannot read short-interest file: {exc}")
    if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
        parser.error("short-interest file must contain a JSON array of objects")

    conn = connect_db()
    try:
        result = ingest_short_interest_for_manager(
            conn, args.manager_id, as_of=args.as_of, file_rows=rows
        )
    finally:
        conn.close()
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
