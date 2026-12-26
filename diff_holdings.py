"""Diff the latest two filings for a manager (or CIK via lookup)."""

from __future__ import annotations

import sqlite3
import sys
import time
from datetime import date, datetime
from typing import Any

from adapters.base import connect_db, get_table_columns, resolve_manager_id_column
from etl.point_in_time import (
    _as_of_literal,
    _instant_compare_sql,
    _normalize_as_of,
    current_holdings_for_filing,
    period_authority_sort_key,
)
from tools.registry import run_contract_fields
from tools.run_contract import RunResult


def _placeholder(conn: Any) -> str:
    """Return the parameterised-query placeholder for the connection dialect."""
    return "?" if isinstance(conn, sqlite3.Connection) else "%s"


def _sort_key(value: Any) -> str:
    return "" if value is None else str(value)


def _is_amendment_filing_type(filing_type: Any) -> bool:
    return str(filing_type or "").strip().upper().endswith("/A")


def _row_value(row: Any, index: int = 0) -> Any:
    if hasattr(row, "keys"):
        keys = list(row.keys())
        return row[keys[index]] if keys else None
    return row[index]


def _execute_fetchone(conn: Any, sql: str, params: tuple[Any, ...]) -> Any | None:
    cursor = conn.execute(sql, params)
    if hasattr(cursor, "fetchone"):
        return cursor.fetchone()
    rows = cursor.fetchall()
    return rows[0] if rows else None


def _preceding_authoritative_filing_for_period(
    manager_id: int,
    period_key: Any,
    conn: Any,
    amendment_filing_id: int,
    as_of: date | datetime | None = None,
) -> int | None:
    """Return the highest-authority filing for the period strictly below ``amendment_filing_id``."""
    ph = _placeholder(conn)
    filing_columns = get_table_columns(conn, "filings")
    period_column = "period_end" if "period_end" in filing_columns else "filed_date"
    holdings_columns = get_table_columns(conn, "holdings")
    visible = "1=1"
    visible_params: tuple[Any, ...] = ()
    if as_of is not None and "knowledge_time" in holdings_columns:
        visible, _ = _instant_compare_sql(conn, "knowledge_time", "<=", table_alias="h")
        visible_params = (_as_of_literal(_normalize_as_of(as_of)),)
    filing_cutoff = f"AND f.filed_date <= {ph}" if as_of is not None else ""
    type_column = "type" if "type" in filing_columns else None
    type_expr = f"f.{type_column}" if type_column else "NULL"
    params: list[Any] = [manager_id, period_key, amendment_filing_id]
    params.extend(visible_params)
    if as_of is not None:
        params.append(_normalize_as_of(as_of).date().isoformat())
    amend_type_sql = type_column if type_column else "NULL"
    amend_row = _execute_fetchone(
        conn,
        f"SELECT filed_date, {amend_type_sql} FROM filings WHERE filing_id = {ph}",
        (amendment_filing_id,),
    )
    if amend_row is None:
        return None
    amendment_rank = period_authority_sort_key(
        _row_value(amend_row, 0), _row_value(amend_row, 1), int(amendment_filing_id)
    )
    cursor = conn.execute(
        f"""
        SELECT f.filing_id, f.filed_date, {type_expr}
        FROM filings f
        WHERE f.manager_id = {ph}
          AND f.{period_column} = {ph}
          AND f.filing_id <> {ph}
          AND EXISTS (
            SELECT 1
            FROM holdings h
            WHERE h.filing_id = f.filing_id AND {visible}
          )
          {filing_cutoff}
        """,
        tuple(params),
    )
    best_id: int | None = None
    best_rank: tuple[str, bool, int] | None = None
    for filing_id, filed_date, filing_type in cursor:
        rank = period_authority_sort_key(filed_date, filing_type, int(filing_id))
        if rank >= amendment_rank:
            continue
        if best_rank is None or rank > best_rank:
            best_id = int(filing_id)
            best_rank = rank
    return best_id


def _select_authoritative_filings(
    manager_id: int, conn: Any, as_of: date | datetime | None = None
) -> list[tuple[Any, int]]:
    """Return authoritative filing IDs for the latest two reporting periods.

    Raw EDGAR rows remain queryable in ``filings``/``holdings``. This selector is
    the reconciliation boundary for downstream diffs: per manager-period, use the
    latest amendment when present, otherwise the latest original filing.
    """
    ph = _placeholder(conn)
    filing_columns = get_table_columns(conn, "filings")
    period_column = "period_end" if "period_end" in filing_columns else "filed_date"
    # Filing authority survives removal of its final current position. For an
    # as-of read, require evidence known by the cutoff, even if it was later
    # superseded; row visibility is enforced separately by the shared selector.
    holdings_columns = get_table_columns(conn, "holdings")
    visible = "1=1"
    visible_params: tuple[Any, ...] = ()
    if as_of is not None and "knowledge_time" in holdings_columns:
        visible, _ = _instant_compare_sql(conn, "knowledge_time", "<=", table_alias="h")
        visible_params = (_as_of_literal(_normalize_as_of(as_of)),)
    filing_cutoff = f"AND f.filed_date <= {ph}" if as_of is not None else ""
    params = (manager_id, *visible_params)
    if as_of is not None:
        params = (*params, _normalize_as_of(as_of).date().isoformat())
    cursor = conn.execute(
        f"""
        SELECT f.filing_id, f.{period_column}, f.filed_date, f.type
        FROM filings f
        WHERE f.manager_id = {ph}
          AND EXISTS (
            SELECT 1
            FROM holdings h
            WHERE h.filing_id = f.filing_id AND {visible}
          )
          {filing_cutoff}
        """,
        params,
    )

    by_period: dict[Any, tuple[int, Any, Any]] = {}
    for filing_id, period_key, filed_date, filing_type in cursor:
        if period_key is None:
            continue
        period = period_key
        candidate = (int(filing_id), filed_date, filing_type)
        existing = by_period.get(period)
        if existing is None:
            by_period[period] = candidate
            continue
        existing_rank = period_authority_sort_key(existing[1], existing[2], existing[0])
        candidate_rank = period_authority_sort_key(candidate[1], candidate[2], candidate[0])
        if candidate_rank > existing_rank:
            by_period[period] = candidate

    return [
        (period, filing[0])
        for period, filing in sorted(
            by_period.items(),
            key=lambda item: (_sort_key(item[0]), _sort_key(item[1][1]), item[1][0]),
            reverse=True,
        )[:2]
    ]


def _fetch_holdings_for_filing(
    conn: Any, filing_id: int, as_of: date | datetime | None = None
) -> dict[str, dict[str, Any]]:
    return {
        row["cusip"]: {
            "shares": row["shares"],
            "value_usd": row["value_usd"],
            "name_of_issuer": row["name_of_issuer"],
        }
        for row in current_holdings_for_filing(conn, filing_id, as_of)
    }


def _fetch_authoritative_period_holdings(
    conn: Any,
    manager_id: int,
    period_key: Any,
    filing_id: int,
    as_of: date | datetime | None = None,
) -> dict[str, dict[str, Any]]:
    """Holdings for the period reconciler, merging additions-only 13F-HR/A filings."""
    amendment_holdings = _fetch_holdings_for_filing(conn, filing_id, as_of)
    filing_columns = get_table_columns(conn, "filings")
    filing_type: Any = None
    if "type" in filing_columns:
        row = _execute_fetchone(
            conn,
            f"SELECT type FROM filings WHERE filing_id = {_placeholder(conn)}",
            (filing_id,),
        )
        if row is not None:
            filing_type = _row_value(row, 0)
    if not _is_amendment_filing_type(filing_type):
        return amendment_holdings
    preceding_id = _preceding_authoritative_filing_for_period(
        manager_id, period_key, conn, filing_id, as_of
    )
    if preceding_id is None:
        return amendment_holdings
    preceding_holdings = _fetch_holdings_for_filing(conn, preceding_id, as_of)
    if not preceding_holdings:
        return amendment_holdings
    if set(amendment_holdings).intersection(preceding_holdings):
        return amendment_holdings
    # NEW HOLDINGS-style amendments list only additions and are smaller than the prior snapshot.
    if len(amendment_holdings) >= len(preceding_holdings):
        return amendment_holdings
    merged = dict(preceding_holdings)
    merged.update(amendment_holdings)
    return merged


def _fetch_latest_sets(
    manager_id: int, conn: Any, as_of: date | datetime | None = None
) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
    """Fetch holdings keyed by CUSIP for the latest two authoritative periods.

    Returns ``(current, prior)`` where each is
    ``{cusip: {"shares": int|None, "value_usd": float|None, "name_of_issuer": str|None}}``.
    """
    authoritative = (
        _select_authoritative_filings(manager_id, conn)
        if as_of is None
        else _select_authoritative_filings(manager_id, conn, as_of)
    )
    if not authoritative:
        raise SystemExit("Manager not found or has no filings")
    if len(authoritative) < 2:
        raise SystemExit("Need at least two filings to compute a diff")
    current_period, current_filing_id = authoritative[0]
    prior_period, prior_filing_id = authoritative[1]
    return (
        _fetch_authoritative_period_holdings(
            conn, manager_id, current_period, current_filing_id, as_of
        ),
        _fetch_authoritative_period_holdings(
            conn, manager_id, prior_period, prior_filing_id, as_of
        ),
    )


def _resolve_manager_id(identifier: int | str, conn: Any) -> int:
    """Resolve a manager_id (int) or CIK string to a manager_id."""
    if isinstance(identifier, int):
        return identifier

    cik = identifier.strip()
    ph = _placeholder(conn)
    id_column = resolve_manager_id_column(conn)
    row = conn.execute(
        f"SELECT {id_column} FROM managers WHERE cik = {ph} LIMIT 1",
        (cik,),
    ).fetchone()
    if row is not None:
        return int(row[0])
    # If the string is purely digits, treat it as a numeric manager_id.
    if cik.isdigit():
        return int(cik)
    raise SystemExit(f"Manager not found for identifier: {cik}")


def _compare_optional(curr: int | float | None, prev: int | float | None) -> int | None:
    """Compare two nullable numbers: 1 if curr > prev, -1 if <, 0 if equal, None if null."""
    if curr is None or prev is None:
        return None
    if curr > prev:
        return 1
    if curr < prev:
        return -1
    return 0


def diff_holdings(
    manager_id: int | str, conn: Any = None, *, as_of: date | datetime | None = None
) -> RunResult:
    """Compute structured diffs between the two most-recent filings.

    Parameters
    ----------
    manager_id:
        An integer ``manager_id`` or a CIK string (looked up in ``managers``).
    conn:
        A database connection.  When ``None``, ``connect_db()`` is called.
        A ``str`` is accepted for backward compatibility (treated as a db path).

    Returns
    -------
    RunResult
        A replayable envelope whose ``outputs`` (also exposed as ``.deltas``) is
        the list of delta dicts, each with keys:
        cusip, name_of_issuer, delta_type, shares_prev, shares_curr,
        value_prev, value_curr.  ``inputs`` echoes the resolved ``manager_id``.
    """
    start = time.perf_counter()
    owns_connection = False
    if conn is None:
        conn = connect_db()
        owns_connection = True
    elif isinstance(conn, str):
        conn = connect_db(conn)
        owns_connection = True

    try:
        resolved = _resolve_manager_id(manager_id, conn)
        current, prior = (
            _fetch_latest_sets(resolved, conn)
            if as_of is None
            else _fetch_latest_sets(resolved, conn, as_of)
        )
    finally:
        if owns_connection:
            conn.close()

    results: list[dict[str, Any]] = []
    for cusip in sorted(set(current) | set(prior)):
        prev = prior.get(cusip)
        curr = current.get(cusip)

        if prev is None and curr is not None:
            results.append(
                {
                    "cusip": cusip,
                    "name_of_issuer": curr.get("name_of_issuer"),
                    "delta_type": "ADD",
                    "shares_prev": None,
                    "shares_curr": curr["shares"],
                    "value_prev": None,
                    "value_curr": curr["value_usd"],
                }
            )
            continue

        if curr is None and prev is not None:
            results.append(
                {
                    "cusip": cusip,
                    "name_of_issuer": prev.get("name_of_issuer"),
                    "delta_type": "EXIT",
                    "shares_prev": prev["shares"],
                    "shares_curr": None,
                    "value_prev": prev["value_usd"],
                    "value_curr": None,
                }
            )
            continue

        if prev is None or curr is None:
            continue

        direction = _compare_optional(curr["shares"], prev["shares"])
        if direction in (None, 0):
            direction = _compare_optional(curr["value_usd"], prev["value_usd"])
        if direction is None or direction == 0:
            continue

        results.append(
            {
                "cusip": cusip,
                "name_of_issuer": curr.get("name_of_issuer") or prev.get("name_of_issuer"),
                "delta_type": "INCREASE" if direction > 0 else "DECREASE",
                "shares_prev": prev["shares"],
                "shares_curr": curr["shares"],
                "value_prev": prev["value_usd"],
                "value_curr": curr["value_usd"],
            }
        )

    return RunResult(
        tool="diff_holdings",
        inputs={"manager_id": resolved, **({"as_of": as_of.isoformat()} if as_of else {})},
        outputs=results,
        **run_contract_fields("diff_holdings"),
        provenance={"manager_id": resolved},
        latency_ms=int((time.perf_counter() - start) * 1000),
        status="success",
    )


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: diff_holdings.py <CIK_or_manager_id>")
        sys.exit(1)
    # Always pass as string — _resolve_manager_id handles CIK lookup
    # and numeric fallback without losing leading zeros.
    for row in diff_holdings(sys.argv[1]).deltas:
        print(
            f"{row['cusip']}: {row['delta_type']} "
            f"(shares {row['shares_prev']} -> {row['shares_curr']}, "
            f"value {row['value_prev']} -> {row['value_curr']})"
        )
