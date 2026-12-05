"""Point-in-time holdings helpers (bitemporal as-of + current view).

Implements Manager-Database #1463 / design #1400.
"""

from __future__ import annotations

from datetime import UTC, date, datetime
from typing import Any

from adapters.base import get_placeholder, get_table_columns, is_sqlite


def _normalize_as_of(as_of: date | datetime) -> datetime:
    if isinstance(as_of, datetime):
        if as_of.tzinfo is None:
            return as_of.replace(tzinfo=UTC)
        return as_of.astimezone(UTC)
    return datetime(as_of.year, as_of.month, as_of.day, tzinfo=UTC)


def _as_of_literal(as_of: datetime) -> str:
    return as_of.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _instant_compare_sql(
    conn: Any, column: str, op: str, table_alias: str | None = None
) -> tuple[str, str]:
    """SQL fragment comparing a timestamp column to a bound parameter.

    On SQLite, comparisons use integer UTC microseconds since epoch for
    microsecond-scale precision (issue #1994).
    
    Returns:
        tuple: (sql_fragment, placeholder) where placeholder is the parameter
               marker. For SQLite, the same parameter value must be passed 4 times
               in the params list to support the microsecond conversion expression.
    """
    col = f"{table_alias}.{column}" if table_alias else column
    marker = get_placeholder(conn)
    if is_sqlite(conn):
        # Convert ISO8601 timestamp to integer microseconds since epoch
        # For column: strftime('%s', col) gives UTC seconds, instr finds fractional part
        # For parameter: same logic applied to the parameter marker (used 4 times)
        col_micros = (
            f"(cast(strftime('%s', {col}) as integer) * 1000000 + "
            f"CASE WHEN instr({col}, '.') > 0 THEN cast(substr({col}, instr({col}, '.') + 1, 6) as integer) ELSE 0 END)"
        )
        param_micros = (
            f"(cast(strftime('%s', {marker}) as integer) * 1000000 + "
            f"CASE WHEN instr({marker}, '.') > 0 THEN cast(substr({marker}, instr({marker}, '.') + 1, 6) as integer) ELSE 0 END)"
        )
        return f"{col_micros} {op} {param_micros}", marker
    return f"{col} {op} {marker}", marker


def period_authority_sort_key(
    filed_date: Any,
    filing_type: Any,
    filing_id: int,
) -> tuple[str, bool, int]:
    """Sort key for period authority (higher wins). Matches diff_holdings selection."""
    filed_key = "" if filed_date is None else str(filed_date)
    amendment = str(filing_type or "").strip().upper().endswith("/A")
    return (filed_key, amendment, int(filing_id))


def holdings_visibility_sql(
    conn: Any, as_of: date | datetime | None = None, table_alias: str = "h"
) -> tuple[str, tuple[Any, ...]]:
    """Shared current/as-of predicate; legacy schemas retain their plain reads."""
    columns = get_table_columns(conn, "holdings")
    clauses: list[str] = []
    params: list[Any] = []
    if as_of is None:
        if "superseded_at" in columns:
            clauses.append(f"{table_alias}.superseded_at IS NULL")
    else:
        cutoff = _as_of_literal(_normalize_as_of(as_of))
        if "knowledge_time" in columns:
            knowledge_cutoff, _ = _instant_compare_sql(
                conn, "knowledge_time", "<=", table_alias=table_alias
            )
            clauses.append(knowledge_cutoff)
            # For SQLite, the same cutoff must be passed 4 times for microsecond comparison
            if is_sqlite(conn):
                params.extend([cutoff] * 4)
            else:
                params.append(cutoff)
        if "superseded_at" in columns:
            superseded_cutoff, _ = _instant_compare_sql(
                conn, "superseded_at", ">", table_alias=table_alias
            )
            clauses.append(f"({table_alias}.superseded_at IS NULL OR {superseded_cutoff})")
            # For SQLite, the same cutoff must be passed 4 times for microsecond comparison
            if is_sqlite(conn):
                params.extend([cutoff] * 4)
            else:
                params.append(cutoff)
    return " AND ".join(clauses) or "1=1", tuple(params)


def current_holdings_for_filing(
    conn: Any, filing_id: int, as_of: date | datetime | None = None
) -> list[dict[str, Any]]:
    """Select visible positions without deleting historical observations."""
    predicate, params = holdings_visibility_sql(conn, as_of)
    result = conn.execute(
        f"SELECT h.cusip, h.shares, h.value_usd, h.name_of_issuer "
        f"FROM holdings h WHERE h.filing_id = {get_placeholder(conn)} "
        f"AND {predicate} ORDER BY h.cusip",
        (filing_id, *params),
    )
    return [
        (
            dict(zip(("cusip", "shares", "value_usd", "name_of_issuer"), row, strict=True))
            if not hasattr(row, "keys")
            else dict(row)
        )
        for row in result.fetchall()
    ]


def current_holdings_sql(table_alias: str = "h") -> str:
    """SQL predicate selecting non-superseded holdings rows."""
    return f"{table_alias}.superseded_at IS NULL"


def current_holdings(
    conn: Any,
    *,
    manager_id: int | None = None,
    filing_id: int | None = None,
) -> list[dict[str, Any]]:
    """Return current (non-superseded) holdings, optionally filtered."""
    columns = get_table_columns(conn, "holdings")
    if "holding_id" not in columns and "id" not in columns:
        return []
    holding_order_column = "holding_id" if "holding_id" in columns else "id"
    marker = get_placeholder(conn)
    where: list[str] = []
    params: list[Any] = []
    if "superseded_at" in columns:
        where.append("h.superseded_at IS NULL")
    join_filings = manager_id is not None
    if filing_id is not None:
        where.append(f"h.filing_id = {marker}")
        params.append(filing_id)
    if manager_id is not None:
        where.append(f"f.manager_id = {marker}")
        params.append(manager_id)
    where_sql = (" WHERE " + " AND ".join(where)) if where else ""
    if join_filings:
        sql = (
            "SELECT h.* FROM holdings h "
            "JOIN filings f ON f.filing_id = h.filing_id"
            f"{where_sql} ORDER BY h.{holding_order_column}"
        )
    else:
        sql = f"SELECT h.* FROM holdings h{where_sql} ORDER BY h.{holding_order_column}"
    result = conn.execute(sql, tuple(params))
    return _rows_as_dicts(result)


def holdings_as_of(
    conn: Any,
    manager_id: int,
    as_of_date: date | datetime,
) -> list[dict[str, Any]]:
    """Return authoritative holdings known by ``as_of_date`` for a manager.

    A row is visible when ``knowledge_time <= as_of`` and
    (``superseded_at`` is null or ``superseded_at > as_of``). Among filings with
    ``filed_date <= as_of``, the latest filing per ``period_end`` (else
    ``filed_date``) is selected, then that filing's visible holdings are returned.
    Same-day ties prefer amendments, then the largest filing ID, matching the
    holdings-diff selector. Schemas without a filing type retain the ID tie-break.
    """
    holdings_columns = get_table_columns(conn, "holdings")
    filing_columns = get_table_columns(conn, "filings")
    if (
        "filing_id" not in holdings_columns
        or "filing_id" not in filing_columns
        or ("holding_id" not in holdings_columns and "id" not in holdings_columns)
    ):
        return []

    as_of = _normalize_as_of(as_of_date)
    as_of_text = _as_of_literal(as_of)
    as_of_day = as_of.date().isoformat()
    marker = get_placeholder(conn)
    has_knowledge = "knowledge_time" in holdings_columns
    has_superseded = "superseded_at" in holdings_columns
    holding_order_column = "holding_id" if "holding_id" in holdings_columns else "id"
    period_expr = (
        "COALESCE(f.period_end, f.filed_date)" if "period_end" in filing_columns else "f.filed_date"
    )

    # Load candidate filings for the manager filed by as_of, then pick latest
    # per period in Python so SQLite/Postgres stay aligned without dialect SQL.
    type_expr = "f.type" if "type" in filing_columns else "NULL"
    filing_sql = (
        f"SELECT f.filing_id, f.filed_date, {period_expr} AS event_time, "
        f"{type_expr} AS filing_type "
        f"FROM filings f "
        f"WHERE f.manager_id = {marker} "
        f"AND f.filed_date IS NOT NULL "
        f"AND f.filed_date <= {marker}"
    )
    filing_params: list[Any] = [manager_id, as_of_day]
    if has_knowledge:
        visible_cutoff, visible_marker = _instant_compare_sql(
            conn, "knowledge_time", "<=", table_alias="h_visible"
        )
        filing_sql += (
            " AND EXISTS (SELECT 1 FROM holdings h_visible "
            f"WHERE h_visible.filing_id = f.filing_id AND {visible_cutoff})"
        )
        # For SQLite, the same cutoff must be passed 4 times for microsecond comparison
        if is_sqlite(conn):
            filing_params.extend([as_of_text] * 4)
        else:
            filing_params.append(as_of_text)
    filing_rows = conn.execute(filing_sql, tuple(filing_params)).fetchall()
    if not filing_rows:
        return []

    latest_by_period: dict[str, tuple[int, tuple[str, bool, int]]] = {}
    for row in filing_rows:
        if hasattr(row, "keys"):
            filing_id = row["filing_id"]
            filed_date = row["filed_date"]
            event_time = row["event_time"]
            filing_type = row["filing_type"]
        else:
            filing_id, filed_date, event_time, filing_type = row[0], row[1], row[2], row[3]
        period_key = str(event_time)
        rank = period_authority_sort_key(filed_date, filing_type, int(filing_id))
        candidate = (int(filing_id), rank)
        prev = latest_by_period.get(period_key)
        if prev is None or rank > prev[1]:
            latest_by_period[period_key] = candidate

    selected_ids = [int(item[0]) for item in latest_by_period.values()]
    if not selected_ids:
        return []

    placeholders = ", ".join(marker for _ in selected_ids)
    where = [f"h.filing_id IN ({placeholders})"]
    params: list[Any] = list(selected_ids)
    if has_knowledge:
        knowledge_cutoff, _ = _instant_compare_sql(conn, "knowledge_time", "<=", table_alias="h")
        where.append(knowledge_cutoff)
        # For SQLite, the same cutoff must be passed 4 times for microsecond comparison
        if is_sqlite(conn):
            params.extend([as_of_text] * 4)
        else:
            params.append(as_of_text)
    if has_superseded:
        superseded_cutoff, _ = _instant_compare_sql(conn, "superseded_at", ">", table_alias="h")
        where.append(f"(h.superseded_at IS NULL OR {superseded_cutoff})")
        # For SQLite, the same cutoff must be passed 4 times for microsecond comparison
        if is_sqlite(conn):
            params.extend([as_of_text] * 4)
        else:
            params.append(as_of_text)

    sql = (
        "SELECT h.* FROM holdings h "
        f"WHERE {' AND '.join(where)} "
        f"ORDER BY h.filing_id, h.{holding_order_column}"
    )
    result = conn.execute(sql, tuple(params))
    return _rows_as_dicts(result)


def _rows_as_dicts(result: Any) -> list[dict[str, Any]]:
    rows = result.fetchall() if hasattr(result, "fetchall") else list(result)
    if not rows:
        return []
    if hasattr(rows[0], "keys"):
        return [dict(row) for row in rows]
    description = getattr(result, "description", None)
    if description:
        keys = [col[0] for col in description]
        return [dict(zip(keys, row, strict=False)) for row in rows]
    return [{f"col_{idx}": value for idx, value in enumerate(row)} for row in rows]
