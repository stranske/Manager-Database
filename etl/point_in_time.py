"""Point-in-time holdings helpers (bitemporal as-of + current view).

Implements Manager-Database #1463 / design #1400.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Hashable, Iterable, Mapping
from datetime import UTC, date, datetime
from typing import Any

from adapters.base import get_placeholder, get_table_columns, is_sqlite

logger = logging.getLogger(__name__)


def _normalize_as_of(as_of: date | datetime) -> datetime:
    if isinstance(as_of, datetime):
        if as_of.tzinfo is None:
            return as_of.replace(tzinfo=UTC)
        return as_of.astimezone(UTC)
    return datetime(as_of.year, as_of.month, as_of.day, tzinfo=UTC)


def _as_of_literal(as_of: datetime) -> str:
    return as_of.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _sqlite_instant_micros_expr(ref: str) -> str:
    """Convert an ISO timestamp to integer UTC epoch microseconds."""
    point = f"instr({ref}, '.')"
    tail = f"substr({ref}, {point} + 1)"
    zone = f"ltrim({tail}, '0123456789')"
    digits = f"substr({tail}, 1, length({tail}) - length({zone}))"
    whole = f"substr({ref}, 1, {point} - 1) || {zone}"

    # Keep the zone but strip the fraction before SQLite can round the seconds.
    return (
        f"(CASE WHEN {point} = 0 THEN CAST(strftime('%s', {ref}) AS INTEGER) * 1000000 "
        f"ELSE CAST(strftime('%s', {whole}) AS INTEGER) * 1000000 "
        f"+ CAST(substr(NULLIF({digits}, '') || '000000', 1, 6) AS INTEGER) END)"
    )


def _instant_compare_sql(
    conn: Any, column: str, op: str, table_alias: str | None = None
) -> tuple[str, str]:
    """SQL fragment comparing a timestamp column to one bound cutoff."""
    col = f"{table_alias}.{column}" if table_alias else column
    marker = get_placeholder(conn)
    if is_sqlite(conn):
        left = _sqlite_instant_micros_expr(col)
        cutoff = _sqlite_instant_micros_expr("cutoff")
        # Give the bound cutoff a name so the expression can reuse it.
        return f"{left} {op} (SELECT {cutoff} FROM (SELECT {marker} AS cutoff))", marker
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


def _normalize_amendment_type(value: Any) -> str | None:
    if value is None:
        return None
    normalized = " ".join(str(value).replace("_", " ").replace("-", " ").strip().upper().split())
    return normalized or None


def _extract_payload_amendment_type(parsed_payload: Any) -> str | None:
    payload = parsed_payload
    if isinstance(payload, (bytes, bytearray)):
        try:
            payload = payload.decode("utf-8")
        except UnicodeDecodeError:
            logger.warning(
                "Malformed non-UTF-8 parsed_payload while checking amendment_type; "
                "defaulting to replacement semantics"
            )
            return None
    if isinstance(payload, str):
        text = payload.strip()
        if not text or not text.startswith("{"):
            return None
        try:
            payload = json.loads(text)
        except (ValueError, TypeError):
            logger.warning(
                "Malformed JSON parsed_payload while checking amendment_type; "
                "defaulting to replacement semantics"
            )
            return None
    if not isinstance(payload, Mapping):
        return None
    for key in ("amendment_type", "amendmentType"):
        if key in payload:
            normalized = _normalize_amendment_type(payload.get(key))
            if normalized is not None:
                return normalized
    return None


def is_new_holdings_amendment(
    filing_type: Any,
    amendment_type: Any = None,
    parsed_payload: Any = None,
) -> bool:
    """Return True only when an amendment explicitly declares ``NEW HOLDINGS`` semantics.

    Undeclared ``13F-HR/A`` filings default to full-restatement replacement so
    disjoint restatements never suppress ``EXIT`` deltas.
    """
    type_upper = str(filing_type or "").strip().upper()
    is_amendment = type_upper.endswith("/A") or "/A" in type_upper
    if not is_amendment:
        return False
    explicit = _normalize_amendment_type(amendment_type)
    if explicit is not None:
        return explicit == "NEW HOLDINGS"
    from_payload = _extract_payload_amendment_type(parsed_payload)
    if from_payload is not None:
        return from_payload == "NEW HOLDINGS"
    normalized_type = _normalize_amendment_type(filing_type) or ""
    return "NEW HOLDINGS" in normalized_type


def resolve_period_contributing_filings[PeriodT: Hashable](
    filings: Iterable[tuple[PeriodT, int, Any, Any, Any, Any]],
) -> dict[PeriodT, tuple[int, ...]]:
    """Resolve each period's visible filings to ordered contributing filing IDs.

    Each entry is ``(period_key, filing_id, filed_date, filing_type,
    amendment_type, parsed_payload)``. Filings within a period are ordered by
    ``period_authority_sort_key``; walking downward from the highest-authority
    filing keeps every declared ``NEW HOLDINGS`` amendment down to and including
    the latest baseline or replacement restatement (mirroring
    ``diff_holdings._fetch_authoritative_period_holdings``). Returned tuples are
    ordered from baseline/restatement first to latest addition last.
    """
    by_period: dict[PeriodT, list[tuple[tuple[str, bool, int], int, bool]]] = {}
    for period_key, filing_id, filed_date, filing_type, amendment_type, parsed_payload in filings:
        fid = int(filing_id)
        rank = period_authority_sort_key(filed_date, filing_type, fid)
        is_addition = is_new_holdings_amendment(filing_type, amendment_type, parsed_payload)
        by_period.setdefault(period_key, []).append((rank, fid, is_addition))

    resolved: dict[PeriodT, tuple[int, ...]] = {}
    for period_key, entries in by_period.items():
        entries.sort(key=lambda item: item[0], reverse=True)
        chain: list[int] = []
        seen: set[int] = set()
        for _rank, fid, is_addition in entries:
            if fid in seen:
                continue
            seen.add(fid)
            chain.append(fid)
            if not is_addition:
                break
        chain.reverse()
        resolved[period_key] = tuple(chain)
    return resolved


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
            params.append(cutoff)
        if "superseded_at" in columns:
            superseded_cutoff, _ = _instant_compare_sql(
                conn, "superseded_at", ">", table_alias=table_alias
            )
            clauses.append(f"({table_alias}.superseded_at IS NULL OR {superseded_cutoff})")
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
    ``filed_date <= as_of``, each ``period_end`` (else ``filed_date``) resolves
    to its baseline or latest replacement restatement plus every known later
    declared ``NEW HOLDINGS`` amendment, then those filings' visible holdings
    are returned. Same-day ties prefer amendments, then the largest filing ID,
    matching the holdings-diff selector. Schemas without a filing type retain
    the ID tie-break.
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

    # Load candidate filings for the manager filed by as_of, then resolve
    # contributing filing chains per period in Python so SQLite/Postgres stay
    # aligned without dialect SQL.
    type_expr = "f.type" if "type" in filing_columns else "NULL"
    amend_type_expr = "f.amendment_type" if "amendment_type" in filing_columns else "NULL"
    payload_expr = "f.parsed_payload" if "parsed_payload" in filing_columns else "NULL"
    filing_sql = (
        f"SELECT f.filing_id, f.filed_date, {period_expr} AS event_time, "
        f"{type_expr} AS filing_type, "
        f"{amend_type_expr} AS amendment_type, "
        f"{payload_expr} AS parsed_payload "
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
        filing_params.append(as_of_text)
    filing_rows = conn.execute(filing_sql, tuple(filing_params)).fetchall()
    if not filing_rows:
        return []

    period_entries: list[tuple[str, int, Any, Any, Any, Any]] = []
    for row in filing_rows:
        if hasattr(row, "keys"):
            filing_id = row["filing_id"]
            filed_date = row["filed_date"]
            event_time = row["event_time"]
            filing_type = row["filing_type"]
            amendment_type = row["amendment_type"]
            parsed_payload = row["parsed_payload"]
        else:
            (
                filing_id,
                filed_date,
                event_time,
                filing_type,
                amendment_type,
                parsed_payload,
            ) = (row[0], row[1], row[2], row[3], row[4], row[5])
        period_entries.append(
            (
                str(event_time),
                int(filing_id),
                filed_date,
                filing_type,
                amendment_type,
                parsed_payload,
            )
        )

    contributing_by_period = resolve_period_contributing_filings(period_entries)
    selected_ids = [
        filing_id for filing_ids in contributing_by_period.values() for filing_id in filing_ids
    ]
    if not selected_ids:
        return []

    placeholders = ", ".join(marker for _ in selected_ids)
    where = [f"h.filing_id IN ({placeholders})"]
    params: list[Any] = list(selected_ids)
    if has_knowledge:
        knowledge_cutoff, _ = _instant_compare_sql(conn, "knowledge_time", "<=", table_alias="h")
        where.append(knowledge_cutoff)
        params.append(as_of_text)
    if has_superseded:
        superseded_cutoff, _ = _instant_compare_sql(conn, "superseded_at", ">", table_alias="h")
        where.append(f"(h.superseded_at IS NULL OR {superseded_cutoff})")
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
