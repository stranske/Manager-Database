"""Prefect flow orchestrating filing ingestion across jurisdictions."""

from __future__ import annotations

import json
import logging
import os
import sqlite3
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any, cast

import boto3
from prefect import flow, task

from adapters.base import (
    DEFAULT_SQLITE_DB_PATH,
    connect_db,
    get_adapter,
    get_placeholder,
    get_table_columns,
    is_sqlite,
)
from adapters.base import (
    manager_id_column as shared_manager_id_column,
)
from etl.logging_setup import configure_logging, log_outcome
from services.manager_deletion import (
    ManagerErasureFenceError,
    acquire_manager_ingestion_lock,
    manager_deletion_active,
    release_manager_ingestion_lock,
)


def store_document(
    text: str,
    db_path: str | None = None,
    manager_id: int | None = None,
    kind: str = "note",
    filename: str | None = None,
    *,
    connection: Any | None = None,
) -> int:
    # Indexing failures must reach fetch_and_store's transaction rollback.
    from embeddings import store_document as _store_document

    return _store_document(
        text,
        db_path=db_path,
        manager_id=manager_id,
        kind=kind,
        filename=filename,
        connection=connection,
    )


RAW_DIR = Path(os.getenv("RAW_DIR", "./data/raw"))
RAW_DIR.mkdir(parents=True, exist_ok=True)

S3 = boto3.client(
    "s3",
    endpoint_url=os.getenv("MINIO_ENDPOINT", "http://localhost:9000"),
    aws_access_key_id=os.getenv("MINIO_ROOT_USER", "minio"),
    aws_secret_access_key=os.getenv("MINIO_ROOT_PASSWORD", "minio123"),
    region_name=os.getenv("MINIO_REGION", "us-east-1"),
)
BUCKET = os.getenv("MINIO_BUCKET", "filings")
DB_PATH = os.getenv("DB_PATH", DEFAULT_SQLITE_DB_PATH)

_ADAPTER_MAP = {"us": "edgar", "uk": "uk", "ca": "canada", "sg": "mas", "au": "asic"}
_IDENTIFIER_ENV = {
    "us": "CIK_LIST",
    "uk": "UK_COMPANY_NUMBERS",
    "ca": "CA_CIK_LIST",
    "sg": "SG_ENTITY_IDS",
    "au": "AU_ASIC_IDS",
}
_IDENTIFIER_DEFAULT = {
    "us": "0001791786,0001434997",
    "uk": "",
    "ca": "",
    "sg": "",
    "au": "",
}

configure_logging("ingest_flow")
logger = logging.getLogger(__name__)

Fetcher = Callable[[str, str], Awaitable[list[dict[str, Any]]]]

_table_columns = get_table_columns


def _manager_id_column(conn: Any) -> str | None:
    return shared_manager_id_column(conn)


def _ensure_filing_tables(conn: Any) -> None:
    if is_sqlite(conn):
        conn.execute("""CREATE TABLE IF NOT EXISTS filings (
                id INTEGER PRIMARY KEY,
                manager_id INTEGER,
                source TEXT NOT NULL,
                external_id TEXT NOT NULL,
                filed_date TEXT,
                type TEXT,
                storage_key TEXT,
                parsed_payload TEXT
            )""")
        filing_columns = _table_columns(conn, "filings")
        if "storage_key" not in filing_columns:
            conn.execute("ALTER TABLE filings ADD COLUMN storage_key TEXT")
            filing_columns.add("storage_key")
        if {"source", "external_id"}.issubset(filing_columns):
            conn.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS filings_source_external_idx "
                "ON filings(source, external_id)"
            )
        elif "raw_key" in filing_columns:
            conn.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS filings_raw_key_idx ON filings(raw_key)"
            )
        conn.execute("""CREATE TABLE IF NOT EXISTS holdings (
                id INTEGER PRIMARY KEY,
                filing_id INTEGER,
                manager_id INTEGER,
                cik TEXT,
                accession TEXT,
                filed DATE,
                nameOfIssuer TEXT,
                cusip TEXT,
                value INTEGER,
                sshPrnamt INTEGER
            )""")
        sqlite_pk = "INTEGER PRIMARY KEY " + "AUTO" + "INCREMENT"
        conn.execute(f"""CREATE TABLE IF NOT EXISTS documents (
                doc_id {sqlite_pk},
                manager_id INTEGER,
                kind TEXT NOT NULL DEFAULT 'note',
                filename TEXT,
                sha256 TEXT,
                text TEXT,
                embedding TEXT,
                created_at TEXT DEFAULT (datetime('now'))
            )""")
        return
    conn.execute("""CREATE TABLE IF NOT EXISTS filings (
            id bigserial PRIMARY KEY,
            manager_id bigint,
            source text NOT NULL,
            external_id text NOT NULL,
            filed_date date,
            type text,
            storage_key text,
            parsed_payload jsonb
        )""")
    conn.execute("ALTER TABLE filings ADD COLUMN IF NOT EXISTS storage_key text")
    filing_columns = _table_columns(conn, "filings")
    if {"source", "external_id"}.issubset(filing_columns):
        conn.execute(
            "CREATE UNIQUE INDEX IF NOT EXISTS filings_source_external_idx "
            "ON filings(source, external_id)"
        )
    elif "raw_key" in filing_columns:
        conn.execute("CREATE UNIQUE INDEX IF NOT EXISTS filings_raw_key_idx ON filings(raw_key)")
    conn.execute("""CREATE TABLE IF NOT EXISTS holdings (
            id bigserial PRIMARY KEY,
            filing_id bigint,
            manager_id bigint,
            cik text,
            accession text,
            filed date,
            \"nameOfIssuer\" text,
            cusip text,
            value bigint,
            \"sshPrnamt\" bigint
        )""")


def _lookup_manager_id(conn: Any, jurisdiction: str, identifier: str) -> int | None:
    id_column = _manager_id_column(conn)
    if not id_column:
        return None
    marker = get_placeholder(conn)
    try:
        if jurisdiction in {"us", "ca"}:
            row = conn.execute(
                f"SELECT {id_column} FROM managers WHERE cik = {marker} LIMIT 1",
                (identifier,),
            ).fetchone()
        elif jurisdiction in {"uk", "sg", "au"}:
            registry_key = {
                "uk": "uk_company_number",
                "sg": "sg_entity_id",
                "au": "au_asic_id",
            }[jurisdiction]
            if is_sqlite(conn):
                row = conn.execute(
                    f"SELECT {id_column} FROM managers "
                    f"WHERE json_extract(registry_ids, '$.{registry_key}') = ? LIMIT 1",
                    (identifier,),
                ).fetchone()
            else:
                row = conn.execute(
                    f"SELECT {id_column} FROM managers "
                    f"WHERE registry_ids->>'{registry_key}' = %s LIMIT 1",
                    (identifier,),
                ).fetchone()
        else:
            row = None
    except Exception:
        logger.warning(
            "Failed to look up manager",
            extra={"jurisdiction": jurisdiction, "identifier": identifier},
            exc_info=True,
        )
        return None
    if not row or row[0] is None:
        return None
    manager_id = int(row[0])
    if manager_deletion_active(conn, manager_id):
        logger.warning(
            "Manager not found or deletion is active; skipping ingestion",
            extra={"manager_id": manager_id, "jurisdiction": jurisdiction},
        )
        return None
    return manager_id


def _filing_external_id(filing: dict[str, Any], jurisdiction: str) -> str:
    if jurisdiction == "uk":
        return str(filing.get("transaction_id", ""))
    if jurisdiction in {"ca", "sg", "au"}:
        return str(filing.get("id") or filing.get("accession") or "")
    return str(filing.get("accession", ""))


def _filing_date(filing: dict[str, Any], jurisdiction: str) -> str | None:
    if jurisdiction in {"uk", "sg", "au"}:
        return filing.get("date")
    return filing.get("filed")


def _filing_type(
    parsed_rows: list[dict[str, Any]], filing: dict[str, Any], jurisdiction: str
) -> str:
    if jurisdiction in {"uk", "ca", "sg", "au"}:
        if not parsed_rows:
            return "unknown"
        first_row = parsed_rows[0]
        for key in ("filing_type", "type", "form_type", "form"):
            value = first_row.get(key)
            if value:
                return str(value)
        return "unknown"
    return str(filing.get("form") or "13F-HR")


def _existing_storage_key(conn: Any, source: str, external_id: str) -> str | None:
    """Return exact persisted provenance so re-ingestion never orphans an object."""
    columns = _table_columns(conn, "filings")
    if not {"source", "external_id", "storage_key"}.issubset(columns):
        return None
    marker = get_placeholder(conn)
    row = conn.execute(
        f"SELECT storage_key FROM filings WHERE source = {marker} "
        f"AND external_id = {marker} LIMIT 1",
        (source, external_id),
    ).fetchone()
    if not row or row[0] is None:
        return None
    value = str(row[0]).strip()
    return value or None


def _looks_like_holdings_rows(parsed_rows: list[dict[str, Any]]) -> bool:
    if not parsed_rows:
        return False
    required = {"nameOfIssuer", "cusip", "value", "sshPrnamt"}
    return all(required.issubset(row.keys()) for row in parsed_rows)


def _insert_filing(
    conn: Any,
    *,
    manager_id: int | None,
    source: str,
    external_id: str,
    filed_date: str | None,
    filing_type: str,
    parsed_rows: list[dict[str, Any]],
    storage_key: str | None = None,
) -> int:
    if manager_id is not None and manager_deletion_active(conn, manager_id):
        raise ManagerErasureFenceError(
            "Manager erasure fence blocked ingestion write",
        )
    payload = json.dumps(parsed_rows)
    filing_columns = _table_columns(conn, "filings")
    id_column = "filing_id" if "filing_id" in filing_columns else "id"
    raw_key = f"{source}:{external_id}"
    has_external_id = "external_id" in filing_columns

    if is_sqlite(conn):
        if has_external_id:
            storage_columns = ", storage_key" if "storage_key" in filing_columns else ""
            storage_values = ", ?" if "storage_key" in filing_columns else ""
            storage_update = (
                ", storage_key = excluded.storage_key" if "storage_key" in filing_columns else ""
            )
            params: tuple[Any, ...] = (
                manager_id,
                source,
                external_id,
                filed_date,
                filing_type,
                payload,
            )
            if "storage_key" in filing_columns:
                params = (*params, storage_key)
            sql = (
                "INSERT INTO filings(manager_id, source, external_id, filed_date, type, parsed_payload"
                f"{storage_columns}) VALUES (?, ?, ?, ?, ?, ?{storage_values}) "
                "ON CONFLICT(source, external_id) DO UPDATE SET "
                "manager_id = excluded.manager_id, "
                "filed_date = excluded.filed_date, "
                "type = excluded.type, "
                f"parsed_payload = excluded.parsed_payload{storage_update} "
                f"RETURNING {id_column}"
            )
            row = conn.execute(sql, params).fetchone()
            return int(row[0]) if row and row[0] is not None else 0
        storage_columns = ", storage_key" if "storage_key" in filing_columns else ""
        storage_values = ", ?" if "storage_key" in filing_columns else ""
        storage_update = (
            ", storage_key = excluded.storage_key" if "storage_key" in filing_columns else ""
        )
        params = (manager_id, source, filing_type, filed_date, raw_key, payload)
        if "storage_key" in filing_columns:
            params = (*params, storage_key)
        sql = (
            "INSERT INTO filings(manager_id, source, type, filed_date, raw_key, parsed_payload"
            f"{storage_columns}) VALUES (?, ?, ?, ?, ?, ?{storage_values}) "
            "ON CONFLICT(raw_key) DO UPDATE SET "
            "manager_id = excluded.manager_id, "
            "filed_date = excluded.filed_date, "
            "type = excluded.type, "
            f"parsed_payload = excluded.parsed_payload{storage_update} "
            f"RETURNING {id_column}"
        )
        row = conn.execute(sql, params).fetchone()
        return int(row[0]) if row and row[0] is not None else 0
    if has_external_id:
        storage_columns = ", storage_key" if "storage_key" in filing_columns else ""
        storage_values = ", %s" if "storage_key" in filing_columns else ""
        storage_update = (
            ", storage_key = EXCLUDED.storage_key" if "storage_key" in filing_columns else ""
        )
        params = (manager_id, source, external_id, filed_date, filing_type, payload)
        if "storage_key" in filing_columns:
            params = (*params, storage_key)
        sql = (
            "INSERT INTO filings(manager_id, source, external_id, filed_date, type, parsed_payload"
            f"{storage_columns}) VALUES (%s, %s, %s, %s, %s, %s::jsonb{storage_values}) "
            "ON CONFLICT (source, external_id) DO UPDATE SET "
            "manager_id = EXCLUDED.manager_id, "
            "filed_date = EXCLUDED.filed_date, "
            "type = EXCLUDED.type, "
            f"parsed_payload = EXCLUDED.parsed_payload{storage_update} "
            f"RETURNING {id_column}"
        )
        row = conn.execute(sql, params).fetchone()
        return int(row[0]) if row and row[0] is not None else 0
    storage_columns = ", storage_key" if "storage_key" in filing_columns else ""
    storage_values = ", %s" if "storage_key" in filing_columns else ""
    storage_update = (
        ", storage_key = EXCLUDED.storage_key" if "storage_key" in filing_columns else ""
    )
    params = (manager_id, filing_type, filed_date, source, raw_key, payload)
    if "storage_key" in filing_columns:
        params = (*params, storage_key)
    sql = (
        "INSERT INTO filings(manager_id, type, filed_date, source, raw_key, parsed_payload"
        f"{storage_columns}) VALUES (%s, %s, %s, %s, %s, %s::jsonb{storage_values}) "
        "ON CONFLICT (raw_key) DO UPDATE SET "
        "manager_id = EXCLUDED.manager_id, "
        "filed_date = EXCLUDED.filed_date, "
        "type = EXCLUDED.type, "
        f"parsed_payload = EXCLUDED.parsed_payload{storage_update} "
        f"RETURNING {id_column}"
    )
    row = conn.execute(sql, params).fetchone()
    return int(row[0]) if row and row[0] is not None else 0


def _holdings_content_hash(parsed_rows: list[dict[str, Any]]) -> str:
    """Stable content fingerprint so identical re-ingests are no-ops."""
    import hashlib

    normalized: list[tuple[Any, ...]] = []
    for row in parsed_rows:
        normalized.append(
            (
                str(row.get("cusip") or ""),
                str(row.get("nameOfIssuer") or ""),
                int(row.get("sshPrnamt") or 0),
                int(row.get("value") or 0),
            )
        )
    normalized.sort()
    payload = json.dumps(normalized, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _bitemporal_enabled(holdings_columns: set[str]) -> bool:
    return {"knowledge_time", "superseded_at", "version"}.issubset(holdings_columns)


def _current_content_hash(conn: Any, *, filing_id: int) -> str | None:
    holdings_columns = _table_columns(conn, "holdings")
    if "content_hash" not in holdings_columns or "filing_id" not in holdings_columns:
        return None
    marker = get_placeholder(conn)
    order_sql = ""
    if "version" in holdings_columns:
        order_sql = " ORDER BY version DESC"
    elif "knowledge_time" in holdings_columns:
        order_sql = " ORDER BY knowledge_time DESC"
    row = conn.execute(
        f"SELECT content_hash FROM holdings "
        f"WHERE filing_id = {marker} AND content_hash IS NOT NULL"
        f"{order_sql} LIMIT 1",
        (filing_id,),
    ).fetchone()
    if not row:
        return None
    return str(row[0]) if row[0] is not None else None


def _next_holdings_version(conn: Any, *, filing_id: int) -> int:
    marker = get_placeholder(conn)
    row = conn.execute(
        f"SELECT COALESCE(MAX(version), 0) FROM holdings WHERE filing_id = {marker}",
        (filing_id,),
    ).fetchone()
    current = int(row[0] or 0) if row else 0
    return current + 1


def _supersede_current_holdings(conn: Any, *, filing_id: int, knowledge_time: str) -> None:
    marker = get_placeholder(conn)
    conn.execute(
        f"UPDATE holdings SET superseded_at = {marker} "
        f"WHERE filing_id = {marker} AND superseded_at IS NULL",
        (knowledge_time, filing_id),
    )


def _authority_filing_id_for_period(
    conn: Any,
    *,
    manager_id: int,
    event_time: Any,
    period_expr: str,
    filing_columns: set[str],
    incoming_filing_id: int,
) -> int | None:
    from etl.point_in_time import period_authority_sort_key

    marker = get_placeholder(conn)
    type_expr = "type" if "type" in filing_columns else "NULL"
    rows = conn.execute(
        f"SELECT filing_id, filed_date, {type_expr} AS filing_type FROM filings "
        f"WHERE manager_id = {marker} AND {period_expr} = {marker} "
        f"AND (filing_id = {marker} OR EXISTS ("
        f"SELECT 1 FROM holdings h_authority "
        f"WHERE h_authority.filing_id = filings.filing_id))",
        (manager_id, event_time, incoming_filing_id),
    ).fetchall()
    best_id: int | None = None
    best_key: tuple[str, bool, int] | None = None
    for row in rows:
        if hasattr(row, "keys"):
            fid = int(row["filing_id"])
            filed_date = row["filed_date"]
            filing_type = row["filing_type"]
        else:
            fid, filed_date, filing_type = int(row[0]), row[1], row[2]
        key = period_authority_sort_key(filed_date, filing_type, fid)
        if best_key is None or key > best_key:
            best_key = key
            best_id = fid
    return best_id


def _supersede_prior_period_holdings(
    conn: Any,
    *,
    manager_id: int,
    filing_id: int,
    knowledge_time: str,
) -> bool:
    """Mark prior filings' current holdings superseded for the same event period.

    Returns True when ``filing_id`` remains current (superseding prior filings
    for non-``NEW HOLDINGS`` filings, or leaving prior filings intact when
    ``filing_id`` is a declared ``NEW HOLDINGS`` amendment). Returns False when
    a higher-authority non-``NEW HOLDINGS`` filing already covers the period so
    callers can mark the newly written rows superseded instead of leaving them
    current.
    """
    from etl.point_in_time import is_new_holdings_amendment, period_authority_sort_key

    holdings_columns = _table_columns(conn, "holdings")
    filing_columns = _table_columns(conn, "filings")
    if not _bitemporal_enabled(holdings_columns):
        return True
    if "period_end" not in filing_columns and "filed_date" not in filing_columns:
        return True
    marker = get_placeholder(conn)
    period_expr = (
        "COALESCE(period_end, filed_date)" if "period_end" in filing_columns else "filed_date"
    )
    period_row = conn.execute(
        f"SELECT {period_expr}, manager_id FROM filings WHERE filing_id = {marker}",
        (filing_id,),
    ).fetchone()
    if not period_row or period_row[0] is None:
        return True
    event_time = period_row[0]
    owner_id = int(period_row[1]) if period_row[1] is not None else manager_id
    type_expr = "type" if "type" in filing_columns else "NULL"
    amend_type_expr = "amendment_type" if "amendment_type" in filing_columns else "NULL"
    payload_expr = "parsed_payload" if "parsed_payload" in filing_columns else "NULL"
    rows = conn.execute(
        f"SELECT filing_id, filed_date, {type_expr} AS filing_type, "
        f"{amend_type_expr} AS amendment_type, {payload_expr} AS parsed_payload "
        f"FROM filings "
        f"WHERE manager_id = {marker} AND {period_expr} = {marker} "
        f"AND (filing_id = {marker} OR EXISTS ("
        f"SELECT 1 FROM holdings h_authority "
        f"WHERE h_authority.filing_id = filings.filing_id))",
        (owner_id, event_time, filing_id),
    ).fetchall()
    period_entries: list[tuple[int, tuple[str, bool, int], bool]] = []
    incoming_entry: tuple[int, tuple[str, bool, int], bool] | None = None
    for row in rows:
        if hasattr(row, "keys"):
            fid = int(row["filing_id"])
            filed_date = row["filed_date"]
            filing_type = row["filing_type"]
            amendment_type = row["amendment_type"]
            parsed_payload = row["parsed_payload"]
        else:
            fid, filed_date, filing_type, amendment_type, parsed_payload = (
                int(row[0]),
                row[1],
                row[2],
                row[3],
                row[4],
            )
        rank = period_authority_sort_key(filed_date, filing_type, fid)
        is_nh = is_new_holdings_amendment(filing_type, amendment_type, parsed_payload)
        entry = (fid, rank, is_nh)
        period_entries.append(entry)
        if fid == filing_id:
            incoming_entry = entry
    if incoming_entry is None:
        return False
    _, incoming_rank, incoming_is_nh = incoming_entry
    # Any higher-authority full filing/restatement supersedes this filing.
    if any(rank > incoming_rank and not is_nh for _, rank, is_nh in period_entries):
        return False
    if incoming_is_nh:
        # Declared NEW HOLDINGS amendments add positions without superseding the baseline.
        return True
    for prior_id, rank, _ in period_entries:
        if prior_id == filing_id or rank >= incoming_rank:
            continue
        conn.execute(
            f"UPDATE holdings SET superseded_at = {marker} "
            f"WHERE filing_id = {marker} AND superseded_at IS NULL",
            (knowledge_time, prior_id),
        )
    return True


def _restore_new_holdings_baseline_holdings(
    conn: Any,
    *,
    manager_id: int,
    filing_id: int,
) -> int:
    """Restore latest-version baseline holdings superseded before NEW HOLDINGS semantics.

    Only acts when the period's highest-authority filing is a declared
    ``NEW HOLDINGS`` amendment and ``filing_id`` belongs to its active chain
    (down to and including the first non-``NEW HOLDINGS`` baseline filing).
    Returns the number of holdings rows restored to current (``superseded_at IS NULL``).
    """
    from etl.point_in_time import is_new_holdings_amendment, period_authority_sort_key

    holdings_columns = _table_columns(conn, "holdings")
    filing_columns = _table_columns(conn, "filings")
    if not _bitemporal_enabled(holdings_columns) or "filing_id" not in filing_columns:
        return 0
    if "period_end" not in filing_columns and "filed_date" not in filing_columns:
        return 0
    marker = get_placeholder(conn)
    period_expr = (
        "COALESCE(period_end, filed_date)" if "period_end" in filing_columns else "filed_date"
    )
    period_row = conn.execute(
        f"SELECT {period_expr}, manager_id FROM filings WHERE filing_id = {marker}",
        (filing_id,),
    ).fetchone()
    if not period_row or period_row[0] is None:
        return 0
    event_time = period_row[0]
    owner_id = int(period_row[1]) if period_row[1] is not None else manager_id
    type_expr = "type" if "type" in filing_columns else "NULL"
    amend_type_expr = "amendment_type" if "amendment_type" in filing_columns else "NULL"
    payload_expr = "parsed_payload" if "parsed_payload" in filing_columns else "NULL"
    rows = conn.execute(
        f"SELECT filing_id, filed_date, {type_expr} AS filing_type, "
        f"{amend_type_expr} AS amendment_type, {payload_expr} AS parsed_payload "
        f"FROM filings "
        f"WHERE manager_id = {marker} AND {period_expr} = {marker} "
        f"AND EXISTS ("
        f"SELECT 1 FROM holdings h_authority "
        f"WHERE h_authority.filing_id = filings.filing_id)",
        (owner_id, event_time),
    ).fetchall()
    period_entries: list[tuple[int, tuple[str, bool, int], bool]] = []
    for row in rows:
        if hasattr(row, "keys"):
            fid = int(row["filing_id"])
            filed_date = row["filed_date"]
            filing_type = row["filing_type"]
            amendment_type = row["amendment_type"]
            parsed_payload = row["parsed_payload"]
        else:
            fid, filed_date, filing_type, amendment_type, parsed_payload = (
                int(row[0]),
                row[1],
                row[2],
                row[3],
                row[4],
            )
        rank = period_authority_sort_key(filed_date, filing_type, fid)
        is_nh = is_new_holdings_amendment(filing_type, amendment_type, parsed_payload)
        period_entries.append((fid, rank, is_nh))
    if not period_entries:
        return 0
    period_entries.sort(key=lambda item: item[1], reverse=True)
    if not period_entries[0][2]:
        return 0
    active_chain: list[int] = []
    for fid, _, is_nh in period_entries:
        active_chain.append(fid)
        if not is_nh:
            break
    if filing_id not in active_chain:
        return 0
    restored_rows = 0
    for chain_fid in active_chain:
        has_current = conn.execute(
            f"SELECT 1 FROM holdings WHERE filing_id = {marker} AND superseded_at IS NULL LIMIT 1",
            (chain_fid,),
        ).fetchone()
        if has_current is not None:
            continue
        max_ver_row = conn.execute(
            f"SELECT MAX(version) FROM holdings WHERE filing_id = {marker}",
            (chain_fid,),
        ).fetchone()
        if not max_ver_row or max_ver_row[0] is None:
            continue
        max_version = int(max_ver_row[0])
        cursor = conn.execute(
            f"UPDATE holdings SET superseded_at = NULL "
            f"WHERE filing_id = {marker} AND version = {marker} AND superseded_at IS NOT NULL",
            (chain_fid, max_version),
        )
        rowcount = getattr(cursor, "rowcount", 0)
        if isinstance(rowcount, int) and rowcount > 0:
            restored_rows += rowcount
    return restored_rows


def _insert_holdings_rows(
    conn: Any,
    *,
    filing_id: int,
    manager_id: int | None,
    identifier: str,
    external_id: str,
    filed_date: str | None,
    parsed_rows: list[dict[str, Any]],
    jurisdiction: str,
    knowledge_time: str | None = None,
    version: int = 1,
    content_hash: str | None = None,
) -> int:
    from datetime import UTC, datetime

    holdings_columns = _table_columns(conn, "holdings")
    canonical_holdings = {"name_of_issuer", "shares", "value_usd"}.issubset(holdings_columns)
    marker = get_placeholder(conn)
    bitemporal = _bitemporal_enabled(holdings_columns)
    stamp = knowledge_time or datetime.now(UTC).replace(microsecond=0).isoformat().replace(
        "+00:00", "Z"
    )
    digest = content_hash or _holdings_content_hash(parsed_rows)

    if canonical_holdings:
        columns = ["filing_id", "cusip", "name_of_issuer", "shares", "value_usd"]
        if bitemporal:
            for optional in ("content_hash", "knowledge_time", "version"):
                if optional in holdings_columns:
                    columns.append(optional)
        sql = (
            f"INSERT INTO holdings({', '.join(columns)}) "
            f"VALUES ({','.join([marker] * len(columns))})"
        )
    else:
        columns = [
            "filing_id",
            "manager_id",
            "cik",
            "accession",
            "filed",
            "nameOfIssuer",
            "cusip",
            "value",
            "sshPrnamt",
        ]
        sql = (
            f"INSERT INTO holdings({', '.join(columns)}) "
            f"VALUES ({','.join([marker] * len(columns))})"
        )
    inserted = 0
    cik_value = identifier if jurisdiction == "us" else None
    for row in parsed_rows:
        if canonical_holdings:
            values: list[Any] = [
                filing_id,
                row.get("cusip"),
                row.get("nameOfIssuer"),
                int(row.get("sshPrnamt") or 0),
                int(row.get("value") or 0),
            ]
            if bitemporal:
                if "content_hash" in holdings_columns:
                    values.append(digest)
                if "knowledge_time" in holdings_columns:
                    values.append(stamp)
                if "version" in holdings_columns:
                    values.append(version)
            conn.execute(sql, tuple(values))
        else:
            conn.execute(
                sql,
                (
                    filing_id,
                    manager_id,
                    cik_value,
                    external_id,
                    filed_date,
                    row.get("nameOfIssuer"),
                    row.get("cusip"),
                    int(row.get("value") or 0),
                    int(row.get("sshPrnamt") or 0),
                ),
            )
        inserted += 1
    return inserted


def _delete_holdings_rows(conn: Any, *, filing_id: int) -> None:
    holdings_columns = _table_columns(conn, "holdings")
    if "filing_id" not in holdings_columns:
        return
    marker = get_placeholder(conn)
    conn.execute(f"DELETE FROM holdings WHERE filing_id = {marker}", (filing_id,))


def _run_in_transaction(conn: Any, work: Any) -> Any:
    transaction = getattr(conn, "transaction", None)
    if callable(transaction):
        with transaction():
            return work()
    return work()


def _rollback_quietly(conn: Any) -> None:
    rollback = getattr(conn, "rollback", None)
    if callable(rollback):
        try:
            rollback()
        except Exception:
            logger.warning("Failed to roll back ingest transaction", exc_info=True)


def _enable_transactional_writes(conn: Any) -> bool | None:
    if isinstance(conn, sqlite3.Connection) or not hasattr(conn, "autocommit"):
        return None
    original = bool(conn.autocommit)
    if original:
        conn.autocommit = False
    return original


def _restore_autocommit_quietly(conn: Any, original: bool | None) -> None:
    if original is None:
        return
    try:
        conn.autocommit = original
    except Exception:
        logger.warning("Failed to restore ingest database autocommit", exc_info=True)


def _close_quietly(conn: Any) -> None:
    close = getattr(conn, "close", None)
    if callable(close):
        try:
            close()
        except Exception:
            logger.warning("Failed to close ingest database connection", exc_info=True)


def _replace_holdings_rows(
    conn: Any,
    *,
    filing_id: int,
    manager_id: int,
    identifier: str,
    external_id: str,
    filed_date: str | None,
    parsed_rows: list[dict[str, Any]],
    jurisdiction: str,
) -> int:
    from datetime import UTC, datetime

    if not parsed_rows:
        return 0

    def _work() -> int:
        holdings_columns = _table_columns(conn, "holdings")
        digest = _holdings_content_hash(parsed_rows)
        if _bitemporal_enabled(holdings_columns):
            existing = _current_content_hash(conn, filing_id=filing_id)
            if existing is not None and existing == digest:
                # Identical re-ingest: avoid version churn, while repairing
                # baselines wrongly superseded before NEW HOLDINGS semantics.
                _restore_new_holdings_baseline_holdings(
                    conn,
                    manager_id=manager_id,
                    filing_id=filing_id,
                )
                return 0
            stamp = datetime.now(UTC).replace(microsecond=0).isoformat().replace("+00:00", "Z")
            version = _next_holdings_version(conn, filing_id=filing_id)
            _supersede_current_holdings(conn, filing_id=filing_id, knowledge_time=stamp)
            is_authority = _supersede_prior_period_holdings(
                conn,
                manager_id=manager_id,
                filing_id=filing_id,
                knowledge_time=stamp,
            )
            inserted = _insert_holdings_rows(
                conn,
                filing_id=filing_id,
                manager_id=manager_id,
                identifier=identifier,
                external_id=external_id,
                filed_date=filed_date,
                parsed_rows=parsed_rows,
                jurisdiction=jurisdiction,
                knowledge_time=stamp,
                version=version,
                content_hash=digest,
            )
            if is_authority:
                _restore_new_holdings_baseline_holdings(
                    conn,
                    manager_id=manager_id,
                    filing_id=filing_id,
                )
            if not is_authority:
                # Lower-authority reverse-order ingest: keep history, not current.
                _supersede_current_holdings(conn, filing_id=filing_id, knowledge_time=stamp)
            return inserted
        _delete_holdings_rows(conn, filing_id=filing_id)
        return _insert_holdings_rows(
            conn,
            filing_id=filing_id,
            manager_id=manager_id,
            identifier=identifier,
            external_id=external_id,
            filed_date=filed_date,
            parsed_rows=parsed_rows,
            jurisdiction=jurisdiction,
        )

    return int(_run_in_transaction(conn, _work))


def _max_results_in_memory() -> int:
    raw_value = os.getenv("MAX_RESULTS_IN_MEMORY", "100000")
    try:
        max_results = int(raw_value)
    except ValueError:
        logger.warning(
            "Invalid MAX_RESULTS_IN_MEMORY; using default",
            extra={"value": raw_value, "default": 100000},
        )
        return 100000
    if max_results < 1:
        logger.warning(
            "MAX_RESULTS_IN_MEMORY must be positive; using default",
            extra={"value": raw_value, "default": 100000},
        )
        return 100000
    return max_results


@task
async def fetch_and_store(
    identifier: str,
    since: str,
    *,
    jurisdiction: str,
    adapter: Any | None = None,
    db_path: str | None = None,
) -> list[dict[str, Any]]:
    """Store a filing batch and index text in the same database transaction.

    Indexing/import failures fail ingestion and roll back database writes. Raw
    S3 objects retain their existing independent retention behavior. Binary
    downloads and filings without a known manager are not text-indexed.
    """
    adapter = adapter or get_adapter(_ADAPTER_MAP.get(jurisdiction, "edgar"))
    filings = await adapter.list_new_filings(identifier, since)
    active_db_path = db_path or DB_PATH
    conn = connect_db(active_db_path)
    original_autocommit: bool | None = None
    manager_lock_id: int | None = None
    try:
        original_autocommit = _enable_transactional_writes(conn)
        _ensure_filing_tables(conn)
        # PostgreSQL holds ALTER/CREATE locks until transaction end. Finish
        # compatibility DDL before manager locking, downloads, or object I/O.
        conn.commit()

        manager_id = _lookup_manager_id(conn, jurisdiction, identifier)
        if manager_id is None:
            logger.warning(
                "Manager not found or deletion is active; skipping filings",
                extra={"jurisdiction": jurisdiction, "identifier": identifier},
            )
            return []
        if not acquire_manager_ingestion_lock(conn, manager_id):
            logger.warning(
                "Manager deletion started before ingestion acquired its write fence",
                extra={"manager_id": manager_id, "jurisdiction": jurisdiction},
            )
            return []
        manager_lock_id = manager_id

        results: list[dict[str, Any]] = []
        row_count = 0
        max_results = _max_results_in_memory()

        for filing in filings:
            raw = await adapter.download(filing)
            external_id = _filing_external_id(filing, jurisdiction).strip()
            if not external_id:
                raise ValueError("Filing external_id is required")
            ext = "xml" if isinstance(raw, str) else "pdf"
            storage_key = _existing_storage_key(conn, jurisdiction, external_id)
            if storage_key is None:
                storage_key = f"raw/{jurisdiction}/{external_id}.{ext}"
            S3.put_object(
                Bucket=BUCKET,
                Key=storage_key,
                Body=raw,
                ServerSideEncryption="AES256",
            )
            parsed_rows = await adapter.parse(raw)
            if isinstance(raw, str):
                # Share the ingestion transaction: a second connection can lock
                # SQLite and commit an index entry even if filing writes fail.
                store_document(
                    raw,
                    db_path=active_db_path,
                    manager_id=manager_id,
                    kind="filing_text",
                    filename=f"{external_id}.{ext}",
                    connection=conn,
                )
            filing_id = _insert_filing(
                conn,
                manager_id=manager_id,
                source=jurisdiction,
                external_id=external_id,
                filed_date=_filing_date(filing, jurisdiction),
                filing_type=_filing_type(parsed_rows, filing, jurisdiction),
                parsed_rows=parsed_rows,
                storage_key=storage_key,
            )

            remaining_results = max(0, max_results - len(results))
            # UK filings are metadata-driven (e.g., CS01/AR01) and should be
            # stored as parsed payload on the filings row, not expanded holdings.
            if jurisdiction != "uk" and _looks_like_holdings_rows(parsed_rows):
                row_count += _replace_holdings_rows(
                    conn,
                    filing_id=filing_id,
                    manager_id=manager_id,
                    identifier=identifier,
                    external_id=external_id,
                    filed_date=_filing_date(filing, jurisdiction),
                    parsed_rows=parsed_rows,
                    jurisdiction=jurisdiction,
                )
            if remaining_results:
                results.extend(parsed_rows[:remaining_results])

        conn.commit()
        logger.info(
            "Stored filings",
            extra={"identifier": identifier, "jurisdiction": jurisdiction, "rows": row_count},
        )
        return results
    except Exception:
        _rollback_quietly(conn)
        raise
    finally:
        if manager_lock_id is not None:
            release_manager_ingestion_lock(conn, manager_lock_id)
        _restore_autocommit_quietly(conn, original_autocommit)
        _close_quietly(conn)


def _default_identifiers(jurisdiction: str) -> list[str]:
    env_key = _IDENTIFIER_ENV.get(jurisdiction, "CIK_LIST")
    default = _IDENTIFIER_DEFAULT.get(jurisdiction, "")
    raw = os.getenv(env_key, default)
    return [item.strip() for item in raw.split(",") if item.strip()]


@flow
async def ingest_flow(
    *,
    jurisdiction: str,
    identifiers: list[str] | None = None,
    since: str | None = None,
    fetcher: object | None = None,
) -> list[dict[str, Any]]:
    identifiers = identifiers if identifiers is not None else _default_identifiers(jurisdiction)
    since = since or "1970-01-01"
    resolved_fetcher: Fetcher
    if fetcher is None:

        async def _default_fetcher(identifier: str, since_date: str) -> list[dict[str, Any]]:
            return await fetch_and_store(
                identifier,
                since_date,
                jurisdiction=jurisdiction,
            )

        resolved_fetcher = _default_fetcher
    elif callable(fetcher):
        resolved_fetcher = cast(Fetcher, fetcher)
    else:
        raise TypeError("fetcher must be callable")

    all_rows: list[dict[str, Any]] = []
    for identifier in identifiers:
        try:
            rows = await resolved_fetcher(identifier, since)
            all_rows.extend(rows)
            log_outcome(
                logger,
                "Ingest flow completed",
                has_data=bool(rows),
                extra={"identifier": identifier, "rows": len(rows), "jurisdiction": jurisdiction},
            )
        except UserWarning:
            logger.warning(
                "No filings found",
                extra={"identifier": identifier, "since": since, "jurisdiction": jurisdiction},
            )
        except Exception:
            logger.exception(
                "Ingest flow failed",
                extra={"identifier": identifier, "since": since, "jurisdiction": jurisdiction},
            )
    (RAW_DIR / "parsed.json").write_text(json.dumps(all_rows))
    log_outcome(
        logger,
        "Ingest flow finished",
        has_data=bool(all_rows),
        extra={"total_rows": len(all_rows), "jurisdiction": jurisdiction},
    )
    return all_rows
