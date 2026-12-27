"""US EDGAR flow with backward-compatible behavior."""

from __future__ import annotations

import hashlib
import importlib
import json
import logging
import os
import sqlite3
from collections.abc import Callable, Mapping
from datetime import UTC, datetime, timedelta
from typing import Any, cast

from prefect import flow, task

import etl.ingest_flow as ingest_module
from adapters.base import (
    DEFAULT_SQLITE_DB_PATH,
    connect_db,
    get_adapter,
    get_placeholder,
    get_table_columns,
    is_sqlite,
)
from adapters.edgar import parse_13f_amendment_type
from adapters.openfigi import resolve_holding_identifiers
from alerts.db import deserialize_json_object, serialize_json
from alerts.engine import AlertEngine
from alerts.integration import build_new_filing_event, fire_alerts_for_event
from alerts.models import AlertEvent
from etl.logging_setup import configure_logging, log_outcome
from services.manager_deletion import (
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
    _store_document = importlib.import_module("embeddings").store_document
    return _store_document(
        text,
        db_path=db_path,
        manager_id=manager_id,
        kind=kind,
        filename=filename,
        connection=connection,
    )


RAW_DIR = ingest_module.RAW_DIR
S3 = ingest_module.S3
BUCKET = ingest_module.BUCKET
DB_PATH = os.getenv("DB_PATH", DEFAULT_SQLITE_DB_PATH)
ADAPTER = get_adapter("edgar")
EDGAR_ALERT_LOOKBACK = timedelta(days=7)

configure_logging("edgar_flow")
logger = logging.getLogger(__name__)


class _EdgarLogProxy:
    def __init__(self, base: logging.Logger) -> None:
        self._base = base

    def log(self, level: int, msg: str, *args: Any, **kwargs: Any) -> None:
        self._base.log(level, msg, *args, **kwargs)

    def warning(self, msg: str, *args: Any, **kwargs: Any) -> None:
        self._base.warning(msg, *args, **kwargs)

    def info(self, msg: str, *args: Any, **kwargs: Any) -> None:
        self._base.info(msg, *args, **kwargs)

    def exception(self, msg: str, *args: Any, **kwargs: Any) -> None:
        mapped = "EDGAR flow failed" if msg == "Ingest flow failed" else msg
        self._base.exception(mapped, *args, **kwargs)


def _manager_id_for_cik(conn: Any, cik: str) -> int | None:
    manager_cols = get_table_columns(conn, "managers")
    if not manager_cols:
        return None
    id_col = (
        "manager_id" if "manager_id" in manager_cols else ("id" if "id" in manager_cols else None)
    )
    if not id_col or "cik" not in manager_cols:
        return None
    marker = get_placeholder(conn)
    row = conn.execute(
        f"SELECT {id_col} FROM managers WHERE cik = {marker} LIMIT 1", (cik,)
    ).fetchone()
    if not row or row[0] is None:
        return None
    manager_id = int(row[0])
    if manager_deletion_active(conn, manager_id):
        return None
    return manager_id


def _ensure_legacy_tables(conn: Any) -> None:
    if isinstance(conn, sqlite3.Connection):
        conn.execute("""CREATE TABLE IF NOT EXISTS filings (
                filing_id INTEGER PRIMARY KEY,
                manager_id INTEGER NOT NULL,
                type TEXT NOT NULL,
                period_end TEXT,
                filed_date TEXT,
                source TEXT NOT NULL,
                url TEXT,
                raw_key TEXT UNIQUE,
                storage_key TEXT,
                parsed_payload TEXT,
                schema_version INTEGER
            )""")
        filing_columns = get_table_columns(conn, "filings")
        if "storage_key" not in filing_columns:
            conn.execute("ALTER TABLE filings ADD COLUMN storage_key TEXT")
        conn.execute("""CREATE TABLE IF NOT EXISTS holdings (
                holding_id INTEGER PRIMARY KEY,
                filing_id INTEGER NOT NULL,
                manager_id INTEGER,
                cik TEXT,
                accession TEXT,
                cusip TEXT,
                isin TEXT,
                name_of_issuer TEXT,
                nameOfIssuer TEXT,
                shares INTEGER,
                sshPrnamt INTEGER,
                value_usd NUMERIC,
                value NUMERIC,
                filed TEXT,
                delta_type TEXT,
                resolved_ticker TEXT,
                resolved_figi TEXT,
                resolved_lei TEXT,
                resolution_source TEXT,
                FOREIGN KEY(filing_id) REFERENCES filings(filing_id)
            )""")
        if "filing_id" in filing_columns:
            conn.execute("""CREATE TABLE IF NOT EXISTS edgar_filing_alert_intents (
                filing_id INTEGER PRIMARY KEY REFERENCES filings(filing_id) ON DELETE CASCADE,
                observed_at TEXT NOT NULL,
                event_json TEXT NOT NULL,
                observed_channels TEXT NOT NULL,
                finished BOOLEAN NOT NULL DEFAULT FALSE
            )""")
            conn.execute("""CREATE INDEX IF NOT EXISTS idx_edgar_filing_alert_intents_pending
                ON edgar_filing_alert_intents (observed_at) WHERE NOT finished""")
        return
    conn.execute("""CREATE TABLE IF NOT EXISTS filings (
            filing_id bigserial PRIMARY KEY,
            manager_id bigint NOT NULL REFERENCES managers(manager_id),
            type text NOT NULL,
            period_end date,
            filed_date date,
            source text NOT NULL,
            url text,
            raw_key text,
            storage_key text,
            parsed_payload jsonb,
            schema_version int DEFAULT 1,
            created_at timestamptz DEFAULT now()
        )""")
    conn.execute("ALTER TABLE filings ADD COLUMN IF NOT EXISTS storage_key text")
    conn.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_filings_raw_key_unique "
        "ON filings (raw_key) WHERE raw_key IS NOT NULL"
    )
    conn.execute("""CREATE TABLE IF NOT EXISTS holdings (
            holding_id bigserial PRIMARY KEY,
            filing_id bigint NOT NULL REFERENCES filings(filing_id),
            cusip text,
            isin text,
            name_of_issuer text,
            shares bigint,
            value_usd numeric(18,2),
            delta_type text,
            resolved_ticker text,
            resolved_figi text,
            resolved_lei text,
            resolution_source text,
            created_at timestamptz DEFAULT now()
        )""")


def _upsert_filing_legacy(
    conn: Any,
    manager_id: int | None,
    filing_type: str,
    filed_date: str | None,
    raw_key: str,
    period_end: str | None = None,
    amendment_type: str | None = None,
    info_table_key: str | None = None,
) -> int:
    if manager_id is None:
        return 0
    payload_obj: dict[str, Any] = {"raw_key": raw_key}
    if amendment_type:
        payload_obj["amendment_type"] = amendment_type
    if info_table_key:
        payload_obj["info_table_key"] = info_table_key
    payload = json.dumps(payload_obj)
    if isinstance(conn, sqlite3.Connection):
        columns = get_table_columns(conn, "filings")
        values: dict[str, Any] = {
            "manager_id": manager_id,
            "type": filing_type,
            "filed_date": filed_date,
            "period_end": period_end,
            "amendment_type": amendment_type,
            "source": "edgar",
            "raw_key": raw_key,
            "storage_key": raw_key,
            "parsed_payload": payload,
        }
        insert_columns = [column for column in values if column in columns]
        if not insert_columns or "raw_key" not in insert_columns:
            return 0
        update_columns = [column for column in insert_columns if column != "raw_key"]
        # For period_end/amendment_type, use COALESCE to preserve existing value if incoming is NULL
        update_sets = []
        for column in update_columns:
            if column in {"period_end", "amendment_type"}:
                update_sets.append(f"{column} = COALESCE(excluded.{column}, {column})")
            else:
                update_sets.append(f"{column} = excluded.{column}")
        conflict_action = "DO UPDATE SET " + ", ".join(update_sets) if update_sets else "DO NOTHING"
        returning = " RETURNING filing_id" if "filing_id" in columns else ""
        row = conn.execute(
            f"INSERT INTO filings({', '.join(insert_columns)}) "
            f"VALUES ({', '.join('?' for _ in insert_columns)}) "
            f"ON CONFLICT(raw_key) {conflict_action}{returning}",
            [values[column] for column in insert_columns],
        ).fetchone()
        if row and row[0] is not None:
            return int(row[0])
        if "filing_id" not in columns:
            return 0
        existing = conn.execute(
            "SELECT filing_id FROM filings WHERE raw_key = ?", (raw_key,)
        ).fetchone()
        return int(existing[0]) if existing and existing[0] is not None else 0
    columns = get_table_columns(conn, "filings")
    storage_columns = ", storage_key" if "storage_key" in columns else ""
    storage_values = ", %s" if "storage_key" in columns else ""
    storage_update = "storage_key = EXCLUDED.storage_key, " if "storage_key" in columns else ""
    period_column = ", period_end" if "period_end" in columns else ""
    period_value = ", %s" if "period_end" in columns else ""
    period_update = (
        "period_end = COALESCE(EXCLUDED.period_end, filings.period_end), "
        if "period_end" in columns
        else ""
    )
    params: tuple[Any, ...] = (manager_id, filing_type, filed_date, "edgar", raw_key, payload)
    if "period_end" in columns:
        params = (manager_id, filing_type, filed_date, period_end, "edgar", raw_key, payload)
        if "storage_key" in columns:
            params = (*params, raw_key)
    elif "storage_key" in columns:
        params = (*params, raw_key)
    conflict_predicate = " WHERE raw_key IS NOT NULL" if "raw_key" in columns else ""
    row = conn.execute(
        f"INSERT INTO filings(manager_id, type, filed_date{period_column}, source, raw_key, parsed_payload{storage_columns}) VALUES (%s, %s, %s{period_value}, %s, %s, %s::jsonb{storage_values}) "
        f"ON CONFLICT (raw_key){conflict_predicate} DO UPDATE SET "
        "manager_id = EXCLUDED.manager_id, "
        "type = EXCLUDED.type, "
        "filed_date = EXCLUDED.filed_date, "
        f"{period_update}{storage_update} "
        "parsed_payload = EXCLUDED.parsed_payload "
        "RETURNING filing_id",
        params,
    ).fetchone()
    return int(row[0]) if row and row[0] is not None else 0


def _insert_holding_legacy(
    conn: Any,
    filing_id: int,
    row: dict[str, Any],
    *,
    manager_id: int | None,
    cik: str,
    accession: str,
    filed_date: str | None,
    knowledge_time: str | None = None,
    version: int = 1,
    content_hash: str | None = None,
) -> None:
    columns = get_table_columns(conn, "holdings")
    marker = get_placeholder(conn)
    values: dict[str, Any] = {
        "filing_id": filing_id,
        "cusip": row.get("cusip"),
        "name_of_issuer": row.get("nameOfIssuer"),
        "shares": int(row.get("sshPrnamt") or 0),
        "value_usd": int(row.get("value") or 0),
        "resolved_ticker": row.get("resolved_ticker"),
        "resolved_figi": row.get("resolved_figi"),
        "resolved_lei": row.get("resolved_lei"),
        "resolution_source": row.get("resolution_source"),
    }
    if knowledge_time is not None and "knowledge_time" in columns:
        values["knowledge_time"] = knowledge_time
    if "version" in columns:
        values["version"] = version
    if content_hash is not None and "content_hash" in columns:
        values["content_hash"] = content_hash
    if isinstance(conn, sqlite3.Connection):
        values.update(
            {
                "manager_id": manager_id,
                "cik": cik,
                "accession": accession,
                "filed": filed_date,
                "nameOfIssuer": row.get("nameOfIssuer"),
                "value": int(row.get("value") or 0),
                "sshPrnamt": int(row.get("sshPrnamt") or 0),
            }
        )
    insert_columns = [column for column in values if column in columns]
    if not insert_columns:
        return
    conn.execute(
        f"INSERT INTO holdings({', '.join(insert_columns)}) "
        f"VALUES ({', '.join(marker for _ in insert_columns)})",
        [values[column] for column in insert_columns],
    )


def _delete_holdings_for_filing(conn: Any, filing_id: int) -> None:
    if filing_id <= 0 or "filing_id" not in get_table_columns(conn, "holdings"):
        return
    marker = get_placeholder(conn)
    conn.execute(f"DELETE FROM holdings WHERE filing_id = {marker}", (filing_id,))


def _run_in_transaction(conn: Any, work: Any) -> Any:
    transaction = getattr(conn, "transaction", None)
    if callable(transaction):
        with transaction():
            return work()
    return work()


def _replace_holdings_for_filing(
    conn: Any,
    *,
    filing_id: int,
    rows: list[dict[str, Any]],
    manager_id: int | None,
    cik: str,
    accession: str,
    filed_date: str | None,
) -> None:
    from datetime import UTC, datetime

    if not rows:
        return

    def _work() -> None:
        holdings_columns = get_table_columns(conn, "holdings")
        bitemporal = ingest_module._bitemporal_enabled(holdings_columns)
        digest = ingest_module._holdings_content_hash(rows)
        if bitemporal:
            existing = ingest_module._current_content_hash(conn, filing_id=filing_id)
            if existing is not None and existing == digest:
                if manager_id is not None:
                    ingest_module._restore_new_holdings_baseline_holdings(
                        conn,
                        manager_id=manager_id,
                        filing_id=filing_id,
                    )
                return
            stamp = datetime.now(UTC).replace(microsecond=0).isoformat().replace("+00:00", "Z")
            version = ingest_module._next_holdings_version(conn, filing_id=filing_id)
            ingest_module._supersede_current_holdings(
                conn, filing_id=filing_id, knowledge_time=stamp
            )
            is_authority = True
            if manager_id is not None:
                is_authority = ingest_module._supersede_prior_period_holdings(
                    conn,
                    manager_id=manager_id,
                    filing_id=filing_id,
                    knowledge_time=stamp,
                )
        else:
            _delete_holdings_for_filing(conn, filing_id)
            stamp = None
            version = 1
            is_authority = True
        try:
            resolve_holding_identifiers(conn, rows, filing_id=filing_id, source="edgar")
        except Exception:
            logger.warning("Identifier resolution failed; inserting raw holdings", exc_info=True)
        for row in rows:
            _insert_holding_legacy(
                conn,
                filing_id,
                row,
                manager_id=manager_id,
                cik=cik,
                accession=accession,
                filed_date=filed_date,
                knowledge_time=stamp if bitemporal else None,
                version=version if bitemporal else 1,
                content_hash=digest if bitemporal else None,
            )
        if bitemporal and manager_id is not None and is_authority:
            ingest_module._restore_new_holdings_baseline_holdings(
                conn,
                manager_id=manager_id,
                filing_id=filing_id,
            )
        if bitemporal and not is_authority:
            # Lower-authority reverse-order ingest: keep history, not current.
            assert stamp is not None
            ingest_module._supersede_current_holdings(
                conn, filing_id=filing_id, knowledge_time=stamp
            )

    _run_in_transaction(conn, _work)


def _latest_filed_date_for_cik(cik: str) -> str | None:
    conn = connect_db(DB_PATH)
    try:
        filing_columns = get_table_columns(conn, "filings")
        if "filed_date" not in filing_columns or "manager_id" not in filing_columns:
            return None
        manager_id = _manager_id_for_cik(conn, cik)
        if manager_id is None:
            return None
        marker = get_placeholder(conn)
        where = f"manager_id = {marker}"
        params: list[Any] = [manager_id]
        if "source" in filing_columns:
            where += f" AND source = {marker}"
            params.append("edgar")
        row = conn.execute(
            f"SELECT MAX(filed_date) FROM filings WHERE {where}",
            tuple(params),
        ).fetchone()
        return str(row[0]) if row and row[0] is not None else None
    finally:
        conn.close()


def _stage_edgar_alert(conn: Any, engine: AlertEngine, filing_id: int, event: AlertEvent):
    observed_channels = {
        str(alert.rule.rule_id): alert.channels for alert in engine.evaluate(event)
    }
    ph = get_placeholder(conn)
    inserted = conn.execute(
        "INSERT INTO edgar_filing_alert_intents "
        "(filing_id, observed_at, event_json, observed_channels) "
        f"VALUES ({ph}, {ph}, {ph}, {ph}) ON CONFLICT (filing_id) DO NOTHING RETURNING filing_id",
        (
            filing_id,
            event.occurred_at.isoformat(),
            event.model_dump_json(),
            serialize_json(observed_channels),
        ),
    ).fetchone()
    return observed_channels if inserted else None


def _next_pending_edgar_alert(conn: Any, manager_id: int):
    ph = get_placeholder(conn)
    cutoff = (datetime.now(UTC) - EDGAR_ALERT_LOOKBACK).isoformat()
    return conn.execute(
        "SELECT intent.filing_id, intent.event_json, intent.observed_channels "
        "FROM edgar_filing_alert_intents intent JOIN filings f ON f.filing_id = intent.filing_id "
        f"WHERE f.manager_id = {ph} AND NOT intent.finished AND intent.observed_at >= {ph} "
        "ORDER BY intent.observed_at, intent.filing_id LIMIT 1",
        (manager_id, cutoff),
    ).fetchone()


async def _dispatch_edgar_alert(
    conn: Any, filing_id: int, event: AlertEvent, observed_channels: dict[str, list[str]]
) -> None:
    await fire_alerts_for_event(conn, event, observed_channels=observed_channels)
    ph = get_placeholder(conn)
    conn.execute(
        f"UPDATE edgar_filing_alert_intents SET finished = TRUE WHERE filing_id = {ph}",
        (filing_id,),
    )
    conn.commit()


async def _download_information_table(filing: dict[str, Any], raw: Any) -> str | None:
    # Adapters that serve combined documents need not implement this hook.
    download = getattr(ADAPTER, "download_information_table", None)
    if download is None or not isinstance(raw, str):
        return None
    return cast(str | None, await download(filing, primary_document=raw))


@task
async def fetch_and_store(cik: str, since: str):
    conn = connect_db(DB_PATH)
    original_autocommit: bool | None = None
    manager_lock_id: int | None = None
    try:
        original_autocommit = ingest_module._enable_transactional_writes(conn)
        _ensure_legacy_tables(conn)
        # SQLite's AlertEngine initializes its compatibility tables and commits.
        # Do this before any filing or document write.
        engine = AlertEngine(conn)
        conn.commit()

        manager_cols = get_table_columns(conn, "managers")
        manager_id = _manager_id_for_cik(conn, cik)
        if manager_cols and manager_id is None:
            logger.warning("Manager not found; skipping filings", extra={"cik": cik})
            return []

        filing_columns = get_table_columns(conn, "filings")
        if manager_id is not None and "filing_id" in filing_columns:
            while _next_pending_edgar_alert(conn, manager_id) is not None:
                if not acquire_manager_ingestion_lock(conn, manager_id):
                    return []
                manager_lock_id = manager_id
                # A concurrent recovery may finish the intent while we wait.
                # Reacquire for each dispatch because SQLite commits end its lock.
                pending = _next_pending_edgar_alert(conn, manager_id)
                if pending is not None:
                    filing_id, event_json, observed_channels = pending
                    await _dispatch_edgar_alert(
                        conn,
                        filing_id,
                        AlertEvent.model_validate_json(event_json),
                        deserialize_json_object(observed_channels),
                    )
                release_manager_ingestion_lock(conn, manager_lock_id)
                manager_lock_id = None

        filings = await ADAPTER.list_new_filings(cik, since)
        all_rows: list[dict[str, Any]] = []
        for filing in filings:
            raw = await ADAPTER.download(filing)
            # SEC serves the 13F cover page (amendmentType) and holdings separately.
            info_table = await _download_information_table(filing, raw)
            if manager_id is not None:
                if not acquire_manager_ingestion_lock(conn, manager_id):
                    logger.warning(
                        "Manager deletion started during EDGAR download; stopping ingestion",
                        extra={"manager_id": manager_id, "cik": cik},
                    )
                    return all_rows
                manager_lock_id = manager_id
            raw_bytes = raw.encode("utf-8") if isinstance(raw, str) else raw
            raw_hash = hashlib.sha256(raw_bytes).hexdigest()[:16]
            accession = str(filing.get("accession") or "unknown")
            raw_key = f"raw/edgar/{raw_hash}_{accession}.xml"

            S3.put_object(Bucket=BUCKET, Key=raw_key, Body=raw, ServerSideEncryption="AES256")
            info_table_key = None
            if info_table is not None:
                info_table_key = f"raw/edgar/{raw_hash}_{accession}_infotable.xml"
                S3.put_object(
                    Bucket=BUCKET,
                    Key=info_table_key,
                    Body=info_table,
                    ServerSideEncryption="AES256",
                )
            if isinstance(raw, str):
                store_document(
                    raw,
                    db_path=DB_PATH,
                    manager_id=manager_id,
                    kind="filing_text",
                    filename=f"{accession}.xml",
                    connection=conn,
                )

            parsed_rows = await ADAPTER.parse(info_table if info_table is not None else raw)
            ph = get_placeholder(conn)
            existing_filing = None
            if manager_id is not None and "raw_key" in filing_columns:
                payload_column = "parsed_payload" if "parsed_payload" in filing_columns else "NULL"
                existing_filing = conn.execute(
                    f"SELECT {payload_column} FROM filings WHERE raw_key = {ph}", (raw_key,)
                ).fetchone()
            if info_table_key is None and existing_filing is not None:
                # Keep the stored object's reference if discovery finds nothing on a retry.
                try:
                    stored_key = deserialize_json_object(existing_filing[0]).get("info_table_key")
                except ValueError:
                    logger.warning(
                        "Malformed parsed_payload while recovering stored info_table_key; "
                        "continuing without companion key",
                        extra={"raw_key": raw_key, "manager_id": manager_id},
                    )
                    stored_key = None
                if isinstance(stored_key, str):
                    info_table_key = stored_key
            filing_type = str(filing.get("form") or "13F-HR")
            period_end = filing.get("period_end")
            amendment_type = filing.get("amendment_type") or (
                parse_13f_amendment_type(raw) if isinstance(raw, str) else None
            )
            filing_id = _upsert_filing_legacy(
                conn,
                manager_id=manager_id,
                filing_type=filing_type,
                filed_date=filing.get("filed"),
                raw_key=raw_key,
                period_end=period_end,
                amendment_type=amendment_type,
                info_table_key=info_table_key,
            )
            _replace_holdings_for_filing(
                conn,
                filing_id=filing_id,
                rows=parsed_rows,
                manager_id=manager_id,
                cik=cik,
                accession=accession,
                filed_date=filing.get("filed"),
            )
            event = build_new_filing_event(
                filing_id=filing_id if filing_id > 0 else None,
                manager_id=manager_id,
                filing_type=filing_type,
                filed_date=filing.get("filed"),
                payload={"accession": accession, "source": "edgar"},
                occurred_at=datetime.now(UTC),
            )
            observed_channels = None
            if filing_id > 0 and existing_filing is None:
                observed_channels = _stage_edgar_alert(conn, engine, filing_id, event)
            # Domain writes and alert intent become durable together, before delivery.
            conn.commit()
            if observed_channels is not None:
                await _dispatch_edgar_alert(conn, filing_id, event, observed_channels)
            elif filing_id <= 0:
                # Some compatibility feeds have no durable filing identity.
                await fire_alerts_for_event(conn, event)
                conn.commit()
            if manager_lock_id is not None:
                release_manager_ingestion_lock(conn, manager_lock_id)
                manager_lock_id = None
            all_rows.extend(parsed_rows)
        return all_rows
    except Exception:
        # Filing/alert durability commits above are already isolated; roll back
        # only the still-open transaction for the failing iteration.
        ingest_module._rollback_quietly(conn)
        raise
    finally:
        if manager_lock_id is not None:
            release_manager_ingestion_lock(conn, manager_lock_id)
        ingest_module._restore_autocommit_quietly(conn, original_autocommit)
        conn.close()


def _merge_amendment_type_payload(
    existing_payload: Any,
    amendment_type: str,
    raw_key: str | None,
) -> str:
    payload: dict[str, Any] = {}
    parsed = existing_payload
    if isinstance(parsed, (bytes, bytearray)):
        try:
            parsed = parsed.decode("utf-8")
        except UnicodeDecodeError:
            logger.warning(
                "Malformed non-UTF-8 parsed_payload during amendment backfill; rebuilding JSON object"
            )
            parsed = None
    if isinstance(parsed, str):
        text = parsed.strip()
        if text.startswith("{"):
            try:
                parsed = json.loads(text)
            except (ValueError, TypeError):
                logger.warning(
                    "Malformed JSON parsed_payload during amendment backfill; rebuilding JSON object"
                )
                parsed = None
        else:
            parsed = None
    if isinstance(parsed, Mapping):
        payload = dict(parsed)
    if raw_key and "raw_key" not in payload:
        payload["raw_key"] = raw_key
    payload["amendment_type"] = amendment_type
    return json.dumps(payload)


def _update_filing_amendment_type(
    conn: Any,
    *,
    filing_id: int,
    amendment_type: str,
    existing_payload: Any,
    raw_key: str | None,
) -> bool:
    columns = get_table_columns(conn, "filings")
    marker = get_placeholder(conn)
    set_clauses: list[str] = []
    params: list[Any] = []
    if "amendment_type" in columns:
        set_clauses.append(f"amendment_type = {marker}")
        params.append(amendment_type)
    if "parsed_payload" in columns:
        merged = _merge_amendment_type_payload(existing_payload, amendment_type, raw_key)
        if is_sqlite(conn):
            set_clauses.append("parsed_payload = ?")
        else:
            set_clauses.append("parsed_payload = %s::jsonb")
        params.append(merged)
    if not set_clauses:
        return False
    params.append(filing_id)
    conn.execute(
        f"UPDATE filings SET {', '.join(set_clauses)} WHERE filing_id = {marker}",
        tuple(params),
    )
    return True


def _load_raw_xml_from_s3(key: str) -> str | None:
    try:
        obj = S3.get_object(Bucket=BUCKET, Key=key)
    except Exception:
        logger.warning(
            "Failed to load raw filing from object storage for amendment repair",
            extra={"raw_key": key},
        )
        return None
    body = obj.get("Body") if isinstance(obj, Mapping) else getattr(obj, "Body", None)
    if body is None:
        return None
    raw = body.read() if hasattr(body, "read") else body
    if isinstance(raw, (bytes, bytearray)):
        try:
            return raw.decode("utf-8")
        except UnicodeDecodeError:
            logger.warning(
                "Raw filing from object storage is not valid UTF-8",
                extra={"raw_key": key},
            )
            return None
    return raw if isinstance(raw, str) else None


def repair_stored_new_holdings_amendments(
    conn: Any,
    *,
    raw_loader: Callable[[str], str | bytes | None] | None = None,
) -> dict[str, int]:
    """Backfill amendment_type metadata and restore superseded baselines for stored NEW HOLDINGS filings.

    Repairs existing ``13F-HR/A`` filings ingested before declared ``NEW HOLDINGS``
    semantics without relying on content-hash re-ingest early returns. Safe to run
    repeatedly (idempotent).
    """
    from etl.point_in_time import (
        _extract_payload_amendment_type,
        _normalize_amendment_type,
        is_new_holdings_amendment,
    )

    filing_columns = get_table_columns(conn, "filings")
    if not {"filing_id", "manager_id", "type"}.issubset(filing_columns):
        return {
            "checked": 0,
            "metadata_updated": 0,
            "baselines_restored": 0,
            "rows_restored": 0,
        }

    loader = raw_loader or _load_raw_xml_from_s3
    amend_col_expr = "amendment_type" if "amendment_type" in filing_columns else "NULL"
    payload_col_expr = "parsed_payload" if "parsed_payload" in filing_columns else "NULL"
    raw_key_expr = "raw_key" if "raw_key" in filing_columns else "NULL"
    storage_key_expr = "storage_key" if "storage_key" in filing_columns else "NULL"
    rows = conn.execute(
        f"SELECT filing_id, manager_id, type, {amend_col_expr} AS amendment_type, "
        f"{payload_col_expr} AS parsed_payload, {raw_key_expr} AS raw_key, "
        f"{storage_key_expr} AS storage_key "
        "FROM filings "
        "WHERE manager_id IS NOT NULL AND UPPER(type) LIKE '%/A%' "
        "ORDER BY filing_id"
    ).fetchall()

    summary = {
        "checked": 0,
        "metadata_updated": 0,
        "baselines_restored": 0,
        "rows_restored": 0,
    }

    def _work() -> None:
        new_holdings_targets: list[tuple[int, int]] = []
        # Pass 1: backfill declared amendment_type on all stored amendments first so
        # multi-amendment periods evaluate complete metadata regardless of filing_id order.
        for row in rows:
            if hasattr(row, "keys"):
                filing_id = int(row["filing_id"])
                manager_id = int(row["manager_id"])
                filing_type = row["type"]
                amendment_type = row["amendment_type"]
                parsed_payload = row["parsed_payload"]
                raw_key = row["raw_key"]
                storage_key = row["storage_key"]
            else:
                (
                    filing_id,
                    manager_id,
                    filing_type,
                    amendment_type,
                    parsed_payload,
                    raw_key,
                    storage_key,
                ) = (
                    int(row[0]),
                    int(row[1]),
                    row[2],
                    row[3],
                    row[4],
                    row[5],
                    row[6],
                )
            summary["checked"] += 1
            declared = _normalize_amendment_type(amendment_type) or _extract_payload_amendment_type(
                parsed_payload
            )
            if declared is None:
                key = storage_key or raw_key
                if isinstance(key, str) and key.strip():
                    raw = loader(key)
                    if isinstance(raw, (bytes, bytearray)):
                        try:
                            raw = raw.decode("utf-8")
                        except UnicodeDecodeError:
                            logger.warning(
                                "Malformed non-UTF-8 raw filing while repairing amendment",
                                extra={"filing_id": filing_id},
                            )
                            raw = None
                    if isinstance(raw, str):
                        detected = parse_13f_amendment_type(raw)
                        if detected is not None:
                            if _update_filing_amendment_type(
                                conn,
                                filing_id=filing_id,
                                amendment_type=detected,
                                existing_payload=parsed_payload,
                                raw_key=key,
                            ):
                                summary["metadata_updated"] += 1
                            declared = detected
            if is_new_holdings_amendment(filing_type, declared, parsed_payload):
                new_holdings_targets.append((manager_id, filing_id))

        # Pass 2: restore superseded baseline holdings for each active NEW HOLDINGS chain.
        for manager_id, filing_id in new_holdings_targets:
            restored = ingest_module._restore_new_holdings_baseline_holdings(
                conn,
                manager_id=manager_id,
                filing_id=filing_id,
            )
            if restored > 0:
                summary["baselines_restored"] += 1
                summary["rows_restored"] += restored

    _run_in_transaction(conn, _work)
    return summary


@flow
async def edgar_flow(cik_list: list[str] | None = None, since: str | None = None):
    ingest_module.RAW_DIR = RAW_DIR
    ingest_module.S3 = S3
    ingest_module.BUCKET = BUCKET
    ingest_module.DB_PATH = DB_PATH
    ingest_module.logger = cast(Any, _EdgarLogProxy(logger))
    ingest_callable = getattr(ingest_module.ingest_flow, "fn", ingest_module.ingest_flow)

    async def _fetch_with_watermark(cik: str, fallback_since: str) -> list[dict[str, Any]]:
        resolved_since = since or _latest_filed_date_for_cik(cik) or fallback_since
        return await fetch_and_store(cik, resolved_since)

    all_rows = await ingest_callable(
        jurisdiction="us",
        identifiers=cik_list,
        since=since,
        fetcher=_fetch_with_watermark,
    )
    log_outcome(
        logger,
        "EDGAR flow finished",
        has_data=bool(all_rows),
        extra={"total_rows": len(all_rows)},
    )
    return all_rows


edgar_deployment = edgar_flow.to_deployment(
    name="edgar-nightly",
    cron="0 4 * * *",
    parameters={"cik_list": None, "since": None},
)


if __name__ == "__main__":
    import argparse
    import asyncio

    parser = argparse.ArgumentParser(description="Run EDGAR ingestion or amendment repair.")
    parser.add_argument(
        "--repair-new-holdings",
        action="store_true",
        help="Backfill stored 13F-HR/A amendment_type metadata and restore superseded NEW HOLDINGS baselines.",
    )
    cli_args = parser.parse_args()
    if cli_args.repair_new_holdings:
        repair_conn = connect_db(DB_PATH)
        try:
            repair_summary = repair_stored_new_holdings_amendments(repair_conn)
            repair_conn.commit()
            logger.info("Repaired stored NEW HOLDINGS amendments", extra=repair_summary)
        finally:
            repair_conn.close()
    else:
        asyncio.run(edgar_flow())
