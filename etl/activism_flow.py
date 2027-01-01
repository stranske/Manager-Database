"""Prefect flow for Schedule 13D/13G activism filing ingestion."""

from __future__ import annotations

import hashlib
import logging
import os
from collections.abc import Callable
from contextlib import closing, nullcontext
from datetime import UTC, datetime
from typing import Any

from prefect import flow, task
from prefect.schedules import Cron

from adapters import edgar
from adapters.base import (
    DEFAULT_SQLITE_DB_PATH,
    connect_db,
    get_placeholder,
    is_postgres,
    is_sqlite,
    resolve_manager_id_column,
    table_exists,
)
from alerts import integration as alert_integration
from alerts.db import (
    count_activism_event_alert_pending,
    delivery_claim_exists,
    ensure_activism_event_alert_pending_table,
    fetch_rule_by_id,
    parse_timestamp,
    rule_from_row,
)
from alerts.engine import AlertEngine
from alerts.models import FiredAlert
from etl.activism_campaign_flow import materialize_activism_campaigns
from etl.activism_detection import (
    ALERT_EVENT_TYPE,
    ActivismEvent,
    AlertEvent,
    detect_events,
    ensure_activism_events_table,
    event_payload,
    insert_activism_events,
)
from etl.edgar_flow import BUCKET, S3
from etl.logging_setup import configure_logging, log_outcome
from services.manager_deletion import (
    ManagerErasureFenceError,
    acquire_manager_ingestion_lock,
    release_manager_ingestion_lock,
)

configure_logging("activism_flow")
logger = logging.getLogger(__name__)

ACTIVISM_FORMS = ["SC 13D", "SC 13D/A", "SC 13G", "SC 13G/A"]
ACTIVISM_FLOW_NIGHTLY_CRON = os.getenv("ACTIVISM_FLOW_CRON", "0 4 * * *")
ACTIVISM_FLOW_TIMEZONE = os.getenv("ACTIVISM_FLOW_TIMEZONE", os.getenv("TZ", "UTC"))
DB_PATH = os.getenv("DB_PATH", DEFAULT_SQLITE_DB_PATH)


def _ensure_activism_filings_table(conn: Any) -> None:
    if is_sqlite(conn):
        conn.execute("""CREATE TABLE IF NOT EXISTS activism_filings (
                filing_id INTEGER PRIMARY KEY,
                manager_id INTEGER NOT NULL,
                filing_type TEXT NOT NULL,
                subject_company TEXT NOT NULL,
                subject_cusip TEXT,
                ownership_pct REAL,
                shares INTEGER,
                group_members TEXT,
                purpose_snippet TEXT,
                filed_date TEXT NOT NULL,
                url TEXT NOT NULL,
                raw_key TEXT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                UNIQUE (manager_id, filing_type, subject_cusip, filed_date)
            )""")
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_activism_manager ON activism_filings(manager_id)"
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_activism_cusip ON activism_filings(subject_cusip)"
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_activism_date ON activism_filings(filed_date DESC)"
        )
        return

    if is_postgres(conn):
        conn.execute("""CREATE TABLE IF NOT EXISTS activism_filings (
            filing_id BIGSERIAL PRIMARY KEY,
            manager_id BIGINT NOT NULL REFERENCES managers(manager_id),
            filing_type TEXT NOT NULL CHECK (
                filing_type IN ('SC 13D', 'SC 13D/A', 'SC 13G', 'SC 13G/A')
            ),
            subject_company TEXT NOT NULL,
            subject_cusip TEXT,
            ownership_pct NUMERIC(8,4),
            shares BIGINT,
            group_members TEXT[] DEFAULT '{}',
            purpose_snippet TEXT,
            filed_date DATE NOT NULL,
            url TEXT NOT NULL,
            raw_key TEXT,
            created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
            UNIQUE (manager_id, filing_type, subject_cusip, filed_date)
        )""")
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_activism_manager ON activism_filings(manager_id)"
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_activism_cusip ON activism_filings(subject_cusip)"
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_activism_date ON activism_filings(filed_date DESC)"
        )
        return

    raise TypeError(f"Unsupported database connection type: {type(conn)!r}")


def _load_manager_row(conn: Any, manager_id: int) -> tuple[str, str] | None:
    ph = get_placeholder(conn)
    if table_exists(conn, "manager_deletion_operations"):
        active = conn.execute(
            "SELECT 1 FROM manager_deletion_operations "
            f"WHERE manager_id = {ph} AND state IN "
            "('blocked', 'deleting_objects', 'object_failed', 'purging_relational') LIMIT 1",
            (manager_id,),
        ).fetchone()
        if active is not None:
            return None
    id_column = resolve_manager_id_column(conn)
    row = conn.execute(
        f"SELECT name, cik FROM managers WHERE {id_column} = {ph} LIMIT 1",
        (manager_id,),
    ).fetchone()
    if not row or not row[1]:
        return None
    return str(row[0] or ""), str(row[1])


def _all_manager_ids(conn: Any) -> list[int]:
    id_column = resolve_manager_id_column(conn)
    if table_exists(conn, "manager_deletion_operations"):
        rows = conn.execute(
            f"SELECT {id_column} FROM managers m WHERE cik IS NOT NULL "
            "AND NOT EXISTS (SELECT 1 FROM manager_deletion_operations d "
            f"WHERE d.manager_id = m.{id_column} AND d.state IN "
            "('blocked', 'deleting_objects', 'object_failed', 'purging_relational')) "
            f"ORDER BY {id_column}"
        ).fetchall()
    else:
        rows = conn.execute(
            f"SELECT {id_column} FROM managers WHERE cik IS NOT NULL ORDER BY {id_column}"
        ).fetchall()
    return [int(row[0]) for row in rows if row and row[0] is not None]


def _serialize_group_members(value: object, *, sqlite_mode: bool) -> object:
    if sqlite_mode:
        if isinstance(value, list):
            return "|".join(str(item) for item in value)
        return ""
    if isinstance(value, list):
        return [str(item) for item in value]
    return []


def _find_existing_filing_id(
    conn: Any,
    *,
    manager_id: int,
    filing_type: str,
    subject_cusip: str | None,
    filed_date: str,
) -> int | None:
    ph = get_placeholder(conn)
    params: list[object] = [manager_id, filing_type, filed_date]
    if subject_cusip:
        sql = (
            "SELECT filing_id FROM activism_filings "
            f"WHERE manager_id = {ph} AND filing_type = {ph} "
            f"AND subject_cusip = {ph} AND filed_date = {ph} "
            "LIMIT 1"
        )
        params.insert(2, subject_cusip)
    else:
        sql = (
            "SELECT filing_id FROM activism_filings "
            f"WHERE manager_id = {ph} AND filing_type = {ph} "
            "AND subject_cusip IS NULL "
            f"AND filed_date = {ph} "
            "LIMIT 1"
        )
    row = conn.execute(sql, tuple(params)).fetchone()
    return int(row[0]) if row and row[0] is not None else None


def _upsert_activism_filing(
    conn: Any,
    *,
    manager_id: int,
    filing: dict[str, str],
    parsed: dict[str, object],
    raw_key: str,
) -> tuple[int, bool]:
    ph = get_placeholder(conn)
    subject_cusip = str(parsed.get("cusip") or "") or None
    filed_date = str(filing.get("filed") or "")
    existing_id = _find_existing_filing_id(
        conn,
        manager_id=manager_id,
        filing_type=filing["form"],
        subject_cusip=subject_cusip,
        filed_date=filed_date,
    )
    values = (
        manager_id,
        filing["form"],
        str(parsed.get("subject_company") or ""),
        subject_cusip,
        parsed.get("ownership_pct"),
        parsed.get("shares"),
        _serialize_group_members(parsed.get("group_members"), sqlite_mode=is_sqlite(conn)),
        str(parsed.get("purpose_snippet") or "") or None,
        filed_date,
        str(filing.get("url") or "https://www.sec.gov"),
        raw_key,
    )
    if is_sqlite(conn):
        if existing_id is None:
            cursor = conn.execute(
                "INSERT INTO activism_filings("
                "manager_id, filing_type, subject_company, subject_cusip, ownership_pct, shares, "
                "group_members, purpose_snippet, filed_date, url, raw_key"
                ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                values,
            )
            filing_id = int(cursor.lastrowid) if cursor.lastrowid is not None else 0
            return filing_id, True
        conn.execute(
            "UPDATE activism_filings SET subject_company = ?, ownership_pct = ?, shares = ?, "
            "group_members = ?, purpose_snippet = ?, url = ?, raw_key = ? WHERE filing_id = ?",
            (
                str(parsed.get("subject_company") or ""),
                parsed.get("ownership_pct"),
                parsed.get("shares"),
                _serialize_group_members(parsed.get("group_members"), sqlite_mode=True),
                str(parsed.get("purpose_snippet") or "") or None,
                str(filing.get("url") or "https://www.sec.gov"),
                raw_key,
                existing_id,
            ),
        )
        return existing_id, False

    if existing_id is None:
        row = conn.execute(
            "INSERT INTO activism_filings("
            "manager_id, filing_type, subject_company, subject_cusip, ownership_pct, shares, "
            "group_members, purpose_snippet, filed_date, url, raw_key"
            f") VALUES ({', '.join([ph] * 11)}) "
            "ON CONFLICT(manager_id, filing_type, subject_cusip, filed_date) DO UPDATE SET "
            "subject_company = excluded.subject_company, ownership_pct = excluded.ownership_pct, "
            "shares = excluded.shares, group_members = excluded.group_members, "
            "purpose_snippet = excluded.purpose_snippet, url = excluded.url, raw_key = excluded.raw_key "
            "RETURNING filing_id",
            values,
        ).fetchone()
        if row and row[0] is not None:
            return int(row[0]), True

    conn.execute(
        "UPDATE activism_filings SET subject_company = %s, ownership_pct = %s, shares = %s, "
        "group_members = %s, purpose_snippet = %s, url = %s, raw_key = %s WHERE filing_id = %s",
        (
            str(parsed.get("subject_company") or ""),
            parsed.get("ownership_pct"),
            parsed.get("shares"),
            _serialize_group_members(parsed.get("group_members"), sqlite_mode=False),
            str(parsed.get("purpose_snippet") or "") or None,
            str(filing.get("url") or "https://www.sec.gov"),
            raw_key,
            existing_id,
        ),
    )
    return int(existing_id or 0), False


def _sqlite_detected_at(detected_at: datetime) -> str:
    return detected_at.astimezone(UTC).replace(tzinfo=None).isoformat(sep=" ")


def _lookup_activism_event_id(conn: Any, event: ActivismEvent) -> int | None:
    ph = get_placeholder(conn)
    if event.threshold_crossed is not None:
        row = conn.execute(
            f"""SELECT event_id FROM activism_events
                 WHERE manager_id = {ph} AND filing_id = {ph} AND event_type = {ph}
                   AND threshold_crossed = {ph}""",
            (event.manager_id, event.filing_id, event.event_type, event.threshold_crossed),
        ).fetchone()
    else:
        row = conn.execute(
            f"""SELECT event_id FROM activism_events
                 WHERE manager_id = {ph} AND filing_id = {ph} AND event_type = {ph}
                   AND threshold_crossed IS NULL""",
            (event.manager_id, event.filing_id, event.event_type),
        ).fetchone()
    return int(row[0]) if row else None


def _nullable_float(value: Any) -> float | None:
    if value is None:
        return None
    return float(value)


def _activism_alert_event_from_row(row: tuple[Any, ...]) -> AlertEvent:
    detected_at = parse_timestamp(row[9])
    if detected_at.tzinfo is None:
        detected_at = detected_at.replace(tzinfo=UTC)
    activism_event = ActivismEvent(
        manager_id=int(row[1]),
        filing_id=int(row[2]),
        event_type=str(row[3]),
        subject_company=str(row[4]),
        subject_cusip=str(row[5]) if row[5] is not None else None,
        ownership_pct=_nullable_float(row[6]),
        previous_pct=_nullable_float(row[7]),
        delta_pct=_nullable_float(row[8]),
        threshold_crossed=_nullable_float(row[10]),
        detected_at=detected_at,
    )
    return AlertEvent(
        event_type=ALERT_EVENT_TYPE,
        manager_id=activism_event.manager_id,
        payload=event_payload(activism_event),
        occurred_at=detected_at,
    )


def _store_activism_filing(
    conn: Any,
    engine: AlertEngine,
    *,
    manager_id: int,
    filing: dict[str, str],
    parsed: dict[str, object],
    raw_key: str,
) -> tuple[int, bool]:
    """Commit the filing, its events and pending dispatch together under the ingestion lock."""
    # SQLite already has a write transaction from the manager ingestion lock.
    with conn.transaction() if is_postgres(conn) else nullcontext():
        filing_id, is_new = _upsert_activism_filing(
            conn, manager_id=manager_id, filing=filing, parsed=parsed, raw_key=raw_key
        )
        if is_new:
            filing_row = {
                "filing_id": filing_id,
                "manager_id": manager_id,
                "filing_type": filing["form"],
                "subject_company": str(parsed.get("subject_company") or ""),
                "subject_cusip": str(parsed.get("cusip") or "") or None,
                "ownership_pct": parsed.get("ownership_pct"),
                "group_members": parsed.get("group_members"),
                "filed_date": str(filing.get("filed") or ""),
            }
            detected_events = detect_events(conn, filing_row)
            persisted_events = insert_activism_events(conn, detected_events)
            _stage_activism_event_alert_pending(conn, engine, persisted_events)
    conn.commit()
    return filing_id, is_new


def _stage_activism_event_alert_pending(
    conn: Any, engine: AlertEngine, events: list[ActivismEvent]
) -> None:
    ensure_activism_event_alert_pending_table(conn)
    ph = get_placeholder(conn)
    sqlite_mode = is_sqlite(conn)
    for event in events:
        event_id = _lookup_activism_event_id(conn, event)
        if event_id is None:
            continue
        alert_event = AlertEvent(
            event_type=ALERT_EVENT_TYPE,
            manager_id=event.manager_id,
            payload=event_payload(event),
            occurred_at=event.detected_at,
        )
        detected_value = (
            _sqlite_detected_at(event.detected_at)
            if sqlite_mode
            else event.detected_at.astimezone(UTC).isoformat()
        )
        configured_channels = alert_integration.build_configured_channels()
        for fired in engine.evaluate(alert_event):
            for channel in fired.channels:
                if channel not in configured_channels:
                    continue
                conn.execute(
                    f"""INSERT INTO activism_event_alert_pending(
                            event_id, rule_id, channel, detected_at
                        ) VALUES ({ph}, {ph}, {ph}, {ph})
                        ON CONFLICT DO NOTHING""",
                    (event_id, fired.rule.rule_id, channel, detected_value),
                )


def _pending_observed_channels(
    conn: Any, engine: AlertEngine, event_id: int, alert_event: AlertEvent
) -> dict[str, list[str]]:
    ph = get_placeholder(conn)
    rows = conn.execute(
        f"""SELECT rule_id, channel FROM activism_event_alert_pending
             WHERE event_id = {ph}""",
        (event_id,),
    ).fetchall()
    matches_by_rule = {match.rule.rule_id: match for match in engine.evaluate(alert_event)}
    configured_channels = alert_integration.build_configured_channels()
    observed: dict[str, list[str]] = {}
    for rule_id_raw, channel in rows:
        rule_id = int(rule_id_raw)
        channel_name = str(channel)
        if channel_name not in configured_channels:
            conn.execute(
                f"""DELETE FROM activism_event_alert_pending
                     WHERE event_id = {ph} AND rule_id = {ph} AND channel = {ph}""",
                (event_id, rule_id, channel_name),
            )
            continue
        match = matches_by_rule.get(rule_id)
        if match is None or channel_name not in match.channels:
            conn.execute(
                f"""DELETE FROM activism_event_alert_pending
                     WHERE event_id = {ph} AND rule_id = {ph} AND channel = {ph}""",
                (event_id, rule_id, channel_name),
            )
            continue
        rule_row = fetch_rule_by_id(conn, rule_id)
        if rule_row is None:
            conn.execute(
                f"""DELETE FROM activism_event_alert_pending
                     WHERE event_id = {ph} AND rule_id = {ph} AND channel = {ph}""",
                (event_id, rule_id, channel_name),
            )
            continue
        rule = rule_from_row(rule_row)
        fired = FiredAlert(rule=rule, event=alert_event, channels=[channel_name])
        if delivery_claim_exists(conn, fired, channel_name, commit_schema=False):
            conn.execute(
                f"""DELETE FROM activism_event_alert_pending
                     WHERE event_id = {ph} AND rule_id = {ph} AND channel = {ph}""",
                (event_id, rule_id, channel_name),
            )
            continue
        observed.setdefault(str(rule_id), []).append(channel_name)
    return observed


def _retire_activism_event_alert_pending(
    conn: Any,
    engine: AlertEngine,
    event_id: int,
    alert_event: AlertEvent,
    *,
    observed_channels: dict[str, list[str]] | None = None,
) -> None:
    ph = get_placeholder(conn)
    configured_channels = alert_integration.build_configured_channels()
    dispatch_attempted = set()
    if observed_channels:
        for rule_id_key, channels in observed_channels.items():
            for channel_name in channels:
                dispatch_attempted.add((int(rule_id_key), channel_name))
    rows = conn.execute(
        f"""SELECT rule_id, channel FROM activism_event_alert_pending
             WHERE event_id = {ph}""",
        (event_id,),
    ).fetchall()
    for rule_id_raw, channel in rows:
        rule_id = int(rule_id_raw)
        channel_name = str(channel)
        rule_row = fetch_rule_by_id(conn, rule_id)
        if rule_row is None:
            conn.execute(
                f"""DELETE FROM activism_event_alert_pending
                     WHERE event_id = {ph} AND rule_id = {ph} AND channel = {ph}""",
                (event_id, rule_id, channel),
            )
            continue
        rule = rule_from_row(rule_row)
        fired = FiredAlert(rule=rule, event=alert_event, channels=[channel_name])
        should_retire = delivery_claim_exists(conn, fired, channel_name, commit_schema=False)
        if not should_retire:
            if channel_name not in configured_channels:
                should_retire = True
            elif (rule_id, channel_name) in dispatch_attempted:
                should_retire = True
            else:
                still_eligible = any(
                    match.rule.rule_id == rule_id and channel_name in match.channels
                    for match in engine.evaluate(alert_event)
                )
                should_retire = not still_eligible
        if should_retire:
            conn.execute(
                f"""DELETE FROM activism_event_alert_pending
                     WHERE event_id = {ph} AND rule_id = {ph} AND channel = {ph}""",
                (event_id, rule_id, channel),
            )


def _next_pending_activism_event_id(conn: Any, manager_id: int) -> int | None:
    ph = get_placeholder(conn)
    row = conn.execute(
        f"""SELECT pending.event_id
              FROM activism_event_alert_pending pending
              JOIN activism_events events ON events.event_id = pending.event_id
             WHERE events.manager_id = {ph}
             ORDER BY pending.detected_at, pending.event_id
             LIMIT 1""",
        (manager_id,),
    ).fetchone()
    return int(row[0]) if row else None


async def _drain_pending_activism_event_alerts(conn: Any, manager_id: int) -> tuple[int, int]:
    ensure_activism_event_alert_pending_table(conn)
    engine = AlertEngine(conn)
    if not acquire_manager_ingestion_lock(conn, manager_id):
        return 0, 0

    def refresh_sqlite_fence() -> None:
        if not conn.in_transaction and not acquire_manager_ingestion_lock(conn, manager_id):
            raise ManagerErasureFenceError("Manager erasure stopped pending activism alerts")

    try:
        return await _dispatch_pending_activism_event_alerts(
            conn, manager_id, engine, refresh_sqlite_fence if is_sqlite(conn) else None
        )
    except ManagerErasureFenceError:
        logger.info(
            "Manager erasure stopped pending activism alerts", extra={"manager_id": manager_id}
        )
        return 0, 0
    except BaseException:
        conn.rollback()
        raise
    finally:
        release_manager_ingestion_lock(conn, manager_id)


async def _dispatch_pending_activism_event_alerts(
    conn: Any, manager_id: int, engine: AlertEngine, refresh_fence: Callable[[], None] | None
) -> tuple[int, int]:
    pending_before = count_activism_event_alert_pending(conn, manager_id=manager_id)
    dispatched = 0
    ph = get_placeholder(conn)
    while True:
        event_id = _next_pending_activism_event_id(conn, manager_id)
        if event_id is None:
            break
        row = conn.execute(
            f"""SELECT event_id, manager_id, filing_id, event_type, subject_company,
                       subject_cusip, ownership_pct, previous_pct, delta_pct, detected_at,
                       threshold_crossed
                  FROM activism_events WHERE event_id = {ph}""",
            (event_id,),
        ).fetchone()
        if row is None:
            conn.execute(
                f"DELETE FROM activism_event_alert_pending WHERE event_id = {ph}", (event_id,)
            )
            continue
        alert_event = _activism_alert_event_from_row(row)
        observed_channels = _pending_observed_channels(conn, engine, event_id, alert_event)
        attempted_observed: dict[str, list[str]] | None = None
        if observed_channels:
            await alert_integration.fire_alerts_for_event(
                conn, alert_event, observed_channels=observed_channels, refresh_fence=refresh_fence
            )
            if refresh_fence is not None:
                refresh_fence()
            attempted_observed = observed_channels
            dispatched += 1
        _retire_activism_event_alert_pending(
            conn, engine, event_id, alert_event, observed_channels=attempted_observed
        )
        if (
            not observed_channels
            and conn.execute(
                f"SELECT 1 FROM activism_event_alert_pending WHERE event_id = {ph} LIMIT 1",
                (event_id,),
            ).fetchone()
        ):
            conn.execute(
                f"DELETE FROM activism_event_alert_pending WHERE event_id = {ph}", (event_id,)
            )
    pending_after = count_activism_event_alert_pending(conn, manager_id=manager_id)
    logger.info(
        "Drained pending activism alert dispatch rows",
        extra={
            "manager_id": manager_id,
            "pending_before": pending_before,
            "pending_after": pending_after,
            "events_dispatched": dispatched,
        },
    )
    conn.commit()
    return pending_before, dispatched


@task
async def fetch_activism_filings(manager_id: int, since: str) -> list[dict[str, object]]:
    with closing(connect_db(DB_PATH)) as conn:
        _ensure_activism_filings_table(conn)
        ensure_activism_events_table(conn)
        ensure_activism_event_alert_pending_table(conn)
        engine = AlertEngine(conn)

        manager_row = _load_manager_row(conn, manager_id)
        if manager_row is None:
            logger.warning(
                "Skipping activism fetch for manager without CIK", extra={"manager_id": manager_id}
            )
            return []

        manager_name, cik = manager_row
        await _drain_pending_activism_event_alerts(conn, manager_id)
        try:
            filings = await edgar.list_new_filings(
                cik,
                since,
                form_types=ACTIVISM_FORMS,
                manager_name=manager_name,
            )
        except UserWarning:
            return []

        inserted: list[dict[str, object]] = []
        for filing in filings:
            form_type = str(filing.get("form") or "")
            if form_type not in ACTIVISM_FORMS:
                continue
            raw_text = await edgar.download(filing)
            raw_hash = hashlib.sha256(raw_text.encode("utf-8")).hexdigest()[:16]
            accession = str(filing.get("accession") or raw_hash)
            raw_key = f"raw/activism/{raw_hash}_{accession}.txt"
            parsed = await edgar.parse(raw_text, form_type=form_type)
            if not isinstance(parsed, dict):
                continue
            if not acquire_manager_ingestion_lock(conn, manager_id):
                logger.warning(
                    "Manager deletion started during activism download; stopping ingestion",
                    extra={"manager_id": manager_id},
                )
                break
            try:
                S3.put_object(
                    Bucket=BUCKET,
                    Key=raw_key,
                    Body=raw_text,
                    ServerSideEncryption="AES256",
                )
                filing_id, is_new = _store_activism_filing(
                    conn,
                    engine,
                    manager_id=manager_id,
                    filing=filing,
                    parsed=parsed,
                    raw_key=raw_key,
                )
            except BaseException:
                conn.rollback()
                raise
            finally:
                release_manager_ingestion_lock(conn, manager_id)

            if is_new:
                await _drain_pending_activism_event_alerts(conn, manager_id)
            inserted.append(
                {**parsed, "filing_type": form_type, "raw_key": raw_key, "filing_id": filing_id}
            )
        return inserted


@task
async def fetch_all_managers(since: str) -> list[dict[str, object]]:
    conn = connect_db(DB_PATH)
    _ensure_activism_filings_table(conn)
    ensure_activism_events_table(conn)
    manager_ids = _all_manager_ids(conn)
    conn.close()

    rows: list[dict[str, object]] = []
    for manager_id in manager_ids:
        rows.extend(await fetch_activism_filings.fn(manager_id, since))

    # Materialization rebuilds every campaign it touches, so it runs once for the whole
    # ingest rather than once per manager, and it must never discard committed filings.
    conn = connect_db(DB_PATH)
    try:
        materialize_activism_campaigns(conn)
    except Exception:
        logger.exception("Activism campaign materialization failed", extra={"since": since})
        # Fail the ingest so it can be retried; source filings are already committed.
        raise
    finally:
        conn.close()
    return rows


@flow(name="activism-ingestion")
async def activism_flow(since: str = "2024-01-01") -> list[dict[str, object]]:
    rows = await fetch_all_managers.fn(since)
    log_outcome(
        logger,
        "Activism flow finished",
        has_data=bool(rows),
        extra={"rows": len(rows)},
    )
    return rows


activism_flow_deployment = activism_flow.to_deployment(
    name="activism-ingestion",
    schedule=Cron(ACTIVISM_FLOW_NIGHTLY_CRON, timezone=ACTIVISM_FLOW_TIMEZONE),
)
activism_deployment = activism_flow_deployment
