"""Database helpers for alert rules and alert history."""

from __future__ import annotations

import hashlib
import json
import sqlite3
from datetime import UTC, datetime
from typing import Any

from adapters.base import get_placeholder, get_table_columns, is_sqlite, table_exists
from alerts.models import AlertRule, FiredAlert

try:  # pragma: no cover - optional dependency
    import psycopg as psycopg
except ImportError:  # pragma: no cover - psycopg not installed for SQLite-only tests
    psycopg = None  # type: ignore[assignment]


# delivery_errors values with this prefix record a skipped (never sent) channel.
SKIPPED_OUTCOME_PREFIX = "skipped: "


def serialize_json(value: Any) -> str:
    return json.dumps(value, separators=(",", ":"), sort_keys=True)


def serialize_channels(conn: Any, channels: list[str]) -> Any:
    return serialize_json(channels) if is_sqlite(conn) else list(channels)


def deserialize_json_object(raw: Any) -> dict[str, Any]:
    if isinstance(raw, dict):
        return raw
    if raw in (None, ""):
        return {}
    if isinstance(raw, (bytes, bytearray)):
        raw = raw.decode("utf-8")
    if isinstance(raw, str):
        parsed = json.loads(raw)
        if isinstance(parsed, dict):
            return parsed
    return {}


def deserialize_json_array(raw: Any) -> list[str]:
    if isinstance(raw, list):
        return [str(item) for item in raw]
    if raw in (None, ""):
        return []
    if isinstance(raw, (bytes, bytearray)):
        raw = raw.decode("utf-8")
    if isinstance(raw, str):
        parsed = json.loads(raw)
        if isinstance(parsed, list):
            return [str(item) for item in parsed]
    return []


def parse_timestamp(raw: Any) -> datetime:
    if isinstance(raw, datetime):
        return raw
    if raw is None:
        return datetime.now(UTC)
    if isinstance(raw, str):
        normalized = raw.replace("Z", "+00:00")
        try:
            return datetime.fromisoformat(normalized)
        except ValueError:
            pass
    raise ValueError(f"Invalid timestamp value: {raw!r}")


def _sqlite_add_column_if_missing(
    conn: sqlite3.Connection,
    table: str,
    column: str,
    definition: str,
) -> bool:
    if column in get_table_columns(conn, table):
        return False
    conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {definition}")
    return True


def ensure_alert_tables(conn: Any, *, commit_schema: bool = True) -> None:
    if is_sqlite(conn):
        conn.execute("""CREATE TABLE IF NOT EXISTS alert_rules (
                rule_id INTEGER PRIMARY KEY,
                name TEXT NOT NULL,
                description TEXT,
                event_type TEXT NOT NULL CHECK (
                    event_type IN (
                        'new_filing', 'large_delta', 'news_spike', 'crowded_trade_change',
                        'contrarian_signal', 'missing_filing', 'etl_failure', 'activism_event'
                    )
                ),
                condition_json TEXT NOT NULL DEFAULT '{}',
                channels TEXT NOT NULL DEFAULT '[\"streamlit\"]',
                enabled INTEGER NOT NULL DEFAULT 1,
                manager_id INTEGER,
                created_by TEXT,
                created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY(manager_id) REFERENCES managers(manager_id)
            )""")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_alert_rules_event ON alert_rules(event_type)")
        _sqlite_add_column_if_missing(conn, "alert_rules", "description", "TEXT")
        _sqlite_add_column_if_missing(conn, "alert_rules", "created_by", "TEXT")
        updated_at_added = _sqlite_add_column_if_missing(
            conn, "alert_rules", "updated_at", "TIMESTAMP"
        )
        if updated_at_added:
            conn.execute(
                "UPDATE alert_rules "
                "SET updated_at = COALESCE(updated_at, created_at, CURRENT_TIMESTAMP) "
                "WHERE updated_at IS NULL"
            )

        conn.execute("""CREATE TABLE IF NOT EXISTS alert_history (
                alert_id INTEGER PRIMARY KEY,
                rule_id INTEGER NOT NULL,
                fired_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
                event_type TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                delivered_channels TEXT NOT NULL DEFAULT '[]',
                delivery_errors TEXT,
                acknowledged INTEGER NOT NULL DEFAULT 0,
                acknowledged_by TEXT,
                acknowledged_at TIMESTAMP,
                FOREIGN KEY(rule_id) REFERENCES alert_rules(rule_id)
            )""")
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_alert_history_unack ON alert_history(fired_at DESC)"
        )
        conn.execute("CREATE INDEX IF NOT EXISTS idx_alert_history_rule ON alert_history(rule_id)")
        _sqlite_add_column_if_missing(conn, "alert_history", "delivery_errors", "TEXT")
        if commit_schema:
            conn.commit()
        return

    conn.execute("""CREATE TABLE IF NOT EXISTS alert_rules (
            rule_id bigserial PRIMARY KEY,
            name text NOT NULL,
            description text,
            event_type text NOT NULL CHECK (
                event_type IN (
                    'new_filing', 'large_delta', 'news_spike', 'crowded_trade_change',
                    'contrarian_signal', 'missing_filing', 'etl_failure', 'activism_event'
                )
            ),
            condition_json jsonb NOT NULL DEFAULT '{}'::jsonb,
            channels text[] NOT NULL DEFAULT ARRAY['streamlit'],
            enabled boolean NOT NULL DEFAULT true,
            manager_id bigint REFERENCES managers(manager_id),
            created_by text,
            created_at timestamptz NOT NULL DEFAULT now(),
            updated_at timestamptz NOT NULL DEFAULT now()
        )""")
    conn.execute("ALTER TABLE alert_rules ADD COLUMN IF NOT EXISTS description text")
    conn.execute("ALTER TABLE alert_rules ADD COLUMN IF NOT EXISTS created_by text")
    conn.execute(
        "ALTER TABLE alert_rules ADD COLUMN IF NOT EXISTS updated_at timestamptz NOT NULL DEFAULT now()"
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_alert_rules_event ON alert_rules(event_type) WHERE enabled = true"
    )

    conn.execute("""CREATE TABLE IF NOT EXISTS alert_history (
            alert_id bigserial PRIMARY KEY,
            rule_id bigint NOT NULL REFERENCES alert_rules(rule_id),
            fired_at timestamptz NOT NULL DEFAULT now(),
            event_type text NOT NULL,
            payload_json jsonb NOT NULL,
            delivered_channels text[] NOT NULL DEFAULT ARRAY[]::text[],
            delivery_errors jsonb,
            acknowledged boolean NOT NULL DEFAULT false,
            acknowledged_by text,
            acknowledged_at timestamptz
        )""")
    conn.execute("ALTER TABLE alert_history ADD COLUMN IF NOT EXISTS delivery_errors jsonb")
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_alert_history_unack ON alert_history(fired_at DESC) WHERE acknowledged = false"
    )
    conn.execute("CREATE INDEX IF NOT EXISTS idx_alert_history_rule ON alert_history(rule_id)")


def rule_from_row(row: tuple[Any, ...]) -> AlertRule:
    return AlertRule(
        rule_id=int(row[0]),
        name=str(row[1]),
        description=str(row[2]) if row[2] is not None else None,
        event_type=str(row[3]),
        condition_json=deserialize_json_object(row[4]),
        channels=deserialize_json_array(row[5]),
        enabled=bool(row[6]),
        manager_id=int(row[7]) if row[7] is not None else None,
        created_by=str(row[8]) if row[8] is not None else None,
        created_at=parse_timestamp(row[9]),
        updated_at=parse_timestamp(row[10]),
    )


def fetch_rule_by_id(conn: Any, rule_id: int) -> tuple[Any, ...] | None:
    ph = get_placeholder(conn)
    cursor = conn.execute(
        f"""SELECT rule_id, name, description, event_type, condition_json, channels, enabled,
                   manager_id, created_by, created_at, updated_at
              FROM alert_rules
              WHERE rule_id = {ph}""",
        (rule_id,),
    )
    return cursor.fetchone()


def fetch_alert_by_id(conn: Any, alert_id: int) -> tuple[Any, ...] | None:
    ph = get_placeholder(conn)
    cursor = conn.execute(
        f"""SELECT ah.alert_id, ar.name AS rule_name, ah.event_type, ah.payload_json, ah.fired_at,
                   ah.delivered_channels, ah.acknowledged, ah.delivery_errors
              FROM alert_history AS ah
              JOIN alert_rules AS ar ON ar.rule_id = ah.rule_id
              WHERE ah.alert_id = {ph}""",
        (alert_id,),
    )
    return cursor.fetchone()


def insert_alert_history(conn: Any, fired_alerts: list[FiredAlert]) -> list[int]:
    if not fired_alerts:
        return []

    ensure_alert_tables(conn)
    alert_ids: list[int] = []
    ph = get_placeholder(conn)
    for fired in fired_alerts:
        params = (
            fired.rule.rule_id,
            fired.event.event_type,
            serialize_json(fired.event.payload),
            # Persisting the inbox is delivery; external channels need outcomes.
            serialize_channels(conn, [name for name in fired.channels if name == "streamlit"]),
        )
        if is_sqlite(conn):
            cursor = conn.execute(
                """INSERT INTO alert_history(
                    rule_id, event_type, payload_json, delivered_channels
                ) VALUES (?, ?, ?, ?)""",
                params,
            )
            if cursor.lastrowid is not None:
                alert_ids.append(int(cursor.lastrowid))
        else:
            cursor = conn.execute(
                f"""INSERT INTO alert_history(
                    rule_id, event_type, payload_json, delivered_channels
                ) VALUES ({ph}, {ph}, {ph}::jsonb, {ph})
                RETURNING alert_id""",
                params,
            )
            row = cursor.fetchone()
            if row and row[0] is not None:
                alert_ids.append(int(row[0]))
    if is_sqlite(conn):
        conn.commit()
    return alert_ids


def _delivery_event_key(fired: FiredAlert) -> str:
    """Identify retries of the same rule and domain event."""
    event = fired.event
    identity: dict[str, Any] = {
        "rule_id": fired.rule.rule_id,
        "type": event.event_type,
        "manager_id": event.manager_id,
    }
    if event.event_type == "new_filing":
        if event.payload.get("filing_id") is not None:
            identity["filing_id"] = event.payload["filing_id"]
        else:
            identity["payload"] = event.payload
    elif (
        event.event_type == "activism_event"
        and event.payload.get("filing_id") is not None
        and event.payload.get("event_type") is not None
    ):
        # Retained domain events may be redispatched with a new wall-clock; rule windows still
        # use event.occurred_at from the producer, but delivery claims must not include it here.
        identity["filing_id"] = event.payload["filing_id"]
        identity["activism_event_type"] = event.payload["event_type"]
        identity["threshold_crossed"] = event.payload.get("threshold_crossed")
    elif event.event_type in ("crowded_trade_change", "contrarian_signal"):
        # Conviction payloads carry report_date, the stable replay date.
        identity["payload"] = event.payload
    else:
        identity["payload"] = event.payload
        identity["occurred_at"] = event.occurred_at.isoformat()
    return hashlib.sha256(serialize_json(identity).encode()).hexdigest()


def _ensure_alert_delivery_claim_tables(conn: Any, *, commit_schema: bool = True) -> None:
    if is_sqlite(conn):
        ensure_alert_tables(conn, commit_schema=commit_schema)
        _sqlite_add_column_if_missing(conn, "alert_history", "event_key", "TEXT")
        conn.execute(
            "CREATE UNIQUE INDEX IF NOT EXISTS idx_alert_history_event_key "
            "ON alert_history(event_key)"
        )
        conn.execute("""CREATE TABLE IF NOT EXISTS alert_delivery_attempts (
            alert_id bigint NOT NULL REFERENCES alert_history(alert_id) ON DELETE CASCADE,
            channel text NOT NULL,
            claimed_at timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP,
            PRIMARY KEY (alert_id, channel)
        )""")
        return
    _require_postgres_alert_claim_schema(conn)


def _require_postgres_alert_claim_schema(conn: Any) -> None:
    """Verify PostgreSQL alert claim objects exist without running runtime DDL."""
    missing: list[str] = []
    if "event_key" not in get_table_columns(conn, "alert_history"):
        missing.append("alert_history.event_key")
    if not table_exists(conn, "alert_delivery_attempts"):
        missing.append("alert_delivery_attempts")
    if missing:
        missing_objects = ", ".join(missing)
        raise RuntimeError(
            f"Missing PostgreSQL alert delivery schema objects ({missing_objects}); "
            "run `alembic upgrade head` (or apply schema.sql) before dispatching alerts."
        )


def ensure_activism_event_alert_pending_table(conn: Any) -> None:
    """SQLite bootstrap for activism per-channel dispatch recovery rows."""
    if not is_sqlite(conn):
        return
    conn.execute("""CREATE TABLE IF NOT EXISTS activism_event_alert_pending (
            event_id INTEGER NOT NULL,
            rule_id INTEGER NOT NULL,
            channel TEXT NOT NULL,
            detected_at TEXT NOT NULL,
            PRIMARY KEY (event_id, rule_id, channel),
            FOREIGN KEY(event_id) REFERENCES activism_events(event_id) ON DELETE CASCADE,
            FOREIGN KEY(rule_id) REFERENCES alert_rules(rule_id)
        )""")
    conn.execute("""CREATE INDEX IF NOT EXISTS idx_activism_event_alert_pending_detected
           ON activism_event_alert_pending (detected_at)""")


def count_activism_event_alert_pending(conn: Any, *, manager_id: int | None = None) -> int:
    if manager_id is None:
        row = conn.execute("SELECT COUNT(*) FROM activism_event_alert_pending").fetchone()
        return int(row[0]) if row else 0
    ph = get_placeholder(conn)
    row = conn.execute(
        f"""SELECT COUNT(*)
              FROM activism_event_alert_pending pending
              JOIN activism_events events ON events.event_id = pending.event_id
             WHERE events.manager_id = {ph}""",
        (manager_id,),
    ).fetchone()
    return int(row[0]) if row else 0


def delivery_claim_exists(
    conn: Any, fired_alert: FiredAlert, channel: str, *, commit_schema: bool = True
) -> bool:
    _ensure_alert_delivery_claim_tables(conn, commit_schema=commit_schema)
    event_key = _delivery_event_key(fired_alert)
    ph = get_placeholder(conn)
    row = conn.execute(
        f"""SELECT 1
              FROM alert_delivery_attempts attempts
              JOIN alert_history history ON history.alert_id = attempts.alert_id
             WHERE history.event_key = {ph} AND attempts.channel = {ph}
             LIMIT 1""",
        (event_key, channel),
    ).fetchone()
    return row is not None


def insert_pending_alert(conn: Any, fired_alert: FiredAlert, *, commit_schema: bool = True) -> int:
    """Get or create the durable history/outbox record for a rule/event pair."""
    _ensure_alert_delivery_claim_tables(conn, commit_schema=commit_schema)
    ph = get_placeholder(conn)
    payload_placeholder = ph if is_sqlite(conn) else f"{ph}::jsonb"
    row = conn.execute(
        f"""INSERT INTO alert_history(
            rule_id, event_type, payload_json, delivered_channels, event_key
        ) VALUES ({ph}, {ph}, {payload_placeholder}, {ph}, {ph})
        ON CONFLICT(event_key) DO UPDATE SET event_key = excluded.event_key
        RETURNING alert_id""",
        (
            fired_alert.rule.rule_id,
            fired_alert.event.event_type,
            serialize_json(fired_alert.event.payload),
            serialize_channels(conn, []),
            _delivery_event_key(fired_alert),
        ),
    ).fetchone()
    conn.commit()
    return int(row[0])


def claim_delivery(conn: Any, alert_id: int, channel: str) -> bool:
    """Commit an at-most-once attempt before calling an external service.

    Claims are never automatically released: a failed request or process can
    have delivered externally even when its local outcome is unknown.
    """
    ph = get_placeholder(conn)
    row = conn.execute(
        f"""INSERT INTO alert_delivery_attempts(alert_id, channel)
        VALUES ({ph}, {ph}) ON CONFLICT DO NOTHING RETURNING alert_id""",
        (alert_id, channel),
    ).fetchone()
    conn.commit()
    return row is not None


def record_delivery_success(conn: Any, alert_id: int, channel: str) -> None:
    """Atomically append a successfully delivered channel without duplicating prior entries."""
    if is_sqlite(conn):
        row = conn.execute(
            """UPDATE alert_history
                  SET delivered_channels = CASE
                      WHEN EXISTS (
                          SELECT 1
                            FROM json_each(
                                CASE
                                    WHEN json_valid(delivered_channels)
                                         AND json_type(delivered_channels) = 'array'
                                        THEN delivered_channels
                                    ELSE '[]'
                                END
                            )
                           WHERE CAST(value AS TEXT) = ?
                      ) THEN (
                          CASE
                              WHEN json_valid(delivered_channels)
                                   AND json_type(delivered_channels) = 'array'
                                  THEN delivered_channels
                              ELSE '[]'
                          END
                      )
                      ELSE json_insert(
                          CASE
                              WHEN json_valid(delivered_channels)
                                   AND json_type(delivered_channels) = 'array'
                                  THEN delivered_channels
                              ELSE '[]'
                          END,
                          '$[#]',
                          ?
                      )
                  END
                WHERE alert_id = ?
            RETURNING alert_id""",
            (channel, channel, alert_id),
        ).fetchone()
        if row is None:
            raise ValueError(f"Alert history row not found: {alert_id}")
        conn.commit()
        return

    ph = get_placeholder(conn)
    # Single-statement UPDATE acquires a row lock and evaluates against the latest committed
    # row on both autocommit=True and caller-managed transactions without committing early.
    row = conn.execute(
        f"""UPDATE alert_history
              SET delivered_channels = CASE
                  WHEN {ph}::text = ANY(COALESCE(delivered_channels, ARRAY[]::text[]))
                      THEN COALESCE(delivered_channels, ARRAY[]::text[])
                  ELSE array_append(COALESCE(delivered_channels, ARRAY[]::text[]), {ph}::text)
              END
            WHERE alert_id = {ph}
        RETURNING alert_id""",
        (channel, channel, alert_id),
    ).fetchone()
    if row is None:
        raise ValueError(f"Alert history row not found: {alert_id}")


def record_delivery_skipped(conn: Any, alert_id: int, channel: str, reason: str) -> None:
    """Persist a claimed-but-skipped channel distinctly from an unknown outcome."""
    record_delivery_error(conn, alert_id, channel, f"{SKIPPED_OUTCOME_PREFIX}{reason}")


def record_delivery_error(conn: Any, alert_id: int, channel: str, error_message: str) -> None:
    """Atomically persist a single channel's delivery failure in the error JSON map."""
    if is_sqlite(conn):
        row = conn.execute(
            """UPDATE alert_history
                  SET delivery_errors = json_patch(
                      CASE
                          WHEN json_valid(delivery_errors)
                               AND json_type(delivery_errors) = 'object'
                              THEN delivery_errors
                          ELSE '{}'
                      END,
                      json_object(?, ?)
                  )
                WHERE alert_id = ?
            RETURNING alert_id""",
            (channel, error_message, alert_id),
        ).fetchone()
        if row is None:
            raise ValueError(f"Alert history row not found: {alert_id}")
        conn.commit()
        return

    ph = get_placeholder(conn)
    # Single-statement jsonb merge is atomic under autocommit=True and participates in an
    # active caller transaction without committing caller domain writes early.
    row = conn.execute(
        f"""UPDATE alert_history
              SET delivery_errors = (
                  CASE
                      WHEN delivery_errors IS NOT NULL
                           AND jsonb_typeof(delivery_errors) = 'object'
                          THEN delivery_errors
                      ELSE '{{}}'::jsonb
                  END
              ) || jsonb_build_object({ph}::text, {ph}::text)
            WHERE alert_id = {ph}
        RETURNING alert_id""",
        (channel, error_message, alert_id),
    ).fetchone()
    if row is None:
        raise ValueError(f"Alert history row not found: {alert_id}")
