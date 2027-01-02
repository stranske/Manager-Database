from __future__ import annotations

import hashlib
import sqlite3
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import Mock

import httpx
import pytest
import pytest_asyncio

import adapters.edgar as edgar
import alerts.dispatch as alert_dispatch
import alerts.engine as alert_engine
import alerts.integration as alert_integration
import alerts.models as alert_models
from alerts.channels import DeliveryResult, NotificationChannel
from etl.logging_setup import reset_logging


class DummyClient:
    def __init__(self, responder):
        self._responder = responder

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    async def get(self, url, headers=None, params=None):
        return self._responder(url, params)


def _make_client(responder):
    return lambda: DummyClient(responder)


def _seed_managers(db_path: Path) -> None:
    conn = sqlite3.connect(db_path)
    conn.execute(
        "CREATE TABLE managers (manager_id INTEGER PRIMARY KEY, name TEXT NOT NULL, cik TEXT)"
    )
    conn.execute(
        "INSERT INTO managers(manager_id, name, cik) VALUES (1, 'Elliott Investment Management', '0001791786')"
    )
    conn.commit()
    conn.close()


def _seed_alert_rule(
    db_path: Path, *, condition_json: str = "{}", channels: str = '["streamlit"]'
) -> None:
    conn = sqlite3.connect(db_path)
    conn.execute("""CREATE TABLE IF NOT EXISTS alert_rules (
            rule_id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT NOT NULL,
            event_type TEXT NOT NULL,
            condition_json TEXT NOT NULL,
            channels TEXT NOT NULL,
            enabled INTEGER NOT NULL DEFAULT 1,
            manager_id INTEGER,
            created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
        )""")
    conn.execute("""CREATE TABLE IF NOT EXISTS alert_history (
            alert_id INTEGER PRIMARY KEY AUTOINCREMENT,
            rule_id INTEGER,
            event_type TEXT NOT NULL,
            payload_json TEXT NOT NULL,
            fired_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            delivered_channels TEXT NOT NULL,
            acknowledged INTEGER NOT NULL DEFAULT 0,
            acknowledged_by TEXT,
            acknowledged_at TIMESTAMP
        )""")
    conn.execute(
        """INSERT INTO alert_rules(name, event_type, condition_json, channels, enabled, manager_id)
           VALUES (?, ?, ?, ?, ?, ?)""",
        (
            "Activism Watch",
            "activism_event",
            condition_json,
            channels,
            1,
            None,
        ),
    )
    conn.commit()
    conn.close()


@pytest.fixture
def activism_ingest(monkeypatch, tmp_path):
    import etl.activism_flow as activism_flow

    db_path = tmp_path / "activism.db"
    _seed_managers(db_path)
    _seed_alert_rule(
        db_path,
        condition_json='{"event_type":"initial_stake","time_window_hours":2}',
        channels='["email","slack"]',
    )
    monkeypatch.setattr(activism_flow, "DB_PATH", str(db_path))
    monkeypatch.setenv("ACTIVISM_THRESHOLDS", "5")
    raw = Path("tests/data/sample_13d.txt").read_text()

    async def list_filings(*args, **kwargs):
        return [{"accession": "retained-filing", "filed": "2024-05-03", "form": "SC 13D"}]

    async def download(filing):
        return raw

    monkeypatch.setattr(activism_flow.edgar, "list_new_filings", list_filings)
    monkeypatch.setattr(activism_flow.edgar, "download", download)
    monkeypatch.setattr(activism_flow.S3, "put_object", lambda **kwargs: None)

    attempts: list[str] = []

    class RecordingChannel(NotificationChannel):
        def __init__(self, name: str):
            self.channel_name = name

        async def deliver(self, alert):
            attempts.append(self.channel_name)
            return DeliveryResult(channel=self.channel_name, success=True)

    channels = {name: RecordingChannel(name) for name in ("email", "slack")}
    monkeypatch.setattr(alert_integration, "build_configured_channels", lambda: channels)
    return db_path, channels, attempts


@pytest.mark.asyncio
@pytest.mark.parametrize("rewrite_alert_time", [False, True], ids=["retained-time", "new-time"])
async def test_reconstructed_activism_event_reuses_delivery_claims(
    monkeypatch, activism_ingest, rewrite_alert_time
):
    import etl.activism_detection as activism_detection
    import etl.activism_flow as activism_flow

    db_path, _, attempts = activism_ingest
    start = datetime(2026, 1, 2, tzinfo=UTC)
    current = start

    class Clock:
        @staticmethod
        def now(tz):
            return current.astimezone(tz)

    monkeypatch.setattr(alert_models, "datetime", Clock)
    monkeypatch.setattr(alert_engine, "datetime", Clock)
    monkeypatch.setattr(activism_detection, "datetime", Clock)
    monkeypatch.setattr(activism_flow, "datetime", Clock)
    dispatch = alert_integration.fire_alerts_for_event
    constructed: list[alert_models.AlertEvent] = []

    async def record_dispatch(conn, alert, **kwargs):
        constructed.append(alert)
        if rewrite_alert_time:
            # Exercise key stability independently of the producer's retained timestamp.
            alert = alert.model_copy(update={"occurred_at": current})
        return await dispatch(conn, alert, **kwargs)

    monkeypatch.setattr(alert_integration, "fire_alerts_for_event", record_dispatch)
    await activism_flow.fetch_activism_filings.fn(1, "2024-04-01")
    current = start + timedelta(hours=1)
    with closing(sqlite3.connect(db_path)) as conn:
        retained_time = conn.execute(
            "SELECT detected_at FROM activism_events WHERE event_type = 'initial_stake'"
        ).fetchone()[0]
        occurred_at = datetime.fromisoformat(str(retained_time)).replace(tzinfo=UTC)
        replay = alert_models.AlertEvent(
            event_type=activism_detection.ALERT_EVENT_TYPE,
            manager_id=1,
            payload={
                "manager_id": 1,
                "filing_id": 1,
                "event_type": "initial_stake",
                "subject_company": conn.execute(
                    "SELECT subject_company FROM activism_events WHERE event_type = 'initial_stake'"
                ).fetchone()[0],
                "subject_cusip": "037833100",
                "ownership_pct": 5.1,
                "previous_pct": None,
                "delta_pct": None,
                "threshold_crossed": None,
            },
            occurred_at=occurred_at,
        )
        await record_dispatch(conn, replay)

    assert len(constructed) == 2
    assert constructed[0] is not constructed[1]
    assert constructed[0].payload == constructed[1].payload
    assert [alert.occurred_at for alert in constructed] == [start, start]
    with closing(sqlite3.connect(db_path)) as conn:
        assert conn.execute(
            "SELECT COUNT(*), COUNT(DISTINCT event_key) FROM alert_history"
        ).fetchone() == (1, 1)
        from alerts.db import _delivery_event_key, rule_from_row

        rule = rule_from_row(
            conn.execute("""SELECT rule_id, name, description, event_type, condition_json, channels,
                          enabled, manager_id, created_by, created_at, updated_at
                   FROM alert_rules ORDER BY rule_id LIMIT 1""").fetchone()
        )
        fired = alert_models.FiredAlert(rule=rule, event=constructed[1], channels=rule.channels)
        (stored_key,) = conn.execute("SELECT event_key FROM alert_history").fetchone()
        assert _delivery_event_key(fired) == stored_key
        assert conn.execute(
            "SELECT channel, COUNT(*) FROM alert_delivery_attempts GROUP BY channel ORDER BY channel"
        ).fetchall() == [("email", 1), ("slack", 1)]
        retained_time = conn.execute(
            "SELECT detected_at FROM activism_events WHERE event_type = 'initial_stake'"
        ).fetchone()[0]
        assert datetime.fromisoformat(retained_time).replace(tzinfo=UTC) == start
        current = start + timedelta(hours=3)
        assert alert_engine.AlertEngine(conn).evaluate(constructed[1]) == []
    assert attempts == ["email", "slack"]


@pytest.mark.asyncio
async def test_reconstructed_activism_splits_history_when_occurred_at_in_delivery_key(
    monkeypatch, activism_ingest
):
    """Falsification: pre-#1998 ``_delivery_event_key`` duplicates SQLite history on replay clocks."""
    import alerts.db as alert_db
    import etl.activism_detection as activism_detection
    import etl.activism_flow as activism_flow
    from tests.activism_delivery_identity import pre_1998_activism_delivery_event_key

    monkeypatch.setattr(alert_db, "_delivery_event_key", pre_1998_activism_delivery_event_key)

    db_path, _, attempts = activism_ingest
    start = datetime(2026, 1, 2, tzinfo=UTC)
    current = start

    class Clock:
        @staticmethod
        def now(tz):
            return current.astimezone(tz)

    monkeypatch.setattr(alert_models, "datetime", Clock)
    monkeypatch.setattr(alert_engine, "datetime", Clock)
    monkeypatch.setattr(activism_detection, "datetime", Clock)
    monkeypatch.setattr(activism_flow, "datetime", Clock)
    dispatch = alert_integration.fire_alerts_for_event

    async def record_dispatch(conn, alert, **kwargs):
        alert = alert.model_copy(update={"occurred_at": current})
        return await dispatch(conn, alert, **kwargs)

    monkeypatch.setattr(alert_integration, "fire_alerts_for_event", record_dispatch)
    await activism_flow.fetch_activism_filings.fn(1, "2024-04-01")
    current = start + timedelta(hours=1)
    with closing(sqlite3.connect(db_path)) as conn:
        retained_time = conn.execute(
            "SELECT detected_at FROM activism_events WHERE event_type = 'initial_stake'"
        ).fetchone()[0]
        occurred_at = datetime.fromisoformat(str(retained_time)).replace(tzinfo=UTC)
        replay = alert_models.AlertEvent(
            event_type=activism_detection.ALERT_EVENT_TYPE,
            manager_id=1,
            payload={
                "manager_id": 1,
                "filing_id": 1,
                "event_type": "initial_stake",
                "subject_company": conn.execute(
                    "SELECT subject_company FROM activism_events WHERE event_type = 'initial_stake'"
                ).fetchone()[0],
                "subject_cusip": "037833100",
                "ownership_pct": 5.1,
                "previous_pct": None,
                "delta_pct": None,
                "threshold_crossed": None,
            },
            occurred_at=occurred_at,
        )
        await record_dispatch(conn, replay)

    with closing(sqlite3.connect(db_path)) as conn:
        assert conn.execute(
            "SELECT COUNT(*), COUNT(DISTINCT event_key) FROM alert_history"
        ).fetchone() == (2, 2)
        assert conn.execute(
            "SELECT channel, COUNT(*) FROM alert_delivery_attempts GROUP BY channel ORDER BY channel"
        ).fetchall() == [("email", 2), ("slack", 2)]
    assert attempts == ["email", "slack", "email", "slack"]


def test_production_activism_delivery_event_key_ignores_replay_occurred_at():
    """Guards the production ``alerts.db._delivery_event_key`` activism branch."""
    from alerts.db import _delivery_event_key
    from alerts.models import AlertEvent, AlertRule, FiredAlert
    from etl.activism_detection import ALERT_EVENT_TYPE
    from tests.activism_delivery_identity import pre_1998_activism_delivery_event_key

    anchor = datetime(2026, 1, 2, tzinfo=UTC)
    rule = AlertRule(
        rule_id=1,
        name="Activism Watch",
        event_type=ALERT_EVENT_TYPE,
        channels=["email"],
        created_at=anchor,
        updated_at=anchor,
    )
    payload = {
        "filing_id": 42,
        "event_type": "initial_stake",
        "threshold_crossed": None,
        "subject_company": "Example Co",
    }
    evening = anchor + timedelta(hours=1)
    fired_morning = FiredAlert(
        rule=rule,
        event=AlertEvent(
            event_type=ALERT_EVENT_TYPE,
            manager_id=1,
            payload=payload,
            occurred_at=anchor,
        ),
        channels=["email"],
    )
    fired_evening = fired_morning.model_copy(
        update={"event": fired_morning.event.model_copy(update={"occurred_at": evening})}
    )

    production_keys = [_delivery_event_key(fired) for fired in (fired_morning, fired_evening)]
    assert production_keys[0] == production_keys[1]

    broken_keys = [
        pre_1998_activism_delivery_event_key(fired) for fired in (fired_morning, fired_evening)
    ]
    assert broken_keys[0] != broken_keys[1]


def _read_ingest_state(db_path: Path) -> dict[str, list[tuple]]:
    with closing(sqlite3.connect(db_path)) as conn:
        return {
            "filings": conn.execute(
                "SELECT filing_id, subject_cusip, filed_date FROM activism_filings ORDER BY filing_id"
            ).fetchall(),
            "events": conn.execute(
                "SELECT filing_id, event_type, threshold_crossed FROM activism_events ORDER BY event_id"
            ).fetchall(),
            "history": conn.execute(
                "SELECT alert_id, event_key, delivered_channels, delivery_errors "
                "FROM alert_history ORDER BY alert_id"
            ).fetchall(),
            "claims": conn.execute(
                "SELECT alert_id, channel FROM alert_delivery_attempts ORDER BY alert_id, channel"
            ).fetchall(),
        }


@pytest.mark.asyncio
async def test_refetch_activism_filing_does_not_create_events_or_send(activism_ingest):
    import etl.activism_flow as activism_flow

    db_path, _, attempts = activism_ingest
    first_fetch = await activism_flow.fetch_activism_filings.fn(1, "2024-04-01")
    before_refetch = _read_ingest_state(db_path)
    assert len(before_refetch["filings"]) == 1
    assert len(before_refetch["events"]) == 3
    assert len(before_refetch["history"]) == 1
    assert before_refetch["claims"] == [(1, "email"), (1, "slack")]
    history_key = before_refetch["history"][0][1]
    assert attempts == ["email", "slack"]

    refetch = await activism_flow.fetch_activism_filings.fn(1, "2024-04-01")

    assert refetch == first_fetch
    after_refetch = _read_ingest_state(db_path)
    assert after_refetch == before_refetch
    assert after_refetch["history"][0][1] == history_key
    assert attempts == ["email", "slack"]


@pytest.mark.asyncio
async def test_activism_ingest_distinct_delivery_identities_per_domain_event(
    monkeypatch, activism_ingest
):
    """Production dispatch at activism_flow must not collapse domain events to filing_id alone."""
    import etl.activism_flow as activism_flow

    db_path, _, attempts = activism_ingest
    monkeypatch.setenv("ACTIVISM_THRESHOLDS", "5,10")
    raw = Path("tests/data/sample_13d.txt").read_text().replace("5.1%", "11.0%")

    async def download(_filing):
        return raw

    monkeypatch.setattr(activism_flow.edgar, "download", download)
    with closing(sqlite3.connect(db_path)) as conn:
        conn.execute("UPDATE alert_rules SET condition_json = '{}'")
        conn.commit()

    await activism_flow.fetch_activism_filings.fn(1, "2024-04-01")

    state = _read_ingest_state(db_path)
    assert state["events"] == [
        (1, "initial_stake", None),
        (1, "threshold_crossing", 5.0),
        (1, "threshold_crossing", 10.0),
        (1, "group_formation", None),
    ]
    assert len(state["history"]) == 4
    event_keys = [row[1] for row in state["history"]]
    assert len(set(event_keys)) == 4
    assert len({filing_id for filing_id, _, _ in state["events"]}) == 1
    assert attempts == ["email", "slack"] * 4


def _pending_alert_count(db_path: Path) -> int:
    with closing(sqlite3.connect(db_path)) as conn:
        return int(conn.execute("SELECT COUNT(*) FROM activism_event_alert_pending").fetchone()[0])


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "recovery",
    ["restart", "disabled", "expired", "new-channel"],
    ids=["restart", "disabled", "expired", "new-channel"],
)
async def test_fetch_activism_filings_recovers_pending_dispatch_after_interrupt(
    monkeypatch, activism_ingest, recovery
):
    import alerts.engine as alert_engine
    import alerts.models as alert_models
    import etl.activism_detection as activism_detection
    import etl.activism_flow as activism_flow

    db_path, channels, attempts = activism_ingest
    start = datetime(2026, 1, 2, tzinfo=UTC)
    current = start

    class Clock:
        @staticmethod
        def now(tz):
            return current.astimezone(tz)

    async def interrupt_before_delivery(alert):
        raise RuntimeError("interrupted after the email claim")

    monkeypatch.setattr(alert_models, "datetime", Clock)
    monkeypatch.setattr(alert_engine, "datetime", Clock)
    monkeypatch.setattr(activism_detection, "datetime", Clock)
    monkeypatch.setattr(activism_flow, "datetime", Clock)

    real_connect_db = activism_flow.connect_db
    with closing(activism_flow.connect_db(str(db_path))) as conn:
        conn.execute("UPDATE alert_rules SET condition_json = '{}'")
        conn.commit()
        monkeypatch.setattr(activism_flow, "connect_db", lambda path: conn)

        class InterruptingEmail(NotificationChannel):
            channel_name = "email"

            async def deliver(self, alert):
                return await interrupt_before_delivery(alert)

        monkeypatch.setattr(
            alert_integration,
            "build_configured_channels",
            lambda: {"email": InterruptingEmail(), "slack": channels["slack"]},
        )
        with pytest.raises(RuntimeError, match="interrupted after the email claim"):
            await activism_flow.fetch_activism_filings.fn(1, "2024-04-01")
    monkeypatch.setattr(activism_flow, "connect_db", real_connect_db)
    monkeypatch.setattr(alert_integration, "build_configured_channels", lambda: channels)

    before_restart = _read_ingest_state(db_path)
    [(alert_id, event_key, delivered, errors)] = before_restart["history"]
    assert event_key
    assert (delivered, errors) == ("[]", None)
    assert before_restart["claims"] == [(alert_id, "email")]
    assert len(before_restart["events"]) == 3
    assert _pending_alert_count(db_path) > 0
    assert attempts == []

    with closing(sqlite3.connect(db_path)) as conn:
        if recovery == "disabled":
            conn.execute("UPDATE alert_rules SET enabled = 0")
        if recovery == "expired":
            conn.execute(
                "UPDATE alert_rules SET condition_json = ?",
                ('{"time_window_hours": 2}',),
            )
            current = start + timedelta(hours=3)
        if recovery == "new-channel":
            conn.execute("UPDATE alert_rules SET channels = ?", ('["email","slack","webhook"]',))
            channels["webhook"] = type(channels["email"])("webhook")
        conn.commit()

    restarted = await activism_flow.fetch_activism_filings.fn(1, "2024-04-01")
    assert [row["filing_id"] for row in restarted] == [1]

    after_restart = _read_ingest_state(db_path)
    if recovery == "restart":
        assert len(after_restart["history"]) == 3
        assert len({row[1] for row in after_restart["history"]}) == 3
        email_claims = [row for row in after_restart["claims"] if row[1] == "email"]
        assert email_claims[0] == (alert_id, "email")
        assert len(email_claims) == 3
        slack_claims = [row for row in after_restart["claims"] if row[1] == "slack"]
        assert len(slack_claims) == 3
        assert attempts.count("slack") == 3
        assert attempts.count("email") == 2
        first_history = next(row for row in after_restart["history"] if row[0] == alert_id)
        assert "email" not in str(first_history[2])
        assert _pending_alert_count(db_path) == 0

        second = await activism_flow.fetch_activism_filings.fn(1, "2024-04-01")
        assert [row["filing_id"] for row in second] == [1]
        assert _read_ingest_state(db_path) == after_restart
        assert attempts.count("slack") == 3
        assert _pending_alert_count(db_path) == 0
        return

    if recovery == "new-channel":
        assert len(after_restart["history"]) == 3
        assert "webhook" not in attempts
        assert all(channel != "webhook" for _, channel in after_restart["claims"])
        assert _pending_alert_count(db_path) == 0
        webhook_attempts_before = attempts.count("webhook")
        second = await activism_flow.fetch_activism_filings.fn(1, "2024-04-01")
        assert [row["filing_id"] for row in second] == [1]
        assert attempts.count("webhook") == webhook_attempts_before
        assert all(channel != "webhook" for _, channel in _read_ingest_state(db_path)["claims"])
        assert _pending_alert_count(db_path) == 0
        return

    assert len(after_restart["history"]) == 1
    assert after_restart["claims"] == [(alert_id, "email")]
    assert attempts == []
    assert "webhook" not in attempts
    assert _pending_alert_count(db_path) == 0


@pytest_asyncio.fixture
async def pending_activism_ingest(monkeypatch, activism_ingest):
    import etl.activism_flow as activism_flow

    db_path, _, attempts = activism_ingest

    async def interrupt_dispatch(*args, **kwargs):
        raise RuntimeError("interrupted before recording or sending the alert")

    with monkeypatch.context() as patch:
        patch.setattr(alert_integration, "fire_alerts_for_event", interrupt_dispatch)
        with pytest.raises(RuntimeError, match="interrupted before recording"):
            await activism_flow.fetch_activism_filings.fn(1, "2024-04-01")

    assert _pending_alert_count(db_path) == 2
    assert attempts == []
    return activism_ingest


@pytest.mark.asyncio
async def test_restart_drain_holds_erasure_lock_after_loading_pending_event(
    monkeypatch, pending_activism_ingest
):
    import etl.activism_flow as activism_flow

    db_path, _, attempts = pending_activism_ingest
    fire_alerts = alert_integration.fire_alerts_for_event

    async def check_erasure_fence(conn, event, **kwargs):
        # Dispatch has loaded the event. An independent erasure writer must wait.
        with closing(sqlite3.connect(db_path, timeout=0)) as writer:
            with pytest.raises(sqlite3.OperationalError, match="database is locked"):
                writer.execute("BEGIN IMMEDIATE")
        return await fire_alerts(conn, event, **kwargs)

    monkeypatch.setattr(alert_integration, "fire_alerts_for_event", check_erasure_fence)

    await activism_flow.fetch_activism_filings.fn(1, "2024-04-01")

    assert attempts == ["email", "slack"]
    assert _pending_alert_count(db_path) == 0


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "erasure_starts",
    ["after-manager-read", "after-alert-history-insert", "after-delivery-claim"],
)
async def test_restart_drain_stops_for_manager_erasure(
    monkeypatch, pending_activism_ingest, erasure_starts
):
    import etl.activism_flow as activism_flow

    db_path, _, attempts = pending_activism_ingest

    def start_erasure():
        with closing(sqlite3.connect(db_path)) as writer, writer:
            writer.execute("""CREATE TABLE IF NOT EXISTS manager_deletion_operations (
                                  manager_id INTEGER, state TEXT)""")
            writer.execute("INSERT INTO manager_deletion_operations VALUES (1, 'object_failed')")

    if erasure_starts == "after-manager-read":
        load_manager = activism_flow._load_manager_row

        def load_then_erase(conn, manager_id):
            manager = load_manager(conn, manager_id)
            assert manager is not None
            start_erasure()
            return manager

        monkeypatch.setattr(activism_flow, "_load_manager_row", load_then_erase)
    elif erasure_starts == "after-alert-history-insert":
        insert_pending = alert_dispatch.insert_pending_alert

        def insert_then_erase(conn, alert, **kwargs):
            alert_id = insert_pending(conn, alert, **kwargs)
            start_erasure()
            return alert_id

        monkeypatch.setattr(alert_dispatch, "insert_pending_alert", insert_then_erase)
    else:
        claim = alert_dispatch.claim_delivery

        def claim_then_erase(conn, alert_id, channel):
            claimed = claim(conn, alert_id, channel)
            if channel == "email":
                assert claimed
                start_erasure()
            return claimed

        monkeypatch.setattr(alert_dispatch, "claim_delivery", claim_then_erase)

    await activism_flow.fetch_activism_filings.fn(1, "2024-04-01")

    assert attempts == []
    with closing(sqlite3.connect(db_path)) as conn:
        if erasure_starts == "after-manager-read":
            assert conn.execute("SELECT COUNT(*) FROM alert_history").fetchone() == (0,)
        elif erasure_starts == "after-alert-history-insert":
            assert conn.execute("SELECT COUNT(*) FROM alert_delivery_attempts").fetchone() == (0,)
        else:
            assert conn.execute("SELECT channel FROM alert_delivery_attempts").fetchall() == [
                ("email",)
            ]


@pytest.mark.asyncio
async def test_drain_clears_pending_when_dispatcher_has_no_registered_channel(
    monkeypatch, activism_ingest
):
    """Pending rows must retire when dispatch cannot claim an otherwise-eligible channel."""
    import etl.activism_flow as activism_flow

    db_path, channels, _ = activism_ingest
    await activism_flow.fetch_activism_filings.fn(1, "2024-04-01")
    assert _pending_alert_count(db_path) == 0

    with closing(sqlite3.connect(db_path)) as conn:
        event_id = int(
            conn.execute(
                "SELECT event_id FROM activism_events WHERE event_type = 'initial_stake'"
            ).fetchone()[0]
        )
        detected_at = conn.execute(
            "SELECT detected_at FROM activism_events WHERE event_id = ?", (event_id,)
        ).fetchone()[0]
        rule_id = int(conn.execute("SELECT rule_id FROM alert_rules LIMIT 1").fetchone()[0])
        conn.execute("DELETE FROM activism_event_alert_pending")
        conn.execute(
            "INSERT INTO activism_event_alert_pending(event_id, rule_id, channel, detected_at) "
            "VALUES (?, ?, ?, ?)",
            (event_id, rule_id, "webhook", detected_at),
        )
        conn.commit()

    real_fire = alert_integration.fire_alerts_for_event

    async def fire_without_webhook(conn, event, channels=None, **kwargs):
        configured = dict(alert_integration.build_configured_channels())
        configured.pop("webhook", None)
        return await real_fire(
            conn,
            event,
            channels=channels or configured,
            **kwargs,
        )

    monkeypatch.setattr(alert_integration, "fire_alerts_for_event", fire_without_webhook)
    channels["webhook"] = type(channels["email"])("webhook")

    await activism_flow.fetch_activism_filings.fn(1, "2024-04-01")
    assert _pending_alert_count(db_path) == 0


@pytest.mark.asyncio
async def test_drain_clears_orphan_pending_for_unconfigured_channel(monkeypatch, activism_ingest):
    """Legacy pending rows for channels outside build_configured_channels must not block drain."""
    import etl.activism_flow as activism_flow

    db_path, _, _ = activism_ingest
    await activism_flow.fetch_activism_filings.fn(1, "2024-04-01")

    with closing(sqlite3.connect(db_path)) as conn:
        event_id = int(
            conn.execute(
                "SELECT event_id FROM activism_events WHERE event_type = 'initial_stake'"
            ).fetchone()[0]
        )
        detected_at = conn.execute(
            "SELECT detected_at FROM activism_events WHERE event_id = ?", (event_id,)
        ).fetchone()[0]
        rule_id = int(conn.execute("SELECT rule_id FROM alert_rules LIMIT 1").fetchone()[0])
        conn.execute("DELETE FROM activism_event_alert_pending")
        conn.execute(
            "INSERT INTO activism_event_alert_pending(event_id, rule_id, channel, detected_at) "
            "VALUES (?, ?, ?, ?)",
            (event_id, rule_id, "webhook", detected_at),
        )
        conn.commit()

    await activism_flow.fetch_activism_filings.fn(1, "2024-04-01")
    assert _pending_alert_count(db_path) == 0


@pytest.mark.asyncio
async def test_parse_13d_extracts_core_fields():
    raw = Path("tests/data/sample_13d.txt").read_text()

    parsed = edgar.parse_13d(raw)

    assert parsed["subject_company"] == "Apple Inc."
    assert parsed["cusip"] == "037833100"
    assert parsed["ownership_pct"] == 5.1
    assert parsed["shares"] == 12345678
    assert parsed["group_members"] == ["Elliott Investment Management", "Elliott International"]
    assert "issuer is undervalued" in str(parsed["purpose_snippet"])
    assert parsed["filed_date"] is None
    assert parsed["event_date"] == "2024-02-14"


@pytest.mark.asyncio
async def test_parse_13g_extracts_core_fields():
    raw = Path("tests/data/sample_13g.txt").read_text()

    parsed = edgar.parse_13g(raw)

    assert parsed == {
        "subject_company": "Microsoft Corporation",
        "cusip": "594918104",
        "ownership_pct": 6.4,
        "shares": 8765432,
        "filed_date": "2024-02-20",
    }


@pytest.mark.parametrize(
    ("raw_text", "expected"),
    [
        ("Percent of Class: 5.1%", 5.1),
        ("Percent of Class: 5.1 %", 5.1),
        ("Percent of Class: 5.1", 5.1),
    ],
)
def test_parse_ownership_pct_variants(raw_text: str, expected: float):
    parsed = edgar.parse_13g(
        "\n".join(
            [
                "Name of Issuer",
                "Example Corp",
                "CUSIP Number",
                "123456789",
                "Amount Beneficially Owned: 100",
                raw_text,
            ]
        )
    )

    assert parsed["ownership_pct"] == expected


@pytest.mark.asyncio
async def test_list_new_filings_includes_13f_and_activism_forms(monkeypatch):
    submissions_payload = {
        "filings": {
            "recent": {
                "form": ["13F-HR", "10-K"],
                "filingDate": ["2024-05-01", "2024-05-02"],
                "accessionNumber": ["0001791786-24-000010", "0001791786-24-000011"],
            }
        }
    }
    efts_payload = {
        "hits": {
            "hits": [
                {
                    "_source": {
                        "formType": "SC 13D",
                        "filedAt": "2024-05-03T12:00:00Z",
                        "adsh": "0001791786-24-000012",
                        "primaryDocUrl": "/Archives/edgar/data/1791786/000179178624000012/d13d.htm",
                    }
                }
            ]
        }
    }

    def responder(url: str, params: dict[str, str] | None):
        if "submissions/CIK" in url:
            return httpx.Response(200, request=httpx.Request("GET", url), json=submissions_payload)
        if "search-index" in url:
            assert params is not None
            assert params["forms"] == "SC 13D,SC 13D/A,SC 13G,SC 13G/A"
            return httpx.Response(200, request=httpx.Request("GET", url), json=efts_payload)
        raise AssertionError(f"Unexpected URL: {url}")

    monkeypatch.setattr(edgar.httpx, "AsyncClient", _make_client(responder))

    filings = await edgar.list_new_filings(
        "0001791786",
        "2024-04-01",
        form_types=["13F-HR", "SC 13D", "SC 13D/A", "SC 13G", "SC 13G/A"],
    )

    assert filings == [
        {
            "accession": "0001791786-24-000010",
            "cik": "0001791786",
            "filed": "2024-05-01",
            "form": "13F-HR",
        },
        {
            "accession": "0001791786-24-000012",
            "cik": "0001791786",
            "filed": "2024-05-03",
            "form": "SC 13D",
            "url": "/Archives/edgar/data/1791786/000179178624000012/d13d.htm",
        },
    ]


@pytest.mark.asyncio
async def test_parse_dispatches_activism_forms():
    raw = Path("tests/data/sample_13d.txt").read_text()

    parsed = await edgar.parse(raw, form_type="SC 13D")

    assert isinstance(parsed, dict)
    assert parsed["cusip"] == "037833100"


@pytest.mark.asyncio
async def test_fetch_activism_filings_stores_rows_and_raw_documents(monkeypatch, tmp_path):
    reset_logging()

    import etl.activism_flow as activism_flow

    db_path = tmp_path / "activism.db"
    _seed_managers(db_path)
    _seed_alert_rule(db_path)
    monkeypatch.setenv("DB_PATH", str(db_path))
    monkeypatch.setattr(activism_flow, "DB_PATH", str(db_path))

    sample_13d = Path("tests/data/sample_13d.txt").read_text()
    sample_13g = Path("tests/data/sample_13g.txt").read_text()

    async def fake_list_new_filings(cik, since, form_types=None, manager_name=None):
        assert cik == "0001791786"
        assert form_types == activism_flow.ACTIVISM_FORMS
        assert manager_name == "Elliott Investment Management"
        return [
            {
                "accession": "0001791786-24-000012",
                "cik": cik,
                "filed": "2024-05-03",
                "form": "SC 13D",
                "url": "/Archives/edgar/data/1791786/000179178624000012/d13d.htm",
            },
            {
                "accession": "0001791786-24-000013",
                "cik": cik,
                "filed": "2024-05-04",
                "form": "SC 13G",
                "url": "/Archives/edgar/data/1791786/000179178624000013/g13g.htm",
            },
        ]

    async def fake_download(filing):
        if filing["form"] == "SC 13D":
            return sample_13d
        return sample_13g

    put_calls: list[dict[str, object]] = []

    def fake_put_object(**kwargs):
        put_calls.append(kwargs)

    monkeypatch.setattr(activism_flow.edgar, "list_new_filings", fake_list_new_filings)
    monkeypatch.setattr(activism_flow.edgar, "download", fake_download)
    monkeypatch.setattr(activism_flow.S3, "put_object", fake_put_object)

    rows = await activism_flow.fetch_activism_filings.fn(1, "2024-04-01")

    assert len(rows) == 2
    assert {row["filing_type"] for row in rows} == {"SC 13D", "SC 13G"}
    expected_prefix = hashlib.sha256(sample_13d.encode("utf-8")).hexdigest()[:16]
    assert put_calls[0]["Key"] == f"raw/activism/{expected_prefix}_0001791786-24-000012.txt"

    conn = sqlite3.connect(db_path)
    stored_rows = conn.execute(
        "SELECT manager_id, filing_type, subject_company, subject_cusip, filed_date FROM activism_filings ORDER BY filing_id"
    ).fetchall()
    stored_events = conn.execute(
        "SELECT filing_id, event_type, threshold_crossed FROM activism_events ORDER BY filing_id, event_type, threshold_crossed"
    ).fetchall()
    alert_history = conn.execute("""SELECT alert_rules.name, alert_history.event_type
           FROM alert_history
           JOIN alert_rules ON alert_rules.rule_id = alert_history.rule_id
           ORDER BY alert_history.alert_id""").fetchall()
    conn.close()
    assert stored_rows == [
        (1, "SC 13D", "Apple Inc.", "037833100", "2024-05-03"),
        (1, "SC 13G", "Microsoft Corporation", "594918104", "2024-05-04"),
    ]
    assert stored_events == [
        (1, "group_formation", None),
        (1, "initial_stake", None),
        (1, "threshold_crossing", 5.0),
        (2, "initial_stake", None),
        (2, "threshold_crossing", 5.0),
    ]
    assert alert_history == [
        ("Activism Watch", "activism_event"),
        ("Activism Watch", "activism_event"),
        ("Activism Watch", "activism_event"),
        ("Activism Watch", "activism_event"),
        ("Activism Watch", "activism_event"),
    ]
    reset_logging()


@pytest.mark.asyncio
@pytest.mark.parametrize("entrypoint", ["fetch_all_managers", "activism_flow"])
async def test_fetch_all_managers_propagates_campaign_materialization_failure(
    monkeypatch, tmp_path, entrypoint
):
    import etl.activism_flow as activism_flow

    db_path = tmp_path / "materialization-failure.db"
    _seed_managers(db_path)
    _seed_alert_rule(db_path)
    monkeypatch.setattr(activism_flow, "DB_PATH", str(db_path))
    raw = Path("tests/data/sample_13d.txt").read_text()

    async def fake_list_new_filings(*args, **kwargs):
        return [{"accession": "campaign-failure", "filed": "2024-05-03", "form": "SC 13D"}]

    async def fake_download(filing):
        return raw

    monkeypatch.setattr(activism_flow.edgar, "list_new_filings", fake_list_new_filings)
    monkeypatch.setattr(activism_flow.edgar, "download", fake_download)
    monkeypatch.setattr(activism_flow.S3, "put_object", lambda **kwargs: None)
    outcome = Mock()
    monkeypatch.setattr(activism_flow, "log_outcome", outcome)
    materialization_connections = []
    failure = RuntimeError("campaign rebuild failed")

    def fail_materialization(conn):
        materialization_connections.append(conn)
        # Filings must already be committed on their independent ingest connection.
        assert conn.execute("SELECT COUNT(*) FROM activism_filings").fetchone()[0] == 1
        raise failure

    monkeypatch.setattr(activism_flow, "materialize_activism_campaigns", fail_materialization)
    run = getattr(activism_flow, entrypoint).fn
    with pytest.raises(RuntimeError, match="campaign rebuild failed") as exc_info:
        await run("2024-04-01")
    assert exc_info.value is failure
    outcome.assert_not_called()
    assert len(materialization_connections) == 1
    with pytest.raises(sqlite3.ProgrammingError, match="closed"):
        materialization_connections[0].execute("SELECT 1")

    with sqlite3.connect(db_path) as persisted:
        assert persisted.execute(
            "SELECT manager_id, subject_cusip, filed_date FROM activism_filings"
        ).fetchall() == [(1, "037833100", "2024-05-03")]

    # A later retry can rebuild the derived data without duplicating source filings.
    def successful_materialization(conn):
        materialization_connections.append(conn)
        assert conn.execute("SELECT COUNT(*) FROM activism_filings").fetchone()[0] == 1

    monkeypatch.setattr(activism_flow, "materialize_activism_campaigns", successful_materialization)
    rows = await run("2024-04-01")
    assert len(rows) == 1
    assert rows[0]["cusip"] == "037833100"
    assert len(materialization_connections) == 2
    with pytest.raises(sqlite3.ProgrammingError, match="closed"):
        materialization_connections[1].execute("SELECT 1")
    if entrypoint == "activism_flow":
        outcome.assert_called_once_with(
            activism_flow.logger,
            "Activism flow finished",
            has_data=True,
            extra={"rows": 1},
        )
    else:
        outcome.assert_not_called()
