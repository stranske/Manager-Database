from __future__ import annotations

import json
import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from alerts.db import ensure_alert_tables
from alerts.engine import AlertEngine
from alerts.models import AlertEvent, AlertRuleCreate, AlertRuleUpdate


def _setup_db(db_path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path)
    conn.execute("CREATE TABLE managers (manager_id INTEGER PRIMARY KEY, name TEXT NOT NULL)")
    conn.execute("INSERT INTO managers(manager_id, name) VALUES (1, 'Elliott')")
    conn.execute("INSERT INTO managers(manager_id, name) VALUES (2, 'SIR Capital')")
    ensure_alert_tables(conn)
    return conn


def _insert_rule(
    conn: sqlite3.Connection,
    *,
    name: str,
    event_type: str,
    condition_json: str,
    channels: str = '["streamlit"]',
    enabled: int = 1,
    manager_id: int | None = None,
) -> None:
    conn.execute(
        """INSERT INTO alert_rules(
            name, event_type, condition_json, channels, enabled, manager_id
        ) VALUES (?, ?, ?, ?, ?, ?)""",
        (name, event_type, condition_json, channels, enabled, manager_id),
    )
    conn.commit()


def test_alert_engine_matches_value_threshold_and_delta_type(tmp_path):
    conn = _setup_db(tmp_path / "alerts.db")
    try:
        _insert_rule(
            conn,
            name="Large Buy Rule",
            event_type="large_delta",
            condition_json='{"delta_type":"buy","value_usd_gt":1000000}',
        )

        engine = AlertEngine(conn)
        fired = engine.evaluate(
            AlertEvent(
                event_type="large_delta",
                manager_id=1,
                payload={"delta_type": "buy", "value_usd": 2500000},
            )
        )

        assert len(fired) == 1
        assert fired[0].rule.name == "Large Buy Rule"
        assert fired[0].channels == ["streamlit"]
    finally:
        conn.close()


def test_alert_engine_ignores_non_finite_numeric_rule_values(tmp_path):
    conn = _setup_db(tmp_path / "alerts.db")
    try:
        _insert_rule(
            conn,
            name="NaN Threshold",
            event_type="large_delta",
            condition_json='{"value_usd_gt":"nan"}',
        )

        engine = AlertEngine(conn)
        fired = engine.evaluate(
            AlertEvent(
                event_type="large_delta",
                manager_id=1,
                payload={"value_usd": 1.0},
            )
        )

        assert fired == []
    finally:
        conn.close()


@pytest.mark.parametrize(
    ("event_type", "condition_json", "payload"),
    [
        ("news_spike", '{"news_count_gt":5}', {"news_count": "not-a-count"}),
        ("news_spike", '{"news_count_gt":0}', {"news_count": True}),
        (
            "crowded_trade_change",
            '{"manager_count_gte":3}',
            {"manager_count": {"unexpected": "object"}},
        ),
        (
            "crowded_trade_change",
            '{"manager_count_gte":3}',
            {"manager_count": 3.5},
        ),
        (
            "crowded_trade_change",
            '{"similar_manager_count_gte":3}',
            {"similar_manager_count": float("inf")},
        ),
    ],
)
def test_alert_engine_malformed_count_does_not_block_later_rules(
    tmp_path, event_type, condition_json, payload
):
    conn = _setup_db(tmp_path / "alerts.db")
    try:
        _insert_rule(
            conn,
            name="Malformed Count Rule",
            event_type=event_type,
            condition_json=condition_json,
        )
        _insert_rule(
            conn,
            name="Catch All Rule",
            event_type=event_type,
            condition_json="{}",
        )

        fired = AlertEngine(conn).evaluate(
            AlertEvent(event_type=event_type, manager_id=1, payload=payload)
        )

        assert [alert.rule.name for alert in fired] == ["Catch All Rule"]
    finally:
        conn.close()


def test_alert_engine_manager_filter_and_disabled_rules(tmp_path):
    conn = _setup_db(tmp_path / "alerts.db")
    try:
        _insert_rule(
            conn,
            name="Disabled Rule",
            event_type="new_filing",
            condition_json='{"any_new_filing":true}',
            enabled=0,
        )
        _insert_rule(
            conn,
            name="Manager Specific Rule",
            event_type="new_filing",
            condition_json='{"any_new_filing":true}',
            manager_id=2,
        )

        engine = AlertEngine(conn)
        fired = engine.evaluate(
            AlertEvent(event_type="new_filing", manager_id=1, payload={"type": "13F-HR"})
        )

        assert fired == []
    finally:
        conn.close()


def test_alert_engine_supports_news_and_crowded_trade_conditions(tmp_path):
    conn = _setup_db(tmp_path / "alerts.db")
    try:
        _insert_rule(
            conn,
            name="News Surge",
            event_type="news_spike",
            condition_json='{"news_count_gt":5,"time_window_hours":4}',
            channels='["email","streamlit"]',
        )
        _insert_rule(
            conn,
            name="Crowding Rule",
            event_type="crowded_trade_change",
            condition_json='{"similar_manager_count_gte":3}',
        )
        engine = AlertEngine(conn)

        recent_news = engine.evaluate(
            AlertEvent(
                event_type="news_spike",
                manager_id=1,
                payload={"news_count": 7},
                occurred_at=datetime.now(UTC) - timedelta(hours=1),
            )
        )
        crowded = engine.evaluate(
            AlertEvent(
                event_type="crowded_trade_change",
                manager_id=1,
                payload={"manager_count": 9, "similar_manager_count": 3},
            )
        )
        assert [alert.rule.name for alert in recent_news] == ["News Surge"]
        assert recent_news[0].channels == ["email", "streamlit"]
        assert [alert.rule.name for alert in crowded] == ["Crowding Rule"]
        _insert_rule(
            conn,
            name="Fractional Crowding Rule",
            event_type="crowded_trade_change",
            condition_json='{"similar_manager_count_gte":3.9}',
        )
        fractional_crowding = engine.evaluate(
            AlertEvent(
                event_type="crowded_trade_change",
                manager_id=1,
                payload={"manager_count": 9, "similar_manager_count": 3},
            )
        )
        assert [alert.rule.name for alert in fractional_crowding] == ["Crowding Rule"]
    finally:
        conn.close()


def test_alert_engine_returns_multiple_matches_for_same_event(tmp_path):
    conn = _setup_db(tmp_path / "alerts.db")
    try:
        _insert_rule(
            conn,
            name="All Filing Rule",
            event_type="new_filing",
            condition_json='{"any_new_filing":true}',
        )
        _insert_rule(
            conn,
            name="Manager Filing Rule",
            event_type="new_filing",
            condition_json='{"any_new_filing":true}',
            manager_id=1,
        )
        engine = AlertEngine(conn)

        fired = engine.evaluate(
            AlertEvent(event_type="new_filing", manager_id=1, payload={"type": "13F-HR"})
        )

        assert [alert.rule.name for alert in fired] == ["All Filing Rule", "Manager Filing Rule"]
    finally:
        conn.close()


def test_alert_engine_returns_empty_when_no_rules_match(tmp_path):
    conn = _setup_db(tmp_path / "alerts.db")
    try:
        _insert_rule(
            conn,
            name="Old News Only",
            event_type="news_spike",
            condition_json='{"news_count_gt":10,"time_window_hours":1}',
        )
        engine = AlertEngine(conn)

        fired = engine.evaluate(
            AlertEvent(
                event_type="news_spike",
                manager_id=1,
                payload={"news_count": 4},
                occurred_at=datetime.now(UTC) - timedelta(hours=3),
            )
        )

        assert fired == []
    finally:
        conn.close()


def test_alert_models_reject_invalid_event_types_and_channels():
    with pytest.raises(ValueError, match="Unsupported event_type"):
        AlertEvent(event_type="manager_update", manager_id=1, payload={})

    with pytest.raises(ValueError, match="Unsupported channel"):
        AlertRuleCreate(
            name="Bad Channel",
            event_type="new_filing",
            condition_json={},
            channels=["pagerduty"],
        )


def test_alert_engine_ensures_schema_once_at_init(tmp_path, monkeypatch):
    conn = _setup_db(tmp_path / "alerts.db")
    try:
        calls: list[str] = []

        def _record_ensure(db_conn: sqlite3.Connection, *, commit_schema: bool) -> None:
            assert db_conn is conn
            assert commit_schema is True
            calls.append("ensure")

        monkeypatch.setattr("alerts.engine.ensure_alert_tables", _record_ensure)
        engine = AlertEngine(conn)

        engine.evaluate(AlertEvent(event_type="new_filing", manager_id=1, payload={}))
        engine.evaluate(AlertEvent(event_type="new_filing", manager_id=1, payload={}))

        assert calls == ["ensure"]
    finally:
        conn.close()


@pytest.mark.parametrize(
    ("key", "event_type", "payload_key"),
    [
        ("news_count_gt", "news_spike", "news_count"),
        ("manager_count_gte", "crowded_trade_change", "manager_count"),
        ("similar_manager_count_gte", "crowded_trade_change", "similar_manager_count"),
    ],
)
@pytest.mark.parametrize(
    "invalid",
    [
        "nan",
        "inf",
        "-inf",
        "1.5",
        "1.0",
        "no-count",
        "",
        1.5,
        0,
        -1,
        True,
        None,
        [],
        {},
        float("nan"),
        float("inf"),
        float("-inf"),
    ],
)
def test_alert_engine_invalid_stored_threshold_does_not_block_later_rules(
    tmp_path, key, event_type, payload_key, invalid
):
    conn = _setup_db(tmp_path / "alerts.db")
    try:
        _insert_rule(
            conn,
            name="Invalid threshold",
            event_type=event_type,
            condition_json=json.dumps({key: invalid}),
        )
        _insert_rule(
            conn,
            name="Valid later rule",
            event_type=event_type,
            condition_json=json.dumps({key: 1}),
        )
        fired = AlertEngine(conn).evaluate(
            AlertEvent(event_type=event_type, payload={payload_key: 2})
        )
        assert [alert.rule.name for alert in fired] == ["Valid later rule"]
    finally:
        conn.close()


@pytest.mark.parametrize("threshold", [1, "1", 1.0, 9007199254740993])
@pytest.mark.parametrize("offset", [-1, 0, 1])
@pytest.mark.parametrize(
    ("key", "event_type", "payload_key", "inclusive"),
    [
        ("news_count_gt", "news_spike", "news_count", False),
        ("manager_count_gte", "crowded_trade_change", "manager_count", True),
        ("similar_manager_count_gte", "crowded_trade_change", "similar_manager_count", True),
    ],
)
def test_alert_engine_integer_threshold_boundaries(
    tmp_path, threshold, offset, key, event_type, payload_key, inclusive
):
    conn = _setup_db(tmp_path / "alerts.db")
    try:
        _insert_rule(
            conn,
            name="Count rule",
            event_type=event_type,
            condition_json=json.dumps({key: threshold}),
        )
        fired = AlertEngine(conn).evaluate(
            AlertEvent(event_type=event_type, payload={payload_key: int(threshold) + offset})
        )
        assert bool(fired) == (offset >= 0 if inclusive else offset > 0)
    finally:
        conn.close()


@pytest.mark.parametrize("model", [AlertRuleCreate, AlertRuleUpdate])
@pytest.mark.parametrize(
    "invalid", [2.5, "2.5", "2.0", 0, -1, True, False, None, float("nan"), float("inf")]
)
def test_alert_models_reject_invalid_similar_manager_counts(model, invalid):
    fields = {"condition_json": {"similar_manager_count_gte": invalid}}
    if model is AlertRuleCreate:
        fields.update(name="Similar managers", event_type="crowded_trade_change")
    with pytest.raises(ValueError, match="similar_manager_count_gte"):
        model(**fields)


@pytest.mark.parametrize("model", [AlertRuleCreate, AlertRuleUpdate])
@pytest.mark.parametrize("threshold", [1, "1", 2.0, 9007199254740993])
def test_alert_models_accept_positive_integer_similar_manager_counts(model, threshold):
    fields = {"condition_json": {"similar_manager_count_gte": threshold}}
    if model is AlertRuleCreate:
        fields.update(name="Similar managers", event_type="crowded_trade_change")
    assert model(**fields).condition_json == {"similar_manager_count_gte": threshold}
