import asyncio
import sqlite3
import sys
from pathlib import Path
from typing import Any, cast

import httpx
import pytest

sys.path.append(str(Path(__file__).resolve().parents[1]))

from api.chat import app
from tests.route_helpers import route_paths


async def _request(method: str, path: str, **kwargs):
    await cast(Any, app.router).startup()
    try:
        transport = httpx.ASGITransport(app=cast(Any, app))
        async with httpx.AsyncClient(
            transport=transport, base_url="http://test", timeout=5.0
        ) as client:
            return await client.request(method, path, **kwargs)
    finally:
        await cast(Any, app.router).shutdown()


def test_alerts_router_is_registered():
    expected_paths = {
        "/api/alerts/rules",
        "/api/alerts/rules/{rule_id}",
        "/api/alerts/history",
        "/api/alerts/unacknowledged/count",
        "/api/alerts/delivery-outcomes/count",
        "/api/alerts/history/{alert_id}/acknowledge",
        "/api/alerts/history/acknowledge-all",
    }
    assert expected_paths.issubset(route_paths(app.routes))

    openapi = app.openapi()
    for path in expected_paths:
        path_item = openapi["paths"][path]
        assert any("Alerts" in operation.get("tags", []) for operation in path_item.values())


def _create_rule_payload(
    *,
    name: str = "Large Delta Rule",
    event_type: str = "large_delta",
    channels: list[str] | None = None,
    enabled: bool = True,
) -> dict:
    return {
        "name": name,
        "event_type": event_type,
        "condition_json": {"delta_type": "buy", "value_usd_gt": 100000},
        "channels": channels or ["email", "slack"],
        "enabled": enabled,
        "manager_id": None,
    }


@pytest.mark.parametrize(
    ("method", "path", "request_kwargs"),
    [
        ("POST", "/api/alerts/rules", {"json": _create_rule_payload()}),
        ("GET", "/api/alerts/rules", {}),
        ("GET", "/api/alerts/rules/1", {}),
        ("PUT", "/api/alerts/rules/1", {"json": {"enabled": False}}),
        ("DELETE", "/api/alerts/rules/1", {}),
        ("GET", "/api/alerts/history", {}),
        ("GET", "/api/alerts/unacknowledged/count", {}),
        ("GET", "/api/alerts/delivery-outcomes/count", {}),
        ("POST", "/api/alerts/history/1/acknowledge", {}),
        ("POST", "/api/alerts/history/acknowledge-all", {}),
    ],
)
def test_alert_endpoints_return_503_when_database_is_unavailable(
    monkeypatch, method, path, request_kwargs
):
    def _database_unavailable():
        raise sqlite3.OperationalError("database offline")

    monkeypatch.setattr("api.alerts.connect_db", _database_unavailable)

    response = asyncio.run(_request(method, path, **request_kwargs))

    assert response.status_code == 503
    assert response.json() == {"detail": "Database unavailable"}


def _seed_alert_history(db_path: Path) -> None:
    conn = sqlite3.connect(db_path)
    try:
        conn.execute(
            """INSERT INTO alert_rules(
                rule_id, name, event_type, condition_json, channels, enabled
            ) VALUES (?, ?, ?, ?, ?, ?)""",
            (2, "New Filing Rule", "new_filing", "{}", '["slack"]', 1),
        )
        conn.execute(
            """INSERT INTO alert_history(
                rule_id, event_type, payload_json, delivered_channels, acknowledged
            ) VALUES (?, ?, ?, ?, ?)""",
            (
                1,
                "large_delta",
                '{"symbol":"ABC","delta":150000}',
                '["email"]',
                0,
            ),
        )
        conn.execute(
            """INSERT INTO alert_history(
                rule_id, event_type, payload_json, delivered_channels, acknowledged
            ) VALUES (?, ?, ?, ?, ?)""",
            (
                1,
                "large_delta",
                '{"symbol":"XYZ","delta":250000}',
                '["slack"]',
                0,
            ),
        )
        conn.execute(
            """INSERT INTO alert_history(
                rule_id, event_type, payload_json, delivered_channels, acknowledged
            ) VALUES (?, ?, ?, ?, ?)""",
            (
                2,
                "new_filing",
                '{"symbol":"QRS"}',
                '["slack"]',
                1,
            ),
        )
        conn.commit()
    finally:
        conn.close()


def _seed_alert_for_rule(
    db_path: Path,
    *,
    rule_id: int,
    event_type: str = "large_delta",
    acknowledged: bool = False,
) -> None:
    conn = sqlite3.connect(db_path)
    try:
        conn.execute(
            """INSERT INTO alert_history(
                rule_id, event_type, payload_json, delivered_channels, acknowledged
            ) VALUES (?, ?, ?, ?, ?)""",
            (
                rule_id,
                event_type,
                '{"symbol":"ABC","delta":150000}',
                '["email"]',
                1 if acknowledged else 0,
            ),
        )
        conn.commit()
    finally:
        conn.close()


def test_alert_rule_crud_and_soft_delete(tmp_path, monkeypatch):
    db_path = tmp_path / "alerts.db"
    monkeypatch.setenv("DB_PATH", str(db_path))

    create_response = asyncio.run(
        _request("POST", "/api/alerts/rules", json=_create_rule_payload())
    )
    assert create_response.status_code == 201
    created = create_response.json()
    rule_id = created["rule_id"]
    assert created["enabled"] is True
    assert created["event_type"] == "large_delta"

    get_response = asyncio.run(_request("GET", f"/api/alerts/rules/{rule_id}"))
    assert get_response.status_code == 200
    assert get_response.json()["name"] == "Large Delta Rule"

    update_response = asyncio.run(
        _request(
            "PUT",
            f"/api/alerts/rules/{rule_id}",
            json={
                "name": "Updated Rule",
                "channels": ["slack"],
                "enabled": False,
                "condition_json": {"delta_type": "sell", "value_usd_gt": 500000},
            },
        )
    )
    assert update_response.status_code == 200
    updated = update_response.json()
    assert updated["name"] == "Updated Rule"
    assert updated["channels"] == ["slack"]
    assert updated["enabled"] is False

    delete_response = asyncio.run(_request("DELETE", f"/api/alerts/rules/{rule_id}"))
    assert delete_response.status_code == 200
    assert delete_response.json() == {"rule_id": rule_id, "enabled": False}

    post_delete = asyncio.run(_request("GET", f"/api/alerts/rules/{rule_id}"))
    assert post_delete.status_code == 200
    assert post_delete.json()["enabled"] is False


def test_alert_rule_create_rejects_non_finite_numeric_condition(tmp_path, monkeypatch):
    db_path = tmp_path / "alerts.db"
    monkeypatch.setenv("DB_PATH", str(db_path))

    payload = _create_rule_payload()
    payload["condition_json"] = {"value_usd_gt": "nan"}

    response = asyncio.run(_request("POST", "/api/alerts/rules", json=payload))

    assert response.status_code == 400
    assert "Invalid numeric alert condition" in response.text


def test_alert_rule_create_rejects_invalid_news_count_gt(tmp_path, monkeypatch):
    monkeypatch.setenv("DB_PATH", str(tmp_path / "alerts.db"))
    payload = _create_rule_payload(event_type="news_spike")
    payload["condition_json"] = {"news_count_gt": "nan"}

    response = asyncio.run(_request("POST", "/api/alerts/rules", json=payload))

    assert response.status_code == 400
    assert "Invalid numeric alert condition" in response.text


@pytest.mark.parametrize("key", ["news_count_gt", "manager_count_gte"])
@pytest.mark.parametrize(
    "invalid", ["nan", "inf", "-inf", "1.5", "1.0", "no-count", "", 1.5, 0, -1, True, None, [], {}]
)
def test_alert_rule_rejects_invalid_count_on_create_and_update(tmp_path, monkeypatch, key, invalid):
    monkeypatch.setenv("DB_PATH", str(tmp_path / "alerts.db"))
    payload = _create_rule_payload()
    payload["condition_json"] = {key: invalid}
    rejected = asyncio.run(_request("POST", "/api/alerts/rules", json=payload))
    assert rejected.status_code == 400
    assert f"Invalid numeric alert condition for {key}" in rejected.text
    assert asyncio.run(_request("GET", "/api/alerts/rules")).json() == []

    payload["condition_json"] = {key: 2}
    created = asyncio.run(_request("POST", "/api/alerts/rules", json=payload))
    assert created.status_code == 201
    path = f"/api/alerts/rules/{created.json()['rule_id']}"
    rejected = asyncio.run(_request("PUT", path, json={"condition_json": {key: invalid}}))
    assert rejected.status_code == 400
    assert f"Invalid numeric alert condition for {key}" in rejected.text
    assert asyncio.run(_request("GET", path)).json()["condition_json"] == {key: 2}


@pytest.mark.parametrize("key", ["news_count_gt", "manager_count_gte"])
@pytest.mark.parametrize("value", [1, "2", 3.0, 9007199254740993])
def test_alert_rule_accepts_integer_count_on_create_and_update(tmp_path, monkeypatch, key, value):
    monkeypatch.setenv("DB_PATH", str(tmp_path / "alerts.db"))
    payload = _create_rule_payload()
    payload["condition_json"] = {key: value}
    created = asyncio.run(_request("POST", "/api/alerts/rules", json=payload))
    assert created.status_code == 201
    assert created.json()["condition_json"] == {key: value}
    path = f"/api/alerts/rules/{created.json()['rule_id']}"
    updated = asyncio.run(_request("PUT", path, json={"condition_json": {key: value}}))
    assert updated.status_code == 200
    assert asyncio.run(_request("GET", path)).json()["condition_json"] == {key: value}


def test_alert_rule_update_rejects_out_of_range_numeric_condition(tmp_path, monkeypatch):
    db_path = tmp_path / "alerts.db"
    monkeypatch.setenv("DB_PATH", str(db_path))

    create_response = asyncio.run(
        _request("POST", "/api/alerts/rules", json=_create_rule_payload())
    )
    assert create_response.status_code == 201
    rule_id = create_response.json()["rule_id"]

    response = asyncio.run(
        _request(
            "PUT",
            f"/api/alerts/rules/{rule_id}",
            json={"condition_json": {"min_ownership_pct": 101}},
        )
    )

    assert response.status_code == 400
    assert "Invalid numeric alert condition" in response.text


def test_alert_rule_soft_delete_preserves_history(tmp_path, monkeypatch):
    db_path = tmp_path / "alerts.db"
    monkeypatch.setenv("DB_PATH", str(db_path))

    create_response = asyncio.run(
        _request(
            "POST",
            "/api/alerts/rules",
            json=_create_rule_payload(name="Preserve History Rule"),
        )
    )
    assert create_response.status_code == 201
    created_rule = create_response.json()
    rule_id = created_rule["rule_id"]

    _seed_alert_for_rule(
        db_path,
        rule_id=rule_id,
    )

    delete_response = asyncio.run(_request("DELETE", f"/api/alerts/rules/{rule_id}"))
    assert delete_response.status_code == 200
    assert delete_response.json() == {"rule_id": rule_id, "enabled": False}

    history_response = asyncio.run(
        _request("GET", "/api/alerts/history", params={"event_type": "large_delta", "limit": 10})
    )
    assert history_response.status_code == 200
    history = history_response.json()
    assert len(history) == 1
    assert history[0]["rule_name"] == "Preserve History Rule"
    assert history[0]["event_type"] == "large_delta"
    assert history[0]["acknowledged"] is False


def test_alert_rule_soft_delete_keeps_rule_row_and_history_rows(tmp_path, monkeypatch):
    db_path = tmp_path / "alerts.db"
    monkeypatch.setenv("DB_PATH", str(db_path))

    create_response = asyncio.run(
        _request(
            "POST",
            "/api/alerts/rules",
            json=_create_rule_payload(name="Soft Delete DB Integrity Rule"),
        )
    )
    assert create_response.status_code == 201
    created_rule = create_response.json()
    rule_id = created_rule["rule_id"]

    _seed_alert_for_rule(
        db_path,
        rule_id=rule_id,
        acknowledged=False,
    )
    _seed_alert_for_rule(
        db_path,
        rule_id=rule_id,
        acknowledged=True,
    )

    delete_response = asyncio.run(_request("DELETE", f"/api/alerts/rules/{rule_id}"))
    assert delete_response.status_code == 200

    conn = sqlite3.connect(db_path)
    try:
        rule_row = conn.execute(
            "SELECT rule_id, enabled FROM alert_rules WHERE rule_id = ?",
            (rule_id,),
        ).fetchone()
        assert rule_row == (rule_id, 0)

        history_count = conn.execute(
            "SELECT COUNT(*) FROM alert_history WHERE rule_id = ?",
            (rule_id,),
        ).fetchone()
        assert history_count is not None
        assert history_count[0] == 2
    finally:
        conn.close()


def test_alert_rule_list_filters(tmp_path, monkeypatch):
    db_path = tmp_path / "alerts.db"
    monkeypatch.setenv("DB_PATH", str(db_path))

    response_one = asyncio.run(
        _request(
            "POST",
            "/api/alerts/rules",
            json=_create_rule_payload(name="Delta", event_type="large_delta", enabled=True),
        )
    )
    response_two = asyncio.run(
        _request(
            "POST",
            "/api/alerts/rules",
            json=_create_rule_payload(name="Filing", event_type="new_filing", enabled=False),
        )
    )
    assert response_one.status_code == 201
    assert response_two.status_code == 201

    by_event = asyncio.run(
        _request("GET", "/api/alerts/rules", params={"event_type": "large_delta"})
    )
    assert by_event.status_code == 200
    payload = by_event.json()
    assert len(payload) == 1
    assert payload[0]["name"] == "Delta"

    by_enabled = asyncio.run(_request("GET", "/api/alerts/rules", params={"enabled": True}))
    assert by_enabled.status_code == 200
    enabled_rules = by_enabled.json()
    assert len(enabled_rules) == 1
    assert enabled_rules[0]["enabled"] is True


def test_alert_rule_accepts_activism_event_type(tmp_path, monkeypatch):
    db_path = tmp_path / "alerts.db"
    monkeypatch.setenv("DB_PATH", str(db_path))

    response = asyncio.run(
        _request(
            "POST",
            "/api/alerts/rules",
            json=_create_rule_payload(
                name="Activism Rule",
                event_type="activism_event",
                channels=["streamlit"],
            ),
        )
    )

    assert response.status_code == 201
    payload = response.json()
    assert payload["event_type"] == "activism_event"
    assert payload["channels"] == ["streamlit"]


def test_alert_validation_invalid_event_type_rejected(tmp_path, monkeypatch):
    db_path = tmp_path / "alerts.db"
    monkeypatch.setenv("DB_PATH", str(db_path))

    response = asyncio.run(
        _request(
            "POST",
            "/api/alerts/rules",
            json=_create_rule_payload(event_type="bad_event"),
        )
    )

    assert response.status_code == 400
    errors = response.json()["errors"]
    assert errors[0]["field"] == "event_type"


def test_alert_validation_invalid_channels_rejected(tmp_path, monkeypatch):
    db_path = tmp_path / "alerts.db"
    monkeypatch.setenv("DB_PATH", str(db_path))

    response = asyncio.run(
        _request(
            "POST",
            "/api/alerts/rules",
            json=_create_rule_payload(channels=["pagerduty"]),
        )
    )

    assert response.status_code == 400
    errors = response.json()["errors"]
    assert errors[0]["field"] == "channels"


def test_alert_acknowledge_and_count_flow(tmp_path, monkeypatch):
    db_path = tmp_path / "alerts.db"
    monkeypatch.setenv("DB_PATH", str(db_path))

    # Ensure alert tables exist by creating at least one rule.
    create_response = asyncio.run(
        _request("POST", "/api/alerts/rules", json=_create_rule_payload())
    )
    assert create_response.status_code == 201
    _seed_alert_history(db_path)

    initial_count = asyncio.run(_request("GET", "/api/alerts/unacknowledged/count"))
    assert initial_count.status_code == 200
    assert initial_count.json() == {"count": 2}

    alerts_response = asyncio.run(
        _request(
            "GET",
            "/api/alerts/history",
            params={"event_type": "large_delta", "acknowledged": False, "limit": 10},
        )
    )
    assert alerts_response.status_code == 200
    alerts = alerts_response.json()
    assert len(alerts) == 2

    alert_id = alerts[0]["alert_id"]
    acknowledge_one = asyncio.run(
        _request("POST", f"/api/alerts/history/{alert_id}/acknowledge", params={"by": "tester"})
    )
    assert acknowledge_one.status_code == 200
    assert acknowledge_one.json()["acknowledged"] is True

    after_single = asyncio.run(_request("GET", "/api/alerts/unacknowledged/count"))
    assert after_single.status_code == 200
    assert after_single.json() == {"count": 1}

    acknowledge_all = asyncio.run(
        _request("POST", "/api/alerts/history/acknowledge-all", params={"by": "tester"})
    )
    assert acknowledge_all.status_code == 200
    assert acknowledge_all.json() == {"acknowledged": 1}

    final_count = asyncio.run(_request("GET", "/api/alerts/unacknowledged/count"))
    assert final_count.status_code == 200
    assert final_count.json() == {"count": 0}


def test_history_reports_unknown_for_claim_without_outcome(tmp_path, monkeypatch):
    db_path = tmp_path / "alerts.db"
    monkeypatch.setenv("DB_PATH", str(db_path))
    create_response = asyncio.run(
        _request("POST", "/api/alerts/rules", json=_create_rule_payload())
    )
    assert create_response.status_code == 201
    _seed_alert_history(db_path)

    conn = sqlite3.connect(db_path)
    try:
        conn.execute("""CREATE TABLE IF NOT EXISTS alert_delivery_attempts (
            alert_id bigint NOT NULL, channel text NOT NULL,
            claimed_at timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP,
            PRIMARY KEY (alert_id, channel))""")
        # Alert 1: email delivered, slack claimed with no outcome (unknown).
        conn.executemany(
            "INSERT INTO alert_delivery_attempts(alert_id, channel) VALUES (?, ?)",
            [(1, "email"), (1, "slack"), (2, "slack"), (2, "email")],
        )
        # Alert 2: slack delivered, email skipped because SMTP was unconfigured.
        conn.execute(
            "UPDATE alert_history SET delivery_errors = ? WHERE alert_id = 2",
            ('{"email":"skipped: ALERT_EMAIL_FROM is not set"}',),
        )
        # Alert 3: slack delivered, email errored.
        conn.execute(
            "UPDATE alert_history SET delivery_errors = ? WHERE alert_id = 3",
            ('{"email":"SMTP timeout"}',),
        )
        conn.commit()
    finally:
        conn.close()

    response = asyncio.run(_request("GET", "/api/alerts/history"))
    assert response.status_code == 200
    outcomes = {alert["alert_id"]: alert["channel_outcomes"] for alert in response.json()}
    assert outcomes == {
        1: {"email": "delivered", "slack": "unknown"},
        2: {"email": "skipped", "slack": "delivered"},
        3: {"email": "error", "slack": "delivered"},
    }

    unknown = asyncio.run(_request("GET", "/api/alerts/history", params={"outcome": "unknown"}))
    assert [alert["alert_id"] for alert in unknown.json()] == [1]
    skipped = asyncio.run(
        _request("GET", "/api/alerts/history", params={"outcome": "skipped", "limit": 1})
    )
    assert [alert["alert_id"] for alert in skipped.json()] == [2]
    invalid = asyncio.run(_request("GET", "/api/alerts/history", params={"outcome": "lost"}))
    assert invalid.status_code == 400

    counts = asyncio.run(_request("GET", "/api/alerts/delivery-outcomes/count"))
    assert counts.status_code == 200
    assert counts.json() == {"unknown": 1, "skipped": 1}

    acknowledged = asyncio.run(_request("POST", "/api/alerts/history/1/acknowledge"))
    assert acknowledged.json()["channel_outcomes"] == {"email": "delivered", "slack": "unknown"}


@pytest.mark.asyncio
async def test_history_reports_error_for_failed_slack_delivery(tmp_path, monkeypatch):
    from datetime import UTC, datetime

    from alerts.channels import SlackChannel
    from alerts.db import ensure_alert_tables, fetch_rule_by_id, rule_from_row
    from alerts.dispatch import AlertDispatcher
    from alerts.models import AlertEvent, FiredAlert

    db_path = tmp_path / "alerts.db"
    monkeypatch.setenv("DB_PATH", str(db_path))

    create_response = await _request(
        "POST",
        "/api/alerts/rules",
        json=_create_rule_payload(event_type="new_filing", channels=["slack"]),
    )
    assert create_response.status_code == 201
    rule_id = create_response.json()["rule_id"]

    posts: list[httpx.Request] = []
    real_async_client = httpx.AsyncClient

    def transport_handler(request: httpx.Request) -> httpx.Response:
        posts.append(request)
        status_code = 503 if len(posts) == 1 else 200
        return httpx.Response(status_code, request=request)

    transport = httpx.MockTransport(transport_handler)

    conn = sqlite3.connect(db_path)
    try:
        conn.execute(
            "CREATE TABLE IF NOT EXISTS managers (manager_id INTEGER PRIMARY KEY, name TEXT NOT NULL)"
        )
        conn.execute("INSERT OR IGNORE INTO managers(manager_id, name) VALUES (1, 'Elliott')")
        ensure_alert_tables(conn)
        rule_row = fetch_rule_by_id(conn, rule_id)
        assert rule_row is not None
        rule = rule_from_row(rule_row)
        fired = FiredAlert(
            rule=rule,
            event=AlertEvent(
                event_type="new_filing",
                manager_id=1,
                occurred_at=datetime(2026, 1, 1, tzinfo=UTC),
                payload={"filing_id": 99, "type": "13F-HR"},
            ),
            channels=["slack"],
        )
        dispatcher = AlertDispatcher(
            conn,
            {
                "slack": SlackChannel(
                    webhook_url="https://hooks.slack.test/services/abc", min_interval_seconds=0.0
                )
            },
        )
        with monkeypatch.context() as mp:
            mp.setattr(
                "alerts.channels.httpx.AsyncClient",
                lambda *args, **kwargs: real_async_client(*args, transport=transport, **kwargs),
            )
            await dispatcher.dispatch_single(fired)
        assert len(posts) == 1
    finally:
        conn.close()

    response = await _request("GET", "/api/alerts/history", params={"event_type": "new_filing"})
    assert response.status_code == 200
    alerts = response.json()
    assert len(alerts) == 1
    assert alerts[0]["delivered_channels"] == []
    assert alerts[0]["channel_outcomes"] == {"slack": "error"}


@pytest.mark.parametrize("second_outcome", ["error", "skipped"])
@pytest.mark.parametrize("first_to_commit", ["email", "slack"])
def test_history_and_outcome_counts_after_interleaved_two_connection_dispatch(
    tmp_path, monkeypatch, second_outcome, first_to_commit
):
    from datetime import UTC, datetime

    from alerts.channels import DeliveryResult
    from alerts.db import ensure_alert_tables, fetch_rule_by_id, rule_from_row
    from alerts.models import AlertEvent, FiredAlert
    from tests.test_alert_channels import _run_interleaved_sqlite_dispatch

    db_path = tmp_path / f"interleaved-api-{second_outcome}-{first_to_commit}.db"
    monkeypatch.setenv("DB_PATH", str(db_path))

    create_response = asyncio.run(
        _request(
            "POST",
            "/api/alerts/rules",
            json=_create_rule_payload(event_type="new_filing", channels=["email", "slack"]),
        )
    )
    assert create_response.status_code == 201
    rule_id = create_response.json()["rule_id"]

    with sqlite3.connect(db_path) as setup:
        setup.execute(
            "CREATE TABLE IF NOT EXISTS managers (manager_id INTEGER PRIMARY KEY, name TEXT NOT NULL)"
        )
        setup.execute("INSERT OR IGNORE INTO managers(manager_id, name) VALUES (1, 'Elliott')")
        ensure_alert_tables(setup)
        rule_row = fetch_rule_by_id(setup, rule_id)
        assert rule_row is not None
        rule = rule_from_row(rule_row)

    def fired() -> FiredAlert:
        return FiredAlert(
            rule=rule,
            event=AlertEvent(
                event_type="new_filing",
                manager_id=1,
                occurred_at=datetime(2026, 1, 1, tzinfo=UTC),
                payload={"filing_id": 101, "type": "13F-HR"},
            ),
            channels=["email", "slack"],
        )

    slack_result = (
        DeliveryResult("slack", success=False, error_message="Slack timeout")
        if second_outcome == "error"
        else DeliveryResult("slack", success=True, skipped=True, error_message="webhook unset")
    )

    alert_id_email, alert_id_slack, sends, hook_fired = _run_interleaved_sqlite_dispatch(
        db_path,
        fired_factory=fired,
        email_result=DeliveryResult("email", success=True),
        slack_result=slack_result,
        first_to_commit=first_to_commit,
    )
    assert hook_fired is True
    assert alert_id_email == alert_id_slack
    assert sorted(sends) == ["email", "slack"]

    history_response = asyncio.run(
        _request("GET", "/api/alerts/history", params={"event_type": "new_filing"})
    )
    assert history_response.status_code == 200
    history = history_response.json()
    assert len(history) == 1
    assert history[0]["alert_id"] == alert_id_email
    assert history[0]["delivered_channels"] == ["email"]
    assert history[0]["channel_outcomes"] == {
        "email": "delivered",
        "slack": second_outcome,
    }

    unknown_response = asyncio.run(
        _request("GET", "/api/alerts/history", params={"outcome": "unknown"})
    )
    assert unknown_response.status_code == 200
    assert unknown_response.json() == []

    skipped_response = asyncio.run(
        _request("GET", "/api/alerts/history", params={"outcome": "skipped"})
    )
    assert skipped_response.status_code == 200
    expected_skipped_ids = [alert_id_email] if second_outcome == "skipped" else []
    assert [row["alert_id"] for row in skipped_response.json()] == expected_skipped_ids

    counts_response = asyncio.run(_request("GET", "/api/alerts/delivery-outcomes/count"))
    assert counts_response.status_code == 200
    assert counts_response.json() == {
        "unknown": 0,
        "skipped": 1 if second_outcome == "skipped" else 0,
    }


def test_acknowledge_all_respects_event_type_filter(tmp_path, monkeypatch):
    db_path = tmp_path / "alerts.db"
    monkeypatch.setenv("DB_PATH", str(db_path))
    assert (
        asyncio.run(_request("POST", "/api/alerts/rules", json=_create_rule_payload())).status_code
        == 201
    )
    _seed_alert_history(db_path)
    _seed_alert_for_rule(db_path, rule_id=2, event_type="new_filing")

    response = asyncio.run(
        _request(
            "POST",
            "/api/alerts/history/acknowledge-all",
            params={"by": "tester", "event_type": "large_delta"},
        )
    )
    assert response.status_code == 200
    assert response.json() == {"acknowledged": 2}
    remaining = asyncio.run(_request("GET", "/api/alerts/history", params={"acknowledged": False}))
    assert [row["event_type"] for row in remaining.json()] == ["new_filing"]


def test_acknowledge_all_respects_status_and_date_range(tmp_path, monkeypatch):
    db_path = tmp_path / "alerts.db"
    monkeypatch.setenv("DB_PATH", str(db_path))
    assert (
        asyncio.run(_request("POST", "/api/alerts/rules", json=_create_rule_payload())).status_code
        == 201
    )
    _seed_alert_history(db_path)
    with sqlite3.connect(db_path) as conn:
        conn.execute("UPDATE alert_history SET fired_at = '2026-03-01 12:00:00' WHERE alert_id = 1")
        conn.execute("UPDATE alert_history SET fired_at = '2026-03-03 12:00:00' WHERE alert_id = 2")

    filters = {
        "since": "2026-03-01T00:00:00",
        "until": "2026-03-02T00:00:00",
        "acknowledged": False,
    }
    visible = asyncio.run(_request("GET", "/api/alerts/history", params=filters))
    assert [row["alert_id"] for row in visible.json()] == [1]
    response = asyncio.run(
        _request("POST", "/api/alerts/history/acknowledge-all", params={"by": "tester", **filters})
    )
    assert response.status_code == 200
    assert response.json() == {"acknowledged": 1}
    remaining = asyncio.run(_request("GET", "/api/alerts/history", params={"acknowledged": False}))
    assert [row["alert_id"] for row in remaining.json()] == [2]
    already_acknowledged = asyncio.run(
        _request("POST", "/api/alerts/history/acknowledge-all", params={"acknowledged": True})
    )
    assert already_acknowledged.json() == {"acknowledged": 0}


def test_alert_history_invalid_event_type_rejected(tmp_path, monkeypatch):
    db_path = tmp_path / "alerts.db"
    monkeypatch.setenv("DB_PATH", str(db_path))

    response = asyncio.run(
        _request("GET", "/api/alerts/history", params={"event_type": "not_supported"})
    )
    assert response.status_code == 400
    assert "Unsupported event_type" in response.json()["detail"]


def test_alert_rule_id_path_validation_rejects_non_positive_ids(tmp_path, monkeypatch):
    db_path = tmp_path / "alerts.db"
    monkeypatch.setenv("DB_PATH", str(db_path))

    update_response = asyncio.run(_request("PUT", "/api/alerts/rules/0", json={"enabled": False}))
    assert update_response.status_code == 400
    assert update_response.json()["errors"][0]["field"] == "rule_id"

    delete_response = asyncio.run(_request("DELETE", "/api/alerts/rules/-7"))
    assert delete_response.status_code == 400
    assert delete_response.json()["errors"][0]["field"] == "rule_id"


def test_alert_acknowledge_validation_rejects_invalid_inputs(tmp_path, monkeypatch):
    db_path = tmp_path / "alerts.db"
    monkeypatch.setenv("DB_PATH", str(db_path))

    create_response = asyncio.run(
        _request("POST", "/api/alerts/rules", json=_create_rule_payload())
    )
    assert create_response.status_code == 201
    _seed_alert_history(db_path)

    invalid_id = asyncio.run(
        _request("POST", "/api/alerts/history/0/acknowledge", params={"by": "tester"})
    )
    assert invalid_id.status_code == 400
    assert invalid_id.json()["errors"][0]["field"] == "alert_id"

    alerts_response = asyncio.run(
        _request(
            "GET",
            "/api/alerts/history",
            params={"event_type": "large_delta", "acknowledged": False, "limit": 1},
        )
    )
    assert alerts_response.status_code == 200
    alert_id = alerts_response.json()[0]["alert_id"]

    blank_actor = asyncio.run(
        _request("POST", f"/api/alerts/history/{alert_id}/acknowledge", params={"by": "   "})
    )
    assert blank_actor.status_code == 400
    assert blank_actor.json()["detail"] == "Query parameter 'by' must not be empty"

    blank_bulk_actor = asyncio.run(
        _request("POST", "/api/alerts/history/acknowledge-all", params={"by": "  "})
    )
    assert blank_bulk_actor.status_code == 400
    assert blank_bulk_actor.json()["detail"] == "Query parameter 'by' must not be empty"
