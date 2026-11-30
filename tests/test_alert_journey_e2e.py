"""MDB-8: API-created rules through producer events to inbox, count, and acknowledge."""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Any, cast

import httpx
import pytest

sys.path.append(str(Path(__file__).resolve().parents[1]))

from adapters.base import connect_db
from alerts.engine import AlertEngine
from alerts.integration import fire_alerts_for_event
from alerts.models import FiredAlert
from api.chat import app
from etl.daily_diff_flow import _large_delta_event_from_diff

MATCHING_RULE_NAME = "MDB8 Matching Delta"
HIGH_THRESHOLD_RULE_NAME = "MDB8 High Threshold"
MATCHING_THRESHOLD_USD = 50_000
HIGH_THRESHOLD_USD = 500_000
SEEDED_DELTA_VALUE_USD = 200_000
LOWERED_HIGH_THRESHOLD_USD = 100_000
SECOND_EVENT_VALUE_USD = 150_000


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


def _rule_payload(*, name: str, value_usd_gt: float) -> dict:
    return {
        "name": name,
        "event_type": "large_delta",
        "condition_json": {"delta_type": "buy", "value_usd_gt": value_usd_gt},
        "channels": ["streamlit"],
        "enabled": True,
        "manager_id": None,
    }


def _diff_row(*, cusip: str, value_curr: float, report_date: str) -> dict:
    return {
        "manager_id": 1,
        "report_date": report_date,
        "cusip": cusip,
        "name_of_issuer": "Probe Issuer",
        "delta_type": "INCREASE",
        "shares_prev": 0,
        "shares_curr": 10_000,
        "value_prev": 0,
        "value_curr": value_curr,
    }


def _history_rule_names(history: list[dict]) -> set[str]:
    return {str(row["rule_name"]) for row in history}


def _assert_only_matching_rule_in_history(history: list[dict]) -> None:
    names = _history_rule_names(history)
    assert HIGH_THRESHOLD_RULE_NAME not in names
    assert names == {MATCHING_RULE_NAME}


def _assert_first_event_journey_contract(fired_ids: list[int], history: list[dict]) -> None:
    """Invariants shared by the main journey test and the deliberate-break guard."""
    assert fired_ids == [1]
    assert len(history) == 1
    _assert_only_matching_rule_in_history(history)
    alert_id = int(history[0]["alert_id"])
    assert alert_id in fired_ids
    assert history[0]["acknowledged"] is False


def _assert_posted_large_delta_rule(response, *, name: str, value_usd_gt: float) -> int:
    assert response.status_code == 201
    body = response.json()
    assert body["name"] == name
    assert body["event_type"] == "large_delta"
    assert body["channels"] == ["streamlit"]
    assert body["enabled"] is True
    assert body["condition_json"] == {"delta_type": "buy", "value_usd_gt": value_usd_gt}
    return int(body["rule_id"])


async def _assert_inbox_statistics(
    *, unacknowledged: int, delivery_unknown: int = 0, delivery_skipped: int = 0
) -> None:
    count_response = await _request("GET", "/api/alerts/unacknowledged/count")
    assert count_response.status_code == 200
    assert count_response.json() == {"count": unacknowledged}
    delivery_counts = await _request("GET", "/api/alerts/delivery-outcomes/count")
    assert delivery_counts.status_code == 200
    assert delivery_counts.json() == {
        "unknown": delivery_unknown,
        "skipped": delivery_skipped,
    }


async def _assert_two_api_created_rules(matching_rule_id: int, high_rule_id: int) -> None:
    listed = await _request("GET", "/api/alerts/rules", params={"event_type": "large_delta"})
    assert listed.status_code == 200
    rules = listed.json()
    assert len(rules) == 2
    by_id = {int(rule["rule_id"]): rule for rule in rules}
    assert set(by_id) == {matching_rule_id, high_rule_id}
    assert by_id[matching_rule_id]["condition_json"]["value_usd_gt"] == MATCHING_THRESHOLD_USD
    assert by_id[high_rule_id]["condition_json"]["value_usd_gt"] == HIGH_THRESHOLD_USD
    assert MATCHING_THRESHOLD_USD < SEEDED_DELTA_VALUE_USD < HIGH_THRESHOLD_USD


async def _fire_large_delta_from_diff(db_path: Path, row: dict) -> list[int]:
    conn = connect_db(str(db_path))
    try:
        event = _large_delta_event_from_diff(row)
        return await fire_alerts_for_event(conn, event)
    finally:
        conn.close()


@pytest.mark.asyncio
async def test_mdb8_alert_journey_e2e(tmp_path, monkeypatch):
    db_path = tmp_path / "mdb8-alerts.db"
    monkeypatch.delenv("DB_URL", raising=False)
    monkeypatch.setenv("DB_PATH", str(db_path))

    match_create = await _request(
        "POST",
        "/api/alerts/rules",
        json=_rule_payload(name=MATCHING_RULE_NAME, value_usd_gt=MATCHING_THRESHOLD_USD),
    )
    matching_rule_id = _assert_posted_large_delta_rule(
        match_create, name=MATCHING_RULE_NAME, value_usd_gt=MATCHING_THRESHOLD_USD
    )

    high_create = await _request(
        "POST",
        "/api/alerts/rules",
        json=_rule_payload(name=HIGH_THRESHOLD_RULE_NAME, value_usd_gt=HIGH_THRESHOLD_USD),
    )
    high_rule_id = _assert_posted_large_delta_rule(
        high_create, name=HIGH_THRESHOLD_RULE_NAME, value_usd_gt=HIGH_THRESHOLD_USD
    )
    await _assert_two_api_created_rules(matching_rule_id, high_rule_id)

    row_one = _diff_row(
        cusip="037833100", value_curr=SEEDED_DELTA_VALUE_USD, report_date="2024-06-01"
    )
    fired_ids = await _fire_large_delta_from_diff(db_path, row_one)

    history_response = await _request(
        "GET",
        "/api/alerts/history",
        params={"event_type": "large_delta"},
    )
    assert history_response.status_code == 200
    history = history_response.json()
    _assert_first_event_journey_contract(fired_ids, history)
    alert_id = int(history[0]["alert_id"])

    await _assert_inbox_statistics(unacknowledged=1)

    ack_response = await _request(
        "POST",
        f"/api/alerts/history/{alert_id}/acknowledge",
        params={"by": "mdb8-e2e"},
    )
    assert ack_response.status_code == 200
    assert ack_response.json()["acknowledged"] is True

    await _assert_inbox_statistics(unacknowledged=0)

    history_after_ack = await _request(
        "GET",
        "/api/alerts/history",
        params={"event_type": "large_delta"},
    )
    assert history_after_ack.status_code == 200
    acked_rows = [row for row in history_after_ack.json() if int(row["alert_id"]) == alert_id]
    assert len(acked_rows) == 1
    assert acked_rows[0]["acknowledged"] is True

    update_response = await _request(
        "PUT",
        f"/api/alerts/rules/{high_rule_id}",
        json={
            "condition_json": {"delta_type": "buy", "value_usd_gt": 100_000},
        },
    )
    assert update_response.status_code == 200
    updated_rule = update_response.json()
    assert updated_rule["rule_id"] == high_rule_id
    assert updated_rule["condition_json"] == {
        "delta_type": "buy",
        "value_usd_gt": LOWERED_HIGH_THRESHOLD_USD,
    }

    persisted_rule = await _request("GET", f"/api/alerts/rules/{high_rule_id}")
    assert persisted_rule.status_code == 200
    assert persisted_rule.json()["condition_json"] == {
        "delta_type": "buy",
        "value_usd_gt": LOWERED_HIGH_THRESHOLD_USD,
    }

    row_two = _diff_row(
        cusip="594918104", value_curr=SECOND_EVENT_VALUE_USD, report_date="2024-06-02"
    )
    second_fired = await _fire_large_delta_from_diff(db_path, row_two)
    assert second_fired == [2, 3]

    unacked = await _request(
        "GET",
        "/api/alerts/history",
        params={"event_type": "large_delta", "acknowledged": False},
    )
    assert unacked.status_code == 200
    open_alerts = unacked.json()
    assert len(open_alerts) == 2
    open_names = _history_rule_names(open_alerts)
    assert HIGH_THRESHOLD_RULE_NAME in open_names
    assert MATCHING_RULE_NAME in open_names

    await _assert_inbox_statistics(unacknowledged=2)

    all_history = await _request("GET", "/api/alerts/history", params={"event_type": "large_delta"})
    history_rows = all_history.json()
    assert len(history_rows) == 3
    assert {matching_rule_id, high_rule_id} == {1, 2}
    high_rule_rows = [row for row in history_rows if row["rule_name"] == HIGH_THRESHOLD_RULE_NAME]
    assert len(high_rule_rows) == 1
    assert int(high_rule_rows[0]["alert_id"]) in second_fired


@pytest.mark.asyncio
async def test_deliberate_break_evaluate_without_condition_check_fails_invariant(
    tmp_path, monkeypatch
):
    """Skipping ``_evaluate_condition`` makes the non-matching rule fire (reverted in production)."""
    db_path = tmp_path / "mdb8-break.db"
    monkeypatch.delenv("DB_URL", raising=False)
    monkeypatch.setenv("DB_PATH", str(db_path))

    assert (
        await _request(
            "POST",
            "/api/alerts/rules",
            json=_rule_payload(name=MATCHING_RULE_NAME, value_usd_gt=50_000),
        )
    ).status_code == 201
    assert (
        await _request(
            "POST",
            "/api/alerts/rules",
            json=_rule_payload(name=HIGH_THRESHOLD_RULE_NAME, value_usd_gt=500_000),
        )
    ).status_code == 201

    row = _diff_row(cusip="037833100", value_curr=200_000, report_date="2024-06-01")
    event = _large_delta_event_from_diff(row)

    def broken_evaluate(self, alert_event):
        fired: list[FiredAlert] = []
        for rule in self._load_rules(alert_event.event_type):
            if rule.manager_id is not None and rule.manager_id != alert_event.manager_id:
                continue
            fired.append(FiredAlert(rule=rule, event=alert_event, channels=rule.channels))
        return fired

    monkeypatch.setattr(AlertEngine, "evaluate", broken_evaluate)

    conn = connect_db(str(db_path))
    try:
        fired_ids = await fire_alerts_for_event(conn, event)
    finally:
        conn.close()

    assert fired_ids == [1, 2]
    with pytest.raises(AssertionError):
        assert fired_ids == [1]

    history_response = await _request(
        "GET",
        "/api/alerts/history",
        params={"event_type": "large_delta"},
    )
    history = history_response.json()
    assert len(history) == 2
    assert _history_rule_names(history) == {MATCHING_RULE_NAME, HIGH_THRESHOLD_RULE_NAME}
    with pytest.raises(AssertionError):
        _assert_only_matching_rule_in_history(history)
    with pytest.raises(AssertionError):
        _assert_first_event_journey_contract(fired_ids, history)
    await _assert_inbox_statistics(unacknowledged=2, delivery_unknown=0, delivery_skipped=0)
    with pytest.raises(AssertionError):
        await _assert_inbox_statistics(unacknowledged=1)
