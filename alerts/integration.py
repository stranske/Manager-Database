"""Helpers that ETL flows can call to evaluate rules and dispatch alerts."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from typing import Any

from alerts.channels import NotificationChannel, build_configured_channels
from alerts.data_quality import DataQualityCheckResult, build_data_quality_alert_event
from alerts.db import insert_alert_history
from alerts.dispatch import AlertDispatcher
from alerts.engine import AlertEngine
from alerts.models import AlertEvent


def build_new_filing_event(
    *,
    filing_id: int | None,
    manager_id: int | None,
    filing_type: str | None = None,
    filed_date: str | None = None,
    payload: Mapping[str, Any] | None = None,
    occurred_at: datetime | None = None,
) -> AlertEvent:
    """Build the `new_filing` event that ETL ingestion should emit.

    Intended integration point for `etl/edgar_flow.py` after a filing is stored:

    ```python
    event = build_new_filing_event(
        filing_id=filing_id,
        manager_id=manager_id,
        filing_type=str(filing.get("form") or "13F-HR"),
        filed_date=filing.get("filed"),
    )
    alert_ids = evaluate_and_record_alerts(conn, event)
    ```
    """

    event_payload = dict(payload or {})
    normalized_type = (filing_type or event_payload.get("type") or "").strip()
    if not normalized_type:
        raise ValueError("filing_type is required for new_filing alerts.")

    event_payload.setdefault("type", normalized_type)
    if filing_id:
        event_payload.setdefault("filing_id", filing_id)
    if filed_date:
        event_payload.setdefault("filed_date", filed_date)

    return AlertEvent(
        event_type="new_filing",
        manager_id=manager_id,
        payload=event_payload,
        occurred_at=occurred_at or datetime.now(),
    )


def evaluate_and_record_alerts(conn: Any, event: AlertEvent) -> list[int]:
    """Evaluate one event and persist any matches to `alert_history`.

    This is the generic persistence hook for ETL flows. It intentionally records
    inbox matches only; it never claims an unattempted external delivery.
    Producers that notify external channels use fire_alerts_for_event after
    committing their domain writes.
    """

    fired = AlertEngine(conn).evaluate(event)
    return insert_alert_history(conn, fired)


def evaluate_and_record_new_filing_alerts(
    conn: Any,
    *,
    filing_id: int | None,
    manager_id: int | None,
    filing_type: str | None = None,
    filed_date: str | None = None,
    payload: Mapping[str, Any] | None = None,
    occurred_at: datetime | None = None,
) -> list[int]:
    """Convenience wrapper for the `new_filing` ETL integration point."""

    event = build_new_filing_event(
        filing_id=filing_id,
        manager_id=manager_id,
        filing_type=filing_type,
        filed_date=filed_date,
        payload=payload,
        occurred_at=occurred_at,
    )
    return evaluate_and_record_alerts(conn, event)


def evaluate_and_record_data_quality_alerts(
    conn: Any,
    results: list[DataQualityCheckResult],
    *,
    occurred_at: datetime | None = None,
) -> list[int]:
    """Persist alert matches for standing data-quality check failures."""
    event = build_data_quality_alert_event(results, occurred_at=occurred_at)
    if event is None:
        return []
    return evaluate_and_record_alerts(conn, event)


async def fire_alerts_for_event(
    conn: Any,
    event: AlertEvent,
    channels: dict[str, NotificationChannel] | None = None,
    *,
    observed_channels: Mapping[str, list[str]] | None = None,
    refresh_fence: Callable[[], None] | None = None,
) -> list[int]:
    """Evaluate one event and deliver matching alerts through configured channels."""
    if observed_channels == {}:
        return []
    fired = AlertEngine(conn, commit_schema=refresh_fence is None).evaluate(event)
    if observed_channels is not None:
        eligible = []
        for alert in fired:
            candidates = observed_channels.get(str(alert.rule.rule_id), ())
            matching_channels = [channel for channel in alert.channels if channel in candidates]
            if matching_channels:
                eligible.append(alert.model_copy(update={"channels": matching_channels}))
        fired = eligible
    if not fired:
        return []
    dispatcher = AlertDispatcher(
        conn, channels or build_configured_channels(), refresh_fence=refresh_fence
    )
    return await dispatcher.dispatch(fired)


def fire_alerts_for_event_sync(
    conn: Any,
    event: AlertEvent,
    channels: dict[str, NotificationChannel] | None = None,
) -> list[int]:
    """Synchronous wrapper for ETL paths that are not already async."""
    return asyncio.run(fire_alerts_for_event(conn, event, channels=channels))


def fire_data_quality_alerts(
    conn: Any,
    results: list[DataQualityCheckResult],
    *,
    occurred_at: datetime,
    channels: dict[str, NotificationChannel] | None = None,
) -> list[int]:
    """Deliver a persisted daily check snapshot using the ordinary alert outbox.

    Callers must replay the same results for a check date. The scheduled flow
    persists that snapshot before calling this function, including after crashes.
    """
    current = occurred_at.replace(tzinfo=UTC) if occurred_at.tzinfo is None else occurred_at
    check_day = current.astimezone(UTC).replace(hour=0, minute=0, second=0, microsecond=0)
    event = build_data_quality_alert_event(results, occurred_at=check_day)
    if event is None:
        return []
    return fire_alerts_for_event_sync(conn, event, channels=channels)
