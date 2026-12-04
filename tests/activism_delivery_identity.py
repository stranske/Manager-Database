"""Test helpers for activism alert delivery identity regressions."""

from __future__ import annotations

import hashlib

from alerts.db import serialize_json
from alerts.models import FiredAlert


def pre_1998_activism_delivery_event_key(fired: FiredAlert) -> str:
    """Mirrors pre-#1998 activism key behavior (``occurred_at`` included in the hash)."""

    event = fired.event
    identity: dict[str, object] = {
        "rule_id": fired.rule.rule_id,
        "type": event.event_type,
        "manager_id": event.manager_id,
    }
    if (
        event.event_type == "activism_event"
        and event.payload.get("filing_id") is not None
        and event.payload.get("event_type") is not None
    ):
        identity["filing_id"] = event.payload["filing_id"]
        identity["activism_event_type"] = event.payload["event_type"]
        identity["threshold_crossed"] = event.payload.get("threshold_crossed")
        identity["occurred_at"] = event.occurred_at.isoformat()
    else:
        identity["payload"] = event.payload
        identity["occurred_at"] = event.occurred_at.isoformat()
    return hashlib.sha256(serialize_json(identity).encode()).hexdigest()
