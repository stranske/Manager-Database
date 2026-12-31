from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

from alerts.db import _delivery_event_key
from alerts.models import AlertEvent, AlertRule, FiredAlert

REPO_ROOT = Path(__file__).resolve().parents[1]
REPORT = REPO_ROOT / "docs/reports/design-doc-behavioral-claims-audit.md"
DISPATCH_AUDIT = REPO_ROOT / "docs/reports/alert-dispatch-audit.md"
INVENTORY = REPO_ROOT / "docs/reports/alert-dispatch-inventory.json"


def test_design_doc_claims_audit_covers_current_behavioral_claims() -> None:
    content = REPORT.read_text(encoding="utf-8")

    required_claim_refs = [
        "Manager-Intel-Platform.md:7",
        "Manager-Intel-Platform.md:9",
        "Manager-Intel-Platform.md:110",
        "Manager-Intel-Platform.md:112",
        "README_bootstrap.md:69",
        "README_bootstrap.md:241",
        "docs/api_design_guidelines.md:11",
        "docs/api_rate_limiting.md:43",
    ]
    for claim_ref in required_claim_refs:
        assert claim_ref in content

    assert "implemented-and-verified" in content
    assert "unimplemented" in content
    assert "contradicted" in content
    assert "implemented-partial" not in content
    assert "#1150" in content
    assert "#1151" in content


def test_design_doc_claims_audit_records_known_resolved_drift() -> None:
    content = REPORT.read_text(encoding="utf-8")

    assert "Resolved by #1142" in content
    assert "Resolved by #1145" in content
    assert (
        "| `Manager-Intel-Platform.md:7` | Nightly ETL job hits official APIs,"
        " downloads new filings, parses metadata, extracts tables, and stores"
        " PDF/text. | unimplemented |"
    ) in content
    assert (
        "| `docs/api_design_guidelines.md:11` | Original drift: the guideline"
        " claimed all API endpoints were rate limited even though only chat"
        " write paths used the limiter. | contradicted |"
    ) in content


def test_design_doc_claims_audit_snapshot_row_records_workflow_and_gaps() -> None:
    content = REPORT.read_text(encoding="utf-8")

    assert "Manager-Intel-Platform.md:112" in content
    assert "**Implemented workflow:**" in content
    assert ".github/workflows/database-snapshot.yml" in content
    assert "**Tested restore-plan behavior:**" in content
    assert "scripts/db_snapshot_restore.py" in content
    assert "tests/test_db_snapshot_restore.py" in content
    assert "**Tested CI restore drill:**" in content
    assert "tests/test_restore_drill.py" in content
    assert "**Live verification still missing:**" in content
    assert "(1) live S3 restore" in content
    assert "(2) terraform reprovisioning" in content


def test_alert_dispatch_audit_snapshot_verification_matches_design_doc_disposition() -> None:
    """#2039 audit block must mirror the three-part snapshot disposition in the design-doc row."""
    design = REPORT.read_text(encoding="utf-8")
    audit = DISPATCH_AUDIT.read_text(encoding="utf-8")

    assert "F22-R2 and snapshot audit verification (2026-12-18, #2039)" in audit

    # Implemented workflow
    assert ".github/workflows/database-snapshot.yml" in design
    assert "**Implemented workflow:**" in audit
    assert ".github/workflows/database-snapshot.yml" in audit

    # Tested restore-plan behavior
    assert "scripts/db_snapshot_restore.py" in design
    assert "**Tested restore-plan behavior:**" in audit
    assert "scripts/db_snapshot_restore.py" in audit
    assert "tests/test_db_snapshot_restore.py" in design
    assert "tests/test_db_snapshot_restore.py" in audit

    # Live verification gaps (two capabilities)
    assert "**Live verification still missing:**" in design
    assert "(1) live S3 restore" in design
    assert "(2) terraform reprovisioning" in design
    assert "**Live verification still missing:**" in audit
    assert "(1) live S3 restore" in audit
    assert "(2) terraform reprovisioning" in audit


def test_alert_dispatch_audit_and_inventory_agree_on_conviction_replay_identity() -> None:
    audit = DISPATCH_AUDIT.read_text(encoding="utf-8")
    inventory = json.loads(INVENTORY.read_text(encoding="utf-8"))

    for event_type in ("crowded_trade_change", "contrarian_signal"):
        replay = inventory["events"][event_type]["replay"]
        assert "report_date" in replay
        assert "_delivery_event_key" in replay
        replay_lower = replay.lower()
        assert (
            "omit" in replay_lower
            or "without occurred_at" in replay_lower
            or "occurred_at" not in replay_lower
        )
        tests = inventory["events"][event_type]["tests"]
        assert (
            "tests/test_crowded_contrarian.py:test_conviction_dispatch_replay_reuses_delivery_claim"
            in tests
        )
        assert (
            "tests/test_crowded_contrarian.py:test_conviction_delivery_event_key_ignores_occurred_at"
            in tests
        )
        assert "alerts/db.py" in replay

    f22 = next(row for row in inventory["new_findings"] if row["id"] == "F22-R2")
    assert set(f22["events"]) == {"crowded_trade_change", "contrarian_signal"}
    scope_lower = f22["scope"].lower()
    assert "report_date" in scope_lower
    assert "omit" in scope_lower and "occurred_at" in scope_lower
    assert f22["disposition"] == "stable delivery identity implemented in #1916"
    assert "alerts/db.py:_delivery_event_key" in f22["evidence"]
    for test_ref in (
        "tests/test_crowded_contrarian.py:test_conviction_delivery_event_key_ignores_occurred_at",
        "tests/test_crowded_contrarian.py:test_conviction_dispatch_replay_reuses_delivery_claim",
    ):
        assert test_ref in f22["evidence"]

    assert "F22-R2" in audit
    assert "alerts/db.py:_delivery_event_key" in audit
    assert "test_conviction_dispatch_replay_reuses_delivery_claim" in audit
    assert "test_conviction_delivery_event_key_ignores_occurred_at" in audit
    assert "Original source review (issue #1791)" in audit
    assert "Current disposition (#1916)" in audit
    assert "stable `report_date`" in audit or "stable report_date" in audit
    assert "F22-R2 and snapshot audit verification (2026-12-18, #2039)" in audit
    assert (
        "python -m pytest -q tests/test_design_doc_claims_audit.py "
        "tests/test_db_snapshot_restore.py tests/test_crowded_contrarian.py" in audit
    )
    assert "test_conviction_delivery_event_key_documents_deliberate_break_regression" in audit

    crowded_replay = inventory["events"]["crowded_trade_change"]["replay"]
    contrarian_replay = inventory["events"]["contrarian_signal"]["replay"]
    assert crowded_replay == contrarian_replay
    assert "alerts/db.py:_delivery_event_key" in crowded_replay
    assert (
        inventory["events"]["crowded_trade_change"]["tests"]
        == inventory["events"]["contrarian_signal"]["tests"]
    )

    for event_type in ("crowded_trade_change", "contrarian_signal"):
        assert (
            f"| `{event_type}` | `etl/conviction_flow.py:dispatch_conviction_alerts` "
            "| connected; stable delivery identity |"
        ) in audit


def test_f22_r2_delivery_event_key_matches_inventory_stable_payload_claim() -> None:
    """Live _delivery_event_key must match F22-R2 inventory (payload + report_date, no occurred_at)."""
    anchor = datetime(2026, 1, 1, 9, 0, tzinfo=UTC)
    payload = {
        "cusip": "037833100",
        "report_date": "2024-05-01",
        "manager_count": 5,
    }
    morning = datetime(2026, 1, 1, 10, 0, tzinfo=UTC)
    evening = datetime(2026, 1, 1, 18, 0, tzinfo=UTC)

    for event_type in ("crowded_trade_change", "contrarian_signal"):
        rule = AlertRule(
            rule_id=1,
            name="conviction",
            description=None,
            event_type=event_type,
            condition_json={},
            channels=["email"],
            enabled=True,
            manager_id=None,
            created_by=None,
            created_at=anchor,
            updated_at=anchor,
        )
        morning_key = _delivery_event_key(
            FiredAlert(
                rule=rule,
                event=AlertEvent(
                    event_type=event_type,
                    payload=dict(payload),
                    occurred_at=morning,
                    manager_id=1,
                ),
                channels=["email"],
            )
        )
        evening_key = _delivery_event_key(
            FiredAlert(
                rule=rule,
                event=AlertEvent(
                    event_type=event_type,
                    payload=dict(payload),
                    occurred_at=evening,
                    manager_id=1,
                ),
                channels=["email"],
            )
        )
        assert morning_key == evening_key
