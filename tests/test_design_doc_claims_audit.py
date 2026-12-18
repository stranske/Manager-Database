from __future__ import annotations

import json
from pathlib import Path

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
    assert "**Live verification still missing:**" in content
    assert "terraform reprovisioning" in content
    assert "production snapshot upload" in content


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

    f22 = next(row for row in inventory["new_findings"] if row["id"] == "F22-R2")
    assert f22["disposition"] == "stable delivery identity implemented in #1916"
    assert "alerts/db.py:_delivery_event_key" in f22["evidence"]
    assert (
        "tests/test_crowded_contrarian.py:test_conviction_dispatch_replay_reuses_delivery_claim"
        in f22["evidence"]
    )

    assert "F22-R2" in audit
    assert "alerts/db.py:_delivery_event_key" in audit
    assert "test_conviction_dispatch_replay_reuses_delivery_claim" in audit
    assert "Original source review (issue #1791)" in audit
    assert "Current disposition (#1916)" in audit
