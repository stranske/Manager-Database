"""One test per *Additional PR tasks* checkbox on issue #2088."""

from __future__ import annotations

import json

from tests import test_dashboard_read_failure_evidence as evidence_tests
from tests.test_issue_2088_gate import (
    ISSUE_2088_DELIBERATE_BREAK_INPROCESS_TEST,
    ISSUE_2088_RECORD_ORIGIN_MAIN_TEST,
    ISSUE_2088_RECORD_POST_FIX_TEST,
    ISSUE_2088_REGRESSION_TEST,
    ISSUE_2088_SUCCESSOR_JSON,
    _run_issue_2088_pytest,
)

ORIGIN_MAIN_NUMPY_FALSE_DETECTION = {
    "archive_validator_detects": False,
    "sync_uv_age_limit_detects": False,
}


def test_additional_pr_task_record_separate_archive_validator_and_sync_detection_on_main():
    """Record separately whether the archive validator and the sync check detect numpy=false on main."""
    assert callable(getattr(evidence_tests, ISSUE_2088_RECORD_ORIGIN_MAIN_TEST))
    assert callable(getattr(evidence_tests, ISSUE_2088_RECORD_POST_FIX_TEST))
    recorded = json.loads(ISSUE_2088_SUCCESSOR_JSON.read_text(encoding="utf-8"))[
        "unmanaged_numpy_false_on_origin_main"
    ]
    assert recorded == ORIGIN_MAIN_NUMPY_FALSE_DETECTION
    assert set(recorded) == {"archive_validator_detects", "sync_uv_age_limit_detects"}
    _run_issue_2088_pytest(
        [
            "-q",
            f"tests/test_dashboard_read_failure_evidence.py::{ISSUE_2088_RECORD_ORIGIN_MAIN_TEST}",
            f"tests/test_dashboard_read_failure_evidence.py::{ISSUE_2088_RECORD_POST_FIX_TEST}",
        ]
    )


def test_additional_pr_task_regression_fails_before_fix_and_passes_after():
    """Verify the regression test fails before the fix and passes after it."""
    assert callable(getattr(evidence_tests, ISSUE_2088_DELIBERATE_BREAK_INPROCESS_TEST))
    _run_issue_2088_pytest(
        [
            "-q",
            f"tests/test_dashboard_read_failure_evidence.py::{ISSUE_2088_DELIBERATE_BREAK_INPROCESS_TEST}",
            f"tests/test_dashboard_read_failure_evidence.py::{ISSUE_2088_REGRESSION_TEST}",
        ]
    )
    archived = _run_issue_2088_pytest(
        [
            "-q",
            f"tests/test_dashboard_read_failure_evidence.py::{ISSUE_2088_REGRESSION_TEST}",
            "-p",
            "tests._issue_2088_archived_validator_pytest_plugin",
        ],
        expect_nonzero=True,
    )
    combined = archived.stdout + archived.stderr
    assert ISSUE_2088_REGRESSION_TEST in combined
    assert "DID NOT RAISE" in combined or "AssertionError" in combined
