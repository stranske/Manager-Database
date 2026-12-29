"""One test per *Additional PR tasks* checkbox on issue #2088."""

from __future__ import annotations

import copy
import json

from tests import test_dashboard_read_failure_evidence as evidence_tests
from tests.test_issue_2088_gate import (
    ISSUE_2088_DELIBERATE_BREAK_INPROCESS_TEST,
    ISSUE_2088_ORIGIN_MAIN_DETECTION,
    ISSUE_2088_POST_FIX_DETECTION,
    ISSUE_2088_RECORD_ORIGIN_MAIN_TEST,
    ISSUE_2088_RECORD_POST_FIX_TEST,
    ISSUE_2088_REGRESSION_TEST,
    ISSUE_2088_SUCCESSOR_JSON,
    _run_issue_2088_pytest,
)


def test_additional_pr_task_record_separate_archive_validator_and_sync_detection_on_main():
    """Record separately whether the archive validator and the sync check detect numpy=false on main."""
    assert callable(getattr(evidence_tests, ISSUE_2088_RECORD_ORIGIN_MAIN_TEST))
    assert callable(getattr(evidence_tests, ISSUE_2088_RECORD_POST_FIX_TEST))
    successor = json.loads(ISSUE_2088_SUCCESSOR_JSON.read_text(encoding="utf-8"))
    recorded = successor["unmanaged_numpy_false_on_origin_main"]
    assert recorded == ISSUE_2088_ORIGIN_MAIN_DETECTION
    assert successor["unmanaged_numpy_false_after_fix"] == ISSUE_2088_POST_FIX_DETECTION
    assert set(recorded) == {"archive_validator_detects", "sync_uv_age_limit_detects"}

    numpy_project = evidence_tests._dashboard_project_with_numpy_exempt()
    uv = numpy_project["tool"]["uv"]
    archived = evidence_tests._load_archived_validator_module()
    validator_detects = False
    try:
        archived.without_uv_age_limit(copy.deepcopy(numpy_project))
    except AssertionError:
        validator_detects = True
    sync_detects = evidence_tests._origin_main_sync_uv_age_limit_would_change(
        uv["exclude-newer"],
        uv["exclude-newer-package"],
        tuple(sorted(evidence_tests.UV_MANAGED_EXEMPT_PACKAGES)),
    )
    assert recorded["archive_validator_detects"] is validator_detects
    assert recorded["sync_uv_age_limit_detects"] is sync_detects

    _run_issue_2088_pytest(
        [
            "-q",
            f"tests/test_dashboard_read_failure_evidence.py::{ISSUE_2088_RECORD_ORIGIN_MAIN_TEST}",
            f"tests/test_dashboard_read_failure_evidence.py::{ISSUE_2088_RECORD_POST_FIX_TEST}",
        ]
    )


def test_additional_pr_task_regression_fails_before_fix_and_passes_after():
    """Verify the regression test fails before the fix and passes after it."""
    successor = json.loads(ISSUE_2088_SUCCESSOR_JSON.read_text(encoding="utf-8"))
    assert successor["unmanaged_numpy_false_on_origin_main"] == ISSUE_2088_ORIGIN_MAIN_DETECTION
    assert successor["unmanaged_numpy_false_after_fix"] == ISSUE_2088_POST_FIX_DETECTION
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
