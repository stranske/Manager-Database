"""Issue #2088 gate: unmanaged ``numpy=false`` in ``exclude-newer-package``.

Acceptance:

- ``python -m pytest -q tests/test_dashboard_read_failure_evidence.py -k issue_2088 -m "not slow"``
- Deliberate-break: archived validator must make
  ``test_issue_2088_archive_validator_rejects_unmanaged_numpy_false`` fail (DID NOT RAISE).
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

from tests import test_dashboard_read_failure_evidence as evidence_tests

REPO_ROOT = Path(__file__).resolve().parents[1]

ISSUE_2088_REGRESSION_TEST = "test_issue_2088_archive_validator_rejects_unmanaged_numpy_false"
ISSUE_2088_RECORD_ORIGIN_MAIN_TEST = "test_issue_2088_records_separate_origin_main_numpy_detection"
ISSUE_2088_RECORD_POST_FIX_TEST = "test_issue_2088_records_separate_post_fix_numpy_detection"
ISSUE_2088_DELIBERATE_BREAK_INPROCESS_TEST = (
    "test_issue_2088_deliberate_break_regression_red_before_green_after"
)

ISSUE_2088_SUCCESSOR_JSON = REPO_ROOT / "docs/evidence/issue-2088/uv-exempt-package-successor.json"

ISSUE_2088_ORIGIN_MAIN_DETECTION = {
    "archive_validator_detects": False,
    "sync_uv_age_limit_detects": False,
}
ISSUE_2088_POST_FIX_DETECTION = {
    "archive_validator_detects": True,
    "sync_uv_age_limit_detects": True,
}

# One entry per *Additional PR tasks* checkbox in the #2088 PR body.
ISSUE_2088_ADDITIONAL_PR_TASK_TEST_IDS = (
    "test_additional_pr_task_record_separate_archive_validator_and_sync_detection_on_main",
    "test_additional_pr_task_regression_fails_before_fix_and_passes_after",
)


def _run_issue_2088_pytest(args: list[str]) -> subprocess.CompletedProcess[str]:
    cmd = [sys.executable, "-m", "pytest", *args, "-m", "not slow", "--tb", "line"]
    result = subprocess.run(
        cmd,
        cwd=REPO_ROOT,
        env=os.environ.copy(),
        capture_output=True,
        text=True,
    )
    combined = result.stdout + result.stderr
    assert result.returncode == 0, f"expected passing pytest:\n{combined[-4000:]}"
    return result


def assert_issue_2088_archived_validator_subprocess_fails_regression() -> None:
    """Archived validator plugin must fail the regression test with a deliberate-break shape."""
    target = f"tests/test_dashboard_read_failure_evidence.py::{ISSUE_2088_REGRESSION_TEST}"
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            target,
            "-p",
            "tests._issue_2088_archived_validator_pytest_plugin",
            "-m",
            "not slow",
            "--tb",
            "line",
        ],
        cwd=REPO_ROOT,
        env=os.environ.copy(),
        capture_output=True,
        text=True,
    )
    combined = result.stdout + result.stderr
    assert result.returncode == 1, f"expected pytest exit code 1:\n{combined[-4000:]}"
    assert ISSUE_2088_REGRESSION_TEST in combined
    assert "DID NOT RAISE" in combined
    assert "1 failed" in combined
    lowered = combined.lower()
    assert "error during collection" not in lowered
    assert "errors during collection" not in lowered
    assert "no tests ran" not in lowered


def test_issue_2088_recorded_detection_callables_exist():
    """Stable names for separate origin/main vs post-fix detection recording."""
    for name in (
        ISSUE_2088_RECORD_ORIGIN_MAIN_TEST,
        ISSUE_2088_RECORD_POST_FIX_TEST,
        ISSUE_2088_DELIBERATE_BREAK_INPROCESS_TEST,
        ISSUE_2088_REGRESSION_TEST,
    ):
        assert callable(getattr(evidence_tests, name))


def test_issue_2088_successor_metadata_records_separate_detection():
    """Successor JSON records archive-validator vs sync detection on main and after the fix."""
    successor = json.loads(ISSUE_2088_SUCCESSOR_JSON.read_text(encoding="utf-8"))
    on_main = successor["unmanaged_numpy_false_on_origin_main"]
    after_fix = successor["unmanaged_numpy_false_after_fix"]
    assert on_main == ISSUE_2088_ORIGIN_MAIN_DETECTION
    assert after_fix == ISSUE_2088_POST_FIX_DETECTION
    assert set(on_main) == {"archive_validator_detects", "sync_uv_age_limit_detects"}
    assert set(after_fix) == {"archive_validator_detects", "sync_uv_age_limit_detects"}


def test_issue_2088_subprocess_regression_passes_at_fixed_head():
    """Post-fix regression test rejects unmanaged numpy=false."""
    _run_issue_2088_pytest(
        [
            "-q",
            f"tests/test_dashboard_read_failure_evidence.py::{ISSUE_2088_REGRESSION_TEST}",
        ]
    )


def test_issue_2088_acceptance_issue_suite_command_exits_zero():
    """Mirror acceptance: ``python -m pytest -q tests/test_dashboard_read_failure_evidence.py -k issue_2088``."""
    _run_issue_2088_pytest(
        [
            "-q",
            "tests/test_dashboard_read_failure_evidence.py",
            "-k",
            "issue_2088",
        ]
    )


def test_issue_2088_acceptance_literal_additional_pr_tasks_pytest_command_exits_zero():
    """Mirror *Additional PR tasks* checklist: record separate detection on main and deliberate-break regression."""
    import tests.test_issue_2088_additional_pr_tasks as additional_pr_tasks

    for test_id in ISSUE_2088_ADDITIONAL_PR_TASK_TEST_IDS:
        assert callable(getattr(additional_pr_tasks, test_id))
    _run_issue_2088_pytest(
        [
            "-q",
            "tests/test_issue_2088_additional_pr_tasks.py",
        ]
    )


def test_issue_2088_subprocess_archived_validator_fails_regression_test():
    """Pre-#2088 archive validator must fail the regression test (red before green after)."""
    assert_issue_2088_archived_validator_subprocess_fails_regression()


def test_issue_2088_additional_pr_tasks_gate_bundle_exits_zero():
    """Subprocess gate for every *Additional PR tasks* checklist item on #2088."""
    _run_issue_2088_pytest(
        [
            "-q",
            "tests/test_issue_2088_additional_pr_tasks.py",
            "tests/test_issue_2088_gate.py",
            "-k",
            "recorded_detection_callables_exist or "
            "successor_metadata_records_separate_detection or "
            "subprocess_regression_passes_at_fixed_head or "
            "acceptance_issue_suite_command_exits_zero or "
            "acceptance_literal_additional_pr_tasks_pytest_command_exits_zero or "
            "subprocess_archived_validator_fails_regression_test or "
            "additional_pr_task_record_separate_archive_validator_and_sync_detection_on_main or "
            "additional_pr_task_regression_fails_before_fix_and_passes_after",
        ]
    )
