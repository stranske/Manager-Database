"""One test per *Additional PR tasks* checkbox on issue #2086."""

from __future__ import annotations

import inspect
import tomllib
from pathlib import Path

from scripts import sync_dev_dependencies
from tests import test_dashboard_read_failure_evidence as dashboard_evidence_tests
from tests.test_issue_2086_gate import (
    ISSUE_2086_DELIBERATE_BREAK_UV_STRIP_TEST,
    ISSUE_2086_NAMED_UV_AGE_LIMIT_TEST,
    ISSUE_2086_REVIEW_RECOVERY_TARGET,
    _run_issue_2086_acceptance_pytest,
)

REPO_ROOT = Path(__file__).resolve().parents[1]


def test_additional_pr_task_fix_uv_age_limit_at_review_recovery_source():
    """Review recovery ignores only the managed [tool.uv] exclude-newer table from sync PR #2084."""
    normalize_source = inspect.getsource(dashboard_evidence_tests.normalized_dashboard_project)
    assert "without_uv_age_limit" in normalize_source
    raw = (REPO_ROOT / "pyproject.toml").read_bytes()
    uv = tomllib.loads(raw.decode())["tool"]["uv"]
    assert uv["exclude-newer"] == sync_dev_dependencies.UV_EXCLUDE_NEWER
    exempt = uv["exclude-newer-package"]
    assert all(exempt[name] is False for name in sync_dev_dependencies.UV_EXCLUDE_NEWER_EXEMPT)
    successor = dashboard_evidence_tests.json.loads(
        (REPO_ROOT / "docs/evidence/uv-age-limit-20261228/uv-age-limit-successor.json").read_text()
    )
    assert successor["source_pull_request"] == 2084
    dashboard_evidence_tests.normalized_dashboard_project(raw)


def test_additional_pr_task_gate_test_reproduces_and_passes_after_fix():
    """Named pytest gate reproduces sync drift without stripping and passes with the fix."""
    assert callable(getattr(dashboard_evidence_tests, ISSUE_2086_NAMED_UV_AGE_LIMIT_TEST))
    assert callable(getattr(dashboard_evidence_tests, ISSUE_2086_DELIBERATE_BREAK_UV_STRIP_TEST))
    _run_issue_2086_acceptance_pytest(
        [
            "-q",
            f"tests/test_dashboard_read_failure_evidence.py::{ISSUE_2086_NAMED_UV_AGE_LIMIT_TEST}",
            f"tests/test_dashboard_read_failure_evidence.py::{ISSUE_2086_DELIBERATE_BREAK_UV_STRIP_TEST}",
            ISSUE_2086_REVIEW_RECOVERY_TARGET,
            "-m",
            "not nightly",
        ]
    )


def test_additional_pr_task_deliberate_break_then_restore_uv_strip():
    """Deliberate break must fail review recovery; restored strip passes the named uv gate."""
    assert callable(getattr(dashboard_evidence_tests, ISSUE_2086_DELIBERATE_BREAK_UV_STRIP_TEST))
    _run_issue_2086_acceptance_pytest(
        [
            "-q",
            f"tests/test_dashboard_read_failure_evidence.py::{ISSUE_2086_DELIBERATE_BREAK_UV_STRIP_TEST}",
            f"tests/test_dashboard_read_failure_evidence.py::{ISSUE_2086_NAMED_UV_AGE_LIMIT_TEST}",
            "-m",
            "not nightly",
        ]
    )
