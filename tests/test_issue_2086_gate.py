"""Issue #2086 gate: dev-tool sync [tool.uv] age limit vs Python 3.14 review recovery.

Acceptance:

- ``python -m pytest -q tests/ -m "not slow"`` (repository default)
- Named gate: ``tests/test_dashboard_read_failure_evidence.py::test_review_recovery_admits_only_the_uv_age_limit``
- Deliberate break: ``test_deliberate_break_omitting_uv_age_limit_strip_breaks_review_recovery``
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

from tests import test_dashboard_read_failure_evidence as dashboard_evidence_tests

REPO_ROOT = Path(__file__).resolve().parents[1]

ISSUE_2086_NAMED_UV_AGE_LIMIT_TEST = "test_review_recovery_admits_only_the_uv_age_limit"

ISSUE_2086_DELIBERATE_BREAK_UV_STRIP_TEST = (
    "test_deliberate_break_omitting_uv_age_limit_strip_breaks_review_recovery"
)

ISSUE_2086_REVIEW_RECOVERY_TARGET = (
    "tests/test_dashboard_read_failure_evidence.py::"
    "test_dashboard_review_recovery_archive_and_six_current_inputs"
)


def _run_issue_2086_acceptance_pytest(extra_args: list[str]) -> None:
    cmd = [sys.executable, "-m", "pytest", *extra_args]
    result = subprocess.run(
        cmd,
        cwd=REPO_ROOT,
        env=os.environ.copy(),
        capture_output=True,
        text=True,
    )
    tail = (result.stdout + result.stderr)[-12000:]
    assert result.returncode == 0, f"pytest failed (exit {result.returncode}):\n{tail}"


def test_issue_2086_recorded_acceptance_callables_exist():
    """Stable names for the issue checklist and keepalive gate."""
    assert callable(getattr(dashboard_evidence_tests, ISSUE_2086_NAMED_UV_AGE_LIMIT_TEST))
    assert callable(getattr(dashboard_evidence_tests, ISSUE_2086_DELIBERATE_BREAK_UV_STRIP_TEST))


def test_issue_2086_named_uv_age_limit_gate_exits_zero():
    """Sync PR #2084 [tool.uv] settings are the only admitted uv drift in review recovery."""
    _run_issue_2086_acceptance_pytest(
        [
            "-q",
            f"tests/test_dashboard_read_failure_evidence.py::{ISSUE_2086_NAMED_UV_AGE_LIMIT_TEST}",
            "-m",
            "not slow",
        ]
    )


def test_issue_2086_review_recovery_archive_bindings_exits_zero():
    """Live tree must satisfy the archived review-recovery manifest (includes pyproject.toml)."""
    _run_issue_2086_acceptance_pytest(
        [
            "-q",
            ISSUE_2086_REVIEW_RECOVERY_TARGET,
            "-m",
            "not slow",
        ]
    )


def test_issue_2086_deliberate_break_uv_strip_gate_exits_zero():
    """Deliberate break: skipping uv age-limit stripping must fail review recovery."""
    assert callable(getattr(dashboard_evidence_tests, ISSUE_2086_DELIBERATE_BREAK_UV_STRIP_TEST))
    _run_issue_2086_acceptance_pytest(
        [
            "-q",
            f"tests/test_dashboard_read_failure_evidence.py::{ISSUE_2086_DELIBERATE_BREAK_UV_STRIP_TEST}",
            "-m",
            "not slow",
        ]
    )


def test_issue_2086_subprocess_deliberate_break_fails_review_recovery(tmp_path, monkeypatch):
    """Reintroduced behaviour: treating [tool.uv] as drift fails validate_review_recovery."""
    manifest = dashboard_evidence_tests.json.loads(
        (dashboard_evidence_tests.EVIDENCE / "review-recovery-20261012/manifest.json").read_text()
    )
    dashboard_evidence_tests._copy_review_recovery_manifest_inputs(tmp_path, manifest)
    monkeypatch.setattr(
        dashboard_evidence_tests,
        "without_uv_age_limit",
        lambda project: project,
    )
    with pytest.raises(AssertionError):
        dashboard_evidence_tests.validate_review_recovery_current_inputs(tmp_path, manifest)


def test_issue_2086_subprocess_restored_strip_passes_review_recovery_archive():
    """After the fix, the archived review-recovery manifest validates on the live tree."""
    _run_issue_2086_acceptance_pytest(
        [
            "-q",
            ISSUE_2086_REVIEW_RECOVERY_TARGET,
            "-m",
            "not slow",
        ]
    )
