"""Issue #2086 gate: dev-tool sync [tool.uv] age limit vs Python 3.14 review recovery.

Acceptance:

- ``python3 -m pytest -q tests/`` (run outside pytest; matches issue acceptance)
- Named gate: ``tests/test_dashboard_read_failure_evidence.py::test_review_recovery_admits_only_the_uv_age_limit``
- Deliberate break: ``-p tests._issue_2086_uv_strip_pytest_plugin`` on the named gate node
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

from tests import test_dashboard_read_failure_evidence as dashboard_evidence_tests

REPO_ROOT = Path(__file__).resolve().parents[1]

ISSUE_2086_NAMED_UV_AGE_LIMIT_TEST = "test_review_recovery_admits_only_the_uv_age_limit"

ISSUE_2086_DELIBERATE_BREAK_UV_STRIP_TEST = (
    "test_deliberate_break_omitting_uv_age_limit_strip_breaks_review_recovery"
)

ISSUE_2086_NAMED_GATE_NODE = (
    "tests/test_dashboard_read_failure_evidence.py::" f"{ISSUE_2086_NAMED_UV_AGE_LIMIT_TEST}"
)

ISSUE_2086_REVIEW_RECOVERY_TARGET = (
    "tests/test_dashboard_read_failure_evidence.py::"
    "test_dashboard_review_recovery_archive_and_six_current_inputs"
)

ISSUE_2086_PYPROJECT_DRIFT_ASSERTION = "assert current == historical"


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


def _run_pytest_expect_failure(argv: list[str]) -> str:
    result = subprocess.run(
        [sys.executable, "-m", "pytest", *argv],
        cwd=REPO_ROOT,
        env=os.environ.copy(),
        capture_output=True,
        text=True,
    )
    combined = result.stdout + result.stderr
    assert result.returncode != 0, f"expected pytest failure:\n{combined[-4000:]}"
    return combined


def test_issue_2086_recorded_acceptance_callables_exist():
    """Stable names for the issue checklist and keepalive gate."""
    assert callable(getattr(dashboard_evidence_tests, ISSUE_2086_NAMED_UV_AGE_LIMIT_TEST))
    assert callable(getattr(dashboard_evidence_tests, ISSUE_2086_DELIBERATE_BREAK_UV_STRIP_TEST))


def test_issue_2086_named_uv_age_limit_gate_subprocess_exits_zero():
    """Named gate passes with live sync PR #2084 settings and archived manifest inputs."""
    _run_issue_2086_acceptance_pytest(["-q", ISSUE_2086_NAMED_GATE_NODE, "-m", "not nightly"])


def test_issue_2086_deliberate_break_uv_strip_unit_gate_exits_zero():
    """In-process deliberate break for uv age-limit stripping."""
    _run_issue_2086_acceptance_pytest(
        [
            "-q",
            f"tests/test_dashboard_read_failure_evidence.py::{ISSUE_2086_DELIBERATE_BREAK_UV_STRIP_TEST}",
            "-m",
            "not nightly",
        ]
    )


def test_issue_2086_review_recovery_archive_bindings_exits_zero():
    """Live tree must satisfy the archived review-recovery manifest (includes pyproject.toml)."""
    _run_issue_2086_acceptance_pytest(
        ["-q", ISSUE_2086_REVIEW_RECOVERY_TARGET, "-m", "not nightly"]
    )


def test_issue_2086_acceptance_deliberate_break_revert_criterion_exits_zero():
    """Deliberate-break subprocess fails pyproject drift on the named gate; restore passes."""
    named_out = _run_pytest_expect_failure(
        [
            ISSUE_2086_NAMED_GATE_NODE,
            "-p",
            "tests._issue_2086_uv_strip_pytest_plugin",
            "-m",
            "not nightly",
            "--tb",
            "short",
        ]
    )
    assert ISSUE_2086_NAMED_UV_AGE_LIMIT_TEST in named_out
    assert ISSUE_2086_PYPROJECT_DRIFT_ASSERTION in named_out
    _run_issue_2086_acceptance_pytest(["-q", ISSUE_2086_NAMED_GATE_NODE, "-m", "not nightly"])
