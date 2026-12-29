"""Issue #2086 gate: dev-tool sync [tool.uv] age limit vs Python 3.14 review recovery.

Acceptance:

- ``python -m pytest -q tests/ -m "not nightly"`` (matches ``pr-00-gate.yml``)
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

# Subprocess full-suite gates must not re-collect themselves (infinite recursion).
_ISSUE_2086_FULL_SUITE_SUBPROCESS_K = (
    "not issue_2086_acceptance_issue_suite_command_exits_zero and "
    "not issue_2086_additional_pr_tasks_checklist_gate_bundle_exits_zero"
)


def _acceptance_issue_suite_subprocess_argv() -> list[str]:
    """Arguments matching Gate ``pytest_markers: not nightly`` without recursive meta-tests."""
    return ["-q", "tests/", "-m", "not nightly", "-k", _ISSUE_2086_FULL_SUITE_SUBPROCESS_K]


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
            "not nightly",
        ]
    )


def test_issue_2086_review_recovery_archive_bindings_exits_zero():
    """Live tree must satisfy the archived review-recovery manifest (includes pyproject.toml)."""
    _run_issue_2086_acceptance_pytest(
        [
            "-q",
            ISSUE_2086_REVIEW_RECOVERY_TARGET,
            "-m",
            "not nightly",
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
            "not nightly",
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
            "not nightly",
        ]
    )


def test_issue_2086_acceptance_issue_suite_command_exits_zero():
    """Mirror acceptance: ``python3 -m pytest -q tests/`` under the Gate ``not nightly`` selector."""
    _run_issue_2086_acceptance_pytest(_acceptance_issue_suite_subprocess_argv())


def test_issue_2086_acceptance_named_gate_criterion_exits_zero():
    """Acceptance: named uv gate and review-recovery archive pass with sync PR #2084 settings."""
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


def test_issue_2086_acceptance_deliberate_break_revert_criterion_exits_zero():
    """Acceptance: deliberate-break subprocess fails review recovery; restored strip passes named gate."""
    _run_issue_2086_acceptance_pytest(
        [
            "-q",
            f"tests/test_dashboard_read_failure_evidence.py::{ISSUE_2086_DELIBERATE_BREAK_UV_STRIP_TEST}",
            "-m",
            "not nightly",
        ]
    )
    target = (
        "tests/test_dashboard_read_failure_evidence.py::" f"{ISSUE_2086_NAMED_UV_AGE_LIMIT_TEST}"
    )
    archive_out = _run_pytest_expect_failure(
        [
            "-q",
            ISSUE_2086_REVIEW_RECOVERY_TARGET,
            "-p",
            "tests._issue_2086_uv_strip_pytest_plugin",
            "-m",
            "not nightly",
            "--tb",
            "line",
        ]
    )
    assert "test_dashboard_review_recovery_archive_and_six_current_inputs" in archive_out
    named_out = _run_pytest_expect_failure(
        [
            "-q",
            target,
            "-p",
            "tests._issue_2086_uv_strip_pytest_plugin",
            "-m",
            "not nightly",
            "--tb",
            "line",
        ]
    )
    assert ISSUE_2086_NAMED_UV_AGE_LIMIT_TEST in named_out
    _run_issue_2086_acceptance_pytest(["-q", target, "-m", "not nightly"])


def test_issue_2086_additional_pr_tasks_checklist_gate_bundle_exits_zero():
    """Subprocess gate for every *Additional PR tasks* checklist item on issue #2086."""
    _run_issue_2086_acceptance_pytest(
        [
            "-q",
            "tests/test_issue_2086_gate.py",
            "tests/test_issue_2086_additional_pr_tasks.py",
            "-k",
            "recorded_acceptance_callables_exist or "
            "named_uv_age_limit_gate or "
            "review_recovery_archive_bindings or "
            "deliberate_break_uv_strip_gate or "
            "subprocess_deliberate_break_fails_review_recovery or "
            "subprocess_restored_strip_passes or "
            "subprocess_deliberate_break_fails_review_recovery_archive or "
            "subprocess_restored_strip_passes_named_uv_age_limit or "
            "additional_pr_task_fix_uv_age_limit or "
            "additional_pr_task_gate_test_reproduces or "
            "acceptance_named_gate_criterion or "
            "acceptance_deliberate_break_revert_criterion",
            "-m",
            "not nightly",
        ]
    )


def test_issue_2086_subprocess_deliberate_break_fails_review_recovery_archive():
    """Subprocess deliberate break: archive review recovery must fail without uv stripping."""
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            "-q",
            ISSUE_2086_REVIEW_RECOVERY_TARGET,
            "-p",
            "tests._issue_2086_uv_strip_pytest_plugin",
            "-m",
            "not nightly",
            "--tb",
            "line",
        ],
        cwd=REPO_ROOT,
        env=os.environ.copy(),
        capture_output=True,
        text=True,
    )
    combined = result.stdout + result.stderr
    assert (
        result.returncode != 0
    ), f"expected failure without uv age-limit strip:\n{combined[-4000:]}"
    assert "test_dashboard_review_recovery_archive_and_six_current_inputs" in combined


def test_issue_2086_subprocess_restored_strip_passes_named_uv_age_limit_test():
    """After restoring uv stripping, the named sync-PR #2084 gate test passes."""
    target = (
        "tests/test_dashboard_read_failure_evidence.py::" f"{ISSUE_2086_NAMED_UV_AGE_LIMIT_TEST}"
    )
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            "-q",
            target,
            "-m",
            "not nightly",
        ],
        cwd=REPO_ROOT,
        env=os.environ.copy(),
        capture_output=True,
        text=True,
    )
    tail = (result.stdout + result.stderr)[-8000:]
    assert result.returncode == 0, f"expected pass with uv age-limit strip:\n{tail}"
