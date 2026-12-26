"""Issue #2042 gate: diff filing authority vs shared instant visibility controls.

Acceptance (SQLite):

- ``python -m pytest -q tests/test_diff_holdings.py tests/test_bitemporal_holdings.py -m "not slow"``
- Time-visibility controls plus adjacent-microsecond diff regression (this module's selector test)
- Deliberate julianday in filing authority lookup must fail the named adjacent-microsecond test
"""

from __future__ import annotations

import inspect
import os
import subprocess
import sys
from pathlib import Path

import pytest

from tests import test_bitemporal_holdings as bitemporal_tests
from tests import test_diff_holdings as diff_holdings_tests

REPO_ROOT = Path(__file__).resolve().parents[1]

ISSUE_2042_ADJACENT_MICROSECOND_TEST = (
    "test_adjacent_microsecond_amendment_authority_governs_at_instant_only"
)

ISSUE_2042_ADJACENT_MICROSECOND_FILING_ID_TEST = (
    "test_adjacent_microsecond_authoritative_filing_id_flips_at_amendment_instant"
)

ISSUE_2042_DELIBERATE_JULIANDAY_BREAK_TEST = (
    "test_deliberate_break_julianday_filing_authority_breaks_adjacent_microsecond"
)

ISSUE_2042_TIME_VISIBILITY_CONTROLS = (
    "test_holdings_as_of_subsecond_knowledge_cutoff",
    "test_subsecond_microsecond_boundary_knowledge_inclusion_exclusion",
    "test_holdings_as_of_and_visibility_sql_agree_on_equivalent_instant_forms",
    "test_holdings_as_of_offset_timezone_knowledge_matches_visibility_sql",
    "test_holdings_as_of_superseded_at_subsecond_boundary",
)

ISSUE_2042_DIFF_REGRESSION_GUARDS = (
    "test_correction_removing_all_current_positions_keeps_filing_authority",
    "test_correction_exact_knowledge_boundary_includes_new_version",
)

ISSUE_2042_SUPERSESSION_AND_TIMEZONE_GUARDS = (
    "test_holdings_as_of_superseded_at_subsecond_boundary",
    "test_holdings_as_of_offset_timezone_knowledge_matches_visibility_sql",
)

ISSUE_2042_TIME_VISIBILITY_K_EXPRESSION = (
    "subsecond_knowledge_cutoff or subsecond_microsecond_boundary or "
    "equivalent_instant_forms or offset_timezone_knowledge_matches_visibility_sql or "
    "superseded_at_subsecond_boundary"
)


def _run_issue_2042_acceptance_pytest(extra_args: list[str]) -> None:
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


def test_issue_2042_recorded_acceptance_callables_exist():
    """Stable names for operators mirroring the issue checklist."""
    assert callable(getattr(diff_holdings_tests, ISSUE_2042_ADJACENT_MICROSECOND_TEST))
    assert callable(getattr(diff_holdings_tests, ISSUE_2042_ADJACENT_MICROSECOND_FILING_ID_TEST))
    for name in ISSUE_2042_TIME_VISIBILITY_CONTROLS:
        assert callable(getattr(bitemporal_tests, name))


def test_issue_2042_select_authoritative_filings_uses_instant_compare_not_julianday():
    """Filing eligibility must not regress to SQLite julianday rounding."""
    import diff_holdings as diff_holdings_module

    source = inspect.getsource(diff_holdings_module._select_authoritative_filings)
    assert "julianday" not in source.lower()
    assert "_instant_compare_sql" in source


def test_issue_2042_filing_eligibility_and_holdings_visibility_are_distinct():
    """Period authority uses knowledge EXISTS; row visibility stays in the shared selector."""
    import diff_holdings as diff_holdings_module

    authority_source = inspect.getsource(diff_holdings_module._select_authoritative_filings)
    assert "current_holdings_for_filing" not in authority_source
    assert "_instant_compare_sql" in authority_source

    fetch_source = inspect.getsource(diff_holdings_module._fetch_holdings_for_filing)
    assert "current_holdings_for_filing" in fetch_source


def test_issue_2042_time_visibility_controls_with_adjacent_microsecond_exits_zero():
    """Run bitemporal visibility controls alongside the targeted diff regression."""
    targets = [
        f"tests/test_diff_holdings.py::{ISSUE_2042_ADJACENT_MICROSECOND_FILING_ID_TEST}",
        f"tests/test_diff_holdings.py::{ISSUE_2042_ADJACENT_MICROSECOND_TEST}",
        *(
            f"tests/test_bitemporal_holdings.py::{name}"
            for name in ISSUE_2042_TIME_VISIBILITY_CONTROLS
        ),
    ]
    _run_issue_2042_acceptance_pytest(["-q", *targets, "-m", "not slow"])


def test_issue_2042_adjacent_microsecond_retains_supersession_and_timezone_guards():
    """Adjacent-microsecond authority plus existing supersession and timezone regressions."""
    targets = [
        f"tests/test_diff_holdings.py::{ISSUE_2042_ADJACENT_MICROSECOND_FILING_ID_TEST}",
        f"tests/test_diff_holdings.py::{ISSUE_2042_ADJACENT_MICROSECOND_TEST}",
        *(f"tests/test_diff_holdings.py::{name}" for name in ISSUE_2042_DIFF_REGRESSION_GUARDS),
        *(
            f"tests/test_bitemporal_holdings.py::{name}"
            for name in ISSUE_2042_SUPERSESSION_AND_TIMEZONE_GUARDS
        ),
    ]
    _run_issue_2042_acceptance_pytest(["-q", *targets, "-m", "not slow"])


def test_issue_2042_time_visibility_k_selector_with_adjacent_microsecond_exits_zero():
    """Mirror acceptance: ``-k`` selector on both modules includes the diff regression."""
    _run_issue_2042_acceptance_pytest(
        [
            "-q",
            "tests/test_diff_holdings.py",
            "tests/test_bitemporal_holdings.py",
            "-k",
            f"adjacent_microsecond_amendment_authority or {ISSUE_2042_TIME_VISIBILITY_K_EXPRESSION}",
            "-m",
            "not slow",
        ]
    )


def test_issue_2042_acceptance_issue_suite_command_exits_zero():
    """Mirror acceptance: full diff + bitemporal suites on SQLite."""
    _run_issue_2042_acceptance_pytest(
        [
            "-q",
            "tests/test_diff_holdings.py",
            "tests/test_bitemporal_holdings.py",
            "-m",
            "not slow",
        ]
    )


def test_issue_2042_acceptance_literal_checklist_pytest_command_exits_zero():
    """Mirror the issue checklist command verbatim (no ``-m`` filter)."""
    _run_issue_2042_acceptance_pytest(
        [
            "-q",
            "tests/test_diff_holdings.py",
            "tests/test_bitemporal_holdings.py",
        ]
    )


def test_issue_2042_additional_pr_tasks_checklist_gate_bundle_exits_zero():
    """Subprocess gate for every unchecked *Additional PR tasks* checklist item."""
    _run_issue_2042_acceptance_pytest(
        [
            "-q",
            "tests/test_issue_2042_gate.py",
            "-k",
            "recorded_acceptance_callables_exist or "
            "select_authoritative_filings_uses_instant_compare_not_julianday or "
            "filing_eligibility_and_holdings_visibility_are_distinct or "
            "time_visibility_controls_with_adjacent_microsecond or "
            "acceptance_literal_checklist_pytest_command or "
            "adjacent_microsecond_retains_supersession_and_timezone or "
            "deliberate_julianday_break_adjacent_microsecond_exits_zero or "
            "subprocess_julianday_plugin_fails_named_adjacent_microsecond or "
            "subprocess_restored_comparator_passes_named_adjacent_microsecond",
            "-m",
            "not slow",
        ]
    )


def test_issue_2042_deliberate_julianday_break_adjacent_microsecond_exits_zero():
    """Deliberate julianday in filing authority lookup must fail the guarded regression."""
    assert callable(getattr(diff_holdings_tests, ISSUE_2042_DELIBERATE_JULIANDAY_BREAK_TEST))
    _run_issue_2042_acceptance_pytest(
        [
            "-q",
            f"tests/test_diff_holdings.py::{ISSUE_2042_DELIBERATE_JULIANDAY_BREAK_TEST}",
            "-m",
            "not slow",
        ]
    )


def test_issue_2042_julianday_regresses_adjacent_microsecond_authority_test(monkeypatch):
    """Reintroduced julianday must fail the live adjacent-microsecond authority regression."""
    import diff_holdings as diff_holdings_module
    from adapters.base import get_placeholder

    def julianday_instant_compare_sql(conn, column, op, table_alias=None):
        col = f"{table_alias}.{column}" if table_alias else column
        marker = get_placeholder(conn)
        return f"julianday({col}) <= julianday({marker})", marker

    monkeypatch.setattr(diff_holdings_module, "_instant_compare_sql", julianday_instant_compare_sql)
    monkeypatch.setattr(
        diff_holdings_module,
        "_preceding_authoritative_filing_for_period",
        lambda *_args, **_kwargs: None,
    )
    with pytest.raises(AssertionError):
        diff_holdings_tests.test_adjacent_microsecond_amendment_authority_governs_at_instant_only()


def test_issue_2042_subprocess_julianday_plugin_fails_named_adjacent_microsecond_test():
    """Subprocess deliberate break: named adjacent-microsecond test fails under julianday."""
    target = f"tests/test_diff_holdings.py::{ISSUE_2042_ADJACENT_MICROSECOND_TEST}"
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            "-q",
            target,
            "-p",
            "tests._issue_2042_julianday_pytest_plugin",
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
    assert result.returncode != 0, f"expected failure under julianday plugin:\n{combined[-4000:]}"
    assert ISSUE_2042_ADJACENT_MICROSECOND_TEST in combined
    assert "delta_type" in combined and "EXIT" in combined


def test_issue_2042_subprocess_restored_comparator_passes_named_adjacent_microsecond_test():
    """After restoring the comparator, the named adjacent-microsecond test passes."""
    target = f"tests/test_diff_holdings.py::{ISSUE_2042_ADJACENT_MICROSECOND_TEST}"
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            "-q",
            target,
            "-m",
            "not slow",
        ],
        cwd=REPO_ROOT,
        env=os.environ.copy(),
        capture_output=True,
        text=True,
    )
    tail = (result.stdout + result.stderr)[-8000:]
    assert result.returncode == 0, f"expected pass with shared comparator:\n{tail}"
