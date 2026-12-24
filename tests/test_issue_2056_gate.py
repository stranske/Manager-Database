"""Issue #2056 gate: 13F amendment form/period through nightly EDGAR and diff path."""

from __future__ import annotations

import inspect
import os
import subprocess
import sys
from pathlib import Path

from adapters import edgar as edgar_adapter
from tests import test_daily_diff as daily_diff_tests
from tests import test_diff_holdings as diff_holdings_tests
from tests import test_edgar as edgar_tests
from tests import test_edgar_flow as edgar_flow_tests

REPO_ROOT = Path(__file__).resolve().parents[1]

ISSUE_2056_EDGAR_AMENDMENT_SQLITE_TEST = (
    "test_submissions_amendment_round_trip_without_preseeding_sqlite"
)
ISSUE_2056_EDGAR_AMENDMENT_POSTGRES_TEST = (
    "test_submissions_amendment_round_trip_without_preseeding_postgres"
)
ISSUE_2056_DAILY_DIFF_AMENDMENT_TEST = (
    "test_submissions_amendment_corrects_diff_after_knowledge_time_and_alerts_once"
)
ISSUE_2056_IGNORE_MISSING_PERIOD_TEST = (
    "test_fetch_latest_sets_ignores_missing_period_end_when_period_column_exists"
)
ISSUE_2056_MIXED_LEGACY_PERIOD_TEST = "test_mixed_legacy_null_period_filings_yield_no_third_period"
ISSUE_2056_FILED_DATE_PERIOD_FALLBACK_TEST = (
    "test_select_authoritative_filings_keys_by_filed_date_without_period_end_column"
)
ISSUE_2056_INGEST_NULL_PERIOD_COALESCE_TESTS = (
    "test_known_period_does_not_supersede_null_period_row_on_matching_filed_date",
    "test_missing_period_falls_back_to_filed_date_among_null_period_rows_only",
)
ISSUE_2056_DELIBERATE_PERIOD_END_BREAK_TEST = (
    "test_deliberate_break_omitting_period_end_upsert_raises_no_filings"
)
ISSUE_2056_LIST_NEW_FILINGS_AMENDMENT_TEST = (
    "test_list_new_filings_includes_amendments_with_report_period"
)

ISSUE_2056_PERIOD_END_PLUGIN = "tests._issue_2056_period_end_upsert_pytest_plugin"


def _run_issue_2056_acceptance_pytest(extra_args: list[str]) -> None:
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


def test_issue_2056_recorded_acceptance_callables_exist():
    """Stable names for operators mirroring the issue checklist."""
    assert callable(getattr(edgar_flow_tests, ISSUE_2056_EDGAR_AMENDMENT_SQLITE_TEST))
    assert callable(getattr(edgar_flow_tests, ISSUE_2056_EDGAR_AMENDMENT_POSTGRES_TEST))
    assert callable(getattr(daily_diff_tests, ISSUE_2056_DAILY_DIFF_AMENDMENT_TEST))
    assert callable(getattr(diff_holdings_tests, ISSUE_2056_IGNORE_MISSING_PERIOD_TEST))
    assert callable(getattr(diff_holdings_tests, ISSUE_2056_MIXED_LEGACY_PERIOD_TEST))
    assert callable(getattr(edgar_flow_tests, ISSUE_2056_DELIBERATE_PERIOD_END_BREAK_TEST))


def test_issue_2056_edgar_default_form_types_include_amendment():
    assert "13F-HR/A" in edgar_adapter.DEFAULT_FORM_TYPES


def test_issue_2056_edgar_flow_upsert_persists_period_end():
    import etl.edgar_flow as edgar_flow_module

    source = inspect.getsource(edgar_flow_module._upsert_filing_legacy)
    assert "period_end" in source
    assert "COALESCE" in source


def test_issue_2056_diff_holdings_skips_null_period_when_column_exists():
    import diff_holdings as diff_holdings_module

    source = inspect.getsource(diff_holdings_module._select_authoritative_filings)
    assert "period_key is None" in source
    assert "period_end" in source


def test_issue_2056_ingest_flow_aligns_null_period_coalesce():
    import etl.ingest_flow as ingest_flow_module

    source = inspect.getsource(ingest_flow_module._supersede_prior_period_holdings)
    assert "CASE WHEN period_end IS NULL THEN filed_date END" in source
    ingest_targets = [
        f"tests/test_ingest_flow.py::{name}"
        for name in ISSUE_2056_INGEST_NULL_PERIOD_COALESCE_TESTS
    ]
    _run_issue_2056_acceptance_pytest(["-q", *ingest_targets, "-m", "not slow"])


def test_issue_2056_acceptance_pytest_edgar_flow_amendment_round_trip():
    """Mirror: python -m pytest -q tests/test_edgar_flow.py (amendment regression)."""
    _run_issue_2056_acceptance_pytest(
        [
            "-q",
            f"tests/test_edgar_flow.py::{ISSUE_2056_EDGAR_AMENDMENT_SQLITE_TEST}",
            f"tests/test_edgar_flow.py::{ISSUE_2056_EDGAR_AMENDMENT_POSTGRES_TEST}",
            "-m",
            "not slow",
        ]
    )


def test_issue_2056_acceptance_pytest_daily_diff_amendment_knowledge():
    """Mirror: python -m pytest -q tests/test_daily_diff.py (amendment alert replay)."""
    _run_issue_2056_acceptance_pytest(
        [
            "-q",
            f"tests/test_daily_diff.py::{ISSUE_2056_DAILY_DIFF_AMENDMENT_TEST}",
            "-m",
            "not slow",
        ]
    )


def test_issue_2056_mixed_legacy_null_period_regression():
    targets = [
        f"tests/test_diff_holdings.py::{ISSUE_2056_IGNORE_MISSING_PERIOD_TEST}",
        f"tests/test_diff_holdings.py::{ISSUE_2056_MIXED_LEGACY_PERIOD_TEST}",
    ]
    _run_issue_2056_acceptance_pytest(["-q", *targets, "-m", "not slow"])


def test_issue_2056_deliberate_period_end_break_guard():
    assert callable(getattr(edgar_flow_tests, ISSUE_2056_DELIBERATE_PERIOD_END_BREAK_TEST))
    _run_issue_2056_acceptance_pytest(
        [
            "-q",
            f"tests/test_edgar_flow.py::{ISSUE_2056_DELIBERATE_PERIOD_END_BREAK_TEST}",
            "-m",
            "not slow",
        ]
    )


def test_issue_2056_subprocess_period_end_plugin_fails_sqlite_round_trip():
    target = f"tests/test_edgar_flow.py::{ISSUE_2056_EDGAR_AMENDMENT_SQLITE_TEST}"
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            "-q",
            target,
            "-p",
            ISSUE_2056_PERIOD_END_PLUGIN,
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
    assert result.returncode != 0, f"expected failure under period_end plugin:\n{combined[-4000:]}"
    assert "Manager not found or has no filings" in combined or "SystemExit" in combined


def test_issue_2056_subprocess_restored_upsert_passes_sqlite_round_trip():
    target = f"tests/test_edgar_flow.py::{ISSUE_2056_EDGAR_AMENDMENT_SQLITE_TEST}"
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
    assert result.returncode == 0, f"expected pass with period_end upsert:\n{tail}"


def test_issue_2056_list_new_filings_amendment_metadata():
    assert callable(getattr(edgar_tests, ISSUE_2056_LIST_NEW_FILINGS_AMENDMENT_TEST))
    _run_issue_2056_acceptance_pytest(
        [
            "-q",
            f"tests/test_edgar.py::{ISSUE_2056_LIST_NEW_FILINGS_AMENDMENT_TEST}",
            "-m",
            "not slow",
        ]
    )


def test_issue_2056_additional_pr_tasks_checklist_gate_bundle_exits_zero():
    """Subprocess gate for every *Additional PR tasks* checklist item."""
    _run_issue_2056_acceptance_pytest(
        [
            "-q",
            "tests/test_issue_2056_additional_pr_tasks.py",
            "-m",
            "not slow",
        ]
    )
