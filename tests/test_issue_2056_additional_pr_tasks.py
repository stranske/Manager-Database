"""One test per *Additional PR tasks* checkbox on issue #2056."""

from __future__ import annotations

import inspect

from adapters import edgar as edgar_adapter
from tests import test_daily_diff as daily_diff_tests
from tests import test_edgar as edgar_tests
from tests import test_edgar_flow as edgar_flow_tests
from tests.test_issue_2056_gate import (
    ISSUE_2056_DAILY_DIFF_AMENDMENT_TEST,
    ISSUE_2056_DELIBERATE_PERIOD_END_BREAK_TEST,
    ISSUE_2056_EDGAR_AMENDMENT_POSTGRES_TEST,
    ISSUE_2056_EDGAR_AMENDMENT_SQLITE_TEST,
    ISSUE_2056_FILED_DATE_PERIOD_FALLBACK_TEST,
    ISSUE_2056_IGNORE_MISSING_PERIOD_TEST,
    ISSUE_2056_INGEST_NULL_PERIOD_COALESCE_TESTS,
    ISSUE_2056_LIST_NEW_FILINGS_AMENDMENT_TEST,
    ISSUE_2056_MIXED_LEGACY_PERIOD_TEST,
    ISSUE_2056_PERIOD_END_PLUGIN,
    _run_issue_2056_acceptance_pytest,
)


def test_additional_pr_task_edgar_default_form_types_and_list_new_filings_metadata():
    assert "13F-HR/A" in edgar_adapter.DEFAULT_FORM_TYPES
    source = inspect.getsource(edgar_adapter.list_new_filings)
    assert "period_end" in source
    assert "reportDate" in source
    assert callable(getattr(edgar_tests, ISSUE_2056_LIST_NEW_FILINGS_AMENDMENT_TEST))
    _run_issue_2056_acceptance_pytest(
        [
            "-q",
            f"tests/test_edgar.py::{ISSUE_2056_LIST_NEW_FILINGS_AMENDMENT_TEST}",
            "-m",
            "not slow",
        ]
    )


def test_additional_pr_task_edgar_flow_upsert_period_end():
    import etl.edgar_flow as edgar_flow_module

    upsert_source = inspect.getsource(edgar_flow_module._upsert_filing_legacy)
    assert "period_end" in upsert_source
    fetch_source = inspect.getsource(edgar_flow_module.fetch_and_store.fn)
    assert "period_end" in fetch_source
    _run_issue_2056_acceptance_pytest(
        [
            "-q",
            f"tests/test_edgar_flow.py::{ISSUE_2056_EDGAR_AMENDMENT_SQLITE_TEST}",
            "-m",
            "not slow",
        ]
    )


def test_additional_pr_task_diff_holdings_null_period_skip():
    import diff_holdings as diff_holdings_module

    source = inspect.getsource(diff_holdings_module._select_authoritative_filings)
    assert "period_key is None" in source
    assert "filed_date" in source
    targets = [
        f"tests/test_diff_holdings.py::{ISSUE_2056_IGNORE_MISSING_PERIOD_TEST}",
        f"tests/test_diff_holdings.py::{ISSUE_2056_MIXED_LEGACY_PERIOD_TEST}",
        f"tests/test_diff_holdings.py::{ISSUE_2056_FILED_DATE_PERIOD_FALLBACK_TEST}",
    ]
    _run_issue_2056_acceptance_pytest(["-q", *targets, "-m", "not slow"])


def test_additional_pr_task_ingest_flow_coalesce_alignment():
    import etl.ingest_flow as ingest_flow_module

    source = inspect.getsource(ingest_flow_module._supersede_prior_period_holdings)
    assert "CASE WHEN period_end IS NULL THEN filed_date END" in source
    ingest_targets = [
        f"tests/test_ingest_flow.py::{name}"
        for name in ISSUE_2056_INGEST_NULL_PERIOD_COALESCE_TESTS
    ]
    _run_issue_2056_acceptance_pytest(["-q", *ingest_targets, "-m", "not slow"])


def test_additional_pr_task_edgar_flow_regression_submissions():
    _run_issue_2056_acceptance_pytest(
        [
            "-q",
            f"tests/test_edgar_flow.py::{ISSUE_2056_EDGAR_AMENDMENT_SQLITE_TEST}",
            "-m",
            "not slow",
        ]
    )


def test_additional_pr_task_daily_diff_amendment_knowledge():
    assert callable(getattr(daily_diff_tests, ISSUE_2056_DAILY_DIFF_AMENDMENT_TEST))
    _run_issue_2056_acceptance_pytest(
        [
            "-q",
            f"tests/test_daily_diff.py::{ISSUE_2056_DAILY_DIFF_AMENDMENT_TEST}",
            "-m",
            "not slow",
        ]
    )


def test_additional_pr_task_acceptance_pytest_edgar_flow_sqlite_and_postgres():
    """Mirror acceptance: amendment round-trip on SQLite and disposable PostgreSQL."""
    assert callable(getattr(edgar_flow_tests, ISSUE_2056_EDGAR_AMENDMENT_SQLITE_TEST))
    assert callable(getattr(edgar_flow_tests, ISSUE_2056_EDGAR_AMENDMENT_POSTGRES_TEST))
    targets = [
        f"tests/test_edgar_flow.py::{ISSUE_2056_EDGAR_AMENDMENT_SQLITE_TEST}",
        f"tests/test_edgar_flow.py::{ISSUE_2056_EDGAR_AMENDMENT_POSTGRES_TEST}",
    ]
    _run_issue_2056_acceptance_pytest(["-q", *targets, "-m", "not slow"])
    _run_issue_2056_acceptance_pytest(
        [
            "-q",
            "tests/test_edgar_flow.py",
            "-m",
            "not slow",
        ]
    )


def test_additional_pr_task_acceptance_pytest_daily_diff_alert_once():
    """Mirror: python -m pytest -q tests/test_daily_diff.py (amendment knowledge replay)."""
    assert callable(getattr(daily_diff_tests, ISSUE_2056_DAILY_DIFF_AMENDMENT_TEST))
    _run_issue_2056_acceptance_pytest(
        [
            "-q",
            f"tests/test_daily_diff.py::{ISSUE_2056_DAILY_DIFF_AMENDMENT_TEST}",
            "-m",
            "not slow",
        ]
    )
    _run_issue_2056_acceptance_pytest(
        [
            "-q",
            "tests/test_daily_diff.py",
            "-m",
            "not slow",
        ]
    )


def test_additional_pr_task_mixed_legacy_null_period_no_third_period():
    targets = [
        f"tests/test_diff_holdings.py::{ISSUE_2056_IGNORE_MISSING_PERIOD_TEST}",
        f"tests/test_diff_holdings.py::{ISSUE_2056_MIXED_LEGACY_PERIOD_TEST}",
    ]
    _run_issue_2056_acceptance_pytest(["-q", *targets, "-m", "not slow"])


def test_additional_pr_task_deliberate_period_end_break_then_restore_upsert():
    assert callable(getattr(edgar_flow_tests, ISSUE_2056_DELIBERATE_PERIOD_END_BREAK_TEST))
    _run_issue_2056_acceptance_pytest(
        [
            "-q",
            f"tests/test_edgar_flow.py::{ISSUE_2056_DELIBERATE_PERIOD_END_BREAK_TEST}",
            f"tests/test_edgar_flow.py::{ISSUE_2056_EDGAR_AMENDMENT_SQLITE_TEST}",
            "-m",
            "not slow",
        ]
    )
    import subprocess
    import sys
    from pathlib import Path

    repo_root = Path(__file__).resolve().parents[1]
    broken = subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            "-q",
            f"tests/test_edgar_flow.py::{ISSUE_2056_EDGAR_AMENDMENT_SQLITE_TEST}",
            "-p",
            ISSUE_2056_PERIOD_END_PLUGIN,
            "-m",
            "not slow",
            "--tb",
            "line",
        ],
        cwd=repo_root,
        capture_output=True,
        text=True,
    )
    combined = broken.stdout + broken.stderr
    assert broken.returncode != 0, f"expected deliberate-break failure:\n{combined[-4000:]}"
    assert (
        "Manager not found or has no filings" in combined or "SystemExit" in combined
    ), f"expected scheduled-path symptom in output:\n{combined[-4000:]}"
