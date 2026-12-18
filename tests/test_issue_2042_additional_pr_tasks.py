"""One test per *Additional PR tasks* checkbox on issue #2042 (SQLite)."""

from __future__ import annotations

import diff_holdings as diff_holdings_module
import etl.point_in_time as point_in_time
from tests import test_bitemporal_holdings as bitemporal_tests
from tests import test_diff_holdings as diff_holdings_tests
from tests.adjacent_microsecond_fixture import (
    AAA_DELTA_AT_AMENDMENT_INSTANT,
    AAA_DELTA_JUST_BEFORE_AMENDMENT,
    AMENDMENT_INSTANT,
    JUST_BEFORE_AMENDMENT,
    open_adjacent_microsecond_amendment_conn,
)
from tests.test_issue_2042_gate import (
    ISSUE_2042_ADJACENT_MICROSECOND_FILING_ID_TEST,
    ISSUE_2042_ADJACENT_MICROSECOND_TEST,
    ISSUE_2042_DELIBERATE_JULIANDAY_BREAK_TEST,
    ISSUE_2042_DIFF_REGRESSION_GUARDS,
    ISSUE_2042_SUPERSESSION_AND_TIMEZONE_GUARDS,
    ISSUE_2042_TIME_VISIBILITY_CONTROLS,
    _run_issue_2042_acceptance_pytest,
)


def test_additional_pr_task_reuse_shared_comparison_for_authority_lookup():
    """Reuse the shared comparison in etl/point_in_time.py for the authority lookup in diff_holdings.py."""
    import inspect

    assert diff_holdings_module._instant_compare_sql is point_in_time._instant_compare_sql
    source = inspect.getsource(diff_holdings_module._select_authoritative_filings)
    assert "_instant_compare_sql" in source
    assert "julianday" not in source.lower()


def test_additional_pr_task_filing_eligibility_and_holdings_visibility_distinct():
    """Keep exact filing eligibility and subsequent holding row visibility as distinct checks in diff_holdings.py."""
    import inspect

    authority_source = inspect.getsource(diff_holdings_module._select_authoritative_filings)
    assert "current_holdings_for_filing" not in authority_source
    assert "_instant_compare_sql" in authority_source
    fetch_source = inspect.getsource(diff_holdings_module._fetch_holdings_for_filing)
    assert "current_holdings_for_filing" in fetch_source


def test_additional_pr_task_adjacent_microsecond_original_and_amendment_fixture():
    """Add an original and an amendment separated by one microsecond to tests/test_diff_holdings.py."""
    assert callable(getattr(diff_holdings_tests, ISSUE_2042_ADJACENT_MICROSECOND_TEST))
    assert callable(getattr(diff_holdings_tests, ISSUE_2042_ADJACENT_MICROSECOND_FILING_ID_TEST))
    conn = open_adjacent_microsecond_amendment_conn()
    before = diff_holdings_module._select_authoritative_filings(1, conn, JUST_BEFORE_AMENDMENT)
    at = diff_holdings_module._select_authoritative_filings(1, conn, AMENDMENT_INSTANT)
    conn.close()
    assert before[0][1] == 101
    assert at[0][1] == 102


def test_additional_pr_task_time_visibility_controls_with_diff_regression():
    """Run the existing time-visibility controls in tests/test_bitemporal_holdings.py alongside the targeted diff test."""
    for name in ISSUE_2042_TIME_VISIBILITY_CONTROLS:
        assert callable(getattr(bitemporal_tests, name))
    targets = [
        f"tests/test_diff_holdings.py::{ISSUE_2042_ADJACENT_MICROSECOND_FILING_ID_TEST}",
        f"tests/test_diff_holdings.py::{ISSUE_2042_ADJACENT_MICROSECOND_TEST}",
        *(
            f"tests/test_bitemporal_holdings.py::{name}"
            for name in ISSUE_2042_TIME_VISIBILITY_CONTROLS
        ),
    ]
    _run_issue_2042_acceptance_pytest(["-q", *targets, "-m", "not slow"])


def test_additional_pr_task_acceptance_pytest_command_governs_filings_at_cutoffs():
    """Run python -m pytest -q tests/test_diff_holdings.py tests/test_bitemporal_holdings.py."""
    _run_issue_2042_acceptance_pytest(
        [
            "-q",
            "tests/test_diff_holdings.py",
            "tests/test_bitemporal_holdings.py",
            "-m",
            "not slow",
        ]
    )
    conn = open_adjacent_microsecond_amendment_conn()
    from diff_holdings import diff_holdings

    before_rows = diff_holdings(1, conn, as_of=JUST_BEFORE_AMENDMENT).deltas
    at_rows = diff_holdings(1, conn, as_of=AMENDMENT_INSTANT).deltas
    conn.close()
    assert before_rows == [AAA_DELTA_JUST_BEFORE_AMENDMENT]
    assert at_rows == [AAA_DELTA_AT_AMENDMENT_INSTANT]


def test_additional_pr_task_fixture_verifies_position_delta_and_regression_guards():
    """The fixture verifies the actual position delta at both cutoffs and retains supersession and timezone boundaries."""
    targets = [
        f"tests/test_diff_holdings.py::{ISSUE_2042_ADJACENT_MICROSECOND_TEST}",
        *(f"tests/test_diff_holdings.py::{name}" for name in ISSUE_2042_DIFF_REGRESSION_GUARDS),
        *(
            f"tests/test_bitemporal_holdings.py::{name}"
            for name in ISSUE_2042_SUPERSESSION_AND_TIMEZONE_GUARDS
        ),
    ]
    _run_issue_2042_acceptance_pytest(["-q", *targets, "-m", "not slow"])


def test_additional_pr_task_deliberate_julianday_break_then_restore_comparator():
    """Temporarily reintroduce julianday in the filing lookup and capture the named adjacent-microsecond failure."""
    assert callable(getattr(diff_holdings_tests, ISSUE_2042_DELIBERATE_JULIANDAY_BREAK_TEST))
    _run_issue_2042_acceptance_pytest(
        [
            "-q",
            f"tests/test_diff_holdings.py::{ISSUE_2042_DELIBERATE_JULIANDAY_BREAK_TEST}",
            f"tests/test_diff_holdings.py::{ISSUE_2042_ADJACENT_MICROSECOND_TEST}",
            "-m",
            "not slow",
        ]
    )
