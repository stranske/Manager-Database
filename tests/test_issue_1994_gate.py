"""Issue #1994 / #2008 gate: #2007 readback, acceptance mirrors, deliberate-break guard.

PR #2007 is merged on main; no active merge_guard review floor applies to that PR.

Run acceptance locally (disposable ``pgvector/pgvector:pg16`` + ``MGRDB_PG_TEST_URL``):

- ``python -m pytest -q -rs tests/test_bitemporal_holdings.py tests/test_backtest_flow.py``
- ``python -m pytest -q tests/test_bitemporal_holdings.py tests/test_backtest_flow.py -k 'subsecond_microsecond_boundary or fractional_second_just_after_cutoff or equivalent_instant_forms'``
- ``python -m pytest -q -rs tests/test_bitemporal_holdings.py::test_holdings_as_of_instant_precision_postgres tests/test_backtest_flow.py::test_older_period_amendment_does_not_retrade_persisted_current_signal tests/test_backtest_flow.py::test_current_period_amendment_selects_only_newly_disclosed_security``
- ``python -m pytest -q tests/test_bitemporal_holdings.py::test_holdings_as_of_subsecond_knowledge_cutoff`` (passes at repaired head)
- deliberate whole-second ``_as_of_literal``: ``tests/test_bitemporal_holdings.py::test_deliberate_break_truncating_as_of_literal_breaks_subsecond_exact_cutoff``
"""

from __future__ import annotations

import os
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path

import pytest

from tests import test_backtest_flow as backtest_flow_tests
from tests import test_bitemporal_holdings as bitemporal_tests

REPO_ROOT = Path(__file__).resolve().parents[1]

# Recorded merge commit for stranske/Manager-Database#2007 (delivered on origin/main).
ISSUE_1994_PR_2007_MERGE_OID = "1252539d8c2784da126231ac1cfca3e0cfc51693"

ISSUE_1994_POSTGRES_PRECISION_TEST = "test_holdings_as_of_instant_precision_postgres"

ISSUE_1994_NAMED_AMENDMENT_TESTS = (
    "test_older_period_amendment_does_not_retrade_persisted_current_signal",
    "test_current_period_amendment_selects_only_newly_disclosed_security",
)

ISSUE_1994_BOUNDARY_KEYWORDS = (
    "subsecond_microsecond_boundary",
    "fractional_second_just_after_cutoff",
    "equivalent_instant_forms",
)

ISSUE_1994_BOUNDARY_PYTEST_K_EXPRESSION = " or ".join(ISSUE_1994_BOUNDARY_KEYWORDS)

ISSUE_1994_BOUNDARY_ACCEPTANCE_TESTS = (
    "test_subsecond_microsecond_boundary_knowledge_inclusion_exclusion",
    "test_fractional_second_just_after_cutoff_excluded_from_backtest_visibility",
    "test_holdings_as_of_and_visibility_sql_agree_on_equivalent_instant_forms",
)

ISSUE_1994_SUBSECOND_KNOWLEDGE_CUTOFF_TEST = "test_holdings_as_of_subsecond_knowledge_cutoff"

ISSUE_1994_DELIBERATE_BREAK_AS_OF_LITERAL_TEST = (
    "test_deliberate_break_truncating_as_of_literal_breaks_subsecond_exact_cutoff"
)

# Gate Python CI uses shallow checkouts (fetch-depth 1); merge-base refs are not always present.
ISSUE_1994_ORIGIN_MAIN_REF = "origin/main"


def _git_rev_verify(ref: str) -> bool:
    result = subprocess.run(
        ["git", "rev-parse", "--verify", ref],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    return result.returncode == 0


def _require_git_ref(ref: str) -> None:
    if not _git_rev_verify(ref):
        pytest.skip(
            f"git ref {ref!r} not available in this checkout "
            "(shallow CI clones omit default-branch history)"
        )


def test_issue_1994_recorded_acceptance_callables_exist():
    """Keep the three recorded acceptance entry points stable for operators and CI."""
    assert callable(getattr(bitemporal_tests, ISSUE_1994_POSTGRES_PRECISION_TEST))
    for name in ISSUE_1994_NAMED_AMENDMENT_TESTS:
        assert callable(getattr(backtest_flow_tests, name))


def test_issue_1994_boundary_acceptance_callables_exist():
    """Stable names for the acceptance ``-k`` boundary selector (four collected cases)."""
    assert ISSUE_1994_BOUNDARY_PYTEST_K_EXPRESSION == (
        "subsecond_microsecond_boundary or fractional_second_just_after_cutoff or "
        "equivalent_instant_forms"
    )
    modules_by_test = {
        ISSUE_1994_BOUNDARY_ACCEPTANCE_TESTS[0]: bitemporal_tests,
        ISSUE_1994_BOUNDARY_ACCEPTANCE_TESTS[1]: backtest_flow_tests,
        ISSUE_1994_BOUNDARY_ACCEPTANCE_TESTS[2]: bitemporal_tests,
    }
    for name, module in modules_by_test.items():
        assert callable(getattr(module, name))


def test_issue_1994_subsecond_cutoff_deliberate_break_callables_exist():
    """Exact-cutoff visibility is guarded by the live test and the truncation deliberate break."""
    assert callable(getattr(bitemporal_tests, ISSUE_1994_SUBSECOND_KNOWLEDGE_CUTOFF_TEST))
    assert callable(getattr(bitemporal_tests, ISSUE_1994_DELIBERATE_BREAK_AS_OF_LITERAL_TEST))


def test_issue_1994_pr_2007_sqlite_comparator_carried_forward():
    """#2007 is merged; no merge_guard review floor — branch must keep microsecond comparator."""
    import inspect

    from etl import point_in_time

    assert callable(point_in_time._sqlite_instant_micros_expr)
    compare_source = inspect.getsource(point_in_time._instant_compare_sql)
    assert "julianday" not in compare_source.lower()
    micros_source = inspect.getsource(point_in_time._sqlite_instant_micros_expr)
    assert "strftime('%s'" in micros_source


def test_issue_1994_pr_2007_merge_commit_present_on_origin_main():
    """#2007 is merged on default branch; merge_guard review floor cannot still apply to it."""
    _require_git_ref(ISSUE_1994_ORIGIN_MAIN_REF)
    result = subprocess.run(
        ["git", "log", ISSUE_1994_ORIGIN_MAIN_REF, "--oneline", "-80"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    merged_lines = [line for line in result.stdout.splitlines() if "(#2007)" in line]
    assert merged_lines, "expected origin/main history to contain merged PR #2007"
    assert any("1994" in line or "2007" in line for line in merged_lines)
    assert any(ISSUE_1994_PR_2007_MERGE_OID.startswith(line.split()[0]) for line in merged_lines)


def test_issue_1994_pr_2007_merge_head_carries_sqlite_micros_comparator():
    """#2007 merge head: reuse microsecond comparator instead of julianday rounding."""
    _require_git_ref(f"{ISSUE_1994_PR_2007_MERGE_OID}^{{commit}}")
    result = subprocess.run(
        ["git", "show", f"{ISSUE_1994_PR_2007_MERGE_OID}:etl/point_in_time.py"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    source = result.stdout
    assert "def _sqlite_instant_micros_expr" in source
    assert "julianday" not in _instant_compare_block(source).lower()


def test_issue_1994_merge_guard_review_floor_not_active_for_merged_pr_2007():
    """merge_guard review-floor follow-up for #2007 is N/A once #2007 is on main."""
    test_issue_1994_pr_2007_merge_commit_present_on_origin_main()
    test_issue_1994_pr_2007_merge_head_carries_sqlite_micros_comparator()
    test_issue_1994_pr_2007_sqlite_comparator_carried_forward()
    test_issue_1994_origin_main_carries_pr_2007_sqlite_comparator()


def test_issue_1994_origin_main_carries_pr_2007_sqlite_comparator():
    """#2007 merged to main: no merge_guard review floor; comparator lives on default branch."""
    _require_git_ref(ISSUE_1994_ORIGIN_MAIN_REF)
    result = subprocess.run(
        ["git", "show", f"{ISSUE_1994_ORIGIN_MAIN_REF}:etl/point_in_time.py"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    source = result.stdout
    assert "def _sqlite_instant_micros_expr" in source
    assert "julianday" not in _instant_compare_block(source).lower()


def _instant_compare_block(point_in_time_source: str) -> str:
    """Return the ``_instant_compare_sql`` function body from a point_in_time module snapshot."""
    marker = "def _instant_compare_sql"
    start = point_in_time_source.index(marker)
    next_def = point_in_time_source.find("\ndef ", start + 1)
    if next_def == -1:
        return point_in_time_source[start:]
    return point_in_time_source[start:next_def]


def _sqlite_instant_micros_block(point_in_time_source: str) -> str:
    """Return the ``_sqlite_instant_micros_expr`` function body from a module snapshot."""
    marker = "def _sqlite_instant_micros_expr"
    start = point_in_time_source.index(marker)
    next_def = point_in_time_source.find("\ndef ", start + 1)
    if next_def == -1:
        return point_in_time_source[start:]
    return point_in_time_source[start:next_def]


def test_issue_1994_branch_head_matches_pr_2007_merge_comparator():
    """#2007 readback: branch head reuses the merged comparator (not a julianday regression)."""
    _require_git_ref(f"{ISSUE_1994_PR_2007_MERGE_OID}^{{commit}}")
    head_source = (REPO_ROOT / "etl" / "point_in_time.py").read_text(encoding="utf-8")
    result = subprocess.run(
        ["git", "show", f"{ISSUE_1994_PR_2007_MERGE_OID}:etl/point_in_time.py"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    merge_source = result.stdout
    assert _instant_compare_block(head_source) == _instant_compare_block(merge_source)
    assert _sqlite_instant_micros_block(head_source) == _sqlite_instant_micros_block(merge_source)
    assert "julianday" not in _instant_compare_block(head_source).lower()


def test_issue_1994_pr_2007_adjacent_instant_unit_tests_exit_zero():
    """#2007 inclusive ``knowledge_time`` and strict ``superseded_at`` boundaries on SQLite."""
    _run_issue_1994_acceptance_pytest(
        [
            "-q",
            "tests/test_point_in_time_instant_compare.py",
            "-k",
            "inclusive_boundary or strict_boundary",
            "-m",
            "not slow",
        ]
    )


def test_issue_1994_boundary_k_selector_sqlite_exits_zero():
    """Acceptance ``-k`` boundary selector on SQLite holdings/backtest cases."""
    _run_issue_1994_acceptance_pytest(
        [
            "-q",
            "tests/test_bitemporal_holdings.py",
            "tests/test_backtest_flow.py",
            "-k",
            ISSUE_1994_BOUNDARY_PYTEST_K_EXPRESSION,
            "-m",
            "not slow",
        ]
    )


def test_issue_1994_subsecond_knowledge_cutoff_sqlite_exits_zero():
    """Restored ``_as_of_literal`` subsecond exact-cutoff visibility on SQLite."""
    _run_issue_1994_acceptance_pytest(
        [
            "-q",
            f"tests/test_bitemporal_holdings.py::{ISSUE_1994_SUBSECOND_KNOWLEDGE_CUTOFF_TEST}",
            "-m",
            "not slow",
        ]
    )


def test_issue_1994_as_of_literal_retains_subsecond_fraction_by_default():
    """Restored ``_as_of_literal`` must not collapse microsecond cutoffs (#1994 acceptance)."""
    from etl import point_in_time

    instant = datetime(2026, 5, 1, 10, 30, 0, 123456, tzinfo=UTC)
    literal = point_in_time._as_of_literal(instant)
    assert literal.endswith("123456Z"), literal
    assert literal == "2026-05-01T10:30:00.123456Z"


def _run_issue_1994_acceptance_pytest(extra_args: list[str]) -> None:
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


@pytest.mark.skipif(
    not os.environ.get("MGRDB_PG_TEST_URL"),
    reason="MGRDB_PG_TEST_URL not set",
)
def test_issue_1994_acceptance_issue_suite_command_exits_zero():
    """Mirror acceptance: full issue suite with disposable Postgres."""
    _run_issue_1994_acceptance_pytest(
        [
            "-q",
            "-rs",
            "tests/test_bitemporal_holdings.py",
            "tests/test_backtest_flow.py",
            "-m",
            "not slow",
        ]
    )


@pytest.mark.skipif(
    not os.environ.get("MGRDB_PG_TEST_URL"),
    reason="MGRDB_PG_TEST_URL not set",
)
def test_issue_1994_acceptance_boundary_k_command_exits_zero():
    """Mirror acceptance: adjacent-instant boundary selector ``-k`` expression."""
    _run_issue_1994_acceptance_pytest(
        [
            "-q",
            "tests/test_bitemporal_holdings.py",
            "tests/test_backtest_flow.py",
            "-k",
            ISSUE_1994_BOUNDARY_PYTEST_K_EXPRESSION,
            "-m",
            "not slow",
        ]
    )


@pytest.mark.skipif(
    not os.environ.get("MGRDB_PG_TEST_URL"),
    reason="MGRDB_PG_TEST_URL not set",
)
def test_issue_1994_acceptance_recorded_three_named_tests_exits_zero():
    """Mirror acceptance: precision Postgres test plus both named amendment tests."""
    targets = [
        f"tests/test_bitemporal_holdings.py::{ISSUE_1994_POSTGRES_PRECISION_TEST}",
        f"tests/test_backtest_flow.py::{ISSUE_1994_NAMED_AMENDMENT_TESTS[0]}",
        f"tests/test_backtest_flow.py::{ISSUE_1994_NAMED_AMENDMENT_TESTS[1]}",
    ]
    _run_issue_1994_acceptance_pytest(["-q", "-rs", *targets, "-m", "not slow"])


@pytest.mark.skipif(
    not os.environ.get("MGRDB_PG_TEST_URL"),
    reason="MGRDB_PG_TEST_URL not set",
)
def test_issue_1994_acceptance_subsecond_knowledge_cutoff_exits_zero():
    """Mirror acceptance: live subsecond exact-cutoff visibility (restored ``_as_of_literal``)."""
    _run_issue_1994_acceptance_pytest(
        [
            "-q",
            f"tests/test_bitemporal_holdings.py::{ISSUE_1994_SUBSECOND_KNOWLEDGE_CUTOFF_TEST}",
            "-m",
            "not slow",
        ]
    )


def test_issue_1994_acceptance_deliberate_truncation_break_exits_zero():
    """Deliberate whole-second ``_as_of_literal`` must fail the guarded subsecond assertion."""
    cmd = [
        sys.executable,
        "-m",
        "pytest",
        "-q",
        f"tests/test_bitemporal_holdings.py::{ISSUE_1994_DELIBERATE_BREAK_AS_OF_LITERAL_TEST}",
        "-m",
        "not slow",
    ]
    result = subprocess.run(
        cmd,
        cwd=REPO_ROOT,
        env=os.environ.copy(),
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, (result.stdout + result.stderr)[-8000:]


@pytest.mark.skipif(
    not os.environ.get("MGRDB_PG_TEST_URL"),
    reason="MGRDB_PG_TEST_URL not set",
)
def test_issue_1994_disposable_postgres_schema_bootstraps():
    """Acceptance Postgres cases require pgvector and a reset public schema."""
    conn = bitemporal_tests._postgres_disposable_conn()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM managers LIMIT 0")
    finally:
        conn.close()
