"""Issue #1994 / #2008 acceptance test names for disposable-Postgres verification.

PR #2007 is merged on main; no active merge_guard review floor applies to that PR.

Recorded Postgres-gated result (requires ``MGRDB_PG_TEST_URL``):

- ``test_holdings_as_of_instant_precision_postgres``

Both named amendment tests (run in the same issue suite; SQLite paths):

- ``test_older_period_amendment_does_not_retrade_persisted_current_signal``
- ``test_current_period_amendment_selects_only_newly_disclosed_security``

Adjacent-instant boundary selector (acceptance ``-k`` expression):

``subsecond_microsecond_boundary or fractional_second_just_after_cutoff or equivalent_instant_forms``
"""

from __future__ import annotations

from tests import test_backtest_flow as backtest_flow_tests
from tests import test_bitemporal_holdings as bitemporal_tests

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
