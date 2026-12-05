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


def test_issue_1994_recorded_acceptance_callables_exist():
    """Keep the three recorded acceptance entry points stable for operators and CI."""
    assert callable(getattr(bitemporal_tests, ISSUE_1994_POSTGRES_PRECISION_TEST))
    for name in ISSUE_1994_NAMED_AMENDMENT_TESTS:
        assert callable(getattr(backtest_flow_tests, name))
