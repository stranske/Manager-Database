"""Pytest plugin: reintroduce julianday in diff filing eligibility (#2042 deliberate break)."""

from __future__ import annotations

import diff_holdings as diff_holdings_module
from adapters.base import get_placeholder


def _julianday_instant_compare_sql(conn, column, op, table_alias=None):
    col = f"{table_alias}.{column}" if table_alias else column
    marker = get_placeholder(conn)
    return f"julianday({col}) <= julianday({marker})", marker


def pytest_configure(config):
    diff_holdings_module._instant_compare_sql = _julianday_instant_compare_sql
    diff_holdings_module._preceding_authoritative_filing_for_period = lambda *_args, **_kwargs: None
