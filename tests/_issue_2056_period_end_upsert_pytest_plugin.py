"""Pytest plugin: nightly EDGAR upsert drops period_end (#2056 deliberate break)."""

from __future__ import annotations

import etl.edgar_flow as edgar_flow

_real_get_table_columns = edgar_flow.get_table_columns


def _filings_table_without_period_end(conn, table_name: str) -> list[str]:
    columns = _real_get_table_columns(conn, table_name)
    if table_name == "filings":
        return [column for column in columns if column != "period_end"]
    return columns


def pytest_configure(config):
    edgar_flow.get_table_columns = _filings_table_without_period_end
