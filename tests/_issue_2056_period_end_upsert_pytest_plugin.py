"""Pytest plugin: nightly EDGAR upsert drops period_end (#2056 deliberate break)."""

from __future__ import annotations

import etl.edgar_flow as edgar_flow

_real_upsert = edgar_flow._upsert_filing_legacy


def _upsert_without_period_end(
    conn,
    manager_id,
    filing_type,
    filed_date,
    raw_key,
    period_end=None,
):
    return _real_upsert(
        conn,
        manager_id,
        filing_type,
        filed_date,
        raw_key,
        period_end=None,
    )


def pytest_configure(config):
    edgar_flow._upsert_filing_legacy = _upsert_without_period_end
