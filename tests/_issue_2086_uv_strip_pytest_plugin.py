"""Pytest plugin: skip [tool.uv] age-limit stripping in review recovery (#2086 deliberate break)."""

from __future__ import annotations

from tests import test_dashboard_read_failure_evidence as dashboard_evidence_tests


def pytest_configure(config):
    dashboard_evidence_tests.without_uv_age_limit = lambda project: project
