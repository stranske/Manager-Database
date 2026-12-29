"""Pytest plugin: restore pre-#2088 archive ``without_uv_age_limit`` for deliberate-break runs."""

from __future__ import annotations

import importlib.machinery
import importlib.util
from pathlib import Path

from tests import test_dashboard_read_failure_evidence as evidence_tests


def _load_archived_without_uv_age_limit():
    root = Path(__file__).resolve().parents[1]
    path = root / "docs/evidence/issue-2088/previous-validator.py.txt"
    loader = importlib.machinery.SourceFileLoader("dashboard_validator_pre_2088_plugin", str(path))
    spec = importlib.util.spec_from_loader(loader.name, loader)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module.without_uv_age_limit


def pytest_configure(config):
    evidence_tests.without_uv_age_limit = _load_archived_without_uv_age_limit()
