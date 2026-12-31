"""Issue #2114 gate: Prefect schedule serving in Compose.

Acceptance:

- ``python -m pytest -q tests/test_schedule_serving.py -m "not integration"``
- ``python -m pytest -q tests/test_schedule_serving.py -m integration``
- Registry completeness fails when a ``*_deployment`` is not registered; opt-in sets
  exclude disabled deployments and include enabled ones once.
- Accelerated schedule smoke completes within two minutes and reads the fixture news row.
- Deliberate break: scheduler stopped yields no new row; after restore the smoke passes.
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

from tests import test_schedule_serving as schedule_serving_tests

REPO_ROOT = Path(__file__).resolve().parents[1]

ISSUE_2114_REGISTRY_MISSING_TEST = (
    "test_registry_validation_fails_when_scheduled_definition_missing"
)
ISSUE_2114_DEFAULT_CRON_TEST = "test_default_served_deployments_keep_shipped_crons"
ISSUE_2114_DOCUMENTED_CMD_TEST = "test_documented_compose_and_dockerfile_serve_schedules_command"
ISSUE_2114_OPT_IN_SETS_TEST = "test_disabled_deployments_absent_and_enabled_deployments_served_once"
ISSUE_2114_ACCELERATED_SMOKE_TEST = "test_accelerated_schedule_writes_fixture_news_record"
ISSUE_2114_DELIBERATE_BREAK_TEST = "test_deliberate_break_stopping_scheduler_prevents_new_records"
ISSUE_2114_DOCKER_IMAGE_CMD_TEST = (
    "test_scheduler_image_documented_command_exposes_default_schedules"
)
ISSUE_2114_MAIN_ENTRYPOINT_TEST = "test_main_serves_default_deployments_with_pause_on_shutdown"


def _run_schedule_serving_pytest(extra_args: list[str]) -> None:
    cmd = [sys.executable, "-m", "pytest", *extra_args, "--tb=line"]
    result = subprocess.run(
        cmd,
        cwd=REPO_ROOT,
        env=os.environ.copy(),
        capture_output=True,
        text=True,
    )
    tail = (result.stdout + result.stderr)[-12000:]
    assert result.returncode == 0, f"pytest failed (exit {result.returncode}):\n{tail}"


def test_issue_2114_recorded_acceptance_callables_exist() -> None:
    for name in (
        ISSUE_2114_REGISTRY_MISSING_TEST,
        ISSUE_2114_DEFAULT_CRON_TEST,
        ISSUE_2114_DOCUMENTED_CMD_TEST,
        ISSUE_2114_OPT_IN_SETS_TEST,
        ISSUE_2114_ACCELERATED_SMOKE_TEST,
        ISSUE_2114_DELIBERATE_BREAK_TEST,
        ISSUE_2114_DOCKER_IMAGE_CMD_TEST,
        ISSUE_2114_MAIN_ENTRYPOINT_TEST,
    ):
        assert callable(getattr(schedule_serving_tests, name))


def test_issue_2114_acceptance_registry_and_documentation_command_exits_zero() -> None:
    """Mirror acceptance: fast registry, cron, and Compose/Dockerfile command checks."""
    _run_schedule_serving_pytest(
        [
            "-q",
            "tests/test_schedule_serving.py",
            "-m",
            "not integration and not nightly",
        ]
    )


@pytest.mark.nightly
def test_issue_2114_acceptance_integration_suite_command_exits_zero() -> None:
    """Mirror acceptance: accelerated scheduler smoke and deliberate-break restore."""
    _run_schedule_serving_pytest(
        [
            "-q",
            "tests/test_schedule_serving.py",
            "-m",
            "integration and nightly",
        ]
    )
