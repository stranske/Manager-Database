"""Contract tests for `.github/workflows/nightly.yml`."""

from __future__ import annotations

from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
WORKFLOW = ROOT / ".github" / "workflows" / "nightly.yml"


def _load_workflow() -> dict:
    return yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))


def test_nightly_workflow_exposes_manual_dispatch_for_startup_verification() -> None:
    """Acceptance: operators can re-run startup via `gh workflow run nightly.yml`."""
    workflow = _load_workflow()
    assert workflow[True]["workflow_dispatch"] is None


def test_nightly_workflow_starts_compose_before_marked_pytest() -> None:
    workflow = _load_workflow()
    steps = workflow["jobs"]["nightly"]["steps"]
    names = [step.get("name") for step in steps]
    start_idx = names.index("Start services")
    nightly_pytest_idx = next(
        i for i, step in enumerate(steps) if "pytest -m nightly" in step.get("run", "")
    )
    assert start_idx < nightly_pytest_idx
    assert steps[start_idx]["run"].strip() == "docker compose up -d"


def test_nightly_workflow_captures_compose_logs_when_startup_fails() -> None:
    """Regression for #2097: failed `Start services` must leave compose diagnostics in the log."""
    workflow = _load_workflow()
    steps = workflow["jobs"]["nightly"]["steps"]
    diag = next(
        step for step in steps if step.get("name") == "Show service logs on startup failure"
    )
    assert diag["if"] == "failure()"
    assert "docker compose ps -a" in diag["run"]
    assert "docker compose logs" in diag["run"]
