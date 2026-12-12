"""Checks for the interop producer declaration."""

from __future__ import annotations

import json
import os
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
PRODUCER_PATH = REPO_ROOT / "interop" / "producer.json"


def test_producer_declaration_runs_the_reference_run_script() -> None:
    """interop/producer.json must point to the executable reference-run script within 120s."""
    payload = json.loads(PRODUCER_PATH.read_text(encoding="utf-8"))
    assert payload["schema_version"] == "interop-producer/v1"
    assert payload["repo"] == "stranske/Manager-Database"

    reference_run = payload["reference_run"]
    command = reference_run["command"]
    assert isinstance(command, list) and command
    assert "scripts/emit_reference_run.sh" in command

    script_path = REPO_ROOT / "scripts" / "emit_reference_run.sh"
    assert script_path.is_file(), f"missing reference run script: {script_path}"
    assert os.access(script_path, os.X_OK), f"reference run script is not executable: {script_path}"

    timeout_seconds = reference_run["timeout_seconds"]
    assert isinstance(timeout_seconds, int) and not isinstance(timeout_seconds, bool)
    assert 1 <= timeout_seconds <= 120
