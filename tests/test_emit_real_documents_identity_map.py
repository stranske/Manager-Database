"""Real-documents manager identity map emitted from SEC public adviser records."""

from __future__ import annotations

import json
import re
import subprocess
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
EMITTER = REPO_ROOT / "scripts" / "emit_real_documents_identity_map.sh"
REPO = "stranske/Manager-Database"
EXPECTED_CANONICAL_IDS = [
    "manager:cik_0000003520",
    "manager:cik_0000810972",
    "manager:cik_0000860644",
    "manager:cik_0001061186",
    "manager:cik_0001086318",
    "manager:cik_0001179454",
    "manager:cik_0001257442",
    "manager:cik_0001316367",
    "manager:cik_0001361974",
    "manager:cik_0001633863",
]


def _emit(out_dir: Path) -> None:
    bin_dir = Path(sys.executable).parent
    env = {"PATH": f"{bin_dir}:/usr/bin:/bin", "PYTHON": sys.executable}
    subprocess.run([str(EMITTER), str(out_dir)], check=True, cwd=REPO_ROOT, env=env)


def test_real_map_lists_sec_firms_by_cik(tmp_path: Path) -> None:
    out_dir = tmp_path / "real"
    _emit(out_dir)

    assert EMITTER.stat().st_mode & 0o111, "emit_real_documents_identity_map.sh must be executable"
    identity_path = out_dir / "real_documents" / "identity-map-manager.json"
    assert identity_path.is_file()

    payload = json.loads(identity_path.read_text(encoding="utf-8"))
    assert payload["schema_version"] == "identity-map/v1"
    assert payload["entity_type"] == "manager"
    assert payload["publisher"] == REPO
    assert payload["published_at"] == "2026-12-10T00:00:00+00:00"

    entries = payload["entries"]
    assert len(entries) == 10
    canonical_ids = [entry["canonical_id"] for entry in entries]
    assert canonical_ids == EXPECTED_CANONICAL_IDS

    canonical_id_re = re.compile(r"^[a-z0-9_]+:[a-z0-9][a-z0-9_.:-]*$")
    for entry in entries:
        canonical_id = entry["canonical_id"]
        assert canonical_id_re.fullmatch(canonical_id)
        assert entry["resolved"] is True
        assert entry["registry_ids"]["cik"] == canonical_id.removeprefix("manager:cik_")
        assert entry["aliases"] == [entry["native_keys"]["name"]]
        assert entry["supersedes_ids"] == []
        assert entry["confidence"] == 1.0

    by_id = {entry["canonical_id"]: entry for entry in entries}
    assert "WCM INVESTMENT MANAGEMENT, LLC" in by_id["manager:cik_0001061186"]["aliases"]


def test_real_map_is_deterministic(tmp_path: Path) -> None:
    first, second = tmp_path / "first", tmp_path / "second"
    _emit(first)
    _emit(second)

    first_bytes = (first / "real_documents" / "identity-map-manager.json").read_bytes()
    second_bytes = (second / "real_documents" / "identity-map-manager.json").read_bytes()
    assert first_bytes == second_bytes
