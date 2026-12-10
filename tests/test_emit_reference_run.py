"""The shell emitter wired into backplane-conformance.yml produces a conformant run."""

from __future__ import annotations

import hashlib
import json
import re
import subprocess
import sys
from pathlib import Path

import pytest

from scripts.emit_reference_run import build_manager_identity_map
from tools.run_contract import RunResult

REPO_ROOT = Path(__file__).resolve().parents[1]
EMITTER = REPO_ROOT / "scripts" / "emit_reference_run.sh"
VALIDATOR = REPO_ROOT / "scripts" / "validate_run_contract.py"
REPO = "stranske/Manager-Database"


def _emit(out_dir: Path) -> None:
    bin_dir = Path(sys.executable).parent
    env = {"PATH": f"{bin_dir}:/usr/bin:/bin"}
    subprocess.run([str(EMITTER), str(out_dir)], check=True, cwd=REPO_ROOT, env=env)


def _emitting_registry(path: Path) -> Path:
    # The Workflows registry lists Manager-Database as ``planned``, which the
    # validator skips. Mark it ``emitting`` so the envelope is actually checked.
    registry = {
        "participants": [
            {
                "repo": REPO,
                "contract_version": "run-contract/v1",
                "role": "producer",
                "artifact_name": "run.json",
                "manifest_name": "manifest.json",
                "required_sections": ["identity_refs"],
                "status": "emitting",
            }
        ]
    }
    path.write_text(json.dumps(registry), encoding="utf-8")
    return path


def test_emit_reference_run_produces_valid_run_contract(tmp_path: Path) -> None:
    out_dir = tmp_path / "reference"
    _emit(out_dir)

    assert EMITTER.stat().st_mode & 0o111, "emit_reference_run.sh must be executable"
    run_json = out_dir / "run.json"
    manifest = out_dir / "manifest.json"
    report_json = tmp_path / "report.json"
    completed = subprocess.run(
        [
            sys.executable,
            str(VALIDATOR),
            str(run_json),
            "--manifest",
            str(manifest),
            "--registry",
            str(_emitting_registry(tmp_path / "registry.json")),
            "--repo",
            REPO,
            "--report-json",
            str(report_json),
        ],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
    )

    report = json.loads(report_json.read_text(encoding="utf-8"))
    assert completed.returncode == 0, completed.stderr
    assert report["skipped"] is False
    assert report["conformant"] is True
    envelope = json.loads(run_json.read_text(encoding="utf-8"))
    assert envelope["schema_version"] == "run-contract/v1"
    assert envelope["outputs"]["summary"] == {
        "delta_count": 4,
        "by_type": {"ADD": 1, "DECREASE": 1, "EXIT": 1, "INCREASE": 1},
    }
    artifact = json.loads(manifest.read_text(encoding="utf-8"))["artifacts"][0]
    artifact_path = out_dir / artifact["path"]
    assert artifact_path.is_file()
    assert hashlib.sha256(artifact_path.read_bytes()).hexdigest() == artifact["sha256"]


def test_run_contract_preserves_explicit_revision() -> None:
    result = RunResult(
        tool="diff-holdings",
        provenance={
            "git_sha": "stale-revision",
            "tool_version": "stale-version",
            "source": "fixture",
        },
    )
    envelope = result.to_run_contract(
        repo=REPO,
        github_issue=f"{REPO}#1849",
        actor={"kind": "ci", "id": "test", "intent": "revision precedence"},
        tool_version="current-version",
        git_sha="caller-revision",
    )

    assert envelope["provenance"] == {
        "git_sha": "caller-revision",
        "tool_version": "current-version",
        "source": "fixture",
    }


def test_emit_reference_run_is_deterministic(tmp_path: Path) -> None:
    first, second = tmp_path / "first", tmp_path / "second"
    _emit(first)
    _emit(second)

    for name in (
        "run.json",
        "manifest.json",
        "deltas.json",
        "identity/identity-map-manager.json",
    ):
        assert (first / name).read_bytes() == (second / name).read_bytes()


def test_reference_run_writes_manager_identity_map(tmp_path: Path) -> None:
    out_dir = tmp_path / "reference"
    _emit(out_dir)

    identity_path = out_dir / "identity" / "identity-map-manager.json"
    assert identity_path.is_file()

    payload = json.loads(identity_path.read_text(encoding="utf-8"))
    assert payload["schema_version"] == "identity-map/v1"
    assert payload["entity_type"] == "manager"
    assert payload["publisher"] == REPO
    assert payload["published_at"] == "2026-12-01T00:00:00+00:00"

    entries = payload["entries"]
    canonical_ids = [entry["canonical_id"] for entry in entries]
    assert canonical_ids == [
        "manager:cik_0000000001",
        "manager:cik_0000000002",
        "manager:crd_999001",
    ]

    canonical_id_re = re.compile(r"^[a-z0-9_]+:[a-z0-9][a-z0-9_.:-]*$")
    for entry in entries:
        assert canonical_id_re.fullmatch(entry["canonical_id"])
        assert entry["resolved"] is True
        assert entry["supersedes_ids"] == []
        assert entry["confidence"] == 1.0
        assert entry["native_keys"]
        for value in entry["native_keys"].values():
            assert not isinstance(value, (int, float))

    by_id = {entry["canonical_id"]: entry for entry in entries}
    summit_arc = by_id["manager:crd_999001"]
    assert summit_arc["registry_ids"] == {
        "crd": "999001",
        "sec_file_number": "801-99901",
    }
    assert summit_arc["aliases"] == [
        "Summit Arc Advisors, LLC",
        "Summit-Arc Advisors",
    ]

    northbeam = by_id["manager:cik_0000000002"]
    assert northbeam["registry_ids"] == {"cik": "0000000002", "crd": "999002"}
    assert northbeam["aliases"] == [
        "Northbeam Capital Management LP",
        "Northbeam Capital",
    ]


def test_identity_map_is_listed_and_hashed(tmp_path: Path) -> None:
    out_dir = tmp_path / "reference"
    _emit(out_dir)

    identity_path = out_dir / "identity" / "identity-map-manager.json"
    manifest = json.loads((out_dir / "manifest.json").read_text(encoding="utf-8"))
    matches = [
        artifact
        for artifact in manifest["artifacts"]
        if artifact["path"] == "identity/identity-map-manager.json"
    ]
    assert len(matches) == 1
    artifact = matches[0]
    assert artifact["artifact_id"] == "identity-map:manager"
    assert artifact["name"] == "identity-map-manager.json"
    assert artifact["kind"] == "data"
    assert artifact["sha256"] == hashlib.sha256(identity_path.read_bytes()).hexdigest()

    envelope = json.loads((out_dir / "run.json").read_text(encoding="utf-8"))
    assert "identity-map:manager" in envelope["outputs"]["artifact_ids"]
    assert envelope["identity_refs"] == [
        "manager:cik_0000000001",
        "manager:cik_0000000002",
        "manager:crd_999001",
    ]


def test_build_manager_identity_map_requires_cik_or_crd() -> None:
    crd_only = build_manager_identity_map(
        {
            "published_at": "2026-12-01T00:00:00+00:00",
            "managers": [
                {
                    "name": "CRD Only Advisors",
                    "crd": "999001",
                    "aliases": ["CRD Only Advisors"],
                }
            ],
        }
    )
    assert crd_only["entries"][0]["canonical_id"] == "manager:crd_999001"
    assert crd_only["entries"][0]["registry_ids"] == {"crd": "999001"}

    with pytest.raises(ValueError, match="neither cik nor crd"):
        build_manager_identity_map(
            {
                "published_at": "2026-12-01T00:00:00+00:00",
                "managers": [
                    {
                        "name": "Unidentified Advisors",
                        "sec_file_number": "801-99999",
                        "aliases": ["Unidentified Advisors"],
                    }
                ],
            }
        )
