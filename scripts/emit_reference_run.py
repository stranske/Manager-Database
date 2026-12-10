"""Emit the Manager-Database ``run-contract/v1`` reference run.

Runs ``diff_holdings`` against the checked-in fixture in an in-memory SQLite
database and writes ``run.json`` plus an ``artifact-manifest/v1``
``manifest.json`` (and the ``deltas.json`` artifact it lists) into the output
directory. The run is deterministic: the run id is content-addressed from the
fixture bytes, and no wall-clock timestamps are written.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sqlite3
import sys
from collections import Counter
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from diff_holdings import diff_holdings  # noqa: E402
from tools.run_contract import RunResult  # noqa: E402

REPO = "stranske/Manager-Database"
GITHUB_ISSUE = "stranske/Manager-Database#1849"
TOOL = "diff-holdings"
TOOL_VERSION = "0.1.0"
FIXTURE_PATH = REPO_ROOT / "tests" / "fixtures" / "reference_run" / "diff_holdings.json"
IDENTITY_FIXTURE_PATH = (
    REPO_ROOT / "tests" / "fixtures" / "reference_run" / "manager_identities.json"
)
REAL_IDENTITY_FIXTURE_PATH = (
    REPO_ROOT
    / "tests"
    / "fixtures"
    / "public_corpus"
    / "sec_advisers"
    / "okfprs_2024_managers.json"
)
DELTAS_ARTIFACT_ID = "diff-holdings-deltas"
IDENTITY_ARTIFACT_ID = "identity-map:manager"


def _seed_connection(fixture: dict[str, Any]) -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE managers (manager_id INTEGER PRIMARY KEY, name TEXT, cik TEXT)")
    conn.execute(
        "CREATE TABLE filings (filing_id INTEGER PRIMARY KEY, manager_id INTEGER, "
        "type TEXT, filed_date TEXT, source TEXT)"
    )
    conn.execute(
        "CREATE TABLE holdings (holding_id INTEGER PRIMARY KEY AUTOINCREMENT, "
        "filing_id INTEGER, cusip TEXT, name_of_issuer TEXT, shares INTEGER, value_usd REAL)"
    )
    manager = fixture["manager"]
    conn.execute(
        "INSERT INTO managers(manager_id, name, cik) VALUES (?,?,?)",
        (manager["manager_id"], manager["name"], manager["cik"]),
    )
    conn.executemany(
        "INSERT INTO filings(filing_id, manager_id, type, filed_date, source) VALUES (?,?,?,?,?)",
        [
            (f["filing_id"], manager["manager_id"], f["type"], f["filed_date"], f["source"])
            for f in fixture["filings"]
        ],
    )
    conn.executemany(
        "INSERT INTO holdings(filing_id, cusip, name_of_issuer, shares, value_usd) "
        "VALUES (?,?,?,?,?)",
        [
            (h["filing_id"], h["cusip"], h["name_of_issuer"], h["shares"], h["value_usd"])
            for h in fixture["holdings"]
        ],
    )
    return conn


def _dump(payload: Any) -> bytes:
    return (json.dumps(payload, indent=2, sort_keys=True) + "\n").encode("utf-8")


def build_manager_identity_map(fixture: dict[str, Any]) -> dict[str, Any]:
    """Build an ``identity-map/v1`` payload from the manager identity fixture."""
    entries: list[dict[str, Any]] = []
    for manager in fixture["managers"]:
        name = str(manager["name"])
        cik = manager.get("cik")
        crd = manager.get("crd")
        if cik:
            canonical_id = f"manager:cik_{cik}"
        elif crd:
            canonical_id = f"manager:crd_{crd}"
        else:
            raise ValueError(f"Manager {name!r} has neither cik nor crd")

        aliases: list[str] = []
        for alias in [name, *(manager.get("aliases") or [])]:
            if alias not in aliases:
                aliases.append(alias)

        registry_ids = {
            key: str(manager[key])
            for key in ("cik", "crd", "sec_file_number", "lei")
            if manager.get(key)
        }

        entries.append(
            {
                "canonical_id": canonical_id,
                "resolved": True,
                "aliases": aliases,
                "native_keys": {"name": name},
                "supersedes_ids": [],
                "confidence": 1.0,
                "registry_ids": registry_ids,
            }
        )

    entries.sort(key=lambda entry: entry["canonical_id"])
    return {
        "schema_version": "identity-map/v1",
        "entity_type": "manager",
        "publisher": REPO,
        "published_at": fixture["published_at"],
        "entries": entries,
    }


def emit_real_documents_identity_map(
    out_dir: Path,
    fixture_path: Path = REAL_IDENTITY_FIXTURE_PATH,
) -> Path:
    """Write the real-documents ``identity-map/v1`` manager map into ``out_dir``."""
    identity_fixture = json.loads(fixture_path.read_bytes())
    identity_map = build_manager_identity_map(identity_fixture)
    target_dir = out_dir / "real_documents"
    target_dir.mkdir(parents=True, exist_ok=True)
    target_path = target_dir / "identity-map-manager.json"
    target_path.write_bytes(_dump(identity_map))
    return target_path


def emit_reference_run(
    out_dir: Path,
    fixture_path: Path = FIXTURE_PATH,
    identity_fixture_path: Path = IDENTITY_FIXTURE_PATH,
) -> dict[str, Any]:
    """Write ``run.json``, ``manifest.json``, ``deltas.json`` and identity map into ``out_dir``."""
    fixture_bytes = fixture_path.read_bytes()
    fixture = json.loads(fixture_bytes)
    manager = fixture["manager"]
    identity_fixture = json.loads(identity_fixture_path.read_bytes())
    identity_map = build_manager_identity_map(identity_fixture)

    conn = _seed_connection(fixture)
    try:
        result = diff_holdings(int(manager["manager_id"]), conn)
    finally:
        conn.close()

    run_id = hashlib.sha256(TOOL.encode("utf-8") + b"|" + fixture_bytes).hexdigest()
    result = RunResult(
        run_id=run_id,
        tool=TOOL,
        requested_by="ci",
        reason="backplane reference run",
        inputs={
            "manager_id": result.inputs.get("manager_id", manager["manager_id"]),
            "fixture_sha256": hashlib.sha256(fixture_bytes).hexdigest(),
        },
        outputs=result.outputs,
        warnings=result.warnings,
        status=result.status,
    )

    out_dir.mkdir(parents=True, exist_ok=True)
    deltas_bytes = _dump(result.outputs)
    (out_dir / "deltas.json").write_bytes(deltas_bytes)
    identity_dir = out_dir / "identity"
    identity_dir.mkdir(parents=True, exist_ok=True)
    identity_map_bytes = _dump(identity_map)
    (identity_dir / "identity-map-manager.json").write_bytes(identity_map_bytes)
    manifest = {
        "schema_version": "artifact-manifest/v1",
        "run_id": run_id,
        "tool": TOOL,
        "artifacts": [
            {
                "artifact_id": DELTAS_ARTIFACT_ID,
                "name": "deltas.json",
                "kind": "data",
                "path": "deltas.json",
                "sha256": hashlib.sha256(deltas_bytes).hexdigest(),
            },
            {
                "artifact_id": IDENTITY_ARTIFACT_ID,
                "name": "identity-map-manager.json",
                "kind": "data",
                "path": "identity/identity-map-manager.json",
                "sha256": hashlib.sha256(identity_map_bytes).hexdigest(),
            },
        ],
    }
    (out_dir / "manifest.json").write_bytes(_dump(manifest))

    delta_counts = Counter(delta["delta_type"] for delta in result.outputs)
    identity_refs = sorted(
        {
            f"manager:cik_{manager['cik']}",
            *(entry["canonical_id"] for entry in identity_map["entries"]),
        }
    )
    envelope = result.to_run_contract(
        repo=REPO,
        github_issue=GITHUB_ISSUE,
        actor={"kind": "ci", "id": "backplane-conformance", "intent": "reference run"},
        tool_version=TOOL_VERSION,
        artifact_ids=[DELTAS_ARTIFACT_ID, IDENTITY_ARTIFACT_ID],
        identity_refs=identity_refs,
        outputs_summary={"delta_count": len(result.outputs), "by_type": dict(delta_counts)},
    )
    (out_dir / "run.json").write_bytes(_dump(envelope))
    return envelope


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out_dir", type=Path)
    parser.add_argument(
        "--real-documents",
        action="store_true",
        help="Emit the real-documents manager identity map instead of the reference run.",
    )
    args = parser.parse_args(argv)
    if args.real_documents:
        target_path = emit_real_documents_identity_map(args.out_dir)
        print(f"wrote {target_path}")
        return 0
    envelope = emit_reference_run(args.out_dir)
    print(f"wrote {args.out_dir / 'run.json'} run_id={envelope['run_id']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
