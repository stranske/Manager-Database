"""Check dashboard acceptance claims against immutable raw experiment receipts."""

import ast
import copy
import hashlib
import importlib.machinery
import importlib.util
import json
import re
import subprocess
import sys
import tarfile
import tomllib
from collections import Counter
from pathlib import Path

import pytest
from defusedxml import ElementTree as ET

ROOT = Path(__file__).resolve().parents[1]
EVIDENCE = ROOT / "docs/evidence/issue-1750-dashboard-read-failures"
SOURCE = "ui/dashboard.py"
TEST = "tests/test_dashboard_loader_failures.py"
DRIVER = "docs/evidence/issue-1750-dashboard-read-failures/dashboard_read_failure_replay.py"
SQL = ("load_filing_timeline", "load_latest_holdings_snapshot", "load_top_deltas")
DOMAIN = (
    "load_manager_activism_filings",
    "load_manager_activism_events",
    "load_manager_activism_timeline",
    "load_active_campaigns_summary",
    "load_manager_conviction_scores",
    "load_manager_crowded_trades",
    "load_manager_contrarian_signals",
)


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def validate_dashboard_source_binding(root, expected, *, binding=None):
    folder = ROOT / "docs/evidence/issue-1784"
    if binding is None:
        binding = json.loads((folder / "dashboard-source-successor.json").read_text())
    historical = (folder / "historical-dashboard.py.txt").read_bytes()
    current = (root / SOURCE).read_bytes()
    assert binding["schema"] == "dashboard-source-successor/v1"
    assert digest(historical) == binding["historical_source_sha256"] == expected
    assert digest(current) == binding["current_source_sha256"]

    # The new lifecycle panel may grow around the read-failure contract; every
    # protected loader and its fallback must retain exactly the archived AST.
    def loaders(raw):
        nodes = [
            node
            for node in ast.parse(raw).body
            if isinstance(node, ast.FunctionDef) and node.name in SQL + DOMAIN
        ]
        assert len(nodes) == len(SQL + DOMAIN)
        return {node.name: ast.dump(node, include_attributes=False) for node in nodes}

    assert loaders(current) == loaders(historical), "protected loader AST changed"
    assert (
        digest((folder / "historical-dashboard-validator.py.txt").read_bytes())
        == binding["previous_validator_sha256"]
    )
    tool_successor = json.loads(
        (ROOT / "docs/evidence/dependency-closeout-20261022/validator-successor.json").read_text()
    )
    assert tool_successor["schema"] == "dashboard-tool-pin-successor/v1"
    assert tool_successor["previous_validator_sha256"] == binding["current_validator_sha256"]
    pin_successor = synced_tool_pin_successor(python_floor_successor(tool_successor))
    runtime_successor = streamlit_169_runtime_successor(
        uv_exempt_package_successor(
            uv_age_limit_successor(
                streamlit_168_runtime_successor(renovate_runtime_pin_successor(pin_successor))
            )
        )
    )
    assert (
        digest((root / "tests/test_dashboard_read_failure_evidence.py").read_bytes())
        == runtime_successor["current_validator_sha256"]
    )


def python_floor_successor(tool_successor):
    """Owner decision 2026-10-28 (issue 1868): the supported Python floor moves to 3.13."""
    folder = ROOT / "docs/evidence/issue-1868"
    successor = json.loads((folder / "python-floor-successor.json").read_text())
    assert successor["schema"] == "dashboard-python-floor-successor/v1"
    assert successor["previous_validator_sha256"] == tool_successor["current_validator_sha256"]
    assert (
        digest((folder / "previous-validator.py.txt").read_bytes())
        == successor["previous_validator_sha256"]
    )
    assert successor["admitted_changes"] == PYTHON_FLOOR_CHANGES
    return successor


def synced_tool_pin_successor(floor_successor):
    """Issue 1885: exact pins of every synced dev tool, not only the formatters, are tool inputs."""
    folder = ROOT / "docs/evidence/issue-1885"
    successor = json.loads((folder / "synced-tool-pin-successor.json").read_text())
    assert successor["schema"] == "dashboard-synced-tool-pin-successor/v1"
    assert successor["previous_validator_sha256"] == floor_successor["current_validator_sha256"]
    assert (
        digest((folder / "previous-validator.py.txt").read_bytes())
        == successor["previous_validator_sha256"]
    )
    assert successor["synced_dev_tools"] == list(SYNCED_DEV_TOOLS)
    return successor


def renovate_runtime_pin_successor(pin_successor):
    """Issue 1980: Renovate non-major bumps for edgartools and streamlit runtime pins only."""
    folder = ROOT / "docs/evidence/issue-1980"
    successor = renovate_runtime_successor_data()
    assert successor["schema"] == "dashboard-renovate-runtime-pin-successor/v1"
    assert successor["previous_validator_sha256"] == pin_successor["current_validator_sha256"]
    assert (
        digest((folder / "previous-validator.py.txt").read_bytes())
        == successor["previous_validator_sha256"]
    )
    return successor


def renovate_runtime_successor_data():
    return json.loads(
        (ROOT / "docs/evidence/issue-1980/renovate-runtime-pin-successor.json").read_text()
    )


def streamlit_168_runtime_successor(runtime_successor):
    """Issue 2013: Renovate non-major bump of the streamlit runtime pin to 1.68.0 only."""
    folder = ROOT / "docs/evidence/issue-2013"
    successor = streamlit_168_successor_data()
    assert successor["schema"] == "dashboard-renovate-runtime-pin-successor/v1"
    assert successor["previous_validator_sha256"] == runtime_successor["current_validator_sha256"]
    assert (
        digest((folder / "previous-validator.py.txt").read_bytes())
        == successor["previous_validator_sha256"]
    )
    return successor


def uv_age_limit_successor(streamlit_successor):
    """Admit only the [tool.uv] release-age limit that the Workflows dev-tool sync writes."""
    folder = ROOT / "docs/evidence/uv-age-limit-20261228"
    successor = json.loads((folder / "uv-age-limit-successor.json").read_text())
    assert successor["schema"] == "dashboard-uv-age-limit-successor/v1"
    assert successor["previous_validator_sha256"] == streamlit_successor["current_validator_sha256"]
    assert (
        digest((folder / "previous-validator.py.txt").read_bytes())
        == successor["previous_validator_sha256"]
    )
    assert successor["admitted_uv_keys"] == ["exclude-newer", "exclude-newer-package"]
    return successor


def uv_exempt_package_successor(age_limit_successor):
    """Issue 2088: only Workflows-pinned dev tools may appear in exclude-newer-package."""
    folder = ROOT / "docs/evidence/issue-2088"
    successor = json.loads((folder / "uv-exempt-package-successor.json").read_text())
    assert successor["schema"] == "dashboard-uv-exempt-package-successor/v1"
    assert successor["previous_validator_sha256"] == age_limit_successor["current_validator_sha256"]
    assert (
        digest((folder / "previous-validator.py.txt").read_bytes())
        == successor["previous_validator_sha256"]
    )
    assert successor["managed_exempt_packages"] == sorted(UV_MANAGED_EXEMPT_PACKAGES)
    detection = successor["unmanaged_numpy_false_on_origin_main"]
    assert detection == {
        "archive_validator_detects": False,
        "sync_uv_age_limit_detects": False,
    }
    after_fix = successor["unmanaged_numpy_false_after_fix"]
    assert after_fix == {
        "archive_validator_detects": True,
        "sync_uv_age_limit_detects": True,
    }
    assert successor["origin_main_ref"] == "8843c758e6d7a7bbe87b7a06d8b48947b13dc154"
    return successor


def streamlit_169_runtime_successor(exempt_successor):
    """PR 2083: Renovate non-major bump of the streamlit runtime pin to 1.69.0 only."""
    folder = ROOT / "docs/evidence/issue-2083"
    successor = streamlit_169_successor_data()
    assert successor["schema"] == "dashboard-renovate-runtime-pin-successor/v1"
    assert successor["previous_validator_sha256"] == exempt_successor["current_validator_sha256"]
    assert (
        digest((folder / "previous-validator.py.txt").read_bytes())
        == successor["previous_validator_sha256"]
    )
    return successor


def streamlit_169_successor_data():
    return json.loads(
        (ROOT / "docs/evidence/issue-2083/renovate-runtime-pin-successor.json").read_text()
    )


def streamlit_168_successor_data():
    return json.loads(
        (ROOT / "docs/evidence/issue-2013/renovate-runtime-pin-successor.json").read_text()
    )


# Each admitted change is (table path, key, historical value, current value). Nothing else in
# pyproject.toml may differ from the archived input.
PYTHON_FLOOR_CHANGES = [
    [["project"], "requires-python", ">=3.12", ">=3.13"],
    [["tool", "black"], "target-version", ["py312"], ["py313"]],
    [["tool", "ruff"], "target-version", "py312", "py313"],
    [["tool", "mypy"], "python_version", "3.12", "3.13"],
]


def apply_python_floor_changes(project):
    for path, key, before, after in PYTHON_FLOOR_CHANGES:
        table = project
        for part in path:
            table = table[part]
        assert table[key] == before, f"archived {'.'.join(path)}.{key} is not {before!r}"
        table[key] = after
    return project


def apply_renovate_runtime_changes(project):
    dependencies = project["project"]["dependencies"]
    replacements = (
        renovate_runtime_successor_data()["dependency_replacements"]
        + streamlit_168_successor_data()["dependency_replacements"]
        + streamlit_169_successor_data()["dependency_replacements"]
    )
    for before, after in replacements:
        assert before in dependencies, before
        assert dependencies.count(before) == 1, before
        dependencies[dependencies.index(before)] = after
    return project


def case_name(loader):
    test = (
        "test_sql_loader_returns_typed_empty_frame_and_closes_missing_schema"
        if loader in SQL
        else "test_domain_loader_returns_empty_and_closes_after_query_error"
    )
    return f"{test}[{loader}]"


def outcomes(raw):
    result = {}
    for case in ET.fromstring(raw).iter("testcase"):
        node = f"{case.get('classname')}::{case.get('name')}"
        assert node not in result, f"Duplicate test node: {node}"
        assert case.find("error") is None, f"Test error: {node}"
        failure, skip = case.find("failure"), case.find("skipped")
        assert failure is None or skip is None, f"Ambiguous outcome: {node}"
        result[node] = (
            "failure" if failure is not None else "skipped" if skip is not None else "passed"
        )
    return result


@pytest.fixture(scope="module")
def archive():
    with tarfile.open(EVIDENCE / "validation.tar.gz") as bundle:
        members = bundle.getmembers()
        assert len(members) == 96
        assert all(member.isfile() for member in members)
        assert len({member.name for member in members}) == len(members)
        return {member.name: bundle.extractfile(member).read() for member in members}


def test_dashboard_archive_and_current_source_bindings(archive):
    manifest = json.loads((EVIDENCE / "manifest.json").read_text())
    assert digest((EVIDENCE / "validation.tar.gz").read_bytes()) == manifest["archive_sha256"]
    assert set(archive) == set(manifest["members"])
    for name, raw in archive.items():
        assert digest(raw) == manifest["members"][name], name
    assert set(manifest["current_bindings"]) == {SOURCE, TEST, DRIVER}
    for name, expected in manifest["current_bindings"].items():
        if name == SOURCE:
            validate_dashboard_source_binding(ROOT, expected)
        else:
            assert digest((ROOT / name).read_bytes()) == expected, name
    for name, expected in manifest["historical_bindings"].items():
        assert digest(archive[f"source/{name}"]) == expected, name
        if name == SOURCE:
            assert (
                archive[f"source/{name}"]
                == (ROOT / "docs/evidence/issue-1784/historical-dashboard.py.txt").read_bytes()
            )
        elif name == TEST:
            assert archive[f"source/{name}"] == (ROOT / name).read_bytes(), name
    proof = json.loads(archive["mutations/controls.json"])
    assert proof["caller_identity"] == {
        name: manifest["current_bindings"][name] for name in (SOURCE, TEST)
    }
    assert (
        proof["replay_sha256"]
        == manifest["historical_bindings"][
            "docs/evidence/issue-1750-dashboard-read-failures/replay.py"
        ]
    )


def test_dashboard_review_recovery_archive_and_six_current_inputs():
    recovery = EVIDENCE / "review-recovery-20261012"
    manifest = json.loads((recovery / "manifest.json").read_text())
    proof = recovery / "proof.tar.gz"
    assert digest(proof.read_bytes()) == manifest["archive_sha256"]
    with tarfile.open(proof) as bundle:
        members = bundle.getmembers()
        assert len(members) == len(manifest["members"]) == 88
        assert all(member.isfile() for member in members)
        assert len({member.name for member in members}) == len(members)
        assert {member.name for member in members} == set(manifest["members"])
        for member in members:
            raw = bundle.extractfile(member).read()
            assert len(raw) == manifest["members"][member.name]["bytes"], member.name
            assert digest(raw) == manifest["members"][member.name]["sha256"], member.name
    assert set(manifest["current_inputs"]) == {
        SOURCE,
        TEST,
        DRIVER,
        "tests/test_dashboard_read_failure_replay.py",
        "tests/test_dashboard_read_failure_evidence.py",
        "pyproject.toml",
    }
    validate_review_recovery_current_inputs(ROOT, manifest)


@pytest.mark.parametrize("loader", SQL + DOMAIN)
def test_dashboard_ten_intended_red_and_restored_green_pairs(archive, loader):
    controls = json.loads(archive["mutations/controls.json"])["controls"]
    expected_nodes = {f"{TEST}::{case_name(name)}" for name in SQL + DOMAIN}
    assert len(controls) == 10
    assert {control["node"] for control in controls} == expected_nodes
    control = next(
        control for control in controls if control["node"] == f"{TEST}::{case_name(loader)}"
    )
    original = archive[f"mutations/{loader}-original.py"]
    mutant = archive[f"mutations/{loader}-mutant.py"]
    assert original == archive[f"source/{SOURCE}"]
    assert digest(original) == control["original_sha256"] == control["restored_sha256"]
    assert digest(mutant) == control["mutant_sha256"] != digest(original)

    # Independently limit each mutation to the selected production error fallback.
    function = next(
        node
        for node in ast.parse(original).body
        if isinstance(node, ast.FunctionDef) and node.name == loader
    )
    handlers = [node for node in ast.walk(function) if isinstance(node, ast.ExceptHandler)]
    assert len(handlers) == 1
    fallback = handlers[0].body[0]
    assert isinstance(fallback, ast.Assign)
    replacement = (
        'df = pd.DataFrame({"unexpected": [1]})'
        if loader in SQL
        else 'return pd.DataFrame({"unexpected": [1]})'
    )
    lines = original.decode().splitlines(keepends=True)
    expected_mutant = (
        "".join(lines[: fallback.lineno - 1])
        + " " * fallback.col_offset
        + replacement
        + "\n"
        + "".join(lines[fallback.end_lineno :])
    ).encode()
    assert mutant == expected_mutant
    assert control["red"]["cwd"] == control["green"]["cwd"]
    for phase, expected_exit, status in (("red", 1, "failure"), ("green", 0, "passed")):
        prefix = f"mutations/{loader}-{phase}"
        receipt = json.loads(archive[f"{prefix}.json"])
        assert receipt == control[phase]
        assert receipt["exit"] == expected_exit
        assert receipt["argv"][1:4] == ["-m", "pytest", control["node"]]
        xml_arg = next(arg for arg in receipt["argv"] if arg.startswith("--junitxml="))
        assert Path(xml_arg.split("=", 1)[1]).name == f"{loader}-{phase}.xml"
        xml = archive[f"{prefix}.xml"]
        assert outcomes(xml) == {
            f"tests.test_dashboard_loader_failures::{case_name(loader)}": status
        }
        suite = ET.fromstring(xml).find("testsuite")
        assert {key: suite.get(key) for key in ("tests", "errors", "failures", "skipped")} == {
            "tests": "1",
            "errors": "0",
            "failures": str(expected_exit),
            "skipped": "0",
        }
        if phase == "red":
            failure = suite.find("testcase/failure")
            assert failure.get("message", "").startswith("assert False")
            assert ">       assert result.empty" in failure.text
            assert "AssertionError" in failure.text
        assert archive[f"{prefix}.log"], "Missing raw pytest output"


def test_dashboard_current_replay_proves_ten_pairs_and_refuses_output_reuse(tmp_path):
    """Exercise the real driver and production mutants, independently of saved receipts."""
    bound_files = (SOURCE, TEST, DRIVER)
    before = {name: (ROOT / name).read_bytes() for name in bound_files}
    output = tmp_path / "fresh-proof"
    argv = [sys.executable, str(ROOT / DRIVER), "--output", str(output)]
    run = subprocess.run(argv, cwd=ROOT, capture_output=True, text=True, timeout=300, check=False)
    assert run.returncode == 0, run.stdout + run.stderr
    assert "ten intended assertion RED1/restored GREEN0 pairs" in run.stdout
    receipts = {path.name: path.read_bytes() for path in output.iterdir()}
    fresh = {f"mutations/{name}": raw for name, raw in receipts.items()}
    fresh[f"source/{SOURCE}"] = before[SOURCE]
    controls = json.loads(receipts["controls.json"])
    assert controls["caller_identity"] == {name: digest(before[name]) for name in (SOURCE, TEST)}
    assert controls["replay_sha256"] == digest(before[DRIVER])
    for loader in SQL + DOMAIN:
        test_dashboard_ten_intended_red_and_restored_green_pairs(fresh, loader)

    reuse = subprocess.run(argv, cwd=ROOT, capture_output=True, text=True, timeout=30, check=False)
    assert reuse.returncode == 1
    assert "FileExistsError" in reuse.stderr
    assert "PASS:" not in reuse.stdout
    assert {path.name: path.read_bytes() for path in output.iterdir()} == receipts
    assert {name: (ROOT / name).read_bytes() for name in bound_files} == before


def test_dashboard_archived_full_suites_preserve_all_old_outcomes(archive):
    comparison = json.loads((EVIDENCE / "comparison.json").read_text())
    baseline = outcomes(archive["md-baseline-junit.xml"])
    candidate = outcomes(archive["md-candidate-junit.xml"])
    assert set(baseline) <= set(candidate)
    assert {node: candidate[node] for node in baseline} == baseline
    added = {node: status for node, status in candidate.items() if node not in baseline}
    assert (
        added
        == comparison["new_nodes"]
        == {
            f"tests.test_dashboard_loader_failures::{case_name(loader)}": "passed"
            for loader in SQL + DOMAIN
        }
    )
    assert comparison["old_outcome_changes"] == {}
    for phase, results, passed in (("baseline", baseline, 1959), ("candidate", candidate, 1969)):
        assert (
            Counter(results.values())
            == comparison[f"{phase}_outcomes"]
            == {
                "passed": passed,
                "failure": 24,
                "skipped": 21,
            }
        )
        command = json.loads(archive[f"md-{phase}-command.json"])
        assert command["exit"] == 1
        assert command["argv"][1:5] == ["-m", "pytest", "tests", "-q"]
        assert "--cov" in command["argv"]
        assert command["checkout_base"] == comparison["base_head"]
    assert all(
        node.startswith("tests.test_ui_auth::")
        for node, status in baseline.items()
        if status == "failure"
    )


def test_dashboard_archived_statement_coverage_preserves_every_old_line(archive):
    comparison = json.loads((EVIDENCE / "comparison.json").read_text())
    baseline = json.loads(archive["md-baseline-coverage.json"])
    candidate = json.loads(archive["md-candidate-coverage.json"])
    assert set(baseline["files"]) == set(candidate["files"])
    assert len(candidate["files"]) == comparison["source_file_count"] == 117
    assert comparison["identical_source_universe"] is True
    assert comparison["same_exclusions"] is True
    assert comparison["covered_line_regressions"] == {}
    assert comparison["coverage_branch_measured"] is False
    gained = {}
    for name, old in baseline["files"].items():
        new = candidate["files"][name]
        assert set(old["executed_lines"]) <= set(new["executed_lines"]), name
        assert old["excluded_lines"] == new["excluded_lines"], name
        assert set(old["executed_lines"] + old["missing_lines"]) == set(
            new["executed_lines"] + new["missing_lines"]
        ), name
        added = set(new["executed_lines"]) - set(old["executed_lines"])
        if added:
            gained[name] = added
    assert set(gained) == {SOURCE}
    assert len(gained[SOURCE]) == 20
    for phase, data, covered, percent in (
        ("baseline", baseline, 12447, 86.98721085),
        ("candidate", candidate, 12467, 87.12698302),
    ):
        assert data["meta"]["branch_coverage"] is False
        totals = data["totals"]
        assert totals == comparison[phase]
        assert totals["covered_lines"] == covered
        assert totals["num_statements"] == 14309
        assert totals["excluded_lines"] == 82
        assert round(totals["percent_covered"], 8) == percent
        assert totals["percent_covered"] == pytest.approx(100 * covered / 14309)
        assert sum(len(file["executed_lines"]) for file in data["files"].values()) == covered
        assert sum(len(file["missing_lines"]) for file in data["files"].values()) == 14309 - covered
        assert sum(len(file["excluded_lines"]) for file in data["files"].values()) == 82


def test_dashboard_archived_reuse_refusal_and_black_receipt(archive):
    refusal = json.loads(archive["md-reuse.json"])
    assert refusal["exit"] == 1
    assert "FileExistsError" in refusal["stderr"]
    assert "output.mkdir(parents=True, exist_ok=False)" in refusal["stderr"]
    assert refusal["original_evidence_hashes_unchanged"] is True
    assert refusal["production_bytes_unchanged"] is True
    assert "409 files would be left unchanged." in archive["md-black.log"].decode()


# Dev tools whose exact pins the Workflows dev-tool sync (autofix-versions.env) rewrites. Issue
# 1885: the sync bumps mypy and pytest as well as the formatters, so every synced pin is a
# version-only tool input. Longer names first so "pytest-cov" is not read as "pytest".
SYNCED_DEV_TOOLS = ("black", "ruff", "coverage", "mypy", "pytest-cov", "pytest")
SYNCED_DEV_TOOL_PATTERN = "(" + "|".join(re.escape(name) for name in SYNCED_DEV_TOOLS) + ")"
# Must match scripts/sync_dev_dependencies.py UV_EXCLUDE_NEWER_EXEMPT package names.
UV_MANAGED_EXEMPT_PACKAGES = frozenset(
    {
        "black",
        "coverage",
        "docformatter",
        "hypothesis",
        "isort",
        "mypy",
        "pytest",
        "pytest-cov",
        "pytest-xdist",
        "ruff",
    }
)
UV_MANAGED_EXCLUDE_NEWER = "3 days"


def normalized_dashboard_project(raw):
    """Only exact version values of the synced dev tools are mutable tool inputs."""
    project = tomllib.loads(raw.decode())
    dependencies = project["project"]["optional-dependencies"]["dev"]
    seen = set()
    normalized = []
    for value in dependencies:
        tool = re.match(SYNCED_DEV_TOOL_PATTERN + r"(?=[^A-Za-z0-9_-]|$)", value, re.IGNORECASE)
        if tool:
            name = tool.group(1).lower()
            assert name not in seen, f"Duplicate tool requirement: {name}"
            seen.add(name)
            # The retained/current contract uses plain numeric release pins.
            # Other operators, URLs, extras, markers or wildcard pins are not
            # an allowed version-only change to that historical input.
            assert re.fullmatch(
                SYNCED_DEV_TOOL_PATTERN + r"==[0-9]+(?:\.[0-9]+){1,3}", value, re.IGNORECASE
            ), name
            normalized.append(name + "==0")
        else:
            normalized.append(value)
    assert seen == set(SYNCED_DEV_TOOLS)
    project["project"]["optional-dependencies"]["dev"] = normalized
    return without_uv_age_limit(project)


def without_uv_age_limit(project):
    """Drop the managed release-age limit. It only decides which releases a lock refresh may take."""
    uv = project.get("tool", {}).get("uv", {})
    if "exclude-newer" in uv or "exclude-newer-package" in uv:
        limit = uv.pop("exclude-newer", None)
        exempt = uv.pop("exclude-newer-package", {})
        assert limit == UV_MANAGED_EXCLUDE_NEWER, limit
        unknown = set(exempt) - UV_MANAGED_EXEMPT_PACKAGES
        assert not unknown, exempt
        assert all(value is False for value in exempt.values()), exempt
    return project


def _dashboard_project_with_numpy_exempt():
    project = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    uv = project.setdefault("tool", {}).setdefault("uv", {})
    uv["exclude-newer"] = "3 days"
    exempt = dict(uv.get("exclude-newer-package", {}))
    exempt["numpy"] = False
    uv["exclude-newer-package"] = exempt
    return project


def _load_archived_validator_module():
    path = ROOT / "docs/evidence/issue-2088/previous-validator.py.txt"
    loader = importlib.machinery.SourceFileLoader("dashboard_validator_pre_2088", str(path))
    spec = importlib.util.spec_from_loader(loader.name, loader)
    module = importlib.util.module_from_spec(spec)
    loader.exec_module(module)
    return module


def _origin_main_sync_uv_age_limit_would_change(
    current_limit: str | None,
    current_exempt: dict[str, object],
    managed_exempt: tuple[str, ...],
) -> bool:
    """Early-return logic from origin/main scripts/sync_dev_dependencies.py before #2088."""
    missing = [name for name in managed_exempt if current_exempt.get(name) is not False]
    return not (current_limit == "3 days" and not missing)


def validate_review_recovery_current_inputs(root, manifest):
    successor = ROOT / "docs/evidence/issue-1773-dev-tool-archive-bindings"
    binding = json.loads((successor / "current-bindings.json").read_text())
    assert binding["schema"] == "dashboard-review-recovery-successor/v1"
    recovery_manifest = EVIDENCE / "review-recovery-20261012/manifest.json"
    assert digest(recovery_manifest.read_bytes()) == binding["historical_manifest_sha256"]
    mutable = {"pyproject.toml", "tests/test_dashboard_read_failure_evidence.py"}
    for name, expected in manifest["current_inputs"].items():
        if name == SOURCE:
            validate_dashboard_source_binding(root, expected)
        elif name not in mutable:
            assert digest((root / name).read_bytes()) == expected, name
    for name, snapshot in [
        ("pyproject.toml", "historical-pyproject.toml"),
        ("tests/test_dashboard_read_failure_evidence.py", "historical-validator.py"),
    ]:
        assert digest((successor / snapshot).read_bytes()) == manifest["current_inputs"][name]
    dependency_successor = json.loads(
        (ROOT / "docs/evidence/issue-1782/dependency-successor.json").read_text()
    )
    assert dependency_successor["schema"] == "dashboard-dependency-successor/v1"
    assert dependency_successor["previous_validator_sha256"] == binding["current_validator_sha256"]
    assert dependency_successor["dependency_additions"] == ["sqlglot>=28.10.1,<29"]
    source_successor = json.loads(
        (ROOT / "docs/evidence/issue-1784/dashboard-source-successor.json").read_text()
    )
    assert (
        source_successor["previous_validator_sha256"]
        == dependency_successor["current_validator_sha256"]
    )
    tool_successor = json.loads(
        (ROOT / "docs/evidence/dependency-closeout-20261022/validator-successor.json").read_text()
    )
    assert tool_successor["schema"] == "dashboard-tool-pin-successor/v1"
    assert (
        tool_successor["previous_validator_sha256"] == source_successor["current_validator_sha256"]
    )
    pin_successor = synced_tool_pin_successor(python_floor_successor(tool_successor))
    runtime_successor = streamlit_169_runtime_successor(
        uv_exempt_package_successor(
            uv_age_limit_successor(
                streamlit_168_runtime_successor(renovate_runtime_pin_successor(pin_successor))
            )
        )
    )
    assert (
        digest((root / "tests/test_dashboard_read_failure_evidence.py").read_bytes())
        == runtime_successor["current_validator_sha256"]
    )
    current = normalized_dashboard_project((root / "pyproject.toml").read_bytes())
    historical = apply_renovate_runtime_changes(
        apply_python_floor_changes(
            normalized_dashboard_project((successor / "historical-pyproject.toml").read_bytes())
        )
    )
    # The original archived inputs remain immutable. This successor admits only
    # the explicitly reviewed SQL parser addition, preserving every other field
    # and the original mypy/formatter validation above.
    dependencies = current["project"]["dependencies"]
    for addition in dependency_successor["dependency_additions"]:
        assert addition not in historical["project"]["dependencies"]
        assert dependencies.count(addition) == 1
        dependencies.remove(addition)
    assert current == historical


def test_review_recovery_accepts_generated_formatter_pins_without_rewriting_history():
    folder = ROOT / "docs/evidence/issue-1773-dev-tool-archive-bindings"
    raw = (folder / "generated-pyproject.toml").read_bytes()
    provenance = json.loads((folder / "generated-provenance.json").read_text())
    assert len(raw) == provenance["bytes"]
    assert digest(raw) == provenance["sha256"]
    assert normalized_dashboard_project(raw) == normalized_dashboard_project(
        (folder / "historical-pyproject.toml").read_bytes()
    )


def test_review_recovery_accepts_exact_coverage_pin_without_other_project_changes():
    folder = ROOT / "docs/evidence/issue-1773-dev-tool-archive-bindings"
    raw = (folder / "historical-pyproject.toml").read_text()
    dependencies = tomllib.loads(raw)["project"]["optional-dependencies"]["dev"]
    pin = next(value for value in dependencies if value.startswith("coverage=="))
    version = [int(part) for part in pin.split("==", 1)[1].split(".")]
    version[-1] += 1
    replacement = "coverage==" + ".".join(str(part) for part in version)
    changed = raw.replace(pin, replacement)
    assert changed != raw
    assert normalized_dashboard_project(changed.encode()) == normalized_dashboard_project(
        raw.encode()
    )


@pytest.mark.parametrize(
    "package,mutation",
    [
        ("project-name", "rename"),
        ("pytest-asyncio", "pin"),
        ("pytest", "range"),
        ("mypy", "wildcard"),
        ("pytest-cov", "extras"),
        ("black", "range"),
        ("ruff", "wildcard"),
        ("black", "extras"),
        ("coverage", "range"),
        ("coverage", "wildcard"),
        ("coverage", "extras"),
    ],
)
def test_review_recovery_rejects_non_formatter_or_non_exact_changes(package, mutation):
    folder = ROOT / "docs/evidence/issue-1773-dev-tool-archive-bindings"
    original = (folder / "generated-pyproject.toml").read_text()
    if package == "project-name":
        old, new = 'name = "manager-database"', 'name = "different-product"'
    elif package == "pytest-asyncio":
        dependencies = tomllib.loads(original)["project"]["optional-dependencies"]["dev"]
        entry = next(value for value in dependencies if value.split("[", 1)[0] == package)
        synthetic = ".".join(str(len(part)) for part in package.split("-"))
        pinned = package + "==" + synthetic
        old, new = json.dumps(entry), json.dumps(pinned)
    else:
        dependencies = tomllib.loads(original)["project"]["optional-dependencies"]["dev"]
        pin = next(value for value in dependencies if value.startswith(package + "=="))
        version = pin.split("==", 1)[1]
        replacements = {
            "version": package + "==" + version + "0",
            "range": package + ">=" + version,
            "wildcard": package + "==" + version.rsplit(".", 1)[0] + ".*",
            "extras": package + "[extra]==" + version,
        }
        old, new = json.dumps(pin), json.dumps(replacements[mutation])
    assert old in original
    with pytest.raises(AssertionError):
        assert normalized_dashboard_project(
            original.replace(old, new).encode()
        ) == normalized_dashboard_project((folder / "historical-pyproject.toml").read_bytes())


# The exact pin bumps carried by dev-tool sync PR #1884 (issue 1885), which this validator rejected.
SYNC_PR_1884_BUMPS = {"mypy": "2.4.1", "pytest": "9.2.0", "coverage": "7.17.1"}


@pytest.mark.parametrize("pytest_cov_bump", [False, True])
def test_review_recovery_accepts_synced_dev_tool_pin_bumps(tmp_path, pytest_cov_bump):
    manifest = json.loads((EVIDENCE / "review-recovery-20261012/manifest.json").read_text())
    for name in manifest["current_inputs"]:
        target = tmp_path / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes((ROOT / name).read_bytes())
    project = tmp_path / "pyproject.toml"
    raw = project.read_text()
    dependencies = tomllib.loads(raw)["project"]["optional-dependencies"]["dev"]
    for tool, version in SYNC_PR_1884_BUMPS.items():
        pin = next(value for value in dependencies if value.startswith(tool + "=="))
        assert raw.count(json.dumps(pin)) == 1
        raw = raw.replace(json.dumps(pin), json.dumps(tool + "==" + version))
    if pytest_cov_bump:
        pin = next(value for value in dependencies if value.startswith("pytest-cov=="))
        version_str = pin.split("==", 1)[1]
        version_parts = version_str.split(".")
        new_version = ".".join(version_parts[:-1] + [str(int(version_parts[-1]) + 1)])
        new_pin = "pytest-cov==" + new_version
        assert raw.count(json.dumps(pin)) == 1
        raw = raw.replace(json.dumps(pin), json.dumps(new_pin))
    project.write_text(raw)
    validate_review_recovery_current_inputs(tmp_path, manifest)


UV_AGE_LIMIT = 'exclude-newer = "3 days"\nexclude-newer-package = { "ruff" = false }\n'


@pytest.mark.parametrize(
    "settings,accepted",
    [
        (UV_AGE_LIMIT, True),
        (UV_AGE_LIMIT.replace("3 days", "2026-01-01"), False),
        (UV_AGE_LIMIT.replace("3 days", "1 days"), False),
        (UV_AGE_LIMIT.replace("3 days", "365 days"), False),
        (UV_AGE_LIMIT.replace("false", '"2020-01-01"'), False),
        ('exclude-newer-package = { "ruff" = false }\n', False),
        (
            UV_AGE_LIMIT.replace("}", ', "numpy" = false }'),
            False,
        ),
        (UV_AGE_LIMIT + 'index-strategy = "unsafe-best-match"\n', False),
    ],
)
def test_review_recovery_admits_only_the_uv_age_limit(settings, accepted):
    raw = (ROOT / "pyproject.toml").read_bytes()
    expected = normalized_dashboard_project(raw)
    uv = tomllib.loads(raw.decode())["tool"]["uv"]
    text = raw.decode()
    if "exclude-newer" in uv:
        lines = text.splitlines(keepends=True)
        text = "".join(line for line in lines if not line.startswith("exclude-newer"))
        text = text.replace("[tool.uv]\n", "[tool.uv]\n" + settings)
    else:
        text += "\n[tool.uv]\n" + settings
    if accepted:
        assert normalized_dashboard_project(text.encode()) == expected
        return
    with pytest.raises(AssertionError):
        assert normalized_dashboard_project(text.encode()) == expected


@pytest.mark.parametrize("changed", [SOURCE, "tests/test_dashboard_read_failure_evidence.py"])
def test_review_recovery_retains_live_product_and_validator_bindings(tmp_path, changed):
    manifest = json.loads((EVIDENCE / "review-recovery-20261012/manifest.json").read_text())
    for name in manifest["current_inputs"]:
        target = tmp_path / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes((ROOT / name).read_bytes())
    target = tmp_path / changed
    target.write_bytes(target.read_bytes() + b"\n# unreviewed change\n")
    with pytest.raises(AssertionError):
        validate_review_recovery_current_inputs(tmp_path, manifest)


@pytest.mark.parametrize(
    "extra,accepted",
    [
        ("", True),
        (r"|(^|.*/)docs/evidence/issue-1750-chat-lifecycle/replay\.py$", False),
        (r"|(^|.*/)api/chat\.py$", False),
        (r"|(^|.*/)docs/evidence/.*", False),
    ],
)
def test_review_recovery_limits_mypy_exclusion_changes(tmp_path, extra, accepted):
    manifest = json.loads((EVIDENCE / "review-recovery-20261012/manifest.json").read_text())
    for name in manifest["current_inputs"]:
        target = tmp_path / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes((ROOT / name).read_bytes())
    project = tmp_path / "pyproject.toml"
    raw = project.read_text()
    historical = tomllib.loads(raw)["tool"]["mypy"]["exclude"]
    original = "exclude = " + json.dumps(historical)
    assert raw.count(original) == 1
    project.write_text(raw.replace(original, "exclude = " + json.dumps(historical + extra)))
    if accepted:
        validate_review_recovery_current_inputs(tmp_path, manifest)
    else:
        with pytest.raises(AssertionError):
            validate_review_recovery_current_inputs(tmp_path, manifest)


@pytest.mark.parametrize("replacement", ["", "sqlglot>=29,<30", "sqlglot>=28.10.1,<29,unknown==1"])
def test_review_recovery_dependency_successor_rejects_undeclared_changes(tmp_path, replacement):
    manifest = json.loads((EVIDENCE / "review-recovery-20261012/manifest.json").read_text())
    for name in manifest["current_inputs"]:
        target = tmp_path / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes((ROOT / name).read_bytes())
    project = tmp_path / "pyproject.toml"
    project.write_text(project.read_text().replace("sqlglot>=28.10.1,<29", replacement))
    with pytest.raises(AssertionError):
        validate_review_recovery_current_inputs(tmp_path, manifest)


def test_campaign_source_successor_rejects_unbound_edits(tmp_path):
    manifest = json.loads((EVIDENCE / "review-recovery-20261012/manifest.json").read_text())
    for name in manifest["current_inputs"]:
        target = tmp_path / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes((ROOT / name).read_bytes())
    source = tmp_path / SOURCE
    original = source.read_bytes()
    source.write_bytes(original + b"\n# unbound change\n")
    with pytest.raises(AssertionError):
        validate_review_recovery_current_inputs(tmp_path, manifest)
    source.write_bytes(original)
    validate_review_recovery_current_inputs(tmp_path, manifest)


def test_campaign_source_successor_rejects_digest_bound_loader_edit(tmp_path):
    folder = ROOT / "docs/evidence/issue-1784"
    binding = json.loads((folder / "dashboard-source-successor.json").read_text())
    for name in (SOURCE, "tests/test_dashboard_read_failure_evidence.py"):
        target = tmp_path / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes((ROOT / name).read_bytes())
    source = tmp_path / SOURCE
    original = source.read_bytes()
    edited = original.replace(b"rows = []", b"rows = [1]", 1)
    assert edited != original
    source.write_bytes(edited)
    binding["current_source_sha256"] = digest(edited)
    with pytest.raises(AssertionError, match="protected loader AST changed"):
        validate_dashboard_source_binding(
            tmp_path, binding["historical_source_sha256"], binding=binding
        )


def test_sync_uv_age_limit_detects_unmanaged_numpy_exemption(tmp_path):
    sys.path.insert(0, str(ROOT / "scripts"))
    from sync_dev_dependencies import sync_uv_age_limit

    project = tmp_path / "pyproject.toml"
    project.write_text((ROOT / "pyproject.toml").read_text())
    raw = project.read_text()
    project.write_text(
        raw.replace('"hypothesis" = false }', '"hypothesis" = false, "numpy" = false }')
    )
    changes, errors = sync_uv_age_limit(project, apply=False)
    assert not errors
    assert changes
    assert any("numpy" in change for change in changes)

    changes, errors = sync_uv_age_limit(project, apply=True)
    assert not errors
    assert changes
    uv = tomllib.loads(project.read_text(encoding="utf-8"))["tool"]["uv"]
    assert "numpy" not in uv["exclude-newer-package"]
    assert uv["exclude-newer-package"] == dict.fromkeys(UV_MANAGED_EXEMPT_PACKAGES, False)
    assert uv["exclude-newer"] == UV_MANAGED_EXCLUDE_NEWER
    changes, errors = sync_uv_age_limit(project, apply=False)
    assert changes == []
    assert errors == []


def test_issue_2088_on_main_archive_validator_did_not_reject_numpy_false():
    """On origin/main, without_uv_age_limit only checked exemption values, not package names."""
    archived = _load_archived_validator_module()
    project = copy.deepcopy(_dashboard_project_with_numpy_exempt())
    archived.without_uv_age_limit(project)


def test_issue_2088_archive_validator_rejects_unmanaged_numpy_false():
    project = copy.deepcopy(_dashboard_project_with_numpy_exempt())
    with pytest.raises(AssertionError):
        without_uv_age_limit(project)


def test_issue_2088_on_main_sync_left_numpy_exemption_undetected():
    """On origin/main, sync_uv_age_limit no-oped when only unmanaged numpy=false was extra."""
    sys.path.insert(0, str(ROOT / "scripts"))
    from sync_dev_dependencies import UV_EXCLUDE_NEWER_EXEMPT

    uv = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))["tool"]["uv"]
    current_exempt = dict(uv["exclude-newer-package"])
    current_exempt["numpy"] = False
    missing = [name for name in UV_EXCLUDE_NEWER_EXEMPT if current_exempt.get(name) is not False]
    assert not missing
    assert "numpy" in current_exempt
    assert not _origin_main_sync_uv_age_limit_would_change(
        uv["exclude-newer"], current_exempt, UV_EXCLUDE_NEWER_EXEMPT
    )


def test_issue_2088_records_separate_origin_main_numpy_detection():
    """Successor metadata records archive-validator vs sync detection on origin/main separately."""
    folder = ROOT / "docs/evidence/issue-2088"
    successor = json.loads((folder / "uv-exempt-package-successor.json").read_text())
    recorded = successor["unmanaged_numpy_false_on_origin_main"]
    project = copy.deepcopy(_dashboard_project_with_numpy_exempt())
    archived = _load_archived_validator_module()
    validator_detects = False
    try:
        archived.without_uv_age_limit(project)
    except AssertionError:
        validator_detects = True
    sys.path.insert(0, str(ROOT / "scripts"))
    from sync_dev_dependencies import UV_EXCLUDE_NEWER_EXEMPT

    project = _dashboard_project_with_numpy_exempt()
    uv = project["tool"]["uv"]
    sync_detects = _origin_main_sync_uv_age_limit_would_change(
        uv["exclude-newer"], uv["exclude-newer-package"], UV_EXCLUDE_NEWER_EXEMPT
    )
    assert recorded["archive_validator_detects"] is validator_detects
    assert recorded["sync_uv_age_limit_detects"] is sync_detects


def test_issue_2088_records_separate_post_fix_numpy_detection(tmp_path):
    """Successor metadata records archive-validator vs sync detection after #2088 separately."""
    folder = ROOT / "docs/evidence/issue-2088"
    successor = json.loads((folder / "uv-exempt-package-successor.json").read_text())
    recorded = successor["unmanaged_numpy_false_after_fix"]
    project = copy.deepcopy(_dashboard_project_with_numpy_exempt())
    validator_detects = False
    try:
        without_uv_age_limit(project)
    except AssertionError:
        validator_detects = True
    sys.path.insert(0, str(ROOT / "scripts"))
    from sync_dev_dependencies import sync_uv_age_limit

    pyproject = tmp_path / "pyproject.toml"
    base = (ROOT / "pyproject.toml").read_text()
    pyproject.write_text(
        base.replace('"hypothesis" = false }', '"hypothesis" = false, "numpy" = false }')
    )
    changes, errors = sync_uv_age_limit(pyproject, apply=False)
    assert not errors
    sync_detects = bool(changes) and any("numpy" in change for change in changes)
    assert recorded["archive_validator_detects"] is validator_detects
    assert recorded["sync_uv_age_limit_detects"] is sync_detects


def test_issue_2088_deliberate_break_regression_red_before_green_after():
    """Deliberate-break contract for test_issue_2088_archive_validator_rejects_unmanaged_numpy_false.

    Substituting the archived pre-fix ``without_uv_age_limit`` makes that regression test fail
    (DID NOT RAISE). The fixed validator rejects unmanaged ``numpy=false`` here.
    """
    project = copy.deepcopy(_dashboard_project_with_numpy_exempt())
    archived = _load_archived_validator_module()
    archived.without_uv_age_limit(copy.deepcopy(project))
    with pytest.raises(AssertionError):
        without_uv_age_limit(copy.deepcopy(project))
