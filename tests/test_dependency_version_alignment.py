"""Ensure the lock file captures every dependency declared in pyproject.toml."""

from __future__ import annotations

import re
import tomllib
from pathlib import Path

_OPERATORS = ("==", ">=", "<=", "~=", "!=", ">", "<", "===")
_ACTIVE_INSTALL_SOURCE_GLOBS = (
    ".github/workflows/*.yml",
    "README*.md",
    "docs/**/*.md",
)
_STALE_REQUIREMENTS_INSTALL = re.compile(r"\bpip\s+install\s+-r\s+(?:\./)?requirements\.txt\b")


def _logical_lines(text: str) -> list[tuple[int, str]]:
    lines: list[tuple[int, str]] = []
    start_line = 1
    current: list[str] = []

    for line_number, raw_line in enumerate(text.splitlines(), 1):
        stripped = raw_line.rstrip()
        if not current:
            start_line = line_number
        if stripped.endswith("\\"):
            current.append(stripped[:-1])
            continue
        current.append(stripped)
        lines.append((start_line, re.sub(r"\s+", " ", " ".join(current)).strip()))
        current = []

    if current:
        lines.append((start_line, re.sub(r"\s+", " ", " ".join(current)).strip()))

    return lines


def _split_spec(raw: str) -> str:
    entry = raw.strip().strip(",").strip('"')
    # Direct references ("name @ git+https://...") declare the package name before
    # the " @ "; there is no version operator to split on.
    if " @ " in entry:
        name, _ = entry.split(" @ ", 1)
        return name.strip().split("[")[0]
    for operator in _OPERATORS:
        if operator in entry:
            name, _ = entry.split(operator, 1)
            return name.strip().split("[")[0]
    return entry.strip().split("[")[0]


def _load_lock_versions(path: Path) -> dict[str, str]:
    versions: dict[str, str] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        if stripped.startswith("--"):
            continue
        # Direct references in the lock ("name @ git+https://...") have no pinned
        # "==" version; record them so the presence check still passes.
        if " @ " in stripped:
            name, _ = stripped.split(" @ ", 1)
            versions[name.strip().lower()] = "<direct-reference>"
            continue
        if "==" not in stripped:
            continue
        name, version = stripped.split("==", 1)
        versions[name.lower()] = version
    return versions


def test_all_pyproject_dependencies_are_in_lock() -> None:
    pyproject = tomllib.loads(Path("pyproject.toml").read_text(encoding="utf-8"))
    project = pyproject.get("project", {})

    declared = set()
    for entry in project.get("dependencies", []):
        declared.add(_split_spec(entry).lower())

    for group in project.get("optional-dependencies", {}).values():
        for entry in group:
            declared.add(_split_spec(entry).lower())

    # Packages intentionally excluded from the lock via uv's no-emit-package
    # (monorepo deps consumed from an unpinned @main git URL, e.g.
    # app-baseline-kit) are not expected to be pinned in requirements.lock.
    no_emit = {
        _split_spec(name).lower()
        for name in pyproject.get("tool", {})
        .get("uv", {})
        .get("pip", {})
        .get("no-emit-package", [])
    }
    declared -= no_emit

    lock_versions = _load_lock_versions(Path("requirements.lock"))

    missing = []
    for dependency in sorted(declared):
        normalised = dependency.replace("-", "_")
        if dependency not in lock_versions and normalised not in lock_versions:
            missing.append(dependency)

    assert not missing, "requirements.lock is missing pinned versions for: " + ", ".join(missing)


def test_active_install_instructions_do_not_use_legacy_requirements_txt() -> None:
    offenders: list[str] = []

    for pattern in _ACTIVE_INSTALL_SOURCE_GLOBS:
        for path in Path(".").glob(pattern):
            if not path.is_file():
                continue
            for line_number, line in _logical_lines(path.read_text(encoding="utf-8")):
                if _STALE_REQUIREMENTS_INSTALL.search(line):
                    offenders.append(f"{path}:{line_number}")

    assert not offenders, (
        "Active workflows/docs must install from pyproject.toml, not legacy "
        f"requirements.txt: {', '.join(offenders)}"
    )


def test_legacy_requirements_install_scan_handles_shell_variants() -> None:
    logical_lines = _logical_lines("""
python -m pip install \\
  -r ./requirements.txt
python -m pip install -r tools/requirements-llm.txt
""".strip())

    matches = [
        line_number
        for line_number, line in logical_lines
        if _STALE_REQUIREMENTS_INSTALL.search(line)
    ]

    assert matches == [1]


def test_container_requirements_list_every_runtime_dependency() -> None:
    """api/ and ui/ Dockerfiles install requirements.txt, not pyproject.toml.

    A dependency added only to pyproject.toml passes CI and then crashes the
    container at import time. Direct git references are excluded: the slim base
    image has no git.
    """
    root = Path(__file__).resolve().parents[1]
    project = tomllib.loads((root / "pyproject.toml").read_text(encoding="utf-8"))["project"]
    listed = {
        _split_spec(line.split("#", 1)[0])
        for line in (root / "requirements.txt").read_text(encoding="utf-8").splitlines()
        if line.split("#", 1)[0].strip()
    }
    missing = [
        entry
        for entry in project["dependencies"]
        if " @ " not in entry and _split_spec(entry) not in listed
    ]

    assert not missing, f"requirements.txt is missing runtime dependencies: {missing}"
