"""Regression for #2037: loop variables must not shadow imported names (ruff F402).

ruff 0.17.7 began reporting F402 for ``for call, ... in zip(...)`` in
``tests/test_issue_1888_coverage.py`` because ``call`` is imported from
``unittest.mock``. This check is independent of the pinned ruff version.
"""

import ast
from pathlib import Path

import pytest

TESTS_DIR = Path(__file__).parent
TARGET = TESTS_DIR / "test_issue_1888_coverage.py"


def _imported_names(tree: ast.Module) -> set[str]:
    names: set[str] = set()
    for node in tree.body:
        if isinstance(node, ast.Import | ast.ImportFrom):
            names.update((alias.asname or alias.name).split(".")[0] for alias in node.names)
    return names


def _loop_target_names(tree: ast.AST) -> list[tuple[str, int]]:
    found: list[tuple[str, int]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.For | ast.AsyncFor):
            found.extend(
                (n.id, n.lineno)
                for n in ast.walk(node.target)
                if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Store)
            )
    return found


def shadowed_imports(source: str) -> list[tuple[str, int]]:
    tree = ast.parse(source)
    imported = _imported_names(tree)
    return [(name, line) for name, line in _loop_target_names(tree) if name in imported]


def test_detector_flags_loop_variable_shadowing_import():
    source = "from unittest.mock import call\nfor call, x in []:\n    pass\n"
    assert shadowed_imports(source) == [("call", 2)]


def test_detector_ignores_distinct_loop_variable():
    source = "from unittest.mock import call\nfor query_call, x in []:\n    pass\n"
    assert shadowed_imports(source) == []


@pytest.mark.parametrize("path", [TARGET], ids=lambda p: p.name)
def test_issue_1888_coverage_loop_variables_do_not_shadow_imports(path):
    assert shadowed_imports(path.read_text()) == []
