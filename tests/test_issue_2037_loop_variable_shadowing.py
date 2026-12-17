"""Regression for #2037: loop variables must not shadow imported names (ruff F402).

ruff 0.17.7 began reporting F402 for ``for call, ... in zip(...)`` in
``tests/test_issue_1888_coverage.py`` because ``call`` is imported from
``unittest.mock``. This check is independent of the pinned ruff version and
guards both the triggering test file and the rest of the repository.
"""

import ast
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
TESTS_DIR = Path(__file__).parent
TARGET = TESTS_DIR / "test_issue_1888_coverage.py"
EXCLUDED_DIRS = frozenset(
    {
        ".git",
        ".mypy_cache",
        ".pytest_cache",
        ".ruff_cache",
        ".venv",
        ".workflows-lib",
        "__pycache__",
        "build",
        "dist",
        "node_modules",
    }
)


def _scope_imports(stmts: list[ast.stmt]) -> set[str]:
    """Return names imported directly within a single lexical scope."""
    names: set[str] = set()
    for node in stmts:
        if isinstance(node, ast.Import | ast.ImportFrom):
            for alias in node.names:
                if alias.name != "*":
                    names.add((alias.asname or alias.name).split(".")[0])
        elif isinstance(node, ast.If | ast.While | ast.For | ast.AsyncFor):
            names.update(_scope_imports(node.body))
            names.update(_scope_imports(node.orelse))
        elif isinstance(node, ast.With | ast.AsyncWith):
            names.update(_scope_imports(node.body))
        elif isinstance(node, ast.Try | ast.TryStar):
            names.update(_scope_imports(node.body))
            for handler in node.handlers:
                names.update(_scope_imports(handler.body))
            names.update(_scope_imports(node.orelse))
            names.update(_scope_imports(node.finalbody))
        elif isinstance(node, ast.Match):
            for case in node.cases:
                names.update(_scope_imports(case.body))
    return names


def _target_store_names(target: ast.AST) -> list[tuple[str, int]]:
    return [
        (node.id, node.lineno)
        for node in ast.walk(target)
        if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Store)
    ]


def shadowed_imports(source: str) -> list[tuple[str, int]]:
    tree = ast.parse(source)
    found: list[tuple[str, int]] = []

    def visit_stmts(
        stmts: list[ast.stmt],
        visible_imports: set[str],
        enclosing_imports: set[str],
    ) -> None:
        for node in stmts:
            if isinstance(node, ast.For | ast.AsyncFor):
                for name, lineno in _target_store_names(node.target):
                    if name in visible_imports:
                        found.append((name, lineno))
                visit_stmts(node.body, visible_imports, enclosing_imports)
                visit_stmts(node.orelse, visible_imports, enclosing_imports)
            elif isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
                inner_imports = enclosing_imports | _scope_imports(node.body)
                visit_stmts(node.body, inner_imports, inner_imports)
            elif isinstance(node, ast.ClassDef):
                class_imports = enclosing_imports | _scope_imports(node.body)
                visit_stmts(node.body, class_imports, enclosing_imports)
            elif isinstance(node, ast.If | ast.While):
                visit_stmts(node.body, visible_imports, enclosing_imports)
                visit_stmts(node.orelse, visible_imports, enclosing_imports)
            elif isinstance(node, ast.With | ast.AsyncWith):
                visit_stmts(node.body, visible_imports, enclosing_imports)
            elif isinstance(node, ast.Try | ast.TryStar):
                visit_stmts(node.body, visible_imports, enclosing_imports)
                for handler in node.handlers:
                    visit_stmts(handler.body, visible_imports, enclosing_imports)
                visit_stmts(node.orelse, visible_imports, enclosing_imports)
                visit_stmts(node.finalbody, visible_imports, enclosing_imports)
            elif isinstance(node, ast.Match):
                for case in node.cases:
                    visit_stmts(case.body, visible_imports, enclosing_imports)

    module_imports = _scope_imports(tree.body)
    visit_stmts(tree.body, module_imports, module_imports)
    return found


def _iter_repo_python_files() -> list[Path]:
    return [
        path
        for path in sorted(REPO_ROOT.rglob("*.py"))
        if not EXCLUDED_DIRS.intersection(path.relative_to(REPO_ROOT).parts)
    ]


def test_detector_flags_loop_variable_shadowing_import():
    source = "from unittest.mock import call\nfor call, x in []:\n    pass\n"
    assert shadowed_imports(source) == [("call", 2)]


def test_detector_ignores_distinct_loop_variable():
    source = "from unittest.mock import call\nfor query_call, x in []:\n    pass\n"
    assert shadowed_imports(source) == []


def test_detector_flags_conditional_import_and_async_for():
    source = (
        "try:\n"
        "    import tomllib\n"
        "except ModuleNotFoundError:\n"
        "    import tomli as tomllib\n"
        "\n"
        "async def run(items):\n"
        "    async for (tomllib, *_) in items:\n"
        "        pass\n"
    )
    assert shadowed_imports(source) == [("tomllib", 7)]


def test_detector_isolates_function_local_imports():
    source = (
        "def first():\n"
        "    from unittest.mock import call\n"
        "    for call in []:\n"
        "        pass\n"
        "\n"
        "def second():\n"
        "    for call in []:\n"
        "        pass\n"
    )
    assert shadowed_imports(source) == [("call", 3)]


@pytest.mark.parametrize("path", [TARGET], ids=lambda p: p.name)
def test_issue_1888_coverage_loop_variables_do_not_shadow_imports(path):
    assert shadowed_imports(path.read_text(encoding="utf-8")) == []


def test_repo_python_files_loop_variables_do_not_shadow_imports():
    violations: dict[str, list[tuple[str, int]]] = {}
    for path in _iter_repo_python_files():
        matches = shadowed_imports(path.read_text(encoding="utf-8"))
        if matches:
            violations[str(path.relative_to(REPO_ROOT))] = matches
    assert violations == {}
