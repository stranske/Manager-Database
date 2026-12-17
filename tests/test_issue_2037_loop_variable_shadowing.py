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


ForkPath = tuple[tuple[int, int], ...]
ImportMap = dict[str, set[ForkPath]]


def _paths_compatible(left: ForkPath, right: ForkPath) -> bool:
    """Return True unless two control-flow paths take different forks of the same branch."""
    if not left or not right:
        return True
    left_map = dict(left)
    return all(
        left_map.get(branch_id, branch_index) == branch_index for branch_id, branch_index in right
    )


def _merge_imports(base: ImportMap, extra: ImportMap) -> ImportMap:
    merged: ImportMap = {name: set(paths) for name, paths in base.items()}
    for name, paths in extra.items():
        merged.setdefault(name, set()).update(paths)
    return merged


def _is_import_visible(name: str, visible_imports: ImportMap, current_path: ForkPath) -> bool:
    return any(
        _paths_compatible(import_path, current_path)
        for import_path in visible_imports.get(name, ())
    )


def _scope_imports(stmts: list[ast.stmt], fork_path: ForkPath = ()) -> ImportMap:
    """Return names imported directly within a single lexical scope with fork paths."""
    imports: ImportMap = {}

    def record(sub_stmts: list[ast.stmt], sub_path: ForkPath) -> None:
        for name, paths in _scope_imports(sub_stmts, sub_path).items():
            imports.setdefault(name, set()).update(paths)

    for node in stmts:
        if isinstance(node, ast.Import | ast.ImportFrom):
            for alias in node.names:
                if alias.name != "*":
                    bound = (alias.asname or alias.name).split(".")[0]
                    imports.setdefault(bound, set()).add(fork_path)
        elif isinstance(node, ast.If):
            record(node.body, (*fork_path, (id(node), 0)))
            record(node.orelse, (*fork_path, (id(node), 1)))
        elif isinstance(node, ast.While | ast.For | ast.AsyncFor):
            record(node.body, fork_path)
            record(node.orelse, fork_path)
        elif isinstance(node, ast.With | ast.AsyncWith):
            record(node.body, fork_path)
        elif isinstance(node, ast.Try):
            record(node.body, fork_path)
            for idx, handler in enumerate(node.handlers):
                record(handler.body, (*fork_path, (id(node), idx)))
            record(node.orelse, (*fork_path, (id(node), len(node.handlers))))
            record(node.finalbody, fork_path)
        elif isinstance(node, ast.TryStar):
            record(node.body, fork_path)
            for handler in node.handlers:
                record(handler.body, (*fork_path, (id(node), 0)))
            record(node.orelse, (*fork_path, (id(node), 1)))
            record(node.finalbody, fork_path)
        elif isinstance(node, ast.Match):
            for idx, case in enumerate(node.cases):
                record(case.body, (*fork_path, (id(node), idx)))
    return imports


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
        visible_imports: ImportMap,
        enclosing_imports: ImportMap,
        fork_path: ForkPath,
    ) -> None:
        for node in stmts:
            if isinstance(node, ast.For | ast.AsyncFor):
                for name, lineno in _target_store_names(node.target):
                    if _is_import_visible(name, visible_imports, fork_path):
                        found.append((name, lineno))
                visit_stmts(node.body, visible_imports, enclosing_imports, fork_path)
                visit_stmts(node.orelse, visible_imports, enclosing_imports, fork_path)
            elif isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
                inner_imports = _merge_imports(
                    enclosing_imports, _scope_imports(node.body, fork_path)
                )
                visit_stmts(node.body, inner_imports, inner_imports, fork_path)
            elif isinstance(node, ast.ClassDef):
                class_imports = _merge_imports(
                    enclosing_imports, _scope_imports(node.body, fork_path)
                )
                visit_stmts(node.body, class_imports, enclosing_imports, fork_path)
            elif isinstance(node, ast.If):
                visit_stmts(
                    node.body, visible_imports, enclosing_imports, (*fork_path, (id(node), 0))
                )
                visit_stmts(
                    node.orelse, visible_imports, enclosing_imports, (*fork_path, (id(node), 1))
                )
            elif isinstance(node, ast.While):
                visit_stmts(node.body, visible_imports, enclosing_imports, fork_path)
                visit_stmts(node.orelse, visible_imports, enclosing_imports, fork_path)
            elif isinstance(node, ast.With | ast.AsyncWith):
                visit_stmts(node.body, visible_imports, enclosing_imports, fork_path)
            elif isinstance(node, ast.Try):
                visit_stmts(node.body, visible_imports, enclosing_imports, fork_path)
                for idx, handler in enumerate(node.handlers):
                    visit_stmts(
                        handler.body,
                        visible_imports,
                        enclosing_imports,
                        (*fork_path, (id(node), idx)),
                    )
                visit_stmts(
                    node.orelse,
                    visible_imports,
                    enclosing_imports,
                    (*fork_path, (id(node), len(node.handlers))),
                )
                visit_stmts(node.finalbody, visible_imports, enclosing_imports, fork_path)
            elif isinstance(node, ast.TryStar):
                visit_stmts(node.body, visible_imports, enclosing_imports, fork_path)
                for handler in node.handlers:
                    visit_stmts(
                        handler.body,
                        visible_imports,
                        enclosing_imports,
                        (*fork_path, (id(node), 0)),
                    )
                visit_stmts(
                    node.orelse,
                    visible_imports,
                    enclosing_imports,
                    (*fork_path, (id(node), 1)),
                )
                visit_stmts(node.finalbody, visible_imports, enclosing_imports, fork_path)
            elif isinstance(node, ast.Match):
                for idx, case in enumerate(node.cases):
                    visit_stmts(
                        case.body,
                        visible_imports,
                        enclosing_imports,
                        (*fork_path, (id(node), idx)),
                    )

    module_imports = _scope_imports(tree.body)
    visit_stmts(tree.body, module_imports, module_imports, ())
    return found


def _iter_repo_python_files(root: Path = REPO_ROOT) -> list[Path]:
    files: list[Path] = []
    for dirpath, dirnames, filenames in root.walk():
        dirnames[:] = sorted(name for name in dirnames if name not in EXCLUDED_DIRS)
        for filename in filenames:
            if filename.endswith(".py"):
                files.append(dirpath / filename)
    return sorted(files)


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


def test_detector_ignores_mutually_exclusive_branch_imports():
    source = (
        "if use_mock:\n"
        "    from unittest.mock import call\n"
        "else:\n"
        "    for call in callbacks:\n"
        "        pass\n"
        "\n"
        "match mode:\n"
        "    case 'mock':\n"
        "        from pathlib import Path\n"
        "    case 'real':\n"
        "        for Path in paths:\n"
        "            pass\n"
    )
    assert shadowed_imports(source) == []


def test_detector_flags_same_branch_import_shadowing():
    source = (
        "if use_mock:\n"
        "    from unittest.mock import call\n"
        "    for call in callbacks:\n"
        "        pass\n"
    )
    assert shadowed_imports(source) == [("call", 3)]


def test_detector_tracks_class_body_vs_method_import_visibility():
    class_local_source = (
        "class Example:\n"
        "    from unittest.mock import call\n"
        "\n"
        "    for call in []:\n"
        "        pass\n"
        "\n"
        "    def method(self):\n"
        "        for call in []:\n"
        "            pass\n"
    )
    assert shadowed_imports(class_local_source) == [("call", 4)]

    enclosing_import_source = (
        "from unittest.mock import call\n"
        "\n"
        "class Example:\n"
        "    def method(self):\n"
        "        for call in []:\n"
        "            pass\n"
    )
    assert shadowed_imports(enclosing_import_source) == [("call", 5)]


def test_iter_repo_python_files_prunes_excluded_dirs_in_sorted_order(tmp_path):
    (tmp_path / "pkg").mkdir()
    (tmp_path / "pkg" / "b.py").write_text("x = 1\n", encoding="utf-8")
    (tmp_path / "a.py").write_text("x = 1\n", encoding="utf-8")
    (tmp_path / "notes.txt").write_text("ignored\n", encoding="utf-8")
    excluded = tmp_path / "node_modules" / "nested"
    excluded.mkdir(parents=True)
    (excluded / "bad.py").write_text(
        "from unittest.mock import call\nfor call in []: pass\n", encoding="utf-8"
    )

    found = _iter_repo_python_files(tmp_path)
    assert found == [tmp_path / "a.py", tmp_path / "pkg" / "b.py"]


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
