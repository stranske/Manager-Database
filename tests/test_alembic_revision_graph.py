"""The migration graph must stay linear with exactly one head.

Two feature branches numbered their migration from the same parent, so `020`
was declared twice on `main` and every `alembic upgrade head` raised
`MultipleHeads: 020, 020` (CI run 30655077499). Nothing failed until the second
branch merged, because each PR only ever saw its own revision id. These checks
read the revision map directly, so a collision fails on the branch that
introduces it rather than on `main` after the merge.
"""

from __future__ import annotations

import ast
import re
from collections import defaultdict
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from alembic.config import Config
from alembic.script import ScriptDirectory

from alerts.db import insert_pending_alert
from alerts.models import AlertEvent, AlertRule, FiredAlert

ROOT = Path(__file__).resolve().parents[1]
VERSIONS = ROOT / "alembic" / "versions"


def _script_directory() -> ScriptDirectory:
    config = Config(str(ROOT / "alembic.ini"))
    config.set_main_option("script_location", str(ROOT / "alembic"))
    return ScriptDirectory.from_config(config)


def _migration_files() -> list[Path]:
    """Every migration script, regardless of naming convention.

    Alembic does not require numeric filenames, so this must not glob `[0-9]*`.
    """
    return sorted(
        path
        for path in VERSIONS.glob("*.py")
        if path.name != "__init__.py" and not path.name.startswith("_")
    )


def _declared_revision(path: Path) -> str | None:
    """Read the module-level `revision` literal without importing the migration.

    Handles the annotated form (`revision: str = "021"`) that Alembic's newer
    script template emits as well as the plain assignment.
    """
    for node in ast.parse(path.read_text(encoding="utf-8")).body:
        if isinstance(node, ast.Assign):
            targets: tuple[ast.expr, ...] = tuple(node.targets)
        elif isinstance(node, ast.AnnAssign):
            targets = (node.target,)
        else:
            continue
        if not any(isinstance(target, ast.Name) and target.id == "revision" for target in targets):
            continue
        if isinstance(node.value, ast.Constant) and isinstance(node.value.value, str):
            return node.value.value
    return None


def test_revision_identifiers_are_unique():
    """Parse the files rather than the revision map, which keys by id and hides collisions."""
    by_revision: dict[str, list[str]] = defaultdict(list)
    for path in _migration_files():
        revision = _declared_revision(path)
        assert revision is not None, f"{path.name} declares no module-level revision id"
        by_revision[revision].append(path.name)

    duplicates = {rev: files for rev, files in by_revision.items() if len(files) > 1}

    assert not duplicates, (
        f"duplicate alembic revision identifier(s): {duplicates}. "
        "Two migrations claim the same revision id, so alembic cannot resolve "
        "the upgrade path. Renumber the migration that merged later."
    )


def test_migration_graph_has_exactly_one_head():
    script_directory = _script_directory()
    heads = script_directory.get_heads()

    assert len(heads) == 1, (
        f"alembic has {len(heads)} heads ({sorted(heads)}), expected exactly one. "
        "A new migration must set down_revision to the current head; rebase and "
        "renumber if another migration landed first."
    )
    assert heads == ["029"], f"expected alembic head '029', got {heads}"
    head_script = script_directory.get_revision("029")
    assert head_script is not None
    assert head_script.down_revision == "028"


def test_every_migration_reaches_the_base():
    script_directory = _script_directory()
    heads = script_directory.get_heads()
    # Assert before indexing so a multi-head graph reports the violation rather
    # than raising an unpacking ValueError from this test's own setup.
    assert len(heads) == 1, f"expected exactly one head, got {sorted(heads)}"
    head = heads[0]

    walked = {script.revision for script in script_directory.walk_revisions("base", head)}
    orphans = sorted(
        script.revision
        for script in script_directory.walk_revisions()
        if script.revision not in walked
    )

    assert not orphans, (
        f"migration(s) {orphans} are not reachable from base..{head}; "
        "their down_revision points outside the main chain."
    )


_DDL_RE = re.compile(r"^\s*(?:--[^\n]*\n\s*)*(?:CREATE|ALTER|DROP)\b", re.IGNORECASE)


class _StubCursor:
    def __init__(self, rows: list[tuple[Any, ...]]) -> None:
        self._rows = rows

    def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._rows)

    def fetchone(self) -> tuple[Any, ...] | None:
        return self._rows[0] if self._rows else None


class _MissingMigrationPgConn:
    """Stub PostgreSQL connection reporting pre-027 alert catalog state and forbidding DDL."""

    def __init__(self, *, has_event_key: bool, has_attempts_table: bool) -> None:
        self.has_event_key = has_event_key
        self.has_attempts_table = has_attempts_table
        self.statements: list[str] = []

    def execute(self, sql: str, params: Any = None) -> _StubCursor:
        self.statements.append(sql)
        if _DDL_RE.match(sql):
            raise AssertionError(f"Unexpected DDL executed on missing-migration path: {sql}")
        normalized = " ".join(sql.lower().split())
        if "information_schema.columns" in normalized:
            columns = ["alert_id", "rule_id", "fired_at", "event_type", "payload_json"]
            if self.has_event_key:
                columns.append("event_key")
            return _StubCursor([(col,) for col in columns])
        if "to_regclass" in normalized:
            return _StubCursor([("alert_delivery_attempts" if self.has_attempts_table else None,)])
        raise AssertionError(f"Unexpected SQL query after missing-migration check: {sql}")

    def commit(self) -> None:
        raise AssertionError("commit() should not run when migration objects are missing")


@pytest.mark.parametrize(
    ("has_event_key", "has_attempts_table", "expected_missing"),
    [
        (False, False, ("alert_history.event_key", "alert_delivery_attempts")),
        (False, True, ("alert_history.event_key",)),
        (True, False, ("alert_delivery_attempts",)),
    ],
    ids=["both-missing", "event_key-missing", "attempts-table-missing"],
)
def test_insert_pending_alert_postgres_missing_migration_diagnostic_and_zero_ddl(
    has_event_key: bool,
    has_attempts_table: bool,
    expected_missing: tuple[str, ...],
):
    conn = _MissingMigrationPgConn(
        has_event_key=has_event_key,
        has_attempts_table=has_attempts_table,
    )
    now = datetime(2026, 4, 15, 12, 0, tzinfo=UTC)
    fired = FiredAlert(
        rule=AlertRule(
            rule_id=1,
            name="Filing Alert",
            description=None,
            event_type="new_filing",
            condition_json={"any_new_filing": True},
            channels=["streamlit"],
            enabled=True,
            manager_id=1,
            created_by=None,
            created_at=now,
            updated_at=now,
        ),
        event=AlertEvent(
            event_type="new_filing",
            manager_id=1,
            payload={"filing_id": 101, "type": "13F-HR"},
            occurred_at=now,
        ),
        channels=["streamlit"],
    )

    with pytest.raises(RuntimeError, match="alembic upgrade head") as exc_info:
        insert_pending_alert(conn, fired)

    message = str(exc_info.value)
    for missing_obj in expected_missing:
        assert missing_obj in message
    assert conn.statements
    assert not any(_DDL_RE.match(stmt) for stmt in conn.statements)
