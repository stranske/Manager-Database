"""Smoke gate: a fresh Postgres database can apply ``schema.sql`` end-to-end.

The existing ``test_schema.py`` exercises Alembic migrations against SQLite. That
covers the ORM-side schema but not the canonical ``schema.sql`` that
``docker-compose`` mounts into ``/docker-entrypoint-initdb.d/`` for a real
Postgres bring-up. A bootstrap-order bug in ``schema.sql`` (e.g. creating an
index on a materialized view before the view exists) would fail at compose-up
time but pass every existing test. This module fills that gap.

The smoke is gated on ``MGRDB_PG_TEST_URL``: when unset, the test skips so that
local and SQLite-only CI paths stay green. To run it:

    docker compose up -d db
    export MGRDB_PG_TEST_URL=postgresql://postgres:$POSTGRES_PASSWORD@localhost:5432/postgres
    pytest tests/test_schema_postgres_bootstrap.py
"""

from __future__ import annotations

import os
import sqlite3
from contextlib import closing
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any, cast
from urllib.parse import quote

import pytest
from alembic.config import Config
from alembic.ddl.base import AddColumn
from alembic.migration import MigrationContext
from alembic.operations import Operations
from alembic.script import ScriptDirectory
from sqlalchemy import create_engine, event
from sqlalchemy.dialects import postgresql
from sqlalchemy.engine import make_url
from sqlalchemy.schema import CreateColumn
from sqlglot import exp, parse_one

from alembic import command
from etl.backtest_flow import (
    BacktestReport,
    Position,
    ensure_backtest_tables,
    persist_backtest,
    query_backtest_runs,
)

ROOT = Path(__file__).resolve().parents[1]
SCHEMA_SQL = ROOT / "schema.sql"

# API/ETL-critical tables that downstream services (api/, etl/, alerts/, dashboard/,
# chains/) all assume exist after bootstrap. Grouped by category:
#   core:     managers, filings, holdings, daily_diffs, api_usage, documents
#   alerts:   alert_rules, alert_history
#   signals:  conviction_scores, crowded_trades, contrarian_signals
#   activism: activism_filings, activism_events
EXPECTED_TABLES = {
    # core
    "managers",
    "filings",
    "holdings",
    "daily_diffs",
    "api_usage",
    "documents",
    # alerts
    "alert_rules",
    "alert_history",
    "alert_delivery_attempts",
    # signals / computed
    "conviction_scores",
    "crowded_trades",
    "contrarian_signals",
    # activism
    "activism_filings",
    "activism_events",
}
EXPECTED_MATVIEWS = {"monthly_usage", "mv_daily_report"}
EXPECTED_INDEXES = {"idx_news_items_topics_gin", "mv_daily_report_idx"}
IGNORED_PARITY_TABLES = {"alembic_version"}


def test_split_sql_statements_handles_dollar_quotes():
    """_split_sql_statements must keep a DO $$...$$; block as a single statement."""
    sql = (
        "CREATE TABLE t (id int);\n"
        "DO $$\n"
        "BEGIN\n"
        "  EXECUTE $mv$CREATE VIEW v AS SELECT 1$mv$;\n"
        "END\n"
        "$$;\n"
        "CREATE INDEX i ON t (id);\n"
    )
    stmts = _split_sql_statements(sql)
    assert len(stmts) == 3, f"expected 3 statements, got {len(stmts)}: {stmts}"
    assert any("DO" in s for s in stmts), "DO block missing from split result"
    assert any("CREATE TABLE" in s for s in stmts)
    assert any("CREATE INDEX" in s for s in stmts)


def test_split_sql_statements_parses_schema_sql():
    """schema.sql should split into non-empty statements; the DO blocks must stay whole."""
    sql = SCHEMA_SQL.read_text()
    stmts = _split_sql_statements(sql)
    assert len(stmts) >= 30, f"expected ≥30 statements in schema.sql, got {len(stmts)}"
    for i, stmt in enumerate(stmts, 1):
        assert stmt.strip(), f"statement {i} is empty after split"
    do_stmts = [s for s in stmts if s.lstrip().upper().startswith("DO")]
    assert (
        len(do_stmts) == 2
    ), f"expected exactly 2 DO blocks (monthly_usage + mv_daily_report), got {len(do_stmts)}"


def test_mv_daily_report_idx_defined_after_matview_in_sql():
    """Text-level ordering guard: mv_daily_report_idx must appear after the matview DDL.

    Runs without a live Postgres instance so it catches regressions in every CI path,
    not just when MGRDB_PG_TEST_URL is set.
    """
    sql = SCHEMA_SQL.read_text()
    matview_pos = sql.find("CREATE MATERIALIZED VIEW mv_daily_report")
    index_pos = sql.find("CREATE UNIQUE INDEX IF NOT EXISTS mv_daily_report_idx")

    assert matview_pos != -1, (
        "schema.sql does not contain 'CREATE MATERIALIZED VIEW mv_daily_report' — "
        "matview definition is missing or was renamed"
    )
    assert index_pos != -1, (
        "schema.sql does not contain 'CREATE UNIQUE INDEX IF NOT EXISTS mv_daily_report_idx' — "
        "index definition is missing or was renamed"
    )
    assert matview_pos < index_pos, (
        f"schema.sql ordering error: mv_daily_report_idx (offset {index_pos}) appears before "
        f"CREATE MATERIALIZED VIEW mv_daily_report (offset {matview_pos}). "
        "Move the index creation to after the matview DDL."
    )


@pytest.fixture(scope="module")
def pg_url() -> str:
    url = os.environ.get("MGRDB_PG_TEST_URL")
    if not url:
        pytest.skip("MGRDB_PG_TEST_URL not set; skipping Postgres bootstrap smoke")
    return url


@pytest.fixture(scope="module")
def psycopg_module():
    psycopg = pytest.importorskip("psycopg")
    return psycopg


def _split_sql_statements(sql: str) -> list[str]:
    """Split SQL text into individual statements, correctly handling dollar-quoted blocks.

    PostgreSQL dollar-quoting ($$...$$, $tag$...$tag$) can contain semicolons that must
    not be treated as statement terminators.  This parser tracks the outermost dollar-quote
    tag so DO-blocks and EXECUTE strings are kept as a single statement.
    """
    stmts: list[str] = []
    buf: list[str] = []
    in_dollar_quote = False
    dollar_tag = ""
    i = 0
    n = len(sql)

    while i < n:
        ch = sql[i]
        if not in_dollar_quote:
            if ch == "-" and i + 1 < n and sql[i + 1] == "-":
                # Line comment — skip to end of line (not added to buf)
                while i < n and sql[i] != "\n":
                    i += 1
                continue
            if ch == "$":
                # Scan forward to find the closing $, forming a tag like $$ or $mv$
                j = i + 1
                while j < n and sql[j] != "$":
                    j += 1
                if j < n:
                    tag = sql[i : j + 1]
                    in_dollar_quote = True
                    dollar_tag = tag
                    buf.append(tag)
                    i = j + 1
                    continue
            if ch == ";":
                buf.append(";")
                stmt = "".join(buf).strip()
                if stmt:
                    stmts.append(stmt)
                buf = []
                i += 1
                continue
        else:
            # Inside dollar-quote: only the matching closing tag ends it
            if sql[i : i + len(dollar_tag)] == dollar_tag:
                buf.append(dollar_tag)
                i += len(dollar_tag)
                in_dollar_quote = False
                dollar_tag = ""
                continue

        buf.append(ch)
        i += 1

    remaining = "".join(buf).strip()
    if remaining:
        stmts.append(remaining)

    return stmts


def _reset_public_schema(conn) -> None:
    """Drop and recreate the public schema so schema.sql runs against a clean slate."""
    with conn.cursor() as cur:
        cur.execute("DROP SCHEMA IF EXISTS public CASCADE")
        cur.execute("CREATE SCHEMA public")
        cur.execute("GRANT ALL ON SCHEMA public TO public")
    conn.commit()


def _apply_schema_sql(conn) -> None:
    """Apply schema.sql one statement at a time; report the exact failing statement."""
    sql = SCHEMA_SQL.read_text()
    stmts = _split_sql_statements(sql)
    for idx, stmt in enumerate(stmts, 1):
        try:
            with conn.cursor() as cur:
                cur.execute(stmt)
        except Exception as exc:
            conn.rollback()
            preview = stmt if len(stmt) <= 400 else stmt[:400] + "..."
            pytest.fail(
                f"schema.sql failed at statement {idx}/{len(stmts)}:\n"
                f"  {type(exc).__name__}: {exc}\n"
                f"Statement:\n{preview}"
            )
    conn.commit()


def _alembic_config(db_url: str) -> Config:
    config = Config(str(ROOT / "alembic.ini"))
    config.set_main_option("script_location", str(ROOT / "alembic"))
    # ConfigParser interprets bare '%' as interpolation syntax; escape percent-encoded URLs.
    config.set_main_option("sqlalchemy.url", db_url.replace("%", "%%"))
    return config


def _url_with_search_path(db_url: str, schema_name: str) -> str:
    separator = "&" if "?" in db_url else "?"
    return f"{db_url}{separator}options={quote(f'-csearch_path={schema_name}', safe='')}"


def _reset_schema(conn, schema_name: str) -> None:
    with conn.cursor() as cur:
        cur.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        cur.execute(f'CREATE SCHEMA "{schema_name}"')
        cur.execute(f'SET search_path TO "{schema_name}"')
    conn.commit()


def _catalog_snapshot(conn) -> dict[str, set[tuple[str, ...]]]:
    def row_tuple(row: tuple[Any, ...]) -> tuple[str, ...]:
        return tuple("" if value is None else str(value) for value in row)

    def normalize_sql(value: str | None, schema_name: str) -> str:
        if value is None:
            return ""
        return (
            value.replace(f'"{schema_name}".', "")
            .replace(f"{schema_name}.", "")
            .replace("public.", "")
        )

    with conn.cursor() as cur:
        cur.execute("SELECT current_schema()")
        schema_name = cur.fetchone()[0]

        cur.execute(
            """
            SELECT tablename
              FROM pg_tables
             WHERE schemaname = current_schema()
               AND tablename <> ALL(%s)
            """,
            (list(IGNORED_PARITY_TABLES),),
        )
        tables = {row_tuple(row) for row in cur.fetchall()}

        # Compare logical column contract (name, type, nullability, default) rather than
        # physical pg_attribute.attnum: Postgres preserves dropped-column tombstones (e.g.
        # revision 008 dropping alert_history.rule_name) and appends ALTER TABLE ADD COLUMN
        # columns at the end, so physical attnum cannot match a single CREATE TABLE DDL.
        cur.execute(
            """
            SELECT
                c.relname AS table_name,
                a.attname AS column_name,
                format_type(a.atttypid, a.atttypmod) AS column_type,
                CASE WHEN a.attnotnull THEN 'NO' ELSE 'YES' END AS is_nullable,
                pg_get_expr(d.adbin, d.adrelid) AS column_default
            FROM pg_attribute a
            JOIN pg_class c ON c.oid = a.attrelid
            JOIN pg_namespace n ON n.oid = c.relnamespace
            LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
            WHERE n.nspname = current_schema()
              AND c.relkind IN ('r', 'p')
              AND c.relname <> ALL(%s)
              AND a.attnum > 0
              AND NOT a.attisdropped
            ORDER BY c.relname, a.attname
            """,
            (list(IGNORED_PARITY_TABLES),),
        )
        columns = {
            row_tuple((*row[:4], normalize_sql(cast(str | None, row[4]), schema_name)))
            for row in cur.fetchall()
        }

        cur.execute(
            """
            SELECT
                tablename,
                indexname,
                indexdef
            FROM pg_indexes
            WHERE schemaname = current_schema()
              AND tablename <> ALL(%s)
            ORDER BY tablename, indexname
            """,
            (list(IGNORED_PARITY_TABLES),),
        )
        indexes = {
            row_tuple((*row[:2], normalize_sql(cast(str | None, row[2]), schema_name)))
            for row in cur.fetchall()
        }

        cur.execute(
            """
            SELECT
                c.relname AS table_name,
                con.contype,
                pg_get_constraintdef(con.oid, true) AS definition
            FROM pg_constraint con
            JOIN pg_class c ON c.oid = con.conrelid
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = current_schema()
              AND c.relname <> ALL(%s)
            ORDER BY c.relname, con.contype, pg_get_constraintdef(con.oid, true)
            """,
            (list(IGNORED_PARITY_TABLES),),
        )
        constraints = {
            row_tuple((*row[:2], normalize_sql(cast(str | None, row[2]), schema_name)))
            for row in cur.fetchall()
        }

        cur.execute("""
            SELECT matviewname, definition
              FROM pg_matviews
             WHERE schemaname = current_schema()
             ORDER BY matviewname
            """)
        matviews = {
            row_tuple((row[0], normalize_sql(cast(str | None, row[1]), schema_name)))
            for row in cur.fetchall()
        }

    return {
        "tables": tables,
        "columns": columns,
        "indexes": indexes,
        "constraints": constraints,
        "materialized_views": matviews,
    }


def _assert_snapshots_match(
    schema_sql_snapshot: dict[str, set[tuple[str, ...]]],
    alembic_snapshot: dict[str, set[tuple[str, ...]]],
) -> None:
    messages: list[str] = []
    for key in ("tables", "columns", "indexes", "constraints", "materialized_views"):
        only_schema = schema_sql_snapshot[key] - alembic_snapshot[key]
        only_alembic = alembic_snapshot[key] - schema_sql_snapshot[key]
        if only_schema:
            messages.append(f"{key} only in schema.sql bootstrap: {sorted(only_schema)}")
        if only_alembic:
            messages.append(f"{key} only in Alembic bootstrap: {sorted(only_alembic)}")
    assert not messages, "\n".join(messages)


def test_schema_sql_bootstraps_clean_postgres(pg_url, psycopg_module):
    """schema.sql must apply end-to-end and create all API/ETL-critical tables and matviews."""
    with psycopg_module.connect(pg_url, autocommit=False) as conn:
        _reset_public_schema(conn)
        _apply_schema_sql(conn)

        with conn.cursor() as cur:
            cur.execute("SELECT tablename FROM pg_tables WHERE schemaname = current_schema()")
            tables = {row[0] for row in cur.fetchall()}
            cur.execute("SELECT matviewname FROM pg_matviews WHERE schemaname = current_schema()")
            matviews = {row[0] for row in cur.fetchall()}

        missing_tables = EXPECTED_TABLES - tables
        assert not missing_tables, (
            f"schema.sql did not create expected tables: {missing_tables!r}\n"
            f"tables present: {sorted(tables)}"
        )
        missing_matviews = EXPECTED_MATVIEWS - matviews
        assert not missing_matviews, (
            f"schema.sql did not create expected matviews: {missing_matviews!r}\n"
            f"matviews present: {sorted(matviews)}"
        )


def test_schema_sql_and_alembic_postgres_parity(pg_url, psycopg_module, monkeypatch):
    """schema.sql and Alembic must produce the same Postgres structural contract."""
    monkeypatch.delenv("DB_URL", raising=False)

    with psycopg_module.connect(pg_url, autocommit=False) as conn:
        _reset_public_schema(conn)
        _apply_schema_sql(conn)
        schema_sql_snapshot = _catalog_snapshot(conn)

        _reset_public_schema(conn)

    alembic_url = (
        make_url(pg_url).set(drivername="postgresql+psycopg").render_as_string(hide_password=False)
    )
    command.upgrade(_alembic_config(alembic_url), "head")

    with psycopg_module.connect(pg_url, autocommit=False) as conn:
        alembic_snapshot = _catalog_snapshot(conn)
        _assert_snapshots_match(schema_sql_snapshot, alembic_snapshot)


def test_schema_sql_creates_matviews_before_their_indexes(pg_url, psycopg_module):
    """Regression guard for the mv_daily_report ordering bug (issue #906).

    The matview must exist (and the unique index on it must also exist) after
    bootstrap. If the index were created before the matview, schema.sql would
    have failed in the previous test — but we also assert the index exists here
    so a future re-introduction of the bug surfaces with a clear message.
    """
    with psycopg_module.connect(pg_url, autocommit=False) as conn:
        _reset_public_schema(conn)
        _apply_schema_sql(conn)

        with conn.cursor() as cur:
            cur.execute("SELECT matviewname FROM pg_matviews WHERE schemaname = current_schema()")
            matviews = {row[0] for row in cur.fetchall()}
            cur.execute("SELECT indexname FROM pg_indexes WHERE schemaname = current_schema()")
            indexes = {row[0] for row in cur.fetchall()}

        missing_matviews = EXPECTED_MATVIEWS - matviews
        assert not missing_matviews, f"missing matviews after bootstrap: {missing_matviews}"

        missing_indexes = EXPECTED_INDEXES - indexes
        assert not missing_indexes, (
            f"missing indexes after bootstrap: {missing_indexes} "
            f"(check schema.sql ordering: matview creation must precede its index)"
        )


def test_backtest_run_schema_matches_sqlite():
    table_sql = next(
        stmt
        for stmt in _split_sql_statements(SCHEMA_SQL.read_text())
        if stmt.startswith("CREATE TABLE IF NOT EXISTS backtest_runs (")
    )
    postgres_columns = {
        column.name: column.sql(dialect="postgres")
        for column in parse_one(table_sql, read="postgres").this.expressions
        if isinstance(column, exp.ColumnDef)
    }
    with closing(sqlite3.connect(":memory:")) as conn:
        ensure_backtest_tables(conn)
        sqlite_columns = {
            name: (column_type, not_null, default, primary_key)
            for _, name, column_type, not_null, default, primary_key in conn.execute(
                "PRAGMA table_info(backtest_runs)"
            )
        }

    assert set(postgres_columns) == set(sqlite_columns)
    for name in (
        "average_position_return",
        "volatility",
        "max_drawdown",
        "turnover",
        "coverage_rate",
    ):
        assert sqlite_columns[name] == ("REAL", 0, None, 0)
        assert postgres_columns[name] == f"{name} DOUBLE PRECISION"


def test_backtest_provenance_migration_postgres_ddl_matches_schema():
    """Check PostgreSQL column parity even when a live server is unavailable."""
    provenance_names = {
        "source_filing_id",
        "source_holding_id",
        "event_period",
        "source_knowledge_time",
        "applied_cutoff",
    }
    table_sql = next(
        stmt
        for stmt in _split_sql_statements(SCHEMA_SQL.read_text())
        if stmt.startswith("CREATE TABLE IF NOT EXISTS backtest_results (")
    )
    expected = {
        column.name: column.sql(dialect="postgres")
        for column in parse_one(table_sql, read="postgres").this.expressions
        if column.name in provenance_names
    }
    assert set(expected) == provenance_names
    actual = {}

    def capture_column(conn, clauseelement, multiparams, params, execution_options):
        if isinstance(clauseelement, AddColumn):
            column_sql = str(
                CreateColumn(clauseelement.column).compile(dialect=postgresql.dialect())
            )
            column = parse_one(
                f"CREATE TABLE backtest_results ({column_sql})", read="postgres"
            ).this.expressions[0]
            actual[column.name] = column.sql(dialect="postgres")

    scripts = ScriptDirectory.from_config(_alembic_config("sqlite://"))
    engine = create_engine("sqlite://")
    try:
        with engine.begin() as conn:
            with Operations.context(MigrationContext.configure(conn)):
                scripts.get_revision("015").module.upgrade()
                # Execute the real migration while compiling the emitted columns
                # for PostgreSQL, including timezone, nullability and defaults.
                event.listen(conn, "before_execute", capture_column)
                scripts.get_revision("025").module.upgrade()
    finally:
        engine.dispose()
    assert actual == expected


@pytest.mark.parametrize("bootstrap", ["schema_sql", "alembic"])
def test_backtest_provenance_postgres_parity(pg_url, psycopg_module, bootstrap):
    """Both schema paths preserve legacy NULLs and commit provenance atomically."""
    schema_name = f"mgr_backtest_{bootstrap}"
    legacy_run_sql = (
        "INSERT INTO backtest_runs(strategy, start_date, end_date) "
        "VALUES ('legacy', '2024-05-01', '2024-05-01')"
    )
    legacy_result_sql = (
        "INSERT INTO backtest_results(run_id, decision_date, entry_date, exit_date, ticker) "
        "SELECT run_id, '2024-05-01', '2024-05-02', '2024-08-01', 'LEGACY' "
        "FROM backtest_runs WHERE strategy='legacy'"
    )
    with psycopg_module.connect(pg_url, autocommit=True) as conn:
        _reset_schema(conn, schema_name)
        if bootstrap == "schema_sql":
            for stmt in _split_sql_statements(SCHEMA_SQL.read_text()):
                if stmt.startswith(
                    (
                        "CREATE TABLE IF NOT EXISTS backtest_runs (",
                        "CREATE TABLE IF NOT EXISTS backtest_results (",
                    )
                ):
                    conn.execute(stmt)
            conn.execute(legacy_run_sql)
            conn.execute(legacy_result_sql)
        else:
            # Apply the backtest migrations in isolation so this contract needs
            # neither pgvector nor the unrelated application tables.
            scripts = ScriptDirectory.from_config(_alembic_config("postgresql+psycopg://"))
            url = make_url(pg_url).set(drivername="postgresql+psycopg")
            engine = create_engine(url, connect_args={"options": f"-csearch_path={schema_name}"})
            try:
                with engine.begin() as migration_conn:
                    with Operations.context(MigrationContext.configure(migration_conn)):
                        scripts.get_revision("015").module.upgrade()
                        # Seed a real pre-upgrade result; nullable declarations alone
                        # cannot prove a migration leaves historical rows untouched.
                        migration_conn.exec_driver_sql(legacy_run_sql)
                        migration_conn.exec_driver_sql(legacy_result_sql)
                        scripts.get_revision("025").module.upgrade()
                        scripts.get_revision("029").module.upgrade()
            finally:
                engine.dispose()

        columns = conn.execute(
            "SELECT column_name, data_type, is_nullable, column_default "
            "FROM information_schema.columns WHERE table_schema=current_schema() "
            "AND table_name='backtest_results' AND column_name IN "
            "('source_filing_id', 'source_holding_id', 'event_period', "
            "'source_knowledge_time', 'applied_cutoff')"
        ).fetchall()
        assert set(columns) == {
            ("source_filing_id", "bigint", "YES", None),
            ("source_holding_id", "bigint", "YES", None),
            ("event_period", "date", "YES", None),
            ("source_knowledge_time", "timestamp with time zone", "YES", None),
            ("applied_cutoff", "timestamp with time zone", "YES", None),
        }
        assert conn.execute(
            "SELECT ticker, source_filing_id, source_holding_id, event_period, "
            "source_knowledge_time, applied_cutoff FROM backtest_results"
        ).fetchall() == [("LEGACY", None, None, None, None, None)]
        expected_metrics = {
            "average_position_return": 0.15,
            "volatility": 0.14,
            "max_drawdown": 0.10,
            "turnover": 0.5,
            "coverage_rate": 0.75,
        }
        (legacy_run,) = query_backtest_runs(conn)
        assert all(legacy_run[name] is None for name in expected_metrics)
        position = Position(
            date(2024, 5, 1),
            date(2024, 5, 2),
            date(2024, 8, 1),
            "AAA",
            None,
            source_filing_id=10,
            source_holding_id=100,
            event_period=date(2024, 3, 31),
            source_knowledge_time=datetime(2024, 5, 1, 12, tzinfo=UTC),
            applied_cutoff=datetime(2024, 5, 1, 23, 59, 59, tzinfo=UTC),
        )
        report = BacktestReport(
            strategy="test",
            manager_id=1,
            start_date=date(2024, 5, 1),
            end_date=date(2024, 5, 1),
            positions=[position],
            **expected_metrics,
        )

        def persist():
            return persist_backtest(
                conn,
                report,
                entry_lag_days=1,
                holding_period_days=91,
                benchmark_ticker=None,
                price_source="test",
                top_n=10,
            )

        run_id = persist()
        latest_run, _ = query_backtest_runs(conn)
        assert latest_run["run_id"] == run_id
        assert {name: latest_run[name] for name in expected_metrics} == expected_metrics
        assert latest_run["as_of_cutoff"] == position.applied_cutoff
        assert conn.execute(
            "SELECT source_filing_id, source_holding_id, event_period, "
            "source_knowledge_time, applied_cutoff FROM backtest_results WHERE run_id=%s",
            (run_id,),
        ).fetchone() == (
            10,
            100,
            position.event_period,
            position.source_knowledge_time,
            position.applied_cutoff,
        )
        saved_runs = conn.execute("SELECT * FROM backtest_runs ORDER BY run_id").fetchall()
        saved_results = conn.execute("SELECT * FROM backtest_results ORDER BY result_id").fetchall()
        # The next run's first detail insert succeeds before the second one
        # violates NOT NULL, exercising rollback on an autocommit connection.
        report.positions.append(
            Position(
                date(2024, 5, 1),
                date(2024, 5, 2),
                date(2024, 8, 1),
                "BBB",
                None,
                status=None,  # type: ignore[arg-type]
            )
        )
        with pytest.raises(psycopg_module.errors.NotNullViolation):
            persist()

    # A separate connection observes only the legacy run and successful run,
    # including their exact detail rows and the committed provenance values.
    with psycopg_module.connect(_url_with_search_path(pg_url, schema_name)) as reader:
        assert (
            reader.execute("SELECT * FROM backtest_runs ORDER BY run_id").fetchall() == saved_runs
        )
        assert (
            reader.execute("SELECT * FROM backtest_results ORDER BY result_id").fetchall()
            == saved_results
        )


def _alert_claim_catalog(conn) -> dict[str, Any]:
    """Read catalog metadata for alert_history.event_key, its index, and alert_delivery_attempts."""
    with conn.cursor() as cur:
        cur.execute("SELECT current_schema()")
        schema_name = cur.fetchone()[0]

        cur.execute("""
            SELECT column_name, data_type, is_nullable, column_default
              FROM information_schema.columns
             WHERE table_schema = current_schema()
               AND table_name = 'alert_history'
               AND column_name = 'event_key'
            """)
        event_key_column = cur.fetchone()

        cur.execute("""
            SELECT i.relname AS indexname, ix.indisunique, pg_get_indexdef(ix.indexrelid)
              FROM pg_index ix
              JOIN pg_class i ON i.oid = ix.indexrelid
              JOIN pg_class t ON t.oid = ix.indrelid
              JOIN pg_namespace n ON n.oid = t.relnamespace
             WHERE n.nspname = current_schema()
               AND t.relname = 'alert_history'
               AND i.relname = 'idx_alert_history_event_key'
            """)
        raw_index = cur.fetchone()
        event_key_index = (
            (
                raw_index[0],
                bool(raw_index[1]),
                raw_index[2]
                .replace(f'"{schema_name}".', "")
                .replace(f"{schema_name}.", "")
                .replace("public.", ""),
            )
            if raw_index is not None
            else None
        )

        cur.execute("""
            SELECT column_name, data_type, is_nullable, column_default
              FROM information_schema.columns
             WHERE table_schema = current_schema()
               AND table_name = 'alert_delivery_attempts'
             ORDER BY ordinal_position
            """)
        attempt_columns = cur.fetchall()

        cur.execute("""
            SELECT con.contype, pg_get_constraintdef(con.oid, true)
              FROM pg_constraint con
              JOIN pg_class c ON c.oid = con.conrelid
              JOIN pg_namespace n ON n.oid = c.relnamespace
             WHERE n.nspname = current_schema()
               AND c.relname = 'alert_delivery_attempts'
            """)
        attempt_constraints = {
            (
                row[0],
                row[1]
                .replace(f'"{schema_name}".', "")
                .replace(f"{schema_name}.", "")
                .replace("public.", ""),
            )
            for row in cur.fetchall()
        }

    return {
        "event_key_column": event_key_column,
        "event_key_index": event_key_index,
        "attempt_columns": attempt_columns,
        "attempt_constraints": attempt_constraints,
    }


def _assert_alert_claim_catalog(catalog: dict[str, Any]) -> None:
    assert catalog["event_key_column"] == ("event_key", "text", "YES", None)
    assert catalog["event_key_index"] == (
        "idx_alert_history_event_key",
        True,
        "CREATE UNIQUE INDEX idx_alert_history_event_key ON alert_history USING btree (event_key)",
    )
    assert catalog["attempt_columns"] == [
        ("alert_id", "bigint", "NO", None),
        ("channel", "text", "NO", None),
        ("claimed_at", "timestamp without time zone", "NO", "CURRENT_TIMESTAMP"),
    ]
    assert catalog["attempt_constraints"] == {
        ("p", "PRIMARY KEY (alert_id, channel)"),
        ("f", "FOREIGN KEY (alert_id) REFERENCES alert_history(alert_id) ON DELETE CASCADE"),
    }


def test_alert_claim_migration_postgres_catalog(pg_url, psycopg_module, monkeypatch):
    """Both schema.sql and alembic upgrade head create identical alert claim catalog objects."""
    monkeypatch.delenv("DB_URL", raising=False)
    catalogs: dict[str, dict[str, Any]] = {}

    for bootstrap in ("schema_sql", "alembic"):
        with psycopg_module.connect(pg_url, autocommit=False) as conn:
            _reset_public_schema(conn)
            if bootstrap == "schema_sql":
                _apply_schema_sql(conn)
                catalogs[bootstrap] = _alert_claim_catalog(conn)

        if bootstrap == "alembic":
            alembic_url = (
                make_url(pg_url)
                .set(drivername="postgresql+psycopg")
                .render_as_string(hide_password=False)
            )
            command.upgrade(_alembic_config(alembic_url), "head")
            with psycopg_module.connect(pg_url, autocommit=False) as conn:
                catalogs[bootstrap] = _alert_claim_catalog(conn)

        _assert_alert_claim_catalog(catalogs[bootstrap])

        # Verify ON DELETE CASCADE and unique constraints are live in Postgres.
        with psycopg_module.connect(pg_url, autocommit=False) as conn:
            rule_id = conn.execute(
                "INSERT INTO alert_rules(name, event_type) VALUES ('Cascade Test', 'new_filing') "
                "RETURNING rule_id"
            ).fetchone()[0]
            alert_id = conn.execute(
                "INSERT INTO alert_history(rule_id, event_type, payload_json, event_key) "
                "VALUES (%s, 'new_filing', '{}'::jsonb, 'evt-key-1') RETURNING alert_id",
                (rule_id,),
            ).fetchone()[0]
            conn.execute(
                "INSERT INTO alert_delivery_attempts(alert_id, channel) VALUES (%s, 'email')",
                (alert_id,),
            )
            conn.commit()
            with pytest.raises(psycopg_module.errors.UniqueViolation):
                conn.execute(
                    "INSERT INTO alert_history(rule_id, event_type, payload_json, event_key) "
                    "VALUES (%s, 'new_filing', '{}'::jsonb, 'evt-key-1')",
                    (rule_id,),
                )
            conn.rollback()
            with pytest.raises(psycopg_module.errors.UniqueViolation):
                conn.execute(
                    "INSERT INTO alert_delivery_attempts(alert_id, channel) VALUES (%s, 'email')",
                    (alert_id,),
                )
            conn.rollback()
            conn.execute("DELETE FROM alert_history WHERE alert_id = %s", (alert_id,))
            conn.commit()
            assert (
                conn.execute(
                    "SELECT COUNT(*) FROM alert_delivery_attempts WHERE alert_id = %s",
                    (alert_id,),
                ).fetchone()[0]
                == 0
            )

    assert catalogs["schema_sql"] == catalogs["alembic"]
