from __future__ import annotations

import re
import sqlite3
from pathlib import Path

import pytest
from alembic.config import Config

from adapters.prices import ensure_price_cache_table
from alembic import command
from etl.activism_campaign_flow import ensure_activism_campaign_tables
from etl.attribution_flow import ensure_manager_attribution_table
from etl.backtest_flow import ensure_backtest_tables

ROOT = Path(__file__).resolve().parents[1]

# Canonical schema tables
EXPECTED_TABLES = {
    "managers",
    "filings",
    "activism_filings",
    "activism_events",
    "activism_campaigns",
    "activism_campaign_timeline",
    "activism_documents",
    "alert_rules",
    "alert_history",
    "alert_delivery_attempts",
    "chat_feedback",
    "holdings",
    "news_items",
    "documents",
    "document_managers",
    "daily_diffs",
    "api_usage",
    "conviction_scores",
    "crowded_trades",
    "contrarian_signals",
}
# Two materialized views (regular views on SQLite)
EXPECTED_VIEWS = {"monthly_usage", "mv_daily_report"}


def _alembic_config(db_url: str) -> Config:
    config = Config(str(ROOT / "alembic.ini"))
    config.set_main_option("script_location", str(ROOT / "alembic"))
    config.set_main_option("sqlalchemy.url", db_url)
    return config


def test_schema_upgrade_creates_expected_objects(monkeypatch, tmp_path):
    """Verify migration creates all canonical tables and views."""
    monkeypatch.delenv("DB_URL", raising=False)
    db_path = tmp_path / "schema.db"
    config = _alembic_config(f"sqlite:///{db_path}")

    command.upgrade(config, "head")

    with sqlite3.connect(db_path) as conn:
        conn.execute("PRAGMA foreign_keys = ON")
        tables = {
            row[0]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
            ).fetchall()
        }
        assert EXPECTED_TABLES.issubset(tables), f"Missing tables: {EXPECTED_TABLES - tables}"

        views = {
            row[0]
            for row in conn.execute("SELECT name FROM sqlite_master WHERE type='view'").fetchall()
        }
        assert EXPECTED_VIEWS.issubset(views), f"Missing views: {EXPECTED_VIEWS - views}"


def test_activism_campaign_migration_generates_sqlite_primary_keys(monkeypatch, tmp_path):
    """Migration 015 must assign campaign/timeline IDs without callers supplying them."""
    monkeypatch.delenv("DB_URL", raising=False)
    db_path = tmp_path / "schema.db"
    command.upgrade(_alembic_config(f"sqlite:///{db_path}"), "head")

    with sqlite3.connect(db_path) as conn:
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("INSERT INTO managers(manager_id, name) VALUES (1, 'Activist')")
        conn.execute(
            "INSERT INTO activism_filings(filing_id, manager_id, filing_type, subject_company, "
            "filed_date, url) VALUES (1, 1, 'SC 13D', 'Example Corp', '2024-05-01', "
            "'https://sec.example/1')"
        )
        campaign = conn.execute(
            "INSERT INTO activism_campaigns(manager_id, target_identifier, target_company, "
            "first_filed, last_filed, status, opening_filing_id) VALUES (1, '123456789', "
            "'Example Corp', '2024-05-01', '2024-05-01', 'active', 1)"
        )
        assert campaign.lastrowid is not None
        timeline = conn.execute(
            "INSERT INTO activism_campaign_timeline(campaign_id, filing_id, event_date, "
            "event_type, form_type, summary) VALUES (?, 1, '2024-05-01', 'initial_filing', "
            "'SC 13D', 'Filed SC 13D for Example Corp.')",
            (campaign.lastrowid,),
        )
        assert timeline.lastrowid is not None


def test_activism_campaign_migration_constrains_status_and_filing_only_rows(monkeypatch, tmp_path):
    monkeypatch.delenv("DB_URL", raising=False)
    db_path = tmp_path / "schema.db"
    command.upgrade(_alembic_config(f"sqlite:///{db_path}"), "head")

    with sqlite3.connect(db_path) as conn:
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("INSERT INTO managers(manager_id, name) VALUES (1, 'Activist')")
        conn.execute(
            "INSERT INTO activism_filings(filing_id, manager_id, filing_type, subject_company, "
            "filed_date, url) VALUES (1, 1, 'SC 13D', 'Example Corp', '2024-05-01', "
            "'https://sec.example/1'), (2, 1, 'SC 13D', 'Example Corp', '2025-06-01', "
            "'https://sec.example/2')"
        )
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                "INSERT INTO activism_campaigns(manager_id, target_identifier, target_company, "
                "first_filed, last_filed, status, opening_filing_id) VALUES (1, '123456789', "
                "'Example Corp', '2024-05-01', '2024-05-01', 'bogus', 1)"
            )
        campaign = conn.execute(
            "INSERT INTO activism_campaigns(manager_id, target_identifier, target_company, "
            "first_filed, last_filed, status, opening_filing_id) VALUES (1, '123456789', "
            "'Example Corp', '2024-05-01', '2024-05-01', 'active', 1)"
        )
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                "INSERT INTO activism_campaigns(manager_id, target_identifier, target_company, "
                "first_filed, last_filed, status, opening_filing_id) VALUES (1, '123456789', "
                "'Example Corp', '2024-05-01', '2024-05-01', 'active', 1)"
            )
        second_episode = conn.execute(
            "INSERT INTO activism_campaigns(manager_id, target_identifier, target_company, "
            "first_filed, last_filed, status, opening_filing_id) VALUES (1, '123456789', "
            "'Example Corp', '2025-06-01', '2025-06-01', 'active', 2)"
        )
        assert second_episode.lastrowid != campaign.lastrowid
        insert_filing_only = (
            "INSERT INTO activism_campaign_timeline(campaign_id, filing_id, event_date, "
            "event_type, form_type, summary) VALUES (?, 1, '2024-05-01', 'initial_filing', "
            "'SC 13D', 'Filed SC 13D for Example Corp.')"
        )
        conn.execute(insert_filing_only, (campaign.lastrowid,))
        # event_id IS NULL rows are not deduplicated by the composite UNIQUE constraint.
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(insert_filing_only, (campaign.lastrowid,))


def test_activism_campaign_migration_uses_timezone_aware_computed_at():
    """schema.sql declares timestamptz; the migration must not drift to a naive type."""
    migration = (ROOT / "alembic" / "versions" / "016_activism_campaigns.py").read_text(
        encoding="utf-8"
    )
    computed_at = re.search(r'"computed_at",\s*(sa\.DateTime\([^)]*\))', migration)
    assert computed_at is not None
    assert computed_at.group(1) == "sa.DateTime(timezone=True)"


def test_activism_campaign_return_migration_uses_timezone_aware_timestamp():
    migration = (ROOT / "alembic" / "versions" / "019_activism_campaign_returns.py").read_text(
        encoding="utf-8"
    )
    assert '"return_computed_at", sa.DateTime(timezone=True)' in migration


def test_activism_campaign_definitions_stay_in_sync(monkeypatch, tmp_path):
    """Keep migration, runtime SQLite DDL, and canonical schema.sql column sets aligned."""
    monkeypatch.delenv("DB_URL", raising=False)
    db_path = tmp_path / "migrated.db"
    command.upgrade(_alembic_config(f"sqlite:///{db_path}"), "head")

    tables = {"activism_campaigns", "activism_campaign_timeline", "activism_documents"}
    with sqlite3.connect(db_path) as migrated, sqlite3.connect(":memory:") as runtime:
        ensure_activism_campaign_tables(runtime)
        migrated_columns = {
            table: {row[1] for row in migrated.execute(f"PRAGMA table_info({table})")}
            for table in tables
        }
        runtime_columns = {
            table: {row[1] for row in runtime.execute(f"PRAGMA table_info({table})")}
            for table in tables
        }

    schema = (ROOT / "schema.sql").read_text(encoding="utf-8")
    schema_columns = {}
    for table in tables:
        definition = re.search(
            rf"CREATE TABLE IF NOT EXISTS {table} \((.*?)\n\);", schema, flags=re.DOTALL
        )
        assert definition is not None
        schema_columns[table] = {
            line.strip().split()[0]
            for line in definition.group(1).splitlines()
            if line.strip()
            and not line.lstrip().startswith(
                ("PRIMARY", "FOREIGN", "UNIQUE", "CONSTRAINT", "CHECK")
            )
        }

    assert runtime_columns == migrated_columns == schema_columns


def test_schema_foreign_keys(monkeypatch, tmp_path):
    """Verify FK constraint from filings → managers is enforced."""
    monkeypatch.delenv("DB_URL", raising=False)
    db_path = tmp_path / "schema.db"
    config = _alembic_config(f"sqlite:///{db_path}")

    command.upgrade(config, "head")

    with sqlite3.connect(db_path) as conn:
        conn.execute("PRAGMA foreign_keys = ON")

        # Insert a valid manager
        conn.execute("INSERT INTO managers(manager_id, name) VALUES (1, 'Test Manager')")

        # FK violation: filing references non-existent manager_id
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                "INSERT INTO filings(manager_id, type, source) VALUES (999, '13F-HR', 'sec')"
            )


def test_backtest_migration_uses_sqlite_autoincrement_primary_keys(monkeypatch, tmp_path):
    """Migration 015 must generate IDs without callers supplying SQLite BIGINT keys."""
    monkeypatch.delenv("DB_URL", raising=False)
    db_path = tmp_path / "schema.db"
    command.upgrade(_alembic_config(f"sqlite:///{db_path}"), "head")

    with sqlite3.connect(db_path) as conn:
        conn.execute("PRAGMA foreign_keys = ON")
        run = conn.execute(
            "INSERT INTO backtest_runs(strategy, start_date, end_date) VALUES (?, ?, ?)",
            ("test", "2024-01-01", "2024-03-31"),
        )
        assert run.lastrowid is not None
        result = conn.execute(
            "INSERT INTO backtest_results(run_id, decision_date, entry_date, exit_date) "
            "VALUES (?, ?, ?, ?)",
            (run.lastrowid, "2024-01-01", "2024-01-02", "2024-04-02"),
        )
        assert result.lastrowid is not None


def test_short_interest_migration_uses_sqlite_autoincrement_primary_key(monkeypatch, tmp_path):
    """Migration 018 must generate metric_id without callers supplying SQLite BIGINT keys."""
    monkeypatch.delenv("DB_URL", raising=False)
    db_path = tmp_path / "schema.db"
    command.upgrade(_alembic_config(f"sqlite:///{db_path}"), "head")

    with sqlite3.connect(db_path) as conn:
        inserted = conn.execute(
            "INSERT INTO short_interest(ticker, report_date, source) VALUES (?, ?, ?)",
            ("AAPL", "2026-07-15", "finra"),
        )
        assert inserted.lastrowid is not None
        assert conn.execute("SELECT metric_id FROM short_interest").fetchone()[0] is not None


def _sqlite_column_names(conn, tables):
    return {
        table: {row[1] for row in conn.execute(f"PRAGMA table_info({table})")} for table in tables
    }


def _sqlite_column_types(conn, tables):
    """Declared type per column (``PRAGMA table_info`` row 2), normalized for comparison."""
    return {
        table: {row[1]: row[2].upper() for row in conn.execute(f"PRAGMA table_info({table})")}
        for table in tables
    }


def _schema_sql_column_names(tables):
    schema = (ROOT / "schema.sql").read_text(encoding="utf-8")
    schema_columns = {}
    for table in tables:
        definition = re.search(
            rf"CREATE TABLE IF NOT EXISTS {table} \((.*?)\n\);", schema, flags=re.DOTALL
        )
        assert definition is not None
        schema_columns[table] = {
            line.strip().split()[0]
            for line in definition.group(1).splitlines()
            if line.strip()
            and not line.lstrip().startswith(("PRIMARY", "FOREIGN", "UNIQUE", "CONSTRAINT"))
        }
    return schema_columns


def _assert_schema_contract_in_sync(
    monkeypatch, tmp_path, tables, setup_runtime, *, compare_types=False
):
    """Migration, runtime SQLite DDL, and schema.sql must agree on their column contracts.

    Column names alone miss declared-type drift between the migration and the runtime
    DDL, so ``compare_types`` additionally pins the ``PRAGMA table_info`` type column.
    It is off for the backtest tables because they carry 17 pre-existing mismatches
    from #1464 (for example ``price_cache.close_usd`` NUMERIC vs REAL, which is a real
    affinity difference); reconciling those belongs to that table's owner, not here.
    """
    monkeypatch.delenv("DB_URL", raising=False)
    db_path = tmp_path / "migrated.db"
    command.upgrade(_alembic_config(f"sqlite:///{db_path}"), "head")

    with sqlite3.connect(db_path) as migrated, sqlite3.connect(":memory:") as runtime:
        setup_runtime(runtime)
        migrated_columns = _sqlite_column_names(migrated, tables)
        runtime_columns = _sqlite_column_names(runtime, tables)
        if compare_types:
            assert _sqlite_column_types(runtime, tables) == _sqlite_column_types(migrated, tables)

    assert runtime_columns == migrated_columns == _schema_sql_column_names(tables)


def test_backtest_schema_contract_stays_in_sync_across_all_three_definitions(monkeypatch, tmp_path):
    """Keep migration, runtime SQLite DDL, and canonical schema.sql column contracts aligned."""

    def setup_runtime(runtime):
        ensure_price_cache_table(runtime)
        ensure_backtest_tables(runtime)

    _assert_schema_contract_in_sync(
        monkeypatch,
        tmp_path,
        {"price_cache", "backtest_runs", "backtest_results"},
        setup_runtime,
    )


def test_manager_attribution_migration_uses_sqlite_autoincrement_primary_key(monkeypatch, tmp_path):
    """Migration 019 must generate attribution_id without callers supplying BIGINT keys."""
    monkeypatch.delenv("DB_URL", raising=False)
    db_path = tmp_path / "schema.db"
    command.upgrade(_alembic_config(f"sqlite:///{db_path}"), "head")

    with sqlite3.connect(db_path) as conn:
        inserted = conn.execute(
            "INSERT INTO manager_attribution("
            "manager_id, filing_id, disclosure_date, as_of_date, security_key) "
            "VALUES (?, ?, ?, ?, ?)",
            (1, 10, "2024-05-01", "2024-08-01", "AAA"),
        )
        assert inserted.lastrowid is not None
        assert (
            conn.execute("SELECT attribution_id FROM manager_attribution").fetchone()[0] is not None
        )


def test_manager_attribution_schema_contract_stays_in_sync(monkeypatch, tmp_path):
    """Keep migration, runtime SQLite DDL, and schema.sql column contracts aligned."""
    _assert_schema_contract_in_sync(
        monkeypatch,
        tmp_path,
        {"manager_attribution"},
        ensure_manager_attribution_table,
        compare_types=True,
    )


def test_filings_raw_key_unique_index(monkeypatch, tmp_path):
    """Verify migration 002 creates a unique index on filings.raw_key."""
    monkeypatch.delenv("DB_URL", raising=False)
    db_path = tmp_path / "schema.db"
    config = _alembic_config(f"sqlite:///{db_path}")

    command.upgrade(config, "head")

    with sqlite3.connect(db_path) as conn:
        conn.execute("PRAGMA foreign_keys = ON")

        # Insert a manager and a filing (explicit filing_id because
        # BigInteger PK does not auto-increment on SQLite).
        conn.execute("INSERT INTO managers(manager_id, name) VALUES (1, 'Test')")
        conn.execute(
            "INSERT INTO filings(filing_id, manager_id, type, source, raw_key) "
            "VALUES (1, 1, '13F-HR', 'edgar', 'raw/test_key.xml')"
        )

        # Duplicate raw_key must raise IntegrityError
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                "INSERT INTO filings(filing_id, manager_id, type, source, raw_key) "
                "VALUES (2, 1, '13F-HR', 'edgar', 'raw/test_key.xml')"
            )


def test_schema_downgrade_drops_tables(monkeypatch, tmp_path):
    """Verify downgrade removes all tables and views."""
    monkeypatch.delenv("DB_URL", raising=False)
    db_path = tmp_path / "schema.db"
    config = _alembic_config(f"sqlite:///{db_path}")

    command.upgrade(config, "head")
    command.downgrade(config, "base")

    with sqlite3.connect(db_path) as conn:
        tables = {
            row[0]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
            ).fetchall()
        }
    assert EXPECTED_TABLES.isdisjoint(tables), f"Tables not dropped: {EXPECTED_TABLES & tables}"


def test_conviction_scores_schema_objects(monkeypatch, tmp_path):
    """Verify migration 004 creates conviction_scores indexes and unique key."""
    monkeypatch.delenv("DB_URL", raising=False)
    db_path = tmp_path / "schema.db"
    config = _alembic_config(f"sqlite:///{db_path}")

    command.upgrade(config, "head")

    with sqlite3.connect(db_path) as conn:
        columns = {
            row[1]: row[2].upper()
            for row in conn.execute("PRAGMA table_info('conviction_scores')").fetchall()
        }
        assert columns["score_id"] == "BIGINT"
        assert columns["manager_id"] == "BIGINT"
        assert columns["filing_id"] == "BIGINT"
        assert columns["cusip"] == "TEXT"
        assert columns["conviction_pct"].startswith("NUMERIC")
        assert columns["portfolio_weight"].startswith("NUMERIC")

        indexes = {
            row[1] for row in conn.execute("PRAGMA index_list('conviction_scores')").fetchall()
        }
        assert "idx_conviction_manager" in indexes
        assert "idx_conviction_cusip" in indexes
        assert "idx_conviction_pct" in indexes


def test_analytics_indexes_exist(monkeypatch, tmp_path):
    """Verify analytics and activism table indexes are created."""
    monkeypatch.delenv("DB_URL", raising=False)
    db_path = tmp_path / "schema.db"
    config = _alembic_config(f"sqlite:///{db_path}")

    command.upgrade(config, "head")

    with sqlite3.connect(db_path) as conn:
        crowded_indexes = {
            row[1] for row in conn.execute("PRAGMA index_list('crowded_trades')").fetchall()
        }
        assert {"idx_crowded_date", "idx_crowded_count"}.issubset(crowded_indexes)

        contrarian_indexes = {
            row[1] for row in conn.execute("PRAGMA index_list('contrarian_signals')").fetchall()
        }
        assert {"idx_contrarian_manager", "idx_contrarian_date"}.issubset(contrarian_indexes)

        activism_indexes = {
            row[1] for row in conn.execute("PRAGMA index_list('activism_filings')").fetchall()
        }
        assert {"idx_activism_manager", "idx_activism_cusip", "idx_activism_date"}.issubset(
            activism_indexes
        )

        activism_event_indexes = {
            row[1] for row in conn.execute("PRAGMA index_list('activism_events')").fetchall()
        }
        assert {
            "idx_activism_events_manager",
            "idx_activism_events_type",
            "idx_activism_events_date",
            "idx_activism_events_cusip",
            "idx_activism_events_unique_base",
            "idx_activism_events_unique_threshold",
        }.issubset(activism_event_indexes)

        alert_rule_indexes = {
            row[1] for row in conn.execute("PRAGMA index_list('alert_rules')").fetchall()
        }
        assert {"idx_alert_rules_event"}.issubset(alert_rule_indexes)

        alert_history_indexes = {
            row[1] for row in conn.execute("PRAGMA index_list('alert_history')").fetchall()
        }
        assert {"idx_alert_history_unack", "idx_alert_history_rule"}.issubset(alert_history_indexes)

        chat_feedback_indexes = {
            row[1] for row in conn.execute("PRAGMA index_list('chat_feedback')").fetchall()
        }
        assert {"idx_chat_feedback_response_id"}.issubset(chat_feedback_indexes)


def test_alert_tables_schema_contract(monkeypatch, tmp_path):
    """Verify alert tables expose the expected schema contract after migration."""
    monkeypatch.delenv("DB_URL", raising=False)
    db_path = tmp_path / "schema.db"
    config = _alembic_config(f"sqlite:///{db_path}")

    command.upgrade(config, "head")

    with sqlite3.connect(db_path) as conn:
        alert_rules = {
            row[1]: {"type": row[2].upper(), "notnull": bool(row[3]), "default": row[4]}
            for row in conn.execute("PRAGMA table_info('alert_rules')").fetchall()
        }
        assert set(alert_rules) == {
            "rule_id",
            "name",
            "description",
            "event_type",
            "condition_json",
            "channels",
            "enabled",
            "manager_id",
            "created_by",
            "created_at",
            "updated_at",
        }
        assert alert_rules["name"]["notnull"] is True
        assert alert_rules["event_type"]["notnull"] is True
        assert alert_rules["condition_json"]["notnull"] is True
        assert alert_rules["enabled"]["notnull"] is True
        assert alert_rules["created_at"]["notnull"] is True
        assert alert_rules["updated_at"]["notnull"] is True
        assert alert_rules["condition_json"]["default"] in ("'{}'", "{}")
        assert "streamlit" in str(alert_rules["channels"]["default"])

        alert_history = {
            row[1]: {"type": row[2].upper(), "notnull": bool(row[3]), "default": row[4]}
            for row in conn.execute("PRAGMA table_info('alert_history')").fetchall()
        }
        assert set(alert_history) == {
            "alert_id",
            "rule_id",
            "fired_at",
            "event_type",
            "payload_json",
            "delivered_channels",
            "delivery_errors",
            "acknowledged",
            "acknowledged_by",
            "acknowledged_at",
            "event_key",
        }
        assert alert_history["event_key"]["notnull"] is False
        assert alert_history["rule_id"]["notnull"] is True
        assert alert_history["fired_at"]["notnull"] is True
        assert alert_history["event_type"]["notnull"] is True
        assert alert_history["payload_json"]["notnull"] is True
        assert alert_history["delivered_channels"]["notnull"] is True
        assert alert_history["acknowledged"]["notnull"] is True

        alert_rules_sql = conn.execute(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name='alert_rules'"
        ).fetchone()[0]
        assert "CHECK" in alert_rules_sql
        assert "'new_filing'" in alert_rules_sql
        assert "'activism_event'" in alert_rules_sql

        alert_history_fk = conn.execute("PRAGMA foreign_key_list('alert_history')").fetchall()
        assert any(row[2] == "alert_rules" and row[3] == "rule_id" for row in alert_history_fk)

        chat_feedback = {
            row[1]: {"type": row[2].upper(), "notnull": bool(row[3]), "default": row[4]}
            for row in conn.execute("PRAGMA table_info('chat_feedback')").fetchall()
        }
        assert set(chat_feedback) == {
            "feedback_id",
            "response_id",
            "rating",
            "comment",
            "created_at",
        }
        assert chat_feedback["response_id"]["notnull"] is True
        assert chat_feedback["rating"]["notnull"] is True
        assert chat_feedback["created_at"]["notnull"] is True
        assert chat_feedback["created_at"]["default"] in ("CURRENT_TIMESTAMP", "current_timestamp")


def test_alert_migration_upgrade_and_downgrade(monkeypatch, tmp_path):
    """Verify alert history schema revisions upgrade and downgrade cleanly."""
    monkeypatch.delenv("DB_URL", raising=False)
    db_path = tmp_path / "schema.db"
    config = _alembic_config(f"sqlite:///{db_path}")

    command.upgrade(config, "006")
    command.upgrade(config, "008")

    with sqlite3.connect(db_path) as conn:
        tables = {
            row[0]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
            ).fetchall()
        }
        assert {"alert_rules", "alert_history"}.issubset(tables)
        history_columns = {
            row[1] for row in conn.execute("PRAGMA table_info('alert_history')").fetchall()
        }
        assert "rule_name" not in history_columns

    command.downgrade(config, "006")

    with sqlite3.connect(db_path) as conn:
        tables = {
            row[0]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
            ).fetchall()
        }
        assert {"alert_rules", "alert_history"}.isdisjoint(tables)


def test_migration_026_owns_api_usage_cost_precision_and_monthly_usage(monkeypatch, tmp_path):
    """Revision 001 keeps pre-026 types/views; revision 026 alone owns the transition."""
    monkeypatch.delenv("DB_URL", raising=False)
    db_path = tmp_path / "schema_026.db"
    config = _alembic_config(f"sqlite:///{db_path}")

    command.upgrade(config, "025")
    with sqlite3.connect(db_path) as conn:
        cols = {
            row[1]: row[2].upper()
            for row in conn.execute("PRAGMA table_info('api_usage')").fetchall()
        }
        assert cols["cost_usd"] == "NUMERIC(10, 4)"
        conn.execute(
            "INSERT INTO api_usage(id, source, endpoint, status, bytes, latency_ms, cost_usd) "
            "VALUES (1, 'edgar', '/submissions', 200, 2048, 50, 0.0), "
            "(2, 'langchain', 'openai/gpt-4o-mini', 200, 640, 120, 0.000154)"
        )
        conn.commit()
        pre_026 = {
            row[0]: row[1]
            for row in conn.execute("SELECT source, mb FROM monthly_usage").fetchall()
        }
        assert pre_026 == {"edgar": 2048, "langchain": 640}

    command.upgrade(config, "head")
    with sqlite3.connect(db_path) as conn:
        post_026 = {
            row[0]: row[1]
            for row in conn.execute("SELECT source, mb FROM monthly_usage").fetchall()
        }
        assert post_026 == {"edgar": 2048, "langchain": 0}

    command.downgrade(config, "025")
    with sqlite3.connect(db_path) as conn:
        downgraded = {
            row[0]: row[1]
            for row in conn.execute("SELECT source, mb FROM monthly_usage").fetchall()
        }
        assert downgraded == {"edgar": 2048, "langchain": 640}


def test_migration_026_rejects_precision_losing_postgres_downgrade_before_ddl(monkeypatch):
    """PostgreSQL downgrade locks api_usage, validates before DDL, and supports --sql offline mode."""
    import io

    from alembic.migration import MigrationContext
    from alembic.operations import Operations
    from alembic.script import ScriptDirectory
    from sqlalchemy.dialects import postgresql

    scripts = ScriptDirectory.from_config(_alembic_config("postgresql+psycopg://"))
    rev_026 = scripts.get_revision("026")
    assert rev_026 is not None

    class _FakePostgresBind:
        dialect = postgresql.dialect()
        info: dict[str, object] = {}

        def __init__(self, *, raise_on_guard: bool) -> None:
            self.raise_on_guard = raise_on_guard
            self.statements: list[str] = []

        def execution_options(self, **kwargs):
            _ = kwargs
            return self

        def execute(self, statement, *args, **kwargs):
            compiled = str(
                statement.compile(dialect=self.dialect)
                if hasattr(statement, "compile")
                else statement
            )
            self.statements.append(compiled)
            if self.raise_on_guard and "round(cost_usd, 4)" in compiled:
                raise RuntimeError(
                    "Cannot downgrade revision 026: 2 api_usage row(s) have cost_usd "
                    "precision beyond NUMERIC(10, 4) and would be rounded."
                )
            return None

    # Guard executes first with ACCESS EXCLUSIVE lock and aborts before any DDL on precision loss.
    failing_bind = _FakePostgresBind(raise_on_guard=True)
    ctx_fail = MigrationContext.configure(
        connection=failing_bind,  # type: ignore[arg-type]
        opts={"as_sql": False},
    )
    with Operations.context(ctx_fail):
        with pytest.raises(RuntimeError, match="Cannot downgrade revision 026"):
            rev_026.module.downgrade()
    assert len(failing_bind.statements) == 1
    assert "LOCK TABLE api_usage IN ACCESS EXCLUSIVE MODE" in failing_bind.statements[0]
    assert "cost_usd <> round(cost_usd, 4)" in failing_bind.statements[0]
    assert not any("DROP MATERIALIZED VIEW" in s for s in failing_bind.statements)
    assert not any("ALTER TABLE" in s for s in failing_bind.statements)

    # Online downgrade without precision loss runs guard -> DROP -> ALTER -> CREATE in order.
    ok_bind = _FakePostgresBind(raise_on_guard=False)
    ctx_ok = MigrationContext.configure(
        connection=ok_bind,  # type: ignore[arg-type]
        opts={"as_sql": False},
    )
    with Operations.context(ctx_ok):
        rev_026.module.downgrade()
    assert len(ok_bind.statements) == 4
    assert "LOCK TABLE api_usage IN ACCESS EXCLUSIVE MODE" in ok_bind.statements[0]
    assert "DROP MATERIALIZED VIEW IF EXISTS monthly_usage" in ok_bind.statements[1]
    assert (
        "ALTER TABLE api_usage ALTER COLUMN cost_usd TYPE NUMERIC(10, 4)" in ok_bind.statements[2]
    )
    assert "CREATE MATERIALIZED VIEW monthly_usage AS" in ok_bind.statements[3]
    assert "sum(bytes) AS mb" in ok_bind.statements[3]

    # Offline SQL generation (`alembic downgrade 026:025 --sql`) completes and emits the guard first.
    monkeypatch.setenv("DB_URL", "postgresql+psycopg://postgres:postgres@localhost:5432/postgres")
    buf = io.StringIO()
    offline_cfg = _alembic_config("postgresql+psycopg://postgres:postgres@localhost:5432/postgres")
    offline_cfg.output_buffer = buf
    command.downgrade(offline_cfg, "026:025", sql=True)
    sql_script = buf.getvalue()
    guard_pos = sql_script.find("LOCK TABLE api_usage IN ACCESS EXCLUSIVE MODE")
    check_pos = sql_script.find("cost_usd <> round(cost_usd, 4)")
    drop_pos = sql_script.find("DROP MATERIALIZED VIEW IF EXISTS monthly_usage")
    alter_pos = sql_script.find("ALTER TABLE api_usage ALTER COLUMN cost_usd TYPE NUMERIC(10, 4)")
    assert 0 <= guard_pos < check_pos < drop_pos < alter_pos
