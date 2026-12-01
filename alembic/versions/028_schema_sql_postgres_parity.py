"""Close remaining schema.sql and Alembic Postgres parity gaps.

Revision ID: 028
Revises: 027
"""

from __future__ import annotations

from alembic import op

revision = "028"
down_revision = "027"
branch_labels = None
depends_on = None

_TRIMMED_CIK_EXPR = (
    "BTRIM(cik, chr(9) || chr(10) || chr(11) || chr(12) || chr(13) || chr(28) || "
    "chr(29) || chr(30) || chr(31) || chr(32) || chr(133) || chr(160) || chr(5760) || "
    "chr(8192) || chr(8193) || chr(8194) || chr(8195) || chr(8196) || chr(8197) || "
    "chr(8198) || chr(8199) || chr(8200) || chr(8201) || chr(8202) || chr(8232) || "
    "chr(8233) || chr(8239) || chr(8287) || chr(12288))"
)


def _is_postgresql() -> bool:
    return op.get_context().dialect.name == "postgresql"


def _alter_serial_sequence(table: str, column: str, data_type: str) -> None:
    op.execute(f"""
        DO $$
        DECLARE
            seq_name text;
        BEGIN
            seq_name := pg_get_serial_sequence('{table}', '{column}');
            IF seq_name IS NOT NULL THEN
                EXECUTE format('ALTER SEQUENCE %s AS {data_type}', seq_name);
            END IF;
        END
        $$
        """)


def upgrade() -> None:
    if not _is_postgresql():
        return

    # managers: align json -> jsonb (001 docstring intended JSONB), NOT NULL timestamps,
    # and add the trimmed-CIK expression index added to schema.sql in PR #1751.
    op.execute("ALTER TABLE managers ALTER COLUMN registry_ids DROP DEFAULT")
    op.execute(
        "ALTER TABLE managers ALTER COLUMN registry_ids TYPE jsonb USING registry_ids::jsonb"
    )
    op.execute("ALTER TABLE managers ALTER COLUMN registry_ids SET DEFAULT '{}'::jsonb")

    op.execute("ALTER TABLE managers ALTER COLUMN quality_flags DROP DEFAULT")
    op.execute(
        "ALTER TABLE managers ALTER COLUMN quality_flags TYPE jsonb USING quality_flags::jsonb"
    )
    op.execute("ALTER TABLE managers ALTER COLUMN quality_flags SET DEFAULT '{}'::jsonb")

    op.execute("UPDATE managers SET created_at = CURRENT_TIMESTAMP WHERE created_at IS NULL")
    op.execute("UPDATE managers SET updated_at = CURRENT_TIMESTAMP WHERE updated_at IS NULL")
    op.execute("ALTER TABLE managers ALTER COLUMN created_at SET NOT NULL")
    op.execute("ALTER TABLE managers ALTER COLUMN updated_at SET NOT NULL")

    op.execute(
        f"CREATE INDEX IF NOT EXISTS idx_managers_trimmed_cik ON managers ({_TRIMMED_CIK_EXPR})"
    )

    # filings: align json -> jsonb (001 docstring intended JSONB).
    op.execute(
        "ALTER TABLE filings ALTER COLUMN parsed_payload TYPE jsonb USING parsed_payload::jsonb"
    )

    # identifier_resolution_metrics: align metric_id integer -> bigint (bigserial in schema.sql).
    op.execute("ALTER TABLE identifier_resolution_metrics ALTER COLUMN metric_id TYPE bigint")
    _alter_serial_sequence("identifier_resolution_metrics", "metric_id", "bigint")

    # short_interest: align index sort direction to report_date DESC (matching schema.sql).
    op.execute("DROP INDEX IF EXISTS idx_short_interest_ticker_date")
    op.execute(
        "CREATE INDEX idx_short_interest_ticker_date ON short_interest (ticker, report_date DESC)"
    )
    op.execute("DROP INDEX IF EXISTS idx_short_interest_cusip_date")
    op.execute(
        "CREATE INDEX idx_short_interest_cusip_date ON short_interest (cusip, report_date DESC)"
    )

    # activism_documents: align integer -> bigint to match schema.sql and bigint FK targets.
    op.execute("""
        ALTER TABLE activism_documents
            ALTER COLUMN document_id TYPE bigint,
            ALTER COLUMN campaign_id TYPE bigint,
            ALTER COLUMN filing_id TYPE bigint
        """)
    _alter_serial_sequence("activism_documents", "document_id", "bigint")

    # Idempotently bring legacy schema.sql-bootstrapped DBs up to NOT NULL alert_rules
    # timestamps and double precision float columns (already the case on Alembic DBs).
    op.execute("UPDATE alert_rules SET created_at = CURRENT_TIMESTAMP WHERE created_at IS NULL")
    op.execute("UPDATE alert_rules SET updated_at = CURRENT_TIMESTAMP WHERE updated_at IS NULL")
    op.execute("ALTER TABLE alert_rules ALTER COLUMN created_at SET NOT NULL")
    op.execute("ALTER TABLE alert_rules ALTER COLUMN updated_at SET NOT NULL")
    op.execute("ALTER TABLE news_items ALTER COLUMN confidence TYPE double precision")
    op.execute(
        "ALTER TABLE identifier_resolution_metrics "
        "ALTER COLUMN unmapped_cusip_rate TYPE double precision"
    )
    op.execute("""
        ALTER TABLE backtest_runs
            ALTER COLUMN total_return TYPE double precision,
            ALTER COLUMN annualized_return TYPE double precision,
            ALTER COLUMN sharpe TYPE double precision,
            ALTER COLUMN hit_rate TYPE double precision,
            ALTER COLUMN benchmark_total_return TYPE double precision,
            ALTER COLUMN excess_return TYPE double precision
        """)
    op.execute("""
        ALTER TABLE backtest_results
            ALTER COLUMN entry_price TYPE double precision,
            ALTER COLUMN exit_price TYPE double precision,
            ALTER COLUMN position_return TYPE double precision,
            ALTER COLUMN benchmark_return TYPE double precision,
            ALTER COLUMN excess_return TYPE double precision,
            ALTER COLUMN weight TYPE double precision
        """)


def downgrade() -> None:
    if not _is_postgresql():
        return

    _alter_serial_sequence("activism_documents", "document_id", "integer")
    op.execute("""
        ALTER TABLE activism_documents
            ALTER COLUMN document_id TYPE integer,
            ALTER COLUMN campaign_id TYPE integer,
            ALTER COLUMN filing_id TYPE integer
        """)

    op.execute("DROP INDEX IF EXISTS idx_short_interest_cusip_date")
    op.execute("CREATE INDEX idx_short_interest_cusip_date ON short_interest (cusip, report_date)")
    op.execute("DROP INDEX IF EXISTS idx_short_interest_ticker_date")
    op.execute(
        "CREATE INDEX idx_short_interest_ticker_date ON short_interest (ticker, report_date)"
    )

    _alter_serial_sequence("identifier_resolution_metrics", "metric_id", "integer")
    op.execute("ALTER TABLE identifier_resolution_metrics ALTER COLUMN metric_id TYPE integer")

    op.execute(
        "ALTER TABLE filings ALTER COLUMN parsed_payload TYPE json USING parsed_payload::json"
    )

    op.execute("DROP INDEX IF EXISTS idx_managers_trimmed_cik")
    op.execute("ALTER TABLE managers ALTER COLUMN updated_at DROP NOT NULL")
    op.execute("ALTER TABLE managers ALTER COLUMN created_at DROP NOT NULL")

    op.execute("ALTER TABLE managers ALTER COLUMN quality_flags DROP DEFAULT")
    op.execute(
        "ALTER TABLE managers ALTER COLUMN quality_flags TYPE json USING quality_flags::json"
    )
    op.execute("ALTER TABLE managers ALTER COLUMN quality_flags SET DEFAULT '{}'::json")

    op.execute("ALTER TABLE managers ALTER COLUMN registry_ids DROP DEFAULT")
    op.execute("ALTER TABLE managers ALTER COLUMN registry_ids TYPE json USING registry_ids::json")
    op.execute("ALTER TABLE managers ALTER COLUMN registry_ids SET DEFAULT '{}'::json")
