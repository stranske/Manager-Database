"""Persist EDGAR alert intent alongside each newly observed filing.

Revision ID: 030
Revises: 029
"""

from alembic import op

revision = "030"
down_revision = "029"
branch_labels = None
depends_on = None


def upgrade() -> None:
    id_type = "integer" if op.get_context().dialect.name == "sqlite" else "bigint"
    op.execute(f"""
        CREATE TABLE IF NOT EXISTS edgar_filing_alert_intents (
            filing_id {id_type} PRIMARY KEY REFERENCES filings(filing_id) ON DELETE CASCADE,
            observed_at text NOT NULL,
            event_json text NOT NULL,
            observed_channels text NOT NULL,
            finished boolean NOT NULL DEFAULT false
        )
    """)
    op.execute("""
        CREATE INDEX IF NOT EXISTS idx_edgar_filing_alert_intents_pending
            ON edgar_filing_alert_intents (observed_at) WHERE NOT finished
    """)


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS edgar_filing_alert_intents")
