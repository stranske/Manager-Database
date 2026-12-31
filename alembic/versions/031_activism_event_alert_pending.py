"""Persist per-channel activism dispatch work before external delivery.

Revision ID: 031
Revises: 030
"""

from alembic import op

revision = "031"
down_revision = "030"
branch_labels = None
depends_on = None


def upgrade() -> None:
    id_type = "integer" if op.get_context().dialect.name == "sqlite" else "bigint"
    op.execute(f"""
        CREATE TABLE IF NOT EXISTS activism_event_alert_pending (
            event_id {id_type} NOT NULL REFERENCES activism_events(event_id) ON DELETE CASCADE,
            rule_id {id_type} NOT NULL REFERENCES alert_rules(rule_id),
            channel text NOT NULL,
            detected_at text NOT NULL,
            PRIMARY KEY (event_id, rule_id, channel)
        )
    """)
    op.execute("""
        CREATE INDEX IF NOT EXISTS idx_activism_event_alert_pending_detected
            ON activism_event_alert_pending (detected_at)
    """)


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS activism_event_alert_pending")
