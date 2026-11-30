"""Add alert_history.event_key, its unique index, and alert_delivery_attempts.

Revision ID: 027
Revises: 026
"""

from __future__ import annotations

import sqlalchemy as sa

from alembic import op

revision = "027"
down_revision = "026"
branch_labels = None
depends_on = None


def _is_postgresql() -> bool:
    return op.get_context().dialect.name == "postgresql"


def upgrade() -> None:
    if _is_postgresql():
        op.execute("ALTER TABLE alert_history ADD COLUMN IF NOT EXISTS event_key text")
        op.execute(
            "CREATE UNIQUE INDEX IF NOT EXISTS idx_alert_history_event_key "
            "ON alert_history (event_key)"
        )
        op.execute("""
            CREATE TABLE IF NOT EXISTS alert_delivery_attempts (
                alert_id bigint NOT NULL REFERENCES alert_history(alert_id) ON DELETE CASCADE,
                channel text NOT NULL,
                claimed_at timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (alert_id, channel)
            )
            """)
        return

    op.add_column("alert_history", sa.Column("event_key", sa.Text(), nullable=True))
    op.create_index(
        "idx_alert_history_event_key",
        "alert_history",
        ["event_key"],
        unique=True,
    )
    op.create_table(
        "alert_delivery_attempts",
        sa.Column(
            "alert_id",
            sa.BigInteger(),
            sa.ForeignKey("alert_history.alert_id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("channel", sa.Text(), nullable=False),
        sa.Column(
            "claimed_at",
            sa.DateTime(timezone=False),
            nullable=False,
            server_default=sa.text("CURRENT_TIMESTAMP"),
        ),
        sa.PrimaryKeyConstraint("alert_id", "channel"),
    )


def downgrade() -> None:
    if _is_postgresql():
        op.execute("DROP TABLE IF EXISTS alert_delivery_attempts")
        op.execute("DROP INDEX IF EXISTS idx_alert_history_event_key")
        op.execute("ALTER TABLE alert_history DROP COLUMN IF EXISTS event_key")
        return

    op.drop_table("alert_delivery_attempts")
    op.drop_index("idx_alert_history_event_key", table_name="alert_history")
    with op.batch_alter_table("alert_history", recreate="always") as batch_op:
        batch_op.drop_column("event_key")
