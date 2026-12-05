"""Add nullable risk and coverage metrics to backtest runs.

Revision ID: 029
Revises: 028
"""

import sqlalchemy as sa

from alembic import op

revision = "029"
down_revision = "028"
branch_labels = None
depends_on = None

METRIC_COLUMNS = (
    "average_position_return",
    "volatility",
    "max_drawdown",
    "turnover",
    "coverage_rate",
)


def upgrade() -> None:
    columns = {column["name"] for column in sa.inspect(op.get_bind()).get_columns("backtest_runs")}
    for name in METRIC_COLUMNS:
        if name not in columns:
            op.add_column("backtest_runs", sa.Column(name, sa.Double(), nullable=True))


def downgrade() -> None:
    for name in reversed(METRIC_COLUMNS):
        op.drop_column("backtest_runs", name)
