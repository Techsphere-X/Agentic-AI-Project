"""persist Airflow monitor scheduling and DAG fingerprints

Revision ID: 202611201735
Revises: 202611061200
Create Date: 2026-11-20 17:35:00
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

import app.db.base

revision: str = "202611201735"
down_revision: str | Sequence[str] | None = "202611061200"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    with op.batch_alter_table("airflow_connections") as batch:
        batch.add_column(sa.Column("last_dag_hash", sa.String(length=64), nullable=True))
        batch.add_column(
            sa.Column("next_monitor_at", app.db.base.UTCDateTime(), nullable=True)
        )
        batch.add_column(
            sa.Column(
                "monitor_failure_count",
                sa.Integer(),
                server_default=sa.text("0"),
                nullable=False,
            )
        )


def downgrade() -> None:
    with op.batch_alter_table("airflow_connections") as batch:
        batch.drop_column("monitor_failure_count")
        batch.drop_column("next_monitor_at")
        batch.drop_column("last_dag_hash")
