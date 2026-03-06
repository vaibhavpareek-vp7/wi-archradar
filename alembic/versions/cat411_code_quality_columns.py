"""CAT-411: add code quality columns to modules

Revision ID: cat411_code_quality
Revises:
Create Date: 2026-03-05
"""
from alembic import op
import sqlalchemy as sa

revision = "cat411_code_quality"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("modules", sa.Column("line_count", sa.Integer(), nullable=True))
    op.add_column("modules", sa.Column("endpoints", sa.JSON(), nullable=True, server_default="[]"))
    op.add_column("modules", sa.Column("code_quality_metrics", sa.JSON(), nullable=True))


def downgrade() -> None:
    op.drop_column("modules", "code_quality_metrics")
    op.drop_column("modules", "endpoints")
    op.drop_column("modules", "line_count")
