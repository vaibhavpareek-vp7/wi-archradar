"""CAT-411: change module_embeddings vector dimension 1536 -> 384 (local model)

Revision ID: cat411_local_embeddings_384
Revises: cat411_code_quality
Create Date: 2026-03-05
"""
from alembic import op
import sqlalchemy as sa

revision = "cat411_local_embeddings_384"
down_revision = "cat411_code_quality"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # Drop existing data — dimension change is not an in-place ALTER in pgvector;
    # existing 1536-dim vectors are incompatible with 384-dim queries.
    op.execute("TRUNCATE TABLE module_embeddings")
    op.execute(
        "ALTER TABLE module_embeddings "
        "ALTER COLUMN embedding_vector TYPE vector(384)"
    )


def downgrade() -> None:
    op.execute("TRUNCATE TABLE module_embeddings")
    op.execute(
        "ALTER TABLE module_embeddings "
        "ALTER COLUMN embedding_vector TYPE vector(1536)"
    )
