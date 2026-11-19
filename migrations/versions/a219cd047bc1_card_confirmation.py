"""Bind sender-rule confirmation to the visible mail card."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "a219cd047bc1"
down_revision = "f31a27c095d1"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column(
        "messages", sa.Column("pending_rule", postgresql.JSONB(), nullable=False, server_default="{}")
    )


def downgrade():
    op.drop_column("messages", "pending_rule")
