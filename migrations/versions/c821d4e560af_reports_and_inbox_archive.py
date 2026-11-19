"""Durable check reports and explicit, fixed inbox archive manifests."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

revision = "c821d4e560af"
down_revision = "a219cd047bc1"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "check_reports",
        sa.Column("id", sa.String(), primary_key=True),
        sa.Column("account_id", sa.Integer(), sa.ForeignKey("accounts.id"), nullable=False),
        sa.Column("chat_id", sa.BigInteger(), nullable=False),
        sa.Column("run_id", sa.String(), sa.ForeignKey("runs.id")),
        sa.Column("run_created", sa.DateTime(timezone=True), nullable=False),
        sa.Column("body", sa.Text(), nullable=False),
        sa.Column("state", sa.String(), nullable=False),
        sa.Column("telegram_id", sa.BigInteger()),
        sa.Column("sent_at", sa.DateTime(timezone=True)),
        sa.Column("is_current", sa.Boolean(), nullable=False),
        sa.Column("delete_state", sa.String(), nullable=False),
        sa.Column("delete_attempts", sa.Integer(), nullable=False),
        sa.Column("problem", sa.Text()),
        sa.Column("proof", JSONB(), nullable=False),
        sa.UniqueConstraint("account_id", "chat_id", "run_id"),
        sa.UniqueConstraint("chat_id", "telegram_id"),
    )
    op.create_index(
        "report_current",
        "check_reports",
        ["account_id", "chat_id"],
        unique=True,
        postgresql_where=sa.text("is_current"),
    )
    op.create_table(
        "inbox_archives",
        sa.Column("id", sa.String(), primary_key=True),
        sa.Column("account_id", sa.Integer(), sa.ForeignKey("accounts.id"), nullable=False),
        sa.Column("boundary", sa.DateTime(timezone=True), nullable=False),
        sa.Column("start_history", sa.String(), nullable=False),
        sa.Column("state", sa.String(), nullable=False),
        sa.Column("scan", JSONB(), nullable=False),
        sa.Column("frozen_at", sa.DateTime(timezone=True)),
        sa.Column("manifest_hash", sa.String()),
        sa.Column("count", sa.Integer(), nullable=False),
        sa.Column("result", JSONB(), nullable=False),
    )
    op.create_table(
        "inbox_archive_items",
        sa.Column("id", sa.String(), primary_key=True),
        sa.Column("archive_id", sa.String(), sa.ForeignKey("inbox_archives.id"), nullable=False),
        sa.Column("provider_id", sa.String(), nullable=False),
        sa.Column("before", JSONB(), nullable=False),
        sa.Column("after", JSONB(), nullable=False),
        sa.Column("state", sa.String(), nullable=False),
        sa.Column("selected", sa.Boolean(), nullable=False),
        sa.Column("attempts", sa.Integer(), nullable=False),
        sa.Column("batch_id", sa.String()),
        sa.Column("acknowledged", sa.Boolean(), nullable=False),
        sa.Column("problem", sa.String()),
        sa.Column("undo_state", sa.String(), nullable=False),
        sa.Column("undo_after", JSONB(), nullable=False),
        sa.UniqueConstraint("archive_id", "provider_id"),
    )
    op.create_index("ix_inbox_archive_items_archive_id", "inbox_archive_items", ["archive_id"])


def downgrade():
    for table in ("inbox_archive_items", "inbox_archives", "check_reports"):
        op.drop_table(table)
