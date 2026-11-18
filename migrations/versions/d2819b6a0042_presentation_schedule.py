"""Encrypted presentation cache, durable queue origins, seven Moscow slots."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "d2819b6a0042"
down_revision = "b7f210b4c321"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("runs", sa.Column("automatic", sa.Boolean(), nullable=False, server_default="false"))
    op.add_column("jobs", sa.Column("automatic", sa.Boolean(), nullable=False, server_default="false"))
    op.create_index("ix_jobs_automatic", "jobs", ["automatic"])
    # Classify existing background work conservatively, without resetting its state.
    op.execute(
        "UPDATE runs SET automatic=true WHERE id IN (SELECT run_id FROM jobs WHERE key LIKE 'schedule:%')"
    )
    op.execute(
        "UPDATE jobs SET automatic=true WHERE run_id IN (SELECT id FROM runs WHERE automatic) OR (lane NOT IN ('ui', 'bulk') AND kind NOT IN ('command', 'event') AND key NOT LIKE 'ui:%' AND key NOT LIKE 'action-result:%' AND state IN ('ready','running') AND kind != 'action')"
    )
    op.execute("UPDATE jobs SET lane='presentation' WHERE kind='deliver' AND state IN ('ready','running')")
    op.execute("UPDATE runs SET automatic=true WHERE id IN (SELECT run_id FROM jobs WHERE automatic)")
    op.create_table(
        "presentations",
        sa.Column("id", sa.String(), primary_key=True),
        sa.Column("message_id", sa.String(), sa.ForeignKey("messages.id"), nullable=False),
        sa.Column("account_id", sa.Integer(), sa.ForeignKey("accounts.id"), nullable=False),
        sa.Column("provider_id", sa.String(), nullable=False),
        sa.Column("source_hash", sa.String(), nullable=False),
        sa.Column("model", sa.String(), nullable=False),
        sa.Column("prompt_version", sa.String(), nullable=False),
        sa.Column("status", sa.String(), nullable=False),
        sa.Column("content_cipher", sa.Text(), nullable=False),
        sa.Column("attempts", sa.Integer(), nullable=False),
        sa.Column("request_id", sa.String()),
        sa.Column("latency_ms", sa.Integer(), nullable=False),
        sa.Column("usage", postgresql.JSONB(), nullable=False),
        sa.Column("created", sa.DateTime(timezone=True), nullable=False),
        sa.UniqueConstraint("account_id", "provider_id", "source_hash"),
    )
    op.create_index("ix_presentations_message_id", "presentations", ["message_id"])
    # One-time persisted change, preserving pause/mode/cursors/queued work.
    op.execute(
        """UPDATE settings SET value=value || '{"timezone":"Europe/Moscow","schedule":"10:00,12:00,14:00,16:00,18:00,20:00,22:00"}'::jsonb WHERE id=1"""
    )


def downgrade():
    op.drop_table("presentations")
    op.drop_index("ix_jobs_automatic", "jobs")
    op.drop_column("jobs", "automatic")
    op.drop_column("runs", "automatic")
