"""Local triage, versioned deliveries and exact Telegram cleanup targets."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "f31a27c095d1"
down_revision = "d2819b6a0042"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("messages", sa.Column("triage_state", sa.String(), nullable=False, server_default="open"))
    op.add_column("messages", sa.Column("resolution_id", sa.String()))
    op.add_column("messages", sa.Column("generation", sa.Integer(), nullable=False, server_default="0"))
    op.add_column("delivery_parts", sa.Column("generation", sa.Integer(), nullable=False, server_default="0"))
    op.add_column("delivery_parts", sa.Column("telegram_chat_id", sa.BigInteger()))
    op.add_column("delivery_parts", sa.Column("telegram_date", sa.DateTime(timezone=True)))
    op.create_table(
        "resolutions",
        sa.Column("id", sa.String(), primary_key=True),
        sa.Column("key", sa.String(), nullable=False, unique=True),
        sa.Column("message_id", sa.String(), sa.ForeignKey("messages.id"), nullable=False),
        sa.Column("generation", sa.Integer(), nullable=False),
        sa.Column("kind", sa.String(), nullable=False),
        sa.Column("mode", sa.String(), nullable=False),
        sa.Column("state", sa.String(), nullable=False),
        sa.Column("action_id", sa.String(), sa.ForeignKey("actions.id")),
        sa.Column("mail_state", sa.String(), nullable=False),
        sa.Column("rule_before", postgresql.JSONB(), nullable=False),
        sa.Column("rule_after", postgresql.JSONB(), nullable=False),
        sa.Column("result", sa.Text(), nullable=False),
        sa.Column("created", sa.DateTime(timezone=True), nullable=False),
        sa.Column("closed_at", sa.DateTime(timezone=True)),
    )
    op.create_index("ix_resolutions_message_id", "resolutions", ["message_id"])
    op.create_table(
        "cleanup_targets",
        sa.Column("id", sa.String(), primary_key=True),
        sa.Column("resolution_id", sa.String(), sa.ForeignKey("resolutions.id"), nullable=False),
        sa.Column("message_id", sa.String(), sa.ForeignKey("messages.id"), nullable=False),
        sa.Column("generation", sa.Integer(), nullable=False),
        sa.Column("chat_id", sa.BigInteger(), nullable=False),
        sa.Column("telegram_id", sa.BigInteger(), nullable=False),
        sa.Column("telegram_date", sa.DateTime(timezone=True)),
        sa.Column("kind", sa.String(), nullable=False),
        sa.Column("position", sa.Integer(), nullable=False),
        sa.Column("state", sa.String(), nullable=False),
        sa.Column("problem", sa.Text()),
        sa.UniqueConstraint("chat_id", "telegram_id"),
    )
    op.create_index("ix_cleanup_targets_resolution_id", "cleanup_targets", ["resolution_id"])
    op.execute(
        "UPDATE jobs SET payload=payload || jsonb_build_object('generation', 0) WHERE kind IN ('parts','deliver')"
    )
    # Legacy sends have a verified mailbox-card destination, but no reliable Telegram timestamp.
    op.execute(
        "UPDATE delivery_parts p SET telegram_chat_id=m.card_chat_id FROM messages m WHERE p.message_id=m.id AND m.card_chat_id IS NOT NULL AND p.telegram_id IS NOT NULL"
    )


def downgrade():
    op.drop_table("cleanup_targets")
    op.drop_table("resolutions")
    for column in ("telegram_date", "telegram_chat_id", "generation"):
        op.drop_column("delivery_parts", column)
    for column in ("generation", "resolution_id", "triage_state"):
        op.drop_column("messages", column)
