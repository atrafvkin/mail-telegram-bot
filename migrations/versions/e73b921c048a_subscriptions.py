"""Independent text-only financial sources, events, scan and monthly reports."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

revision = "e73b921c048a"
down_revision = "c821d4e560af"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "finance_scans",
        sa.Column("id", sa.String(), primary_key=True),
        sa.Column("lower_ms", sa.BigInteger(), nullable=False),
        sa.Column("upper_ms", sa.BigInteger(), nullable=False),
        sa.Column("state", sa.String(), nullable=False),
        sa.Column("token", sa.String()),
        sa.Column("created", sa.DateTime(timezone=True), nullable=False),
    )
    op.create_table(
        "finance_sources",
        sa.Column("id", sa.String(), primary_key=True),
        sa.Column("account_id", sa.Integer(), sa.ForeignKey("accounts.id"), nullable=False),
        sa.Column("provider_id", sa.String(), nullable=False),
        sa.Column("scan_id", sa.String(), sa.ForeignKey("finance_scans.id")),
        sa.Column("received_ms", sa.BigInteger()),
        sa.Column("content_cipher", sa.Text(), nullable=False),
        sa.Column("source_hash", sa.String(), nullable=False),
        sa.Column("state", sa.String(), nullable=False),
        sa.Column("candidate", sa.Boolean(), nullable=False),
        sa.Column("result_cipher", sa.Text(), nullable=False),
        sa.Column("attempts", sa.Integer(), nullable=False),
        sa.Column("calls", JSONB(), nullable=False),
        sa.Column("problem", sa.String()),
        sa.Column("created", sa.DateTime(timezone=True), nullable=False),
        sa.UniqueConstraint("account_id", "provider_id"),
    )
    op.create_table(
        "finance_events",
        sa.Column("id", sa.String(), primary_key=True),
        sa.Column("source_id", sa.String(), sa.ForeignKey("finance_sources.id"), nullable=False),
        sa.Column("position", sa.Integer(), nullable=False),
        sa.Column("state", sa.String(), nullable=False),
        sa.Column("service", sa.String(), nullable=False),
        sa.Column("kind", sa.String(), nullable=False),
        sa.Column("amount", sa.Numeric(30, 8)),
        sa.Column("currency", sa.String()),
        sa.Column("occurred_on", sa.Date()),
        sa.Column("identity_key", sa.String(), unique=True),
        sa.Column("duplicate_of", sa.String(), sa.ForeignKey("finance_events.id")),
        sa.Column("data_cipher", sa.Text(), nullable=False),
        sa.Column("history_cipher", sa.Text(), nullable=False),
        sa.Column("manual", sa.Boolean(), nullable=False),
        sa.Column("revision", sa.Integer(), nullable=False),
        sa.UniqueConstraint("source_id", "position"),
    )
    op.create_index("ix_finance_events_source_id", "finance_events", ["source_id"])
    op.create_table(
        "finance_reports",
        sa.Column("month", sa.String(), primary_key=True),
        sa.Column("content_cipher", sa.Text(), nullable=False),
        sa.Column("history_cipher", sa.Text(), nullable=False),
        sa.Column("digest", sa.String(), nullable=False),
        sa.Column("revision", sa.Integer(), nullable=False),
        sa.Column("deliveries", JSONB(), nullable=False),
        sa.Column("dirty", sa.Boolean(), nullable=False),
    )


def downgrade():
    for table in ("finance_reports", "finance_events", "finance_sources", "finance_scans"):
        op.drop_table(table)
