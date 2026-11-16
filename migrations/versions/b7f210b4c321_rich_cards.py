"""persistent card format and destination, additive legacy-compatible migration"""

import sqlalchemy as sa
from alembic import op

revision = "b7f210b4c321"
down_revision = "943300bcd46a"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("messages", sa.Column("card_chat_id", sa.BigInteger(), nullable=True))
    op.add_column("messages", sa.Column("card_type", sa.String(), nullable=False, server_default="legacy"))
    op.add_column("messages", sa.Column("card_version", sa.Integer(), nullable=False, server_default="1"))
    op.add_column("messages", sa.Column("operation_status", sa.Text(), nullable=False, server_default=""))


def downgrade():
    for column in ("operation_status", "card_version", "card_type", "card_chat_id"):
        op.drop_column("messages", column)
