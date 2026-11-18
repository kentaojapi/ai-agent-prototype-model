"""agent_messages (platform): モデルに渡した会話履歴（toolUse / toolResult を含む）と要約

Revision ID: 0002_agent_messages
Revises: 0001_initial
Create Date: 2026-11-12
"""

from collections.abc import Sequence

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision: str = "0002_agent_messages"
down_revision: str | None = "0001_initial"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

TZ = sa.DateTime(timezone=True)


def upgrade() -> None:
    op.create_table(
        "agent_messages",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("session_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("run_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("pos", sa.BigInteger(), nullable=False),
        sa.Column("kind", sa.String(20), server_default=sa.text("'message'"), nullable=False),
        sa.Column("role", sa.String(20), nullable=False),
        sa.Column("content", postgresql.JSONB(), nullable=False),
        sa.Column("covers_through_pos", sa.BigInteger(), nullable=True),
        sa.Column("created_at", TZ, server_default=sa.text("clock_timestamp()"), nullable=False),
        sa.CheckConstraint("role IN ('user', 'assistant')", name=op.f("ck_agent_messages_role")),
        sa.CheckConstraint("kind IN ('message', 'summary')", name=op.f("ck_agent_messages_kind")),
        sa.CheckConstraint(
            "(kind = 'summary' AND covers_through_pos IS NOT NULL)"
            " OR (kind <> 'summary' AND covers_through_pos IS NULL)",
            name=op.f("ck_agent_messages_covers_through_pos"),
        ),
        sa.PrimaryKeyConstraint("id", name="pk_agent_messages"),
        sa.UniqueConstraint("session_id", "pos", name="uq_agent_messages_session_id_pos"),
    )
    op.create_index("ix_agent_messages_session_id_kind_pos", "agent_messages", ["session_id", "kind", "pos"])


def downgrade() -> None:
    op.drop_table("agent_messages")
