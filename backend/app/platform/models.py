"""基盤（platform）が所有するテーブル: runs / documents / agent_messages。"""

import uuid
from datetime import datetime
from typing import Any

from sqlalchemy import BigInteger, CheckConstraint, DateTime, Index, Integer, String, Text, UniqueConstraint, func, text
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.platform.db import Base

RUN_STATUSES = ("running", "completed", "cancelled", "failed")


class Run(Base):
    __tablename__ = "runs"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    # アプリ側セッションへの論理参照。platform は意味を解釈せず FK も張らない。
    session_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    workflow_id: Mapped[str] = mapped_column(String(255), nullable=False, unique=True)
    status: Mapped[str] = mapped_column(String(20), nullable=False)
    error: Mapped[str | None] = mapped_column(Text, nullable=True)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    __table_args__ = (
        CheckConstraint("status IN ('running', 'completed', 'cancelled', 'failed')", name="status"),
        Index("ix_runs_session_id_status", "session_id", "status"),
        Index("ix_runs_started_at", "started_at"),
    )


class Document(Base):
    __tablename__ = "documents"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    file_name: Mapped[str] = mapped_column(String(255), nullable=False)
    file_path: Mapped[str] = mapped_column(Text, nullable=False, unique=True)
    extracted_text: Mapped[str | None] = mapped_column(Text, nullable=True)
    char_count: Mapped[int | None] = mapped_column(Integer, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())

    __table_args__ = (CheckConstraint("char_count >= 0", name="char_count_non_negative"),)


class AgentMessage(Base):
    """モデルに渡した会話履歴（strands の Message）を、ContentBlock の構造のまま保存する。

    画面用の会話ログ（アプリの messages）とは別物: steering は直前の toolResult メッセージに追記された形、
    アシスタントは LLM 呼び出しごとの行、要約（kind=summary）は画面には出ない、など中身が一致しない。
    ``pos`` はセッション内の通し番号。要約行は ``pos <= covers_through_pos`` の範囲を置き換えたことを表す。
    """

    __tablename__ = "agent_messages"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    # 論理参照（FK なし。runs.session_id と同じ扱い）
    session_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    # このメッセージ（または要約）を作った run（runs.id への論理参照）
    run_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    pos: Mapped[int] = mapped_column(BigInteger, nullable=False)
    kind: Mapped[str] = mapped_column(String(20), nullable=False, server_default=text("'message'"), default="message")
    role: Mapped[str] = mapped_column(String(20), nullable=False)
    content: Mapped[list[dict[str, Any]]] = mapped_column(JSONB, nullable=False)
    covers_through_pos: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("clock_timestamp()")
    )

    __table_args__ = (
        # NAMING_CONVENTION の uq は先頭列名しか入らないため、2 列であることが分かる名前を明示する
        UniqueConstraint("session_id", "pos", name="uq_agent_messages_session_id_pos"),
        CheckConstraint("role IN ('user', 'assistant')", name="role"),
        CheckConstraint("kind IN ('message', 'summary')", name="kind"),
        CheckConstraint(
            "(kind = 'summary' AND covers_through_pos IS NOT NULL)"
            " OR (kind <> 'summary' AND covers_through_pos IS NULL)",
            name="covers_through_pos",
        ),
        Index("ix_agent_messages_session_id_kind_pos", "session_id", "kind", "pos"),
    )
