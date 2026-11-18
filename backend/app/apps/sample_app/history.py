"""sample_app の HistoryStore 実装（platform の履歴 Activity から呼ばれる）。"""

import uuid
from datetime import UTC, datetime

from sqlalchemy import func, select, update

from app.apps.sample_app.models import ChatMessage, ChatSession
from app.platform.db import session_scope
from app.platform.models import Document
from app.platform.schemas import HistoryMessage, MessageKind, RunTextMessage


class AttachmentNote:
    """添付ファイルの情報をユーザー発話に付記する（モデルが extract_text を呼べるように）。"""

    TEMPLATE = (
        "\n\n[添付ファイル] {file_name} (file_id: {file_id})\n"
        "内容が必要な場合は extract_text ツールに file_id を渡して抽出し、read_document で本文を読んでください。"
    )

    @classmethod
    def append(cls, content: str, file_id: uuid.UUID | None, file_name: str | None) -> str:
        if file_id is None:
            return content
        return content + cls.TEMPLATE.format(file_name=file_name or "", file_id=file_id)


class SampleAppHistoryStore:
    PARTIAL_SUFFIX = "\n\n（この応答はユーザーにより中断されました）"

    async def load_history(self, session_id: uuid.UUID, run_id: uuid.UUID) -> list[HistoryMessage]:
        async with session_scope() as db:
            stmt = (
                select(ChatMessage, Document.file_name)
                .outerjoin(Document, Document.id == ChatMessage.file_id)
                .where(ChatMessage.session_id == session_id, ChatMessage.role.in_(("user", "assistant")))
                .where((ChatMessage.run_id.is_(None)) | (ChatMessage.run_id != run_id))
                .order_by(ChatMessage.created_at, ChatMessage.id)
            )
            rows = (await db.execute(stmt)).all()
        merged: list[HistoryMessage] = []
        for message, file_name in rows:
            content = self._render(message, file_name)
            # Bedrock Converse の制約に合わせ、同じ role の連続は 1 つにまとめる
            if merged and merged[-1].role == message.role:
                merged[-1] = HistoryMessage(role=message.role, content=f"{merged[-1].content}\n\n{content}")
            else:
                merged.append(HistoryMessage(role=message.role, content=content))
        # 先頭は user でなければならない
        while merged and merged[0].role != "user":
            merged.pop(0)
        return merged

    async def load_run_texts(self, session_id: uuid.UUID, exclude_run_id: uuid.UUID) -> list[RunTextMessage]:
        async with session_scope() as db:
            stmt = (
                select(ChatMessage, Document.file_name)
                .outerjoin(Document, Document.id == ChatMessage.file_id)
                .where(ChatMessage.session_id == session_id, ChatMessage.role.in_(("user", "assistant")))
                .where((ChatMessage.run_id.is_(None)) | (ChatMessage.run_id != exclude_run_id))
                .order_by(ChatMessage.created_at, ChatMessage.id)
            )
            rows = (await db.execute(stmt)).all()
        return [
            RunTextMessage(
                run_id=message.run_id,
                role=message.role,
                content=self._render(message, file_name),
                kind=message.kind,
                created_at=message.created_at,
            )
            for message, file_name in rows
        ]

    def _render(self, message: ChatMessage, file_name: str | None) -> str:
        content = AttachmentNote.append(message.content, message.file_id, file_name)
        match message.kind:
            case "partial":
                return content + self.PARTIAL_SUFFIX
            case _:
                return content

    async def save_assistant_message(
        self, session_id: uuid.UUID, run_id: uuid.UUID, content: str, kind: MessageKind
    ) -> None:
        async with session_scope() as db:
            exists = await db.scalar(
                select(ChatMessage.id).where(ChatMessage.run_id == run_id, ChatMessage.role == "assistant").limit(1)
            )
            if exists is not None:
                return  # 冪等: 再試行で二重保存しない
            db.add(ChatMessage(session_id=session_id, role="assistant", content=content, run_id=run_id, kind=kind))
            await db.execute(
                update(ChatSession).where(ChatSession.id == session_id).values(updated_at=datetime.now(UTC))
            )

    async def count_steering_messages(self, run_id: uuid.UUID) -> int:
        async with session_scope() as db:
            count = await db.scalar(
                select(func.count()).where(ChatMessage.run_id == run_id, ChatMessage.kind == "steering")
            )
        return int(count or 0)

    async def get_run_output(self, run_id: uuid.UUID) -> str | None:
        async with session_scope() as db:
            return await db.scalar(
                select(ChatMessage.content)
                .where(ChatMessage.run_id == run_id, ChatMessage.role == "assistant")
                .order_by(ChatMessage.created_at.desc())
                .limit(1)
            )


HISTORY_STORE = SampleAppHistoryStore()
