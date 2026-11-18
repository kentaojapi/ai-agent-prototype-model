"""sample_app（Agent Chat）の API: /v1/sample-app/..."""

import base64
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Query, UploadFile
from sqlalchemy import select, tuple_
from sqlalchemy.ext.asyncio import AsyncSession
from temporalio.client import Client
from temporalio.service import RPCError, RPCStatusCode

from app.apps.sample_app import APP_NAME
from app.apps.sample_app.history import AttachmentNote
from app.apps.sample_app.models import ChatMessage, ChatSession
from app.apps.sample_app.schemas import (
    FileRef,
    FileUploaded,
    MessageAccepted,
    MessageCreate,
    MessageOut,
    MessagePage,
    SessionCreate,
    SessionList,
    SessionOut,
)
from app.config import get_settings
from app.constants import AGENT_RUN_WORKFLOW, AGENT_TASK_QUEUE, STEER_SIGNAL
from app.platform.db import get_db
from app.platform.models import Document
from app.platform.runs import RunRepository
from app.platform.schemas import RunInput, SteeringMessage
from app.platform.storage import FileStorage, get_storage
from app.platform.temporal_client import get_temporal_client

router = APIRouter(prefix="/v1/sample-app", tags=["sample-app"])

DbDep = Annotated[AsyncSession, Depends(get_db)]
TemporalDep = Annotated[Client, Depends(get_temporal_client)]


class MessageCursor:
    """(created_at, id) を不透明なカーソル文字列にする。"""

    @staticmethod
    def encode(created_at: datetime, message_id: uuid.UUID) -> str:
        raw = f"{created_at.isoformat()}|{message_id}"
        return base64.urlsafe_b64encode(raw.encode()).decode()

    @staticmethod
    def decode(cursor: str) -> tuple[datetime, uuid.UUID]:
        try:
            created_at, message_id = base64.urlsafe_b64decode(cursor.encode()).decode().split("|")
            return datetime.fromisoformat(created_at), uuid.UUID(message_id)
        except ValueError as e:
            raise HTTPException(status_code=400, detail="invalid cursor") from e


class ChatService:
    """メッセージ受付: 実行中 run があれば steering として Signal、なければ新しい run を開始する。"""

    TITLE_MAX_CHARS = 40

    def __init__(self, db: AsyncSession, temporal: Client) -> None:
        self.db = db
        self.temporal = temporal
        self.runs = RunRepository(db)

    async def post_message(self, session_id: uuid.UUID, body: MessageCreate) -> MessageAccepted:
        try:
            accepted = await self._post_message(session_id, body)
            await self.db.commit()
            return accepted
        except BaseException:
            await self.db.rollback()
            raise

    async def _post_message(self, session_id: uuid.UUID, body: MessageCreate) -> MessageAccepted:
        # セッション行をロックして、同一セッションへの同時投稿を直列化する
        session = await self.db.scalar(select(ChatSession).where(ChatSession.id == session_id).with_for_update())
        if session is None:
            raise HTTPException(status_code=404, detail="session not found")
        file_name = await self._file_name(body.file_id)
        prompt = AttachmentNote.append(body.content, body.file_id, file_name)
        session.updated_at = datetime.now(UTC)
        if not session.title:
            session.title = body.content.strip().replace("\n", " ")[: self.TITLE_MAX_CHARS]

        running = await self.runs.lock_running(session_id)
        if running is not None:
            message = self._add_message(session_id, body, running.id, "steering")
            await self.db.flush()
            try:
                # runs 行のロックを持ったまま Signal → commit（finalize_run との競合対策）
                await self.temporal.get_workflow_handle(running.workflow_id).signal(
                    STEER_SIGNAL, SteeringMessage(message_id=message.id, content=prompt)
                )
                return MessageAccepted(run_id=running.id, message_id=message.id, steering=True)
            except RPCError as e:
                if e.status != RPCStatusCode.NOT_FOUND:
                    raise HTTPException(status_code=502, detail=f"failed to signal workflow: {e.message}") from e
                # DB 上は running だが Workflow が存在しない／終了済み → run を failed にして新しい run へ
                RunRepository.mark_failed(running, "workflow not found while running")
                await self.db.delete(message)
                await self.db.flush()

        run = self.runs.create(session_id)
        message = self._add_message(session_id, body, run.id, "normal")
        await self.db.flush()
        try:
            # commit 前に開始する。開始に失敗したら run もメッセージも残さない。
            await self.temporal.start_workflow(
                AGENT_RUN_WORKFLOW,
                RunInput(run_id=run.id, session_id=session_id, app=APP_NAME, prompt=prompt),
                id=run.workflow_id,
                task_queue=AGENT_TASK_QUEUE,
            )
        except RPCError as e:
            raise HTTPException(status_code=503, detail=f"failed to start workflow: {e.message}") from e
        return MessageAccepted(run_id=run.id, message_id=message.id, steering=False)

    def _add_message(self, session_id: uuid.UUID, body: MessageCreate, run_id: uuid.UUID, kind: str) -> ChatMessage:
        message = ChatMessage(
            id=uuid.uuid4(),
            session_id=session_id,
            role="user",
            content=body.content,
            run_id=run_id,
            kind=kind,
            file_id=body.file_id,
        )
        self.db.add(message)
        return message

    async def _file_name(self, file_id: uuid.UUID | None) -> str | None:
        if file_id is None:
            return None
        doc = await self.db.get(Document, file_id)
        if doc is None:
            raise HTTPException(status_code=400, detail="file not found")
        return doc.file_name


class UploadService:
    ALLOWED_SUFFIXES = (".pdf", ".docx")
    CHUNK = 1024 * 1024

    def __init__(self, db: AsyncSession, storage: FileStorage) -> None:
        self.db = db
        self.storage = storage

    async def upload(self, file: UploadFile) -> FileUploaded:
        file_name = Path(file.filename or "upload").name
        if Path(file_name).suffix.lower() not in self.ALLOWED_SUFFIXES:
            raise HTTPException(status_code=400, detail="only .pdf and .docx are supported")
        data = await self._read_limited(file)
        key = await self.storage.save(data, file_name)
        doc = Document(id=uuid.uuid4(), file_name=file_name[:255], file_path=key)
        self.db.add(doc)
        try:
            await self.db.commit()
        except BaseException:
            await self.db.rollback()
            await self.storage.delete(key)
            raise
        return FileUploaded(file_id=doc.id, file_name=doc.file_name)

    async def _read_limited(self, file: UploadFile) -> bytes:
        limit = get_settings().max_upload_bytes
        chunks: list[bytes] = []
        size = 0
        while chunk := await file.read(self.CHUNK):
            size += len(chunk)
            if size > limit:
                raise HTTPException(status_code=413, detail="file too large")
            chunks.append(chunk)
        return b"".join(chunks)


async def _require_session(db: AsyncSession, session_id: uuid.UUID) -> ChatSession:
    session = await db.get(ChatSession, session_id)
    if session is None:
        raise HTTPException(status_code=404, detail="session not found")
    return session


@router.post("/sessions", response_model=SessionOut, status_code=201)
async def create_session(body: SessionCreate, db: DbDep) -> SessionOut:
    session = ChatSession(id=uuid.uuid4(), title=body.title)
    db.add(session)
    await db.commit()
    await db.refresh(session)
    return SessionOut.model_validate(session)


@router.get("/sessions", response_model=SessionList)
async def list_sessions(db: DbDep, limit: Annotated[int, Query(ge=1, le=200)] = 100) -> SessionList:
    rows = await db.scalars(select(ChatSession).order_by(ChatSession.updated_at.desc()).limit(limit))
    return SessionList(items=[SessionOut.model_validate(s) for s in rows])


@router.get("/sessions/{session_id}/messages", response_model=MessagePage)
async def list_messages(
    session_id: uuid.UUID,
    db: DbDep,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    cursor: str | None = None,
) -> MessagePage:
    """過去のチャット履歴（古い順）。next_cursor を渡すと続きを返す。"""
    await _require_session(db, session_id)
    stmt = (
        select(ChatMessage, Document.file_name)
        .outerjoin(Document, Document.id == ChatMessage.file_id)
        .where(ChatMessage.session_id == session_id)
        .order_by(ChatMessage.created_at, ChatMessage.id)
        .limit(limit + 1)
    )
    if cursor:
        created_at, message_id = MessageCursor.decode(cursor)
        stmt = stmt.where(tuple_(ChatMessage.created_at, ChatMessage.id) > tuple_(created_at, message_id))
    rows = (await db.execute(stmt)).all()
    page = rows[:limit]
    items = [
        MessageOut(
            id=m.id,
            session_id=m.session_id,
            role=m.role,
            content=m.content,
            run_id=m.run_id,
            kind=m.kind,  # type: ignore[arg-type]
            file=FileRef(file_id=m.file_id, file_name=file_name or "") if m.file_id else None,
            created_at=m.created_at,
        )
        for m, file_name in page
    ]
    next_cursor = MessageCursor.encode(page[-1][0].created_at, page[-1][0].id) if len(rows) > limit else None
    running = await RunRepository(db).get_running(session_id)
    return MessagePage(items=items, next_cursor=next_cursor, active_run_id=running.id if running else None)


@router.post("/sessions/{session_id}/messages", response_model=MessageAccepted, status_code=202)
async def post_message(session_id: uuid.UUID, body: MessageCreate, db: DbDep, temporal: TemporalDep) -> MessageAccepted:
    return await ChatService(db, temporal).post_message(session_id, body)


@router.post("/sessions/{session_id}/files", response_model=FileUploaded, status_code=201)
async def upload_file(session_id: uuid.UUID, file: UploadFile, db: DbDep) -> FileUploaded:
    await _require_session(db, session_id)
    return await UploadService(db, get_storage()).upload(file)
