import uuid
from datetime import datetime

from pydantic import BaseModel, ConfigDict, Field

from app.platform.schemas import MessageKind


class SessionCreate(BaseModel):
    title: str = Field(default="", max_length=200)


class SessionOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    title: str
    created_at: datetime
    updated_at: datetime


class SessionList(BaseModel):
    items: list[SessionOut]


class FileRef(BaseModel):
    file_id: uuid.UUID
    file_name: str


class MessageOut(BaseModel):
    id: uuid.UUID
    session_id: uuid.UUID
    role: str
    content: str
    run_id: uuid.UUID | None
    kind: MessageKind
    file: FileRef | None
    created_at: datetime


class MessagePage(BaseModel):
    items: list[MessageOut]
    next_cursor: str | None
    # 現在実行中の run（リロード後にストリームへ再接続するために返す）
    active_run_id: uuid.UUID | None


class MessageCreate(BaseModel):
    content: str = Field(min_length=1, max_length=20_000)
    file_id: uuid.UUID | None = None


class MessageAccepted(BaseModel):
    run_id: uuid.UUID
    message_id: uuid.UUID
    steering: bool


class FileUploaded(BaseModel):
    file_id: uuid.UUID
    file_name: str
