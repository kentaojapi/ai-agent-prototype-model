"""Workflow / Activity 間で受け渡す DTO と、基盤 API のレスポンス DTO。

Temporal のペイロードには参照（ID）と小さな値だけを載せる（claim-check 方式）。
"""

import uuid
from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, Field

RunStatus = Literal["running", "completed", "cancelled", "failed"]
MessageKind = Literal["normal", "steering", "partial"]
TranscriptRole = Literal["user", "assistant"]
TranscriptKind = Literal["message", "summary"]


# --- Workflow I/O -------------------------------------------------------------
class RunInput(BaseModel):
    run_id: uuid.UUID
    session_id: uuid.UUID
    app: str
    prompt: str


class SteeringMessage(BaseModel):
    message_id: uuid.UUID
    content: str


class RunOutput(BaseModel):
    status: RunStatus
    output: str


# --- Activity I/O -------------------------------------------------------------
class HistoryMessage(BaseModel):
    role: Literal["user", "assistant"]
    content: str


class LoadHistoryInput(BaseModel):
    app: str
    session_id: uuid.UUID
    run_id: uuid.UUID


class RunTextMessage(BaseModel):
    """アプリの画面用ログ（テキスト）の 1 行。``agent_messages`` がない古い run の補完と、partial の補完に使う。

    ``content`` はモデルに渡す形に整形済み（添付ファイルの注記・partial の注記を含む）。
    """

    run_id: uuid.UUID | None
    role: TranscriptRole
    content: str
    kind: MessageKind
    created_at: datetime


class TranscriptMessage(BaseModel):
    """モデルに渡す会話履歴の 1 メッセージ（strands の Message と同じ形の role + ContentBlock 配列）。

    ``pos`` は ``agent_messages.pos``（複数行を連結したメッセージは最後の行の pos、要約は covers_through_pos）。
    ``agent_messages`` に行がない古い run のテキストから補ったメッセージは None。
    """

    role: TranscriptRole
    content: list[dict[str, Any]]
    pos: int | None = None


class CompactionConfig(BaseModel):
    """会話の要約（compaction）の設定。worker_agent の Settings から load_history が返す。

    ``threshold_tokens`` が 0 以下なら要約しない。
    """

    threshold_tokens: int = 0
    preserve_recent_messages: int = 10
    summary_ratio: float = 0.3


class LoadHistoryResult(BaseModel):
    messages: list[TranscriptMessage] = Field(default_factory=list)
    # そのセッションの agent_messages の最大 pos（行がなければ 0）。Workflow はこれに続けて採番する。
    max_pos: int = 0
    compaction: CompactionConfig = Field(default_factory=CompactionConfig)


class TranscriptRow(BaseModel):
    """``agent_messages`` に保存する 1 行。pos は Workflow が決める（Activity の再試行で番号がずれないように）。"""

    pos: int
    kind: TranscriptKind = "message"
    role: TranscriptRole
    content: list[dict[str, Any]]
    covers_through_pos: int | None = None


class SaveTranscriptInput(BaseModel):
    session_id: uuid.UUID
    run_id: uuid.UUID
    rows: list[TranscriptRow]


class SummarizeMessagesInput(BaseModel):
    run_id: uuid.UUID
    messages: list[dict[str, Any]]


class SummarizeMessagesResult(BaseModel):
    # strands の as_user_summary と同じ形の user メッセージ
    message: dict[str, Any]
    usage: "TokenUsage"


class PublishEventInput(BaseModel):
    run_id: uuid.UUID
    event: dict[str, Any]


class RecordSteeringInput(BaseModel):
    run_id: uuid.UUID
    messages: list[SteeringMessage]


class TokenUsage(BaseModel):
    input_tokens: int = 0
    output_tokens: int = 0
    cache_read_input_tokens: int = 0
    cache_write_input_tokens: int = 0

    def add(self, usage: dict[str, Any]) -> "TokenUsage":
        return TokenUsage(
            input_tokens=self.input_tokens + int(usage.get("inputTokens", 0) or 0),
            output_tokens=self.output_tokens + int(usage.get("outputTokens", 0) or 0),
            cache_read_input_tokens=self.cache_read_input_tokens + int(usage.get("cacheReadInputTokens", 0) or 0),
            cache_write_input_tokens=self.cache_write_input_tokens + int(usage.get("cacheWriteInputTokens", 0) or 0),
        )

    def plus(self, other: "TokenUsage") -> "TokenUsage":
        return TokenUsage(
            input_tokens=self.input_tokens + other.input_tokens,
            output_tokens=self.output_tokens + other.output_tokens,
            cache_read_input_tokens=self.cache_read_input_tokens + other.cache_read_input_tokens,
            cache_write_input_tokens=self.cache_write_input_tokens + other.cache_write_input_tokens,
        )


class FinalizeRunInput(BaseModel):
    app: str
    run_id: uuid.UUID
    session_id: uuid.UUID
    status: Literal["completed", "cancelled", "failed"]
    output: str = ""
    error: str | None = None
    error_code: str | None = None
    usage: TokenUsage = Field(default_factory=TokenUsage)
    # Workflow が取り込んだ steering 件数。DB 上の件数がこれより多ければ未取り込みがある。
    consumed_steering: int = 0
    force: bool = False


class FinalizeRunResult(BaseModel):
    finalized: bool
    pending_steering: int = 0


# --- Tool I/O -----------------------------------------------------------------
class ExtractTextResult(BaseModel):
    document_id: str
    char_count: int


class ReadDocumentResult(BaseModel):
    document_id: str
    file_name: str
    offset: int
    text: str
    char_count: int
    has_more: bool


class SearchResult(BaseModel):
    title: str
    url: str
    snippet: str


# --- API ----------------------------------------------------------------------
class RunResponse(BaseModel):
    run_id: uuid.UUID
    session_id: uuid.UUID
    status: RunStatus
    output: str | None
    error: str | None
    started_at: datetime
    finished_at: datetime | None


class CancelResponse(BaseModel):
    run_id: uuid.UUID
    status: RunStatus
    cancel_requested: bool


SummarizeMessagesResult.model_rebuild()
