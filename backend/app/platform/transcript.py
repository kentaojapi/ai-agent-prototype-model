"""モデル用の会話履歴（agent_messages）を扱う純粋なロジック。I/O をしないので Workflow 内でも使える。

- TranscriptSanitizer : キャンセル・失敗した run の不完全な messages を保存できる形に整える
- TranscriptPayload   : Temporal のペイロード上限に収めるための切り詰めと分割
- CompactionPlanner   : 要約する範囲（先頭からいくつ）を決める
- TranscriptAssembler : agent_messages の行（と古い run のテキスト）から、次の run の履歴を組み立てる
- TranscriptTracker   : Workflow 内で、agent.messages の各メッセージの pos と保存状態を追跡する
"""

import json
import uuid
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from strands.agent.conversation_manager.compression.context_compression import adjust_split_point_for_tool_pairs
from strands.types.content import _ensure_tracking_id
from strands.types.exceptions import ContextWindowOverflowException

from app.platform.schemas import RunTextMessage, TranscriptMessage, TranscriptRow

Message = dict[str, Any]


class TranscriptSanitizer:
    """保存前の整形（キャンセル・失敗した run の agent.messages は不完全なことがある）。

    - toolUse を含む assistant の直後に、全 toolUseId に対応する toolResult がなければ、その assistant 以降を捨てる
    - 対応する toolUse（直前の assistant）がない toolResult ブロックは捨てる（ブロックが空になったメッセージごと）
    - 末尾が user で終わるのは許す（復元側で扱う）
    """

    @classmethod
    def sanitize(cls, messages: list[Message]) -> list[Message]:
        result: list[Message] = []
        open_tool_ids: set[str] = set()
        for index, message in enumerate(messages):
            match message.get("role"):
                case "assistant":
                    tool_ids = cls._tool_use_ids(message)
                    if tool_ids and not tool_ids <= cls._tool_result_ids(cls._next(messages, index)):
                        break
                    open_tool_ids = tool_ids
                    result.append(message)
                case _:
                    content = [
                        block
                        for block in message.get("content", [])
                        if "toolResult" not in block or block["toolResult"].get("toolUseId") in open_tool_ids
                    ]
                    open_tool_ids = set()
                    if not content:
                        continue
                    changed = len(content) != len(message["content"])
                    result.append({**message, "content": content} if changed else message)
        return result

    @staticmethod
    def _next(messages: list[Message], index: int) -> Message | None:
        return messages[index + 1] if index + 1 < len(messages) else None

    @staticmethod
    def _tool_use_ids(message: Message | None) -> set[str]:
        if message is None or message.get("role") != "assistant":
            return set()
        return {block["toolUse"]["toolUseId"] for block in message.get("content", []) if "toolUse" in block}

    @staticmethod
    def _tool_result_ids(message: Message | None) -> set[str]:
        if message is None or message.get("role") != "user":
            return set()
        return {block["toolResult"]["toolUseId"] for block in message.get("content", []) if "toolResult" in block}


class TranscriptPayload:
    """Temporal のペイロード上限（既定 2MB）を超えないようにする。閾値はテストで差し替えられるようクラス変数。"""

    MAX_TOOL_RESULT_CHARS = 20_000
    MAX_BATCH_BYTES = 1_000_000
    TRUNCATION_NOTE = "\n\n（{total} 文字中 先頭 {kept} 文字のみ保存）"

    @classmethod
    def limit_content(cls, content: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """toolResult の中の大きなテキスト（または JSON）を切り詰める。元の content は変更しない。"""
        return [cls._limit_block(block) for block in content]

    @classmethod
    def _limit_block(cls, block: dict[str, Any]) -> dict[str, Any]:
        match block:
            case {"toolResult": dict(tool_result)}:
                inner = [cls._limit_result_block(b) for b in tool_result.get("content", [])]
                return {**block, "toolResult": {**tool_result, "content": inner}}
            case _:
                return block

    @classmethod
    def _limit_result_block(cls, block: dict[str, Any]) -> dict[str, Any]:
        match block:
            case {"text": str(text)} if len(text) > cls.MAX_TOOL_RESULT_CHARS:
                return {"text": cls._truncate(text)}
            case {"json": value}:
                serialized = json.dumps(value, ensure_ascii=False)
                if len(serialized) > cls.MAX_TOOL_RESULT_CHARS:
                    return {"text": cls._truncate(serialized)}
                return block
            case _:
                return block

    @classmethod
    def _truncate(cls, text: str) -> str:
        kept = cls.MAX_TOOL_RESULT_CHARS
        return text[:kept] + cls.TRUNCATION_NOTE.format(total=len(text), kept=kept)

    @classmethod
    def batches(cls, rows: list[TranscriptRow]) -> list[list[TranscriptRow]]:
        """JSON にしたサイズで行を分割する（1 行で上限を超える場合はその行だけのバッチにする）。"""
        result: list[list[TranscriptRow]] = []
        current: list[TranscriptRow] = []
        size = 0
        for row in rows:
            row_size = len(row.model_dump_json().encode())
            if current and size + row_size > cls.MAX_BATCH_BYTES:
                result.append(current)
                current, size = [], 0
            current.append(row)
            size += row_size
        if current:
            result.append(current)
        return result


@dataclass(frozen=True)
class CompactionPlanner:
    """要約する範囲 ``messages[:split]`` の split を決める（strands の SummarizingConversationManager と同じ考え方）。

    - 古い側の ``summary_ratio`` 割合を要約し、直近 ``preserve_recent_messages`` 件は残す
    - 分割位置は toolUse / toolResult のペアを崩さない（strands の adjust_split_point_for_tool_pairs）
    - 要約メッセージは user なので、残す側の先頭は assistant になるよう分割位置を進める（user の連続を作らない）
    - ``min_split``: これより前は必ず要約に含める（行がない古い run のテキストを一部だけ要約しないため）
    """

    preserve_recent_messages: int = 10
    summary_ratio: float = 0.3

    def plan(self, messages: list[Message], *, min_split: int = 0, has_summary_head: bool = False) -> int | None:
        total = len(messages)
        count = min(max(1, int(total * self.summary_ratio)), total - self.preserve_recent_messages)
        if count <= 0:
            return None
        count = max(count, min_split)
        while True:
            try:
                count = adjust_split_point_for_tool_pairs(messages, count)
            except ContextWindowOverflowException:
                return None
            if count >= total:
                return None
            if messages[count].get("role") == "assistant":
                break
            count += 1
        if count == 1 and has_summary_head:
            return None  # 前回の要約だけを要約し直しても短くならない
        return count


@dataclass(frozen=True)
class TranscriptRunInfo:
    id: uuid.UUID
    status: str
    started_at: datetime


@dataclass(frozen=True)
class StoredTranscriptRow:
    run_id: uuid.UUID
    pos: int
    kind: str
    role: str
    content: list[dict[str, Any]]
    covers_through_pos: int | None = None


class TranscriptAssembler:
    """次の run の開始時に、モデルに渡す履歴を組み立てる。

    1. 最新の要約（あれば）を先頭に置き、``pos > covers_through_pos`` の message 行を run ごとに続ける
    2. agent_messages に行がない古い run は、アプリの画面用ログのテキストで補う（runs.started_at の順に統合）。
       要約がある場合、要約を作った run より前に始まった古い run は要約に含まれているので補わない
    3. キャンセル・失敗した run の記録が user で終わる場合は、partial の行（なければ注記）を assistant として補う
    4. 同じ role の連続は content をつないで 1 つにする（Bedrock Converse の制約）
    5. 先頭は user で始まるようにする
    """

    INTERRUPTED_NOTE = "（この応答は完了しませんでした）"
    INTERRUPTED_STATUSES = ("cancelled", "failed")

    def assemble(
        self,
        runs: list[TranscriptRunInfo],
        rows: list[StoredTranscriptRow],
        texts: list[RunTextMessage],
        *,
        run_ids_with_rows: set[uuid.UUID] | None = None,
    ) -> list[TranscriptMessage]:
        """``rows`` は要約より後の行だけでもよい。その場合、要約に含まれて行が見えなくなった run も
        「agent_messages に行がある run」として扱えるよう ``run_ids_with_rows`` を渡すこと。"""
        summary = max((r for r in rows if r.kind == "summary"), key=lambda r: r.pos, default=None)
        covers = (summary.covers_through_pos or 0) if summary is not None else 0
        runs_with_rows = run_ids_with_rows if run_ids_with_rows is not None else {r.run_id for r in rows}
        started = {run.id: run.started_at for run in runs}
        summary_started = started.get(summary.run_id) if summary is not None else None

        segments: list[tuple[datetime, int, list[TranscriptMessage]]] = []
        for order, run in enumerate(runs):
            if run.id in runs_with_rows:
                run_rows = sorted((r for r in rows if r.run_id == run.id and r.kind == "message"), key=lambda r: r.pos)
                visible = [r for r in run_rows if r.pos > covers]
                messages = [TranscriptMessage(role=r.role, content=r.content, pos=r.pos) for r in visible]  # type: ignore[arg-type]
                if messages and run.status in self.INTERRUPTED_STATUSES and messages[-1].role == "user":
                    messages.append(self._interrupted(run.id, texts, messages[-1].pos))
            else:
                if summary_started is not None and run.started_at < summary_started:
                    continue
                messages = self._legacy(texts, run.id)
            segments.append((run.started_at, order, messages))
        # run に紐づかない画面用ログ（run_id が NULL）は作成時刻で並べる
        if summary is None:
            for order, text in enumerate(t for t in texts if t.run_id is None):
                segments.append((text.created_at, len(runs) + order, [self._from_text(text)]))
        segments.sort(key=lambda s: (s[0], s[1]))

        result: list[TranscriptMessage] = []
        if summary is not None:
            result.append(TranscriptMessage(role="user", content=summary.content, pos=covers))
        for _, _, messages in segments:
            result.extend(messages)
        result = self.merge_roles(result)
        while result and result[0].role != "user":
            result.pop(0)
        if result and result[-1].role == "user":
            # 次の run の発話が user として続くので、user の連続にならないよう末尾を閉じる
            closing = TranscriptMessage(role="assistant", content=[{"text": self.INTERRUPTED_NOTE}], pos=result[-1].pos)
            result.append(closing)
        return result

    def _interrupted(self, run_id: uuid.UUID, texts: list[RunTextMessage], pos: int | None) -> TranscriptMessage:
        partial = [t for t in texts if t.run_id == run_id and t.kind == "partial" and t.role == "assistant"]
        text = partial[-1].content if partial else self.INTERRUPTED_NOTE
        return TranscriptMessage(role="assistant", content=[{"text": text}], pos=pos)

    def _legacy(self, texts: list[RunTextMessage], run_id: uuid.UUID) -> list[TranscriptMessage]:
        run_texts = sorted((t for t in texts if t.run_id == run_id), key=lambda t: t.created_at)
        return [self._from_text(t) for t in run_texts]

    @staticmethod
    def _from_text(text: RunTextMessage) -> TranscriptMessage:
        return TranscriptMessage(role=text.role, content=[{"text": text.content}], pos=None)

    @staticmethod
    def merge_roles(messages: list[TranscriptMessage]) -> list[TranscriptMessage]:
        merged: list[TranscriptMessage] = []
        for message in messages:
            if merged and merged[-1].role == message.role:
                last = merged[-1]
                pos = message.pos if message.pos is not None else last.pos
                merged[-1] = TranscriptMessage(role=last.role, content=[*last.content, *message.content], pos=pos)
            else:
                merged.append(message)
        return merged


@dataclass
class TranscriptTracker:
    """Workflow 内で agent.messages の各メッセージの pos と保存状態を追跡する。

    要約で agent.messages の先頭側が置き換わるので、位置ではなく strands の tracking_id で対応付ける。
    - 復元したメッセージ: DB の pos（古い run のテキストから補ったものは None＝「旧形式」）。保存済み扱い
    - 今回の run で増えたメッセージ: 保存時に pos を割り当てる（再試行で番号がずれないよう、一度決めた pos は固定）
    - 要約メッセージ: pos として covers_through_pos を持つ（次の要約の covers_through_pos の計算に使う）
    """

    max_pos: int = 0
    _positions: dict[str, int] = field(default_factory=dict)
    _restored: set[str] = field(default_factory=set)
    _legacy: set[str] = field(default_factory=set)
    _summaries: set[str] = field(default_factory=set)
    _saved: set[str] = field(default_factory=set)
    _compacted_run_messages: list[Message] = field(default_factory=list)

    @staticmethod
    def key(message: Message) -> str:
        return _ensure_tracking_id(message)  # type: ignore[arg-type]

    def restore(self, messages: list[Message], positions: list[int | None]) -> None:
        for message, pos in zip(messages, positions, strict=True):
            key = self.key(message)
            self._restored.add(key)
            if pos is None:
                self._legacy.add(key)
            else:
                self._positions[key] = pos

    def is_saved(self, message: Message) -> bool:
        key = self.key(message)
        return key in self._restored or key in self._summaries or key in self._saved

    def is_summary(self, message: Message) -> bool:
        return self.key(message) in self._summaries

    def pos_of(self, message: Message) -> int | None:
        return self._positions.get(self.key(message))

    def allocate(self, message: Message) -> int:
        key = self.key(message)
        if key not in self._positions:
            self.max_pos += 1
            self._positions[key] = self.max_pos
        return self._positions[key]

    def allocate_new(self) -> int:
        self.max_pos += 1
        return self.max_pos

    def mark_saved(self, messages: list[Message]) -> None:
        self._saved.update(self.key(m) for m in messages)

    def min_split(self, messages: list[Message]) -> int:
        """旧形式（pos なし）の復元メッセージをすべて含む最小の split。"""
        indexes = [i for i, m in enumerate(messages) if self.key(m) in self._legacy]
        return indexes[-1] + 1 if indexes else 0

    def covers_through(self, summarized: list[Message]) -> int:
        positions = [p for p in (self.pos_of(m) for m in summarized) if p is not None]
        return max(positions, default=0)

    def mark_summary(self, message: Message, covers_through_pos: int, summarized: list[Message]) -> None:
        key = self.key(message)
        self._summaries.add(key)
        self._positions[key] = covers_through_pos
        self._compacted_run_messages.extend(m for m in summarized if self._is_run_message(m))

    def run_messages(self, messages: list[Message]) -> list[Message]:
        """今回の run で追加されたメッセージ（要約で agent.messages から消えたものも含む）。"""
        return [*self._compacted_run_messages, *(m for m in messages if self._is_run_message(m))]

    def _is_run_message(self, message: Message) -> bool:
        key = self.key(message)
        return key not in self._restored and key not in self._summaries
