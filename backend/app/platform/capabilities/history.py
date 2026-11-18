"""会話履歴と run 状態の読み書きを行う Activity 群（worker_agent / キュー agent）。

Workflow は I/O をしないので、履歴の読み込み・ストリーミングイベントの発行・
run の終了処理はすべてここを経由する。履歴テーブルはアプリ所有なので、
実際の読み書きは各アプリの HistoryStore に委譲する。
"""

import uuid
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert
from strands.agent.conversation_manager.compression.context_compression import (
    DEFAULT_SUMMARIZATION_PROMPT,
    as_user_summary,
)
from strands.event_loop.streaming import process_stream
from strands.models import Model
from temporalio import activity

from app import apps
from app.config import Settings, get_settings
from app.constants import (
    FINALIZE_RUN_ACTIVITY,
    LOAD_HISTORY_ACTIVITY,
    PUBLISH_EVENT_ACTIVITY,
    RECORD_STEERING_ACTIVITY,
    SAVE_TRANSCRIPT_ACTIVITY,
    SUMMARIZE_MESSAGES_ACTIVITY,
)
from app.platform.db import session_scope
from app.platform.models import AgentMessage, Run
from app.platform.registry import HistoryStore
from app.platform.schemas import (
    CompactionConfig,
    FinalizeRunInput,
    FinalizeRunResult,
    LoadHistoryInput,
    LoadHistoryResult,
    MessageKind,
    PublishEventInput,
    RecordSteeringInput,
    SaveTranscriptInput,
    SummarizeMessagesInput,
    SummarizeMessagesResult,
    TokenUsage,
)
from app.platform.streaming import RunEventPublisher, RunEventReader, StreamEvents, StreamTextAssembler
from app.platform.transcript import StoredTranscriptRow, TranscriptAssembler, TranscriptRunInfo


class RunFinalizer:
    """run の終了処理: 応答の保存 → runs の状態更新 → 終端イベントの発行。

    - 冪等: すでに running でなければ何もしない（Activity の再試行に耐える）
    - completed の場合、Workflow が取り込んでいない steering が DB にあれば終了せず
      ``finalized=False`` を返す（Signal と完了処理の競合対策）
    """

    def __init__(self, store: HistoryStore, publisher: RunEventPublisher, reader: RunEventReader) -> None:
        self.store = store
        self.publisher = publisher
        self.reader = reader

    async def finalize(self, inp: FinalizeRunInput) -> FinalizeRunResult:
        content, kind = await self._resolve_content(inp)

        # runs 行のロックは状態遷移の判定と更新の間だけ持つ。
        # （履歴保存は sessions 行も更新するので、ロックを持ったまま行うと API とのロック順序が逆転する）
        async with session_scope() as db:
            stmt = select(Run).where(Run.id == inp.run_id).with_for_update()
            run = (await db.execute(stmt)).scalar_one_or_none()
            if run is None:
                return FinalizeRunResult(finalized=True)
            if run.status == "running":
                if inp.status == "completed" and not inp.force:
                    # API は runs 行をロックしたまま steering を INSERT → Signal → commit する。
                    # ここでロックを取れた時点で、その steering は必ず見えている。
                    consumed = inp.consumed_steering
                    pending = await self.store.count_steering_messages(inp.run_id) - consumed
                    if pending > 0:
                        return FinalizeRunResult(finalized=False, pending_steering=pending)
                run.status = inp.status
                run.error = inp.error if inp.status == "failed" else None
                run.finished_at = datetime.now(UTC)
            elif run.status != inp.status:
                # 別経路ですでに別の状態で終了している
                return FinalizeRunResult(finalized=True)

        # ここから先は冪等（Activity 再試行で再実行されても重複保存しない）
        if content:
            await self.store.save_assistant_message(inp.session_id, inp.run_id, content, kind)
        await self._publish_terminal_events(inp, content)
        return FinalizeRunResult(finalized=True)

    async def _resolve_content(self, inp: FinalizeRunInput) -> tuple[str, MessageKind]:
        match inp.status:
            case "completed":
                return inp.output, "normal"
            case "cancelled" | "failed":
                # 実行中だったモデル呼び出しの途中までの出力は Workflow 側にはないので、
                # クライアントに配信済みのイベントから部分応答を復元する
                assembler = StreamTextAssembler()
                for entry in await self.reader.read_all(str(inp.run_id)):
                    assembler.feed(entry.data)
                text = assembler.text if len(assembler.text) >= len(inp.output) else inp.output
                return text, "partial"

    async def _publish_terminal_events(self, inp: FinalizeRunInput, content: str) -> None:
        run_id = str(inp.run_id)
        match inp.status:
            case "completed":
                await self.publisher.publish_many(
                    run_id,
                    [StreamEvents.result(self._usages(inp.usage)), StreamEvents.message_done()],
                )
            case "cancelled":
                await self.publisher.publish(run_id, StreamEvents.message_cancelled(content))
            case "failed":
                await self.publisher.publish(
                    run_id,
                    StreamEvents.error(inp.error_code or "INTERNAL_ERROR", inp.error_code == "THROTTLING_ERROR"),
                )

    @staticmethod
    def _usages(usage: TokenUsage) -> list[dict]:
        model_id, region = get_settings().usage_model_info()
        return [{"model_id": model_id, "region": region, "used_tokens": usage.model_dump()}]


class TranscriptRepository:
    """agent_messages の読み書き。"""

    async def save(self, inp: SaveTranscriptInput) -> int:
        """冪等: (session_id, pos) の一意制約で ON CONFLICT DO NOTHING。挿入した行数を返す。"""
        if not inp.rows:
            return 0
        values = [
            {
                "id": uuid.uuid4(),
                "session_id": inp.session_id,
                "run_id": inp.run_id,
                "pos": row.pos,
                "kind": row.kind,
                "role": row.role,
                "content": row.content,
                "covers_through_pos": row.covers_through_pos,
            }
            for row in inp.rows
        ]
        stmt = insert(AgentMessage).values(values).on_conflict_do_nothing(constraint="uq_agent_messages_session_id_pos")
        async with session_scope() as db:
            result = await db.execute(stmt)
        return int(result.rowcount or 0)

    async def load(
        self, session_id: uuid.UUID, exclude_run_id: uuid.UUID
    ) -> tuple[list[TranscriptRunInfo], list[StoredTranscriptRow], set[uuid.UUID], int]:
        """(runs, 復元に使う行, 行を持つ run_id, 最大 pos) を返す。今回の run は含めない。"""
        async with session_scope() as db:
            runs = (
                await db.execute(
                    select(Run.id, Run.status, Run.started_at)
                    .where(Run.session_id == session_id, Run.id != exclude_run_id)
                    .order_by(Run.started_at, Run.id)
                )
            ).all()
            max_pos = await db.scalar(select(func.max(AgentMessage.pos)).where(AgentMessage.session_id == session_id))
            run_ids_with_rows = set(
                (
                    await db.scalars(
                        select(AgentMessage.run_id)
                        .where(AgentMessage.session_id == session_id, AgentMessage.run_id != exclude_run_id)
                        .distinct()
                    )
                ).all()
            )
            summary = (
                await db.scalars(
                    select(AgentMessage)
                    .where(
                        AgentMessage.session_id == session_id,
                        AgentMessage.kind == "summary",
                        AgentMessage.run_id != exclude_run_id,
                    )
                    .order_by(AgentMessage.pos.desc())
                    .limit(1)
                )
            ).one_or_none()
            covers = (summary.covers_through_pos or 0) if summary is not None else 0
            messages = (
                await db.scalars(
                    select(AgentMessage)
                    .where(
                        AgentMessage.session_id == session_id,
                        AgentMessage.kind == "message",
                        AgentMessage.pos > covers,
                        AgentMessage.run_id != exclude_run_id,
                    )
                    .order_by(AgentMessage.pos)
                )
            ).all()
        rows = [self._to_row(m) for m in ([summary] if summary is not None else []) + list(messages)]
        run_infos = [TranscriptRunInfo(id=r.id, status=r.status, started_at=r.started_at) for r in runs]
        return run_infos, rows, run_ids_with_rows, int(max_pos or 0)

    @staticmethod
    def _to_row(message: AgentMessage) -> StoredTranscriptRow:
        return StoredTranscriptRow(
            run_id=message.run_id,
            pos=message.pos,
            kind=message.kind,
            role=message.role,
            content=message.content,
            covers_through_pos=message.covers_through_pos,
        )


class TranscriptHistoryLoader:
    """run の開始時に、モデルに渡す履歴を agent_messages（＋古い run は画面用ログのテキスト）から組み立てる。"""

    def __init__(self, store: HistoryStore, repository: TranscriptRepository, settings: Settings) -> None:
        self.store = store
        self.repository = repository
        self.settings = settings
        self.assembler = TranscriptAssembler()

    async def load(self, inp: LoadHistoryInput) -> LoadHistoryResult:
        runs, rows, run_ids_with_rows, max_pos = await self.repository.load(inp.session_id, inp.run_id)
        texts = await self.store.load_run_texts(inp.session_id, inp.run_id)
        messages = self.assembler.assemble(runs, rows, texts, run_ids_with_rows=run_ids_with_rows)
        return LoadHistoryResult(messages=messages, max_pos=max_pos, compaction=self.compaction_config())

    def compaction_config(self) -> CompactionConfig:
        return CompactionConfig(
            threshold_tokens=self.settings.compaction_threshold_tokens,
            preserve_recent_messages=self.settings.compaction_preserve_recent_messages,
            summary_ratio=self.settings.compaction_summary_ratio,
        )


class TranscriptSummarizer:
    """要約する範囲のメッセージを、素のモデル（TemporalModel ではない）で要約する。

    strands の generate_summary と同じ処理（既定の要約プロンプト・末尾に要約依頼の user 発話・as_user_summary）。
    違いは、範囲の末尾が user のときに要約依頼と 1 つのメッセージにまとめる（user の連続を作らない）ことと、
    run の usage に加算できるよう usage を返すこと。
    """

    REQUEST_TEXT = "Please summarize this conversation."

    def __init__(self, model_factory: Callable[[], Model]) -> None:
        self.model_factory = model_factory

    async def summarize(self, inp: SummarizeMessagesInput) -> SummarizeMessagesResult:
        messages = [{"role": m["role"], "content": list(m["content"])} for m in inp.messages]
        request = {"role": "user", "content": [{"text": self.REQUEST_TEXT}]}
        if messages and messages[-1]["role"] == "user":
            messages[-1]["content"].extend(request["content"])
        else:
            messages.append(request)
        chunks = self.model_factory().stream(messages, tool_specs=None, system_prompt=DEFAULT_SUMMARIZATION_PROMPT)  # type: ignore[arg-type]
        result_message: Any = None
        usage: Any = {}
        async for event in process_stream(chunks):
            if "stop" in event:
                _, result_message, usage, _ = event["stop"]
        if result_message is None:
            raise RuntimeError("Failed to generate summary: no response from model")
        return SummarizeMessagesResult(
            message=dict(as_user_summary(result_message)), usage=TokenUsage().add(dict(usage))
        )


def _store_for(app: str) -> HistoryStore:
    return apps.history_stores()[app]


@activity.defn(name=LOAD_HISTORY_ACTIVITY)
async def load_history(inp: LoadHistoryInput) -> LoadHistoryResult:
    loader = TranscriptHistoryLoader(_store_for(inp.app), TranscriptRepository(), get_settings())
    return await loader.load(inp)


@activity.defn(name=SAVE_TRANSCRIPT_ACTIVITY)
async def save_transcript(inp: SaveTranscriptInput) -> int:
    return await TranscriptRepository().save(inp)


def _plain_model() -> Model:
    from app.platform.model import ModelFactory

    return ModelFactory(get_settings()).create_plain()


@activity.defn(name=SUMMARIZE_MESSAGES_ACTIVITY)
async def summarize_messages(inp: SummarizeMessagesInput) -> SummarizeMessagesResult:
    return await TranscriptSummarizer(_plain_model).summarize(inp)


@activity.defn(name=PUBLISH_EVENT_ACTIVITY)
async def publish_stream_event(inp: PublishEventInput) -> str:
    return await RunEventPublisher().publish(str(inp.run_id), inp.event)


@activity.defn(name=RECORD_STEERING_ACTIVITY)
async def record_steering_injected(inp: RecordSteeringInput) -> None:
    """steering の取り込みを記録する。メッセージ本体は受付時に API が kind=steering で保存済み。"""
    event = StreamEvents.steering_injected(
        [{"message_id": str(m.message_id), "content": m.content} for m in inp.messages]
    )
    await RunEventPublisher().publish(str(inp.run_id), event)


@activity.defn(name=FINALIZE_RUN_ACTIVITY)
async def finalize_run(inp: FinalizeRunInput) -> FinalizeRunResult:
    finalizer = RunFinalizer(_store_for(inp.app), RunEventPublisher(), RunEventReader())
    return await finalizer.finalize(inp)
