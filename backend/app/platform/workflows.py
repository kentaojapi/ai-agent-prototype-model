"""AgentRunWorkflow: 1 run（ユーザーの 1 発話）= 1 Workflow 実行の汎用ランタイム。

- Workflow 内では I/O を行わない。DB / Redis への読み書きはすべて Activity 経由。
- モデル呼び出しとツール呼び出しは temporalio-strands-agents により Activity 化される。
- steering は Signal で受け取り、ターン境界（次のモデル呼び出しの直前、またはループ終了後）で取り込む。
- キャンセルは協調的に処理し、部分応答の保存と状態更新を Activity で行ってから終了する。
- モデルに渡した会話履歴（toolUse / toolResult を含む）は agent_messages に保存し、次の run でそのまま復元する。
  会話が長くなったら古い範囲を LLM で要約して置き換える（TranscriptRecorder）。

既知の制約: finalize の強制終了（steering の Signal が STEERING_ARRIVAL_TIMEOUT 内に届かず force=True）で
取り込まれなかった steering は agent_messages に入らない（画面用の messages には kind=steering で残る）。
"""

import asyncio
import json
from datetime import timedelta
from typing import Any

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ApplicationError
from temporalio.exceptions import CancelledError as TemporalCancelledError

with workflow.unsafe.imports_passed_through():
    from strands.hooks import (
        AfterToolCallEvent,
        BeforeModelCallEvent,
        BeforeToolCallEvent,
        HookProvider,
        HookRegistry,
    )

    from app import apps
    from app.constants import (
        AGENT_RUN_WORKFLOW,
        AGENT_TASK_QUEUE,
        FINALIZE_RUN_ACTIVITY,
        LOAD_HISTORY_ACTIVITY,
        PUBLISH_EVENT_ACTIVITY,
        RECORD_STEERING_ACTIVITY,
        SAVE_TRANSCRIPT_ACTIVITY,
        STEER_SIGNAL,
        SUMMARIZE_MESSAGES_ACTIVITY,
        TRANSCRIPT_PATCH,
    )
    from app.platform.registry import AgentBuildContext, AgentSpec
    from app.platform.schemas import (
        FinalizeRunInput,
        FinalizeRunResult,
        HistoryMessage,
        LoadHistoryInput,
        LoadHistoryResult,
        PublishEventInput,
        RecordSteeringInput,
        RunInput,
        RunOutput,
        SaveTranscriptInput,
        SteeringMessage,
        SummarizeMessagesInput,
        SummarizeMessagesResult,
        TokenUsage,
        TranscriptRow,
    )
    from app.platform.streaming import StreamEvents
    from app.platform.transcript import CompactionPlanner, TranscriptPayload, TranscriptSanitizer, TranscriptTracker

    # Agent 定義（各アプリの agent.py）は Workflow の外で一度だけ読み込む
    AGENT_SPECS: dict[str, AgentSpec] = apps.agent_specs()


class ErrorClassifier:
    """例外（の cause チェーン）から SSE の errorCode を決める。"""

    CODES = {
        "ModelThrottledException": ("THROTTLING_ERROR", True),
        "ContextWindowOverflowException": ("CONTEXT_WINDOW_OVERFLOW_ERROR", False),
        "MaxTokensReachedException": ("MAX_TOKENS_EXCEEDED_ERROR", False),
        "EventLoopException": ("EVENT_LOOP_ERROR", False),
    }
    DEFAULT = ("INTERNAL_ERROR", False)

    @classmethod
    def classify(cls, error: BaseException) -> tuple[str, bool]:
        current: BaseException | None = error
        while current is not None:
            names = [type(current).__name__, getattr(current, "type", None) or ""]
            for name in names:
                if name in cls.CODES:
                    return cls.CODES[name]
            current = current.__cause__
        return cls.DEFAULT


class CancellationDetector:
    """Workflow のキャンセルは、実行中 Activity の ``ActivityError(cause=CancelledError)`` として
    届くことがある（asyncio.CancelledError とは限らない）。cause チェーンを辿って判定する。"""

    @staticmethod
    def is_cancellation(error: BaseException | None) -> bool:
        current = error
        while current is not None:
            if isinstance(current, asyncio.CancelledError | TemporalCancelledError):
                return True
            current = current.__cause__
        return False


class SteeringFormatter:
    """steering メッセージをモデルに渡すテキストにする。"""

    HEADER = "[ユーザーが実行中に追加したメッセージ]"

    @classmethod
    def format(cls, messages: list[SteeringMessage]) -> str:
        body = "\n\n".join(m.content for m in messages)
        return f"{cls.HEADER}\n{body}"


class TranscriptRecorder:
    """agent_messages への保存と、会話の要約（compaction）を行う（Workflow 側）。

    - 保存: 未保存のメッセージに pos を割り当てて save_transcript を呼ぶ（冪等。pos は Workflow が決める）
    - 要約: 入力トークン数がしきい値を超えたら、古い範囲を summarize_messages で要約し、
      範囲内の未保存メッセージ → 要約行の順に保存してから agent.messages を置き換える。
      要約に失敗してもモデル呼び出しはそのまま続ける（run を失敗させない）
    """

    SAVE_TIMEOUT = timedelta(seconds=30)
    SAVE_RETRY = RetryPolicy(maximum_attempts=10, initial_interval=timedelta(seconds=1))
    SUMMARIZE_TIMEOUT = timedelta(minutes=5)
    SUMMARIZE_RETRY = RetryPolicy(maximum_attempts=2, initial_interval=timedelta(seconds=2))

    def __init__(self, run_input: RunInput, history: LoadHistoryResult) -> None:
        self.run_input = run_input
        self.config = history.compaction
        self.planner = CompactionPlanner(
            preserve_recent_messages=self.config.preserve_recent_messages, summary_ratio=self.config.summary_ratio
        )
        self.tracker = TranscriptTracker(max_pos=history.max_pos)
        # 要約の LLM 呼び出しのトークン使用量（run の usage に加算する）
        self.usage = TokenUsage()
        self.compactions = 0

    def restore(self, history: LoadHistoryResult) -> list[dict[str, Any]]:
        """復元した履歴を Agent に渡す messages にする（content は変換しない）。"""
        messages: list[dict[str, Any]] = [{"role": m.role, "content": m.content} for m in history.messages]
        self.tracker.restore(messages, [m.pos for m in history.messages])
        return messages

    def run_messages(self, messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
        return self.tracker.run_messages(messages)

    # --- 保存 --------------------------------------------------------------------
    async def save_pending(self, messages: list[dict[str, Any]]) -> None:
        """未保存のメッセージを保存する。キャンセル・失敗した run の不完全な末尾は整形してから保存する。"""
        pending = [m for m in TranscriptSanitizer.sanitize(messages) if not self.tracker.is_saved(m)]
        await self._save([self._row(m) for m in pending])
        self.tracker.mark_saved(pending)

    def _row(self, message: dict[str, Any]) -> TranscriptRow:
        return TranscriptRow(
            pos=self.tracker.allocate(message),
            role=message["role"],
            content=TranscriptPayload.limit_content(message["content"]),
        )

    async def _save(self, rows: list[TranscriptRow]) -> None:
        for batch in TranscriptPayload.batches(rows):
            await workflow.execute_activity(
                SAVE_TRANSCRIPT_ACTIVITY,
                SaveTranscriptInput(session_id=self.run_input.session_id, run_id=self.run_input.run_id, rows=batch),
                task_queue=AGENT_TASK_QUEUE,
                start_to_close_timeout=self.SAVE_TIMEOUT,
                retry_policy=self.SAVE_RETRY,
                result_type=int,
            )

    # --- 要約 --------------------------------------------------------------------
    def should_compact(self, messages: list[dict[str, Any]], projected_input_tokens: int | None) -> bool:
        if self.config.threshold_tokens <= 0:
            return False
        tokens = projected_input_tokens if projected_input_tokens is not None else self._last_input_tokens(messages)
        return tokens is not None and tokens >= self.config.threshold_tokens

    async def compact(self, messages: list[dict[str, Any]]) -> bool:
        """古い範囲を要約で置き換える。置き換えたら True。失敗は警告ログだけ残して False。"""
        has_summary_head = bool(messages) and self.tracker.is_summary(messages[0])
        split = self.planner.plan(
            messages, min_split=self.tracker.min_split(messages), has_summary_head=has_summary_head
        )
        if split is None:
            workflow.logger.warning("compaction skipped: no valid range to summarize")
            return False
        summarized = list(messages[:split])
        try:
            result: SummarizeMessagesResult = await workflow.execute_activity(
                SUMMARIZE_MESSAGES_ACTIVITY,
                SummarizeMessagesInput(
                    run_id=self.run_input.run_id,
                    messages=[{"role": m["role"], "content": m["content"]} for m in summarized],
                ),
                task_queue=AGENT_TASK_QUEUE,
                start_to_close_timeout=self.SUMMARIZE_TIMEOUT,
                retry_policy=self.SUMMARIZE_RETRY,
                result_type=SummarizeMessagesResult,
            )
            self.usage = self.usage.plus(result.usage)
            # 範囲内の未保存メッセージ（今回の run で増えたもの）を先に保存して pos を確定させ、続けて要約行を保存する
            unsaved = [m for m in summarized if not self.tracker.is_saved(m)]
            rows = [self._row(m) for m in unsaved]
            covers = self.tracker.covers_through(summarized)
            summary_content = list(result.message["content"])
            summary_row = TranscriptRow(
                pos=self.tracker.allocate_new(),
                kind="summary",
                role="user",
                content=summary_content,
                covers_through_pos=covers,
            )
            await self._save([*rows, summary_row])
            self.tracker.mark_saved(unsaved)
        except Exception as e:
            if CancellationDetector.is_cancellation(e):
                raise
            workflow.logger.warning("compaction failed; continuing without it: %s", e)
            return False
        summary_message: dict[str, Any] = {"role": "user", "content": summary_content}
        self.tracker.mark_summary(summary_message, covers, summarized)
        messages[:split] = [summary_message]
        self.compactions += 1
        return True

    @staticmethod
    def _last_input_tokens(messages: list[dict[str, Any]]) -> int | None:
        """直前のモデル呼び出しの入力トークン数（キャッシュ分を含む）。"""
        for message in reversed(messages):
            usage = message.get("metadata", {}).get("usage") if message.get("role") == "assistant" else None
            if usage:
                keys = ("inputTokens", "cacheReadInputTokens", "cacheWriteInputTokens")
                return sum(int(usage.get(k, 0) or 0) for k in keys)
        return None


class RunEventHooks(HookProvider):
    """Strands のフックから、ツール開始／終了の表示イベント発行と steering の取り込みを行う。"""

    PUBLISH_TIMEOUT = timedelta(seconds=10)
    PUBLISH_RETRY = RetryPolicy(maximum_attempts=5, initial_interval=timedelta(milliseconds=200))
    RESULT_MAX_CHARS = 4_000

    def __init__(self, run: "AgentRunWorkflow", spec: AgentSpec, run_input: RunInput) -> None:
        self.run = run
        self.spec = spec
        self.run_input = run_input

    def register_hooks(self, registry: HookRegistry, **kwargs: Any) -> None:
        registry.add_callback(BeforeModelCallEvent, self.on_before_model_call)
        registry.add_callback(BeforeToolCallEvent, self.on_before_tool_call)
        registry.add_callback(AfterToolCallEvent, self.on_after_tool_call)

    async def publish(self, event: dict[str, Any]) -> None:
        await workflow.execute_activity(
            PUBLISH_EVENT_ACTIVITY,
            PublishEventInput(run_id=self.run_input.run_id, event=event),
            task_queue=AGENT_TASK_QUEUE,
            start_to_close_timeout=self.PUBLISH_TIMEOUT,
            retry_policy=self.PUBLISH_RETRY,
        )

    async def on_before_model_call(self, event: BeforeModelCallEvent) -> None:
        """ターン境界: ① 溜まった steering を直前の user メッセージ（ツール結果 or 発話）に追記する
        ② 入力が長くなっていれば古い範囲を要約する（①の steering は直近のメッセージにあるので要約で消えない）。"""
        messages = event.agent.messages
        if self.run.has_pending_steering() and messages and messages[-1]["role"] == "user":
            batch = self.run.drain_steering()
            messages[-1]["content"].append({"text": SteeringFormatter.format(batch)})
            await self.run.record_steering(batch)
        transcript = self.run.transcript
        if transcript is not None and transcript.should_compact(messages, event.projected_input_tokens):
            await transcript.compact(messages)

    async def on_before_tool_call(self, event: BeforeToolCallEvent) -> None:
        tool_use = event.tool_use
        name = tool_use["name"]
        await self.publish(StreamEvents.tool_use_start(name, tool_use["toolUseId"], self.spec.tool_message(name).start))

    async def on_after_tool_call(self, event: AfterToolCallEvent) -> None:
        if CancellationDetector.is_cancellation(event.exception):
            # ツール Activity がキャンセルで終わった＝Workflow のキャンセル要求。
            # そのままだとツールエラー扱いでエージェントループが続くので、ここで中断する。
            raise asyncio.CancelledError()
        tool_use = event.tool_use
        name = tool_use["name"]
        messages = self.spec.tool_message(name)
        result = event.result
        first_text = self._first_text(result.get("content", []))
        if result.get("status") == "error" or event.exception is not None:
            await self.publish(
                StreamEvents.tool_use_error(
                    name,
                    tool_use["toolUseId"],
                    {"message": first_text or str(event.exception), "retryable": False},
                    messages.error,
                )
            )
            return
        await self.publish(
            StreamEvents.tool_use_result(name, tool_use["toolUseId"], self._parse_result(first_text), messages.success)
        )

    @staticmethod
    def _first_text(content: list[dict[str, Any]]) -> str | None:
        for block in content[:1]:
            match block:
                case {"text": str(text)}:
                    return text
                case {"json": value}:
                    return json.dumps(value, ensure_ascii=False)
        return None

    def _parse_result(self, text: str | None) -> Any:
        """sse-interface.md: JSON オブジェクトとして読めればオブジェクト、それ以外は文字列のまま。"""
        if text is None or text == "":
            return None
        try:
            parsed = json.loads(text)
        except ValueError:
            parsed = None
        if isinstance(parsed, dict):
            return parsed
        return text[: self.RESULT_MAX_CHARS]


@workflow.defn(name=AGENT_RUN_WORKFLOW)
class AgentRunWorkflow:
    LIFECYCLE_TIMEOUT = timedelta(seconds=30)
    LIFECYCLE_RETRY = RetryPolicy(maximum_attempts=10, initial_interval=timedelta(seconds=1))
    # finalize が「未取り込みの steering あり」と返したとき、Signal の到着を待つ上限
    STEERING_ARRIVAL_TIMEOUT = timedelta(seconds=30)

    def __init__(self) -> None:
        self.steering_queue: list[SteeringMessage] = []
        self.consumed_steering = 0
        self.usage = TokenUsage()
        self.run_input: RunInput | None = None
        # agent_messages の保存・要約（TRANSCRIPT_PATCH より前に開始した Workflow のリプレイでは None）
        self.transcript: TranscriptRecorder | None = None
        self.start_index = 0

    # --- Signal ------------------------------------------------------------------
    @workflow.signal(name=STEER_SIGNAL)
    def steer(self, message: SteeringMessage) -> None:
        self.steering_queue.append(message)

    def has_pending_steering(self) -> bool:
        return len(self.steering_queue) > 0

    def drain_steering(self) -> list[SteeringMessage]:
        batch, self.steering_queue = self.steering_queue, []
        self.consumed_steering += len(batch)
        return batch

    async def record_steering(self, batch: list[SteeringMessage]) -> None:
        assert self.run_input is not None
        await workflow.execute_activity(
            RECORD_STEERING_ACTIVITY,
            RecordSteeringInput(run_id=self.run_input.run_id, messages=batch),
            task_queue=AGENT_TASK_QUEUE,
            start_to_close_timeout=self.LIFECYCLE_TIMEOUT,
            retry_policy=self.LIFECYCLE_RETRY,
        )

    # --- Run ---------------------------------------------------------------------
    @workflow.run
    async def run(self, run_input: RunInput) -> RunOutput:
        self.run_input = run_input
        spec = AGENT_SPECS[run_input.app]
        hooks = RunEventHooks(self, spec, run_input)
        await hooks.publish(
            StreamEvents.message_start({"run_id": str(run_input.run_id), "session_id": str(run_input.session_id)})
        )

        messages = await self._load_history(run_input)
        agent = spec.build(AgentBuildContext(messages=messages, hooks=[hooks]))
        self.start_index = len(agent.messages)

        try:
            await self._invoke(agent, run_input.prompt)
            output = await self._continue_until_finalized(agent)
        except asyncio.CancelledError:
            await self._save_transcript_best_effort(agent)
            await self._finalize(status="cancelled", output=self._collect_output(self._run_messages(agent)))
            raise
        except Exception as e:
            if CancellationDetector.is_cancellation(e):
                await self._save_transcript_best_effort(agent)
                await self._finalize(status="cancelled", output=self._collect_output(self._run_messages(agent)))
                # asyncio.CancelledError で終えると Workflow は Cancelled として完了する
                raise asyncio.CancelledError() from e
            code, retryable = ErrorClassifier.classify(e)
            workflow.logger.exception("agent run failed")
            await self._save_transcript_best_effort(agent)
            await self._finalize(
                status="failed",
                output=self._collect_output(self._run_messages(agent)),
                error=str(e)[:2000] or type(e).__name__,
                error_code=code,
            )
            raise ApplicationError(str(e) or type(e).__name__, type=code, non_retryable=not retryable) from e
        return RunOutput(status="completed", output=output)

    async def _load_history(self, run_input: RunInput) -> list[dict[str, Any]]:
        inp = LoadHistoryInput(app=run_input.app, session_id=run_input.session_id, run_id=run_input.run_id)
        options: dict[str, Any] = {
            "task_queue": AGENT_TASK_QUEUE,
            "start_to_close_timeout": self.LIFECYCLE_TIMEOUT,
            "retry_policy": self.LIFECYCLE_RETRY,
        }
        if workflow.patched(TRANSCRIPT_PATCH):
            history: LoadHistoryResult = await workflow.execute_activity(
                LOAD_HISTORY_ACTIVITY, inp, result_type=LoadHistoryResult, **options
            )
            self.transcript = TranscriptRecorder(run_input, history)
            return self.transcript.restore(history)
        # 旧経路（この変更より前に開始した Workflow のリプレイ）: テキストだけの履歴。保存・要約はしない。
        # 記録済みの結果は list[HistoryMessage]。新しいワーカーで実際に実行された場合は新しい形が返るので両方受ける。
        raw: Any = await workflow.execute_activity(LOAD_HISTORY_ACTIVITY, inp, result_type=Any, **options)
        if isinstance(raw, dict):
            return [{"role": m.role, "content": m.content} for m in LoadHistoryResult.model_validate(raw).messages]
        legacy = [HistoryMessage.model_validate(m) for m in raw]
        return [{"role": m.role, "content": [{"text": m.content}]} for m in legacy]

    def _run_messages(self, agent: Any) -> list[dict[str, Any]]:
        """今回の run で追加されたメッセージ（要約で agent.messages から消えたものも含む）。"""
        if self.transcript is None:
            return agent.messages[self.start_index :]
        return self.transcript.run_messages(agent.messages)

    async def _save_transcript(self, agent: Any) -> None:
        """finalize の直前に、未保存のメッセージを agent_messages に保存する。"""
        if self.transcript is not None:
            await self.transcript.save_pending(agent.messages)

    async def _save_transcript_best_effort(self, agent: Any) -> None:
        """キャンセル・失敗の経路用。保存に失敗しても run の終了処理（finalize）は必ず行う。"""
        try:
            await self._save_transcript(agent)
        except Exception:
            workflow.logger.exception("failed to save transcript")

    async def _continue_until_finalized(self, agent: Any) -> str:
        force = False
        while True:
            # ループ終了後に届いていた steering は、追加の user ターンとして続きを回す
            while self.has_pending_steering():
                batch = self.drain_steering()
                await self.record_steering(batch)
                await self._invoke(agent, SteeringFormatter.format(batch))

            output = self._collect_output(self._run_messages(agent))
            # 強制終了（force=True）で取り込まれなかった steering は agent_messages には入らない（既知の制約）
            await self._save_transcript(agent)
            result = await self._finalize(status="completed", output=output, force=force)
            if result.finalized:
                return output
            try:
                await workflow.wait_condition(self.has_pending_steering, timeout=self.STEERING_ARRIVAL_TIMEOUT)
            except TimeoutError:
                workflow.logger.warning("steering signal did not arrive; forcing finalize")
                force = True

    async def _invoke(self, agent: Any, prompt: str) -> None:
        result = await agent.invoke_async(prompt)
        # accumulated_usage は Agent の生存期間（＝この run）全体の累計なので加算せず置き換える
        self.usage = TokenUsage().add(dict(result.metrics.accumulated_usage))

    async def _finalize(
        self,
        *,
        status: str,
        output: str,
        error: str | None = None,
        error_code: str | None = None,
        force: bool = False,
    ) -> FinalizeRunResult:
        assert self.run_input is not None
        return await workflow.execute_activity(
            FINALIZE_RUN_ACTIVITY,
            FinalizeRunInput(
                app=self.run_input.app,
                run_id=self.run_input.run_id,
                session_id=self.run_input.session_id,
                status=status,  # type: ignore[arg-type]
                output=output,
                error=error,
                error_code=error_code,
                usage=self._total_usage(),
                consumed_steering=self.consumed_steering,
                force=force,
            ),
            task_queue=AGENT_TASK_QUEUE,
            start_to_close_timeout=self.LIFECYCLE_TIMEOUT,
            retry_policy=self.LIFECYCLE_RETRY,
            result_type=FinalizeRunResult,
        )

    def _total_usage(self) -> TokenUsage:
        """エージェントの累計（モデル呼び出し）＋要約の LLM 呼び出し。"""
        if self.transcript is None:
            return self.usage
        return self.usage.plus(self.transcript.usage)

    @staticmethod
    def _collect_output(messages: list[dict[str, Any]]) -> str:
        """今回の run で生成されたアシスタントのテキストを、配信時と同じ規則（\\n\\n 区切り）で連結する。"""
        texts: list[str] = []
        for message in messages:
            if message.get("role") != "assistant":
                continue
            text = "".join(block["text"] for block in message.get("content", []) if "text" in block)
            if text:
                texts.append(text)
        return "\n\n".join(texts)
