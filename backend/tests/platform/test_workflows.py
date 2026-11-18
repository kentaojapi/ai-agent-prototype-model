"""AgentRunWorkflow の結合テスト。

Temporal のローカル dev server（temporalio.testing.WorkflowEnvironment）上で、
本物の Workflow・StrandsPlugin・Workflow サンドボックスを動かし、外部依存だけを差し替える:
- Bedrock → 台本どおりに応答する FakeModel（プラグインのモデル Activity の中で動く）
- DB / Redis を触るライフサイクル Activity と web_search → 同名のフェイク Activity
  （agent_messages はメモリ上の FakeTranscriptDb に保存し、復元は本物の TranscriptAssembler で組み立てる）
"""

import asyncio
import json
import uuid
from collections.abc import AsyncGenerator, AsyncIterator
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

import pytest
from strands.models import Model
from temporalio import activity
from temporalio.client import Client, WorkflowFailureError, WorkflowHandle
from temporalio.exceptions import ApplicationError, CancelledError
from temporalio.strands_agents import StrandsPlugin
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Replayer, Worker

from app.constants import (
    AGENT_RUN_WORKFLOW,
    AGENT_TASK_QUEUE,
    FINALIZE_RUN_ACTIVITY,
    LLM_MODEL_NAME,
    LOAD_HISTORY_ACTIVITY,
    PUBLISH_EVENT_ACTIVITY,
    RECORD_STEERING_ACTIVITY,
    SAVE_TRANSCRIPT_ACTIVITY,
    SEARCH_TASK_QUEUE,
    STEER_SIGNAL,
    SUMMARIZE_MESSAGES_ACTIVITY,
    TRANSCRIPT_PATCH,
    WEB_SEARCH_ACTIVITY,
)
from app.platform.capabilities.history import TranscriptSummarizer
from app.platform.schemas import (
    CompactionConfig,
    FinalizeRunInput,
    FinalizeRunResult,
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
    TranscriptMessage,
)
from app.platform.transcript import StoredTranscriptRow, TranscriptAssembler, TranscriptRunInfo
from app.platform.workflows import AgentRunWorkflow

SUMMARY_TEXT = "SUMMARY: earlier conversation"


@dataclass
class FakeTranscriptDb:
    """agent_messages / runs の代わり（同じ (session_id, pos) は無視＝ON CONFLICT DO NOTHING）。"""

    rows: dict[tuple[uuid.UUID, int], StoredTranscriptRow] = field(default_factory=dict)
    sessions: dict[uuid.UUID, uuid.UUID] = field(default_factory=dict)  # run_id -> session_id
    runs: dict[uuid.UUID, TranscriptRunInfo] = field(default_factory=dict)

    def save(self, inp: SaveTranscriptInput) -> int:
        inserted = 0
        for row in inp.rows:
            key = (inp.session_id, row.pos)
            if key in self.rows:
                continue
            self.rows[key] = StoredTranscriptRow(
                run_id=inp.run_id,
                pos=row.pos,
                kind=row.kind,
                role=row.role,
                content=row.content,
                covers_through_pos=row.covers_through_pos,
            )
            inserted += 1
        return inserted

    def session_rows(self, session_id: uuid.UUID) -> list[StoredTranscriptRow]:
        return sorted((r for (s, _), r in self.rows.items() if s == session_id), key=lambda r: r.pos)

    def load(self, inp: LoadHistoryInput, compaction: CompactionConfig) -> LoadHistoryResult:
        all_rows = [r for r in self.session_rows(inp.session_id) if r.run_id != inp.run_id]
        runs = sorted(
            (r for rid, r in self.runs.items() if self.sessions[rid] == inp.session_id and rid != inp.run_id),
            key=lambda r: r.started_at,
        )
        messages = TranscriptAssembler().assemble(runs, all_rows, [])
        max_pos = max((r.pos for r in self.session_rows(inp.session_id)), default=0)
        return LoadHistoryResult(messages=messages, max_pos=max_pos, compaction=compaction)


@dataclass
class Recorder:
    """フェイク Activity / FakeModel の呼び出し記録（テストごとにリセット）。"""

    events: list[dict[str, Any]] = field(default_factory=list)
    steering: list[RecordSteeringInput] = field(default_factory=list)
    finalize: list[FinalizeRunInput] = field(default_factory=list)
    model_inputs: list[list[dict[str, Any]]] = field(default_factory=list)
    searches: list[str] = field(default_factory=list)
    # None なら FakeTranscriptDb から組み立てる
    history: LoadHistoryResult | None = None
    compaction: CompactionConfig = field(default_factory=CompactionConfig)
    db: FakeTranscriptDb = field(default_factory=FakeTranscriptDb)
    saves: list[SaveTranscriptInput] = field(default_factory=list)
    summarize_inputs: list[SummarizeMessagesInput] = field(default_factory=list)
    fail_summarize: bool = False
    pending_on_first_finalize: int = 0
    model_started: asyncio.Event = field(default_factory=asyncio.Event)


REC = Recorder()


class FakeModel(Model):
    """Bedrock の代わり。最後の user メッセージの内容で振る舞いを変える。

    - "SEARCH:" を含み、まだツール結果が無い → web_search を呼ぶ toolUse を返す
    - "SLOW" を含む → チャンクをゆっくり返す（キャンセル／steering のテスト用）
    - 要約依頼（TranscriptSummarizer が付ける末尾の発話）→ SUMMARY_TEXT を返す
    - それ以外 → 受け取った user テキストを echo する
    """

    def update_config(self, **model_config: Any) -> None:
        return None

    def get_config(self) -> Any:
        return {}

    def structured_output(self, *args: Any, **kwargs: Any) -> Any:
        raise NotImplementedError

    async def stream(
        self, messages: Any, tool_specs: Any = None, system_prompt: Any = None, **kwargs: Any
    ) -> AsyncGenerator[Any]:
        last = messages[-1]
        texts = [b["text"] for b in last["content"] if "text" in b]
        has_tool_result = any("toolResult" in b for b in last["content"])
        joined = "\n".join(texts)
        yield {"messageStart": {"role": "assistant"}}
        if TranscriptSummarizer.REQUEST_TEXT in texts:
            yield {"contentBlockStart": {"start": {}}}
            yield {"contentBlockDelta": {"delta": {"text": SUMMARY_TEXT}}}
            yield {"contentBlockStop": {}}
            yield {"messageStop": {"stopReason": "end_turn"}}
            usage = {"inputTokens": 7, "outputTokens": 3, "totalTokens": 10}
            yield {"metadata": {"usage": usage, "metrics": {"latencyMs": 1}}}
            return
        REC.model_inputs.append(messages)
        REC.model_started.set()
        if "SEARCH:" in joined and not has_tool_result:
            query = joined.split("SEARCH:", 1)[1].strip()
            yield {"contentBlockStart": {"start": {"toolUse": {"toolUseId": "tool-1", "name": WEB_SEARCH_ACTIVITY}}}}
            yield {"contentBlockDelta": {"delta": {"toolUse": {"input": json.dumps({"query": query})}}}}
            yield {"contentBlockStop": {}}
            yield {"messageStop": {"stopReason": "tool_use"}}
        else:
            yield {"contentBlockStart": {"start": {}}}
            chunks = ["echo: ", joined] if "SLOW" not in joined else ["slow ", "answer ", "to: ", joined]
            for chunk in chunks:
                if "SLOW" in joined:
                    await asyncio.sleep(1.0)
                yield {"contentBlockDelta": {"delta": {"text": chunk}}}
            yield {"contentBlockStop": {}}
            yield {"messageStop": {"stopReason": "end_turn"}}
        yield {
            "metadata": {
                "usage": {"inputTokens": 10, "outputTokens": 5, "totalTokens": 15},
                "metrics": {"latencyMs": 1},
            }
        }


# --- フェイク Activity（本物と同じ名前で登録する） --------------------------------------


@activity.defn(name=LOAD_HISTORY_ACTIVITY)
async def fake_load_history(inp: LoadHistoryInput) -> LoadHistoryResult:
    if REC.history is not None:
        return REC.history
    return REC.db.load(inp, REC.compaction)


@activity.defn(name=SAVE_TRANSCRIPT_ACTIVITY)
async def fake_save_transcript(inp: SaveTranscriptInput) -> int:
    REC.saves.append(inp)
    return REC.db.save(inp)


@activity.defn(name=SUMMARIZE_MESSAGES_ACTIVITY)
async def fake_summarize_messages(inp: SummarizeMessagesInput) -> SummarizeMessagesResult:
    REC.summarize_inputs.append(inp)
    if REC.fail_summarize:
        raise ApplicationError("summarizer unavailable", non_retryable=True)
    # 本物の要約処理を、Bedrock の代わりの FakeModel で動かす
    return await TranscriptSummarizer(FakeModel).summarize(inp)


@activity.defn(name=PUBLISH_EVENT_ACTIVITY)
async def fake_publish(inp: PublishEventInput) -> str:
    REC.events.append(inp.event)
    return f"{len(REC.events)}-0"


@activity.defn(name=RECORD_STEERING_ACTIVITY)
async def fake_record_steering(inp: RecordSteeringInput) -> None:
    REC.steering.append(inp)


@activity.defn(name=FINALIZE_RUN_ACTIVITY)
async def fake_finalize(inp: FinalizeRunInput) -> FinalizeRunResult:
    REC.finalize.append(inp)
    if inp.status == "completed" and REC.pending_on_first_finalize and len(REC.finalize) == 1:
        return FinalizeRunResult(finalized=False, pending_steering=REC.pending_on_first_finalize)
    return FinalizeRunResult(finalized=True)


@activity.defn(name=WEB_SEARCH_ACTIVITY)
async def fake_web_search(query: str, max_results: int = 5, search_depth: str = "basic") -> list[dict[str, str]]:
    REC.searches.append(query)
    if "SLOWTOOL" in query:
        for _ in range(40):
            activity.heartbeat()
            await asyncio.sleep(0.5)
    return [{"title": "Temporal", "url": "https://temporal.io", "snippet": "durable execution"}]


# --- fixtures ----------------------------------------------------------------------------


@pytest.fixture(scope="module")
async def env() -> AsyncIterator[WorkflowEnvironment]:
    async with await WorkflowEnvironment.start_local() as environment:
        yield environment


@pytest.fixture
async def client(env: WorkflowEnvironment) -> AsyncIterator[Client]:
    global REC
    REC = Recorder()
    plugin = StrandsPlugin(models={LLM_MODEL_NAME: FakeModel})
    config = env.client.config()
    config["plugins"] = [plugin]
    test_client = Client(**config)
    agent_worker = Worker(
        test_client,
        task_queue=AGENT_TASK_QUEUE,
        workflows=[AgentRunWorkflow],
        activities=[
            fake_load_history,
            fake_publish,
            fake_record_steering,
            fake_finalize,
            fake_save_transcript,
            fake_summarize_messages,
        ],
    )
    search_worker = Worker(test_client, task_queue=SEARCH_TASK_QUEUE, activities=[fake_web_search])
    async with agent_worker, search_worker:
        yield test_client


async def _start(
    client: Client, prompt: str, session_id: uuid.UUID | None = None, status: str = "completed"
) -> tuple[WorkflowHandle, RunInput]:
    run_id = uuid.uuid4()
    run_input = RunInput(run_id=run_id, session_id=session_id or uuid.uuid4(), app="sample_app", prompt=prompt)
    REC.db.sessions[run_id] = run_input.session_id
    REC.db.runs[run_id] = TranscriptRunInfo(id=run_id, status=status, started_at=datetime.now(UTC))
    handle = await client.start_workflow(
        AGENT_RUN_WORKFLOW, run_input, id=str(run_id), task_queue=AGENT_TASK_QUEUE, result_type=RunOutput
    )
    return handle, run_input


def _deltas(delta_type: str) -> list[dict[str, Any]]:
    return [e["delta"] for e in REC.events if e["type"] == "delta" and e["delta"]["type"] == delta_type]


class TestAgentRunWorkflow:
    async def test_completes_with_history_and_tool_call(self, client: Client) -> None:
        REC.history = LoadHistoryResult(
            messages=[
                TranscriptMessage(role="user", content=[{"text": "前の質問"}], pos=1),
                TranscriptMessage(role="assistant", content=[{"text": "前の回答"}], pos=2),
            ],
            max_pos=2,
        )
        handle, _ = await _start(client, "SEARCH: temporal")

        result: RunOutput = await handle.result()

        assert result.status == "completed"
        assert result.output == "echo: "  # ツール結果を受けた 2 回目の呼び出し（user テキストなし）
        assert REC.searches == ["temporal"]
        # 履歴がモデルに渡っている
        assert REC.model_inputs[0][0]["content"][0]["text"] == "前の質問"
        assert [e["type"] for e in REC.events][0] == "messageStart"
        assert [d["toolName"] for d in _deltas("toolUseStart")] == ["web_search"]
        result_delta = _deltas("toolUseResult")[0]
        assert result_delta["message"] == "検索しました。"
        # 結果は JSON 配列文字列なのでオブジェクト化されず文字列のまま（sse-interface.md の規則）
        assert isinstance(result_delta["result"], str)
        assert len(REC.finalize) == 1
        final = REC.finalize[0]
        assert final.status == "completed"
        assert final.usage.input_tokens == 20 and final.usage.output_tokens == 10

    async def test_steering_is_injected_at_turn_boundary(self, client: Client) -> None:
        handle, _ = await _start(client, "SLOW first")
        await asyncio.wait_for(REC.model_started.wait(), timeout=30)

        await handle.signal(STEER_SIGNAL, SteeringMessage(message_id=uuid.uuid4(), content="追加の指示"))
        result: RunOutput = await handle.result()

        assert result.status == "completed"
        assert len(REC.steering) == 1
        assert REC.steering[0].messages[0].content == "追加の指示"
        # 2 回目のモデル呼び出しに steering が user ターンとして渡っている
        second_call_last = REC.model_inputs[-1][-1]
        assert second_call_last["role"] == "user"
        assert "追加の指示" in second_call_last["content"][-1]["text"]
        assert "追加の指示" in result.output
        assert REC.finalize[-1].consumed_steering == 1

    async def test_waits_for_steering_signal_when_finalize_reports_pending(self, client: Client) -> None:
        REC.pending_on_first_finalize = 1
        handle, _ = await _start(client, "hello")
        # 1 回目の finalize が「未取り込みあり」を返したら Signal を送る
        for _ in range(100):
            if REC.finalize:
                break
            await asyncio.sleep(0.1)
        await handle.signal(STEER_SIGNAL, SteeringMessage(message_id=uuid.uuid4(), content="遅れて届いた指示"))

        result: RunOutput = await handle.result()

        assert result.status == "completed"
        assert len(REC.finalize) == 2
        assert REC.finalize[-1].consumed_steering == 1
        assert "遅れて届いた指示" in result.output

    async def test_cancel_saves_partial_and_reports_cancelled(self, client: Client) -> None:
        handle, _ = await _start(client, "SLOW long answer")
        await asyncio.wait_for(REC.model_started.wait(), timeout=30)

        await handle.cancel()
        with pytest.raises(WorkflowFailureError) as exc_info:
            await handle.result()

        assert isinstance(exc_info.value.cause, CancelledError)
        assert [f.status for f in REC.finalize] == ["cancelled"]

    async def test_cancel_during_tool_call_stops_agent_loop(self, client: Client) -> None:
        handle, _ = await _start(client, "SEARCH: SLOWTOOL")
        for _ in range(100):
            if REC.searches:
                break
            await asyncio.sleep(0.1)

        await handle.cancel()
        with pytest.raises(WorkflowFailureError) as exc_info:
            await handle.result()

        assert isinstance(exc_info.value.cause, CancelledError)
        assert [f.status for f in REC.finalize] == ["cancelled"]
        # キャンセル後にモデルが再度呼ばれていない（ツールエラー扱いでループが続かない）
        assert len(REC.model_inputs) == 1

    async def test_history_replays_deterministically(self, client: Client) -> None:
        """ワーカー再起動時と同じく、記録された履歴から Workflow を再生しても非決定性エラーにならない。"""
        handle, _ = await _start(client, "SEARCH: SLOW replay")
        await asyncio.wait_for(REC.model_started.wait(), timeout=30)
        await handle.signal(STEER_SIGNAL, SteeringMessage(message_id=uuid.uuid4(), content="replay steering"))
        await handle.result()
        history = await handle.fetch_history()

        replayer = Replayer(
            workflows=[AgentRunWorkflow],
            plugins=[StrandsPlugin(models={LLM_MODEL_NAME: FakeModel})],
        )
        result = await replayer.replay_workflow(history, raise_on_replay_failure=False)

        assert result.replay_failure is None
        # 新しい Workflow は TRANSCRIPT_PATCH のマーカーを記録し、新しい経路（agent_messages への保存）を通る
        markers = [
            e.marker_recorded_event_attributes for e in history.events if e.HasField("marker_recorded_event_attributes")
        ]
        assert any(TRANSCRIPT_PATCH.encode() in m.SerializeToString() for m in markers)
        assert REC.saves

    async def test_history_with_compaction_replays_deterministically(self, client: Client) -> None:
        REC.compaction = CompactionConfig(threshold_tokens=1, preserve_recent_messages=1, summary_ratio=0.5)
        handle, _ = await _start(client, "SEARCH: replay compaction")
        await handle.result()
        history = await handle.fetch_history()

        replayer = Replayer(
            workflows=[AgentRunWorkflow],
            plugins=[StrandsPlugin(models={LLM_MODEL_NAME: FakeModel})],
        )
        result = await replayer.replay_workflow(history, raise_on_replay_failure=False)

        assert REC.summarize_inputs
        assert result.replay_failure is None


class TestAgentRunWorkflowTranscript:
    async def test_next_run_receives_previous_tool_use_and_result(self, client: Client) -> None:
        session_id = uuid.uuid4()
        handle1, run1 = await _start(client, "SEARCH: temporal", session_id=session_id)
        await handle1.result()

        saved = REC.db.session_rows(session_id)
        assert [r.pos for r in saved] == [1, 2, 3, 4]
        assert {r.run_id for r in saved} == {run1.run_id}
        assert [r.kind for r in saved] == ["message"] * 4

        REC.model_inputs.clear()
        handle2, _ = await _start(client, "Bについて教えて", session_id=session_id)
        await handle2.result()

        first_call = REC.model_inputs[0]
        blocks = [b for m in first_call for b in m["content"]]
        tool_use = next(b["toolUse"] for b in blocks if "toolUse" in b)
        tool_result = next(b["toolResult"] for b in blocks if "toolResult" in b)
        assert tool_use["name"] == WEB_SEARCH_ACTIVITY
        assert tool_result["toolUseId"] == tool_use["toolUseId"]
        assert "https://temporal.io" in json.dumps(tool_result, ensure_ascii=False)
        # run 1 の最後の agent.messages と同じ並び・内容（role / content）が先頭に来る
        assert [(m["role"], m["content"]) for m in first_call[:4]] == [(r.role, r.content) for r in saved]
        # run 2 の行は run 1 に続けて採番される
        assert [r.pos for r in REC.db.session_rows(session_id)] == [1, 2, 3, 4, 5, 6]

    async def test_compaction_replaces_old_range_and_next_run_starts_from_summary(self, client: Client) -> None:
        REC.compaction = CompactionConfig(threshold_tokens=1, preserve_recent_messages=1, summary_ratio=0.5)
        session_id = uuid.uuid4()
        handle1, _ = await _start(client, "SEARCH: compaction", session_id=session_id)
        result1: RunOutput = await handle1.result()

        # 2 回目のモデル呼び出しの直前に、run 自身の最初の発話が要約された
        assert len(REC.summarize_inputs) == 1
        assert REC.summarize_inputs[0].messages[0]["content"][0]["text"] == "SEARCH: compaction"
        second_call = REC.model_inputs[1]
        assert second_call[0]["content"] == [{"text": SUMMARY_TEXT}]
        assert "toolUse" in second_call[1]["content"][0]
        # 回答テキストは要約の影響を受けない／要約の usage も run の usage に加算される
        assert result1.output == "echo: "
        assert REC.finalize[-1].usage.input_tokens == 20 + 7

        rows = REC.db.session_rows(session_id)
        summaries = [r for r in rows if r.kind == "summary"]
        assert len(summaries) == 1
        # 範囲内の未保存メッセージ（pos=1）を先に保存してから、要約行（pos=2, covers=1）を保存している
        assert (summaries[0].pos, summaries[0].covers_through_pos) == (2, 1)
        assert rows[0].content == [{"text": "SEARCH: compaction"}]

        REC.model_inputs.clear()
        REC.compaction = CompactionConfig()  # 2 回目は要約しない
        handle2, _ = await _start(client, "続き", session_id=session_id)
        await handle2.result()

        first_call = REC.model_inputs[0]
        assert first_call[0] == {"role": "user", "content": [{"text": SUMMARY_TEXT}], **_extra(first_call[0])}
        assert all("SEARCH: compaction" not in json.dumps(m, ensure_ascii=False) for m in first_call)
        assert "toolUse" in first_call[1]["content"][0]

    async def test_run_completes_when_summarization_fails(self, client: Client) -> None:
        REC.compaction = CompactionConfig(threshold_tokens=1, preserve_recent_messages=1, summary_ratio=0.5)
        REC.fail_summarize = True
        session_id = uuid.uuid4()
        handle, _ = await _start(client, "SEARCH: failing summary", session_id=session_id)

        result: RunOutput = await handle.result()

        assert result.status == "completed"
        assert REC.summarize_inputs
        assert all(r.kind == "message" for r in REC.db.session_rows(session_id))
        assert REC.model_inputs[1][0]["content"] == [{"text": "SEARCH: failing summary"}]

    async def test_long_history_is_not_trimmed(self, client: Client) -> None:
        """strands 既定の SlidingWindowConversationManager（40 件）で削られないこと。"""
        messages = [
            TranscriptMessage(role="user" if i % 2 == 0 else "assistant", content=[{"text": f"m{i}"}], pos=i + 1)
            for i in range(50)
        ]
        REC.history = LoadHistoryResult(messages=messages, max_pos=50)
        handle, _ = await _start(client, "SEARCH: long")
        await handle.result()

        assert len(REC.model_inputs[0]) == 51
        assert len(REC.model_inputs[-1]) == 53
        # 復元した 50 件は保存し直さず、今回の 4 件だけが 51 から採番される
        assert [r.pos for s in REC.saves for r in s.rows] == [51, 52, 53, 54]

    async def test_cancelled_run_saves_sanitized_transcript(self, client: Client) -> None:
        session_id = uuid.uuid4()
        handle, _ = await _start(client, "SEARCH: SLOWTOOL", session_id=session_id, status="cancelled")
        for _ in range(100):
            if REC.searches:
                break
            await asyncio.sleep(0.1)

        await handle.cancel()
        with pytest.raises(WorkflowFailureError):
            await handle.result()

        # toolResult がない toolUse（assistant）以降は保存されず、user で終わる
        rows = REC.db.session_rows(session_id)
        assert [(r.role, r.content) for r in rows] == [("user", [{"text": "SEARCH: SLOWTOOL"}])]
        assert REC.finalize[-1].status == "cancelled"


def _extra(message: dict[str, Any]) -> dict[str, Any]:
    """strands が付ける追跡用のキー（tracking_id / metadata）は比較から外す。"""
    return {k: v for k, v in message.items() if k not in ("role", "content")}
