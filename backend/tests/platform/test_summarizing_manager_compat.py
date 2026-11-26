"""検証: strands の SummarizingConversationManager を TemporalAgent にそのまま渡して使えるか。

結論: 使えない（platform が要約を自前で実装している理由）。

- proactive_compression の経路では ``reduce_context()`` が同期関数から ``run_async``（別スレッドの
  ``asyncio.run``）で ``TemporalModel.stream`` を呼ぶ。別スレッドには workflow runtime がないため
  ``workflow.execute_activity_method`` が失敗し、その例外は握りつぶされて要約は**何も起きずに素通り**する。
- reduce_context を直接呼んだ場合も同じ理由で失敗する（例外が表に出る）。

このテストは本物の Workflow サンドボックス上でその挙動を再現し、将来 strands / temporalio-strands-agents
の更新で挙動が変わった（＝ SummarizingConversationManager に切り替えられるようになった）ことを検知する目的で残す。
"""

import uuid
from collections.abc import AsyncGenerator, AsyncIterator
from datetime import timedelta
from typing import Any

import pytest
from pydantic import BaseModel
from strands.models import Model
from temporalio import workflow
from temporalio.client import Client
from temporalio.strands_agents import StrandsPlugin
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

with workflow.unsafe.imports_passed_through():
    from strands.agent.conversation_manager import SummarizingConversationManager
    from temporalio.strands_agents import TemporalAgent

TASK_QUEUE = "summarizing-compat"
MODEL_NAME = "compat-llm"
SUMMARY_TEXT = "SUMMARY-OF-CONVERSATION"
SUMMARIZE_REQUEST = "Please summarize this conversation."


class CompatResult(BaseModel):
    message_count_before: int
    message_count_after: int
    first_message_text: str
    direct_reduce_error: str | None


class SummarizeAwareModel(Model):
    """要約依頼（strands の generate_summary が付ける末尾の user 発話）には要約テキストを返す。"""

    def update_config(self, **model_config: Any) -> None:
        return None

    def get_config(self) -> Any:
        return {}

    def structured_output(self, *args: Any, **kwargs: Any) -> Any:
        raise NotImplementedError

    async def stream(
        self, messages: Any, tool_specs: Any = None, system_prompt: Any = None, **kwargs: Any
    ) -> AsyncGenerator[Any]:
        last_texts = [b["text"] for b in messages[-1]["content"] if "text" in b]
        text = SUMMARY_TEXT if SUMMARIZE_REQUEST in last_texts else "answer"
        yield {"messageStart": {"role": "assistant"}}
        yield {"contentBlockStart": {"start": {}}}
        yield {"contentBlockDelta": {"delta": {"text": text}}}
        yield {"contentBlockStop": {}}
        yield {"messageStop": {"stopReason": "end_turn"}}
        usage = {"inputTokens": 1, "outputTokens": 1, "totalTokens": 2}
        yield {"metadata": {"usage": usage, "metrics": {"latencyMs": 1}}}


@workflow.defn(name="SummarizingCompatWorkflow")
class SummarizingCompatWorkflow:
    @workflow.run
    async def run(self) -> CompatResult:
        history: list[dict[str, Any]] = []
        for i in range(6):
            history.append({"role": "user", "content": [{"text": f"question {i}"}]})
            history.append({"role": "assistant", "content": [{"text": f"answer {i}"}]})
        manager = SummarizingConversationManager(
            summary_ratio=0.5,
            preserve_recent_messages=2,
            # どんな入力でもしきい値を超えるようにする
            proactive_compression={"compression_threshold": 1e-9},
        )
        agent = TemporalAgent(
            model=MODEL_NAME,
            start_to_close_timeout=timedelta(seconds=30),
            messages=history,
            conversation_manager=manager,
            callback_handler=None,
        )
        before = len(agent.messages) + 1  # 今回の user 発話を含む
        await agent.invoke_async("new question")
        after_invoke_count = len(agent.messages)
        first_text = agent.messages[0]["content"][0].get("text", "")

        direct_error: str | None = None
        try:
            manager.reduce_context(agent)  # proactive 相当（e=None）: 失敗は握りつぶされる
            manager._summarize_oldest(agent)  # 握りつぶさない経路で、失敗の中身を取り出す
        except Exception as e:  # noqa: BLE001
            direct_error = f"{type(e).__name__}: {e}"
        return CompatResult(
            message_count_before=before,
            message_count_after=after_invoke_count,
            first_message_text=first_text,
            direct_reduce_error=direct_error,
        )


@pytest.fixture(scope="module")
async def env() -> AsyncIterator[WorkflowEnvironment]:
    async with await WorkflowEnvironment.start_local() as environment:
        yield environment


@pytest.fixture
async def client(env: WorkflowEnvironment) -> AsyncIterator[Client]:
    config = env.client.config()
    config["plugins"] = [StrandsPlugin(models={MODEL_NAME: SummarizeAwareModel})]
    test_client = Client(**config)
    async with Worker(test_client, task_queue=TASK_QUEUE, workflows=[SummarizingCompatWorkflow]):
        yield test_client


class TestSummarizingConversationManagerCompat:
    async def test_summarizing_manager_does_not_work_inside_workflow(self, client: Client) -> None:
        result: CompatResult = await client.execute_workflow(
            "SummarizingCompatWorkflow",
            id=f"compat-{uuid.uuid4()}",
            task_queue=TASK_QUEUE,
            result_type=CompatResult,
            execution_timeout=timedelta(seconds=40),
        )

        # proactive_compression はしきい値を超えていたのに、要約は行われていない（例外は握りつぶされた）。
        # 要約されていれば件数が減り、先頭が要約メッセージになる。
        assert result.message_count_after == result.message_count_before + 1  # + assistant の応答
        assert result.first_message_text == "question 0"
        assert SUMMARY_TEXT not in result.first_message_text
        # 直接呼ぶと、別スレッドから workflow API を呼べないことによる失敗が表に出る
        assert result.direct_reduce_error is not None
