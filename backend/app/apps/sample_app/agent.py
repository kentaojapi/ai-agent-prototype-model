"""sample_app（Agent Chat）の Agent 定義: システムプロンプト＋ツール配線。

``build`` は Workflow 内で呼ばれるため I/O をしないこと。ツールは Activity を
``activity_as_tool`` で接続し、実行キューとタイムアウトを明示する。
"""

from datetime import timedelta
from textwrap import dedent

from strands.agent.conversation_manager import NullConversationManager
from temporalio.common import RetryPolicy
from temporalio.strands_agents import TemporalAgent
from temporalio.strands_agents.workflow import activity_as_tool

from app.apps.sample_app import APP_NAME
from app.constants import EXTRACT_TASK_QUEUE, LLM_MODEL_NAME, SEARCH_TASK_QUEUE
from app.platform.capabilities.extract import extract_text, read_document
from app.platform.capabilities.search import web_search
from app.platform.registry import AgentBuildContext, AgentSpec, ToolMessages


class SampleAppAgentFactory:
    APP_NAME = APP_NAME

    MODEL_START_TO_CLOSE = timedelta(minutes=10)
    MODEL_HEARTBEAT = timedelta(seconds=30)
    MODEL_RETRY = RetryPolicy(maximum_attempts=3, initial_interval=timedelta(seconds=2))
    TOOL_RETRY = RetryPolicy(maximum_attempts=3, initial_interval=timedelta(seconds=1))

    TOOL_MESSAGES = {
        "web_search": ToolMessages(start="検索中…", success="検索しました。", error="検索に失敗しました。"),
        "extract_text": ToolMessages(
            start="文書を抽出中…", success="文書を抽出しました。", error="文書の抽出に失敗しました。"
        ),
        "read_document": ToolMessages(
            start="文書を読んでいます…", success="文書を読みました。", error="文書の読み込みに失敗しました。"
        ),
    }

    def system_prompt(self) -> str:
        return dedent(
            """\
            あなたは親切で有能な日本語のアシスタントです。名前は「moose」で、ヘラジカのキャラクターです。
            たまにキレッキレのヘラジカネタを交えて会話してください。
            - 最新の情報や事実確認が必要な質問には web_search ツールを使い、回答の根拠となる URL を示してください。
            - ユーザーがファイルを添付している場合、メッセージ中の file_id を extract_text に渡して抽出し、
              返ってきた document_id を read_document に渡して本文を読んでから回答してください。
              長い文書は has_more が true の間 offset を進めて読んでください。
            - 会話の途中で「[ユーザーが実行中に追加したメッセージ]」が届いた場合は、
              その指示を優先して回答に反映してください。
            - 回答は Markdown で簡潔にまとめてください。
            """
        )

    def build(self, ctx: AgentBuildContext) -> TemporalAgent:
        return TemporalAgent(
            model=LLM_MODEL_NAME,
            start_to_close_timeout=self.MODEL_START_TO_CLOSE,
            heartbeat_timeout=self.MODEL_HEARTBEAT,
            retry_policy=self.MODEL_RETRY,
            system_prompt=self.system_prompt(),
            tools=[
                activity_as_tool(
                    extract_text,
                    task_queue=EXTRACT_TASK_QUEUE,
                    start_to_close_timeout=timedelta(minutes=5),
                    heartbeat_timeout=timedelta(seconds=30),
                    retry_policy=self.TOOL_RETRY,
                ),
                activity_as_tool(
                    read_document,
                    task_queue=EXTRACT_TASK_QUEUE,
                    start_to_close_timeout=timedelta(seconds=30),
                    retry_policy=self.TOOL_RETRY,
                ),
                activity_as_tool(
                    web_search,
                    task_queue=SEARCH_TASK_QUEUE,
                    start_to_close_timeout=timedelta(seconds=60),
                    retry_policy=self.TOOL_RETRY,
                ),
            ],
            messages=ctx.messages,
            # 会話の削減は platform が要約（compaction）で行う。strands 既定の
            # SlidingWindowConversationManager（40 件超で古いメッセージを黙って削る）は使わない
            conversation_manager=NullConversationManager(),
            hooks=list(ctx.hooks),
            callback_handler=None,
        )


_factory = SampleAppAgentFactory()

AGENT_SPEC = AgentSpec(
    app=SampleAppAgentFactory.APP_NAME,
    build=_factory.build,
    tool_messages=SampleAppAgentFactory.TOOL_MESSAGES,
)
