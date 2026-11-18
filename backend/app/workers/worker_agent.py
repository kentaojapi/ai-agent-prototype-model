"""worker_agent（キュー agent）: AgentRunWorkflow とモデル呼び出し Activity、run のライフサイクル Activity。

LLM への接続情報（Bedrock の AWS 認証 / Anthropic API キー）を持つのはこのワーカーだけ。
LLM_PROVIDER=bedrock|anthropic で呼び出し先を切り替える。
"""

import logging

from temporalio.strands_agents import StrandsPlugin

from app.config import get_settings
from app.constants import AGENT_TASK_QUEUE, LLM_MODEL_NAME
from app.platform.capabilities.history import (
    finalize_run,
    load_history,
    publish_stream_event,
    record_steering_injected,
    save_transcript,
    summarize_messages,
)
from app.platform.model import ModelFactory
from app.platform.workflows import AgentRunWorkflow
from app.workers.common import WorkerRunner


def main() -> None:
    settings = get_settings()
    # 起動時に LLM_PROVIDER ごとの設定を検証する（不正なら即エラー）
    factory = ModelFactory(settings)
    logging.basicConfig(level=logging.INFO)
    logging.getLogger(__name__).info("LLM provider=%s model=%s", factory.llm_provider, factory.model_id)
    WorkerRunner(
        AGENT_TASK_QUEUE,
        workflows=[AgentRunWorkflow],
        activities=[
            load_history,
            publish_stream_event,
            record_steering_injected,
            finalize_run,
            save_transcript,
            summarize_messages,
        ],
        plugins=[StrandsPlugin(models={LLM_MODEL_NAME: factory.create})],
        settings=settings,
    ).main()


if __name__ == "__main__":
    main()
