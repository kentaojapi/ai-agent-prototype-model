"""worker_agent 側で使うモデル実装。

StrandsPlugin(models=...) に登録するファクトリが ``RedisStreamingModel`` を返す。
プラグインのモデル呼び出し Activity（invoke_model）の中で ``stream()`` が実行されるので、
ここで受け取ったチャンクを run ごとの Redis Stream に XADD する（＝書き込みは Activity 側のみ）。
run_id は Workflow ID と同じ値なので ``activity.info().workflow_id`` から得られる。
"""

from collections.abc import AsyncGenerator, AsyncIterable
from typing import Any, TypedDict

from botocore.config import Config as BotocoreConfig
from strands.models import BedrockModel, Model
from strands.models.bedrock import DEFAULT_READ_TIMEOUT
from strands.models.model import CacheConfig
from strands.types.content import Messages
from strands.types.streaming import StreamEvent
from strands.types.tools import ToolSpec
from temporalio import activity

from app.config import Settings
from app.platform.streaming import RunEventPublisher, StreamEvents


class _ContentDelta(TypedDict, total=False):
    text: str
    reasoningContent: dict[str, Any]


class RedisStreamingModel(Model):
    """内側のモデルの出力をそのまま返しつつ、表示用イベントを Redis Stream に発行する。"""

    def __init__(self, inner: Model, publisher: RunEventPublisher) -> None:
        self.inner = inner
        self.publisher = publisher

    def update_config(self, **model_config: Any) -> None:
        self.inner.update_config(**model_config)

    def get_config(self) -> Any:
        return self.inner.get_config()

    def structured_output(self, *args: Any, **kwargs: Any) -> Any:
        return self.inner.structured_output(*args, **kwargs)

    async def stream(
        self,
        messages: Messages,
        tool_specs: list[ToolSpec] | None = None,
        system_prompt: str | None = None,
        **kwargs: Any,
    ) -> AsyncGenerator[StreamEvent]:
        info = activity.info()
        run_id = info.workflow_id
        # 再試行（attempt > 1）の場合、クライアントは直前のセグメントを捨てて描画し直す
        await self.publisher.publish(run_id, StreamEvents.model_call_start(info.attempt))
        inner_stream: AsyncIterable[StreamEvent] = self.inner.stream(messages, tool_specs, system_prompt, **kwargs)
        async for event in inner_stream:
            display_event = self._to_display_event(event)
            if display_event is not None:
                await self.publisher.publish(run_id, display_event)
            yield event

    @staticmethod
    def _to_display_event(event: StreamEvent) -> dict[str, Any] | None:
        block_delta = event.get("contentBlockDelta")
        if not block_delta:
            return None
        delta: _ContentDelta = block_delta.get("delta", {})  # type: ignore[assignment]
        match delta:
            case {"text": str(text)} if text:
                return StreamEvents.text_delta(text)
            case {"reasoningContent": {"text": str(reasoning)}} if reasoning:
                return StreamEvents.reasoning_delta(reasoning)
            case _:
                return None


class BedrockModelFactory:
    """Bedrock（us-east-1 / Global inference profile）の Claude を作るファクトリ。

    Temporal がリトライを担うので Botocore のリトライは無効化する。
    """

    MAX_TOKENS = 16_000

    def __init__(self, settings: Settings) -> None:
        self.model_id, self.region = settings.require_bedrock()

    def create_inner(self) -> Model:
        return BedrockModel(
            model_id=self.model_id,
            region_name=self.region,
            max_tokens=self.MAX_TOKENS,
            cache_config=CacheConfig(strategy="auto"),
            boto_client_config=BotocoreConfig(
                read_timeout=DEFAULT_READ_TIMEOUT,
                retries={"max_attempts": 0},
            ),
        )


class AnthropicModelFactory:
    """Anthropic API（api.anthropic.com）直接の Claude を作るファクトリ。

    Temporal がリトライを担うので SDK 側のリトライは無効化する。
    """

    MAX_TOKENS = 16_000
    TIMEOUT_SECONDS = 600.0

    def __init__(self, settings: Settings) -> None:
        self.api_key, self.model_id = settings.require_anthropic()

    def create_inner(self) -> Model:
        from strands.models.anthropic import AnthropicModel

        return AnthropicModel(
            client_args={"api_key": self.api_key, "max_retries": 0, "timeout": self.TIMEOUT_SECONDS},
            model_id=self.model_id,
            max_tokens=self.MAX_TOKENS,
            cache_config=CacheConfig(strategy="auto"),
        )


class ModelFactory:
    """``LLM_PROVIDER`` に応じてモデル実装を選び、Redis へのチャンク発行を被せる。"""

    def __init__(self, settings: Settings) -> None:
        match settings.llm_provider:
            case "bedrock":
                self.provider: BedrockModelFactory | AnthropicModelFactory = BedrockModelFactory(settings)
            case "anthropic":
                self.provider = AnthropicModelFactory(settings)
        self.llm_provider = settings.llm_provider
        self.model_id = self.provider.model_id

    def create(self) -> Model:
        return RedisStreamingModel(self.provider.create_inner(), RunEventPublisher())

    def create_plain(self) -> Model:
        """Redis への配信をしない素のモデル（要約など、画面に流さない LLM 呼び出し用）。"""
        return self.provider.create_inner()
