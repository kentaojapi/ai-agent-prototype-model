from functools import lru_cache
from pathlib import Path
from typing import Literal

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

_REPO_ROOT = Path(__file__).resolve().parents[2]


class Settings(BaseSettings):
    """全プロセス共通の設定。値は環境変数（または repo ルートの .env）から読む。

    各ワーカーは自分に必要な値だけを使う。Bedrock の設定は worker_agent、
    Tavily の API キーは worker_search だけが参照する。
    """

    model_config = SettingsConfigDict(
        env_file=(_REPO_ROOT / ".env", ".env"),
        extra="ignore",
    )

    database_url: str = "postgresql+asyncpg://agent:agent@localhost:5432/agent"
    redis_url: str = "redis://localhost:6379/0"
    temporal_address: str = "localhost:7233"
    temporal_namespace: str = "default"

    # LLM の呼び出し先。worker_agent だけが参照する。モデル ID はコードに書かず必ず環境変数で渡す。
    llm_provider: Literal["bedrock", "anthropic"] = "bedrock"

    # Amazon Bedrock（LLM_PROVIDER=bedrock）
    bedrock_model_id: str | None = None
    aws_region: str = "us-east-1"

    # Anthropic API 直接（LLM_PROVIDER=anthropic）
    anthropic_api_key: str | None = None
    anthropic_model_id: str | None = None

    # Tavily（worker_search 専用）
    tavily_api_key: str | None = None

    # Redis Streams の保持設定
    stream_retention_seconds: int = 3600
    stream_maxlen: int = 10_000

    # 会話の要約（compaction）。モデルへの入力トークン数（見込み）がこれを超えたら古い範囲を LLM で要約する。
    # 0 以下で無効。TemporalModel はコンテキスト長を知らないので、割合ではなくトークン数で指定する。
    compaction_threshold_tokens: int = 120_000
    # 要約せずに残す直近のメッセージ数（strands の preserve_recent_messages に相当）
    compaction_preserve_recent_messages: int = 10
    # 要約する古い側の割合（strands の summary_ratio に相当。0.1〜0.8）
    compaction_summary_ratio: float = Field(default=0.3, ge=0.1, le=0.8)

    upload_dir: Path = Field(default=_REPO_ROOT / "data" / "uploads")
    max_upload_bytes: int = 20 * 1024 * 1024

    @field_validator("upload_dir")
    @classmethod
    def _absolute_upload_dir(cls, v: Path) -> Path:
        return v if v.is_absolute() else (_REPO_ROOT / v).resolve()

    def require_bedrock(self) -> tuple[str, str]:
        """LLM_PROVIDER=bedrock のとき worker_agent 起動時に呼ぶ。Global inference profile 以外を拒否する。"""
        if self.aws_region != "us-east-1":
            raise RuntimeError(f"AWS_REGION must be 'us-east-1' (got {self.aws_region!r})")
        if not self.bedrock_model_id:
            raise RuntimeError("BEDROCK_MODEL_ID is not set")
        if not self.bedrock_model_id.startswith("global."):
            # リージョナル ID へのフォールバックは禁止。
            raise RuntimeError(
                "BEDROCK_MODEL_ID must be a Global inference profile ID (starts with 'global.'), "
                f"got {self.bedrock_model_id!r}"
            )
        return self.bedrock_model_id, self.aws_region

    def require_anthropic(self) -> tuple[str, str]:
        """LLM_PROVIDER=anthropic のとき worker_agent 起動時に呼ぶ。(api_key, model_id) を返す。"""
        if not self.anthropic_api_key:
            raise RuntimeError("ANTHROPIC_API_KEY is not set (required when LLM_PROVIDER=anthropic)")
        if not self.anthropic_model_id:
            raise RuntimeError("ANTHROPIC_MODEL_ID is not set (required when LLM_PROVIDER=anthropic)")
        return self.anthropic_api_key, self.anthropic_model_id

    def usage_model_info(self) -> tuple[str, str]:
        """利用量イベント（result.llmServiceUsages）に載せる (modelId, region)。"""
        match self.llm_provider:
            case "bedrock":
                return self.bedrock_model_id or "", self.aws_region
            case "anthropic":
                return self.anthropic_model_id or "", "anthropic-api"


@lru_cache
def get_settings() -> Settings:
    return Settings()
