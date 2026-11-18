"""基盤とアプリをつなぐ拡張ポイントの型定義。

各アプリ（app/apps/<name>/）は以下を提供し、app/apps/__init__.py の INSTALLED_APPS に登録する。
- agent.py   : AGENT_SPEC（AgentSpec）… Workflow 内で TemporalAgent を組み立てる
- history.py : HISTORY_STORE（HistoryStore）… 会話履歴の読み書き（テーブルはアプリ所有）
- routes.py  : router（FastAPI APIRouter）
"""

import uuid
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Protocol

from app.platform.schemas import HistoryMessage, MessageKind, RunTextMessage

if TYPE_CHECKING:
    from strands.hooks import HookProvider
    from temporalio.strands_agents import TemporalAgent


@dataclass(frozen=True)
class ToolMessages:
    """ツール実行時に SSE の toolUseStart / toolUseResult / toolUseError に載せる表示文言。"""

    start: str
    success: str | None = None
    error: str | None = None


@dataclass(frozen=True)
class AgentBuildContext:
    """Workflow から AgentSpec.build に渡す材料。I/O は一切含まない。"""

    messages: list[dict]
    hooks: Sequence["HookProvider"]
    # 注意: build では conversation_manager に NullConversationManager を指定すること。
    # 会話の削減（要約）は platform が行う。strands 既定の SlidingWindowConversationManager は
    # 古いメッセージを黙って削り、agent_messages との対応も崩す。


@dataclass(frozen=True)
class AgentSpec:
    """1 つのアプリの Agent 定義。``build`` は Workflow 内で呼ばれるので決定的であること。"""

    app: str
    build: Callable[[AgentBuildContext], "TemporalAgent"]
    tool_messages: dict[str, ToolMessages] = field(default_factory=dict)

    def tool_message(self, tool_name: str) -> ToolMessages:
        return self.tool_messages.get(tool_name, ToolMessages(start=f"{tool_name} を実行しています..."))


class HistoryStore(Protocol):
    """会話履歴の永続化。実装はアプリ側（そのアプリのテーブルを使う）。"""

    async def load_history(self, session_id: uuid.UUID, run_id: uuid.UUID) -> list[HistoryMessage]:
        """``run_id`` 以前の会話履歴を古い順に返す（今回 run のメッセージは含めない）。"""
        ...

    async def load_run_texts(self, session_id: uuid.UUID, exclude_run_id: uuid.UUID) -> list[RunTextMessage]:
        """画面用ログの user / assistant 行を、run_id 付き・モデルに渡すテキストに整形して返す（古い順）。

        platform は agent_messages に行がない古い run の補完と、中断された run の partial の補完に使う。
        """
        ...

    async def save_assistant_message(
        self, session_id: uuid.UUID, run_id: uuid.UUID, content: str, kind: MessageKind
    ) -> None: ...

    async def count_steering_messages(self, run_id: uuid.UUID) -> int: ...

    async def get_run_output(self, run_id: uuid.UUID) -> str | None: ...
