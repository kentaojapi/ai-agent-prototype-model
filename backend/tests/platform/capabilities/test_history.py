"""app/platform/capabilities/history.py の agent_messages まわりのテスト。

TranscriptRepository / save_transcript は本物の PostgreSQL（DATABASE_URL。`alembic upgrade head` 済み）を使う。
DB に接続できない環境ではスキップする。
"""

import uuid
from collections.abc import AsyncGenerator, AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from sqlalchemy import delete, select, text
from strands.models import Model

from app.config import Settings
from app.platform.capabilities.history import (
    TranscriptHistoryLoader,
    TranscriptRepository,
    TranscriptSummarizer,
    save_transcript,
)
from app.platform.db import get_engine, session_scope
from app.platform.models import AgentMessage, Run
from app.platform.schemas import (
    LoadHistoryInput,
    RunTextMessage,
    SaveTranscriptInput,
    SummarizeMessagesInput,
    TranscriptRow,
)


@pytest.fixture(scope="module")
async def database() -> AsyncIterator[None]:
    try:
        async with get_engine().connect() as conn:
            await conn.execute(text("SELECT 1 FROM agent_messages LIMIT 1"))
    except Exception as e:  # noqa: BLE001
        pytest.skip(f"PostgreSQL (with agent_messages) is not available: {e}")
    yield
    await get_engine().dispose()


@pytest.fixture
async def session_id(database: None) -> AsyncIterator[uuid.UUID]:
    sid = uuid.uuid4()
    yield sid
    async with session_scope() as db:
        await db.execute(delete(AgentMessage).where(AgentMessage.session_id == sid))
        await db.execute(delete(Run).where(Run.session_id == sid))


async def _add_run(session_id: uuid.UUID, status: str, minutes: int) -> uuid.UUID:
    run_id = uuid.uuid4()
    async with session_scope() as db:
        db.add(
            Run(
                id=run_id,
                session_id=session_id,
                workflow_id=str(run_id),
                status=status,
                started_at=datetime(2026, 11, 1, tzinfo=UTC) + timedelta(minutes=minutes),
            )
        )
    return run_id


async def _rows(session_id: uuid.UUID) -> list[AgentMessage]:
    async with session_scope() as db:
        stmt = select(AgentMessage).where(AgentMessage.session_id == session_id).order_by(AgentMessage.pos)
        return list((await db.scalars(stmt)).all())


class FakeHistoryStore:
    def __init__(self, texts: list[RunTextMessage]) -> None:
        self.texts = texts

    async def load_run_texts(self, session_id: uuid.UUID, exclude_run_id: uuid.UUID) -> list[RunTextMessage]:
        return [t for t in self.texts if t.run_id != exclude_run_id]


class TestSaveTranscript:
    async def test_same_input_twice_does_not_add_rows(self, session_id: uuid.UUID) -> None:
        run_id = uuid.uuid4()
        tool_use = {"toolUse": {"toolUseId": "t1", "name": "web_search", "input": {"query": "q"}}}
        inp = SaveTranscriptInput(
            session_id=session_id,
            run_id=run_id,
            rows=[
                TranscriptRow(pos=1, role="user", content=[{"text": "q"}]),
                TranscriptRow(pos=2, role="assistant", content=[tool_use]),
            ],
        )

        first = await save_transcript(inp)
        second = await save_transcript(inp)

        rows = await _rows(session_id)
        assert (first, second) == (2, 0)
        assert [(r.pos, r.role, r.content) for r in rows] == [
            (1, "user", [{"text": "q"}]),
            (2, "assistant", [tool_use]),
        ]

    async def test_summary_row_requires_covers_through_pos(self, session_id: uuid.UUID) -> None:
        inp = SaveTranscriptInput(
            session_id=session_id,
            run_id=uuid.uuid4(),
            rows=[TranscriptRow(pos=1, kind="summary", role="user", content=[{"text": "s"}])],
        )

        with pytest.raises(Exception, match="ck_agent_messages_covers_through_pos"):
            await save_transcript(inp)


class TestTranscriptHistoryLoader:
    async def test_loads_latest_summary_rows_after_it_and_partial(self, session_id: uuid.UUID) -> None:
        legacy = await _add_run(session_id, "completed", 0)
        run_a = await _add_run(session_id, "completed", 1)
        run_b = await _add_run(session_id, "cancelled", 2)
        current = await _add_run(session_id, "running", 3)
        repo = TranscriptRepository()
        await repo.save(
            SaveTranscriptInput(
                session_id=session_id,
                run_id=run_a,
                rows=[
                    TranscriptRow(pos=1, role="user", content=[{"text": "q1"}]),
                    TranscriptRow(pos=2, role="assistant", content=[{"text": "a1"}]),
                    TranscriptRow(pos=3, kind="summary", role="user", content=[{"text": "S"}], covers_through_pos=1),
                    TranscriptRow(pos=4, role="user", content=[{"text": "q1-2"}]),
                    TranscriptRow(pos=5, role="assistant", content=[{"text": "a1-2"}]),
                ],
            )
        )
        await repo.save(
            SaveTranscriptInput(
                session_id=session_id,
                run_id=run_b,
                rows=[TranscriptRow(pos=6, role="user", content=[{"text": "q2"}])],
            )
        )
        texts = [
            RunTextMessage(run_id=legacy, role="user", content="legacy", kind="normal", created_at=datetime.now(UTC)),
            RunTextMessage(
                run_id=run_b, role="assistant", content="part（中断）", kind="partial", created_at=datetime.now(UTC)
            ),
        ]
        loader = TranscriptHistoryLoader(FakeHistoryStore(texts), repo, Settings(compaction_threshold_tokens=500))

        result = await loader.load(LoadHistoryInput(app="sample_app", session_id=session_id, run_id=current))

        assert [(m.role, m.content, m.pos) for m in result.messages] == [
            ("user", [{"text": "S"}], 1),
            ("assistant", [{"text": "a1"}], 2),
            ("user", [{"text": "q1-2"}], 4),
            ("assistant", [{"text": "a1-2"}], 5),
            ("user", [{"text": "q2"}], 6),
            ("assistant", [{"text": "part（中断）"}], 6),
        ]
        assert result.max_pos == 6
        assert result.compaction.threshold_tokens == 500


class SummaryModel(Model):
    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []

    def update_config(self, **model_config: Any) -> None:
        return None

    def get_config(self) -> Any:
        return {}

    def structured_output(self, *args: Any, **kwargs: Any) -> Any:
        raise NotImplementedError

    async def stream(
        self, messages: Any, tool_specs: Any = None, system_prompt: Any = None, **kwargs: Any
    ) -> AsyncGenerator[Any]:
        self.calls.append({"messages": messages, "tool_specs": tool_specs, "system_prompt": system_prompt})
        yield {"messageStart": {"role": "assistant"}}
        yield {"contentBlockStart": {"start": {}}}
        yield {"contentBlockDelta": {"delta": {"text": "* summary"}}}
        yield {"contentBlockStop": {}}
        yield {"messageStop": {"stopReason": "end_turn"}}
        yield {
            "metadata": {
                "usage": {"inputTokens": 30, "outputTokens": 4, "totalTokens": 34},
                "metrics": {"latencyMs": 1},
            }
        }


class TestTranscriptSummarizer:
    @pytest.mark.parametrize(
        ["messages", "expected_last"],
        [
            pytest.param(
                [{"role": "user", "content": [{"text": "q"}]}, {"role": "assistant", "content": [{"text": "a"}]}],
                {"role": "user", "content": [{"text": TranscriptSummarizer.REQUEST_TEXT}]},
                id="case1: request is appended after assistant",
            ),
            pytest.param(
                [{"role": "user", "content": [{"text": "q"}]}],
                {"role": "user", "content": [{"text": "q"}, {"text": TranscriptSummarizer.REQUEST_TEXT}]},
                id="case2: request is merged into the trailing user message",
            ),
        ],
    )
    async def test_summarize(self, messages: list[dict[str, Any]], expected_last: dict[str, Any]) -> None:
        model = SummaryModel()

        result = await TranscriptSummarizer(lambda: model).summarize(
            SummarizeMessagesInput(run_id=uuid.uuid4(), messages=messages)
        )

        assert result.message == {"role": "user", "content": [{"text": "* summary"}]}
        assert (result.usage.input_tokens, result.usage.output_tokens) == (30, 4)
        call = model.calls[0]
        assert call["messages"][-1] == expected_last
        assert call["tool_specs"] is None
        assert "conversation summarizer" in call["system_prompt"]
        # 入力のメッセージは変更しない
        assert messages[-1]["content"][-1] != {"text": TranscriptSummarizer.REQUEST_TEXT}
