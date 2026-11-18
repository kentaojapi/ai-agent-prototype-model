"""app/platform/transcript.py（I/O のない純粋なロジック）の単体テスト。"""

import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from app.platform.schemas import RunTextMessage, TranscriptRow
from app.platform.transcript import (
    CompactionPlanner,
    StoredTranscriptRow,
    TranscriptAssembler,
    TranscriptPayload,
    TranscriptRunInfo,
    TranscriptSanitizer,
    TranscriptTracker,
)

RUN_A = uuid.UUID("00000000-0000-0000-0000-00000000000a")
RUN_B = uuid.UUID("00000000-0000-0000-0000-00000000000b")
RUN_C = uuid.UUID("00000000-0000-0000-0000-00000000000c")
T0 = datetime(2026, 11, 1, tzinfo=UTC)


def user(text: str) -> dict[str, Any]:
    return {"role": "user", "content": [{"text": text}]}


def assistant(text: str) -> dict[str, Any]:
    return {"role": "assistant", "content": [{"text": text}]}


def tool_use(tool_id: str) -> dict[str, Any]:
    return {"role": "assistant", "content": [{"toolUse": {"toolUseId": tool_id, "name": "web_search", "input": {}}}]}


def tool_result(tool_id: str, text: str = "result") -> dict[str, Any]:
    return {
        "role": "user",
        "content": [{"toolResult": {"toolUseId": tool_id, "status": "success", "content": [{"text": text}]}}],
    }


class TestTranscriptSanitizer:
    @pytest.mark.parametrize(
        ["messages", "expected"],
        [
            pytest.param(
                [user("q"), tool_use("t1"), tool_result("t1"), assistant("a")],
                [user("q"), tool_use("t1"), tool_result("t1"), assistant("a")],
                id="case1: complete messages are kept as is",
            ),
            pytest.param(
                [user("q"), tool_use("t1")],
                [user("q")],
                id="case2: toolUse without toolResult is dropped",
            ),
            pytest.param(
                [user("q"), tool_use("t1"), user("steering"), assistant("a")],
                [user("q")],
                id="case3: messages after an unanswered toolUse are dropped",
            ),
            pytest.param(
                [user("q"), assistant("a"), tool_result("orphan")],
                [user("q"), assistant("a")],
                id="case4: orphan toolResult message is dropped",
            ),
            pytest.param(
                [
                    user("q"),
                    tool_use("t1"),
                    {"role": "user", "content": [*tool_result("t1")["content"], *tool_result("x")["content"]]},
                ],
                [user("q"), tool_use("t1"), tool_result("t1")],
                id="case5: only the orphan toolResult block is dropped",
            ),
            pytest.param(
                [user("q"), assistant("a"), user("next")],
                [user("q"), assistant("a"), user("next")],
                id="case6: may end with user",
            ),
        ],
    )
    def test_sanitize(self, messages: list[dict[str, Any]], expected: list[dict[str, Any]]) -> None:
        assert TranscriptSanitizer.sanitize(messages) == expected

    def test_sanitize_requires_all_tool_results(self) -> None:
        two_uses = {"role": "assistant", "content": [*tool_use("t1")["content"], *tool_use("t2")["content"]]}

        assert TranscriptSanitizer.sanitize([user("q"), two_uses, tool_result("t1")]) == [user("q")]


class TestTranscriptPayload:
    @pytest.fixture(autouse=True)
    def small_limits(self, mocker: Any) -> None:
        mocker.patch.object(TranscriptPayload, "MAX_TOOL_RESULT_CHARS", 10)
        mocker.patch.object(TranscriptPayload, "MAX_BATCH_BYTES", 300)

    def test_truncates_long_tool_result_text_with_note(self) -> None:
        content = tool_result("t1", "abcdefghijklmnopqrstuvwxyz")["content"]

        limited = TranscriptPayload.limit_content(content)

        assert limited[0]["toolResult"]["content"] == [{"text": "abcdefghij\n\n（26 文字中 先頭 10 文字のみ保存）"}]
        assert limited[0]["toolResult"]["toolUseId"] == "t1"
        # 元の content は変更しない（Agent が使い続けるため）
        assert content[0]["toolResult"]["content"][0]["text"] == "abcdefghijklmnopqrstuvwxyz"

    @pytest.mark.parametrize(
        ["block", "expected"],
        [
            pytest.param({"text": "short"}, {"text": "short"}, id="case1: short text is kept"),
            pytest.param({"json": {"a": 1}}, {"json": {"a": 1}}, id="case2: small json is kept"),
            pytest.param(
                {"json": {"key": "0123456789"}},
                {"text": '{"key": "0\n\n（21 文字中 先頭 10 文字のみ保存）'},
                id="case3: large json becomes truncated text",
            ),
        ],
    )
    def test_limit_tool_result_blocks(self, block: dict[str, Any], expected: dict[str, Any]) -> None:
        content = [{"toolResult": {"toolUseId": "t", "status": "success", "content": [block]}}]

        assert TranscriptPayload.limit_content(content)[0]["toolResult"]["content"] == [expected]

    def test_does_not_touch_non_tool_result_text(self) -> None:
        content = [{"text": "x" * 100}]

        assert TranscriptPayload.limit_content(content) == content

    def test_batches_split_by_serialized_size(self, mocker: Any) -> None:
        rows = [TranscriptRow(pos=i, role="user", content=[{"text": "x" * 100}]) for i in range(1, 6)]
        row_size = len(rows[0].model_dump_json().encode())
        mocker.patch.object(TranscriptPayload, "MAX_BATCH_BYTES", row_size * 2 + row_size // 2)

        batches = TranscriptPayload.batches(rows)

        assert [[r.pos for r in b] for b in batches] == [[1, 2], [3, 4], [5]]

    def test_oversized_row_goes_alone(self) -> None:
        rows = [
            TranscriptRow(pos=1, role="user", content=[{"text": "x"}]),
            TranscriptRow(pos=2, role="user", content=[{"text": "y" * 1000}]),
            TranscriptRow(pos=3, role="user", content=[{"text": "z"}]),
        ]

        assert [[r.pos for r in b] for b in TranscriptPayload.batches(rows)] == [[1], [2], [3]]


class TestCompactionPlanner:
    @pytest.mark.parametrize(
        ["planner", "messages", "kwargs", "expected"],
        [
            pytest.param(
                CompactionPlanner(preserve_recent_messages=2, summary_ratio=0.5),
                [user("1"), assistant("2"), user("3"), assistant("4"), user("5"), assistant("6"), user("7")],
                {},
                3,
                id="case1: summarizes the oldest ratio and starts the rest with assistant",
            ),
            pytest.param(
                CompactionPlanner(preserve_recent_messages=10, summary_ratio=0.5),
                [user("1"), assistant("2"), user("3")],
                {},
                None,
                id="case2: keeps recent messages (nothing to summarize)",
            ),
            pytest.param(
                CompactionPlanner(preserve_recent_messages=1, summary_ratio=0.4),
                [
                    user("1"),
                    tool_use("t1"),
                    tool_result("t1"),
                    tool_use("t2"),
                    tool_result("t2"),
                    assistant("a"),
                    user("q"),
                ],
                {},
                3,
                id="case3: does not split a toolUse / toolResult pair",
            ),
            pytest.param(
                CompactionPlanner(preserve_recent_messages=1, summary_ratio=0.1),
                [user("summary"), assistant("2"), user("3"), assistant("4"), user("5")],
                {"has_summary_head": True},
                None,
                id="case4: does not re-summarize only the previous summary",
            ),
            pytest.param(
                CompactionPlanner(preserve_recent_messages=1, summary_ratio=0.4),
                [user("summary"), assistant("2"), user("3"), assistant("4"), user("5")],
                {"has_summary_head": True},
                3,
                id="case5: previous summary is included in the new summary range",
            ),
            pytest.param(
                CompactionPlanner(preserve_recent_messages=1, summary_ratio=0.1),
                [user("legacy"), assistant("legacy"), user("3"), assistant("4"), user("5"), assistant("6"), user("7")],
                {"min_split": 2},
                3,
                id="case6: always includes legacy messages before min_split",
            ),
        ],
    )
    def test_plan(
        self,
        planner: CompactionPlanner,
        messages: list[dict[str, Any]],
        kwargs: dict[str, Any],
        expected: int | None,
    ) -> None:
        assert planner.plan(messages, **kwargs) == expected

    def test_preserves_recent_messages(self) -> None:
        messages = [user(str(i)) if i % 2 == 0 else assistant(str(i)) for i in range(21)]

        split = CompactionPlanner(preserve_recent_messages=10, summary_ratio=0.8).plan(messages)

        assert split is not None and len(messages) - split >= 10


class TestTranscriptAssembler:
    @pytest.fixture
    def assembler(self) -> TranscriptAssembler:
        return TranscriptAssembler()

    @staticmethod
    def row(
        run_id: uuid.UUID, pos: int, msg: dict[str, Any], kind: str = "message", covers: int | None = None
    ) -> StoredTranscriptRow:
        return StoredTranscriptRow(
            run_id=run_id, pos=pos, kind=kind, role=msg["role"], content=msg["content"], covers_through_pos=covers
        )

    @staticmethod
    def text(
        run_id: uuid.UUID | None, role: str, content: str, kind: str = "normal", minutes: int = 0
    ) -> RunTextMessage:
        return RunTextMessage(
            run_id=run_id, role=role, content=content, kind=kind, created_at=T0 + timedelta(minutes=minutes)
        )  # type: ignore[arg-type]

    def test_rows_are_restored_as_is(self, assembler: TranscriptAssembler) -> None:
        runs = [TranscriptRunInfo(RUN_A, "completed", T0)]
        rows = [
            self.row(RUN_A, 1, user("q")),
            self.row(RUN_A, 2, tool_use("t1")),
            self.row(RUN_A, 3, tool_result("t1")),
            self.row(RUN_A, 4, assistant("a")),
        ]

        result = assembler.assemble(runs, rows, [])

        assert [(m.role, m.content, m.pos) for m in result] == [(r.role, r.content, r.pos) for r in rows]

    def test_latest_summary_and_rows_after_it(self, assembler: TranscriptAssembler) -> None:
        runs = [
            TranscriptRunInfo(RUN_A, "completed", T0),
            TranscriptRunInfo(RUN_B, "completed", T0 + timedelta(hours=1)),
        ]
        rows = [
            self.row(RUN_A, 3, user("old summary"), kind="summary", covers=1),
            self.row(RUN_B, 9, user("new summary"), kind="summary", covers=6),
            self.row(RUN_A, 7, assistant("a7")),
            self.row(RUN_B, 8, user("q8")),
            self.row(RUN_B, 10, assistant("a10")),
        ]

        result = assembler.assemble(runs, rows, [])

        assert [(m.role, m.content, m.pos) for m in result] == [
            # 要約（user）の直後の assistant はそのまま
            ("user", [{"text": "new summary"}], 6),
            ("assistant", [{"text": "a7"}], 7),
            ("user", [{"text": "q8"}], 8),
            ("assistant", [{"text": "a10"}], 10),
        ]

    def test_summary_followed_by_user_is_merged(self, assembler: TranscriptAssembler) -> None:
        runs = [TranscriptRunInfo(RUN_A, "completed", T0)]
        rows = [
            self.row(RUN_A, 3, user("summary"), kind="summary", covers=2),
            self.row(RUN_A, 4, user("q")),
            self.row(RUN_A, 5, assistant("a")),
        ]

        result = assembler.assemble(runs, rows, [])

        assert [(m.role, m.content, m.pos) for m in result] == [
            ("user", [{"text": "summary"}, {"text": "q"}], 4),
            ("assistant", [{"text": "a"}], 5),
        ]

    def test_consecutive_same_roles_are_merged(self, assembler: TranscriptAssembler) -> None:
        runs = [
            TranscriptRunInfo(RUN_A, "completed", T0),
            TranscriptRunInfo(RUN_B, "completed", T0 + timedelta(hours=1)),
        ]
        rows = [
            self.row(RUN_A, 1, user("q1")),
            self.row(RUN_A, 2, assistant("a1")),
            self.row(RUN_A, 3, assistant("a1-2")),
            self.row(RUN_B, 4, user("q2")),
            self.row(RUN_B, 5, assistant("a2")),
        ]

        result = assembler.assemble(runs, rows, [])

        assert [(m.role, len(m.content), m.pos) for m in result] == [
            ("user", 1, 1),
            ("assistant", 2, 3),
            ("user", 1, 4),
            ("assistant", 1, 5),
        ]

    def test_starts_with_user(self, assembler: TranscriptAssembler) -> None:
        runs = [TranscriptRunInfo(RUN_A, "completed", T0)]
        rows = [
            self.row(RUN_A, 1, assistant("orphan")),
            self.row(RUN_A, 2, user("q")),
            self.row(RUN_A, 3, assistant("a")),
        ]

        result = assembler.assemble(runs, rows, [])

        assert [m.pos for m in result] == [2, 3]

    @pytest.mark.parametrize(
        ["status", "texts", "expected_text"],
        [
            pytest.param(
                "cancelled",
                [
                    RunTextMessage(
                        run_id=RUN_A, role="assistant", content="途中まで（中断）", kind="partial", created_at=T0
                    )
                ],
                "途中まで（中断）",
                id="case1: cancelled run is completed with the partial text",
            ),
            pytest.param(
                "failed",
                [
                    RunTextMessage(
                        run_id=RUN_A, role="assistant", content="途中まで（中断）", kind="partial", created_at=T0
                    )
                ],
                "途中まで（中断）",
                id="case2: failed run is completed with the partial text",
            ),
            pytest.param("cancelled", [], TranscriptAssembler.INTERRUPTED_NOTE, id="case3: note when no partial"),
        ],
    )
    def test_interrupted_run_is_completed_with_assistant(
        self, assembler: TranscriptAssembler, status: str, texts: list[RunTextMessage], expected_text: str
    ) -> None:
        runs = [TranscriptRunInfo(RUN_A, status, T0), TranscriptRunInfo(RUN_B, "completed", T0 + timedelta(hours=1))]
        rows = [self.row(RUN_A, 1, user("q")), self.row(RUN_B, 2, user("q2")), self.row(RUN_B, 3, assistant("a2"))]

        result = assembler.assemble(runs, rows, texts)

        assert [(m.role, m.content) for m in result[:3]] == [
            ("user", [{"text": "q"}]),
            ("assistant", [{"text": expected_text}]),
            ("user", [{"text": "q2"}]),
        ]
        assert result[1].pos == 1

    def test_history_ending_with_user_is_closed(self, assembler: TranscriptAssembler) -> None:
        runs = [TranscriptRunInfo(RUN_A, "completed", T0)]

        result = assembler.assemble(runs, [self.row(RUN_A, 1, user("q"))], [])

        assert [(m.role, m.content) for m in result] == [
            ("user", [{"text": "q"}]),
            ("assistant", [{"text": TranscriptAssembler.INTERRUPTED_NOTE}]),
        ]

    def test_legacy_runs_are_completed_with_text(self, assembler: TranscriptAssembler) -> None:
        runs = [
            TranscriptRunInfo(RUN_A, "completed", T0),
            TranscriptRunInfo(RUN_B, "completed", T0 + timedelta(hours=1)),
        ]
        texts = [self.text(RUN_A, "user", "legacy q", minutes=1), self.text(RUN_A, "assistant", "legacy a", minutes=2)]
        rows = [self.row(RUN_B, 1, user("q")), self.row(RUN_B, 2, assistant("a"))]

        result = assembler.assemble(runs, rows, texts)

        assert [(m.role, m.content, m.pos) for m in result] == [
            ("user", [{"text": "legacy q"}], None),
            ("assistant", [{"text": "legacy a"}], None),
            ("user", [{"text": "q"}], 1),
            ("assistant", [{"text": "a"}], 2),
        ]

    def test_legacy_runs_before_summary_run_are_skipped(self, assembler: TranscriptAssembler) -> None:
        runs = [
            TranscriptRunInfo(RUN_A, "completed", T0),
            TranscriptRunInfo(RUN_B, "completed", T0 + timedelta(hours=1)),
            TranscriptRunInfo(RUN_C, "completed", T0 + timedelta(hours=2)),
        ]
        texts = [self.text(RUN_A, "user", "legacy q"), self.text(RUN_A, "assistant", "legacy a")]
        rows = [
            self.row(RUN_C, 3, user("summary"), kind="summary", covers=0),
            self.row(RUN_B, 1, assistant("a1")),
            self.row(RUN_C, 2, user("q2")),
        ]

        result = assembler.assemble(runs, rows, texts, run_ids_with_rows={RUN_B, RUN_C})

        assert all("legacy" not in str(m.content) for m in result)
        assert result[0].content[0] == {"text": "summary"}

    def test_run_with_all_rows_summarized_is_not_treated_as_legacy(self, assembler: TranscriptAssembler) -> None:
        runs = [
            TranscriptRunInfo(RUN_A, "completed", T0),
            TranscriptRunInfo(RUN_B, "completed", T0 + timedelta(hours=1)),
        ]
        texts = [self.text(RUN_A, "user", "screen log of A")]
        rows = [self.row(RUN_B, 3, user("summary"), kind="summary", covers=2), self.row(RUN_B, 4, assistant("a"))]

        result = assembler.assemble(runs, rows, texts, run_ids_with_rows={RUN_A, RUN_B})

        assert [(m.role, m.content) for m in result] == [
            ("user", [{"text": "summary"}]),
            ("assistant", [{"text": "a"}]),
        ]


class TestTranscriptTracker:
    def test_restored_messages_are_saved_and_run_messages_are_new(self) -> None:
        tracker = TranscriptTracker(max_pos=2)
        restored = [user("q"), assistant("a")]
        tracker.restore(restored, [1, 2])
        new = [user("q2"), assistant("a2")]
        messages = [*restored, *new]

        assert [tracker.is_saved(m) for m in messages] == [True, True, False, False]
        assert tracker.run_messages(messages) == new
        assert [tracker.allocate(m) for m in new] == [3, 4]
        # 一度決めた pos は再試行でも変わらない
        assert tracker.allocate(new[0]) == 3

    def test_summary_tracks_covers_and_keeps_compacted_run_messages(self) -> None:
        tracker = TranscriptTracker(max_pos=1)
        restored = [user("q")]
        tracker.restore(restored, [1])
        new = [assistant("a"), user("q2"), assistant("a2")]
        messages = [*restored, *new]
        summarized = messages[:2]
        tracker.allocate(new[0])

        covers = tracker.covers_through(summarized)
        summary = user("summary")
        tracker.mark_summary(summary, covers, summarized)
        messages[:2] = [summary]

        assert covers == 2
        assert tracker.is_summary(summary) and tracker.pos_of(summary) == 2
        # 要約で agent.messages から消えた今回の run のメッセージも、今回の run の出力に含める
        assert tracker.run_messages(messages) == [new[0], new[1], new[2]]

    def test_min_split_covers_legacy_messages(self) -> None:
        tracker = TranscriptTracker()
        restored = [user("legacy"), assistant("legacy"), user("q"), assistant("a")]
        tracker.restore(restored, [None, None, 1, 2])

        assert tracker.min_split(restored) == 2
        assert tracker.covers_through(restored[:2]) == 0
