from typing import Any

import pytest

from app.platform.streaming import CamelCase, StreamEvents, StreamIdComparator, StreamTextAssembler


class TestCamelCase:
    @pytest.mark.parametrize(
        ["value", "expected"],
        [
            pytest.param({"tool_use_id": "x"}, {"toolUseId": "x"}, id="case1: flat dict"),
            pytest.param(
                {"llm_service_usages": [{"used_tokens": {"input_tokens": 1}}]},
                {"llmServiceUsages": [{"usedTokens": {"inputTokens": 1}}]},
                id="case2: nested dict in list",
            ),
            pytest.param({"type": "text_delta"}, {"type": "text_delta"}, id="case3: string values are untouched"),
            pytest.param({"metadata": None}, {"metadata": None}, id="case4: null is kept"),
            pytest.param("snake_case", "snake_case", id="case5: scalar"),
        ],
    )
    def test_convert(self, value: Any, expected: Any) -> None:
        assert CamelCase.convert(value) == expected


class TestStreamEvents:
    def test_tool_use_start_matches_interface(self) -> None:
        assert StreamEvents.tool_use_start("web_search", "t1", "検索中…") == {
            "type": "delta",
            "delta": {"type": "toolUseStart", "toolName": "web_search", "toolUseId": "t1", "message": "検索中…"},
        }

    def test_error_matches_interface(self) -> None:
        assert StreamEvents.error("THROTTLING_ERROR", True) == {
            "type": "error",
            "errorDescription": {
                "errorCode": "THROTTLING_ERROR",
                "message": "エラーが発生しました。",
                "retryable": True,
            },
        }


class TestStreamIdComparator:
    @pytest.mark.parametrize(
        ["a", "b", "expected"],
        [
            pytest.param("1-0", "2-0", True, id="case1: smaller ms"),
            pytest.param("2-0", "1-5", False, id="case2: larger ms"),
            pytest.param("5-1", "5-2", True, id="case3: same ms smaller seq"),
            pytest.param("5-2", "5-2", False, id="case4: equal"),
            pytest.param("10-0", "9-99", False, id="case5: numeric not lexicographic"),
        ],
    )
    def test_less_than(self, a: str, b: str, expected: bool) -> None:
        assert StreamIdComparator.less_than(a, b) is expected

    @pytest.mark.parametrize(
        ["entry_id", "expected"],
        [
            pytest.param("1700000000000-0", True, id="case1: valid"),
            pytest.param("1700000000000", True, id="case2: ms only"),
            pytest.param("abc", False, id="case3: invalid"),
            pytest.param("1-x", False, id="case4: invalid seq"),
        ],
    )
    def test_is_valid(self, entry_id: str, expected: bool) -> None:
        assert StreamIdComparator.is_valid(entry_id) is expected


class TestStreamTextAssembler:
    @pytest.mark.parametrize(
        ["events", "expected"],
        [
            pytest.param(
                [StreamEvents.model_call_start(1), StreamEvents.text_delta("Hel"), StreamEvents.text_delta("lo")],
                "Hello",
                id="case1: single call",
            ),
            pytest.param(
                [
                    StreamEvents.model_call_start(1),
                    StreamEvents.text_delta("A"),
                    StreamEvents.model_call_start(1),
                    StreamEvents.text_delta("B"),
                ],
                "A\n\nB",
                id="case2: two calls separated",
            ),
            pytest.param(
                [
                    StreamEvents.model_call_start(1),
                    StreamEvents.text_delta("A"),
                    StreamEvents.model_call_start(1),
                    StreamEvents.text_delta("partial"),
                    StreamEvents.model_call_start(2),
                    StreamEvents.text_delta("B"),
                ],
                "A\n\nB",
                id="case3: retried call discards its segment",
            ),
            pytest.param(
                [
                    StreamEvents.model_call_start(1),
                    StreamEvents.tool_use_start("web_search", "t", "検索中…"),
                    StreamEvents.model_call_start(1),
                    StreamEvents.text_delta("answer"),
                ],
                "answer",
                id="case4: tool-only call adds no separator",
            ),
            pytest.param(
                [StreamEvents.model_call_start(1), StreamEvents.reasoning_delta("thinking")],
                "",
                id="case5: reasoning is not part of text",
            ),
        ],
    )
    def test_feed(self, events: list[dict[str, Any]], expected: str) -> None:
        assembler = StreamTextAssembler()
        for event in events:
            assembler.feed(event)
        assert assembler.text == expected
