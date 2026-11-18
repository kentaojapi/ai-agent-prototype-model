"""Redis Streams を使ったストリーミングイベントの発行・読み出し共通処理。

- 書き込み（XADD）は Activity 側からのみ行う。Workflow からは呼ばないこと。
- キー: ``run:{run_id}:events``。各エントリは ``type`` と ``data``（JSON）の2フィールド。
"""

import json
import re
from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import Any

import redis.asyncio as aioredis

from app.config import get_settings


class EventType:
    """SSE の ``event:`` に入る値。sse-interface.md のイベント＋基盤拡張。"""

    MESSAGE_START = "messageStart"
    DELTA = "delta"
    RESULT = "result"
    MESSAGE_DONE = "messageDone"
    ERROR = "error"
    MODEL_CALL_START = "modelCallStart"  # モデル呼び出し（Activity attempt）の開始。再試行時のテキスト巻き戻しに使う
    STEERING_INJECTED = "steeringInjected"
    MESSAGE_CANCELLED = "messageCancelled"
    RESYNC = "resync"  # Redis には書かない。SSE エンドポイントだけが返す

    TERMINAL = frozenset({MESSAGE_DONE, MESSAGE_CANCELLED, ERROR})


class DeltaType:
    TEXT = "textDelta"
    REASONING = "reasoningDelta"
    TOOL_USE_START = "toolUseStart"
    TOOL_USE_RESULT = "toolUseResult"
    TOOL_USE_ERROR = "toolUseError"


class CamelCase:
    """dict のキーを再帰的に camelCase へ変換する（文字列値は変換しない）。"""

    PATTERN = re.compile(r"_([a-z0-9])")

    @classmethod
    def key(cls, key: str) -> str:
        return cls.PATTERN.sub(lambda m: m.group(1).upper(), key)

    @classmethod
    def convert(cls, value: Any) -> Any:
        match value:
            case dict():
                return {cls.key(str(k)): cls.convert(v) for k, v in value.items()}
            case list() | tuple():
                return [cls.convert(v) for v in value]
            case _:
                return value


class StreamEvents:
    """イベント dict を組み立てるファクトリ。新しいイベント種別はここに追加する。"""

    MESSAGE_VERSION = "1.0"

    @staticmethod
    def _make(event_type: str, **fields: Any) -> dict[str, Any]:
        return CamelCase.convert({"type": event_type, **fields})

    @classmethod
    def message_start(cls, metadata: dict[str, Any] | None = None) -> dict[str, Any]:
        return cls._make(EventType.MESSAGE_START, message_version=cls.MESSAGE_VERSION, metadata=metadata)

    @classmethod
    def text_delta(cls, text: str) -> dict[str, Any]:
        return cls._make(EventType.DELTA, delta={"type": DeltaType.TEXT, "text": text})

    @classmethod
    def reasoning_delta(cls, reasoning: str) -> dict[str, Any]:
        return cls._make(EventType.DELTA, delta={"type": DeltaType.REASONING, "reasoning": reasoning})

    @classmethod
    def tool_use_start(cls, tool_name: str, tool_use_id: str, message: str) -> dict[str, Any]:
        return cls._make(
            EventType.DELTA,
            delta={
                "type": DeltaType.TOOL_USE_START,
                "tool_name": tool_name,
                "tool_use_id": tool_use_id,
                "message": message,
            },
        )

    @classmethod
    def tool_use_result(cls, tool_name: str, tool_use_id: str, result: Any, message: str | None) -> dict[str, Any]:
        return cls._make(
            EventType.DELTA,
            delta={
                "type": DeltaType.TOOL_USE_RESULT,
                "tool_name": tool_name,
                "tool_use_id": tool_use_id,
                "result": result,
                "message": message,
            },
        )

    @classmethod
    def tool_use_error(
        cls,
        tool_name: str,
        tool_use_id: str,
        error_description: dict[str, Any] | None,
        message: str | None,
    ) -> dict[str, Any]:
        return cls._make(
            EventType.DELTA,
            delta={
                "type": DeltaType.TOOL_USE_ERROR,
                "tool_name": tool_name,
                "tool_use_id": tool_use_id,
                "error_description": error_description,
                "message": message,
            },
        )

    @classmethod
    def model_call_start(cls, attempt: int) -> dict[str, Any]:
        return cls._make(EventType.MODEL_CALL_START, attempt=attempt)

    @classmethod
    def steering_injected(cls, messages: list[dict[str, Any]]) -> dict[str, Any]:
        return cls._make(EventType.STEERING_INJECTED, messages=messages)

    @classmethod
    def result(cls, llm_service_usages: list[dict[str, Any]], metadata: dict[str, Any] | None = None) -> dict[str, Any]:
        return cls._make(EventType.RESULT, llm_service_usages=llm_service_usages, metadata=metadata)

    @classmethod
    def message_done(cls) -> dict[str, Any]:
        return cls._make(EventType.MESSAGE_DONE)

    @classmethod
    def message_cancelled(cls, partial_output: str) -> dict[str, Any]:
        return cls._make(EventType.MESSAGE_CANCELLED, partial_output=partial_output)

    @classmethod
    def error(cls, error_code: str, retryable: bool) -> dict[str, Any]:
        return cls._make(
            EventType.ERROR,
            error_description={
                "error_code": error_code,
                "message": "エラーが発生しました。",
                "retryable": retryable,
            },
        )

    @classmethod
    def resync(cls, reason: str) -> dict[str, Any]:
        return cls._make(EventType.RESYNC, reason=reason)


@dataclass(frozen=True)
class StreamEntry:
    id: str
    type: str
    data: dict[str, Any]

    def to_sse(self) -> str:
        payload = json.dumps(self.data, ensure_ascii=False, separators=(",", ":"))
        return f"id: {self.id}\nevent: {self.type}\ndata: {payload}\n\n"


class RedisClientFactory:
    """プロセス（イベントループ）ごとに 1 つの Redis クライアントを使い回す。"""

    # ブロッキング読み出し（XREAD BLOCK）の待ち時間に足す、ソケット読み取りタイムアウトの余裕
    BLOCKING_TIMEOUT_MARGIN_SECONDS = 5.0

    client: aioredis.Redis | None = None
    blocking_client: aioredis.Redis | None = None

    @classmethod
    def get(cls) -> aioredis.Redis:
        if cls.client is None:
            cls.client = aioredis.from_url(get_settings().redis_url, decode_responses=True)
        return cls.client

    @classmethod
    def get_blocking(cls, block_ms: int) -> aioredis.Redis:
        """XREAD BLOCK 用。redis-py の既定（socket_timeout=5 秒）は BLOCK の待ち時間より短く、
        イベントが 5 秒途切れただけで TimeoutError になって SSE が切れるため、待ち時間より長く取る。"""
        if cls.blocking_client is None:
            cls.blocking_client = aioredis.from_url(
                get_settings().redis_url,
                decode_responses=True,
                socket_timeout=block_ms / 1000 + cls.BLOCKING_TIMEOUT_MARGIN_SECONDS,
            )
        return cls.blocking_client


def stream_key(run_id: str) -> str:
    return f"run:{run_id}:events"


class RunEventPublisher:
    """Activity から run ごとの Redis Stream にイベントを XADD する。"""

    def __init__(self, redis: aioredis.Redis | None = None) -> None:
        settings = get_settings()
        self.redis = redis or RedisClientFactory.get()
        self.maxlen = settings.stream_maxlen
        self.ttl = settings.stream_retention_seconds

    async def publish(self, run_id: str, event: dict[str, Any]) -> str:
        return (await self.publish_many(run_id, [event]))[0]

    async def publish_many(self, run_id: str, events: list[dict[str, Any]]) -> list[str]:
        key = stream_key(run_id)
        async with self.redis.pipeline(transaction=False) as pipe:
            for event in events:
                pipe.xadd(
                    key,
                    {"type": event["type"], "data": json.dumps(event, ensure_ascii=False)},
                    maxlen=self.maxlen,
                    approximate=True,
                )
            # 書き込むたびに TTL を延長する。最後の書き込み（run 完了）から保持期間だけ残る。
            pipe.expire(key, self.ttl)
            results = await pipe.execute()
        return [str(r) for r in results[:-1]]


class StreamIdComparator:
    """Redis Stream のエントリ ID（``<ms>-<seq>``）の大小比較。"""

    @staticmethod
    def parse(entry_id: str) -> tuple[int, int]:
        ms, _, seq = entry_id.partition("-")
        return int(ms), int(seq or 0)

    @classmethod
    def is_valid(cls, entry_id: str) -> bool:
        try:
            cls.parse(entry_id)
        except ValueError:
            return False
        return True

    @classmethod
    def less_than(cls, a: str, b: str) -> bool:
        return cls.parse(a) < cls.parse(b)


class ResyncRequired(Exception):
    """要求された位置から欠けなく続きを返せない（保持切れ）ことを示す。"""


class RunEventReader:
    """SSE エンドポイント用。Redis Stream を指定 ID の直後から読み続ける。"""

    BLOCK_MS = 15_000
    BATCH = 200

    def __init__(self, redis: aioredis.Redis | None = None) -> None:
        self.redis = redis or RedisClientFactory.get_blocking(self.BLOCK_MS)

    async def exists(self, run_id: str) -> bool:
        return bool(await self.redis.exists(stream_key(run_id)))

    async def check_resumable(self, run_id: str, last_event_id: str) -> None:
        """``last_event_id`` から再開できるか確認する。できなければ ResyncRequired。"""
        if not StreamIdComparator.is_valid(last_event_id):
            raise ResyncRequired("invalid last_event_id")
        key = stream_key(run_id)
        first = await self.redis.xrange(key, count=1)
        if not first:
            raise ResyncRequired("stream expired")
        first_id = first[0][0]
        # 受信済み ID 自体がトリム済み（＝その直後も欠けている可能性がある）なら再同期させる
        if StreamIdComparator.less_than(last_event_id, first_id):
            raise ResyncRequired("events trimmed")

    async def read_all(self, run_id: str) -> list[StreamEntry]:
        raw = await self.redis.xrange(stream_key(run_id))
        return [self._to_entry(entry_id, fields) for entry_id, fields in raw]

    async def follow(self, run_id: str, after_id: str) -> AsyncIterator[StreamEntry | None]:
        """``after_id`` より後のエントリを順に返す。BLOCK がタイムアウトしたら None（keepalive 用）。"""
        key = stream_key(run_id)
        cursor = after_id
        while True:
            response = await self.redis.xread({key: cursor}, count=self.BATCH, block=self.BLOCK_MS)
            if not response:
                yield None
                continue
            for _key, entries in response:
                for entry_id, fields in entries:
                    cursor = entry_id
                    yield self._to_entry(entry_id, fields)

    @staticmethod
    def _to_entry(entry_id: str, fields: dict[str, str]) -> StreamEntry:
        return StreamEntry(id=entry_id, type=fields["type"], data=json.loads(fields["data"]))


class StreamTextAssembler:
    """イベント列から、クライアントに表示されたはずのアシスタント本文を復元する。

    キャンセル時の「部分応答」保存に使う。フロントエンドの描画ロジックと同じ規則:
    - modelCallStart(attempt=1) で新しいセグメント開始（最初の textDelta の前に区切り改行を入れる）
    - modelCallStart(attempt>1) は同じモデル呼び出しの再試行なので、そのセグメントを捨てる
    """

    SEPARATOR = "\n\n"

    def __init__(self) -> None:
        self.buffer = ""
        self.segment_start = 0
        self.need_separator = False

    def feed(self, event: dict[str, Any]) -> None:
        match event.get("type"):
            case EventType.MODEL_CALL_START:
                if int(event.get("attempt", 1)) > 1:
                    self.buffer = self.buffer[: self.segment_start]
                else:
                    self.segment_start = len(self.buffer)
                self.need_separator = bool(self.buffer)
            case EventType.DELTA if event.get("delta", {}).get("type") == DeltaType.TEXT:
                if self.need_separator:
                    self.buffer += self.SEPARATOR
                    self.need_separator = False
                self.buffer += event["delta"].get("text", "")
            case _:
                pass

    @property
    def text(self) -> str:
        return self.buffer
