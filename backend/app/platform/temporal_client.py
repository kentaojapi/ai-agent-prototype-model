"""FastAPI プロセスが使う Temporal クライアント（Workflow の開始・Signal・キャンセルのみ）。"""

from fastapi import Request
from temporalio.client import Client
from temporalio.contrib.pydantic import pydantic_data_converter

from app.config import Settings


class TemporalClientFactory:
    @staticmethod
    async def connect(settings: Settings) -> Client:
        # ワーカー側（StrandsPlugin）と同じ pydantic のペイロード変換を使う
        return await Client.connect(
            settings.temporal_address,
            namespace=settings.temporal_namespace,
            data_converter=pydantic_data_converter,
        )


def get_temporal_client(request: Request) -> Client:
    return request.app.state.temporal_client
