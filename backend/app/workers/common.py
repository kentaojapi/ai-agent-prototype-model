"""ワーカー起動の共通処理。SIGINT / SIGTERM で graceful shutdown する。"""

import asyncio
import logging
import signal
from collections.abc import Callable, Sequence
from datetime import timedelta

from temporalio.client import Client, Plugin
from temporalio.contrib.pydantic import pydantic_data_converter
from temporalio.worker import Worker

from app.config import Settings, get_settings


class WorkerRunner:
    # 停止時、実行中の Activity にこの時間だけ完了を待つ（超えるとキャンセルされ、再起動後に再試行される）
    GRACEFUL_SHUTDOWN = timedelta(seconds=10)

    def __init__(
        self,
        task_queue: str,
        *,
        workflows: Sequence[type] = (),
        activities: Sequence[Callable] = (),
        plugins: Sequence[Plugin] = (),
        settings: Settings | None = None,
    ) -> None:
        self.task_queue = task_queue
        self.workflows = list(workflows)
        self.activities = list(activities)
        self.plugins = list(plugins)
        self.settings = settings or get_settings()

    async def run(self) -> None:
        logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
        # StrandsPlugin は既定のコンバータを pydantic＋独自の失敗コンバータに置き換える。
        # 先に pydantic を指定すると失敗コンバータが入らないため、プラグインがある場合は任せる。
        converter_kwargs = {} if self.plugins else {"data_converter": pydantic_data_converter}
        client = await Client.connect(
            self.settings.temporal_address,
            namespace=self.settings.temporal_namespace,
            # Client に渡したプラグインは、この Client から作る Worker にも適用される
            plugins=self.plugins,
            **converter_kwargs,
        )
        worker = Worker(
            client,
            task_queue=self.task_queue,
            workflows=self.workflows,
            activities=self.activities,
            graceful_shutdown_timeout=self.GRACEFUL_SHUTDOWN,
        )
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, stop.set)

        logging.getLogger(__name__).info("worker started: task_queue=%s", self.task_queue)
        async with worker:
            await stop.wait()
        logging.getLogger(__name__).info("worker stopped: task_queue=%s", self.task_queue)

    def main(self) -> None:
        asyncio.run(self.run())
