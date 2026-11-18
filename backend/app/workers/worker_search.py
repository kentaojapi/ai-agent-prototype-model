"""worker_search（キュー search）: Tavily による Web 検索 Activity 専用ワーカー。

Tavily の API キーを持つのはこのワーカーだけ。
"""

from app.constants import SEARCH_TASK_QUEUE
from app.platform.capabilities.search import web_search
from app.workers.common import WorkerRunner


def main() -> None:
    WorkerRunner(SEARCH_TASK_QUEUE, activities=[web_search]).main()


if __name__ == "__main__":
    main()
