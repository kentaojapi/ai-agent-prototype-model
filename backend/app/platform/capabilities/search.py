"""汎用ツール: Tavily による Web 検索（worker_search / キュー search）。

Tavily の API キーはこのワーカーだけが持つ。
"""

from typing import Literal

from temporalio import activity
from temporalio.exceptions import ApplicationError

from app.config import get_settings
from app.constants import WEB_SEARCH_ACTIVITY
from app.platform.schemas import SearchResult


class TavilySearcher:
    SNIPPET_MAX_CHARS = 500
    MAX_RESULTS_LIMIT = 10

    def __init__(self, api_key: str | None) -> None:
        if not api_key:
            raise ApplicationError("TAVILY_API_KEY is not configured", non_retryable=True)
        from tavily import AsyncTavilyClient

        self.client = AsyncTavilyClient(api_key=api_key)

    async def search(
        self, query: str, max_results: int, search_depth: Literal["basic", "advanced"]
    ) -> list[SearchResult]:
        max_results = min(max(max_results, 1), self.MAX_RESULTS_LIMIT)
        activity.heartbeat("searching")
        response = await self.client.search(query=query, max_results=max_results, search_depth=search_depth)
        return [
            SearchResult(
                title=item.get("title", ""),
                url=item.get("url", ""),
                snippet=(item.get("content") or "")[: self.SNIPPET_MAX_CHARS],
            )
            for item in response.get("results", [])
        ]


@activity.defn(name=WEB_SEARCH_ACTIVITY)
async def web_search(
    query: str, max_results: int = 5, search_depth: Literal["basic", "advanced"] = "basic"
) -> list[SearchResult]:
    """Search the web for up-to-date information.

    Args:
        query: The search query.
        max_results: Number of results to return (1-10).
        search_depth: "basic" for fast searches, "advanced" for deeper but slower searches.
    """
    return await TavilySearcher(get_settings().tavily_api_key).search(query, max_results, search_depth)
