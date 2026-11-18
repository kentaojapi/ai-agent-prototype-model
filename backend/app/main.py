"""FastAPI アプリケーション。Temporal のクライアントとしてのみ振る舞い、エージェントループは実行しない。"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app import apps
from app.config import get_settings
from app.platform import routes as platform_routes
from app.platform.temporal_client import TemporalClientFactory


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    app.state.temporal_client = await TemporalClientFactory.connect(get_settings())
    yield


def create_app() -> FastAPI:
    app = FastAPI(title="AI Agent Platform", version="0.1.0", lifespan=lifespan)
    app.include_router(platform_routes.router)
    for router in apps.routers():
        app.include_router(router)

    @app.get("/healthz", include_in_schema=False)
    async def healthz() -> dict[str, str]:
        return {"status": "ok"}

    return app


app = create_app()
