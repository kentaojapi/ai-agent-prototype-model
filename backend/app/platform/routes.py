"""基盤 API: /v1/runs/..."""

import uuid
from collections.abc import AsyncIterator
from typing import Annotated

from fastapi import APIRouter, Depends, Header, HTTPException, Query
from fastapi.responses import StreamingResponse
from sqlalchemy.ext.asyncio import AsyncSession
from temporalio.client import Client
from temporalio.service import RPCError, RPCStatusCode

from app import apps
from app.platform.db import get_db, session_scope
from app.platform.models import Run
from app.platform.schemas import CancelResponse, RunResponse
from app.platform.streaming import EventType, ResyncRequired, RunEventReader, StreamEntry, StreamEvents
from app.platform.temporal_client import get_temporal_client

router = APIRouter(prefix="/v1/runs", tags=["runs"])


class RunOutputResolver:
    """run の最終出力を取得する。出力本文は各アプリの履歴テーブルにあるので HistoryStore に問い合わせる。"""

    async def resolve(self, run_id: uuid.UUID) -> str | None:
        for store in apps.history_stores().values():
            output = await store.get_run_output(run_id)
            if output is not None:
                return output
        return None


class RunStreamService:
    """Redis Stream → SSE。``Last-Event-ID`` の直後から再開し、保持切れなら resync を返して閉じる。"""

    KEEPALIVE = ": keepalive\n\n"
    RESYNC_ID = "0-0"

    def __init__(self, reader: RunEventReader) -> None:
        self.reader = reader

    async def stream(self, run: Run, last_event_id: str | None) -> AsyncIterator[str]:
        run_id = str(run.id)
        if last_event_id:
            try:
                await self.reader.check_resumable(run_id, last_event_id)
            except ResyncRequired as e:
                yield self._resync(last_event_id, str(e))
                return
            cursor = last_event_id
        else:
            if run.status != "running" and not await self.reader.exists(run_id):
                yield self._resync(self.RESYNC_ID, "stream expired")
                return
            cursor = "0-0"

        async for entry in self.reader.follow(run_id, cursor):
            if entry is None:
                if await self._is_gone(run.id):
                    yield self._resync(cursor, "stream expired")
                    return
                yield self.KEEPALIVE
                continue
            cursor = entry.id
            yield entry.to_sse()
            if entry.type in EventType.TERMINAL:
                return

    async def _is_gone(self, run_id: uuid.UUID) -> bool:
        """待機中に run が終わっていて、かつ Stream も消えている（保持切れ）か。"""
        if await self.reader.exists(str(run_id)):
            return False
        async with session_scope() as db:
            run = await db.get(Run, run_id)
        return run is None or run.status != "running"

    @staticmethod
    def _resync(entry_id: str, reason: str) -> str:
        return StreamEntry(id=entry_id, type=EventType.RESYNC, data=StreamEvents.resync(reason)).to_sse()


async def _get_run(db: AsyncSession, run_id: uuid.UUID) -> Run:
    run = await db.get(Run, run_id)
    if run is None:
        raise HTTPException(status_code=404, detail="run not found")
    return run


@router.get("/{run_id}", response_model=RunResponse)
async def get_run(run_id: uuid.UUID, db: Annotated[AsyncSession, Depends(get_db)]) -> RunResponse:
    run = await _get_run(db, run_id)
    output = await RunOutputResolver().resolve(run_id)
    return RunResponse(
        run_id=run.id,
        session_id=run.session_id,
        status=run.status,  # type: ignore[arg-type]
        output=output,
        error=run.error,
        started_at=run.started_at,
        finished_at=run.finished_at,
    )


@router.get("/{run_id}/stream")
async def stream_run(
    run_id: uuid.UUID,
    db: Annotated[AsyncSession, Depends(get_db)],
    last_event_id_header: Annotated[str | None, Header(alias="Last-Event-ID")] = None,
    last_event_id: Annotated[str | None, Query()] = None,
) -> StreamingResponse:
    run = await _get_run(db, run_id)
    await db.close()  # 長時間の SSE 中に DB 接続を握らない
    service = RunStreamService(RunEventReader())
    return StreamingResponse(
        service.stream(run, last_event_id_header or last_event_id),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no", "Connection": "keep-alive"},
    )


@router.post("/{run_id}/cancel", response_model=CancelResponse)
async def cancel_run(
    run_id: uuid.UUID,
    db: Annotated[AsyncSession, Depends(get_db)],
    temporal: Annotated[Client, Depends(get_temporal_client)],
) -> CancelResponse:
    run = await _get_run(db, run_id)
    if run.status != "running":
        return CancelResponse(run_id=run.id, status=run.status, cancel_requested=False)  # type: ignore[arg-type]
    try:
        # 協調的キャンセル。Terminate は使わない。
        await temporal.get_workflow_handle(run.workflow_id).cancel()
    except RPCError as e:
        if e.status != RPCStatusCode.NOT_FOUND:
            raise HTTPException(status_code=502, detail=f"failed to cancel workflow: {e.message}") from e
        raise HTTPException(status_code=409, detail="workflow not found") from e
    return CancelResponse(run_id=run.id, status=run.status, cancel_requested=True)  # type: ignore[arg-type]
