"""runs テーブル操作の共通処理（アプリの routes から使う）。"""

import uuid
from datetime import UTC, datetime

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.platform.models import Run


class RunRepository:
    def __init__(self, db: AsyncSession) -> None:
        self.db = db

    async def lock_running(self, session_id: uuid.UUID) -> Run | None:
        """セッションの実行中 run を行ロック付きで返す（「実行中か」の正は runs テーブル）。"""
        stmt = (
            select(Run)
            .where(Run.session_id == session_id, Run.status == "running")
            .order_by(Run.started_at.desc())
            .limit(1)
            .with_for_update()
        )
        return (await self.db.execute(stmt)).scalar_one_or_none()

    async def get_running(self, session_id: uuid.UUID) -> Run | None:
        stmt = select(Run).where(Run.session_id == session_id, Run.status == "running").limit(1)
        return (await self.db.execute(stmt)).scalar_one_or_none()

    def create(self, session_id: uuid.UUID) -> Run:
        run_id = uuid.uuid4()
        run = Run(id=run_id, session_id=session_id, workflow_id=str(run_id), status="running")
        self.db.add(run)
        return run

    @staticmethod
    def mark_failed(run: Run, error: str) -> None:
        run.status = "failed"
        run.error = error
        run.finished_at = datetime.now(UTC)
