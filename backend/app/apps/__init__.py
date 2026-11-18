"""インストール済みアプリの一覧。新しいアプリを足すときは INSTALLED_APPS に名前を追加する。

各アプリは ``app/apps/<name>/`` に agent.py（AGENT_SPEC）, history.py（HISTORY_STORE）,
routes.py（router）, models.py（テーブル）を持つ。
"""

import importlib
from functools import cache
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from fastapi import APIRouter

    from app.platform.registry import AgentSpec, HistoryStore

INSTALLED_APPS: tuple[str, ...] = ("sample_app",)


def _load(app: str, module: str, attr: str) -> object:
    return getattr(importlib.import_module(f"app.apps.{app}.{module}"), attr)


@cache
def agent_specs() -> dict[str, "AgentSpec"]:
    return {name: _load(name, "agent", "AGENT_SPEC") for name in INSTALLED_APPS}  # type: ignore[misc]


@cache
def history_stores() -> dict[str, "HistoryStore"]:
    return {name: _load(name, "history", "HISTORY_STORE") for name in INSTALLED_APPS}  # type: ignore[misc]


def routers() -> list["APIRouter"]:
    return [_load(name, "routes", "router") for name in INSTALLED_APPS]  # type: ignore[misc]


def import_models() -> None:
    """Alembic / テスト用。全アプリの models を import して metadata に登録する。"""
    for name in INSTALLED_APPS:
        importlib.import_module(f"app.apps.{name}.models")
