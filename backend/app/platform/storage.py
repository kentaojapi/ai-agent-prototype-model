"""アップロードファイルのストレージ層。

現状はローカルディスク（UPLOAD_DIR）。S3 に差し替える場合はこのクラスと同じ
インターフェース（save / open_bytes / delete）を持つ実装を用意し、get_storage() を差し替える。
DB の documents.file_path には「ストレージキー」（相対パス）を保存する。
"""

import asyncio
import uuid
from pathlib import Path
from typing import Protocol

from app.config import get_settings


class FileStorage(Protocol):
    async def save(self, data: bytes, original_name: str) -> str: ...

    async def open_bytes(self, key: str) -> bytes: ...

    async def delete(self, key: str) -> None: ...


class LocalFileStorage:
    def __init__(self, root: Path) -> None:
        self.root = root

    def _path(self, key: str) -> Path:
        path = (self.root / key).resolve()
        if not path.is_relative_to(self.root.resolve()):
            raise ValueError(f"invalid storage key: {key!r}")
        return path

    async def save(self, data: bytes, original_name: str) -> str:
        suffix = Path(original_name).suffix.lower()
        key = f"{uuid.uuid4().hex}{suffix}"
        path = self._path(key)
        path.parent.mkdir(parents=True, exist_ok=True)
        await asyncio.to_thread(path.write_bytes, data)
        return key

    async def open_bytes(self, key: str) -> bytes:
        return await asyncio.to_thread(self._path(key).read_bytes)

    async def delete(self, key: str) -> None:
        await asyncio.to_thread(self._path(key).unlink, True)


def get_storage() -> FileStorage:
    return LocalFileStorage(get_settings().upload_dir)
