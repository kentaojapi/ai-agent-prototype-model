"""汎用ツール: PDF / docx からのテキスト抽出（worker_extract / キュー extract）。

Activity の戻り値は参照（document_id）と文字数だけ。本文は documents テーブルに保存し、
必要な分だけ read_document で取り出す（claim-check 方式）。
"""

import asyncio
import io
import uuid
from pathlib import Path

from temporalio import activity
from temporalio.exceptions import ApplicationError

from app.constants import EXTRACT_TEXT_ACTIVITY, READ_DOCUMENT_ACTIVITY
from app.platform.db import session_scope
from app.platform.models import Document
from app.platform.schemas import ExtractTextResult, ReadDocumentResult
from app.platform.storage import FileStorage, get_storage


class TextExtractor:
    """ファイル種別ごとの抽出処理。ページ／段落ごとにハートビートを送り、キャンセルに即応する。"""

    HEARTBEAT_EVERY_PARAGRAPHS = 50
    SUPPORTED_SUFFIXES = (".pdf", ".docx")

    def __init__(self, storage: FileStorage) -> None:
        self.storage = storage

    async def extract(self, file_id: str) -> ExtractTextResult:
        document_id = _parse_uuid(file_id)
        async with session_scope() as db:
            doc = await db.get(Document, document_id)
            if doc is None:
                raise ApplicationError(f"file not found: {file_id}", non_retryable=True)
            if doc.extracted_text is not None:
                return ExtractTextResult(document_id=str(doc.id), char_count=doc.char_count or 0)
            file_path, file_name = doc.file_path, doc.file_name

        data = await self.storage.open_bytes(file_path)
        match Path(file_name).suffix.lower():
            case ".pdf":
                text = await self._extract_pdf(data)
            case ".docx":
                text = await self._extract_docx(data)
            case other:
                raise ApplicationError(f"unsupported file type: {other}", non_retryable=True)

        async with session_scope() as db:
            doc = await db.get(Document, document_id)
            assert doc is not None
            doc.extracted_text = text
            doc.char_count = len(text)
        return ExtractTextResult(document_id=str(document_id), char_count=len(text))

    async def _extract_pdf(self, data: bytes) -> str:
        from pypdf import PdfReader

        reader = await asyncio.to_thread(PdfReader, io.BytesIO(data))
        pages: list[str] = []
        total = len(reader.pages)
        for index, page in enumerate(reader.pages):
            # CPU バウンドな抽出はスレッドへ。await のたびにキャンセルが届く。
            pages.append(await asyncio.to_thread(page.extract_text) or "")
            activity.heartbeat({"page": index + 1, "total": total})
        return "\n\n".join(pages).strip()

    async def _extract_docx(self, data: bytes) -> str:
        from docx import Document as DocxDocument

        docx = await asyncio.to_thread(DocxDocument, io.BytesIO(data))
        lines: list[str] = []
        for index, paragraph in enumerate(docx.paragraphs):
            if paragraph.text.strip():
                lines.append(paragraph.text)
            if index % self.HEARTBEAT_EVERY_PARAGRAPHS == 0:
                activity.heartbeat({"paragraph": index})
                await asyncio.sleep(0)
        for table in docx.tables:
            for row in table.rows:
                lines.append(" | ".join(cell.text.strip() for cell in row.cells))
            activity.heartbeat({"table": True})
            await asyncio.sleep(0)
        return "\n".join(lines).strip()


class DocumentReader:
    """抽出済み本文を範囲指定で返す。巨大な本文を一度にペイロードへ載せないため上限を設ける。"""

    MAX_CHARS_LIMIT = 20_000

    async def read(self, document_id: str, offset: int, max_chars: int) -> ReadDocumentResult:
        doc_uuid = _parse_uuid(document_id)
        offset = max(offset, 0)
        max_chars = min(max(max_chars, 1), self.MAX_CHARS_LIMIT)
        async with session_scope() as db:
            doc = await db.get(Document, doc_uuid)
            if doc is None:
                raise ApplicationError(f"document not found: {document_id}", non_retryable=True)
            if doc.extracted_text is None:
                raise ApplicationError("text has not been extracted yet; call extract_text first", non_retryable=True)
            full = doc.extracted_text
            chunk = full[offset : offset + max_chars]
            return ReadDocumentResult(
                document_id=document_id,
                file_name=doc.file_name,
                offset=offset,
                text=chunk,
                char_count=len(full),
                has_more=offset + len(chunk) < len(full),
            )


def _parse_uuid(value: str) -> uuid.UUID:
    try:
        return uuid.UUID(str(value))
    except ValueError as e:
        raise ApplicationError(f"invalid id: {value!r}", non_retryable=True) from e


# --- Activities（関数のシグネチャと docstring がそのままツール定義になる） ---------------


@activity.defn(name=EXTRACT_TEXT_ACTIVITY)
async def extract_text(file_id: str) -> ExtractTextResult:
    """Extract text from an uploaded PDF or DOCX file and store it as a document.

    Returns only a reference (document_id) and the number of characters. Call
    read_document with the returned document_id to read the actual text.

    Args:
        file_id: The file_id of the uploaded file (shown in the user's message).
    """
    return await TextExtractor(get_storage()).extract(file_id)


@activity.defn(name=READ_DOCUMENT_ACTIVITY)
async def read_document(document_id: str, offset: int = 0, max_chars: int = 8000) -> ReadDocumentResult:
    """Read a range of the extracted text of a document.

    Use offset to page through long documents while has_more is true.

    Args:
        document_id: The document_id returned by extract_text.
        offset: Character offset to start reading from.
        max_chars: Maximum number of characters to return (up to 20000).
    """
    return await DocumentReader().read(document_id, offset, max_chars)
