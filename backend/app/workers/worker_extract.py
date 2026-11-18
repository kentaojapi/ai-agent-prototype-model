"""worker_extract（キュー extract）: PDF / docx のテキスト抽出 Activity 専用ワーカー。"""

from app.constants import EXTRACT_TASK_QUEUE
from app.platform.capabilities.extract import extract_text, read_document
from app.workers.common import WorkerRunner


def main() -> None:
    WorkerRunner(EXTRACT_TASK_QUEUE, activities=[extract_text, read_document]).main()


if __name__ == "__main__":
    main()
