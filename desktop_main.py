"""Desktop entry point for tg_poster.exe — native window only, no browser/uvicorn."""

from __future__ import annotations

import os
import sys
from queue import Queue


def _ensure_stdio() -> None:
    if sys.stdout is None:
        sys.stdout = open(os.devnull, "w", encoding="utf-8")
    if sys.stderr is None:
        sys.stderr = open(os.devnull, "w", encoding="utf-8")


def main() -> None:
    _ensure_stdio()

    from config import get_settings
    from logger_config import configure_logging
    from repository import Repository
    from telegram_service import TelegramService
    from ui import AutoPosterApp

    settings = get_settings()
    settings.media_dir.mkdir(exist_ok=True)
    settings.upload_tmp_dir.mkdir(exist_ok=True)

    repository = Repository(settings.db_path, settings.media_dir)
    repository.init_db()

    log_queue: Queue[str] = Queue()
    logger = configure_logging(settings.log_path, log_queue)
    telegram_service = TelegramService(settings, repository, logger)
    telegram_service.start()

    app = AutoPosterApp(repository, telegram_service, settings, log_queue)
    app.title("TG Poster — окно (не браузер)")

    def on_close() -> None:
        try:
            telegram_service.stop()
        finally:
            app.destroy()

    app.protocol("WM_DELETE_WINDOW", on_close)
    app.mainloop()

    try:
        telegram_service.stop()
    except Exception:
        pass


if __name__ == "__main__":
    main()
