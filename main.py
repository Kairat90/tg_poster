import uvicorn

from config import get_settings


def main() -> None:
    """Web/API entry for start.bat (browser). Exe uses desktop_main.py instead."""
    settings = get_settings()
    uvicorn.run(
        "web_app:app",
        host=settings.web_host,
        port=settings.web_port,
        reload=False,
    )


if __name__ == "__main__":
    main()
