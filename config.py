import os
import sys
from dataclasses import dataclass
from pathlib import Path


def get_runtime_base_dir() -> Path:
    """Writable app directory: folder with exe (frozen) or project root."""
    if getattr(sys, "frozen", False):
        return Path(sys.executable).resolve().parent
    return Path(__file__).resolve().parent


def get_bundle_dir() -> Path:
    """Read-only resources packed inside the exe (PyInstaller _MEIPASS)."""
    if getattr(sys, "frozen", False) and hasattr(sys, "_MEIPASS"):
        return Path(getattr(sys, "_MEIPASS"))
    return Path(__file__).resolve().parent


def _resolve_resource_dir(name: str, base_dir: Path) -> Path:
    external = base_dir / name
    if external.exists():
        return external
    bundled = get_bundle_dir() / name
    if bundled.exists():
        return bundled
    return external


def resolve_frontend_dist_dir(base_dir: Path) -> Path:
    """Prefer frontend/dist next to exe (easy UI updates); else use packed copy."""
    external = base_dir / "frontend" / "dist"
    if (external / "index.html").exists() and (external / "assets").exists():
        return external
    bundled = get_bundle_dir() / "frontend" / "dist"
    if (bundled / "index.html").exists() and (bundled / "assets").exists():
        return bundled
    return external


BASE_DIR = get_runtime_base_dir()
MEDIA_DIR = BASE_DIR / "media"
DB_PATH = BASE_DIR / "database.db"
SESSION_PATH = BASE_DIR / "my_account"
LOG_PATH = BASE_DIR / "app.log"
ENV_PATH = BASE_DIR / ".env"
TEMPLATES_DIR = _resolve_resource_dir("templates", BASE_DIR)
STATIC_DIR = _resolve_resource_dir("static", BASE_DIR)
UPLOAD_TMP_DIR = BASE_DIR / "_uploads"
FRONTEND_DIST_DIR = resolve_frontend_dist_dir(BASE_DIR)


def load_env_file(path: Path) -> None:
    if not path.exists():
        return

    for line in path.read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or "=" not in stripped:
            continue

        key, value = stripped.split("=", maxsplit=1)
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        if key and key not in os.environ:
            os.environ[key] = value


@dataclass(frozen=True)
class Settings:
    api_id: int | None
    api_hash: str
    phone: str
    password: str
    web_host: str
    web_port: int
    embedded_worker_enabled: bool
    base_dir: Path = BASE_DIR
    media_dir: Path = MEDIA_DIR
    db_path: Path = DB_PATH
    session_path: Path = SESSION_PATH
    log_path: Path = LOG_PATH
    templates_dir: Path = TEMPLATES_DIR
    static_dir: Path = STATIC_DIR
    upload_tmp_dir: Path = UPLOAD_TMP_DIR
    frontend_dist_dir: Path = FRONTEND_DIST_DIR

    @property
    def telegram_ready(self) -> bool:
        return bool(self.api_id and self.api_hash)


def get_settings() -> Settings:
    load_env_file(ENV_PATH)

    base_dir = get_runtime_base_dir()
    api_id_raw = os.getenv("TG_API_ID", "").strip()
    api_id = int(api_id_raw) if api_id_raw.isdigit() else None
    web_port_raw = os.getenv("WEB_PORT", "8000").strip()
    web_port = int(web_port_raw) if web_port_raw.isdigit() else 8000

    embedded_worker_raw = os.getenv("EMBEDDED_WORKER_ENABLED", "").strip().lower()
    if embedded_worker_raw == "":
        # Exe runs alone by default; source launch still uses separate worker.
        embedded_worker_enabled = bool(getattr(sys, "frozen", False))
    else:
        embedded_worker_enabled = embedded_worker_raw in {"1", "true", "yes", "on"}

    return Settings(
        api_id=api_id,
        api_hash=os.getenv("TG_API_HASH", "").strip(),
        phone=os.getenv("TG_PHONE", "").strip(),
        password=os.getenv("TG_PASSWORD", "").strip(),
        web_host=os.getenv("WEB_HOST", "127.0.0.1").strip() or "127.0.0.1",
        web_port=web_port,
        embedded_worker_enabled=embedded_worker_enabled,
        base_dir=base_dir,
        media_dir=base_dir / "media",
        db_path=base_dir / "database.db",
        session_path=base_dir / "my_account",
        log_path=base_dir / "app.log",
        templates_dir=_resolve_resource_dir("templates", base_dir),
        static_dir=_resolve_resource_dir("static", base_dir),
        upload_tmp_dir=base_dir / "_uploads",
        frontend_dist_dir=resolve_frontend_dist_dir(base_dir),
    )
