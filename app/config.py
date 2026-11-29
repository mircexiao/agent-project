"""极简 .env 加载器。不装 python-dotenv，八行够用。

读取顺序：项目根目录的 .env → 写进 os.environ（已存在的不覆盖）
"""

import os
from pathlib import Path

ENV_PATH = Path(__file__).resolve().parent.parent / ".env"


def load_env() -> None:
    if not ENV_PATH.exists():
        return
    for raw in ENV_PATH.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip())


load_env()

API_KEY = os.environ.get("DEEPSEEK_API_KEY", "")
BASE_URL = os.environ.get("DEEPSEEK_BASE_URL", "https://api.deepseek.com")
MODEL = os.environ.get("DEEPSEEK_MODEL", "deepseek-chat")


def check() -> str | None:
    """返回错误说明，None 表示配置没问题。"""
    if not API_KEY or API_KEY.startswith("sk-在这里"):
        return ".env 里的 DEEPSEEK_API_KEY 还没填"
    return None
