"""Streaming Agent Gateway —— 装配车间（v1.0）

v0.1 那个"一个字一个字往外冒"的 demo 没有删，挪到了 /demo/typing，
留着你随时对比"裸文本流"和"事件流"的差别。

现在的完整流水线：
    事件协议 events.py → SSE 编解码 sse.py → 模型抽象 models.py
    → DeepSeek 翻译官 deepseek.py → Run Store store.py → Agent Loop loop.py
    → 三个 HTTP 接口 api.py → Web/CLI 客户端 clients/

启动：
    cd D:/agent/parctice/lesson01
    D:/Python/python.exe -m uvicorn app.main:app --port 8000

浏览器打开 http://127.0.0.1:8000 ，或者用 CLI：
    D:/Python/python.exe clients/cli.py "看看 app 目录里有什么"

跑之前记得 .env 里填真实的 DEEPSEEK_API_KEY。

注意：整个项目里出现 "DeepSeekAdapter" 的装配点只有 create_app 一处——
想换模型，改那一行就好（第 3/4 步"屏蔽差异"的兑现点）。
"""

import asyncio
import sys
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import FileResponse, HTMLResponse, StreamingResponse

from app import config
from app.api import router
from app.db import Database
from app.deepseek import DeepSeekAdapter
from app.store import RunStore

BASE_DIR = Path(__file__).resolve().parent.parent
WEB_INDEX = BASE_DIR / "clients" / "web" / "index.html"
DEFAULT_DB = BASE_DIR / "gateway.db"


def create_app(db_path: str | None = None) -> FastAPI:
    # 第 10 步：先开库，再做崩溃恢复检查
    db = Database(db_path or DEFAULT_DB)
    db.init()
    stale = db.mark_interrupted()   # 上次没跑完的 Run 统一标 interrupted
    if stale:
        print(f"[恢复] {len(stale)} 个未完成的 Run 被标记为 interrupted", file=sys.stderr)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        yield
        db.close()   # 关库：Windows 下不关会锁住文件，测试删临时目录会 WinError 32

    app = FastAPI(title="Streaming Agent Gateway", version="1.0", lifespan=lifespan)

    # ---- 装配（全项目唯一认识具体实现的地方） ----
    app.state.model = DeepSeekAdapter()   # ← 换模型就改这一行
    app.state.store = RunStore(db=db)     # 从这行起，事件会落库、可重放
    app.state.db = db
    app.state.tasks = {}                  # run_id → asyncio.Task（兜底硬取消用）

    app.include_router(router)

    @app.get("/")
    async def index():
        if WEB_INDEX.exists():
            return FileResponse(WEB_INDEX)
        return HTMLResponse("<h2>Web 客户端还没生成（第 8 步）</h2><p>先用 CLI 或 curl 测试。</p>")

    # ---- 第 0 步的留念：裸文本流，对比用 ----
    @app.get("/demo/typing")
    async def demo_typing():
        async def text_stream():
            for ch in "这就是 v0.1：裸文本流。没有事件、没有编号、断了就丢了。":
                yield ch
                await asyncio.sleep(0.12)

        return StreamingResponse(text_stream(), media_type="text/plain; charset=utf-8")

    error = config.check()
    if error:
        print(f"[警告] {error} —— 能启动，但真发请求时会收到 401。", file=sys.stderr)

    return app


app = create_app()
