"""⑦ 创建 / 订阅 / 取消 —— 三个接口，三种性质（课件第 21 页）

为什么拆成三个而不是一个：
    创建是一次性动作（立刻返回 run_id，任务在后台跑）
    订阅是长连接（SSE，从创建之后一直挂到任务结束）
    取消是一次性动作（递条子，立刻答复收没收到）
    性质不同的东西硬塞进一个接口，就会互相绑死：
    比如"创建时直接把整个人生跑完再返回"——那就退化成黑盒了。

三个接口：
    POST /runs                  → 202 {run_id}      创建，后台跑
    GET  /runs/{id}/events      → SSE 流             订阅（重放 + 实时 + 心跳）
    POST /runs/{id}/cancel      → 202 / 409          取消（CAS 裁决）
    GET  /runs/{id}             → 状态快照           顺手查一下到哪了

订阅接口的两个关键细节（课件第 22 页坑清单）：
    1. 先 subscribe 再 replay，然后靠 seq 去重——
       顺序反了会漏掉"重放期间新产生的事件"
    2. 空闲 15 秒发一次心跳，否则代理/负载均衡会掐掉空闲连接
    3. 客户端断开 ≠ 取消任务：generator 被 GC/finally 时只退订，不动任务
"""

import asyncio
from typing import Any

from fastapi import APIRouter, Header, HTTPException, Request
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, Field

from app.events import RunEvent
from app.loop import execute_run
from app.sse import encode_heartbeat, encode_retry, encode_sse
from app.store import TERMINAL_STATUS, RunStore
from app.tools import TOOLS, call_tool

router = APIRouter()

HEARTBEAT_SECONDS = 15


class CreateRunRequest(BaseModel):
    input: str = Field(min_length=1, max_length=8000, description="用户输入")
    thread_id: str | None = Field(default=None, description="同一会话传同一个 id，可续上下文")


# ---------- 创建 ----------

@router.post("/runs", status_code=202)
async def create_run(body: CreateRunRequest, request: Request) -> dict[str, Any]:
    store: RunStore = request.app.state.store
    model = request.app.state.model

    run = store.create(body.thread_id or "", body.input)

    # 同一 thread 的历史（第 10 步从 checkpoint 读；现在 db 是 None，历史为空）
    history: list[dict[str, Any]] = []
    db = getattr(request.app.state, "db", None)
    if db is not None:
        history = db.load_thread_messages(run.thread_id)

    # 关键：create_task 把 Loop 丢后台，接口立刻返回（不等 30 秒）
    task = asyncio.create_task(
        execute_run(run, model, store, TOOLS, call_tool, history=history)
    )
    request.app.state.tasks[run.run_id] = task

    return {"run_id": run.run_id, "status": run.status, "thread_id": run.thread_id}


# ---------- 状态快照 ----------

@router.get("/runs/{run_id}")
async def get_run(run_id: str, request: Request) -> dict[str, Any]:
    store: RunStore = request.app.state.store
    run = store.get(run_id)
    if run is not None:
        return {
            "run_id": run.run_id,
            "thread_id": run.thread_id,
            "status": run.status,
            "event_count": len(run.events),
            "last_seq": run.events[-1].seq if run.events else -1,
        }

    # 内存里没有（比如服务重启过）：去库里查，历史 Run 照样能查状态
    db = getattr(request.app.state, "db", None)
    row = db.get_run(run_id) if db is not None else None
    if row is None:
        raise HTTPException(status_code=404, detail="run 不存在")
    return {
        "run_id": row["run_id"],
        "thread_id": row["thread_id"],
        "status": row["status"],
        "event_count": row["event_count"],
        "last_seq": row["last_seq"] if row["last_seq"] is not None else -1,
    }


# ---------- 取消 ----------

@router.post("/runs/{run_id}/cancel")
async def cancel_run(run_id: str, request: Request):
    store: RunStore = request.app.state.store
    run = store.get(run_id)
    if run is None:
        raise HTTPException(status_code=404, detail="run 不存在")

    if store.request_cancel(run):
        return JSONResponse(status_code=202, content={"cancelled": True, "status": run.status})

    # 来晚了：唯一终态已经写了，拒绝并说明现状（课件第 31 页）
    return JSONResponse(
        status_code=409,
        content={"cancelled": False, "status": run.status, "detail": "任务已结束，无法取消"},
    )


# ---------- 订阅（SSE） ----------

@router.get("/runs/{run_id}/events")
async def subscribe_events(
    run_id: str,
    request: Request,
    last_event_id: str | None = Header(default=None, alias="Last-Event-ID"),
):
    store: RunStore = request.app.state.store
    run = store.get(run_id)

    # 内存里没有、库里也没有：纯 404，别开一条空流
    if run is None and not store.replay_after(run_id, -1):
        raise HTTPException(status_code=404, detail="run 不存在")

    # 断线重连时浏览器自动带上 Last-Event-ID（我们发的 id 就是 seq）
    last_seq = -1
    if last_event_id:
        try:
            last_seq = int(last_event_id)
        except ValueError:
            last_seq = -1

    def sse(event: RunEvent) -> bytes:
        return encode_sse(event)

    async def event_stream():
        # 开播先给个重连建议
        yield encode_retry(5000)

        queue: asyncio.Queue | None = None
        if run is not None:
            # ① 先订阅，再重放：这样"重放期间产生的新事件"会落在 queue 里，不会漏
            queue = store.subscribe(run)

        sent = last_seq
        try:
            # ② 重放历史（本次订阅之前的、以及重连时缺的）
            for event in store.replay_after(run_id, last_seq):
                if event.seq <= sent:
                    continue
                yield sse(event)
                sent = event.seq

            if run is None:
                return  # 历史 Run（重启后内存没了）：只重放，不直播

            # ③ 直播：收件箱有新事件就推，空闲就发心跳
            while True:
                if run.status in TERMINAL_STATUS and queue.empty():
                    break  # 终态事件已经推完，收工关连接
                try:
                    event = await asyncio.wait_for(queue.get(), timeout=HEARTBEAT_SECONDS)
                except asyncio.TimeoutError:
                    yield encode_heartbeat()
                    continue
                if event.seq <= sent:
                    continue  # 去重：重放和直播可能给到同一条
                yield sse(event)
                sent = event.seq
        finally:
            # 客户端断开只会走到这里：**只退订，不取消任务**（课件第 28 页）
            if run is not None and queue is not None:
                store.unsubscribe(run, queue)

    return StreamingResponse(
        event_stream(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",  # 别让 Nginx 攒字节（课件第 25 页坑 06）
        },
    )
