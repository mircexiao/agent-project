"""⑤ 实现 Run Store —— 记账 + 排号 + 裁判 + 广播（课件第 19/31 页）

它是服务器里唯一有权改 Run 状态的地方，四个职责：
    记账：所有 Run 存在一张表里，按 run_id 能查到
    排号：每条事件进事件流前，由它发 seq（第 4 站）
    裁判：状态机唯一入口，running → 终态只能发生一次（取消竞态的解法）
    广播：有新事件就塞进每个订阅者的收件箱（第 7 步的 SSE 连接在等它喂）

状态机（课件第 31 页，照抄）：
    created ──▶ running ──▶ completed
                  │  ▲
                  │  └── (取消被拒：已终态)
                  ▼
              cancelling ──▶ cancelled

    两个要点：
    1. 终态一旦写上，谁也不能再改（set_status 第二行就是守卫）
    2. request_cancel 用「检查+改」一口价完成（CAS），中间不留缝隙——
       两条执行流同时抢，只有一条能成功，这是竞态的原子解

seq 为什么从 0 开始连续递增：客户端用 seq 去重（收到 seq=17 后又收到 17 就丢弃），
连续递增让「缺号」立刻暴露问题——日志里看到 15 直接跳 18，就是丢事件了。

text.delta 为什么批量落库（课件第 22 页坑 03）：
    一次 Run 可能几百个 delta，一条一条写库会让数据库抖成筛子。
    攒够 20 条或遇到非 delta 事件时统一冲一批。
    delta 丢了不致命（只是打字机少几个字），run.completed 这种事实绝不能丢。
"""

import asyncio
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from app.events import TERMINAL_EVENTS, RunEvent

# ---------- 状态常量（拼错了运行才发现的字符串，集中定义一次） ----------
CREATED = "created"
RUNNING = "running"
CANCELLING = "cancelling"
COMPLETED = "completed"
FAILED = "failed"
CANCELLED = "cancelled"

TERMINAL_STATUS = {COMPLETED, FAILED, CANCELLED}


@dataclass
class Run:
    """一次 Agent Run 在内存里的全部状态。"""

    run_id: str
    thread_id: str
    input: str
    status: str = CREATED
    events: list[RunEvent] = field(default_factory=list)
    cancel_event: asyncio.Event = field(default_factory=asyncio.Event)
    subscribers: list[asyncio.Queue] = field(default_factory=list)
    created_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


class RunStore:
    def __init__(self, db: Any = None) -> None:
        self._runs: dict[str, Run] = {}
        self._db = db  # 第 10 步接入的 SQLite；现在是 None，纯内存也能跑
        self._pending: dict[str, list[RunEvent]] = {}  # 待批量落库的 delta

    # ---------- 记账 ----------

    def create(self, thread_id: str, input_text: str) -> Run:
        run = Run(
            run_id=f"run_{uuid.uuid4().hex[:12]}",
            thread_id=thread_id or f"thread_{uuid.uuid4().hex[:8]}",
            input=input_text,
        )
        self._runs[run.run_id] = run
        if self._db:
            self._db.save_run(run)
        return run

    def get(self, run_id: str) -> Run | None:
        return self._runs.get(run_id)

    # ---------- 排号 + 广播 + 落库 ----------

    def publish(self, run: Run, type_: str, data: dict[str, Any] | None = None) -> RunEvent:
        """把一条事件登记成事实：排号 → 广播 → 落库。Loop 只调这一个方法。"""
        if type_ in TERMINAL_EVENTS and any(e.type in TERMINAL_EVENTS for e in run.events):
            # 唯一终态的红线：真走到这里说明状态机有 bug，必须炸出来让人看见
            raise RuntimeError(f"run {run.run_id} 已经有终态事件，不能再发 {type_}")

        event = RunEvent(
            run_id=run.run_id,
            seq=len(run.events),  # 0,1,2,... 连续递增，客户端靠它去重
            type=type_,
            data=data or {},
        )
        run.events.append(event)

        # 广播：所有订阅者的收件箱各塞一份（第 7 步的 SSE 生成器在等这个）
        for queue in run.subscribers:
            queue.put_nowait(event)

        # 落库：delta 攒批，其余立刻写
        if self._db:
            if type_ == "text.delta":
                pending = self._pending.setdefault(run.run_id, [])
                pending.append(event)
                if len(pending) >= 20:
                    self._flush(run.run_id)
            else:
                self._flush(run.run_id)
                self._db.save_events(run.run_id, [event])

        return event

    def _flush(self, run_id: str) -> None:
        pending = self._pending.pop(run_id, [])
        if pending and self._db:
            self._db.save_events(run_id, pending)

    def flush(self, run_id: str) -> None:
        """收尾/取消时手动冲一次，保证库里不留半截。"""
        self._flush(run_id)

    # ---------- 裁判：状态机唯一入口 ----------

    def set_status(self, run: Run, status: str) -> bool:
        """改状态。返回 False 表示被拒（已终态，不许再改）。"""
        if run.status in TERMINAL_STATUS:
            return False  # 唯一终态守卫
        run.status = status
        if self._db:
            self._db.set_status(run.run_id, status)
        return True

    def request_cancel(self, run: Run) -> bool:
        """请求取消。CAS：检查+改 一步完成，只有第一个请求能赢（课件第 31 页）。

        返回 True  = 你赢了，把状态从 running 改成了 cancelling
        返回 False = 来晚了，任务已经结束（或正在取消中）
        """
        if run.status in (CREATED, RUNNING):
            run.status = CANCELLING
            if self._db:
                self._db.set_status(run.run_id, CANCELLING)
            run.cancel_event.set()  # 立旗：Loop 在每个事件间隙检查它
            return True
        return False

    # ---------- 订阅 / 重放 ----------

    def subscribe(self, run: Run) -> asyncio.Queue:
        queue: asyncio.Queue = asyncio.Queue()
        run.subscribers.append(queue)
        return queue

    def unsubscribe(self, run: Run, queue: asyncio.Queue) -> None:
        if queue in run.subscribers:
            run.subscribers.remove(queue)

    def replay_after(self, run_id: str, last_seq: int) -> list[RunEvent]:
        """断线重连补发：给 seq > last_seq 的所有事件（第 7 步 Last-Event-ID 用）。"""
        run = self._runs.get(run_id)
        if run is not None:
            return [e for e in run.events if e.seq > last_seq]
        if self._db:
            return self._db.load_events(run_id, after_seq=last_seq)
        return []

    # ---------- checkpoint（第 10 步的伏笔，现在先留口子） ----------

    def save_checkpoint(self, run: Run, step: int, messages: list[dict[str, Any]]) -> None:
        if self._db:
            self._db.save_checkpoint(run, step, messages)
