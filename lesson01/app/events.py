"""① 定义 RunEvent —— Harness 事件协议（课件第 14 页）

先分清三层，别混着用（课件第 9 页）：
    网络字节 Chunk  →  SSE 帧  →  RunEvent（业务事件）
本文件只管最里层：业务事件的类型和字段。

三类事件（课件第 7 页）：
    DATA     text.delta                  展示模型输出
    PROCESS  tool.started / tool.completed  暴露 Loop 进度
    CONTROL  run.started / run.completed / run.failed / run.cancelled
                                         唯一终态，完成与取消竞态的最终裁判

5 项关键设计：
    schema_version  协议演化护栏，旧客户端遇到未知 type 不崩溃
    run_id + seq    Run 内事件位置键，排序 / 去重 / 重放 / Last-Event-ID 全靠它
    created_at      客户端可重排、可算端到端延迟
    EventType Literal  拼错类型在写代码时就报错
    data dict       schema 可演化字段，加字段不破坏旧客户端
"""

from datetime import datetime, timezone
from typing import Any, Literal

from pydantic import BaseModel, Field

# 8 种事件类型：4 个过程 + 4 个控制（其中 3 个是终态）
EventType = Literal[
    "run.started",
    "text.delta",
    "tool.started",
    "tool.completed",
    "run.retrying",
    "run.completed",
    "run.failed",
    "run.cancelled",
]

# 终态事件：一个 Run 有且只有一个（课件第 7 页「唯一终态」）
TERMINAL_EVENTS = {"run.completed", "run.failed", "run.cancelled"}


class RunEvent(BaseModel):
    """一次 Agent Run 里的一条事实事件。"""

    schema_version: Literal["1"] = "1"
    run_id: str
    seq: int = Field(ge=0)  # Run 内单调递增，由 Run Store 分配
    type: EventType
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    data: dict[str, Any] = Field(default_factory=dict)
