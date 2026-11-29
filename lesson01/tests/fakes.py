"""假模型集合：不联网、不花钱、毫秒级跑完。

这是第 3 步抽象 StreamingModel 的直接收益：
    只要长着 stream() 方法，就是"模型"，不需要继承、不需要注册。
所以这些类不 import models.py 的 Protocol，也能被 Loop 正常使用。
"""

import asyncio

from app.models import (
    MODEL_ERROR,
    MODEL_FINISHED,
    MODEL_USAGE,
    TEXT_DELTA,
    TOOL_CALLS,
    ModelStreamEvent,
)


class EchoModel:
    """纯文本模型：一个字一个字吐完就结束。"""

    def __init__(self, text: str = "你好世界"):
        self.text = text

    async def stream(self, messages, tools=None):
        for ch in self.text:
            yield ModelStreamEvent(TEXT_DELTA, {"delta": ch})
        yield ModelStreamEvent(MODEL_FINISHED, {"finish_reason": "stop"})
        yield ModelStreamEvent(MODEL_USAGE, {"usage": {"total_tokens": 7}})


class ToolModel:
    """第一轮要工具，第二轮给结论。"""

    def __init__(self):
        self.calls = 0

    async def stream(self, messages, tools=None):
        self.calls += 1
        if self.calls == 1:
            yield ModelStreamEvent(TOOL_CALLS, {"calls": [
                {"id": "call_1", "name": "list_dir", "arguments": '{"path": "app"}'}
            ]})
            yield ModelStreamEvent(MODEL_FINISHED, {"finish_reason": "tool_calls"})
            return
        yield ModelStreamEvent(TEXT_DELTA, {"delta": "看完了"})
        yield ModelStreamEvent(MODEL_FINISHED, {"finish_reason": "stop"})


class AlwaysToolModel:
    """永远要工具：用来触发 MAX_STEPS 保护。"""

    async def stream(self, messages, tools=None):
        yield ModelStreamEvent(TOOL_CALLS, {"calls": [
            {"id": "call_x", "name": "loop_forever", "arguments": "{}"}
        ]})
        yield ModelStreamEvent(MODEL_FINISHED, {"finish_reason": "tool_calls"})


class FlakyModel:
    """第一次先报可重试错误（一个字都没吐），第二次成功。"""

    def __init__(self):
        self.calls = 0

    async def stream(self, messages, tools=None):
        self.calls += 1
        if self.calls == 1:
            yield ModelStreamEvent(MODEL_ERROR, {
                "code": "RateLimitError", "retryable": True, "message": "限流了",
            })
            return
        yield ModelStreamEvent(TEXT_DELTA, {"delta": "第二次成功"})
        yield ModelStreamEvent(MODEL_FINISHED, {"finish_reason": "stop"})


class TextThenErrorModel:
    """已经吐了字之后才报错：不允许重试。"""

    async def stream(self, messages, tools=None):
        yield ModelStreamEvent(TEXT_DELTA, {"delta": "说到一半"})
        yield ModelStreamEvent(MODEL_ERROR, {
            "code": "APIConnectionError", "retryable": True, "message": "断网",
        })


class HardFailModel:
    """不可重试的错误（比如参数错）。"""

    async def stream(self, messages, tools=None):
        yield ModelStreamEvent(MODEL_ERROR, {
            "code": "HTTP_400", "retryable": False, "message": "Bad Request",
        })


class ExplodingModel:
    """Adapter 之外的意外：直接抛异常。"""

    async def stream(self, messages, tools=None):
        raise ValueError("模型实现炸了")
        yield  # pragma: no cover —— 让函数成为 async generator


class SlowModel:
    """吐字很慢：用来测取消。"""

    def __init__(self, chunks: int = 30, delay: float = 0.02):
        self.chunks = chunks
        self.delay = delay

    async def stream(self, messages, tools=None):
        for i in range(self.chunks):
            await asyncio.sleep(self.delay)
            yield ModelStreamEvent(TEXT_DELTA, {"delta": f"{i},"})
        yield ModelStreamEvent(MODEL_FINISHED, {"finish_reason": "stop"})
