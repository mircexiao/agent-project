"""④ 接入模型 Adapter —— DeepSeek 翻译官上岗（课件第 16/17 页）

职责一句话：把 DeepSeek 自家格式的流，翻译成 models.py 契约里那 5 种事件盒子。
Loop 在下游等着收盒子，它不知道也不想知道这底下是 DeepSeek。

四个必须消化的坑（课件第 17 页「边界情况处理」）：
    ① 有些 chunk 没有 choices（比如最后那个只带 usage 的统计 chunk）
       → 直接跳过，不能 choices[0] 炸 IndexError
    ② delta.content 可能是 None 或空串
       → 判真再吐，不能把 None 当成"模型说了一个字"
    ③ 文本结束 ≠ 任务结束
       → finish_reason=="tool_calls" 表示模型要调工具，Loop 得接着跑，
         所以 finished 事件必须把 finish_reason 原样带出去
    ④ token 用量在流的最后一个 chunk 单独出现
       → 捕获后包成 model.usage 事件

错误处理（课件第 12 页「错误转化为内部事件」）：
    API 层的错（限流/超时/断网/5xx）不往外抛异常，
    而是翻译成 MODEL_ERROR 事件，带上 retryable 字段——
    重试的决策权在 Loop（第 6 步的 run.retrying），Adapter 只汇报事实。
    但 SDK 的 max_retries 必须设 0：SDK 自己偷偷重试会打乱 Harness 的节奏。

tool.calls 为什么攒到最后一次性吐（第 3 步说过的原因）：
    厂商流里工具参数是一小片一小片到的（一段 JSON 分 N 个 chunk），
    Loop 真正执行工具需要完整 JSON。碎片直播参数意义不大，
    所以 Adapter 在内部把碎片拼齐，流结束时给下游一份完整清单。
"""

import json
from collections.abc import AsyncIterator
from typing import Any

from openai import (
    APITimeoutError,
    APIConnectionError,
    APIStatusError,
    AsyncOpenAI,
    RateLimitError,
)

from app.config import API_KEY, BASE_URL, MODEL
from app.models import (
    MODEL_ERROR,
    MODEL_FINISHED,
    MODEL_USAGE,
    TEXT_DELTA,
    TOOL_CALLS,
    ModelStreamEvent,
)

# 这些错误值得再试一次：限流/超时/断网/服务端 5xx（课件第 35 页 R-02）
_RETRYABLE = (RateLimitError, APITimeoutError, APIConnectionError)


class DeepSeekAdapter:
    """实现 StreamingModel 契约：进 messages/tools，出 5 种事件盒子。"""

    def __init__(
        self,
        api_key: str | None = None,
        base_url: str | None = None,
        model: str | None = None,
        timeout: float = 120.0,
    ) -> None:
        self._client = AsyncOpenAI(
            api_key=api_key or API_KEY,
            base_url=base_url or BASE_URL,
            timeout=timeout,
            max_retries=0,  # 重试决策归 Harness，SDK 别自作主张
        )
        self._model = model or MODEL

    async def stream(
        self,
        messages: list[dict[str, Any]],
        tools: list[dict[str, Any]] | None = None,
    ) -> AsyncIterator[ModelStreamEvent]:
        kwargs: dict[str, Any] = {
            "model": self._model,
            "messages": messages,
            "stream": True,
            "stream_options": {"include_usage": True},
        }
        if tools:
            kwargs["tools"] = tools  # 把工具说明书递给模型过目

        # ---------- 建连阶段 ----------
        try:
            response = await self._client.chat.completions.create(**kwargs)
        except _RETRYABLE as exc:
            yield ModelStreamEvent(MODEL_ERROR, {
                "code": type(exc).__name__, "retryable": True, "message": str(exc)[:300],
            })
            return
        except APIStatusError as exc:
            yield ModelStreamEvent(MODEL_ERROR, {
                "code": f"HTTP_{exc.status_code}",
                "retryable": exc.status_code >= 500,
                "message": str(exc)[:300],
            })
            return

        # ---------- 读流阶段 ----------
        tool_acc: dict[int, dict[str, str]] = {}  # index → 攒参数碎片的小盒
        finish_reason: str | None = None
        usage: dict[str, int] | None = None

        try:
            async for chunk in response:
                choice = chunk.choices[0] if chunk.choices else None  # 坑①
                if choice is not None and choice.delta is not None:
                    delta = choice.delta
                    if delta.content:  # 坑②：None/空串不算模型说话
                        yield ModelStreamEvent(TEXT_DELTA, {"delta": delta.content})

                    # 工具调用碎片：按 index 各自攒，不急着吐
                    for tc in (delta.tool_calls or []):
                        acc = tool_acc.setdefault(tc.index, {"id": "", "name": "", "args": ""})
                        if tc.id:
                            acc["id"] = tc.id
                        if tc.function:
                            if tc.function.name:
                                acc["name"] += tc.function.name
                            if tc.function.arguments:
                                acc["args"] += tc.function.arguments

                    if choice.finish_reason:  # 坑③：记下来，最后带给 Loop
                        finish_reason = choice.finish_reason

                if chunk.usage is not None:  # 坑④：最后一个 chunk 才有
                    usage = {
                        "prompt_tokens": chunk.usage.prompt_tokens,
                        "completion_tokens": chunk.usage.completion_tokens,
                        "total_tokens": chunk.usage.total_tokens,
                    }
        except _RETRYABLE as exc:
            yield ModelStreamEvent(MODEL_ERROR, {
                "code": type(exc).__name__, "retryable": True, "message": str(exc)[:300],
            })
            return
        except APIStatusError as exc:
            yield ModelStreamEvent(MODEL_ERROR, {
                "code": f"HTTP_{exc.status_code}",
                "retryable": exc.status_code >= 500,
                "message": str(exc)[:300],
            })
            return

        # ---------- 收尾：把碎片拼齐，按契约吐完 ----------
        if tool_acc:
            calls = []
            for idx in sorted(tool_acc):
                acc = tool_acc[idx]
                calls.append({
                    "id": acc["id"] or f"call_{idx}",
                    "name": acc["name"],
                    "arguments": acc["args"] or "{}",
                })
            yield ModelStreamEvent(TOOL_CALLS, {"calls": calls})

        yield ModelStreamEvent(MODEL_FINISHED, {"finish_reason": finish_reason or "stop"})
        if usage:
            yield ModelStreamEvent(MODEL_USAGE, {"usage": usage})
