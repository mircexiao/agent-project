"""③ 抽象 StreamingModel —— 供应商协议停在 Adapter 层（课件第 12/18 页）

为什么要这一层（课件第 12 页「为什么需要抽象」）：
    DeepSeek 的流是 OpenAI 格式，Gemini 是另一种格式，明天来个 Qwen 又是一种。
    如果 Agent Loop 直接面对厂商 SDK，换模型 = 重写 Loop = 全链路测试重跑。
    加一层后：下游（Loop）只认识 5 种内部事件，供应商怎么变都翻译成这 5 种。
    这就是课件说的「供应商协议停在 Adapter 层，不许往下游漏」。

ModelStreamEvent —— 翻译官产出的事件（比 RunEvent 更底层，注意区分）：
    text.delta      模型吐出一段字
    tool.calls      模型决定调用工具（stream 结束时汇总给出完整清单）
    model.finished  本轮流式结束，带 finish_reason（stop / tool_calls）
    model.usage     token 用量
    model.error     出错。注意：错误也是事件，不是异常（下面解释）

⚠️ 和 RunEvent 的区别（两个 delta 别搞混）：
    ModelStreamEvent.text.delta  模型层的，没有 run_id、没有 seq，不值得落库
    RunEvent.text.delta          Harness 层的，带了身份和编号，是事实，要进事件流
    Loop 的职责之一就是「把左边翻译成右边」。

错误为什么是事件而不是异常（课件第 12 页「错误转化为内部事件」）：
    异常是 Python 的控制流，一抛出去就丢信息、难恢复；
    事件是数据，带结构化字段（code / retryable / message），
    Loop 拿到后能做决策：能不能重试？要不要给用户发 run.failed？
    只有 Adapter 内部处理不了的意外，才允许以异常形式炸出去。

StreamingModel 为什么用 Protocol 而不是 ABC 继承：
    Protocol 是「结构化类型」：只要你的类长着 stream() 这个方法，就算实现了它，
    不需要显式继承。好处是测试里的假模型（tests/fakes.py）不用 import 这里、
    不用挂继承链，长什么样都算数——第 9 步的异常测试全靠这个自由。
"""

from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from typing import Any, Protocol, runtime_checkable

# 模型层事件类型：用简单字符串常量，5 种，避免过度设计
TEXT_DELTA = "text.delta"
TOOL_CALLS = "tool.calls"
MODEL_FINISHED = "model.finished"
MODEL_USAGE = "model.usage"
MODEL_ERROR = "model.error"


@dataclass(frozen=True)
class ModelStreamEvent:
    """模型流出的一条内部事件。frozen：事件产生后不许改，改了就是 bug。"""

    type: str  # 上面 5 个常量之一
    data: dict[str, Any] = field(default_factory=dict)


@runtime_checkable
class StreamingModel(Protocol):
    """任何能「按流式产出模型事件」的东西，都是一个 StreamingModel。

    messages 用 OpenAI 格式（[{"role":..., "content":...}]），
    因为这是行业事实标准，翻译成本最低。
    """

    def stream(
        self,
        messages: list[dict[str, Any]],
        tools: list[dict[str, Any]] | None = None,
    ) -> AsyncIterator[ModelStreamEvent]:
        """发起一次流式对话，逐条产出 ModelStreamEvent。

        约定：
        - 一次 stream = 一次模型推理（一轮），多轮是 Loop 的事
        - 错误优先产出 MODEL_ERROR 事件；只有意外异常才直接抛
        - 正常收尾必须产出 MODEL_FINISHED，让调用方能区分「说完」和「要调工具」
        """
        ...
