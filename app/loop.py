"""⑥ 实现 Agent Loop —— 生产事实，不懂 HTTP（课件第 20/41 页）

三个边界（课件第 20 页），Loop 只在这三处产生事件：
    ① 模型边界：text.delta / tool.started / run.retrying
    ② 工具边界：tool.completed
    ③ 收尾边界：run.completed / run.failed / run.cancelled（唯一终态）

循环本体（伪代码）：
    for 每一步:
        调模型流 → 收到字就 publish，收到工具清单就执行
        要调工具 → 执行完把结果塞回 messages → 继续下一步
        不要工具 → 模型说完了 → run.completed → 收工

取消怎么工作（课件第 31 页）：
    Loop 在每个事件间隙检查 run.cancel_event（不阻塞）。
    看到旗 → 立刻发 run.cancelled → 收工。
    注意「检查」是只读的，改状态还是要过 RunStore 的 set_status。

重试怎么工作（课件第 35 页 R-02）：
    只在「还没发出任何业务事件」时重试——否则用户已经看到半截字，
    重试会让他看到重复内容。所以判断条件是 not text（本步一个字都没吐过）。
    重试次数上限 2，用尽就走 run.failed，不无限重试。

步数上限：
    模型可能一直要工具（读文件→再读→再读…），必须有硬闸。

checkpoint（第 10 步伏笔）：
    每完成一步就把 messages 存一次，Worker 崩了能从这里接着跑。
"""

import asyncio
import json
from dataclasses import dataclass, field
from typing import Any, Callable

from app.events import TERMINAL_EVENTS
from app.models import (
    MODEL_ERROR,
    MODEL_FINISHED,
    MODEL_USAGE,
    TEXT_DELTA,
    TOOL_CALLS,
)
from app.store import (
    CANCELLED,
    COMPLETED,
    FAILED,
    RUNNING,
    Run,
    RunStore,
)

MAX_STEPS = 6      # 一次 Run 最多几轮"模型→工具"
MAX_RETRIES = 2    # 单步模型调用最多重试几次


@dataclass
class _StepResult:
    """一步（一轮模型调用）的结果。"""

    text: list[str] = field(default_factory=list)
    tool_calls: list[dict[str, Any]] | None = None
    finish_reason: str | None = None
    usage: dict[str, Any] | None = None
    error: dict[str, Any] | None = None
    cancelled: bool = False


async def execute_run(
    run: Run,
    model: Any,                                  # StreamingModel 契约，具体是谁不知道
    store: RunStore,
    tools: list[dict[str, Any]] | None,
    tool_fn: Callable[[str, dict[str, Any]], str],
    history: list[dict[str, Any]] | None = None,  # 同 thread 的历史消息（第 10 步从 checkpoint 读）
    max_steps: int = MAX_STEPS,
) -> None:
    """跑完一次 Run。这是 asyncio.create_task 丢进后台的那个函数。"""

    store.set_status(run, RUNNING)
    store.publish(run, "run.started", {
        "thread_id": run.thread_id,
        "input": run.input,
    })

    # Loop 的小本本（第 3 步讲过的"失忆的大脑"）：每次调模型都全量背过去
    messages: list[dict[str, Any]] = list(history or []) + [
        {"role": "user", "content": run.input}
    ]
    step = 0

    try:
        for step in range(1, max_steps + 1):
            # ---- 边界检查 1：进新一轮之前先看有没有人喊停 ----
            if run.cancel_event.is_set():
                _finish_cancel(run, store, messages, step, at="before_step")
                return

            result = await _stream_once(run, model, store, messages, tools)

            if result.cancelled:
                _finish_cancel(run, store, messages, step, at="during_model")
                return

            # ---- 重试：只在"一个字都没吐过"时才有资格重试 ----
            attempts = 0
            while (
                result.error is not None
                and result.error.get("retryable")
                and not result.text
                and attempts < MAX_RETRIES
            ):
                attempts += 1
                store.publish(run, "run.retrying", {
                    "attempt": attempts,
                    "code": result.error.get("code"),
                    "stage": "model",
                })
                result = await _stream_once(run, model, store, messages, tools)
                if result.cancelled:
                    _finish_cancel(run, store, messages, step, at="during_retry")
                    return

            # ---- 模型最终还是错了：run.failed ----
            if result.error is not None:
                store.publish(run, "run.failed", {
                    "code": result.error.get("code") or "MODEL_ERROR",
                    "stage": "model",
                    "retryable": False,
                    "hint": result.error.get("message", ""),
                })
                store.set_status(run, FAILED)
                store.flush(run.run_id)
                return

            # ---- 边界 ①：模型要调工具 ----
            if result.tool_calls:
                # 把"模型的决定"记进小本本（不然下一轮它不知道自己说过要调工具）
                messages.append({
                    "role": "assistant",
                    "content": "".join(result.text) or None,
                    "tool_calls": [
                        {
                            "id": call["id"],
                            "type": "function",
                            "function": {
                                "name": call["name"],
                                "arguments": call["arguments"],
                            },
                        }
                        for call in result.tool_calls
                    ],
                })

                # 边界 ②：Loop 替模型跑腿，工具结果也给用户看
                for call in result.tool_calls:
                    store.publish(run, "tool.started", {
                        "call_id": call["id"],
                        "name": call["name"],
                        "args": (call.get("arguments") or "")[:200],
                    })
                    ok, output = _exec_tool(tool_fn, call)
                    store.publish(run, "tool.completed", {
                        "call_id": call["id"],
                        "name": call["name"],
                        "ok": ok,
                        "result": output[:2000],
                    })
                    messages.append({
                        "role": "tool",
                        "tool_call_id": call["id"],
                        "content": output,
                    })

                store.save_checkpoint(run, step, messages)  # 一步一存
                continue  # 带着工具结果再叫醒模型

            # ---- 边界 ③：模型不要工具了 = 说完了 ----
            final_text = "".join(result.text)
            messages.append({"role": "assistant", "content": final_text})
            store.publish(run, "run.completed", {
                "message": final_text,
                "usage": result.usage,
                "steps": step,
            })
            store.set_status(run, COMPLETED)
            store.save_checkpoint(run, step, messages)
            store.flush(run.run_id)
            return

        # 步数用完还没收尾：硬失败，绝不无限循环
        store.publish(run, "run.failed", {
            "code": "MAX_STEPS",
            "stage": "loop",
            "retryable": False,
            "hint": f"超过最大步数 {max_steps}，模型可能陷入工具循环",
        })
        store.set_status(run, FAILED)
        store.flush(run.run_id)

    except asyncio.CancelledError:
        # 强制取消（task.cancel()）：CancelledError 是控制信号，处理完必须继续往上抛
        _finish_cancel(run, store, messages, step, at="forced")
        raise
    except Exception as exc:
        _fail_unless_terminal(run, store, {
            "code": type(exc).__name__,
            "stage": "loop",
            "retryable": False,
            "message": str(exc)[:300],
        })


async def _stream_once(
    run: Run,
    model: Any,
    store: RunStore,
    messages: list[dict[str, Any]],
    tools: list[dict[str, Any]] | None,
) -> _StepResult:
    """跑一轮模型流，把模型事件翻译成 Harness 事件。"""

    result = _StepResult()

    try:
        async for ev in model.stream(messages, tools):
            # 逐事件检查取消：每个字都是一个"可被叫停"的机会
            if run.cancel_event.is_set():
                result.cancelled = True
                return result

            if ev.type == TEXT_DELTA:
                delta = ev.data.get("delta", "")
                if delta:
                    result.text.append(delta)
                    store.publish(run, "text.delta", {"delta": delta})  # 立刻转发，绝不囤

            elif ev.type == TOOL_CALLS:
                result.tool_calls = ev.data.get("calls", [])

            elif ev.type == MODEL_FINISHED:
                result.finish_reason = ev.data.get("finish_reason", "stop")

            elif ev.type == MODEL_USAGE:
                result.usage = ev.data.get("usage")

            elif ev.type == MODEL_ERROR:
                result.error = ev.data

    except asyncio.CancelledError:
        raise  # 控制信号，交给外层统一处理
    except Exception as exc:
        # Adapter 已经尽力把 API 错误转成事件了，能走到这里的都是意外
        result.error = {
            "code": type(exc).__name__,
            "retryable": False,
            "message": str(exc)[:300],
        }

    return result


def _exec_tool(
    tool_fn: Callable[[str, dict[str, Any]], str],
    call: dict[str, Any],
) -> tuple[bool, str]:
    """执行一个工具调用。返回 (成功与否, 输出文本)。异常绝不外抛——工具坏了不能拖垮整个 Run。"""

    name = call.get("name", "")
    try:
        args = json.loads(call.get("arguments") or "{}")
        if not isinstance(args, dict):
            raise ValueError("参数必须是 JSON 对象")
    except (json.JSONDecodeError, ValueError) as exc:
        return False, f"工具参数解析失败：{exc}"

    try:
        output = str(tool_fn(name, args))
    except Exception as exc:
        return False, f"工具执行出错：{type(exc).__name__}: {exc}"

    # call_tool 自己会把失败包装成"工具执行出错：..."的字符串，这里识别一下
    ok = not output.startswith(("工具执行出错", "没有这个工具"))
    return ok, output


def _finish_cancel(
    run: Run,
    store: RunStore,
    messages: list[dict[str, Any]],
    step: int,
    at: str,
) -> None:
    """收尾：写 run.cancelled 这个唯一终态。"""
    if any(e.type in TERMINAL_EVENTS for e in run.events):
        return  # 已经终态了（取消与完成撞车时后到的一方走这里）
    store.publish(run, "run.cancelled", {
        "cancelled_at": at,   # 在哪一步被叫停：before_step / during_model / during_retry / forced
        "steps": step,
    })
    store.set_status(run, CANCELLED)
    store.save_checkpoint(run, step, messages)
    store.flush(run.run_id)


def _fail_unless_terminal(run: Run, store: RunStore, data: dict[str, Any]) -> None:
    if any(e.type in TERMINAL_EVENTS for e in run.events):
        return
    store.publish(run, "run.failed", data)
    store.set_status(run, FAILED)
    store.flush(run.run_id)
