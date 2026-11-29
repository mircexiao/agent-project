"""⑨ Agent Loop 异常测试（课件第 31/35 页的规则，每条一个断言）

覆盖的状态机规则：
    正常完成 / 工具循环 / 工具炸了不拖垮 Run / 可重试错误 → run.retrying
    / 已吐字不重试 / 不可重试 → run.failed / 取消 → 唯一终态
    / 取消竞态 → 第二次被拒 / MAX_STEPS 保护 / seq 连续不重号
"""

import asyncio

from app.events import TERMINAL_EVENTS
from app.loop import execute_run
from app.store import CANCELLED, COMPLETED, FAILED, RUNNING, RunStore
from tests.fakes import (
    AlwaysToolModel,
    EchoModel,
    ExplodingModel,
    FlakyModel,
    HardFailModel,
    SlowModel,
    TextThenErrorModel,
    ToolModel,
)


def _run(model, tool_fn=None, max_steps: int = 6):
    """跑一次完整的 Run，返回 (run, store)。"""
    store = RunStore()
    run = store.create("t1", "测试输入")
    asyncio.run(execute_run(
        run, model, store, None,
        tool_fn or (lambda name, args: "ok"),
        max_steps=max_steps,
    ))
    return run, store


def _types(run) -> list[str]:
    return [e.type for e in run.events]


def _terminals(run) -> list[str]:
    return [t for t in _types(run) if t in TERMINAL_EVENTS]


# ---------- 正常完成 ----------

def test_text_run_completes():
    run, _ = _run(EchoModel("你好世界"))
    assert run.status == COMPLETED
    assert _terminals(run) == ["run.completed"]
    assert "".join(e.data["delta"] for e in run.events if e.type == "text.delta") == "你好世界"
    assert run.events[-1].data["usage"] == {"total_tokens": 7}


# ---------- 工具循环 ----------

def test_tool_then_answer():
    seen: list[tuple[str, dict]] = []

    def tool(name, args):
        seen.append((name, args))
        return "api.py\nloop.py"

    run, _ = _run(ToolModel(), tool)
    assert run.status == COMPLETED
    assert "tool.started" in _types(run) and "tool.completed" in _types(run)
    assert seen == [("list_dir", {"path": "app"})]
    assert run.events[-1].data["steps"] == 2
    # 顺序：先 started 再 completed
    assert _types(run).index("tool.started") < _types(run).index("tool.completed")


def test_tool_exception_does_not_kill_run():
    def broken_tool(name, args):
        raise RuntimeError("磁盘炸了")

    run, _ = _run(ToolModel(), broken_tool)
    assert run.status == COMPLETED                     # 工具坏了，Run 不陪葬
    completed = [e for e in run.events if e.type == "tool.completed"]
    assert completed[0].data["ok"] is False
    assert "工具执行出错" in completed[0].data["result"]


def test_bad_tool_arguments_are_reported_not_raised():
    class BadArgsModel:
        async def stream(self, messages, tools=None):
            from app.models import MODEL_FINISHED, TOOL_CALLS, ModelStreamEvent
            yield ModelStreamEvent(TOOL_CALLS, {"calls": [
                {"id": "c1", "name": "list_dir", "arguments": "{不是JSON"}
            ]})
            yield ModelStreamEvent(MODEL_FINISHED, {"finish_reason": "tool_calls"})

    run, _ = _run(BadArgsModel(), max_steps=1)
    event = [e for e in run.events if e.type == "tool.completed"][0]
    assert event.data["ok"] is False
    assert "参数解析失败" in event.data["result"]


# ---------- 重试规则 ----------

def test_retryable_error_retries_when_no_text_emitted():
    run, _ = _run(FlakyModel())
    assert run.status == COMPLETED
    assert "run.retrying" in _types(run)
    assert run.events[-1].data["message"] == "第二次成功"


def test_no_retry_after_text_already_emitted():
    run, _ = _run(TextThenErrorModel())
    assert run.status == FAILED
    assert "run.retrying" not in _types(run)           # 已经给了半句，不许重来
    assert _terminals(run) == ["run.failed"]


def test_non_retryable_error_fails_immediately():
    run, _ = _run(HardFailModel())
    assert run.status == FAILED
    assert "run.retrying" not in _types(run)
    assert run.events[-1].data["code"] == "HTTP_400"


def test_unexpected_exception_becomes_run_failed():
    run, _ = _run(ExplodingModel())
    assert run.status == FAILED
    assert run.events[-1].data["code"] == "ValueError"


# ---------- 取消 ----------

def test_cancel_mid_stream_gives_exactly_one_terminal():
    async def scenario():
        store = RunStore()
        run = store.create("t1", "讲个长故事")
        task = asyncio.create_task(execute_run(run, SlowModel(), store, None, lambda n, a: ""))
        await asyncio.sleep(0.1)          # 让它吐几个字
        ok = store.request_cancel(run)
        await task
        return ok, run

    ok, run = asyncio.run(scenario())
    assert ok is True
    assert run.status == CANCELLED
    assert _terminals(run) == ["run.cancelled"]
    assert run.events[-1].data["cancelled_at"] == "during_model"
    # 取消后不再有新的 text.delta
    assert _types(run)[-1] == "run.cancelled"


def test_second_cancel_is_rejected():
    async def scenario():
        store = RunStore()
        run = store.create("t1", "x")
        task = asyncio.create_task(execute_run(run, SlowModel(), store, None, lambda n, a: ""))
        await asyncio.sleep(0.05)
        first = store.request_cancel(run)
        second = store.request_cancel(run)
        await task
        return first, second, run

    first, second, run = asyncio.run(scenario())
    assert first is True and second is False
    assert _terminals(run) == ["run.cancelled"]


def test_cancel_after_completion_is_rejected():
    run, store = _run(EchoModel("短"))
    assert store.request_cancel(run) is False
    assert run.status == COMPLETED


# ---------- MAX_STEPS 保护 ----------

def test_max_steps_guard():
    run, _ = _run(AlwaysToolModel(), max_steps=2)
    assert run.status == FAILED
    assert run.events[-1].data["code"] == "MAX_STEPS"
    assert _types(run).count("tool.started") == 2


# ---------- seq 不变量 ----------

def test_seq_is_contiguous_and_unique():
    run, _ = _run(EchoModel("0123456789"))
    seqs = [e.seq for e in run.events]
    assert seqs == list(range(len(seqs)))
    assert run.status == COMPLETED


def test_status_transitions_running_first():
    run, _ = _run(EchoModel("嗨"))
    assert run.events[0].type == "run.started"
    assert run.status == COMPLETED          # 最终状态
    assert run.status != RUNNING
