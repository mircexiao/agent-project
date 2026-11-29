"""⑧ CLI 客户端 —— 和 Web 共用同一套事件协议（课件第 26 页）

用法（先启动服务端）：
    D:/Python/python.exe -m uvicorn app.main:app --port 8000

    # 普通提问
    D:/Python/python.exe clients/cli.py "看看 app 目录里有什么，然后读一下 loop.py"

    # 演示取消：3 秒后自动发取消请求
    D:/Python/python.exe clients/cli.py "详细讲讲流式架构" --cancel-after 3

    # 续同一个会话（第 10 步的 checkpoint 会记住上下文）
    D:/Python/python.exe clients/cli.py "继续" --thread t1

这个文件有两个教学点：
    1. 它 import 了服务端的 app.sse —— 编解码是同一份协议，两边共用，不各写一遍
    2. aiter_text() 帮我们处理了 UTF-8 跨块解码，但 chunk ≠ event 的问题
       它解决不了，还是要靠 SSEDecoder.feed 攒
"""

import argparse
import asyncio
import sys
import time
from pathlib import Path

# 让脚本能 import 到项目里的 app 包
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import httpx

from app.sse import SSEDecoder, parse_payload


def handle_event(event: dict, started_at: float) -> str | None:
    """渲染一条事件。返回 run_id 的终态类型（非 None 表示结束了）。"""
    payload = parse_payload(event)          # data 里的 JSON → RunEvent 字典
    data = payload.get("data") or {}
    etype = event["event"]

    if etype == "text.delta":
        print(data.get("delta", ""), end="", flush=True)

    elif etype == "tool.started":
        print(f"\n  ┌ 调用工具 {data.get('name')}  参数 {data.get('args', '{}')}")

    elif etype == "tool.completed":
        mark = "✓" if data.get("ok") else "✗"
        preview = str(data.get("result", ""))[:80].replace("\n", " ⏎ ")
        print(f"  └ {mark} 返回：{preview}")

    elif etype == "run.retrying":
        print(f"\n  [重试 {data.get('attempt')}] {data.get('code')}")

    elif etype == "run.completed":
        usage = data.get("usage") or {}
        cost = f"，token {usage.get('total_tokens')}" if usage else ""
        print(f"\n\n[完成] {time.time() - started_at:.1f}s，共 {data.get('steps')} 步{cost}")
        return "completed"

    elif etype == "run.failed":
        print(f"\n\n[失败] {data.get('code')} @ {data.get('stage')} — {data.get('hint') or data.get('message')}")
        return "failed"

    elif etype == "run.cancelled":
        print(f"\n\n[已取消] 在 {data.get('cancelled_at')} 处停下，跑了 {data.get('steps')} 步")
        return "cancelled"

    return None


async def main() -> None:
    parser = argparse.ArgumentParser(description="Streaming Agent CLI")
    parser.add_argument("input", help="要说的话")
    parser.add_argument("--base", default="http://127.0.0.1:8000", help="服务端地址")
    parser.add_argument("--thread", default=None, help="会话 id，同一 id 可续上下文")
    parser.add_argument("--cancel-after", type=float, default=None, help="N 秒后自动取消")
    args = parser.parse_args()

    started_at = time.time()

    async with httpx.AsyncClient(base_url=args.base, timeout=None) as client:
        # ---- ① 创建任务，立刻拿到 run_id ----
        resp = await client.post("/runs", json={"input": args.input, "thread_id": args.thread})
        resp.raise_for_status()
        info = resp.json()
        run_id = info["run_id"]
        print(f"[创建] {run_id}  状态={info['status']}  会话={info['thread_id']}")

        # ---- ② 可选：定时取消 ----
        cancel_task: asyncio.Task | None = None
        if args.cancel_after:
            async def canceller() -> None:
                await asyncio.sleep(args.cancel_after)
                r = await client.post(f"/runs/{run_id}/cancel")
                print(f"\n[取消请求] HTTP {r.status_code} {r.json().get('status')}")

            cancel_task = asyncio.create_task(canceller())

        # ---- ③ 订阅事件流 ----
        decoder = SSEDecoder()
        terminal = None
        async with client.stream("GET", f"/runs/{run_id}/events") as stream:
            stream.raise_for_status()
            async for chunk in stream.aiter_text():   # 网络给一块
                for event in decoder.feed(chunk):     # 攒出完整事件
                    terminal = handle_event(event, started_at) or terminal
        for event in decoder.flush():
            terminal = handle_event(event, started_at) or terminal

        if cancel_task:
            cancel_task.cancel()

        if terminal is None:
            print("\n[警告] 连接结束但没收到终态事件——检查服务端日志")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n[退出]")                      # Ctrl+C 只退出观看，不影响服务端任务
    except httpx.ConnectError:
        print("[错误] 连不上服务端，先启动：uvicorn app.main:app --port 8000")
