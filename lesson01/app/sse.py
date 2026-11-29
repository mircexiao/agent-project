"""② 实现 SSE 编解码 —— 独立的协议边界，纯函数，必须可测试（课件第 15 页）

编码（服务端用）：RunEvent → SSE 字节
    id: 17                          ← 用 seq 当 SSE id，浏览器断线重连时自动回传 Last-Event-ID
    event: text.delta               ← 事件类型，客户端 addEventListener 按它路由
    data: {"run_id":...,"seq":17}    ← 整个 RunEvent 的 JSON

    : heartbeat                     ← 冒号开头是注释行：保活用，不是事件，不占 seq
    retry: 5000                     ← 建议：断线后等 5 秒再重连

解码（客户端用）：任意切分的字节流 → SSE 事件列表
    课件第 9/25 页反复强调：chunk ≠ event。
    一次网络读可能只到半条 SSE，也可能一次到了三条。
    所以客户端必须自己攒 buffer：字节 → 攒成完整块 → 解析字段。
    这个解码器在第 8 步会被 Web 和 CLI 两个客户端直接复用。

服务端其实只做编码，解码器是给客户端用的——放在同一个文件里，
因为它们是同一份协议的两面，改一边必须想到另一边。

测试矩阵 TC01-TC06 在 tests/test_sse.py，对应课件附录 C。
"""

import json
from typing import Any

from app.events import RunEvent


# ---------- 编码（服务端用） ----------

def encode_sse(event: RunEvent) -> bytes:
    """把一条 RunEvent 编码成 SSE 帧。纯函数：同样的输入永远得到同样的字节。"""
    payload = event.model_dump(mode="json")
    lines = [
        f"id: {event.seq}",
        f"event: {event.type}",
        "data: " + json.dumps(payload, ensure_ascii=False),
        "",  # 空行 = 事件块的结束标记（SSE 规范）
        "",
    ]
    return "\n".join(lines).encode("utf-8")


def encode_heartbeat() -> bytes:
    """心跳是注释行。它让代理/防火墙别把空闲连接掐了，但不产生事件语义、不占 seq。"""
    return b": heartbeat\n\n"


def encode_retry(ms: int) -> bytes:
    """告诉客户端：断线后建议等多久再重连。"""
    return f"retry: {ms}\n\n".encode("utf-8")


# ---------- 解码（客户端用） ----------

class SSEDecoder:
    """把任意切分的文本块还原成 SSE 事件。

    状态机三步（课件第 9 页「工程正确姿势」）：
        buffer 累积 → 事件块切分（找空行）→ 字段解析
    """

    def __init__(self) -> None:
        self._buf = ""

    def feed(self, chunk: str) -> list[dict[str, Any]]:
        """喂一块任意长度的文本，返回其中完整的事件：可能 0 条、1 条或多条。"""
        # 统一换行符。跨 chunk 的 \r\n 边界：\r 先变 \n，下一块的 \n 拼上来正好凑成 \n\n
        self._buf += chunk.replace("\r\n", "\n").replace("\r", "\n")
        out: list[dict[str, Any]] = []
        while "\n\n" in self._buf:
            block, self._buf = self._buf.split("\n\n", 1)
            event = self._parse_block(block)
            if event is not None:
                out.append(event)
        return out

    def flush(self) -> list[dict[str, Any]]:
        """流结束时调用：处理缓冲区里没等到空行就断流的最后一个事件。"""
        if not self._buf.strip():
            return []
        block, self._buf = self._buf, ""
        event = self._parse_block(block)
        return [event] if event is not None else []

    @staticmethod
    def _parse_block(block: str) -> dict[str, Any] | None:
        """解析一个完整事件块。注释块（如心跳）返回 None。"""
        msg: dict[str, Any] = {"id": None, "event": "message", "data": ""}
        data_lines: list[str] = []
        for line in block.split("\n"):
            if not line or line.startswith(":"):
                continue  # 空行/注释行（心跳）不产生事件
            field, _, value = line.partition(":")
            value = value.removeprefix(" ")  # 规范允许字段冒号后带一个空格
            if field == "id":
                try:
                    msg["id"] = int(value)
                except ValueError:
                    pass  # id 不是数字就丢弃，不能让它炸掉整个流
            elif field == "event":
                msg["event"] = value
            elif field == "data":
                data_lines.append(value)
            # retry 等其他字段：客户端阶段不关心，忽略
        if not data_lines:
            return None
        msg["data"] = "\n".join(data_lines)
        return msg


def parse_payload(sse_event: dict[str, Any]) -> dict[str, Any]:
    """把 SSE 事件里的 data JSON 还原成 RunEvent 字典。客户端解析的第二步。"""
    return json.loads(sse_event["data"])
