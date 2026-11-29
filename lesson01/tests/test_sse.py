"""⑨ SSE 编解码测试矩阵 TC01-TC06（对应课件附录 C）

课件强调"编解码必须可测试"——因为它是纯函数，所以可以穷举输入。
这里把课件列的 6 个用例全部落成断言，再加 4 个解码器边界。
"""

import json

from app.events import RunEvent
from app.sse import SSEDecoder, encode_heartbeat, encode_retry, encode_sse, parse_payload


def _event(seq: int, type_: str = "text.delta", data: dict | None = None) -> RunEvent:
    return RunEvent(run_id="r1", seq=seq, type=type_, data=data or {"delta": "x"})


def _decode_all(raw: bytes, chunk_size: int = 0) -> list[dict]:
    """按指定块大小切流解码；chunk_size=0 表示整块喂（最理想情况）。"""
    text = raw.decode("utf-8")
    decoder = SSEDecoder()
    events: list[dict] = []
    if chunk_size <= 0:
        events.extend(decoder.feed(text))
    else:
        for i in range(0, len(text), chunk_size):
            events.extend(decoder.feed(text[i:i + chunk_size]))
    events.extend(decoder.flush())
    return events


# ---------- TC01 中文往返 ----------

def test_tc01_chinese_roundtrip():
    ev = _event(0, data={"delta": "你好，世界！"})
    sse = _decode_all(encode_sse(ev))
    assert len(sse) == 1
    payload = parse_payload(sse[0])
    assert payload["data"]["delta"] == "你好，世界！"
    assert payload["seq"] == 0


# ---------- TC02 payload 含换行 ----------

def test_tc02_newline_in_payload():
    text = "第一行\n第二行\r\n第三行"
    ev = _event(1, data={"delta": text})
    raw = encode_sse(ev)
    # JSON 转义保证帧结构不被破坏：data 里出现的是字面量 \n 两个字符
    assert b'\\n' in raw
    payload = parse_payload(_decode_all(raw)[0])
    assert payload["data"]["delta"] == text


# ---------- TC03 引号与反斜杠 ----------

def test_tc03_quotes_and_backslash():
    text = '他说："反斜杠 \\ 要转义"'
    payload = parse_payload(_decode_all(encode_sse(_event(2, data={"delta": text})))[0])
    assert payload["data"]["delta"] == text


# ---------- TC04 空 delta ----------

def test_tc04_empty_delta():
    payload = parse_payload(_decode_all(encode_sse(_event(3, data={"delta": ""})))[0])
    assert payload["data"]["delta"] == ""


# ---------- TC05 大 payload ----------

def test_tc05_large_payload():
    big = "长" * 40000          # 40k 字符，中文 UTF-8 后 120KB
    payload = parse_payload(_decode_all(encode_sse(_event(4, data={"delta": big})))[0])
    assert payload["data"]["delta"] == big


# ---------- TC06 拆包 / 粘包 ----------

def test_tc06_arbitrary_splits():
    raw = b"".join(
        encode_sse(_event(i, data={"delta": f"第{i}段"}))
        for i in range(5)
    )
    for size in (1, 2, 3, 7, 13, 64):
        events = _decode_all(raw, chunk_size=size)
        assert len(events) == 5, f"chunk_size={size} 时解出 {len(events)} 条"
        assert [e["id"] for e in events] == [0, 1, 2, 3, 4]
        assert [parse_payload(e)["data"]["delta"] for e in events] == [f"第{i}段" for i in range(5)]


# ---------- 附加：心跳不产生事件、不占 seq ----------

def test_heartbeat_is_not_an_event():
    raw = encode_sse(_event(0)) + encode_heartbeat() + encode_retry(5000) + encode_sse(_event(1))
    events = _decode_all(raw)
    assert len(events) == 2
    assert [e["id"] for e in events] == [0, 1]


# ---------- 附加：多行 data 会拼成一条 ----------

def test_multiline_data():
    chunk = 'event: note\ndata: 第一行\ndata: 第二行\n\n'
    events = _decode_all(chunk.encode("utf-8"))
    assert len(events) == 1
    assert events[0]["data"] == "第一行\n第二行"


# ---------- 附加：流断开时没有结尾空行，flush 也能捞回来 ----------

def test_flush_partial_event():
    raw = 'id: 9\nevent: text.delta\ndata: {"seq":9}'   # 故意不加 \n\n
    decoder = SSEDecoder()
    assert decoder.feed(raw) == []
    tail = decoder.flush()
    assert len(tail) == 1 and tail[0]["id"] == 9


# ---------- 附加：id 不是数字也不许炸 ----------

def test_non_numeric_id_is_ignored():
    raw = 'id: abc\nevent: text.delta\ndata: {"x":1}\n\n'
    events = _decode_all(raw.encode("utf-8"))
    assert len(events) == 1
    assert events[0]["id"] is None
    assert json.loads(events[0]["data"]) == {"x": 1}
