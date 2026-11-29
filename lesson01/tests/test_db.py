"""⑩ 数据库与 checkpoint 测试

验证四件事：
    1. 事件落库后能按 seq 顺序读回（重放的地基）
    2. checkpoint 里的 messages 能喂给下一个 Run（续上下文）
    3. 崩溃恢复只标非终态，完成的任务一个字不改
    4. 重启后（内存全空）历史 Run 仍能查状态、能重放事件
"""

import asyncio
import json
import tempfile
from pathlib import Path

from fastapi.testclient import TestClient

from app.db import Database
from app.events import RunEvent
from app.loop import execute_run
from app.main import create_app
from app.store import RunStore
from app.sse import SSEDecoder
from tests.fakes import EchoModel


def _tmp_db() -> tuple[tempfile.TemporaryDirectory, Database]:
    tmp = tempfile.TemporaryDirectory()
    db = Database(Path(tmp.name) / "test.db")
    db.init()
    return tmp, db


# ---------- 事件持久化 + 重放 ----------

def test_events_persist_and_replay_in_order():
    tmp, db = _tmp_db()
    try:
        store = RunStore(db=db)
        run = store.create("t1", "你好")
        store.set_status(run, "running")
        for i in range(5):
            store.publish(run, "text.delta", {"delta": str(i)})
        store.publish(run, "run.completed", {"message": "01234"})
        store.flush(run.run_id)

        events = db.load_events(run.run_id)
        assert [e.seq for e in events] == list(range(6))
        assert events[-1].type == "run.completed"
        # 断线重连的补发语义
        assert [e.seq for e in db.load_events(run.run_id, after_seq=2)] == [3, 4, 5]
    finally:
        db.close()
        tmp.cleanup()


def test_duplicate_event_insert_is_ignored():
    tmp, db = _tmp_db()
    try:
        ev = RunEvent(run_id="r9", seq=0, type="text.delta", data={"delta": "a"})
        db.save_events("r9", [ev])
        db.save_events("r9", [ev])          # 重复写同一批：主键约束兜住
        assert len(db.load_events("r9")) == 1
    finally:
        db.close()
        tmp.cleanup()


# ---------- checkpoint ----------

def test_checkpoint_saves_messages_for_thread():
    tmp, db = _tmp_db()
    try:
        store = RunStore(db=db)
        run = store.create("thread_a", "第一句话")
        asyncio.run(execute_run(run, EchoModel("记住了"), store, None, lambda n, a: ""))

        messages = db.load_thread_messages("thread_a")
        assert messages[0] == {"role": "user", "content": "第一句话"}
        assert messages[-1] == {"role": "assistant", "content": "记住了"}
        # checkpoint 里的 loop_step 是最后一步的编号
        assert db.load_checkpoint(run.run_id)["loop_step"] == 1
    finally:
        db.close()
        tmp.cleanup()


def test_second_run_same_thread_gets_history():
    """同一个 thread 的第二句话，模型能看到第一轮的内容。"""

    class RecordingModel:
        def __init__(self):
            self.seen: list[list[dict]] = []

        async def stream(self, messages, tools=None):
            self.seen.append(json.loads(json.dumps(messages)))
            from app.models import MODEL_FINISHED, TEXT_DELTA, ModelStreamEvent
            yield ModelStreamEvent(TEXT_DELTA, {"delta": "好"})
            yield ModelStreamEvent(MODEL_FINISHED, {"finish_reason": "stop"})

    tmp, db = _tmp_db()
    try:
        store = RunStore(db=db)
        model = RecordingModel()

        run1 = store.create("t_same", "我叫小明")
        asyncio.run(execute_run(run1, model, store, None, lambda n, a: ""))

        history = db.load_thread_messages("t_same")
        run2 = store.create("t_same", "我叫什么？")
        asyncio.run(execute_run(run2, model, store, None, lambda n, a: "", history=history))

        # 第二次调用模型时，消息里已经带着第一轮的问答
        second_call = model.seen[-1]
        contents = [m.get("content") for m in second_call]
        assert "我叫小明" in contents
        assert "好" in contents
        assert contents[-1] == "我叫什么？"
    finally:
        db.close()
        tmp.cleanup()


# ---------- 崩溃恢复 ----------

def test_mark_interrupted_only_touches_non_terminal():
    tmp, db = _tmp_db()
    try:
        store = RunStore(db=db)
        running = store.create("t", "跑着")
        store.set_status(running, "running")
        done = store.create("t", "跑完了")
        store.set_status(done, "completed")

        marked = db.mark_interrupted()
        assert running.run_id in marked
        assert done.run_id not in marked
        assert db.get_run(running.run_id)["status"] == "interrupted"
        assert db.get_run(done.run_id)["status"] == "completed"
    finally:
        db.close()
        tmp.cleanup()


# ---------- 重启后仍可查、可重放 ----------

def test_restart_keeps_history_queryable_and_replayable():
    tmpdir = tempfile.TemporaryDirectory()
    db_file = str(Path(tmpdir.name) / "restart.db")

    # ---- 第一次启动：跑完一个 Run ----
    app1 = create_app(db_path=db_file)
    app1.state.model = EchoModel("重启前说的话")
    with TestClient(app1) as client:
        run_id = client.post("/runs", json={"input": "说点什么"}).json()["run_id"]
        import time
        for _ in range(100):
            if client.get(f"/runs/{run_id}").json()["status"] == "completed":
                break
            time.sleep(0.02)
        assert client.get(f"/runs/{run_id}").json()["status"] == "completed"

    # ---- 第二次启动：新进程，内存全空 ----
    app2 = create_app(db_path=db_file)
    with TestClient(app2) as client:
        snapshot = client.get(f"/runs/{run_id}").json()
        assert snapshot["status"] == "completed"      # 从库里查到了
        assert snapshot["event_count"] > 0

        # 订阅历史 Run：只重放，不直播
        decoder = SSEDecoder()
        events = []
        with client.stream("GET", f"/runs/{run_id}/events") as resp:
            for chunk in resp.iter_text():
                events.extend(decoder.feed(chunk))
        payloads = [json.loads(e["data"]) for e in events]
        assert payloads[-1]["type"] == "run.completed"
        assert "".join(p["data"].get("delta", "") for p in payloads if p["type"] == "text.delta") == "重启前说的话"

    tmpdir.cleanup()
