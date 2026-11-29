"""⑨ HTTP 层测试：创建 / 订阅 / 取消 / 重放 / 404

注意 with TestClient(app) —— 测试环境必须保持事件循环存活，
否则 create_task 丢出去的 Loop 会被连带取消（表现为 cancelled_at='forced'）。
真实 uvicorn 里只有一个长命循环，不存在这个问题。
"""

import contextlib
import json
import tempfile
import time
from pathlib import Path

from fastapi.testclient import TestClient

from app.main import create_app
from app.sse import SSEDecoder
from tests.fakes import EchoModel, SlowModel


@contextlib.contextmanager
def api(model):
    # 每个用例一个独立库，互不影响
    with tempfile.TemporaryDirectory() as tmp:
        app = create_app(db_path=str(Path(tmp) / "test.db"))
        app.state.model = model
        with TestClient(app) as client:
            yield app, client


def collect_events(client, run_id: str, headers: dict | None = None) -> list[dict]:
    decoder = SSEDecoder()
    raw: list[dict] = []
    with client.stream("GET", f"/runs/{run_id}/events", headers=headers or {}) as resp:
        assert resp.status_code == 200, resp.status_code
        assert resp.headers["content-type"].startswith("text/event-stream")
        for chunk in resp.iter_text():
            raw.extend(decoder.feed(chunk))
    raw.extend(decoder.flush())
    return [json.loads(e["data"]) for e in raw]


def wait_status(client, run_id: str, target: str, timeout: float = 3.0) -> str:
    deadline = time.time() + timeout
    status = ""
    while time.time() < deadline:
        status = client.get(f"/runs/{run_id}").json()["status"]
        if status == target:
            return status
        time.sleep(0.02)
    return status


# ---------- 创建 ----------

def test_create_returns_202_and_ids():
    with api(EchoModel()) as (_, client):
        resp = client.post("/runs", json={"input": "打个招呼"})
        assert resp.status_code == 202
        body = resp.json()
        assert body["run_id"].startswith("run_")
        assert body["thread_id"]
        assert body["status"] in ("created", "running", "completed")


def test_create_rejects_empty_input():
    with api(EchoModel()) as (_, client):
        assert client.post("/runs", json={"input": ""}).status_code == 422


def test_snapshot_reports_completion():
    with api(EchoModel("你好")) as (_, client):
        run_id = client.post("/runs", json={"input": "嗨"}).json()["run_id"]
        wait_status(client, run_id, "completed")
        body = client.get(f"/runs/{run_id}").json()
        assert body["status"] == "completed"
        assert body["last_seq"] == body["event_count"] - 1


# ---------- 订阅 ----------

def test_sse_stream_contains_full_lifecycle():
    with api(EchoModel("你好")) as (_, client):
        run_id = client.post("/runs", json={"input": "嗨"}).json()["run_id"]
        events = collect_events(client, run_id)
        types = [e["type"] for e in events]
        assert types[0] == "run.started"
        assert types[-1] == "run.completed"
        assert [e["seq"] for e in events] == list(range(len(events)))
        assert "".join(e["data"].get("delta", "") for e in events if e["type"] == "text.delta") == "你好"


def test_last_event_id_replays_only_missing():
    with api(EchoModel("你好")) as (_, client):
        run_id = client.post("/runs", json={"input": "嗨"}).json()["run_id"]
        wait_status(client, run_id, "completed")
        events = collect_events(client, run_id, {"Last-Event-ID": "1"})
        assert all(e["seq"] > 1 for e in events)
        assert events[-1]["type"] == "run.completed"


def test_unknown_run_404():
    with api(EchoModel()) as (_, client):
        assert client.get("/runs/run_nope").status_code == 404
        assert client.post("/runs/run_nope/cancel").status_code == 404
        assert client.get("/runs/run_nope/events").status_code == 404


# ---------- 取消 ----------

def test_cancel_running_run_reaches_cancelled():
    with api(SlowModel(chunks=50, delay=0.02)) as (_, client):
        run_id = client.post("/runs", json={"input": "长故事"}).json()["run_id"]
        resp = client.post(f"/runs/{run_id}/cancel")
        assert resp.status_code == 202
        assert resp.json()["cancelled"] is True
        assert wait_status(client, run_id, "cancelled") == "cancelled"

        events = collect_events(client, run_id)
        terminals = [e for e in events if e["type"] in ("run.completed", "run.failed", "run.cancelled")]
        assert len(terminals) == 1
        assert terminals[0]["type"] == "run.cancelled"


def test_cancel_finished_run_returns_409():
    with api(EchoModel("短")) as (_, client):
        run_id = client.post("/runs", json={"input": "嗨"}).json()["run_id"]
        wait_status(client, run_id, "completed")
        resp = client.post(f"/runs/{run_id}/cancel")
        assert resp.status_code == 409
        assert resp.json()["cancelled"] is False


# ---------- 页面 ----------

def test_web_index_served():
    with api(EchoModel()) as (_, client):
        resp = client.get("/")
        assert resp.status_code == 200
        assert "Streaming Agent Gateway" in resp.text
