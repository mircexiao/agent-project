"""⑩ 接入数据库与 checkpoint（课件第 8.4-8.7 节、第 36-39 页）

课件里的生产方案是 PostgreSQL（事实）+ Redis（通知/热状态），
课堂版用 SQLite 顶替 PostgreSQL 那一半——同一套表结构，同一套思路。

三张表：
    runs         Run 的状态机（谁、什么状态、什么时候）
    events       事实事件，主键 (run_id, seq) —— 重放的唯一依据
    checkpoints  每步完成后的快照：loop_step + 完整 messages

两个关键设计：

1. 为什么 events 的主键是 (run_id, seq)？
   seq 是 Run 内的位置。主键约束天然防重复：断线重放、批量重冲、
   甚至同一批写了两次，INSERT OR IGNORE 都会安静地跳过。
   **幂等写入是重放系统的地基**。

2. checkpoint 存什么（课件第 37 页 6 字段的精简版）？
   loop_step（跑到第几步）+ messages（完整对话）。
   恢复时：读最后一份 checkpoint → 从中断的那一步继续叫模型。
   课堂版只做到"存 + 能读回"，真正的"自动续跑"留给你扩展。

启动时的 checkpoint 检查（课件第 38 页恢复矩阵③）：
    上次进程如果是被杀掉的，库里会留下 running / cancelling 的孤儿状态。
    init 时统一标成 interrupted —— 它们的主人在那次崩溃里一起死了。
    注意：只动非终态，已完成的任务一个字都不许改。

SQLite 的并发注意点：
    同一个连接会被 uvicorn 主循环和测试线程同时用，
    所以 check_same_thread=False + 一把 threading.Lock 串行化写入。
    生产上换 PG 时，这把锁就交给数据库自己。
"""

import json
import sqlite3
import threading
from pathlib import Path
from typing import Any

from app.events import RunEvent

SCHEMA = """
CREATE TABLE IF NOT EXISTS runs (
    run_id      TEXT PRIMARY KEY,
    thread_id   TEXT NOT NULL,
    input       TEXT NOT NULL,
    status      TEXT NOT NULL,
    created_at  TEXT NOT NULL,
    updated_at  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS events (
    run_id      TEXT NOT NULL,
    seq         INTEGER NOT NULL,
    type        TEXT NOT NULL,
    payload     TEXT NOT NULL,          -- 整个 RunEvent 的 JSON
    created_at  TEXT NOT NULL,
    PRIMARY KEY (run_id, seq)           -- 幂等写入的地基：重复写同一条会被忽略
);

CREATE TABLE IF NOT EXISTS checkpoints (
    run_id      TEXT PRIMARY KEY,
    thread_id   TEXT NOT NULL,
    loop_step   INTEGER NOT NULL,
    messages    TEXT NOT NULL,          -- 完整消息历史 JSON
    updated_at  TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_runs_thread ON runs(thread_id);
CREATE INDEX IF NOT EXISTS idx_checkpoints_thread ON checkpoints(thread_id);
"""


class Database:
    def __init__(self, path: str | Path) -> None:
        self.path = str(path)
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(self.path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        # WAL：读写不互相阻塞，单机最省心的配置
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")

    def init(self) -> None:
        with self._lock, self._conn:
            self._conn.executescript(SCHEMA)

    # ---------- runs ----------

    def save_run(self, run: Any) -> None:
        now = run.created_at.isoformat()
        with self._lock, self._conn:
            self._conn.execute(
                "INSERT OR REPLACE INTO runs(run_id, thread_id, input, status, created_at, updated_at)"
                " VALUES (?,?,?,?,?,?)",
                (run.run_id, run.thread_id, run.input, run.status, now, now),
            )

    def set_status(self, run_id: str, status: str) -> None:
        with self._lock, self._conn:
            self._conn.execute(
                "UPDATE runs SET status=?, updated_at=datetime('now') WHERE run_id=?",
                (status, run_id),
            )

    def get_run(self, run_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT r.*, "
                "       (SELECT COUNT(*) FROM events e WHERE e.run_id=r.run_id) AS event_count,"
                "       (SELECT MAX(seq) FROM events e WHERE e.run_id=r.run_id) AS last_seq "
                "FROM runs r WHERE r.run_id=?",
                (run_id,),
            ).fetchone()
        return dict(row) if row else None

    # ---------- events ----------

    def save_events(self, run_id: str, events: list[RunEvent]) -> None:
        if not events:
            return
        rows = [
            (run_id, e.seq, e.type, e.model_dump_json(), e.created_at.isoformat())
            for e in events
        ]
        with self._lock, self._conn:
            self._conn.executemany(
                "INSERT OR IGNORE INTO events(run_id, seq, type, payload, created_at)"
                " VALUES (?,?,?,?,?)",
                rows,
            )

    def load_events(self, run_id: str, after_seq: int = -1) -> list[RunEvent]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT payload FROM events WHERE run_id=? AND seq>? ORDER BY seq",
                (run_id, after_seq),
            ).fetchall()
        return [RunEvent.model_validate_json(r["payload"]) for r in rows]

    # ---------- checkpoints ----------

    def save_checkpoint(self, run: Any, step: int, messages: list[dict[str, Any]]) -> None:
        with self._lock, self._conn:
            self._conn.execute(
                "INSERT OR REPLACE INTO checkpoints(run_id, thread_id, loop_step, messages, updated_at)"
                " VALUES (?,?,?,?,datetime('now'))",
                (run.run_id, run.thread_id, step, json.dumps(messages, ensure_ascii=False)),
            )

    def load_thread_messages(self, thread_id: str) -> list[dict[str, Any]]:
        """取这个 thread 最近一次 checkpoint 的完整消息——这就是"续上下文"。"""
        with self._lock:
            row = self._conn.execute(
                "SELECT messages FROM checkpoints WHERE thread_id=?"
                " ORDER BY updated_at DESC, rowid DESC LIMIT 1",
                (thread_id,),
            ).fetchone()
        return json.loads(row["messages"]) if row else []

    def load_checkpoint(self, run_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM checkpoints WHERE run_id=?", (run_id,)
            ).fetchone()
        if not row:
            return None
        data = dict(row)
        data["messages"] = json.loads(data["messages"])
        return data

    # ---------- 启动恢复 ----------

    def mark_interrupted(self) -> list[str]:
        """把上次崩溃留下的非终态 Run 标成 interrupted，返回被标记的 run_id。

        恢复矩阵③（课件第 38 页）：Worker 崩了 + 未落地 → 读 checkpoint 恢复。
        精简版在这里只做"标脏"，真正的续跑由 load_checkpoint 提供材料。
        """
        with self._lock, self._conn:
            rows = self._conn.execute(
                "SELECT run_id FROM runs WHERE status IN ('created','running','cancelling')"
            ).fetchall()
            ids = [r["run_id"] for r in rows]
            if ids:
                self._conn.executemany(
                    "UPDATE runs SET status='interrupted', updated_at=datetime('now') WHERE run_id=?",
                    [(i,) for i in ids],
                )
        return ids

    def close(self) -> None:
        with self._lock:
            self._conn.close()
