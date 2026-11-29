# Agent 练习仓库

AI Agent 相关课程的练习代码。每个项目一个独立文件夹，互不依赖。

## 项目列表

| 目录 | 内容 | 来源 |
|---|---|---|
| `lesson01/` | Streaming Agent Gateway：RunEvent 协议、SSE 编解码、模型 Adapter、RunStore、Agent Loop、订阅/取消接口、Web + CLI 客户端、SQLite + checkpoint | 第一章 1-2 Streaming 流式输出 |

## 跑起来

```powershell
cd lesson01
copy .env.example .env          # 填入 DEEPSEEK_API_KEY
pip install -r requirements.txt
python -m uvicorn app.main:app --port 8000
```

浏览器打开 http://127.0.0.1:8000 ，或者用 CLI：

```powershell
python clients/cli.py "看看 app 目录里有什么"
```

测试（39 个用例，零依赖）：

```powershell
python tests/run_tests.py
```

## 约定

- `.env` 不入库，每个项目提供 `.env.example`
- 运行时生成的 `*.db` 不入库
- 每个项目自带 `tests/`，用各自目录内的命令跑
