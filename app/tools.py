"""两个真工具。不是假装返回固定字符串，是真的去读磁盘。

限制在 SAFE_ROOT 下面，防止模型读了 D:\\Windows。
"""

from pathlib import Path

SAFE_ROOT = Path(r"D:\agent\parctice\lesson01")

# 交给模型的工具说明书（OpenAI function calling 格式）
TOOLS = [
    {
        "type": "function",
        "function": {
            "name": "list_dir",
            "description": "列出某个目录下的文件和子目录。路径相对于项目根目录。",
            "parameters": {
                "type": "object",
                "properties": {
                    "path": {
                        "type": "string",
                        "description": "相对路径，例如 '.' 或 'app'",
                    }
                },
                "required": ["path"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "read_file",
            "description": "读取一个文本文件的全部内容。路径相对于项目根目录。",
            "parameters": {
                "type": "object",
                "properties": {
                    "path": {
                        "type": "string",
                        "description": "相对路径，例如 'app/main.py'",
                    }
                },
                "required": ["path"],
            },
        },
    },
]


def _resolve(path: str) -> Path:
    """把相对路径解析成绝对路径，并确认没跑出 SAFE_ROOT。"""
    target = (SAFE_ROOT / path).resolve()
    if not str(target).startswith(str(SAFE_ROOT.resolve())):
        raise PermissionError(f"越界了，只允许访问 {SAFE_ROOT}")
    return target


def list_dir(path: str = ".") -> str:
    target = _resolve(path)
    if not target.exists():
        return f"目录不存在：{path}"
    if not target.is_dir():
        return f"不是目录：{path}"
    items = []
    for p in sorted(target.iterdir()):
        items.append(f"{p.name}/" if p.is_dir() else p.name)
    return "\n".join(items) or "（空目录）"


def read_file(path: str, max_chars: int = 3000) -> str:
    target = _resolve(path)
    if not target.exists():
        return f"文件不存在：{path}"
    if not target.is_file():
        return f"不是文件：{path}"
    text = target.read_text(encoding="utf-8", errors="replace")
    if len(text) > max_chars:
        return text[:max_chars] + f"\n...(截断，共 {len(text)} 字符)"
    return text


def call_tool(name: str, args: dict) -> str:
    """统一入口，Agent Loop 只调这个。"""
    try:
        if name == "list_dir":
            return list_dir(args.get("path", "."))
        if name == "read_file":
            return read_file(args.get("path", ""))
        return f"没有这个工具：{name}"
    except Exception as exc:
        return f"工具执行出错：{type(exc).__name__}: {exc}"
