"""零依赖测试运行器（没装 pytest 也能跑）

    cd D:/agent/parctice/lesson01
    D:/Python/python.exe tests/run_tests.py

装了 pytest 的话，`python -m pytest tests -q` 也能跑同一批用例。
"""

import importlib
import pathlib
import sys
import traceback

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

PASS, FAIL = "PASS", "FAIL"


def main() -> int:
    modules = sorted(p.stem for p in pathlib.Path(__file__).parent.glob("test_*.py"))
    total = passed = failed = 0
    failures: list[tuple[str, str]] = []

    for name in modules:
        module = importlib.import_module(f"tests.{name}")
        cases = [attr for attr in dir(module) if attr.startswith("test_")]
        print(f"\n── {name} ({len(cases)} 个用例)")
        for case in cases:
            fn = getattr(module, case)
            if not callable(fn):
                continue
            total += 1
            try:
                fn()
                passed += 1
                print(f"  {PASS}  {case}")
            except Exception:
                failed += 1
                failures.append((f"{name}.{case}", traceback.format_exc()))
                print(f"  {FAIL}  {case}")

    for where, tb in failures:
        print(f"\n{'=' * 60}\n{FAIL}: {where}\n{tb}")

    print(f"\n{'=' * 60}\n共 {total} 个用例：{passed} 通过，{failed} 失败")
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
