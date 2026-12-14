# -*- coding: utf-8 -*-
"""VSCode 调试引导脚本：先净化 sys.path / PYTHONPATH，再跑真正的 main。

背景：宿主进程可能注入含 H:\\pythonpin 的 PYTHONPATH（旧版 agentscope/mcp
包会抢先被 import）。本脚本在任何 agentscope 导入发生之前剔除脏路径，
并把仓库 src 置于最前，然后以 __main__ 身份执行 example 的 main.py。
"""
import os
import runpy
import sys

_REPO = r"H:\githubrespositry\agentscope"
_SRC = os.path.join(_REPO, "src")
_EXAMPLE = os.path.join(_REPO, "examples", "agent_service")
_MAIN = os.path.join(_EXAMPLE, "main.py")

os.environ["PYTHONPATH"] = _SRC
os.chdir(_EXAMPLE)
sys.path[:] = [
    p for p in sys.path
    if "pythonpin" not in p.lower()
]
for _p in (_SRC, _EXAMPLE):
    if _p in sys.path:
        sys.path.remove(_p)
sys.path.insert(0, _SRC)
sys.path.insert(1, _EXAMPLE)

runpy.run_path(_MAIN, run_name="__main__")
