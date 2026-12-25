"""现券 Bad Case 基准评测子包：拆分为 constants / drivers / overrides / scoring / evaluator / render。"""
from __future__ import annotations

from pathlib import Path
import sys
from typing import Any


def _facade_attr(name: str, default: Any) -> Any:
    """优先从入口门面模块 `scripts.eval_spot_badcase` 读取符号，保证外部 monkeypatch 透明生效。"""
    for mod_name in ('scripts.eval_spot_badcase', 'eval_spot_badcase'):
        mod = sys.modules.get(mod_name)
        if mod is not None and hasattr(mod, name):
            return getattr(mod, name)
    main_mod = sys.modules.get('__main__')
    if main_mod is not None:
        main_file = getattr(main_mod, '__file__', '')
        if main_file and Path(main_file).name == 'eval_spot_badcase.py' and hasattr(main_mod, name):
            return getattr(main_mod, name)
    return default
