"""现券（Spot Bond）跑批子包：拆分为 client / checkpoint / excel_export / reporting / runner。"""
from __future__ import annotations

from pathlib import Path
import sys
from typing import Any


def _facade_attr(name: str, default: Any) -> Any:
    """优先从入口门面模块 `scripts.run_spot_bond_batch` 读取符号，保证外部 monkeypatch/patch.object 透明生效。"""
    for mod_name in ('scripts.run_spot_bond_batch', 'run_spot_bond_batch'):
        mod = sys.modules.get(mod_name)
        if mod is not None and hasattr(mod, name):
            return getattr(mod, name)
    main_mod = sys.modules.get('__main__')
    if main_mod is not None:
        main_file = getattr(main_mod, '__file__', '')
        if main_file and Path(main_file).name == 'run_spot_bond_batch.py' and hasattr(main_mod, name):
            return getattr(main_mod, name)
    return default
