"""huaxia.msg_receiver_service 薄门面符号解析辅助，确保 monkeypatch / unittest.mock.patch 100% 兼容。"""

from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

_MISSING = object()
_FACADE_MODULE = 'huaxia.msg_receiver_service'
_FACADE_ORIGINALS: dict[str, object] = {}


def register_facade_originals(namespace: dict[str, object]) -> None:
    """在 huaxia.msg_receiver_service 导入完毕后登记初始符号快照，用于检测运行期 patch。"""
    _FACADE_ORIGINALS.clear()
    _FACADE_ORIGINALS.update(namespace)


def facade_attr(name: str, local_value):
    """若测试 patch 了 huaxia.msg_receiver_service.<name>，返回被 patch 的对象；否则保留子模块本地对象。"""
    mod = sys.modules.get(_FACADE_MODULE)
    if mod is not None:
        current = getattr(mod, name, _MISSING)
        if current is not _MISSING and current is not _FACADE_ORIGINALS.get(name, _MISSING):
            return current
    return local_value
