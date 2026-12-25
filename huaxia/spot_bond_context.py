"""现券（Spot Bond）多券上下文归属、报价/询价ID生命周期与修改追踪引擎（纯标准库，可内嵌 Dify Code 节点）。

核心机制（参考资金 context_engine / context_amendments 与 xunjia-agent 槽位状态机）：
1. L1~L5 多券上下文归属阶梯：
   - L1_EXPLICIT_BOND：句中显式出现债券代码、债券全称或发行人/品种简称（如"农行永续"、"厦门"、"青山"、"银行的"、"二永"）；
   - L2_REPLY_REFERENCE：IM 引用回复消息ID（reply_to_message_id / target_quote_id）映射至关联报价/询价；
   - L3_UNIQUE_ACTIVE：当前会话仅有唯一活跃询价或刚发布的唯一私域行情；
   - L4_PRICE_ANCHOR：句中价格或 2/3/4 位尾数简写唯一落在某只活跃债券锚点 ±20bp 内（若显式价格偏离所有活跃债券锚点 >25bp 且无改价词，则标记 UNRESOLVED + UNMATCHED_PRICE_ANCHOR）；
   - L5_TEMPORAL_FOCUS：紧邻上一轮焦点询价/行情（如"给我吧"、"估值+3"、"可以2000"、"明天+0"、"中诚信托汇鑫63号"）。
2. 报价与询价 ID 体系：
   - 私域行情报价 ID：`sq-XXXX`（`quote_results`），同券同发送方新盘口自动版本递增或标记 superseded；
   - 会话询价议价 ID：`si-XXXX`（`current_results` / `final_results`），绑定 `related_quote_ids`，记录我方方向/价/量、对手对峙价/量、已成交量与剩余量；
   - 报价修改记录 ID：`sam-XXXX`（`amendment_results`），输出字段级 `old_value -> new_value` 与 `delta`；
   - 成交明细记录 ID：`sd-XXXX`（`deal_results`），按成交编号维护本笔实际量。成交即关闭关联询价，不派生可继续成交的余额。
"""
from __future__ import annotations

import importlib as _importlib
import sys as _sys
import types as _types

from huaxia.spot_context import INLINE_MODULES

_SUBMODULES: tuple[_types.ModuleType, ...] = tuple(
    _importlib.import_module(f'huaxia.spot_context.{_fname[:-3]}')
    for _fname in INLINE_MODULES
)


def _populate_exports(target_ns: dict) -> tuple[str, ...]:
    exported: list[str] = []
    seen: set[str] = set()
    for submod in _SUBMODULES:
        for name, val in vars(submod).items():
            if name.startswith('__') and name.endswith('__'):
                continue
            target_ns[name] = val
            if name not in seen:
                seen.add(name)
                exported.append(name)
    return tuple(exported)


__all__ = _populate_exports(globals())
del _populate_exports


class _SpotContextFacadeModule(_types.ModuleType):
    """兼容层门面：将对 huaxia.spot_bond_context.<name> 的 monkeypatch/mock.patch 同步写穿到子模块。"""

    def __setattr__(self, name: str, value) -> None:
        super().__setattr__(name, value)
        if not (name.startswith('__') and name.endswith('__')):
            for submod in _SUBMODULES:
                if name in submod.__dict__:
                    setattr(submod, name, value)

    def __delattr__(self, name: str) -> None:
        super().__delattr__(name)
        if not (name.startswith('__') and name.endswith('__')):
            for submod in _SUBMODULES:
                if name in submod.__dict__:
                    delattr(submod, name)


_sys.modules[__name__].__class__ = _SpotContextFacadeModule
