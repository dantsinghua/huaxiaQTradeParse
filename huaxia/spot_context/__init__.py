"""现券（Spot Bond）多券上下文引擎子包。

按严格无环拓扑顺序拆分，供宿主运行时导入与 Dify 1.18 Python 沙箱按 INLINE_MODULES 顺序内联。
"""
from __future__ import annotations

INLINE_MODULES: tuple[str, ...] = (
    'constants.py',
    'state_helpers.py',
    'reference_ctx.py',
    'inquiry_ops.py',
    'quote_ops.py',
    'amend_ops.py',
    'deal_ops.py',
    'collective_ops.py',
    'utterance_prelude.py',
    'utterance_confirm.py',
    'utterance_quotes.py',
    'utterance_main.py',
    'compaction.py',
    'turn_orchestrator.py',
)

from huaxia.spot_context.turn_orchestrator import process_spot_message
from huaxia.spot_context.state_helpers import initial_spot_state, load_spot_state, validate_spot_message
from huaxia.spot_context.compaction import build_business_records, is_market_quote_intent

__all__ = (
    'INLINE_MODULES',
    'build_business_records',
    'initial_spot_state',
    'is_market_quote_intent',
    'load_spot_state',
    'process_spot_message',
    'validate_spot_message',
)
