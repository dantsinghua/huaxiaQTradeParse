"""现券行方逐消息核对。只在解析完成后读取反馈，不修改实测字段或旧的逐档差异。"""

from __future__ import annotations

import re
import unicodedata

from .fields import bare, filled
from .project import bond_match, equivalent, minimum_cost_pairs

FEEDBACK_COLUMN = "行方反馈（三类核对）"
FEEDBACK_SHEET = "行方跑批输入"
OWN_MARKET = "本方误识别行情"
PREVIOUS_PRICE = "上文给价未承接"
EXPLICIT_PRICE = "退价未识别"
FEEDBACK_TYPES = {
    "本方交易员发送的，均不能识别市场行情，只识别券信息即可": OWN_MARKET,
    "上一句已给价格，应该解析": PREVIOUS_PRICE,
    "需识别该价格": EXPLICIT_PRICE,
}


def _normalize(value):
    return re.sub(r"[\s,、。.;:！!]+", "", unicodedata.normalize("NFKC", str(value or "")))


_REASONS = {_normalize(text): category for text, category in FEEDBACK_TYPES.items()}


def category(value):
    # 只统一空白、标点和字符宽度，不用子串，以免把「无需识别该价格」认成计错。
    return _REASONS.get(_normalize(value), "")


def is_bank_feedback(value):
    return bool(category(value))


def _same_bond(mark, actual):
    if not (filled(mark.get("code")) or filled(mark.get("name"))):
        return True
    if filled(mark.get("code")) and filled(actual.get("code")):
        return bond_match({"code": mark["code"]}, {"code": actual["code"]})
    return bond_match(mark, actual)


def _match_slots(marked, records):
    """同券优先，方向和档位次序辅助。禁止靠预期价格寻找碰巧相等的另一档。按短边矩形增广。"""
    if not marked or not records:
        return {}
    from functools import lru_cache
    rows, cols = sorted((len(marked), len(records)))
    transposed = len(marked) > len(records)

    def _cost(i, j):
        slot, mark, _ = marked[i]
        row = records[j]
        identity = _same_bond(mark, row)
        if not identity:
            return 0
        side = filled(mark.get("side")) and bare(mark["side"]) == bare(row.get("side"))
        return -100 - 10 * side + min(abs(slot - j), 4)

    @lru_cache(maxsize=max(1, 262_144 // cols))
    def cost_row(r):
        if transposed:
            return [_cost(c, r) for c in range(cols)]
        return [_cost(r, c) for c in range(cols)]

    links = minimum_cost_pairs(rows, cols, cost_row)
    return {j: i for i, j in links.items()} if transposed else links


def adjudicate(gold, records, *, direction, failed=False):
    """同一条消息多档、多字段或多条反馈也只给一次结论。None 表示使用原核对逻辑。

    专用反馈列存在才按全消息统计。旧版复核栏中明确命中三项反馈的档可单独复核。
    计分以行方裁决为准。复跑观察只描述字段变化，不能改写本次行方结论。
    """
    marked = []
    for slot, mark in enumerate(gold):
        reason = category(mark.get("bank_feedback")) or category(mark.get("reason"))
        if reason:
            marked.append((slot, mark, reason))
    if not marked and not any("bank_feedback" in mark for mark in gold):
        return None
    labels = list(dict.fromkeys(tag for _, _, tag in marked))
    decision = {
        "status": "failed" if labels else "passed",
        "category": "、".join(labels) or "其余计正确",
        "bad": labels,
        "observed_bad": [],
        "recovered": False,
    }
    if failed:
        decision.update(observed_bad=["解析失败"], basis="本次未完成解析，执行异常单列，不能作为实测通过依据")
        return decision
    if not marked:
        decision["basis"] = "没有指定的三类反馈，按行方口径计正确，字段差异另存"
        return decision
    bad = []
    matches = _match_slots(marked, records)
    for i, (_, mark, tag) in enumerate(marked):
        j = matches.get(i, len(records))
        row = records[j] if j < len(records) else {}
        if not row or not _same_bond(mark, row):
            bad.append("标的未对应")
        if tag == OWN_MARKET:
            if direction != "sent":
                bad.append("收发方向待核")
            if not row.get("name") and not row.get("code"):
                bad.append("券信息缺失")
            if any(
                r.get("intent") in ("行情", "市场行情")
                or r.get("quote_id")
                or any(filled(r.get(k)) for k in ("bid", "ofr", "bid_qty", "ofr_qty"))
                for r in records
            ):
                bad.append("本方行情")
            # 本方真实方向和价量仍展示并按字段核对，不能把这些独立差异追加为本类错误。
        else:
            price_keys = [
                ("own_price", "本方价格"),
                ("bid", "市场bid"),
                ("ofr", "市场ofr"),
                ("price", "成交价"),
            ]
            prices = [(k, label) for k, label in price_keys if filled(mark.get(k))]
            if not prices:
                bad.append("缺少预期价格")
            for k, label in prices:
                if not equivalent(k, mark, row):
                    bad.append(label)
    decision["observed_bad"] = list(dict.fromkeys(bad))
    decision["recovered"] = not bad
    decision["basis"] = ("本次仍有差异" if bad else "本次已符合预期") + "，行方指定计错一次"
    return decision
