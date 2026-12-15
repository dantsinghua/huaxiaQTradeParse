"""资金跑批逐档核对。意图辅助配对，未填写的业务项不计分。"""
from __future__ import annotations

from decimal import Decimal, InvalidOperation
from functools import lru_cache
import re

from huaxia.guard import discount_to_ratio, normalize_tenor
from huaxia.money_fields import MONEY_AMOUNTS, MONEY_LABELS, MONEY_RATES, money_detail
from huaxia.repo_parser.mq_format import _parse_collateral_eligibility
from scripts.spot_eval.fields import bare, filled
from scripts.spot_eval.project import bond_match, minimum_cost_pairs

_BOND = ('bond_code', 'bond_name')
_CHECKS = {k: v for k, v in MONEY_LABELS.items() if k not in ('intent', *_BOND)}
_CHECKS['bond'] = '债券代码或简称'
_DIRECTIONS = {'融入': '借', '借入': '借', '我方借': '借', '我方融入': '借',
               '融出': '出', '借出': '出', '我方出': '出', '我方融出': '出'}


def _number(value, field):
    text = value.replace(',', '')
    unit = Decimal(1)
    if field == 'discount' and '折' in text:
        try:
            return Decimal(str(discount_to_ratio(text))) * 100
        except (ValueError, InvalidOperation):
            return value
    if field in MONEY_AMOUNTS:
        for suffix, factor in (('亿元', 10000), ('亿', 10000), ('万元', 1), ('万', 1), ('元', '0.0001')):
            if text.endswith(suffix):
                text, unit = text[:-len(suffix)], Decimal(factor)
                break
    else:
        text = text.removesuffix('%')
    try:
        number = Decimal(text)
        if not number.is_finite() or abs(number.adjusted()) > 324:
            return value
        return number * unit
    except InvalidOperation:
        return value


def _normalize(field, value):
    text = bare(value)
    if not text:
        return None
    if field in MONEY_RATES or field in MONEY_AMOUNTS:
        return _number(text, field)
    if field == 'eligible':
        verdict = _parse_collateral_eligibility(text.lower())
        return verdict if verdict is not None else {'1': True, '0': False}.get(text, text)
    if field == 'our_direction':
        return _DIRECTIONS.get(text, text)
    if field == 'tenor':
        try:
            return normalize_tenor(text)
        except ValueError:
            m = re.fullmatch(r'(\d{1,9})(周|W|年|Y)', text)
            if m:
                n = int(m[1])
                return f'{7*n}D' if m[2] in ('周', 'W') else f'{n}Y'
    if field == 'settle':
        return {'当日': 'T+0', '当天': 'T+0', '次日': 'T+1', 'T0': 'T+0', 'T1': 'T+1'}.get(text, text)
    return text


def _prepared(row):
    fields = {k: _normalize(k, row[k]) for k in _CHECKS if k != 'bond' and filled(row.get(k))}
    if any(filled(row.get(k)) for k in _BOND):
        fields['bond'] = {'code': row.get('bond_code'), 'name': row.get('bond_name')}
    return fields


def _check(expected, observed):
    return {key: bond_match(want, observed.get('bond', {})) if key == 'bond' else want == observed.get(key)
            for key, want in expected.items()}


def _pairs(gold, actual, expected, observed, ignored):
    # 同一实测只能占一个位置，已复核项不能抢走有效标注需要的明细。
    if not actual or not gold:
        return [(g, None) for g in gold] + [(None, a) for a in actual]
    if len(gold) == len(actual) and all(
        (not g.get('intent') or g['intent'] == actual[i].get('intent'))
        and all(_check(expected[i], observed[i]).values())
        for i, g in enumerate(gold)
    ):
        return list(zip(gold, actual, strict=True))

    # 明细与实测数量可能相差数万，矩形分配只在短边增广，不用补齐空方阵。
    # 计分行优先，任一有效行的一分大于全部复核行的总权重。
    identity_weight = 10_000
    field_weight = 100
    scale = 1 + len(ignored) * (identity_weight + field_weight * len(_CHECKS) + 110)
    rows, cols = sorted((len(gold), len(actual)))
    transposed = len(gold) > len(actual)

    def cost(i, j):
        hits = _check(expected[i], observed[j])
        intent = gold[i].get('intent')
        score = (identity_weight * int(hits.get('bond', False)) + field_weight * sum(hits.values())
                 + (90 if intent and intent == actual[j].get('intent') else 0)
                 + max(1, 20 - abs(i - j)))
        return -score if i in ignored else -score * scale

    @lru_cache(maxsize=max(1, 262_144 // cols))
    def costs(i):
        return [cost(j, i) if transposed else cost(i, j) for j in range(cols)]

    links = minimum_cost_pairs(rows, cols, costs)
    if transposed:
        links = {j: i for i, j in links.items()}
    matched = set(links.values())
    result = [(g, actual[links[i]] if i in links else None) for i, g in enumerate(gold)]
    result.extend((None, row) for j, row in enumerate(actual) if j not in matched)
    return result


def money_compare(gold: list[dict], records: list[dict]) -> list[dict]:
    expected = [_prepared(row) for row in gold]
    observed = [_prepared(row) for row in records]
    ignored = {i for i, g in enumerate(gold) if filled(g.get('reason')) or not expected[i]}
    details = []
    for i, (g, act) in enumerate(_pairs(gold, records, expected, observed, ignored)):
        reason = (g or {}).get('reason', '')
        bad, used, source = [], {}, ''
        if g is None:
            status = 'extra'
        elif filled(reason):
            status = 'excluded'
        elif not expected[i]:
            status = 'empty'
        else:
            checks = _check(expected[i], _prepared(act or {}))
            bad = [_CHECKS[k] for k, ok in checks.items() if not ok]
            status = 'failed' if bad else 'passed'
            source = '实测原值' if act else '无对应实测'
            if act:
                used = {label: act.get(k) for k, label in MONEY_LABELS.items()
                        if k in checks or (k in _BOND and 'bond' in checks)}
        details.append(dict(status=status, gold=money_detail(g), actual=money_detail(act), used=used,
                            bad=bad, source=source, reason=reason))
    return details
