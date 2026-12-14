"""现券明细核对。排除项只由外部冻结清单决定，按标注行原次序保留。"""

from __future__ import annotations

import json
from collections import Counter
from pathlib import Path

from .project import assign, eval_rows, evaluate, fields_to_check


def validate_review(review, items):
    known = {f'{m["mid"]}/{i}' for m in items for i, _ in enumerate(m.get('gold', []), 1)}
    if not isinstance(review, dict) or not review.keys() <= known:
        raise ValueError('unknown_review_detail')
    if not all(isinstance(v, str) and v.strip() for v in review.values()):
        raise ValueError('missing_review_reason')


def load_review(path, items):
    """未提供清单时沿用原列数。重复编号或未匹配的编号会阻止导出。"""
    path = Path(path)
    if not path.exists():
        return None

    def unique(pairs):
        result = dict(pairs)
        if len(result) != len(pairs):
            raise ValueError('duplicate_review_detail')
        return result

    review = json.loads(path.read_text(encoding='utf-8-sig'), object_pairs_hook=unique)
    validate_review(review, items)
    return review


def _sources(flags, used):
    """同一行的买卖两侧可以分别来自实测盘口、议价或独立拆段。"""
    if not flags:
        return '', {}
    base = '实测原值' if used else '无对应实测'
    if used.get('split'):
        base = used['split'] + '补测'
    sources = {}
    for side in ('bid', 'ofr'):
        keys = {side, side + '_qty'}
        if not keys.intersection(flags):
            continue
        if keys.intersection(used.get('_supplement', ())):
            sources[side] = '原行情段补测'
        elif side == used.get('_own_side'):
            sources[side] = '本方询价同侧价 · 末行核实'
        elif side != used.get('side') and used.get('_source'):
            sources[side] = (base + ' · ' if used.get('split') else '') + used['_source']
        else:
            sources[side] = base
    return '、'.join(dict.fromkeys(sources.values())) or base, sources


def score_message(m, event, parts=None, review=None):
    """每档同时返回原值、核对取值和分数。仅有实测的行没有标注明细编号。"""
    gold = m.get('gold', [])
    mid = m['mid']
    review = review or {}
    ignored = {i for i, g in enumerate(gold) if f'{mid}/{i + 1}' in review or not fields_to_check(g)}
    pairs = assign(gold, eval_rows(m, event, parts), unscored=ignored)
    rows = []
    for index, (g, a) in enumerate(pairs or [(None, None)], 1):
        key = f'{mid}/{index}' if g is not None else None
        reason = review.get(key, '')
        flags, used = evaluate(g, a or {}) if g is not None and not reason else ({}, {})
        bad = [k for k, ok in flags.items() if not ok]
        if reason:
            status = 'excluded'
        elif not flags:
            status = 'empty' if g is not None else 'extra'
        else:
            status = 'failed' if bad else 'passed'
        source, conditions = _sources(flags, used)
        rows.append(
            {
                'id': key,
                'mid': mid,
                'tab': m['tab'],
                'index': index if g is not None else None,
                'gold': g,
                'actual': a,
                'used': used,
                'source': source,
                'conditions': conditions,
                'flags': flags,
                'bad': bad,
                'status': status,
                'reason': reason,
                'counted': bool(flags),
            }
        )
    return rows


def score_rows(items, actual, parts=None, review=None):
    if review is not None:
        validate_review(review, items)
    parts = parts or {}
    return [row for m in items for row in score_message(m, actual[m['mid']], parts.get(m['mid']), review)]


def summary(rows):
    counts = Counter(row['status'] for row in rows)
    return {
        'details': len(rows) - counts['extra'],
        'excluded': counts['excluded'],
        'empty': counts['empty'],
        'graded': counts['passed'] + counts['failed'],
        'passed': counts['passed'],
        'failed': counts['failed'],
        'fields': sum(len(row['flags']) for row in rows),
        'failed_fields': sum(len(row['bad']) for row in rows),
        'graded_messages': len({row['mid'] for row in rows if row['counted']}),
        'failed_messages': len({row['mid'] for row in rows if row['bad']}),
    }
