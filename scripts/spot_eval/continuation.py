"""只给评估还原紧接成交单的跨案例续报，不合并会话、委托和成交编号。"""

from __future__ import annotations

import re
from datetime import datetime
from itertools import groupby

from huaxia.spot_reference import short_reference, ticket_reference

_REOFFER = re.compile(r'(?:再|继续)(?:出|收|要|拿|给|买|卖)\s*\d')
_STANDARD = re.compile(r'V([12])-\d{4,}$')


def _parties(block):
    # 既有导出只保留每行发言人。只用两方角色元数据核实身份，不读后续正文、意图或答案。
    sent, received = set(), set()
    for row in block:
        (sent if row['direction'] == 'sent' else received).add((
            row['sender'], row.get('sender_org') or '', row.get('receiver_org') or '',
        ))
    if len(sent) != 1 or len(received) != 1:
        return None
    return next(iter(sent)), next(iter(received))


def _time(row):
    try:
        return datetime.fromisoformat(str(row['time']))
    except ValueError:
        return None


def reoffer_references(rows, valid_sessions):
    """仅信任标准原表或批注校验成功的相邻案例。普通模板的重置、手填会话均隔离。"""
    previous = []
    result = {}
    seen = set()
    for (tab, session), stream in groupby(rows, key=lambda x: (x['tab'], x['session'])):
        block = list(stream)
        first = block[0]
        prior = previous
        previous = block
        new_group = session not in seen
        seen.add(session)
        if not (
            prior
            and new_group
            and prior[-1]['tab'] == tab
            and session in valid_sessions
            and prior[-1]['session'] in valid_sessions
            and first['seq'] == 1
            and first['direction'] == 'sent'
            and _REOFFER.search(first['text'])
        ):
            continue
        term = short_reference(first['text'])
        if not term:
            continue
        parties = _parties(prior)
        if not parties or parties != _parties(block):
            continue
        now = _time(first)
        if now is None:
            continue
        candidates = []
        upper_bound = now
        for row in reversed(prior):
            then = _time(row)
            if not then or then.date() != now.date() or then.tzinfo != now.tzinfo:
                break
            if row['direction'] != 'received':
                break
            if then > upper_bound:
                candidates.clear()
                break
            upper_bound = then
            candidates.append({'raw_text': row['text']})
        hint = ticket_reference(term, candidates[::-1], consecutive=True)
        if hint and hint.get('bond_code') and hint.get('last_yield_pct') is not None:
            result[first['mid']] = hint
    return result


def standard_references(messages):
    """命令行的 messages.jsonl 只有消息和角色信息，不能通过标注获知目标券。"""
    rows = []
    for m in messages:
        match = _STANDARD.fullmatch(m['message_id'])
        if not match:
            # 非标准消息也占据真实的会话边界。不能将其删掉后拼接两段成交与续报。
            if rows and rows[-1]['session'] is not None:
                rows.append({'tab': None, 'session': None})
            continue
        rows.append(
            {
                'mid': m['message_id'],
                'session': m['session_id'],
                'tab': match[1],
                'time': m['message_time'],
                'sender': m['sender_name'],
                'direction': m['message_direction'],
                'text': m['raw_text'],
                'seq': int(m['step_no']),
            }
        )
    return reoffer_references(rows, {x['session'] for x in rows if x['session'] is not None})
