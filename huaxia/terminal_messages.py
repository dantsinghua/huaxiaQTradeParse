"""终端八列的字段约定。姓名和对方姓名固定代表会话双方，收发只切换说话人。"""
from __future__ import annotations

import hashlib
import json
import re
from collections import defaultdict
from datetime import datetime, timedelta, timezone


TERMINAL_HEADERS = ('消息角色', '姓名', '对方用户类型', '对方姓名|昵称', '备注名', '对方机构', '消息时间', '消息内容')
TERMINAL_KEYS = ('message_role', 'our', 'peer_type', 'peer', 'peer_remark', 'peer_org', 'time', 'text')
SPOT_DEAL_FIELDS = {
    'deal_id': '成交编号', 'agreement_no': '约定号', 'deal_version': '成交版本', 'deal_status': '成交状态',
    'buyer_raw': '买入方', 'seller_raw': '卖出方', 'exercise_type': '行权类型',
    'deal_yield_pct': '成交收益率', 'deal_net_price': '净价',
    'deal_full_price': '全价', 'our_account': '本方产品', 'counter_account': '对方产品',
    'deal_price_form': '价格类型', 'deal_volume_wan': '成交量（万）',
    'account_allocations_text': '账户分配明细',
    'risk': '风险标记',
}
_ROLES = {
    **dict.fromkeys(('发送', '发出', '发', '我方', '本方', '本人', '我方发送', '本方发送', 'sent', 'send'), 'sent'),
    **dict.fromkeys(('接收', '收到', '收', '对方', '对手', '对手方', '对方发送', 'received', 'receive', 'broker', '中介'), 'received'),
}


def is_terminal_header(names) -> bool:
    if len(names) < len(TERMINAL_HEADERS):
        return False
    first = [str(x or '').strip().replace('｜', '|') for x in names[:8]]
    first[0] = first[0].lstrip('\ufeff')
    if first[3] == '对方姓名':
        first[3] = TERMINAL_HEADERS[3]
    return tuple(first) == TERMINAL_HEADERS


def direction_for_role(role: str) -> str:
    direction = _ROLES.get(role.strip().lower())
    if not direction:
        raise ValueError('消息角色请填写发送或接收')
    return direction


_LOCAL = timezone(timedelta(hours=8))


def terminal_timestamp(value: str | datetime) -> str:
    """终端与模拟对话共用北京时间和毫秒精度。非法日期不能回落到运行当天。"""
    if isinstance(value, datetime):
        instant = value
    else:
        text = value.strip()
        parts = re.fullmatch(r'(\d{4})[-/.](\d{1,2})[-/.](\d{1,2})[ T](\d{1,2})(:\d{2}.*)', text)
        if not parts:
            raise ValueError('MESSAGE_TIME_INVALID')
        text = f'{parts[1]}-{parts[2]:0>2}-{parts[3]:0>2}T{parts[4]:0>2}{parts[5]}'
        instant = datetime.fromisoformat(text.replace('Z', '+00:00'))
    if instant.tzinfo is None:
        instant = instant.replace(tzinfo=_LOCAL)
    instant = instant.astimezone(_LOCAL)
    return instant.replace(microsecond=instant.microsecond // 1000 * 1000).isoformat()


MAX_TERMINAL_SESSION_ID_LEN = 110
_TERMINAL_SESSION_HASH_LEN = 20
_TERMINAL_SESSION_PREFIX_LEN = MAX_TERMINAL_SESSION_ID_LEN - 1 - _TERMINAL_SESSION_HASH_LEN


def terminal_session_id(our, peer, org='', peer_type=''):
    """与模拟对话手工填写共用同一分段格式。单文件和合表不改变同一身份的编号，长度恒 <= 110（对齐 hx_inquiries.session_id）。"""
    parts = [our, peer, org, peer_type] if org or peer_type else [our, peer]
    label = '-'.join(value.replace('~', '~~').replace('-', '~-') for value in parts)
    if len(label) <= MAX_TERMINAL_SESSION_ID_LEN and not any(c in label for c in '/#?%'):
        return label
    key = json.dumps(parts, ensure_ascii=False, separators=(',', ':'))
    suffix = hashlib.sha256(key.encode('utf-8')).hexdigest()[:_TERMINAL_SESSION_HASH_LEN]
    return f'{re.sub("[/#?%]", "_", label[:_TERMINAL_SESSION_PREFIX_LEN])}~{suffix}'


def _scopes_compatible(a: tuple[str, str], b: tuple[str, str]) -> bool:
    return (not a[0] or not b[0] or a[0] == b[0]) and (not a[1] or not b[1] or a[1] == b[1])


def _scope_subsumes(more_specific: tuple[str, str], general: tuple[str, str]) -> bool:
    return more_specific != general and (
        (not general[0] or general[0] == more_specific[0])
        and (not general[1] or general[1] == more_specific[1])
    )


def _resolve_pair_scopes(choices: set[tuple[str, str]]) -> dict[tuple[str, str], tuple[str, str] | None]:
    """按兼容连通分量与极大具体组合求解 (peer_org, peer_type) 映射；歧义项返回 None。"""
    if len(choices) <= 1:
        return {sc: sc for sc in choices}
    remaining = set(choices)
    resolved: dict[tuple[str, str], tuple[str, str] | None] = {}
    while remaining:
        seed = next(iter(remaining))
        comp = {seed}
        remaining.remove(seed)
        queue = [seed]
        while queue:
            cur = queue.pop()
            neighbors = [other for other in remaining if _scopes_compatible(cur, other)]
            for other in neighbors:
                remaining.remove(other)
                comp.add(other)
                queue.append(other)
        comp_orgs = {o for o, _ in comp if o}
        comp_types = {t for _, t in comp if t}
        if len(comp_orgs) <= 1 and len(comp_types) <= 1:
            canonical = (next(iter(comp_orgs), ''), next(iter(comp_types), ''))
            for sc in comp:
                resolved[sc] = canonical
            continue
        maximal = [x for x in comp if not any(_scope_subsumes(y, x) for y in comp)]
        for sc in comp:
            targets = [m for m in maximal if _scopes_compatible(sc, m)]
            resolved[sc] = targets[0] if len(targets) == 1 else None
    return resolved


def order_terminal_items(items: list[dict]) -> None:
    """全表先排时间再分配会话内轮次。同一时刻由工作表和源行稳定决定先后。"""
    scopes = defaultdict(set)
    for a in items:
        pair = (a['our'], a['peer'])
        scopes[pair].add((a['peer_org'], a['peer_type']))
    resolved_by_pair = {pair: _resolve_pair_scopes(choices) for pair, choices in scopes.items()}
    items.sort(key=lambda a: (datetime.fromisoformat(a['time']), a['tab'], a['row']))
    counters = defaultdict(int)
    for idx, a in enumerate(items, 1):
        pair = (a['our'], a['peer'])
        target = resolved_by_pair[pair][(a['peer_org'], a['peer_type'])]
        if target is None:
            raise ValueError(f"第 {a['tab'] + 1} 个工作表第 {a['row']} 行，同名会话缺少对方机构或用户类型")
        org, kind = target
        sid = terminal_session_id(*pair, org, kind)
        counters[sid] += 1
        a.update(session=sid, seq=counters[sid], mid=f'm{idx}')


def legacy_playback_message(item: dict, day: str) -> dict:
    """沿用旧跑批给定的会话、序号和时刻，不把标注或回查信息交给解析器。"""
    stamp = item['time']
    if 'T' not in stamp:
        stamp = day + 'T' + (stamp or '00:00:00+08:00')
    ours, peer = item.get('sender_org'), item.get('receiver_org')
    if item['direction'] == 'received':
        ours, peer = peer, ours
    return {
        'session_id': item['session'], 'source_sequence': item['seq'], 'role': item['direction'],
        'our_party': item['our'], 'counterparty': item['peer'], 'raw_text': item['text'],
        'message_time': stamp, 'counterparty_institution': peer, 'our_institution': ours,
    }


def legacy_playback_messages(items: list[dict]) -> list[dict]:
    """旧模板可在完全相同的一对姓名下另起多段。给局部段号加文件范围，防止接到手填会话。"""
    day = datetime.now(_LOCAL).date().isoformat()
    scope = hashlib.sha256()
    messages = []
    for item in items:
        msg = legacy_playback_message(item, day)
        if 'reply_seq' in item:
            msg['reply_source_sequence'] = item['reply_seq']
            if 'reply_slot' in item:
                msg['target_ordinal'] = item['reply_slot']
        scope.update(json.dumps([item.get('group'), msg], ensure_ascii=False, sort_keys=True).encode('utf-8'))
        messages.append(msg)
    prefix = 'legacy-' + scope.hexdigest()[:24] + '-'
    for msg in messages:
        msg['session_id'] = prefix + msg['session_id']
        msg['legacy_batch_import'] = True
    return messages


def playback_message(item: dict) -> dict:
    """只传原始消息元数据，不携带任何标注、解析结果或旧批次 ID。"""
    return {
        'role': item['direction'], 'our_party': item['our'], 'counterparty': item['peer'],
        'session_id': item['session'], 'message_time': item['time'], 'raw_text': item['text'],
        'counterparty_type': item['peer_type'], 'counterparty_institution': item['peer_org'],
        'counterparty_remark': item['peer_remark'], 'source_sequence': item['seq'],
        'terminal_import': True,
    }


_HISTORY_KEYS = ('message_id', 'source_account_id', 'conversation_id', 'conversation_type', 'sender_id',
                 'message_direction', 'message_time', 'content_type', 'raw_text', 'source_text_complete')


def history_message(message: dict) -> dict:
    history = {k: message[k] for k in _HISTORY_KEYS}
    if message.get('reply_to_message_id'):
        history['reply_to_message_id'] = message['reply_to_message_id']
    return history
