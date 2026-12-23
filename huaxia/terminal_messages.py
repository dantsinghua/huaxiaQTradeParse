"""终端八列的字段约定。姓名和对方姓名固定代表会话双方，收发只切换说话人。"""
from __future__ import annotations

import hashlib
import json
import re
from collections import defaultdict
from datetime import datetime, timedelta, timezone


TERMINAL_HEADERS = ('消息角色', '姓名', '对方用户类型', '对方姓名|昵称', '备注名', '对方机构', '消息时间', '消息内容')
TERMINAL_KEYS = ('message_role', 'our', 'peer_type', 'peer', 'peer_remark', 'peer_org', 'time', 'text')
DEAL_CHANGE_SHEET = '成交变更明细'
DEAL_CHANGE_HEADERS = ('来源工作表', '来源行', '会话内序号', '成交编号', '原版本', '成交版本', '字段', '原值',
                       '新值', '原文要素', '匹配来源', '产品编号', '匹配得分', '变更消息编号', '工作流编号', '运行编号')
DEAL_RECEIPT_SHEET = '成交回执核对'
DEAL_RECEIPT_FIELDS = {
    'bond_name': '债券简称', 'bond_code': '债券代码', 'market': '市场', 'our_direction': '本方方向',
    'yield_pct': '收益率（%）', 'net_price': '净价', 'full_price': '全价', 'volume_wan': '成交量（万）',
    'our_account_raw': '本方产品', 'counterparty_account_raw': '对方产品', 'counterparty_name': '对手机构',
    'buyer_raw': '买入方', 'seller_raw': '卖出方', 'exercise_flag': '行权类型',
    'settlement_raw': '清算原文', 'clearing_time': '清算时间', 'agreement_no': '约定号',
}
DEAL_RECEIPT_HEADERS = (
    '来源工作表', '来源行', '会话内序号', '成交编号', '成交版本', '分笔序号', '询价编号', '交易日', '成交时间',
    *DEAL_RECEIPT_FIELDS.values(), '核对说明', '原成交消息编号', '回执消息编号', '工作流编号', '运行编号',
)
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


_TERMINAL_HEADER_SLOTS = (
    ('message_role', True, ('消息角色', '角色')),
    ('our', True, ('姓名', '本方姓名')),
    ('our_org', False, ('机构', '本方机构')),
    ('peer_type', False, ('对方用户类型',)),
    ('peer', True, ('对方姓名|昵称', '对方姓名')),
    ('peer_remark', False, ('备注名',)),
    ('peer_org', True, ('对方机构',)),
    ('time', True, ('消息时间', '发送时间')),
    ('text', True, ('消息内容',)),
)


def parse_terminal_header(names) -> tuple[dict[str, int], int] | None:
    items = list(names)
    if len(items) < 6:
        return None
    col_map: dict[str, int] = {}
    col_idx = 0
    for key, required, aliases in _TERMINAL_HEADER_SLOTS:
        if col_idx < len(items):
            cell = str(items[col_idx] or '').strip().replace('｜', '|')
            if col_idx == 0:
                cell = cell.lstrip('\ufeff').strip()
            if cell in aliases:
                col_map[key] = col_idx
                col_idx += 1
                continue
        if required:
            return None
    return col_map, col_map['text'] + 1


def is_terminal_header(names) -> bool:
    return parse_terminal_header(names) is not None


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
    return _compact_session_label(label, parts)


def cap_session_id(raw: str) -> str:
    """手工标识是完整会话号，保留已经转义的分隔符，与静态页面 capSessionId 一致。"""
    label = raw.strip()
    return _compact_session_label(label, [label])


def _compact_session_label(label: str, parts: list[str]) -> str:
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


def _plain_five_stamp_dt(stamp: str) -> datetime | None:
    if not stamp:
        return None
    dt = datetime.fromisoformat(stamp if 'T' in stamp else '2000-01-01T' + stamp)
    return dt.replace(tzinfo=_LOCAL) if dt.tzinfo is None else dt


def _is_plain_five_group_reversed(group: list[dict]) -> bool:
    dated_rows = [d for d in group if 'T' in (d.get('time') or '')]
    if len(dated_rows) >= 2:
        first_dt = _plain_five_stamp_dt(dated_rows[0]['time'])
        last_dt = _plain_five_stamp_dt(dated_rows[-1]['time'])
        return first_dt is not None and last_dt is not None and first_dt > last_dt
    timed_rows = [d for d in group if (d.get('time') or '')]
    if len(timed_rows) >= 2:
        first_dt = _plain_five_stamp_dt(timed_rows[0]['time'])
        last_dt = _plain_five_stamp_dt(timed_rows[-1]['time'])
        return first_dt is not None and last_dt is not None and first_dt > last_dt
    return False


def _inherit_plain_five_dates(items: list[dict]) -> None:
    """纯时分秒行与空白时间行按 (our, peer) 继承同双方已带日期行的基准日期，不能打上运行当天的系统日期。

    1. 纯时分秒行：借用同双方距离最近带日期行的日期部分（同表优先、等距取上方），保留原时分秒。
    2. 空白时间行：
       - 若同 (our, peer, tab) 内带日期行呈严格时间倒序（上方更晚、下方更早），优先继承下方紧邻时间；
       - 否则优先沿用同表上方最近时刻；跨 Sheet 续页（tab > 0 且本表上方无带日期行）优先沿用同双方前一个
         Sheet 末尾最后时间；仅均无来源时借用基准日期并取 00:00:00+08:00，避免倒序拆会话。
    同双方全表都没有日期时保持原样。
    """
    dated = defaultdict(list)
    for item in items:
        if 'T' in (item.get('time') or ''):
            dated[item['our'], item['peer']].append(item)
    for item in items:
        stamp = item.get('time') or ''
        if not stamp or 'T' in stamp:
            continue
        pool = dated.get((item['our'], item['peer']))
        if not pool:
            continue
        ref = min(pool, key=lambda d: (d['tab'] != item['tab'], abs(d['row'] - item['row']), d['row'] > item['row']))
        item['time'] = ref['time'].split('T', 1)[0] + 'T' + stamp
    by_pair_tab = defaultdict(list)
    for item in items:
        by_pair_tab[item['our'], item['peer'], item['tab']].append(item)
    prev_sheet_last: dict[tuple[str, str], str] = {}
    for (our, peer, tab), group in sorted(by_pair_tab.items(), key=lambda kv: (kv[0][2], kv[0][0], kv[0][1])):
        group.sort(key=lambda d: d['row'])
        is_reversed = _is_plain_five_group_reversed(group)
        pool = dated.get((our, peer))
        if is_reversed:
            next_time = ''
            for item in reversed(group):
                stamp = item.get('time') or ''
                if stamp:
                    next_time = stamp
                    continue
                if next_time:
                    item['time'] = next_time
                    continue
                if not pool:
                    continue
                ref = min(pool, key=lambda d: (d['tab'] != item['tab'], abs(d['row'] - item['row']), d['row'] > item['row']))
                item['time'] = ref['time'].split('T', 1)[0] + 'T00:00:00+08:00'
                next_time = item['time']
        else:
            first_dated_dt = None
            for item in group:
                if 'T' in (item.get('time') or ''):
                    first_dated_dt = _plain_five_stamp_dt(item['time'])
                    break
            prev_time = prev_sheet_last.get((our, peer), '') if tab > 0 else ''
            if prev_time and first_dated_dt is not None:
                prev_dt = _plain_five_stamp_dt(prev_time)
                if prev_dt is not None and prev_dt > first_dated_dt:
                    prev_time = ''
            last_time = ''
            for item in group:
                stamp = item.get('time') or ''
                if stamp:
                    last_time = stamp
                    continue
                if last_time:
                    item['time'] = last_time
                    continue
                if prev_time:
                    item['time'] = prev_time
                    last_time = prev_time
                    continue
                if not pool:
                    continue
                ref = min(pool, key=lambda d: (d['tab'] != item['tab'], abs(d['row'] - item['row']), d['row'] > item['row']))
                item['time'] = ref['time'].split('T', 1)[0] + 'T00:00:00+08:00'
                last_time = item['time']
        tail_time = ''
        for item in (group if is_reversed else reversed(group)):
            if item.get('time'):
                tail_time = item['time']
                break
        if tail_time:
            prev_sheet_last[our, peer] = tail_time


def order_plain_five_items(items: list[dict]) -> None:
    """无批注的五列原表先排时间，再按双方和源序号分段，避免倒序消息被误拆。"""
    day = datetime.now(_LOCAL).date().isoformat()
    _inherit_plain_five_dates(items)

    def time_key(item):
        stamp = item['time']
        if 'T' not in stamp:
            stamp = day + 'T' + (stamp or '00:00:00+08:00')
        dt = datetime.fromisoformat(stamp)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=_LOCAL)
        return dt

    timestamps = {id(item): time_key(item) for item in items}
    items.sort(key=lambda item: (timestamps[id(item)], item['tab'], item['row']))
    # 同一私聊在同表同一时刻有连续倒排序号时才反转其源行位置。
    # 缺号、重复或段内序号重启保留源序，其他私聊占据的位置也不移动。
    by_pair_tab = defaultdict(dict)
    for index, item in enumerate(items):
        groups = by_pair_tab[item['tab'], item['our'], item['peer']]
        groups.setdefault(timestamps[id(item)], []).append(index)
    for groups in by_pair_tab.values():
        times = list(groups.values())
        for pos, slots in enumerate(times):
            if len(slots) < 2:
                continue
            rows = [items[i] for i in slots]
            if not all(r['_has_serial'] and r['seq'] == rows[0]['seq'] - n for n, r in enumerate(rows)):
                continue
            before = items[times[pos - 1][-1]] if pos else None
            after = items[times[pos + 1][0]] if pos + 1 < len(times) else None
            if ((before and before['_has_serial'] and before['seq'] >= rows[-1]['seq'])
                    or (after and after['_has_serial'] and after['seq'] <= rows[0]['seq'])):
                continue
            for index, row in zip(slots, reversed(rows)):
                items[index] = row
    sessions = {}
    next_session = 0
    for number, item in enumerate(items, 1):
        pair = item['our'], item['peer']
        last, session = sessions.get(pair, (0, None))
        seq = item['seq'] if item.pop('_has_serial') else last + 1
        if not session or seq <= last:
            next_session += 1
            session = f's{next_session}'
        sessions[pair] = seq, session
        item.update(seq=seq, mid=f'm{number}', session=session, plain_five=True)


_PRIOR_KEYS = ('message_id', 'message_time', 'message_direction', 'raw_text', 'sender_name',
               'our_trader_name', 'counterparty_name', 'counterparty_institution')


def private_context_rows(rows) -> list[dict]:
    """只传已到达的消息字段。上一段没有资格传入报价、方向推断、成交号或任何预期值。"""
    if not isinstance(rows, list) or not 1 <= len(rows) <= 6:
        return []
    result = []
    size = 0
    for row in rows:
        if not isinstance(row, dict):
            return []
        clean = {k: row.get(k) or '' for k in _PRIOR_KEYS}
        if not all(isinstance(v, str) for v in clean.values()):
            return []
        size += sum(len(v) for v in clean.values())
        if size > 12000 or not clean['raw_text'] or not clean['message_id']:
            return []
        result.append(clean)
    return result


def attach_previous_private_messages(items: list[dict]) -> None:
    """旧表的序号可以重新开始。仅向段首带入相邻、同表、同双方的原消息，不合并分段。"""
    tail = []
    previous = None
    generic = {'', '我方', '本方', '对手', '对方', '对手方', '匿名', '我方交易员', '对方交易员'}
    for item in items:
        sent = item['direction'] == 'sent'
        org = item.get('receiver_org' if sent else 'sender_org') or ''
        ours = item.get('sender_org' if sent else 'receiver_org') or ''
        stamp = item['time']
        pair = (item['tab'], item['our'], item['peer'], ours, org)
        key = (pair, item['session'])
        if key != previous:
            if (previous and pair == previous[0] and str(item['seq']).strip() == '1' and 'T' in stamp
                    and not generic.intersection(pair[1:3]) and item['our'] != item['peer']):
                rows = private_context_rows(tail)
                if rows and any(m['message_time'][:10] != stamp[:10] or m['message_time'] > stamp for m in rows):
                    rows = []
                if rows:
                    item['preceding_private_messages'] = rows
            tail = []
        previous = key
        if 'T' not in stamp or len(item['text']) > 12000:
            tail = []
            continue
        tail.append(dict(message_id=item['mid'], message_time=stamp, message_direction=item['direction'],
                         sender_name=item['sender'], our_trader_name=item['our'], counterparty_name=item['peer'],
                         counterparty_institution=org, raw_text=item['text']))
        del tail[:-6]


def previous_private_by_id(messages: list[dict]) -> dict[str, list[dict]]:
    """标准消息回放与工作簿复用相同分段边界。只序列化身份、时间和原文。"""
    rows = []
    for msg in messages:
        own, other = msg.get('our_institution'), msg.get('counterparty_institution')
        sent = msg.get('message_direction') == 'sent'
        rows.append({
            'session': msg.get('session_id'), 'tab': msg.get('source_sheet'), 'mid': msg.get('message_id'),
            'seq': msg.get('step_no', msg.get('source_sequence')), 'sender': msg.get('sender_name'),
            'our': msg.get('our_trader_name'), 'peer': msg.get('counterparty_name'),
            'time': msg.get('message_time') or '', 'text': msg.get('raw_text') or '',
            'direction': msg.get('message_direction'), 'sender_org': own if sent else other,
            'receiver_org': other if sent else own,
        })
    attach_previous_private_messages(rows)
    return {r['mid']: r['preceding_private_messages'] for r in rows if r.get('preceding_private_messages')}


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
        **({'preceding_private_messages': item['preceding_private_messages']}
           if item.get('preceding_private_messages') else {}),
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
    msg = {
        'role': item['direction'], 'our_party': item['our'], 'counterparty': item['peer'],
        'session_id': item['session'], 'message_time': item['time'], 'raw_text': item['text'],
        'counterparty_type': item.get('peer_type', ''), 'counterparty_institution': item.get('peer_org', ''),
        'counterparty_remark': item.get('peer_remark', ''), 'source_sequence': item['seq'],
        'terminal_import': True,
    }
    if item.get('our_org'):
        msg['our_institution'] = item['our_org']
    return msg


_HISTORY_KEYS = ('message_id', 'source_account_id', 'conversation_id', 'conversation_type', 'sender_id',
                 'message_direction', 'message_time', 'content_type', 'raw_text', 'source_text_complete')


def history_message(message: dict, *, legacy=False) -> dict:
    """历史只携带聊天事实和引用。旧独立脚本允许省略未采集的列。"""
    history = {k: message[k] for k in _HISTORY_KEYS if not legacy or k in message}
    if legacy:
        # 旧 JSONL 单列会话键和原图可用性。保留标记，不带文件或图片内容。
        for k in ('session_id', 'images_present'):
            if k in message:
                history[k] = message[k]
    if message.get('reply_to_message_id'):
        history['reply_to_message_id'] = message['reply_to_message_id']
    return history
