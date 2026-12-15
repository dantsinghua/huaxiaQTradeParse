"""测试台和批量评估共用的消息字段及标的格式。"""

import hashlib
import json
import re
import unicodedata

FIELDS = (
    '发送方',
    '序号',
    '消息时间',
    '消息内容',
    '意图',
    '证券代码',
    '证券简称',
    '本方方向',
    '本方价格',
    '本方数量',
    '市场bid',
    '市场bid量',
    '市场ofr',
    '市场ofr量',
    '成交价',
    '清算日期',
    '对手方',
)
KEYS = (
    'sender',
    'seq',
    'time',
    'text',
    'intent',
    'code',
    'name',
    'side',
    'own_price',
    'own_qty',
    'bid',
    'bid_qty',
    'ofr',
    'ofr_qty',
    'price',
    'settle',
    'counter',
)

# 原评测使用旧 17 列的索引取业务字段。新版工作表和测试台统一使用下面的列序。
MESSAGE_FIELDS = ('发送方', '接收方', '序号', '消息时间', '消息内容')
MESSAGE_KEYS = ('sender', 'receiver', 'seq', 'time', 'text')
BATCH_FIELDS = (*MESSAGE_FIELDS, *FIELDS[4:])
BATCH_KEYS = (*MESSAGE_KEYS, *KEYS[4:])


def message_receiver(payload):
    """接收方只取对话另一侧，不能用成交对手、标注答案或群内某个发言人代替。"""
    direction = payload.get('message_direction')
    if direction == 'sent':
        return payload.get('counterparty_name') or ''
    if direction == 'received':
        return payload.get('our_trader_name') or ''
    return ''


def filled(v):
    return v is not None and str(v).strip() != ''


def norm(v):
    return unicodedata.normalize('NFKC', str(v)).strip() if filled(v) else ''


def bare(v):
    return re.sub(r'\s+', '', norm(v)).upper()


def quote_parts(text):
    """只给核对环节使用。末行不能再指向其他证券。"""
    from huaxia.spot_bond_parser import (
        BOND_CODE_FULL_RE,
        BOND_NAME_QUOTE_RE,
        parse_market_quotes,
    )

    lines = text.strip().splitlines()
    if len(lines) < 2 or not re.search(r'\d', lines[-1]):
        return None
    quotes, tail = parse_market_quotes(text)
    if len(quotes) != 1 or not tail or bare(tail) != bare(lines[-1]):
        return None
    quote = quotes[0]
    if re.search(
        r'另(?:外)?(?:一|几)?(?:个|只|支|笔|券)|其他(?:的)?(?:券|那只)|第[一二三四五六七八九十\d]+(?:只|支|笔)',
        tail,
    ):
        return None
    if any(m[1] != quote.get('bond_code') for m in BOND_CODE_FULL_RE.finditer(tail)):
        return None
    # 小数尾数紧邻动作词不能被识别成年份开头的另一只债券。
    named = re.findall(r'(?<![0-9.])' + BOND_NAME_QUOTE_RE.pattern, tail)
    if any(bare(name) != bare(quote.get('bond_name')) for name in named):
        return None
    return '\n'.join(lines[:-1]).strip(), lines[-1].strip()


def code_market(code, market=None):
    token = bare(code)
    if not token:
        return ''
    if isinstance(code, float) and code.is_integer():
        token = str(int(code))
    number, _, suffix = token.partition('.')
    m = bare(market).lstrip('.')
    suffix = m if m in ('IB', 'SH', 'SZ', 'BJ') else suffix
    return number + ('.' + suffix if suffix in ('IB', 'SH', 'SZ', 'BJ') else '')


def marker_id(s):
    return hashlib.sha256(s.encode()).hexdigest()[:20]


def _note_signature(group, role, sender, seq, text, receiver=None):
    serial = re.sub(r'\.0+$', '', str(seq).strip())
    data = (group, role, sender, serial, text.replace('\r\n', '\n').replace('\r', '\n'))
    if receiver is not None:
        data += (str(receiver),)
    return marker_id(json.dumps(data, ensure_ascii=False, separators=(',', ':')))


def make_context_note(session, direction, sender, seq, text, receiver=None):
    """只携带匿名会话和消息角色。校验用于发现编辑后的错配，不作身份认证。"""
    group = marker_id('batch/' + str(session))
    role = {'sent': '本方发送', 'received': '对方发送'}[direction]
    digest = _note_signature(group, role, sender, seq, text, receiver)
    return f'匿名会话 {group}\n发送角色 {role}\n消息校验 {digest}'


def read_context_note(note, sender, seq, text, receiver=None):
    match = re.fullmatch(
        r'匿名会话 ([0-9a-f]{20})\s+发送角色 (本方发送|对方发送)\s+消息校验 ([0-9a-f]{20})',
        (note or '').strip(),
    )
    if not match:
        return None
    group, role, digest = match.groups()
    if digest != _note_signature(group, role, sender, seq, text, receiver):
        return None
    return group, 'sent' if role == '本方发送' else 'received'


def message(
    mid,
    session,
    sender,
    ours,
    peer,
    role,
    tm,
    text,
    seq,
    org='',
    peer_type='',
    peer_org='',
):
    obj = {
        'message_id': mid,
        'session_id': session,
        'conversation_id': session,
        'message_direction': role,
        'sender_id': ('our-' if role == 'sent' else 'peer-') + marker_id(sender),
        'sender_name': sender,
        'our_trader_name': ours,
        'counterparty_name': peer,
        'source_account_id': 'trader-' + marker_id(ours),
        'our_institution': org,
        'counterparty_type': peer_type,
        'content_type': 'text',
        'raw_text': text,
        'message_time': tm,
        'step_no': str(seq),
    }
    if peer_org:
        obj['counterparty_institution'] = peer_org
    return obj
