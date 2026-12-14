"""仅整理评估数据。源答案和待执行消息分开保存，不把标准字段传给解析器。"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
import unicodedata
from collections import Counter
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import openpyxl
from openpyxl.utils.datetime import from_excel

from . import report_failure
from .deals import read_deals
from .terminal import read_terminal

CN = timezone(timedelta(hours=8))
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
ANNOTATION = re.compile(
    r'(?m)(?:^|(?<=\s))--\s*(?=[(（]?(?:代码|改价|需要|需将|测试|标注|备注|该文字|我方发起|针对|调整|最新测试)).*$'
)
SECOND = re.compile(r'(?:测试语料|测试语句|测试方法)\s*[:：]')
SPOT = re.compile(r'^[0-9]{5,10}[a-zA-Z]?(?:\.(?:IB|SZ|SH|BJ|I|S))?$', re.IGNORECASE)


def filled(v):
    return v is not None and str(v).strip() != ''


def norm(v):
    return unicodedata.normalize('NFKC', str(v)).strip() if filled(v) else ''


def bare(v):
    return re.sub(r'\s+', '', norm(v)).upper()


def clean(text):
    """原始语料为空时不拿改写代替；保留盘口的 --、/ 和数量组合。"""
    s = str(text or '').strip().replace('\r\n', '\n').replace('\r', '\n')
    tag = re.search(r'(?:原始语料|原文语料)\s*[:：]', s)
    if tag:
        s = s[tag.end() :].strip()
    s = SECOND.split(s, maxsplit=1)[0].strip()
    if tag and s in ('空', '无', '<空>', '《空》'):
        return ''
    s = re.split(r'\n\s*--我方发起成交\s*[:：]', s, maxsplit=1)[0]
    s = ANNOTATION.sub('', s)
    s = re.sub(r'(?m)[ \t]*——[^\n]*', '', s)
    s = re.sub(r'[ \t]*[（(](?:需要回复[^）)]*|针对行权的[^）)]*)[）)]\s*$', '', s)
    return s.strip()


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


def as_number(v, volume=False):
    if not filled(v):
        return None
    if isinstance(v, (int, float)):
        return v
    s = re.sub(r'\([^()]*\)|[*%,元]|净价|全价|行权|到期', '', bare(v))
    if volume and re.fullmatch(r'\d+(?:\.\d+)?(?:KW?|W|万|亿|E)?(?:\+\d+(?:\.\d+)?(?:KW?|W|万|亿|E)?)*', s):
        total = Decimal(0)
        for part in s.split('+'):
            m = re.fullmatch(r'([\d.]+)(.*)', part)
            total += Decimal(m[1]) * {'K': 1000, 'KW': 1000, 'E': 10000, '亿': 10000}.get(m[2], 1)
        return int(total) if total == int(total) else float(total)
    if re.fullmatch(r'[+-]?\d+(?:\.\d+)?', s):
        x = Decimal(s)
        return int(x) if x == int(x) else float(x)
    return norm(v)


def timestamp(v):
    if not filled(v):
        return ''
    if isinstance(v, (int, float)):
        v = from_excel(v)
    if isinstance(v, datetime):
        return v.replace(tzinfo=CN).isoformat()
    if isinstance(v, date):
        return datetime.combine(v, time(), CN).isoformat()
    if isinstance(v, time):
        return v.isoformat()
    return str(v).strip()


def marker_id(s):
    return hashlib.sha256(s.encode()).hexdigest()[:20]


def message(mid, session, sender, ours, peer, role, tm, text, seq, org='', peer_type='', peer_org=''):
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


def wrap(payload, tab, row, group, notes=None):
    return {
        'tab': tab,
        'row': row,
        'group': group,
        'seq': int(payload['step_no']),
        'sender': payload['sender_name'],
        'time': payload['message_time'],
        'text': payload['raw_text'],
        'mid': payload['message_id'],
        'session': payload['session_id'],
        'payload': payload,
        'notes': notes or [],
        'gold': [],
    }


def annotation(row, offset, r, inherit=''):
    a = list(row[offset : offset + 11])
    if not any(filled(v) for v in a):
        return None
    intent, code, market, name, side, price, qty, bid, ofr, bq, oq = a
    note = []
    intent = norm(intent)
    if norm(code) == '成交' and not intent:
        intent, code = '成交', None
        note.append('marker_in_code')
    if SPOT.fullmatch(intent) and not code:
        code, intent = intent, ''
        if market and not name:
            name, market = market, None
        note.append('code_shift')
    if SPOT.fullmatch(bare(name)) and not SPOT.fullmatch(bare(code)) and code:
        code, name = name, code
        note.append('swapped')
    if not side and bare(price) in ('BID', 'OFR'):
        side, price = price, None
        note.append('direction_shift')
    if re.search(r'\.[SI]$', bare(code)):
        note.append('market_incomplete')
    values = {
        'code': code_market(code, market),
        'name': norm(name),
        'side': norm(side).lower(),
        'own_price': as_number(price),
        'own_qty': as_number(qty, True),
        'bid': as_number(bid),
        'bid_qty': as_number(bq, True),
        'ofr': as_number(ofr),
        'ofr_qty': as_number(oq, True),
    }
    if any(isinstance(values[x], str) and filled(values[x]) for x in KEYS[8:14]):
        note.append('numeric_text')
    if not intent:
        intent = inherit or '询价'
    return dict(intent=intent, source=[r], note=note, **values)


def add_standard(item, entry):
    if entry is None:
        return
    # 消息只入队一次，所有结果续行独立保留。空白字段不跨行补答案。
    item['gold'].append(entry)


def chats(w):
    items = []
    unknown = []
    for i, ws in enumerate(w.worksheets[:3]):
        offset = 8 if i < 2 else 7
        start = 3 if i < 2 else 2
        group = 0
        prev = None
        prev_time = ''
        prev_our = ''
        seq = 0
        pending = []
        for r, row in enumerate(ws.iter_rows(min_row=start, max_col=offset + 11, values_only=True), start):
            role = norm(row[1])
            if role not in ('发送', '接收'):
                if any(filled(v) for v in row[:offset]):
                    group += 1
                    prev = None
                    seq = 0
                    prev_our = ''
                entry = annotation(row, offset, r, prev['gold'][0]['intent'] if prev and prev['gold'] else '')
                if entry:
                    if prev is None:
                        entry['note'].append('on_group_header')
                        pending.append(entry)
                    else:
                        add_standard(prev, entry)
                continue
            seq = int(row[0]) if filled(row[0]) else seq + 1
            tm = timestamp(row[offset - 2])
            notes = []
            if tm:
                prev_time = tm
            else:
                notes.append('time_forward')
            ours = norm(row[2]) or prev_our
            prev_our = ours
            peer = norm(row[offset - 3])
            sent = role == '发送'
            text = clean(row[offset - 1])
            if not text:
                if prev:
                    add_standard(
                        prev, annotation(row, offset, r, prev['gold'][0]['intent'] if prev['gold'] else '')
                    )
                unknown.append((i, r, 'no_original'))
                continue
            if not filled(row[0]):
                notes.append('seq_filled')
            if not filled(row[2]):
                notes.append('sender_forward')
            if text != str(row[offset - 1] or '').strip():
                notes.append('cleaned')
            session = marker_id('|'.join((str(i), str(group) if i < 2 else 'continuous', ours, peer)))
            m = message(
                f'V{i + 1}-{r:04}',
                session,
                ours if sent else peer,
                ours,
                peer,
                'sent' if sent else 'received',
                prev_time,
                text,
                seq,
                norm(row[3]) if i < 2 else '华夏理财',
                norm(row[offset - 4]),
            )
            prev = wrap(m, i, r, group, notes)
            items.append(prev)
            for entry in pending:
                # 有些案例标题行带下一条多券消息的首档，必须有原文证据才能归属。
                if (entry['code'] and bare(entry['code'].split('.')[0]) in bare(text)) or (
                    entry['name'] and bare(entry['name']) in bare(text)
                ):
                    add_standard(prev, entry)
                else:
                    unknown.append((i, entry['source'][0], 'header_unresolved'))
            pending = []
            add_standard(prev, annotation(row, offset, r))
        if pending:
            raise ValueError('unresolved_last_header')
    return items, unknown


def attach_deals(w, items):
    index = {(z['tab'], z['row']): z for z in items}
    links = read_deals(w)
    missing = []
    for d in links:
        item = index.get((d['sheet'], d['row']))
        if not item:
            missing.append(d)
            continue
        g = {
            'intent': '成交',
            'source': [],
            'deal_row': d['src_row'],
            'method': d['method'],
            'note': [] if d['note'] == 'OK' else [d['note']],
            'code': code_market(d['code']),
            'name': norm(d['name']),
            'side': d['side'],
            'own_qty': d['qty'],
            'price': d['price'],
            'settle': d['settle'],
            'counter': d['counter'],
        }
        # 同一条消息上的成交意图标识只占位，不再复制出一笔空成交。
        entries = item['gold']
        hit = next(
            (
                x
                for x in entries
                if x['intent'] == '成交'
                and not x.get('deal_row')
                and (
                    not any(filled(x.get(k)) for k in KEYS[5:])
                    or (g['code'] and g['code'] == x.get('code'))
                    or (g['name'] and g['name'] == x.get('name'))
                )
            ),
            None,
        )
        if hit is None:
            entries.append(g)
        else:
            g['source'] = hit['source']
            g['note'] += hit['note']
            hit.update({k: v for k, v in g.items() if filled(v) or isinstance(v, list)})
    return links, missing


def batches(w):
    batches = {}
    tm = ''
    for rownum, row in enumerate(w.worksheets[3].iter_rows(min_row=2, max_col=3, values_only=True), 2):
        if filled(row[1]):
            tm = timestamp(row[1])
        if not filled(row[2]):
            continue
        n = int(row[0])
        sid = f'B{n:03d}'
        msg = message(sid, sid, '市场行情源', '交易员', '市场行情源', 'received', tm, clean(row[2]), n)
        batches[n] = wrap(msg, 3, rownum, n, [] if row[1] else ['time_forward' if tm else 'no_time'])
    active = None
    for r, row in enumerate(w.worksheets[4].iter_rows(min_row=8, max_col=8, values_only=True), 8):
        if filled(row[0]):
            m = re.fullmatch(r'批量语料(\d+)', bare(row[0]))
            if not m:
                raise ValueError('bad_group')
            active = int(m[1])
        if r == 8 or not (filled(row[1]) or filled(row[3])):
            continue
        item = batches[active]
        code = code_market(row[1], row[2])
        name = norm(row[3])
        sd = norm(row[4]).lower()
        if sd not in ('bid', 'ofr'):
            raise ValueError('bad_side')
        g = next((z for z in item['gold'] if z['code'] == code and z['name'] == name and sd not in z), None)
        if g is None:
            g = {'intent': '行情', 'code': code, 'name': name, 'source': [], 'note': []}
            item['gold'].append(g)
        g[sd] = as_number(row[5])
        g[sd + '_qty'] = as_number(row[6], True)
        g['source'].append(r)
        if filled(row[7]) and g[sd + '_qty'] != as_number(row[7], True):
            raise ValueError('volume_total')
        g[sd + '_raw'] = norm(row[5])
        g[sd + '_qty_raw'] = norm(row[6])
    return list(batches.values())


def standard(path):
    w = openpyxl.load_workbook(path, data_only=True, keep_links=False)
    try:
        a, skip = chats(w)
        _, miss = attach_deals(w, a)
        batch = batches(w)
        if miss:
            raise ValueError('unlinked_deal')
        if any(reason == 'header_unresolved' for _, _, reason in skip):
            raise ValueError('unlinked_annotation')
        return sorted(a, key=lambda x: (x['tab'], x['group'], x['seq'], x['row'])) + batch, skip
    finally:
        w.close()


def terminal(path):
    items = []
    for i, x in enumerate(read_terminal(path), 1):
        tm = x['time']
        session = x['session']
        msg = message(
            f'TM{i:05d}',
            session,
            x['sender'] or '未知发送方',
            x['our'],
            x['peer'],
            x['direction'],
            tm,
            x['text'],
            x['seq'],
            '华夏理财',
            x['peer_type'],
            x['peer_org'] or '',
        )
        m = wrap(msg, 4, x['row'], x['member'], [x['text_kind']])
        m['day_session'] = x['day_session']
        items.append(m)
    return items


def evaluation_parts(labels):
    """只给验证程序提供可以独立复跑的行情段与尾句，不改原会话，不把标准数值交给模型。"""
    from huaxia.spot_bond_parser import parse_market_quotes

    out = []
    for item in labels:
        if item['tab'] >= 3 or not any(g.get('intent') == '行情' for g in item['gold']):
            continue
        lines = item['text'].strip().splitlines()
        if len(lines) < 2:
            continue
        quotes, tail = parse_market_quotes(item['text'])
        if len(quotes) != 1 or not tail or bare(tail) != bare(lines[-1]) or not re.search(r'\d', tail):
            continue
        prefix = '\n'.join(lines[:-1]).strip()
        if not prefix:
            continue
        sid = 'PART-' + item['mid']
        for k, part in enumerate((prefix, lines[-1].strip()), 1):
            m = dict(
                item['payload'],
                session_id=sid,
                conversation_id=sid,
                message_id=sid + '-' + str(k),
                raw_text=part,
                step_no=str(k),
            )
            z = wrap(m, item['tab'], item['row'], item['group'])
            z['parent'] = item['mid']
            out.append(z)
    return out


def prepare(kind, path, out):
    out.mkdir(mode=0o700, parents=True, exist_ok=True)
    items, skip = standard(path) if kind != 'terminal' else (terminal(path), [])
    if kind == 'parts':
        items, skip = evaluation_parts(items), []
    if len({m['mid'] for m in items}) != len(items):
        raise ValueError('duplicate_message')
    if not all(m['text'] and m['sender'] and m['payload']['raw_text'] == m['text'] for m in items):
        raise ValueError('invalid_message')
    if any(
        any(k in m['payload'] for k in ('gold', 'reference_test_text', 'qa_note', 'raw_cell_text')) for m in items
    ):
        raise ValueError('gold_leak')
    print(
        'messages',
        len(items),
        dict(Counter(m['tab'] for m in items)),
        'sessions',
        len({m['session'] for m in items}),
        'skip',
        skip[:20],
    )
    print(
        'result rows',
        dict(Counter(m['tab'] for m in items for g in m['gold'])),
        'deal',
        sum(bool(g.get('deal_row')) for m in items for g in m['gold']),
    )
    print(
        'annotation',
        Counter(k for m in items for g in m['gold'] for k in g['note']),
        'input notes',
        Counter(k for m in items for k in m['notes']),
    )
    if kind == 'standard':
        print(
            'sides',
            dict(Counter(k for m in items if m['tab'] == 3 for g in m['gold'] for k in ('bid', 'ofr') if k in g)),
        )
        if any(re.search(r'原始语料|测试语料|测试语句|--\s*代码换|——', m['text']) for m in items):
            raise ValueError('annotation_not_removed')
    for name, records in [('data', items), ('messages', [x['payload'] for x in items])]:
        p = out / (name + '.jsonl')
        with p.open('x', encoding='utf8') as f:
            for rec in records:
                f.write(json.dumps(rec, ensure_ascii=False, separators=(',', ':')) + '\n')
        p.chmod(0o600)
        print(name, hashlib.sha256(p.read_bytes()).hexdigest())


if __name__ == '__main__':
    sys.excepthook = report_failure
    p = argparse.ArgumentParser()
    p.add_argument('kind', choices=('standard', 'terminal', 'parts'))
    p.add_argument('source', type=Path)
    p.add_argument('out', type=Path)
    args = p.parse_args()
    prepare(args.kind, args.source, args.out)
